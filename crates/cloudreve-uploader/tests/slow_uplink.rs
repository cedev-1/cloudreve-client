//! How long sending a chunk may take: as long as bytes keep leaving, but
//! never forever on a connection that died.

mod common;

use std::time::{Duration, Instant};

use common::{Env, NoProgress};
use cloudreve_uploader::UploaderConfig;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use wiremock::ResponseTemplate;

const MIB: usize = 1024 * 1024;

fn config() -> UploaderConfig {
    UploaderConfig {
        max_retries: 0,
        stall_timeout: Duration::from_millis(700),
        answer_timeout: Duration::from_secs(3),
        ..Default::default()
    }
}

/// What the storage node does with the chunk it is sent.
#[derive(Clone, Copy)]
enum Node {
    /// Reads 256 KiB every 100 ms, then answers.
    Slow,
    /// Stops reading after the first bytes.
    StopsReading,
    /// Reads everything and never answers.
    NeverAnswers,
}

/// A storage node on a raw socket; returns its upload url.
async fn storage_node(node: Node) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/chunk", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 256 * 1024];
                let (mut total, mut body_from, mut head) = (0usize, None, Vec::new());
                loop {
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    total += n;
                    if body_from.is_none() {
                        head.extend_from_slice(&buf[..n]);
                        body_from = head.windows(4).position(|w| w == b"\r\n\r\n").map(|i| i + 4);
                    }
                    match node {
                        Node::StopsReading => std::future::pending::<()>().await,
                        Node::Slow => tokio::time::sleep(Duration::from_millis(100)).await,
                        Node::NeverAnswers => {}
                    }
                    if body_from.is_some_and(|from| total >= from + 8 * MIB) && matches!(node, Node::Slow) {
                        let _ = socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n{\"code\":0}").await;
                    }
                }
            });
        }
    });
    url
}

async fn upload_to(node: Node, size: usize) -> (anyhow::Result<()>, Duration) {
    let url = storage_node(node).await;
    let env = Env::with_session(&format!(
        r#""chunk_size":{},"upload_urls":["{url}"],"storage_policy":{{"id":"p","name":"p","type":"remote","max_size":0}}"#,
        size
    ))
    .await;
    let params = env.params(&vec![7u8; size]);
    let started = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        env.uploader_with(config()).upload(params, NoProgress),
    )
    .await
    .expect("the upload hangs");
    (result, started.elapsed())
}

#[tokio::test]
async fn a_slow_uplink_gets_all_the_time_it_needs() {
    let (result, took) = upload_to(Node::Slow, 8 * MIB).await;
    result.expect("bytes never stopped flowing");
    assert!(took > Duration::from_millis(1500), "not slow enough to prove anything: {took:?}");
}

#[tokio::test]
async fn a_connection_that_stops_taking_bytes_is_given_up() {
    let (result, took) = upload_to(Node::StopsReading, 8 * MIB).await;
    let err = format!("{:#}", result.expect_err("nothing was received"));
    assert!(err.contains("timed out"), "{err}");
    assert!(took < Duration::from_secs(3), "{took:?}");
}

#[tokio::test]
async fn a_server_that_never_answers_is_given_up() {
    let (result, _) = upload_to(Node::NeverAnswers, 64 * 1024).await;
    let err = format!("{:#}", result.expect_err("no answer"));
    assert!(err.contains("timed out"), "{err}");
}

/// The API client gives every other request 30 s: a chunk on its way for
/// longer than that used to be cut, at every attempt, for ever.
#[tokio::test]
async fn a_chunk_may_take_longer_than_an_ordinary_api_request() {
    let env = Env::new(1).await;
    env.answer_chunks(
        None,
        ResponseTemplate::new(200).set_body_string(r#"{"code":0,"msg":""}"#).set_delay(Duration::from_secs(32)),
    )
    .await;
    let config = UploaderConfig { max_retries: 0, ..Default::default() };
    env.uploader_with(config).upload(env.params(b"0123"), NoProgress).await.expect("slow, not dead");
}
