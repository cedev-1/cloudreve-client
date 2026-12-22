//! Behavior tests for the file events stream (SSE): events survive however
//! the network cuts the stream, and none waits for the next one to arrive.

use std::time::Duration;

use cloudreve_api::api::explorer::FileEventsApi;
use cloudreve_api::models::explorer::FileEvent;
use cloudreve_api::models::user::Token;
use cloudreve_api::{Client, ClientConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// A server sending `chunks` one by one, then keeping the connection open
/// and silent: what is received comes from them alone.
async fn serve(chunks: Vec<Vec<u8>>) -> Client {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        socket.set_nodelay(true).unwrap();
        let mut request = vec![0u8; 8192];
        let _ = socket.read(&mut request).await;
        let head = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n";
        socket.write_all(head).await.unwrap();
        for chunk in chunks {
            socket.write_all(&chunk).await.unwrap();
            socket.flush().await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
    });
    let client = Client::new(ClientConfig::new(format!("http://127.0.0.1:{port}")));
    client
        .load_tokens(&Token {
            access_token: "a".into(),
            refresh_token: "r".into(),
            access_expires: "2099-01-01T00:00:00Z".into(),
            refresh_expires: "2099-01-01T00:00:00Z".into(),
        })
        .await;
    client
}

/// The next `n` events; fails if they do not all come promptly.
async fn events(client: &Client, n: usize) -> Vec<FileEvent> {
    let mut subscription = client.subscribe_file_events("cloudreve://my").await.unwrap();
    let mut out = Vec::new();
    for i in 0..n {
        let next = tokio::time::timeout(Duration::from_secs(5), subscription.next_event())
            .await
            .unwrap_or_else(|_| panic!("event {i} was received but not delivered"));
        out.push(next.unwrap().expect("the stream is still open"));
    }
    out
}

fn from_path(event: &FileEvent) -> &str {
    match event {
        FileEvent::Event(list) => &list[0].from,
        other => panic!("unexpected event {other:?}"),
    }
}

fn modified(path: &str) -> String {
    format!("event:event\ndata:[{{\"type\":\"modify\",\"file_id\":\"f\",\"from\":\"{path}\",\"to\":\"\"}}]\n\n")
}

/// "é" is two bytes, "文" three: a chunk can end between them.
#[tokio::test]
async fn a_name_cut_in_the_middle_of_a_character_arrives_whole() {
    let bytes = modified("/été/文件.txt").into_bytes();
    let one_by_three = bytes.chunks(3).map(<[u8]>::to_vec).collect();
    let client = serve(one_by_three).await;
    // Slow on purpose: 3 bytes every 100 ms.
    let mut subscription = client.subscribe_file_events("cloudreve://my").await.unwrap();

    let event = tokio::time::timeout(Duration::from_secs(20), subscription.next_event()).await.unwrap().unwrap().unwrap();

    assert_eq!(from_path(&event), "/été/文件.txt");
}

/// An unknown or empty event must not hold back those received with it
/// until the server has something more to say.
#[tokio::test]
async fn events_behind_an_empty_or_unknown_one_are_delivered_at_once() {
    let mut batch = String::from("event:event\ndata:<nil>\n\n");
    batch += "event:something-new\ndata:1\n\n";
    batch += "event:event\ndata:[]\n\n";
    batch += &modified("/a.txt");
    batch += &modified("/b.txt");
    let client = serve(vec![batch.into_bytes()]).await;

    let got = events(&client, 2).await;

    assert_eq!(got.iter().map(from_path).collect::<Vec<_>>(), vec!["/a.txt", "/b.txt"]);
}

/// Both line endings in one stream (a proxy adding its own keep-alives).
#[tokio::test]
async fn events_with_either_line_ending_keep_their_order() {
    let stream = format!("event:resumed\r\ndata:<nil>\r\n\r\n{}", modified("/a.txt"));
    let client = serve(vec![stream.into_bytes()]).await;

    let got = events(&client, 2).await;

    assert!(matches!(got[0], FileEvent::Resumed), "{got:?}");
    assert_eq!(from_path(&got[1]), "/a.txt");
}
