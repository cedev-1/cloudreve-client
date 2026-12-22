//! An upload is reported as done only when the server acknowledged every
//! chunk. A refused chunk used to cancel the `Uploader`'s own token: the
//! next `upload` on the same instance sent nothing and answered `Ok`.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use cloudreve_api::models::user::Token;
use cloudreve_api::{ApiError, Client, ClientConfig};
use cloudreve_uploader::{
    NoSessionStore, ProgressCallback, ProgressUpdate, UploadParams, Uploader, UploaderConfig,
};
use wiremock::matchers::{method, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

struct NoProgress;
impl ProgressCallback for NoProgress {
    fn on_progress(&self, _: ProgressUpdate) {}
}

struct Env {
    server: MockServer,
    client: Arc<Client>,
    dir: tempfile::TempDir,
}

impl Env {
    /// A server that accepts upload sessions with 4-byte chunks, sent
    /// `concurrency` at a time.
    async fn new(concurrency: i64) -> Self {
        let server = MockServer::start().await;
        let client = Client::new(ClientConfig::new(server.uri()).with_client_id("test-client"));
        client
            .load_tokens(&Token {
                access_token: "access".into(),
                refresh_token: "refresh".into(),
                access_expires: "2099-01-01T00:00:00Z".into(),
                refresh_expires: "2099-01-01T00:00:00Z".into(),
            })
            .await;
        Mock::given(method("PUT"))
            .and(path_regex("^/api/v4/file/upload$"))
            .respond_with(ResponseTemplate::new(200).set_body_string(format!(
                r#"{{"code":0,"msg":"","data":{{"session_id":"s1","expires":9999999999,"chunk_size":4,
                    "callback_secret":"","uri":"cloudreve://my/a.bin",
                    "storage_policy":{{"id":"p","name":"p","type":"local","max_size":0,"chunk_concurrency":{concurrency}}}}}}}"#
            )))
            .mount(&server)
            .await;
        Self { server, client: Arc::new(client), dir: tempfile::tempdir().unwrap() }
    }

    async fn answer_chunks(&self, times: Option<u64>, response: ResponseTemplate) {
        let mock = Mock::given(method("POST"))
            .and(path_regex("^/api/v4/file/upload/s1/[0-9]+$"))
            .respond_with(response);
        match times {
            Some(n) => mock.up_to_n_times(n).with_priority(1).mount(&self.server).await,
            None => mock.mount(&self.server).await,
        }
    }

    async fn accept_chunks(&self) {
        self.answer_chunks(None, ResponseTemplate::new(200).set_body_string(r#"{"code":0,"msg":""}"#)).await;
    }

    fn uploader(&self) -> Uploader {
        let config = UploaderConfig {
            max_retries: 1,
            retry_base_delay: Duration::from_millis(5),
            ..Default::default()
        };
        Uploader::new(self.client.clone(), Arc::new(NoSessionStore), config)
    }

    fn params(&self, content: &[u8]) -> UploadParams {
        let local_path: PathBuf = self.dir.path().join("a.bin");
        std::fs::write(&local_path, content).unwrap();
        UploadParams {
            local_path,
            remote_uri: "cloudreve://my/a.bin".into(),
            file_size: content.len() as u64,
            mime_type: None,
            last_modified: None,
            overwrite: false,
            previous_version: String::new(),
            task_id: "t".into(),
            drive_id: "d".into(),
        }
    }

    async fn chunks_received(&self) -> usize {
        self.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.method.as_str() == "POST" && r.url.path().contains("/file/upload/s1/"))
            .count()
    }
}

#[tokio::test]
async fn retrying_after_a_refused_chunk_sends_the_file_again() {
    let env = Env::new(1).await;
    env.answer_chunks(Some(2), ResponseTemplate::new(502)).await;
    env.accept_chunks().await;
    let uploader = env.uploader();
    let params = env.params(b"0123456789");

    uploader.upload(params.clone(), NoProgress).await.expect_err("both attempts at chunk 0 were refused");
    let before = env.chunks_received().await;
    uploader.upload(params, NoProgress).await.expect("the server accepts chunks again");
    assert_eq!(env.chunks_received().await - before, 3, "10 bytes in 4-byte chunks");
}

#[tokio::test]
async fn a_server_that_keeps_refusing_chunks_never_counts_as_uploaded() {
    let env = Env::new(3).await;
    env.answer_chunks(None, ResponseTemplate::new(413)).await;
    let uploader = env.uploader();
    let params = env.params(b"0123456789abcdef");
    for attempt in 1..=3 {
        let err = uploader.upload(params.clone(), NoProgress).await.expect_err("every chunk is refused");
        let text = format!("{err:#}");
        assert!(text.contains("413 Payload Too Large"), "attempt {attempt} lost the cause: {text}");
    }
}

#[tokio::test]
async fn the_servers_own_error_code_survives_a_refused_chunk() {
    let env = Env::new(1).await;
    env.answer_chunks(
        None,
        ResponseTemplate::new(200).set_body_string(r#"{"code":40050,"msg":"Insufficient capacity"}"#),
    )
    .await;
    let err = env.uploader().upload(env.params(b"0123"), NoProgress).await.unwrap_err();
    assert!(format!("{err:#}").contains("Insufficient capacity"), "{err:#}");
    assert!(
        err.chain().any(|c| matches!(c.downcast_ref::<ApiError>(), Some(ApiError::ApiError { code: 40050, .. }))),
        "the typed error is gone: {err:?}"
    );
}

#[tokio::test]
async fn a_cancelled_upload_is_an_error() {
    let env = Env::new(1).await;
    env.accept_chunks().await;
    let uploader = env.uploader();
    uploader.cancel();
    uploader.upload(env.params(b"0123456789"), NoProgress).await.expect_err("nothing was sent");
    assert_eq!(env.chunks_received().await, 0);
}

#[tokio::test]
async fn cancelling_does_not_wait_for_the_chunk_under_way() {
    let env = Env::new(1).await;
    env.answer_chunks(
        None,
        ResponseTemplate::new(200).set_body_string(r#"{"code":0,"msg":""}"#).set_delay(Duration::from_secs(20)),
    )
    .await;
    let uploader = env.uploader();
    let params = env.params(b"0123456789");
    let result = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(uploader.upload(params, NoProgress), async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            uploader.cancel();
        })
        .0
    })
    .await
    .expect("the cancel waited for the server's answer");
    result.expect_err("cancelled midway");
}

/// The mirror's task queue stops an upload by dropping it.
#[tokio::test]
async fn dropping_an_upload_stops_its_chunks() {
    let env = Env::new(1).await;
    env.answer_chunks(
        None,
        ResponseTemplate::new(200).set_body_string(r#"{"code":0,"msg":""}"#).set_delay(Duration::from_millis(200)),
    )
    .await;
    let uploader = env.uploader();
    let params = env.params(&[7u8; 80]);
    let _ = tokio::time::timeout(Duration::from_millis(500), uploader.upload(params, NoProgress)).await;
    let at_drop = env.chunks_received().await;
    assert!((1..20).contains(&at_drop), "{at_drop} chunks when dropped");
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert!(env.chunks_received().await <= at_drop + 1, "chunks kept going out after the drop");
}

#[tokio::test]
async fn an_empty_file_uploads() {
    let env = Env::new(1).await;
    env.accept_chunks().await;
    env.uploader().upload(env.params(b""), NoProgress).await.expect("empty file");
    assert_eq!(env.chunks_received().await, 1);
}
