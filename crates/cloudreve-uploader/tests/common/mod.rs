//! An API client and a mock Cloudreve server that accepts upload sessions.
#![allow(dead_code)]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use cloudreve_api::models::user::Token;
use cloudreve_api::{Client, ClientConfig};
use cloudreve_uploader::{
    NoSessionStore, ProgressCallback, ProgressUpdate, UploadParams, Uploader, UploaderConfig,
};
use wiremock::matchers::{method, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

pub struct NoProgress;
impl ProgressCallback for NoProgress {
    fn on_progress(&self, _: ProgressUpdate) {}
}

pub struct Env {
    pub server: MockServer,
    pub client: Arc<Client>,
    pub dir: tempfile::TempDir,
}

impl Env {
    /// A server that accepts upload sessions with 4-byte chunks, sent
    /// `concurrency` at a time.
    pub async fn new(concurrency: i64) -> Self {
        Self::with_session(&format!(
            r#""chunk_size":4,"storage_policy":{{"id":"p","name":"p","type":"local","max_size":0,"chunk_concurrency":{concurrency}}}"#
        ))
        .await
    }

    /// A server whose upload session answer also holds `fields` (JSON).
    pub async fn with_session(fields: &str) -> Self {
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
                r#"{{"code":0,"msg":"","data":{{"session_id":"s1","expires":9999999999,
                    "callback_secret":"","uri":"cloudreve://my/a.bin",{fields}}}}}"#
            )))
            .mount(&server)
            .await;
        Self { server, client: Arc::new(client), dir: tempfile::tempdir().unwrap() }
    }

    pub async fn answer_chunks(&self, times: Option<u64>, response: ResponseTemplate) {
        let mock = Mock::given(method("POST"))
            .and(path_regex("^/api/v4/file/upload/s1/[0-9]+$"))
            .respond_with(response);
        match times {
            Some(n) => mock.up_to_n_times(n).with_priority(1).mount(&self.server).await,
            None => mock.mount(&self.server).await,
        }
    }

    pub async fn accept_chunks(&self) {
        self.answer_chunks(None, ResponseTemplate::new(200).set_body_string(r#"{"code":0,"msg":""}"#)).await;
    }

    pub fn uploader(&self) -> Uploader {
        self.uploader_with(UploaderConfig {
            max_retries: 1,
            retry_base_delay: Duration::from_millis(5),
            ..Default::default()
        })
    }

    pub fn uploader_with(&self, config: UploaderConfig) -> Uploader {
        Uploader::new(self.client.clone(), Arc::new(NoSessionStore), config)
    }

    pub fn params(&self, content: &[u8]) -> UploadParams {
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

    pub async fn chunks_received(&self) -> usize {
        self.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.method.as_str() == "POST" && r.url.path().contains("/file/upload/s1/"))
            .count()
    }
}

