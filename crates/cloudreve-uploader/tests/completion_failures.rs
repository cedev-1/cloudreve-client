//! Every chunk is stored, but the storage provider does not assemble them:
//! the upload failed, and must leave nothing behind on the server, which
//! otherwise refuses the file's name until the session expires.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use cloudreve_uploader::{SessionStore, UploadSession, Uploader, UploaderConfig};
use common::{Env, NoProgress};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// The ids of the sessions in the database.
#[derive(Default)]
struct Sessions(Mutex<Vec<String>>);

impl SessionStore for Sessions {
    fn get_upload_session_by_path(&self, _path: &str) -> anyhow::Result<Option<UploadSession>> {
        Ok(None)
    }

    fn insert_upload_session(&self, session: &UploadSession) -> anyhow::Result<()> {
        self.0.lock().unwrap().push(session.id.clone());
        Ok(())
    }

    fn delete_upload_session(&self, id: &str) -> anyhow::Result<()> {
        self.0.lock().unwrap().retain(|known| known != id);
        Ok(())
    }
}

/// A server storing its files on OSS, which takes the one chunk and answers
/// `completion` when asked to assemble.
async fn env_completing_with(completion: ResponseTemplate) -> (Env, MockServer) {
    let storage = MockServer::start().await;
    Mock::given(method("PUT")).and(path("/chunk")).respond_with(ResponseTemplate::new(200)).mount(&storage).await;
    Mock::given(method("POST")).and(path("/complete")).respond_with(completion).mount(&storage).await;
    let url = storage.uri();
    let env = Env::with_session(&format!(
        r#""chunk_size":64,"upload_urls":["{url}/chunk"],"completeURL":"{url}/complete",
           "storage_policy":{{"id":"p","name":"p","type":"oss","max_size":0}}"#
    ))
    .await;
    Mock::given(method("DELETE"))
        .and(path("/api/v4/file/upload"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"code":0,"msg":""}"#))
        .mount(&env.server)
        .await;
    (env, storage)
}

async fn sessions_deleted(env: &Env) -> Vec<String> {
    let requests = env.server.received_requests().await.unwrap();
    requests
        .iter()
        .filter(|r| r.method.as_str() == "DELETE")
        .map(|r| serde_json::from_slice::<serde_json::Value>(&r.body).unwrap()["id"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn a_file_the_storage_does_not_assemble_leaves_no_session_behind() {
    let (env, _storage) = env_completing_with(ResponseTemplate::new(500)).await;
    let sessions = Arc::new(Sessions::default());
    let uploader = Uploader::new(env.client.clone(), sessions.clone(), UploaderConfig::default());

    uploader.upload(env.params(b"0123456789"), NoProgress).await.expect_err("it was never assembled");
    assert_eq!(sessions_deleted(&env).await, vec!["s1".to_string()]);
    assert!(sessions.0.lock().unwrap().is_empty(), "the session is still in the database");
}

#[tokio::test]
async fn an_upload_cancelled_while_the_storage_assembles_leaves_no_session_behind() {
    let (env, storage) = env_completing_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(30))).await;
    let sessions = Arc::new(Sessions::default());
    let uploader = Uploader::new(env.client.clone(), sessions.clone(), UploaderConfig::default());
    let params = env.params(b"0123456789");

    let cancel = async {
        while !storage.received_requests().await.unwrap().iter().any(|r| r.url.path() == "/complete") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        uploader.cancel();
    };
    let (uploaded, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(uploader.upload(params, NoProgress), cancel)
    })
    .await
    .expect("the cancel waited for the storage");
    uploaded.expect_err("cancelled");
    assert_eq!(sessions_deleted(&env).await, vec!["s1".to_string()]);
    assert!(sessions.0.lock().unwrap().is_empty(), "the session is still in the database");
}

#[tokio::test]
async fn an_assembled_file_keeps_its_session_on_the_server() {
    let (env, _storage) = env_completing_with(ResponseTemplate::new(200)).await;
    let sessions = Arc::new(Sessions::default());
    let uploader = Uploader::new(env.client.clone(), sessions.clone(), UploaderConfig::default());

    uploader.upload(env.params(b"0123456789"), NoProgress).await.expect("uploaded");
    assert_eq!(sessions_deleted(&env).await, Vec::<String>::new());
    assert!(sessions.0.lock().unwrap().is_empty());
}
