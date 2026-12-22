//! A mirrored file is only ever replaced by its real content, fetched from
//! wherever the server says it is stored.

mod common;

use std::time::Duration;

use cloudreve_sync::inventory::TaskStatus;
use common::{TestEnv, remote_file};
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Call it before mounting any other mock on the server: it resets them.
///
/// The server lists `name` (`size` bytes, version `etag`) and hands out
/// `url` to download it.
async fn list_with_link(env: &TestEnv, name: &str, size: i64, etag: &str, url: &str) {
    let file = remote_file(name, size, etag);
    env.set_remote_files(vec![file.clone()]).await;
    Mock::given(method("GET"))
        .and(path("/api/v4/file/info"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "code": 0, "msg": "", "data": file })))
        .mount(&env.server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/v4/file/url"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "code": 0, "msg": "",
            "data": { "urls": [{ "url": url }], "expires": "2099-01-01T00:00:00Z" },
        })))
        .mount(&env.server)
        .await;
}

async fn wait_for_download(env: &TestEnv) -> TaskStatus {
    for _ in 0..200 {
        if let Some(task) = env
            .tasks_of_type("download")
            .into_iter()
            .find(|t| matches!(t.status, TaskStatus::Completed | TaskStatus::Failed))
        {
            return task.status;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the download never ended: {:?}", env.tasks_of_type("download"));
}

#[tokio::test]
async fn a_file_on_another_storage_is_downloaded_from_there_without_our_credentials() {
    let env = TestEnv::new().await;
    let storage = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/bucket/report.txt"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"hello".to_vec()))
        .mount(&storage)
        .await;
    let url = format!("{}/bucket/report.txt?X-Amz-Signature=0f3c", storage.uri());
    list_with_link(&env, "report.txt", 5, "etag-1", &url).await;

    env.full_sync().await.expect("full sync");
    let status = wait_for_download(&env).await;

    assert_eq!(status, TaskStatus::Completed);
    assert_eq!(std::fs::read(env.local_path("report.txt")).unwrap(), b"hello");
    let requests = storage.received_requests().await.unwrap();
    assert_eq!(requests[0].url.query(), Some("X-Amz-Signature=0f3c"), "the signed link was altered");
    assert!(!requests[0].headers.contains_key("authorization"), "our token was sent to a third party");
}

#[tokio::test]
async fn a_link_to_the_servers_internal_address_is_fetched_where_we_reached_it() {
    let env = TestEnv::new().await;
    list_with_link(&env, "report.txt", 5, "etag-1", "http://cloudreve.internal:5212/api/v4/file/content/xKv/0/report.txt?sign=s").await;
    Mock::given(method("GET"))
        .and(path("/api/v4/file/content/xKv/0/report.txt"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"hello".to_vec()))
        .mount(&env.server)
        .await;

    env.full_sync().await.expect("full sync");

    assert_eq!(wait_for_download(&env).await, TaskStatus::Completed);
    assert_eq!(std::fs::read(env.local_path("report.txt")).unwrap(), b"hello");
}

/// Cloudreve reports an expired link with a 200 and a JSON body.
#[tokio::test]
async fn an_error_page_never_replaces_the_local_file() {
    let env = TestEnv::new().await;
    env.write_local("report.txt", b"the version synced last week");
    env.track_synced("report.txt", "etag-1");
    list_with_link(&env, "report.txt", 1200, "etag-2", &format!("{}/blob/report.txt", env.server.uri())).await;
    Mock::given(method("GET"))
        .and(path("/blob/report.txt"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(br#"{"code":40001,"msg":"signature expired"}"#.to_vec()))
        .mount(&env.server)
        .await;

    env.full_sync().await.expect("full sync");

    assert_eq!(wait_for_download(&env).await, TaskStatus::Failed);
    assert_eq!(std::fs::read(env.local_path("report.txt")).unwrap(), b"the version synced last week");
    let names: Vec<_> = std::fs::read_dir(env.local_path("")).unwrap().map(|e| e.unwrap().file_name()).collect();
    assert_eq!(names, vec!["report.txt"], "a partial download was left behind");
}
