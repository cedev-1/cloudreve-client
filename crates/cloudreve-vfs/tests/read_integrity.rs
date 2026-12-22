//! What a read returns is the file's content or an error, never anything
//! else: not an error page served with a 200, not another range, not a
//! block with bytes missing in the middle.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use cloudreve_vfs::tree::NodeId;
use cloudreve_vfs::vfs::{Vfs, DEFAULT_CACHE_MAX_BYTES};
use common::{remote_file, VfsTestEnv};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, Request, ResponseTemplate};

const MIB: usize = 1024 * 1024;
/// What Cloudreve answers, with status 200, to an expired signed link.
const EXPIRED: &[u8] = br#"{"code":40001,"msg":"signature expired"}"#;

fn body(len: usize) -> Vec<u8> {
    (0..=250u8).cycle().take(len).collect()
}

fn vfs_on(env: &VfsTestEnv) -> Arc<Vfs> {
    let (vfs, _rx) = Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES).unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(50));
    Arc::new(vfs)
}

async fn node_of(vfs: &Vfs, name: &str) -> NodeId {
    vfs.lookup(vfs.tree().root(), name).await.unwrap().expect("listed").0
}

/// Answers every download of `name` with `response`.
async fn answer_downloads(env: &VfsTestEnv, name: &str, response: ResponseTemplate) {
    Mock::given(method("GET"))
        .and(path(format!("/vfs-download/{name}")))
        .respond_with(response)
        .with_priority(1)
        .mount(&env.server)
        .await;
}

/// Points every signed link at a bare TCP server that answers each request
/// with `answer` verbatim, then holds the connection open for `hold`.
/// Returns how many requests it got.
async fn raw_download_server(env: &VfsTestEnv, answer: Vec<u8>, hold: Duration) -> Arc<AtomicUsize> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/blob", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let counted = hits.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            counted.fetch_add(1, Ordering::SeqCst);
            let answer = answer.clone();
            tokio::spawn(async move {
                let mut request = [0u8; 4096];
                let _ = socket.read(&mut request).await;
                let _ = socket.write_all(&answer).await;
                tokio::time::sleep(hold).await;
            });
        }
    });
    hand_out_link(env, &url).await;
    hits
}

/// The server hands out `url` for every download.
async fn hand_out_link(env: &VfsTestEnv, url: &str) {
    Mock::given(method("POST"))
        .and(path("/api/v4/file/url"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "code": 0, "msg": "",
            "data": { "urls": [{ "url": url }], "expires": "2099-01-01T00:00:00Z" },
        })))
        .with_priority(1)
        .mount(&env.server)
        .await;
}

#[tokio::test]
async fn an_error_page_is_never_file_content_nor_uploaded() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("doc.bin", 3 * MIB as i64, "e1")]).await;
    env.ignore_range_requests("doc.bin", EXPIRED).await;
    let vfs = vfs_on(&env);
    let h = vfs.open(node_of(&vfs, "doc.bin").await).await.unwrap();

    let read = vfs.read(h, 0, 64).await;
    assert!(read.is_err(), "the server's error was served as content: {read:?}");
    assert_eq!(env.file_url_request_count("doc.bin"), 2, "one link, refreshed once");
    assert!(vfs.write(h, 0, b"X").await.is_err(), "nothing honest to start the edit from");
    vfs.close(h).await.unwrap();
    vfs.wait_for_writeback_idle().await;

    assert_eq!(env.uploaded_content("doc.bin"), None);
    assert_eq!(vfs.unsynced_file_count().await, 0);
}

#[tokio::test]
async fn an_expired_link_answered_with_a_200_is_refreshed_once_and_the_file_read() {
    let env = VfsTestEnv::new().await;
    let content = body(2 * MIB + 77);
    env.add_remote_file("doc.bin", content.clone(), "e1").await;
    Mock::given(method("GET"))
        .and(path("/vfs-download/doc.bin"))
        .and(query_param("v", "1"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(EXPIRED))
        .with_priority(1)
        .mount(&env.server)
        .await;
    let vfs = vfs_on(&env);
    let h = vfs.open(node_of(&vfs, "doc.bin").await).await.unwrap();

    let read = vfs.read(h, MIB as u64 - 10, 500).await.unwrap();

    assert_eq!(read.as_ref(), &content[MIB - 10..MIB + 490]);
    assert_eq!(env.file_url_request_count("doc.bin"), 2);
}

/// The same, from a server that gives no `Content-Length`: only counting
/// the bytes tells an error page from the file.
#[tokio::test]
async fn an_error_page_without_a_length_is_not_file_content() {
    let env = VfsTestEnv::new().await;
    env.set_remote_files(vec![remote_file("doc.bin", 5000, "e1")]).await;
    let mut answer = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n".to_vec();
    answer.extend_from_slice(EXPIRED);
    raw_download_server(&env, answer, Duration::ZERO).await;
    let vfs = vfs_on(&env);
    let h = vfs.open(node_of(&vfs, "doc.bin").await).await.unwrap();

    let read = vfs.read(h, 0, 20).await;

    assert!(read.is_err(), "got {read:?}");
}

/// And the reverse: no `Content-Length`, but it is the whole file.
#[tokio::test]
async fn a_whole_file_without_a_length_is_read() {
    let env = VfsTestEnv::new().await;
    let content = body(5000);
    env.set_remote_files(vec![remote_file("doc.bin", 5000, "e1")]).await;
    let mut answer = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".to_vec();
    answer.extend_from_slice(&content);
    raw_download_server(&env, answer, Duration::ZERO).await;
    let vfs = vfs_on(&env);
    let h = vfs.open(node_of(&vfs, "doc.bin").await).await.unwrap();

    assert_eq!(vfs.read(h, 100, 20).await.unwrap().as_ref(), &content[100..120]);
}

#[tokio::test]
async fn a_partial_answer_for_another_range_is_refused() {
    let env = VfsTestEnv::new().await;
    let content = body(3 * MIB);
    env.set_remote_files(vec![remote_file("doc.bin", content.len() as i64, "e1")]).await;
    // Whatever is asked, the first block comes back.
    answer_downloads(
        &env,
        "doc.bin",
        ResponseTemplate::new(206)
            .insert_header("Content-Range", format!("bytes 0-{}/{}", MIB - 1, content.len()))
            .set_body_bytes(content[..MIB].to_vec()),
    )
    .await;
    let vfs = vfs_on(&env);
    let h = vfs.open(node_of(&vfs, "doc.bin").await).await.unwrap();

    let read = vfs.read(h, 2 * MIB as u64, 64).await;

    assert!(read.is_err(), "the head of the file was served as its third block");
}

/// The second of three blocks comes back short: what follows must not slide
/// down to fill the gap.
#[tokio::test]
async fn bytes_missing_in_the_middle_are_an_error_not_a_shift() {
    let env = VfsTestEnv::new().await;
    let content = body(3 * MIB);
    env.set_remote_files(vec![remote_file("doc.bin", content.len() as i64, "e1")]).await;
    let served = content.clone();
    Mock::given(method("GET"))
        .and(path("/vfs-download/doc.bin"))
        .respond_with(move |req: &Request| {
            let range = req.headers.get("Range").unwrap().to_str().unwrap().to_string();
            let (a, b) = range.trim_start_matches("bytes=").split_once('-').unwrap();
            let (a, b): (usize, usize) = (a.parse().unwrap(), b.parse().unwrap());
            let sent = if (a..=b).contains(&(MIB + MIB / 2)) { (b + 1).min(MIB + MIB / 2) } else { b + 1 };
            ResponseTemplate::new(206)
                .insert_header("Content-Range", format!("bytes {a}-{b}/{}", served.len()))
                .set_body_bytes(served[a..sent].to_vec())
        })
        .with_priority(1)
        .mount(&env.server)
        .await;
    let vfs = vfs_on(&env);
    let h = vfs.open(node_of(&vfs, "doc.bin").await).await.unwrap();
    // The third block is already cached.
    vfs.read(h, 2 * MIB as u64, 64).await.unwrap();

    let read = vfs.read(h, MIB as u64, 2 * MIB as u32).await;

    assert!(read.is_err(), "got {} bytes with a hole in them", read.unwrap().len());
}

/// The tree believes 5000 bytes, the server holds 3000 (or 7000) under the
/// same version: the read fails, and the next open knows the real size.
#[tokio::test]
async fn a_size_that_changed_on_the_server_heals_at_the_next_open() {
    for real in [3000usize, 7000] {
        let env = VfsTestEnv::new().await;
        let content = body(real);
        env.set_remote_files(vec![remote_file("log.txt", 5000, "e1")]).await;
        env.serve_file_content("log.txt", &content).await;
        let vfs = vfs_on(&env);
        let node = node_of(&vfs, "log.txt").await;
        env.set_remote_files(vec![remote_file("log.txt", real as i64, "e1")]).await;

        let h = vfs.open(node).await.unwrap();
        let read = vfs.read(h, 0, 8192).await;
        assert!(read.is_err(), "a {real}-byte file read as a 5000-byte one");
        vfs.close(h).await.unwrap();

        let h = vfs.open(node).await.unwrap();
        assert_eq!(vfs.read(h, 0, 8192).await.unwrap().as_ref(), &content[..]);
        vfs.close(h).await.unwrap();
    }
}

/// A first write starts from the file's whole content: one that comes back
/// shorter than announced must not become the base of an upload.
#[tokio::test]
async fn an_edit_never_starts_from_a_truncated_copy() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("sheet.xlsx", 3 * MIB as i64, "e1")]).await;
    env.serve_file_content("sheet.xlsx", &body(2 * MIB)).await;
    let vfs = vfs_on(&env);
    let h = vfs.open(node_of(&vfs, "sheet.xlsx").await).await.unwrap();

    assert!(vfs.write(h, 10, b"edit").await.is_err());
    vfs.close(h).await.unwrap();
    vfs.wait_for_writeback_idle().await;

    assert_eq!(vfs.unsynced_file_count().await, 0, "a draft was made of a truncated copy");
    assert_eq!(env.uploaded_content("sheet.xlsx"), None);
    let left: Vec<_> = std::fs::read_dir(env.cache_dir().join("tmp")).unwrap().collect();
    assert!(left.is_empty(), "the partial copy was left on disk: {left:?}");
}

/// A server that accepts the connection and then goes silent, before or in
/// the middle of its answer: the read ends with an error, in bounded time.
#[tokio::test]
async fn a_download_that_stalls_ends_with_an_error_and_frees_the_file() {
    let half = [b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-4999/5000\r\nContent-Length: 5000\r\n\r\n".to_vec(), body(1200)].concat();
    for answer in [Vec::new(), half] {
        let env = VfsTestEnv::new().await;
        env.expect_namespace_ops().await;
        env.set_remote_files(vec![remote_file("movie.mkv", 5000, "e1")]).await;
        let hits = raw_download_server(&env, answer, Duration::from_secs(600)).await;
        let (mut vfs, _rx) =
            Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES).unwrap();
        vfs.set_download_stall_timeout_for_tests(Duration::from_millis(200));
        let h = vfs.open(node_of(&vfs, "movie.mkv").await).await.unwrap();

        let read = tokio::time::timeout(Duration::from_secs(10), vfs.read(h, 0, 100)).await;

        assert!(read.expect("the read hangs with the server").is_err());
        assert_eq!(hits.load(Ordering::SeqCst), 3, "a stall is retried like any transient failure");
        vfs.close(h).await.unwrap();
        vfs.unlink(vfs.tree().root(), "movie.mkv").await.expect("nothing holds the file any more");
    }
}

/// A slow but steady download longer than the stall timeout is no stall.
#[tokio::test]
async fn a_slow_download_that_keeps_coming_is_not_cut() {
    let env = VfsTestEnv::new().await;
    let content = body(4000);
    env.set_remote_files(vec![remote_file("movie.mkv", 4000, "e1")]).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/blob", listener.local_addr().unwrap());
    let sent = content.clone();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = [0u8; 4096];
        let _ = socket.read(&mut request).await;
        socket
            .write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3999/4000\r\nContent-Length: 4000\r\n\r\n")
            .await
            .unwrap();
        for part in sent.chunks(400) {
            tokio::time::sleep(Duration::from_millis(150)).await;
            socket.write_all(part).await.unwrap();
        }
    });
    hand_out_link(&env, &url).await;
    let (mut vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES).unwrap();
    vfs.set_download_stall_timeout_for_tests(Duration::from_millis(1000));
    let h = vfs.open(node_of(&vfs, "movie.mkv").await).await.unwrap();

    assert_eq!(vfs.read(h, 0, 4000).await.unwrap().as_ref(), &content[..]);
}
