//! Losing the connection (train, plane, server down): what the user already
//! saw keeps working. Folders already browsed stay browsable and files
//! already opened stay readable from the cache; only content never
//! downloaded fails, and only when it is actually read.

mod common;

use std::time::Duration;

use cloudreve_vfs::tree::LISTING_TTL;
use cloudreve_vfs::vfs::{Vfs, DEFAULT_CACHE_MAX_BYTES};
use common::{remote_dir, remote_file, VfsTestEnv};
use wiremock::matchers::{any, method, path};
use wiremock::{Mock, ResponseTemplate};

/// From now on every listing and every download-URL request fails, like a
/// server that cannot be reached.
async fn go_offline(env: &VfsTestEnv) {
    Mock::given(method("GET"))
        .and(path("/api/v4/file"))
        .respond_with(ResponseTemplate::new(503))
        .with_priority(1)
        .mount(&env.server)
        .await;
    env.fail_next_file_url_requests(1_000);
}

#[tokio::test]
async fn files_already_opened_stay_readable_offline_and_folders_stay_browsable() {
    let env = VfsTestEnv::new().await;
    let report = b"quarterly report, final".to_vec();
    env.set_remote_files(vec![
        remote_dir("Work"),
        remote_file("report.txt", report.len() as i64, "e1"),
        remote_file("never-opened.txt", 5, "e2"),
    ])
    .await;
    env.serve_file_content("report.txt", &report).await;
    env.serve_file_content("never-opened.txt", b"later").await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    let root = vfs.tree().root();
    assert_eq!(vfs.readdir(root).await.unwrap().len(), 3);
    let (id, _) = vfs.lookup(root, "report.txt").await.unwrap().unwrap();
    let h = vfs.open(id).await.unwrap();
    assert_eq!(vfs.read(h, 0, 4096).await.unwrap().as_ref(), &report[..]);
    vfs.close(h).await.unwrap();
    env.wait_for_downloads_to_settle().await;

    go_offline(&env).await;
    // Past the listing cache: every listing would now hit the network.
    tokio::time::sleep(LISTING_TTL + Duration::from_millis(300)).await;

    let names: Vec<String> = vfs.readdir(root).await.expect("the folder must still list offline")
        .into_iter().map(|(_, a)| a.name).collect();
    assert_eq!(names.len(), 3, "listed offline: {names:?}");

    let (id, _) = vfs.lookup(root, "report.txt").await.expect("lookup offline").expect("still there");
    let h = vfs.open(id).await.expect("a file already downloaded must open offline");
    assert_eq!(vfs.read(h, 0, 4096).await.expect("read from the cache").as_ref(), &report[..]);
    vfs.close(h).await.unwrap();

    // Never downloaded: there is nothing to show. It may open, but reading
    // it fails (the app shows an error) — it never returns wrong bytes.
    let (id, _) = vfs.lookup(root, "never-opened.txt").await.unwrap().unwrap();
    if let Ok(h) = vfs.open(id).await {
        assert!(vfs.read(h, 0, 4096).await.is_err(), "no bytes can come from nowhere");
        vfs.close(h).await.unwrap();
    }
}

/// From now on the server accepts every request and never answers, like a
/// network that silently drops packets.
async fn go_silent(env: &VfsTestEnv) {
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(600)))
        .with_priority(1)
        .mount(&env.server)
        .await;
}

#[tokio::test]
async fn a_cached_file_opens_at_once_when_the_network_goes_silent() {
    let env = VfsTestEnv::new().await;
    let report = b"quarterly report, final".to_vec();
    env.add_remote_file("report.txt", report.clone(), "e1").await;
    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES).unwrap();
    let (id, _) = vfs.lookup(vfs.tree().root(), "report.txt").await.unwrap().unwrap();
    let h = vfs.open(id).await.unwrap();
    vfs.read(h, 0, 4096).await.unwrap();
    vfs.close(h).await.unwrap();

    go_silent(&env).await;
    let reopened = tokio::time::timeout(Duration::from_secs(1), async {
        let h = vfs.open(id).await.unwrap();
        vfs.read(h, 0, 4096).await.unwrap()
    })
    .await;

    assert_eq!(reopened.expect("a cached file waited for the network").as_ref(), &report[..]);
}

/// Reads and the readahead behind them share one link per open file.
#[tokio::test]
async fn an_open_file_asks_for_its_download_link_once_and_only_when_it_downloads() {
    let env = VfsTestEnv::new().await;
    let content: Vec<u8> = (0..=250u8).cycle().take(8 * 1024 * 1024).collect();
    env.add_remote_file("movie.mkv", content.clone(), "e1").await;
    env.slow_down_downloads("movie.mkv", Duration::from_millis(50));
    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES).unwrap();
    let (id, _) = vfs.lookup(vfs.tree().root(), "movie.mkv").await.unwrap().unwrap();

    let h = vfs.open(id).await.unwrap();
    assert_eq!(env.file_url_request_count("movie.mkv"), 0, "nothing is downloaded yet");
    let mib = 1024 * 1024u64;
    let (a, b, c) = tokio::join!(vfs.read(h, 0, 100), vfs.read(h, 3 * mib, 100), vfs.read(h, 6 * mib, 100));
    env.wait_for_downloads_to_settle().await;

    for (read, at) in [(a, 0), (b, 3 * mib as usize), (c, 6 * mib as usize)] {
        assert_eq!(read.unwrap().as_ref(), &content[at..at + 100]);
    }
    assert_eq!(env.file_url_request_count("movie.mkv"), 1);
}
