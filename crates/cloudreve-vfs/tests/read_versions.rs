//! NFS has no open files: one app reading one file is a series of
//! independent READs. They must still add up to one version of the file.

mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use cloudreve_api::models::explorer::FileURLService;
use cloudreve_vfs::nfs::VfsNfs;
use cloudreve_vfs::vfs::{Vfs, DEFAULT_CACHE_MAX_BYTES};
use common::{remote_file, uri_of, VfsTestEnv, REMOTE_BASE};
use nfs3_server::nfs3_types::nfs3::stable_how;
use nfs3_server::vfs::{FileHandleU64, NfsFileSystem, NfsReadFileSystem};
use serde_json::json;
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, Request, ResponseTemplate};

const MIB: usize = 1024 * 1024;

struct Fixture {
    env: VfsTestEnv,
    vfs: Arc<Vfs>,
    fs: VfsNfs,
    file: FileHandleU64,
}

/// A mounted-like drive holding `movie.mkv` at version `v1`, on a server
/// that keeps every one of `versions` downloadable (etag, content).
async fn drive_with(versions: Vec<(&str, Vec<u8>)>) -> Fixture {
    let env = VfsTestEnv::new().await;
    let versions: HashMap<String, Vec<u8>> = versions.into_iter().map(|(etag, c)| (etag.to_string(), c)).collect();
    env.set_remote_files(vec![remote_file("movie.mkv", versions["v1"].len() as i64, "v1")]).await;
    let base = env.server.uri();
    Mock::given(method("POST"))
        .and(path("/api/v4/file/url"))
        .respond_with(move |req: &Request| {
            let request: FileURLService = req.body_json().unwrap();
            let url = format!("{base}/version/{}", request.entity.expect("the version is always asked for"));
            ResponseTemplate::new(200).set_body_json(json!({
                "code": 0, "msg": "",
                "data": { "urls": [{ "url": url }], "expires": "2099-01-01T00:00:00Z" },
            }))
        })
        .with_priority(1)
        .mount(&env.server)
        .await;
    Mock::given(method("GET"))
        .and(path_regex("^/version/.+$"))
        .respond_with(move |req: &Request| {
            let content = &versions[req.url.path().rsplit('/').next().unwrap()];
            let range = req.headers.get("Range").unwrap().to_str().unwrap().to_string();
            let (a, b) = range.trim_start_matches("bytes=").split_once('-').unwrap();
            let (a, b): (usize, usize) = (a.parse().unwrap(), b.parse().unwrap());
            ResponseTemplate::new(206)
                .insert_header("Content-Range", format!("bytes {a}-{b}/{}", content.len()))
                .set_body_bytes(content[a..=b].to_vec())
        })
        .mount(&env.server)
        .await;

    let (vfs, _rx) = Vfs::new(env.client(), REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES).unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));
    let vfs = Arc::new(vfs);
    let (node, _) = vfs.lookup(vfs.tree().root(), "movie.mkv").await.unwrap().unwrap();
    Fixture { env, fs: VfsNfs::new(vfs.clone()), vfs, file: FileHandleU64::new(node.0) }
}

impl Fixture {
    /// The server now holds version `etag`, `size` bytes, and says so.
    async fn replaced_remotely(&self, etag: &str, size: usize) {
        self.env.set_remote_files(vec![remote_file("movie.mkv", size as i64, etag)]).await;
        self.vfs.remote_changed(&uri_of("movie.mkv")).await;
    }

    async fn read_block(&self, block: usize) -> (Vec<u8>, bool) {
        self.fs.read(&self.file, (block * MIB) as u64, MIB as u32).await.expect("READ")
    }

    async fn links_requested(&self) -> usize {
        let requests = self.env.server.received_requests().await.unwrap();
        requests.iter().filter(|r| r.url.path() == "/api/v4/file/url").count()
    }
}

#[tokio::test]
async fn a_file_replaced_during_a_read_is_read_to_its_end_in_the_version_it_was_started_in() {
    // Long enough that the end is in no cache when the file is replaced.
    let f = drive_with(vec![("v1", vec![1; 12 * MIB]), ("v2", vec![2; 14 * MIB])]).await;
    let mut copy = f.read_block(0).await.0;
    copy.extend(f.read_block(1).await.0);

    f.replaced_remotely("v2", 14 * MIB).await;
    let mut ended = false;
    for block in 2..12 {
        let (data, eof) = f.read_block(block).await;
        copy.extend(data);
        ended = eof;
    }

    assert!(ended, "the end of the version being read was not reported");
    assert_eq!(copy.len(), 12 * MIB);
    assert!(copy.iter().all(|b| *b == 1), "two versions were spliced together");
    // The client, told of the new size meanwhile, asks for more.
    assert_eq!(f.read_block(12).await, (Vec::new(), true));
}

#[tokio::test]
async fn whoever_starts_reading_after_the_replacement_gets_the_new_version() {
    let f = drive_with(vec![("v1", vec![1; 3 * MIB]), ("v2", vec![2; 3 * MIB])]).await;
    f.read_block(0).await;
    f.read_block(1).await;

    f.replaced_remotely("v2", 3 * MIB).await;

    for block in 0..3 {
        assert!(f.read_block(block).await.0.iter().all(|b| *b == 2), "block {block} is of the old version");
    }
}

/// The client cuts the file at its new size: serving the old version up to
/// there would pass a truncated copy for a whole one.
#[tokio::test]
async fn a_read_overtaken_by_a_shorter_version_fails_instead_of_being_cut() {
    let f = drive_with(vec![("v1", vec![1; 12 * MIB]), ("v2", vec![2; 7 * MIB])]).await;
    f.read_block(0).await;

    f.replaced_remotely("v2", 7 * MIB).await;

    assert!(f.fs.read(&f.file, MIB as u64, MIB as u32).await.is_err());
    assert_eq!(f.read_block(0).await.0, vec![2; MIB], "reading it again must give the new version");
}

#[tokio::test]
async fn a_change_saved_here_is_read_back_at_once() {
    let f = drive_with(vec![("v1", vec![1; 3 * MIB]), ("v2", vec![2; 3 * MIB])]).await;
    f.env.expect_uploads().await;
    f.read_block(0).await;

    f.fs.write(&f.file, MIB as u64, b"edited", stable_how::FILE_SYNC).await.expect("WRITE");
    assert_eq!(&f.read_block(1).await.0[..7], b"edited\x01");
    f.vfs.wait_for_writeback_idle().await;
    assert_eq!(f.vfs.unsynced_file_count().await, 0, "the edit was not uploaded");
    // The server files the upload as version v2.
    f.replaced_remotely("v2", 3 * MIB).await;

    assert!(f.read_block(1).await.0.iter().all(|b| *b == 2), "the version from before the edit came back");
}

#[tokio::test]
async fn reading_a_whole_file_asks_for_one_download_link() {
    let f = drive_with(vec![("v1", vec![1; 12 * MIB])]).await;

    for block in 0..12 {
        f.read_block(block).await;
    }

    assert_eq!(f.links_requested().await, 1);
}

#[tokio::test]
async fn a_file_just_read_can_be_renamed_and_deleted() {
    let f = drive_with(vec![("v1", vec![1; 3 * MIB])]).await;
    f.env.expect_namespace_ops().await;
    f.read_block(0).await;
    let root = f.vfs.tree().root();

    f.vfs.rename(root, "movie.mkv", root, "film.mkv").await.expect("a past read keeps the file busy");
    assert_eq!(f.read_block(1).await.0, vec![1; MIB]);
    f.vfs.unlink(root, "film.mkv").await.expect("a past read keeps the file busy");
}
