//! Folder listings that take time: many programs asking at once, a server
//! that stopped answering, and changes made while a listing is on its way.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use cloudreve_vfs::tree::{VfsTree, LISTING_TTL};
use cloudreve_vfs::vfs::{Vfs, DEFAULT_CACHE_MAX_BYTES};
use common::{remote_dir, remote_file, uri_of, VfsTestEnv, REMOTE_BASE};
use tokio::task::JoinHandle;
use wiremock::matchers::path;
use wiremock::{Mock, ResponseTemplate};

fn vfs_on(env: &VfsTestEnv) -> Arc<Vfs> {
    let (vfs, _rx) = Vfs::new(env.client(), REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES).unwrap();
    Arc::new(vfs)
}

async fn names(vfs: &Vfs) -> Vec<String> {
    let mut names: Vec<String> =
        vfs.readdir(vfs.tree().root()).await.unwrap().into_iter().map(|(_, a)| a.name).collect();
    names.sort();
    names
}

/// Lists the root in the background; returns once the server has the
/// request, i.e. once its answer is settled and only its delay runs.
async fn list_in_background(env: &VfsTestEnv, vfs: &Arc<Vfs>) -> JoinHandle<()> {
    let before = env.list_request_count();
    let vfs = vfs.clone();
    let listing = tokio::spawn(async move {
        vfs.readdir(vfs.tree().root()).await.unwrap();
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while env.list_request_count() == before {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the listing was never requested");
    listing
}

#[tokio::test]
async fn fifty_lookups_in_a_folder_not_listed_yet_cost_one_listing() {
    let env = VfsTestEnv::new().await;
    env.set_remote_files((0..50).map(|i| remote_file(&format!("IMG_{i}.jpg"), 10, &format!("e{i}"))).collect()).await;
    env.slow_down_listing("", Duration::from_millis(200));
    let tree = Arc::new(VfsTree::new(env.client(), REMOTE_BASE.into()));

    let lookups: Vec<_> = (0..50)
        .map(|i| {
            let tree = tree.clone();
            tokio::spawn(async move { tree.lookup(tree.root(), &format!("IMG_{i}.jpg")).await.unwrap() })
        })
        .collect();
    for lookup in lookups {
        assert!(lookup.await.unwrap().is_some());
    }

    assert_eq!(env.list_request_count(), 1);
}

#[tokio::test]
async fn a_failed_first_listing_fails_for_everyone_waiting_and_is_tried_again() {
    let env = VfsTestEnv::new().await;
    env.set_remote_files(vec![remote_file("a.txt", 1, "e1")]).await;
    Mock::given(path("/api/v4/file"))
        .respond_with(ResponseTemplate::new(503).set_delay(Duration::from_millis(100)))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&env.server)
        .await;
    let vfs = vfs_on(&env);
    let root = vfs.tree().root();

    let (a, b) = tokio::join!(vfs.readdir(root), vfs.readdir(root));

    assert!(a.is_err() && b.is_err(), "a folder that could not be listed is not an empty folder");
    assert_eq!(names(&vfs).await, vec!["a.txt"]);
}

/// Someone browsing a folder they already saw, the server slow or gone:
/// they get what is known, soon, and the fresh content once it arrives.
#[tokio::test]
async fn a_known_folder_is_shown_while_a_slow_server_lists_it_again() {
    let env = VfsTestEnv::new().await;
    env.set_remote_files(vec![remote_file("a.txt", 1, "e1")]).await;
    let vfs = vfs_on(&env);
    assert_eq!(names(&vfs).await, vec!["a.txt"]);
    env.set_remote_files(vec![remote_file("a.txt", 1, "e1"), remote_file("b.txt", 1, "e2")]).await;
    env.slow_down_listing("", Duration::from_millis(4000));
    tokio::time::sleep(LISTING_TTL + Duration::from_millis(100)).await;

    let asked = Instant::now();
    assert_eq!(names(&vfs).await, vec!["a.txt"]);
    let first = asked.elapsed();
    assert!(first < Duration::from_millis(2900), "waited {first:?}, longer than the kernel's timeout");
    // The next requests do not each wait again for the same answer.
    let asked = Instant::now();
    for _ in 0..10 {
        vfs.lookup(vfs.tree().root(), "a.txt").await.unwrap().unwrap();
    }
    assert!(asked.elapsed() < Duration::from_millis(500), "waited {:?}", asked.elapsed());

    tokio::time::sleep(Duration::from_millis(3500)).await;
    assert_eq!(names(&vfs).await, vec!["a.txt", "b.txt"], "the slow answer was thrown away");
    assert_eq!(env.list_request_count(), 2);
}

#[tokio::test]
async fn a_listing_older_than_a_rename_does_not_bring_the_old_name_back() {
    let env = VfsTestEnv::new().await;
    env.set_remote_files(vec![remote_file("draft.txt", 5, "e1"), remote_file("other.txt", 5, "e2")]).await;
    let vfs = vfs_on(&env);
    let root = vfs.tree().root();
    let (id, _) = vfs.lookup(root, "draft.txt").await.unwrap().unwrap();
    env.slow_down_listing("", Duration::from_millis(400));
    vfs.tree().invalidate_path(&uri_of("other.txt")).await;
    let listing = list_in_background(&env, &vfs).await;

    vfs.tree().rename_entry(root, "draft.txt", root, "final.txt").await;
    listing.await.unwrap();

    let attr = vfs.tree().getattr(id).await.unwrap().expect("the renamed file lost its identity");
    assert_eq!(attr.name, "final.txt");
    assert_eq!(names(&vfs).await, vec!["final.txt", "other.txt"]);
}

/// The answer is about the folder's old path: it is asked again.
#[tokio::test]
async fn a_folder_renamed_during_its_first_listing_is_listed_under_its_new_name() {
    let env = VfsTestEnv::new().await;
    env.set_remote_files(vec![remote_dir("Old")]).await;
    let photo = |dir: &str| {
        let mut photo = remote_file("photo.jpg", 5, "e1");
        photo["path"] = serde_json::json!(uri_of(&format!("{dir}/photo.jpg")));
        photo
    };
    env.set_remote_files_at("Old", vec![photo("Old")]).await;
    env.set_remote_files_at("New", vec![photo("New")]).await;
    env.slow_down_listing("Old", Duration::from_millis(400));
    let vfs = vfs_on(&env);
    let root = vfs.tree().root();
    let (dir, _) = vfs.lookup(root, "Old").await.unwrap().unwrap();
    let listing = tokio::spawn({
        let vfs = vfs.clone();
        async move { vfs.readdir(dir).await.unwrap() }
    });
    while env.list_request_count() < 2 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    vfs.tree().rename_entry(root, "Old", root, "New").await;

    let paths: Vec<String> = listing.await.unwrap().into_iter().map(|(_, a)| a.remote_path).collect();
    assert_eq!(paths, vec![uri_of("New/photo.jpg")]);
}

#[tokio::test]
async fn a_folder_made_during_a_listing_is_there_when_mkdir_returns() {
    let env = VfsTestEnv::new().await;
    env.expect_namespace_ops().await;
    env.set_remote_files(vec![remote_file("a.txt", 5, "e1")]).await;
    env.slow_down_listing("", Duration::from_millis(300));
    let vfs = vfs_on(&env);
    let listing = list_in_background(&env, &vfs).await;

    vfs.mkdir(vfs.tree().root(), "Photos").await.expect("mkdir relied on a listing older than the folder");
    listing.await.unwrap();

    assert_eq!(names(&vfs).await, vec!["Photos", "a.txt"]);
}

#[tokio::test]
async fn a_file_deleted_during_a_listing_stays_deleted() {
    let env = VfsTestEnv::new().await;
    env.expect_namespace_ops().await;
    env.set_remote_files(vec![remote_file("a.txt", 5, "e1"), remote_file("b.txt", 5, "e2")]).await;
    let vfs = vfs_on(&env);
    assert_eq!(names(&vfs).await.len(), 2);
    // Slower than a request on a known folder waits, so that the delete
    // goes through before the answer lands.
    env.slow_down_listing("", Duration::from_millis(3500));
    vfs.remote_changed(&uri_of("b.txt")).await;
    let listing = list_in_background(&env, &vfs).await;
    env.slow_down_listing("", Duration::ZERO);

    vfs.unlink(vfs.tree().root(), "a.txt").await.unwrap();
    assert_eq!(env.list_request_count(), 2, "the older listing landed before the delete: nothing was raced");
    listing.await.unwrap();

    assert_eq!(names(&vfs).await, vec!["b.txt"]);
}

/// A remote change announced (SSE) while an older listing is on its way.
#[tokio::test]
async fn a_remote_change_during_a_listing_is_seen_by_the_next_reader() {
    let env = VfsTestEnv::new().await;
    env.set_remote_files(vec![remote_file("a.txt", 5, "e1")]).await;
    env.slow_down_listing("", Duration::from_millis(300));
    let vfs = vfs_on(&env);
    let listing = list_in_background(&env, &vfs).await;

    env.set_remote_files(vec![remote_file("a.txt", 900, "e9")]).await;
    vfs.remote_changed(&uri_of("a.txt")).await;
    let (_, attr) = vfs.lookup(vfs.tree().root(), "a.txt").await.unwrap().unwrap();
    listing.await.unwrap();

    assert_eq!((attr.size, attr.etag.as_str()), (900, "e9"));
}

/// The connection to the server's events was lost and is back while an older
/// listing is on its way: that answer may predate what was missed.
#[tokio::test]
async fn changes_missed_during_a_listing_are_seen_by_the_next_reader() {
    let env = VfsTestEnv::new().await;
    env.set_remote_files(vec![remote_file("a.txt", 5, "e1")]).await;
    let vfs = vfs_on(&env);
    let (id, _) = vfs.lookup(vfs.tree().root(), "a.txt").await.unwrap().unwrap();
    env.slow_down_listing("", Duration::from_millis(300));
    vfs.remote_changed(REMOTE_BASE).await;
    let listing = list_in_background(&env, &vfs).await;

    env.set_remote_files(vec![remote_file("a.txt", 900, "e9"), remote_file("b.txt", 1, "e2")]).await;
    vfs.anything_may_have_changed().await;
    listing.await.unwrap();

    let attr = vfs.getattr(id).await.unwrap().unwrap();
    assert_eq!((attr.size, attr.etag.as_str()), (900, "e9"));
    assert_eq!(names(&vfs).await, vec!["a.txt", "b.txt"]);
}

/// A file uploaded while an older listing is on its way keeps the version
/// and size just uploaded.
#[tokio::test]
async fn a_listing_older_than_an_upload_does_not_undo_it() {
    let env = VfsTestEnv::new().await;
    env.set_remote_files(vec![remote_file("a.txt", 5, "e1")]).await;
    let vfs = vfs_on(&env);
    let (id, _) = vfs.lookup(vfs.tree().root(), "a.txt").await.unwrap().unwrap();
    env.slow_down_listing("", Duration::from_millis(300));
    vfs.tree().invalidate_path(REMOTE_BASE).await;
    let listing = list_in_background(&env, &vfs).await;

    vfs.tree().record_upload(&uri_of("a.txt"), 700, 1_790_000_000, "e2").await;
    listing.await.unwrap();

    let attr = vfs.tree().getattr(id).await.unwrap().unwrap();
    assert_eq!((attr.size, attr.etag.as_str()), (700, "e2"));
}

/// Changes landing one after the other (a big copy) never keep a reader
/// waiting for a moment of calm.
#[tokio::test]
async fn constant_changes_never_starve_a_listing() {
    let env = VfsTestEnv::new().await;
    env.set_remote_files(vec![remote_file("a.txt", 5, "e1")]).await;
    env.slow_down_listing("", Duration::from_millis(100));
    let vfs = vfs_on(&env);
    let busy = tokio::spawn({
        let vfs = vfs.clone();
        async move {
            for i in 0u64.. {
                vfs.tree().invalidate_path(&uri_of(&format!("upload-{i}.jpg"))).await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;

    let listed = tokio::time::timeout(Duration::from_secs(2), names(&vfs)).await;
    busy.abort();

    assert_eq!(listed.expect("the listing never ended"), vec!["a.txt"]);
}
