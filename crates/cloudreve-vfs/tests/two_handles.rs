//! Two handles on one file (FUSE keeps one per open(2): an editor and a
//! preview, or an app that opens its document twice). Closing one used to
//! arm the upload while the other still wrote: the upload removed the
//! draft, and the next write through the other handle started a fresh
//! draft from the server's copy — losing the first handle's bytes, or
//! zero-filling them for a never-uploaded file.

mod common;

use std::time::Duration;

use cloudreve_vfs::vfs::{Vfs, VfsEvent, DEFAULT_CACHE_MAX_BYTES};
use cloudreve_vfs::writeback::DraftState;
use common::{remote_file, uri_of, VfsTestEnv};

#[tokio::test]
async fn closing_one_of_two_handles_does_not_upload_under_the_other() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("a.txt", 10, "e1")]).await;
    env.serve_file_content("a.txt", b"0123456789").await;
    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));
    let root = vfs.tree().root();
    let node = vfs.lookup(root, "a.txt").await.unwrap().unwrap().0;

    let h1 = vfs.open(node).await.unwrap();
    let h2 = vfs.open(node).await.unwrap();
    vfs.write(h1, 0, b"AAAA").await.unwrap();
    vfs.close(h1).await.unwrap();
    // Well past the debounce: an upload armed by that close would land now.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(env.upload_session_count(), 0, "uploaded while another handle was still open");

    vfs.write(h2, 4, b"BBBB").await.unwrap();
    vfs.close(h2).await.unwrap();
    vfs.wait_for_writeback_idle().await;
    assert_eq!(env.uploaded_content("a.txt").as_deref(), Some(&b"AAAABBBB89"[..]));
}

/// The upload lands while the file is still open (a retry sweep, an idle
/// flush): the app holding it goes on reading and writing as if nothing
/// happened, on top of what was uploaded.
#[tokio::test]
async fn a_file_stays_writable_through_a_handle_kept_open_across_its_upload() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![]).await;
    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    let root = vfs.tree().root();
    let (node, h1) = vfs.create(root, "new.txt").await.unwrap();
    vfs.write(h1, 0, b"hello").await.unwrap();
    let h2 = vfs.open(node).await.unwrap();

    // The draft gets uploaded while both stay open.
    vfs.set_draft_state_for_tests(&uri_of("new.txt"), DraftState::Pending).await.unwrap();
    vfs.retry_pending_uploads().await;
    vfs.wait_for_writeback_idle().await;
    assert_eq!(env.uploaded_content("new.txt").as_deref(), Some(&b"hello"[..]));

    vfs.write(h2, 5, b" world").await.expect("still open for writing");
    assert_eq!(vfs.read(h1, 0, 100).await.unwrap().as_ref(), b"hello world");
    vfs.truncate(h2, 7).await.expect("still open for writing");
    vfs.close(h1).await.unwrap();
    vfs.close(h2).await.unwrap();
    vfs.wait_for_writeback_idle().await;
    assert_eq!(env.uploaded_content("new.txt").as_deref(), Some(&b"hello w"[..]));
    assert_eq!(env.uploaded_names(), vec!["new.txt".to_string()], "a conflict copy of our own upload");
}

/// An app that keeps its document open (LibreOffice on Linux) must not keep
/// its edits off the server until it quits.
#[tokio::test]
async fn edits_to_a_file_never_closed_are_uploaded_once_left_alone() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("a.txt", 10, "e1")]).await;
    env.serve_file_content("a.txt", b"0123456789").await;
    let (vfs, mut rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_idle_flush_for_tests(Duration::from_millis(400));
    let node = vfs.lookup(vfs.tree().root(), "a.txt").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap();

    // Written steadily: not the moment.
    for i in 0..8 {
        vfs.write(h, i, b"A").await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(env.upload_session_count(), 0, "uploaded in the middle of a save");

    // Twice: the second one builds on the first, it does not conflict.
    for (offset, byte, expected) in [(8, b"B", b"AAAAAAAAB9"), (9, b"C", b"AAAAAAAABC")] {
        vfs.write(h, offset, byte).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while env.uploaded_content("a.txt").as_deref() != Some(&expected[..]) {
            assert!(tokio::time::Instant::now() < deadline, "the edits stay local while the file is open");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        vfs.wait_for_writeback_idle().await;
    }
    // Nothing new: nothing sent, however long it stays open.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    vfs.close(h).await.unwrap();
    vfs.wait_for_writeback_idle().await;
    assert_eq!(env.upload_session_count(), 2);
    while let Ok(event) = rx.try_recv() {
        assert!(!matches!(event, VfsEvent::ConflictSaved { .. }), "{event:?}");
    }
}

/// Someone else changed the file: one conflict copy when the edits first go
/// up, one more for what was written after it — not one per idle flush.
#[tokio::test]
async fn a_conflicting_file_kept_open_does_not_pile_up_copies() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("a.txt", 10, "e1")]).await;
    env.serve_file_content("a.txt", b"0123456789").await;
    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_idle_flush_for_tests(Duration::from_millis(100));
    vfs.set_debounce_for_tests(Duration::from_millis(20));
    let node = vfs.lookup(vfs.tree().root(), "a.txt").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap();
    vfs.write(h, 0, b"mine").await.unwrap();
    env.set_remote_etag("a.txt", "e2").await;
    for i in 4..9 {
        tokio::time::sleep(Duration::from_millis(400)).await;
        vfs.write(h, i, b"+").await.unwrap();
        assert_eq!(vfs.read(h, 0, 4).await.unwrap().as_ref(), b"mine");
    }
    vfs.close(h).await.unwrap();
    vfs.wait_for_writeback_idle().await;
    let mut names = env.uploaded_names();
    names.sort();
    assert_eq!(names.len(), 2, "{names:?}");
    // "... 2.txt" sorts first.
    assert_eq!(env.uploaded_content(&names[0]).as_deref(), Some(&b"mine+++++9"[..]), "{names:?}");
    assert_eq!(env.remote_entry(&uri_of("a.txt")).unwrap().1, "e2");
}

/// The app quits with an uploaded document still open: nothing to send
/// again at the next launch.
#[tokio::test]
async fn an_uploaded_file_left_open_at_quit_is_not_uploaded_again() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![]).await;
    let open = || {
        let (vfs, _rx) =
            Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
                .unwrap();
        vfs.set_idle_flush_for_tests(Duration::from_millis(100));
        vfs
    };
    {
        let vfs = open();
        let (_, h) = vfs.create(vfs.tree().root(), "doc.txt").await.unwrap();
        vfs.write(h, 0, b"all said").await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while vfs.unsynced_file_count().await > 0 {
            assert!(tokio::time::Instant::now() < deadline, "never uploaded");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        vfs.shutdown();
    }
    let vfs = open();
    vfs.wait_for_writeback_idle().await;
    assert_eq!(env.upload_session_count(), 1);
    assert_eq!(vfs.unsynced_file_count().await, 0);
}
