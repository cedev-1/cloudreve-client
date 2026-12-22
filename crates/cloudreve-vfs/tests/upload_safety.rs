//! A local write is dropped only once the server provably has it: refused
//! chunks, a truncated upload, a server that cannot confirm.

mod common;

use std::sync::Arc;
use std::time::Duration;

use cloudreve_vfs::vfs::{CreatePauseHook, Vfs, VfsEvent, DEFAULT_CACHE_MAX_BYTES};
use cloudreve_vfs::writeback::{fsync_syncer, DraftState, Durable, Syncer};
use common::{remote_file, uri_of, VfsTestEnv};
use tokio::sync::mpsc::UnboundedReceiver;
use wiremock::matchers::{method, path};
use wiremock::{Mock, ResponseTemplate};

fn open_vfs(env: &VfsTestEnv) -> (Arc<Vfs>, UnboundedReceiver<VfsEvent>) {
    let (vfs, rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES).unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));
    vfs.set_retry_backoff_for_tests([Duration::from_millis(5), Duration::from_millis(5)]);
    (Arc::new(vfs), rx)
}

/// Creates `name` with `content` and closes it.
async fn save_new(vfs: &Vfs, name: &str, content: &[u8]) {
    let (_, h) = vfs.create(vfs.tree().root(), name).await.unwrap();
    vfs.write(h, 0, content).await.unwrap();
    vfs.close(h).await.unwrap();
}

/// Replaces the whole content of the existing `name` and closes it.
async fn save_over(vfs: &Vfs, name: &str, content: &[u8]) {
    let node = vfs.lookup(vfs.tree().root(), name).await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap();
    vfs.truncate(h, 0).await.unwrap();
    vfs.write(h, 0, content).await.unwrap();
    vfs.close(h).await.unwrap();
}

/// The file's whole content as an app opening it sees it.
async fn content_of(vfs: &Vfs, name: &str) -> Vec<u8> {
    let node = vfs.lookup(vfs.tree().root(), name).await.unwrap().unwrap_or_else(|| panic!("{name} is gone")).0;
    let h = vfs.open(node).await.unwrap();
    let bytes = vfs.read(h, 0, 1 << 20).await.unwrap().to_vec();
    vfs.close(h).await.unwrap();
    bytes
}

/// How the next upload cycle ends.
async fn outcome(rx: &mut UnboundedReceiver<VfsEvent>) -> VfsEvent {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            match rx.recv().await.expect("event channel closed") {
                VfsEvent::UploadQueued { .. } => {}
                end => return end,
            }
        }
    })
    .await
    .expect("the upload cycle never ended")
}

fn failure(event: VfsEvent) -> String {
    match event {
        VfsEvent::UploadFailed { error, will_retry: true, .. } => error,
        other => panic!("expected a failure that will be retried, got {other:?}"),
    }
}

#[tokio::test]
async fn a_new_file_whose_chunks_are_refused_is_kept_and_uploaded_later() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    // 4 tries per chunk, 3 per upload, all refused.
    env.refuse_chunks(12, 413).await;
    let (vfs, mut rx) = open_vfs(&env);
    save_new(&vfs, "only-copy.txt", b"abc").await;

    let error = failure(outcome(&mut rx).await);
    assert!(error.contains("413 Payload Too Large"), "the cause is lost: {error}");
    assert_eq!(content_of(&vfs, "only-copy.txt").await, b"abc");

    vfs.retry_pending_uploads().await;
    assert!(matches!(outcome(&mut rx).await, VfsEvent::UploadSucceeded { .. }));
    assert_eq!(env.uploaded_content("only-copy.txt").as_deref(), Some(&b"abc"[..]));
}

#[tokio::test]
async fn an_edit_whose_chunks_are_refused_is_never_dropped() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.add_remote_file("doc.txt", b"abcde".to_vec(), "e1").await;
    env.refuse_chunks(1_000_000, 413).await;
    let (vfs, mut rx) = open_vfs(&env);
    save_over(&vfs, "doc.txt", b"EDIT!").await;
    failure(outcome(&mut rx).await);
    assert_eq!(content_of(&vfs, "doc.txt").await, b"EDIT!");
}

/// The server took every chunk and then stored something else.
#[tokio::test]
async fn an_upload_the_server_stored_truncated_is_not_a_success() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![]).await;
    env.misreport_upload_sizes(Some(4));
    let (vfs, mut rx) = open_vfs(&env);
    save_new(&vfs, "thesis.txt", b"two years of work").await;
    let error = failure(outcome(&mut rx).await);
    assert!(error.contains("4 bytes") && error.contains("17"), "{error}");
    assert_eq!(content_of(&vfs, "thesis.txt").await, b"two years of work");
}

/// The upload landed but the server cannot say so: the draft stays, and the
/// next cycle recognizes its own upload instead of sending it again, or
/// taking it for someone else's edit.
#[tokio::test]
async fn an_unconfirmed_upload_is_recognized_later_without_sending_it_again() {
    for (name, exists) in [("new.txt", false), ("known.txt", true)] {
        let env = VfsTestEnv::new().await;
        env.expect_uploads().await;
        env.set_remote_files(if exists { vec![remote_file(name, 5, "e1")] } else { vec![] }).await;
        let (vfs, mut rx) = open_vfs(&env);
        if exists {
            save_over(&vfs, name, b"final words").await;
        } else {
            save_new(&vfs, name, b"final words").await;
        }
        env.set_file_info_down(true);
        failure(outcome(&mut rx).await);
        assert_eq!(content_of(&vfs, name).await, b"final words", "{name}");
        let sessions = env.upload_session_count();

        env.set_file_info_down(false);
        vfs.retry_pending_uploads().await;
        let end = outcome(&mut rx).await;
        assert!(matches!(end, VfsEvent::UploadSucceeded { .. }), "{name}: {end:?}");
        assert_eq!(env.upload_session_count(), sessions, "{name} was sent again");
        assert_eq!(vfs.unsynced_file_count().await, 0, "{name}: the draft stayed behind");
        assert_eq!(env.remote_entry(&uri_of(name)).unwrap().0, 11);
    }
}

/// Same, but someone else replaced the file before the next cycle, with
/// content of the same size.
#[tokio::test]
async fn someone_elses_file_is_not_mistaken_for_an_unconfirmed_upload() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.add_remote_file("known.txt", b"abcde".to_vec(), "e1").await;
    let (vfs, mut rx) = open_vfs(&env);
    save_over(&vfs, "known.txt", b"mine!").await;
    env.set_file_info_down(true);
    failure(outcome(&mut rx).await);

    env.add_remote_file("known.txt", b"their".to_vec(), "e-theirs").await;
    env.set_file_info_down(false);
    vfs.retry_pending_uploads().await;
    let VfsEvent::ConflictSaved { conflict_copy, .. } = outcome(&mut rx).await else { panic!("no conflict") };
    assert_eq!(env.remote_entry(&uri_of("known.txt")).unwrap().1, "e-theirs", "their version was overwritten");
    assert_eq!(env.uploaded_content(&common::name_of(&conflict_copy)).as_deref(), Some(&b"mine!"[..]));
}

/// The conflict copy landed but the server could not say so: that is the copy
/// to settle on later, not a reason to make another one each time. The app may
/// have been restarted in between.
#[tokio::test]
async fn an_unconfirmed_conflict_copy_is_not_made_twice() {
    for relaunched in [false, true] {
        let env = VfsTestEnv::new().await;
        env.expect_uploads().await;
        env.add_remote_file("doc.txt", b"abcde".to_vec(), "e1").await;
        let (vfs, mut rx) = open_vfs(&env);
        vfs.set_debounce_for_tests(Duration::from_millis(300));
        let hook = Arc::new(CreatePauseHook::new());
        vfs.pause_upload_before_settle_for_tests(hook.clone());
        save_over(&vfs, "doc.txt", b"my version").await;
        env.add_remote_file("doc.txt", b"their version".to_vec(), "e2").await;
        tokio::time::timeout(Duration::from_secs(5), hook.parked.notified()).await.expect("no copy was uploaded");
        env.set_file_info_down(true);
        hook.resume.notify_one();
        failure(outcome(&mut rx).await);
        let sessions = env.upload_session_count();

        env.set_file_info_down(false);
        let end = if relaunched {
            vfs.shutdown();
            let (_vfs, mut rx) = open_vfs(&env);
            outcome(&mut rx).await
        } else {
            hook.resume.notify_one();
            vfs.retry_pending_uploads().await;
            outcome(&mut rx).await
        };
        let conflict_copy = match end {
            VfsEvent::ConflictSaved { conflict_copy, .. } => conflict_copy,
            other => panic!("relaunched: {relaunched}: {other:?}"),
        };
        assert_eq!(env.upload_session_count(), sessions, "relaunched: {relaunched}: the copy was sent again");
        assert_eq!(env.uploaded_names(), vec![common::name_of(&conflict_copy)]);
        assert_eq!(env.uploaded_content(&common::name_of(&conflict_copy)).as_deref(), Some(&b"my version"[..]));
        assert_eq!(env.remote_entry(&uri_of("doc.txt")).unwrap().1, "e2");
    }
}

/// Saves `first.txt` and holds the queue right after its upload landed:
/// everything saved from then on waits its turn.
async fn hold_the_queue(vfs: &Vfs) -> Arc<CreatePauseHook> {
    let hook = Arc::new(CreatePauseHook::new());
    vfs.pause_upload_before_settle_for_tests(hook.clone());
    save_new(vfs, "first.txt", b"first").await;
    tokio::time::timeout(Duration::from_secs(5), hook.parked.notified()).await.expect("first.txt never uploaded");
    hook
}

/// Lets the held upload and all the later ones through, until idle.
async fn release_the_queue(vfs: &Vfs, hook: Arc<CreatePauseHook>) {
    let releaser = tokio::spawn(async move {
        loop {
            hook.resume.notify_one();
            hook.parked.notified().await;
        }
    });
    tokio::time::timeout(Duration::from_secs(10), vfs.wait_for_writeback_idle()).await.expect("never idle");
    releaser.abort();
}

#[tokio::test]
async fn a_file_renamed_while_waiting_behind_another_upload_is_uploaded() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.expect_namespace_ops().await;
    env.set_remote_files(vec![]).await;
    let (vfs, _rx) = open_vfs(&env);
    let root = vfs.tree().root();
    let hook = hold_the_queue(&vfs).await;

    save_new(&vfs, "second.txt", b"waiting").await;
    // Past the debounce: it now waits for first.txt.
    tokio::time::sleep(Duration::from_millis(200)).await;
    vfs.rename(root, "second.txt", root, "renamed.txt").await.unwrap();
    // The old name is taken again at once, by a file still being written.
    let (_, h) = vfs.create(root, "second.txt").await.unwrap();
    vfs.write(h, 0, b"half").await.unwrap();

    release_the_queue(&vfs, hook).await;
    assert_eq!(env.uploaded_content("renamed.txt").as_deref(), Some(&b"waiting"[..]));
    assert_eq!(env.uploaded_content("second.txt"), None, "uploaded while still being written");
    vfs.close(h).await.unwrap();
}

#[tokio::test]
async fn a_file_reopened_while_waiting_behind_another_upload_is_uploaded_once_saved() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![]).await;
    let (vfs, _rx) = open_vfs(&env);
    let hook = hold_the_queue(&vfs).await;

    save_new(&vfs, "second.txt", b"draft one").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    save_over(&vfs, "second.txt", b"draft two").await;

    release_the_queue(&vfs, hook).await;
    assert_eq!(env.uploaded_content("second.txt").as_deref(), Some(&b"draft two"[..]));
    assert_eq!(env.upload_session_count(), 2, "first.txt and one version of second.txt");
}

/// What the last session left behind is queued at launch, and may be
/// renamed before its turn comes.
#[tokio::test]
async fn a_leftover_draft_renamed_right_after_the_launch_is_uploaded() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.expect_namespace_ops().await;
    env.set_remote_files(vec![]).await;
    {
        let (vfs, _rx) = open_vfs(&env);
        vfs.set_debounce_for_tests(Duration::from_secs(3600));
        save_new(&vfs, "left.txt", b"left over").await;
        vfs.shutdown();
    }
    // The server is down for the whole first cycle of the new session.
    env.fail_next_upload_sessions(3);
    let (vfs, _rx) = open_vfs(&env);
    let root = vfs.tree().root();
    let _ = vfs.rename(root, "left.txt", root, "kept.txt").await.expect("rename");
    tokio::time::timeout(Duration::from_secs(10), vfs.wait_for_writeback_idle()).await.expect("never idle");
    vfs.retry_pending_uploads().await;
    tokio::time::timeout(Duration::from_secs(10), vfs.wait_for_writeback_idle()).await.expect("never idle");
    assert_eq!(env.uploaded_content("kept.txt").as_deref(), Some(&b"left over"[..]));
    assert_eq!(vfs.unsynced_file_count().await, 0);
}

/// Saving a file again whose upload was given up for now tries again right
/// away, instead of at the next sweep.
#[tokio::test]
async fn saving_a_parked_file_again_uploads_it_without_waiting_for_the_sweep() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![]).await;
    env.fail_next_upload_sessions(3);
    let (vfs, mut rx) = open_vfs(&env); // sweeps stay 30 s apart
    save_new(&vfs, "notes.txt", b"v1").await;
    failure(outcome(&mut rx).await);
    save_over(&vfs, "notes.txt", b"v2").await;
    let end = outcome(&mut rx).await;
    assert!(matches!(end, VfsEvent::UploadSucceeded { .. }), "{end:?}");
    assert_eq!(env.uploaded_content("notes.txt").as_deref(), Some(&b"v2"[..]));
}

/// Editors save by writing a temporary file and renaming it over the
/// document. The document had unsaved edits based on an older version than
/// the server's: the other version must survive this save too.
#[tokio::test]
async fn saving_over_unsent_edits_still_notices_a_remote_change() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.expect_namespace_ops().await;
    env.add_remote_file("doc.txt", b"abcde".to_vec(), "e1").await;
    let (vfs, mut rx) = open_vfs(&env);
    vfs.set_debounce_for_tests(Duration::from_millis(500));
    let root = vfs.tree().root();
    save_over(&vfs, "doc.txt", b"first save").await; // based on e1

    env.add_remote_file("doc.txt", b"theirs, newer".to_vec(), "e2").await;
    vfs.remote_changed(&uri_of("doc.txt")).await;
    save_new(&vfs, "doc.txt.tmp", b"second save").await;
    vfs.rename(root, "doc.txt.tmp", root, "doc.txt").await.unwrap();

    let conflict = loop {
        match outcome(&mut rx).await {
            VfsEvent::ConflictSaved { conflict_copy, .. } => break conflict_copy,
            VfsEvent::UploadSucceeded { .. } => panic!("the other version was overwritten"),
            _ => {}
        }
    };
    assert_eq!(env.uploaded_content(&common::name_of(&conflict)).as_deref(), Some(&b"second save"[..]));
    assert_eq!(env.remote_entry(&uri_of("doc.txt")).unwrap().1, "e2");
}

/// Saving over a document fails on this side (disk full): both the document's
/// unsent edits and the new version stay, and still go up.
#[tokio::test]
async fn a_save_that_fails_on_a_full_disk_leaves_both_files_to_upload() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.expect_namespace_ops().await;
    env.add_remote_file("doc.txt", b"abcde".to_vec(), "e1").await;
    let (vfs, _rx) = open_vfs(&env);
    vfs.set_debounce_for_tests(Duration::from_millis(500));
    let root = vfs.tree().root();
    save_over(&vfs, "doc.txt", b"unsent edits").await;
    save_new(&vfs, "doc.txt.tmp", b"new version").await;

    let full: Syncer = Arc::new(|_: &Durable| -> std::io::Result<()> {
        Err(std::io::Error::from_raw_os_error(libc::ENOSPC))
    });
    vfs.set_draft_syncer_for_tests(full).await;
    vfs.rename(root, "doc.txt.tmp", root, "doc.txt").await.expect_err("the disk is full");
    vfs.set_draft_syncer_for_tests(fsync_syncer()).await;

    assert_eq!(content_of(&vfs, "doc.txt").await, b"unsent edits");
    assert_eq!(content_of(&vfs, "doc.txt.tmp").await, b"new version");
    tokio::time::timeout(Duration::from_secs(10), vfs.wait_for_writeback_idle()).await.expect("never idle");
    assert_eq!(env.uploaded_content("doc.txt").as_deref(), Some(&b"unsent edits"[..]));
    assert_eq!(env.uploaded_content("doc.txt.tmp").as_deref(), Some(&b"new version"[..]));
    assert_eq!(vfs.unsynced_file_count().await, 0);
}

/// Leaves an edit of `name` (known to the server as `e1`) still open when
/// the session ends, then makes it look like the machine lost power.
async fn edit_cut_by_a_power_loss(env: &VfsTestEnv, name: &str, content: &[u8]) {
    {
        let (vfs, _rx) = open_vfs(env);
        let node = vfs.lookup(vfs.tree().root(), name).await.unwrap().unwrap().0;
        let h = vfs.open(node).await.unwrap();
        vfs.truncate(h, 0).await.unwrap();
        vfs.write(h, 0, content).await.unwrap();
    }
    lose_power(env);
}

/// Makes what the last session left look like it was written before a reboot.
fn lose_power(env: &VfsTestEnv) {
    for draft in std::fs::read_dir(env.cache_dir().join("drafts")).unwrap() {
        let path = draft.unwrap().path().join("draft.json");
        let mut meta: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        meta["boot_id"] = "an-earlier-boot".into();
        std::fs::write(&path, meta.to_string()).unwrap();
    }
}

/// Nothing says the bytes on the disk are all there: they must not replace
/// the good version in the cloud.
#[tokio::test]
async fn an_edit_cut_by_a_power_loss_is_uploaded_next_to_the_cloud_version() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.add_remote_file("budget.txt", b"the good version".to_vec(), "e1").await;
    edit_cut_by_a_power_loss(&env, "budget.txt", b"the go").await;

    let (_vfs, mut rx) = open_vfs(&env);
    let VfsEvent::ConflictSaved { conflict_copy, .. } = outcome(&mut rx).await else {
        panic!("possibly incomplete bytes went over the cloud version")
    };
    assert_eq!(env.uploaded_content(&common::name_of(&conflict_copy)).as_deref(), Some(&b"the go"[..]));
    assert_eq!(env.remote_entry(&uri_of("budget.txt")), Some((16, "e1".to_string())));
}

/// Saved while an earlier version of it was going up, then the computer is
/// turned off: closing the file, or quitting with it open, is enough for the
/// save to be complete. It must replace the cloud version, not end up next to
/// it as a doubtful copy.
#[tokio::test]
async fn a_save_made_during_its_upload_is_complete_after_a_power_loss() {
    for closed in [true, false] {
        let env = VfsTestEnv::new().await;
        env.expect_uploads().await;
        env.add_remote_file("budget.txt", b"last year".to_vec(), "e1").await;
        {
            let (vfs, _rx) = open_vfs(&env);
            let node = vfs.lookup(vfs.tree().root(), "budget.txt").await.unwrap().unwrap().0;
            let h = vfs.open(node).await.unwrap();
            vfs.truncate(h, 0).await.unwrap();
            // As an upload under way leaves it (none runs: the server must
            // not change under this test).
            vfs.set_draft_state_for_tests(&uri_of("budget.txt"), DraftState::Uploading).await.unwrap();
            vfs.write(h, 0, b"this year").await.unwrap();
            if closed {
                vfs.close(h).await.unwrap();
            } else {
                vfs.shutdown();
            }
        }
        lose_power(&env);

        let (_vfs, mut rx) = open_vfs(&env);
        let end = outcome(&mut rx).await;
        assert!(matches!(end, VfsEvent::UploadSucceeded { .. }), "closed: {closed}: {end:?}");
        assert_eq!(env.uploaded_content("budget.txt").as_deref(), Some(&b"this year"[..]));
        assert_eq!(env.uploaded_names(), vec!["budget.txt".to_string()]);
    }
}

/// The delete fails: the file is still there, and so must be the edits not
/// uploaded yet.
#[tokio::test]
async fn unsent_edits_survive_a_delete_the_server_refused() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.expect_namespace_ops().await;
    env.add_remote_file("doc.txt", b"abcde".to_vec(), "e1").await;
    let (vfs, _rx) = open_vfs(&env);
    vfs.set_debounce_for_tests(Duration::from_millis(300));
    let root = vfs.tree().root();
    save_over(&vfs, "doc.txt", b"unsent edits").await;
    env.refuse_namespace_op("delete", 1);

    vfs.unlink(root, "doc.txt").await.expect_err("the server refused");
    assert_eq!(content_of(&vfs, "doc.txt").await, b"unsent edits");
    tokio::time::timeout(Duration::from_secs(10), vfs.wait_for_writeback_idle()).await.expect("never idle");
    assert_eq!(env.uploaded_content("doc.txt").as_deref(), Some(&b"unsent edits"[..]));
}

/// Same while the edits are being uploaded.
#[tokio::test]
async fn edits_being_uploaded_survive_a_delete_the_server_refused() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.expect_namespace_ops().await;
    env.add_remote_file("doc.txt", b"abcde".to_vec(), "e1").await;
    env.slow_down_chunk_uploads(Duration::from_secs(3));
    let (vfs, _rx) = open_vfs(&env);
    let root = vfs.tree().root();
    save_over(&vfs, "doc.txt", b"unsent edits").await;
    while env.uploaded_content("doc.txt").is_none() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    env.slow_down_chunk_uploads(Duration::ZERO);
    env.refuse_namespace_op("delete", 1);

    vfs.unlink(root, "doc.txt").await.expect_err("the server refused");
    tokio::time::timeout(Duration::from_secs(10), vfs.wait_for_writeback_idle()).await.expect("never idle");
    assert_eq!(env.uploaded_content("doc.txt").as_deref(), Some(&b"unsent edits"[..]));
    assert_eq!(content_of(&vfs, "doc.txt").await, b"unsent edits");
}

/// A new file is deleted while a long upload of it runs, on a server slow to
/// say what it has: the delete does not wait for the end, and the upload, seen
/// too late to be stopped, must be undone. Someone else's file of that name,
/// and of that size, is not ours to delete.
#[tokio::test]
async fn deleting_a_new_file_undoes_an_upload_that_landed_all_the_same() {
    for theirs in [false, true] {
        let env = VfsTestEnv::new().await;
        env.expect_uploads().await;
        env.expect_namespace_ops().await;
        env.set_remote_files(vec![]).await;
        // One chunk: the server has it all long before it answers.
        env.slow_down_chunk_uploads(Duration::from_secs(20));
        env.slow_down_file_info(Duration::from_secs(3));
        let (vfs, mut rx) = open_vfs(&env);
        let root = vfs.tree().root();
        save_new(&vfs, "plan.txt", b"mine").await;
        while env.remote_entry(&uri_of("plan.txt")).is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        if theirs {
            env.add_remote_file("plan.txt", b"hers".to_vec(), "e-theirs").await;
        }

        vfs.unlink(root, "plan.txt").await.expect("unlink");
        tokio::time::timeout(Duration::from_secs(20), vfs.wait_for_writeback_idle()).await.expect("never idle");
        let expected = theirs.then(|| (4, "e-theirs".to_string()));
        assert_eq!(env.remote_entry(&uri_of("plan.txt")), expected, "theirs: {theirs}");
        assert!(matches!(outcome(&mut rx).await, VfsEvent::UploadCancelled { .. }));
    }
}

/// A new file is deleted here while its upload is refused because someone
/// else created one with the same name: theirs is not ours to delete.
#[tokio::test]
async fn deleting_a_new_file_never_deletes_someone_elses_of_the_same_name() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.expect_namespace_ops().await;
    env.set_remote_files(vec![]).await;
    // The refusal takes longer to come than a delete waits for an upload.
    Mock::given(method("PUT"))
        .and(path("/api/v4/file/upload"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "code": 40004, "msg": "Object existed" }))
                .set_delay(Duration::from_secs(4)),
        )
        .with_priority(1)
        .mount(&env.server)
        .await;
    let (vfs, mut rx) = open_vfs(&env);
    let root = vfs.tree().root();
    save_new(&vfs, "plan.txt", b"same words").await;
    // The very same content: only the refusal says it is not ours.
    env.add_remote_file("plan.txt", b"same words".to_vec(), "e-theirs").await;
    while vfs.draft_state_for_tests(&uri_of("plan.txt")).await != Some(DraftState::Uploading) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await; // the request is out

    vfs.unlink(root, "plan.txt").await.expect("unlink");
    assert_eq!(vfs.draft_state_for_tests(&uri_of("plan.txt")).await, None, "deleted before the refusal came");
    tokio::time::timeout(Duration::from_secs(10), vfs.wait_for_writeback_idle()).await.expect("never idle");
    assert!(matches!(outcome(&mut rx).await, VfsEvent::UploadCancelled { .. }));
    assert_eq!(env.remote_entry(&uri_of("plan.txt")), Some((10, "e-theirs".to_string())));
    assert_eq!(env.delete_call_count(), 0);
}
