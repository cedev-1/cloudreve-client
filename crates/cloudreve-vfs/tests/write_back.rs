//! Smoke test for the harness's upload mocks: drives `cloudreve_uploader::Uploader`
//! directly (the vfs facade does not write yet — see Task 8+) against a temp
//! file, proving the mocks speak the uploader's real "local" storage-policy
//! protocol end to end — session creation, per-chunk POSTs keyed by index,
//! and reassembly in the mock matching what was actually written to disk.

mod common;

use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use cloudreve_uploader::{
    NoSessionStore, ProgressCallback, ProgressUpdate, UploadParams, Uploader, UploaderConfig,
};
use cloudreve_vfs::vfs::{RenameBusyError, StaleHandleError, Vfs, VfsEvent, DEFAULT_CACHE_MAX_BYTES};
use cloudreve_vfs::writeback::{DraftState, UPLOAD_RETRIES};
use common::{remote_dir, remote_file, uri_of, VfsTestEnv};
use tempfile::NamedTempFile;
use tokio::sync::mpsc::UnboundedReceiver;

/// Waits (bounded) for the next event matching `pred`, panicking if none
/// arrives in time — every Task 8 test needs this to observe the
/// write-back queue's outcome events without racing the background worker.
async fn expect_event(
    rx: &mut UnboundedReceiver<VfsEvent>,
    pred: impl Fn(&VfsEvent) -> bool,
) -> VfsEvent {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(remaining > Duration::ZERO, "timed out waiting for a matching VfsEvent");
        let event = tokio::time::timeout(remaining, rx.recv())
            .await
            .expect("timed out waiting for a VfsEvent")
            .expect("event channel closed unexpectedly");
        if pred(&event) {
            return event;
        }
    }
}

/// Collects exactly `n` events in arrival order, bounded by an overall
/// deadline. Unlike `expect_event`, which skips anything that doesn't
/// match a predicate, this pins the exact SEQUENCE — a dropped or
/// reordered event shows up as a timeout or a mismatched `Vec`, not as a
/// silent pass.
async fn collect_events(rx: &mut UnboundedReceiver<VfsEvent>, n: usize) -> Vec<VfsEvent> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut events = Vec::with_capacity(n);
    while events.len() < n {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            remaining > Duration::ZERO,
            "timed out waiting for {n} events, only got {}: {events:?}",
            events.len()
        );
        let event = tokio::time::timeout(remaining, rx.recv())
            .await
            .expect("timed out waiting for a VfsEvent")
            .expect("event channel closed unexpectedly");
        events.push(event);
    }
    events
}

/// A progress callback that does nothing — this smoke test only cares about
/// the bytes the mock received, not progress reporting.
struct NoOpProgress;

impl ProgressCallback for NoOpProgress {
    fn on_progress(&self, _update: ProgressUpdate) {}
}

#[tokio::test]
async fn uploader_speaks_the_mocked_protocol_across_multiple_chunks() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;

    // 13 bytes over the mock's 5-byte chunk size splits into three chunks
    // (5, 5, 3) — enough to prove chunk-index-keyed reassembly, not just a
    // single-shot upload.
    let content = b"hello world!!".to_vec();
    let mut file = NamedTempFile::new().expect("create temp file");
    file.write_all(&content).expect("write temp file");

    let params = UploadParams {
        local_path: file.path().to_path_buf(),
        remote_uri: uri_of("greeting.txt"),
        file_size: content.len() as u64,
        mime_type: None,
        last_modified: None,
        overwrite: false,
        previous_version: String::new(),
        task_id: "task-1".to_string(),
        drive_id: "drive-1".to_string(),
    };

    let uploader = Uploader::new(env.client(), Arc::new(NoSessionStore), UploaderConfig::default());
    uploader
        .upload(params, NoOpProgress)
        .await
        .expect("upload should succeed against the mock");

    assert_eq!(env.upload_session_count(), 1);
    assert_eq!(env.uploaded_content("greeting.txt"), Some(content));
}

/// Editors' real save pattern: truncate + rewrite. No download may occur —
/// the `O_TRUNC` fast path (D2) begins the draft `Empty` rather than
/// materializing the original content it's about to discard anyway.
#[tokio::test]
async fn a_truncate_then_rewrite_downloads_nothing() {
    let env = VfsTestEnv::new().await;
    let original = vec![7u8; 2 * 1024 * 1024];
    env.set_remote_files(vec![remote_file("doc.txt", original.len() as i64, "e1")]).await;
    env.serve_file_content("doc.txt", &original).await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    let node = vfs.tree().lookup(vfs.tree().root(), "doc.txt").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap();

    vfs.truncate(h, 0).await.unwrap();
    let new_content = b"brand new content, much shorter than the original".to_vec();
    vfs.write(h, 0, &new_content).await.unwrap();

    let back = vfs.read(h, 0, new_content.len() as u32).await.unwrap();
    assert_eq!(back.as_ref(), &new_content[..]);
    assert!(
        env.download_requests("doc.txt").is_empty(),
        "truncate-then-rewrite must never download the file it's about to overwrite"
    );
}

/// A partial in-place write must first materialize the original (D2): the
/// bytes surrounding the patch have to come from somewhere, and the only
/// place they can come from is the file as it stood before this write.
#[tokio::test]
async fn a_partial_write_keeps_the_untouched_bytes() {
    let env = VfsTestEnv::new().await;
    let original: Vec<u8> = (0..=255u8).cycle().take(3 * 1024 * 1024).collect();
    env.set_remote_files(vec![remote_file("big.bin", original.len() as i64, "e1")]).await;
    env.serve_file_content("big.bin", &original).await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    let node = vfs.tree().lookup(vfs.tree().root(), "big.bin").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap();

    let patch = b"NEWBYTES!!".to_vec();
    let patch_offset = 1_500_000usize;
    vfs.write(h, patch_offset as u64, &patch).await.unwrap();

    assert!(
        !env.download_requests("big.bin").is_empty(),
        "a partial in-place write must materialize the original first"
    );

    let whole = vfs.read(h, 0, original.len() as u32).await.unwrap();
    assert_eq!(&whole[..patch_offset], &original[..patch_offset], "prefix must survive");
    assert_eq!(&whole[patch_offset..patch_offset + patch.len()], &patch[..], "the patch lands intact");
    let suffix_start = patch_offset + patch.len();
    assert_eq!(&whole[suffix_start..], &original[suffix_start..], "suffix must survive");
}

/// Phase-2 debt burn-down (cycle C): `materialize`'s temp files live under
/// `cache_dir/tmp/` and are only ever referenced within the single
/// `materialize` call that created them (moved into the drafts store, or
/// abandoned in place if that call never got that far — e.g. the process
/// died mid-download). Nothing else in the crate ever opens a temp by name
/// after its own call returns, so any file already sitting under `tmp/` when
/// `Vfs::new` runs is unreachable leftover from an earlier, unclean
/// shutdown — it must be swept before it can accumulate across restarts.
/// The directory itself (not just its contents) must survive: `materialize`
/// still needs it to exist for the very next temp file it creates.
#[tokio::test]
async fn leftover_materialization_temps_are_swept_at_startup() {
    let env = VfsTestEnv::new().await;
    let original: Vec<u8> = (0..=255u8).cycle().take(4096).collect();
    env.set_remote_files(vec![remote_file("big.bin", original.len() as i64, "e1")]).await;
    env.serve_file_content("big.bin", &original).await;

    // Simulate a leftover from a materialize call a PREVIOUS, uncleanly
    // terminated process never finished (or finished but never got to move
    // into the drafts store).
    let tmp_dir = env.cache_dir().join("tmp");
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let stray = tmp_dir.join("materialize-1");
    std::fs::write(&stray, b"leftover from a crashed materialize call").unwrap();

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();

    assert!(!stray.exists(), "a stray leftover temp must be swept at Vfs::new startup");
    assert!(
        tmp_dir.exists(),
        "the tmp directory itself must survive the sweep — only its contents are removed"
    );

    // A fresh materialization (a partial in-place write, same as
    // `a_partial_write_keeps_the_untouched_bytes`) must still work after the
    // sweep — the swept directory is not just gone, but still usable.
    let node = vfs.tree().lookup(vfs.tree().root(), "big.bin").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap();
    let patch = b"PATCHED!!!".to_vec();
    vfs.write(h, 100, &patch).await.unwrap();

    let mut expected = original.clone();
    expected[100..100 + patch.len()].copy_from_slice(&patch);
    let back = vfs.read(h, 0, original.len() as u32).await.unwrap();
    assert_eq!(
        back.as_ref(),
        &expected[..],
        "materialization must still work correctly after the startup sweep"
    );
}

/// A created file exists for the frontends before any upload happens.
#[tokio::test]
async fn a_created_file_is_visible_before_any_upload() {
    let env = VfsTestEnv::new().await;
    env.set_remote_files(vec![remote_file("existing.txt", 1, "e1")]).await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    let root = vfs.tree().root();
    let (new_id, h) = vfs.create(root, "new.txt").await.unwrap();
    let content = b"freshly created, never uploaded".to_vec();
    vfs.write(h, 0, &content).await.unwrap();

    let listing = vfs.readdir(root).await.unwrap();
    let names: Vec<&str> = listing.iter().map(|(_, a)| a.name.as_str()).collect();
    assert!(names.contains(&"existing.txt"), "the real remote listing must still be there too");
    let (_, attr) = listing
        .into_iter()
        .find(|(id, _)| *id == new_id)
        .expect("the newly created file must be visible in readdir before any upload");
    assert_eq!(attr.size, content.len() as u64);
    assert_eq!(
        env.list_request_count(),
        1,
        "the local overlay must be client-side only — no extra listing round-trip"
    );
}

/// Drafted reads bypass the block cache entirely: once a draft exists, its
/// bytes are authoritative even for a file whose original content was
/// already sitting in the cache from an earlier, unrelated read.
#[tokio::test]
async fn reads_of_a_drafted_file_see_the_draft_not_the_cache() {
    let env = VfsTestEnv::new().await;
    let original = vec![1u8; 4096];
    env.set_remote_files(vec![remote_file("warm.bin", original.len() as i64, "e1")]).await;
    env.serve_file_content("warm.bin", &original).await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    let node = vfs.tree().lookup(vfs.tree().root(), "warm.bin").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap();

    let warmed = vfs.read(h, 0, 4096).await.unwrap();
    assert_eq!(warmed.as_ref(), &original[..]);

    vfs.truncate(h, 0).await.unwrap();
    let draft_content = vec![9u8; 100];
    vfs.write(h, 0, &draft_content).await.unwrap();

    let after = vfs.read(h, 0, 100).await.unwrap();
    assert_eq!(
        after.as_ref(),
        &draft_content[..],
        "read must serve the draft, not the still-cached original"
    );
}

/// Ledger debt from phase 1: a transient (5xx) failure followed by an
/// expired-url (403) must both be recovered from within one `read`, and the
/// 403 must not itself consume a slot from the transient-error retry
/// budget — it's handled by its own one-time URL refresh, orthogonal to
/// `FETCH_RETRIES`.
///
/// The harness's `/api/v4/file/url` mock hands back a genuinely different
/// url every call (`?v={n}`, see `common::VfsTestEnv::new`'s comment), so
/// this test can tell "the original url" (v1) and "the refreshed url" (v2)
/// apart — an earlier version of this test used a mock that always
/// reissued the identical url, which meant a mutation that made the 403
/// arm consume a backoff attempt on the SAME url (instead of forcing a
/// real refresh) still passed: the byte-count assertion alone could not
/// distinguish "retried the old url" from "correctly fetched a new one".
#[tokio::test]
async fn a_transient_error_then_an_expired_url_still_serves_the_read() {
    let env = VfsTestEnv::new().await;
    let body = vec![9u8; 4096];
    env.set_remote_files(vec![remote_file("recovering.bin", body.len() as i64, "e1")]).await;
    env.serve_file_content("recovering.bin", &body).await;
    // First attempt: transient server error. Second attempt: the signed url
    // has "expired" (403). Both land on v1 — the url `open()` fetched.
    env.fail_downloads_with_sequence("recovering.bin", vec![500, 403]).await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    let node = vfs.tree().lookup(vfs.tree().root(), "recovering.bin").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap(); // 1st `/file/url` call -> v1

    let bytes = vfs.read(h, 0, 4096).await.unwrap();
    assert_eq!(bytes.as_ref(), &body[..]);

    assert_eq!(
        env.file_url_request_count("recovering.bin"),
        2,
        "open() issues v1; the 403 must force exactly one REAL refresh to v2 — if 403 \
         were treated as just another retryable transport error (retried against the \
         same url instead), no second /file/url call would ever happen"
    );
    assert_eq!(
        env.download_hits_for_version("recovering.bin", 1),
        2,
        "the 500 and the 403 must both land on the original url (v1), not spill onto v2"
    );
    assert_eq!(
        env.download_hits_for_version("recovering.bin", 2),
        1,
        "exactly one successful attempt on the refreshed url (v2)"
    );
}

/// Two writers racing the first write on the same undrafted file (phase 3's
/// NFS frontend dispatches concurrent WRITEs to the same handle routinely)
/// must never lose either one's already-acknowledged bytes. Without a
/// per-path guard, both writers can observe "no draft yet", both
/// materialize, and the second `DraftStore::begin` — which unconditionally
/// overwrites — silently discards the first writer's already-applied write.
///
/// An artificial delay on the download endpoint widens the race window so
/// this doesn't depend on scheduler luck; looping several iterations is
/// extra insurance on top of that.
#[tokio::test]
async fn concurrent_first_writes_never_lose_acknowledged_bytes() {
    for iteration in 0..20 {
        let env = VfsTestEnv::new().await;
        let original = vec![0u8; 4096];
        env.set_remote_files(vec![remote_file("shared.bin", original.len() as i64, "e1")]).await;
        env.serve_file_content("shared.bin", &original).await;
        env.slow_down_downloads("shared.bin", std::time::Duration::from_millis(20));

        let (vfs, _rx) =
            Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
                .unwrap();
        let node = vfs.tree().lookup(vfs.tree().root(), "shared.bin").await.unwrap().unwrap().0;
        let h = vfs.open(node).await.unwrap();

        let x = b"XXXXXXXXXX".to_vec();
        let y = b"YYYYYYYYYY".to_vec();

        // Both writers race `ensure_drafted` on the same undrafted handle:
        // neither has begun a draft yet when this starts.
        let (ra, rb) = tokio::join!(vfs.write(h, 0, &x), vfs.write(h, 1000, &y));
        ra.unwrap_or_else(|e| panic!("iteration {iteration}: writer A failed: {e}"));
        rb.unwrap_or_else(|e| panic!("iteration {iteration}: writer B failed: {e}"));

        let whole = vfs.read(h, 0, original.len() as u32).await.unwrap();
        assert_eq!(
            &whole[0..10],
            &x[..],
            "iteration {iteration}: writer A's acknowledged bytes were lost"
        );
        assert_eq!(
            &whole[1000..1010],
            &y[..],
            "iteration {iteration}: writer B's acknowledged bytes were lost"
        );
    }
}

/// `create` must refuse a name that already resolves to a real remote file:
/// without a guard, it reuses the existing NodeId, clobbers its attrs with
/// a size-0 placeholder, and shadows the real content with an empty draft
/// whose blank `base_etag` would later bypass the conflict check entirely
/// (D5) — a silent overwrite of a file the caller never touched.
#[tokio::test]
async fn creating_over_an_existing_file_is_refused() {
    let env = VfsTestEnv::new().await;
    let original = b"do not touch me".to_vec();
    env.set_remote_files(vec![remote_file("keep.txt", original.len() as i64, "e1")]).await;
    env.serve_file_content("keep.txt", &original).await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    let root = vfs.tree().root();

    let result = vfs.create(root, "keep.txt").await;
    assert!(result.is_err(), "creating over an existing remote file must be refused");

    // The original must be completely unharmed: same size, same content —
    // not clobbered by the refused create's placeholder attrs/draft.
    let (node, attr) = vfs.lookup(root, "keep.txt").await.unwrap().unwrap();
    assert_eq!(attr.size, original.len() as u64, "the original's attrs must be untouched");
    let h = vfs.open(node).await.unwrap();
    let content = vfs.read(h, 0, original.len() as u32).await.unwrap();
    assert_eq!(content.as_ref(), &original[..], "the original's content must be untouched");
}

// ---------------------------------------------------------------------
// Task 8: write-back queue (debounce, upload, conflicts, retry).
// ---------------------------------------------------------------------

/// A closed, dirty draft uploads by itself, and the exact saved bytes reach
/// the (mocked) server. Once it's done, the draft is gone and the block
/// cache was left empty for the file (D6) — a fresh open+read must
/// genuinely refetch from the server rather than replay anything local.
#[tokio::test]
async fn a_closed_draft_uploads_and_the_server_receives_the_exact_bytes() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    let original = b"original server content".to_vec();
    env.set_remote_files(vec![remote_file("doc.txt", original.len() as i64, "e1")]).await;
    env.serve_file_content("doc.txt", &original).await;

    let (vfs, mut rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));

    let node = vfs.tree().lookup(vfs.tree().root(), "doc.txt").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap();
    vfs.truncate(h, 0).await.unwrap();
    let saved = b"freshly saved bytes".to_vec();
    vfs.write(h, 0, &saved).await.unwrap();
    vfs.close(h).await.unwrap();

    vfs.wait_for_writeback_idle().await;

    assert_eq!(
        env.uploaded_content("doc.txt"),
        Some(saved.clone()),
        "the server must receive the exact saved bytes"
    );

    let event =
        expect_event(&mut rx, |e| matches!(e, VfsEvent::UploadSucceeded { .. })).await;
    assert!(
        matches!(&event, VfsEvent::UploadSucceeded { remote_path, .. } if remote_path.ends_with("doc.txt")),
        "unexpected event: {event:?}"
    );

    // D6: draft removed, cache left empty for the file.
    assert!(
        env.download_requests("doc.txt").is_empty(),
        "no ranged download should have happened before this point"
    );
    // The mock serves other bytes than the uploaded ones (same length, or
    // the read would rightly fail), which is what makes a server-sourced
    // read distinguishable from the removed draft.
    let on_server = b"bytes of the server".to_vec();
    assert_eq!(on_server.len(), saved.len());
    env.serve_file_content("doc.txt", &on_server).await;
    let h2 = vfs.open(node).await.unwrap();
    let back = vfs.read(h2, 0, original.len() as u32).await.unwrap();
    assert_eq!(
        back.as_ref(),
        &on_server[..],
        "the draft is gone: a fresh read must come from the server, not the removed draft"
    );
    assert!(
        !env.download_requests("doc.txt").is_empty(),
        "the fresh read must have actually hit the network"
    );
}

/// Save, close (arms the debounce), reopen well within the window (which
/// must cancel it), save again, close again: only ONE upload session is
/// ever created, and it carries the SECOND save's bytes.
#[tokio::test]
async fn save_close_reopen_save_uploads_once() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("notes.txt", 5, "e1")]).await;
    env.serve_file_content("notes.txt", b"abcde").await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(300));

    let node = vfs.tree().lookup(vfs.tree().root(), "notes.txt").await.unwrap().unwrap().0;

    let h1 = vfs.open(node).await.unwrap();
    vfs.truncate(h1, 0).await.unwrap();
    vfs.write(h1, 0, b"first save").await.unwrap();
    vfs.close(h1).await.unwrap(); // Pending, debounce armed.

    // Reopen immediately, well inside the 300ms debounce window: this must
    // cancel the timer and put the draft back into Editing.
    let h2 = vfs.open(node).await.unwrap();
    let second_save = b"second save, overwrites".to_vec();
    vfs.write(h2, 0, &second_save).await.unwrap();
    vfs.close(h2).await.unwrap(); // Pending again, a fresh debounce armed.

    vfs.wait_for_writeback_idle().await;

    assert_eq!(env.upload_session_count(), 1, "only one upload session should ever be created");
    assert_eq!(env.uploaded_content("notes.txt"), Some(second_save));
}

/// The file's remote etag changed since the draft began (someone else's
/// concurrent edit): the write-back queue must never overwrite it. It
/// uploads to a conflict-copy name instead, leaves the original untouched,
/// and reports `ConflictSaved`.
#[tokio::test]
async fn a_remote_change_since_the_draft_began_becomes_a_conflict_copy() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("shared.txt", 5, "e1")]).await;
    env.serve_file_content("shared.txt", b"abcde").await;

    let (vfs, mut rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));

    let node = vfs.tree().lookup(vfs.tree().root(), "shared.txt").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap(); // observes etag "e1" at draft-begin time.
    vfs.write(h, 0, b"local edit").await.unwrap(); // materializes with base_etag "e1".

    // Someone else's edit lands on the server before this draft uploads.
    env.set_remote_etag("shared.txt", "e2").await;

    vfs.close(h).await.unwrap();
    vfs.wait_for_writeback_idle().await;

    assert_eq!(env.upload_session_count(), 1, "exactly one upload — the conflict copy");
    assert_eq!(
        env.uploaded_content("shared.txt"),
        None,
        "the original must never be overwritten by a conflicting draft"
    );

    let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
    let conflict_name = format!("shared (conflict {today}).txt");
    assert!(conflict_name.contains("(conflict "));
    assert_eq!(
        env.uploaded_content(&conflict_name),
        Some(b"local edit".to_vec()),
        "the draft's content must land under the conflict-copy name instead"
    );

    let event = expect_event(&mut rx, |e| matches!(e, VfsEvent::ConflictSaved { .. })).await;
    match event {
        VfsEvent::ConflictSaved { original, conflict_copy } => {
            assert!(original.ends_with("shared.txt"));
            assert!(conflict_copy.contains("(conflict "));
        }
        other => panic!("unexpected event: {other:?}"),
    }
}

/// Phase-2 debt burn-down (cycle B): a SECOND conflicting edit landing on
/// the SAME file on the SAME day must not collide with the first same-day
/// conflict copy's deterministic name — without a uniqueness guard, both
/// target `"shared (conflict {today}).txt"` with `overwrite=false`, and the
/// second one is refused by the server (`ObjectExisted`) forever, since
/// retrying just re-sends the exact same request. Both copies must land
/// under DISTINCT names, and neither must clobber the other's content.
#[tokio::test]
async fn two_conflicts_on_the_same_day_get_distinct_names() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("shared.txt", 5, "e1")]).await;
    env.serve_file_content("shared.txt", b"abcde").await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));
    // A name collision is not transient (retrying the SAME name would just
    // collide again forever) and cycle B's fix must retarget immediately
    // rather than sleeping through the transient-failure backoff — this
    // keeps the test fast and, if a future regression made a collision
    // consume the backoff instead, would make that regression visible as a
    // slow test rather than silently passing slowly.
    vfs.set_retry_backoff_for_tests([Duration::from_millis(5), Duration::from_millis(5)]);

    let root = vfs.tree().root();
    let node = vfs.tree().lookup(root, "shared.txt").await.unwrap().unwrap().0;

    // First conflict: draft begins against etag "e1"; the remote moves to
    // "e2" before it uploads.
    let h1 = vfs.open(node).await.unwrap();
    vfs.write(h1, 0, b"first conflicting edit").await.unwrap();
    env.set_remote_etag("shared.txt", "e2").await;
    vfs.close(h1).await.unwrap();
    vfs.wait_for_writeback_idle().await;

    let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
    let first_conflict_name = format!("shared (conflict {today}).txt");
    assert_eq!(
        env.uploaded_content(&first_conflict_name),
        Some(b"first conflicting edit".to_vec()),
        "the first same-day conflict must land under the deterministic name"
    );

    // Second conflict, same original file, same day: draft begins against
    // the now-current etag "e2"; the remote moves again to "e3" before it
    // uploads. Without cycle B's fix, this targets the SAME deterministic
    // name as the first conflict above. A fresh lookup is needed first: the
    // first conflict's resolution invalidated "shared.txt"'s cached attrs
    // (see `VfsTree::invalidate_path`), and `getattr` never re-lists on its
    // own — exactly what a real frontend would do before a second open too.
    let node = vfs.lookup(root, "shared.txt").await.unwrap().unwrap().0;
    let h2 = vfs.open(node).await.unwrap();
    vfs.write(h2, 0, b"second conflicting edit").await.unwrap();
    env.set_remote_etag("shared.txt", "e3").await;
    vfs.close(h2).await.unwrap();
    vfs.wait_for_writeback_idle().await;

    let second_conflict_name = format!("shared (conflict {today}) 2.txt");
    assert_eq!(
        env.uploaded_content(&second_conflict_name),
        Some(b"second conflicting edit".to_vec()),
        "the second same-day conflict must land under a DIFFERENT name"
    );
    assert_eq!(
        env.uploaded_content(&first_conflict_name),
        Some(b"first conflicting edit".to_vec()),
        "the first conflict's copy must survive untouched by the second"
    );
}

/// Every upload attempt fails (session creation itself errors): after
/// exhausting `UPLOAD_RETRIES`, the draft is parked back `Pending` — never
/// dropped — and `UploadFailed{will_retry: true}` is reported. Once the
/// server heals, `retry_pending_uploads` re-arms it on demand and the save
/// finally reaches the server.
#[tokio::test]
async fn a_failed_upload_keeps_the_draft_and_retries_on_demand() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("flaky.txt", 5, "e1")]).await;
    env.serve_file_content("flaky.txt", b"abcde").await;
    env.fail_next_upload_sessions(UPLOAD_RETRIES as usize);

    let (vfs, mut rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));
    vfs.set_retry_backoff_for_tests([Duration::from_millis(20), Duration::from_millis(20)]);

    let node = vfs.tree().lookup(vfs.tree().root(), "flaky.txt").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap();
    let saved = b"new content".to_vec();
    vfs.write(h, 0, &saved).await.unwrap();
    vfs.close(h).await.unwrap();

    vfs.wait_for_writeback_idle().await;

    let event = expect_event(&mut rx, |e| matches!(e, VfsEvent::UploadFailed { .. })).await;
    assert!(
        matches!(&event, VfsEvent::UploadFailed { will_retry: true, .. }),
        "unexpected event: {event:?}"
    );
    assert_eq!(env.upload_session_count(), UPLOAD_RETRIES as usize);
    assert_eq!(env.uploaded_content("flaky.txt"), None, "nothing must have actually uploaded");

    // The draft's bytes must survive the failure — reopening still serves
    // them (D3), proving nothing was dropped when the upload gave up.
    let h2 = vfs.open(node).await.unwrap();
    let back = vfs.read(h2, 0, saved.len() as u32).await.unwrap();
    assert_eq!(back.as_ref(), &saved[..], "the draft's bytes must survive a failed upload");
    vfs.close(h2).await.unwrap();

    // The mock's injected-failure budget is exhausted: every session
    // creation from here on succeeds normally.
    let requeued = vfs.retry_pending_uploads().await;
    assert_eq!(requeued, 1);

    vfs.wait_for_writeback_idle().await;
    assert_eq!(env.uploaded_content("flaky.txt"), Some(saved));
}

/// A file that is only ever read, never written, must never trigger an
/// upload — there is no dirty draft to write back.
#[tokio::test]
async fn nothing_is_uploaded_for_a_file_only_read() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("readonly.txt", 5, "e1")]).await;
    env.serve_file_content("readonly.txt", b"abcde").await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();

    let node = vfs.tree().lookup(vfs.tree().root(), "readonly.txt").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap();
    let back = vfs.read(h, 0, 5).await.unwrap();
    assert_eq!(back.as_ref(), b"abcde");
    vfs.close(h).await.unwrap();

    vfs.wait_for_writeback_idle().await;

    assert_eq!(env.upload_session_count(), 0);
}

/// Review finding 2 (pinning): a normal save must report its outcome
/// events in the right ORDER — `UploadQueued` when the draft is armed,
/// then `UploadSucceeded` once it lands — not just "both showed up
/// somewhere in the channel eventually". `expect_event` (used by the other
/// tests) skips anything that doesn't match its predicate and so cannot
/// tell a dropped or reordered event from a correct sequence; this test
/// uses `collect_events` specifically to close that gap.
#[tokio::test]
async fn a_successful_save_emits_queued_then_succeeded_in_order() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("ordered.txt", 5, "e1")]).await;
    env.serve_file_content("ordered.txt", b"abcde").await;

    let (vfs, mut rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));

    let node = vfs.tree().lookup(vfs.tree().root(), "ordered.txt").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap();
    vfs.truncate(h, 0).await.unwrap();
    vfs.write(h, 0, b"ordered save").await.unwrap();
    vfs.close(h).await.unwrap();

    vfs.wait_for_writeback_idle().await;

    let events = collect_events(&mut rx, 2).await;
    match &events[..] {
        [VfsEvent::UploadQueued { remote_path: queued }, VfsEvent::UploadSucceeded { remote_path: succeeded, .. }] =>
        {
            assert!(queued.ends_with("ordered.txt"));
            assert!(succeeded.ends_with("ordered.txt"));
        }
        other => panic!("expected [UploadQueued, UploadSucceeded] in order, got {other:?}"),
    }
}

/// Review finding 3 (pinning): the write-back queue drains sequentially,
/// one upload at a time (YAGNI on parallelism per the plan) — never two
/// sessions "in flight" together. Two files are saved in the same debounce
/// window so both their timers fire close together; an artificial per-chunk
/// delay widens the window in which a broken `upload_gate` would actually
/// let both sessions overlap (real loopback HTTP is otherwise fast enough
/// that even a broken gate could get lucky and still look sequential).
/// `max_concurrent_uploads` is the cheapest honest signal available here:
/// the local storage policy has no completion/callback call to hook (see
/// `expect_uploads`'s doc), so the mock infers "session no longer in
/// flight" from its last EXPECTED chunk (by declared size) having arrived —
/// exactly the same event that ends `Uploader::upload`'s chunk phase.
#[tokio::test]
async fn uploads_drain_one_at_a_time() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![
        remote_file("alpha.bin", 20, "e1"),
        remote_file("beta.bin", 20, "e1"),
    ])
    .await;
    env.serve_file_content("alpha.bin", &[1u8; 20]).await;
    env.serve_file_content("beta.bin", &[2u8; 20]).await;
    env.slow_down_chunk_uploads(Duration::from_millis(50));

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));

    let root = vfs.tree().root();
    let alpha = vfs.tree().lookup(root, "alpha.bin").await.unwrap().unwrap().0;
    let beta = vfs.tree().lookup(root, "beta.bin").await.unwrap().unwrap().0;

    let alpha_bytes = vec![9u8; 20];
    let beta_bytes = vec![8u8; 20];

    let ha = vfs.open(alpha).await.unwrap();
    vfs.truncate(ha, 0).await.unwrap();
    vfs.write(ha, 0, &alpha_bytes).await.unwrap();
    vfs.close(ha).await.unwrap(); // arms alpha's debounce timer.

    let hb = vfs.open(beta).await.unwrap();
    vfs.truncate(hb, 0).await.unwrap();
    vfs.write(hb, 0, &beta_bytes).await.unwrap();
    vfs.close(hb).await.unwrap(); // arms beta's debounce timer, moments later.

    vfs.wait_for_writeback_idle().await;

    assert_eq!(env.upload_session_count(), 2, "both files must have uploaded");
    assert_eq!(env.uploaded_content("alpha.bin"), Some(alpha_bytes));
    assert_eq!(env.uploaded_content("beta.bin"), Some(beta_bytes));
    assert_eq!(
        env.max_concurrent_uploads(),
        1,
        "the write-back queue must drain sequentially — two sessions were in flight at once"
    );
}

/// Review finding 1 (durability), superseded by Task 9's promoted fix: a
/// reopen of a file that already has an active draft must never strand an
/// acknowledged save. Originally this was guaranteed by ORDERING — `open()`
/// only cancelled the write-back debounce timer / flipped the draft back to
/// `Editing` after its fallible download-URL fetch had actually succeeded,
/// so a failed fetch (e.g. offline) could never leave the draft `Editing`
/// with no timer and no handle to close it again. Task 9 removes the
/// fallible step itself: a drafted reopen never needs a download URL at
/// all (drafted reads are served from the draft), so the fetch below is
/// never even attempted, and the injected failure is never consumed —
/// stranding is now impossible by construction, not merely by position.
#[tokio::test]
async fn a_reopen_of_a_pending_draft_never_strands_it_even_if_offline() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("offline.txt", 5, "e1")]).await;
    env.serve_file_content("offline.txt", b"abcde").await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    // Wide enough that the debounce timer armed by `close` below is still
    // very much alive (and thus still cancellable) at the moment the
    // reopen is attempted.
    vfs.set_debounce_for_tests(Duration::from_millis(300));

    let node = vfs.tree().lookup(vfs.tree().root(), "offline.txt").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap(); // 1st (and, per the assertion below, ONLY) file/url fetch.
    let saved = b"saved offline".to_vec();
    vfs.write(h, 0, &saved).await.unwrap();
    vfs.close(h).await.unwrap(); // Pending, debounce armed.

    // Simulate being offline for exactly the fetch a reopen used to
    // perform — the point of this test is that it no longer matters: a
    // draft already exists, so `open()` skips the fetch and never even
    // sees this injected failure.
    env.fail_next_file_url_requests(1);
    let reopen = vfs.open(node).await;
    assert!(reopen.is_ok(), "reopening a drafted file must never need the network at all");
    assert_eq!(
        env.file_url_request_count("offline.txt"),
        1,
        "the reopen must not have attempted a second download-url fetch"
    );
    vfs.close(reopen.unwrap()).await.unwrap(); // Pending again, a fresh debounce armed.

    vfs.wait_for_writeback_idle().await;

    assert_eq!(
        env.uploaded_content("offline.txt"),
        Some(saved),
        "an acknowledged save must always eventually upload"
    );
}

// ---------------------------------------------------------------------
// Task 9: drafts survive a restart.
// ---------------------------------------------------------------------

/// Quit mid-upload, relaunch: the edit still reaches the server. A draft
/// left `Pending` at shutdown (every upload attempt exhausted before the
/// process died) must be re-enqueued at the very next `Vfs::new`, not left
/// waiting for a manual `retry_pending_uploads` call nobody would think to
/// make.
#[tokio::test]
async fn pending_drafts_upload_after_a_restart() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("resume.txt", 5, "e1")]).await;
    env.serve_file_content("resume.txt", b"abcde").await;
    // Every attempt across the whole first close's retry cycle fails, so
    // the draft is genuinely parked `Pending` — nothing uploaded yet —
    // when the app "quits" below.
    env.fail_next_upload_sessions(UPLOAD_RETRIES as usize);

    let saved = b"saved before quitting".to_vec();
    {
        let (vfs, mut rx) = Vfs::new(
            env.client(),
            common::REMOTE_BASE.into(),
            env.cache_dir(),
            DEFAULT_CACHE_MAX_BYTES,
        )
        .unwrap();
        vfs.set_debounce_for_tests(Duration::from_millis(20));
        vfs.set_retry_backoff_for_tests([Duration::from_millis(20), Duration::from_millis(20)]);

        let node = vfs.tree().lookup(vfs.tree().root(), "resume.txt").await.unwrap().unwrap().0;
        let h = vfs.open(node).await.unwrap();
        vfs.write(h, 0, &saved).await.unwrap();
        vfs.close(h).await.unwrap();

        vfs.wait_for_writeback_idle().await;

        let event = expect_event(&mut rx, |e| matches!(e, VfsEvent::UploadFailed { .. })).await;
        assert!(
            matches!(&event, VfsEvent::UploadFailed { will_retry: true, .. }),
            "unexpected event: {event:?}"
        );
        assert_eq!(env.upload_session_count(), UPLOAD_RETRIES as usize);
        assert_eq!(
            env.uploaded_content("resume.txt"),
            None,
            "nothing must have uploaded before the (simulated) quit"
        );
        // `vfs` and `rx` drop here: simulates quitting the app entirely
        // while the draft is still parked `Pending` on disk.
    }

    // The mock's injected-failure budget is exhausted: every upload-session
    // creation from here on succeeds normally, simulating the network (or
    // server) healing while the app was closed.
    let (vfs2, _rx2) = Vfs::new(
        env.client(),
        common::REMOTE_BASE.into(),
        env.cache_dir(),
        DEFAULT_CACHE_MAX_BYTES,
    )
    .unwrap();

    // Bounded rather than a bare `wait_for_writeback_idle`: if the restart
    // never re-enqueues the pending draft, `busy` is 0 from the very start
    // and an unbounded wait would return immediately without proving
    // anything either way — the deadline instead gives the (possibly
    // absent) re-enqueue a real chance to run and finish before the
    // assertion below is checked.
    let _ = tokio::time::timeout(Duration::from_secs(5), vfs2.wait_for_writeback_idle()).await;

    assert_eq!(
        env.uploaded_content("resume.txt"),
        Some(saved),
        "a draft still Pending at the last quit must upload after the next launch"
    );
}

/// The app quits (or crashes) while an editor still holds the file open:
/// on Linux a FUSE handle stays open for as long as the editor keeps the
/// document, so the draft is still `Editing` on disk with no `close` ever
/// coming. The written bytes are already in the draft; the next launch
/// must upload them instead of showing the edit locally forever while the
/// server never receives it.
#[tokio::test]
async fn an_edit_still_open_when_the_app_quit_uploads_after_the_restart() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("open.txt", 5, "e1")]).await;
    env.serve_file_content("open.txt", b"abcde").await;

    let saved = b"typed, saved, app quit with the file still open".to_vec();
    {
        let (vfs, _rx) = Vfs::new(
            env.client(),
            common::REMOTE_BASE.into(),
            env.cache_dir(),
            DEFAULT_CACHE_MAX_BYTES,
        )
        .unwrap();
        let node = vfs.tree().lookup(vfs.tree().root(), "open.txt").await.unwrap().unwrap().0;
        let h = vfs.open(node).await.unwrap();
        vfs.write(h, 0, &saved).await.unwrap();
        // No close: `vfs` drops with the handle still open.
    }
    assert_eq!(env.uploaded_content("open.txt"), None);

    let (vfs2, _rx2) = Vfs::new(
        env.client(),
        common::REMOTE_BASE.into(),
        env.cache_dir(),
        DEFAULT_CACHE_MAX_BYTES,
    )
    .unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(5), vfs2.wait_for_writeback_idle()).await;

    assert_eq!(
        env.uploaded_content("open.txt"),
        Some(saved),
        "an edit left open at the last quit must upload after the next launch"
    );
}

// ---------------------------------------------------------------------
// Promoted fix from Task 8's review: `open()` of a Pending LOCAL-ONLY
// created draft must not fail trying to fetch a download URL for a path
// the server has never heard of.
// ---------------------------------------------------------------------

/// A brand new file (`create`, no remote counterpart) can be reopened
/// before its very first upload lands. Before this fix, `open()`
/// unconditionally fetched a download URL, and a locally-created file has
/// nothing on the server yet for that fetch to resolve — every
/// save-close-reopen on a brand new file errored until the pending upload
/// finally drained.
#[tokio::test]
async fn a_new_file_can_be_reopened_before_its_upload_lands() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(300));

    let root = vfs.tree().root();
    let (node, h1) = vfs.create(root, "brand-new.txt").await.unwrap();
    let first_version = b"first version".to_vec();
    vfs.write(h1, 0, &first_version).await.unwrap();
    vfs.close(h1).await.unwrap(); // Pending, debounce armed; the upload has not landed yet.

    // A real server has no `file/url` answer for a uri it has never heard
    // of — simulated here the same way `a_reopen_of_a_pending_draft_never_
    // strands_it_even_if_offline` simulates being offline for that same
    // endpoint. Reopen well within the debounce window, exactly the
    // save-close-reopen pattern a real editor performs.
    env.fail_next_file_url_requests(1);
    let (looked_up_node, _attr) = vfs.lookup(root, "brand-new.txt").await.unwrap().unwrap();
    assert_eq!(looked_up_node, node);
    let h2 = vfs
        .open(looked_up_node)
        .await
        .expect("reopening a not-yet-uploaded new file must succeed");

    let back = vfs.read(h2, 0, first_version.len() as u32).await.unwrap();
    assert_eq!(
        back.as_ref(),
        &first_version[..],
        "the reopened handle must read the draft's own bytes"
    );

    let second_version = b"second version, overwrites".to_vec();
    vfs.truncate(h2, 0).await.unwrap();
    vfs.write(h2, 0, &second_version).await.unwrap();
    vfs.close(h2).await.unwrap(); // Pending again, a fresh debounce armed.

    vfs.wait_for_writeback_idle().await;

    assert_eq!(env.upload_session_count(), 1, "only one upload session should ever be created");
    assert_eq!(
        env.uploaded_content("brand-new.txt"),
        Some(second_version),
        "the eventual upload must carry the SECOND version's bytes"
    );
}

// ---------------------------------------------------------------------
// Coordinator review (Task 10 fix round): a draft that ends up stuck
// `Uploading` in memory with nothing actually processing it any more (e.g.
// a rename racing a firing debounce timer — see
// `WriteBackQueue::migrate_armed_timer`'s doc, case (b)) must still be
// recoverable through the SAME hook phase 4 already wires to reconnect
// (`retry_pending_uploads`), not only at the next full app restart.
// ---------------------------------------------------------------------

/// Reproducing the actual microsecond scheduling race that strands a draft
/// in `Uploading` is not attempted here — it depends on OS thread timing
/// inside a production `process()` call this test has no hook into. Instead
/// this forces the exact END STATE such a stranded cycle leaves behind
/// (`DraftState::Uploading`, with no `run`/`process` call anywhere actually
/// owning the path) directly via `set_draft_state_for_tests`, and pins the
/// guarantee that actually matters: `retry_pending_uploads` recovers it.
#[tokio::test]
async fn a_stuck_uploading_draft_is_recovered_by_retry() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("stuck.txt", 5, "e1")]).await;
    env.serve_file_content("stuck.txt", b"abcde").await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();

    let node = vfs.tree().lookup(vfs.tree().root(), "stuck.txt").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap();
    let saved = b"stuck upload bytes".to_vec();
    vfs.write(h, 0, &saved).await.unwrap(); // materializes a draft, state `Editing`.

    // Force the draft straight to `Uploading` WITHOUT ever going through
    // `close`/a debounce timer/`process` — simulating exactly the state a
    // stranded cycle leaves behind: `Uploading` on disk, but nothing
    // genuinely running for this path.
    vfs.set_draft_state_for_tests(&uri_of("stuck.txt"), DraftState::Uploading)
        .await
        .unwrap();

    let requeued = vfs.retry_pending_uploads().await;
    assert_eq!(
        requeued, 1,
        "a stuck Uploading draft with nothing actually in flight must be recovered"
    );

    vfs.wait_for_writeback_idle().await;
    assert_eq!(
        env.uploaded_content("stuck.txt"),
        Some(saved),
        "the stranded draft must eventually reach the server once recovered"
    );
}

// ---------------------------------------------------------------------
// Final review, finding 1 (critical): a write acknowledged while an upload
// of the SAME draft is in flight must never be lost. Sequence: close arms
// the debounce, the timer fires, the upload starts (slowly); the user
// reopens (the timer already fired, so `cancel` correctly declines to flip
// the state) and writes new bytes into the still-existing draft; the upload
// then succeeds. The success handler used to `remove` the draft
// unconditionally — deleting the data file WITH the post-snapshot bytes.
// That write was acknowledged; losing it violates spec §5 ("never lose a
// byte").
// ---------------------------------------------------------------------

#[tokio::test]
async fn a_write_during_an_inflight_upload_is_never_lost() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("live.txt", 5, "e1")]).await;
    env.serve_file_content("live.txt", b"abcde").await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));
    // Slow every chunk so the first upload verifiably stays in flight while
    // the reopen+write below happens: 13 bytes over 5-byte chunks is three
    // chunks, ≥450ms in flight — orders of magnitude wider than the purely
    // local reopen/write/close it must overlap with.
    env.slow_down_chunk_uploads(Duration::from_millis(150));

    let node = vfs.tree().lookup(vfs.tree().root(), "live.txt").await.unwrap().unwrap().0;
    let h1 = vfs.open(node).await.unwrap();
    vfs.truncate(h1, 0).await.unwrap();
    let first = b"first version".to_vec();
    vfs.write(h1, 0, &first).await.unwrap();
    vfs.close(h1).await.unwrap(); // Pending, debounce armed.

    // Wait (bounded) until the upload is genuinely in flight: the session
    // only exists once the timer fired and `process` flipped the draft to
    // `Uploading` — the exact window the reopen below must land in.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while env.upload_session_count() == 0 {
        assert!(tokio::time::Instant::now() < deadline, "the armed upload never started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Reopen mid-upload and write NEW bytes. `write` returning Ok is the
    // acknowledgment — from this point on, these bytes must reach the
    // server no matter what the in-flight upload does.
    let h2 = vfs.open(node).await.unwrap();
    let second = b"SECOND WRITE MUST WIN".to_vec();
    vfs.write(h2, 0, &second).await.unwrap();
    vfs.close(h2).await.unwrap();
    env.slow_down_chunk_uploads(Duration::ZERO); // the follow-up needn't crawl

    vfs.wait_for_writeback_idle().await;

    assert_eq!(
        env.uploaded_content("live.txt"),
        Some(second),
        "the FINAL uploaded content must be the write acknowledged during the in-flight upload"
    );
    assert_eq!(
        env.upload_session_count(),
        2,
        "the newer bytes must go up in a second session, after the in-flight one landed"
    );
    assert_eq!(
        vfs.retry_pending_uploads().await,
        0,
        "once the second upload landed, nothing may be left parked"
    );
}

// ---------------------------------------------------------------------
// Final review, finding 2 (important): a handle opened while a draft
// existed carries no download URL and a frozen pre-upload size. Once the
// upload succeeds and removes the draft, such a handle's reads used to fall
// through to the block cache — silently serving stale materialization-era
// blocks (or empty reads for created files). Ruling shipped: purge the
// file's block-cache entry on upload success, and make the no-draft+no-URL
// read fail loudly with a distinct error — loud beats silently-stale.
// ---------------------------------------------------------------------

#[tokio::test]
async fn a_handle_kept_open_across_its_upload_fails_loudly() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    let original: Vec<u8> = (0..=255u8).cycle().take(4096).collect();
    env.set_remote_files(vec![remote_file("held.bin", original.len() as i64, "e1")]).await;
    env.serve_file_content("held.bin", &original).await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));

    let node = vfs.tree().lookup(vfs.tree().root(), "held.bin").await.unwrap().unwrap().0;
    let h1 = vfs.open(node).await.unwrap();
    // Partial write: materializes the original through the cache (warming
    // it under etag e1 — exactly the stale blocks a broken read would later
    // serve) and patches the draft.
    vfs.write(h1, 100, b"PATCHED!!!").await.unwrap();

    // Opened WHILE the draft exists: no download URL, reads from the draft.
    let h2 = vfs.open(node).await.unwrap();
    let during = vfs.read(h2, 100, 10).await.unwrap();
    assert_eq!(during.as_ref(), b"PATCHED!!!", "a drafted handle reads the draft");

    // h2 still open: this close does not arm (`two_handles.rs`). The draft
    // is uploaded and removed under h2 anyway by a retry sweep (reconnect,
    // parked retry), which queues `Pending` drafts whatever is open.
    vfs.close(h1).await.unwrap();
    vfs.set_draft_state_for_tests(&uri_of("held.bin"), DraftState::Pending).await.unwrap();
    vfs.retry_pending_uploads().await;
    vfs.wait_for_writeback_idle().await;

    // The draft is gone and h2's frozen view cannot be served honestly any
    // more: the read must fail loudly with the distinct stale-handle error,
    // never silently serve the pre-edit bytes still cached under e1.
    let read = vfs.read(h2, 100, 10).await;
    let err = read.expect_err(
        "a read on a handle that outlived its draft's upload must fail loudly, \
         not serve stale pre-edit blocks",
    );
    assert!(
        err.downcast_ref::<StaleHandleError>().is_some(),
        "the failure must be the distinct stale-handle error (frontends map it \
         to EIO/ESTALE), got: {err:#}"
    );
    vfs.close(h2).await.unwrap(); // closing the stale handle stays clean
}

/// Finding 2's purge, observed through the facade: after an upload lands,
/// a FRESH open must genuinely refetch the file — never serve the
/// pre-upload blocks the materialization warmed the cache with. The mock's
/// listing etag deliberately does NOT change across the upload, mirroring
/// the real-world window where the listing hasn't caught up with the new
/// entity yet (D6's etag refresh is explicitly best-effort): the fresh
/// open then keys the OLD etag, so `read_block`'s etag-mismatch
/// self-invalidation cannot help — only the success-path purge does.
#[tokio::test]
async fn a_fresh_open_after_upload_serves_the_uploaded_content_not_stale_blocks() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    let original: Vec<u8> = (0..=255u8).cycle().take(4096).collect();
    env.set_remote_files(vec![remote_file("refetch.bin", original.len() as i64, "e1")]).await;
    env.serve_file_content("refetch.bin", &original).await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));

    let node = vfs.tree().lookup(vfs.tree().root(), "refetch.bin").await.unwrap().unwrap().0;
    let h1 = vfs.open(node).await.unwrap();
    let warmed = vfs.read(h1, 0, original.len() as u32).await.unwrap();
    assert_eq!(warmed.as_ref(), &original[..]);
    vfs.write(h1, 100, b"PATCHED!!!").await.unwrap(); // draft = original + patch
    vfs.close(h1).await.unwrap();
    vfs.wait_for_writeback_idle().await;

    let mut edited = original.clone();
    edited[100..110].copy_from_slice(b"PATCHED!!!");
    assert_eq!(env.uploaded_content("refetch.bin"), Some(edited.clone()));
    // The "server" now stores what was uploaded — same etag in the listing.
    env.serve_file_content("refetch.bin", &edited).await;

    let h2 = vfs.open(node).await.unwrap();
    let back = vfs.read(h2, 0, edited.len() as u32).await.unwrap();
    assert_eq!(
        back.as_ref(),
        &edited[..],
        "a fresh open after the upload must refetch the uploaded content, not \
         serve the pre-upload blocks still cached under the unchanged etag"
    );
}

// ---------------------------------------------------------------------
// Phase-4 obligation (carried from phase 2): the VfsEvent channel must be
// reconstruction-complete — every UploadQueued eventually gets exactly one
// terminal counterpart. These three tests pin the three sites that
// previously had none: a reopen cancelling the still-armed timer, an
// unlink dropping a queued draft, and a rename migrating one.
// ---------------------------------------------------------------------

/// Reopening a file for write before its debounce timer fires cancels that
/// upload cycle outright: `UploadCancelled` closes it out. The second
/// close/save starts a genuinely NEW cycle — a fresh `UploadQueued`,
/// eventually `UploadSucceeded` — and only one upload session is ever
/// created (the cancelled cycle never uploaded anything).
#[tokio::test]
async fn reopening_before_the_debounce_fires_emits_cancelled_then_a_new_cycle() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("cancel-me.txt", 5, "e1")]).await;
    env.serve_file_content("cancel-me.txt", b"abcde").await;

    let (vfs, mut rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(300));

    let node = vfs.tree().lookup(vfs.tree().root(), "cancel-me.txt").await.unwrap().unwrap().0;

    let h1 = vfs.open(node).await.unwrap();
    vfs.truncate(h1, 0).await.unwrap();
    vfs.write(h1, 0, b"first save").await.unwrap();
    vfs.close(h1).await.unwrap(); // Pending, debounce armed.

    // Reopen well within the debounce window: this must cancel the armed
    // timer outright, not merely let it fire and upload stale bytes.
    let h2 = vfs.open(node).await.unwrap();
    let second_save = b"second save".to_vec();
    vfs.write(h2, 0, &second_save).await.unwrap();
    vfs.close(h2).await.unwrap(); // Pending again, a fresh debounce armed.

    vfs.wait_for_writeback_idle().await;

    let events = collect_events(&mut rx, 4).await;
    match &events[..] {
        [VfsEvent::UploadQueued { remote_path: q1 }, VfsEvent::UploadCancelled { remote_path: c1 }, VfsEvent::UploadQueued { remote_path: q2 }, VfsEvent::UploadSucceeded { remote_path: s1, .. }] =>
        {
            assert!(q1.ends_with("cancel-me.txt"));
            assert!(c1.ends_with("cancel-me.txt"));
            assert!(q2.ends_with("cancel-me.txt"));
            assert!(s1.ends_with("cancel-me.txt"));
        }
        other => panic!("expected [Queued, Cancelled, Queued, Succeeded] in order, got {other:?}"),
    }
    assert_eq!(env.upload_session_count(), 1, "only one upload session should ever be created");
    assert_eq!(env.uploaded_content("cancel-me.txt"), Some(second_save));
}

/// Unlinking a file whose save is still debounced (queued but not yet
/// uploaded) cancels that cycle instead of letting it upload into the void:
/// `UploadCancelled` closes it out, and nothing is ever uploaded.
#[tokio::test]
async fn unlinking_a_queued_draft_before_upload_emits_cancelled_and_uploads_nothing() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.expect_namespace_ops().await;
    env.set_remote_files(vec![remote_file("doomed.txt", 5, "e1")]).await;
    env.serve_file_content("doomed.txt", b"abcde").await;

    let (vfs, mut rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(300));

    let root = vfs.tree().root();
    let node = vfs.tree().lookup(root, "doomed.txt").await.unwrap().unwrap().0;

    let h = vfs.open(node).await.unwrap();
    vfs.write(h, 0, b"about to be deleted").await.unwrap();
    vfs.close(h).await.unwrap(); // Pending, debounce armed.

    vfs.unlink(root, "doomed.txt").await.expect("unlink should succeed before the debounce fires");

    let events = collect_events(&mut rx, 2).await;
    match &events[..] {
        [VfsEvent::UploadQueued { remote_path: q }, VfsEvent::UploadCancelled { remote_path: c }] => {
            assert!(q.ends_with("doomed.txt"));
            assert!(c.ends_with("doomed.txt"));
        }
        other => panic!("expected [Queued, Cancelled], got {other:?}"),
    }

    vfs.wait_for_writeback_idle().await;
    assert_eq!(env.upload_session_count(), 0, "an unlinked queued draft must never be uploaded");
}

/// Renaming a file whose save is still debounced migrates that cycle to the
/// new path instead of silently vanishing (see
/// `WriteBackQueue::migrate_armed_timer`'s doc): `UploadRenamed{from, to}`
/// closes out the OLD cycle, a fresh `UploadQueued` opens a new one under
/// `to`, and the eventual success carries the NEW path.
#[tokio::test]
async fn renaming_a_queued_draft_before_upload_emits_renamed_and_uploads_under_the_new_path() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.expect_namespace_ops().await;
    env.set_remote_files(vec![remote_file("old-name.txt", 5, "e1")]).await;
    env.serve_file_content("old-name.txt", b"abcde").await;

    let (vfs, mut rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(300));

    let root = vfs.tree().root();
    let node = vfs.tree().lookup(root, "old-name.txt").await.unwrap().unwrap().0;

    let h = vfs.open(node).await.unwrap();
    let saved = b"renamed before upload".to_vec();
    vfs.write(h, 0, &saved).await.unwrap();
    vfs.close(h).await.unwrap(); // Pending, debounce armed under the OLD path.

    vfs.rename(root, "old-name.txt", root, "new-name.txt")
        .await
        .expect("rename should succeed before the debounce fires");

    let events = collect_events(&mut rx, 3).await;
    match &events[..] {
        [VfsEvent::UploadQueued { remote_path: q }, VfsEvent::UploadRenamed { from, to }, VfsEvent::UploadQueued { remote_path: q2 }] =>
        {
            assert!(q.ends_with("old-name.txt"));
            assert!(from.ends_with("old-name.txt"));
            assert!(to.ends_with("new-name.txt"));
            assert!(q2.ends_with("new-name.txt"));
        }
        other => panic!("expected [Queued, Renamed, Queued] in order, got {other:?}"),
    }

    vfs.wait_for_writeback_idle().await;

    let succeeded = expect_event(&mut rx, |e| matches!(e, VfsEvent::UploadSucceeded { .. })).await;
    assert!(
        matches!(&succeeded, VfsEvent::UploadSucceeded { remote_path, .. } if remote_path.ends_with("new-name.txt")),
        "the eventual success must carry the NEW path, got: {succeeded:?}"
    );
    assert_eq!(env.uploaded_content("new-name.txt"), Some(saved));
    assert_eq!(env.uploaded_content("old-name.txt"), None);
}

// ---------------------------------------------------------------------
// Fix round 1 (reviewer finding): `Vfs::open`'s reopen-cancel path used to
// send `UploadCancelled` only AFTER a fallible `DraftStore::set_state`
// persist call, guarded by `?` — an IO fault at that exact instant would
// make `open()` return early with the terminal event silently swallowed,
// even though `WriteBackQueue::cancel`'s `abort()` just above it had
// already irreversibly committed to the cancellation (nothing will ever
// fire for that cycle through the normal timer path again). The fix sends
// the event immediately once `cancel()` reports `true`, before the fallible
// persist call — mirroring `Vfs::unlink`'s already-correct ordering.
// ---------------------------------------------------------------------

/// The terminal event must fire even when the disk persist that follows the
/// (already-irreversible) timer cancellation fails. Pins the fix via
/// `Vfs::fail_next_draft_persist_for_tests`, a fault-injection hook on
/// `DraftStore::set_state` — not a scheduling race, so this is fully
/// deterministic.
#[tokio::test]
async fn a_reopen_cancel_still_emits_cancelled_even_if_persisting_editing_fails() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("flaky-persist.txt", 5, "e1")]).await;
    env.serve_file_content("flaky-persist.txt", b"abcde").await;

    let (vfs, mut rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(300));

    let node = vfs.tree().lookup(vfs.tree().root(), "flaky-persist.txt").await.unwrap().unwrap().0;
    let h1 = vfs.open(node).await.unwrap();
    vfs.write(h1, 0, b"queued").await.unwrap();
    vfs.close(h1).await.unwrap(); // Pending, debounce armed.

    // Simulate a disk fault on exactly the persistence step that follows
    // the timer cancel inside `open`'s reopen-cancel block.
    vfs.fail_next_draft_persist_for_tests().await;

    let reopen = vfs.open(node).await;
    assert!(
        reopen.is_err(),
        "the injected persistence failure must still surface as an error to the caller"
    );

    // The terminal event must have fired regardless — the timer's abort()
    // is the commitment point, not the disk write that follows it.
    let event = expect_event(&mut rx, |e| matches!(e, VfsEvent::UploadCancelled { .. })).await;
    assert!(
        matches!(&event, VfsEvent::UploadCancelled { remote_path } if remote_path.ends_with("flaky-persist.txt")),
        "unexpected event: {event:?}"
    );
}

// ---------------------------------------------------------------------
// Phase 4 (this task): mount robustness + write-back hardening — the
// three write-back-side deliverables from the task brief's Step 1(c-e).
// ---------------------------------------------------------------------

/// Step 1(c): the etag ping-pong. Two open handles on the SAME path,
/// straddling a remote rewrite: `h1` opened against the original content
/// (etag "e1"), then the "server" is rewritten under a NEW etag ("e2")
/// before `h2` opens. Both handles then read repeatedly, alternating.
/// Before this task's fix, the on-disk block-cache entry was keyed by
/// PATH HASH ALONE, so every read under one handle's etag purged the
/// OTHER handle's already-cached blocks (`BlockCache::read_block`'s old
/// etag-mismatch branch) — an unbounded re-fetch storm, one download per
/// alternating read. This asserts the total download count for the file
/// stays bounded (exactly one fetch per handle's first read; every read
/// after that must be served from each handle's own, no-longer-colliding
/// cache entry) regardless of how many times the two handles alternate.
#[tokio::test]
async fn two_open_handles_across_a_remote_rewrite_do_not_ping_pong_downloads() {
    let env = VfsTestEnv::new().await;
    let original = vec![1u8; 4096];
    let rewritten = vec![2u8; 4096];
    env.set_remote_files(vec![remote_file("shared-read.bin", original.len() as i64, "e1")]).await;
    env.serve_file_content("shared-read.bin", &original).await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();

    let root = vfs.tree().root();
    let node1 = vfs.lookup(root, "shared-read.bin").await.unwrap().unwrap().0;
    let h1 = vfs.open(node1).await.unwrap();
    let r1 = vfs.read(h1, 0, original.len() as u32).await.unwrap();
    assert_eq!(r1.as_ref(), &original[..]);

    // Someone else rewrites the file remotely, under a new etag — the
    // tree's cached attrs for this path must be invalidated so the next
    // lookup actually observes it (mirrors a real frontend's own
    // lookup-before-open sequence).
    env.set_remote_etag("shared-read.bin", "e2").await;
    env.serve_file_content("shared-read.bin", &rewritten).await;
    vfs.tree().invalidate_path(&uri_of("shared-read.bin")).await;

    let node2 = vfs.lookup(root, "shared-read.bin").await.unwrap().unwrap().0;
    let h2 = vfs.open(node2).await.unwrap();
    let r2 = vfs.read(h2, 0, rewritten.len() as u32).await.unwrap();
    assert_eq!(r2.as_ref(), &rewritten[..]);

    // Alternate reads between the two still-open handles several times —
    // the ping-pong storm (pre-fix) would re-download on EVERY one of
    // these, since each handle's etag differs and shares the old
    // path-hash-only cache directory with the other.
    for _ in 0..5 {
        let a = vfs.read(h1, 0, original.len() as u32).await.unwrap();
        assert_eq!(a.as_ref(), &original[..], "h1 must keep reading the ORIGINAL content");
        let b = vfs.read(h2, 0, rewritten.len() as u32).await.unwrap();
        assert_eq!(b.as_ref(), &rewritten[..], "h2 must keep reading the REWRITTEN content");
    }

    // Bounded: exactly one download per handle's first read (2 total) is
    // what a correct, non-colliding cache produces; the pre-fix ping-pong
    // would have re-downloaded on every one of the 10 additional
    // alternating reads above (up to 12 total). A generous-but-still-
    // discriminating bound catches the storm without being brittle about
    // the exact count.
    let downloads = env.download_requests("shared-read.bin").len();
    assert!(
        downloads <= 3,
        "etag ping-pong: {downloads} downloads for one file across two handles — each handle's \
         own cache entry must survive the other handle's reads under a different etag, not \
         evict it every time"
    );
}

/// Step 1(d): two concurrent `retry_pending_uploads` callers (e.g. two
/// overlapping reconnect events) must not both independently re-enqueue
/// the SAME pending draft — exactly one recovery enqueue, hence exactly
/// one upload session, no matter how many callers race the call at once.
#[tokio::test]
async fn concurrent_retry_pending_uploads_enqueue_exactly_once() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("racy-retry.txt", 5, "e1")]).await;
    env.serve_file_content("racy-retry.txt", b"abcde").await;
    // Every upload attempt fails, so the draft stays `Pending` forever —
    // this test only cares about how many times an upload attempt (a
    // session-creation request) is ever launched for the ONE draft, never
    // about it actually succeeding.
    env.fail_next_upload_sessions(1000);

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));
    // Small but real backoff: each of the (up to) two racing cycles below
    // retries `UPLOAD_RETRIES` times before giving up, and this test needs
    // both to fully settle quickly, not sit through minutes of backoff.
    vfs.set_retry_backoff_for_tests([Duration::from_millis(5), Duration::from_millis(5)]);

    let node = vfs.tree().lookup(vfs.tree().root(), "racy-retry.txt").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap();
    vfs.write(h, 0, b"racy!").await.unwrap();
    vfs.close(h).await.unwrap(); // Pending, debounce armed.

    // Let the debounce fire and the first (failing) upload attempt run and
    // park the draft back `Pending` — this is the ordinary "offline,
    // exhausted retries, waiting for reconnect" state `retry_pending_uploads`
    // is meant to recover from.
    vfs.wait_for_writeback_idle().await;

    let before = env.upload_session_count();

    // Two callers racing `retry_pending_uploads` at once — e.g. two
    // reconnect notifications arriving close together.
    let (a, b) = tokio::join!(vfs.retry_pending_uploads(), vfs.retry_pending_uploads());
    assert_eq!(a + b, 1, "exactly one of the two racing callers must claim the single pending draft");

    vfs.wait_for_writeback_idle().await;

    // Each independent recovery CYCLE retries `UPLOAD_RETRIES` times before
    // giving up (every session-creation attempt is a mocked failure) — so
    // a genuinely single recovery costs exactly `UPLOAD_RETRIES` session
    // creations, while the pre-fix duplicate-enqueue bug would cost
    // `2 * UPLOAD_RETRIES` (two independent, overlapping cycles for the
    // same draft, serialized by `upload_gate` but never deduplicated).
    let after = env.upload_session_count();
    assert_eq!(
        after - before,
        UPLOAD_RETRIES as usize,
        "two concurrent retry_pending_uploads callers must produce exactly ONE recovery cycle's \
         worth of upload attempts for the one pending draft, not one per caller"
    );
}

/// Step 1(e): a panic unwinding through an in-progress upload must not
/// leak the draft's path in `WriteBackQueue`'s `in_flight` set forever.
/// The panic hook (`panic_next_upload_for_tests`) fires right after
/// `process` flips the draft's state to `Uploading`, so the draft is left
/// stranded in that state — exactly the shape `retry_pending`'s
/// stranded-`Uploading` recovery already exists to fix (see its own doc):
/// it only demotes and re-enqueues when `!in_flight.contains(&path)`. If
/// the panic leaked the `in_flight` entry (the pre-fix behavior), THIS
/// check would stay permanently false and `retry_pending_uploads()` would
/// return `0` forever, wedging the draft until a full app restart — that
/// return value is the test's direct, deterministic signal, not a bare
/// "did another upload eventually happen" race. A spawned task's panic
/// never propagates to this test (tokio's own per-task `catch_unwind`
/// contains it; only a warning is logged), which is exactly the
/// "quietly stuck forever" failure mode this pins.
#[tokio::test]
async fn a_panic_during_upload_does_not_leak_in_flight_tracking() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("panicky.txt", 5, "e1")]).await;
    env.serve_file_content("panicky.txt", b"abcde").await;

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));
    vfs.panic_next_upload_for_tests();

    let node = vfs.tree().lookup(vfs.tree().root(), "panicky.txt").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap();
    vfs.write(h, 0, b"boom!").await.unwrap();
    vfs.close(h).await.unwrap(); // Pending, debounce armed.

    // Wait for the debounce to fire and the panic to actually happen: the
    // draft settles in `Uploading` (never advanced past it — the panic cut
    // `process` off before its own failure-handling code could run) and
    // stays there, since nothing else in this process will ever touch it
    // again without an explicit retry.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if vfs.draft_state_for_tests(&uri_of("panicky.txt")).await == Some(DraftState::Uploading) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the draft never reached Uploading — the panic hook may not have fired"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Give the panicking task's unwind (and, with the bug, its skipped
    // cleanup) a moment to fully settle before checking recovery below.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // The decisive check: `retry_pending`'s stranded-`Uploading` recovery
    // must see this draft as recoverable. It returns 0 (silently, not an
    // error) if `in_flight` still (wrongly) claims the path — the exact
    // leak this task's `RunGuard` fix closes.
    let queued = vfs.retry_pending_uploads().await;
    assert_eq!(
        queued, 1,
        "a draft stranded Uploading by a panicking upload attempt must still be recoverable — \
         a leaked in_flight entry would make retry_pending_uploads() silently return 0 forever"
    );

    vfs.wait_for_writeback_idle().await;
    assert_eq!(
        env.uploaded_content("panicky.txt"),
        Some(b"boom!".to_vec()),
        "the recovered retry must actually complete and upload the draft's real content"
    );
}

/// R3 (phase 4 task 3, routed from the task 2 re-review): the plain
/// (non-conflict) upload path in `WriteBackQueue::process` used to have no
/// terminal/adaptive handling for Cloudreve's `ObjectExisted` (40004) at
/// all — R1 and R2 closed the two known doors into "a plain upload runs
/// overwrite=false against a uri that already exists", but a THIRD,
/// residual door stays open even with both fixed: the destination gets
/// created remotely by someone else inside the listing-TTL window between
/// `Vfs::create`'s own EEXIST check (which only sees a locally-cached,
/// possibly stale listing) and the eventual, debounced upload. This test
/// exercises exactly that residual door, independent of R1/R2's rename
/// machinery entirely: `create()` sees nothing at the name (empty local
/// listing), the draft begins with an empty `base_etag` (D5's conflict
/// check never even runs for it), and only AFTER `close()` arms the
/// debounce does the mock's listing start reporting a real file already at
/// that exact name — simulating the server-side race. Before this fix, the
/// eventual upload's `overwrite=false` request was refused with 40004,
/// exhausted its full transient-retry budget retrying the IDENTICAL
/// request, and parked the draft `Pending` with `UploadFailed{will_retry:
/// true}` — forever, since nothing about the identical retry could ever
/// succeed. The fix (controller ruling: prefer landing the bytes) re-runs
/// the adoption logic inline: resolves what's ACTUALLY at the path now,
/// adopts its etag, and retries once as an ordinary overwrite-in-place —
/// the bytes land, `UploadSucceeded` fires, in bounded time.
#[tokio::test]
async fn a_residual_40004_on_a_plain_upload_settles_via_adoption_not_endless_retry() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![]).await; // nothing at all when `create()` runs.

    let (vfs, mut rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));
    vfs.set_retry_backoff_for_tests([Duration::from_millis(5), Duration::from_millis(5)]);

    let root = vfs.tree().root();
    let (_node, h) = vfs.create(root, "raced.txt").await.unwrap();
    let local_bytes = b"local draft bytes".to_vec();
    vfs.write(h, 0, &local_bytes).await.unwrap();
    vfs.close(h).await.unwrap(); // Pending, debounce armed, base_etag == "".

    // The residual race: the server gets a same-named file from somewhere
    // else (another client, another device) in the window before this
    // draft's own upload attempt runs.
    env.set_remote_files(vec![remote_file("raced.txt", 5, "server-side-etag")]).await;

    let events = collect_events(&mut rx, 2).await;
    match &events[..] {
        [VfsEvent::UploadQueued { remote_path: q }, terminal] => {
            assert!(q.ends_with("raced.txt"));
            assert!(
                matches!(terminal, VfsEvent::UploadSucceeded { .. }),
                "a residual 40004 on a plain upload must settle via adoption (UploadSucceeded), \
                 never park as UploadFailed{{will_retry:true}} to retry an identical doomed \
                 request forever — got: {terminal:?}"
            );
        }
        other => panic!("expected [Queued, Succeeded], got {other:?}"),
    }

    vfs.wait_for_writeback_idle().await;
    assert_eq!(
        env.uploaded_content("raced.txt"),
        Some(local_bytes),
        "the draft's real bytes must actually land on the server, adopted onto the \
         destination's current identity"
    );
}

/// R3's disclosed fallback: when the 40004 destination resolves to a
/// DIRECTORY, adoption is unsound (this facade never deletes a directory
/// to make room for a file), so the controller ruling's fallback applies —
/// a single terminal `UploadFailed{will_retry:false}`, never a retry of the
/// identical doomed request, and never adoption either (which would be
/// nonsensical for a directory).
#[tokio::test]
async fn a_residual_40004_against_a_directory_settles_as_a_terminal_failure() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![]).await;

    let (vfs, mut rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));
    vfs.set_retry_backoff_for_tests([Duration::from_millis(5), Duration::from_millis(5)]);

    let root = vfs.tree().root();
    let (_node, h) = vfs.create(root, "raced-dir").await.unwrap();
    vfs.write(h, 0, b"doesn't matter").await.unwrap();
    vfs.close(h).await.unwrap();

    // The residual race lands a DIRECTORY at the same name, not a file.
    env.set_remote_files(vec![remote_dir("raced-dir")]).await;

    let events = collect_events(&mut rx, 2).await;
    match &events[..] {
        [VfsEvent::UploadQueued { .. }, VfsEvent::UploadFailed { will_retry, remote_path, .. }] => {
            assert!(remote_path.ends_with("raced-dir"));
            assert!(
                !will_retry,
                "adoption is unsound against a directory — this must be the controller ruling's \
                 disclosed terminal fallback, not an endless identical-request retry loop"
            );
        }
        other => panic!("expected [Queued, Failed{{will_retry:false}}], got {other:?}"),
    }

    vfs.wait_for_writeback_idle().await;
    assert_eq!(
        env.uploaded_content("raced-dir"),
        None,
        "the directory's name must never actually receive an upload"
    );
}

/// Delete a brand-new file while its upload is already running (a big
/// file, a slow connection): the running upload must not bring the file
/// back on the server. Before the fix, the draft vanished from under the
/// upload, the upload finished anyway and the server kept the "deleted"
/// file — it reappeared on every other device and in the web UI.
#[tokio::test]
async fn deleting_a_new_file_while_its_upload_runs_leaves_nothing_on_the_server() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.expect_namespace_ops().await;
    env.set_remote_files(vec![]).await;
    env.slow_down_chunk_uploads(Duration::from_millis(400));

    let (vfs, mut rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));

    let root = vfs.tree().root();
    let (_node, h) = vfs.create(root, "draft.txt").await.unwrap();
    vfs.write(h, 0, b"never meant to stay").await.unwrap();
    vfs.close(h).await.unwrap();

    let uri = uri_of("draft.txt");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    // The bytes reached the server; the upload is about to finish.
    while env.uploaded_content("draft.txt").is_none() {
        assert!(std::time::Instant::now() < deadline, "the upload never started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    vfs.unlink(root, "draft.txt").await.expect("deleting a file being uploaded must succeed");
    vfs.wait_for_writeback_idle().await;

    let events = collect_events(&mut rx, 2).await;
    assert!(
        matches!(&events[..], [VfsEvent::UploadQueued { .. }, VfsEvent::UploadCancelled { .. }]),
        "the cycle must end as cancelled, not succeeded: {events:?}"
    );
    assert!(
        env.last_deleted_uris().iter().any(|u| u == &uri),
        "whatever the running upload created must be deleted again; deleted: {:?}",
        env.last_deleted_uris()
    );
    assert!(vfs.lookup(root, "draft.txt").await.unwrap().is_none());
}

/// Rename a brand-new file while its upload is running: the running upload
/// targets the OLD name and cannot be redirected. Accepting the rename left
/// a stray copy under the old name on the server and the moved draft
/// stranded (`Uploading`, no timer). The rename waits up to `BUSY_GRACE`
/// for the upload to land, then is refused as busy (NFS turns that into a
/// transparent client-side retry); it succeeds once the upload is done,
/// leaving only the new name.
#[tokio::test]
async fn renaming_a_file_while_a_long_upload_runs_is_busy_then_succeeds() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.expect_namespace_ops().await;
    env.set_remote_files(vec![]).await;
    // Longer than `BUSY_GRACE`: the rename gives up waiting.
    env.slow_down_chunk_uploads(Duration::from_millis(3000));

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));

    let root = vfs.tree().root();
    let (_node, h) = vfs.create(root, "Untitled.txt").await.unwrap();
    vfs.write(h, 0, b"meeting notes").await.unwrap();
    vfs.close(h).await.unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while env.uploaded_content("Untitled.txt").is_none() {
        assert!(std::time::Instant::now() < deadline, "the upload never started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The mock does not list what it received: list it like the real
    // server does once the upload completes.
    env.set_remote_files(vec![remote_file("Untitled.txt", 13, "e-up")]).await;

    let err = vfs
        .rename(root, "Untitled.txt", root, "Meeting.txt")
        .await
        .expect_err("a rename racing the running upload must be refused");
    assert!(err.downcast_ref::<RenameBusyError>().is_some(), "unexpected error: {err:#}");

    vfs.wait_for_writeback_idle().await;
    vfs.rename(root, "Untitled.txt", root, "Meeting.txt")
        .await
        .expect("once the upload is done the rename goes through");
    vfs.wait_for_writeback_idle().await;

    assert!(vfs.lookup(root, "Untitled.txt").await.unwrap().is_none());
    assert!(vfs.lookup(root, "Meeting.txt").await.unwrap().is_some());
    assert_eq!(env.last_rename().map(|(_, to)| to), Some("Meeting.txt".to_string()));
}

/// A save fails because the server had a hiccup (5xx, a short network
/// blip) while the live-update connection stayed up. Before the fix the
/// draft then sat parked until the next reconnect or app restart — hours
/// on a stable connection — with the file looking saved locally. It must
/// be retried on its own after a while.
#[tokio::test]
async fn a_failed_upload_is_retried_on_its_own_later() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.set_remote_files(vec![remote_file("report.txt", 5, "e1")]).await;
    env.serve_file_content("report.txt", b"abcde").await;
    env.fail_next_upload_sessions(UPLOAD_RETRIES as usize);

    let (vfs, mut rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));
    vfs.set_retry_backoff_for_tests([Duration::from_millis(5), Duration::from_millis(5)]);
    vfs.set_parked_retry_delay_for_tests(Duration::from_millis(300));

    let root = vfs.tree().root();
    let node = vfs.tree().lookup(root, "report.txt").await.unwrap().unwrap().0;
    let h = vfs.open(node).await.unwrap();
    vfs.write(h, 0, b"final version").await.unwrap();
    vfs.close(h).await.unwrap();

    let failed = expect_event(&mut rx, |e| matches!(e, VfsEvent::UploadFailed { .. })).await;
    assert!(matches!(failed, VfsEvent::UploadFailed { will_retry: true, .. }));
    assert_eq!(env.uploaded_content("report.txt"), None);

    // Nobody calls retry_pending_uploads: no reconnect, no restart.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    // Until COMPLETE, not merely present: the mock records chunks as they
    // arrive (5 bytes each), so the first poll can catch "final" alone.
    while env.uploaded_content("report.txt").as_deref() != Some(&b"final version"[..]) {
        assert!(
            std::time::Instant::now() < deadline,
            "a parked upload must be retried on its own"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(env.uploaded_content("report.txt").as_deref(), Some(&b"final version"[..]));
}

/// The common case of the race above: a small file's upload lands within
/// `BUSY_GRACE`, so the rename just waits for it and succeeds — the app
/// never sees an error, and the server ends up with the new name only.
#[tokio::test]
async fn renaming_a_file_during_a_short_upload_waits_and_succeeds() {
    let env = VfsTestEnv::new().await;
    env.expect_uploads().await;
    env.expect_namespace_ops().await;
    env.set_remote_files(vec![]).await;
    env.slow_down_chunk_uploads(Duration::from_millis(300));

    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES)
            .unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));

    let root = vfs.tree().root();
    let (_node, h) = vfs.create(root, "Untitled.txt").await.unwrap();
    vfs.write(h, 0, b"meeting notes").await.unwrap();
    vfs.close(h).await.unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while env.uploaded_content("Untitled.txt").is_none() {
        assert!(std::time::Instant::now() < deadline, "the upload never started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    env.set_remote_files(vec![remote_file("Untitled.txt", 13, "e-up")]).await;

    vfs.rename(root, "Untitled.txt", root, "Meeting.txt")
        .await
        .expect("the rename waits for the short upload instead of failing");
    vfs.wait_for_writeback_idle().await;

    assert!(vfs.lookup(root, "Untitled.txt").await.unwrap().is_none());
    assert_eq!(env.last_rename(), Some((uri_of("Untitled.txt"), "Meeting.txt".to_string())));
}
