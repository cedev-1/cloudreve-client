//! Behavioral tests for phase-4 task 5: SSE invalidation, the `VfsEvent`
//! pump (counters + toasts), and mode-aware status for on-demand drives.
//!
//! Its own binary (not folded into another suite) for the same reason
//! `disk_space_warning.rs`/`on_demand_mode.rs` are: the OS notifier is a
//! process-wide `OnceLock` singleton, so a test asserting on toast content
//! needs isolated statics — see `TestEnv`'s harness doc.
//!
//! `TestEnv::with_mode(DriveMode::OnDemand)` never performs a real OS mount
//! (see `vfs_mode`'s module doc) — but the drive's `Vfs` IS real, backed by
//! a real cache dir and a real (wiremock) server, so readdir/listing/
//! invalidation/uploads below are all real and observable via listing hit
//! counts and mocked upload requests, not internals.
//!
//! `cloudreve-sync`'s own `TestEnv` (`tests/common/mod.rs`) has no uri-aware
//! listing mock or upload-session mock — those live in `cloudreve-vfs`'s
//! OWN `tests/common/mod.rs`, a different crate's test-only harness this
//! crate cannot import. The small subset needed for these four tests is
//! reimplemented below rather than pulled in.

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cloudreve_sync::drive::mounts::DriveMode;
use cloudreve_sync::drive::remote_events::run_remote_event_loop;
use cloudreve_vfs::vfs::VfsEvent;
use common::{REMOTE_BASE, TestEnv};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

// ---------------------------------------------------------------------
// Minimal, uri-aware wiremock harness for this file only.
// ---------------------------------------------------------------------

type Files = Arc<Mutex<HashMap<String, Vec<Value>>>>;
type Hits = Arc<Mutex<HashMap<String, u32>>>;

/// The plain path the real server reads in `uri` (Go's `url.Parse`), `None`
/// if it refuses it. `Files` and `Hits` are keyed by it.
fn server_path(uri: &str) -> Option<String> {
    let mut plain = Vec::new();
    let mut bytes = uri.split(['#', '?']).next()?.bytes();
    while let Some(b) = bytes.next() {
        if b == b'%' {
            let (high, low) = (bytes.next()? as char, bytes.next()? as char);
            plain.push((high.to_digit(16)? * 16 + low.to_digit(16)?) as u8);
        } else {
            plain.push(b);
        }
    }
    String::from_utf8(plain).ok()
}

/// `entry` as the server sends it: names encoded in its `path`.
fn sent(mut entry: Value) -> Value {
    let plain = entry["path"].as_str().unwrap_or_default().trim_start_matches("cloudreve://").to_string();
    let encoded: String = plain
        .bytes()
        .map(|b| match b {
            b'/' | b'-' | b'_' | b'.' | b'(' | b')' => (b as char).to_string(),
            b if b.is_ascii_alphanumeric() => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect();
    entry["path"] = json!(format!("cloudreve://{encoded}"));
    entry
}

fn uri_param(req: &Request) -> String {
    let uri = req.url.query_pairs().find(|(k, _)| k == "uri").map(|(_, v)| v.into_owned()).unwrap_or_default();
    server_path(&uri).unwrap_or_else(|| panic!("the server cannot parse {uri}"))
}

/// Listing endpoint, keyed by the folder the `uri` query param
/// `ExplorerApiExt::list_files_all` sends names — unlike `TestEnv::
/// set_remote_files` (which answers every directory identically), this
/// lets a test tell "listed the root" and "listed a subdirectory" apart,
/// and count each independently (`hits_for`).
async fn mount_listing_mock(server: &MockServer) -> (Files, Hits) {
    let files: Files = Arc::new(Mutex::new(HashMap::new()));
    let hits: Hits = Arc::new(Mutex::new(HashMap::new()));
    let files_captured = files.clone();
    let hits_captured = hits.clone();
    Mock::given(method("GET"))
        .and(path("/api/v4/file"))
        .respond_with(move |req: &Request| {
            let uri = uri_param(req);
            *hits_captured.lock().unwrap().entry(uri.clone()).or_default() += 1;
            let dir_files = files_captured.lock().unwrap().get(&uri).cloned().unwrap_or_default();
            let dir_files: Vec<Value> = dir_files.into_iter().map(sent).collect();
            ResponseTemplate::new(200).set_body_json(json!({
                "code": 0,
                "msg": "",
                "data": {
                    "files": dir_files,
                    "pagination": { "page": 1, "page_size": 500, "total_items": 0 },
                    "props": {
                        "max_page_size": 10000,
                        "order_by_options": ["name"],
                        "order_direction_options": ["asc"],
                    },
                },
            }))
        })
        .mount(server)
        .await;
    // The on-demand write-back reads one file's current etag (conflict
    // check, after an upload) from `file/info`, answered from the same
    // listings; a missing entry is the real server's 40016.
    let files_captured = files.clone();
    Mock::given(method("GET"))
        .and(path("/api/v4/file/info"))
        .respond_with(move |req: &Request| {
            let uri = uri_param(req);
            let entry = uri.rsplit_once('/').and_then(|(dir, name)| {
                files_captured
                    .lock()
                    .unwrap()
                    .get(dir)?
                    .iter()
                    .find(|f| f.get("name").and_then(Value::as_str) == Some(name))
                    .cloned()
            });
            match entry {
                Some(entry) => ResponseTemplate::new(200).set_body_json(json!({ "code": 0, "msg": "", "data": sent(entry) })),
                None => ResponseTemplate::new(200).set_body_json(json!({ "code": 40016, "msg": "Path not exist" })),
            }
        })
        .mount(server)
        .await;
    (files, hits)
}

fn set_files(files: &Files, uri: &str, list: Vec<Value>) {
    files.lock().unwrap().insert(uri.to_string(), list);
}

fn hits_for(hits: &Hits, uri: &str) -> u32 {
    hits.lock().unwrap().get(uri).copied().unwrap_or(0)
}

fn remote_dir_at(name: &str, parent: &str) -> Value {
    json!({
        "type": 1,
        "id": format!("dir-{name}"),
        "name": name,
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-02T00:00:00Z",
        "size": 0,
        "path": format!("{parent}/{name}"),
    })
}

fn remote_file_at(name: &str, parent: &str, size: i64, etag: &str) -> Value {
    json!({
        "type": 0,
        "id": format!("file-{name}"),
        "name": name,
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-02T00:00:00Z",
        "size": size,
        "path": format!("{parent}/{name}"),
        "primary_entity": etag,
    })
}

/// Mounts the SSE endpoint: the FIRST connection replies with `body`
/// (one or more `event: ...\ndata: ...\n\n` blocks, then the stream ends);
/// every later reconnection stalls for a long time so the retry loop
/// doesn't spin (or re-send the event) during the test — same pattern as
/// `sse_reconnect.rs`'s `mock_sse`.
async fn mount_sse(server: &MockServer, body: impl Into<String>) {
    Mock::given(method("GET"))
        .and(path("/api/v4/file/events"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Content-Type", "text/event-stream")
                .set_body_raw(body.into(), "text/event-stream"),
        )
        .up_to_n_times(1)
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v4/file/events"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Content-Type", "text/event-stream")
                .set_body_raw("event: keep-alive\n\n", "text/event-stream")
                .set_delay(Duration::from_secs(30)),
        )
        .mount(server)
        .await;
}

/// Minimal upload mocks (session create + one chunk, unconditional
/// success; the uploaded file joins `files`, as the write-back checks) — a trimmed port of `cloudreve-vfs/tests/common`'s
/// `expect_uploads` (a different crate's test-only harness).
async fn mount_upload_mocks(server: &MockServer, files: &Files) -> Arc<AtomicU32> {
    let files = files.clone();
    let session_count = Arc::new(AtomicU32::new(0));
    let session_count_captured = session_count.clone();
    Mock::given(method("PUT"))
        .and(path("/api/v4/file/upload"))
        .respond_with(move |req: &Request| {
            session_count_captured.fetch_add(1, Ordering::SeqCst);
            let body = req.body_json::<Value>().unwrap_or_default();
            let uri = body.get("uri").and_then(Value::as_str).unwrap_or_default().to_string();
            let size = body.get("size").and_then(Value::as_i64).unwrap_or_default();
            let session_id = format!("mock-session-{}", uuid::Uuid::new_v4());
            if let Some((dir, name)) = server_path(&uri).expect("a valid uri").rsplit_once('/') {
                let mut files = files.lock().unwrap();
                let listed = files.entry(dir.to_string()).or_default();
                listed.retain(|f| f.get("name").and_then(Value::as_str) != Some(name));
                listed.push(remote_file_at(name, dir, size, &session_id));
            }
            ResponseTemplate::new(200).set_body_json(json!({
                "code": 0,
                "msg": "",
                "data": {
                    "session_id": session_id,
                    "expires": 9_999_999_999i64,
                    "chunk_size": 4_194_304i64,
                    "callback_secret": "",
                    "uri": uri,
                },
            }))
        })
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path_regex(r"^/api/v4/file/upload/.+/[0-9]+$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "code": 0, "msg": "" })))
        .mount(server)
        .await;
    session_count
}

/// Download-URL + range-aware content mocks for one file, needed whenever a
/// test opens/writes an EXISTING (non-drafted) file: `Vfs::open` resolves a
/// signed download url, and `Vfs::write`'s materialize step pulls the
/// file's current bytes through it — mirrors (trimmed) `cloudreve-vfs`'s
/// own harness.
async fn mount_download_mocks(server: &MockServer, name: &str, content: &[u8]) {
    let base = server.uri();
    let download_url = format!("{base}/vfs-download/{name}");
    Mock::given(method("POST"))
        .and(path("/api/v4/file/url"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "code": 0,
            "msg": "",
            "data": { "urls": [{ "url": download_url }], "expires": "2099-01-01T00:00:00Z" },
        })))
        .mount(server)
        .await;

    let content = content.to_vec();
    Mock::given(method("GET"))
        .and(path(format!("/vfs-download/{name}")))
        .respond_with(move |req: &Request| {
            let len = content.len();
            let range_header =
                req.headers.get("Range").and_then(|v| v.to_str().ok()).map(|s| s.to_string());
            if let Some((start, end)) = range_header.as_deref().and_then(|h| parse_range(h, len)) {
                let body = content[start..=end].to_vec();
                return ResponseTemplate::new(206)
                    .insert_header("Accept-Ranges", "bytes")
                    .insert_header("Content-Range", format!("bytes {start}-{end}/{len}"))
                    .set_body_bytes(body);
            }
            ResponseTemplate::new(200)
                .insert_header("Accept-Ranges", "bytes")
                .set_body_bytes(content.clone())
        })
        .mount(server)
        .await;
}

fn parse_range(header: &str, content_len: usize) -> Option<(usize, usize)> {
    let spec = header.strip_prefix("bytes=")?;
    if spec.contains(',') {
        return None;
    }
    let (start_str, end_str) = spec.split_once('-')?;
    let start: usize = start_str.parse().ok()?;
    let end: usize = if end_str.is_empty() { content_len.saturating_sub(1) } else { end_str.parse().ok()? };
    if start > end || end >= content_len {
        return None;
    }
    Some((start, end))
}

// ---------------------------------------------------------------------
// Test (a): SSE modify event invalidates the vfs tree.
// ---------------------------------------------------------------------

/// D4: an SSE `modify` event for `.../a/b.txt` forgets the cached listing
/// of `.../a` (its parent), so the next `readdir` refetches even though
/// `LISTING_TTL` (5s) has not naturally expired — observed purely via the
/// mocked listing endpoint's hit count, never internals.
#[tokio::test]
async fn an_sse_modify_event_invalidates_its_parent_directory_listing() {
    let env = TestEnv::with_mode(DriveMode::OnDemand).await;
    let (files, hits) = mount_listing_mock(&env.server).await;
    set_files(&files, REMOTE_BASE, vec![remote_dir_at("a", REMOTE_BASE)]);
    let a_uri = format!("{REMOTE_BASE}/a");
    set_files(&files, &a_uri, vec![remote_file_at("b.txt", &a_uri, 5, "e1")]);

    let vfs = env.mount.vfs.lock().await.clone().expect("on-demand vfs");
    let root = vfs.tree().root();
    let (a_id, _) = vfs.tree().lookup(root, "a").await.unwrap().expect("dir a");
    vfs.tree().readdir(a_id).await.unwrap();
    assert_eq!(hits_for(&hits, &a_uri), 1, "first readdir of a/ must list it exactly once");

    mount_sse(
        &env.server,
        r#"event: event
data: [{"type":"modify","file_id":"f1","from":"/a/b.txt"}]

"#,
    )
    .await;
    tokio::spawn(run_remote_event_loop(env.mount.clone()));

    // Give the SSE loop a moment to receive and process the event.
    let mut invalidated = false;
    for _ in 0..50 {
        vfs.tree().readdir(a_id).await.unwrap();
        if hits_for(&hits, &a_uri) >= 2 {
            invalidated = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        invalidated,
        "an SSE modify event for a/b.txt must invalidate a/'s cached listing so the next \
         readdir refetches"
    );
}

/// The server announces plain paths and lists encoded ones: both must name
/// the same file.
#[tokio::test]
async fn an_event_about_a_name_that_needs_encoding_reaches_its_file() {
    let env = TestEnv::with_mode(DriveMode::OnDemand).await;
    let (files, _hits) = mount_listing_mock(&env.server).await;
    set_files(&files, REMOTE_BASE, vec![remote_dir_at("Factures #2026", REMOTE_BASE)]);
    let folder = format!("{REMOTE_BASE}/Factures #2026");
    let name = "\u{e9}t\u{e9} 100% a+b.pdf";
    set_files(&files, &folder, vec![remote_file_at(name, &folder, 5, "e1")]);

    let vfs = env.mount.vfs.lock().await.clone().expect("on-demand vfs");
    let (dir, _) = vfs.lookup(vfs.tree().root(), "Factures #2026").await.unwrap().expect("folder");
    let (file, attr) = vfs.lookup(dir, name).await.unwrap().expect("file");
    assert_eq!(attr.size, 5);
    let nudged = vfs.record_nudges_for_tests();

    set_files(&files, &folder, vec![remote_file_at(name, &folder, 42, "e2")]);
    let event = format!(r#"{{"type":"modify","file_id":"f1","from":"/Factures #2026/{name}"}}"#);
    mount_sse(&env.server, format!("event: event\ndata: [{event}]\n\n")).await;
    tokio::spawn(run_remote_event_loop(env.mount.clone()));

    // Within less than the 5 s a listing stays fresh on its own.
    for _ in 0..60 {
        if !nudged.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(*nudged.lock().unwrap(), vec!["Factures #2026".to_string()], "the folder on screen was not refreshed");
    assert_eq!(vfs.getattr(file).await.unwrap().unwrap().size, 42);
}

// ---------------------------------------------------------------------
// Test (b): Subscribed invalidates the root and retries pending uploads.
// ---------------------------------------------------------------------

/// D4: `FileEvent::Subscribed` forgets the root's cached listing (so the
/// next readdir anywhere refetches) and calls `Vfs::retry_pending_uploads`
/// — bypassing the (here, very long) debounce so an already-queued draft
/// settles right away, exactly once.
#[tokio::test]
async fn subscribed_invalidates_root_and_retries_pending_uploads_once() {
    let env = TestEnv::with_mode(DriveMode::OnDemand).await;
    let (files, hits) = mount_listing_mock(&env.server).await;
    set_files(&files, REMOTE_BASE, vec![]);
    let session_count = mount_upload_mocks(&env.server, &files).await;

    let vfs = env.mount.vfs.lock().await.clone().expect("on-demand vfs");
    // Long enough that the normal debounce path never fires on its own
    // during this test — only `retry_pending_uploads` (triggered by
    // Subscribed) should cause the upload below to actually happen.
    vfs.set_debounce_for_tests(Duration::from_secs(600));

    let root = vfs.tree().root();
    let (_node, h) = vfs.create(root, "new.txt").await.unwrap();
    vfs.write(h, 0, b"hello").await.unwrap();
    vfs.close(h).await.unwrap(); // Pending, debounce armed but parked for 600s.
    assert_eq!(session_count.load(Ordering::SeqCst), 0, "nothing uploaded yet");

    let hits_before_root = hits_for(&hits, REMOTE_BASE);

    mount_sse(&env.server, "event: subscribed\ndata: <nil>\n\n").await;
    tokio::spawn(run_remote_event_loop(env.mount.clone()));

    let mut settled = false;
    for _ in 0..100 {
        if session_count.load(Ordering::SeqCst) >= 1 {
            settled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(settled, "Subscribed must retry the pending upload without waiting out the debounce");

    // Give any (incorrect) extra retry a moment to show up before asserting
    // exactly one session was ever created.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        session_count.load(Ordering::SeqCst),
        1,
        "Subscribed must retry pending uploads exactly once, not repeatedly"
    );

    // Root invalidation: readdir(root) again must refetch despite still
    // being within LISTING_TTL.
    vfs.tree().readdir(root).await.unwrap();
    assert!(
        hits_for(&hits, REMOTE_BASE) > hits_before_root,
        "Subscribed must invalidate the root's cached listing"
    );
}

// ---------------------------------------------------------------------
// Test (c): ConflictSaved is folded into a conflict toast.
// ---------------------------------------------------------------------

/// D6: a real remote-changed-since-draft-began conflict (mirroring
/// `cloudreve-vfs/tests/write_back.rs`'s own pinning test for the
/// underlying mechanism) produces `VfsEvent::ConflictSaved`, and the pump
/// worker folds that into a conflict toast via the reused
/// `toast::send_conflict_toast`.
#[tokio::test]
async fn a_conflict_saved_event_produces_a_conflict_toast() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    cloudreve_sync::utils::toast::init_os_notifier(tx);

    let env = TestEnv::with_mode(DriveMode::OnDemand).await;
    let (files, _hits) = mount_listing_mock(&env.server).await;
    set_files(&files, REMOTE_BASE, vec![remote_file_at("shared.txt", REMOTE_BASE, 5, "e1")]);
    mount_download_mocks(&env.server, "shared.txt", b"abcde").await;
    mount_upload_mocks(&env.server, &files).await;

    let vfs = env.mount.vfs.lock().await.clone().expect("on-demand vfs");
    vfs.set_debounce_for_tests(Duration::from_millis(20));

    let root = vfs.tree().root();
    let (node, _) = vfs.tree().lookup(root, "shared.txt").await.unwrap().expect("shared.txt");
    let h = vfs.open(node).await.unwrap(); // observes etag "e1".
    vfs.write(h, 0, b"local edit").await.unwrap(); // materializes with base_etag "e1".

    // Someone else's edit lands on the server before this draft uploads.
    set_files(&files, REMOTE_BASE, vec![remote_file_at("shared.txt", REMOTE_BASE, 5, "e2")]);

    vfs.close(h).await.unwrap(); // Pending, short debounce armed.

    env.mount.spawn_vfs_event_pump().await;

    let (title, body) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("timed out waiting for a conflict toast")
        .expect("notifier channel closed");
    assert!(
        title.to_lowercase().contains("conflict"),
        "notification should be about a conflict, got title: {title}"
    );
    assert!(
        !body.contains("cloudreve://"),
        "notification must never leak the raw facade-internal remote uri to the user, got \
         body: {body}"
    );
    let expected_local_path = env.local_path("shared.txt").display().to_string();
    assert!(
        body.contains(&expected_local_path),
        "notification should name the conflicted file by its LOCAL mounted path ({expected_local_path}), got body: {body}"
    );
    // And where the other version went: the copy, by its local path too.
    let expected_copy = env.local_path("shared (conflict ").display().to_string();
    assert!(body.contains(&expected_copy), "notification should say where the conflict copy is ({expected_copy}...), got body: {body}");
}

// ---------------------------------------------------------------------
// Test (d): a succeeded upload decrements the pending count back to 0.
// ---------------------------------------------------------------------

/// M4: drives a real queued -> succeeded upload cycle through the pump and
/// asserts `vfs_pending_uploads` returns to 0. `UploadQueued` increments
/// the counter (already covered by the D7 status-summary test in
/// `drive/manager/mod.rs`'s own test module) but nothing previously pinned
/// the OTHER half of the contract: that a terminal `UploadSucceeded`
/// actually decrements it back down rather than leaving it to drift
/// upward forever. Deleting `dec_pending()` from the `UploadSucceeded` arm
/// of `Mount::fold_vfs_event` must fail this test — see this task's report
/// for the mutation-testing log proving it does.
#[tokio::test]
async fn a_succeeded_upload_returns_the_pending_count_to_zero() {
    let env = TestEnv::with_mode(DriveMode::OnDemand).await;
    let (files, _hits) = mount_listing_mock(&env.server).await;
    set_files(&files, REMOTE_BASE, vec![]);
    let session_count = mount_upload_mocks(&env.server, &files).await;

    let vfs = env.mount.vfs.lock().await.clone().expect("on-demand vfs");
    // Short enough that the draft settles on its own during this test,
    // without needing an SSE Subscribed event to force an early retry.
    vfs.set_debounce_for_tests(Duration::from_millis(20));

    let root = vfs.tree().root();
    let (_node, h) = vfs.create(root, "new.txt").await.unwrap();
    vfs.write(h, 0, b"hello").await.unwrap();
    vfs.close(h).await.unwrap(); // Pending, UploadQueued sent, debounce armed.

    env.mount.spawn_vfs_event_pump().await;

    // First confirm the counter actually registers the queued draft, so a
    // later "back to 0" read can't pass by having never left 0 at all.
    let mut saw_pending = false;
    for _ in 0..100 {
        if env.mount.vfs_pending_uploads.load(Ordering::Relaxed) == 1 {
            saw_pending = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(saw_pending, "UploadQueued must increment vfs_pending_uploads to 1");

    let mut settled = false;
    for _ in 0..100 {
        if session_count.load(Ordering::SeqCst) >= 1 {
            settled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(settled, "the debounced draft must actually upload during this test");

    let mut back_to_zero = false;
    for _ in 0..100 {
        if env.mount.vfs_pending_uploads.load(Ordering::Relaxed) == 0 {
            back_to_zero = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        back_to_zero,
        "UploadSucceeded must decrement vfs_pending_uploads back to 0 once the queued draft \
         finishes uploading"
    );
}

// ---------------------------------------------------------------------
// Tracked obligation (Task-4 review): on-demand SSE file events must never
// reach the full-mirror download/delete/task machinery.
// ---------------------------------------------------------------------

/// Before this task, `FileEvent::Event` for an on-demand drive ran the
/// SAME `handle_file_events` full-mirror handlers a `FullMirror` drive
/// uses — which would enqueue a download/delete TASK against `sync_path`,
/// a real (never actually OS-mounted, but real-on-disk-in-tests) directory.
/// Pins the negative alongside test (a)'s positive: an on-demand SSE event
/// enqueues no task and writes no local file.
#[tokio::test]
async fn on_demand_sse_events_never_reach_the_full_mirror_task_machinery() {
    let env = TestEnv::with_mode(DriveMode::OnDemand).await;
    let (files, _hits) = mount_listing_mock(&env.server).await;
    set_files(&files, REMOTE_BASE, vec![remote_file_at("existing.txt", REMOTE_BASE, 5, "e1")]);

    mount_sse(
        &env.server,
        r#"event: event
data: [{"type":"modify","file_id":"f1","from":"/existing.txt"}]

"#,
    )
    .await;

    env.mount.spawn_command_processor(env.mount.clone()).await;
    tokio::spawn(run_remote_event_loop(env.mount.clone()));

    tokio::time::sleep(Duration::from_millis(500)).await;

    assert!(
        env.all_tasks().is_empty(),
        "an on-demand drive's SSE file events must never enqueue a full-mirror task"
    );
    assert!(
        !env.sync_dir.join("existing.txt").exists(),
        "an on-demand drive's SSE file events must never write into the mount's local path"
    );
}

// ---------------------------------------------------------------------
// D6 mutation-testing anchor: touching the pump's ConflictSaved arm (see
// Step 3 of this task's brief) is checked by hand against test (c) above,
// not duplicated here.
// ---------------------------------------------------------------------
#[allow(dead_code)]
fn assert_vfs_event_variants_are_exhaustively_handled(e: VfsEvent) {
    // Compile-time reminder only: if `VfsEvent` ever grows a new variant,
    // `Mount::fold_vfs_event`'s `match` (no wildcard arm) fails to compile
    // until it's handled there too.
    match e {
        VfsEvent::UploadQueued { .. }
        | VfsEvent::UploadSucceeded { .. }
        | VfsEvent::UploadFailed { .. }
        | VfsEvent::UploadCancelled { .. }
        | VfsEvent::UploadRenamed { .. }
        | VfsEvent::ConflictSaved { .. } => {}
    }
}

// ---------------------------------------------------------------------
// Folder refresh: SSE events reach the vfs nudger for the right folders.
// ---------------------------------------------------------------------

/// An open Finder/file-manager window only refreshes on a local VFS
/// operation, so each remote change must reach the vfs nudger
/// (`cloudreve_vfs::nudge`) for the folder that lists it — through the
/// production SSE handling, not a hand call. A burst of events coalesces
/// to one refresh per folder; a rename refreshes both ends; a folder never
/// opened is left alone.
#[tokio::test]
async fn sse_events_refresh_each_affected_open_folder_once() {
    let env = TestEnv::with_mode(DriveMode::OnDemand).await;
    let (files, _hits) = mount_listing_mock(&env.server).await;
    set_files(
        &files,
        REMOTE_BASE,
        vec![remote_dir_at("a", REMOTE_BASE), remote_dir_at("b", REMOTE_BASE), remote_dir_at("closed", REMOTE_BASE)],
    );

    let vfs = env.mount.vfs.lock().await.clone().expect("on-demand vfs");
    let root = vfs.tree().root();
    for name in ["a", "b"] {
        let (id, _) = vfs.tree().lookup(root, name).await.unwrap().expect("dir");
        vfs.tree().readdir(id).await.unwrap();
    }
    let nudged = vfs.record_nudges_for_tests();

    let mut burst: Vec<String> = (0..50)
        .map(|i| format!(r#"{{"type":"create","file_id":"f{i}","from":"/a/new-{i}.txt"}}"#))
        .collect();
    burst.push(r#"{"type":"rename","file_id":"r","from":"/a/x.txt","to":"/b/x.txt"}"#.into());
    burst.push(r#"{"type":"modify","file_id":"c","from":"/closed/y.txt"}"#.into());
    mount_sse(&env.server, format!("event: event\ndata: [{}]\n\n", burst.join(","))).await;
    tokio::spawn(run_remote_event_loop(env.mount.clone()));

    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if nudged.lock().unwrap().len() >= 2 {
            break;
        }
    }
    // Let any duplicate (a broken coalescing) show up before asserting.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut seen = nudged.lock().unwrap().clone();
    seen.sort();
    assert_eq!(seen, vec!["a".to_string(), "b".to_string()]);
}

/// The stream was down long enough for the server to forget this client: a
/// change may have been missed anywhere, so every folder seen so far is
/// refetched and refreshed on screen, not only the root.
#[tokio::test]
async fn a_new_subscription_refreshes_every_open_folder() {
    let env = TestEnv::with_mode(DriveMode::OnDemand).await;
    let (files, hits) = mount_listing_mock(&env.server).await;
    set_files(&files, REMOTE_BASE, vec![remote_dir_at("a", REMOTE_BASE), remote_dir_at("closed", REMOTE_BASE)]);
    let a = format!("{REMOTE_BASE}/a");
    set_files(&files, &a, vec![remote_dir_at("deep", &a)]);

    let vfs = env.mount.vfs.lock().await.clone().expect("on-demand vfs");
    let root = vfs.tree().root();
    let (a_id, _) = vfs.tree().lookup(root, "a").await.unwrap().expect("dir");
    let (deep_id, _) = vfs.tree().lookup(a_id, "deep").await.unwrap().expect("dir");
    assert!(vfs.tree().readdir(deep_id).await.unwrap().is_empty());
    let nudged = vfs.record_nudges_for_tests();

    // Added while the stream was down.
    let deep = format!("{a}/deep");
    set_files(&files, &deep, vec![remote_dir_at("missed", &deep)]);
    let before = hits_for(&hits, &deep);
    mount_sse(&env.server, "event: subscribed\ndata: <nil>\n\n").await;
    tokio::spawn(run_remote_event_loop(env.mount.clone()));

    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if nudged.lock().unwrap().len() >= 3 {
            break;
        }
    }
    let mut seen = nudged.lock().unwrap().clone();
    seen.sort();
    assert_eq!(seen, vec!["".to_string(), "a".to_string(), "a/deep".to_string()], "\"closed\" was never opened");
    let names: Vec<String> = vfs.tree().readdir(deep_id).await.unwrap().into_iter().map(|(_, attr)| attr.name).collect();
    assert_eq!(names, vec!["missed"]);
    assert!(hits_for(&hits, &deep) > before);
}
