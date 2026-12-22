//! Shared test harness: an authenticated `cloudreve_api::Client` talking to a
//! wiremock server standing in for the Cloudreve API, plus a range-aware
//! download endpoint every read-path test in this crate relies on.
//!
//! Each integration test file compiles this module independently and only
//! uses part of the harness, so dead_code warnings are suppressed.
#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cloudreve_api::api::ExplorerApi;
use cloudreve_api::models::explorer::{
    CreateFileService, DeleteFileService, FileURLService, MoveFileService, RenameFileService,
    UploadSessionRequest,
};
use cloudreve_api::models::user::Token;
use cloudreve_api::{Client, ClientConfig};
use indexmap::IndexMap;
use serde_json::{json, Value};
use tempfile::TempDir;
use uuid::Uuid;
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

/// Chunk size the mocked upload-session endpoint hands back. Deliberately
/// small so even a short smoke-test file spans multiple chunks, exercising
/// index-keyed reassembly rather than a single-shot upload.
pub const UPLOAD_CHUNK_SIZE: i64 = 5;

/// The chunk size a session for `size` bytes gets: [`UPLOAD_CHUNK_SIZE`], or
/// bigger for a file that would otherwise need more than 64 chunks — a
/// multi-MiB file in 5-byte chunks is ~a million requests, minutes of a
/// test spent on the mock alone.
fn session_chunk_size(size: i64) -> i64 {
    UPLOAD_CHUNK_SIZE.max((size + 63) / 64)
}

pub const REMOTE_BASE: &str = "cloudreve://my/sync";

/// Full `cloudreve://` uri of a file/dir under [`REMOTE_BASE`], named by its
/// plain path from there.
pub fn uri_of(name: &str) -> String {
    server_uri(&format!("{REMOTE_BASE}/{name}"))
}

/// What the real server understands by `uri`: Go's `url.Parse`, then the
/// decoded path (`NewUriFromString`, `pkg/filemanager/fs/uri.go`). A raw `#`
/// or `?` ends the path there, a `%` that starts no escape is refused
/// (`None`), a `+` is a plus. The mock's own state (`files`, `landed`,
/// `contents`) only ever holds such plain paths and names.
pub fn server_path(uri: &str) -> Option<String> {
    if !uri.starts_with("cloudreve://") || uri.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return None;
    }
    let path = uri.split(['#', '?']).next()?;
    Some(decoded(path)?.trim_end_matches('/').to_string())
}

fn decoded(s: &str) -> Option<String> {
    let mut out = Vec::new();
    let mut bytes = s.bytes();
    while let Some(b) = bytes.next() {
        if b != b'%' {
            out.push(b);
            continue;
        }
        let (high, low) = (bytes.next()? as char, bytes.next()? as char);
        out.push((high.to_digit(16)? * 16 + low.to_digit(16)?) as u8);
    }
    String::from_utf8(out).ok()
}

/// How the server writes the entry at the plain `path` in its answers
/// (`PathEscape`, same file).
pub fn server_uri(path: &str) -> String {
    let path = path.trim_start_matches("cloudreve://");
    path.split('/').map(escaped).fold("cloudreve:/".to_string(), |uri, name| format!("{uri}/{name}"))
}

fn escaped(name: &str) -> String {
    name.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' => (b as char).to_string(),
            b'-' | b'_' | b'.' | b'~' | b'!' | b'*' | b'\'' | b'(' | b')' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// The plain name of the file at `uri`.
pub fn name_of(uri: &str) -> String {
    leaf(&server_path(uri).expect("a uri the server can parse")).to_string()
}

/// `entry` of the mock's state as the server sends it.
fn sent(mut entry: Value) -> Value {
    let path = entry["path"].as_str().map(server_uri);
    entry["path"] = json!(path);
    entry
}

fn bad_uri() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({ "code": 40001, "msg": "mock: failed to parse uri" }))
}

/// The refusal of a name no server setting allows (`validateFileName`).
fn illegal_name(name: &str) -> Option<ResponseTemplate> {
    let illegal = name.len() > 255 || name.contains(['\\', '/', ':', '*', '?', '"', '<', '>', '|']);
    illegal.then(|| {
        ResponseTemplate::new(200).set_body_json(json!({ "code": 40000, "msg": "mock: invalid object name" }))
    })
}

fn uri_param(req: &Request) -> Option<String> {
    let (_, uri) = req.url.query_pairs().find(|(k, _)| k == "uri")?;
    server_path(&uri)
}

/// Files to serve for a listing, keyed by the full remote directory uri
/// (e.g. `REMOTE_BASE` for the root, `"{REMOTE_BASE}/photos"` for a subdir).
type FilesState = Arc<Mutex<HashMap<String, Listing>>>;
/// One directory's entries, keyed by name, in listing order. Keyed so that
/// finding, replacing or removing one entry (every upload, `file/info`)
/// costs the same in a folder of ten files or of thousands: a scan of the
/// folder per upload made the mock itself quadratic in a big-folder copy.
type Listing = IndexMap<String, Value>;
/// `Arc` so a ranged GET of a big file clones a pointer, not the whole file.
type ContentStore = Arc<Mutex<HashMap<String, Arc<Vec<u8>>>>>;
type RequestLog = Arc<Mutex<HashMap<String, Vec<Option<String>>>>>;
/// `(uris, dst)` recorded from the most recent mocked `move_files` call.
type LastMove = Arc<Mutex<Option<(Vec<String>, String)>>>;
type BytesServedLog = Arc<Mutex<HashMap<String, u64>>>;
/// Bytes received per chunk index, keyed by upload session id. A `BTreeMap`
/// keeps chunks in index order regardless of the (possibly concurrent)
/// order the POSTs actually arrive in.
type UploadChunksStore = Arc<Mutex<HashMap<String, BTreeMap<usize, Vec<u8>>>>>;
/// Remote file name -> most recent upload session id created for it, so
/// `uploaded_content` can find the right session without the caller
/// needing to track session ids itself.
type LatestSessionForName = Arc<Mutex<HashMap<String, String>>>;
/// Per-name call counter for `/api/v4/file/url`, doubling as the version
/// number stamped onto the URL it hands back (`?v={n}`) — a real Cloudreve
/// server issues a genuinely different signed URL on every call, and a
/// mock that always returns the identical string can hide bugs where code
/// under test never actually re-fetches a URL it claims to have refreshed.
type FileUrlCalls = Arc<Mutex<HashMap<String, u32>>>;
/// Download hits against `name`'s content endpoint, broken out by which
/// `?v=` the request carried — lets a test tell "the original url" and
/// "the refreshed url" apart even though both are served by the same mock.
type DownloadHitsByVersion = Arc<Mutex<HashMap<(String, u32), u32>>>;
type DownloadDelays = Arc<Mutex<HashMap<String, Duration>>>;

pub struct VfsTestEnv {
    pub server: MockServer,
    client: Arc<Client>,
    cache_dir: TempDir,
    files: FilesState,
    contents: ContentStore,
    requests: RequestLog,
    bytes_served: BytesServedLog,
    download_request_count: Arc<AtomicUsize>,
    list_requests: Arc<AtomicUsize>,
    /// `GET /api/v4/file/info` requests served — see `info_request_count`.
    info_requests: Arc<AtomicUsize>,
    /// Per-directory-uri artificial delay on the listing endpoint — see
    /// `slow_down_listing`.
    listing_delays: DownloadDelays,
    upload_chunks: UploadChunksStore,
    latest_session_for_name: LatestSessionForName,
    upload_session_count: Arc<AtomicUsize>,
    upload_session_failures_remaining: Arc<AtomicUsize>,
    file_url_calls: FileUrlCalls,
    file_url_failures_remaining: Arc<AtomicUsize>,
    download_hits_by_version: DownloadHitsByVersion,
    download_delays: DownloadDelays,
    /// Expected chunk count per session id (derived from the size the
    /// session-creation request declared), so the chunk-upload mock can
    /// tell "this session's last chunk just arrived" without any explicit
    /// completion/callback call to hook (the local policy has none — see
    /// `expect_uploads`'s doc).
    session_expected_chunks: Arc<Mutex<HashMap<String, usize>>>,
    /// How many upload sessions are between "created" and "received their
    /// last expected chunk" right now — review finding 3's signal for
    /// `uploads_drain_one_at_a_time`: the write-back queue is supposed to
    /// drain sequentially, so this must never exceed 1.
    concurrent_uploads: Arc<AtomicUsize>,
    max_concurrent_uploads: Arc<AtomicUsize>,
    /// Session id -> (uri, declared size), for what a completed upload lists.
    session_targets: Arc<Mutex<HashMap<String, (String, i64)>>>,
    /// See `lag_listing_behind_uploads`.
    list_uploads: Arc<AtomicBool>,
    /// Uploads that completed, by uri: what `file/info` answers while the
    /// listing lags behind them.
    landed: Arc<Mutex<HashMap<String, Value>>>,
    /// See `misreport_upload_sizes`.
    reported_upload_size: Arc<Mutex<Option<i64>>>,
    /// See `set_file_info_down`.
    info_down: Arc<AtomicBool>,
    /// See `slow_down_file_info`.
    info_delay: Arc<Mutex<Duration>>,
    /// Artificial per-chunk delay applied by the chunk-upload mock, so a
    /// concurrency test has a wide enough window to actually observe two
    /// sessions overlapping if the write-back queue ever failed to
    /// serialize them (real network calls are fast enough that a broken
    /// gate could otherwise get lucky and still look sequential).
    chunk_upload_delay: Arc<Mutex<Duration>>,
    /// Task 10 namespace-op call counters and last-call recordings — see
    /// `expect_namespace_ops`.
    create_file_calls: Arc<AtomicUsize>,
    delete_calls: Arc<AtomicUsize>,
    last_deleted_uris: Arc<Mutex<Vec<String>>>,
    /// See `refuse_namespace_op`.
    refused_ops: Arc<Mutex<HashMap<&'static str, usize>>>,
    rename_calls: Arc<AtomicUsize>,
    last_rename: Arc<Mutex<Option<(String, String)>>>,
    /// Artificial delay on every `POST /file/rename` response — see
    /// `slow_down_renames`.
    rename_delay: Arc<Mutex<Duration>>,
    create_file_delay: Arc<Mutex<Duration>>,
    move_calls: Arc<AtomicUsize>,
    last_move: LastMove,
}

impl VfsTestEnv {
    pub async fn new() -> Self {
        let server = MockServer::start().await;
        let cache_dir = TempDir::new().expect("create cache dir");

        let client_config = ClientConfig::new(server.uri()).with_client_id("test-client");
        let client = Client::new(client_config);
        client
            .load_tokens(&Token {
                access_token: "test-access-token".to_string(),
                refresh_token: "test-refresh-token".to_string(),
                access_expires: "2099-01-01T00:00:00Z".to_string(),
                refresh_expires: "2099-01-01T00:00:00Z".to_string(),
            })
            .await;
        let client = Arc::new(client);

        let files: FilesState = Arc::new(Mutex::new(HashMap::new()));
        let contents: ContentStore = Arc::new(Mutex::new(HashMap::new()));
        let requests: RequestLog = Arc::new(Mutex::new(HashMap::new()));
        let bytes_served: BytesServedLog = Arc::new(Mutex::new(HashMap::new()));
        let download_request_count = Arc::new(AtomicUsize::new(0));
        let list_requests = Arc::new(AtomicUsize::new(0));
        let info_requests = Arc::new(AtomicUsize::new(0));
        let listing_delays: DownloadDelays = Arc::new(Mutex::new(HashMap::new()));
        let upload_chunks: UploadChunksStore = Arc::new(Mutex::new(HashMap::new()));
        let latest_session_for_name: LatestSessionForName = Arc::new(Mutex::new(HashMap::new()));
        let upload_session_count = Arc::new(AtomicUsize::new(0));
        let upload_session_failures_remaining = Arc::new(AtomicUsize::new(0));
        let file_url_calls: FileUrlCalls = Arc::new(Mutex::new(HashMap::new()));
        let file_url_failures_remaining = Arc::new(AtomicUsize::new(0));
        let download_hits_by_version: DownloadHitsByVersion = Arc::new(Mutex::new(HashMap::new()));
        let download_delays: DownloadDelays = Arc::new(Mutex::new(HashMap::new()));
        let session_expected_chunks: Arc<Mutex<HashMap<String, usize>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let concurrent_uploads = Arc::new(AtomicUsize::new(0));
        let max_concurrent_uploads = Arc::new(AtomicUsize::new(0));
        let session_targets = Arc::new(Mutex::new(HashMap::new()));
        let list_uploads = Arc::new(AtomicBool::new(true));
        let landed: Arc<Mutex<HashMap<String, Value>>> = Arc::default();
        let reported_upload_size = Arc::new(Mutex::new(None));
        let info_down = Arc::new(AtomicBool::new(false));
        let info_delay = Arc::new(Mutex::new(Duration::ZERO));
        let chunk_upload_delay = Arc::new(Mutex::new(Duration::ZERO));
        let create_file_calls = Arc::new(AtomicUsize::new(0));
        let delete_calls = Arc::new(AtomicUsize::new(0));
        let last_deleted_uris = Arc::new(Mutex::new(Vec::new()));
        let rename_calls = Arc::new(AtomicUsize::new(0));
        let last_rename = Arc::new(Mutex::new(None));
        let rename_delay = Arc::new(Mutex::new(Duration::ZERO));
        let move_calls = Arc::new(AtomicUsize::new(0));
        let last_move = Arc::new(Mutex::new(None));

        // Listing endpoint: path-aware, keyed by the `uri` query param exactly
        // as `ExplorerApiExt::list_files_all` sends it, so a directory only
        // ever sees the files registered for *it* — never a sibling's list.
        // Reflects whatever `set_remote_files`/`set_remote_files_at` last
        // stored for that uri, so a single mount survives repeated calls
        // without needing `server.reset()`.
        {
            let files = files.clone();
            let list_requests = list_requests.clone();
            let listing_delays = listing_delays.clone();
            Mock::given(method("GET"))
                .and(path("/api/v4/file"))
                .respond_with(move |req: &Request| {
                    list_requests.fetch_add(1, Ordering::SeqCst);
                    let Some(uri) = uri_param(req) else { return bad_uri() };
                    let dir_files: Vec<Value> =
                        files.lock().unwrap().get(&uri).map(|l| l.values().cloned().map(sent).collect()).unwrap_or_default();
                    let delay = listing_delays.lock().unwrap().get(&uri).copied().unwrap_or_default();
                    ResponseTemplate::new(200).set_delay(delay).set_body_json(json!({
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
                .mount(&server)
                .await;
        }

        // File-info endpoint: `GET /api/v4/file/info?uri=…` answers with the
        // one entry the listing of the uri's folder holds under that name —
        // the same `files` state the listing mock serves, so a test that
        // changes a listing (`set_remote_etag`, a completed upload)
        // changes what this reports too. A missing entry is the real
        // server's 40016 ("Path not exist"), with a 200 status like every
        // Cloudreve API error.
        {
            let files = files.clone();
            let info_requests = info_requests.clone();
            let landed = landed.clone();
            let list_uploads = list_uploads.clone();
            let info_down = info_down.clone();
            let info_delay = info_delay.clone();
            Mock::given(method("GET"))
                .and(path("/api/v4/file/info"))
                .respond_with(move |req: &Request| {
                    info_requests.fetch_add(1, Ordering::SeqCst);
                    if info_down.load(Ordering::SeqCst) {
                        return ResponseTemplate::new(502);
                    }
                    let Some(uri) = uri_param(req) else { return bad_uri() };
                    let entry = uri.rsplit_once('/').and_then(|(dir, name)| {
                        files
                            .lock()
                            .unwrap()
                            .get(dir)?
                            .get(name)
                            .cloned()
                    });
                    let lagging = (!list_uploads.load(Ordering::SeqCst))
                        .then(|| landed.lock().unwrap().get(&uri).cloned())
                        .flatten();
                    let answer = match lagging.or(entry) {
                        Some(entry) => ResponseTemplate::new(200).set_body_json(json!({
                            "code": 0,
                            "msg": "",
                            "data": sent(entry),
                        })),
                        None => ResponseTemplate::new(200).set_body_json(json!({
                            "code": 40016,
                            "msg": "Path not exist",
                        })),
                    };
                    answer.set_delay(*info_delay.lock().unwrap())
                })
                .mount(&server)
                .await;
        }

        // Download-URL endpoint: mirrors `POST /api/v4/file/url`. Reads the
        // requested uri out of the request body and points the returned URL
        // back at this same mock server, keyed by file name — and, unlike a
        // naive mock, a genuinely different URL every call (`?v={n}`,
        // per-name): a real Cloudreve server never reissues the identical
        // signed URL twice, and code that only "refreshes" a URL in name
        // (without a test able to tell) can hide real bugs (see the ledger
        // debt test in write_back.rs for exactly this).
        {
            let base = server.uri();
            let file_url_calls = file_url_calls.clone();
            let file_url_failures_remaining = file_url_failures_remaining.clone();
            Mock::given(method("POST"))
                .and(path("/api/v4/file/url"))
                .respond_with(move |req: &Request| {
                    // Atomically claim one scheduled failure, if any, before
                    // touching any other state — mirrors
                    // `expect_uploads`'s session-creation failure injection.
                    let consumed_failure = file_url_failures_remaining
                        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                        .is_ok();
                    if consumed_failure {
                        return ResponseTemplate::new(500).set_body_json(json!({
                            "code": 500,
                            "msg": "mock: injected file/url failure",
                        }));
                    }

                    let request: FileURLService =
                        req.body_json().expect("decode FileURLService request body");
                    let Some(uri) = request.uris.first().and_then(|uri| server_path(uri)) else { return bad_uri() };
                    let name = leaf(&uri).to_string();
                    let version = {
                        let mut calls = file_url_calls.lock().unwrap();
                        let entry = calls.entry(name.clone()).or_insert(0);
                        *entry += 1;
                        *entry
                    };
                    let download_url = format!("{base}/vfs-download/{}?v={version}", escaped(&name));
                    ResponseTemplate::new(200).set_body_json(json!({
                        "code": 0,
                        "msg": "",
                        "data": {
                            "urls": [{ "url": download_url }],
                            "expires": "2099-01-01T00:00:00Z",
                        },
                    }))
                })
                .mount(&server)
                .await;
        }

        // Download content endpoint: honors `Range: bytes=a-b` with a 206 and
        // the exact slice, and records every hit (overall, and split out by
        // `?v=` — see `DownloadHitsByVersion`) so tests can assert on the
        // exact ranges/urls a caller requested. An artificial per-name delay
        // (`slow_down_downloads`) can be layered on to widen a race window
        // for concurrency tests.
        {
            let contents = contents.clone();
            let requests = requests.clone();
            let bytes_served = bytes_served.clone();
            let download_request_count = download_request_count.clone();
            let download_hits_by_version = download_hits_by_version.clone();
            let download_delays = download_delays.clone();
            Mock::given(method("GET"))
                .and(path_regex(r"^/vfs-download/.+$"))
                .respond_with(move |req: &Request| {
                    download_request_count.fetch_add(1, Ordering::SeqCst);
                    let name = decoded(leaf(req.url.path())).unwrap_or_default();
                    let version = extract_version(req);
                    *download_hits_by_version
                        .lock()
                        .unwrap()
                        .entry((name.clone(), version))
                        .or_default() += 1;
                    let range_header = req
                        .headers
                        .get("Range")
                        .and_then(|v| v.to_str().ok())
                        .map(|s| s.to_string());
                    requests
                        .lock()
                        .unwrap()
                        .entry(name.clone())
                        .or_default()
                        .push(range_header.clone());

                    let delay = download_delays.lock().unwrap().get(&name).copied();
                    let with_delay = |resp: ResponseTemplate| match delay {
                        Some(d) => resp.set_delay(d),
                        None => resp,
                    };

                    let Some(content) = contents.lock().unwrap().get(&name).cloned() else {
                        return ResponseTemplate::new(404);
                    };
                    let len = content.len();

                    if let Some((start, end)) =
                        range_header.as_deref().and_then(|h| parse_range(h, len))
                    {
                        let body = content[start..=end].to_vec();
                        *bytes_served.lock().unwrap().entry(name.clone()).or_default() +=
                            body.len() as u64;
                        return with_delay(
                            ResponseTemplate::new(206)
                                .insert_header("Accept-Ranges", "bytes")
                                .insert_header("Content-Range", format!("bytes {start}-{end}/{len}"))
                                .set_body_bytes(body),
                        );
                    }

                    // A Range header that fails to parse as satisfiable (e.g.
                    // start past the end of the file) gets a real 416, exactly
                    // like the production server — tests exercising EOF must
                    // see the same response shape a real out-of-range GET
                    // would produce, not a silent full-body fallback.
                    if range_header.is_some() {
                        return with_delay(
                            ResponseTemplate::new(416)
                                .insert_header("Content-Range", format!("bytes */{len}")),
                        );
                    }

                    *bytes_served.lock().unwrap().entry(name.clone()).or_default() +=
                        content.len() as u64;
                    with_delay(
                        ResponseTemplate::new(200)
                            .insert_header("Accept-Ranges", "bytes")
                            .set_body_bytes(content.to_vec()),
                    )
                })
                .mount(&server)
                .await;
        }

        Self {
            server,
            client,
            cache_dir,
            files,
            contents,
            requests,
            bytes_served,
            download_request_count,
            list_requests,
            info_requests,
            listing_delays,
            upload_chunks,
            latest_session_for_name,
            upload_session_count,
            upload_session_failures_remaining,
            file_url_calls,
            file_url_failures_remaining,
            download_hits_by_version,
            download_delays,
            session_expected_chunks,
            concurrent_uploads,
            max_concurrent_uploads,
            session_targets,
            list_uploads,
            landed,
            reported_upload_size,
            info_down,
            info_delay,
            chunk_upload_delay,
            create_file_calls,
            delete_calls,
            last_deleted_uris,
            refused_ops: Arc::default(),
            rename_calls,
            last_rename,
            rename_delay,
            create_file_delay: Default::default(),
            move_calls,
            last_move,
        }
    }

    /// Mounts mocks for the namespace-mutating endpoints Task 10's `Vfs`
    /// facade drives: `POST /file/create`, `DELETE /file`, `POST
    /// /file/rename`, `POST /file/move`. Opt-in (like `expect_uploads`)
    /// rather than always mounted in `new()`, since most tests in this crate
    /// never touch these ops.
    ///
    /// Each mock emulates the real server's actual effect on the directory
    /// listing it stands in for (`files`), not just a canned response body —
    /// mirroring how `set_remote_files`'s siblings behave for the download/
    /// listing endpoints — so a test can prove a namespace op "really
    /// happened" via a plain `readdir`/`lookup` afterwards, exactly as it
    /// would against the real server, instead of only trusting a call
    /// counter.
    pub async fn expect_namespace_ops(&self) {
        // POST /file/create: adds the created file/folder to its parent's
        // listing and echoes it back as the `FileResponse` the real
        // endpoint returns.
        {
            let files = self.files.clone();
            let create_file_calls = self.create_file_calls.clone();
            let create_file_delay = self.create_file_delay.clone();
            Mock::given(method("POST"))
                .and(path("/api/v4/file/create"))
                .respond_with(move |req: &Request| {
                    create_file_calls.fetch_add(1, Ordering::SeqCst);
                    let request: CreateFileService =
                        req.body_json().expect("decode CreateFileService body");
                    let Some(uri) = server_path(&request.uri) else { return bad_uri() };
                    let (parent_uri, name) = uri.rsplit_once('/').unwrap_or(("", uri.as_str()));
                    if let Some(refusal) = illegal_name(name) {
                        return refusal;
                    }
                    let mut entry = if request.file_type == "folder" {
                        remote_dir(name)
                    } else {
                        remote_file(name, 0, "")
                    };
                    // The helpers above assume a root-level path; overwrite
                    // with the real requested uri so a nested parent is
                    // reflected correctly too.
                    entry["path"] = json!(uri.clone());
                    files
                        .lock()
                        .unwrap()
                        .entry(parent_uri.to_string())
                        .or_default()
                        .insert(name.to_string(), entry.clone());
                    ResponseTemplate::new(200)
                        .set_delay(*create_file_delay.lock().unwrap())
                        .set_body_json(json!({ "code": 0, "msg": "", "data": sent(entry) }))
                })
                .mount(&self.server)
                .await;
        }

        // DELETE /file: removes every matching entry (by exact `path`) from
        // whichever directory listing currently holds it.
        {
            let files = self.files.clone();
            let delete_calls = self.delete_calls.clone();
            let last_deleted_uris = self.last_deleted_uris.clone();
            let refused_ops = self.refused_ops.clone();
            let landed = self.landed.clone();
            Mock::given(method("DELETE"))
                .and(path("/api/v4/file"))
                .respond_with(move |req: &Request| {
                    delete_calls.fetch_add(1, Ordering::SeqCst);
                    if let Some(refusal) = refuse(&refused_ops, "delete") {
                        return refusal;
                    }
                    let request: DeleteFileService =
                        req.body_json().expect("decode DeleteFileService body");
                    *last_deleted_uris.lock().unwrap() = request.uris.clone();
                    let mut files = files.lock().unwrap();
                    for uri in &request.uris {
                        let Some(uri) = server_path(uri) else { return bad_uri() };
                        landed.lock().unwrap().remove(&uri);
                        remove_entry_by_path(&mut files, &uri);
                    }
                    ResponseTemplate::new(200).set_body_json(json!({ "code": 0, "msg": "" }))
                })
                .mount(&self.server)
                .await;
        }

        // POST /file/rename: renames the matching entry in place (same
        // parent directory), updating both its `name` and `path`.
        {
            let files = self.files.clone();
            let rename_calls = self.rename_calls.clone();
            let last_rename = self.last_rename.clone();
            let rename_delay = self.rename_delay.clone();
            let refused_ops = self.refused_ops.clone();
            let landed = self.landed.clone();
            Mock::given(method("POST"))
                .and(path("/api/v4/file/rename"))
                .respond_with(move |req: &Request| {
                    rename_calls.fetch_add(1, Ordering::SeqCst);
                    if let Some(refusal) = refuse(&refused_ops, "rename") {
                        return refusal;
                    }
                    let delay = *rename_delay.lock().unwrap();
                    let request: RenameFileService =
                        req.body_json().expect("decode RenameFileService body");
                    *last_rename.lock().unwrap() =
                        Some((request.uri.clone(), request.new_name.clone()));
                    let mut files = files.lock().unwrap();
                    let Some(uri) = server_path(&request.uri) else { return bad_uri() };
                    if let Some(refusal) = illegal_name(&request.new_name) {
                        return refusal;
                    }
                    let (parent_uri, _old_name) = uri.rsplit_once('/').unwrap_or(("", uri.as_str()));
                    let new_path = format!("{parent_uri}/{}", request.new_name);
                    // Fix round 1 (C1): the REAL Cloudreve server refuses a
                    // rename onto an existing sibling name with
                    // `ErrFileExisted`/`ObjectExisted` (40004) —
                    // `dbfs/manage.go`'s `Rename` returns it on the
                    // sibling-name uniqueness constraint violation. An
                    // earlier version of this mock made this an overwrite
                    // instead, which is NOT what the real server does; the
                    // facade (`Vfs::rename`) is what bridges POSIX/NFSv3's
                    // replace-on-rename expectation, not this mock. No
                    // state is mutated on refusal — same idiom
                    // `expect_uploads`'s `ObjectExisted` simulation already
                    // uses for the identical code.
                    if path_exists_in_files(&files, &new_path) {
                        return ResponseTemplate::new(200).set_body_json(json!({
                            "code": 40004,
                            "msg": "mock: object already exists (rename destination)",
                        }));
                    }
                    landed.lock().unwrap().remove(&uri);
                    let mut entry = remove_entry_by_path(&mut files, &uri)
                        .expect("mock: rename_file on an unknown uri");
                    entry["name"] = json!(request.new_name.clone());
                    entry["path"] = json!(new_path.clone());
                    // A renamed directory takes its own nested listing (if
                    // any) along with it, keyed by its full path.
                    relocate_children(&mut files, &uri, &new_path);
                    files.entry(parent_uri.to_string()).or_default().insert(request.new_name.clone(), entry.clone());
                    ResponseTemplate::new(200)
                        .set_delay(delay)
                        .set_body_json(json!({ "code": 0, "msg": "", "data": sent(entry) }))
                })
                .mount(&self.server)
                .await;
        }

        // POST /file/move: relocates each matching entry into `dst`'s
        // listing, keeping its name.
        {
            let files = self.files.clone();
            let move_calls = self.move_calls.clone();
            let last_move = self.last_move.clone();
            let refused_ops = self.refused_ops.clone();
            let landed = self.landed.clone();
            Mock::given(method("POST"))
                .and(path("/api/v4/file/move"))
                .respond_with(move |req: &Request| {
                    move_calls.fetch_add(1, Ordering::SeqCst);
                    if let Some(refusal) = refuse(&refused_ops, "move") {
                        return refusal;
                    }
                    let request: MoveFileService =
                        req.body_json().expect("decode MoveFileService body");
                    *last_move.lock().unwrap() = Some((request.uris.clone(), request.dst.clone()));
                    let uris: Option<Vec<String>> = request.uris.iter().map(|uri| server_path(uri)).collect();
                    let (Some(uris), Some(dst)) = (uris, server_path(&request.dst)) else { return bad_uri() };
                    let mut files = files.lock().unwrap();
                    // Fix round 1 (C1): same real-server refusal as
                    // `rename_file` above — `SetParent` (the move path)
                    // returns the identical `ErrFileExisted` on a
                    // destination-name collision. Checked for every source
                    // uri BEFORE mutating anything, so a batch that would
                    // partially collide fails atomically rather than
                    // relocating some entries and refusing others.
                    for uri in &uris {
                        let new_path = format!("{dst}/{}", leaf(uri));
                        if path_exists_in_files(&files, &new_path) {
                            return ResponseTemplate::new(200).set_body_json(json!({
                                "code": 40004,
                                "msg": "mock: object already exists (move destination)",
                            }));
                        }
                    }
                    for uri in &uris {
                        landed.lock().unwrap().remove(uri);
                        let Some(mut entry) = remove_entry_by_path(&mut files, uri) else {
                            continue;
                        };
                        let name =
                            entry.get("name").and_then(Value::as_str).unwrap_or_default().to_string();
                        let new_path = format!("{dst}/{name}");
                        entry["path"] = json!(new_path.clone());
                        relocate_children(&mut files, uri, &new_path);
                        files.entry(dst.clone()).or_default().insert(name, entry);
                    }
                    ResponseTemplate::new(200).set_body_json(json!({ "code": 0, "msg": "" }))
                })
                .mount(&self.server)
                .await;
        }
    }

    /// Refuses the `nth` next `op` ("delete", "rename" or "move"; 1 is the
    /// very next one), without doing it.
    pub fn refuse_namespace_op(&self, op: &'static str, nth: usize) {
        self.refused_ops.lock().unwrap().insert(op, nth);
    }

    /// Delays every future `POST /file/rename` response by `delay`, so a
    /// test can land another call while a rename is mid-flight (the
    /// request is counted by `rename_call_count` on arrival).
    pub fn slow_down_renames(&self, delay: Duration) {
        *self.rename_delay.lock().unwrap() = delay;
    }

    /// Delays every future `POST /file/create` response (a folder being
    /// made) by `delay`.
    pub fn slow_down_creates(&self, delay: Duration) {
        *self.create_file_delay.lock().unwrap() = delay;
    }

    /// Total `POST /file/create` requests received so far.
    pub fn create_file_call_count(&self) -> usize {
        self.create_file_calls.load(Ordering::SeqCst)
    }

    /// Total `DELETE /file` requests received so far.
    pub fn delete_call_count(&self) -> usize {
        self.delete_calls.load(Ordering::SeqCst)
    }

    /// The `uris` carried by the most recent `DELETE /file` call.
    pub fn last_deleted_uris(&self) -> Vec<String> {
        self.last_deleted_uris.lock().unwrap().clone()
    }

    /// Total `POST /file/rename` requests received so far.
    pub fn rename_call_count(&self) -> usize {
        self.rename_calls.load(Ordering::SeqCst)
    }

    /// `(uri, new_name)` carried by the most recent `POST /file/rename` call.
    pub fn last_rename(&self) -> Option<(String, String)> {
        self.last_rename.lock().unwrap().clone()
    }

    /// Total `POST /file/move` requests received so far.
    pub fn move_call_count(&self) -> usize {
        self.move_calls.load(Ordering::SeqCst)
    }

    /// `(uris, dst)` carried by the most recent `POST /file/move` call.
    pub fn last_move(&self) -> Option<(Vec<String>, String)> {
        self.last_move.lock().unwrap().clone()
    }

    /// Mounts the upload endpoints the real `cloudreve-uploader` protocol
    /// uses for the "local" storage policy — the only policy this harness
    /// speaks, and the one every session gets here because the mocked
    /// session-create response never sets `storage_policy` (so
    /// `UploadSession::new` defaults to `PolicyType::Local`, see
    /// `crates/cloudreve-uploader/src/session.rs`):
    ///
    /// - `PUT /file/upload` creates a session, mirroring
    ///   `ExplorerApi::create_upload_session`.
    /// - `POST /file/upload/{session_id}/{chunk_index}` uploads one chunk,
    ///   mirroring `ExplorerApi::upload_chunk_stream` — the call
    ///   `providers::local::upload_chunk_local_generic` makes whenever the
    ///   session has no `upload_urls` (i.e. never a slave-relay session).
    ///
    /// The local policy completes uploads automatically server-side (see
    /// `providers::complete_upload`), so there is no completion/callback
    /// endpoint to mock.
    pub async fn expect_uploads(&self) {
        // Session creation.
        {
            let upload_chunks = self.upload_chunks.clone();
            let latest_session_for_name = self.latest_session_for_name.clone();
            let landed = self.landed.clone();
            let files = self.files.clone();
            let upload_session_count = self.upload_session_count.clone();
            let failures_remaining = self.upload_session_failures_remaining.clone();
            let session_expected_chunks = self.session_expected_chunks.clone();
            let concurrent_uploads = self.concurrent_uploads.clone();
            let max_concurrent_uploads = self.max_concurrent_uploads.clone();
            let session_targets = self.session_targets.clone();
            Mock::given(method("PUT"))
                .and(path("/api/v4/file/upload"))
                .respond_with(move |req: &Request| {
                    upload_session_count.fetch_add(1, Ordering::SeqCst);

                    // Atomically claim one scheduled failure, if any, before
                    // touching any state — a failed creation must not
                    // register a session or a name mapping.
                    let consumed_failure = failures_remaining
                        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                            n.checked_sub(1)
                        })
                        .is_ok();
                    if consumed_failure {
                        return ResponseTemplate::new(500).set_body_json(json!({
                            "code": 500,
                            "msg": "mock: injected upload session failure",
                        }));
                    }

                    let request: UploadSessionRequest =
                        req.body_json().expect("decode UploadSessionRequest body");

                    // Real Cloudreve behavior this mock must mirror for
                    // cycle B (phase-2 debt burn-down) to be testable at
                    // all: `overwrite=false` (no `entity_type`) against a
                    // uri that already exists — either a file registered up
                    // front (`set_remote_files`/`add_remote_file`) or one an
                    // earlier session already created here — is refused
                    // with Cloudreve's own `ObjectExisted` code (40004), not
                    // silently accepted. No session is registered for a
                    // refused request.
                    let Some(uri) = server_path(&request.uri) else { return bad_uri() };
                    if let Some(refusal) = illegal_name(leaf(&uri)) {
                        return refusal;
                    }
                    let already_exists = path_exists_in_files(&files.lock().unwrap(), &uri)
                        || landed.lock().unwrap().contains_key(&uri);
                    if request.entity_type.is_none() && already_exists {
                        return ResponseTemplate::new(200).set_body_json(json!({
                            "code": 40004,
                            "msg": "mock: object already exists (overwrite=false)",
                        }));
                    }

                    let name = leaf(&uri).to_string();
                    let session_id = format!("mock-upload-session-{}", Uuid::new_v4());

                    upload_chunks
                        .lock()
                        .unwrap()
                        .insert(session_id.clone(), BTreeMap::new());
                    latest_session_for_name
                        .lock()
                        .unwrap()
                        .insert(name, session_id.clone());
                    session_targets
                        .lock()
                        .unwrap()
                        .insert(session_id.clone(), (uri, request.size));

                    // A session is "in flight" from creation until its last
                    // expected chunk arrives (see the chunk-upload mock
                    // below) — review finding 3's concurrency signal.
                    let chunk_size = session_chunk_size(request.size);
                    let expected_chunks =
                        ((request.size.max(1) + chunk_size - 1) / chunk_size).max(1)
                            as usize;
                    session_expected_chunks
                        .lock()
                        .unwrap()
                        .insert(session_id.clone(), expected_chunks);
                    let now_in_flight = concurrent_uploads.fetch_add(1, Ordering::SeqCst) + 1;
                    max_concurrent_uploads.fetch_max(now_in_flight, Ordering::SeqCst);

                    ResponseTemplate::new(200).set_body_json(json!({
                        "code": 0,
                        "msg": "",
                        "data": {
                            "session_id": session_id,
                            "expires": 9_999_999_999i64,
                            "chunk_size": chunk_size,
                            "callback_secret": "",
                            "uri": request.uri,
                        },
                    }))
                })
                .mount(&self.server)
                .await;
        }

        // Chunk upload: `POST /file/upload/{session_id}/{chunk_index}`.
        // Recorded by the index in the URL (not arrival order), exactly
        // like the real server keys chunks — so reassembly is correct even
        // if a storage policy with concurrency > 1 uploads out of order.
        {
            let upload_chunks = self.upload_chunks.clone();
            let session_expected_chunks = self.session_expected_chunks.clone();
            let concurrent_uploads = self.concurrent_uploads.clone();
            let chunk_upload_delay = self.chunk_upload_delay.clone();
            let session_targets = self.session_targets.clone();
            let list_uploads = self.list_uploads.clone();
            let landed = self.landed.clone();
            let reported_upload_size = self.reported_upload_size.clone();
            let contents = self.contents.clone();
            let files = self.files.clone();
            Mock::given(method("POST"))
                .and(path_regex(r"^/api/v4/file/upload/[^/]+/[0-9]+$"))
                .respond_with(move |req: &Request| {
                    let mut segments = req.url.path().rsplit('/');
                    let chunk_index: usize = segments
                        .next()
                        .unwrap_or_default()
                        .parse()
                        .expect("chunk index segment must be numeric");
                    let session_id = segments.next().unwrap_or_default().to_string();

                    let received_count = {
                        let mut chunks = upload_chunks.lock().unwrap();
                        let entry = chunks.entry(session_id.clone()).or_default();
                        entry.insert(chunk_index, req.body.clone());
                        entry.len()
                    };

                    // This session's last expected chunk just landed: it's
                    // no longer "in flight" (see the session-creation mock
                    // above). No explicit completion call to hook for the
                    // local policy, so chunk-count-reached is the honest
                    // stand-in signal.
                    let expected = session_expected_chunks
                        .lock()
                        .unwrap()
                        .get(&session_id)
                        .copied();
                    if expected == Some(received_count) {
                        concurrent_uploads.fetch_sub(1, Ordering::SeqCst);
                        let target = session_targets.lock().unwrap().get(&session_id).cloned();
                        if let Some((uri, size)) = target {
                            let size = reported_upload_size.lock().unwrap().unwrap_or(size);
                            let entry = uploaded_entry(&uri, size, &session_id);
                            landed.lock().unwrap().insert(uri.clone(), entry.clone());
                            if list_uploads.load(Ordering::SeqCst) {
                                list_upload(&mut files.lock().unwrap(), &uri, entry);
                            }
                            let bytes = upload_chunks.lock().unwrap()[&session_id].values().flatten().copied().collect();
                            contents.lock().unwrap().insert(leaf(&uri).to_string(), Arc::new(bytes));
                        }
                    }

                    let delay = *chunk_upload_delay.lock().unwrap();
                    let resp = ResponseTemplate::new(200).set_body_json(json!({ "code": 0, "msg": "" }));
                    if delay > Duration::ZERO { resp.set_delay(delay) } else { resp }
                })
                .mount(&self.server)
                .await;
        }
    }

    /// By default a completed upload replaces the entry at its path in the
    /// folder's listing, with a fresh etag, as on a real Cloudreve server.
    /// From now on only `file/info` knows about completed uploads.
    pub fn lag_listing_behind_uploads(&self) {
        self.list_uploads.store(false, Ordering::SeqCst);
    }

    /// From now on, every completed upload is reported as `size` bytes
    /// long, whatever was sent (`None`: as long as it is).
    pub fn misreport_upload_sizes(&self, size: Option<i64>) {
        *self.reported_upload_size.lock().unwrap() = size;
    }

    /// While `down`, every `GET /file/info` answers 502.
    pub fn set_file_info_down(&self, down: bool) {
        self.info_down.store(down, Ordering::SeqCst);
    }

    /// Delays every future answer of `GET /file/info` by `delay`.
    pub fn slow_down_file_info(&self, delay: Duration) {
        *self.info_delay.lock().unwrap() = delay;
    }

    /// Answers the next `n` chunk POSTs with `status` (a proxy's refusal:
    /// no Cloudreve JSON body), without recording their bytes.
    pub async fn refuse_chunks(&self, n: u64, status: u16) {
        Mock::given(method("POST"))
            .and(path_regex(r"^/api/v4/file/upload/[^/]+/[0-9]+$"))
            .respond_with(ResponseTemplate::new(status))
            .up_to_n_times(n)
            .with_priority(1)
            .mount(&self.server)
            .await;
    }

    /// What the server's listing holds at `uri`: `(size, etag)`.
    pub fn remote_entry(&self, uri: &str) -> Option<(i64, String)> {
        let files = self.files.lock().unwrap();
        let entry = entry_at(&files, &server_path(uri)?)?;
        Some((entry["size"].as_i64()?, entry["primary_entity"].as_str().unwrap_or_default().to_string()))
    }

    /// The highest number of upload sessions ever simultaneously "in
    /// flight" (created but not yet having received their last expected
    /// chunk) since `expect_uploads` was mounted. Review finding 3's
    /// pinning signal: the write-back queue drains sequentially, so this
    /// must never exceed 1 across a whole test.
    pub fn max_concurrent_uploads(&self) -> usize {
        self.max_concurrent_uploads.load(Ordering::SeqCst)
    }

    /// Adds an artificial delay to every future chunk-upload response,
    /// widening the window in which two sessions running concurrently
    /// (a broken write-back queue) would actually overlap and be caught by
    /// `max_concurrent_uploads` — real loopback HTTP calls are otherwise
    /// fast enough that even a broken gate could get lucky.
    pub fn slow_down_chunk_uploads(&self, delay: Duration) {
        *self.chunk_upload_delay.lock().unwrap() = delay;
    }

    /// Bytes the mock actually received for `remote_name`, reassembled in
    /// ascending chunk-index order from the most recent upload session
    /// created for it. `None` if no session for that name ever received a
    /// chunk.
    pub fn uploaded_content(&self, remote_name: &str) -> Option<Vec<u8>> {
        let session_id = self
            .latest_session_for_name
            .lock()
            .unwrap()
            .get(remote_name)
            .cloned()?;
        let chunks = self.upload_chunks.lock().unwrap();
        let chunk_map = chunks.get(&session_id)?;
        if chunk_map.is_empty() {
            return None;
        }
        let mut content = Vec::new();
        for bytes in chunk_map.values() {
            content.extend_from_slice(bytes);
        }
        Some(content)
    }

    /// Every remote file name an upload session was ever created for.
    pub fn uploaded_names(&self) -> Vec<String> {
        self.latest_session_for_name.lock().unwrap().keys().cloned().collect()
    }

    /// Total number of `PUT /file/upload` (session-creation) requests
    /// received so far — successes and injected failures alike.
    pub fn upload_session_count(&self) -> usize {
        self.upload_session_count.load(Ordering::SeqCst)
    }

    /// Makes the next `n` upload-session-creation requests answer with a
    /// server error instead of a credential, so tests can exercise the
    /// uploader's session-creation failure path.
    pub fn fail_next_upload_sessions(&self, n: usize) {
        self.upload_session_failures_remaining
            .fetch_add(n, Ordering::SeqCst);
    }

    /// Makes the next `n` `POST /api/v4/file/url` (signed download-URL)
    /// requests answer with a server error instead of a URL — simulates
    /// being offline for exactly the fetch the first `Vfs::read` that has to
    /// download something performs. `Vfs::open` asks for no URL: a test may
    /// also check that it goes through all the same.
    pub fn fail_next_file_url_requests(&self, n: usize) {
        self.file_url_failures_remaining.fetch_add(n, Ordering::SeqCst);
    }

    /// Mutates the etag the mocked listing endpoint reports for `name`,
    /// wherever it currently appears across every directory registered so
    /// far. Used by conflict-detection tests that need the "remote" file to
    /// look like it changed concurrently with a local upload.
    pub async fn set_remote_etag(&self, name: &str, etag: &str) {
        let mut files = self.files.lock().unwrap();
        for dir_files in files.values_mut() {
            for file in dir_files.values_mut() {
                if file.get("name").and_then(Value::as_str) == Some(name) {
                    file["primary_entity"] = json!(etag);
                }
            }
        }
    }

    /// Configure the mock listing endpoint to return these files for the root
    /// directory ([`REMOTE_BASE`]).
    pub async fn set_remote_files(&self, files: Vec<Value>) {
        self.files
            .lock()
            .unwrap()
            .insert(REMOTE_BASE.to_string(), listing(files));
    }

    /// Configure the mock listing endpoint to return these files for
    /// `"{REMOTE_BASE}/{subdir}"`, independently of what the root (or any
    /// other directory) returns.
    pub async fn set_remote_files_at(&self, subdir: &str, files: Vec<Value>) {
        self.files
            .lock()
            .unwrap()
            .insert(format!("{REMOTE_BASE}/{subdir}"), listing(files));
    }

    /// Adds one more file to the root listing (accumulating, unlike
    /// `set_remote_files` which replaces the whole listing) and registers its
    /// content for download in the same call — the common case of building up
    /// a multi-file fixture one file at a time.
    pub async fn add_remote_file(&self, name: &str, content: Vec<u8>, etag: &str) {
        {
            let mut files = self.files.lock().unwrap();
            files
                .entry(REMOTE_BASE.to_string())
                .or_default()
                .insert(name.to_string(), remote_file(name, content.len() as i64, etag));
        }
        self.serve_file_content(name, &content).await;
    }

    /// Delays every future listing response for `"{REMOTE_BASE}/{subdir}"`
    /// (the root for `""`) by `delay` (a slow Cloudreve server listing a big
    /// folder).
    pub fn slow_down_listing(&self, subdir: &str, delay: Duration) {
        let uri = if subdir.is_empty() { REMOTE_BASE.to_string() } else { format!("{REMOTE_BASE}/{subdir}") };
        self.listing_delays.lock().unwrap().insert(uri, delay);
    }

    /// Total number of `GET /api/v4/file` (listing) requests served so far.
    pub fn list_request_count(&self) -> usize {
        self.list_requests.load(Ordering::SeqCst)
    }

    /// Total number of `GET /api/v4/file/info` requests served so far.
    pub fn info_request_count(&self) -> usize {
        self.info_requests.load(Ordering::SeqCst)
    }

    /// Register file content behind the mocked download flow: both the
    /// `/api/v4/file/url` lookup and the download endpoint itself serve `name`.
    pub async fn serve_file_content(&self, name: &str, content: &[u8]) {
        self.contents
            .lock()
            .unwrap()
            .insert(name.to_string(), Arc::new(content.to_vec()));
    }

    /// Makes `name`'s download endpoint answer `status` (e.g. 500) for the
    /// first `times` requests against it, then fall through to the normal
    /// range-aware responder mounted by `new()` — used to exercise the
    /// ranged-fetch retry-with-backoff path (spec §7) without a second,
    /// disconnected request log: every hit here is recorded through the
    /// same `requests`/`download_request_count` state as a real download
    /// hit, so `download_requests(name).len()` counts both the injected
    /// failures and the eventual real attempt(s).
    ///
    /// Mounted at a higher priority (lower number) than the default-
    /// priority responder from `new()` so it is checked first regardless
    /// of mount order; wiremock stops matching it once `times` requests
    /// have been served, letting the normal responder take back over.
    pub async fn fail_downloads_n_times(&self, name: &str, times: u64, status: u16) {
        let requests = self.requests.clone();
        let download_request_count = self.download_request_count.clone();
        let download_hits_by_version = self.download_hits_by_version.clone();
        let name = name.to_string();
        Mock::given(method("GET"))
            .and(path(format!("/vfs-download/{}", escaped(&name))))
            .respond_with(move |req: &Request| {
                download_request_count.fetch_add(1, Ordering::SeqCst);
                *download_hits_by_version
                    .lock()
                    .unwrap()
                    .entry((name.clone(), extract_version(req)))
                    .or_default() += 1;
                let range_header = req
                    .headers
                    .get("Range")
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.to_string());
                requests
                    .lock()
                    .unwrap()
                    .entry(name.clone())
                    .or_default()
                    .push(range_header);
                ResponseTemplate::new(status)
            })
            .up_to_n_times(times)
            .with_priority(1)
            .mount(&self.server)
            .await;
    }

    /// Makes `name`'s download endpoint ignore `Range` entirely and answer
    /// every request with `200 OK` and the WHOLE body — what a storage
    /// backend, CDN or reverse proxy without range support does (RFC 9110
    /// allows a server to ignore `Range`).
    pub async fn ignore_range_requests(&self, name: &str, content: &[u8]) {
        let content = content.to_vec();
        Mock::given(method("GET"))
            .and(path(format!("/vfs-download/{}", escaped(&name))))
            .respond_with(move |_req: &Request| ResponseTemplate::new(200).set_body_bytes(content.clone()))
            .with_priority(1)
            .mount(&self.server)
            .await;
    }

    /// Like `fail_downloads_n_times`, but each successive call against
    /// `name`'s download endpoint answers with the next status in
    /// `statuses` instead of a single repeated one — used to exercise a
    /// non-uniform failure sequence (e.g. a transient 500 followed by an
    /// expired-url 403) that `fail_downloads_n_times` can't express. Once
    /// every status in the list has been served once, the normal range-
    /// aware responder from `new()` takes back over, exactly like
    /// `fail_downloads_n_times`.
    pub async fn fail_downloads_with_sequence(&self, name: &str, statuses: Vec<u16>) {
        let requests = self.requests.clone();
        let download_request_count = self.download_request_count.clone();
        let download_hits_by_version = self.download_hits_by_version.clone();
        let name_owned = name.to_string();
        let call = Arc::new(AtomicUsize::new(0));
        let n = statuses.len() as u64;
        Mock::given(method("GET"))
            .and(path(format!("/vfs-download/{}", escaped(&name))))
            .respond_with(move |req: &Request| {
                download_request_count.fetch_add(1, Ordering::SeqCst);
                *download_hits_by_version
                    .lock()
                    .unwrap()
                    .entry((name_owned.clone(), extract_version(req)))
                    .or_default() += 1;
                let range_header = req
                    .headers
                    .get("Range")
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.to_string());
                requests
                    .lock()
                    .unwrap()
                    .entry(name_owned.clone())
                    .or_default()
                    .push(range_header);
                let idx = call.fetch_add(1, Ordering::SeqCst).min(statuses.len() - 1);
                ResponseTemplate::new(statuses[idx])
            })
            .up_to_n_times(n)
            .with_priority(1)
            .mount(&self.server)
            .await;
    }

    /// Total number of `POST /api/v4/file/url` calls made for `name` so
    /// far — each one hands back a distinct `?v=` url (see `new()`'s
    /// comment). A caller that "refreshes" a url after a 403 without
    /// actually re-requesting one will leave this stuck, which is the
    /// whole point of exposing it: it distinguishes a real refresh from a
    /// mutation that merely retries the same url again.
    pub fn file_url_request_count(&self, name: &str) -> usize {
        self.file_url_calls
            .lock()
            .unwrap()
            .get(name)
            .copied()
            .unwrap_or(0) as usize
    }

    /// Download hits against `name`'s content endpoint that carried
    /// `?v={version}` specifically — lets a test tell the original url and
    /// a refreshed one apart even though the same mock responder serves
    /// both.
    pub fn download_hits_for_version(&self, name: &str, version: u32) -> u32 {
        self.download_hits_by_version
            .lock()
            .unwrap()
            .get(&(name.to_string(), version))
            .copied()
            .unwrap_or(0)
    }

    /// Adds an artificial delay to every future response from `name`'s
    /// download endpoint (only the default/success responder mounted by
    /// `new()`, not an injected-failure one) — used to widen a race window
    /// in concurrency tests (e.g. two writers materializing the same file
    /// at once) without relying on scheduler luck alone.
    pub fn slow_down_downloads(&self, name: &str, delay: Duration) {
        self.download_delays
            .lock()
            .unwrap()
            .insert(name.to_string(), delay);
    }

    /// The `Range` header of every recorded hit against `name`'s download
    /// endpoint, in request order (`None` when a request carried no `Range`).
    pub fn download_requests(&self, name: &str) -> Vec<Option<String>> {
        self.requests
            .lock()
            .unwrap()
            .get(name)
            .cloned()
            .unwrap_or_default()
    }

    pub fn client(&self) -> Arc<Client> {
        self.client.clone()
    }

    pub fn cache_dir(&self) -> &Path {
        self.cache_dir.path()
    }

    /// Root of the on-disk block cache — `Vfs::new` segregates it from
    /// `drafts/` under `cache_dir` (D1's TRAP: `BlockCache::open` deletes
    /// any directory lacking `meta.json`, so it must never be pointed at a
    /// root that also holds draft directories). Tests measuring the
    /// cache's on-disk footprint against its configured cap must measure
    /// this subdir specifically, not the whole `cache_dir`, or draft bytes
    /// would incorrectly count against the block-cache budget.
    pub fn blocks_dir(&self) -> PathBuf {
        self.cache_dir.path().join("blocks")
    }

    /// Total bytes actually returned in response bodies by `name`'s download
    /// endpoint across every request so far (ranged or whole-body).
    pub fn total_bytes_served(&self, name: &str) -> u64 {
        self.bytes_served.lock().unwrap().get(name).copied().unwrap_or(0)
    }

    /// Blocks until no new download request has landed for 200ms, so a test
    /// can observe the fire-and-forget readahead spawned by a read without
    /// racing it. Panics if downloads are still arriving after 5s — readahead
    /// that never quiesces is a bug, not something worth waiting out forever.
    pub async fn wait_for_downloads_to_settle(&self) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut last_count = self.download_request_count.load(Ordering::SeqCst);
        let mut last_change = tokio::time::Instant::now();
        loop {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let count = self.download_request_count.load(Ordering::SeqCst);
            let now = tokio::time::Instant::now();
            if count != last_count {
                last_count = count;
                last_change = now;
            }
            if now.duration_since(last_change) >= std::time::Duration::from_millis(200) {
                return;
            }
            assert!(now < deadline, "downloads never settled (still arriving after 5s)");
        }
    }
}

/// A [`Listing`] of `files`, in their order, keyed by their `name`.
fn listing(files: Vec<Value>) -> Listing {
    files
        .into_iter()
        .map(|f| (f.get("name").and_then(Value::as_str).unwrap_or_default().to_string(), f))
        .collect()
}

/// The entry `target_path` names — the one under its last segment in the
/// listing of the folder before it — if that entry's `path` is exactly
/// `target_path`.
fn entry_at<'a>(files: &'a HashMap<String, Listing>, target_path: &str) -> Option<&'a Value> {
    let (dir, name) = target_path.rsplit_once('/')?;
    files
        .get(dir)?
        .get(name)
        .filter(|f| f.get("path").and_then(Value::as_str) == Some(target_path))
}

/// The refusal `refuse_namespace_op` scheduled for this `op`, if its turn came.
fn refuse(refused: &Mutex<HashMap<&'static str, usize>>, op: &'static str) -> Option<ResponseTemplate> {
    let mut refused = refused.lock().unwrap();
    let left = refused.get_mut(op)?;
    *left -= 1;
    if *left > 0 {
        return None;
    }
    refused.remove(op);
    Some(ResponseTemplate::new(200).set_body_json(json!({ "code": 50001, "msg": "mock: refused" })))
}

fn leaf(uri: &str) -> &str {
    uri.rsplit('/').next().unwrap_or(uri)
}

/// The file an upload session created at the plain path `uri`, the session
/// id as its etag.
fn uploaded_entry(uri: &str, size: i64, session_id: &str) -> Value {
    let name = leaf(uri);
    json!({
        "type": 0,
        "id": format!("file-{name}"),
        "name": name,
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-02T00:00:00Z",
        "size": size,
        "path": uri,
        "primary_entity": session_id,
    })
}

/// Puts an uploaded file into its folder's listing.
fn list_upload(files: &mut HashMap<String, Listing>, uri: &str, entry: Value) {
    let Some((dir, name)) = uri.rsplit_once('/') else { return };
    files.entry(dir.to_string()).or_default().insert(name.to_string(), entry);
}

/// Whether the listing of `target_path`'s folder already holds an entry at
/// exactly that path — the read-only counterpart of `remove_entry_by_path`,
/// used by the upload-session mock's `ObjectExisted` simulation (see
/// `expect_uploads`'s doc) and the rename/move collision checks.
fn path_exists_in_files(files: &HashMap<String, Listing>, target_path: &str) -> bool {
    entry_at(files, target_path).is_some()
}

/// Removes and returns the entry whose `path` field equals `target_path`:
/// looked up in its own folder's listing first, then in every directory
/// listing registered so far — a fixture built with `remote_file` lists a
/// nested file under a root-level `path`, and namespace-op mocks must still
/// find it.
fn remove_entry_by_path(files: &mut HashMap<String, Listing>, target_path: &str) -> Option<Value> {
    if let Some((dir, name)) = target_path.rsplit_once('/') {
        if entry_at(files, target_path).is_some() {
            return files.get_mut(dir)?.shift_remove(name);
        }
    }
    for list in files.values_mut() {
        if let Some(idx) =
            list.values().position(|f| f.get("path").and_then(Value::as_str) == Some(target_path))
        {
            return list.shift_remove_index(idx).map(|(_, f)| f);
        }
    }
    None
}

/// A folder moved from the plain path `from` to `to`: so did all it holds.
fn relocate_children(files: &mut HashMap<String, Listing>, from: &str, to: &str) {
    let below = format!("{from}/");
    let moved = |path: &str| {
        let rest = path.strip_prefix(&below).map(|rest| format!("/{rest}"));
        rest.or_else(|| (path == from).then(String::new)).map(|rest| format!("{to}{rest}"))
    };
    let folders: Vec<(String, String)> =
        files.keys().filter_map(|folder| Some((folder.clone(), moved(folder)?))).collect();
    for (old, new) in folders {
        let mut listing = files.remove(&old).unwrap_or_default();
        for entry in listing.values_mut() {
            if let Some(path) = entry["path"].as_str().and_then(moved) {
                entry["path"] = json!(path);
            }
        }
        files.insert(new, listing);
    }
}

/// Build the JSON for a remote file as the Cloudreve list API would return it,
/// except that `path` is plain here (see [`server_path`]).
pub fn remote_file(name: &str, size: i64, etag: &str) -> Value {
    json!({
        "type": 0,
        "id": format!("file-{name}"),
        "name": name,
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-02T00:00:00Z",
        "size": size,
        "path": format!("{REMOTE_BASE}/{name}"),
        "primary_entity": etag,
    })
}

/// Build the JSON for a remote directory as the Cloudreve list API would
/// return it.
pub fn remote_dir(name: &str) -> Value {
    json!({
        "type": 1,
        "id": format!("dir-{name}"),
        "name": name,
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-02T00:00:00Z",
        "size": 0,
        "path": format!("{REMOTE_BASE}/{name}"),
    })
}

/// Resolve the download URL for `name` exactly the way
/// `crates/cloudreve-sync/src/tasks/download.rs` does: request a signed URL
/// for the file's uri, then rewrite its origin to this client's base URL.
pub async fn fetch_download_url(env: &VfsTestEnv, name: &str) -> String {
    let request = FileURLService {
        uris: vec![uri_of(name)],
        ..Default::default()
    };
    let res = env
        .client()
        .get_file_url(&request)
        .await
        .expect("get_file_url");
    let raw = res
        .urls
        .first()
        .expect("no download url in response")
        .url
        .clone();
    env.client().rewrite_url_origin(&raw)
}

/// Total size in bytes of every regular file under `dir`, recursing into
/// subdirectories — used to check the on-disk cache footprint against a
/// configured cap without knowing the cache's internal layout.
pub fn dir_size(dir: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            total += dir_size(&path);
        } else if let Ok(meta) = entry.metadata() {
            total += meta.len();
        }
    }
    total
}

/// Reads the `?v=` query parameter off a download-endpoint request,
/// defaulting to `1` for a url that somehow carries none (shouldn't happen
/// given `new()` always stamps one, but a sane default beats a panic if it
/// ever does).
fn extract_version(req: &Request) -> u32 {
    req.url
        .query_pairs()
        .find(|(k, _)| k == "v")
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(1)
}

/// Parse a single-range `Range: bytes=a-b` header into an inclusive
/// `(start, end)` byte range, clamped to `content_len`. Returns `None` for
/// anything this harness does not need to support (missing range, multi-range,
/// malformed, out of bounds).
fn parse_range(header: &str, content_len: usize) -> Option<(usize, usize)> {
    let spec = header.strip_prefix("bytes=")?;
    if spec.contains(',') {
        return None;
    }
    let (start_str, end_str) = spec.split_once('-')?;
    let start: usize = start_str.parse().ok()?;
    let end: usize = if end_str.is_empty() {
        content_len.saturating_sub(1)
    } else {
        end_str.parse().ok()?
    };
    if start > end || end >= content_len {
        return None;
    }
    Some((start, end))
}
