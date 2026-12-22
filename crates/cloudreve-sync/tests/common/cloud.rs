//! A stateful in-memory Cloudreve behind a wiremock server: listing, file
//! info, download (with ranges), chunked upload, delete, move, rename and
//! create really act on what it holds, with the server's own refusals (an
//! existing name, a stale version). For scenarios spanning several syncs,
//! where what matters is which bytes end up on each side.
//!
//! Compiled both by integration tests (`common::cloud`) and by the drive
//! manager's unit tests (`#[path]`).
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

pub const BASE: &str = "cloudreve://my/sync";

#[derive(Clone, Debug)]
pub struct CloudFile {
    pub content: Vec<u8>,
    pub etag: String,
    pub updated_at: String,
}

#[derive(Default)]
struct State {
    /// By path relative to the drive ("a/b.txt").
    files: BTreeMap<String, CloudFile>,
    /// Uploads under way: session id → (path, content received so far,
    /// expected size). As on the real server, the file is listed from the
    /// moment its upload is created, marked with the session, and its name
    /// is taken until the upload ends or its session is deleted.
    sessions: BTreeMap<String, (String, Vec<u8>, usize)>,
    session_count: usize,
    versions: u64,
    /// Everything that changed the cloud, in order ("upload a.txt", ...).
    writes: Vec<String>,
    /// Bytes served by the download endpoint.
    served: usize,
    downloads_fail: bool,
    links_expired: bool,
    download_delay: Duration,
    upload_delay: Duration,
    uploads_stall: bool,
    uploads_fail: bool,
}

impl State {
    fn put(&mut self, rel: &str, content: Vec<u8>) {
        self.versions += 1;
        let etag = format!("v{}", self.versions);
        self.files.insert(rel.to_string(), CloudFile { content, etag, updated_at: "2026-01-02T00:00:00Z".into() });
    }

    fn open_session(&mut self, rel: &str, size: usize) -> String {
        let id = format!("s{}", self.session_count);
        self.session_count += 1;
        self.sessions.insert(id.clone(), (rel.to_string(), Vec::new(), size));
        id
    }

    /// The upload under way for `rel`: its session id and expected size.
    fn uploading(&self, rel: &str) -> Option<(&String, usize)> {
        self.sessions.iter().find(|(_, (path, _, _))| path == rel).map(|(id, (_, _, size))| (id, *size))
    }

    /// Every path the server lists, sorted.
    fn listed(&self) -> BTreeSet<&String> {
        self.files.keys().chain(self.sessions.values().map(|(path, _, _)| path)).collect()
    }

    fn is_folder(&self, rel: &str) -> bool {
        rel.is_empty() || self.listed().iter().any(|k| k.starts_with(&format!("{rel}/")))
    }

    fn info(&self, rel: &str) -> Option<Value> {
        let name = rel.rsplit('/').next().unwrap();
        let path = if rel.is_empty() { BASE.to_string() } else { format!("{BASE}/{rel}") };
        let upload = self.uploading(rel);
        let metadata = upload.map(|(id, _)| json!({ "sys:upload_session_id": id }));
        if let Some(f) = self.files.get(rel) {
            return Some(json!({
                "type": 0, "id": format!("id-{rel}"), "name": name, "path": path,
                "created_at": "2026-01-01T00:00:00Z", "updated_at": f.updated_at,
                "size": f.content.len(), "primary_entity": f.etag, "metadata": metadata,
            }));
        }
        if let Some((_, size)) = upload {
            return Some(json!({
                "type": 0, "id": format!("id-{rel}"), "name": name, "path": path,
                "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-02T00:00:00Z",
                "size": size, "metadata": metadata,
            }));
        }
        self.is_folder(rel).then(|| {
            json!({
                "type": 1, "id": format!("id-{rel}"), "name": name, "path": path,
                "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-02T00:00:00Z", "size": 0,
            })
        })
    }

    fn list(&self, dir: &str) -> Vec<Value> {
        let prefix = if dir.is_empty() { String::new() } else { format!("{dir}/") };
        let mut names: Vec<String> = self
            .listed()
            .into_iter()
            .filter_map(|k| k.strip_prefix(&prefix))
            .map(|rest| format!("{prefix}{}", rest.split('/').next().unwrap()))
            .collect();
        names.dedup();
        names.iter().filter_map(|n| self.info(n)).collect()
    }
}

#[derive(Clone)]
pub struct FakeCloud {
    pub server: Arc<MockServer>,
    state: Arc<Mutex<State>>,
}

fn ok(data: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({ "code": 0, "msg": "", "data": data }))
}

fn refused(code: i32, msg: &str) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({ "code": code, "msg": msg }))
}

/// "cloudreve://my/sync/a%20b.txt" → "a b.txt"
fn rel(uri: &str) -> String {
    let path = cloudreve_api::models::uri::CrUri::new(uri).unwrap().path();
    path.trim_start_matches('/').strip_prefix("sync").unwrap_or("").trim_matches('/').to_string()
}

impl FakeCloud {
    pub async fn start() -> Self {
        let server = Arc::new(MockServer::start().await);
        let state = Arc::new(Mutex::new(State::default()));
        let (s, base) = (state.clone(), server.uri());
        Mock::given(any()).respond_with(move |req: &Request| respond(&s, &base, req)).mount(&server).await;
        Self { server, state }
    }

    pub fn uri(&self) -> String {
        self.server.uri()
    }

    /// Adds or replaces a file, as another device or the web would.
    pub fn put(&self, rel: &str, content: &[u8]) {
        self.state.lock().unwrap().put(rel, content.to_vec());
    }

    pub fn set_updated_at(&self, rel: &str, rfc3339: &str) {
        self.state.lock().unwrap().files.get_mut(rel).unwrap().updated_at = rfc3339.into();
    }

    /// Deletes a file from the web.
    pub fn remove(&self, rel: &str) {
        self.state.lock().unwrap().files.remove(rel);
    }

    pub fn content(&self, rel: &str) -> Option<Vec<u8>> {
        self.state.lock().unwrap().files.get(rel).map(|f| f.content.clone())
    }

    pub fn etag(&self, rel: &str) -> String {
        self.state.lock().unwrap().files[rel].etag.clone()
    }

    pub fn names(&self) -> Vec<String> {
        self.state.lock().unwrap().files.keys().cloned().collect()
    }

    /// The paths whose upload is under way, or was cut short.
    pub fn uploading(&self) -> Vec<String> {
        self.state.lock().unwrap().sessions.values().map(|(path, _, _)| path.clone()).collect()
    }

    /// Another computer starts uploading a file.
    pub fn start_upload(&self, rel: &str, size: usize) {
        self.state.lock().unwrap().open_session(rel, size);
    }

    /// The server drops the uploads never finished, as it does once they
    /// expire.
    pub fn expire_uploads(&self) {
        self.state.lock().unwrap().sessions.clear();
    }

    /// Uploads are created, but their content never gets through (or does
    /// again).
    pub fn stall_uploads(&self, stall: bool) {
        self.state.lock().unwrap().uploads_stall = stall;
    }

    /// The connection is lost once an upload is created: neither its content
    /// nor the request giving it up gets through (or they do again).
    pub fn cut_uploads(&self, cut: bool) {
        self.state.lock().unwrap().uploads_fail = cut;
    }

    /// What this client changed on the server, in order.
    pub fn writes(&self) -> Vec<String> {
        self.state.lock().unwrap().writes.clone()
    }

    pub fn bytes_served(&self) -> usize {
        self.state.lock().unwrap().served
    }

    /// The server refuses every download from now on (or no longer).
    pub fn fail_downloads(&self, fail: bool) {
        self.state.lock().unwrap().downloads_fail = fail;
    }

    /// Download links answer like expired ones: a 200 with an error in it.
    pub fn expire_links(&self, expired: bool) {
        self.state.lock().unwrap().links_expired = expired;
    }

    /// Every download takes this long to answer.
    pub fn delay_downloads(&self, delay: Duration) {
        self.state.lock().unwrap().download_delay = delay;
    }

    /// Every uploaded chunk takes this long to be confirmed.
    pub fn delay_uploads(&self, delay: Duration) {
        self.state.lock().unwrap().upload_delay = delay;
    }
}

fn respond(state: &Mutex<State>, base: &str, req: &Request) -> ResponseTemplate {
    let mut st = state.lock().unwrap();
    let path = req.url.path().to_string();
    let query = |k: &str| req.url.query_pairs().find(|(q, _)| q == k).map(|(_, v)| v.to_string());
    let body = || serde_json::from_slice::<Value>(&req.body).unwrap_or(Value::Null);
    let Some(route) = path.strip_prefix("/api/v4") else {
        if let Some(name) = path.strip_prefix("/dl/") {
            if st.downloads_fail {
                return ResponseTemplate::new(500);
            }
            if st.links_expired {
                return refused(40001, "signature expired");
            }
            let Some(file) = st.files.values().find(|f| f.etag == name).cloned() else {
                return ResponseTemplate::new(404);
            };
            let range = req.headers.get("range").and_then(|v| v.to_str().ok()).and_then(|v| {
                let (a, b) = v.strip_prefix("bytes=")?.split_once('-')?;
                let a: usize = a.parse().ok()?;
                let b: usize = b.parse().unwrap_or(usize::MAX).min(file.content.len().checked_sub(1)?);
                (a <= b).then_some((a, b))
            });
            let answer = match range {
                Some((a, b)) => {
                    st.served += b + 1 - a;
                    ResponseTemplate::new(206)
                        .insert_header("Content-Range", format!("bytes {a}-{b}/{}", file.content.len()))
                        .set_body_bytes(file.content[a..=b].to_vec())
                }
                None => {
                    st.served += file.content.len();
                    ResponseTemplate::new(200).set_body_bytes(file.content)
                }
            };
            return answer.set_delay(st.download_delay);
        }
        return ResponseTemplate::new(404);
    };
    match (req.method.as_str(), route) {
        // Connected, silent: no event ever triggers a sync of its own.
        ("GET", "/file/events") => ResponseTemplate::new(200)
            .insert_header("Content-Type", "text/event-stream")
            .set_body_raw("event: keep-alive\n\n", "text/event-stream")
            .set_delay(Duration::from_secs(120)),
        ("GET", "/file") => ok(json!({
            "files": st.list(&rel(&query("uri").unwrap())),
            "pagination": { "page": 0, "page_size": 500, "total_items": 0 },
            "props": { "max_page_size": 10000, "order_by_options": ["name"], "order_direction_options": ["asc"] },
        })),
        ("GET", "/file/info") => match st.info(&rel(&query("uri").unwrap())) {
            Some(info) => ok(info),
            None => refused(40016, "Object not found"),
        },
        ("POST", "/file/url") => {
            let uri = body()["uris"][0].as_str().unwrap().to_string();
            match st.files.get(&rel(&uri)) {
                Some(f) => ok(json!({ "urls": [{ "url": format!("{base}/dl/{}", f.etag) }], "expires": "2099-01-01T00:00:00Z" })),
                None => refused(40016, "Object not found"),
            }
        }
        ("PUT", "/file/upload") => {
            let b = body();
            let target = rel(b["uri"].as_str().unwrap());
            if st.uploading(&target).is_some() {
                return if b["entity_type"].is_null() {
                    refused(40004, "Object existed")
                } else {
                    refused(40073, "Lock conflict")
                };
            }
            if let Some(existing) = st.files.get(&target) {
                if b["entity_type"].is_null() {
                    return refused(40004, "Object existed");
                }
                if b["previous"].as_str().is_some_and(|p| p != existing.etag) {
                    return refused(40076, "Stale version");
                }
            }
            let size = b["size"].as_u64().unwrap() as usize;
            let id = st.open_session(&target, size);
            ok(json!({ "session_id": id, "expires": 9_999_999_999i64, "chunk_size": 4_194_304, "callback_secret": "", "uri": b["uri"] }))
        }
        ("POST", r) if r.starts_with("/file/upload/") => {
            let id = r["/file/upload/".len()..].split('/').next().unwrap().to_string();
            if st.uploads_fail {
                return ResponseTemplate::new(502);
            }
            if st.uploads_stall {
                return ResponseTemplate::new(502).set_delay(Duration::from_secs(120));
            }
            let Some((target, content, size)) = st.sessions.get_mut(&id) else {
                return refused(404, "No such session");
            };
            content.extend_from_slice(&req.body);
            if content.len() >= *size {
                let (target, content) = (target.clone(), std::mem::take(content));
                st.sessions.remove(&id);
                st.put(&target, content);
                st.writes.push(format!("upload {target}"));
            }
            ResponseTemplate::new(200).set_body_json(json!({ "code": 0, "msg": "" })).set_delay(st.upload_delay)
        }
        ("DELETE", "/file/upload") => {
            if st.uploads_fail {
                return ResponseTemplate::new(502);
            }
            match st.sessions.remove(body()["id"].as_str().unwrap()) {
                Some(_) => ok(Value::Null),
                None => refused(404, "No such session"),
            }
        }
        ("PUT", "/file/content") => {
            let target = rel(&query("uri").unwrap());
            match st.files.get(&target) {
                None => return refused(40016, "Object not found"),
                Some(f) if query("previous").is_some_and(|p| p != f.etag) => return refused(40076, "Stale version"),
                _ => {}
            }
            st.put(&target, req.body.clone());
            st.writes.push(format!("upload {target}"));
            ok(st.info(&target).unwrap())
        }
        ("POST", "/file/create") => {
            let b = body();
            let target = rel(b["uri"].as_str().unwrap());
            if b["type"] == "file" {
                if st.files.contains_key(&target) || st.uploading(&target).is_some() {
                    return refused(40004, "Object existed");
                }
                st.put(&target, Vec::new());
                st.writes.push(format!("create {target}"));
                return ok(st.info(&target).unwrap());
            }
            ok(json!({ "type": 1, "id": "f", "name": target, "path": b["uri"], "created_at": "", "updated_at": "", "size": 0 }))
        }
        ("DELETE", "/file") => {
            for uri in body()["uris"].as_array().unwrap() {
                let target = rel(uri.as_str().unwrap());
                st.files.retain(|k, _| *k != target && !k.starts_with(&format!("{target}/")));
                st.sessions.retain(|_, (k, _, _)| *k != target && !k.starts_with(&format!("{target}/")));
                st.writes.push(format!("delete {target}"));
            }
            ok(Value::Null)
        }
        ("POST", "/file/rename") => {
            let b = body();
            let from = rel(b["uri"].as_str().unwrap());
            let name = b["new_name"].as_str().unwrap();
            let to = match from.rsplit_once('/') {
                Some((dir, _)) => format!("{dir}/{name}"),
                None => name.to_string(),
            };
            let moved: Vec<String> =
                st.files.keys().filter(|k| **k == from || k.starts_with(&format!("{from}/"))).cloned().collect();
            for k in moved {
                let f = st.files.remove(&k).unwrap();
                st.files.insert(format!("{to}{}", &k[from.len()..]), f);
            }
            st.writes.push(format!("rename {from} -> {to}"));
            ok(json!({ "type": 0, "id": "f", "name": name, "path": format!("{BASE}/{to}"), "created_at": "", "updated_at": "", "size": 0 }))
        }
        _ => ResponseTemplate::new(404),
    }
}
