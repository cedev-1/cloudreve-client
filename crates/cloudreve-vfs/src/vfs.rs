//! Read facade: on-demand ranged downloads through [`BlockCache`], with
//! deduplicated readahead.
//!
//! This is the single choke point every read of an open file passes
//! through — the NFS (macOS) and FUSE (Linux) frontends added in phase 3
//! are thin adapters over [`Vfs`]; neither touches [`BlockCache`] or HTTP
//! directly. `open`/`read`/`close` mirror the POSIX calls of the same name
//! closely enough that a frontend can forward them almost verbatim.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use bytes::{Bytes, BytesMut};
use cloudreve_api::api::ExplorerApi;
use cloudreve_api::models::explorer::{
    CreateFileService, DeleteFileService, FileURLService, MoveFileService, RenameFileService,
};
use cloudreve_api::models::uri::{canonical_uri, child_uri, uri_name};
use tokio::sync::{mpsc, Mutex, RwLock};

use crate::cache::{BlockCache, FileKey, BLOCK_SIZE};
use crate::deleted_open::is_deleted_open_name;
use crate::junk::{self, JunkKind};
use crate::nudge::{Nudger, Perform, NUDGE_DEBOUNCE};
use crate::tree::{NodeAttr, NodeId, VfsTree};
use crate::writeback::{flush_draft, DraftInit, DraftState, DraftStore, Syncer, Unflushed, WriteBackQueue};

/// How many blocks past the end of a satisfied read are proactively
/// fetched in the background. Sized for smooth sequential access (video
/// playback, large document scrolling) without turning every small read
/// into a large one: readahead never sits on the read's own critical path
/// (it is `tokio::spawn`ed) and is capped so one read never schedules an
/// unbounded fetch.
pub const READAHEAD_BLOCKS: u64 = 4;

/// Default cap on total on-disk cache size, used when nothing else
/// overrides it. 10 GiB is generous for a laptop's spare disk without
/// being effectively unbounded.
pub const DEFAULT_CACHE_MAX_BYTES: u64 = 10 * 1024 * 1024 * 1024;

/// Total attempts made for one ranged GET before giving up, per spec §7:
/// "retry with backoff, then EIO" on a transient download failure
/// (transport error or unexpected/5xx status). A 403 (expired signed URL)
/// is handled orthogonally by `fetch_range_with_retry`'s own one-time URL
/// refresh and never consumes a retry from this budget.
pub const FETCH_RETRIES: u32 = 3;

/// Backoff slept before each retry of a ranged GET, indexed by retry
/// number (the first retry sleeps `FETCH_RETRY_BACKOFF[0]`, and so on).
/// Per spec §7.
pub const FETCH_RETRY_BACKOFF: [Duration; 2] =
    [Duration::from_millis(100), Duration::from_millis(500)];

/// How long a download may wait for a connection, and for the next byte.
/// A server gone silent (network dropped without a reset) otherwise holds
/// the read, and its open handle, forever. With [`FETCH_RETRIES`] attempts
/// a dead read ends within about a minute and a half.
const DOWNLOAD_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DOWNLOAD_STALL_TIMEOUT: Duration = Duration::from_secs(30);

/// The client every ranged GET goes through. No total timeout: a slow
/// download that keeps coming is fine.
fn download_client(stall_timeout: Duration) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .connect_timeout(DOWNLOAD_CONNECT_TIMEOUT)
        .read_timeout(stall_timeout)
        .build()
        .context("failed to build the vfs http client")
}

/// User-Agent presented on every request the vfs's own `reqwest::Client`
/// makes. Field-verified against the real Cloudreve instance (Task 0's
/// Range probe): its WAF 403s any request with no User-Agent header, and
/// `reqwest` sends none by default. Mirrors the format of
/// `cloudreve_sync::USER_AGENT`, which `cloudreve-api`'s own client is
/// configured with elsewhere in the app.
const USER_AGENT: &str = concat!("cloudreve-desktop/", env!("CARGO_PKG_VERSION"));

/// How long an unlink/rename waits for an open handle (or a running
/// upload) on its path to go away before answering "busy" — see
/// `Vfs::settle_closed`. Under NFS's 3 s soft timeout.
pub const BUSY_GRACE: Duration = Duration::from_millis(1500);

/// How long, out of [`BUSY_GRACE`], a rename lets a running upload of its
/// source or destination land before stopping it — see `Vfs::settle_upload`.
pub const UPLOAD_GRACE: Duration = Duration::from_millis(700);

/// Largest one local-only junk file may grow (see `crate::junk`). A
/// `.DS_Store` reaches a few hundred KiB in a big folder; an AppleDouble
/// sidecar carrying a resource fork or a Finder thumbnail a few MB.
pub const JUNK_FILE_MAX: u64 = 16 * 1024 * 1024;

/// Most memory the whole junk overlay may hold. Past it, the oldest closed
/// sidecars are forgotten to make room (their xattrs are lost, as they
/// already are at every restart); see `Vfs::junk_make_room`.
pub const JUNK_TOTAL_MAX: u64 = 64 * 1024 * 1024;

/// How long the version of a file served to NFS READs stays the one served
/// after the last of them (see [`Vfs::read_version`]). Longer than the
/// client's first pauses after an `NFS3ERR_JUKEBOX` (4 s, then 8 s counted
/// from the answer).
const PIN_IDLE: Duration = Duration::from_secs(10);

/// How far from where the last READ ended another one still counts as the
/// same reader going on: the client asks for several blocks ahead, in
/// parallel, so they come slightly out of order.
const PIN_WINDOW: u64 = 16 * BLOCK_SIZE;

/// The version of a file a reader without an open handle is going through,
/// see [`Vfs::read_version`].
struct Pin {
    file: Arc<OpenFile>,
    /// [`VfsTree::upload_count`] when it was opened: a change made here since
    /// must be seen at once.
    uploads: u64,
    /// Where the last READ ended.
    end: u64,
    last_read: std::time::Instant,
}

impl Pin {
    /// Whether a READ at `offset` goes on with this version, `attr` being
    /// the file's current one. Another version is only for a reader already
    /// under way: whoever starts at the beginning gets the current one, and
    /// so does whoever comes once this one was read to its end.
    fn serves(&self, attr: &NodeAttr, uploads: u64, offset: u64) -> bool {
        let file = &self.file;
        if self.uploads != uploads || file.key.remote_path != attr.remote_path {
            return false;
        }
        if file.key.etag == attr.etag {
            return file.size == attr.size;
        }
        let finished = self.end >= file.size;
        offset > 0 && offset.abs_diff(self.end) <= PIN_WINDOW && (!finished || offset >= file.size)
    }
}

/// Opaque handle returned by [`Vfs::open`], threaded through [`Vfs::read`]
/// and [`Vfs::close`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FileHandle(pub u64);

/// Everything a `read`/`close` needs for one open file, besides the handle
/// number itself. Held behind an `Arc` (not just the `open_files` map's
/// `RwLock`) so a background readahead task spawned from `read` can own a
/// clone that outlives the borrow of `&self`.
struct OpenFile {
    key: FileKey,
    /// File size as of `open()`. Phase 1 has no live invalidation of an
    /// already-open file, so this is fixed for the handle's lifetime —
    /// exactly like a POSIX fd's size doesn't change under an `flock`ed
    /// reader either.
    size: u64,
    /// Signed download URL, fetched by the first read that has to download
    /// something and reused by every later one (see [`current_url`]). A file
    /// whose blocks are all cached therefore opens and reads without the
    /// network. Replaced in place (not just on the next `open`) when an
    /// answer is not the file: the URL can expire mid-session, and
    /// re-opening the file just to keep reading would be a surprising
    /// frontend-visible failure for something recoverable in one retry.
    ///
    /// Stays `None` for a handle opened on a draft (or a file just
    /// `create`d): it reads exclusively from the draft (see `Vfs::read`).
    /// An upload that lands keeps the draft while a handle is open; should
    /// such a handle OUTLIVE its draft all the same, reads fail loudly with
    /// [`StaleHandleError`] rather than falling through to the (purged)
    /// block cache — see `Vfs::read`.
    download_url: RwLock<Option<String>>,
    /// Opened while a draft existed (or created here): its bytes were the
    /// draft's, never the server's — see the stale-handle check in `read`.
    opened_on_draft: bool,
}

/// Outcome of one ranged GET that got an answer from the server.
enum FetchOutcome {
    /// Exactly the bytes asked for.
    Data(Bytes),
    /// Not the file: a 403, a 416, another range, or a body of another
    /// length — Cloudreve answers an expired signed URL with a 200 and a
    /// JSON error. Most likely the URL expired, so it is worth refreshing;
    /// otherwise the file's size is not what the tree believes. Never
    /// content, so never cached.
    Unusable(String),
}

/// The server, asked twice, does not serve the file as the tree knows it.
/// The file's attributes are refreshed by the time [`Vfs::read`] returns
/// this: opening the file again gives its current size. Frontends answer EIO.
#[derive(Debug, Clone)]
struct ContentMismatchError(String);

impl std::fmt::Display for ContentMismatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the server did not serve the file's content: {}", self.0)
    }
}

impl std::error::Error for ContentMismatchError {}

/// Events the write-back path (Task 8) reports to whatever owns the
/// receiver half of `Vfs::new`'s channel — a dashboard row, a toast, or (in
/// tests) nothing at all. Emitted by `writeback::WriteBackQueue` (see
/// `Vfs::close`/`open`'s hooks into it) and, for `UploadCancelled`/
/// `UploadRenamed`, directly by `Vfs::open`/`Vfs::unlink` and
/// `WriteBackQueue::follow_rename` — see each variant's doc for its
/// exact emission site(s).
///
/// RECONSTRUCTION-COMPLETE STATE MACHINE (phase-4 obligation carried from
/// phase 2): every [`VfsEvent::UploadQueued`] for one draft's upload cycle
/// is eventually followed by EXACTLY ONE of the following, closing that
/// cycle out:
/// - [`VfsEvent::UploadSucceeded`] — the upload landed in place.
/// - [`VfsEvent::UploadFailed`] — every attempt in this cycle was
///   exhausted; the draft is parked `Pending` again, picked back up only by
///   a later write, retry sweep, `retry_pending_uploads` or app restart — which starts a
///   brand new `UploadQueued`/terminal cycle of its own, not a continuation
///   of this one. (No separate "this one will never retry" variant exists:
///   this event itself is always this cycle's terminal outcome, regardless
///   of its `will_retry` field — that field describes whether the DRAFT
///   overall will be retried later, not whether THIS event has a
///   successor.)
/// - [`VfsEvent::UploadCancelled`] — this cycle was stopped before its
///   upload began: a reopen (`Vfs::open`), or `Vfs::unlink` dropping the
///   queued draft outright. Nothing was ever uploaded for this cycle.
/// - [`VfsEvent::UploadRenamed`] — `Vfs::rename` migrated this cycle's
///   queued upload to a new path (`WriteBackQueue::follow_rename`) before
///   it began. The lifecycle
///   continues uninterrupted under the NEW path: a fresh
///   `UploadQueued { remote_path: to }` follows immediately, itself
///   guaranteed one of these same terminal outcomes.
/// - [`VfsEvent::ConflictSaved`] — the upload detected a remote change
///   since the draft began and landed as a conflict copy instead; the
///   original draft is settled the same way `UploadSucceeded` settles one
///   (removed, or kept and re-armed — a fresh `UploadQueued` — if written
///   again mid-flight; see `WriteBackQueue::settle_uploaded_draft`).
#[derive(Debug, Clone, PartialEq)]
pub enum VfsEvent {
    UploadQueued { remote_path: String },
    UploadSucceeded { remote_path: String, new_etag: String },
    UploadFailed { remote_path: String, error: String, will_retry: bool },
    /// A queued upload's debounce timer was stopped before it fired:
    /// `Vfs::open` cancelling it on a reopen-for-write within the window,
    /// or `Vfs::unlink` dropping the queued draft outright. See the enum's
    /// own doc for the full terminal-state contract.
    UploadCancelled { remote_path: String },
    /// A queued upload's still-armed debounce timer was migrated to a new
    /// path by `Vfs::rename` (via `WriteBackQueue::follow_rename`)
    /// before it fired. The lifecycle continues under `to`: expect a fresh
    /// `UploadQueued { remote_path: to }` immediately after this event.
    UploadRenamed { from: String, to: String },
    ConflictSaved { original: String, conflict_copy: String },
}

/// Distinct error returned by [`Vfs::read`] for a handle that outlived its
/// draft: the handle was opened while a draft existed for its path (so it
/// carries no download URL and a frozen pre-upload size), and that draft has
/// since been uploaded and removed. The handle's frozen view of the file can
/// no longer be served honestly — the block cache was purged of the file's
/// pre-upload blocks on upload success, and the handle has no URL (nor the
/// file's new etag/size) to refetch with. Frontends translate this to
/// `EIO`/`ESTALE`; reopening the file yields a fresh handle with the
/// current key, size, and URL. Detectable via
/// `anyhow::Error::downcast_ref::<StaleHandleError>()`.
#[derive(Debug, Clone)]
pub struct StaleHandleError {
    pub remote_path: String,
}

impl std::fmt::Display for StaleHandleError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "stale file handle for {}: its draft was uploaded and removed while the handle \
             stayed open — reopen the file",
            self.remote_path
        )
    }
}

impl std::error::Error for StaleHandleError {}

/// Returned by [`Vfs::rename`] when a handle is currently open (or a live
/// draft sits) on the entry being renamed — its SOURCE path, before the
/// change, or (phase 4, deliverable C) its DESTINATION path: the
/// atomic-save idiom every real editor uses is "write a tmp file, then
/// rename it OVER the target" — if the target is the file the user still
/// has open, that rename must not silently clobber the handle's view of the
/// world any more than renaming the source out from under an open handle
/// may. Phase 2 shipped the source-side hazard as documented UB instead of
/// a guard — an `OpenFile`'s `key.remote_path` is fixed at `open`/`create`
/// time and `rename` never touches it, so a handle that outlived a rename
/// kept reading/writing under the OLD path while the tree believed the
/// entry lived at the new one. This error replaces that hazard (both
/// sides) with an explicit EBUSY-class refusal: frontends (NFS/FUSE) map it
/// to `EBUSY`, exactly like renaming a file still open under POSIX on a
/// filesystem that enforces the same restriction. Closing every handle on
/// the entry (or letting the frontend serialize instead of deny, if it
/// prefers) and retrying succeeds. Detectable via
/// `anyhow::Error::downcast_ref::<RenameBusyError>()`.
#[derive(Debug, Clone)]
pub struct RenameBusyError {
    pub remote_path: String,
}

impl std::fmt::Display for RenameBusyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "cannot rename {}: a handle is still open on it (or a live draft sits on it) — \
             close it first",
            self.remote_path
        )
    }
}

impl std::error::Error for RenameBusyError {}

/// Returned by [`Vfs::unlink`] when a handle is currently open on the FILE
/// being removed (phase 4, deliverable B). Without this guard, deleting a
/// file out from under an open handle risks silent resurrection: the
/// handle's `download_url`/key stay valid (unlike a rename, `unlink` never
/// touches `OpenFile` at all), so a subsequent `write` on it happily calls
/// `ensure_drafted` -> `materialize`, re-fetching the (deleted, but perhaps
/// not yet gone from the block cache or a soft-delete-lagging server) old
/// content into a BRAND NEW draft and eventually re-uploading it — silently
/// undoing the delete the user just performed elsewhere. A directory is
/// never "open" in this sense at all (see `Vfs::open`'s doc, it bails on
/// one) — see [`DirNotEmptyError`] for the guard that applies to a
/// directory's removal instead.
///
/// A SEPARATE type from [`RenameBusyError`] rather than a rename of that
/// type (least-churn judgment call, phase 4 task 2): `RenameBusyError` is a
/// public type multiple call sites downcast on by name
/// (`frontend_util::classify_error`, both adapters' tests) — renaming it to
/// something generic would touch every one of those for no behavioral gain,
/// whereas adding this sibling only requires one new downcast arm in
/// `classify_error`. Both types classify to the same
/// [`crate::frontend_util::FrontendErrno::Busy`] and thus the same wire/errno
/// on both frontends — the split is about naming which OPERATION was
/// refused, not about a different frontend-visible outcome. Detectable via
/// `anyhow::Error::downcast_ref::<UnlinkBusyError>()`.
#[derive(Debug, Clone)]
pub struct UnlinkBusyError {
    pub remote_path: String,
}

impl std::fmt::Display for UnlinkBusyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "cannot delete {}: a handle is still open on it — close it first", self.remote_path)
    }
}

impl std::error::Error for UnlinkBusyError {}

/// Returned by [`Vfs::unlink`] when asked to remove a DIRECTORY that is not
/// empty (phase 4, deliverable D). This facade never does a recursive
/// delete — POSIX `rmdir` itself refuses a non-empty directory
/// (`ENOTDIR`/`ENOTEMPTY`), and silently cascading a delete through an
/// entire subtree (potentially discarding unsaved drafts several levels
/// down) is a far more destructive default than this crate should pick on
/// a caller's behalf. "Empty" is judged the same way `Vfs::readdir` builds
/// a listing: the real server listing PLUS the local overlay of any
/// not-yet-confirmed `create()`d child — so a brand-new, never-uploaded
/// file sitting in the directory counts as an occupant exactly like a real
/// one, even though the server itself doesn't know it exists yet. Detectable
/// via `anyhow::Error::downcast_ref::<DirNotEmptyError>()`.
#[derive(Debug, Clone)]
pub struct DirNotEmptyError {
    pub remote_path: String,
}

impl std::fmt::Display for DirNotEmptyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "cannot remove {}: the directory is not empty", self.remote_path)
    }
}

impl std::error::Error for DirNotEmptyError {}

/// Returned by [`Vfs::rename`] when a drafted (never-uploaded, empty
/// `base_etag`) FILE source is renamed onto a destination name that
/// currently resolves to an existing DIRECTORY (phase 4 task 3, R1 —
/// routed from the task 2 re-review). Deleting a directory to "make room"
/// for a file is far more destructive than this call should ever do on a
/// caller's behalf (same reasoning `rename`'s own doc gives for never
/// bridging a directory destination at all), so this refuses loudly instead
/// of the alternative this fix replaces: silently letting `rename()` return
/// `Ok(())` with the draft migrated in name only, its base etag still
/// empty, so its eventual upload ran `overwrite=false` against the
/// directory's own uri and retried an identical, doomed `ObjectExisted`
/// (40004) forever — a different door onto the exact class of bug R2's
/// bridge closes for the ordinary rename-onto-existing-FILE case. A REMOTE
/// (already-uploaded) source hitting the same collision is NOT covered by
/// this type: it still falls through to the server's own native refusal on
/// the `rename_file`/`move_files` call (surfaces as a generic `Io`/`EIO`
/// via `classify_error`'s fallback) — see `rename`'s own doc for why only
/// the drafted-source path needed a facade-level guard at all: a remote
/// source's collision is always caught by a real API call, a drafted
/// source's never is, since nothing ever reaches the server until the
/// eventual, decoupled upload. Detectable via
/// `anyhow::Error::downcast_ref::<RenameOntoDirectoryError>()`.
#[derive(Debug, Clone)]
pub struct RenameOntoDirectoryError {
    pub remote_path: String,
}

impl std::fmt::Display for RenameOntoDirectoryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "cannot rename onto {}: it is a directory", self.remote_path)
    }
}

impl std::error::Error for RenameOntoDirectoryError {}

/// Returned for a name `crate::junk` reserves ([`JunkKind::Reserved`](crate::junk::JunkKind),
/// or a local-only junk name used where a real entry would have to be made:
/// `mkdir`, or renaming a real file onto it) — frontends answer EACCES, the
/// same refusal hf-mount gives for these names. Never reaches the server.
/// Detectable via `anyhow::Error::downcast_ref::<JunkNameError>()`.
#[derive(Debug, Clone)]
pub struct JunkNameError {
    pub name: String,
}

impl std::fmt::Display for JunkNameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?} is reserved for local macOS metadata and is never synced", self.name)
    }
}

impl std::error::Error for JunkNameError {}

/// Returned by [`Vfs::create`], [`Vfs::mkdir`] and [`Vfs::rename`] for a new
/// name the server never accepts: frontends answer EINVAL at once, instead
/// of keeping a file whose upload fails forever. Detectable via
/// `anyhow::Error::downcast_ref::<InvalidNameError>()`.
#[derive(Debug, Clone)]
pub struct InvalidNameError {
    pub name: String,
}

impl std::fmt::Display for InvalidNameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?} is not a name the server accepts: \\ / : * ? \" < > | are not allowed", self.name)
    }
}

impl std::error::Error for InvalidNameError {}

/// Refuses what Cloudreve refuses whatever its settings (`validateFileName`,
/// `pkg/filemanager/fs/dbfs/validator.go`). What a storage policy forbids on
/// top of it (extensions, a name pattern) is for the server to say. A `/`
/// typed in Finder arrives here as `:`.
fn check_new_name(name: &str) -> Result<()> {
    if name.is_empty() || name == "." || name == ".." || name.contains(['\\', '/', ':', '*', '?', '"', '<', '>', '|']) {
        return Err(anyhow::Error::new(InvalidNameError { name: name.to_string() }));
    }
    Ok(())
}

/// Returned by [`Vfs::rename`] for a local-only junk file (see
/// `crate::junk`) renamed onto a real name. The overlay and the synced
/// tree behave like two filesystems, so frontends answer EXDEV, exactly
/// what `rename(2)` says across volumes: `mv` and Finder then fall back to
/// copy-and-delete, which creates the real file through the ordinary
/// upload path. Detectable via
/// `anyhow::Error::downcast_ref::<CrossOverlayRenameError>()`.
#[derive(Debug, Clone)]
pub struct CrossOverlayRenameError {
    pub remote_path: String,
}

impl std::fmt::Display for CrossOverlayRenameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "cannot rename local-only {} onto a synced name", self.remote_path)
    }
}

impl std::error::Error for CrossOverlayRenameError {}

/// A local-only junk file (see `crate::junk`) asked to grow past
/// [`JUNK_FILE_MAX`]: frontends answer EFBIG. The overlay is memory, and
/// an unchecked `truncate -s 50G ._x` aborted the process on the
/// allocation. Detectable via `downcast_ref::<JunkTooBigError>()`.
#[derive(Debug, Clone)]
pub struct JunkTooBigError {
    pub remote_path: String,
    pub size: u64,
}

impl std::fmt::Display for JunkTooBigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "local-only {} cannot grow to {} bytes", self.remote_path, self.size)
    }
}

impl std::error::Error for JunkTooBigError {}

/// One local-only junk file (see `crate::junk`): its whole content, kept in
/// memory. AppleDouble sidecars and `.DS_Store` are a few KiB.
struct JunkFile {
    data: Vec<u8>,
    mtime_secs: i64,
}

/// The local-only junk files, keyed by would-be remote path, with their
/// total size kept alongside so the caps ([`JUNK_FILE_MAX`],
/// [`JUNK_TOTAL_MAX`]) cost nothing to check. Every size change goes
/// through [`JunkOverlay::resize`]; there is deliberately no `get_mut`.
#[derive(Default)]
struct JunkOverlay {
    files: HashMap<String, JunkFile>,
    bytes: u64,
    /// Last-write order, for eviction: oldest first.
    touched: HashMap<String, u64>,
    next_touch: u64,
}

impl JunkOverlay {
    fn get(&self, path: &str) -> Option<&JunkFile> {
        self.files.get(path)
    }

    fn contains_key(&self, path: &str) -> bool {
        self.files.contains_key(path)
    }

    fn touch(&mut self, path: &str) {
        self.next_touch += 1;
        self.touched.insert(path.to_string(), self.next_touch);
    }

    fn insert(&mut self, path: String, file: JunkFile) {
        self.bytes += file.data.len() as u64;
        self.touch(&path);
        if let Some(old) = self.files.insert(path, file) {
            self.bytes -= old.data.len() as u64;
        }
    }

    fn remove(&mut self, path: &str) -> Option<JunkFile> {
        self.touched.remove(path);
        let file = self.files.remove(path)?;
        self.bytes -= file.data.len() as u64;
        Some(file)
    }

    fn paths_under(&self, prefix: &str) -> Vec<String> {
        self.files.keys().filter(|p| p.starts_with(prefix)).cloned().collect()
    }

    fn rename(&mut self, from: &str, to: String) {
        if let Some(file) = self.remove(from) {
            self.insert(to, file);
        }
    }

    /// The drive folder's icon and the root's own sidecar (its Finder
    /// info, `crate::appledouble`): never forgotten to make room.
    fn is_pinned(path: &str) -> bool {
        let leaf = uri_name(path);
        leaf == ".VolumeIcon.icns" || leaf == "Icon\r" || leaf == crate::appledouble::ROOT_SIDECAR_NAME
    }

    /// Resizes `path` to `new_len` (zero-filled), then hands its bytes to
    /// `edit`. Refuses past [`JUNK_FILE_MAX`] ([`JunkTooBigError`]); past
    /// [`JUNK_TOTAL_MAX`], forgets the least recently written files that
    /// are neither pinned nor in `open`, and answers ENOSPC if that still
    /// is not enough.
    fn resize(
        &mut self,
        path: &str,
        new_len: u64,
        open: &HashSet<String>,
        edit: impl FnOnce(&mut Vec<u8>),
    ) -> Result<()> {
        let old_len = self
            .files
            .get(path)
            .map(|f| f.data.len() as u64)
            .with_context(|| format!("{path} no longer exists"))?;
        if new_len > JUNK_FILE_MAX {
            return Err(anyhow::Error::new(JunkTooBigError { remote_path: path.to_string(), size: new_len }));
        }
        if new_len > old_len && self.bytes - old_len + new_len > JUNK_TOTAL_MAX {
            let mut victims: Vec<(u64, String)> = self
                .files
                .keys()
                .filter(|p| p.as_str() != path && !open.contains(*p) && !Self::is_pinned(p))
                .map(|p| (self.touched.get(p).copied().unwrap_or(0), p.clone()))
                .collect();
            victims.sort_unstable();
            for (_, victim) in victims {
                if self.bytes - old_len + new_len <= JUNK_TOTAL_MAX {
                    break;
                }
                tracing::debug!(path = %victim, "vfs: forgetting a local-only file to make room in the junk overlay");
                self.remove(&victim);
            }
            if self.bytes - old_len + new_len > JUNK_TOTAL_MAX {
                return Err(anyhow::Error::new(std::io::Error::from_raw_os_error(libc::ENOSPC)))
                    .with_context(|| format!("no room left in the local-only overlay for {path}"));
            }
        }
        let file = self.files.get_mut(path).expect("checked above");
        file.data.resize(new_len as usize, 0);
        edit(&mut file.data);
        file.mtime_secs = unix_now();
        self.bytes = self.bytes - old_len + new_len;
        self.touch(path);
        Ok(())
    }
}

/// Test-only rendezvous for pausing `create()` mid-body — see
/// `Vfs::pause_create_before_registration_for_tests`. Exists because the
/// window this is meant to test (`create` making a name visible before it
/// finishes registering its own handle) has no `.await` inside it in
/// production, so it is sub-microsecond and cannot be reliably raced by a
/// plain concurrent-tasks test; this widens it to something deterministic.
pub struct CreatePauseHook {
    /// Notified once by `create` the instant it reaches the pause point —
    /// lets a test know it is now safe to run whatever it wants to race
    /// against the still-parked `create` call.
    pub parked: tokio::sync::Notify,
    /// Notified once by the test to let the parked `create` call continue.
    pub resume: tokio::sync::Notify,
}

impl CreatePauseHook {
    pub fn new() -> Self {
        Self { parked: tokio::sync::Notify::new(), resume: tokio::sync::Notify::new() }
    }
}

impl Default for CreatePauseHook {
    fn default() -> Self {
        Self::new()
    }
}

/// Test-only rendezvous for pausing `open()` mid-body — see
/// `Vfs::pause_open_before_registration_for_tests`. A separate type from
/// [`CreatePauseHook`] rather than a shared one (same least-churn reasoning
/// as [`UnlinkBusyError`] vs [`RenameBusyError`]): each hook name maps 1:1
/// to the single method it pauses, and the two are never armed at once by
/// any real test, so there is nothing to gain from unifying them beyond a
/// cosmetic rename that would touch `namespace_ops.rs`'s existing import for
/// no behavioral change. Same reasoning as `CreatePauseHook` for why this
/// exists at all: the window `open()` needs to pause in (attrs resolved,
/// locks held, but the handle not yet registered in `open_files`) has no
/// `.await` of its own in production, so it's sub-microsecond and cannot be
/// reliably raced by a plain concurrent-tasks test.
pub struct OpenPauseHook {
    /// Notified once by `open` the instant it reaches the pause point.
    pub parked: tokio::sync::Notify,
    /// Notified once by the test to let the parked `open` call continue.
    pub resume: tokio::sync::Notify,
}

impl OpenPauseHook {
    pub fn new() -> Self {
        Self { parked: tokio::sync::Notify::new(), resume: tokio::sync::Notify::new() }
    }
}

impl Default for OpenPauseHook {
    fn default() -> Self {
        Self::new()
    }
}

pub struct Vfs {
    /// D10 (phase 4): the hierarchical namespace guard closing the
    /// descendant check-then-act residual the phase-3 final review disclosed
    /// (`is_subtree_open`'s doc, and `rename`'s: "closing it fully needs
    /// hierarchical locking; tracked as a phase-4 obligation"). Without this,
    /// a directory `rename`'s subtree busy-check
    /// (`is_subtree_open`/`has_draft_strictly_under`, both keyed on
    /// `old_path`'s exact string) and a BRAND-NEW descendant `open`/`create`
    /// racing it (keyed on the DESCENDANT's own, different, path) use
    /// unrelated lock keys and can interleave: the rename's check can run in
    /// the instant between the descendant call resolving its attrs and it
    /// registering its handle, see nothing, and let the rename through —
    /// exactly the resurrection bug this whole guard family exists to close,
    /// just one level up.
    ///
    /// THE NEW OUTERMOST LOCK LEVEL IN THIS CRATE — CRITICAL ORDERING RULE:
    /// acquired BEFORE any `open_lock_for`/`open_locks` use, in EVERY method
    /// that touches it, with NO exceptions. `open`/`create` take `read()`
    /// across their full lookup-to-registration window (the same window
    /// `open_locks` already serializes per-EXACT-path — this adds the
    /// per-SUBTREE serialization `open_locks` structurally cannot); `rename`
    /// takes `write()` across check+server-call+migration, but ONLY when the
    /// entry being renamed is a DIRECTORY (a file has no descendants, so its
    /// existing exact-path `open_locks` guard is already fully race-free —
    /// see `rename`'s own doc for why it deliberately takes no namespace
    /// lock at all in the file case); `unlink` of a DIRECTORY takes `write()`
    /// the same way, across its emptiness check and the actual delete call
    /// (a FILE `unlink` likewise takes none, same file-has-no-descendants
    /// reasoning). Never acquired by `readdir`/`lookup`/`getattr`/`write`/
    /// `truncate`/`close`/`mkdir` — none of them can create the
    /// registration-window race this exists to close, and `unlink`'s
    /// directory branch calls `Vfs::readdir` internally WHILE HOLDING
    /// `write()`, which would deadlock instantly against a `read()`
    /// acquisition inside `readdir` (a `tokio::sync::RwLock` is not
    /// reentrant) — this is exactly why `readdir` must never take it.
    ///
    /// Read-mostly by construction: only a DIRECTORY rename/unlink ever
    /// takes `write()`, an uncommon operation next to the steady stream of
    /// `open`/`create` calls a mounted drive produces, so contention in
    /// practice is rare and brief (one subtree op at a time, never blocking
    /// other subtree ops from PROCEEDING once the current writer commits).
    /// Coarse-grained on purpose (a single lock for the whole `Vfs`, not
    /// keyed per-directory): D10 accepts this in exchange for having no new
    /// lock-ordering pairs to reason about — see each acquiring method's own
    /// doc for its exact position in the sequence, and the phase-4 task
    /// report for the full per-method acquisition table.
    namespace_lock: tokio::sync::RwLock<()>,

    /// `Arc`-wrapped (not owned outright) because the write-back queue's
    /// background tasks (Task 8) need a `'static` handle that outlives any
    /// particular `&Vfs` call — `tokio::spawn` requires it.
    tree: Arc<VfsTree>,
    cache: Arc<Mutex<BlockCache>>,
    /// Whole-file local drafts absorbing every write (D1/D2/D3). A plain
    /// `Mutex`, not the cache's own lock: `DraftStore`'s methods are all
    /// synchronous `&mut self`, so this is held only for the duration of one
    /// disk op at a time, same discipline as `cache` — never across a
    /// network await. `Arc`-wrapped for the same reason as `tree` above:
    /// the write-back queue's background tasks need to lock it too, well
    /// after the `&Vfs` call (`close`) that armed them has returned.
    drafts: Arc<Mutex<DraftStore>>,
    /// Debounces a closed dirty draft, then drains it through the real
    /// uploader (Task 8) — conflict check, retry, and the events below are
    /// all its responsibility. See `writeback::WriteBackQueue`.
    write_queue: WriteBackQueue,
    client: Arc<cloudreve_api::Client>,
    http: reqwest::Client,
    /// Root every temp file created while materializing a draft (D2) is
    /// placed under, so the eventual move into the drafts store (see
    /// `DraftStore::begin`) is a same-volume rename, never a cross-device
    /// copy.
    cache_dir: PathBuf,
    open_files: RwLock<HashMap<u64, Arc<OpenFile>>>,
    next_handle: AtomicU64,
    /// Uniqueness source for materialization temp file names — a separate
    /// counter from `next_handle` on purpose: the two count unrelated
    /// things and mixing them would make either one's value misleading.
    next_tmp: AtomicU64,
    /// Remote paths with a readahead task currently in flight. Consulted
    /// (and updated) only while holding this `std::sync::Mutex` for the
    /// instant it takes to check-and-insert/remove — never across an
    /// await — so a `tokio::sync::Mutex` would be needless overhead here.
    readahead_inflight: Arc<std::sync::Mutex<HashSet<String>>>,
    /// Per-path async locks serializing "does a draft exist yet, and if
    /// not, begin one" for concurrent writers/truncators on the same file
    /// (phase 3's NFS frontend can dispatch concurrent WRITEs against the
    /// same handle). Without this, two callers can both observe "no draft
    /// yet", both materialize, and the second `DraftStore::begin` — which
    /// unconditionally overwrites — silently discards whatever the first
    /// caller already wrote and had acknowledged. Guarded by a
    /// `std::sync::Mutex` (never held across an await, only for the
    /// instant it takes to get-or-insert one entry). Entries nobody holds are
    /// dropped once the map passes `LOCK_MAP_PRUNE_AT` (`prune_unheld`): it
    /// used to keep one per file ever drafted, without bound.
    ///
    /// LOCK ORDERING RULE (with `open_locks` below): `namespace_lock` before
    /// `open_lock` before `draft_begin_lock`, ALWAYS — see `namespace_lock`'s
    /// own field doc for why it is the new outermost level (phase 4, D10).
    /// `create` is the only call site that ever
    /// holds both for the same path at once (see its body), and it
    /// acquires `open_lock` first, `draft_begin_lock` nested inside it.
    /// `open`/`rename` only ever touch `open_locks`; `write`/`truncate`
    /// (via `ensure_drafted`) only ever touch `draft_begin_locks` — neither
    /// pair nests the two locks in the opposite order, so this rule has
    /// nothing to conflict with today. Keep it that way: introducing a
    /// second call site that acquires `draft_begin_lock` first and
    /// `open_lock` second would deadlock against `create`.
    draft_begin_locks: std::sync::Mutex<HashMap<String, Arc<Mutex<()>>>>,
    /// Per-path async locks making `open`'s handle registration,
    /// `rename`'s open-handle guard, and `create`'s own handle registration
    /// race-free with respect to each other (cycle A of the phase-2 debt
    /// burn-down, plus its coordinator-review follow-up for `create`).
    /// `open` takes the lock for its target path before doing anything else
    /// and holds it through registering the new handle in `open_files`;
    /// `rename` takes the SAME lock for its source path before checking
    /// `open_files` and holds it through the whole rename; `create` takes
    /// it for its prospective path before even checking EEXIST and holds it
    /// through registering ITS new handle. That makes all three operations
    /// strictly ordered for a given path: an `open`/`create` already in
    /// flight always finishes (and is correctly seen as busy) before a
    /// racing `rename`'s check runs, and an `open`/`create` arriving after
    /// `rename` has taken the lock blocks until the rename fully commits —
    /// there is no window in which a handle can slip into existence unseen
    /// between the check and the actual rename, whether that handle belongs
    /// to a pre-existing file (`open`) or a brand-new one still being
    /// created (`create`). See `draft_begin_locks`'s doc above for the
    /// ordering rule the two lock maps must keep with respect to each
    /// other. Same pruning/std-Mutex-only-for-the-instant-of-lookup
    /// discipline as `draft_begin_locks`.
    ///
    /// EXTENDED SCOPE (phase 4, deliverable C): `rename` now also takes the
    /// lock keyed to its DESTINATION path (in addition to its source path,
    /// unchanged from before), sorted lexicographically with the source
    /// lock so the two are always acquired in the SAME global order
    /// regardless of which one is the source and which the destination —
    /// otherwise two concurrent renames that swap two paths (A onto B, and B
    /// onto A, at once) could each hold one lock while waiting on the other.
    /// `unlink` (phase 4, deliverable B) also takes this lock for its own
    /// target path, unconditionally (file or directory) — see its own doc
    /// for why a directory branch still takes it (to serialize against a
    /// `rename` of that same directory) despite never checking
    /// `is_subtree_open` itself. See `namespace_lock`'s doc above for the
    /// new, stricter rule this map must now also respect:
    /// `namespace_lock` before any use of this map, everywhere, no
    /// exceptions.
    open_locks: std::sync::Mutex<HashMap<String, Arc<Mutex<()>>>>,
    /// Test-only pause point for `create` — see `CreatePauseHook`'s doc and
    /// `pause_create_before_registration_for_tests`. `None` (the default)
    /// means `create` never pauses, which is every non-test call.
    create_pause_hook: std::sync::Mutex<Option<Arc<CreatePauseHook>>>,
    /// Test-only pause point for `open` — see `OpenPauseHook`'s doc and
    /// `pause_open_before_registration_for_tests`. `None` (the default)
    /// means `open` never pauses, which is every non-test call.
    open_pause_hook: std::sync::Mutex<Option<Arc<OpenPauseHook>>>,
    /// Sender half of the `VfsEvent` channel returned by `new`. A clone of
    /// this lives inside `write_queue`, which emits most events; this
    /// facade-level copy is what `open`/`unlink` use for the two terminal
    /// events they emit directly (`UploadCancelled` on a reopen/unlink
    /// racing a still-armed debounce timer — see `VfsEvent`'s doc).
    events: mpsc::UnboundedSender<VfsEvent>,
    /// Local-only junk files (see `crate::junk`), keyed by their would-be
    /// remote path. Never uploaded, never listed, forgotten on restart.
    /// A `std::sync::Mutex`: only ever held for the instant of one map
    /// operation, never across an await.
    junk: std::sync::Mutex<JunkOverlay>,
    /// Test-only: see `refuse_local_only_junk_for_tests`.
    refuse_local_only_junk: std::sync::atomic::AtomicBool,
    /// Versions being read through [`Vfs::read_version`], each holding a
    /// retain on its cache entry. Dropped once idle, at the next such read.
    /// Never held across an await.
    pins: std::sync::Mutex<HashMap<NodeId, Pin>>,
    /// Refreshes folders open in a file manager after a remote change
    /// (`crate::nudge`). Present only while the OS mount is attached.
    nudger: std::sync::Mutex<Option<Nudger>>,
}

impl Vfs {
    pub fn new(
        client: Arc<cloudreve_api::Client>,
        remote_base: String,
        cache_dir: &Path,
        cache_max_bytes: u64,
    ) -> Result<(Self, mpsc::UnboundedReceiver<VfsEvent>)> {
        let remote_base = canonical_uri(&remote_base);
        let remote_base_label = remote_base.clone();
        let tree = Arc::new(VfsTree::new(client.clone(), remote_base));
        // D1 TRAP: `BlockCache::open` deletes any directory under its root
        // that lacks a `meta.json` — pointing it at a root that also holds
        // `drafts/` would destroy every draft at startup the first time a
        // draft directory (which has no `meta.json`, only `draft.json`) is
        // scanned. Segregate the two roots before either is ever opened.
        let cache = Arc::new(Mutex::new(
            BlockCache::open(&cache_dir.join("blocks"), cache_max_bytes)
                .context("failed to open block cache")?,
        ));
        // Cycle C (phase-2 debt burn-down): sweep any leftover contents of
        // `materialize`'s temp directory. A temp file there is referenced
        // ONLY within the single `materialize` call that created it — it's
        // either moved into the drafts store before that call returns
        // (`DraftStore::begin`'s `Materialized` case) or never referenced
        // again at all. A file still sitting here at startup can therefore
        // only be an orphan from an earlier, unclean shutdown (the process
        // died mid-download, before the move), and — unlike a draft — it
        // has no metadata identifying which write it belonged to, so
        // there's nothing to resume; it's pure leftover. Swept unconditionally,
        // before anything else opens a fallible root, so a leftover from a
        // previous crash can never accumulate across restarts. Sweeps
        // CONTENTS only, not the directory itself: `materialize` always
        // `create_dir_all`s it again anyway, but a missing directory would
        // make `tmp_dir.exists()` a surprising false right after `Vfs::new`
        // for any caller inspecting the cache layout. Best-effort: a failure
        // to remove one stray entry only leaves that entry behind — it must
        // never fail the whole constructor over a leftover file this crate
        // was already free to ignore.
        if let Ok(entries) = std::fs::read_dir(cache_dir.join("tmp")) {
            for entry in entries.flatten() {
                let path = entry.path();
                let result = if entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                    std::fs::remove_dir_all(&path)
                } else {
                    std::fs::remove_file(&path)
                };
                if let Err(err) = result {
                    tracing::warn!(
                        path = %path.display(),
                        err = %format!("{err:#}"),
                        "vfs: failed to sweep a leftover materialization temp"
                    );
                }
            }
        }

        let drafts_store =
            DraftStore::open(&cache_dir.join("drafts")).context("failed to open draft store")?;
        // Task 9: every draft still `Pending` here survived an unclean
        // shutdown — either a debounce timer that never got the chance to
        // fire, or an upload that was in flight when the process died
        // (already demoted back to `Pending` by `open` above, Task 6).
        // Read the list off the plain store now, before it is wrapped in
        // its `Arc<Mutex>` below: nothing else has a handle to it yet, so
        // this needs no lock/await, unlike `WriteBackQueue::retry_pending`'s
        // own (otherwise identical) read of the same list.
        let resume_paths = drafts_store.pending();
        let drafts = Arc::new(Mutex::new(drafts_store));
        let http = download_client(DOWNLOAD_STALL_TIMEOUT)?;
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        let write_queue = WriteBackQueue::new(
            client.clone(),
            tree.clone(),
            drafts.clone(),
            cache.clone(),
            http.clone(),
            events_tx.clone(),
        );
        // Re-enqueue them for an immediate upload attempt now, before this
        // constructor returns — synchronously bumping the queue's `busy`
        // counter here (not from a spawned task) closes the race a test
        // calling `wait_for_writeback_idle` right after `Vfs::new` would
        // otherwise hit: it must never see a falsely idle queue with the
        // re-enqueue still pending.
        // Until the app names the drive (`set_drive_label`), its logs carry
        // its remote root.
        write_queue.set_drive_label(&remote_base_label);
        write_queue.enqueue_immediate(resume_paths);
        Ok((
            Self {
                namespace_lock: tokio::sync::RwLock::new(()),
                tree,
                cache,
                drafts,
                write_queue,
                client,
                http,
                cache_dir: cache_dir.to_path_buf(),
                open_files: RwLock::new(HashMap::new()),
                next_handle: AtomicU64::new(1),
                next_tmp: AtomicU64::new(1),
                readahead_inflight: Arc::new(std::sync::Mutex::new(HashSet::new())),
                draft_begin_locks: std::sync::Mutex::new(HashMap::new()),
                open_locks: std::sync::Mutex::new(HashMap::new()),
                create_pause_hook: std::sync::Mutex::new(None),
                open_pause_hook: std::sync::Mutex::new(None),
                events: events_tx,
                junk: std::sync::Mutex::new(JunkOverlay::default()),
                refuse_local_only_junk: std::sync::atomic::AtomicBool::new(false),
                pins: std::sync::Mutex::new(HashMap::new()),
                nudger: std::sync::Mutex::new(None),
            },
            events_rx,
        ))
    }

    pub fn tree(&self) -> &VfsTree {
        &self.tree
    }

    /// Names this drive (its id, say) in every log line this crate writes
    /// for it — mount/unmount, upload failures, server death. Without it
    /// the logs carry the drive's remote root. Safe to call any time.
    pub fn set_drive_label(&self, label: &str) {
        self.write_queue.set_drive_label(label);
    }

    /// See [`Vfs::set_drive_label`].
    pub fn drive_label(&self) -> String {
        self.write_queue.drive_label().to_string()
    }

    /// The one entry point for "this remote path changed on the server"
    /// (an SSE event): forgets the tree's cached
    /// view of it so the next access refetches, and asks for the folder
    /// listing it to be refreshed in any file-manager window showing it
    /// (`crate::nudge`) — if that folder was ever listed, i.e. could be
    /// on screen at all.
    pub async fn remote_changed(&self, remote_path: &str) {
        self.tree.invalidate_remote_path(remote_path).await;
        if self.nudger.lock().unwrap().is_none() {
            return;
        }
        if let Some(rel) = self.tree.listed_folder_of(remote_path).await {
            if let Some(nudger) = self.nudger.lock().unwrap().as_ref() {
                nudger.request(rel);
            }
        }
    }

    /// Server events were missed (a fresh subscription after a cut):
    /// [`Vfs::remote_changed`] for every folder listed so far.
    pub async fn anything_may_have_changed(&self) {
        let listed = self.tree.invalidate_all().await;
        if let Some(nudger) = self.nudger.lock().unwrap().as_ref() {
            for rel in listed {
                nudger.request(rel);
            }
        }
    }

    /// Starts refreshing folders through `perform` (`crate::mount` passes
    /// one that touches the mountpoint), replacing any earlier nudger.
    pub(crate) fn start_nudging(&self, perform: Perform) {
        let old = self.nudger.lock().unwrap().replace(Nudger::start(perform, NUDGE_DEBOUNCE));
        if let Some(old) = old {
            old.stop_now();
        }
    }

    /// Stops refreshing folders; returns once no refresh is running.
    /// `crate::mount` calls it before detaching the OS mount.
    pub async fn stop_nudging(&self) {
        let nudger = self.nudger.lock().unwrap().take();
        if let Some(nudger) = nudger {
            nudger.stop().await;
        }
    }

    /// [`Vfs::stop_nudging`] for a `Drop` path that cannot await.
    pub(crate) fn stop_nudging_now(&self) {
        if let Some(nudger) = self.nudger.lock().unwrap().take() {
            nudger.stop_now();
        }
    }

    /// Test-only: refreshes are recorded (folder path relative to the
    /// drive root, `""` for the root) instead of touching any mount.
    #[doc(hidden)]
    pub fn record_nudges_for_tests(&self) -> Arc<std::sync::Mutex<Vec<String>>> {
        let log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let l = log.clone();
        self.start_nudging(Arc::new(move |rel: &str| {
            l.lock().unwrap().push(rel.to_string());
            Ok(())
        }));
        log
    }

    /// `crate::junk::classify`, unless `refuse_local_only_junk_for_tests`
    /// turned local-only names into reserved ones.
    fn junk_kind(&self, name: &str) -> Option<JunkKind> {
        match junk::classify(name) {
            Some(JunkKind::LocalOnly) if self.refuse_local_only_junk.load(Ordering::Relaxed) => {
                Some(JunkKind::Reserved)
            }
            kind => kind,
        }
    }

    /// Test-only: refuses local-only junk names (EACCES) instead of
    /// keeping them in the overlay — the policy hf-mount ships. Exists so
    /// `tests/mounted_macos.rs` can rerun the comparison that decided
    /// against it (see `crate::junk`).
    #[doc(hidden)]
    pub fn refuse_local_only_junk_for_tests(&self) {
        self.refuse_local_only_junk.store(true, Ordering::Relaxed);
    }

    /// Opens a node for reading, without asking the server for anything but
    /// the attributes of a file known to have changed: retains its cache
    /// entry so it can never be evicted while the handle is live — even if
    /// this is the file's very first open and nothing has been downloaded
    /// for it yet (see `BlockCache::retain`). `node` must already be known
    /// to the tree (from an earlier `readdir`/`lookup`) and must not be a
    /// directory.
    pub async fn open(&self, node: NodeId) -> Result<FileHandle> {
        // D10 (phase 4, outermost lock — see `namespace_lock`'s field doc):
        // held `read()` across this ENTIRE call, including registration at
        // the very end. Taken FIRST, before even resolving `attr` below —
        // this is what makes a racing DIRECTORY `rename`/`unlink` (which
        // takes `write()`) unable to even START its subtree busy-check while
        // this open is still in flight, closing the phase-3-disclosed
        // "check-then-act across different lock keys" residual: without
        // this, the rename's check and this open's registration used
        // unrelated per-path lock keys and could interleave.
        let _ns_guard = self.namespace_lock.read().await;

        // Held through the whole rest of this call, including registering
        // the new handle at the very end: this is the other half of
        // `rename`'s EBUSY guard (see `open_locks`'s field doc) — an open
        // already in progress for this path always finishes (and becomes
        // visible in `open_files`) before a racing `rename`'s busy-check can
        // run.
        //
        // The reverse ordering: the path is resolved before the lock can be
        // taken, so an open racing a `rename` that commits first waits on
        // the entry's PRE-rename path lock. A rename keeps the node's
        // identity (`VfsTree::rename_entry`), so the node is re-resolved once
        // the lock is held and, if it moved meanwhile, the open retries on
        // its new path — it never registers a handle under the old one. This
        // is what lets an NFS WRITE that races the RENAME of the same file
        // (the kernel writes by fileid) land in the migrated draft instead of
        // failing. `create` resolves its parent the same way, unretried: a
        // parent renamed in that window fails the create loudly instead.
        let (attr, _open_guard) = loop {
            let attr = self
                .tree
                .getattr(node)
                .await?
                .context("open: unknown node (readdir/lookup it first)")?;
            if attr.is_dir {
                bail!("cannot open a directory as a file");
            }
            let guard = self.open_lock_for(&attr.remote_path).lock_owned().await;
            let now = self.tree.getattr(node).await?.context("open: the node went away")?;
            if now.remote_path == attr.remote_path {
                break (now, guard);
            }
        };

        let key = FileKey { remote_path: attr.remote_path.clone(), etag: attr.etag.clone() };

        // Local-only junk (see `crate::junk`): no cache, no draft, no URL —
        // `read`/`write`/`truncate` serve it from the overlay by path.
        if junk::is_local_only_path(&key.remote_path) {
            let size = match self.junk.lock().unwrap().get(&key.remote_path) {
                Some(file) => file.data.len() as u64,
                None => bail!("open: {} no longer exists", key.remote_path),
            };
            let open_file = Arc::new(OpenFile { key, size, download_url: RwLock::new(None), opened_on_draft: true });
            let handle_id = self.next_handle.fetch_add(1, Ordering::SeqCst);
            self.open_files.write().await.insert(handle_id, open_file);
            return Ok(FileHandle(handle_id));
        }

        // From before the draft is looked for: see `open_handles`.
        let counted = self.write_queue.handle_opened(&attr.remote_path);
        self.cache.lock().await.retain(&key);

        // A path with an active draft is always read straight from that
        // draft (see `read`).
        let has_draft = self.drafts.lock().await.state(&attr.remote_path).is_some();

        // Task 8: a reopen within the write-back debounce window cancels
        // it and puts the draft back into `Editing` — the whole point of
        // debouncing at all is to coalesce exactly this "save, then
        // immediately keep editing" pattern into one eventual upload.
        // `cancel` only reports success (and only then do we flip the
        // state) if the timer had not already fired: a draft whose upload
        // is already underway, or one that already exhausted its retries
        // and is legitimately parked `Pending` for a manual retry, must be
        // left alone — reopening it to look at its bytes (D3) must not
        // silently un-park it.
        // Nothing fallible but local disk work happens in this call, so a
        // reopen can never strand the draft in `Editing` with no timer and
        // no handle to ever close it again.
        {
            let mut drafts = self.drafts.lock().await;
            if let Some(DraftState::Pending) = drafts.state(&attr.remote_path) {
                if self.write_queue.cancel(&attr.remote_path) {
                    // ORDERING CONTRACT (reviewer-caught, fix round 1): send
                    // the terminal event BEFORE the fallible `set_state`
                    // call below, never after. `cancel()` returning `true`
                    // just above already `abort()`ed the debounce timer —
                    // that is the commitment point, and it is irreversible:
                    // nothing will ever fire for this cycle through the
                    // normal timer path again. If the event send instead
                    // sat downstream of `set_state`'s disk write and that
                    // write failed, `open()` would return early via `?` and
                    // this cycle's `UploadCancelled` would be silently
                    // swallowed forever — a permanent hole in the
                    // reconstruction-complete invariant documented on
                    // `VfsEvent`, for no benefit (the in-memory draft state
                    // flips to `Editing` regardless of whether the persist
                    // below succeeds — see `DraftStore::set_state`'s doc).
                    // Mirrors `Vfs::unlink`'s already-correct ordering.
                    // Pinned by
                    // `a_reopen_cancel_still_emits_cancelled_even_if_persisting_editing_fails`
                    // via `fail_next_draft_persist_for_tests`.
                    let _ = self
                        .events
                        .send(VfsEvent::UploadCancelled { remote_path: attr.remote_path.clone() });
                    if let Err(err) = drafts.set_state(&attr.remote_path, DraftState::Editing) {
                        // No handle is registered: give back the retain
                        // taken above, or the entry stays pinned forever,
                        // and queue the draft again, or no close ever would.
                        let _ = drafts.set_state(&attr.remote_path, DraftState::Pending);
                        drop(drafts);
                        self.write_queue.arm(attr.remote_path.clone());
                        self.cache.lock().await.release(&key);
                        return Err(err);
                    }
                    self.write_queue.watch_idle();
                }
            }
        }

        // Test-only pause point — see `OpenPauseHook`'s doc. A no-op
        // (`open_pause_hook` is `None`) on every real call. Still holding
        // `namespace_lock.read()` and `open_lock` across this pause, exactly
        // as a real in-flight `open` would while awaiting the network calls
        // above — the point is to widen this specific window
        // (resolved-but-not-yet-registered) to something a test can
        // deterministically land a racing directory rename in.
        let pause_hook = self.open_pause_hook.lock().unwrap().clone();
        if let Some(hook) = pause_hook {
            hook.parked.notify_one();
            hook.resume.notified().await;
        }

        let open_file =
            Arc::new(OpenFile { key, size: attr.size, download_url: RwLock::new(None), opened_on_draft: has_draft });

        let handle_id = self.next_handle.fetch_add(1, Ordering::SeqCst);
        self.open_files.write().await.insert(handle_id, open_file);
        counted.keep();
        Ok(FileHandle(handle_id))
    }

    /// Reads `[offset, offset+len)`, serving whatever is already cached and
    /// fetching the rest with one ranged GET per contiguous missing run.
    /// Reads that cross or start past EOF return the truncated (possibly
    /// empty) tail — POSIX semantics frontends rely on, not an error.
    pub async fn read(&self, h: FileHandle, offset: u64, len: u32) -> Result<Bytes> {
        let of = self.open_file(h).await?;

        if junk::is_local_only_path(&of.key.remote_path) {
            let junk = self.junk.lock().unwrap();
            let data = junk.get(&of.key.remote_path).map(|f| f.data.as_slice()).unwrap_or_default();
            let start = (offset as usize).min(data.len());
            let end = start.saturating_add(len as usize).min(data.len());
            return Ok(Bytes::copy_from_slice(&data[start..end]));
        }

        // D3: a file with an active draft is read from the draft, never
        // from the block cache — the cache may hold stale (or no) content
        // for exactly the bytes the draft has since overwritten. Checked
        // first, before any cache/network logic below even runs.
        {
            let mut drafts = self.drafts.lock().await;
            if drafts.state(&of.key.remote_path).is_some() {
                return drafts.read(&of.key.remote_path, offset, len);
            }
        }

        // No draft any more: this handle was opened while a draft existed
        // and that draft has since uploaded and been removed. Its frozen key/size describe a version
        // of the file that no longer exists anywhere reachable — the
        // upload's success purged the pre-upload blocks, and the handle has
        // no URL to refetch with. Fail loudly with the distinct error
        // rather than falling through to `read_from_cache`, which would
        // silently serve whatever stale bytes (or emptiness, for a created
        // file whose frozen size is 0) the caches happen to hold. Checked
        // BEFORE `read_from_cache`'s EOF clamp on purpose: that clamp would
        // otherwise answer a created-file handle's reads with clean empty
        // results forever.
        if of.opened_on_draft {
            return Err(anyhow::Error::new(StaleHandleError {
                remote_path: of.key.remote_path.clone(),
            }));
        }

        self.read_from_cache(&of, offset, len).await
    }

    /// A read by a frontend that has no open handles (NFS): the bytes, and
    /// the size of the version they come from. `attr` is what the frontend
    /// just got from `getattr(node)`.
    ///
    /// Reading a file takes many such calls. Each one opening the current
    /// version would splice two versions together when the file is replaced
    /// on the server meanwhile, so the version a reader started with is kept
    /// ([`Pin`]) for the calls that follow it closely, along with its
    /// download URL. This is not a handle: it never makes a rename or a
    /// delete busy.
    ///
    /// A new version SHORTER than the one being read fails the read: the
    /// client already cuts the file at the new size, and would hand the
    /// reader a truncated copy of the old one as if it were complete.
    pub async fn read_version(&self, node: NodeId, attr: &NodeAttr, offset: u64, len: u32) -> Result<(Bytes, u64)> {
        // In this order: an upload is counted before its draft goes away.
        let from_draft = junk::is_local_only_path(&attr.remote_path)
            || self.drafts.lock().await.state(&attr.remote_path).is_some();
        let uploads = self.tree.upload_count(node).await;

        if !from_draft {
            if let Some(of) = self.pinned(node, attr, uploads, offset).await {
                let read = if of.key.etag != attr.etag && attr.size < of.size {
                    Err(anyhow::anyhow!("{} was replaced on the server while it was being read", of.key.remote_path))
                } else {
                    self.read_from_cache(&of, offset, len).await
                };
                match &read {
                    Ok(data) => self.pin_advanced(node, &of, offset + data.len() as u64),
                    Err(_) => self.unpin(node).await,
                }
                return read.map(|data| (data, of.size));
            }
        }

        let h = self.open(node).await?;
        let of = self.open_file(h).await;
        let read = self.read(h, offset, len).await;
        // Best-effort close: a failed read still releases the cache retain
        // this open took. It wrote nothing: nothing to flush for it.
        if let Err(err) = self.close_unflushed(h).await {
            tracing::warn!(drive = %self.drive_label(), err = %format!("{err:#}"), "vfs: closing a handle failed");
        }
        let (of, data) = (of?, read?);
        if from_draft || of.opened_on_draft {
            return Ok((data, attr.size));
        }
        let size = of.size;
        // Without a version there is no telling two of them apart.
        if !of.key.etag.is_empty() {
            self.pin(node, of, uploads, offset + data.len() as u64).await;
        }
        Ok((data, size))
    }

    /// The version `node`'s reader is going through, if a READ at `offset`
    /// goes on with it. Also lets go of every version no longer read.
    async fn pinned(&self, node: NodeId, attr: &NodeAttr, uploads: u64, offset: u64) -> Option<Arc<OpenFile>> {
        let (found, dropped) = {
            let mut pins = self.pins.lock().unwrap();
            let mut dropped = Vec::new();
            pins.retain(|id, pin| {
                let keep = if *id == node && pin.last_read.elapsed() < PIN_IDLE {
                    pin.serves(attr, uploads, offset)
                } else {
                    pin.last_read.elapsed() < PIN_IDLE
                };
                if !keep {
                    dropped.push(pin.file.key.clone());
                }
                keep
            });
            let found = pins.get_mut(&node).map(|pin| {
                pin.last_read = std::time::Instant::now();
                pin.file.clone()
            });
            (found, dropped)
        };
        if !dropped.is_empty() {
            let mut cache = self.cache.lock().await;
            for key in &dropped {
                cache.release(key);
            }
        }
        found
    }

    async fn pin(&self, node: NodeId, file: Arc<OpenFile>, uploads: u64, end: u64) {
        let mut cache = self.cache.lock().await;
        let mut pins = self.pins.lock().unwrap();
        // Parallel first reads each opened the file: the first one's pin (and
        // its download URL) serves them all.
        if let Some(pin) = pins.get_mut(&node) {
            if pin.file.key == file.key && pin.file.size == file.size && pin.uploads == uploads {
                pin.end = end;
                return;
            }
        }
        cache.retain(&file.key);
        let pin = Pin { file, uploads, end, last_read: std::time::Instant::now() };
        if let Some(replaced) = pins.insert(node, pin) {
            cache.release(&replaced.file.key);
        }
    }

    fn pin_advanced(&self, node: NodeId, file: &Arc<OpenFile>, end: u64) {
        if let Some(pin) = self.pins.lock().unwrap().get_mut(&node).filter(|pin| Arc::ptr_eq(&pin.file, file)) {
            pin.end = end;
            pin.last_read = std::time::Instant::now();
        }
    }

    async fn unpin(&self, node: NodeId) {
        let pin = self.pins.lock().unwrap().remove(&node);
        if let Some(pin) = pin {
            self.cache.lock().await.release(&pin.file.key);
        }
    }

    /// The read path phase 1 shipped: serves whatever is already cached and
    /// fetches the rest with one ranged GET per contiguous missing run.
    /// Factored out of `read` so `materialize` (Task 7 — D2) can reuse it
    /// verbatim to pull a whole file's current content into a draft, one
    /// chunk at a time, through the exact same cache-filling logic a normal
    /// read uses.
    async fn read_from_cache(&self, of: &Arc<OpenFile>, offset: u64, len: u32) -> Result<Bytes> {
        // A zero-length read is a legal POSIX call (NFS3/FUSE frontends in
        // phase 3 forward it verbatim), and `offset` alone can legitimately
        // sit anywhere up to EOF for one. Must be handled before the EOF
        // clamp below even touches block math: with `len == 0`,
        // `offset + len - 1` underflows (`u64`), which panics rather than
        // just computing a wrong index.
        if offset >= of.size || len == 0 {
            return Ok(Bytes::new());
        }
        let len = (len as u64).min(of.size - offset);

        let first_block = offset / BLOCK_SIZE;
        let last_block = (offset + len - 1) / BLOCK_SIZE;

        // First pass: pull whatever is already cached. No network wait is
        // ever incurred here — only local disk reads under the cache lock.
        let mut blocks: Vec<Option<Bytes>> = Vec::with_capacity((last_block - first_block + 1) as usize);
        {
            let mut cache = self.cache.lock().await;
            for b in first_block..=last_block {
                blocks.push(read_whole_block(&mut cache, of, b)?);
            }
        }

        // Fetch each contiguous missing run with exactly one ranged GET. The
        // bytes are used as they came, not read back out of the cache: a
        // concurrent purge or eviction could have taken them out again.
        let present: Vec<bool> = blocks.iter().map(Option::is_some).collect();
        for (run_first, run_last) in missing_runs(first_block, &present) {
            let fetched =
                match fetch_and_cache_run(&self.client, &self.http, &self.cache, of, run_first, run_last).await {
                    Ok(fetched) => fetched,
                    Err(err) => {
                        if err.downcast_ref::<ContentMismatchError>().is_some() {
                            self.adopt_server_attrs(of).await;
                        }
                        return Err(err);
                    }
                };
            for (b, block) in (run_first..=run_last).zip(fetched) {
                blocks[(b - first_block) as usize] = Some(block);
            }
        }

        // Assemble exactly the requested slice. Every block is whole (see
        // `read_whole_block`, `fetch_range`): a gap would shift every byte
        // after it, so one missing here is an error, never an empty block.
        let mut out = BytesMut::with_capacity(len as usize);
        for (idx, block) in blocks.into_iter().enumerate() {
            let b = first_block + idx as u64;
            let block = block.with_context(|| format!("block {b} of {} is missing", of.key.remote_path))?;
            let block_start = b * BLOCK_SIZE;
            let want_start = (offset.max(block_start) - block_start) as usize;
            let want_end = ((offset + len).min(block_start + BLOCK_SIZE) - block_start) as usize;
            let slice = block
                .get(want_start..want_end)
                .with_context(|| format!("block {b} of {} is short", of.key.remote_path))?;
            out.extend_from_slice(slice);
        }

        self.spawn_readahead(of.clone(), last_block);
        Ok(out.freeze())
    }

    /// The server does not hold the file the tree describes: takes the
    /// server's word for its size and version, so that the next open does
    /// not fail the same way forever. Best-effort (the next failing read
    /// tries again).
    async fn adopt_server_attrs(&self, of: &OpenFile) {
        if let Err(err) = self.tree.adopt_server_attrs(&of.key.remote_path).await {
            tracing::warn!(remote_path = %of.key.remote_path, err = %format!("{err:#}"), "vfs: failed to refresh a file's attributes");
        }
    }

    /// Closes a handle opened by `open`, releasing its retain on the cache
    /// entry. Only once every handle on this file has closed does the
    /// entry become eligible for eviction again like any other cached
    /// file — a second handle still open (e.g. another app previewing the
    /// same file) keeps it pinned regardless of this one closing.
    ///
    /// If the handle leaves behind a dirty draft (`Editing`: written to but
    /// not yet queued), it is parked `Pending` and the write-back queue's
    /// debounce timer is armed for it (Task 8) — a reopen of the same path
    /// within the window cancels it again (see `open`).
    ///
    /// What was written is flushed to the disk, even when an upload is
    /// already queued or running for the draft: closed, the file is complete,
    /// and must not be taken for a half-written one after a power cut
    /// (`Entry::incomplete`).
    pub async fn close(&self, h: FileHandle) -> Result<()> {
        self.close_handle(h, true).await
    }

    /// [`close`](Self::close) without the flush, for the NFS frontend: it
    /// opens and closes a handle per request, so this is no sign of the file
    /// being complete, and a flush each time made a copy crawl. The client
    /// asks for one when it matters (COMMIT, see [`sync_node`](Self::sync_node)).
    pub(crate) async fn close_unflushed(&self, h: FileHandle) -> Result<()> {
        self.close_handle(h, false).await
    }

    async fn close_handle(&self, h: FileHandle, flush: bool) -> Result<()> {
        let of = self
            .open_files
            .write()
            .await
            .remove(&h.0)
            .context("close: file handle is not open")?;
        // First, so no early return below can leave the entry pinned.
        self.cache.lock().await.release(&of.key);
        // Another handle still open on the file (FUSE: one per open(2))
        // may still write: arming now would upload and remove the draft
        // under it, and its next write would start a fresh draft from the
        // server's copy. The last handle to close arms. Looked at under the
        // `drafts` lock, so an open or a finishing upload sees either this
        // handle or what is decided here.
        self.write_queue.handle_closed(&of.key.remote_path);
        let mut drafts = self.drafts.lock().await;
        if self.write_queue.has_handles(&of.key.remote_path) {
            return Ok(());
        }
        if drafts.is_uploaded(&of.key.remote_path) {
            // Kept only for the handles; the server has it all.
            if let Err(err) = drafts.remove(&of.key.remote_path) {
                tracing::warn!(remote_path = %of.key.remote_path, err = %format!("{err:#}"), "vfs: failed to remove an uploaded draft");
            }
            return Ok(());
        }
        if let Some(DraftState::Editing) = drafts.state(&of.key.remote_path) {
            // `set_state` flips the state in memory even when persisting it
            // fails (disk full): arm regardless, or the draft would sit
            // `Editing` with no handle left to ever queue it.
            let persisted = if flush {
                drafts.set_state(&of.key.remote_path, DraftState::Pending)
            } else {
                drafts.queue_unflushed(&of.key.remote_path)
            };
            drop(drafts);
            self.write_queue.arm(of.key.remote_path.clone());
            persisted.with_context(|| format!("close: failed to persist the queued state of {}", of.key.remote_path))?;
        } else if flush {
            // Written while its upload was queued or running.
            drafts.flush(&of.key.remote_path).with_context(|| format!("close: failed to flush {}", of.key.remote_path))?;
        }
        Ok(())
    }

    /// Test-only: makes every subsequent `open()` call pause mid-body —
    /// after resolving attrs and running the reopen-cancel dance, before
    /// this call registers its own handle in `open_files` — until the test
    /// notifies `hook.resume`. See `OpenPauseHook`'s doc for why this exists
    /// instead of a plain racing-tasks test (deliverable A, phase 4: races a
    /// directory `rename` against this exact window). Same non-`#[cfg(test)]`
    /// reasoning as `pause_create_before_registration_for_tests`.
    pub fn pause_open_before_registration_for_tests(&self, hook: Arc<OpenPauseHook>) {
        *self.open_pause_hook.lock().unwrap() = Some(hook);
    }

    /// Stops this vfs talking to the server for good: the drive is being
    /// deleted, or the app is quitting. Armed and parked uploads never fire,
    /// an upload under way is dropped mid-request, `retry_pending_uploads`
    /// queues nothing, and folder refreshes stop. Drafts stay on disk, so a
    /// drive that still exists re-uploads them at its next launch.
    /// Idempotent and synchronous (callable from any teardown path); call it
    /// after the OS mount is detached — reads and writes still work
    /// afterwards, only the server side is cut.
    pub fn shutdown(&self) {
        self.write_queue.shutdown();
        self.flush_all_drafts();
        self.stop_nudging_now();
    }

    /// Flushes what was written, whatever became of its upload, or the
    /// computer turned off right after would leave the next launch doubting it
    /// (`Entry::incomplete`). Best-effort: this cannot await the lock, only
    /// give whoever holds it (never for longer than one disk operation) a
    /// moment.
    fn flush_all_drafts(&self) {
        const PATIENCE: Duration = Duration::from_millis(500);
        let started = std::time::Instant::now();
        let mut drafts = loop {
            match self.drafts.try_lock() {
                Ok(drafts) => break drafts,
                Err(_) if started.elapsed() < PATIENCE => std::thread::sleep(Duration::from_millis(5)),
                Err(_) => {
                    tracing::warn!(drive = %self.drive_label(), "vfs: drafts are busy, not flushed at shutdown");
                    return;
                }
            }
        };
        for path in drafts.editing() {
            if let Err(err) = drafts.set_state(&path, DraftState::Pending) {
                tracing::warn!(remote_path = %path, err = %format!("{err:#}"), "vfs: failed to flush an open draft at shutdown");
            }
        }
        for path in drafts.unsynced() {
            if let Err(err) = drafts.flush(&path) {
                tracing::warn!(remote_path = %path, err = %format!("{err:#}"), "vfs: failed to flush a draft at shutdown");
            }
        }
    }

    /// Re-arms every draft still `Pending` for immediate upload, bypassing
    /// the debounce entirely — offline recovery: phase 4 calls this on
    /// reconnect. Returns how many were queued.
    pub async fn retry_pending_uploads(&self) -> usize {
        self.write_queue.retry_pending().await
    }

    /// How many files have changes not on the server yet — being edited,
    /// waiting for their upload, uploading, or parked after failed
    /// attempts. What the app shows as "waiting to upload".
    pub async fn unsynced_file_count(&self) -> usize {
        self.drafts.lock().await.len()
    }

    /// Resolves once the write-back queue has nothing armed, queued, or
    /// uploading. Test and shutdown hook.
    pub async fn wait_for_writeback_idle(&self) {
        self.write_queue.wait_idle().await;
    }

    /// Test-only: overrides the write-back debounce delay so the suite
    /// doesn't have to sit through the real `WRITEBACK_DEBOUNCE`. See
    /// `WriteBackQueue`'s `debounce` field doc for why this isn't gated by
    /// `#[cfg(test)]`.
    pub fn set_debounce_for_tests(&self, d: Duration) {
        self.write_queue.set_debounce_for_tests(d);
    }

    /// Test-only: overrides [`DOWNLOAD_STALL_TIMEOUT`]. Same reasoning as
    /// `set_debounce_for_tests`.
    #[doc(hidden)]
    pub fn set_download_stall_timeout_for_tests(&mut self, timeout: Duration) {
        self.http = download_client(timeout).expect("build the download client");
    }

    /// Test-only: overrides the upload retry backoff. Same reasoning as
    /// `set_debounce_for_tests`.
    pub fn set_retry_backoff_for_tests(&self, backoff: [Duration; 2]) {
        self.write_queue.set_retry_backoff_for_tests(backoff);
    }

    /// Test-only: overrides `writeback::IDLE_FLUSH`. Same reasoning as
    /// `set_debounce_for_tests`.
    pub fn set_idle_flush_for_tests(&self, idle: Duration) {
        self.write_queue.set_idle_flush_for_tests(idle);
    }

    /// Test-only: overrides how long a draft parked by failed attempts
    /// waits before it is retried on its own. Same reasoning as
    /// `set_debounce_for_tests`.
    pub fn set_parked_retry_delay_for_tests(&self, base: Duration) {
        self.write_queue.set_parked_retry_delay_for_tests(base);
    }

    /// Test-only: forces a draft's state directly, bypassing every normal
    /// transition path (`close`'s arm, `open`'s cancel, `process`'s own
    /// transitions). Same non-`#[cfg(test)]` reasoning as the two methods
    /// above. Reproduces the state a cycle that died midway leaves behind.
    pub async fn set_draft_state_for_tests(&self, remote_path: &str, state: DraftState) -> Result<()> {
        self.drafts.lock().await.set_state(&canonical_uri(remote_path), state)
    }

    /// Test-only: reads a draft's current state directly, without going
    /// through any facade-level overlay. The read-only counterpart of
    /// `set_draft_state_for_tests` above — same non-`#[cfg(test)]`
    /// reasoning. Used to observe a draft settle into `Uploading` (proving
    /// a debounced upload attempt actually started) without depending on
    /// `wait_for_writeback_idle`, which a still-in-flight or panicked
    /// attempt may not resolve promptly (phase 4, this task's panic test).
    pub async fn draft_state_for_tests(&self, remote_path: &str) -> Option<DraftState> {
        self.drafts.lock().await.state(&canonical_uri(remote_path))
    }

    /// Test-only: makes the very next write-back `process` call panic right
    /// before it would hand the draft's bytes to the uploader — see
    /// `WriteBackQueue::panic_next_upload_for_tests`'s doc. Phase 4, this
    /// task: pins the `in_flight` scope-guard fix.
    pub fn panic_next_upload_for_tests(&self) {
        self.write_queue.panic_next_upload_for_tests();
    }

    /// Test-only: see `WriteBackQueue::pause_before_settle_for_tests`.
    pub fn pause_upload_before_settle_for_tests(&self, hook: Arc<CreatePauseHook>) {
        self.write_queue.pause_before_settle_for_tests(hook);
    }

    /// Test-only: makes the very next `DraftStore::set_state` call anywhere
    /// (e.g. inside `open`'s reopen-cancel, or `close`'s arm) fail as if its
    /// disk persist step failed, without touching disk. Pins the ordering
    /// contract a reviewer caught: a caller must send any terminal
    /// `VfsEvent` it already owes — because it made some OTHER commitment
    /// irreversible first, like `WriteBackQueue::cancel` aborting a debounce
    /// timer — BEFORE this kind of fallible call, never downstream of it.
    /// See `DraftStore::fail_next_set_state_for_tests`'s doc.
    pub async fn fail_next_draft_persist_for_tests(&self) {
        self.drafts.lock().await.fail_next_set_state_for_tests();
    }

    /// Begins a brand new file: a local-only tree entry (visible to
    /// `readdir`/`lookup` immediately, before any upload) plus an `Empty`
    /// draft, and a handle already open on it ready for `write`.
    ///
    /// Refuses (EEXIST) a name that already resolves to something — a real
    /// remote file/dir, or another draft already in progress under this
    /// parent. Without this guard, `insert_local_entry` would reuse the
    /// existing name's `NodeId`, clobbering its cached attrs with a size-0
    /// placeholder and shadowing its real content with an empty draft whose
    /// blank `base_etag` would later bypass the conflict check (D5)
    /// entirely — a silent overwrite of a file this call never touched.
    ///
    /// The EEXIST check and the eventual `DraftStore::begin` are guarded by
    /// the SAME per-path lock `ensure_drafted` uses (`draft_begin_locks`):
    /// without it, two concurrent `create`s of the same name can both pass
    /// the check before either has inserted anything, and the second
    /// `begin` — an unconditional overwrite — silently discards the first
    /// caller's already-returned, already-acknowledged draft. The lock is
    /// keyed by the prospective remote path, computed up front from the
    /// parent's own attrs (cheap and synchronous — no listing involved) so
    /// it can be taken before any of the check-then-act section runs.
    ///
    /// Coordinator review (cycle A follow-up): the whole call is ALSO
    /// wrapped in `open_lock_for(remote_path)` — the same lock `open` and
    /// `rename` use for their own EBUSY guard (see `open_locks`'s field
    /// doc). Without it, `insert_local_entry` below makes the new name
    /// visible in the tree several `.await`s before this call finishes
    /// registering its own handle in `open_files`; a `rename` of that SAME
    /// not-yet-fully-created name landing in that window would see
    /// `is_subtree_open == false` and complete, reproducing cycle A's exact
    /// stale-handle bug for a name that didn't exist a moment ago instead
    /// of one that already did. Taken FIRST, before `draft_begin_lock` — see
    /// `draft_begin_locks`'s doc for the ordering rule the two lock maps
    /// must keep.
    ///
    /// D10 (phase 4, outermost lock): `namespace_lock.read()` is held across
    /// this entire call too, ahead of even `open_lock` — see
    /// `namespace_lock`'s field doc. It plays the identical role here that it
    /// plays in `open`: without it, a DIRECTORY rename's subtree check and
    /// this call's own registration window use unrelated lock keys and can
    /// interleave.
    pub async fn create(&self, parent: NodeId, name: &str) -> Result<(NodeId, FileHandle)> {
        // Created on the server under its NFC form (see `tree::to_nfc`).
        let name = &crate::tree::to_nfc(name);
        let _ns_guard = self.namespace_lock.read().await;

        let parent_attr = self
            .tree
            .getattr(parent)
            .await?
            .context("create: unknown parent (readdir/lookup it first)")?;
        let remote_path = child_uri(&parent_attr.remote_path, name);

        let junk_kind = self.junk_kind(name);
        if junk_kind == Some(JunkKind::Reserved) {
            return Err(anyhow::Error::new(JunkNameError { name: name.to_string() }));
        }
        if junk_kind.is_none() {
            check_new_name(name)?;
            // Never uploaded (`crate::deleted_open`), and only the macOS
            // client makes such names, by renaming: an app's own file would
            // silently stay off the server.
            if is_deleted_open_name(name) {
                return Err(anyhow::Error::new(InvalidNameError { name: name.to_string() }));
            }
        }

        let open_lock = self.open_lock_for(&remote_path);
        let _open_guard = open_lock.lock().await;

        // Local-only junk (see `crate::junk`): the file lives in the
        // overlay only — no draft, so nothing can ever arm an upload for it.
        if junk_kind == Some(JunkKind::LocalOnly) {
            if self.lookup(parent, name).await?.is_some() {
                anyhow::bail!("EEXIST: an entry named {name:?} already exists in this directory");
            }
            self.junk
                .lock()
                .unwrap()
                .insert(remote_path.clone(), JunkFile { data: Vec::new(), mtime_secs: unix_now() });
            let node = self.tree.insert_local_entry(parent, name).await?;
            let key = FileKey { remote_path, etag: String::new() };
            let open_file = Arc::new(OpenFile { key, size: 0, download_url: RwLock::new(None), opened_on_draft: true });
            let handle_id = self.next_handle.fetch_add(1, Ordering::SeqCst);
            self.open_files.write().await.insert(handle_id, open_file);
            return Ok((node, FileHandle(handle_id)));
        }

        let path_lock = self.draft_begin_lock_for(&remote_path);
        let _guard = path_lock.lock().await;

        if self.lookup(parent, name).await?.is_some() {
            anyhow::bail!("EEXIST: an entry named {name:?} already exists in this directory");
        }
        // Belt and braces for the lookup above: `DraftStore::begin` below
        // truncates, and a draft may be a file's only copy.
        if self.drafts.lock().await.state(&remote_path).is_some() {
            anyhow::bail!("EEXIST: {name:?} has local changes not uploaded yet");
        }
        let node = self.tree.insert_local_entry(parent, name).await?;
        let attr = self
            .tree
            .getattr(node)
            .await?
            .context("create: the just-inserted node vanished")?;

        // Empty base_etag: this path has no remote counterpart yet, so the
        // eventual upload (Task 8, D5) must never run the conflict check —
        // there is nothing on the server to conflict with.
        let counted = self.write_queue.handle_opened(&attr.remote_path);
        let begun = self.drafts.lock().await.begin(&attr.remote_path, "", DraftInit::Empty);
        if let Err(err) = begun {
            self.tree.forget_local_entry(parent, name).await;
            return Err(err);
        }
        self.write_queue.watch_idle();

        // Test-only pause point — see `CreatePauseHook`'s doc. A no-op
        // (`create_pause_hook` is `None`) on every real call.
        let pause_hook = self.create_pause_hook.lock().unwrap().clone();
        if let Some(hook) = pause_hook {
            hook.parked.notify_one();
            hook.resume.notified().await;
        }

        let key = FileKey { remote_path: attr.remote_path.clone(), etag: String::new() };
        self.cache.lock().await.retain(&key);
        let open_file = Arc::new(OpenFile { key, size: 0, download_url: RwLock::new(None), opened_on_draft: true });
        let handle_id = self.next_handle.fetch_add(1, Ordering::SeqCst);
        self.open_files.write().await.insert(handle_id, open_file);
        counted.keep();
        Ok((node, FileHandle(handle_id)))
    }

    /// Test-only: makes every subsequent `create()` call pause mid-body —
    /// after the new draft begins, before this call registers its own
    /// handle in `open_files` — until the test notifies `hook.resume`. See
    /// `CreatePauseHook`'s doc for why this exists instead of a plain
    /// racing-tasks test. Same non-`#[cfg(test)]` reasoning as
    /// `set_debounce_for_tests`.
    /// Test-only: entries in `(open_locks, draft_begin_locks)`.
    #[doc(hidden)]
    pub fn lock_map_sizes_for_tests(&self) -> (usize, usize) {
        (self.open_locks.lock().unwrap().len(), self.draft_begin_locks.lock().unwrap().len())
    }

    pub fn pause_create_before_registration_for_tests(&self, hook: Arc<CreatePauseHook>) {
        *self.create_pause_hook.lock().unwrap() = Some(hook);
    }

    /// Creates a folder, synchronously — unlike `create`'s files, a folder
    /// has no draft/upload phase at all: `create_file` either succeeds (the
    /// folder now genuinely exists on the server) or fails outright.
    ///
    /// Because the server round-trip already happened, this deliberately
    /// does NOT use `insert_local_entry`'s client-side-only overlay the way
    /// `create` does for files: `invalidate_path` forces the very next
    /// listing to hit the network and pick up the real, now-authoritative
    /// state (including the folder's real id/attrs, not a size-0
    /// placeholder this facade would have to keep in sync by hand). The
    /// `lookup` right after intentionally reuses that same fresh listing
    /// (the tree's `LISTING_TTL` keeps it cached) to hand back a `NodeId`
    /// without a second network round-trip.
    pub async fn mkdir(&self, parent: NodeId, name: &str) -> Result<NodeId> {
        let name = &crate::tree::to_nfc(name);
        // Every junk name, local-only ones included: the overlay holds
        // plain files only (see `crate::junk`).
        if junk::classify(name).is_some() {
            return Err(anyhow::Error::new(JunkNameError { name: name.to_string() }));
        }
        check_new_name(name)?;
        let parent_attr = self
            .tree
            .getattr(parent)
            .await?
            .context("mkdir: unknown parent (readdir/lookup it first)")?;
        anyhow::ensure!(parent_attr.is_dir, "mkdir: parent is not a directory");
        let uri = child_uri(&parent_attr.remote_path, name);

        self.client
            .create_file(&CreateFileService {
                uri: uri.clone(),
                file_type: "folder".to_string(),
                // Deliberate deviation from `cloudreve-sync`'s
                // `create_empty_file_or_folder`, which sends `Some(false)`
                // for folders (a sync pass re-creating an already-existing
                // remote folder is expected and must be a harmless no-op).
                // `mkdir` is a direct, single-shot user action instead: an
                // existing entry of the same name is a real EEXIST the
                // caller should see as an error, not something to silently
                // succeed over — hence `Some(true)` here, not a mirror of
                // the sync engine's shape.
                err_on_conflict: Some(true),
                metadata: None,
            })
            .await
            .context("failed to create folder")?;

        self.tree.invalidate_path(&uri).await;
        let (id, _attr) = self
            .tree
            .lookup(parent, name)
            .await?
            .context("mkdir: created folder not found in the fresh listing")?;
        Ok(id)
    }

    /// Removes a file or folder. A drafted file's local edits (and any
    /// queued or running upload) go with it, once the server deleted the
    /// file: if it refuses, they are kept and still uploaded. If the draft's `base_etag` is empty
    /// (`create`'s brand-new-file case), the file never existed remotely and
    /// `delete_files` is skipped entirely: there is nothing on the server to
    /// remove.
    ///
    /// Two guards, phase 4:
    /// - **EBUSY** ([`UnlinkBusyError`], deliverable B): a FILE with a
    ///   currently open handle refuses deletion outright — see that error's
    ///   own doc for the resurrection hazard this closes. A directory is
    ///   never "open" (`open` bails on one), so this never applies to one.
    /// - **NotEmpty** ([`DirNotEmptyError`], deliverable D): this facade
    ///   never does a recursive delete — a non-empty DIRECTORY refuses
    ///   removal outright, exactly like POSIX `rmdir`. "Empty" is judged by
    ///   `readdir`'s own listing (real server listing + the local overlay of
    ///   any not-yet-confirmed `create()`d child), so a drafted-but-unlisted
    ///   child counts as an occupant too — see that error's own doc.
    ///
    /// D10 (outermost lock, see `namespace_lock`'s field doc): a DIRECTORY
    /// removal takes `write()` across its emptiness check and the actual
    /// delete call, closing the same check-then-act shape `rename` closes
    /// for a directory rename (a concurrent `open`/`create` of a new child
    /// landing between this call's check and its delete would otherwise be
    /// silently destroyed, or the delete would wrongly proceed against a
    /// directory that stopped being empty a moment before). A FILE removal
    /// takes no namespace lock at all — it has no descendants to protect,
    /// so its own `open_lock_for` guard below is already sufficient, exactly
    /// like a file `rename`.
    ///
    /// `open_lock_for(remote_path)` (see `open_locks`'s field doc) is taken
    /// unconditionally, file or directory, AFTER `namespace_lock` — for a
    /// file this IS the EBUSY guard; for a directory it has no busy check of
    /// its own to gate (an empty directory's emptiness check already implies
    /// no descendant handle exists — see the NotEmpty check's own comment
    /// below) but still serializes this call against a `rename` of the SAME
    /// directory, which takes the identical lock key.
    pub async fn unlink(&self, parent: NodeId, name: &str) -> Result<()> {
        let (id, attr) = self
            .lookup(parent, name)
            .await?
            .with_context(|| format!("unlink: no such entry {name:?}"))?;
        let remote_path = attr.remote_path;

        // D10: see this method's own doc above for why only a DIRECTORY
        // takes this, and why it must be acquired before `open_lock_for`
        // next, no exceptions.
        let _ns_write_guard =
            if attr.is_dir { Some(self.namespace_lock.write().await) } else { None };

        let open_lock = self.open_lock_for(&remote_path);
        let _open_guard = open_lock.lock().await;

        // Local-only junk never uploads, so nothing can resurrect it: no
        // busy guard. A lock file is routinely deleted while some process
        // still holds it (a late FUSE `release`, a helper that inherited
        // the descriptor).
        if junk::is_local_only_path(&remote_path) {
            self.junk.lock().unwrap().remove(&remote_path);
            self.tree.forget_local_entry(parent, &attr.name).await;
            return Ok(());
        }

        if attr.is_dir {
            // M1 (review fold-in): force a fresh listing before judging
            // emptiness rather than trusting whatever `readdir` last cached
            // (up to `LISTING_TTL` = 5s stale — tree.rs). Already holding
            // `namespace_lock.write()` here (this whole branch only runs for
            // a directory) and already tolerating a network round-trip in
            // this call (the eventual `delete_files` below), so this one
            // extra listing shrinks the advisory window from "up to 5s
            // stale" to "a genuine in-flight race" for free.
            self.tree.invalidate_path(&remote_path).await;
            // NotEmpty guard (deliverable D): `readdir` merges the real
            // server listing with any locally-created, not-yet-confirmed
            // child (`create()`'s overlay), so a drafted-but-unlisted child
            // counts as non-empty exactly like a real one. An open handle on
            // a descendant implies that descendant is listed/known as a
            // child too (it can only have been opened via a prior lookup/
            // readdir that found it) — so this check alone also subsumes
            // "does any descendant have an open handle", no separate
            // `is_subtree_open` call is needed here. (Narrow documented
            // residual: a descendant deleted REMOTELY, out from under an
            // still-open local handle, in the instant between the
            // invalidate above and this check, would not be counted — the
            // same class of narrow, accepted external-change race this
            // crate already lives with elsewhere, not something this guard
            // newly introduces.)
            if !self.readdir(id).await?.is_empty() {
                return Err(anyhow::Error::new(DirNotEmptyError { remote_path }));
            }
        } else if !self.settle_closed(&remote_path).await {
            // EBUSY guard (deliverable B): exact-match only ever fires for a
            // file (no descendants possible), same discipline `rename`'s
            // guard already relies on for its own exact-path case.
            return Err(anyhow::Error::new(UnlinkBusyError { remote_path }));
        }

        // No upload of it may start from here on, and a running one stops:
        // its bytes would bring the file back.
        let _hold = self.write_queue.hold(&[&remote_path]);
        let still_uploading = !attr.is_dir
            && self.write_queue.supersede(&remote_path)
            && !self.settle_upload(&remote_path).await
            // Could not be stopped in time: it undoes itself when it ends.
            && self.write_queue.discard_in_flight(&remote_path);

        // Never uploaded: nothing on the server to delete.
        if self.drafts.lock().await.base_etag(&remote_path).as_deref() == Some("") {
            self.drop_draft(&remote_path).await;
            self.tree.invalidate_path(&remote_path).await;
            return Ok(());
        }

        // The draft goes only once the server deleted the file: if it
        // refuses, the file is still there and so are its unsent edits.
        let deleted = self
            .client
            .delete_files(&DeleteFileService {
                uris: vec![remote_path.clone()],
                unlink: None,
                skip_soft_delete: None,
            })
            .await
            .context("failed to delete");
        if let Err(err) = deleted {
            // Refused because it is already gone: deleted elsewhere.
            let gone = !attr.is_dir && matches!(self.write_queue.server_file(&remote_path).await, Ok(None));
            if gone {
                self.drop_draft(&remote_path).await;
                self.tree.invalidate_path(&remote_path).await;
                return Ok(());
            }
            if still_uploading {
                self.write_queue.keep_in_flight(&remote_path);
            }
            self.write_queue.requeue_if_stranded(&remote_path).await;
            return Err(err);
        }
        self.drop_draft(&remote_path).await;

        if attr.is_dir {
            // The folder's local-only junk (see `crate::junk`) went with it.
            let nested = format!("{remote_path}/");
            let mut junk = self.junk.lock().unwrap();
            for path in junk.paths_under(&nested) {
                junk.remove(&path);
            }
        }
        self.tree.invalidate_path(&remote_path).await;
        Ok(())
    }

    /// Forgets the draft of a file that no longer exists, and its queued
    /// upload. `UploadCancelled` closes the cycle if there was one; a
    /// running one ends on its own terms (see `discard_in_flight`).
    async fn drop_draft(&self, remote_path: &str) {
        let mut drafts = self.drafts.lock().await;
        if drafts.state(remote_path).is_none() {
            return;
        }
        if self.write_queue.cancel(remote_path) {
            let _ = self.events.send(VfsEvent::UploadCancelled { remote_path: remote_path.to_string() });
        }
        if let Err(err) = drafts.remove(remote_path) {
            tracing::warn!(remote_path, err = %format!("{err:#}"), "vfs: failed to remove the draft of a deleted file");
        }
    }

    /// Renames/moves an entry. Same-directory name changes call
    /// `rename_file`; a directory change calls `move_files`; a directory
    /// change THAT ALSO changes the leaf name calls both — see `relocate`.
    ///
    /// A draft with an empty `base_etag` (`create`'s brand-new-file case)
    /// has no remote counterpart at all: both API calls are skipped
    /// entirely (there's nothing on the server to move/rename), and instead
    /// a fresh local-only entry is inserted at the destination — the same
    /// client-side overlay `create` itself uses — so the renamed draft
    /// stays visible before its eventual upload lands under the new path.
    ///
    /// Any active draft on the entry is retargeted via `DraftStore::rename`
    /// so its eventual upload (successful or not) always lands under the
    /// NEW path, never the old one.
    ///
    /// IDENTITY: the entry keeps its `NodeId` (`VfsTree::rename_entry`) — a
    /// directory keeps its whole resident subtree's — and an entry replaced
    /// at the destination retires its own. The EBUSY contract below is about
    /// facade HANDLES, whose path is fixed when opened; the kernel's fileid
    /// or inode is the `NodeId`, and an `open` by it after (or racing) the
    /// rename resolves the new path. That is what keeps a downloader writing
    /// `x.part` through NFS, which opens a facade handle per WRITE, working
    /// across the rename to `x`.
    ///
    /// EBUSY CONTRACT (cycle A of the phase-2 debt burn-down, replacing the
    /// phase-2 "known blocker" this used to document): a handle open on the
    /// entry being renamed makes this call fail with [`RenameBusyError`]
    /// rather than silently proceeding. Phase 2 let the rename go through
    /// while an `OpenFile`'s `key.remote_path` — fixed at `open`/`create`
    /// time and never touched here — kept pointing at the OLD path, so a
    /// subsequent `write`/`read` on that handle would silently diverge from
    /// what the caller just renamed (or fail confusingly, depending on pure
    /// cache-state luck). The guard below closes that off at the source
    /// instead: no rename ever completes while a stale handle could result.
    /// Frontends (NFS/FUSE) map `RenameBusyError` to `EBUSY`, the same
    /// answer POSIX gives for an analogous conflict; closing every handle
    /// on the entry and retrying succeeds (see the guard's own doc, and
    /// `open_locks`'s field doc, for why this is race-free rather than a
    /// mere check-then-act).
    ///
    /// For a DIRECTORY rename the same guard extends to descendants (any
    /// open handle or live draft strictly under the old path also answers
    /// EBUSY). Phase 3 left one honestly-narrower gap here: `open_locks` is
    /// keyed per exact path, so a brand-new open/create of a *descendant*
    /// racing this call was not serialized against it — a check-then-act
    /// window of about one HTTP round-trip. D10's `namespace_lock` (phase 4)
    /// closes exactly this gap: see its own field doc, and the paragraph
    /// below.
    ///
    /// D10 (phase 4, outermost lock): when the entry being renamed is a
    /// DIRECTORY, this call also takes `namespace_lock.write()` — acquired
    /// BEFORE the `open_lock_for` guard below, held across the whole rest of
    /// this call. While held, NO `open`/`create` ANYWHERE in this `Vfs` can
    /// even start past their own first line (both take `namespace_lock.
    /// read()` first) — that is what finally makes this call's subtree
    /// check race-free against a descendant open/create in flight, not just
    /// against one already registered. A FILE rename takes NO namespace
    /// lock at all: a file has no descendants, so the exact-path
    /// `open_locks` guard above is already fully race-free for it (see
    /// `open`'s own doc for the one remaining, narrower, non-D10 caveat —
    /// an open that resolved its attrs before this rename committed).
    ///
    /// DESTINATION busy check (phase 4, deliverable C): the SAME two checks
    /// (`is_subtree_open`/`has_draft_strictly_under`) also run against
    /// `new_path`, refusing with [`RenameBusyError`] if the destination (or,
    /// for a directory destination, anything under it) is open or drafted —
    /// the atomic-save idiom every real editor uses (write a tmp file, then
    /// rename it OVER the target) must not silently clobber a handle's view
    /// of the file it still has open. Both the source's and the
    /// destination's `open_lock_for` are taken together, in a fixed
    /// (lexicographic) order regardless of which is source/destination, so
    /// two concurrent renames that swap two paths can never deadlock each
    /// holding one lock while waiting on the other.
    ///
    /// Callers should also expect this call to sometimes BLOCK rather than
    /// answer immediately, even outside the EBUSY path: `open_locks` (the
    /// per-path lock this call and `open`/`create` all share) can be held
    /// across a network hop, not just an in-memory check. `open` asks the
    /// server for nothing itself, but may list the parent of a file reported
    /// changed (`VfsTree::getattr`); `create`'s
    /// EEXIST `lookup` can itself trigger a fresh directory listing if the
    /// parent's cached one has expired. A `rename` arriving while either is
    /// in flight for the same path simply waits for it to finish before its
    /// own busy-check even runs — by design (see `open_locks`'s field doc),
    /// but a frontend mapping this call directly onto a synchronous syscall
    /// must not assume EBUSY is the only way this call takes noticeable
    /// time.
    pub async fn rename(
        &self,
        parent: NodeId,
        name: &str,
        new_parent: NodeId,
        new_name: &str,
    ) -> Result<()> {
        let (source_id, attr) = self
            .lookup(parent, name)
            .await?
            .with_context(|| format!("rename: no such entry {name:?}"))?;
        // The tree knows the entry by its stored name, which may differ
        // from `name` by Unicode normalization (see `tree::to_nfc`);
        // the new name is created in NFC.
        let name = &attr.name.clone();
        let new_name = &crate::tree::to_nfc(new_name);
        let old_path = attr.remote_path;
        let source_is_dir = attr.is_dir;
        let new_parent_attr = self
            .tree
            .getattr(new_parent)
            .await?
            .context("rename: unknown new_parent (readdir/lookup it first)")?;
        let new_path = child_uri(&new_parent_attr.remote_path, new_name);

        if old_path == new_path {
            return Ok(()); // renaming onto itself: nothing to do.
        }

        // Junk (see `crate::junk`): local-only files move among themselves;
        // a real entry never becomes junk (its content would stop syncing)
        // and junk never becomes real by rename (EXDEV: `mv`/Finder copy
        // instead, through the ordinary upload path).
        let source_is_junk = junk::is_local_only_path(&old_path);
        match self.junk_kind(new_name) {
            Some(JunkKind::Reserved) => {
                return Err(anyhow::Error::new(JunkNameError { name: new_name.to_string() }));
            }
            Some(JunkKind::LocalOnly) if !source_is_junk => {
                return Err(anyhow::Error::new(JunkNameError { name: new_name.to_string() }));
            }
            None if source_is_junk => {
                return Err(anyhow::Error::new(CrossOverlayRenameError { remote_path: old_path }));
            }
            None => check_new_name(new_name)?,
            Some(JunkKind::LocalOnly) => {}
        }

        // D10 (phase 4, outermost lock — see `namespace_lock`'s and this
        // method's own doc above): write() only when the SOURCE is a
        // directory, acquired BEFORE `open_lock_for` next, no exceptions.
        let _ns_write_guard =
            if source_is_dir { Some(self.namespace_lock.write().await) } else { None };

        // EBUSY guard: see `RenameBusyError`'s and `open_locks`'s docs for
        // why taking these locks, and holding them for the whole rest of
        // this call, is what makes the checks race-free rather than a
        // check-then-act TOCTOU — dropped automatically at the end of this
        // function (early return on either busy path, or falling off the
        // end on success). Both `old_path`'s and `new_path`'s locks are
        // taken together, in a fixed lexicographic order — see this
        // method's own doc for why.
        let (first_path, second_path) = if old_path <= new_path {
            (old_path.clone(), new_path.clone())
        } else {
            (new_path.clone(), old_path.clone())
        };
        let first_lock = self.open_lock_for(&first_path);
        let _first_guard = first_lock.lock().await;
        let second_lock = self.open_lock_for(&second_path);
        let _second_guard = second_lock.lock().await;

        // SOURCE side. Covers the whole SUBTREE, not just `old_path` itself:
        // renaming a DIRECTORY must be refused if any descendant currently
        // has an open handle OR a live draft — otherwise `DraftStore::rename`
        // below (which only ever migrates the one exact path handed to it)
        // would leave that descendant's draft targeting the OLD,
        // just-renamed-away path, and its eventual upload would resurrect
        // the renamed directory there with the user's edit inside (the
        // master-index BLOCKER this guard exists to close). The draft check
        // deliberately uses `has_draft_strictly_under`, NOT a plain
        // exact-or-prefix match: a draft sitting AT `old_path` itself (the
        // ordinary drafted-FILE-rename case, no descendants possible) must
        // stay allowed through unmigrated-until-below, exactly as before
        // this fix — see that method's doc.
        if !self.settle_closed(&old_path).await
            || self.drafts.lock().await.has_draft_strictly_under(&old_path)
        {
            return Err(anyhow::Error::new(RenameBusyError { remote_path: old_path }));
        }

        // DESTINATION side (phase 4, deliverable C): the atomic-save idiom
        // — write a tmp file, then rename it OVER the target — must not
        // silently clobber a handle's (or a live draft's) view of whatever
        // currently sits at `new_path`. Same subtree logic as the source
        // check above (so a directory destination's open descendants are
        // caught too); deliberately reuses the same "strictly under"
        // draft check, so an existing EXACT-path draft at the destination
        // (not open) is not itself treated as busy — this call has no
        // narrower "would this rename orphan the destination's own draft"
        // concern to add beyond what already existed for a plain overwrite.
        if !self.settle_closed(&new_path).await
            || self.drafts.lock().await.has_draft_strictly_under(&new_path)
        {
            return Err(anyhow::Error::new(RenameBusyError { remote_path: new_path }));
        }
        // An upload of the destination's draft already in flight would land
        // its bytes over whatever this rename puts there, and one of the
        // source targets `old_path`: let it land or stop it, and keep new
        // ones from starting on either name until this rename is over.
        let _hold = self.write_queue.hold(&[&old_path, &new_path]);
        if !self.settle_upload(&new_path).await {
            return Err(anyhow::Error::new(RenameBusyError { remote_path: new_path }));
        }
        if !self.settle_upload(&old_path).await {
            return Err(anyhow::Error::new(RenameBusyError { remote_path: old_path }));
        }

        if source_is_junk {
            {
                self.junk.lock().unwrap().rename(&old_path, new_path.clone());
            }
            self.tree.rename_entry(parent, name, new_parent, new_name).await;
            return Ok(());
        }

        let existed_remotely = match self.drafts.lock().await.base_etag(&old_path) {
            Some(base_etag) => !base_etag.is_empty(),
            None => true, // no draft at all: an ordinary remote file/dir.
        };

        // Fix round 1 (C1, protocol fidelity): resolved BEFORE either branch
        // below decides what to do, since both need it. `None` covers both
        // "nothing at all sits at `new_path`" and "only a brand-new,
        // never-uploaded local draft sits there" (nothing on the server to
        // collide with either way) — see the helper's own doc. Never a
        // DIRECTORY destination: deleting one to "make room" for a file is
        // far more destructive than this call should ever do on a caller's
        // behalf, so `dest_remote` itself always filters a directory out
        // below, whatever the source turns out to be.
        //
        // Nor the source itself, found again under the other Unicode form
        // of its name (`tree::to_nfc`): there is nothing to replace then,
        // and making room for it would remove the only copy.
        let dest_lookup = self
            .remote_destination_if_exists(new_parent, new_name)
            .await?
            .filter(|(dest_id, _)| *dest_id != source_id)
            .map(|(_, attr)| attr);

        // R1 (phase 4 task 3, routed from the task 2 re-review): a
        // DRAFTED-source FILE (`!existed_remotely` — a directory can never
        // be `!existed_remotely`, it never has a draft at all, so
        // `!source_is_dir` is technically implied but checked explicitly
        // for clarity) hitting an existing DIRECTORY name must be refused
        // loudly — see `RenameOntoDirectoryError`'s doc for the
        // doomed-40004-retry-loop this closes. A REMOTE source colliding
        // the same way is deliberately left to fall through to the server's
        // own native refusal on the `rename_file`/`move_files` call just
        // below (surfaces as a generic `Io`/`EIO`) — that path always
        // reaches a real API call, unlike a drafted source's, which never
        // does until its eventual, decoupled upload.
        if !existed_remotely && !source_is_dir {
            if let Some(dest_attr) = &dest_lookup {
                if dest_attr.is_dir {
                    return Err(anyhow::Error::new(RenameOntoDirectoryError {
                        remote_path: new_path,
                    }));
                }
            }
        }

        let dest_remote = dest_lookup.filter(|a| !a.is_dir);

        if existed_remotely {
            // REMOTE-SOURCE bridge: the real Cloudreve server refuses
            // `rename_file`/`move_files` onto an existing sibling name
            // outright (`ErrFileExisted`/`ObjectExisted`, 40004 — see
            // `tests/common/mod.rs`'s mock) whereas POSIX `rename(2)` and
            // NFSv3 `RENAME` both require silent replace. Bridged here, under
            // the SAME locks already held for the whole rest of this call.
            //
            // The existing destination is moved aside, not deleted, until
            // the source took its place: every one of these calls can fail,
            // and the destination may be the only file the user has left. A
            // crash in between leaves it on the server under its aside name
            // (see `aside_name`).
            let aside = match &dest_remote {
                Some(dest) => Some(self.move_aside(&dest.remote_path).await?),
                None => None,
            };
            let relocated =
                self.relocate(&old_path, parent, name, new_parent, &new_parent_attr.remote_path, new_name).await;
            if let Err(err) = relocated {
                if let (Some(aside), Some(dest)) = (&aside, &dest_remote) {
                    // Its own spelling, not `new_name`'s (see `tree::to_nfc`).
                    let dest_name = uri_name(&dest.remote_path);
                    self.undo_step(self.rename_remote(aside, &dest_name).await, aside);
                }
                // Whatever the server did before failing: look again.
                self.tree.invalidate_path(&old_path).await;
                self.tree.invalidate_path(&new_path).await;
                return Err(err);
            }
            if let Some(aside) = aside {
                let deleted = self
                    .client
                    .delete_files(&DeleteFileService {
                        uris: vec![aside.clone()],
                        unlink: None,
                        skip_soft_delete: None,
                    })
                    .await;
                if let Err(err) = deleted {
                    // The rename itself is done: report it as such.
                    tracing::warn!(remote_path = %aside, err = %format!("{err:#}"), "vfs: failed to delete a replaced file, left under its temporary name");
                }
            }
        }

        // DRAFTED-SOURCE bridge (R2 fix, phase 4 task 3): when the source
        // never existed on the server (empty `base_etag`, so no `delete`/
        // `rename` call was ever made above — there is nothing on the
        // server to move) AND a real object sits at the destination, the
        // migrated draft must adopt the destination's remote identity —
        // rebasing onto its current etag — so its eventual upload runs
        // `overwrite=true, previous_version=dest_attr.etag`: an ordinary
        // rewrite-in-place, arbitrated by the SAME D5 conflict machinery an
        // edit of an already-existing file always goes through (a remote
        // change since adoption correctly becomes a conflict copy, not a
        // 40004 loop). Without this, the migrated draft would keep its
        // EMPTY `base_etag` and its eventual upload would run
        // `overwrite=false` against a uri that ALREADY exists remotely —
        // refused with 40004, and saved as a conflict copy of the very file
        // the user asked to replace.
        //
        // The destination may itself hold unsaved edits, based on an older
        // version than the server's current one: this rename replaces those
        // edits, so it inherits their base. Adopting the current etag would
        // hide the conflict and overwrite the other version.
        //
        // Computed BEFORE the `rename` call below (not as a separate
        // `set_base_etag` call afterward) and passed into it directly:
        // `DraftStore::rename`'s single `write_meta` persists the migrated
        // path and the adopted etag TOGETHER, so there is no window in
        // which a crash (or a cancelled future) could land one without the
        // other — see that method's own doc.
        let adopted_etag = match &dest_remote {
            Some(dest) if !existed_remotely => {
                Some(self.drafts.lock().await.base_etag(&new_path).unwrap_or_else(|| dest.etag.clone()))
            }
            _ => None,
        };

        // The destination's own draft is replaced by this rename, exactly
        // like the file it belongs to. A drafted source overwrites it in
        // `DraftStore::rename` below; a remote source must drop it here, or
        // it would keep overlaying its bytes on the renamed file, then
        // upload them next to it. Its queued upload closes its cycle with
        // `UploadCancelled`. A running one was stopped above.
        let moved = {
            let mut drafts = self.drafts.lock().await;
            let replaced = drafts.state(&new_path).is_some();
            if replaced && self.write_queue.cancel(&new_path) {
                let _ = self.events.send(VfsEvent::UploadCancelled { remote_path: new_path.clone() });
            }
            if drafts.state(&old_path).is_some() {
                drafts.rename(&old_path, &new_path, adopted_etag.as_deref()).map(|()| true)
            } else if replaced {
                drafts.remove(&new_path).map(|()| false)
            } else {
                Ok(false)
            }
        };
        let had_draft = match moved {
            Ok(had_draft) => had_draft,
            Err(err) => {
                // Both drafts are still under their own names (see
                // `DraftStore::rename`): the destination's goes up after all.
                self.write_queue.requeue_if_stranded(&new_path).await;
                if existed_remotely {
                    // The server moved the file already: look again.
                    self.tree.invalidate_path(&old_path).await;
                    self.tree.invalidate_path(&new_path).await;
                }
                return Err(err);
            }
        };
        if had_draft {
            self.write_queue.follow_rename(&old_path, &new_path).await;
        }

        if source_is_dir {
            // Files deleted while open in it (`crate::deleted_open`) go
            // along: the apps holding them still read and write them.
            let nested = format!("{old_path}/");
            let mut drafts = self.drafts.lock().await;
            for path in drafts.deleted_open().into_iter().filter(|path| path.starts_with(&nested)) {
                let moved_to = format!("{new_path}/{}", &path[nested.len()..]);
                if let Err(err) = drafts.rename(&path, &moved_to, None) {
                    tracing::warn!(remote_path = %path, err = %format!("{err:#}"), "vfs: the draft of a deleted file did not follow its folder");
                }
            }
        }

        // The entry keeps its NodeId under the new name (see
        // `VfsTree::rename_entry`): the kernel goes on addressing a renamed
        // file by the fileid/inode it already holds, and a WRITE that
        // arrives after this point must reach the migrated draft, not a
        // dead id. Done before the invalidations below so they refresh the
        // moved node in place instead of dropping it.
        self.tree.rename_entry(parent, name, new_parent, new_name).await;
        self.tree.invalidate_path(&old_path).await;
        if existed_remotely || dest_remote.is_some() {
            // The destination side changed remotely — either the ordinary
            // server-side rename/move landed there, or (drafted-source
            // bridge) it stays the same already-real entry now carrying an
            // adopted-identity draft overlay; either way the tree's cached
            // view of `new_path` must be refetched, not treated as a
            // client-side-only insert.
            self.tree.invalidate_path(&new_path).await;
        } else if had_draft {
            self.tree.insert_local_entry(new_parent, new_name).await?;
        }
        if source_is_dir {
            // The folder's local-only junk (see `crate::junk`) moves with
            // it — Finder's `.DS_Store`, the sidecars of the files inside.
            let nested = format!("{old_path}/");
            let mut junk = self.junk.lock().unwrap();
            for path in junk.paths_under(&nested) {
                let moved_to = format!("{new_path}/{}", &path[nested.len()..]);
                junk.rename(&path, moved_to);
            }
        }
        Ok(())
    }

    /// Puts a whole local-only junk file (see `crate::junk`) named `name`
    /// in `parent`, replacing one already there. How the app seeds the
    /// volume root before mounting (`crate::appledouble`): no handle, no
    /// open/write/close round. Any other name is refused — it would have
    /// to reach the server.
    pub async fn put_local_only(&self, parent: NodeId, name: &str, data: Vec<u8>) -> Result<()> {
        if junk::classify(name) != Some(JunkKind::LocalOnly) {
            return Err(anyhow::Error::new(JunkNameError { name: name.to_string() }));
        }
        let _ns_guard = self.namespace_lock.read().await;
        let parent_attr = self
            .tree
            .getattr(parent)
            .await?
            .context("put_local_only: unknown parent (readdir/lookup it first)")?;
        let remote_path = child_uri(&parent_attr.remote_path, name);
        self.junk.lock().unwrap().insert(remote_path, JunkFile { data, mtime_secs: unix_now() });
        self.tree.insert_local_entry(parent, name).await?;
        Ok(())
    }

    /// Writes `data` at `offset`. The first write on a handle with no draft
    /// yet materializes the file first (D2: downloads the whole current
    /// content through `read_from_cache` into a fresh draft) — unless a
    /// draft already exists, e.g. because `create` or `truncate(h, 0)` ran
    /// on this handle first, in which case this just writes straight into
    /// it.
    pub async fn write(&self, h: FileHandle, offset: u64, data: &[u8]) -> Result<u32> {
        let of = self.open_file(h).await?;
        if junk::is_local_only_path(&of.key.remote_path) {
            let open = self.open_junk_paths().await;
            let mut junk = self.junk.lock().unwrap();
            let end = offset.saturating_add(data.len() as u64);
            let len = junk.get(&of.key.remote_path).map(|f| f.data.len() as u64).unwrap_or(0).max(end);
            junk.resize(&of.key.remote_path, len, &open, |bytes| {
                bytes[offset as usize..end as usize].copy_from_slice(data);
            })
            .context("write")?;
            return Ok(data.len() as u32);
        }
        self.ensure_drafted(&of).await?;
        let mut drafts = self.drafts.lock().await;
        drafts.write(&of.key.remote_path, offset, data)?;
        self.unpark(&mut drafts, &of.key.remote_path);
        self.write_queue.watch_idle();
        Ok(data.len() as u32)
    }

    /// Resizes the file. `size == 0` on a handle with no draft yet is the
    /// `O_TRUNC` fast path real editors' save pattern relies on: the draft
    /// starts `Empty`, and nothing is downloaded. Any other size on an
    /// undrafted handle still has to materialize first (D2) — there is no
    /// way to know what the resized file should contain otherwise.
    pub async fn truncate(&self, h: FileHandle, size: u64) -> Result<()> {
        let of = self.open_file(h).await?;
        if junk::is_local_only_path(&of.key.remote_path) {
            let open = self.open_junk_paths().await;
            self.junk.lock().unwrap().resize(&of.key.remote_path, size, &open, |_| {}).context("truncate")?;
            return Ok(());
        }
        if !self.has_draft(&of).await {
            // Serialized per-path (see `draft_begin_locks`'s doc): a
            // concurrent `write`/`truncate` on the same undrafted file must
            // never race this into materializing (or beginning `Empty`)
            // twice, which would let the second `DraftStore::begin` — an
            // unconditional overwrite — silently discard the first one's
            // already-applied content.
            let path_lock = self.draft_begin_lock_for(&of.key.remote_path);
            let _guard = path_lock.lock().await;
            if !self.has_draft(&of).await {
                self.refuse_if_draft_outlived(&of)?;
                if size == 0 {
                    self.drafts.lock().await.begin(&of.key.remote_path, &of.key.etag, DraftInit::Empty)?;
                    self.write_queue.watch_idle();
                    return Ok(()); // an `Empty` draft already IS size 0.
                }
                self.materialize(&of).await?;
            }
        }
        let mut drafts = self.drafts.lock().await;
        drafts.truncate(&of.key.remote_path, size)?;
        self.unpark(&mut drafts, &of.key.remote_path);
        self.write_queue.watch_idle();
        Ok(())
    }

    /// `fsync(2)`: what was written through `h` is on the disk once this
    /// returns. A plain fsync, not macOS's `F_FULLFSYNC` (see
    /// `writeback::fsync_syncer`): it survives a crash of the app or of the
    /// OS, and a power cut as far as the drive's own cache does. A file
    /// without local changes, or not written since the last one, has nothing
    /// to flush.
    pub async fn sync(&self, h: FileHandle) -> Result<()> {
        let of = self.open_file(h).await?;
        // The path cannot change: no rename goes through with a handle open.
        let unflushed = self.drafts.lock().await.unflushed(&of.key.remote_path);
        if let Some(unflushed) = unflushed {
            flush_draft(&self.drafts, &of.key.remote_path, unflushed).await?;
        }
        Ok(())
    }

    /// [`sync`](Self::sync) for a frontend without open handles (NFS).
    pub(crate) async fn sync_node(&self, node: NodeId) -> Result<()> {
        while let Some((path, unflushed)) = self.unflushed_draft(node).await {
            if flush_draft(&self.drafts, &path, unflushed).await? {
                break;
            }
            // Renamed meanwhile: under its new name.
        }
        Ok(())
    }

    /// Which content of `node` is not flushed yet, `None` if all of it is: a
    /// number no other content of the drive ever has (`DraftStore::write_seq`).
    pub(crate) async fn unflushed(&self, node: NodeId) -> Option<u64> {
        self.unflushed_draft(node).await.map(|(_, unflushed)| unflushed.seq)
    }

    async fn unflushed_draft(&self, node: NodeId) -> Option<(String, Unflushed)> {
        loop {
            let path = self.tree.path_of(node).await?;
            // A rename moves the draft, then the node, under this lock: in
            // between, the draft would seem to be gone.
            let _open_guard = self.open_lock_for(&path).lock_owned().await;
            if self.tree.path_of(node).await.as_deref() != Some(path.as_str()) {
                continue;
            }
            let unflushed = self.drafts.lock().await.unflushed(&path)?;
            return Some((path, unflushed));
        }
    }

    /// Test-only: replaces what flushes drafts to the disk, to count or fail
    /// it. Same reasoning as `set_debounce_for_tests`.
    pub async fn set_draft_syncer_for_tests(&self, syncer: Syncer) {
        self.drafts.lock().await.set_syncer_for_tests(syncer);
    }

    /// The drafts of files deleted while open (`crate::deleted_open`).
    #[cfg_attr(not(target_os = "macos"), allow(dead_code))]
    pub(crate) async fn deleted_open_drafts(&self) -> Vec<String> {
        self.drafts.lock().await.deleted_open()
    }

    /// A draft parked after failed uploads was just written again: back to
    /// `Editing`, so that closing the file queues it at once rather than at
    /// the next retry sweep, up to ten minutes away.
    fn unpark(&self, drafts: &mut DraftStore, remote_path: &str) {
        if drafts.state(remote_path) == Some(DraftState::Pending) && self.write_queue.is_unscheduled(remote_path) {
            if let Err(err) = drafts.set_state(remote_path, DraftState::Editing) {
                tracing::warn!(remote_path, err = %format!("{err:#}"), "vfs: failed to persist a draft's editing state");
            }
        }
    }

    /// Lists a directory the way frontends must from phase 3 on: the real
    /// server-backed listing (`VfsTree::readdir`), overlaid with (a) any
    /// locally-created entries not yet confirmed by the server
    /// (`insert_local_entry` via `create`) and (b) draft size/mtime for
    /// every entry that has one (D3).
    pub async fn readdir(&self, dir: NodeId) -> Result<Vec<(NodeId, NodeAttr)>> {
        let mut listing = self.tree.readdir(dir).await?;
        let known_ids: HashSet<NodeId> = listing.iter().map(|(id, _)| *id).collect();
        for (id, attr) in self.tree.known_children_of(dir).await {
            if !known_ids.contains(&id) {
                listing.push((id, attr));
            }
        }
        self.add_local_only_drafts(dir, &mut listing).await?;
        // Junk is never listed, local-only files included (see
        // `crate::junk`); the tree already drops the server's copies.
        listing.retain(|(_, attr)| junk::classify(&attr.name).is_none());
        self.overlay_drafts(listing.iter_mut().map(|(_, attr)| attr)).await;
        Ok(listing)
    }

    /// Resolves one child by name, falling back to a locally-created entry
    /// (not yet part of any server listing) the same way `readdir` does.
    /// A junk name resolves only to the local-only overlay, never to the
    /// server (see `crate::junk`), so it costs no request.
    pub async fn lookup(&self, parent: NodeId, name: &str) -> Result<Option<(NodeId, NodeAttr)>> {
        match self.junk_kind(name) {
            Some(JunkKind::Reserved) => return Ok(None),
            Some(JunkKind::LocalOnly) => return self.lookup_junk(parent, name).await,
            None => {}
        }
        if let Some((id, mut attr)) = self.tree.lookup(parent, name).await? {
            self.overlay_draft(&mut attr).await;
            return Ok(Some((id, attr)));
        }
        if let Some((id, mut attr)) = self.tree.lookup_known(parent, name).await {
            self.overlay_draft(&mut attr).await;
            return Ok(Some((id, attr)));
        }
        // A never-uploaded draft the tree does not know (yet, after a
        // restart): see `add_local_only_drafts`.
        let Some(dir_attr) = self.tree.getattr(parent).await? else { return Ok(None) };
        if !dir_attr.is_dir {
            return Ok(None);
        }
        let drafted = self.drafts.lock().await.local_only_child(&dir_attr.remote_path, name);
        let Some(drafted) = drafted else { return Ok(None) };
        let id = self.tree.insert_local_entry(parent, &drafted).await?;
        let Some(mut attr) = self.tree.getattr(id).await? else { return Ok(None) };
        self.overlay_draft(&mut attr).await;
        Ok(Some((id, attr)))
    }

    /// Puts back into the tree (and into `listing`) every never-uploaded
    /// draft of `dir` that `listing` lacks — see
    /// `DraftStore::local_only_children`. Before this, a file created but
    /// not uploaded yet vanished at the next launch, and creating it again
    /// truncated its draft.
    async fn add_local_only_drafts(&self, dir: NodeId, listing: &mut Vec<(NodeId, NodeAttr)>) -> Result<()> {
        let Some(dir_attr) = self.tree.getattr(dir).await? else { return Ok(()) };
        if !dir_attr.is_dir {
            return Ok(());
        }
        let names = self.drafts.lock().await.local_only_children(&dir_attr.remote_path);
        if names.is_empty() {
            return Ok(());
        }
        // Compared under NFC (see `tree::to_nfc`), each name once.
        let mut listed: HashSet<String> = listing.iter().map(|(_, a)| crate::tree::to_nfc(&a.name)).collect();
        for name in names {
            if !listed.insert(crate::tree::to_nfc(&name)) {
                continue;
            }
            let id = self.tree.insert_local_entry(dir, &name).await?;
            if let Some(mut attr) = self.tree.getattr(id).await? {
                self.overlay_draft(&mut attr).await;
                listing.push((id, attr));
            }
        }
        Ok(())
    }

    /// `lookup` for a local-only junk name. The overlay is keyed by path,
    /// so the tree entry is (re)made here on demand: one may be missing
    /// after the folder holding it was renamed.
    async fn lookup_junk(&self, parent: NodeId, name: &str) -> Result<Option<(NodeId, NodeAttr)>> {
        let Some(parent_attr) = self.tree.getattr(parent).await? else { return Ok(None) };
        let path = child_uri(&parent_attr.remote_path, name);
        if !self.junk.lock().unwrap().contains_key(&path) {
            return Ok(None);
        }
        let id = self.tree.insert_local_entry(parent, name).await?;
        Ok(self.getattr(id).await?.map(|attr| (id, attr)))
    }

    /// Reads one node's attributes, overlaid with its draft's size/mtime if
    /// it has one (D3). The frontends' GETATTR: a directory whose listing
    /// is stale is re-listed first (`VfsTree::refresh_dir_if_stale`), so
    /// the kernel sees its mtime move when its children changed remotely;
    /// a file triggers a listing only as `VfsTree::getattr` says.
    pub async fn getattr(&self, node: NodeId) -> Result<Option<NodeAttr>> {
        self.tree.refresh_dir_if_stale(node).await;
        let Some(mut attr) = self.tree.getattr(node).await? else { return Ok(None) };
        if junk::is_local_only_path(&attr.remote_path)
            && !self.junk.lock().unwrap().contains_key(&attr.remote_path)
        {
            return Ok(None);
        }
        self.overlay_draft(&mut attr).await;
        Ok(Some(attr))
    }

    /// Applies D3's overlay in place: if `attr.remote_path` has an active
    /// draft, its size and last-write time replace the tree's (possibly
    /// stale, possibly nonexistent-yet) attributes. A local-only junk file
    /// (see `crate::junk`) takes them from the overlay instead.
    async fn overlay_draft(&self, attr: &mut NodeAttr) {
        self.overlay_drafts(std::iter::once(attr)).await;
    }

    /// `overlay_draft` for many entries under one `drafts` lock: a big
    /// folder's `readdir` takes it once, not once per entry.
    async fn overlay_drafts(&self, attrs: impl Iterator<Item = &mut NodeAttr>) {
        let mut drafts = None;
        for attr in attrs {
            if junk::is_local_only_path(&attr.remote_path) {
                if let Some(file) = self.junk.lock().unwrap().get(&attr.remote_path) {
                    attr.size = file.data.len() as u64;
                    attr.mtime_secs = file.mtime_secs;
                }
                continue;
            }
            if drafts.is_none() {
                drafts = Some(self.drafts.lock().await);
            }
            if let Some((size, mtime)) = drafts.as_ref().and_then(|d| d.overlay(&attr.remote_path)) {
                attr.size = size;
                attr.mtime_secs = mtime;
            }
        }
    }

    /// Begins a draft for `of`'s path if none exists yet: downloads the
    /// whole current content through the ordinary read/cache path first
    /// (D2) so a partial in-place write never loses the untouched bytes. A
    /// no-op if a draft is already open (started by `create`, a prior
    /// `truncate(h, 0)`, or an earlier write on the same handle).
    ///
    /// Serialized per-path via `draft_begin_locks`: two writers racing this
    /// on the same undrafted file (phase 3's NFS frontend dispatches
    /// concurrent WRITEs routinely) must not both observe "no draft yet"
    /// and both materialize — the second `DraftStore::begin` unconditionally
    /// overwrites, which would silently discard the first writer's
    /// already-applied, already-acknowledged bytes. The state check is
    /// repeated AFTER acquiring the lock (not just before): a writer that
    /// arrives while another is materializing must wait, then discover the
    /// draft already exists, and skip straight to writing into it.
    async fn ensure_drafted(&self, of: &Arc<OpenFile>) -> Result<()> {
        if self.has_draft(of).await {
            return Ok(());
        }
        let path_lock = self.draft_begin_lock_for(&of.key.remote_path);
        let _guard = path_lock.lock().await;
        if self.has_draft(of).await {
            return Ok(());
        }
        self.refuse_if_draft_outlived(of)?;
        self.materialize(of).await
    }

    /// A handle opened on a draft (or by `create`) whose draft is gone —
    /// uploaded and removed meanwhile — has no honest base left to write
    /// on: a new draft would start from the server copy (or empty, for a
    /// file `create` made) and overwrite it. Same answer as `read`'s.
    fn refuse_if_draft_outlived(&self, of: &OpenFile) -> Result<()> {
        if of.opened_on_draft {
            return Err(anyhow::Error::new(StaleHandleError { remote_path: of.key.remote_path.clone() }));
        }
        Ok(())
    }

    /// Local-only files with a handle open: never forgotten to make room
    /// in the junk overlay (`JunkOverlay::resize`).
    async fn open_junk_paths(&self) -> HashSet<String> {
        self.open_files
            .read()
            .await
            .values()
            .filter(|of| junk::is_local_only_path(&of.key.remote_path))
            .map(|of| of.key.remote_path.clone())
            .collect()
    }

    async fn has_draft(&self, of: &Arc<OpenFile>) -> bool {
        self.drafts.lock().await.state(&of.key.remote_path).is_some()
    }

    /// Gets (creating if needed) the per-path async lock that serializes
    /// "begin a draft for this path" between concurrent callers. See
    /// `draft_begin_locks`'s field doc for when entries are dropped.
    fn draft_begin_lock_for(&self, remote_path: &str) -> Arc<Mutex<()>> {
        let mut locks = self.draft_begin_locks.lock().unwrap();
        prune_unheld(&mut locks);
        locks
            .entry(remote_path.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    /// Gets (creating if needed) the per-path async lock `open` and `rename`
    /// share — see `open_locks`'s field doc for the race it closes.
    fn open_lock_for(&self, remote_path: &str) -> Arc<Mutex<()>> {
        let mut locks = self.open_locks.lock().unwrap();
        prune_unheld(&mut locks);
        locks
            .entry(remote_path.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    /// Whether any live handle currently points at `remote_path` itself, OR
    /// at anything nested under it (`remote_path` + "/" + anything).
    /// The `+ "/"` boundary is deliberate: a sibling whose name merely
    /// shares `remote_path` as a string prefix (`/docs` vs `/docs2`) must
    /// NOT be treated as a descendant — only a real path separator makes
    /// one an ancestor of the other.
    ///
    /// The exact-match branch is what a plain FILE rename has always
    /// relied on (a file can't have descendants, so only that branch ever
    /// fires for one); the prefix branch is what a DIRECTORY rename needs
    /// — a directory itself is never opened as a file (`open` bails on
    /// one), so without it this check could never see a descendant's open
    /// handle at all. Callers needing a race-free answer must hold
    /// `open_lock_for(remote_path)` across both this check and whatever it
    /// gates — see `rename`'s and `unlink`'s guards. That lock alone is
    /// keyed to `remote_path` only, not to every descendant's own path, so
    /// by itself it does NOT close the race of a *new* open/create arriving
    /// on a descendant while this check is already running for an ANCESTOR
    /// path — closing THAT (phase-3-disclosed) gap is exactly what
    /// `namespace_lock` (D10, phase 4) is for: see its field doc, and
    /// `rename`'s own doc for how the two locks compose.
    /// `!is_subtree_open`, after giving open handles up to [`BUSY_GRACE`]
    /// to close. On Linux the kernel sends FUSE `release` asynchronously
    /// and can deliver it AFTER the app's next request: an editor that
    /// closes a file and immediately deletes or renames it (LibreOffice's
    /// lock file, a gedit save) otherwise hit a spurious EBUSY.
    async fn settle_closed(&self, remote_path: &str) -> bool {
        let deadline = tokio::time::Instant::now() + BUSY_GRACE;
        loop {
            if !self.is_subtree_open(remote_path).await {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Gets the running upload of `remote_path` out of the way: a small
    /// file's usually lands within [`UPLOAD_GRACE`]; a longer one is stopped
    /// and starts over later, under the name the draft then has. `false` if
    /// it is still there after [`BUSY_GRACE`] (a server slow to answer): the
    /// caller answers busy, and a second try finds it gone.
    async fn settle_upload(&self, remote_path: &str) -> bool {
        let started = tokio::time::Instant::now();
        let mut stopping = false;
        loop {
            if !self.write_queue.is_in_flight(remote_path) {
                return true;
            }
            if started.elapsed() >= BUSY_GRACE {
                return false;
            }
            if !stopping && started.elapsed() >= UPLOAD_GRACE {
                stopping = self.write_queue.supersede(remote_path);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn is_subtree_open(&self, remote_path: &str) -> bool {
        let nested_prefix = format!("{remote_path}/");
        self.open_files
            .read()
            .await
            .values()
            .any(|of| of.key.remote_path == remote_path || of.key.remote_path.starts_with(&nested_prefix))
    }

    /// Resolves whether a REAL remote object currently sits at
    /// `parent`/`name` — as opposed to nothing at all, or only a local-only,
    /// never-uploaded `create()` draft with no remote counterpart yet (the
    /// same "empty `base_etag`" test `existed_remotely` uses for a rename's
    /// SOURCE, applied here to its DESTINATION). Used exclusively by
    /// `rename`'s protocol-fidelity bridge (deliverable C, fix round 1): the
    /// server refuses `rename_file`/`move_files`/an `overwrite=false` upload
    /// session onto an existing sibling name outright
    /// (`ErrFileExisted`/`ObjectExisted`, 40004), so the facade must know
    /// BEFORE attempting either path whether the destination is real enough
    /// to require bridging around that refusal.
    ///
    /// `Some(attr)` when a real remote object sits there — either an
    /// ordinary, never-drafted entry, or one currently being edited
    /// in-place (drafted with a non-empty `base_etag`, i.e. a real rewrite
    /// in progress, not a brand-new file). `None` when nothing sits there at
    /// all, or only a drafted-but-never-uploaded `create()`'d file — the
    /// server has never heard of either, so there is nothing to collide
    /// with and no bridge is needed.
    async fn remote_destination_if_exists(
        &self,
        parent: NodeId,
        name: &str,
    ) -> Result<Option<(NodeId, NodeAttr)>> {
        let Some((id, attr)) = self.lookup(parent, name).await? else {
            return Ok(None);
        };
        let only_a_local_draft = matches!(
            self.drafts.lock().await.base_etag(&attr.remote_path),
            Some(base_etag) if base_etag.is_empty()
        );
        Ok((!only_a_local_draft).then_some((id, attr)))
    }

    /// Moves the entry at `old_path` (named `name`, in `parent`) to
    /// `new_name` in `new_parent`, whose uri is `new_dir`. The destination
    /// name must be free. The server renames and moves in separate calls:
    /// on failure the ones already done are undone, so the entry is back
    /// where it was.
    ///
    /// Changing both folder and name goes through an intermediate place,
    /// which must be free too: its own name in the new folder, else its new
    /// name in the old folder, else a name nobody has.
    async fn relocate(
        &self,
        old_path: &str,
        parent: NodeId,
        name: &str,
        new_parent: NodeId,
        new_dir: &str,
        new_name: &str,
    ) -> Result<()> {
        if parent == new_parent {
            return self.rename_remote(old_path, new_name).await;
        }
        if name == new_name {
            return self.move_remote(old_path, new_dir).await;
        }
        let old_dir = old_path.rsplit_once('/').map_or("", |(dir, _)| dir);
        let via = if self.lookup(new_parent, name).await?.is_none() {
            name.to_string()
        } else if self.lookup(parent, new_name).await?.is_none() {
            new_name.to_string()
        } else {
            aside_name(name)
        };
        let renamed_here = child_uri(old_dir, &via);
        let moved = child_uri(new_dir, &via);

        if via != name {
            self.rename_remote(old_path, &via).await?;
        }
        let mut result = self.move_remote(&renamed_here, new_dir).await;
        if result.is_ok() && via != new_name {
            result = self.rename_remote(&moved, new_name).await;
            if result.is_err() {
                self.undo_step(self.move_remote(&moved, old_dir).await, &moved);
            }
        }
        if result.is_err() && via != name {
            self.undo_step(self.rename_remote(&renamed_here, name).await, &renamed_here);
        }
        result
    }

    async fn rename_remote(&self, uri: &str, new_name: &str) -> Result<()> {
        self.client
            .rename_file(&RenameFileService { uri: uri.to_string(), new_name: new_name.to_string() })
            .await
            .map(|_| ())
            .context("failed to rename")
    }

    async fn move_remote(&self, uri: &str, new_dir: &str) -> Result<()> {
        self.client
            .move_files(&MoveFileService { uris: vec![uri.to_string()], dst: new_dir.to_string(), copy: None })
            .await
            .map(|_| ())
            .context("failed to move")
    }

    /// Gives the file at `uri` a temporary name in its own folder, to make
    /// room for the one replacing it; returns its new uri.
    async fn move_aside(&self, uri: &str) -> Result<String> {
        let (dir, _) = uri.rsplit_once('/').context("a file uri without a folder")?;
        let name = uri_name(uri);
        let aside = aside_name(&name);
        let aside_uri = child_uri(dir, &aside);
        if let Err(err) = self.rename_remote(uri, &aside).await {
            // A lost answer: the server may have done it all the same.
            if !matches!(self.write_queue.server_file(uri).await, Ok(Some(_))) {
                self.undo_step(self.rename_remote(&aside_uri, &name).await, &aside_uri);
            }
            return Err(err).context("failed to move the rename destination aside");
        }
        Ok(aside_uri)
    }

    /// Logs a step of a failed rename that could not be undone: nothing is
    /// lost, but the file is not where the user left it.
    fn undo_step(&self, undone: Result<()>, at: &str) {
        if let Err(err) = undone {
            tracing::warn!(drive = %self.drive_label(), remote_path = at, err = %format!("{err:#}"), "vfs: failed to put a file back after a failed rename");
        }
    }

    /// D2's materialization: pulls the whole file's current content through
    /// `read_from_cache` (the exact same block/network path a normal read
    /// uses — no separate download logic to keep in sync) into a temp file
    /// under the cache root, then hands it to `DraftStore::begin` as
    /// `Materialized`, which moves (same-volume rename) it into the draft
    /// directory.
    async fn materialize(&self, of: &Arc<OpenFile>) -> Result<()> {
        let tmp_dir = self.cache_dir.join("tmp");
        std::fs::create_dir_all(&tmp_dir)
            .with_context(|| format!("failed to create {}", tmp_dir.display()))?;
        let tmp_id = self.next_tmp.fetch_add(1, Ordering::SeqCst);
        let tmp_path = tmp_dir.join(format!("materialize-{tmp_id}"));

        let copied: Result<()> = async {
            let mut file = File::create(&tmp_path)
                .with_context(|| format!("failed to create {}", tmp_path.display()))?;
            // Chunked, not one giant read: `read_from_cache`'s `len` is a
            // `u32`, so a single call could never even ask for more than
            // ~4 GiB — chunking keeps materialization correct for files of
            // any size instead of silently truncating huge ones.
            const CHUNK: u32 = 8 * 1024 * 1024;
            let mut offset = 0u64;
            while offset < of.size {
                let want = ((of.size - offset).min(CHUNK as u64)) as u32;
                let data = self.read_from_cache(of, offset, want).await?;
                // Off the async workers: an 8 MiB synchronous write stalls
                // every other task scheduled on this one.
                let len = data.len() as u64;
                file = tokio::task::spawn_blocking(move || file.write_all(&data).map(|()| file))
                    .await
                    .context("materialize: the write task panicked")?
                    .with_context(|| format!("failed to write {}", tmp_path.display()))?;
                offset += len;
            }
            // `read_from_cache` never comes back short before EOF, but the
            // draft replaces the whole file at its upload: make sure of it.
            anyhow::ensure!(
                offset == of.size,
                "copied {offset} of the {} bytes of {}",
                of.size,
                of.key.remote_path
            );
            Ok(())
        }
        .await;
        if let Err(err) = copied {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(err);
        }

        self.drafts.lock().await.begin(&of.key.remote_path, &of.key.etag, DraftInit::Materialized(tmp_path))?;
        Ok(())
    }

    async fn open_file(&self, h: FileHandle) -> Result<Arc<OpenFile>> {
        self.open_files
            .read()
            .await
            .get(&h.0)
            .cloned()
            .context("read: file handle is not open")
    }

    /// Schedules a background top-up of the next `READAHEAD_BLOCKS` blocks
    /// after `last_block`, deduplicated per remote file: if a readahead
    /// task is already running for this file (e.g. Finder issuing several
    /// parallel reads against the same handle), this call is a no-op
    /// rather than a second overlapping fetch. Fire-and-forget: a failure
    /// only costs a future cache miss, never surfaces to the caller of
    /// `read`.
    fn spawn_readahead(&self, of: Arc<OpenFile>, last_block: u64) {
        let last_file_block = (of.size - 1) / BLOCK_SIZE;
        if last_block >= last_file_block {
            return; // the read already reached EOF: nothing left to prefetch
        }
        let start = last_block + 1;
        let end = (last_block + READAHEAD_BLOCKS).min(last_file_block);

        {
            let mut inflight = self.readahead_inflight.lock().unwrap();
            if !inflight.insert(of.key.remote_path.clone()) {
                return; // already readahead-ing this file: avoid a stampede
            }
        }

        let client = self.client.clone();
        let http = self.http.clone();
        let cache = self.cache.clone();
        let readahead_inflight = self.readahead_inflight.clone();
        let remote_path = of.key.remote_path.clone();
        tokio::spawn(async move {
            if let Err(err) = readahead_fill(&client, &http, &cache, &of, start, end).await {
                tracing::warn!(remote_path = %remote_path, err = %format!("{err:#}"), "vfs: readahead fetch failed");
            }
            readahead_inflight.lock().unwrap().remove(&remote_path);
        });
    }
}

/// Fills `[first_block, last_block]` in the cache for a background
/// readahead task: same missing-run logic as the foreground path in
/// `Vfs::read`, minus assembling a result — nobody is waiting on these
/// bytes yet.
async fn readahead_fill(
    client: &cloudreve_api::Client,
    http: &reqwest::Client,
    cache: &Arc<Mutex<BlockCache>>,
    of: &OpenFile,
    first_block: u64,
    last_block: u64,
) -> Result<()> {
    let present: Vec<bool> = {
        let mut cache = cache.lock().await;
        (first_block..=last_block)
            .map(|b| read_whole_block(&mut cache, of, b).map(|v| v.is_some()))
            .collect::<Result<_>>()?
    };
    for (run_first, run_last) in missing_runs(first_block, &present) {
        fetch_and_cache_run(client, http, cache, of, run_first, run_last).await?;
    }
    Ok(())
}

/// Downloads one contiguous run of missing blocks with a single ranged GET
/// and writes each block into the cache. The byte range is clamped to
/// `of.size - 1` so a well-formed request is never even sent past the
/// tracked EOF. Returns the run's blocks, each of its exact length.
async fn fetch_and_cache_run(
    client: &cloudreve_api::Client,
    http: &reqwest::Client,
    cache: &Arc<Mutex<BlockCache>>,
    of: &OpenFile,
    run_first_block: u64,
    run_last_block: u64,
) -> Result<Vec<Bytes>> {
    let start_byte = run_first_block * BLOCK_SIZE;
    let end_byte = (run_last_block * BLOCK_SIZE + BLOCK_SIZE - 1).min(of.size.saturating_sub(1));
    if start_byte > end_byte {
        return Ok(Vec::new()); // the run starts at/past EOF: nothing to fetch
    }

    let data = fetch_range_with_retry(client, http, of, start_byte, end_byte).await?;

    let mut blocks = Vec::with_capacity((run_last_block - run_first_block + 1) as usize);
    let mut cache = cache.lock().await;
    for b in run_first_block..=run_last_block {
        let rel_start = ((b - run_first_block) * BLOCK_SIZE) as usize;
        let block = data.slice(rel_start..rel_start + block_len(of.size, b) as usize);
        // No pin argument here anymore: `write_block` consults the cache's
        // own retain count, which was already set by this handle's
        // `Vfs::open`. That also fixes the phase-1 readahead-after-close
        // leak — if `close`/`release` already ran by the time this
        // (`tokio::spawn`ed) readahead write lands, the key is no longer
        // retained and the block is correctly evictable rather than
        // re-pinning a file nobody has open anymore.
        cache.write_block(&of.key, b, &block)?;
        blocks.push(block);
    }
    Ok(blocks)
}

/// How long block `b` of a `size`-byte file is: only the last one is short.
fn block_len(size: u64, b: u64) -> u64 {
    size.saturating_sub(b * BLOCK_SIZE).min(BLOCK_SIZE)
}

/// `b` from the cache, or `None` if it is not there. A cached block that
/// does not fit the size of the file as opened (its size changed under the
/// same etag) is dropped with the rest of its entry: bytes of another
/// content.
fn read_whole_block(cache: &mut BlockCache, of: &OpenFile, b: u64) -> Result<Option<Bytes>> {
    match cache.read_block(&of.key, b)? {
        Some(block) if block.len() as u64 != block_len(of.size, b) => {
            cache.discard(&of.key)?;
            Ok(None)
        }
        block => Ok(block),
    }
}

/// Performs one ranged GET, refreshing the handle's cached download URL
/// and retrying exactly once if the answer is not the file (the signed URL
/// most likely expired mid-session, see [`FetchOutcome::Unusable`]).
async fn fetch_range_with_retry(
    client: &cloudreve_api::Client,
    http: &reqwest::Client,
    of: &OpenFile,
    start: u64,
    end: u64,
) -> Result<Bytes> {
    let url = current_url(client, of, None).await?;
    let reason = match fetch_range_with_backoff(http, &url, start, end, of.size).await? {
        FetchOutcome::Data(bytes) => return Ok(bytes),
        FetchOutcome::Unusable(reason) => reason,
    };
    tracing::debug!(remote_path = %of.key.remote_path, %reason, "vfs: refreshing a download url");

    let fresh = current_url(client, of, Some(&url)).await.context("failed to refresh an expired download URL")?;
    match fetch_range_with_backoff(http, &fresh, start, end, of.size).await? {
        FetchOutcome::Data(bytes) => Ok(bytes),
        FetchOutcome::Unusable(reason) => Err(anyhow::Error::new(ContentMismatchError(reason))),
    }
}

/// The handle's download URL, fetching one if it has none or only the
/// `rejected` one. The lock is held across the request: parallel reads (and
/// the readahead behind them) wait for one URL instead of each asking for
/// their own.
async fn current_url(client: &cloudreve_api::Client, of: &OpenFile, rejected: Option<&str>) -> Result<String> {
    let usable = |url: &Option<String>| url.clone().filter(|url| Some(url.as_str()) != rejected);
    if let Some(url) = usable(&*of.download_url.read().await) {
        return Ok(url);
    }
    let mut slot = of.download_url.write().await;
    if let Some(url) = usable(&slot) {
        return Ok(url);
    }
    let url = fetch_download_url(client, &of.key).await?;
    *slot = Some(url.clone());
    Ok(url)
}

/// Performs one ranged GET with up to [`FETCH_RETRIES`] attempts total,
/// sleeping [`FETCH_RETRY_BACKOFF`] between them. Only a transport-level
/// failure or an unexpected/5xx status (an `Err` from `fetch_range`) is
/// retried; an answer that is not the file (`FetchOutcome::Unusable`) returns
/// immediately and never consumes an attempt from this budget — it is
/// handled by the caller's own one-time URL refresh, orthogonal to this backoff. Once
/// attempts are exhausted, the last error propagates up through
/// `Vfs::read`, which phase 3's NFS/FUSE frontends map to `EIO` per spec
/// §7 ("retry with backoff, then EIO").
async fn fetch_range_with_backoff(
    http: &reqwest::Client,
    url: &str,
    start: u64,
    end: u64,
    size: u64,
) -> Result<FetchOutcome> {
    let mut attempt = 0u32;
    loop {
        match fetch_range(http, url, start, end, size).await {
            Ok(outcome) => return Ok(outcome),
            Err(err) => {
                attempt += 1;
                if attempt >= FETCH_RETRIES {
                    return Err(err);
                }
                let backoff = FETCH_RETRY_BACKOFF[(attempt - 1) as usize];
                tracing::warn!(err = %format!("{err:#}"), attempt, ?backoff, "vfs: ranged GET failed, retrying");
                tokio::time::sleep(backoff).await;
            }
        }
    }
}

/// One ranged GET of `[start, end]` in a `size`-byte file, checked against
/// what was asked before a byte of it is trusted.
async fn fetch_range(http: &reqwest::Client, url: &str, start: u64, end: u64, size: u64) -> Result<FetchOutcome> {
    // The url's query is a signature granting access to the file: errors
    // (logged at WARN) carry only its host and path, and reqwest's own
    // errors are stripped of it.
    let shown = redact_url(url);
    let mut resp = http
        .get(url)
        .header("Range", format!("bytes={start}-{end}"))
        .send()
        .await
        .map_err(reqwest::Error::without_url)
        .with_context(|| format!("range GET failed for {shown}"))?;
    // `skip`: how many bytes come before `start` in the body. `count_all`:
    // the body gives no length and has to be counted to its end.
    let (skip, count_all) = match resp.status().as_u16() {
        206 => {
            let header = resp.headers().get("Content-Range").and_then(|v| v.to_str().ok()).unwrap_or("");
            if !content_range_matches(header, start, end, size) {
                return Ok(FetchOutcome::Unusable(format!(
                    "asked for bytes {start}-{end} of {size}, got Content-Range {header:?}"
                )));
            }
            (0, false)
        }
        // The server (or a proxy/CDN in front of it) ignored `Range` and
        // sent the whole file, which starts at offset 0, not at `start`:
        // cut the asked-for slice out. Or it is no file at all but an error
        // with a 200: only its length tells.
        200 => match resp.content_length() {
            Some(length) if length != size => {
                return Ok(FetchOutcome::Unusable(format!("got a {length}-byte body for a {size}-byte file")));
            }
            length => (start, length.is_none()),
        },
        status @ (403 | 416) => return Ok(FetchOutcome::Unusable(format!("status {status}"))),
        status => bail!("unexpected status {status} fetching bytes {start}-{end} from {shown}"),
    };

    // Streamed, and dropped once past the slice: buffering a whole body held
    // a multi-GB file in memory for one 1 MiB block.
    let wanted = end - start + 1;
    let mut out = BytesMut::with_capacity(wanted as usize);
    let mut pos = 0u64;
    while pos < skip + wanted || (count_all && pos <= size) {
        let Some(chunk) = resp
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)
            .context("failed to read range response body")?
        else {
            break;
        };
        let chunk_end = pos + chunk.len() as u64;
        let from = skip.clamp(pos, chunk_end) - pos;
        let to = (skip + wanted).clamp(pos, chunk_end) - pos;
        out.extend_from_slice(&chunk[from as usize..to as usize]);
        pos = chunk_end;
    }
    if count_all && pos != size {
        return Ok(FetchOutcome::Unusable(format!("got a body of another length than the file's {size} bytes")));
    }
    if out.len() as u64 != wanted {
        bail!("got {} of the {wanted} bytes asked from {shown}", out.len());
    }
    Ok(FetchOutcome::Data(out.freeze()))
}

/// Whether a `Content-Range` header describes exactly `[start, end]` of a
/// `size`-byte file (`*` when the server does not say the size).
fn content_range_matches(header: &str, start: u64, end: u64, size: u64) -> bool {
    let Some((range, total)) = header.trim().strip_prefix("bytes ").and_then(|h| h.split_once('/')) else {
        return false;
    };
    range.trim() == format!("{start}-{end}") && (total.trim() == "*" || total.trim() == size.to_string())
}

/// A name for `name`'s file while another takes its place: free in any
/// folder, and still telling which file it is should it be left behind.
fn aside_name(name: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let unique = nanos.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed));
    let (stem, ext) = match name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() && ext.len() <= 16 => (stem, format!(".{ext}")),
        _ => (name, String::new()),
    };
    // Servers limit names to 255 bytes; a character takes at most four.
    let stem: String = stem.chars().take(50).collect();
    format!("{stem} (replaced {unique:x}){ext}")
}

/// `url` without its query and fragment (the signature of a signed
/// download url) — what logs and errors may show.
fn redact_url(url: &str) -> &str {
    url.split(['?', '#']).next().unwrap_or(url)
}

/// Resolves a fresh signed download URL exactly the way
/// `cloudreve-sync/src/tasks/download.rs` does for the same server:
/// request the file's uri (scoped to its current entity/etag when known),
/// take the first url, then rewrite its origin to this client's configured
/// base — the server may answer with its own internal `SiteURL` rather
/// than the host the client actually talked to.
pub(crate) async fn fetch_download_url(client: &cloudreve_api::Client, key: &FileKey) -> Result<String> {
    let mut request = FileURLService { uris: vec![key.remote_path.clone()], ..Default::default() };
    if !key.etag.is_empty() {
        request.entity = Some(key.etag.clone());
    }
    let res = client.get_file_url(&request).await.context("failed to fetch a download URL")?;
    let raw = res.urls.first().context("no download URL in response")?.url.clone();
    Ok(client.rewrite_url_origin(&raw))
}

/// Groups a sequence of per-block presence flags (`present[i]` describes
/// block `first_block + i`) into contiguous absent runs, each reported as
/// an inclusive `(first_missing_block, last_missing_block)` pair. Pure and
/// allocation-light so both the foreground read path and the background
/// readahead path can share it without either one owning the other.
/// Once a per-path lock map grows past this, entries nobody holds are
/// dropped (amortized: one sweep per this many new paths).
const LOCK_MAP_PRUNE_AT: usize = 256;

/// Drops the locks only the map still references (no caller holds or
/// waits on them): recreated on demand, they serialize exactly as before.
fn prune_unheld(locks: &mut HashMap<String, Arc<Mutex<()>>>) {
    if locks.len() >= LOCK_MAP_PRUNE_AT {
        locks.retain(|_, lock| Arc::strong_count(lock) > 1);
    }
}

/// Wall-clock seconds since the epoch, for a local-only junk file's mtime.
fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn missing_runs(first_block: u64, present: &[bool]) -> Vec<(u64, u64)> {
    let mut runs = Vec::new();
    let mut run_start: Option<u64> = None;
    for (i, &is_present) in present.iter().enumerate() {
        let b = first_block + i as u64;
        if is_present {
            if let Some(s) = run_start.take() {
                runs.push((s, b - 1));
            }
        } else if run_start.is_none() {
            run_start = Some(b);
        }
    }
    if let Some(s) = run_start {
        runs.push((s, first_block + present.len() as u64 - 1));
    }
    runs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_replaced_file_never_gets_a_name_too_long_for_the_server() {
        // Four bytes a character, the most there are, and the longest
        // extension kept.
        let name = format!("{}.{}", "\u{1f389}".repeat(59), "x".repeat(16));
        let aside = aside_name(&name);
        assert!(aside.len() <= 255, "{} bytes: {aside}", aside.len());
        assert!(aside.starts_with('\u{1f389}') && aside.contains(" (replaced ") && aside.ends_with(".xxxxxxxxxxxxxxxx"), "{aside}");
    }

    #[test]
    fn all_present_yields_no_runs() {
        assert_eq!(missing_runs(0, &[true, true, true]), vec![]);
    }

    #[test]
    fn a_single_gap_is_one_run() {
        assert_eq!(missing_runs(10, &[true, false, false, true]), vec![(11, 12)]);
    }

    #[test]
    fn multiple_gaps_are_separate_runs() {
        assert_eq!(
            missing_runs(0, &[false, true, false, false, true, false]),
            vec![(0, 0), (2, 3), (5, 5)]
        );
    }

    #[test]
    fn a_trailing_gap_runs_to_the_end() {
        assert_eq!(missing_runs(5, &[true, false, false]), vec![(6, 7)]);
    }
}
