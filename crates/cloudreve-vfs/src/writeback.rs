//! Whole-file local drafts for the vfs write path.
//!
//! Pure disk logic: no HTTP, no async, no knowledge of `cache.rs`/`tree.rs`/
//! `vfs.rs`. Task 7's facade wraps a single instance in a `Mutex`, so every
//! method here takes `&mut self` even where a shared reference would
//! technically do — same rationale as `BlockCache` in `cache.rs`.
//!
//! Layout on disk, under `<cache_root>/drafts`: one subdirectory per remote
//! file being edited, named with the first 16 hex chars of
//! `sha256(remote_path)` (same sharding idiom as `cache.rs`), containing:
//! - `data`: the full local file content.
//! - `draft.json`: `{remote_path, base_etag, size, state, last_write_unix}`
//!   and what [`DraftMeta`] says, `format` telling how `remote_path` is
//!   spelled.
//!
//! Drafts are deliberately NOT part of `BlockCache`: keeping them in a
//! separate root means a draft pending upload can never be evicted by the
//! block cache's LRU (spec §5, "pending drafts exempt from LRU" holds by
//! construction — see D1 in the phase-2 write-path plan).

use std::collections::{HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use bytes::Bytes;
use cloudreve_api::models::explorer::{file_type, FileResponse, GetFileInfoService};
use cloudreve_api::models::uri::{canonical_uri, child_uri, uri_name};
use cloudreve_uploader::{NoSessionStore, UploadParams, Uploader, UploaderConfig};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, Mutex as TokioMutex};

use crate::deleted_open::is_deleted_open_path;

/// Idle time after the last write before the (Task 8) background flusher
/// moves a draft still in `Editing` to `Pending` and queues it for upload.
/// Lives here, not in the flusher, because the draft lifecycle it gates is
/// owned by this module.
pub const WRITEBACK_DEBOUNCE: Duration = Duration::from_secs(2);

/// How long a file held open must go without a write before its edits are
/// uploaded anyway. Closing it is what normally queues them, but some apps
/// keep their document open for days. Long enough that a save in progress is
/// rarely cut in two; if it is, the rest goes up after it.
pub const IDLE_FLUSH: Duration = Duration::from_secs(30);

/// Where a draft is in its life. `Editing`: locally modified, not yet
/// queued. `Pending`: queued for upload, not yet in flight. `Uploading`: an
/// upload attempt is currently in progress. See `DraftStore::open` for why
/// neither `Editing` nor `Uploading` survives a restart.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum DraftState {
    Editing,
    Pending,
    Uploading,
}

/// How `begin` seeds a new draft's content.
pub enum DraftInit {
    /// A brand new (or O_TRUNC-truncated) file: no content to fetch.
    Empty,
    /// A pre-downloaded copy of the remote file's current content, already
    /// sitting somewhere on disk (materialization happens in the Task 7
    /// facade, via the phase-1 read path). `begin` MOVES it into the draft
    /// directory rather than copying: the caller's temp file is consumed.
    Materialized(PathBuf),
}

/// What `draft.json` holds, verbatim.
#[derive(Debug, Serialize, Deserialize)]
struct DraftMeta {
    /// See [`CANONICAL_PATHS`].
    #[serde(default)]
    format: u32,
    remote_path: String,
    base_etag: String,
    size: u64,
    state: DraftState,
    last_write_unix: i64,
    /// See `Entry::attempted`. Absent from drafts of older versions.
    #[serde(default)]
    attempted: bool,
    /// See `Entry::unsynced`.
    #[serde(default)]
    unsynced: bool,
    /// See `Entry::incomplete`.
    #[serde(default)]
    incomplete: bool,
    /// The boot (`boot_id`) this was written under.
    #[serde(default)]
    boot_id: Option<String>,
    /// See `Entry::uploaded`.
    #[serde(default)]
    uploaded: Option<DataStamp>,
    /// See `Entry::copy_uri`.
    #[serde(default)]
    copy_uri: Option<String>,
}

/// `DraftMeta::format` from which `remote_path` is a canonical URI
/// (`canonical_uri`). Before it (0, not written), it ended with whatever name
/// the file was created under, as is: see [`canonical_path_of_old_draft`].
const CANONICAL_PATHS: u32 = 1;

/// Tells whether a draft's `data` file was touched since.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct DataStamp {
    len: u64,
    mtime_secs: i64,
    mtime_nanos: i64,
}

impl DataStamp {
    fn of(data: &fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self { len: data.len(), mtime_secs: data.mtime(), mtime_nanos: data.mtime_nsec() }
    }
}

/// In-memory state for one draft. Mirrors `DraftMeta` plus `write_seq` —
/// unlike `BlockCache`'s `Entry`, a draft has no derived/recency state, so
/// this struct exists only to avoid re-parsing JSON on every accessor call.
#[derive(Clone)]
struct Entry {
    remote_path: String,
    base_etag: String,
    size: u64,
    state: DraftState,
    last_write_unix: i64,
    /// Which content the draft holds: a new number, never used before in
    /// this store, for every draft begun and every `write`/`truncate`. The
    /// write-back queue snapshots it when it flips a draft to
    /// `Uploading` and compares on success: a changed number means bytes were
    /// acknowledged AFTER the upload's snapshot, so the draft must survive
    /// and re-upload rather than be removed (spec §5, "never lose a byte").
    /// Store-wide rather than counted per draft: another draft that took the
    /// path meanwhile, written as many times, must not pass for this one.
    /// A counter, not `last_write_unix`: wall-clock seconds cannot tell a
    /// write landing in the same second as the snapshot apart from none at
    /// all. Deliberately in-memory only (never part of `DraftMeta`): the
    /// comparison never spans processes — after a crash, `open()` demotes
    /// every `Uploading` draft back to `Pending` unconditionally, which
    /// already forces a re-upload of whatever bytes are on disk.
    write_seq: u64,
    /// An upload of exactly the current content was started, and never
    /// confirmed: the server may hold it already. Lets the next cycle
    /// recognize its own upload (`WriteBackQueue::already_landed`) instead
    /// of taking it for someone else's file. Persisted: the app may quit
    /// in between.
    attempted: bool,
    /// Written since the content was last flushed to the disk. Read back
    /// after a reboot, such a draft may lack some of its bytes.
    unsynced: bool,
    /// Found at launch in a state that says bytes may be missing (see
    /// `load_draft`). Such a draft never replaces the server's version: it
    /// goes up as a conflict copy.
    incomplete: bool,
    /// The content is on the server; the draft only stays because a handle
    /// is still open on the file, which goes on reading and writing it. The
    /// next write clears this, the last close removes the draft.
    uploaded: Option<DataStamp>,
    /// Where the current content was last sent as a conflict copy. The server
    /// may hold it there already: the next cycle looks before it makes one
    /// more, under yet another name. Persisted, like `attempted`.
    copy_uri: Option<String>,
    /// Its content went up as a conflict copy while a handle was open: it
    /// conflicts for good, so it is not uploaded again until that handle
    /// closes — each idle flush would add one more copy.
    diverged: bool,
    /// When the content last changed, for [`IDLE_FLUSH`].
    last_write: std::time::Instant,
}

/// A draft's content as one upload sends it.
struct Snapshot {
    data_path: PathBuf,
    /// The same file, open: still readable once a delete removed the draft,
    /// to tell its bytes on the server from someone else's.
    content: Option<fs::File>,
    size: u64,
    mtime_secs: i64,
    /// `Entry::write_seq` at that moment.
    seq: u64,
    base_etag: String,
}

pub struct DraftStore {
    root: PathBuf,
    /// Keyed by the same hex hash used for the on-disk directory name (see
    /// module docs), not by `remote_path` directly — recomputing the hash
    /// from a path is cheap and keeps this in lockstep with `BlockCache`'s
    /// equivalent map in `cache.rs`.
    entries: HashMap<String, Entry>,
    /// The never-uploaded drafts (empty `base_etag`) by folder path, then
    /// by NFC name -> exact names: what `local_only_children` and
    /// `local_only_child` answer from, so a lookup in a folder costs the
    /// same however many drafts the store holds. Kept in step with
    /// `entries` by `insert_entry`/`take_entry`, around every change of an
    /// entry's `remote_path` or `base_etag`.
    local_only: HashMap<String, HashMap<String, Vec<String>>>,
    /// The last `Entry::write_seq` handed out.
    last_seq: u64,
    /// Test-only fault injection: when `true`, the NEXT `set_state` call
    /// fails (consuming this flag) instead of persisting, without touching
    /// disk. Not `#[cfg(test)]` — see `WriteBackQueue::debounce`'s field doc
    /// for why (integration tests under `tests/` link this crate without
    /// `cfg(test)`). Exists to pin a real reviewer-caught ordering bug: a
    /// caller sending a terminal `VfsEvent` only after a fallible
    /// `set_state` call must not let that event get silently swallowed by
    /// this kind of disk fault — see `set_state`'s own doc and
    /// `fail_next_set_state_for_tests`.
    fail_next_set_state: bool,
    /// Flushes to the disk what a crash must not take back: see
    /// `write_meta`'s `syncer` for which calls ask for it.
    syncer: Syncer,
}

/// Something a draft transition needs on the disk itself, not only in the
/// page cache.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Durable {
    /// A file's content.
    File(PathBuf),
    /// A directory's entries: a file created, renamed or removed in it.
    Dir(PathBuf),
}

/// A draft written since its content was last flushed, as [`flush_draft`]
/// takes it.
pub(crate) struct Unflushed {
    data: PathBuf,
    /// `Entry::write_seq` at that moment.
    pub(crate) seq: u64,
    syncer: Syncer,
}

/// Flushes one [`Durable`] to the disk. Injectable so a test can see which
/// transitions ask for it (`DraftStore::open_with_syncer`).
pub type Syncer = Arc<dyn Fn(&Durable) -> std::io::Result<()> + Send + Sync>;

/// The real [`Syncer`]: `fsync(2)` on the file or directory.
pub fn fsync_syncer() -> Syncer {
    Arc::new(|target: &Durable| {
        let (Durable::File(path) | Durable::Dir(path)) = target;
        let file = fs::File::open(path)?;
        // Plain fsync, not std's `sync_all`: on macOS that is F_FULLFSYNC,
        // which also drains the drive's own cache and costs milliseconds
        // per call. This survives a crash of the app or of the OS, at a
        // price a folder of thousands of files can pay once per file.
        if unsafe { libc::fsync(std::os::unix::io::AsRawFd::as_raw_fd(&file)) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    })
}

impl DraftStore {
    /// Rebuilds draft state by scanning every `draft.json` under `root`, so
    /// drafts survive an app restart. A draft that cannot be used — its
    /// `draft.json` or its `data` missing or unreadable — is moved to
    /// `quarantine/` rather than deleted: unlike a cache block, it may be
    /// the only copy of what the user wrote.
    ///
    /// A draft found in `Uploading` is demoted to `Pending` here, in memory
    /// AND on disk. `Uploading` only ever means "an upload attempt is in
    /// flight in this process"; if the process died mid-upload, nothing
    /// confirms whether the server actually received the bytes, so the
    /// draft must never be treated as "already handled" on the next
    /// launch — it must be retried, not silently lost. Demoting back to
    /// `Pending` puts it back in the queue Task 8's flusher drains.
    ///
    /// A draft of an older version is filed again under its canonical path
    /// (`canonical_path_of_old_draft`).
    pub fn open(root: &Path) -> Result<Self> {
        Self::open_with_syncer(root, fsync_syncer())
    }

    /// [`open`](Self::open) with `syncer` in place of `fsync(2)`, so a test
    /// can see what each transition flushes.
    pub fn open_with_syncer(root: &Path, syncer: Syncer) -> Result<Self> {
        fs::create_dir_all(root)
            .with_context(|| format!("failed to create drafts root {}", root.display()))?;

        let mut found = Vec::new();
        for dir_entry in fs::read_dir(root)
            .with_context(|| format!("failed to read drafts root {}", root.display()))?
        {
            let dir_entry = dir_entry?;
            let name = dir_entry.file_name().to_string_lossy().into_owned();
            if !dir_entry.file_type()?.is_dir() || name == QUARANTINE {
                continue;
            }
            match load_draft(&dir_entry.path()) {
                Ok(Some((entry, format))) => found.push(FoundDraft::new(name, entry, format)),
                Ok(None) => delete_orphaned_dir(&name, &dir_entry.path()),
                Err(err) => {
                    tracing::warn!(dir = %name, err = %format!("{err:#}"), "drafts: setting an unusable draft aside");
                    quarantine(root, &name);
                }
            }
        }
        // Normally one directory per path, named after it. Not so after a
        // rename cut midway (`rename`): then the draft being moved, under a
        // name that is not its path's, wins over the one it replaces.
        // Those whose path is respelled come after those that have it already:
        // two drafts then kept apart by their spelling may claim one path.
        found.sort_by_key(|draft| {
            if draft.dir.ends_with(REPLACED) {
                3
            } else if draft.dir != hash16(&draft.written_path) {
                0
            } else if draft.dir == hash16(&draft.entry.remote_path) {
                1
            } else {
                2
            }
        });
        let homes: HashMap<String, String> =
            found.iter().map(|draft| (draft.dir.clone(), draft.written_path.clone())).collect();
        // The directory given to each path as written in a `draft.json`.
        let mut placed: HashMap<String, String> = HashMap::new();

        let mut store = Self { root: root.to_path_buf(), entries: HashMap::new(), local_only: HashMap::new(), last_seq: 0, fail_next_set_state: false, syncer };
        for FoundDraft { dir: name, written_path, mut entry } in found {
            let dir = root.join(&name);
            if let Some(kept) = placed.get(&written_path) {
                // Replaced by the one kept (`rename`, cut midway).
                if name != hash16(&written_path) {
                    delete_orphaned_dir(&name, &dir);
                } else if name != *kept && dir.exists() {
                    quarantine(root, &name);
                }
                continue;
            }
            let respelled = entry.remote_path != written_path;
            let mut hash = hash16(&entry.remote_path);
            let theirs = |hash: &str| respelled && homes.get(hash).is_some_and(|path| *path != written_path);
            if store.entries.contains_key(&hash) || theirs(&hash) {
                // Another file as far as the version that wrote them could
                // tell, and maybe the only copy of each: this one goes up
                // under a name of its own.
                let path = store.free_conflict_path(&entry.remote_path);
                tracing::warn!(remote_path = %entry.remote_path, copy = %path, "drafts: two drafts of one file, keeping both");
                entry.remote_path = path;
                entry.base_etag = String::new();
                entry.attempted = false;
                hash = hash16(&entry.remote_path);
            }
            if name != hash {
                if root.join(&hash).exists() {
                    quarantine(root, &hash);
                }
                if let Err(err) = fs::rename(&dir, root.join(&hash)) {
                    tracing::warn!(dir = %name, %err, "drafts: failed to finish moving a draft, left for the next launch");
                    continue;
                }
            }
            placed.insert(written_path, hash.clone());
            // `Editing` too: no handle survives a restart, so a draft still
            // `Editing` here was being written when the app quit or crashed
            // with the file open (a FUSE handle stays open as long as the
            // editor keeps the document). Its bytes are already in the
            // draft; no `close` will ever come to queue them.
            entry.state = DraftState::Pending;
            entry.write_seq = store.next_seq();
            // Being found mid-upload after a crash is itself a state change,
            // and what `load_draft` concluded about the content is only
            // true once. A full disk must not make the whole drive
            // unavailable, though.
            if let Err(err) = write_meta(root, &hash, &entry, Some(&store.syncer)) {
                tracing::warn!(remote_path = %entry.remote_path, err = %format!("{err:#}"), "drafts: failed to persist a resumed draft");
            }
            store.insert_entry(hash, entry);
        }
        Ok(store)
    }

    /// A conflict copy's path for the file at `remote_path` that no draft
    /// has, in memory or on disk.
    fn free_conflict_path(&self, remote_path: &str) -> String {
        let mut n = 1;
        loop {
            let path = conflict_copy_path(remote_path, n);
            if !self.root.join(hash16(&path)).exists() {
                return path;
            }
            n += 1;
        }
    }

    /// Starts (or restarts) a draft for `remote_path`. Overwrites any
    /// existing draft at the same path, since the caller (the facade)
    /// only calls `begin` for a fresh create/open-for-write.
    pub fn begin(&mut self, remote_path: &str, base_etag: &str, initial: DraftInit) -> Result<()> {
        let hash = hash16(remote_path);
        let dir = self.entry_dir(&hash);
        fs::create_dir_all(&dir)
            .with_context(|| format!("failed to create draft dir {}", dir.display()))?;
        let data_path = self.data_path_for_hash(&hash);

        let size = match initial {
            DraftInit::Empty => {
                // create+truncate: a re-`begin` on a path that already had
                // a draft must discard whatever content was there before.
                OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&data_path)
                    .with_context(|| format!("failed to create {}", data_path.display()))?;
                0
            }
            DraftInit::Materialized(src) => {
                move_into(&src, &data_path)?;
                fs::metadata(&data_path)
                    .with_context(|| format!("failed to stat {}", data_path.display()))?
                    .len()
            }
        };

        let entry = Entry {
            remote_path: remote_path.to_string(),
            base_etag: base_etag.to_string(),
            size,
            state: DraftState::Editing,
            last_write_unix: now_unix(),
            write_seq: self.next_seq(),
            attempted: false,
            unsynced: true, // about to be written
            incomplete: false,
            uploaded: None,
            copy_uri: None,
            diverged: false,
            last_write: std::time::Instant::now(),
        };
        // The content first, as in `set_state`: what was just downloaded
        // is most of what this draft will upload.
        let persisted = flush(&self.syncer, Durable::File(data_path))
            .and_then(|()| write_meta(&self.root, &hash, &entry, Some(&self.syncer)))
            .and_then(|()| flush(&self.syncer, Durable::Dir(self.root.clone())));
        if let Err(err) = persisted {
            if !self.entries.contains_key(&hash) {
                delete_orphaned_dir(&hash, &dir);
            }
            return Err(err);
        }
        self.insert_entry(hash, entry);
        Ok(())
    }

    /// Writes `data` at `offset`, extending the draft's logical size if the
    /// write reaches past its current end. Extension relies on ordinary
    /// sparse-file semantics: seeking past the current end of a regular
    /// file and writing there reads back as zeros in the gap, on every
    /// platform this crate targets — the same assumption `BlockCache`
    /// makes for its `data` file.
    pub fn write(&mut self, remote_path: &str, offset: u64, data: &[u8]) -> Result<()> {
        let hash = hash16(remote_path);
        self.mark_unsynced(&hash, remote_path)?;

        let data_path = self.data_path_for_hash(&hash);
        let mut file = OpenOptions::new()
            .write(true)
            .open(&data_path)
            .with_context(|| format!("failed to open {}", data_path.display()))?;
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(data)?;
        drop(file);

        let seq = self.next_seq();
        let entry = self.entries.get_mut(&hash).expect("checked above");
        entry.size = entry.size.max(offset + data.len() as u64);
        entry.last_write_unix = now_unix();
        entry.write_seq = seq;
        entry.attempted = false;
        entry.copy_uri = None;
        write_meta(&self.root, &hash, entry, None)?;
        Ok(())
    }

    /// Reads up to `len` bytes starting at `offset`. Like the vfs read
    /// path (and POSIX `read(2)`), a request that reaches past the
    /// current end of the file is silently truncated to whatever remains
    /// rather than erroring or zero-padding — a read entirely at or past
    /// EOF returns an empty result.
    pub fn read(&mut self, remote_path: &str, offset: u64, len: u32) -> Result<Bytes> {
        let hash = hash16(remote_path);
        let Some(entry) = self.entries.get(&hash) else {
            anyhow::bail!("no draft open for {remote_path}");
        };
        if offset >= entry.size {
            return Ok(Bytes::new());
        }
        let want = (len as u64).min(entry.size - offset);

        let data_path = self.data_path_for_hash(&hash);
        let mut file = fs::File::open(&data_path)
            .with_context(|| format!("failed to open {}", data_path.display()))?;
        file.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![0u8; want as usize];
        file.read_exact(&mut buf)
            .with_context(|| format!("failed to read {}", data_path.display()))?;
        Ok(Bytes::from(buf))
    }

    /// Resizes the draft to exactly `size`: extends with zero bytes (a
    /// bigger file) or discards the tail (a smaller one) — `File::set_len`
    /// gives both for free on a regular file.
    pub fn truncate(&mut self, remote_path: &str, size: u64) -> Result<()> {
        let hash = hash16(remote_path);
        self.mark_unsynced(&hash, remote_path)?;

        let data_path = self.data_path_for_hash(&hash);
        let file = OpenOptions::new()
            .write(true)
            .open(&data_path)
            .with_context(|| format!("failed to open {}", data_path.display()))?;
        file.set_len(size)
            .with_context(|| format!("failed to set length of {}", data_path.display()))?;
        drop(file);

        let seq = self.next_seq();
        let entry = self.entries.get_mut(&hash).expect("checked above");
        entry.size = size;
        entry.last_write_unix = now_unix();
        entry.write_seq = seq;
        entry.attempted = false;
        entry.copy_uri = None;
        write_meta(&self.root, &hash, entry, None)?;
        Ok(())
    }

    /// Records on the disk that the draft's content is about to change,
    /// before it does: once per flushed state, not per write. A power loss
    /// can then never leave half-written content described as complete.
    fn mark_unsynced(&mut self, hash: &str, remote_path: &str) -> Result<()> {
        let entry = self
            .entries
            .get_mut(hash)
            .ok_or_else(|| anyhow::anyhow!("no draft open for {remote_path}"))?;
        if !entry.unsynced {
            entry.unsynced = true;
            let uploaded = entry.uploaded.take();
            if let Err(err) = write_meta(&self.root, hash, entry, Some(&self.syncer)) {
                entry.unsynced = false;
                entry.uploaded = uploaded;
                return Err(err);
            }
        }
        entry.uploaded = None;
        entry.last_write = std::time::Instant::now();
        Ok(())
    }

    pub fn size(&self, remote_path: &str) -> Option<u64> {
        self.entries.get(&hash16(remote_path)).map(|e| e.size)
    }

    /// The draft's `(size, mtime_unix)`, one hash for both — what the
    /// facade's attribute overlay (D3) reads per listed entry.
    pub fn overlay(&self, remote_path: &str) -> Option<(u64, i64)> {
        self.entries.get(&hash16(remote_path)).map(|e| (e.size, e.last_write_unix))
    }

    /// What an upload of the draft would send right now.
    fn snapshot(&self, remote_path: &str) -> Option<Snapshot> {
        let hash = hash16(remote_path);
        self.entries.get(&hash).map(|e| Snapshot {
            data_path: self.data_path_for_hash(&hash),
            content: fs::File::open(self.data_path_for_hash(&hash)).ok(),
            size: e.size,
            mtime_secs: e.last_write_unix,
            seq: e.write_seq,
            base_etag: e.base_etag.clone(),
        })
    }

    pub fn state(&self, remote_path: &str) -> Option<DraftState> {
        self.entries.get(&hash16(remote_path)).map(|e| e.state.clone())
    }

    /// The draft's last local write time, unix seconds. Used by the facade's
    /// `getattr`/`readdir`/`lookup` overlay (D3): a drafted file's mtime
    /// must reflect the local edit, not the server's last-known timestamp.
    pub fn mtime_unix(&self, remote_path: &str) -> Option<i64> {
        self.entries.get(&hash16(remote_path)).map(|e| e.last_write_unix)
    }

    /// Overwrites the draft's state, unconditionally — this method itself
    /// enforces no transition rules; the write-back queue is what owns the
    /// state machine's discipline:
    /// - `Editing -> Pending`: only `Vfs::close`, when the closing handle
    ///   leaves a dirty draft behind (arms the debounce timer).
    /// - `Pending -> Editing`: only `Vfs::open`, and only after
    ///   `WriteBackQueue::cancel` reports it actually stopped the armed
    ///   timer — never on a draft already `Uploading` or one that already
    ///   exhausted its retries (see `open`'s doc for why).
    /// - `Pending -> Uploading`: only `WriteBackQueue::process`, right
    ///   before it hands the draft's bytes to the uploader.
    /// - `Uploading -> Pending`: `WriteBackQueue::process` on a failed
    ///   attempt (after exhausting `UPLOAD_RETRIES`), or `DraftStore::open`
    ///   demoting a draft found `Uploading` after a crash (Task 6).
    /// - `Uploading -> `(removed)`: `WriteBackQueue::process` on success —
    ///   the draft is deleted outright, not moved to a fourth state.
    ///
    /// Leaving `Editing` flushes the content if it was not. Between `Editing`
    /// and `Pending` nothing else needs the disk: `open` takes one for the
    /// other.
    pub fn set_state(&mut self, remote_path: &str, s: DraftState) -> Result<()> {
        let flush_content = s != DraftState::Editing;
        self.change_state(remote_path, s, flush_content)
    }

    /// `Editing -> Pending` for a frontend that has the content flushed when
    /// its client asks for it (`Vfs::close_unflushed`). The queue does it
    /// otherwise, at the end of the debounce.
    pub(crate) fn queue_unflushed(&mut self, remote_path: &str) -> Result<()> {
        self.change_state(remote_path, DraftState::Pending, false)
    }

    fn change_state(&mut self, remote_path: &str, s: DraftState, flush_content: bool) -> Result<()> {
        let hash = hash16(remote_path);
        let entry = self
            .entries
            .get_mut(&hash)
            .ok_or_else(|| anyhow::anyhow!("no draft open for {remote_path}"))?;
        // `attempted` and `uploaded` are what a restart must know about.
        let mut record =
            s == DraftState::Uploading || entry.state == DraftState::Uploading || entry.uploaded.is_some();
        // Mutated in memory BEFORE the fallible persist below, deliberately:
        // a caller relying on this method to reflect a state change it has
        // already otherwise committed to (e.g. `Vfs::open`'s reopen-cancel,
        // which only calls this after `WriteBackQueue::cancel` has
        // irreversibly `abort()`ed the debounce timer) sees that commitment
        // survive in memory even if the disk write below fails — only the
        // persisted copy is at risk, never the running process's own view.
        entry.attempted |= s == DraftState::Uploading;
        entry.state = s;
        if self.fail_next_set_state {
            self.fail_next_set_state = false;
            anyhow::bail!(
                "test hook: injected set_state persistence failure for {remote_path} \
                 (see fail_next_set_state_for_tests)"
            );
        }
        // The bytes first: a state that reaches the disk must never
        // describe content that did not (closing the file is the moment
        // its content is final, see `write_meta`).
        let flushing = flush_content && entry.unsynced;
        if flushing {
            flush(&self.syncer, Durable::File(self.root.join(&hash).join("data")))?;
            entry.unsynced = false;
            record = true;
        }
        if record {
            if let Err(err) = write_meta(&self.root, &hash, entry, Some(&self.syncer)) {
                entry.unsynced |= flushing;
                return Err(err);
            }
        }
        Ok(())
    }

    /// Makes what was written survive a power cut, whatever the draft's
    /// state, and leaves that state alone. Nothing to do for a path without
    /// a draft, or one already flushed.
    pub fn flush(&mut self, remote_path: &str) -> Result<()> {
        let Some(Unflushed { data, seq, .. }) = self.unflushed(remote_path) else { return Ok(()) };
        flush(&self.syncer, Durable::File(data))?;
        self.flushed(remote_path, seq)
    }

    /// The drafts `flush` has something to do for.
    pub fn unsynced(&self) -> Vec<String> {
        self.entries.values().filter(|e| e.unsynced).map(|e| e.remote_path.clone()).collect()
    }

    /// What [`flush_draft`] needs to flush the draft without holding the
    /// store; `None` when there is nothing to flush.
    pub(crate) fn unflushed(&self, remote_path: &str) -> Option<Unflushed> {
        let hash = hash16(remote_path);
        let entry = self.entries.get(&hash).filter(|e| e.unsynced)?;
        Some(Unflushed { data: self.data_path_for_hash(&hash), seq: entry.write_seq, syncer: self.syncer.clone() })
    }

    /// Records that the content numbered `seq` is on the disk. Written since,
    /// the draft still has bytes that may not be: it stays `unsynced`.
    fn flushed(&mut self, remote_path: &str, seq: u64) -> Result<()> {
        let hash = hash16(remote_path);
        let Some(entry) = self.entries.get_mut(&hash).filter(|e| e.unsynced && e.write_seq == seq) else {
            return Ok(());
        };
        entry.unsynced = false;
        let recorded = write_meta(&self.root, &hash, entry, Some(&self.syncer));
        entry.unsynced = recorded.is_err();
        recorded
    }

    /// Test-only: replaces what flushes to the disk, to count or fail it.
    pub fn set_syncer_for_tests(&mut self, syncer: Syncer) {
        self.syncer = syncer;
    }

    /// Test-only: makes the very next `set_state` call fail as if its disk
    /// persist step failed, without touching disk at all. See
    /// `fail_next_set_state`'s field doc for why this exists and what it
    /// pins — a caller must never let a terminal event it owes (because it
    /// already made some OTHER commitment irreversible, like aborting a
    /// timer) sit downstream of this fallible call.
    pub fn fail_next_set_state_for_tests(&mut self) {
        self.fail_next_set_state = true;
    }

    /// See `Entry::attempted`.
    pub fn attempted(&self, remote_path: &str) -> bool {
        self.entries.get(&hash16(remote_path)).is_some_and(|e| e.attempted)
    }

    /// See `Entry::copy_uri`.
    fn copy_uri(&self, remote_path: &str) -> Option<String> {
        self.entries.get(&hash16(remote_path)).and_then(|e| e.copy_uri.clone())
    }

    /// The content numbered `seq` is about to be sent to `uri` as a conflict
    /// copy. Nothing to remember if the draft was written since.
    fn set_copy_uri(&mut self, remote_path: &str, uri: &str, seq: u64) -> Result<()> {
        let hash = hash16(remote_path);
        let Some(entry) = self.entries.get_mut(&hash).filter(|e| e.write_seq == seq) else { return Ok(()) };
        entry.copy_uri = Some(uri.to_string());
        write_meta(&self.root, &hash, entry, Some(&self.syncer))
    }

    /// See `Entry::incomplete`.
    pub fn incomplete(&self, remote_path: &str) -> bool {
        self.entries.get(&hash16(remote_path)).is_some_and(|e| e.incomplete)
    }

    /// See `Entry::uploaded`.
    pub fn is_uploaded(&self, remote_path: &str) -> bool {
        self.entries.get(&hash16(remote_path)).is_some_and(|e| e.uploaded.is_some())
    }

    /// Back to `Editing` after an upload, because a handle is still open on
    /// the file. `uploaded`: the upload carried all of the content.
    /// `diverged`: see `Entry::diverged`.
    fn keep_for_handles(&mut self, remote_path: &str, uploaded: bool, diverged: bool) -> Result<()> {
        let hash = hash16(remote_path);
        let stamp = fs::metadata(self.data_path_for_hash(&hash)).ok().map(|data| DataStamp::of(&data));
        if let Some(entry) = self.entries.get_mut(&hash) {
            entry.uploaded = if uploaded { stamp } else { None };
            entry.diverged = diverged;
        }
        self.set_state(remote_path, DraftState::Editing)
    }

    /// The drafts of files deleted while open (`crate::deleted_open`): never
    /// uploaded, gone with the file's last close or at the next mount.
    pub(crate) fn deleted_open(&self) -> Vec<String> {
        self.entries.values().map(|e| &e.remote_path).filter(|path| is_deleted_open_path(path)).cloned().collect()
    }

    /// The drafts being edited whose content is not on the server.
    pub fn editing(&self) -> Vec<String> {
        self.entries
            .values()
            .filter(|e| e.state == DraftState::Editing && e.uploaded.is_none())
            .map(|e| e.remote_path.clone())
            .collect()
    }

    /// Those of `editing` left alone for `idle`, and whether any other may
    /// get there later.
    fn idle_edits(&self, idle: Duration) -> (Vec<String>, bool) {
        let mut due = Vec::new();
        let mut later = false;
        for entry in self.entries.values() {
            if entry.state != DraftState::Editing
                || entry.uploaded.is_some()
                || entry.diverged
                || is_deleted_open_path(&entry.remote_path)
            {
                continue;
            }
            if entry.last_write.elapsed() >= idle {
                due.push(entry.remote_path.clone());
            } else {
                later = true;
            }
        }
        (due, later)
    }

    pub fn base_etag(&self, remote_path: &str) -> Option<String> {
        self.entries.get(&hash16(remote_path)).map(|e| e.base_etag.clone())
    }

    /// Whether any draft's path is STRICTLY nested under `prefix`
    /// (`prefix` + "/" + anything) — deliberately excludes an exact match
    /// on `prefix` itself. A plain file with its own draft (not open) may
    /// still be renamed: `Vfs::rename` migrates that draft in place via
    /// `rename` above, and this method must stay a no-op for that case
    /// (a file has no descendants, so the exact-match exclusion never even
    /// applies to it in practice — it only matters for a DIRECTORY's own
    /// path, which never has a draft of its own).
    ///
    /// Used by `Vfs::rename`'s subtree EBUSY guard: renaming a directory
    /// must be refused while any descendant file has unsaved/unsettled
    /// content, because `rename` above only ever migrates the ONE exact
    /// path handed to it — a descendant's draft left un-migrated would
    /// keep targeting the OLD (renamed-away) path, and its eventual upload
    /// would resurrect the just-renamed directory there with the user's
    /// edit inside, while the new location keeps stale content. Denying
    /// the whole rename is deliberately simpler than teaching `rename`
    /// (the method) to migrate a whole subtree of drafts at once.
    ///
    /// The drafts of files deleted while open (`deleted_open`) do not count:
    /// they never upload, so waiting for that would never end. `Vfs::rename`
    /// moves them along.
    pub fn has_draft_strictly_under(&self, prefix: &str) -> bool {
        let nested = format!("{prefix}/");
        self.entries.values().any(|e| e.remote_path.starts_with(&nested) && !is_deleted_open_path(&e.remote_path))
    }

    /// Names of the never-uploaded drafts (empty `base_etag`: created here,
    /// no remote counterpart yet) sitting directly in the folder
    /// `dir_path`. After a restart the tree is rebuilt from server
    /// listings alone, which have never heard of these files: `Vfs`
    /// overlays them from here so they stay visible (and `create` keeps
    /// answering EEXIST instead of truncating their only copy).
    pub fn local_only_children(&self, dir_path: &str) -> Vec<String> {
        self.local_only
            .get(dir_path)
            .into_iter()
            .flat_map(|names| names.values().flatten().cloned())
            .collect()
    }

    /// The exact name of the never-uploaded draft in `dir_path` named
    /// `name` (equal under NFC, exact spelling first), if any — one entry
    /// of `local_only_children`, without listing the folder.
    pub fn local_only_child(&self, dir_path: &str, name: &str) -> Option<String> {
        let spellings = self.local_only.get(dir_path)?.get(&crate::tree::to_nfc(name))?;
        spellings.iter().find(|n| *n == name).or_else(|| spellings.first()).cloned()
    }

    /// Puts `entry` in `entries` (replacing any entry under `hash`) and in
    /// the `local_only` index if it belongs there.
    fn insert_entry(&mut self, hash: String, entry: Entry) {
        self.take_entry(&hash);
        if entry.base_etag.is_empty() {
            if let Some((dir, _)) = entry.remote_path.rsplit_once('/') {
                let name = uri_name(&entry.remote_path);
                if !name.is_empty() {
                    self.local_only
                        .entry(dir.to_string())
                        .or_default()
                        .entry(crate::tree::to_nfc(&name))
                        .or_default()
                        .push(name);
                }
            }
        }
        self.entries.insert(hash, entry);
    }

    /// Takes `hash`'s entry out of `entries` and of the `local_only` index.
    fn take_entry(&mut self, hash: &str) -> Option<Entry> {
        let entry = self.entries.remove(hash)?;
        if let Some((dir, _)) = entry.remote_path.rsplit_once('/') {
            if let Some(names) = self.local_only.get_mut(dir) {
                let name = uri_name(&entry.remote_path);
                let nfc = crate::tree::to_nfc(&name);
                if let Some(spellings) = names.get_mut(&nfc) {
                    spellings.retain(|n| *n != name);
                    if spellings.is_empty() {
                        names.remove(&nfc);
                    }
                }
                if names.is_empty() {
                    self.local_only.remove(dir);
                }
            }
        }
        Some(entry)
    }

    fn next_seq(&mut self) -> u64 {
        self.last_seq += 1;
        self.last_seq
    }

    /// Which content the draft holds — see `Entry::write_seq`'s doc.
    pub fn write_seq(&self, remote_path: &str) -> Option<u64> {
        self.entries.get(&hash16(remote_path)).map(|e| e.write_seq)
    }

    /// Rebases the draft onto a new remote etag. Only the write-back queue
    /// calls this, and only after an in-place upload landed a snapshot of a
    /// draft that was written again mid-flight: the server now holds the
    /// snapshot under `etag`, so the surviving draft's next conflict check
    /// (D5) must compare against THAT, or it would flag the draft's own
    /// landed upload as someone else's conflicting edit.
    pub fn set_base_etag(&mut self, remote_path: &str, etag: &str) -> Result<()> {
        let hash = hash16(remote_path);
        let mut entry = self
            .take_entry(&hash)
            .ok_or_else(|| anyhow::anyhow!("no draft open for {remote_path}"))?;
        entry.base_etag = etag.to_string();
        entry.attempted = false;
        let persisted = write_meta(&self.root, &hash, &entry, Some(&self.syncer));
        self.insert_entry(hash, entry);
        persisted
    }

    /// The path the Uploader reads the draft's bytes from directly.
    pub fn data_path(&self, remote_path: &str) -> Option<PathBuf> {
        let hash = hash16(remote_path);
        self.entries.contains_key(&hash).then(|| self.data_path_for_hash(&hash))
    }

    /// Deletes the draft's whole directory. Idempotent: removing a path
    /// with no draft is a no-op rather than an error, matching
    /// `BlockCache::remove_entry`'s style.
    pub fn remove(&mut self, remote_path: &str) -> Result<()> {
        let hash = hash16(remote_path);
        self.take_entry(&hash);
        let dir = self.entry_dir(&hash);
        if dir.exists() {
            fs::remove_dir_all(&dir)
                .with_context(|| format!("failed to remove draft dir {}", dir.display()))?;
            flush(&self.syncer, Durable::Dir(self.root.clone()))?;
        }
        Ok(())
    }

    /// Moves a draft to a new remote path (Task 10: the file being edited
    /// gets renamed remotely while a draft is open on it). `new_base_etag`
    /// (phase 4 task 3, R2): when `Some`, rebases the draft onto that etag
    /// in the SAME persisted `write_meta` call this method already makes —
    /// folded in here rather than left to a separate `set_base_etag` call
    /// afterward, specifically so a crash (or a cancelled future) between
    /// the two can never leave the migrated draft on disk with its path
    /// moved but its base etag NOT yet adopted (an empty base etag replayed
    /// on restart is exactly the doomed-40004-retry-loop shape `Vfs::
    /// rename`'s drafted-source bridge exists to avoid — see its call site
    /// for the full story). `None` is the ordinary Task 10 rename with no
    /// identity adoption involved.
    ///
    /// Whatever step fails or is cut by a crash, the draft survives under
    /// one of its two names: the metadata moves first, in place, then the
    /// directory. `open` finishes a move cut in between, by filing each
    /// draft under the path its metadata names. On error the draft stays
    /// under `from`, and `to`'s own is untouched.
    pub fn rename(&mut self, from: &str, to: &str, new_base_etag: Option<&str>) -> Result<()> {
        let from_hash = hash16(from);
        let to_hash = hash16(to);
        let current = self
            .entries
            .get(&from_hash)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("no draft open for {from}"))?;
        let mut renamed = current.clone();
        renamed.remote_path = to.to_string();
        if let Some(etag) = new_base_etag {
            renamed.base_etag = etag.to_string();
        }

        let moved = write_meta(&self.root, &from_hash, &renamed, Some(&self.syncer)).and_then(|()| {
            if to_hash == from_hash { Ok(()) } else { self.replace_dir(&from_hash, &to_hash) }
        });
        if let Err(err) = moved {
            if let Err(undo) = write_meta(&self.root, &from_hash, &current, Some(&self.syncer)) {
                tracing::warn!(remote_path = from, err = %format!("{undo:#}"), "drafts: failed to restore a draft whose rename failed");
            }
            return Err(err);
        }
        self.take_entry(&from_hash);
        self.insert_entry(to_hash.clone(), renamed);

        // Done: what is left only tidies up.
        let replaced = self.root.join(format!("{to_hash}{REPLACED}"));
        if replaced.exists() {
            delete_orphaned_dir(&to_hash, &replaced);
        }
        if let Err(err) = flush(&self.syncer, Durable::Dir(self.root.clone())) {
            tracing::warn!(remote_path = to, err = %format!("{err:#}"), "drafts: a draft's rename may not survive a power loss");
        }
        Ok(())
    }

    /// Puts the directory `from_hash` in the place of `to_hash`. The one it
    /// replaces is moved aside, not deleted, until that worked.
    fn replace_dir(&self, from_hash: &str, to_hash: &str) -> Result<()> {
        let (from_dir, to_dir) = (self.entry_dir(from_hash), self.entry_dir(to_hash));
        let aside = self.root.join(format!("{to_hash}{REPLACED}"));
        if aside.exists() {
            fs::remove_dir_all(&aside).with_context(|| format!("failed to clear {}", aside.display()))?;
        }
        let replacing = to_dir.exists();
        if replacing {
            fs::rename(&to_dir, &aside).with_context(|| format!("failed to move {} aside", to_dir.display()))?;
        }
        if let Err(err) = fs::rename(&from_dir, &to_dir) {
            if replacing {
                if let Err(undo) = fs::rename(&aside, &to_dir) {
                    tracing::warn!(dir = %aside.display(), err = %undo, "drafts: failed to put a draft back");
                }
            }
            return Err(err).with_context(|| format!("failed to rename {} to {}", from_dir.display(), to_dir.display()));
        }
        Ok(())
    }

    /// How many files have local changes the server does not have yet:
    /// every draft, whatever its state, except those kept only for a handle
    /// still open (`Entry::uploaded`) and those of files already deleted
    /// (`deleted_open`).
    pub fn len(&self) -> usize {
        self.entries.values().filter(|e| e.uploaded.is_none() && !is_deleted_open_path(&e.remote_path)).count()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Remote paths of every draft waiting to be uploaded or currently
    /// being uploaded — what Task 8's flusher and startup resume loop
    /// iterate over. Not those of files deleted while open (`deleted_open`).
    ///
    /// Ordering is UNSPECIFIED and MUST NOT be relied on: this iterates
    /// `entries`, a `HashMap`, so the order is arbitrary and can change
    /// between calls even with no mutation in between. That's safe here
    /// because the write-back queue treats its pending drafts as an
    /// unordered set, not a FIFO — `WriteBackQueue::retry_pending` fires
    /// one independent upload attempt per path (each drains through the
    /// same serializing `upload_gate`, but which one goes first has no
    /// observable effect: every draft's own `base_etag`/conflict check/
    /// retry outcome is computed purely from that draft's own state, never
    /// from another draft's). If a future caller ever needs a stable or
    /// prioritized drain order, that ordering has to be added explicitly
    /// here (e.g. sorting by `last_write_unix`) — do not assume `pending()`
    /// already provides one.
    ///
    /// Includes `Uploading` entries deliberately: at startup they've always
    /// already been demoted to `Pending` by `DraftStore::open` before this
    /// is ever called, but `WriteBackQueue::retry_pending` also calls this
    /// mid-process, where a `Uploading` entry can be one a panicked cycle
    /// left behind rather than one truly still
    /// in flight — `retry_pending` is what tells the two apart and recovers
    /// the former.
    pub fn pending(&self) -> Vec<String> {
        self.entries
            .values()
            .filter(|e| matches!(e.state, DraftState::Pending | DraftState::Uploading))
            .filter(|e| !is_deleted_open_path(&e.remote_path))
            .map(|e| e.remote_path.clone())
            .collect()
    }

    fn entry_dir(&self, hash: &str) -> PathBuf {
        self.root.join(hash)
    }

    fn data_path_for_hash(&self, hash: &str) -> PathBuf {
        self.entry_dir(hash).join("data")
    }
}

// ---------------------------------------------------------------------
// The queue half (Task 8): debounced write-back, real uploads, conflict
// copies, retry. Everything above this point is pure disk logic; from here
// on this module does HTTP (through `cloudreve_uploader::Uploader`) and
// owns background tokio tasks.
// ---------------------------------------------------------------------

/// Total attempts made for one draft's upload before parking it back
/// `Pending` and giving up until the next `retry_pending_uploads` (or app
/// restart). Pinned for the whole phase-2 write path.
pub const UPLOAD_RETRIES: u32 = 3;

/// First delay before a parked draft is retried on its own — see
/// `WriteBackQueue::schedule_parked_retry`.
pub const PARKED_RETRY_BASE: Duration = Duration::from_secs(30);
/// Longest delay between two automatic retries of a parked draft.
pub const PARKED_RETRY_MAX: Duration = Duration::from_secs(600);

/// Backoff slept between upload attempts, indexed by attempt number (after
/// the first failure sleeps `UPLOAD_RETRY_BACKOFF[0]`, after the second
/// `UPLOAD_RETRY_BACKOFF[1]`, then the third and final attempt runs with no
/// further wait).
pub const UPLOAD_RETRY_BACKOFF: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(5)];

/// A no-op progress sink: the write-back queue doesn't report per-chunk
/// progress anywhere (unlike `cloudreve-sync`'s foreground upload task,
/// nothing in this crate is watching it yet).
struct NoOpProgress;

impl cloudreve_uploader::ProgressCallback for NoOpProgress {
    fn on_progress(&self, _update: cloudreve_uploader::ProgressUpdate) {}
}

/// The write-back queue: debounces a closed draft, then drains it through
/// the real chunked uploader. All fields are cheaply `Clone`-able (every one
/// is an `Arc` or a plain sender) so a background task can own a copy that
/// outlives the `&Vfs` call that spawned it — required since `tokio::spawn`
/// demands `'static`.
///
/// Cheaply `Clone` on purpose: `arm`/`retry_pending` each hand a clone to a
/// spawned task rather than threading `Arc<Self>` through, which would force
/// every call site to already hold one.
#[derive(Clone)]
pub struct WriteBackQueue {
    client: Arc<cloudreve_api::Client>,
    tree: Arc<crate::tree::VfsTree>,
    drafts: Arc<TokioMutex<DraftStore>>,
    /// The facade's block cache — the queue's only use of it is the purge on
    /// upload success: the moment an upload replaces the file's remote
    /// content, every block cached for that path (materialization-era bytes
    /// under the pre-upload etag) is stale, and the etag-mismatch check in
    /// `BlockCache::read_block` alone can't retire them — a fresh open can
    /// still key the OLD etag while the server's listing lags behind the
    /// upload (the same lag that makes D6's etag refresh best-effort).
    cache: Arc<TokioMutex<crate::cache::BlockCache>>,
    /// Downloads a remote file to compare it with a draft — see
    /// `already_landed`.
    http: reqwest::Client,
    events: mpsc::UnboundedSender<crate::vfs::VfsEvent>,
    /// Serializes actual upload attempts: the plan is explicit that the
    /// queue drains sequentially, one upload at a time (YAGNI on
    /// parallelism) — held for a whole draft's processing (conflict check
    /// through final state), not just the upload call itself.
    upload_gate: Arc<TokioMutex<()>>,
    /// The upload cycles queued and not started yet, by remote path: one
    /// ticket from `schedule` until the cycle gets the `upload_gate` and
    /// takes its draft (`claim`). Whatever takes a ticket out of here owns
    /// ending its cycle, so a reopen, a delete or a rename stops a queued
    /// upload just as well while it waits behind another one.
    tickets: Arc<StdMutex<HashMap<String, Ticket>>>,
    /// Identifies each ticket, so a task only ever claims its own.
    next_ticket: Arc<std::sync::atomic::AtomicU64>,
    /// Outstanding work items: one per ticket, then one per running cycle.
    /// `wait_for_writeback_idle` polls this to zero.
    busy: Arc<AtomicUsize>,
    /// Test-overridable so the suite doesn't have to sit through the real
    /// 2s debounce (or the 1s/5s retry backoff) on every run. Not
    /// `#[cfg(test)]`: integration tests under `tests/` link this crate
    /// compiled *without* `cfg(test)`, so a cfg-gated method would be
    /// invisible to them. Kept honest instead by naming and by living only
    /// here, never read by any non-test-only call site.
    debounce: Arc<StdMutex<Duration>>,
    retry_backoff: Arc<StdMutex<[Duration; 2]>>,
    /// Base delay before a draft parked by failed attempts is retried on
    /// its own (see [`WriteBackQueue::schedule_parked_retry`]); doubles per
    /// consecutive parking, capped at [`PARKED_RETRY_MAX`].
    parked_retry_base: Arc<StdMutex<Duration>>,
    parked_retry_scheduled: Arc<std::sync::atomic::AtomicBool>,
    parked_retry_streak: Arc<std::sync::atomic::AtomicU32>,
    /// Remote paths whose cycle is running (`process`), kept by a
    /// [`RunGuard`] so a panic cannot leave one behind. Tells a draft that
    /// merely looks `Uploading` in `DraftStore` (its cycle panicked) from
    /// one being uploaded. Locked after `drafts` and `tickets`.
    in_flight: Arc<StdMutex<HashMap<String, Flight>>>,
    /// Paths a rename or a delete is working on, with how many: no cycle
    /// starts for them meanwhile — see [`WriteBackQueue::hold`].
    held: Arc<StdMutex<HashMap<String, usize>>>,
    /// How many handles are open on each path, counted from before the open
    /// looks for a draft: an upload that lands must not remove a draft some
    /// handle reads and writes. Read under the `drafts` lock.
    open_handles: Arc<StdMutex<HashMap<String, usize>>>,
    /// Test-overridable [`IDLE_FLUSH`].
    idle_flush: Arc<StdMutex<Duration>>,
    /// Whether `watch_idle`'s task is running.
    idle_watch: Arc<std::sync::atomic::AtomicBool>,
    /// Test-only fault injection: when `true`, the NEXT `process` call
    /// panics right before handing the draft's bytes to the uploader
    /// (after the `Uploading` state transition has already landed, exactly
    /// like a real panic partway through an upload attempt would). Not
    /// `#[cfg(test)]` — same reasoning as `debounce`'s field doc. Exists to
    /// pin the `in_flight` scope-guard fix above: `Vfs::
    /// panic_next_upload_for_tests`/`tests/write_back.rs`'s panic test.
    panic_next_upload: Arc<StdMutex<bool>>,
    /// Test-only pause right after the upload, past the first "deleted
    /// mid-upload?" check — see `pause_before_settle_for_tests`.
    settle_pause: Arc<StdMutex<Option<Arc<crate::vfs::CreatePauseHook>>>>,
    /// Rate-limits the per-file upload failure WARN.
    log_limiter: Arc<crate::ratelimit::RateLimiter>,
    /// Paths deleted (`Vfs::unlink`) while their upload was in flight —
    /// see [`WriteBackQueue::discard_in_flight`]. `process` checks it at
    /// the end of the cycle and undoes whatever the upload put on the
    /// server instead of settling the (already removed) draft.
    discarded: Arc<StdMutex<HashSet<String>>>,
    /// Flipped once by [`WriteBackQueue::shutdown`] (the drive was deleted,
    /// or the app is quitting) and never back: from then on nothing in this
    /// queue may reach the server again. `true` is also what every `run`
    /// selects on, so an upload already under way is dropped mid-request
    /// instead of finishing with the tokens of a drive that no longer
    /// exists. A `watch` rather than a bare flag so a waiting task wakes.
    stopped: Arc<tokio::sync::watch::Sender<bool>>,
    /// Names the drive in this queue's log lines — see `Vfs::set_drive_label`.
    drive: Arc<StdMutex<Arc<str>>>,
}

/// A queued upload cycle — see `WriteBackQueue::tickets`.
struct Ticket {
    id: u64,
    task: tokio::task::JoinHandle<()>,
    /// Ends the debounce early.
    start_now: Arc<tokio::sync::Notify>,
    /// Whether the debounce is over, or was asked to end.
    due: bool,
}

/// Scope guard for one running cycle, from `claim` on: gives back its
/// `in_flight` entry and its `busy` unit however it ends — return, shutdown
/// dropping it, or panic. A panic leaves the draft `Uploading` with nothing
/// scheduled for it: the parked-retry sweep picks it up.
struct RunGuard<'a> {
    queue: &'a WriteBackQueue,
    remote_path: &'a str,
}

impl Drop for RunGuard<'_> {
    fn drop(&mut self) {
        self.queue.in_flight.lock().unwrap().remove(self.remote_path);
        self.queue.discarded.lock().unwrap().remove(self.remote_path);
        self.queue.busy.fetch_sub(1, Ordering::SeqCst);
        if std::thread::panicking() {
            self.queue.schedule_parked_retry();
        }
    }
}

/// A running upload cycle — see `WriteBackQueue::in_flight`.
#[derive(Default)]
struct Flight {
    /// Asked to stop — see `WriteBackQueue::supersede`.
    superseded: bool,
    /// Set once the cycle starts sending.
    uploader: Option<Arc<Uploader>>,
}

/// What became of a ticket when its turn came.
enum Claim {
    Started,
    /// Taken back meanwhile (reopen, rename, delete, shutdown), or its draft
    /// is gone.
    Void,
    /// Its path is held: try again later.
    Held,
}

/// Keeps upload cycles from starting for some paths until dropped.
pub(crate) struct Hold<'a> {
    queue: &'a WriteBackQueue,
    paths: Vec<String>,
}

impl Drop for Hold<'_> {
    fn drop(&mut self) {
        let mut held = self.queue.held.lock().unwrap();
        for path in &self.paths {
            if let Some(count) = held.get_mut(path) {
                *count -= 1;
                if *count == 0 {
                    held.remove(path);
                }
            }
        }
    }
}

/// One open handle counted in `WriteBackQueue::open_handles`: given back on
/// drop if the open fails, or by `handle_closed` once `keep` was called.
pub(crate) struct OpenCount<'a> {
    queue: &'a WriteBackQueue,
    path: Option<String>,
}

impl OpenCount<'_> {
    pub(crate) fn keep(mut self) {
        self.path = None;
    }
}

impl Drop for OpenCount<'_> {
    fn drop(&mut self) {
        if let Some(path) = &self.path {
            self.queue.handle_closed(path);
        }
    }
}

/// How far one cycle's upload got.
enum Attempt {
    /// Every byte acknowledged, not confirmed yet (`confirm_upload`).
    Sent { uri: String, copy: bool },
    /// On the server, in place.
    Landed { etag: String },
    /// On the server, as a conflict copy at `uri`.
    Copied { uri: String },
    /// `terminal`: trying again cannot help. `copy`: while uploading a
    /// conflict copy.
    Failed { err: anyhow::Error, terminal: bool, copy: bool },
}

/// Cancels an [`Uploader`]'s chunk workers when dropped — a no-op once its
/// upload has returned.
struct CancelOnDrop<'a>(&'a Uploader);

impl Drop for CancelOnDrop<'_> {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

impl WriteBackQueue {
    pub fn new(
        client: Arc<cloudreve_api::Client>,
        tree: Arc<crate::tree::VfsTree>,
        drafts: Arc<TokioMutex<DraftStore>>,
        cache: Arc<TokioMutex<crate::cache::BlockCache>>,
        http: reqwest::Client,
        events: mpsc::UnboundedSender<crate::vfs::VfsEvent>,
    ) -> Self {
        Self {
            client,
            tree,
            drafts,
            cache,
            http,
            events,
            upload_gate: Arc::new(TokioMutex::new(())),
            tickets: Arc::new(StdMutex::new(HashMap::new())),
            next_ticket: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            busy: Arc::new(AtomicUsize::new(0)),
            debounce: Arc::new(StdMutex::new(WRITEBACK_DEBOUNCE)),
            retry_backoff: Arc::new(StdMutex::new(UPLOAD_RETRY_BACKOFF)),
            parked_retry_base: Arc::new(StdMutex::new(PARKED_RETRY_BASE)),
            parked_retry_scheduled: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            parked_retry_streak: Arc::new(std::sync::atomic::AtomicU32::new(0)),
            in_flight: Arc::new(StdMutex::new(HashMap::new())),
            held: Arc::new(StdMutex::new(HashMap::new())),
            open_handles: Arc::new(StdMutex::new(HashMap::new())),
            idle_flush: Arc::new(StdMutex::new(IDLE_FLUSH)),
            idle_watch: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            panic_next_upload: Arc::new(StdMutex::new(false)),
            settle_pause: Arc::new(StdMutex::new(None)),
            log_limiter: Arc::default(),
            discarded: Arc::new(StdMutex::new(HashSet::new())),
            stopped: Arc::new(tokio::sync::watch::channel(false).0),
            drive: Arc::new(StdMutex::new(Arc::from(""))),
        }
    }

    fn is_stopped(&self) -> bool {
        *self.stopped.borrow()
    }

    pub(crate) fn set_drive_label(&self, label: &str) {
        *self.drive.lock().unwrap() = Arc::from(label);
    }

    pub(crate) fn drive_label(&self) -> Arc<str> {
        self.drive.lock().unwrap().clone()
    }

    /// Stops this queue for good — see `Vfs::shutdown`. Idempotent. Armed
    /// cycles are aborted (their drafts stay on disk, `Pending`, picked up
    /// by the next launch's resume); a running one is dropped at its next
    /// poll; `arm`, `retry_pending` and the parked-retry sweep all turn into
    /// no-ops.
    pub fn shutdown(&self) {
        self.stopped.send_replace(true);
        let tickets: Vec<_> = self.tickets.lock().unwrap().drain().collect();
        for (_path, ticket) in tickets {
            ticket.task.abort();
            self.busy.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Test-only: makes the very next `process` call panic right before it
    /// would hand the draft's bytes to the uploader — see the
    /// `panic_next_upload` field's doc.
    /// Test-only: every upload pauses once it landed and passed its first
    /// "deleted mid-upload?" check, until `hook.resume` — the window an
    /// unlink used to slip through (see `settle_uploaded_draft`).
    pub fn pause_before_settle_for_tests(&self, hook: Arc<crate::vfs::CreatePauseHook>) {
        *self.settle_pause.lock().unwrap() = Some(hook);
    }

    pub fn panic_next_upload_for_tests(&self) {
        *self.panic_next_upload.lock().unwrap() = true;
    }

    /// Test-only override for the debounce delay. See the `debounce`
    /// field's doc for why this isn't `#[cfg(test)]`.
    pub fn set_debounce_for_tests(&self, d: Duration) {
        *self.debounce.lock().unwrap() = d;
    }

    /// Test-only override for the retry backoff. Also shortens the
    /// uploader's own per-chunk retries. See the `debounce` field's doc —
    /// same reasoning applies here.
    pub fn set_retry_backoff_for_tests(&self, backoff: [Duration; 2]) {
        *self.retry_backoff.lock().unwrap() = backoff;
    }

    /// Test-only: overrides [`IDLE_FLUSH`].
    pub fn set_idle_flush_for_tests(&self, idle: Duration) {
        *self.idle_flush.lock().unwrap() = idle;
    }

    pub(crate) fn handle_opened(&self, remote_path: &str) -> OpenCount<'_> {
        *self.open_handles.lock().unwrap().entry(remote_path.to_string()).or_insert(0) += 1;
        OpenCount { queue: self, path: Some(remote_path.to_string()) }
    }

    pub(crate) fn handle_closed(&self, remote_path: &str) {
        let mut open = self.open_handles.lock().unwrap();
        if let Some(count) = open.get_mut(remote_path) {
            *count -= 1;
            if *count == 0 {
                open.remove(remote_path);
            }
        }
    }

    pub(crate) fn has_handles(&self, remote_path: &str) -> bool {
        self.open_handles.lock().unwrap().contains_key(remote_path)
    }

    /// Makes sure files being edited get uploaded even if they are never
    /// closed: once left alone for [`IDLE_FLUSH`]. Called after every write;
    /// one task watches over all of them and ends with the last. A write
    /// after the upload simply uploads again: the draft stays while the
    /// file is open (`Entry::uploaded`) and is rebased on what landed.
    pub(crate) fn watch_idle(&self) {
        if self.is_stopped() || self.idle_watch.swap(true, Ordering::SeqCst) {
            return;
        }
        let this = self.clone();
        let mut stopped = self.stopped.subscribe();
        tokio::spawn(async move {
            loop {
                let idle = *this.idle_flush.lock().unwrap();
                tokio::select! {
                    _ = tokio::time::sleep((idle / 4).max(Duration::from_millis(5))) => {}
                    _ = stopped.wait_for(|s| *s) => return,
                }
                let mut drafts = this.drafts.lock().await;
                let (due, later) = drafts.idle_edits(idle);
                for path in due {
                    if let Err(err) = drafts.set_state(&path, DraftState::Pending) {
                        tracing::warn!(remote_path = %path, err = %format!("{err:#}"), "writeback: failed to persist an idle draft's queued state");
                    }
                    this.schedule(path, Duration::ZERO);
                }
                if !later {
                    // Still under the lock: a write that comes next finds
                    // nobody watching, and starts over.
                    this.idle_watch.store(false, Ordering::SeqCst);
                    return;
                }
            }
        });
    }

    /// Test-only: overrides [`PARKED_RETRY_BASE`].
    pub fn set_parked_retry_delay_for_tests(&self, base: Duration) {
        *self.parked_retry_base.lock().unwrap() = base;
    }

    /// A draft just parked `Pending` after every attempt failed (server
    /// hiccup, network blip): retry it on its own after a while instead of
    /// waiting for the next live-update reconnect or app restart, which on
    /// a stable connection can be hours away while the file looks saved.
    /// One delayed `retry_pending` sweep at a time covers every parked
    /// draft; the delay doubles per consecutive parking (30 s, 1 min, ...
    /// capped at 10 min) and resets on the next successful upload.
    fn schedule_parked_retry(&self) {
        if self.parked_retry_scheduled.swap(true, Ordering::SeqCst) {
            return;
        }
        let streak = self.parked_retry_streak.fetch_add(1, Ordering::SeqCst).min(5);
        let delay = (*self.parked_retry_base.lock().unwrap() * 2u32.pow(streak)).min(PARKED_RETRY_MAX);
        let this = self.clone();
        let mut stopped = self.stopped.subscribe();
        tokio::spawn(async move {
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                // Shut down: no sweep, and no task left holding the
                // drive's client for up to ten minutes.
                _ = stopped.wait_for(|s| *s) => return,
            }
            this.parked_retry_scheduled.store(false, Ordering::SeqCst);
            this.retry_pending().await;
        });
    }

    /// Arms the debounce timer for a draft just parked `Pending` by
    /// `Vfs::close`. Emits `UploadQueued` immediately — the draft IS queued
    /// from this point on, even though the actual upload attempt waits out
    /// the debounce first.
    pub fn arm(&self, remote_path: String) {
        let debounce = *self.debounce.lock().unwrap();
        self.schedule(remote_path, debounce);
    }

    /// Queues an upload cycle for `remote_path`, to start after `delay`.
    /// Replaces the one already queued for it, if any. The one place an
    /// upload starts from: never for a file deleted while open
    /// (`crate::deleted_open`), which would put it back in the cloud.
    fn schedule(&self, remote_path: String, delay: Duration) {
        if is_deleted_open_path(&remote_path) {
            return;
        }
        // Held throughout: `shutdown` sets `stopped` before it drains the
        // tickets, and the task looks for its ticket only once it exists.
        let mut tickets = self.tickets.lock().unwrap();
        if self.is_stopped() {
            return;
        }
        if let Some(replaced) = tickets.remove(&remote_path) {
            replaced.task.abort();
            self.busy.fetch_sub(1, Ordering::SeqCst);
            let _ = self
                .events
                .send(crate::vfs::VfsEvent::UploadCancelled { remote_path: remote_path.clone() });
        }
        self.busy.fetch_add(1, Ordering::SeqCst);
        let _ = self
            .events
            .send(crate::vfs::VfsEvent::UploadQueued { remote_path: remote_path.clone() });

        let id = self.next_ticket.fetch_add(1, Ordering::SeqCst);
        let start_now = Arc::new(tokio::sync::Notify::new());
        let (this, path, now) = (self.clone(), remote_path.clone(), start_now.clone());
        let task = tokio::spawn(async move {
            if !delay.is_zero() {
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    _ = now.notified() => {}
                }
            }
            // Its turn may be long to come behind other uploads: what was
            // closed without a flush (`Vfs::close_unflushed`) must not wait
            // for it.
            let unflushed = this.drafts.lock().await.unflushed(&path);
            if let Some(unflushed) = unflushed {
                if let Err(err) = flush_draft(&this.drafts, &path, unflushed).await {
                    tracing::warn!(remote_path = %path, err = %format!("{err:#}"), "writeback: failed to flush a draft to the disk");
                }
            }
            this.run(path, id).await;
        });
        tickets.insert(remote_path, Ticket { id, task, start_now, due: delay.is_zero() });
    }

    /// Marks `remote_path` as deleted while its upload is in flight
    /// (`Vfs::unlink` of a file being uploaded). Returns whether an upload
    /// was actually in flight. Its bytes may already be on the server: it
    /// ends when it can, then deletes whatever it created and ends as
    /// `UploadCancelled` — instead of bringing the deleted file back on the server, or reporting a
    /// failure for a file the user no longer has.
    pub fn discard_in_flight(&self, remote_path: &str) -> bool {
        let in_flight = self.in_flight.lock().unwrap();
        if !in_flight.contains_key(remote_path) {
            return false;
        }
        self.discarded.lock().unwrap().insert(remote_path.to_string());
        true
    }

    /// Takes [`Self::discard_in_flight`] back: the file could not be
    /// deleted after all.
    pub fn keep_in_flight(&self, remote_path: &str) {
        self.discarded.lock().unwrap().remove(remote_path);
    }

    /// Queues `remote_path`'s draft again if nothing is left to upload it.
    pub async fn requeue_if_stranded(&self, remote_path: &str) {
        {
            let mut drafts = self.drafts.lock().await;
            match drafts.state(remote_path) {
                Some(DraftState::Pending | DraftState::Uploading) if self.is_unscheduled(remote_path) => {}
                _ => return,
            }
            if let Err(err) = drafts.set_state(remote_path, DraftState::Pending) {
                tracing::warn!(remote_path, err = %format!("{err:#}"), "writeback: failed to persist a draft's queued state");
            }
        }
        self.arm(remote_path.to_string());
    }

    /// Whether an upload cycle for `remote_path` is running right now.
    pub fn is_in_flight(&self, remote_path: &str) -> bool {
        self.in_flight.lock().unwrap().contains_key(remote_path)
    }

    /// Asks the running upload of `remote_path` to stop: its file is being
    /// renamed, replaced or deleted. Returns whether one was running. It
    /// ends shortly after (`is_in_flight` turns false), its draft queued
    /// again — or settled, if the bytes were on the server already.
    pub fn supersede(&self, remote_path: &str) -> bool {
        let mut in_flight = self.in_flight.lock().unwrap();
        let Some(flight) = in_flight.get_mut(remote_path) else { return false };
        flight.superseded = true;
        if let Some(uploader) = &flight.uploader {
            uploader.cancel();
        }
        true
    }

    fn is_superseded(&self, remote_path: &str) -> bool {
        self.in_flight.lock().unwrap().get(remote_path).is_some_and(|f| f.superseded)
    }

    /// Whether the running cycle has no reason to go on.
    fn is_called_off(&self, remote_path: &str) -> bool {
        self.is_discarded(remote_path) || self.is_superseded(remote_path)
    }

    /// Sleeps for `delay`, less if the cycle is called off.
    async fn pause(&self, remote_path: &str, delay: Duration) {
        let end = tokio::time::Instant::now() + delay;
        while tokio::time::Instant::now() < end && !self.is_called_off(remote_path) {
            tokio::time::sleep_until(end.min(tokio::time::Instant::now() + Duration::from_millis(50))).await;
        }
    }

    /// Keeps the queue away from `paths` while their entries change on the
    /// server: an upload to a name being moved or deleted would bring it
    /// back. Queued cycles wait; the running one, if any, is the caller's to
    /// wait for or stop — looked for after this call, none can be missed.
    pub(crate) fn hold(&self, paths: &[&str]) -> Hold<'_> {
        let mut held = self.held.lock().unwrap();
        for path in paths {
            *held.entry(path.to_string()).or_insert(0) += 1;
        }
        Hold { queue: self, paths: paths.iter().map(|p| p.to_string()).collect() }
    }

    fn is_discarded(&self, remote_path: &str) -> bool {
        self.discarded.lock().unwrap().contains(remote_path)
    }

    /// End of a cycle whose file was deleted mid-upload (see
    /// [`Self::discard_in_flight`]): best-effort removal of what the upload
    /// created at `uploaded_uri`, if anything, then `UploadCancelled`.
    async fn finish_discarded(&self, remote_path: &str, uploaded_uri: Option<&str>) {
        use cloudreve_api::api::ExplorerApi;
        if let Some(uploaded_uri) = uploaded_uri {
            if let Err(err) = self
                .client
                .delete_files(&cloudreve_api::models::explorer::DeleteFileService {
                    uris: vec![uploaded_uri.to_string()],
                    unlink: None,
                    skip_soft_delete: None,
                })
                .await
            {
                tracing::warn!(remote_path, err = %format!("{err:#}"), "writeback: failed to delete the upload of a file deleted meanwhile");
            }
            self.tree.invalidate_path(uploaded_uri).await;
        }
        self.tree.invalidate_path(remote_path).await;
        let _ = self
            .events
            .send(crate::vfs::VfsEvent::UploadCancelled { remote_path: remote_path.to_string() });
    }

    /// Cancels the upload cycle queued for `remote_path`, still in its
    /// debounce or waiting behind another upload. Returns whether there was
    /// one: `false` means the draft's upload is running, or that the draft
    /// is parked after failed attempts — the caller (`Vfs::open`) flips the
    /// draft back to `Editing` only on `true`.
    pub fn cancel(&self, remote_path: &str) -> bool {
        match self.tickets.lock().unwrap().remove(remote_path) {
            Some(ticket) => {
                ticket.task.abort();
                self.busy.fetch_sub(1, Ordering::SeqCst);
                true
            }
            None => false,
        }
    }

    /// Whether nothing is queued or running for `remote_path`: a `Pending`
    /// draft then only waits for the parked-retry sweep.
    pub fn is_unscheduled(&self, remote_path: &str) -> bool {
        !self.tickets.lock().unwrap().contains_key(remote_path) && !self.is_in_flight(remote_path)
    }

    /// Queues the draft `Vfs::rename` just moved from `old_path` to
    /// `new_path`, whatever its cycle was doing: in its debounce, waiting
    /// behind another upload, parked after failures, or not queued yet
    /// because the rename landed between the last handle's close and the
    /// queuing of its draft. No handle is open on it (the caller checked),
    /// so nothing else would. A fresh debounce only delays the upload a
    /// little.
    pub async fn follow_rename(&self, old_path: &str, new_path: &str) {
        if self.cancel(old_path) {
            // Closes the old path's cycle (see `VfsEvent`); `arm` below
            // opens one under the new path, unless the file was deleted
            // while open (`schedule`).
            let _ = self.events.send(if is_deleted_open_path(new_path) {
                crate::vfs::VfsEvent::UploadCancelled { remote_path: old_path.to_string() }
            } else {
                crate::vfs::VfsEvent::UploadRenamed { from: old_path.to_string(), to: new_path.to_string() }
            });
        }
        {
            let mut drafts = self.drafts.lock().await;
            match drafts.state(new_path) {
                None => return,
                Some(DraftState::Pending) => {}
                Some(_) => {
                    if let Err(err) = drafts.set_state(new_path, DraftState::Pending) {
                        tracing::warn!(remote_path = new_path, err = %format!("{err:#}"), "writeback: failed to persist a renamed draft's queued state");
                    }
                }
            }
        }
        self.arm(new_path.to_string());
    }

    /// Queues every draft waiting for its upload to start right away,
    /// bypassing the debounce. Returns how many this call got moving: a
    /// draft being uploaded, or already about to be, is left alone, so two
    /// overlapping calls never upload one draft twice.
    ///
    /// Also recovers a draft left `Uploading` by a cycle that panicked
    /// (`in_flight` proves nothing is processing it any more).
    pub async fn retry_pending(&self) -> usize {
        if self.is_stopped() {
            return 0;
        }
        let mut started = 0;
        let mut drafts = self.drafts.lock().await;
        for path in drafts.pending() {
            if self.is_in_flight(&path) {
                continue;
            }
            if let Some(ticket) = self.tickets.lock().unwrap().get_mut(&path) {
                if !ticket.due {
                    ticket.due = true;
                    ticket.start_now.notify_one();
                    started += 1;
                }
                continue;
            }
            if drafts.state(&path) == Some(DraftState::Uploading) {
                if let Err(err) = drafts.set_state(&path, DraftState::Pending) {
                    tracing::warn!(remote_path = %path, err = %format!("{err:#}"), "writeback: failed to demote a stranded Uploading draft");
                }
            }
            self.schedule(path, Duration::ZERO);
            started += 1;
        }
        started
    }

    /// Queues each of `paths` for immediate upload: `Vfs::new`'s resume of
    /// the drafts the last session left, read off the store before it is
    /// shared — no lock, no await needed there.
    pub(crate) fn enqueue_immediate(&self, paths: Vec<String>) {
        for path in paths {
            self.schedule(path, Duration::ZERO);
        }
    }

    /// Resolves once nothing is armed, queued, or uploading. Polling rather
    /// than a `Notify` on purpose: the busy count changes from several
    /// independent places (arm, cancel, run's completion), and a short poll
    /// is far simpler to get race-free than threading a condvar-style wake
    /// through all of them for a method only tests and shutdown call.
    pub async fn wait_idle(&self) {
        while self.busy.load(Ordering::SeqCst) > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Runs one draft's whole processing cycle behind `upload_gate`
    /// (sequential draining), once `ticket` is still the draft's own.
    async fn run(&self, remote_path: String, ticket: u64) {
        let mut stopped = self.stopped.subscribe();
        // `shutdown` drops the cycle wherever it is — waiting for the gate,
        // or mid-request (the draft stays on disk; `DraftStore::open`
        // demotes a leftover `Uploading` at the next launch).
        tokio::select! {
            biased;
            _ = stopped.wait_for(|s| *s) => {}
            _ = async {
                let _gate = loop {
                    let gate = self.upload_gate.lock().await;
                    match self.claim(&remote_path, ticket).await {
                        Claim::Started => break gate,
                        Claim::Void => return,
                        Claim::Held => {}
                    }
                    // Without the gate: the others can go first.
                    drop(gate);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                };
                let _guard = RunGuard { queue: self, remote_path: &remote_path };
                self.process(&remote_path).await;
            } => {}
        }
    }

    /// Turns `ticket` into a running cycle. Atomic with every draft
    /// transition, under the `drafts` lock.
    async fn claim(&self, remote_path: &str, ticket: u64) -> Claim {
        let drafts = self.drafts.lock().await;
        let mut tickets = self.tickets.lock().unwrap();
        if tickets.get(remote_path).map(|t| t.id) != Some(ticket) {
            return Claim::Void;
        }
        // Kept until `in_flight` has the path: see `hold`.
        let held = self.held.lock().unwrap();
        if held.contains_key(remote_path) {
            return Claim::Held;
        }
        tickets.remove(remote_path);
        if drafts.state(remote_path) != Some(DraftState::Pending) {
            self.busy.fetch_sub(1, Ordering::SeqCst);
            let _ = self
                .events
                .send(crate::vfs::VfsEvent::UploadCancelled { remote_path: remote_path.to_string() });
            return Claim::Void;
        }
        self.in_flight.lock().unwrap().insert(remote_path.to_string(), Flight::default());
        Claim::Started
    }

    /// D5 (conflict check) + upload + D6 (success promotion) / retry, for
    /// one draft. Never propagates an error: every failure mode here ends
    /// in a well-defined draft state and an event, not a panic or a
    /// silently dropped future.
    async fn process(&self, remote_path: &str) {
        let Some(base_etag) = self.drafts.lock().await.base_etag(remote_path) else {
            return; // draft vanished (e.g. removed concurrently) — nothing to do.
        };

        let started = std::time::Instant::now();
        // D5: only a draft with a remote counterpart can conflict with
        // anything. A brand-new file's `base_etag` is empty by construction
        // (see `Vfs::create`) and never conflicts here — but an earlier
        // upload of it may have landed unconfirmed.
        //
        // A draft that may have lost bytes to a power cut never replaces the
        // server's version, changed or not.
        let (attempted, incomplete) = {
            let drafts = self.drafts.lock().await;
            (drafts.attempted(remote_path), drafts.incomplete(remote_path))
        };
        let mut conflict_copy = incomplete && !base_etag.is_empty();
        // From here on, not only during the upload itself: a write landing
        // while the checks below run must be noticed by the settling.
        if let Err(err) =
            self.drafts.lock().await.set_state(remote_path, DraftState::Uploading)
        {
            tracing::warn!(remote_path, err = %format!("{err:#}"), "writeback: failed to mark draft Uploading");
        }
        if !base_etag.is_empty() || attempted {
            match self.server_file(remote_path).await {
                Ok(Some(current)) if etag_of(&current) != base_etag => {
                    if attempted {
                        if let Some(sent) = self.already_landed(remote_path, &current).await {
                            self.finish_in_place(remote_path, sent, etag_of(&current), started).await;
                            return;
                        }
                    }
                    conflict_copy |= !base_etag.is_empty();
                }
                Ok(_) => {}
                // Its last upload may have landed: sending it again blindly
                // could turn that into a false conflict. Later.
                Err(err) if attempted => {
                    self.park_failed(remote_path, err.context("failed to check the last upload"), false).await;
                    return;
                }
                Err(err) => {
                    tracing::warn!(
                        remote_path,
                        err = %format!("{err:#}"),
                        "writeback: conflict check failed, uploading in place anyway"
                    );
                }
            }
        }

        // `snapshot_seq` is captured in the same lock hold as the size the
        // uploader will declare: any write acknowledged after this point may
        // or may not make it into the bytes the uploader reads off disk, so
        // the success handler below treats "seq changed since the snapshot"
        // as "the draft must survive and re-upload" — conservatively
        // re-uploading a write that happened to land in time, never losing
        // one that didn't.
        let Some(sent) = self.drafts.lock().await.snapshot(remote_path) else {
            return; // draft vanished mid-flight.
        };

        let params = UploadParams {
            local_path: sent.data_path.clone(),
            remote_uri: remote_path.to_string(),
            file_size: sent.size,
            mime_type: None,
            last_modified: Some(sent.mtime_secs.saturating_mul(1000)),
            overwrite: !base_etag.is_empty(),
            previous_version: base_etag.clone(),
            task_id: format!("vfs-writeback-{remote_path}"),
            drive_id: "vfs".to_string(),
        };

        // Test-only fault injection (phase 4, this task) — see
        // `panic_next_upload`'s field doc. Deliberately placed here: the
        // `Uploading` state transition above has already landed, exactly
        // like a real panic mid-upload would leave the draft.
        {
            let mut panic_flag = self.panic_next_upload.lock().unwrap();
            if *panic_flag {
                *panic_flag = false;
                drop(panic_flag);
                panic!(
                    "writeback: test-injected panic during upload for {remote_path} \
                     (see panic_next_upload_for_tests)"
                );
            }
        }

        let backoff = *self.retry_backoff.lock().unwrap();
        let uploader =
            Arc::new(Uploader::new(self.client.clone(), Arc::new(NoSessionStore), self.uploader_config()));
        if let Some(flight) = self.in_flight.lock().unwrap().get_mut(remote_path) {
            if flight.superseded {
                uploader.cancel(); // asked before there was anything to stop
            }
            flight.uploader = Some(uploader.clone());
        }
        // The uploader sends its chunks from tasks of its own: dropping this
        // future (`shutdown`, see `run`) must also stop those.
        let _cancel_chunks = CancelOnDrop(&uploader);

        let attempt = self.upload_draft(remote_path, params, conflict_copy, &sent, &uploader).await;

        // Deleted while this upload ran (`Vfs::unlink`, see
        // `discard_in_flight`): its draft is gone, so there is nothing to
        // settle or retry — only to undo what may have landed.
        if self.is_discarded(remote_path) {
            self.undo_discarded(remote_path, attempt, &sent).await;
            return;
        }

        let pause = self.settle_pause.lock().unwrap().clone();
        if let Some(hook) = pause {
            hook.parked.notify_one();
            hook.resume.notified().await;
        }

        // The server acknowledged every chunk; the draft goes away only once
        // it also says the file is there, whole.
        let attempt = match attempt {
            Attempt::Sent { uri, copy } => match self.confirm_upload(remote_path, &uri, sent.size, backoff).await {
                Ok(_) if copy => Attempt::Copied { uri },
                Ok(etag) => Attempt::Landed { etag },
                Err(err) => Attempt::Failed { err, terminal: false, copy },
            },
            other => other,
        };
        if matches!(attempt, Attempt::Failed { .. }) && self.is_discarded(remote_path) {
            self.undo_discarded(remote_path, attempt, &sent).await;
            return;
        }

        match attempt {
            Attempt::Landed { etag } => self.finish_in_place(remote_path, sent, etag, started).await,
            Attempt::Copied { uri: conflict_path } => {
                // The original is untouched by design (D5): only
                // invalidate both paths so a subsequent lookup sees the
                // new copy and refetches the original's now-known-
                // divergent state, and drop the draft — its content is
                // safe under the copy. UNLESS the draft was written
                // again while this upload was in flight: then only the
                // snapshot is safe under the copy, and the draft (with
                // its acknowledged newer bytes) must survive and re-arm
                // — see `settle_uploaded_draft`.
                self.tree.invalidate_path(&conflict_path).await;
                self.tree.invalidate_path(remote_path).await;
                let Some(rearm) = self.settle_uploaded_draft(remote_path, sent.seq, &sent.base_etag, None).await else {
                    self.finish_discarded(remote_path, Some(&conflict_path)).await;
                    return;
                };
                tracing::info!(
                    drive = %self.drive_label(),
                    original = remote_path,
                    copy = %conflict_path,
                    "writeback: changed on the server meanwhile, local version saved as a conflict copy"
                );
                let _ = self.events.send(crate::vfs::VfsEvent::ConflictSaved {
                    original: remote_path.to_string(),
                    conflict_copy: conflict_path,
                });
                if rearm {
                    self.arm(remote_path.to_string());
                }
            }
            failed @ Attempt::Failed { .. } if self.is_superseded(remote_path) => {
                self.finish_superseded(remote_path, sent, failed, started).await
            }
            Attempt::Failed { err, terminal, .. } => self.park_failed(remote_path, err, terminal).await,
            Attempt::Sent { .. } => unreachable!("resolved by confirm_upload above"),
        }
    }

    /// Ends a cycle stopped by [`Self::supersede`]: the draft goes back in
    /// the queue — unless the stop came too late and the server has it all,
    /// which the next cycle would otherwise take for someone else's edit.
    async fn finish_superseded(
        &self,
        remote_path: &str,
        sent: Snapshot,
        failed: Attempt,
        started: std::time::Instant,
    ) {
        if let Ok(Some(current)) = self.server_file(remote_path).await {
            if etag_of(&current) != sent.base_etag
                && self.already_landed(remote_path, &current).await.is_some_and(|now| now.seq == sent.seq)
            {
                self.finish_in_place(remote_path, sent, etag_of(&current), started).await;
                return;
            }
        }
        let discarded = {
            let mut drafts = self.drafts.lock().await;
            // Deleted while the server was asked: the delete gave up waiting
            // for this cycle, dropped the draft and left the rest to it. Under
            // the lock it drops the draft with, so either this sees it or the
            // draft is still there to be dropped.
            let discarded = self.is_discarded(remote_path);
            if !discarded && drafts.state(remote_path) == Some(DraftState::Uploading) {
                if let Err(err) = drafts.set_state(remote_path, DraftState::Pending) {
                    tracing::warn!(remote_path, err = %format!("{err:#}"), "writeback: failed to persist a stopped upload's queued state");
                }
            }
            discarded
        };
        if discarded {
            self.undo_discarded(remote_path, failed, &sent).await;
            return;
        }
        let _ = self
            .events
            .send(crate::vfs::VfsEvent::UploadCancelled { remote_path: remote_path.to_string() });
        self.arm(remote_path.to_string());
    }

    /// Sends the draft's bytes: in place, or next to the server's version as
    /// a conflict copy when `copy` says so — or when the server refuses the
    /// upload in place because the file there is not the one this draft
    /// started from: created by someone else since `Vfs::create` found the
    /// name free (`ObjectExisted`), or changed since the conflict check
    /// (`StaleVersion`). Someone else's file is never replaced: the only
    /// drafts allowed to replace a file carry its etag, because they started
    /// from it or were renamed over it (`Vfs::rename`).
    ///
    /// The server's file may also be this very draft, landed by an attempt
    /// whose answer got lost: `already_landed` tells.
    async fn upload_draft(
        &self,
        remote_path: &str,
        params: UploadParams,
        copy: bool,
        sent: &Snapshot,
        uploader: &Uploader,
    ) -> Attempt {
        let backoff = *self.retry_backoff.lock().unwrap();
        if !copy {
            let err = match self.retry_upload(remote_path, uploader, &params, backoff).await {
                Ok(()) => return Attempt::Sent { uri: params.remote_uri, copy: false },
                Err(err) => err,
            };
            if !is_name_taken(&err) || self.is_called_off(remote_path) {
                return Attempt::Failed { err, terminal: false, copy: false };
            }
            match self.server_file(remote_path).await {
                Ok(Some(current)) if current.file_type == file_type::FOLDER => {
                    // This facade never deletes a folder to make room for a
                    // file, and a retry can only fail the same way.
                    tracing::warn!(remote_path, "writeback: a folder took the file's name on the server");
                    return Attempt::Failed { err, terminal: true, copy: false };
                }
                Ok(Some(current)) => {
                    if self.already_landed(remote_path, &current).await.is_some_and(|now| now.seq == sent.seq) {
                        return Attempt::Landed { etag: etag_of(&current) };
                    }
                }
                Ok(None) => return Attempt::Failed { err, terminal: false, copy: false }, // gone again: next cycle
                Err(resolve_err) => {
                    tracing::warn!(remote_path, err = %format!("{resolve_err:#}"), "writeback: failed to look at the file that took the name");
                    return Attempt::Failed { err, terminal: false, copy: false };
                }
            }
        }
        self.upload_conflict_copy(remote_path, uploader, params, sent, backoff).await
    }

    /// Up to `UPLOAD_RETRIES` attempts of the same request, sleeping
    /// `backoff` between failures. Ends early once trying again is
    /// pointless: the name is taken, or the cycle was called off.
    async fn retry_upload(
        &self,
        remote_path: &str,
        uploader: &Uploader,
        params: &UploadParams,
        backoff: [Duration; 2],
    ) -> Result<()> {
        let mut last_err = None;
        for attempt in 0..UPLOAD_RETRIES {
            match uploader.upload(params.clone(), NoOpProgress).await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    let give_up = is_name_taken(&err) || self.is_called_off(remote_path);
                    last_err = Some(err);
                    if give_up {
                        break;
                    }
                    if attempt + 1 < UPLOAD_RETRIES {
                        self.pause(remote_path, backoff[attempt as usize]).await;
                    }
                }
            }
        }
        Err(last_err.expect("the loop always records an error before falling through"))
    }

    /// Uploads a conflict copy next to `remote_path`, searching for a free
    /// name if the same-day name (`conflict_copy_path`) is taken by an earlier
    /// conflict copy. `params`: those of the upload in place.
    ///
    /// REACTIVE (retry on `ObjectExisted`) rather than a proactive listing
    /// probe on purpose: another writer could still land the same name
    /// between a probe and this upload, while the server's own "that name is
    /// taken" is atomic. The transient-retry budget is spent per candidate
    /// name.
    ///
    /// The copy may be there already: sent by an earlier cycle that could not
    /// confirm it (`Entry::copy_uri`), or by an attempt of this one whose
    /// answer got lost, which is then what takes the name.
    async fn upload_conflict_copy(
        &self,
        remote_path: &str,
        uploader: &Uploader,
        mut params: UploadParams,
        sent: &Snapshot,
        backoff: [Duration; 2],
    ) -> Attempt {
        let earlier = self.drafts.lock().await.copy_uri(remote_path);
        if let Some(uri) = earlier {
            match self.holds_copy(&uri, sent).await {
                Ok(true) => return Attempt::Copied { uri },
                Ok(false) => {}
                // Later, rather than a second copy.
                Err(err) => {
                    let err = err.context("failed to check the last conflict copy");
                    return Attempt::Failed { err, terminal: false, copy: true };
                }
            }
        }
        params.overwrite = false;
        params.previous_version = String::new();
        for n in 1..=MAX_CONFLICT_NAME_ATTEMPTS {
            params.remote_uri = conflict_copy_path(remote_path, n);
            if let Err(err) = self.drafts.lock().await.set_copy_uri(remote_path, &params.remote_uri, sent.seq) {
                tracing::warn!(remote_path, err = %format!("{err:#}"), "writeback: failed to record where a conflict copy goes");
            }
            match self.retry_upload(remote_path, uploader, &params, backoff).await {
                Ok(()) => return Attempt::Sent { uri: params.remote_uri, copy: true },
                Err(err) if is_name_taken(&err) && !self.is_called_off(remote_path) => {
                    if matches!(self.holds_copy(&params.remote_uri, sent).await, Ok(true)) {
                        return Attempt::Copied { uri: params.remote_uri };
                    }
                }
                Err(err) => return Attempt::Failed { err, terminal: false, copy: true },
            }
        }
        let err = anyhow::anyhow!(
            "writeback: exhausted {MAX_CONFLICT_NAME_ATTEMPTS} conflict-name candidates for {remote_path} — \
             refusing to keep searching indefinitely or silently overwrite an unrelated file"
        );
        Attempt::Failed { err, terminal: false, copy: true }
    }

    /// Ends a cycle whose file was deleted meanwhile: whatever this upload
    /// put on the server goes too — and only that. A refused upload leaves
    /// someone else's file alone; one that failed may still have landed, which
    /// only the file's content proves. What cannot be compared stays.
    async fn undo_discarded(&self, remote_path: &str, attempt: Attempt, sent: &Snapshot) {
        let landed = match attempt {
            Attempt::Sent { uri, .. } | Attempt::Copied { uri } => Some(uri),
            Attempt::Landed { .. } => Some(remote_path.to_string()),
            Attempt::Failed { err, copy, .. } if copy || is_name_taken(&err) => None,
            Attempt::Failed { .. } => match self.server_file(remote_path).await {
                Ok(Some(file)) if file.size == sent.size as i64 && file.file_type == file_type::FILE => {
                    match self.same_content(remote_path, &etag_of(&file), sent).await {
                        Ok(same) => same.then(|| remote_path.to_string()),
                        Err(err) => {
                            tracing::warn!(remote_path, err = %format!("{err:#}"), "writeback: failed to tell whose file took the name of a deleted one, leaving it");
                            None
                        }
                    }
                }
                _ => None,
            },
        };
        self.finish_discarded(remote_path, landed.as_deref()).await;
    }

    /// Ends a cycle whose bytes are on the server, in place, under
    /// `new_etag` (D6): purge the file's now-stale block-cache entry so
    /// every future read refetches rather than serving pre-upload content
    /// (the etag-mismatch check alone can't retire blocks while a listing
    /// still reports the old etag), and settle the draft: removed if
    /// untouched since the upload's snapshot, kept and re-armed if written
    /// again mid-flight.
    async fn finish_in_place(&self, remote_path: &str, sent: Snapshot, new_etag: String, started: std::time::Instant) {
        // Before the draft (and its size/mtime overlay) goes away: the tree
        // must already report what was uploaded, or getattr flips back to
        // the listing's view — see `VfsTree::record_upload`.
        self.tree.record_upload(remote_path, sent.size, sent.mtime_secs, &new_etag).await;
        if let Err(err) = self.cache.lock().await.purge(remote_path) {
            tracing::warn!(
                remote_path,
                err = %format!("{err:#}"),
                "writeback: failed to purge stale blocks after upload"
            );
        }
        let Some(rearm) = self.settle_uploaded_draft(remote_path, sent.seq, &sent.base_etag, Some(&new_etag)).await else {
            self.finish_discarded(remote_path, Some(remote_path)).await;
            return;
        };
        tracing::info!(
            drive = %self.drive_label(),
            remote_path,
            bytes = sent.size,
            duration_ms = started.elapsed().as_millis() as u64,
            "writeback: upload done"
        );
        self.parked_retry_streak.store(0, Ordering::SeqCst);
        let _ = self.events.send(crate::vfs::VfsEvent::UploadSucceeded {
            remote_path: remote_path.to_string(),
            new_etag,
        });
        if rearm {
            self.arm(remote_path.to_string());
        }
    }

    /// What the server holds at `uri` right now (`None`: nothing), asked
    /// directly: `VfsTree`'s own lookups answer nothing for a folder not
    /// browsed since the launch.
    pub(crate) async fn server_file(&self, uri: &str) -> Result<Option<FileResponse>> {
        use cloudreve_api::api::ExplorerApi;
        let request =
            GetFileInfoService { uri: Some(uri.to_string()), id: None, extended: None, folder_summary: None };
        match self.client.get_file_info(&request).await {
            Ok(file) => Ok(Some(file)),
            // See `VfsTree::refresh_attrs` for these two codes.
            Err(cloudreve_api::ApiError::ApiError { code: 40016 | 404, .. }) => Ok(None),
            Err(err) => Err(err).context("failed to fetch remote file info"),
        }
    }

    /// Checks that the file an upload of `size` bytes just produced at
    /// `uri` is on the server, whole, and returns its etag. Asked up to
    /// [`UPLOAD_RETRIES`] times. A server that cannot tell counts as a
    /// failure: the draft stays, parked on the ordinary retry schedule, and
    /// the next cycle recognizes the upload if it did land
    /// (`already_landed`) instead of sending it again.
    async fn confirm_upload(&self, remote_path: &str, uri: &str, size: u64, backoff: [Duration; 2]) -> Result<String> {
        let mut last = None;
        for attempt in 0..UPLOAD_RETRIES {
            let why = match self.server_file(uri).await {
                Ok(Some(file)) if file.size == size as i64 => return Ok(etag_of(&file)),
                Ok(Some(file)) => anyhow::anyhow!(
                    "the upload finished but the server reports {} bytes instead of {size}",
                    file.size
                ),
                Ok(None) => anyhow::anyhow!("the upload finished but the server does not have the file"),
                Err(err) => err.context("the upload finished but could not be confirmed"),
            };
            last = Some(why);
            if self.is_called_off(remote_path) {
                break;
            }
            if attempt + 1 < UPLOAD_RETRIES {
                self.pause(remote_path, backoff[attempt as usize]).await;
            }
        }
        Err(last.expect("the loop always records an error before falling through"))
    }

    /// Whether `current`, the server's file at `remote_path`, is this
    /// draft's own content: an earlier upload of it landed and was never
    /// confirmed. Proven by comparing the bytes, never assumed. Anything
    /// that prevents the comparison answers no: the draft then goes up as a
    /// conflict copy, a duplicate at worst.
    async fn already_landed(&self, remote_path: &str, current: &FileResponse) -> Option<Snapshot> {
        let sent = self.drafts.lock().await.snapshot(remote_path)?;
        if current.file_type != file_type::FILE || current.size != sent.size as i64 {
            return None;
        }
        match self.same_content(remote_path, &etag_of(current), &sent).await {
            Ok(true) => Some(sent),
            Ok(false) => None,
            Err(err) => {
                tracing::warn!(remote_path, err = %format!("{err:#}"), "writeback: failed to compare the server's copy with the draft");
                None
            }
        }
    }

    /// Whether the server's file at `uri` has the content of `sent`.
    async fn holds_copy(&self, uri: &str, sent: &Snapshot) -> Result<bool> {
        match self.server_file(uri).await? {
            Some(file) if file.file_type == file_type::FILE && file.size == sent.size as i64 => {
                self.same_content(uri, &etag_of(&file), sent).await
            }
            _ => Ok(false),
        }
    }

    async fn same_content(&self, remote_path: &str, etag: &str, sent: &Snapshot) -> Result<bool> {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};
        const STALLED: Duration = Duration::from_secs(60);
        let key = crate::cache::FileKey { remote_path: remote_path.to_string(), etag: etag.to_string() };
        let url = crate::vfs::fetch_download_url(&self.client, &key).await?;
        let mut response = tokio::time::timeout(STALLED, self.http.get(url).send())
            .await?
            .and_then(reqwest::Response::error_for_status)
            .map_err(reqwest::Error::without_url)?;
        let content = sent.content.as_ref().context("the draft's content cannot be read")?;
        let mut local = tokio::fs::File::from_std(content.try_clone()?);
        local.seek(SeekFrom::Start(0)).await?;
        let (mut mine, mut compared) = (Vec::new(), 0u64);
        while let Some(theirs) =
            tokio::time::timeout(STALLED, response.chunk()).await?.map_err(reqwest::Error::without_url)?
        {
            compared += theirs.len() as u64;
            if compared > sent.size {
                return Ok(false);
            }
            mine.resize(theirs.len(), 0);
            local.read_exact(&mut mine).await?;
            if mine != theirs {
                return Ok(false);
            }
        }
        Ok(compared == sent.size)
    }

    fn uploader_config(&self) -> UploaderConfig {
        UploaderConfig { retry_base_delay: self.retry_backoff.lock().unwrap()[0], ..Default::default() }
    }

    /// Ends a cycle that did not get the draft to the server: the draft goes
    /// back to `Pending`, `UploadFailed` is sent and, unless `terminal`, a
    /// retry is scheduled.
    async fn park_failed(&self, remote_path: &str, err: anyhow::Error, terminal: bool) {
        {
            let mut drafts = self.drafts.lock().await;
            // Anything else is another draft, begun at this path meanwhile.
            if drafts.state(remote_path) == Some(DraftState::Uploading) {
                if let Err(e) = drafts.set_state(remote_path, DraftState::Pending) {
                    tracing::warn!(remote_path, err = %format!("{e:#}"), "writeback: failed to park draft back to Pending");
                }
            }
        }
        // Once per file per few minutes: a parked draft is retried every
        // 30 s to 10 min, each cycle ending here.
        if self.log_limiter.allow(remote_path, Duration::from_secs(300)) {
            tracing::warn!(
                drive = %self.drive_label(),
                remote_path,
                attempts = UPLOAD_RETRIES,
                will_retry = !terminal,
                err = %format!("{err:#}"),
                "writeback: upload failed"
            );
        }
        // `terminal`: `true` only when a folder took the file's name on
        // the server (`upload_draft`). The draft is STILL parked `Pending` either way (see `VfsEvent`'s own
        // doc: `will_retry` describes the DRAFT's outlook, never
        // whether this terminal event itself has a successor) —
        // only the informational flag differs, so a caller
        // surfacing this to a human knows not to expect an
        // automatic retry to ever succeed here without
        // intervention (e.g. the directory being renamed away).
        let _ = self.events.send(crate::vfs::VfsEvent::UploadFailed {
            remote_path: remote_path.to_string(),
            error: format!("{err:#}"),
            will_retry: !terminal,
        });
        if !terminal {
            self.schedule_parked_retry();
        }
    }

    /// Decides what happens to a draft whose upload just SUCCEEDED, by
    /// comparing its current `write_seq` against the one captured when the
    /// upload snapshotted the file:
    ///
    /// - A handle is open on the file: the draft stays, whatever happened,
    ///   for that handle to go on with (`DraftStore::keep_for_handles`).
    ///   Returns `false`: its close queues what is left, or an idle flush.
    /// - Unchanged (or the draft is gone — removed concurrently by e.g.
    ///   `unlink`/`rename`): the upload carried everything ever
    ///   acknowledged, so the draft is removed outright — the pre-fix
    ///   behavior, now conditional. Returns `false`.
    /// - Changed: bytes were acknowledged AFTER the snapshot, and removing
    ///   the draft would delete them unrecoverably (spec §5, "never lose a
    ///   byte"). The draft survives, parked `Pending`, and the caller must
    ///   re-`arm` it (return `true`) so the newer bytes upload through the
    ///   normal machinery. A reopen inside the window cancels the cycle and
    ///   flips it back to `Editing` exactly like any other pending draft.
    ///
    /// For an in-place upload (`landed_etag` is `Some`), a surviving draft
    /// is also rebased onto the new etag when one is known — the server now
    /// holds this draft's own snapshot, so the next conflict check must
    /// compare against it, not the pre-upload etag. An empty/unknown etag
    /// (best-effort refresh came back blank) keeps the old base: the next
    /// cycle then at worst degrades to a conflict copy — conservative,
    /// never lossy. A conflict-copy upload (`landed_etag` is `None`) never
    /// rebases: the original's remote etag genuinely still differs, and the
    /// next cycle detecting the same conflict again (another copy) is the
    /// honest outcome.
    async fn settle_uploaded_draft(
        &self,
        remote_path: &str,
        snapshot_seq: u64,
        base_etag: &str,
        landed_etag: Option<&str>,
    ) -> Option<bool> {
        let mut drafts = self.drafts.lock().await;
        // Deleted after `process`'s own check (while the etag refresh
        // ran): checked again here, under the lock `Vfs::unlink` holds
        // while it marks the path discarded and drops the draft, so no
        // unlink can slip between this check and the settling below.
        // `None` tells the caller to undo the upload instead.
        if self.is_discarded(remote_path) {
            return None;
        }
        Some(match drafts.write_seq(remote_path) {
            Some(current_seq) if current_seq != snapshot_seq => {
                if let Some(etag) = landed_etag {
                    // Only a draft based on what this upload replaced: one
                    // based on anything else has its own conflict to check.
                    if !etag.is_empty() && drafts.base_etag(remote_path).as_deref() == Some(base_etag) {
                        if let Err(err) = drafts.set_base_etag(remote_path, etag) {
                            tracing::warn!(
                                remote_path,
                                err = %format!("{err:#}"),
                                "writeback: failed to rebase a mid-flight-written draft"
                            );
                        }
                    }
                }
                // Another draft that took the path meanwhile has its own
                // cycle, or a handle that will start one.
                if drafts.state(remote_path) != Some(DraftState::Uploading) {
                    return Some(false);
                }
                if self.has_handles(remote_path) {
                    // Still being written: its close queues the rest, or the
                    // next idle flush.
                    if let Err(err) = drafts.keep_for_handles(remote_path, false, landed_etag.is_none()) {
                        tracing::warn!(remote_path, err = %format!("{err:#}"), "writeback: failed to persist an open draft's state");
                    }
                    self.watch_idle();
                    return Some(false);
                }
                if let Err(err) = drafts.set_state(remote_path, DraftState::Pending) {
                    tracing::warn!(
                        remote_path,
                        err = %format!("{err:#}"),
                        "writeback: failed to park a mid-flight-written draft"
                    );
                }
                true
            }
            Some(_) if self.has_handles(remote_path) => {
                // An open handle reads and writes the draft: it stays,
                // based on what just landed, until the last one closes
                // (`Vfs::close`).
                if let Some(etag) = landed_etag.filter(|etag| !etag.is_empty()) {
                    if let Err(err) = drafts.set_base_etag(remote_path, etag) {
                        tracing::warn!(remote_path, err = %format!("{err:#}"), "writeback: failed to rebase an open draft");
                    }
                }
                if let Err(err) = drafts.keep_for_handles(remote_path, true, landed_etag.is_none()) {
                    tracing::warn!(remote_path, err = %format!("{err:#}"), "writeback: failed to persist an open draft's state");
                }
                false
            }
            _ => {
                let _ = drafts.remove(remote_path);
                false
            }
        })
    }
}

fn etag_of(file: &FileResponse) -> String {
    file.primary_entity.clone().unwrap_or_default()
}

/// Splits a leaf filename into `(stem, ".ext")` — `ext` includes the leading
/// dot and is empty for an extension-less name (or one that's ALL
/// extension, e.g. `.gitignore`, treated as having no stem-visible
/// extension).
fn split_stem_ext(filename: &str) -> (&str, String) {
    match filename.rsplit_once('.') {
        Some((s, e)) if !s.is_empty() => (s, format!(".{e}")),
        _ => (filename, String::new()),
    }
}

/// D5/D-const conflict-copy name: `"{stem} (conflict {YYYY-MM-DD}){.ext}"`,
/// applied to the leaf of `remote_path` only — the directory is unchanged.
/// `n` is the 1-based occurrence number: from 2 on it follows the date
/// (` 2`, ` 3`, …), for a SECOND same-day conflict not to collide with the
/// first one's name.
fn conflict_copy_path(remote_path: &str, n: u32) -> String {
    let mut suffix = format!(" (conflict {})", chrono::Utc::now().format("%Y-%m-%d"));
    if n > 1 {
        suffix.push_str(&format!(" {n}"));
    }
    sibling_path(remote_path, &name_with_suffix(&uri_name(remote_path), &suffix))
}

/// The longest file name a server (or a disk) takes, in bytes.
const MAX_NAME_BYTES: usize = 255;

/// `filename` with `suffix` in front of its extension. A name that would get
/// too long loses the end of its stem: refused by the server, a conflict copy
/// would never go up.
fn name_with_suffix(filename: &str, suffix: &str) -> String {
    let (mut stem, mut ext) = split_stem_ext(filename);
    if suffix.len() + ext.len() >= MAX_NAME_BYTES {
        (stem, ext) = (filename, String::new()); // no extension is that long
    }
    let mut end = stem.len().min(MAX_NAME_BYTES - suffix.len() - ext.len());
    while !stem.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{suffix}{ext}", &stem[..end])
}

/// The path of `name` in the folder of the file at `remote_path`.
fn sibling_path(remote_path: &str, name: &str) -> String {
    child_uri(remote_path.rsplit_once('/').map_or("", |(dir, _)| dir), name)
}

/// Total candidate names tried (the deterministic one plus this many
/// suffixed alternates) before `upload_conflict_copy` gives up. Past this,
/// something is very wrong — a bug causing the search to never converge, or
/// genuinely 100+ conflicting edits landing on the same file in one day —
/// and refusing outright beats looping forever or (worse) falling back to
/// silently overwriting a name this draft never actually touched.
const MAX_CONFLICT_NAME_ATTEMPTS: u32 = 100;

/// Whether the server refused an upload over what it holds there:
/// `ObjectExisted` (40004) for an `overwrite=false` upload to a uri that
/// exists, `StaleVersion` (40076) for one replacing another version than the
/// current one. Same detection idiom as
/// `cloudreve-sync`'s upload task for the identical code.
fn is_name_taken(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<cloudreve_api::error::ApiError>(),
            Some(cloudreve_api::error::ApiError::ApiError { code, .. })
                if *code == cloudreve_api::error::ErrorCode::ObjectExisted as i32
                    || *code == cloudreve_api::error::ErrorCode::StaleVersion as i32
        )
    })
}

/// Directory name for a remote path: first 16 hex chars (8 bytes) of
/// `sha256(remote_path)`. A filesystem shard key, not a security boundary —
/// same rationale, and same truncation, as `cache.rs`'s `hash_key`.
fn hash16(remote_path: &str) -> String {
    let digest = Sha256::digest(remote_path.as_bytes());
    digest[..8].iter().map(|b| format!("{b:02x}")).collect()
}

/// Persists `entry` as its `draft.json`. With a `syncer`, a crash cannot
/// take it back: the new content is flushed before the rename, and the
/// rename after it. Whatever a restart must not forget passes one; `write`
/// and `truncate` do not — an editor's every write would cost an fsync, and
/// the content they record is flushed when the file is closed
/// (`set_state` to `Pending`), or when asked to (`flush_draft`).
fn write_meta(root: &Path, hash: &str, entry: &Entry, syncer: Option<&Syncer>) -> Result<()> {
    let meta = DraftMeta {
        format: CANONICAL_PATHS,
        remote_path: entry.remote_path.clone(),
        base_etag: entry.base_etag.clone(),
        size: entry.size,
        state: entry.state.clone(),
        last_write_unix: entry.last_write_unix,
        attempted: entry.attempted,
        unsynced: entry.unsynced,
        incomplete: entry.incomplete,
        uploaded: entry.uploaded.clone(),
        copy_uri: entry.copy_uri.clone(),
        boot_id: boot_id().map(str::to_string),
    };
    let json = serde_json::to_vec(&meta)?;
    let dir = root.join(hash);
    let path = dir.join("draft.json");
    // Write-temp-then-rename: same atomicity idiom as cache.rs's
    // `write_meta` — a crash between the write and the rename leaves
    // either the previous draft.json or a stray `.tmp` file, never a torn
    // one.
    let tmp_path = dir.join("draft.json.tmp");
    fs::write(&tmp_path, json)
        .with_context(|| format!("failed to write {}", tmp_path.display()))?;
    if let Some(syncer) = syncer {
        flush(syncer, Durable::File(tmp_path.clone()))?;
    }
    fs::rename(&tmp_path, &path).with_context(|| {
        format!("failed to rename {} to {}", tmp_path.display(), path.display())
    })?;
    if let Some(syncer) = syncer {
        flush(syncer, Durable::Dir(dir))?;
    }
    Ok(())
}

fn flush(syncer: &Syncer, target: Durable) -> Result<()> {
    syncer(&target).with_context(|| format!("failed to flush {target:?} to disk"))
}

/// [`DraftStore::flush`] without holding the store meanwhile: a big file takes
/// a while, and every other file of the drive needs it. `unflushed` was just
/// taken from it. `false`: no draft is at `remote_path` any more, it was
/// uploaded, deleted or renamed meanwhile.
pub(crate) async fn flush_draft(
    drafts: &TokioMutex<DraftStore>,
    remote_path: &str,
    unflushed: Unflushed,
) -> Result<bool> {
    let Unflushed { data, seq, syncer } = unflushed;
    let flushed = tokio::task::spawn_blocking(move || flush(&syncer, Durable::File(data)))
        .await
        .context("the flush task panicked")?;
    let mut drafts = drafts.lock().await;
    if drafts.state(remote_path).is_none() {
        return Ok(false);
    }
    flushed?;
    drafts.flushed(remote_path, seq)?;
    Ok(true)
}

/// Moves `from` into `to` by renaming; if that fails (e.g. `from` sits on a
/// different volume than `to` — not expected in practice, since the cache
/// root and drafts root share a volume, but this must not crash if it ever
/// happens), falls back to copy-then-delete.
fn move_into(from: &Path, to: &Path) -> Result<()> {
    if fs::rename(from, to).is_ok() {
        return Ok(());
    }
    fs::copy(from, to)
        .with_context(|| format!("failed to copy {} to {}", from.display(), to.display()))?;
    fs::remove_file(from)
        .with_context(|| format!("failed to remove {} after copying", from.display()))?;
    Ok(())
}

/// Where `DraftStore::open` puts the drafts it cannot use.
const QUARANTINE: &str = "quarantine";
/// Suffix of the directory of a draft being replaced (`DraftStore::rename`).
const REPLACED: &str = ".replaced";

/// A draft directory read back by `DraftStore::open`.
struct FoundDraft {
    /// The directory's name under the drafts root.
    dir: String,
    /// `remote_path` as its `draft.json` has it.
    written_path: String,
    /// Its `remote_path` is canonical.
    entry: Entry,
}

impl FoundDraft {
    fn new(dir: String, mut entry: Entry, format: u32) -> Self {
        let written_path = entry.remote_path.clone();
        if format < CANONICAL_PATHS {
            entry.remote_path = canonical_path_of_old_draft(&written_path, &entry.base_etag);
        }
        Self { dir, written_path, entry }
    }
}

/// The canonical form of a `remote_path` written before [`CANONICAL_PATHS`]:
/// the URI the server gave for the folder, then the file's own name — as the
/// server spells it for a file it has, plain for one created here. After a
/// rename, plain too, folders included.
///
/// So each name is read by itself. A character no URI may hold as is, or a
/// `%` that starts no escape, tells a plain name. `100%25` can be either: it
/// is taken for the server's spelling, unless it names a file that never had
/// a version there (empty `base_etag`), whose name is always plain.
fn canonical_path_of_old_draft(written: &str, base_etag: &str) -> String {
    let start = written.find("://").map_or(0, |i| i + 3);
    let end = written[start..].find('/').map_or(written.len(), |i| start + i);
    let (host, path) = written.split_at(end);
    let names: Vec<&str> = path.split('/').filter(|name| !name.is_empty()).collect();
    let mut uri = host.to_string();
    for (i, name) in names.iter().enumerate() {
        let created_here = base_etag.is_empty() && i + 1 == names.len();
        uri = if created_here || is_plain_name(name) {
            child_uri(&uri, name)
        } else {
            canonical_uri(&format!("{uri}/{name}"))
        };
    }
    uri
}

/// Whether `name` cannot be one encoded for a URI.
fn is_plain_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    bytes.iter().enumerate().any(|(i, b)| match b {
        b'%' => !bytes.get(i + 1..i + 3).is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit)),
        b'"' | b'<' | b'>' | b'\\' | b'^' | b'`' | b'{' | b'|' | b'}' | b'#' | b'?' => true,
        _ => !b.is_ascii_graphic(),
    })
}

/// Reads one draft's directory back at launch, with its `DraftMeta::format`.
/// `None`: nothing worth keeping in it. An error: something is there, but not
/// a usable draft.
///
/// The size recorded and the content may disagree: they are written one
/// after the other. Under the same boot the content is right — the OS still
/// had every write when the app died. After a reboot nothing written since
/// the last flush is certain, sizes agreeing or not: the draft is marked
/// `incomplete`. Drafts of older versions do not say whether they were
/// flushed; a size mismatch is all there is to go by.
fn load_draft(dir: &Path) -> Result<Option<(Entry, u32)>> {
    let not_found = |err: &std::io::Error| err.kind() == std::io::ErrorKind::NotFound;
    let stamp = match fs::metadata(dir.join("data")) {
        Ok(data) => Some(DataStamp::of(&data)),
        Err(err) if not_found(&err) => None,
        Err(err) => return Err(err).context("failed to look at its content"),
    };
    let data_len = stamp.as_ref().map(|s| s.len);
    let raw = match fs::read(dir.join("draft.json")) {
        Ok(raw) => raw,
        Err(err) if not_found(&err) && data_len.unwrap_or(0) == 0 => return Ok(None),
        Err(err) => return Err(err).context("failed to read draft.json"),
    };
    let meta: DraftMeta = serde_json::from_slice(&raw).context("failed to parse draft.json")?;
    let data_len = data_len.context("its content is missing")?;
    if meta.uploaded.is_some() && meta.uploaded == stamp {
        return Ok(None); // on the server, and not written since
    }

    let same_boot = meta.boot_id.is_some() && meta.boot_id.as_deref() == boot_id();
    let flushed = !(meta.unsynced && meta.boot_id.is_some());
    let entry = Entry {
        remote_path: meta.remote_path,
        base_etag: meta.base_etag,
        size: data_len,
        // The process died mid-upload: the server may have it all.
        attempted: meta.attempted || meta.state == DraftState::Uploading,
        state: meta.state,
        last_write_unix: meta.last_write_unix,
        write_seq: 0, // assigned by the store
        unsynced: meta.unsynced,
        incomplete: meta.incomplete || !(same_boot || (flushed && data_len == meta.size)),
        uploaded: None,
        copy_uri: meta.copy_uri,
        diverged: false,
        last_write: std::time::Instant::now(),
    };
    Ok(Some((entry, meta.format)))
}

/// Identifies the running boot of this machine, `None` if it cannot be told.
fn boot_id() -> Option<&'static str> {
    static ID: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    ID.get_or_init(read_boot_id).as_deref()
}

#[cfg(target_os = "linux")]
fn read_boot_id() -> Option<String> {
    let id = fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    Some(id.trim().to_string()).filter(|id| !id.is_empty())
}

#[cfg(target_os = "macos")]
fn read_boot_id() -> Option<String> {
    let mut buf = [0u8; 64];
    let mut len = buf.len();
    // SAFETY: the name is NUL-terminated and `len` is `buf`'s size.
    let status = unsafe {
        libc::sysctlbyname(
            c"kern.bootsessionuuid".as_ptr(),
            buf.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if status != 0 {
        return None;
    }
    let id = std::ffi::CStr::from_bytes_until_nul(&buf).ok()?.to_str().ok()?;
    Some(id.to_string()).filter(|id| !id.is_empty())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn read_boot_id() -> Option<String> {
    None
}

/// Moves the draft directory `name` out of the way without deleting it.
/// Best-effort: one that cannot be moved stays where it is, unused.
fn quarantine(root: &Path, name: &str) {
    let dir = root.join(QUARANTINE);
    let to = dir.join(format!("{name}-{}", now_unix()));
    let moved = fs::create_dir_all(&dir).and_then(|()| fs::rename(root.join(name), &to));
    match moved {
        Ok(()) => tracing::warn!(to = %to.display(), "drafts: kept an unusable draft for recovery by hand"),
        Err(err) => tracing::warn!(dir = name, %err, "drafts: failed to move an unusable draft"),
    }
}

/// Deletes a draft directory found unusable during `open()`'s scan.
/// Best-effort: a failure to delete only logs, matching
/// `cache.rs`'s `delete_orphaned_entry_dir`.
fn delete_orphaned_dir(hash: &str, dir: &Path) {
    if let Err(err) = fs::remove_dir_all(dir) {
        tracing::warn!(hash = %hash, err = %format!("{err:#}"), "drafts: failed to delete an orphaned draft directory");
    }
}

fn now_unix() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn a_write_reads_back_identically_at_its_offset() {
        let dir = TempDir::new().unwrap();
        let mut s = DraftStore::open(dir.path()).unwrap();
        s.begin("docs/report.txt", "etag-1", DraftInit::Empty).unwrap();

        let payload = b"hello draft world";
        s.write("docs/report.txt", 100, payload).unwrap();

        assert_eq!(s.size("docs/report.txt"), Some(100 + payload.len() as u64));
        let back = s.read("docs/report.txt", 100, payload.len() as u32).unwrap();
        assert_eq!(back.as_ref(), &payload[..]);

        // The gap before the write must read back as zeros, not garbage.
        let gap = s.read("docs/report.txt", 0, 100).unwrap();
        assert_eq!(gap.as_ref(), &vec![0u8; 100][..]);

        // A read reaching past the end is truncated to what's actually
        // there, not padded or errored.
        let tail = s.read("docs/report.txt", 100 + payload.len() as u64 - 3, 50).unwrap();
        assert_eq!(tail.as_ref(), &payload[payload.len() - 3..]);
    }

    #[test]
    fn truncate_extends_with_zeros_and_shrinks() {
        let dir = TempDir::new().unwrap();
        let mut s = DraftStore::open(dir.path()).unwrap();
        s.begin("notes.md", "etag-1", DraftInit::Empty).unwrap();
        s.write("notes.md", 0, b"abcdef").unwrap();
        assert_eq!(s.size("notes.md"), Some(6));

        s.truncate("notes.md", 20).unwrap();
        assert_eq!(s.size("notes.md"), Some(20));
        let extended = s.read("notes.md", 6, 14).unwrap();
        assert_eq!(extended.as_ref(), &vec![0u8; 14][..], "extension must be zero-filled");
        let head = s.read("notes.md", 0, 6).unwrap();
        assert_eq!(head.as_ref(), b"abcdef", "original bytes must survive the extension");

        s.truncate("notes.md", 3).unwrap();
        assert_eq!(s.size("notes.md"), Some(3));
        let shrunk = s.read("notes.md", 0, 100).unwrap();
        assert_eq!(shrunk.as_ref(), b"abc", "shrink must discard the tail, keep the head");
    }

    #[test]
    fn reopening_restores_sizes_and_states() {
        let dir = TempDir::new().unwrap();
        {
            let mut s = DraftStore::open(dir.path()).unwrap();
            s.begin("a.txt", "etag-a", DraftInit::Empty).unwrap();
            s.write("a.txt", 0, b"twelve bytes").unwrap();

            s.begin("b.txt", "etag-b", DraftInit::Empty).unwrap();
            s.write("b.txt", 0, b"seven!!").unwrap();
            s.set_state("b.txt", DraftState::Pending).unwrap();
        }

        // Simulates a process restart: a fresh `DraftStore` scanning the
        // same root must see exactly what was persisted, nothing rebuilt
        // from in-memory state.
        let s = DraftStore::open(dir.path()).unwrap();
        assert_eq!(s.size("a.txt"), Some(12));
        // Still `Editing` at the "crash": no handle survives a restart, so
        // it comes back queued (`Pending`), never stranded.
        assert_eq!(s.state("a.txt"), Some(DraftState::Pending));
        assert_eq!(s.base_etag("a.txt"), Some("etag-a".to_string()));

        assert_eq!(s.size("b.txt"), Some(7));
        assert_eq!(s.state("b.txt"), Some(DraftState::Pending));
    }

    #[test]
    fn remove_deletes_the_draft_directory() {
        let dir = TempDir::new().unwrap();
        let mut s = DraftStore::open(dir.path()).unwrap();
        s.begin("gone.bin", "etag-1", DraftInit::Empty).unwrap();
        let data_path = s.data_path("gone.bin").unwrap();
        assert!(data_path.exists());
        let entry_dir = data_path.parent().unwrap().to_path_buf();

        s.remove("gone.bin").unwrap();

        assert!(!entry_dir.exists(), "the whole draft directory must be gone");
        assert_eq!(s.size("gone.bin"), None);
        assert_eq!(s.state("gone.bin"), None);
        assert_eq!(s.data_path("gone.bin"), None);
    }

    /// Task 10 carried obligation: `rename` is a destructive directory move
    /// (the shard directory name is `sha256(remote_path)`, so a path change
    /// always means a different shard) — data, metadata, and every accessor
    /// must all agree on the NEW path afterwards, and the OLD directory must
    /// be entirely gone, not just unreferenced.
    #[test]
    fn rename_moves_data_and_meta_to_the_new_shard_dir() {
        let dir = TempDir::new().unwrap();
        let mut s = DraftStore::open(dir.path()).unwrap();
        s.begin("old/report.txt", "etag-1", DraftInit::Empty).unwrap();
        s.write("old/report.txt", 0, b"payload bytes").unwrap();

        let old_dir = s.data_path("old/report.txt").unwrap().parent().unwrap().to_path_buf();
        assert!(old_dir.exists());

        s.rename("old/report.txt", "new/renamed.txt", None).unwrap();

        // This is a MOVE, not a copy: the old shard directory must not
        // survive it at all.
        assert!(!old_dir.exists(), "the old draft directory must not survive a rename");

        // The store's own accessors must agree the old path resolves to
        // nothing and the new one has everything.
        assert_eq!(s.state("old/report.txt"), None, "the old path must no longer resolve");
        assert_eq!(s.size("new/renamed.txt"), Some(b"payload bytes".len() as u64));
        assert_eq!(s.base_etag("new/renamed.txt"), Some("etag-1".to_string()));
        let back = s.read("new/renamed.txt", 0, 100).unwrap();
        assert_eq!(back.as_ref(), b"payload bytes", "content must survive the rename intact");

        // Different remote_path must land in a genuinely different shard —
        // the whole reason this is a directory move rather than an in-place
        // metadata edit.
        let new_dir = s.data_path("new/renamed.txt").unwrap().parent().unwrap().to_path_buf();
        assert_ne!(old_dir, new_dir, "renaming to a different path must move to a different shard");

        // The persisted draft.json itself (not just the in-memory
        // accessors) must carry the NEW remote_path — this is exactly what
        // a mutation skipping the meta rewrite gets wrong: the directory
        // moves, but the JSON payload inside it still says the OLD path.
        let raw = std::fs::read(new_dir.join("draft.json")).unwrap();
        let meta: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(
            meta["remote_path"], "new/renamed.txt",
            "draft.json on disk must be rewritten with the new remote_path, not just moved verbatim"
        );
    }

    /// R2 (phase 4 task 3, routed from the task 2 re-review): the
    /// drafted-source rename-onto-existing-destination bridge used to call
    /// `DraftStore::rename` and THEN a separate `DraftStore::set_base_etag`
    /// to adopt the destination's etag — two independent persisted
    /// `write_meta`s with an `.await` between them at the `Vfs::rename`
    /// call site, so a crash (or a cancelled RPC future) in that
    /// micro-window could leave the migrated draft at `new_path` with an
    /// EMPTY base etag on disk, which a restart would replay straight into
    /// the doomed 40004 retry loop this whole bridge exists to avoid. The
    /// fix folds the rebase into `rename` itself: a single `write_meta`
    /// call persists BOTH the new path and the adopted etag together, so
    /// there is no intermediate on-disk state where one landed without the
    /// other. This test never reads back through the in-memory `DraftStore`
    /// accessors (which would trivially reflect the fix even with two calls
    /// racing) — it reads `draft.json` OFF DISK straight after the single
    /// `rename` call, so it can only pass if that one call's own persist
    /// already carries the adopted etag.
    #[test]
    fn rename_with_an_adopted_etag_persists_both_in_the_one_call() {
        let dir = TempDir::new().unwrap();
        let mut s = DraftStore::open(dir.path()).unwrap();
        s.begin("new/never-uploaded.txt", "", DraftInit::Empty).unwrap();
        s.write("new/never-uploaded.txt", 0, b"local only content").unwrap();

        s.rename("new/never-uploaded.txt", "existing/target.txt", Some("dest-etag-7")).unwrap();

        let new_dir = s.data_path("existing/target.txt").unwrap().parent().unwrap().to_path_buf();
        let raw = std::fs::read(new_dir.join("draft.json")).unwrap();
        let meta: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(
            meta["remote_path"], "existing/target.txt",
            "the single persisted draft.json must carry the new path"
        );
        assert_eq!(
            meta["base_etag"], "dest-etag-7",
            "the SAME persisted draft.json must ALSO carry the adopted etag — from the one \
             rename call, not a later separate write this test never makes"
        );

        // The in-memory accessor must agree too — the fix is not just about
        // what's on disk.
        assert_eq!(s.base_etag("existing/target.txt"), Some("dest-etag-7".to_string()));
    }

    #[test]
    fn an_uploading_draft_found_on_open_is_demoted_to_pending() {
        let dir = TempDir::new().unwrap();
        {
            let mut s = DraftStore::open(dir.path()).unwrap();
            s.begin("crash-me.txt", "etag-1", DraftInit::Empty).unwrap();
            s.write("crash-me.txt", 0, b"in flight").unwrap();
            s.set_state("crash-me.txt", DraftState::Uploading).unwrap();
            // No `remove` / success path reached: simulates the process
            // dying mid-upload, with `draft.json` still saying `Uploading`.
        }

        // A crash mid-upload never confirms whether the server actually
        // received the bytes, so the draft must be retried rather than
        // trusted as already handled: `open()` must demote it back to
        // `Pending`, putting it back in the upload queue.
        let s = DraftStore::open(dir.path()).unwrap();
        assert_eq!(
            s.state("crash-me.txt"),
            Some(DraftState::Pending),
            "a draft found Uploading after a restart must be demoted, never left/lost"
        );
        assert_eq!(s.pending(), vec!["crash-me.txt".to_string()]);
    }

    /// The path is deleted and taken again while an upload of the first
    /// draft runs: the second one must not pass for what was uploaded.
    #[test]
    fn a_new_draft_at_the_same_path_never_looks_like_the_previous_one() {
        let dir = TempDir::new().unwrap();
        let mut s = DraftStore::open(dir.path()).unwrap();
        s.begin("a.txt", "", DraftInit::Empty).unwrap();
        s.write("a.txt", 0, b"first").unwrap();
        let uploaded = s.write_seq("a.txt");
        s.remove("a.txt").unwrap();
        s.begin("a.txt", "", DraftInit::Empty).unwrap();
        s.write("a.txt", 0, b"other").unwrap();
        assert_ne!(s.write_seq("a.txt"), uploaded);
    }

    const FOLDER: &str = "cloudreve://my/sync/Photos";

    #[test]
    fn a_never_uploaded_draft_is_found_in_its_folder_by_either_unicode_form() {
        let dir = TempDir::new().unwrap();
        let mut s = DraftStore::open(dir.path()).unwrap();
        // "été.jpg" as Linux writes it (NFC) ...
        s.begin(&format!("{FOLDER}/\u{e9}t\u{e9}.jpg"), "", DraftInit::Empty).unwrap();
        // ... found by the name Finder sends (NFD).
        assert_eq!(s.local_only_child(FOLDER, "e\u{301}te\u{301}.jpg"), Some("\u{e9}t\u{e9}.jpg".to_string()));
        assert_eq!(s.local_only_children(FOLDER), vec!["\u{e9}t\u{e9}.jpg".to_string()]);
        // Only the folder it sits directly in.
        assert_eq!(s.local_only_child("cloudreve://my/sync", "Photos"), None);
        assert!(s.local_only_children("cloudreve://my/sync").is_empty());
        // And the other way round: a draft left by a build that kept the
        // name Finder sent.
        s.begin(&format!("{FOLDER}/Mu\u{308}ller.pdf"), "", DraftInit::Empty).unwrap();
        assert_eq!(s.local_only_child(FOLDER, "M\u{fc}ller.pdf"), Some("Mu\u{308}ller.pdf".to_string()));
    }

    #[test]
    fn a_draft_with_a_remote_counterpart_is_not_a_local_only_child() {
        let dir = TempDir::new().unwrap();
        let mut s = DraftStore::open(dir.path()).unwrap();
        s.begin(&format!("{FOLDER}/edited.jpg"), "etag-9", DraftInit::Empty).unwrap();
        s.begin(&format!("{FOLDER}/new.jpg"), "", DraftInit::Empty).unwrap();
        assert_eq!(s.local_only_child(FOLDER, "edited.jpg"), None);
        // Its in-place upload landed while it was being written again.
        s.set_base_etag(&format!("{FOLDER}/new.jpg"), "etag-10").unwrap();
        assert_eq!(s.local_only_child(FOLDER, "new.jpg"), None);
        assert!(s.local_only_children(FOLDER).is_empty());
    }

    #[test]
    fn a_renamed_or_removed_draft_leaves_its_old_name_behind() {
        let dir = TempDir::new().unwrap();
        let mut s = DraftStore::open(dir.path()).unwrap();
        let old = format!("{FOLDER}/IMG_0001.jpg.part");
        s.begin(&old, "", DraftInit::Empty).unwrap();
        s.rename(&old, "cloudreve://my/sync/Archive/IMG_0001.jpg", None).unwrap();
        assert_eq!(s.local_only_child(FOLDER, "IMG_0001.jpg.part"), None);
        assert_eq!(
            s.local_only_child("cloudreve://my/sync/Archive", "IMG_0001.jpg"),
            Some("IMG_0001.jpg".to_string())
        );
        s.remove("cloudreve://my/sync/Archive/IMG_0001.jpg").unwrap();
        assert_eq!(s.local_only_child("cloudreve://my/sync/Archive", "IMG_0001.jpg"), None);
    }

    #[test]
    fn reopening_the_store_still_finds_never_uploaded_drafts_by_name() {
        let dir = TempDir::new().unwrap();
        {
            let mut s = DraftStore::open(dir.path()).unwrap();
            s.begin(&format!("{FOLDER}/scan.pdf"), "", DraftInit::Empty).unwrap();
            s.begin(&format!("{FOLDER}/known.pdf"), "etag-3", DraftInit::Empty).unwrap();
        }
        let s = DraftStore::open(dir.path()).unwrap();
        assert_eq!(s.local_only_child(FOLDER, "scan.pdf"), Some("scan.pdf".to_string()));
        assert_eq!(s.local_only_child(FOLDER, "known.pdf"), None);
    }

    /// A store whose flushes are recorded instead of performed.
    fn recording_store(root: &Path) -> (DraftStore, Arc<StdMutex<Vec<Durable>>>) {
        let log = Arc::new(StdMutex::new(Vec::new()));
        let sink = log.clone();
        let syncer: Syncer = Arc::new(move |d: &Durable| {
            sink.lock().unwrap().push(d.clone());
            Ok(())
        });
        (DraftStore::open_with_syncer(root, syncer).unwrap(), log)
    }

    fn taken(log: &Arc<StdMutex<Vec<Durable>>>) -> Vec<Durable> {
        std::mem::take(&mut *log.lock().unwrap())
    }

    const REPORT: &str = "cloudreve://my/sync/Reports/q3.xlsx";

    #[test]
    fn writes_while_editing_are_not_flushed_one_by_one() {
        let dir = TempDir::new().unwrap();
        let (mut s, log) = recording_store(dir.path());
        s.begin(REPORT, "", DraftInit::Empty).unwrap();
        taken(&log);
        for i in 0..200u64 {
            s.write(REPORT, i * 4096, &[7u8; 4096]).unwrap();
        }
        s.truncate(REPORT, 100_000).unwrap();
        assert!(taken(&log).is_empty(), "an editor's 200 writes must not each cost an fsync");
    }

    #[test]
    fn queuing_a_draft_for_upload_flushes_its_bytes_and_its_state() {
        let dir = TempDir::new().unwrap();
        let (mut s, log) = recording_store(dir.path());
        s.begin(REPORT, "", DraftInit::Empty).unwrap();
        s.write(REPORT, 0, b"totals").unwrap();
        taken(&log);
        // `Vfs::close`: the app closed the file, its content is final.
        s.set_state(REPORT, DraftState::Pending).unwrap();
        let flushed = taken(&log);
        let entry = dir.path().join(hash16(REPORT));
        assert!(flushed.contains(&Durable::File(entry.join("data"))), "data not flushed: {flushed:?}");
        let meta = flushed.iter().position(|d| *d == Durable::File(entry.join("draft.json.tmp")));
        let dir_entry = flushed.iter().position(|d| *d == Durable::Dir(entry.clone()));
        assert!(meta.is_some(), "draft.json not flushed before its rename: {flushed:?}");
        assert!(dir_entry > meta, "the draft's folder must be flushed after draft.json lands: {flushed:?}");
        // On disk: the state reloaded is the one flushed.
        drop(s);
        assert_eq!(DraftStore::open(dir.path()).unwrap().state(REPORT), Some(DraftState::Pending));
    }

    /// Every WRITE of the NFS mount opens and closes the file.
    #[test]
    fn a_file_reopened_and_requeued_for_each_write_is_flushed_once() {
        let dir = TempDir::new().unwrap();
        let (mut s, log) = recording_store(dir.path());
        s.begin(REPORT, "", DraftInit::Empty).unwrap();
        taken(&log);
        for i in 0..100u64 {
            s.set_state(REPORT, DraftState::Editing).unwrap();
            s.write(REPORT, i * 4096, &[7u8; 4096]).unwrap();
            s.queue_unflushed(REPORT).unwrap();
        }
        assert_eq!(taken(&log), vec![]);
        s.flush(REPORT).unwrap();
        let entry = dir.path().join(hash16(REPORT));
        assert_eq!(
            taken(&log),
            vec![Durable::File(entry.join("data")), Durable::File(entry.join("draft.json.tmp")), Durable::Dir(entry)]
        );
        s.flush(REPORT).unwrap();
        assert_eq!(taken(&log), vec![], "nothing new to flush");
        assert_eq!(s.state(REPORT), Some(DraftState::Pending), "a flush is no change of state");
        drop(s);
        assert!(!incomplete_after(dir.path(), true));
    }

    /// The flush ran without the store: what was written after it began may
    /// not be on the disk.
    #[tokio::test]
    async fn a_write_during_a_flush_leaves_the_draft_doubtful() {
        let dir = TempDir::new().unwrap();
        let mut s = DraftStore::open(dir.path()).unwrap();
        s.begin(REPORT, "e1", DraftInit::Empty).unwrap();
        s.write(REPORT, 0, b"first").unwrap();
        let unflushed = s.unflushed(REPORT).unwrap();
        s.write(REPORT, 5, b" second").unwrap();
        let store = TokioMutex::new(s);
        assert!(flush_draft(&store, REPORT, unflushed).await.unwrap());
        assert!(store.lock().await.unflushed(REPORT).is_some());
        drop(store);
        assert!(incomplete_after(dir.path(), true));
    }

    #[test]
    fn a_flush_that_fails_is_reported_and_tried_again() {
        let dir = TempDir::new().unwrap();
        let mut s = DraftStore::open(dir.path()).unwrap();
        s.begin(REPORT, "e1", DraftInit::Empty).unwrap();
        s.write(REPORT, 0, b"totals").unwrap();
        s.set_syncer_for_tests(Arc::new(|_: &Durable| -> std::io::Result<()> {
            Err(std::io::Error::from_raw_os_error(libc::EIO))
        }));
        s.flush(REPORT).expect_err("the disk refused");
        s.set_syncer_for_tests(fsync_syncer());
        assert_eq!(s.unsynced(), vec![REPORT.to_string()]);
        s.flush(REPORT).unwrap();
        drop(s);
        assert!(!incomplete_after(dir.path(), true));
    }

    #[test]
    fn a_new_draft_is_flushed_into_the_drafts_folder() {
        let dir = TempDir::new().unwrap();
        let (mut s, log) = recording_store(dir.path());
        s.begin(REPORT, "", DraftInit::Empty).unwrap();
        let flushed = taken(&log);
        let entry = dir.path().join(hash16(REPORT));
        assert!(flushed.contains(&Durable::Dir(entry)), "{flushed:?}");
        assert!(flushed.contains(&Durable::Dir(dir.path().to_path_buf())), "{flushed:?}");
    }

    #[test]
    fn renaming_or_removing_a_draft_flushes_the_drafts_folder() {
        let dir = TempDir::new().unwrap();
        let (mut s, log) = recording_store(dir.path());
        s.begin(REPORT, "", DraftInit::Empty).unwrap();
        taken(&log);
        let renamed = "cloudreve://my/sync/Reports/q3 final.xlsx";
        s.rename(REPORT, renamed, None).unwrap();
        let flushed = taken(&log);
        assert!(flushed.contains(&Durable::Dir(dir.path().to_path_buf())), "{flushed:?}");
        assert!(flushed.contains(&Durable::File(dir.path().join(hash16(REPORT)).join("draft.json.tmp"))), "{flushed:?}");
        // Uploaded: gone for good, not back as Pending after a crash.
        s.remove(renamed).unwrap();
        assert!(taken(&log).contains(&Durable::Dir(dir.path().to_path_buf())));
    }

    /// `draft.json` of the draft directory `dir`, edited by `edit`.
    fn edit_meta(dir: &Path, edit: impl FnOnce(&mut serde_json::Value)) {
        let path = dir.join("draft.json");
        let mut meta: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        edit(&mut meta);
        fs::write(&path, serde_json::to_vec(&meta).unwrap()).unwrap();
    }

    fn draft(root: &Path, path: &str, base: &str, content: &[u8]) {
        let mut s = DraftStore::open(root).unwrap();
        s.begin(path, base, DraftInit::Empty).unwrap();
        s.write(path, 0, content).unwrap();
        s.set_state(path, DraftState::Pending).unwrap();
    }

    fn content(s: &mut DraftStore, path: &str) -> Vec<u8> {
        s.read(path, 0, 1000).unwrap().to_vec()
    }

    fn quarantined(root: &Path) -> Vec<Vec<u8>> {
        fs::read_dir(root.join("quarantine"))
            .into_iter()
            .flatten()
            .map(|e| fs::read(e.unwrap().path().join("data")).unwrap_or_default())
            .collect()
    }

    const SAVED: &str = "cloudreve://my/sync/Reports/q3.xlsx.tmp";

    #[test]
    fn a_crash_midway_through_a_rename_keeps_the_draft_under_its_new_name() {
        let dir = TempDir::new().unwrap();
        draft(dir.path(), REPORT, "e1", b"older edits");
        draft(dir.path(), SAVED, "", b"newer save");
        // The metadata moved, the directory did not.
        edit_meta(&dir.path().join(hash16(SAVED)), |m| m["remote_path"] = REPORT.into());
        for launch in 1..=2 {
            let mut s = DraftStore::open(dir.path()).unwrap();
            assert_eq!(content(&mut s, REPORT), b"newer save", "launch {launch}");
            assert_eq!(s.len(), 1);
            assert_eq!(s.state(SAVED), None);
        }
    }

    /// Builds before this one moved the directory first.
    #[test]
    fn a_draft_left_in_another_ones_directory_is_found_by_its_own_path() {
        let dir = TempDir::new().unwrap();
        draft(dir.path(), SAVED, "", b"newer save");
        fs::rename(dir.path().join(hash16(SAVED)), dir.path().join(hash16(REPORT))).unwrap();
        let mut s = DraftStore::open(dir.path()).unwrap();
        assert_eq!(content(&mut s, SAVED), b"newer save");
        s.write(SAVED, 0, b"NEWER").unwrap();
        assert_eq!(content(&mut DraftStore::open(dir.path()).unwrap(), SAVED), b"NEWER save");
    }

    #[test]
    fn a_rename_that_fails_on_a_full_disk_leaves_both_drafts_as_they_were() {
        let dir = TempDir::new().unwrap();
        draft(dir.path(), REPORT, "e1", b"older edits");
        draft(dir.path(), SAVED, "", b"newer save");
        let full = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let is_full = full.clone();
        let syncer: Syncer = Arc::new(move |d: &Durable| match d {
            Durable::File(_) if is_full.load(Ordering::SeqCst) => Err(std::io::Error::from_raw_os_error(libc::ENOSPC)),
            _ => Ok(()),
        });
        let mut s = DraftStore::open_with_syncer(dir.path(), syncer).unwrap();
        full.store(true, Ordering::SeqCst);
        s.rename(SAVED, REPORT, Some("e1")).expect_err("the disk is full");

        let mut reopened = DraftStore::open(dir.path()).unwrap();
        for s in [&mut s, &mut reopened] {
            assert_eq!(content(s, SAVED), b"newer save");
            assert_eq!(s.base_etag(SAVED).as_deref(), Some(""));
            assert_eq!(content(s, REPORT), b"older edits");
        }
    }

    #[test]
    fn a_draft_that_cannot_be_read_back_is_kept_aside_not_deleted() {
        let dir = TempDir::new().unwrap();
        draft(dir.path(), REPORT, "e1", b"torn metadata");
        draft(dir.path(), SAVED, "", b"no metadata");
        fs::write(dir.path().join(hash16(REPORT)).join("draft.json"), b"{\"remote_pa").unwrap();
        fs::remove_file(dir.path().join(hash16(SAVED)).join("draft.json")).unwrap();
        for _launch in 1..=2 {
            assert!(DraftStore::open(dir.path()).unwrap().is_empty());
            let mut kept = quarantined(dir.path());
            kept.sort();
            assert_eq!(kept, vec![b"no metadata".to_vec(), b"torn metadata".to_vec()]);
        }
    }

    #[test]
    fn a_draft_whose_content_is_gone_is_never_uploaded_as_an_empty_file() {
        let dir = TempDir::new().unwrap();
        draft(dir.path(), REPORT, "e1", b"totals");
        fs::remove_file(dir.path().join(hash16(REPORT)).join("data")).unwrap();
        assert!(DraftStore::open(dir.path()).unwrap().pending().is_empty());
    }

    /// Whether the draft reloaded at the next launch may lack bytes, when
    /// `power_cut` came between this session and that one.
    fn incomplete_after(root: &Path, power_cut: bool) -> bool {
        if power_cut {
            edit_meta(&root.join(hash16(REPORT)), |m| m["boot_id"] = "some-earlier-boot".into());
        }
        DraftStore::open(root).unwrap().incomplete(REPORT)
    }

    #[test]
    fn only_a_power_cut_makes_unflushed_edits_doubtful() {
        for (power_cut, doubtful) in [(false, false), (true, true)] {
            let dir = TempDir::new().unwrap();
            {
                let mut s = DraftStore::open(dir.path()).unwrap();
                s.begin(REPORT, "e1", DraftInit::Empty).unwrap();
                s.write(REPORT, 0, b"still typing").unwrap();
            }
            assert_eq!(incomplete_after(dir.path(), power_cut), doubtful, "power cut: {power_cut}");
            // And it is not forgotten by the launch after that.
            assert_eq!(incomplete_after(dir.path(), false), doubtful);
        }
    }

    #[test]
    fn a_closed_file_is_not_doubtful_after_a_power_cut() {
        let dir = TempDir::new().unwrap();
        draft(dir.path(), REPORT, "e1", b"saved and closed");
        assert!(!incomplete_after(dir.path(), true));
        // Opened and written again: doubtful as of its first write.
        {
            let mut s = DraftStore::open(dir.path()).unwrap();
            s.set_state(REPORT, DraftState::Editing).unwrap();
            s.write(REPORT, 0, b"SAVED").unwrap();
        }
        assert!(incomplete_after(dir.path(), true));
    }

    #[test]
    fn a_shorter_content_than_recorded_is_doubtful_after_a_power_cut() {
        let dir = TempDir::new().unwrap();
        draft(dir.path(), REPORT, "e1", b"saved and closed");
        fs::write(dir.path().join(hash16(REPORT)).join("data"), b"saved").unwrap();
        assert!(incomplete_after(dir.path(), true));
    }

    /// What 2.x builds wrote: no field added since.
    #[test]
    fn a_draft_of_an_older_version_is_resumed_as_is() {
        let dir = TempDir::new().unwrap();
        let entry = dir.path().join(hash16(REPORT));
        fs::create_dir_all(&entry).unwrap();
        fs::write(entry.join("data"), b"totals").unwrap();
        fs::write(
            entry.join("draft.json"),
            format!(r#"{{"remote_path":"{REPORT}","base_etag":"e1","size":6,"state":"Editing","last_write_unix":1780000000}}"#),
        )
        .unwrap();
        let mut s = DraftStore::open(dir.path()).unwrap();
        assert_eq!(s.pending(), vec![REPORT.to_string()]);
        assert_eq!(content(&mut s, REPORT), b"totals");
        assert!(!s.incomplete(REPORT));
    }

    /// A draft as a version before canonical paths left it.
    fn old_draft(root: &Path, path: &str, base: &str, content: &str) {
        let entry = root.join(hash16(path));
        fs::create_dir_all(&entry).unwrap();
        fs::write(entry.join("data"), content).unwrap();
        let meta = serde_json::json!({
            "remote_path": path, "base_etag": base, "size": content.len(), "state": "Pending", "last_write_unix": 1780000000,
        });
        fs::write(entry.join("draft.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
    }

    #[test]
    fn drafts_named_by_an_older_version_move_to_the_canonical_path_of_their_file() {
        for (written, base, expected) in [
            // Created here: the name as typed.
            ("cloudreve://my/sync/Invoice #1.pdf", "", "cloudreve://my/sync/Invoice%20%231.pdf"),
            ("cloudreve://my/sync/100% done", "", "cloudreve://my/sync/100%25%20done"),
            ("cloudreve://my/sync/%20", "", "cloudreve://my/sync/%2520"),
            ("cloudreve://my/sync/a+b", "", "cloudreve://my/sync/a%2Bb"),
            ("cloudreve://my/sync/what?.txt", "", "cloudreve://my/sync/what%3F.txt"),
            // In a folder the server listed, and in one renamed here.
            ("cloudreve://my/sync/Mes%20docs/\u{e9}t\u{e9}.txt", "", "cloudreve://my/sync/Mes%20docs/%C3%A9t%C3%A9.txt"),
            ("cloudreve://my/sync/Mes docs/a.txt", "", "cloudreve://my/sync/Mes%20docs/a.txt"),
            // Edited: the server's spelling, or a plain name after a rename.
            ("cloudreve://my/sync/100%25%20done", "e1", "cloudreve://my/sync/100%25%20done"),
            ("cloudreve://my/sync/a&b=c", "e1", "cloudreve://my/sync/a%26b%3Dc"),
            ("cloudreve://my/sync/\u{1f389} party", "e1", "cloudreve://my/sync/%F0%9F%8E%89%20party"),
            ("cloudreve://my/sync/50% off.txt", "e1", "cloudreve://my/sync/50%25%20off.txt"),
        ] {
            let dir = TempDir::new().unwrap();
            old_draft(dir.path(), written, base, "only copy");
            // The second launch must not convert what the first one wrote.
            for launch in 1..=2 {
                let mut s = DraftStore::open(dir.path()).unwrap();
                assert_eq!(s.pending(), vec![expected.to_string()], "{written}, launch {launch}");
                assert_eq!(content(&mut s, expected), b"only copy");
                assert_eq!(s.base_etag(expected).as_deref(), Some(base));
            }
        }
    }

    #[test]
    fn a_converted_draft_is_found_in_its_folder_by_its_plain_name() {
        let dir = TempDir::new().unwrap();
        old_draft(dir.path(), "cloudreve://my/sync/Mes%20docs/100% #1.txt", "", "x");
        let s = DraftStore::open(dir.path()).unwrap();
        assert_eq!(s.local_only_children("cloudreve://my/sync/Mes%20docs"), vec!["100% #1.txt".to_string()]);
    }

    #[test]
    fn two_old_drafts_of_one_file_both_survive() {
        let dir = TempDir::new().unwrap();
        let (listed, typed) = ("cloudreve://my/sync/my%20plan.txt", "cloudreve://my/sync/my plan.txt");
        old_draft(dir.path(), listed, "e1", "edited");
        old_draft(dir.path(), typed, "e0", "renamed onto it");
        for launch in 1..=2 {
            let mut s = DraftStore::open(dir.path()).unwrap();
            let mut paths = s.pending();
            paths.sort();
            assert_eq!(paths.len(), 2, "launch {launch}: {paths:?}");
            assert_eq!(content(&mut s, listed), b"edited");
            assert_eq!(s.base_etag(listed).as_deref(), Some("e1"));
            let copy = paths.iter().find(|p| *p != listed).unwrap();
            assert!(copy.starts_with("cloudreve://my/sync/my%20plan%20(conflict%20"), "{copy}");
            assert_eq!(content(&mut s, copy), b"renamed onto it");
            // Never over a file it does not come from.
            assert_eq!(s.base_etag(copy).as_deref(), Some(""));
        }
        assert!(quarantined(dir.path()).is_empty());
    }

    #[test]
    fn an_old_rename_cut_midway_keeps_the_newer_draft_under_the_canonical_path() {
        let dir = TempDir::new().unwrap();
        let plain = "cloudreve://my/sync/q3 final.xlsx";
        old_draft(dir.path(), plain, "", "older save");
        old_draft(dir.path(), SAVED, "", "newer save");
        edit_meta(&dir.path().join(hash16(SAVED)), |m| m["remote_path"] = plain.into());
        for launch in 1..=2 {
            let mut s = DraftStore::open(dir.path()).unwrap();
            assert_eq!(s.len(), 1, "launch {launch}");
            assert_eq!(content(&mut s, "cloudreve://my/sync/q3%20final.xlsx"), b"newer save");
        }
        assert_eq!(quarantined(dir.path()), vec![b"older save".to_vec()]);
    }

    #[test]
    fn a_conversion_cut_by_a_crash_ends_at_the_next_launch() {
        let dir = TempDir::new().unwrap();
        let (plain, canonical) = ("cloudreve://my/sync/a b.txt", "cloudreve://my/sync/a%20b.txt");
        old_draft(dir.path(), plain, "", "x");
        // The directory moved, its `draft.json` was not rewritten.
        fs::rename(dir.path().join(hash16(plain)), dir.path().join(hash16(canonical))).unwrap();
        let mut s = DraftStore::open(dir.path()).unwrap();
        assert_eq!(s.pending(), vec![canonical.to_string()]);
        assert_eq!(content(&mut s, canonical), b"x");
    }

    #[test]
    fn a_conflict_copy_is_named_after_the_plain_name() {
        let original = "cloudreve://my/sync/100%25%20d%C3%A9j%C3%A0.v2.txt";
        let copy = conflict_copy_path(original, 1);
        let name = uri_name(&copy);
        assert!(name.starts_with("100% d\u{e9}j\u{e0}.v2 (conflict 2") && name.ends_with(").txt"), "{name}");
        assert_eq!(uri_name(&conflict_copy_path(original, 2)), name.replace(").txt", ") 2.txt"));
        assert!(copy.starts_with("cloudreve://my/sync/100%25%20d%C3%A9j%C3%A0"), "{copy}");
    }

    #[test]
    fn a_conflict_copy_of_a_long_name_is_not_too_long_for_the_server() {
        // 251 bytes: accepted as it is. Two bytes a letter, three a kanji.
        for (stem, ext) in [("\u{e9}".repeat(123), ".docx"), ("\u{6f22}".repeat(82), ".docx"), ("a".repeat(251), "")] {
            let original = child_uri("cloudreve://my/sync", &format!("{stem}{ext}"));
            for (n, end) in [(1, format!("){ext}")), (12, format!(") 12{ext}"))] {
                let name = uri_name(&conflict_copy_path(&original, n));
                assert!((250..=255).contains(&name.len()), "{} bytes: {name}", name.len());
                assert!(name.ends_with(&end), "{name}");
                let (kept, _) = name.split_once(" (conflict 2").expect("the date is whole");
                assert!(stem.starts_with(kept), "{name}");
            }
        }
    }

    #[test]
    fn an_extension_too_long_to_be_one_is_cut_like_the_rest() {
        let original = child_uri("cloudreve://my/sync", &format!("v1.{}", "x".repeat(240)));
        let name = uri_name(&conflict_copy_path(&original, 1));
        assert_eq!(name.len(), 255);
        assert!(name.starts_with("v1.xxx") && name.ends_with(')'), "{name}");
    }

    #[test]
    fn downloaded_content_is_flushed_before_the_draft_is_recorded() {
        let dir = TempDir::new().unwrap();
        let (mut s, log) = recording_store(dir.path());
        let download = dir.path().join("materialize-1");
        fs::write(&download, b"server content").unwrap();
        s.begin(REPORT, "e1", DraftInit::Materialized(download)).unwrap();
        let flushed = taken(&log);
        let entry = dir.path().join(hash16(REPORT));
        let data = flushed.iter().position(|d| *d == Durable::File(entry.join("data")));
        let meta = flushed.iter().position(|d| *d == Durable::File(entry.join("draft.json.tmp")));
        assert!(data.is_some() && data < meta, "{flushed:?}");
    }

    #[test]
    fn adopting_a_remote_etag_flushes_the_state() {
        let dir = TempDir::new().unwrap();
        let (mut s, log) = recording_store(dir.path());
        s.begin(REPORT, "", DraftInit::Empty).unwrap();
        taken(&log);
        s.set_base_etag(REPORT, "etag-after-upload").unwrap();
        let entry = dir.path().join(hash16(REPORT));
        assert!(taken(&log).contains(&Durable::File(entry.join("draft.json.tmp"))));
    }

    #[test]
    fn a_draft_demoted_at_launch_flushes_its_new_state() {
        let dir = TempDir::new().unwrap();
        {
            let mut s = DraftStore::open(dir.path()).unwrap();
            s.begin(REPORT, "", DraftInit::Empty).unwrap();
            s.set_state(REPORT, DraftState::Uploading).unwrap();
        }
        let (s, log) = recording_store(dir.path());
        assert_eq!(s.state(REPORT), Some(DraftState::Pending));
        let entry = dir.path().join(hash16(REPORT));
        assert!(taken(&log).contains(&Durable::File(entry.join("draft.json.tmp"))));
    }
}
