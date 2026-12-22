# On-demand drives: architecture

How "Files on demand" works inside the client. For what users see, read the
[README](../README.md#files-on-demand-beta). This page describes the code as it is.

## The idea

An on-demand drive is a virtual filesystem mounted on the drive folder. Every
file and folder of the cloud is listed, but bytes are downloaded only when a
program reads them, and kept in a local block cache. Writes go to local
*drafts* and are uploaded a moment after the file is closed.

There is no macFUSE and no File Provider extension (the app is not signed):

| OS | How the folder is mounted |
|---|---|
| macOS | An NFSv3 server inside the app (`nfs3_server` crate), on a Unix socket in a folder only the user can enter, mounted with the system's `/sbin/mount_nfs`. |
| Linux | FUSE through the `fuser` crate (pure Rust, no libfuse link); mounting goes through the system's setuid `fusermount3`. |

"One brain, two plugs": all behavior lives in one facade (`Vfs`); the NFS and
FUSE adapters only translate requests and errors.

## Crates and modules

```
crates/cloudreve-vfs/        the virtual filesystem (no app knowledge)
  vfs.rs           Vfs facade: lookup/readdir/open/read/write/create/
                   mkdir/rename/unlink/close, the junk overlay, busy rules
  tree.rs          lazy directory tree: NodeIds (stable inodes), listings
                   cached LISTING_TTL (5 s), invalidation, Unicode matching
  cache.rs         1 MiB block cache per (path, etag), LRU, pinned while open
  writeback.rs     DraftStore (on-disk drafts) + WriteBackQueue (debounced,
                   one-at-a-time uploads, retries, conflict copies)
  junk.rs          OS/app metadata names: local-only or refused
  pending.rs       slow NFS requests answered at the kernel's retry
  deleted_open.rs  macOS: files deleted while an app has them open
  nfs.rs           macOS adapter (NFSv3 procedures -> Vfs)
  fuse.rs          Linux adapter (fuser::Filesystem -> Vfs), cfg(linux)
  frontend_util.rs shared attributes and errno classification
  mount.rs         mount/unmount per OS, stale-mount detection and cleanup
  nudge.rs         makes open Finder/Nautilus windows refresh

crates/cloudreve-sync/       the app side
  drive/vfs_mode.rs   cache dir, cache size, attach/detach, Linux FUSE
                      preflight, mount error classification + messages
  drive/mounts.rs     Mount: DriveMode branches in start/pause/resume/
                      shutdown/delete, VfsEvent pump -> counters + toasts
  drive/manager/      DriveManager: load/add/resume/remove, status summary
  drive/remote_events.rs  server events (SSE) -> tree invalidation, retries
```

## Reading

1. `lookup`/`readdir` list a folder from the server the first time and keep
   the listing for `LISTING_TTL`; a server event for that folder forgets it
   early. A failed listing (offline) keeps serving the last known content.
   One listing per folder is under way at a time, shared by every request
   (`Flight` in `tree.rs`). A folder already known is served as it is after
   `LISTING_GRACE` (1 s) if the server is slow or silent, unless it was
   changed from here since. An answer never undoes a rename, an upload or a
   creation made after it was requested.
2. `open` asks the server for nothing; the first read that has to download
   something asks for a signed download URL, kept for the handle. A cached
   file therefore opens whatever the network does.
3. `read` serves 1 MiB blocks from `cache.rs`; missing runs are fetched with
   ranged GETs (plus readahead). Every answer is checked before a byte of it
   is used: a `206` must carry the asked `Content-Range`, a `200` (a server
   that ignores `Range`, handled by slicing) the file's exact length.
   Cloudreve reports an expired URL as a `200` with a JSON body, so anything
   else gets the URL refreshed once, then fails the read and refreshes the
   file's attributes. A download silent for 30 s is dropped.
   Only Cloudreve's own content URLs are moved onto the configured address
   (`Client::rewrite_url_origin`); S3, OneDrive... links are used as given.
4. Block lists carry a format version and a checksum per block: entries of an
   earlier version, or bytes lost in a power cut, are downloaded again.
5. Blocks are keyed by etag: a new version on the server never serves old
   bytes. The cache is capped (10 GiB, clamped down on a nearly full disk,
   512 MiB floor); open files are pinned; drafts are never evicted.

On macOS a request slower than the NFS soft timeout (a read, a listing, the
first write to a big file) answers `NFS3ERR_JUKEBOX` so the kernel retries
instead of failing; the work goes on in `pending.rs`, which gives its result to
the retry, and never to a different or newer request. On Linux, every request
that may use the network runs as a task, so one slow download never blocks the
mount.

NFS has no open files, so each READ would otherwise open the current version:
`Vfs::read_version` keeps a reader on the version (and download URL) it
started with, for the READs that follow within 10 s near the last one. A
READ at offset 0, or any change saved here, gets the current version. If the
new version is shorter, the read under way fails (EIO) rather than being cut.

## Writing

```
write -> draft (Editing) --close--> Pending --2 s debounce--> Uploading
           ^                                                    |
           |            confirmed by the server: draft removed <--+
           +-- reopen before the upload starts cancels it       |
                                     failure: Pending, retried <-+
```

- A draft is a full local copy (`~/.cloudreve/vfs-cache/<drive>/drafts/`) plus
  `draft.json` (path, base etag, state). Partial writes to an existing file
  first materialize its current content.
- `remote_path` everywhere (tree, drafts, cache, locks, events) is a canonical
  URI: names percent-encoded one way, whatever spelling the server or an old
  version used, because it is compared as a string. Build one with `child_uri`,
  read one from outside with `canonical_uri`, show a name with `uri_name`
  (`cloudreve_api::models::uri`); never join a name by hand: the server takes
  a raw `#` or `?` for the end of the path. Server events carry plain paths
  (`descendant_uri`).
- Drafts written before that (`draft.json` without `format`) are filed again
  under their canonical path at launch. Two that turn out to be the same file
  are both kept, one as a conflicted copy.
- On restart, every draft is queued again (`Editing` and `Uploading` are
  demoted to `Pending`): nothing written is lost by quitting or crashing. A
  draft that cannot be read back is moved to `drafts/quarantine/`, never
  deleted; removing the drive warns about it like about a pending draft. One
  that was being written when the machine lost power may lack bytes: it goes
  up as a conflicted copy, never over the cloud version.
- A file kept open is uploaded once left alone for `IDLE_FLUSH` (30 s); its
  draft then stays until the last handle closes, so the app goes on reading
  and writing it, and later writes are uploaded in turn.
- What was written is flushed to the disk (plain `fsync`) when the last handle
  closes, on `fsync`, at the end of the debounce and at shutdown, and
  `draft.json` then says so (`unsynced`): only a draft written since is
  doubtful after a power cut. The NFS mount, which opens and closes the file
  for every WRITE, answers `UNSTABLE` instead and flushes on COMMIT (or before
  answering a WRITE that asks to be stable, or a resize). A failed flush is an
  error for the app. The write verifier is the random handle generation, so it
  changes with every server.
- Before uploading, the server's current etag is compared to the draft's base
  etag. If someone else changed the file, the draft is uploaded as a
  *conflicted copy* next to it (`ConflictSaved` event, notification). Nothing
  is ever overwritten. Same for a new file whose name was taken on the server
  meanwhile.
- After an upload the server must report the file with the size that was
  sent; otherwise, or if it cannot be asked (3 tries), the upload counts as
  failed and the draft stays. The next cycle compares the server's file with
  the draft and drops the draft without sending it again if they are equal.
  Same for a conflicted copy, whose place `draft.json` keeps (`copy_uri`).
- That check, and reading the new etag after an upload, ask the server about
  the one file (`GET /file/info`), never re-list its folder: copying n files
  into a folder would otherwise cost n listings of up to n entries.
- Failed uploads (3 attempts) are parked and retried on their own after 30 s,
  then with a doubling delay capped at 10 min, and on every server reconnect.
- Deleting a file stops its running upload, and drops its draft only once the
  server deleted it. Renaming it, or saving over it, gives the upload
  `UPLOAD_GRACE` (0.7 s) to land, then stops it; it starts over under the new
  name. Busy is answered only if it cannot be stopped within `BUSY_GRACE`.
- `rename` onto an existing file (every editor's atomic save): the server has
  no such call, so the destination is renamed aside (`name (replaced ...)`),
  the source takes its place, then the old one is deleted. A step that fails
  is undone. A draft follows its file.

## Names and metadata

- `junk.rs` decides per name. **Local-only** (works, kept in memory, never
  uploaded, hidden from listings): `._*` AppleDouble sidecars (macOS stores
  xattrs and Finder tags there on NFS), `.DS_Store`, `.VolumeIcon.icns`,
  `Icon\r`, KDE's `.directory`, LibreOffice `.~lock.*#`, MS Office `~$*`, the
  app's own `.cloudreve-refresh`. **Refused** (EACCES): volume folders such as
  `.Trashes`, `.Spotlight-V100`, `.TemporaryItems`, `.fseventsd`, Linux
  `.Trash`/`.Trash-<uid>`, `__MACOSX`. Refusing the trash folders makes Finder
  and Nautilus offer to delete immediately instead of moving files into a
  hidden folder of the cloud.
- A file deleted while open: the macOS NFS client renames it to `.nfs.<id>`
  until the last close. `deleted_open.rs` hides it, no upload ever starts for
  a file of that name (idle flush, retries and relaunch included), and it is
  recorded in `<cache>/deleted-open.json`, so that what a crash leaves, on the
  server or as a draft, is deleted at the next mount. (While it is open, a file the server
  already had is there under that name.) Renaming its folder takes its draft
  and that record along. On Linux deleting an open file answers
  busy.
- Temp files editors rename onto the real name (`.goutputstream-*`,
  `~WRL*.tmp`, `lu*.tmp`) are ordinary files: junk can never be renamed onto
  a real name.
- Unicode: macOS sends decomposed names (NFD). Lookups match names equal
  under NFC, and names the client creates are sent to the server in NFC.

## Mount lifecycle

- `vfs_mode::attach`: clean a stale mount first, then require an empty folder
  (`.DS_Store` and the like aside: they stay, hidden under the mount),
  then (Linux) check `/dev/fuse` and `fusermount3`, then mount.
- macOS: the server listens on `~/.cloudreve/nfs/cloudreve-<random>.sock` (folder
  mode 0700; under the user's temp folder when that path is too long). An NFS
  caller's uid is only a claim and `nfsstat -m -v` shows anyone the root
  handle, so a loopback port would let another account use the drive. If
  `mount_nfs` refuses the socket, the app falls back to `127.0.0.1` and logs a
  warning.
- A marker `<cache>/mount.port` records the owner (macOS: the socket path
  and the pid, or the port after a fallback or an older version; Linux: the pid). On macOS a
  dead mount is also recognized without it: by the socket's name, or by the
  port `nfsstat` gives. A socket whose file is gone proves nothing: then the pid
  decides, and without one the mount is left alone. `cleanup_stale_mount` only force-unmounts a mount whose
  owner is gone — never another running instance's. On Linux a mount that
  answers ENOTCONN is stale even without a marker; `/proc/mounts` escapes
  (`\040` for a space) are decoded; the unmount ladder ends with
  `fusermount3 -uz` (lazy), which works for a regular user on a busy mount.
- macOS mount options: `nobrowse` (no Desktop icon), `locallocks`,
  `actimeo=1`, `nonegnamecache`, soft mount with short timeouts; Spotlight is
  kept off with `.metadata_never_index`.
- macOS: a drive still busy is flushed and retried for about 1.5 s before the
  unmount is forced (`umount -f` drops what the kernel has not written yet).
- A drive folder that is a symlink is mounted and recognized at its target.
- Pause and quit (from the menu, or by SIGTERM/SIGINT) unmount; remove also deletes the cache (after giving running
  uploads up to 20 s). The Linux FUSE session unmounts on drop.

### When mounting fails

`classify_mount_error` maps the error to a `MountProblem` (folder not empty,
FUSE missing, permission denied, stale mount, other) and
`mount_problem_message` turns it into a localized sentence that says what to
do (`locales/app.yaml`, `mountError*`).

- Adding a drive: the add window shows that sentence and stays on the last
  step (the sign-in is kept), nothing is saved.
- At launch: the drive is **kept** (listed and saved in `drives.json`) with
  `status: mount_failed` and the sentence in `DriveInfo::mount_error` and
  `StatusSummary::mount_errors`; a notification is shown. Its `Vfs` still runs,
  so drafts from the last session keep uploading. "Retry" (`resume_sync`)
  remounts and clears the error.
- A mirror drive whose sync folder cannot be opened, or is no longer the one
  that was synced (`drive::sync_root` in `cloudreve-sync`), is kept and
  reported the same way. A folder is known by its inode; the root of a volume,
  whose inode is the same on every disk, must also hold a synced file.

## Refreshing open windows

The NFS client and FUSE kernel cache attributes for 1 s, so a remote change
shows up on the next look. But Finder and Nautilus only re-read a folder when
they get an event: on a remote change the app creates and removes a probe file
(`.cloudreve-refresh`, local-only) in that folder through the mount itself,
which fires FSEvents/kqueue (macOS) or inotify (Linux) in the file manager.

## Status shown to the user

- `StatusSummary::pending_uploads[drive]`: files whose changes are not on the
  server yet (all drafts, including parked failures).
- `StatusSummary::expired_drives`, `online`: drives to sign in again, and
  whether the last heartbeat got an answer. The popup footer says "up to date"
  only when none of these, nor a mount or upload problem, applies.
- The popup refetches on `Event::SummaryChanged`: sent by the task queue for a
  mirror drive, by `Mount::summary_changed` for everything else (upload steps,
  mount problems, sign-in, pause; bursts are coalesced), and each time the
  window is shown.
- `DriveInfo::unsynced_files`: same count, used to warn before removing a drive. `remove_drive` counts
  again and answers `unsynced_changes` unless called with `force` (the user
  accepted the loss). Without a `Vfs` (its cache could not be opened), the
  drafts are counted on disk.
- Toasts: conflict copy created, upload given up for good, cache limited by
  low disk space, drive could not be opened.

## Tests

| Suite | What it covers | Where it runs |
|---|---|---|
| `cloudreve-vfs` unit + `tests/*.rs` (wiremock server) | the facade end to end: reads, drafts, uploads, conflicts, renames, junk, Unicode, offline | everywhere |
| `tests/mounted_macos.rs`, `mounted_macos_apps.rs` | real NFS mount: Finder-like copies with xattrs, locks, soft timeouts, refresh, crash recovery, NSDocument safe save, Move to Trash, Finder tags (through Foundation, via `tests/support/macos_file_apis.swift`) | macOS CI (local runs need the Network Volumes permission) |
| `tests/mounted_linux.rs`, `mounted_linux_desktop.rs` | real FUSE mount: read/write, EBUSY, refresh, desktop trash, office locks, gedit-style save, `renameat2` no-replace, free space, slow download vs browsing, a real SIGKILL crash | Linux CI |
| `cloudreve-sync` (`on_demand_*.rs`, `manager` unit tests) | app wiring: mount seam, failure at launch kept + retry, status counts, SSE | everywhere |
| `cloudreve-desktop --lib` | the Tauri command boundary and JSON shapes the UI reads | everywhere |
| `cloudreve-vfs/tests/real_server_vfs.rs`, `cloudreve-sync/tests/real_server_{sync,restart,mounted}.rs` | the same against the official Cloudreve release instead of wiremock: listings past the page size, Unicode, 110 MiB ranged reads, every write and namespace op, 2000-file copies, conflicts, quota, offline (a TCP proxy cut), relaunch, SSE latency, mirror and on-demand drives added through `DriveManager`, mounted for real in `_mounted` | CI job `e2e` (macOS and Linux); locally with a server |

The real-server suites skip unless `CLOUDREVE_E2E_URL` is set. Start a pinned
server and export what it prints (`_mounted` also needs `CLOUDREVE_E2E_MOUNT=1`):

```sh
scripts/e2e-server.sh /tmp/cloudreve-e2e        # prints CLOUDREVE_E2E_URL=...
export CLOUDREVE_E2E_URL=http://127.0.0.1:5212
cargo test -p cloudreve-vfs --test real_server_vfs
cargo test -p cloudreve-sync --test real_server_sync --test real_server_restart -- --test-threads=1
```

The drives get OAuth tokens through the desktop client's own authorization
code + PKCE flow (consent granted through the web app's API); the checks of
what the server holds use raw HTTP, never `cloudreve-api`. One test at a
time for the `cloudreve-sync` suites: Cloudreve 4.19.1 on SQLite deadlocks
when an event subscription is resumed while another request writes.

Running the Linux mounted suites on a Mac: Docker with FUSE,

```sh
docker run --rm --device /dev/fuse --cap-add SYS_ADMIN --security-opt apparmor:unconfined \
  -v "$PWD":/src -w /src rust:1-bookworm bash -c \
  'apt-get update && apt-get install -y fuse3 libssl-dev pkg-config && useradd -m t && \
   su t -c "PATH=$PATH CARGO_HOME=/tmp/cargo CARGO_TARGET_DIR=/tmp/target cargo test -p cloudreve-vfs --test mounted_linux --test mounted_linux_desktop"'
```

## Known limits

- Extended attributes and Finder tags are kept in memory only (forgotten at
  quit); permissions, owners and times set by programs are not stored.
- No symlinks, hard links or special files on the drive.
- Names Cloudreve refuses whatever its settings (`\ / : * ? " < > |`) are refused
  with EINVAL. What a storage policy forbids on top is only known when the
  upload fails.
- The quota shown by the OS is a fixed 1 TiB, not the cloud's real quota.
- Renaming a folder that contains unsaved changes is refused (busy) until they
  are uploaded.
- Linux: swapping two files (`renameat2` with `RENAME_EXCHANGE`) is refused.
- An open file deleted on the server keeps its old content for that handle.
- Changing the mode of an existing drive is not supported (remove and add it
  again).
