//! Mount lifecycle for the on-demand VFS, across both frontends (phase 3,
//! D1/D4/D5/D6): [`mount`] wires the platform-appropriate frontend up to a
//! real OS mount (`nfs3_server` + `mount_nfs` on macOS, `fuser` +
//! libfuse/`fusermount3` on Linux), returns a [`MountedVfs`] RAII handle,
//! and [`cleanup_stale_mount`] recovers a mountpoint left behind by an
//! unclean shutdown.
//!
//! Platform dispatch is entirely `cfg`-gated INSIDE this one file (D1):
//! each OS gets its own private `{macos,linux}_impl` submodule, re-exported
//! under the SAME three names (`mount`, `MountedVfs`, `cleanup_stale_mount`)
//! so callers never see which branch compiled. Only one of the two
//! submodules exists in any given build — this crate declares no fallback
//! for any third OS (matching the status quo before this task: the macOS
//! branch previously had no Linux counterpart at all, just a whole-file
//! `#[cfg(target_os = "macos")]` gate in `lib.rs`, which this task relaxes
//! to per-item gating here so both branches can share this one file and its
//! `run_ok`/`resolve_mountpoint_for_comparison` helpers below).
//!
//! **Verification status:** the `macos_impl` module is exercised by
//! `tests/mounted_macos.rs` on this development machine (macOS). The
//! `linux_impl` module below is `#[cfg(target_os = "linux")]`-gated and has
//! never compiled or run anywhere but a Linux CI runner (Task 5) — every
//! doc claim about it follows from reading the vendored `fuser` crate
//! source, not from execution. See `fuse.rs`'s module doc for the same
//! caveat about `VfsFuse` itself.
//!
//! ## Phase 4 (this task): mount robustness
//!
//! Three carried obligations, all shared (OS-agnostic) machinery below:
//!
//! - **Pre-clean.** `mount()` now calls `cleanup_stale_mount` FIRST, before
//!   ever attempting its own bind/attach — D5's original intent, which
//!   previously only ran when a caller remembered to invoke it by hand.
//!   Best-effort: a pre-clean failure is logged and the mount is attempted
//!   anyway, so a pre-clean bug never masks (or replaces) the real mount
//!   attempt's own, more specific error.
//! - **Bounded shell-outs.** Every subprocess call this module makes now
//!   runs through [`blocking_bounded`]/[`run_ok_bounded`]: `spawn_blocking`
//!   (so a wedged command blocks a blocking-pool thread, never an async
//!   worker) plus `tokio::time::timeout` (so a wedged command still fails
//!   the call rather than hanging it forever). [`MOUNT_BUDGET`],
//!   [`UMOUNT_STEP_BUDGET`], and [`DETECT_BUDGET`] are the three documented
//!   budgets. The one deliberate exception is `MountedVfs`'s `Drop`
//!   fallback, which cannot `.await` at all (see `macos_impl`'s
//!   `escalate_unmount_sync` doc) and keeps the pre-existing, unbounded,
//!   best-effort behavior — disclosed there, not silently narrowed here.
//! - **Two-instance false positive.** A mount-table match at a given path
//!   only proves SOME mount from `127.0.0.1` (NFS) / some `fuse*` mount
//!   (Linux) sits there — it cannot by itself tell "our own crashed
//!   instance" apart from "a currently-alive sibling (another running copy
//!   of this app, or a relaunch that reused the same mountpoint before the
//!   old one fully exited) still correctly serving it". [`mount`] now
//!   records an identity marker at `<cache_dir>/mount.port` on every
//!   successful bind (macOS: the server's Unix socket path and, on a second
//!   line, this process's pid; or the port alone when it had to fall back to
//!   loopback — always a port before the socket;
//!   Linux: this process's pid — there is no port at all for a FUSE mount,
//!   see `linux_impl`'s doc for why a pid is the closest analogous
//!   identity signal), and [`cleanup_stale_mount`] only ever force-unmounts
//!   a mount-table match once that SPECIFIC recorded owner is provably
//!   unreachable/dead — never on a bare path+source match alone. The
//!   decision itself is pure/testable independent of any real OS call: see
//!   [`is_stale`].
//!
//! ## Shared helpers
//!
//! `run_ok`/`run_ok_bounded`, `resolve_mountpoint_for_comparison`, the
//! mount-marker read/write helpers, and `is_stale` are pure or
//! OS-agnostic-I/O logic used identically by both platforms' stale-mount
//! detection and unmount escalation, so they live here, unconditionally
//! compiled, rather than duplicated per OS. Their unit tests (bottom of
//! this file) are the ONLY tests in this module that run on both CI
//! platforms — everything mount-specific is real-mount E2E,
//! `tests/mounted_{macos,linux}.rs`.

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, Result};

/// Total budget for the whole blocking OS attach step inside `mount()`
/// (macOS: `mount_nfs`; see `linux_impl`'s doc for why `fuser::
/// spawn_mount2` deliberately stays OUTSIDE this budget). Generous next to
/// a healthy attach (sub-second in practice against a live in-process
/// server on this machine) but still finite: a wedged mount helper must
/// fail the call, not hang the caller — and everything transitively
/// awaiting it — forever.
const MOUNT_BUDGET: Duration = Duration::from_secs(15);

/// Budget for ONE rung of an unmount escalation chain (plain `umount`, then
/// `umount -f`, etc. — see each platform's `escalate_unmount`), not the
/// whole chain. Each rung gets its own fresh budget so an early rung
/// wedging (rather than cleanly failing) can't eat into the time a LATER,
/// more forceful rung would have needed.
const UMOUNT_STEP_BUDGET: Duration = Duration::from_secs(10);

/// Budget for a single, local, read-only diagnostic step: listing the
/// mount table, reading `/proc/mounts`, or a loopback TCP liveness probe.
/// Much shorter than the two budgets above since none of these talk to the
/// (possibly dead) mount itself — only to the OS's own bookkeeping, or a
/// bare loopback socket — so a healthy answer is near-instant; this budget
/// exists purely so a pathological hang here can't stall detection.
const DETECT_BUDGET: Duration = Duration::from_secs(5);

/// Runs `cmd args...`, returning whether it exited successfully. Spawn
/// failures (binary missing, etc.) count as failure too — callers' own
/// escalation chains just move on to the next attempt. Synchronous:
/// callers on the async paths below always reach this through
/// [`run_ok_bounded`] instead; the one exception is `MountedVfs::Drop`'s
/// fallback, which cannot `.await` — see `macos_impl::escalate_unmount_sync`.
fn run_ok(cmd: &str, args: &[&OsStr]) -> bool {
    Command::new(cmd).args(args).output().map(|o| o.status.success()).unwrap_or(false)
}

/// Runs a blocking closure off the async executor via `spawn_blocking`,
/// bounded by `budget`. Every mount/umount shell-out (and the loopback
/// liveness probe) in this module goes through this, directly or via
/// [`run_ok_bounded`] — a real subprocess or socket call can block for the
/// OS's own timeout duration (or genuinely hang), which must never stall
/// the calling task indefinitely. `budget` elapsing, or the blocking
/// closure itself panicking, both surface as `Err`: callers already treat
/// "this attempt failed" uniformly regardless of which.
async fn blocking_bounded<T, F>(budget: Duration, f: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    tokio::time::timeout(budget, tokio::task::spawn_blocking(f))
        .await
        .context("blocking shell-out exceeded its deadline")?
        .context("blocking shell-out task panicked")
}

/// Async, bounded counterpart of [`run_ok`] for a single escalation rung.
/// Takes owned `args` (not borrowed `&OsStr`s) since the closure it builds
/// must be `'static` to cross into `spawn_blocking`.
async fn run_ok_bounded(cmd: &'static str, args: Vec<OsString>, budget: Duration) -> bool {
    blocking_bounded(budget, move || {
        let arg_refs: Vec<&OsStr> = args.iter().map(OsString::as_os_str).collect();
        run_ok(cmd, &arg_refs)
    })
    .await
    .unwrap_or(false)
}

/// Resolves `mountpoint`'s ancestor symlinks, and `mountpoint` itself when
/// it is a symlink (a drive folder moved to another disk and linked back:
/// the OS mounts on, and lists, what the link points at), WITHOUT ever stat-ing
/// `mountpoint` itself — that stat is exactly the operation that can stall
/// (macOS: for a soft-mount's whole timeout against a dead NFS server;
/// Linux: against a FUSE mount whose reader thread is gone, the kernel
/// blocks most syscalls on it until it's unmounted) against precisely the
/// dead mount this function exists to help detect. Canonicalizes the
/// PARENT directory instead (always a plain, un-mounted local directory —
/// it can't be the mount, so it can't stall) and re-joins `mountpoint`'s
/// own final path component onto the result. Both platforms' own mount
/// tables (`mount`'s output on macOS, `/proc/mounts` on Linux) report
/// fully-resolved paths (e.g. macOS's `/tmp` -> `/private/tmp`), so this is
/// what makes each platform's string comparison line up.
///
/// Whether it is a symlink is asked with `readlink(2)`, which answers
/// EINVAL for a mounted directory from its type alone.
///
/// Falls back to the raw, un-resolved path when there's no parent to
/// canonicalize (`mountpoint` has no parent component, e.g. `/`) or the
/// parent lookup itself fails for some other reason.
fn resolve_mountpoint_for_comparison(mountpoint: &Path) -> PathBuf {
    let (Some(parent), Some(file_name)) = (mountpoint.parent(), mountpoint.file_name()) else {
        return mountpoint.to_path_buf();
    };
    let Ok(parent) = std::fs::canonicalize(parent) else {
        return mountpoint.to_path_buf();
    };
    let mut resolved = parent.join(file_name);
    // Bounded, for a link that points at itself.
    for _ in 0..16 {
        let Ok(target) = std::fs::read_link(&resolved) else { return resolved };
        // An absolute target replaces the whole path.
        let target = resolved.parent().unwrap_or(Path::new("/")).join(target);
        let (Some(parent), Some(file_name)) = (target.parent(), target.file_name()) else {
            return target;
        };
        let Ok(parent) = std::fs::canonicalize(parent) else { return target };
        resolved = parent.join(file_name);
    }
    mountpoint.to_path_buf()
}

/// Where [`mount`] records its identity marker (this task's two-instance
/// fix) — see the module doc's "Two-instance false positive" section for
/// what each platform stores there and why.
fn mount_marker_path(cache_dir: &Path) -> PathBuf {
    cache_dir.join("mount.port")
}

/// Persists `value` (a port number on macOS, a pid on Linux — see the
/// module doc) as this mount's identity marker. Best-effort from every call
/// site (a failure here only degrades a FUTURE crash's pre-clean back to
/// the pre-this-task "leave it for a human" behavior — it must never fail
/// the mount that's already succeeded by the time this runs).
fn write_mount_marker(cache_dir: &Path, value: &str) -> Result<()> {
    std::fs::create_dir_all(cache_dir)
        .with_context(|| format!("failed to create cache dir {}", cache_dir.display()))?;
    let path = mount_marker_path(cache_dir);
    std::fs::write(&path, value)
        .with_context(|| format!("failed to write mount marker {}", path.display()))
}

/// Reads back whatever [`write_mount_marker`] last stored, trimmed.
/// `None` covers both "never written" and "unreadable" alike — either way
/// there is nothing to positively attribute a mount-table match to.
fn read_mount_marker(cache_dir: &Path) -> Option<String> {
    std::fs::read_to_string(mount_marker_path(cache_dir)).ok().map(|s| s.trim().to_string())
}

/// Best-effort delete of the marker — called once a mount is known gone
/// (cleanly unmounted, or force-cleaned as stale) so a stale leftover
/// marker never outlives the mount it described. Never fails the caller:
/// a failure here only means a future pre-clean might (harmlessly) find a
/// marker pointing at an owner that, on re-probing, is already gone.
fn remove_mount_marker(cache_dir: &Path) {
    let path = mount_marker_path(cache_dir);
    if let Err(err) = std::fs::remove_file(&path) {
        if err.kind() != std::io::ErrorKind::NotFound {
            tracing::warn!(path = %path.display(), err = %format!("{err:#}"), "vfs mount: failed to remove the mount marker");
        }
    }
}

/// Decodes the octal escapes `/proc/mounts` writes for whitespace and
/// backslashes in a path field (proc(5): a space is `\040`, a tab `\011`,
/// a newline `\012`, a backslash `\134`). Anything that is not a full
/// three-digit octal escape is kept as is. Compiled on every OS so its
/// unit test runs on the macOS dev machine too; only Linux calls it.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn unescape_proc_mounts_field(field: &str) -> String {
    let bytes = field.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 3 < bytes.len() {
            let digits = &bytes[i + 1..i + 4];
            if digits.iter().all(|d| (b'0'..=b'7').contains(d)) {
                let value = (digits[0] - b'0') as u32 * 64 + (digits[1] - b'0') as u32 * 8 + (digits[2] - b'0') as u32;
                if value <= 0xff {
                    out.push(value as u8);
                    i += 4;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Decides whether a mount-table match at some path should be treated as
/// stale, given what's known about OUR recorded identity marker for it —
/// the pure decision core of this task's two-instance fix, deliberately
/// factored out from any real OS call (`is_our_nfs_mount`/
/// `is_our_fuse_mount` are the only callers) so it can be pinned by a
/// deterministic unit test independent of any real mount.
///
/// - No mount-table match at all: never stale — nothing to clean.
/// - A match, but no marker was ever recorded for this cache_dir (`None`):
///   NOT treated as stale. Conservative on purpose: without a positive
///   record of having mounted here ourselves, this match cannot be
///   attributed to a dead instance of ours, so leaving it alone beats
///   risking a force-unmount of someone else's live mount.
/// - A match, a marker WAS recorded, and its owner (the process on the
///   other end — a TCP listener on macOS, a pid on Linux) is still alive:
///   NOT stale. This is the two-instance false positive itself: a
///   currently-alive sibling still legitimately owns this mountpoint.
/// - A match, a marker WAS recorded, and its owner is dead: stale.

fn is_stale(mount_table_match: bool, marker_owner_alive: Option<bool>) -> bool {
    if !mount_table_match {
        return false;
    }
    matches!(marker_owner_alive, Some(false))
}

/// Whether pid `pid` currently names a live process — `kill(pid, 0)`
/// sends no signal, only checking permission/existence: `ESRCH` means
/// dead, anything else (success, or `EPERM` — the process exists but we
/// lack permission to signal it, still proof it's alive) means alive.
/// A pid can be reused by an unrelated process: that errs on the side of
/// leaving a mount alone.
fn is_pid_alive(pid: i32) -> bool {
    // SAFETY: `kill` with signal 0 sends nothing; it only queries
    // existence/permission, and takes no pointer arguments — there is
    // nothing here for the caller to uphold beyond a valid `pid`
    // value, which every `i32` is.
    let result = unsafe { libc::kill(pid, 0) };
    result == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

#[cfg(target_os = "macos")]
mod macos_impl {
    //! macOS mount lifecycle (phase 3, D1/D4/D5; phase 4 this task):
    //! shells out to the OS's built-in `/sbin/mount_nfs` to attach
    //! [`VfsNfs`]'s in-process `nfs3_server` listener — rclone's own
    //! `nfsmount` pattern, verified live against this crate's
    //! `nfs3_server`, except that it listens on a Unix socket in a folder
    //! only this user can enter (see `nfs::start_server_on_socket`), and on
    //! a loopback port only where macOS refuses one. See [`MOUNT_OPTS`]'s
    //! doc for exactly what the OS accepted.
    //!
    //! ## Lifecycle
    //!
    //! [`MountedVfs`] owns the server's `JoinHandle`, the mountpoint, and
    //! (this task) the `cache_dir` its identity marker lives under.
    //! `unmount()` runs the umount escalation chain (`umount`, then `umount
    //! -f`, then `diskutil unmount force`) and, only once that succeeds,
    //! aborts the server task — unmounting the OS side while the server can
    //! still answer is safer than aborting first and leaving the kernel's
    //! NFS client stuck talking to nothing while it tries to actually tear
    //! the mount down. `Drop` performs the same best-effort sequence,
    //! logging rather than panicking — the `server_task: Option<...>` field
    //! doubles as its own "already cleaned up" sentinel: `unmount()`
    //! `.take()`s it out only AFTER a successful OS-level unmount, so `Drop`
    //! naturally no-ops on the happy path and only ever retries cleanup when
    //! something was left unfinished.
    //!
    //! [`cleanup_stale_mount`] is the D5 crash-recovery path: this
    //! in-process server cannot outlive the process that spawned it, so ANY
    //! mountpoint the OS still lists as an NFS mount sourced from one of
    //! our sockets or `127.0.0.1` is EITHER left over from an earlier, uncleanly-
    //! terminated run of this app, OR (this task's fix) a currently-alive
    //! sibling instance's legitimate mount — see the module doc's
    //! "Two-instance false positive" section and [`is_our_nfs_mount`] for
    //! how the two are told apart. Detection never probes the mountpoint
    //! itself (no `read_dir`/`statfs`, which would risk hanging on exactly
    //! the dead mount it's trying to diagnose) — only `/sbin/mount`'s own
    //! listing and, for the liveness check, a bare connect to the socket or
    //! the port (never to the mountpoint).

    use std::ffi::{OsStr, OsString};
    use std::net::TcpStream;
    use std::os::unix::net::UnixStream;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::Arc;
    use std::time::Duration;

    use anyhow::{bail, Context, Result};

    use super::{
        blocking_bounded, is_pid_alive, read_mount_marker, remove_mount_marker, resolve_mountpoint_for_comparison,
        run_ok, run_ok_bounded, write_mount_marker, DETECT_BUDGET, MOUNT_BUDGET, UMOUNT_STEP_BUDGET,
    };
    use crate::deleted_open::DeletedOpenFiles;
    use crate::nfs::{start_server, start_server_on_socket, NfsServer, VfsNfs};
    use crate::vfs::Vfs;

    /// How long an unmount may spend deleting, on the server, the files that
    /// were deleted while open.
    const LEFTOVERS_BUDGET: Duration = Duration::from_secs(5);

    /// How often, and how far apart, an unmount refused as busy is retried
    /// before it is forced: an app closing its files, or Spotlight and
    /// Finder looking at one, take a moment.
    const BUSY_RETRIES: u32 = 3;
    const BUSY_PAUSE: Duration = Duration::from_millis(500);

    /// mount_nfs option string, minus the transport and its
    /// `port=`/`mountport=` pair, filled in per mount (see [`Address`]). Verified live on this
    /// machine (macOS 26 / Darwin 25.6.0) against `mount_nfs`'s BSD/Apple
    /// implementation:
    ///   - `vers=3` is REQUIRED — omitting it let the client negotiate a
    ///     higher version the in-process server (NFSv3-only) can't speak,
    ///     which failed the mount outright. The upstream `nfs3_server`
    ///     README shows the same flag for its own macOS quick-start
    ///     example.
    ///   - `soft` (+ `retrans`/`timeo`) is required for the crash-recovery
    ///     test: without it, an RPC against a mount whose server has died
    ///     blocks forever instead of returning ETIMEDOUT. `timeo` is in
    ///     DECISECONDS per `mount_nfs(8)` — `timeo=30` is 3 real seconds per
    ///     timeout, and a soft mount fails an RPC at its third timeout
    ///     (`retrans=2`): after 9s (3+3+3, when other replies keep resetting
    ///     the mount's backoff) to 19s (3+6+10, an idle mount) — the worst
    ///     hang an app sees on a dead server. A READ slower than that is
    ///     answered `NFS3ERR_JUKEBOX` and resent by the client (see
    ///     `nfs::READ_JUKEBOX_AFTER`). `hard` was the alternative, rejected
    ///     because a dead server would then hang every app touching the
    ///     mount until `deadtimeout`, and because `deadtimeout` also counts
    ///     a merely slow RPC as "unresponsive" and would zombie a live mount.
    ///   - `dumbtimer`: without it `timeo` only applies to the rarer RPCs;
    ///     GETATTR/LOOKUP/READ/WRITE time out after an RTO learned from past
    ///     replies (`kext/nfs_socket.c`, `NFS_RTO`), floored at 62.5ms. On a
    ///     loopback mount every warm reply takes a millisecond, so the learned
    ///     RTO collapses and a LOOKUP waiting on a slow directory listing
    ///     failed with ETIMEDOUT after 0.7-1.8s on CI (see
    ///     `measure_soft_timeout_budget_for_held_rpcs` in
    ///     `tests/mounted_macos.rs`). `mount_nfs(8)`: "the dumbtimer option
    ///     should be specified when using [timeo] to manually tune the
    ///     timeout interval".
    ///   - `mutejukebox`: the client otherwise reports a mount that keeps
    ///     answering JUKEBOX as unresponsive (the "server connections
    ///     interrupted" dialog) — here JUKEBOX is normal operation.
    ///   - `locallocks`: this server implements no NLM (network lock
    ///     manager); without a lock option, mount_nfs's own lock-daemon
    ///     handshake stalls the mount. `locallocks` (not `nolocks`) keeps
    ///     flock/fcntl working by taking every lock in the client's VFS
    ///     layer: `nolocks` made them fail with ENOTSUP, which breaks
    ///     SQLite, Office and Python's `filelock`. Client-local locks are
    ///     exactly right here — this kernel is the export's only client.
    ///   - `rsize=1048576,wsize=1048576`: one READ per 1 MiB block of the
    ///     vfs cache instead of 32 KiB RPCs (the TCP default), equal as
    ///     `mount_nfs(8)` asks ("wsize/rsize ratio is high" warning). 1 MiB
    ///     is the kext's ceiling and what `VfsNfs::fsinfo` advertises; the
    ///     client takes the smaller of the two. Same as hf-mount.
    ///   - `readahead=4`: the client reads ahead this many RPCs past a
    ///     sequential read — and a first read at offset 0 counts as
    ///     sequential (`nfs_bio.c`, `nfs_bioread`). The default of 16, at
    ///     1 MiB per RPC, would download 16 MiB for every file Quick Look or
    ///     Finder merely peeks at; 4 matches the facade's own
    ///     `READAHEAD_BLOCKS`.
    ///   - `nobrowse` (`mount(8)`: "should not be visible via the GUI (i.e.,
    ///     appear on the Desktop as a separate volume)"): the mount sits on
    ///     the user's own sync folder, which Finder shows wherever it lives;
    ///     without it macOS also lists a second, duplicate volume on the
    ///     Desktop and sidebar. Belt and braces for Spotlight too, with the
    ///     root's `.metadata_never_index` (see `nfs::NEVER_INDEX_NAME`).
    ///   - `actimeo=1`: the client trusts cached attributes for 1 s instead
    ///     of the 5-60 s default (`acregmin..acdirmax`; the timeout grows
    ///     with the file's age, `nfs_attrcachetimeout`, so an old file sat
    ///     at 60 s). Remote changes reach the kernel only through GETATTR:
    ///     a file's new size, and a folder's moved mtime (`tree.rs`,
    ///     `bump_dir_mtime`) — the cue that makes it purge that folder's
    ///     cached names and READDIR buffers. With rdirplus, a READDIR more
    ///     than `timeout - 1` s after the last one also refetches the
    ///     listing (`nfs_vnop_readdir`, `n_rdirplusstamp_sof`). Not `noac`/
    ///     `actimeo=0`: a zero timeout disables that rdirplus refetch.
    ///     The GETATTRs are answered from memory; HTTP stays bounded by
    ///     `tree::LISTING_TTL`. Same knob as hf-mount (`actimeo={ttl}`).
    ///   - `nonegnamecache`: a lookup that failed is not cached, so a name
    ///     created remotely after an app looked for it resolves at once.
    ///     A miss costs one LOOKUP served from the tree's listing.
    ///
    /// Measured on the macos-latest CI runner, two runs each, interleaved
    /// (`measure_rpc_and_http_cost_of_mount_options`; RPCs counted at the
    /// adapter, HTTP = listing requests to the Cloudreve server):
    ///
    /// | workload                    | before                       | with `actimeo=1,nonegnamecache`       |
    /// |-----------------------------|------------------------------|---------------------------------------|
    /// | `ls -lR`, 2,000 files, cold | 197-287 ms, 21 READDIRPLUS, 21 HTTP | 180-198 ms, 21 READDIRPLUS, 21 HTTP |
    /// | same, 2 s later             | 0 RPC, 0 HTTP (cache trusted) | 22 GETATTR + 21 READDIRPLUS, 0 HTTP  |
    /// | same, 7 s later             | 0 RPC, 0 HTTP (cache trusted) | 22 GETATTR + 21 READDIRPLUS, 21 HTTP |
    /// | 200 MB sequential read      | 204-294 MB/s, ~270 GETATTR   | 283-305 MB/s, ~277 GETATTR            |
    /// | 50 MB write                 | 132-244 MB/s, 56 GETATTR     | 200-220 MB/s, 56 GETATTR              |
    ///
    /// The "0 RPC" rows are the staleness this fixes: the kernel answered
    /// from a cache it would have trusted for up to 60 s. HTTP stays one
    /// listing per folder per `LISTING_TTL`, however often the kernel asks.
    const MOUNT_OPTS: &str = "locallocks,mutejukebox,vers=3,soft,dumbtimer,timeo=30,retrans=2,\
                              nobrowse,rsize=1048576,wsize=1048576,readahead=4,actimeo=1,nonegnamecache";

    /// Mounts `vfs` as a real NFS drive at `mountpoint` (D1). `mountpoint`
    /// must already exist as an empty directory. `volume_name` is advisory
    /// ONLY on macOS: plain `mount_nfs` has no volname option, so Finder
    /// shows the mountpoint's own directory NAME instead — callers that
    /// want a specific drive name in Finder should name the mountpoint
    /// directory itself, not rely on this argument (it is still accepted
    /// and stored, matching the public surface the Linux branch needs —
    /// `fuser`'s `fsname`/`subtype` options DO use it there). `cache_dir`
    /// (this task) is where the mount's identity marker is written on
    /// success and where a future call's pre-clean step looks for one —
    /// callers should pass the SAME `cache_dir` they gave `Vfs::new` for
    /// this drive.
    ///
    /// Pre-cleans (this task, D5's original intent): calls
    /// [`cleanup_stale_mount`] on `mountpoint`/`cache_dir` FIRST,
    /// best-effort — a pre-clean failure is logged, never returned, so it
    /// can never mask the real mount attempt's own, more specific error.
    ///
    /// Async — not a bookkeeping choice but a genuine requirement:
    /// `nfs3_server` only exposes an async bind (`NFSTcpListener::bind`,
    /// which itself awaits `tokio::net::TcpListener::bind`), so there is no
    /// way to obtain the server's ephemeral port synchronously. Every
    /// caller in this codebase (Tauri commands, tests) already runs inside
    /// a tokio runtime.
    pub async fn mount(
        vfs: Arc<Vfs>,
        mountpoint: &Path,
        volume_name: &str,
        cache_dir: &Path,
    ) -> Result<MountedVfs> {
        // `volume_name` is genuinely unused on macOS (see the fn doc) — held
        // here only so the parameter's purpose is documented at the call
        // site rather than silently swallowed.
        let _ = volume_name;
        mount_with(VfsNfs::new(vfs), mountpoint, cache_dir, MOUNT_OPTS).await
    }

    /// Test-only: [`mount`] with the READ JUKEBOX threshold and the
    /// `mount_nfs` option string (minus `port=`/`mountport=`) replaced —
    /// how `tests/mounted_macos.rs` measures the client's soft-timeout
    /// budget for a held READ under different option sets.
    #[doc(hidden)]
    pub async fn mount_with_nfs_tuning_for_tests(
        vfs: Arc<Vfs>,
        mountpoint: &Path,
        cache_dir: &Path,
        read_jukebox_after: Duration,
        mount_opts: &str,
    ) -> Result<MountedVfs> {
        mount_with(VfsNfs::with_read_jukebox_after(vfs, read_jukebox_after), mountpoint, cache_dir, mount_opts)
            .await
    }

    /// Test-only: [`mount`] exactly as production does it, plus a log of
    /// every READ's `count` (see [`VfsNfs::with_read_log`]) — how
    /// `tests/mounted_macos.rs` checks the read size the client negotiated.
    #[doc(hidden)]
    pub async fn mount_with_read_log_for_tests(
        vfs: Arc<Vfs>,
        mountpoint: &Path,
        cache_dir: &Path,
        read_log: Arc<std::sync::Mutex<Vec<u32>>>,
    ) -> Result<MountedVfs> {
        mount_with(VfsNfs::new(vfs).with_read_log(read_log), mountpoint, cache_dir, MOUNT_OPTS).await
    }

    /// Test-only: [`mount`] with the `mount_nfs` option string replaced
    /// and every RPC tallied into `counts` (see [`VfsNfs::with_rpc_counts`])
    /// — how `tests/mounted_macos.rs` measures what an option set costs.
    #[doc(hidden)]
    pub async fn mount_with_rpc_counts_for_tests(
        vfs: Arc<Vfs>,
        mountpoint: &Path,
        cache_dir: &Path,
        mount_opts: &str,
        counts: Arc<crate::nfs::RpcCounts>,
    ) -> Result<MountedVfs> {
        mount_with(VfsNfs::new(vfs).with_rpc_counts(counts), mountpoint, cache_dir, mount_opts).await
    }

    /// Test-only: [`mount`] on a loopback port, as versions before the Unix
    /// socket did (and as the fallback still does).
    #[doc(hidden)]
    pub async fn mount_over_loopback_for_tests(
        vfs: Arc<Vfs>,
        mountpoint: &Path,
        cache_dir: &Path,
    ) -> Result<MountedVfs> {
        mount_on(VfsNfs::new(vfs), mountpoint, cache_dir, MOUNT_OPTS, None).await
    }

    /// Test-only: the option string [`mount`] passes to `mount_nfs`.
    #[doc(hidden)]
    pub fn production_mount_opts_for_tests() -> &'static str {
        MOUNT_OPTS
    }

    async fn mount_with(fs: VfsNfs, mountpoint: &Path, cache_dir: &Path, mount_opts: &str) -> Result<MountedVfs> {
        mount_on(fs, mountpoint, cache_dir, mount_opts, socket_path(cache_dir)).await
    }

    /// Mounts through `socket`, or through a loopback port when there is
    /// none or this macOS refuses it.
    async fn mount_on(
        fs: VfsNfs,
        mountpoint: &Path,
        cache_dir: &Path,
        mount_opts: &str,
        socket: Option<PathBuf>,
    ) -> Result<MountedVfs> {
        let fs = fs.with_deleted_open_journal(cache_dir.join("deleted-open.json"));
        let deleted_open = fs.deleted_open();
        let vfs = fs.vfs();
        let mountpoint = &resolve_mountpoint_for_comparison(mountpoint);
        if let Err(err) = cleanup_stale_mount(mountpoint, cache_dir).await {
            tracing::warn!(
                mountpoint = %mountpoint.display(),
                ?err,
                "vfs mount: pre-clean failed, attempting to mount anyway"
            );
        }

        // A GUI app starts with a soft limit of 256 descriptors; the
        // server's accept loop must not be the first thing to run out.
        raise_open_file_limit();

        let drive = vfs.drive_label();
        let attached = match socket {
            Some(socket) => attach_on_socket(fs.fresh(), &drive, socket, mountpoint, mount_opts).await,
            None => Err(anyhow::anyhow!("no short enough private path for a unix socket")),
        };
        let (server, address) = match attached {
            Ok(attached) => attached,
            Err(err) => {
                tracing::warn!(
                    %drive,
                    err = %format!("{err:#}"),
                    "vfs mount: mounting over a unix socket failed, falling back to a loopback port"
                );
                let server = start_server(fs, drive.clone()).await?;
                let address = Address::Loopback(server.port);
                attach(server, address, mountpoint, mount_opts).await?
            }
        };
        tracing::info!(%drive, mountpoint = %mountpoint.display(), %address, "vfs: mounted");

        if let Err(err) = write_mount_marker(cache_dir, &address.marker()) {
            tracing::warn!(
                ?err,
                "vfs mount: failed to persist the mount.port marker — a future crash at this \
                 mountpoint may not self-heal via pre-clean"
            );
        }

        // Attached: from now on a remote change can refresh the folders a
        // Finder window shows (`crate::nudge`).
        vfs.start_nudging(crate::nudge::touch_through(mountpoint.to_path_buf()));

        let leftovers = deleted_open.clone();
        tokio::spawn(async move { leftovers.remove_leftovers().await });

        Ok(MountedVfs {
            mountpoint: mountpoint.to_path_buf(),
            cache_dir: cache_dir.to_path_buf(),
            stopped: server.stopped(),
            server_task: Some(server),
            deleted_open,
            vfs,
        })
    }

    /// Raises this process's soft `RLIMIT_NOFILE` to its hard limit,
    /// capped at `OPEN_MAX` (10240 — macOS refuses anything higher, even
    /// under an unlimited hard limit). Best-effort and idempotent: a
    /// failure only leaves the old limit in place.
    /// Test-only: [`raise_open_file_limit`], which `mount` runs first.
    #[doc(hidden)]
    pub fn raise_open_file_limit_for_tests() {
        raise_open_file_limit();
    }

    pub(crate) fn raise_open_file_limit() {
        const OPEN_MAX: libc::rlim_t = 10240;
        // SAFETY: plain syscalls on a stack struct we own.
        unsafe {
            let mut lim: libc::rlimit = std::mem::zeroed();
            if libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) != 0 {
                return;
            }
            let target = lim.rlim_max.min(OPEN_MAX);
            if lim.rlim_cur >= target {
                return;
            }
            lim.rlim_cur = target;
            if libc::setrlimit(libc::RLIMIT_NOFILE, &lim) != 0 {
                tracing::warn!(err = %std::io::Error::last_os_error(), "vfs: could not raise the open file limit");
            }
        }
    }

    /// Where the in-process server listens: what `mount_nfs` is pointed at,
    /// and what `/sbin/mount` shows as the source.
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Address {
        Loopback(u16),
        Socket(PathBuf),
    }

    impl Address {
        /// What the `mount.port` marker holds: a bare port number, like every
        /// version before the socket wrote (and still reads), or the socket's
        /// absolute path, then this process's pid on a line of its own.
        fn marker(&self) -> String {
            match self {
                Address::Loopback(port) => port.to_string(),
                Address::Socket(path) => format!("{}\n{}", path.display(), std::process::id()),
            }
        }
    }

    impl std::fmt::Display for Address {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Address::Loopback(port) => write!(f, "{port}"),
                Address::Socket(path) => write!(f, "{}", path.display()),
            }
        }
    }

    /// Longest path `sockaddr_un` holds on macOS (`sun_path[104]`, NUL
    /// included).
    const SOCKET_PATH_MAX: usize = 103;

    /// Our sockets' names, `cloudreve-<random>.sock`: recognizes a mount as
    /// one of ours from the mount table alone (see [`mount_owner_alive`]).
    fn is_our_socket(path: &Path) -> bool {
        path.file_name()
            .and_then(OsStr::to_str)
            .is_some_and(|name| name.starts_with("cloudreve-") && name.ends_with(".sock"))
    }

    /// Where the app keeps its sockets, all drives together: `nfs` in its data
    /// root, `cache_dir` being `<data root>/vfs-cache/<drive id>` — short, so
    /// that it fits `SOCKET_PATH_MAX` under any reasonable home folder. A
    /// `cache_dir` elsewhere (tests) holds its own.
    fn socket_dir(cache_dir: &Path) -> PathBuf {
        let data_root = cache_dir
            .parent()
            .filter(|caches| caches.file_name() == Some(OsStr::new("vfs-cache")))
            .and_then(Path::parent);
        data_root.unwrap_or(cache_dir).join("nfs")
    }

    /// A free path for this mount's socket, in a directory only this user can
    /// enter: [`socket_dir`], or a folder of the per-user temp directory when
    /// that is too long or holds a character `mount_nfs` would read as syntax
    /// (second best: macOS deletes files left there for days, see
    /// [`mount_owner_alive`]). `None` when neither works. A new name per mount,
    /// so a running instance's socket is never replaced; dead ones are removed.
    fn socket_path(cache_dir: &Path) -> Option<PathBuf> {
        [socket_dir(cache_dir), std::env::temp_dir().join("cloudreve-nfs")].into_iter().find_map(|dir| {
            let mut random = [0u8; 6];
            std::io::Read::read_exact(&mut std::fs::File::open("/dev/urandom").ok()?, &mut random).ok()?;
            let id: String = random.iter().map(|b| format!("{b:02x}")).collect();
            let path = dir.join(format!("cloudreve-{id}.sock"));
            let text = path.to_str()?;
            if text.len() > SOCKET_PATH_MAX || text.contains([',', ':', '<', '>']) {
                return None;
            }
            if let Err(err) = prepare_socket_dir(&dir) {
                tracing::warn!(dir = %dir.display(), %err, "vfs mount: cannot use this directory for the nfs socket");
                return None;
            }
            Some(path)
        })
    }

    /// How old a socket nobody answers on must be to be removed: another drive,
    /// or another instance, may be about to listen on the one it just made.
    const DEAD_SOCKET_AGE: Duration = Duration::from_secs(60);

    /// Makes `dir` a real directory of this user's with mode 0700, and drops
    /// the sockets of crashed runs from it.
    fn prepare_socket_dir(dir: &Path) -> std::io::Result<()> {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};

        std::fs::DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
        let meta = std::fs::symlink_metadata(dir)?;
        if !meta.is_dir() || meta.uid() != crate::frontend_util::process_uid() {
            return Err(std::io::Error::other("not a directory owned by this user"));
        }
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
        for entry in std::fs::read_dir(dir)?.flatten() {
            let is_old = || {
                let made = entry.metadata().and_then(|meta| meta.modified()).ok();
                made.and_then(|made| made.elapsed().ok()).is_some_and(|age| age >= DEAD_SOCKET_AGE)
            };
            if is_our_socket(&entry.path()) && is_old() && !still_served(connect(&entry.path())) {
                let _ = std::fs::remove_file(entry.path());
            }
        }
        Ok(())
    }

    async fn attach_on_socket(
        fs: VfsNfs,
        drive: &str,
        socket: PathBuf,
        mountpoint: &Path,
        mount_opts: &str,
    ) -> Result<(NfsServer, Address)> {
        let server = start_server_on_socket(fs, drive.to_string(), &socket).await?;
        attach(server, Address::Socket(socket), mountpoint, mount_opts).await
    }

    /// Mounts `server` at `mountpoint`, or stops it: the OS never attached,
    /// so there is nothing else to clean up.
    async fn attach(
        server: NfsServer,
        address: Address,
        mountpoint: &Path,
        mount_opts: &str,
    ) -> Result<(NfsServer, Address)> {
        let (mountpoint, opts, target) = (mountpoint.to_path_buf(), mount_opts.to_string(), address.clone());
        let mounted = blocking_bounded(MOUNT_BUDGET, move || run_mount_nfs(&mountpoint, &opts, &target))
            .await
            .and_then(std::convert::identity);
        match mounted {
            Ok(()) => Ok((server, address)),
            Err(err) => {
                server.abort();
                Err(err)
            }
        }
    }

    /// Runs `/sbin/mount_nfs` against the in-process server listening on
    /// `address`, attaching it at `mountpoint`. A Unix socket is written
    /// `<path>` as the host, over the `ticotsord` transport (Apple's name for
    /// a local stream socket), its path standing in for both ports. See [`MOUNT_OPTS`]'s
    /// doc for why each flag is there. Synchronous: always reached through
    /// [`blocking_bounded`] (see `mount`'s body), never called directly.
    fn run_mount_nfs(mountpoint: &Path, mount_opts: &str, address: &Address) -> Result<()> {
        let mp = mountpoint.to_str().context("mountpoint path must be valid utf-8")?;
        let (transport, source) = match address {
            Address::Loopback(_) => ("tcp", "127.0.0.1:/".to_string()),
            Address::Socket(path) => ("proto=ticotsord", format!("<{}>:/", path.display())),
        };
        let opts = format!("{mount_opts},{transport},port={address},mountport={address}");
        let output = Command::new("/sbin/mount_nfs")
            .args(["-o", &opts, &source, mp])
            .output()
            .context("spawning /sbin/mount_nfs")?;
        if !output.status.success() {
            bail!(
                "mount_nfs failed (status {:?}): {}",
                output.status.code(),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        Ok(())
    }

    /// An active mount produced by [`mount`]. Dropping it performs a
    /// best-effort unmount (logged, never panics) — see the module doc for
    /// the exact ordering and the `server_task: Option` "already cleaned
    /// up" sentinel.
    pub struct MountedVfs {
        mountpoint: PathBuf,
        cache_dir: PathBuf,
        server_task: Option<NfsServer>,
        stopped: tokio::sync::watch::Receiver<Option<String>>,
        /// Files deleted while open, to remove once unmounted.
        deleted_open: Arc<DeletedOpenFiles>,
        /// Held to stop its folder refreshes (`crate::nudge`) before the
        /// mount goes away.
        vfs: Arc<Vfs>,
    }

    impl MountedVfs {
        /// Learn that the server behind this mount died on its own: the
        /// value turns `Some(reason)` (an ERROR is logged too), and the
        /// mount answers every app with errors until it is unmounted and
        /// mounted again. `changed()` returning `Err` instead means the
        /// mount was torn down on purpose (`unmount`, drop) — nothing to
        /// report. Subscribe right after `mount` returns.
        pub fn server_stopped(&self) -> tokio::sync::watch::Receiver<Option<String>> {
            self.stopped.clone()
        }

        /// Unmounts cleanly: OS-level umount escalation chain first (each
        /// rung bounded — see [`UMOUNT_STEP_BUDGET`]), then this mount's
        /// identity marker is removed (best-effort — see
        /// `remove_mount_marker`'s doc), then the in-process server task is
        /// aborted. Order matters — see the module doc.
        pub async fn unmount(mut self) -> Result<()> {
            // No folder refresh may still be touching the mountpoint (an
            // open fd there would make the unmount busy).
            self.vfs.stop_nudging().await;
            escalate_unmount(&self.mountpoint).await?;
            remove_mount_marker(&self.cache_dir);
            if let Some(task) = self.server_task.take() {
                task.abort();
            }
            if tokio::time::timeout(LEFTOVERS_BUDGET, self.deleted_open.remove_all()).await.is_err() {
                tracing::warn!(drive = %self.vfs.drive_label(), "vfs: deleted files are still on the server, the next mount removes them");
            }
            tracing::info!(drive = %self.vfs.drive_label(), mountpoint = %self.mountpoint.display(), "vfs: unmounted");
            Ok(())
        }

        /// Test-only: aborts the in-process nfs3 server's ACCEPT-LOOP task
        /// WITHOUT performing any OS-level unmount, and flips `MountedVfs`'s
        /// internal sentinel so `Drop` no-ops afterward (see the module
        /// doc). Aborting this one `JoinHandle` does NOT by itself make the
        /// server dead — `nfs3_server` spawns each accepted connection's RPC
        /// loop as its own DETACHED task (see `tcp.rs`), which keeps
        /// answering the kernel's already-established TCP connection after
        /// this call returns. A test that needs a GENUINELY dead server (to
        /// exercise [`cleanup_stale_mount`] realistically) must kill the
        /// whole runtime the server ran on instead — see
        /// `tests/mounted_macos.rs`'s crash-recovery test, which runs
        /// `mount()` on its own dedicated `tokio::runtime::Runtime` and
        /// `shutdown_background()`s it (dropping every task on it, accept
        /// loop and detached connection handlers alike) before calling this
        /// method purely to suppress `Drop`'s now-redundant OS-unmount
        /// attempt on a mount the test still needs intact.
        #[doc(hidden)]
        pub fn abort_server_for_tests(mut self) {
            self.vfs.stop_nudging_now();
            if let Some(mut task) = self.server_task.take() {
                task.leave_socket_file();
                task.abort();
            }
        }
    }

    impl Drop for MountedVfs {
        fn drop(&mut self) {
            // `server_task` is `None` only once `unmount()` (or
            // `abort_server_for_tests`) already handled cleanup — see the
            // module doc's sentinel note.
            if let Some(task) = self.server_task.take() {
                self.vfs.stop_nudging_now();
                // On a thread of its own, waited for at most a bounded
                // time: a wedged `umount` used to block whatever (tokio
                // worker) thread dropped this, forever.
                let mountpoint = self.mountpoint.clone();
                let (tx, rx) = std::sync::mpsc::channel();
                std::thread::spawn(move || {
                    let _ = tx.send(escalate_unmount_sync(&mountpoint));
                });
                let outcome = rx.recv_timeout(UMOUNT_STEP_BUDGET * 3);
                if !matches!(outcome, Ok(Ok(()))) {
                    tracing::warn!(
                        mountpoint = %self.mountpoint.display(),
                        ?outcome,
                        "best-effort unmount on drop failed or is still running"
                    );
                }
                task.abort();
            }
        }
    }

    /// D5: crash recovery (phase 4 this task: now also the two-instance
    /// fix). This in-process server cannot outlive the process that
    /// spawned it, so any mountpoint the OS still lists as an NFS mount
    /// sourced from `127.0.0.1` is either a genuine leftover from an
    /// earlier, uncleanly-terminated run of THIS app, or a currently-alive
    /// sibling's legitimate mount — [`is_our_nfs_mount`] tells the two
    /// apart via the `cache_dir`-scoped port marker before this
    /// force-unmounts anything. Returns whether anything was cleaned.
    pub async fn cleanup_stale_mount(mountpoint: &Path, cache_dir: &Path) -> Result<bool> {
        let mountpoint = &resolve_mountpoint_for_comparison(mountpoint);
        if !is_our_nfs_mount(mountpoint, cache_dir).await? {
            return Ok(false);
        }
        escalate_unmount_stale(mountpoint).await?;
        remove_mount_marker(cache_dir);
        Ok(true)
    }

    /// Looks `mountpoint` up in the mount table and decides, from the
    /// server's address found there, whether the mount is one of ours whose
    /// server is gone. `mountpoint` is resolved through its symlinks first
    /// (see [`resolve_mountpoint_for_comparison`]) and never touched. The
    /// stale/not-stale decision itself is [`super::is_stale`].
    async fn is_our_nfs_mount(mountpoint: &Path, cache_dir: &Path) -> Result<bool> {
        let canonical = resolve_mountpoint_for_comparison(mountpoint).to_string_lossy().into_owned();

        let marker = read_mount_marker(cache_dir);
        blocking_bounded(DETECT_BUDGET, move || -> Result<bool> {
            let output = Command::new("/sbin/mount").output().context("running /sbin/mount")?;
            let listing = String::from_utf8_lossy(&output.stdout);
            let Some(source) = nfs_source_of(&listing, &canonical) else { return Ok(false) };
            Ok(super::is_stale(true, mount_owner_alive(&source, &canonical, marker.as_deref())))
        })
        .await
        .and_then(std::convert::identity)
    }

    /// The source of the NFS mount at `mountpoint` in `/sbin/mount`'s
    /// output, one "<source> on <path> (<options>)" per line. The last match
    /// wins: of stacked mounts, the top one.
    fn nfs_source_of(listing: &str, mountpoint: &str) -> Option<String> {
        let on = format!(" on {mountpoint}");
        listing
            .lines()
            .filter_map(|line| {
                let (rest, opts) = line.rsplit_once(" (")?;
                let source = rest.strip_suffix(&on)?;
                opts.starts_with("nfs").then(|| source.to_string())
            })
            .last()
    }

    /// Whether the server behind an NFS mount found at our mountpoint still
    /// runs; `None` when the mount cannot be shown to be ours.
    ///
    /// - A Unix socket: ours by its name (see [`is_our_socket`]), marker or
    ///   not, dead once connections to it are refused. No file there proves
    ///   nothing: something may have deleted it under a running server, whose
    ///   kernel client keeps its connection. The pid in the marker decides, and
    ///   without one the mount is left alone.
    /// - `127.0.0.1` (older versions, and the fallback): the port is in the
    ///   marker, or else asked from `nfsstat`. Nothing listening on it means
    ///   nobody can serve this mount any more.
    fn mount_owner_alive(source: &str, mountpoint: &str, marker: Option<&str>) -> Option<bool> {
        if let Some(socket) = source.strip_prefix('<').and_then(|s| s.strip_suffix(">:/")) {
            let socket = Path::new(socket);
            if !is_our_socket(socket) {
                return None;
            }
            return match connect(socket) {
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    marked_pid(marker?, socket).map(is_pid_alive)
                }
                connected => Some(still_served(connected)),
            };
        }
        if !source.starts_with("127.0.0.1:") {
            return None;
        }
        let port = marker.and_then(|m| m.parse::<u16>().ok()).or_else(|| mounted_port(mountpoint))?;
        Some(is_port_alive(port))
    }

    /// The pid a marker gives for the server on `socket` (see
    /// [`Address::marker`]).
    fn marked_pid(marker: &str, socket: &Path) -> Option<i32> {
        let (path, pid) = marker.split_once('\n')?;
        (Path::new(path) == socket).then(|| pid.trim().parse().ok()).flatten()
    }

    /// The port of the NFS mount at `mountpoint`, from the kernel's own
    /// parameters for it (`nfsstat -m -v`, no RPC). Every mount is listed
    /// rather than this one asked for: given a path, nfsstat resolves it
    /// first, which waits on the dead server.
    fn mounted_port(mountpoint: &str) -> Option<u16> {
        let output = Command::new("/usr/bin/nfsstat").args(["-m", "-v"]).output().ok()?;
        port_in_nfsstat(&String::from_utf8_lossy(&output.stdout), mountpoint)
    }

    /// Each mount is a "<path> from <source>" line, then its parameters,
    /// indented. The last match wins: of stacked mounts, the top one.
    fn port_in_nfsstat(text: &str, mountpoint: &str) -> Option<u16> {
        let header = format!("{mountpoint} from ");
        let mut ours = false;
        let mut port = None;
        for line in text.lines() {
            if !line.starts_with(' ') && !line.is_empty() {
                ours = line.starts_with(&header);
                if ours {
                    port = None;
                }
            } else if ours && port.is_none() {
                port = line.split([',', ' ']).find_map(|option| option.strip_prefix("port=")?.parse().ok());
            }
        }
        port
    }

    /// Whether something accepts connections there. Deliberately just a bare
    /// connect, no NFS-level RPC: it already answers "is the process that
    /// bound this still alive", and nothing more here means nothing more
    /// that can hang. Only a refusal (or no socket file at all) proves a
    /// server dead; any other error leaves the mount alone.
    fn is_port_alive(port: u16) -> bool {
        still_served(TcpStream::connect(("127.0.0.1", port)).map(drop))
    }

    fn connect(socket: &Path) -> std::io::Result<()> {
        UnixStream::connect(socket).map(drop)
    }

    fn still_served(connected: std::io::Result<()>) -> bool {
        use std::io::ErrorKind::{ConnectionRefused, NotFound};
        !matches!(connected, Err(err) if matches!(err.kind(), ConnectionRefused | NotFound))
    }

    /// Writes back to the server what the kernel still holds for the volume
    /// at `mountpoint`: `umount -f` throws that away, and an app that has a
    /// file open may not have flushed it yet. Returns whether it worked.
    fn flush_volume(mountpoint: &Path) -> bool {
        use std::os::unix::ffi::OsStrExt;

        // <unistd.h>; not in the `libc` crate.
        extern "C" {
            fn sync_volume_np(path: *const libc::c_char, flags: libc::c_int) -> libc::c_int;
        }
        const SYNC_VOLUME_WAIT: libc::c_int = 0x02;
        let Ok(path) = std::ffi::CString::new(mountpoint.as_os_str().as_bytes()) else { return false };
        // SAFETY: `path` is a NUL-terminated string that outlives the call.
        unsafe { sync_volume_np(path.as_ptr(), SYNC_VOLUME_WAIT) == 0 }
    }

    /// Escalating unmount for an explicit, live `unmount()` call: plain
    /// `umount` (again a few times while it is busy, flushing the volume in
    /// between), then `umount -f`, then `diskutil unmount force` — the
    /// sequence D4 specifies. A healthy, currently-served mount is expected
    /// to yield to the very first, gentlest rung, so this always starts
    /// there — see [`escalate_unmount_stale`] for the pre-diagnosed-dead
    /// path, which skips it.
    async fn escalate_unmount(mountpoint: &Path) -> Result<()> {
        escalate_unmount_from(mountpoint, false).await
    }

    /// Escalating unmount for [`cleanup_stale_mount`]'s path: the mount was
    /// already independently diagnosed dead (`is_our_nfs_mount` already
    /// confirmed its recorded port is unreachable) before this is ever
    /// called, so the plain `umount` rung would only wait out its own
    /// failure against a server that's already known to be gone — this
    /// starts directly at `umount -f`, halving the ~10s dead-mount latency
    /// `MOUNT_OPTS`'s `timeo=30,retrans=2` soft-timeout budget would
    /// otherwise cost the FIRST rung for nothing.
    async fn escalate_unmount_stale(mountpoint: &Path) -> Result<()> {
        escalate_unmount_from(mountpoint, true).await
    }

    async fn escalate_unmount_from(mountpoint: &Path, skip_plain_umount: bool) -> Result<()> {
        let path = mountpoint.as_os_str().to_os_string();
        if !skip_plain_umount {
            if run_ok_bounded("/sbin/umount", vec![path.clone()], UMOUNT_STEP_BUDGET).await {
                return Ok(());
            }
            for _ in 0..BUSY_RETRIES {
                let volume = mountpoint.to_path_buf();
                let flushed = blocking_bounded(UMOUNT_STEP_BUDGET, move || flush_volume(&volume)).await;
                if !matches!(flushed, Ok(true)) {
                    break; // nobody answers behind this mount any more
                }
                tokio::time::sleep(BUSY_PAUSE).await;
                if run_ok_bounded("/sbin/umount", vec![path.clone()], UMOUNT_STEP_BUDGET).await {
                    return Ok(());
                }
            }
            tracing::warn!(mountpoint = %mountpoint.display(), "vfs: the drive is still in use, forcing the unmount");
            let volume = mountpoint.to_path_buf();
            let _ = blocking_bounded(UMOUNT_STEP_BUDGET, move || flush_volume(&volume)).await;
        }
        if run_ok_bounded(
            "/sbin/umount",
            vec![OsString::from("-f"), path.clone()],
            UMOUNT_STEP_BUDGET,
        )
        .await
        {
            return Ok(());
        }
        if run_ok_bounded(
            "/usr/sbin/diskutil",
            vec![OsString::from("unmount"), OsString::from("force"), path],
            UMOUNT_STEP_BUDGET,
        )
        .await
        {
            return Ok(());
        }
        bail!("failed to unmount {} after exhausting the escalation chain", mountpoint.display());
    }

    /// (Now run on a thread of its own by `Drop`, which waits for it a
    /// bounded time — see there.)
    ///
    /// Synchronous counterpart of [`escalate_unmount`], used ONLY by `Drop`
    /// (which cannot `.await` — there is no async destructor in Rust). Kept
    /// unbounded,
    /// best-effort, logged rather than propagated. Deliberately NOT
    /// upgraded to reach for `tokio::task::block_in_place` +
    /// `Handle::current().block_on(..)` to get the same bounded behavior
    /// the async paths now have — that combination panics outside a
    /// multi-thread runtime, and worse, can panic against a runtime that is
    /// ALREADY shutting down, which is exactly the state
    /// `tests/mounted_macos.rs`'s crash-recovery test's dedicated runtime is
    /// in by the time cleanup runs. A hung command in this one fallback
    /// path still blocks whatever thread drops the value, exactly as it
    /// always has — this is a disclosed, deliberate scope limit of this
    /// task, not an oversight.
    fn escalate_unmount_sync(mountpoint: &Path) -> Result<()> {
        let path = mountpoint.as_os_str();
        if run_ok("/sbin/umount", &[path]) {
            return Ok(());
        }
        for _ in 0..BUSY_RETRIES {
            if !flush_volume(mountpoint) {
                break;
            }
            std::thread::sleep(BUSY_PAUSE);
            if run_ok("/sbin/umount", &[path]) {
                return Ok(());
            }
        }
        flush_volume(mountpoint);
        if run_ok("/sbin/umount", &[OsStr::new("-f"), path]) {
            return Ok(());
        }
        if run_ok("/usr/sbin/diskutil", &[OsStr::new("unmount"), OsStr::new("force"), path]) {
            return Ok(());
        }
        bail!("failed to unmount {} after exhausting the escalation chain", mountpoint.display());
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        const LISTING: &str = "/dev/disk3s1s1 on / (apfs, sealed, local, read-only, journaled)\n\
            127.0.0.1:/ on /Users/ana/Cloudreve (nfs, nodev, nosuid, nobrowse, mounted by ana)\n\
            </Users/ana/a on b/nfs/cloudreve-01ab.sock>:/ on /Users/ana/Mon Cloud (nfs, nodev, nosuid, mounted by ana)\n\
            //ana@nas/share on /Users/ana/Share (smbfs, nodev)\n";

        #[test]
        fn the_source_of_an_nfs_mount_is_found_for_ports_and_sockets() {
            assert_eq!(nfs_source_of(LISTING, "/Users/ana/Cloudreve").as_deref(), Some("127.0.0.1:/"));
            assert_eq!(
                nfs_source_of(LISTING, "/Users/ana/Mon Cloud").as_deref(),
                Some("</Users/ana/a on b/nfs/cloudreve-01ab.sock>:/")
            );
            assert_eq!(nfs_source_of(LISTING, "/Users/ana/Share"), None, "not nfs");
            assert_eq!(nfs_source_of(LISTING, "/Users/ana/Cloud"), None, "a prefix is another folder");
        }

        #[test]
        fn a_socket_mount_is_stale_only_when_ours_and_unserved() {
            let dir = tempfile::tempdir().unwrap();
            let ours = dir.path().join("cloudreve-00ff.sock");
            let source = format!("<{}>:/", ours.display());
            let listener = std::os::unix::net::UnixListener::bind(&ours).unwrap();
            assert_eq!(mount_owner_alive(&source, "/m", None), Some(true), "a running instance's");
            drop(listener);
            assert_eq!(mount_owner_alive(&source, "/m", None), Some(false), "a crashed instance's");
            assert_eq!(mount_owner_alive("</Users/ana/.other/nfs.sock>:/", "/m", None), None, "another app's");
            assert_eq!(mount_owner_alive("nas.local:/", "/m", Some("1")), None, "a real server's");
        }

        /// macOS empties the temp directory of files not used for days, the
        /// app may run for weeks: its drive must survive the launch of a
        /// second instance.
        #[test]
        fn a_socket_file_that_vanished_does_not_prove_its_server_dead() {
            let dir = tempfile::tempdir().unwrap();
            let socket = dir.path().join("cloudreve-00ff.sock");
            let source = format!("<{}>:/", socket.display());
            let marker = |pid: u32| format!("{}\n{pid}", socket.display());
            assert_eq!(mount_owner_alive(&source, "/m", None), None, "nothing to tell");
            assert_eq!(mount_owner_alive(&source, "/m", Some(&marker(std::process::id()))), Some(true));

            let mut exited = Command::new("/usr/bin/true").spawn().unwrap();
            let pid = exited.id();
            exited.wait().unwrap();
            assert_eq!(mount_owner_alive(&source, "/m", Some(&marker(pid))), Some(false));
            // The marker of another mount, or of a version that wrote no pid.
            let other = format!("/elsewhere/cloudreve-01.sock\n{pid}");
            assert_eq!(mount_owner_alive(&source, "/m", Some(&other)), None);
            assert_eq!(mount_owner_alive(&source, "/m", Some(&socket.display().to_string())), None);
        }

        #[test]
        fn a_mount_is_recorded_with_its_socket_and_process_or_its_port() {
            let socket = PathBuf::from("/Users/ana/.cloudreve/nfs/cloudreve-00ff.sock");
            let marker = Address::Socket(socket.clone()).marker();
            assert_eq!(marked_pid(&marker, &socket), Some(std::process::id() as i32));
            // What older versions read.
            assert_eq!(Address::Loopback(61234).marker(), "61234");
        }

        #[test]
        fn a_loopback_mount_is_judged_by_the_port_older_versions_recorded() {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port().to_string();
            assert_eq!(mount_owner_alive("127.0.0.1:/", "/m", Some(&port)), Some(true));
            drop(listener);
            assert_eq!(mount_owner_alive("127.0.0.1:/", "/m", Some(&port)), Some(false));
        }

        #[test]
        fn the_port_is_read_from_nfsstat() {
            let text = "\
/Users/me/Other from 127.0.0.1:/
  -- Original mount options:
     NFS parameters: vers=3,tcp,port=50000,mountport=50000,soft

/Users/me/My Drive from 127.0.0.1:/
  -- Original mount options:
     General mount flags: 0x100000 nobrowse
     NFS parameters: vers=3,tcp,port=61234,mountport=61234,soft

/Users/me/Socket from </a/b.sock>:/
  -- Original mount options:
     NFS parameters: vers=3,ticotsord,port=/a/b.sock,mountport=/a/b.sock,soft
";
            assert_eq!(port_in_nfsstat(text, "/Users/me/My Drive"), Some(61234));
            assert_eq!(port_in_nfsstat(text, "/Users/me/Other"), Some(50000));
            assert_eq!(port_in_nfsstat(text, "/Users/me/Socket"), None);
            assert_eq!(port_in_nfsstat(text, "/Users/me/My"), None);
        }

        /// The socket is what keeps other accounts out: its directory must be
        /// closed to them, even if it existed with wider permissions.
        #[test]
        fn the_socket_directory_is_private_and_cleaned_of_dead_sockets() {
            use std::os::unix::fs::PermissionsExt;
            let cache = tempfile::tempdir().unwrap();
            let dir = cache.path().join("nfs");
            std::fs::create_dir(&dir).unwrap();
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
            drop(std::os::unix::net::UnixListener::bind(dir.join("cloudreve-dead.sock")).unwrap());
            let live = std::os::unix::net::UnixListener::bind(dir.join("cloudreve-live.sock")).unwrap();
            age(&dir.join("cloudreve-dead.sock"));
            age(&dir.join("cloudreve-live.sock"));
            // Not listened on yet, by a drive mounting at the same time.
            drop(std::os::unix::net::UnixListener::bind(dir.join("cloudreve-new.sock")).unwrap());

            let path = socket_path(cache.path()).unwrap();
            assert_eq!(path.parent(), Some(dir.as_path()));
            assert_eq!(std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777, 0o700);
            assert!(!dir.join("cloudreve-dead.sock").exists());
            assert!(dir.join("cloudreve-live.sock").exists());
            assert!(dir.join("cloudreve-new.sock").exists());
            drop(live);
        }

        /// Makes the file at `path` an hour old.
        fn age(path: &Path) {
            use std::os::unix::ffi::OsStrExt;
            let path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
            let then = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() - 3600;
            let then = libc::timeval { tv_sec: then as libc::time_t, tv_usec: 0 };
            // SAFETY: a NUL-terminated path and the two times `utimes` reads.
            assert_eq!(unsafe { libc::utimes(path.as_ptr(), [then, then].as_ptr()) }, 0);
        }

        /// `<data root>/vfs-cache/<drive id>/nfs/...` was too long for the
        /// socket of anyone whose name has more than six letters.
        #[test]
        fn the_sockets_of_all_drives_sit_in_the_data_root() {
            let cache = Path::new("/Users/maximiliane.oberhuber/.cloudreve/vfs-cache/7c9e6679-7425-40de-944b-e07fc1f90ae7");
            let dir = socket_dir(cache);
            assert_eq!(dir, Path::new("/Users/maximiliane.oberhuber/.cloudreve/nfs"));
            assert!(dir.join("cloudreve-0123456789ab.sock").as_os_str().len() <= 103);
        }

        #[test]
        fn a_long_or_unspeakable_cache_path_moves_the_socket_to_the_temp_directory() {
            let base = tempfile::tempdir().unwrap();
            for name in ["x".repeat(90), "a,b".into(), "a:b".into()] {
                let cache = base.path().join(name);
                let path = socket_path(&cache).expect("the temp directory is short enough");
                assert!(!path.starts_with(base.path()), "{}", path.display());
                assert!(path.as_os_str().len() <= 103);
            }
        }
    }
}

#[cfg(target_os = "macos")]
pub use macos_impl::{
    cleanup_stale_mount, mount, mount_with_nfs_tuning_for_tests, mount_with_read_log_for_tests,
    mount_with_rpc_counts_for_tests, mount_over_loopback_for_tests, production_mount_opts_for_tests, raise_open_file_limit_for_tests,
    MountedVfs,
};

#[cfg(target_os = "linux")]
mod linux_impl {
    //! Linux mount lifecycle (phase 3, D1/D6; phase 4 this task):
    //! [`VfsFuse`] mounted via `fuser::spawn_mount2`, which itself spawns
    //! the request-dispatch loop on a dedicated OS thread and returns a
    //! `fuser::BackgroundSession` immediately (`session.rs::
    //! BackgroundSession::new`) — so, unlike the macOS branch, there is no
    //! separate "spawn our own background task" step here: `fuser` already
    //! does it.
    //!
    //! **UNVERIFIED**: this module has never compiled or run — see this
    //! file's own top doc and `fuse.rs`'s module doc for what that means
    //! and what it's based on instead (reading the vendored `fuser =
    //! "0.15.1"` source). This task's own changes here (pre-clean, bounded
    //! shell-outs, the pid-based two-instance marker) are held to the SAME
    //! caveat — none of it has run.
    //!
    //! ## Why `default-features = false` on the `fuser` dependency
    //!
    //! `fuser`'s default `libfuse` feature links against the system
    //! `libfuse`/`libfuse3` via `pkg-config` AT BUILD TIME (`fuser`'s own
    //! `build.rs`) — meaning a CI runner would need `libfuse3-dev` (headers
    //! + `.pc` file), not merely the `fuse3` runtime package the phase-3
    //! plan's Task 5 step already commits to installing
    //! (`apt-get install -y fuse3`, which provides the `fusermount3` binary
    //! and `/dev/fuse` udev rule, NOT the dev headers). Disabling the
    //! `libfuse` feature switches `fuser` to its "pure-rust" mount
    //! implementation (`build.rs`: "Building without libfuse is only
    //! supported on Linux", and `mnt/fuse_pure.rs`) — no C library link step
    //! at all. At RUNTIME it still needs exactly what Task 5 already plans
    //! to install: `/dev/fuse` (present on GitHub-hosted Ubuntu runners) and
    //! the `fusermount`/`fusermount3` SETUID helper binary as a fallback
    //! when a direct `mount(2)` syscall is refused for lacking
    //! `CAP_SYS_ADMIN` (`fuse_pure.rs`'s `fuse_mount_pure`). **Disclosed
    //! divergence from the brief**, which only said "fuser = latest 0.x,
    //! pin what resolves" without specifying features — `Cargo.toml` pins
    //! `fuser = "0.15"` with `default-features = false`; see this task's
    //! report for the full reasoning.
    //!
    //! ## Unmount (D6: "session drop + fusermount -u escalation")
    //!
    //! This is not something this module hand-rolls — it is what dropping
    //! `fuser::BackgroundSession` already does. `BackgroundSession`'s
    //! `_mount: Option<Mount>` field is the ONLY thing keeping the mount
    //! attached; dropping it runs `mnt::fuse_pure::Mount`'s own `Drop`
    //! impl, which — already, inside the dependency — tries a direct
    //! `umount`/`umount2` syscall first and, only on `EPERM` (unprivileged
    //! caller), falls back to spawning the setuid `fusermount3 -u -q -z`
    //! helper. That IS the "session drop + fusermount -u escalation" D6
    //! asks for; [`MountedVfs::unmount`] below only adds a verification
    //! step on top (fuser's own `Mount::Drop` returns nothing and only
    //! LOGS a failure via the `log` crate, which this crate's `tracing`
    //! subscriber does not currently bridge — see this task's report for
    //! that gap), and [`escalate_unmount`] (used by [`cleanup_stale_mount`]
    //! only) adds the SAME extra `umount -f`/lazy-detach rungs the macOS
    //! branch has, for the crash-recovery path where nothing is left
    //! running to even attempt fuser's own escalation.
    //!
    //! Deliberately does NOT call `BackgroundSession::join()`: it also
    //! joins the background read-dispatch thread, but does so via a
    //! DOUBLE `.unwrap()` internally (`session.rs`: the `JoinHandle`'s own
    //! result, then the loop's inner `io::Result`) — a panic there would
    //! violate this crate's "never panic on teardown" discipline more than
    //! the (harmless) cost of not waiting for that thread to fully exit:
    //! once the kernel-level unmount syscall inside `Mount::drop()`
    //! succeeds, the mountpoint is already a plain directory again from
    //! userspace's perspective, regardless of whether the now-orphaned
    //! read-dispatch thread has noticed yet (its next blocking read from
    //! `/dev/fuse` will get `ENODEV` and it will exit on its own).
    //!
    //! ## Stale-mount detection (phase 4 this task: two-instance)
    //!
    //! [`is_our_fuse_mount`] reads `/proc/mounts` (a virtual procfs file —
    //! reading it never blocks on a dead mount, same "side-effect-free"
    //! property the macOS branch's `/sbin/mount` parse relies on) and looks
    //! for a line whose target field is `mountpoint` (resolved via the
    //! shared [`super::resolve_mountpoint_for_comparison`]) and whose fstype
    //! field starts with `"fuse"` (`fuse`, or `fuse.<subtype>` — this
    //! module's `mount()` sets `Subtype("cloudreve")`, which the standard
    //! FUSE mount helpers report as fstype `fuse.cloudreve`; the `starts_
    //! with` check does not depend on getting that exact string right).
    //!
    //! A match alone is no longer treated as proof of staleness (same fix
    //! as the macOS branch, see the top module doc): FUSE has no TCP port
    //! to probe liveness against, so this branch records THIS PROCESS'S
    //! pid at `<cache_dir>/mount.port` on a successful mount instead, and
    //! [`cleanup_stale_mount`] only force-unmounts once that recorded pid
    //! is confirmed dead (`kill(pid, 0)` returning `ESRCH`) — the closest
    //! analogous identity signal to the macOS branch's port-liveness probe
    //! available for a mount type with no network endpoint at all.
    //! **Weaker than the macOS check, disclosed rather than hidden**: a pid
    //! can be reused by an unrelated process after this one exits, in which
    //! case a stale marker would (incorrectly) read as "still alive" and
    //! this mount would NOT be pre-cleaned — the conservative failure mode
    //! (leaving a genuinely stale mount for a human) rather than the unsafe
    //! one (force-unmounting a live sibling), consistent with [`super::
    //! is_stale`]'s documented default for "cannot positively confirm
    //! either way".
    //!
    //! `/proc/mounts` escapes whitespace/backslashes in paths as octal
    //! (`proc(5)`, e.g. a space becomes `\040`); the parser decodes them
    //! (`unescape_proc_mounts_field`) — users do pick folders like
    //! "Cloud Drive". Pinned on a real mount by `tests/mounted_linux.rs`.

    use std::ffi::{OsStr, OsString};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    use anyhow::{bail, Context, Result};

    use super::{
        blocking_bounded, is_pid_alive, read_mount_marker, remove_mount_marker, resolve_mountpoint_for_comparison,
        run_ok_bounded, write_mount_marker, DETECT_BUDGET, MOUNT_BUDGET, UMOUNT_STEP_BUDGET,
    };
    use crate::fuse::{SessionEndNotifier, VfsFuse};
    use crate::vfs::Vfs;

    /// Mounts `vfs` as a real FUSE drive at `mountpoint` (D1). `mountpoint`
    /// must already exist as an empty directory. `volume_name` becomes
    /// fuser's `FSName` mount option (shown as the mount's source in
    /// `mount`/`df` output) — unlike macOS's `mount_nfs`, which has no
    /// equivalent, this genuinely reaches userspace tooling here. A fixed
    /// `Subtype("cloudreve")` is also set (see the module doc's stale-mount
    /// detection section for why). `cache_dir` (this task) mirrors the
    /// macOS branch's parameter of the same name — see its doc.
    ///
    /// Pre-cleans (this task, D5's original intent, mirroring the macOS
    /// branch): calls [`cleanup_stale_mount`] on `mountpoint`/`cache_dir`
    /// FIRST, best-effort.
    ///
    /// Async for parity with the macOS branch's signature, not because
    /// `fuser::spawn_mount2` itself is async (it isn't — it performs a
    /// blocking `mount(2)`/`fusermount3` call synchronously before
    /// returning). Called directly rather than via `spawn_blocking` +
    /// `tokio::time::timeout` — the ONE call in this module that does NOT
    /// go through [`blocking_bounded`], a deliberate, narrower exception
    /// than it might first appear: every OTHER blocking call this task
    /// bounds is a real subprocess (or `/proc` read) that can wedge waiting
    /// on something external (a dead peer, a wedged mount table); this one
    /// is a single local `mount(2)`-class syscall through `fuser`, with no
    /// dead-peer wait built into it the way macOS's `mount_nfs` `soft`/
    /// `timeo` negotiation has. It is also the harder call to move safely
    /// without ever having compiled this module: `spawn_blocking` demands
    /// `VfsFuse: Send + 'static`, unverified here. Kept as the pre-existing
    /// direct call rather than risk an unverifiable `Send` bound on a
    /// module that cannot be compile-checked on this development machine —
    /// disclosed, not silently narrowed; see this task's report.
    ///
    /// `tokio::runtime::Handle::current()` captures the CALLING runtime,
    /// which `VfsFuse` then `block_on`s every facade call against from
    /// fuser's dedicated request-dispatch thread for the rest of the
    /// mount's life — see `fuse.rs`'s module doc for why this is sound and
    /// what it requires (the runtime must keep running for the mount's
    /// whole lifetime; every caller in this codebase already runs inside
    /// one long-lived tokio runtime, same assumption the macOS branch
    /// already documents).
    pub async fn mount(
        vfs: Arc<Vfs>,
        mountpoint: &Path,
        volume_name: &str,
        cache_dir: &Path,
    ) -> Result<MountedVfs> {
        let mountpoint = &resolve_mountpoint_for_comparison(mountpoint);
        if let Err(err) = cleanup_stale_mount(mountpoint, cache_dir).await {
            tracing::warn!(
                mountpoint = %mountpoint.display(),
                ?err,
                "vfs mount: pre-clean failed, attempting to mount anyway"
            );
        }

        let rt = tokio::runtime::Handle::current();
        let drive = vfs.drive_label();
        let (stopped_tx, stopped) = tokio::sync::watch::channel(None);
        let deliberate = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fs = VfsFuse::new(vfs.clone(), rt).with_end_notifier(SessionEndNotifier {
            tx: stopped_tx,
            deliberate: deliberate.clone(),
            drive: drive.clone(),
        });
        let options = [
            fuser::MountOption::FSName(volume_name.to_string()),
            fuser::MountOption::Subtype("cloudreve".to_string()),
            fuser::MountOption::RW,
        ];
        let session = fuser::spawn_mount2(fs, mountpoint, &options).with_context(|| {
            format!(
                "fuser spawn_mount2 failed for {} — commonly a missing /dev/fuse device or a \
                 missing fusermount/fusermount3 helper binary; see mount()'s doc for what this \
                 mount needs at runtime",
                mountpoint.display()
            )
        })?;

        if let Err(err) = write_mount_marker(cache_dir, &std::process::id().to_string()) {
            tracing::warn!(
                ?err,
                "vfs mount: failed to persist the mount.port marker — a future crash at this \
                 mountpoint may not self-heal via pre-clean"
            );
        }

        // Attached: from now on a remote change can refresh the folders a
        // file manager shows (`crate::nudge`).
        tracing::info!(%drive, mountpoint = %mountpoint.display(), "vfs: mounted");
        vfs.start_nudging(crate::nudge::touch_through(mountpoint.to_path_buf()));

        Ok(MountedVfs {
            mountpoint: mountpoint.to_path_buf(),
            cache_dir: cache_dir.to_path_buf(),
            session: Some(session),
            stopped,
            deliberate,
            vfs,
        })
    }

    /// An active mount produced by [`mount`]. Dropping it performs a
    /// best-effort unmount that cannot panic (fuser's own `Mount::Drop`
    /// contains no `.unwrap()`/`panic!` anywhere in its body) — see the
    /// module doc for the full unmount story.
    pub struct MountedVfs {
        mountpoint: PathBuf,
        cache_dir: PathBuf,
        session: Option<fuser::BackgroundSession>,
        stopped: tokio::sync::watch::Receiver<Option<String>>,
        /// Set before this mount tears its session down on purpose, so
        /// the session's end is not reported (see `SessionEndNotifier`).
        deliberate: Arc<std::sync::atomic::AtomicBool>,
        /// Held to stop its folder refreshes (`crate::nudge`) before the
        /// mount goes away.
        vfs: Arc<Vfs>,
    }

    impl MountedVfs {
        /// Same contract as the macOS branch's: `Some(reason)` once the
        /// FUSE session ended on its own; `changed()` returning `Err`
        /// means the mount was torn down on purpose.
        pub fn server_stopped(&self) -> tokio::sync::watch::Receiver<Option<String>> {
            self.stopped.clone()
        }

        /// Unmounts cleanly. See the module doc for why dropping `session`
        /// IS the actual unmount (fuser's own escalation), and why this
        /// does not call `BackgroundSession::join()`. Async (this task, for
        /// signature parity with the macOS branch): the verification step
        /// below (confirming the mount is really gone) now goes through
        /// [`blocking_bounded`] rather than an unbounded direct
        /// `/proc/mounts` read.
        ///
        /// A mount still busy after the session drop (a terminal sitting
        /// inside it: EBUSY) is detached lazily through the escalation
        /// chain instead of being left attached — with a live session
        /// behind it, a later resume would trip over our own pid marker
        /// (a misleading "folder not empty") and a drive delete would
        /// remove the cache under a live mount.
        pub async fn unmount(mut self) -> Result<()> {
            self.vfs.stop_nudging().await;
            self.deliberate.store(true, std::sync::atomic::Ordering::SeqCst);
            if let Some(session) = self.session.take() {
                drop(session);
            }
            if is_our_fuse_mount(&self.mountpoint).await? {
                tracing::warn!(
                    drive = %self.vfs.drive_label(),
                    mountpoint = %self.mountpoint.display(),
                    "vfs: the mount is still busy after the session drop; detaching it lazily"
                );
                let _ = escalate_unmount(&self.mountpoint).await;
                if is_our_fuse_mount(&self.mountpoint).await? {
                    bail!(
                        "failed to unmount {} — a fuse mount is still present after dropping the \
                         session and exhausting the escalation chain",
                        self.mountpoint.display()
                    );
                }
            }
            remove_mount_marker(&self.cache_dir);
            tracing::info!(drive = %self.vfs.drive_label(), mountpoint = %self.mountpoint.display(), "vfs: unmounted");
            Ok(())
        }

        /// Test-only: abandons the session WITHOUT dropping it (via
        /// `std::mem::forget`), so no unmount is ever attempted for it —
        /// simulating a crashed process that never got the chance to clean
        /// up. Flips `MountedVfs`'s internal sentinel the same way the
        /// macOS branch's own hook of the same name does, so `Drop`
        /// no-ops afterward.
        ///
        /// Weaker than the macOS branch's version of this hook in one
        /// respect, disclosed rather than hidden: macOS's hook needs a
        /// whole dedicated-runtime-shutdown dance to make the server
        /// GENUINELY unreachable, because `nfs3_server` spawns a detached
        /// background task per TCP connection that keeps answering after
        /// the accept loop alone is killed. FUSE has no such fan-out — the
        /// ENTIRE mount is served by exactly one dedicated OS thread (see
        /// `fuse.rs`'s module doc), so there is no second background task
        /// this hook needs to separately hunt down; leaking the session is
        /// already the strongest "abandon this mount" available short of
        /// actually crashing the process. This does mean the abandoned
        /// mount here is a LIVE, still-perfectly-functional server nobody
        /// bothered to unmount, rather than a genuinely dead one — a
        /// weaker crash simulation than the macOS test's, but sufficient
        /// for what `cleanup_stale_mount` is actually proving: that it
        /// force-detects and force-unmounts a mount at a known path,
        /// without probing whether whatever is behind it is alive (see
        /// this file's own `cleanup_stale_mount` doc — neither branch
        /// does liveness probing beyond this task's own pid/port check).
        /// See `tests/mounted_linux.rs`'s crash-recovery test's own doc for
        /// the same point made from the test's side.
        #[doc(hidden)]
        pub fn abort_server_for_tests(mut self) {
            self.vfs.stop_nudging_now();
            if let Some(session) = self.session.take() {
                std::mem::forget(session);
            }
        }
    }

    impl Drop for MountedVfs {
        fn drop(&mut self) {
            if self.session.is_some() {
                self.deliberate.store(true, std::sync::atomic::Ordering::SeqCst);
                self.vfs.stop_nudging_now();
                tracing::debug!(
                    mountpoint = %self.mountpoint.display(),
                    "vfs: dropping a fuse mount without an explicit unmount() call — best-effort \
                     cleanup via fuser's own Mount::Drop escalation (see the module doc)"
                );
            }
            // `session`'s own field-drop, which happens automatically right
            // after this function returns, is what actually performs the
            // unmount — see the module doc. Nothing else to do here, and
            // nothing here can panic.
        }
    }

    /// D5: crash recovery, the Linux counterpart of the macOS branch's
    /// function of the same name (phase 4 this task: also the pid-based
    /// two-instance fix) — see the module doc's "Stale-mount detection"
    /// section for the detection strategy and its known limitations.
    pub async fn cleanup_stale_mount(mountpoint: &Path, cache_dir: &Path) -> Result<bool> {
        let mountpoint = &resolve_mountpoint_for_comparison(mountpoint);
        let mount_table_match = is_our_fuse_mount(mountpoint).await?;
        if !mount_table_match {
            return Ok(false);
        }
        let marker_owner_alive =
            match read_mount_marker(cache_dir).and_then(|m| m.parse::<i32>().ok()) {
                Some(pid) => Some(is_pid_alive(pid)),
                // No marker (deleted cache, older version): a FUSE mount
                // whose server process is gone answers every access with
                // ENOTCONN ("Transport endpoint is not connected") — proof
                // nobody serves it, whoever mounted it.
                None if is_disconnected(mountpoint).await => Some(false),
                None => None,
            };
        if !super::is_stale(mount_table_match, marker_owner_alive) {
            return Ok(false);
        }
        escalate_unmount(mountpoint).await?;
        remove_mount_marker(cache_dir);
        Ok(true)
    }

    async fn is_our_fuse_mount(mountpoint: &Path) -> Result<bool> {
        let canonical = resolve_mountpoint_for_comparison(mountpoint).to_string_lossy().into_owned();
        blocking_bounded(DETECT_BUDGET, move || -> Result<bool> {
            let contents =
                std::fs::read_to_string("/proc/mounts").context("reading /proc/mounts")?;
            for line in contents.lines() {
                // Line shape (proc(5)): "<source> <target> <fstype> <options> <freq> <passno>",
                // whitespace-separated.
                let mut fields = line.split_whitespace();
                let Some(_source) = fields.next() else { continue };
                let Some(target) = fields.next() else { continue };
                let Some(fstype) = fields.next() else { continue };
                if super::unescape_proc_mounts_field(target) == canonical && fstype.starts_with("fuse") {
                    return Ok(true);
                }
            }
            Ok(false)
        })
        .await
        .and_then(std::convert::identity)
    }

    /// Whether `mountpoint` is a FUSE mount whose server is gone: `stat`
    /// fails with ENOTCONN. Bounded like every other probe here.
    async fn is_disconnected(mountpoint: &Path) -> bool {
        let mountpoint = mountpoint.to_path_buf();
        blocking_bounded(DETECT_BUDGET, move || {
            matches!(std::fs::metadata(&mountpoint), Err(err) if err.raw_os_error() == Some(libc::ENOTCONN))
        })
        .await
        .unwrap_or(false)
    }

    /// Escalating unmount for the crash-recovery path, where nothing is
    /// left running to attempt fuser's own drop-time escalation (see the
    /// module doc): `fusermount3 -u`, then legacy `fusermount -u`, then
    /// `umount -f`, then a lazy `umount -l` detach as the final,
    /// guaranteed-to-succeed resort — the Linux analogue of the macOS
    /// branch's `diskutil unmount force` last rung, and the same
    /// `MNT_DETACH` mechanism `fuser`'s own pure-rust unmount path falls
    /// back to internally (`mnt/fuse_pure.rs`'s `fuse_unmount_pure`).
    ///
    /// Deliberately bare command names (`"fusermount3"`, not an absolute
    /// path like the macOS branch's `"/sbin/umount"`): Linux distros place
    /// these under different prefixes (`/usr/bin`, `/bin`, sometimes
    /// symlinked between them), so resolving them through `$PATH` is more
    /// portable across distros than hardcoding one — this is the same
    /// lookup fuser's own `fuse_pure.rs::detect_fusermount_bin` performs.
    /// Every rung is bounded (this task) — see [`UMOUNT_STEP_BUDGET`].
    async fn escalate_unmount(mountpoint: &Path) -> Result<()> {
        let path = mountpoint.as_os_str().to_os_string();
        if run_ok_bounded("fusermount3", vec![OsString::from("-u"), path.clone()], UMOUNT_STEP_BUDGET)
            .await
        {
            return Ok(());
        }
        if run_ok_bounded("fusermount", vec![OsString::from("-u"), path.clone()], UMOUNT_STEP_BUDGET)
            .await
        {
            return Ok(());
        }
        // Lazy detach through the setuid helper: the only rung that works
        // for a regular user on a BUSY dead mount (a terminal or a file
        // manager still sitting inside it) — `umount -f`/`-l` below need
        // root for a FUSE mount on most distributions.
        if run_ok_bounded("fusermount3", vec![OsString::from("-uz"), path.clone()], UMOUNT_STEP_BUDGET)
            .await
        {
            return Ok(());
        }
        if run_ok_bounded("fusermount", vec![OsString::from("-uz"), path.clone()], UMOUNT_STEP_BUDGET)
            .await
        {
            return Ok(());
        }
        if run_ok_bounded("umount", vec![OsString::from("-f"), path.clone()], UMOUNT_STEP_BUDGET).await
        {
            return Ok(());
        }
        if run_ok_bounded("umount", vec![OsString::from("-l"), path], UMOUNT_STEP_BUDGET).await {
            return Ok(());
        }
        bail!("failed to unmount {} after exhausting the escalation chain", mountpoint.display());
    }
}

#[cfg(target_os = "linux")]
pub use linux_impl::{cleanup_stale_mount, mount, MountedVfs};

#[cfg(test)]
mod tests {
    use super::*;

    /// Deterministic regression proof (macOS review Important-1),
    /// independent of any real mount or kernel attribute-cache timing:
    /// builds a symlinked ancestor exactly like `/tmp` -> `/private/tmp`,
    /// then points `mountpoint` at a FINAL component that never exists —
    /// `std::fs::canonicalize` on the full path is then GUARANTEED to fail
    /// (ENOENT), no network or mount involved, deterministically exercising
    /// the exact branch the old buggy code took against a genuinely dead
    /// mount.
    ///
    /// Old (buggy) code: `canonicalize(mountpoint)` fails -> falls back to
    /// the RAW, un-resolved path — which still contains the symlink
    /// component and so never matches the OS's own resolved output.
    /// New (fixed) code: only the PARENT is canonicalized (and it exists,
    /// so that always succeeds) -> the result is fully resolved regardless
    /// of whether the final component (the "mount") is reachable at all.
    ///
    /// This logic is shared verbatim by both platforms' stale-mount
    /// detection (see the module doc), so this test — unlike everything
    /// else in this file — runs and is meaningful on BOTH CI platforms.
    #[test]
    fn resolves_through_a_symlinked_ancestor_even_when_the_final_component_is_unreachable() {
        let base = tempfile::tempdir().unwrap();
        let real_target = base.path().join("real-target");
        std::fs::create_dir(&real_target).unwrap();
        let symlinked_ancestor = base.path().join("symlinked-ancestor");
        std::os::unix::fs::symlink(&real_target, &symlinked_ancestor)
            .expect("create the symlinked ancestor directory");

        // Never created — canonicalize on the full path is guaranteed to
        // fail, exactly mirroring "the mountpoint itself can't be stat'd"
        // without needing a real dead server to produce that failure.
        let mountpoint = symlinked_ancestor.join("never-created");

        let resolved = resolve_mountpoint_for_comparison(&mountpoint);

        // Expected: the symlink is resolved (result lives under the real,
        // canonical target — itself re-canonicalized in case this machine's
        // own tempdir root traverses another symlink, e.g. macOS's
        // `/var` -> `/private/var`), and the un-created final component is
        // preserved as a plain path segment rather than causing a fallback
        // to the raw, symlink-containing path.
        let expected = std::fs::canonicalize(&real_target).unwrap().join("never-created");
        assert_eq!(
            resolved, expected,
            "must resolve through the symlinked ancestor even though the final \
             component doesn't exist — a fallback to the raw path here is exactly \
             review Important-1's false negative"
        );
        assert!(
            !resolved.to_string_lossy().contains("symlinked-ancestor"),
            "the resolved path must not still contain the unresolved symlink component: {resolved:?}"
        );
    }

    /// No parent to canonicalize (e.g. the root path) must degrade to the
    /// raw path rather than panicking.
    #[test]
    fn a_path_with_no_parent_falls_back_to_the_raw_path() {
        let root = Path::new("/");
        assert_eq!(resolve_mountpoint_for_comparison(root), root);
    }

    /// The drive folder itself is a symlink (moved to another disk): the OS
    /// lists the mount under what it points at, so that is what must be
    /// looked for — relative and chained links included.
    #[test]
    fn a_mountpoint_that_is_a_symlink_resolves_to_its_target() {
        let base = tempfile::tempdir().unwrap();
        let disk = base.path().join("disk");
        std::fs::create_dir(&disk).unwrap();
        std::fs::create_dir(disk.join("Cloud")).unwrap();
        std::os::unix::fs::symlink("disk/Cloud", base.path().join("link")).unwrap();
        std::os::unix::fs::symlink(base.path().join("link"), base.path().join("chained")).unwrap();

        let expected = std::fs::canonicalize(&disk).unwrap().join("Cloud");
        assert_eq!(resolve_mountpoint_for_comparison(&base.path().join("link")), expected);
        assert_eq!(resolve_mountpoint_for_comparison(&base.path().join("chained")), expected);
    }

    #[test]
    fn a_mountpoint_symlink_that_loops_does_not_hang() {
        let base = tempfile::tempdir().unwrap();
        let looping = base.path().join("loop");
        std::os::unix::fs::symlink(&looping, &looping).unwrap();
        assert_eq!(resolve_mountpoint_for_comparison(&looping), looping);
    }

    /// An ordinary, non-symlinked, existing path resolves to itself
    /// (canonicalize is idempotent on an already-canonical path).
    #[test]
    fn an_ordinary_existing_path_resolves_to_its_own_canonical_form() {
        let dir = tempfile::tempdir().unwrap();
        let mountpoint = dir.path().join("mnt");
        std::fs::create_dir(&mountpoint).unwrap();

        let resolved = resolve_mountpoint_for_comparison(&mountpoint);
        let expected = std::fs::canonicalize(dir.path()).unwrap().join("mnt");
        assert_eq!(resolved, expected);
    }

    // -----------------------------------------------------------------
    // Phase 4 (this task), Step 1(b): the two-instance false-positive fix
    // — pure decision logic, independent of any real OS mount or marker
    // file. `is_stale` is the ONLY thing `is_our_nfs_mount`/
    // `is_our_fuse_mount` defer to for the actual stale/not-stale call, so
    // pinning it here pins both platforms' behavior at once.
    // -----------------------------------------------------------------

    /// No match in the mount table at all: never stale, regardless of any
    /// marker — there is nothing to clean either way.
    #[test]
    fn is_stale_is_false_with_no_mount_table_match() {
        assert!(!is_stale(false, None));
        assert!(!is_stale(false, Some(true)));
        assert!(!is_stale(false, Some(false)));
    }

    /// A mount-table match, but no marker ever recorded: conservatively NOT
    /// treated as stale — this is exactly what protects a mountpoint this
    /// process never mounted itself from being force-unmounted.
    #[test]
    fn is_stale_is_false_with_a_match_but_no_recorded_marker() {
        assert!(!is_stale(true, None));
    }

    /// The two-instance false positive itself: a match, AND a marker was
    /// recorded, AND that marker's owner (port/pid) is still alive — this
    /// must NOT be treated as stale, or a currently-running sibling's
    /// perfectly healthy mount would be force-unmounted out from under it.
    #[test]
    fn is_stale_is_false_when_the_recorded_owner_is_still_alive() {
        assert!(
            !is_stale(true, Some(true)),
            "a live sibling's own mount must never be treated as stale"
        );
    }

    /// A match, a marker was recorded, and that owner is confirmed dead:
    /// THIS is the genuinely-stale case — our own crashed instance's
    /// leftover mount.
    #[test]
    fn is_stale_is_true_when_the_recorded_owner_is_dead() {
        assert!(is_stale(true, Some(false)));
    }

    /// `/proc/mounts` writes a space in a mountpoint as `\040` (proc(5)).
    /// Users name their drive folder "Cloud Drive" or "Mon Cloud": without
    /// unescaping, a stale mount there was never recognized after a crash.
    #[test]
    fn proc_mounts_escapes_are_decoded() {
        assert_eq!(unescape_proc_mounts_field(r"/home/ana/Cloud\040Drive"), "/home/ana/Cloud Drive");
        assert_eq!(unescape_proc_mounts_field(r"/home/ana/a\011b\012c\134d"), "/home/ana/a\tb\nc\\d");
        assert_eq!(unescape_proc_mounts_field("/home/ana/Caf\u{e9}"), "/home/ana/Caf\u{e9}");
        assert_eq!(unescape_proc_mounts_field("/plain/path"), "/plain/path");
        // Not a full octal escape: left as is.
        assert_eq!(unescape_proc_mounts_field(r"/odd\04"), r"/odd\04");
        assert_eq!(unescape_proc_mounts_field(r"/odd\9xy"), r"/odd\9xy");
    }
}
