use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex, OnceLock};
use std::time::{Duration, Instant};

use tokio::sync::mpsc::UnboundedSender;

use crate::config::ConfigManager;
use crate::drive::manager::format_bytes;

static OS_NOTIFIER: OnceLock<UnboundedSender<(String, String)>> = OnceLock::new();

/// A sync short on space hits the guard on every single file, so the warning is
/// rate-limited per drive rather than repeated hundreds of times.
static LOW_DISK_THROTTLE: LazyLock<Throttle> =
    LazyLock::new(|| Throttle::new(Duration::from_secs(3600)));

/// An on-demand drive's effective cache cap (D3) is recomputed on every
/// mount/remount (pause+resume, app relaunch), which would otherwise repeat
/// the same warning every time — throttled per drive like the low-disk-space
/// warning above.
static SMALL_VFS_CACHE_THROTTLE: LazyLock<Throttle> =
    LazyLock::new(|| Throttle::new(Duration::from_secs(3600)));

/// A drive whose uploads keep failing would otherwise notify on every
/// retry cycle; once an hour per drive is enough to be heard.
static UPLOAD_PROBLEM_THROTTLE: LazyLock<Throttle> =
    LazyLock::new(|| Throttle::new(Duration::from_secs(3600)));

/// A held mass deletion is found again by every sync (every five minutes)
/// until the user acts: once an hour per drive.
static MASS_DELETE_THROTTLE: LazyLock<Throttle> =
    LazyLock::new(|| Throttle::new(Duration::from_secs(3600)));

/// Mirror drives: conflicts found within this long of each other are told in
/// one notification...
const CONFLICT_BATCH: Duration = Duration::from_secs(3);
/// ...and a drive that keeps finding some speaks at most this often: a drive
/// added on a folder that already has thousands of files compares them for
/// minutes.
const CONFLICT_PAUSE: Duration = Duration::from_secs(60);

/// The conflicts of a drive not told to the user yet.
#[derive(Default)]
struct ConflictBatch {
    first: Option<PathBuf>,
    count: usize,
    last_sent: Option<Instant>,
}

static CONFLICTS: LazyLock<Mutex<HashMap<String, ConflictBatch>>> = LazyLock::new(Default::default);

/// Rate limiter keyed by an arbitrary string (a drive id, in practice).
/// Keeps a bulk operation from producing one notification per file.
struct Throttle {
    interval: Duration,
    last_fired: Mutex<HashMap<String, Instant>>,
}

impl Throttle {
    fn new(interval: Duration) -> Self {
        Self { interval, last_fired: Mutex::new(HashMap::new()) }
    }

    /// Whether the caller may fire for `key` now. Records the time when it
    /// returns true, so the next call within `interval` returns false.
    fn allow(&self, key: &str) -> bool {
        let now = Instant::now();
        let mut last_fired = self
            .last_fired
            .lock()
            .expect("Throttle mutex poisoned — another thread panicked while holding the lock");
        if let Some(last) = last_fired.get(key) {
            if now.duration_since(*last) < self.interval {
                return false;
            }
        }
        last_fired.insert(key.to_string(), now);
        true
    }
}

/// Register the OS notification sender. Must be called once at app startup
/// from the Tauri context before any toast functions are used.
pub fn init_os_notifier(tx: UnboundedSender<(String, String)>) {
    let _ = OS_NOTIFIER.set(tx);
}

fn push_notification(title: impl Into<String>, body: impl Into<String>) {
    if let Some(tx) = OS_NOTIFIER.get() {
        let _ = tx.send((title.into(), body.into()));
    }
}

/// Send a general text notification.
pub fn send_general_text_toast(title: &str, message: &str) {
    // The message often holds file paths: the title says what it was about.
    tracing::info!(target: "toast", title = title, "Notification");
    push_notification(title, message);
}

/// Send a warning notification.
pub fn send_warning_toast(title: &str, message: &str) {
    tracing::warn!(target: "toast", title = title, "Warning notification");
    push_notification(title, message);
}

/// Send a token expiry notification.
/// Respects the notify_credential_expired config setting.
pub fn send_token_expiry_toast(drive_id: &str, title: &str, message: &str) {
    if let Some(config) = ConfigManager::try_get() {
        if !config.notify_credential_expired() {
            tracing::debug!(target: "toast", "Token expiry notification suppressed by config");
            return;
        }
    }
    tracing::warn!(
        target: "toast",
        drive_id = drive_id,
        title = title,
        "Token expiry notification"
    );
    push_notification(title, message);
}

/// Send a file conflict notification: which file, and — when the other
/// version was kept as a copy (on-demand drives) — where that copy is.
/// Respects the notify_file_conflict config setting.
pub fn send_conflict_toast(drive_id: &str, path: &Path, conflict_copy: Option<&Path>) {
    if let Some(config) = ConfigManager::try_get() {
        if !config.notify_file_conflict() {
            tracing::debug!(target: "toast", "Conflict notification suppressed by config");
            return;
        }
    }
    tracing::warn!(target: "toast", drive_id, path = %path.display(), "File conflict notification");
    let mut body = path.display().to_string();
    if let Some(copy) = conflict_copy {
        body.push('\n');
        body.push_str(&t!("conflictCopySaved", copy = copy.display().to_string()));
    }
    push_notification(t!("conflictToastTitle"), body);
}

/// A conflict in a mirror drive, for the user to resolve in the app: told
/// with the others found around the same time, as one notification.
pub fn queue_conflict_toast(drive_id: &str, path: &Path) {
    let delay = {
        let mut conflicts = CONFLICTS.lock().expect("conflict batch mutex poisoned");
        let batch = conflicts.entry(drive_id.to_string()).or_default();
        batch.count += 1;
        if batch.count > 1 {
            return; // Already on its way.
        }
        batch.first = Some(path.to_path_buf());
        let rest = batch.last_sent.map_or(Duration::ZERO, |t| CONFLICT_PAUSE.saturating_sub(t.elapsed()));
        rest.max(CONFLICT_BATCH)
    };
    let drive_id = drive_id.to_string();
    match tokio::runtime::Handle::try_current() {
        Ok(runtime) => {
            runtime.spawn(async move {
                tokio::time::sleep(delay).await;
                send_queued_conflicts(&drive_id);
            });
        }
        Err(_) => send_queued_conflicts(&drive_id),
    }
}

fn send_queued_conflicts(drive_id: &str) {
    let (first, count) = {
        let mut conflicts = CONFLICTS.lock().expect("conflict batch mutex poisoned");
        let Some(batch) = conflicts.get_mut(drive_id) else { return };
        batch.last_sent = Some(Instant::now());
        (batch.first.take(), std::mem::take(&mut batch.count))
    };
    let Some(first) = first else { return };
    if count == 1 {
        send_conflict_toast(drive_id, &first, None);
        return;
    }
    if ConfigManager::try_get().is_some_and(|config| !config.notify_file_conflict()) {
        tracing::debug!(target: "toast", "Conflict notification suppressed by config");
        return;
    }
    tracing::warn!(target: "toast", drive_id, count, "File conflicts notification");
    push_notification(t!("conflictsToastTitle", count = count.to_string()), t!("conflictsToastMessage"));
}

/// Warn that a sync needs more room than the volume has. Throttled to at most
/// one notification per hour per drive.
pub fn send_low_disk_space_toast(drive_id: &str, drive_name: &str, required: u64, available: u64) {
    if !LOW_DISK_THROTTLE.allow(drive_id) {
        return;
    }
    let clamp = |b: u64| b.min(i64::MAX as u64) as i64;
    let message = t!(
        "lowDiskSpaceMessage",
        drive = drive_name,
        required = format_bytes(clamp(required)),
        available = format_bytes(clamp(available))
    );
    tracing::warn!(
        target: "toast",
        drive_id = drive_id,
        required = required,
        available = available,
        "Low disk space notification"
    );
    push_notification(t!("lowDiskSpaceTitle"), message);
}

/// Tell the user that `count` files deleted at once in `drive_name` were
/// not deleted on the server (see `drive::propagate`). At most once an hour
/// per drive.
pub fn send_mass_delete_held_toast(drive_id: &str, drive_name: &str, count: usize) {
    if !MASS_DELETE_THROTTLE.allow(drive_id) {
        return;
    }
    tracing::warn!(target: "toast", drive_id, count, "Mass deletion held notification");
    push_notification(
        t!("massDeleteHeldTitle"),
        t!("massDeleteHeldMessage", drive = drive_name, count = count.to_string()),
    );
}

/// Tell the user why a drive's uploads keep failing (`message`, already
/// in plain language — see `drive::upload_health`). At most once an hour
/// per drive.
pub fn send_upload_problem_toast(drive_id: &str, message: &str) {
    if !UPLOAD_PROBLEM_THROTTLE.allow(drive_id) {
        return;
    }
    tracing::warn!(target: "toast", drive_id, "Upload problem notification");
    push_notification(t!("uploadFailedTitle"), message);
}

/// Warn that an on-demand drive's effective cache cap (D3) was clamped
/// below the 10 GiB default because of limited free space. Throttled to at
/// most one notification per hour per drive.
pub fn send_small_vfs_cache_toast(drive_id: &str, drive_name: &str, cap: u64) {
    if !SMALL_VFS_CACHE_THROTTLE.allow(drive_id) {
        return;
    }
    let clamp = |b: u64| b.min(i64::MAX as u64) as i64;
    let message = t!(
        "limitedOnDemandCacheMessage",
        drive = drive_name,
        cap = format_bytes(clamp(cap))
    );
    tracing::warn!(
        target: "toast",
        drive_id = drive_id,
        cap = cap,
        "Small on-demand cache cap notification"
    );
    push_notification(t!("limitedOnDemandCacheTitle"), message);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_call_for_a_key_is_allowed() {
        let throttle = Throttle::new(Duration::from_secs(60));
        assert!(throttle.allow("drive-a"));
    }

    #[test]
    fn a_second_call_within_the_interval_is_suppressed() {
        let throttle = Throttle::new(Duration::from_secs(60));
        assert!(throttle.allow("drive-a"));
        assert!(!throttle.allow("drive-a"));
    }

    #[test]
    fn keys_are_throttled_independently() {
        let throttle = Throttle::new(Duration::from_secs(60));
        assert!(throttle.allow("drive-a"));
        assert!(throttle.allow("drive-b"));
    }

    #[test]
    fn a_call_after_the_interval_is_allowed_again() {
        let throttle = Throttle::new(Duration::from_millis(20));
        assert!(throttle.allow("drive-a"));
        std::thread::sleep(Duration::from_millis(30));
        assert!(throttle.allow("drive-a"));
    }
}
