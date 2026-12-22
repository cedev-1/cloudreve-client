use crate::drive::mounts::{DriveConfig, DriveMode};
use crate::inventory::TaskRecord;
use crate::tasks::TaskProgress;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DriveState {
    pub drives: Vec<DriveConfig>,
}

/// `DriveState` as it is in `drives.json`, entries unparsed: one this
/// version cannot read neither hides the others nor gets lost.
#[derive(Serialize, Deserialize, Default)]
pub(super) struct SavedDrives {
    pub drives: Vec<serde_json::Value>,
}

/// What the UI is told about a drive: a `DriveConfig` without its OAuth
/// tokens (and the other fields no window shows). The webviews never need
/// the tokens, and whatever reaches a web page is one injected script away
/// from leaving the machine. `DriveConfig` itself keeps serializing them:
/// drives.json must.
#[derive(Debug, Clone, Serialize)]
pub struct DriveSummary {
    pub id: String,
    pub name: String,
    pub instance_url: String,
    pub remote_path: String,
    pub sync_path: std::path::PathBuf,
    pub icon_path: Option<String>,
    pub raw_icon_path: Option<String>,
    pub user_id: String,
    pub mode: DriveMode,
}

impl From<&DriveConfig> for DriveSummary {
    fn from(c: &DriveConfig) -> Self {
        Self {
            id: c.id.clone(),
            name: c.name.clone(),
            instance_url: c.instance_url.clone(),
            remote_path: c.remote_path.clone(),
            sync_path: c.sync_path.clone(),
            icon_path: c.icon_path.clone(),
            raw_icon_path: c.raw_icon_path.clone(),
            user_id: c.user_id.clone(),
            mode: c.mode,
        }
    }
}

/// Summary of the current status including drives and recent tasks
#[derive(Debug, Clone, Serialize)]
pub struct StatusSummary {
    /// All configured drives (unfiltered)
    pub drives: Vec<DriveSummary>,
    /// Active tasks (pending/running) with optional live progress info
    pub active_tasks: Vec<TaskWithProgress>,
    /// Recently finished tasks (completed/failed/cancelled)
    pub finished_tasks: Vec<TaskRecord>,
    /// Whether at least one drive has completed its initial full sync
    pub has_ever_synced: bool,
    /// Files with an unresolved conflict, pending user action
    pub conflicts: Vec<ConflictInfo>,
    /// Drive IDs that are currently paused
    pub paused_drives: Vec<String>,
    /// D7: pending on-demand upload count per drive id, keyed for every
    /// `DriveMode::OnDemand` drive (a `FullMirror` drive is simply absent —
    /// its pending count is tracked by `active_tasks` instead). Present
    /// even while the drive is paused: the vfs event pump keeps running
    /// across a pause/resume cycle (see `Mount::spawn_vfs_event_pump`'s
    /// doc), so this is its last-known count, not necessarily "right now".
    /// Mirrors `Mount::vfs_pending_uploads`; see that field's doc for the
    /// counting rules.
    #[serde(default)]
    pub pending_uploads: HashMap<String, u64>,
    /// Drives whose folder could not be mounted or opened, by drive id: the
    /// plain-language reason and what to do (`Mount::mount_problem`).
    #[serde(default)]
    pub mount_errors: HashMap<String, String>,
    /// On-demand drives whose uploads keep failing, by drive id: why, in
    /// plain language (`Mount::upload_problem`).
    #[serde(default)]
    pub upload_problems: HashMap<String, String>,
    /// Drives whose sign-in expired: nothing syncs until the user signs in
    /// again (`DriveInfoStatus::CredentialExpired`).
    #[serde(default)]
    pub expired_drives: Vec<String>,
    /// Whether the last heartbeat reached a server. The popup also follows
    /// `Event::ConnectionStatusChanged`, but one opened later missed it.
    pub online: bool,
}

/// A file conflict awaiting user resolution
#[derive(Debug, Clone, Serialize)]
pub struct ConflictInfo {
    /// Inventory row id
    pub id: i64,
    /// Drive this file belongs to
    pub drive_id: String,
    /// Drive display name
    pub drive_name: String,
    /// Absolute local path
    pub local_path: String,
    /// Last synced size (from inventory)
    pub synced_size: i64,
    /// Current local size (None if the local file is missing)
    pub local_size: Option<i64>,
    /// Current local modification time (unix seconds)
    pub local_modified_at: Option<i64>,
}

/// How the user wants to resolve a conflict
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConflictResolution {
    /// Keep the local version: overwrite the remote file
    KeepLocal,
    /// Keep the remote version: overwrite the local file
    KeepRemote,
    /// Keep both: rename the local copy, then download the remote version
    KeepBoth,
}

/// A task record with optional live progress information
#[derive(Debug, Clone, Serialize)]
pub struct TaskWithProgress {
    /// The task record from the database
    #[serde(flatten)]
    pub task: TaskRecord,
    /// Live progress information for running tasks (None if task is not currently running)
    pub live_progress: Option<TaskProgress>,
}

/// Capacity summary for UI display
#[derive(Debug, Clone, Serialize)]
pub struct CapacitySummary {
    /// Total capacity in bytes
    pub total: i64,
    /// Used capacity in bytes
    pub used: i64,
    /// Formatted label for display (e.g., "152.1 MB / 1.0 GB (14.9%)")
    pub label: String,
}

/// Sync status for UI display
#[derive(Debug, Clone, Serialize)]
pub enum SyncStatus {
    /// All files are in sync
    InSync,
    /// Currently syncing files
    Syncing,
    /// Sync is paused
    Paused,
    /// There was an error during sync
    Error,
}

/// Drive status information for the Windows Shell UI
#[derive(Debug, Clone, Serialize)]
pub struct DriveStatusUI {
    /// Drive display name
    pub name: String,
    /// Path to the raw (non-ICO) icon image
    pub raw_icon_path: Option<String>,
    /// Capacity summary (None if not available)
    pub capacity: Option<CapacitySummary>,
    /// URL to user profile page
    pub profile_url: String,
    /// URL to settings page
    pub settings_url: String,
    pub storage_url: String,
    /// Current sync status
    pub sync_status: SyncStatus,
    /// Number of active (pending/running) tasks
    pub active_task_count: usize,
}

/// Drive information for the settings UI
#[derive(Debug, Clone, Serialize)]
pub struct DriveInfo {
    /// Drive ID
    pub id: String,
    /// Drive display name
    pub name: String,
    /// Instance URL
    pub instance_url: String,
    pub remote_path: String,
    /// Local sync path
    pub sync_path: String,
    /// Path to the ICO icon
    pub icon_path: Option<String>,
    /// Path to the raw (non-ICO) icon image
    pub raw_icon_path: Option<String>,
    /// Whether the drive is enabled
    pub enabled: bool,
    /// Whether the drive is currently paused
    pub paused: bool,
    /// User ID
    pub user_id: String,
    /// Current drive status
    pub status: DriveInfoStatus,
    /// Capacity summary (None if not available)
    pub capacity: Option<CapacitySummary>,
    /// Full mirror vs. on-demand (D1)
    pub mode: DriveMode,
    /// Why the drive folder could not be mounted or opened, in plain
    /// language (what happened and what to do), when `status` is
    /// `MountFailed`.
    pub mount_error: Option<String>,
    /// On-demand only: files with changes not on the server yet (being
    /// edited, waiting, uploading, or parked after failed attempts) — what
    /// removing the drive now would lose.
    pub unsynced_files: u64,
}

/// Why a drive was not removed. A type of its own, not a message: the
/// settings window answers `UnsyncedChanges` with a question.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RemoveDriveError {
    /// `count` files with changes that exist only on this computer.
    UnsyncedChanges { count: u64 },
    Failed { message: String },
}

/// Drive status for the settings UI
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DriveInfoStatus {
    /// Drive is active and synced
    Active,
    /// Paused by the user: nothing syncs, and no event push is expected
    Paused,
    // Event push subscription is lost
    EventPushLost,
    /// Credentials have expired
    CredentialExpired,
    /// Network connection is offline
    Offline,
    /// Drive whose folder could not be mounted or opened: see
    /// `DriveInfo::mount_error` for the explanation shown to the user.
    MountFailed,
}

/// Format bytes into a human-readable string (e.g., "1.5 GB")
pub fn format_bytes(bytes: i64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    const TB: f64 = GB * 1024.0;

    let bytes_f = bytes as f64;

    if bytes_f >= TB {
        format!("{:.1} TB", bytes_f / TB)
    } else if bytes_f >= GB {
        format!("{:.1} GB", bytes_f / GB)
    } else if bytes_f >= MB {
        format!("{:.1} MB", bytes_f / MB)
    } else if bytes_f >= KB {
        format!("{:.1} KB", bytes_f / KB)
    } else {
        format!("{} B", bytes)
    }
}
