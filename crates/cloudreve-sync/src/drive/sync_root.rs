//! Whether a mirror drive's sync folder is the one that was synced.
//!
//! When the disk holding it is unplugged or not mounted yet, its path is
//! missing, or (an `/etc/fstab` mountpoint) an empty folder of the system
//! disk. Either way every synced file looks deleted: taken at face value,
//! the next sync deletes them in the cloud, and downloads fill the wrong
//! disk. The drive stops and says so instead (`Mount::mount_problem`).
//!
//! Emptying the folder on purpose, app running or not, must still delete in
//! the cloud (docs/files-on-demand.md promises it). The two are told apart by
//! the folder itself: its inode, saved in `drives.json` each time the drive
//! starts (`DriveConfig::sync_root_id`), is the same after the user emptied
//! it, and not the same in front of a bare mountpoint. A folder with another
//! inode is still accepted if any synced file is in it (restored from a
//! backup, a filesystem with no stable inodes).

use std::path::{Path, PathBuf};

use anyhow::Result;

/// The synced files are not in the sync folder, and it is not the user who
/// took them out of it.
#[derive(Debug, thiserror::Error)]
#[error("the sync folder is missing or is not the one that was synced: {0}")]
pub struct SyncRootGone(pub PathBuf);

/// What identifies the folder at `root`; `None` when there is none.
pub fn root_id(root: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(root).ok().filter(|m| m.is_dir()).map(|m| m.ino())
}

/// Fails with [`SyncRootGone`] when `root` is not the folder known as
/// `known` and holds none of the `synced` files. `synced` is only called
/// when the folder alone does not settle it.
pub fn check(root: &Path, known: Option<u64>, synced: impl FnOnce() -> Result<Vec<PathBuf>>) -> Result<()> {
    let current = root_id(root);
    if current.is_some() && current == known {
        return Ok(());
    }
    let synced = synced()?;
    // Nothing synced yet: a new drive, whose folder is about to be created.
    if synced.is_empty() || (current.is_some() && synced.iter().any(|f| f.exists())) {
        return Ok(());
    }
    Err(SyncRootGone(root.to_path_buf()).into())
}
