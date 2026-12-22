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
//!
//! The root of a volume has the same inode on every volume (2 on ext4, APFS
//! and HFS+): that says nothing about which disk is mounted there. When the
//! sync folder is such a root, at least one synced file must be in it too. The
//! price: a user who deletes every file of such a drive sees it stop, rather
//! than the cloud being emptied.

use std::path::{Path, PathBuf};

use anyhow::Result;

use crate::inventory::InventoryDb;

/// The synced files are not in the sync folder, and it is not the user who
/// took them out of it.
#[derive(Debug, thiserror::Error)]
#[error("the sync folder is missing or is not the one that was synced: {0}")]
pub struct SyncRootGone(pub PathBuf);

/// Whether `root` is where a volume is mounted, not a folder on one. When
/// that cannot be told, it counts as one: `check` then asks for more.
fn is_mount_point(root: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let Ok(root) = root.canonicalize() else { return true };
    let device = |path: &Path| std::fs::metadata(path).ok().map(|m| m.dev());
    match root.parent() {
        Some(parent) => device(&root) != device(parent),
        None => true,
    }
}

/// What identifies the folder at `root`; `None` when there is none.
pub fn root_id(root: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(root).ok().filter(|m| m.is_dir()).map(|m| m.ino())
}

/// Fails with [`SyncRootGone`] when `root` is not the folder known as
/// `known` and holds none of the files synced for `drive_id`. The inventory
/// is only read when the folder alone does not settle it.
pub fn check(root: &Path, known: Option<u64>, inventory: &InventoryDb, drive_id: &str) -> Result<()> {
    let current = root_id(root);
    if current.is_some() && current == known && !is_mount_point(root) {
        return Ok(());
    }
    let (mut synced, mut here) = (false, false);
    inventory.visit_tracked_files(drive_id, |file| {
        synced = true;
        here = current.is_some() && file.exists();
        // One is enough, and with no folder there is none to look for.
        here || current.is_none()
    })?;
    // Nothing synced yet: a new drive, whose folder is about to be created.
    if here || !synced {
        return Ok(());
    }
    Err(SyncRootGone(root.to_path_buf()).into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inventory::MetadataEntry;
    use uuid::Uuid;

    /// Whether `root`, known by its inode, passes for the synced folder of a
    /// drive that tracks `files`.
    fn accepted(root: &Path, files: &[PathBuf]) -> bool {
        let dir = tempfile::tempdir().unwrap();
        let inventory = InventoryDb::with_path(dir.path().join("meta.db")).unwrap();
        let drive = Uuid::new_v4();
        let rows: Vec<_> = files.iter().map(|f| MetadataEntry::new(drive, f.to_str().unwrap(), false)).collect();
        inventory.batch_insert(&rows).unwrap();
        match check(root, root_id(root), &inventory, &drive.to_string()) {
            Ok(()) => true,
            Err(e) => {
                assert!(e.downcast_ref::<SyncRootGone>().is_some(), "{e:#}");
                false
            }
        }
    }

    /// `/dev` is a volume of its own on both systems. The root of any volume
    /// has the same inode as the next one's: it takes a synced file to tell
    /// the user's disk from another one mounted in its place.
    #[test]
    fn the_root_of_a_volume_is_only_recognized_by_a_synced_file() {
        let dev = Path::new("/dev");
        assert!(!accepted(dev, &[dev.join("no-such-file")]));
        assert!(accepted(dev, &[dev.join("no-such-file"), dev.join("null")]));
        assert!(accepted(dev, &[]), "a new drive has nothing synced yet");
    }

    /// The same through a link to that volume.
    #[test]
    fn a_link_to_a_volume_is_checked_like_the_volume() {
        let dir = tempfile::tempdir().unwrap();
        let link = dir.path().join("Disk");
        std::os::unix::fs::symlink("/dev", &link).unwrap();
        assert!(!accepted(&link, &[link.join("no-such-file")]));
        assert!(accepted(&link, &[link.join("null")]));
    }

    #[test]
    fn an_emptied_folder_is_recognized_by_itself() {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("Drive");
        std::fs::create_dir(&folder).unwrap();
        assert!(accepted(&folder, &[folder.join("deleted.txt")]));
    }

    /// Many files gone, the one left recorded last.
    #[test]
    fn one_file_left_out_of_many_is_enough() {
        let dev = Path::new("/dev");
        let mut files: Vec<PathBuf> = (0..1200).map(|i| dev.join(format!("no-such-file-{i}"))).collect();
        assert!(!accepted(dev, &files));
        files.push(dev.join("null"));
        assert!(accepted(dev, &files));
    }
}
