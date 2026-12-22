//! A drive synced to the root of an external disk, and another disk mounted
//! at the same place: every volume root has the same inode, so that alone
//! must not pass for the synced folder with everything deleted from it.
//!
//! macOS only: creating a filesystem on Linux needs root. The check itself is
//! tested on both systems in `drive::sync_root`.
#![cfg(target_os = "macos")]

mod common;

use cloudreve_sync::drive::sync_root::{SyncRootGone, root_id};
use common::{RamDisk, TestEnv, remote_file};

#[tokio::test]
async fn another_disk_mounted_in_place_of_the_synced_one_is_not_an_emptied_folder() {
    let label = "CloudreveSwapTest";
    let Some(disk) = RamDisk::new(32, label) else {
        eprintln!("skipping: could not create a RAM disk on this machine");
        return;
    };
    let root = disk.mount_point.clone();
    let env = TestEnv::with_sync_dir(root.clone(), 0).await;
    env.mount.set_propagate_deletes(true).await;
    env.set_remote_files(vec![remote_file("kept.txt", 4, "etag-kept")]).await;
    env.write_local("kept.txt", b"kept");
    env.track_synced("kept.txt", "etag-kept");
    env.mount.start_mirror().await.expect("the synced disk itself");
    let synced = root_id(&root);

    drop(disk);
    let Some(_other) = RamDisk::new(32, label) else {
        eprintln!("skipping: could not create a second RAM disk on this machine");
        return;
    };
    assert!(root.is_dir(), "precondition: mounted at the same place");
    assert_eq!(root_id(&root), synced, "precondition: the inode cannot tell the two disks apart");

    let refused = env.mount.start_mirror().await.expect_err("another disk was taken for the synced one");
    assert!(refused.downcast_ref::<SyncRootGone>().is_some(), "{refused:#}");
    env.full_sync().await.expect_err("nothing to sync with that disk");
    assert_eq!(env.tasks_of_type("delete").len(), 0, "deleted in the cloud");
    assert!(env.db_entry("kept.txt").is_some());
}
