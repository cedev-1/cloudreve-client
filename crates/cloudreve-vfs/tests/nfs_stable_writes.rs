//! What the NFS mount tells the kernel about written data: on the disk only
//! once it is (RFC 1813, WRITE and COMMIT), without a flush per WRITE.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cloudreve_vfs::nfs::VfsNfs;
use cloudreve_vfs::vfs::{Vfs, DEFAULT_CACHE_MAX_BYTES};
use cloudreve_vfs::writeback::{fsync_syncer, DraftState, Durable, Syncer};
use common::{uri_of, VfsTestEnv};
use nfs3_server::nfs3_types::nfs3::{filename3, nfsstat3, sattr3, stable_how, Nfs3Option};
use nfs3_server::vfs::{FileHandleU64, NfsFileSystem, NfsReadFileSystem};

struct Disk {
    flushed: Arc<Mutex<Vec<Durable>>>,
    broken: Arc<AtomicBool>,
}

impl Disk {
    /// Records what `vfs` flushes, and refuses it while `broken`.
    async fn of(vfs: &Vfs) -> Self {
        let disk = Self { flushed: Arc::default(), broken: Arc::default() };
        let (flushed, broken, fsync) = (disk.flushed.clone(), disk.broken.clone(), fsync_syncer());
        let syncer: Syncer = Arc::new(move |target: &Durable| {
            if broken.load(Ordering::SeqCst) {
                return Err(std::io::Error::from_raw_os_error(libc::EIO));
            }
            flushed.lock().unwrap().push(target.clone());
            fsync(target)
        });
        vfs.set_draft_syncer_for_tests(syncer).await;
        disk
    }

    fn take(&self) -> Vec<Durable> {
        std::mem::take(&mut *self.flushed.lock().unwrap())
    }

    /// How many times a file's content was flushed since the last look.
    fn content_flushes(&self) -> usize {
        self.take().iter().filter(|d| matches!(d, Durable::File(path) if path.ends_with("data"))).count()
    }
}

/// A new, empty `name` on a drive that uploads nothing by itself.
async fn new_file(env: &VfsTestEnv, name: &str) -> (Arc<Vfs>, VfsNfs, FileHandleU64) {
    env.set_remote_files(vec![]).await;
    let (vfs, _rx) =
        Vfs::new(env.client(), common::REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES).unwrap();
    vfs.set_debounce_for_tests(Duration::from_secs(3600));
    let vfs = Arc::new(vfs);
    let fs = VfsNfs::new(vfs.clone());
    let filename: filename3<'static> = name.as_bytes().to_vec().into();
    let (file, _) = fs.create(&fs.root_dir(), &filename, sattr3::default()).await.unwrap();
    (vfs, fs, file)
}

#[tokio::test]
async fn data_is_reported_on_the_disk_only_once_it_is() {
    let env = VfsTestEnv::new().await;
    let (vfs, fs, file) = new_file(&env, "report.txt").await;
    let disk = Disk::of(&vfs).await;

    let (_, committed) = fs.write(&file, 0, b"one ", stable_how::UNSTABLE).await.unwrap();
    assert_eq!((committed, disk.content_flushes()), (stable_how::UNSTABLE, 0));
    fs.commit(&file, 0, 0).await.unwrap();
    assert_eq!(disk.content_flushes(), 1);
    fs.commit(&file, 0, 0).await.unwrap();
    assert_eq!(disk.content_flushes(), 0, "already there");

    for asked in [stable_how::DATA_SYNC, stable_how::FILE_SYNC] {
        let (_, committed) = fs.write(&file, 4, b"two", asked).await.unwrap();
        assert_eq!((committed, disk.content_flushes()), (stable_how::FILE_SYNC, 1), "asked for {asked:?}");
    }
    let shorter = sattr3 { size: Nfs3Option::Some(3), ..Default::default() };
    fs.setattr(&file, shorter).await.unwrap();
    assert_eq!(disk.content_flushes(), 1, "a resize is stable once answered");
}

/// Closing the file after a WRITE does nothing for a draft already queued or
/// going up: the promise must hold all the same.
#[tokio::test]
async fn data_written_during_an_upload_is_flushed_when_asked() {
    let env = VfsTestEnv::new().await;
    let (vfs, fs, file) = new_file(&env, "report.txt").await;
    vfs.set_draft_state_for_tests(&uri_of("report.txt"), DraftState::Uploading).await.unwrap();
    let disk = Disk::of(&vfs).await;

    fs.write(&file, 0, b"more", stable_how::FILE_SYNC).await.unwrap();
    assert_eq!(disk.content_flushes(), 1);
    fs.write(&file, 4, b"and more", stable_how::UNSTABLE).await.unwrap();
    fs.commit(&file, 0, 0).await.unwrap();
    assert_eq!(disk.content_flushes(), 1);
}

/// `fsync` must fail in the app, not succeed over a disk that refused.
#[tokio::test]
async fn a_disk_that_refuses_the_data_is_reported() {
    let env = VfsTestEnv::new().await;
    let (vfs, fs, file) = new_file(&env, "report.txt").await;
    let disk = Disk::of(&vfs).await;
    disk.broken.store(true, Ordering::SeqCst);

    fs.write(&file, 0, b"data", stable_how::UNSTABLE).await.expect("promises nothing about the disk");
    assert_eq!(fs.commit(&file, 0, 0).await.unwrap_err(), nfsstat3::NFS3ERR_IO);
    assert_eq!(fs.write(&file, 0, b"data", stable_how::FILE_SYNC).await.unwrap_err(), nfsstat3::NFS3ERR_IO);
    let shorter = sattr3 { size: Nfs3Option::Some(2), ..Default::default() };
    assert_eq!(fs.setattr(&file, shorter).await.unwrap_err(), nfsstat3::NFS3ERR_IO);

    disk.broken.store(false, Ordering::SeqCst);
    fs.commit(&file, 0, 0).await.expect("the disk is back");
}

/// A file copied to the drive, then waiting for its turn behind other
/// uploads: a client that never sends COMMIT must not leave it in the page
/// cache meanwhile.
#[tokio::test]
async fn a_closed_file_reaches_the_disk_at_the_end_of_the_debounce() {
    let env = VfsTestEnv::new().await;
    let (vfs, fs, file) = new_file(&env, "photo.jpg").await;
    // The server is down: the upload itself gets nowhere.
    env.fail_next_upload_sessions(1000);
    let disk = Disk::of(&vfs).await;
    vfs.set_debounce_for_tests(Duration::from_millis(300));
    fs.write(&file, 0, b"pixels", stable_how::UNSTABLE).await.unwrap();
    assert_eq!(disk.content_flushes(), 0);
    let deadline = Instant::now() + Duration::from_secs(5);
    while disk.content_flushes() == 0 {
        assert!(Instant::now() < deadline, "never flushed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    vfs.shutdown();
}

/// Flushes for a file written in `writes` WRITEs of `size` bytes, then
/// committed, and how long the WRITEs took.
async fn cost_of_copying(writes: u64, size: usize) -> (usize, Duration) {
    let env = VfsTestEnv::new().await;
    let (vfs, fs, file) = new_file(&env, "film.mov").await;
    let disk = Disk::of(&vfs).await;
    let block = vec![7u8; size];
    let started = Instant::now();
    for i in 0..writes {
        fs.write(&file, i * size as u64, &block, stable_how::UNSTABLE).await.unwrap();
    }
    fs.commit(&file, 0, 0).await.unwrap();
    (disk.take().len(), started.elapsed())
}

#[tokio::test]
async fn copying_a_file_costs_the_same_few_flushes_whatever_its_size() {
    // Its content, its `draft.json` and the folder holding both.
    assert_eq!(cost_of_copying(2, 32 * 1024).await.0, 3);
    assert_eq!(cost_of_copying(200, 32 * 1024).await.0, 3);
}

/// Run by hand:
/// `cargo test -p cloudreve-vfs --release --test nfs_stable_writes measure -- --ignored --nocapture`
#[tokio::test]
#[ignore = "a measurement, writes 1 GiB"]
async fn measure_copying_a_large_file() {
    let (flushes, took) = cost_of_copying(1024, 1024 * 1024).await;
    println!("1 GiB in 1 MiB WRITEs: {flushes} flushes, {took:?}, {:.0} MiB/s", 1024.0 / took.as_secs_f64());
}
