//! Whole-app scenarios through the real `DriveManager` entry points, against
//! a server that really keeps files (`FakeCloud`): what the user has on each
//! side after a choice, a relaunch, an unplugged disk. A child of `manager`
//! so it can build one on temp dirs, with no sidebar, instead of
//! `DriveManager::new` (the real app data and the real Finder sidebar).

use super::*;
use crate::inventory::ConflictState;
use crate::sidebar::NoSidebar;
use std::path::Path;

#[path = "../../../tests/common/cloud.rs"]
mod cloud;
use cloud::{BASE, FakeCloud};

struct App {
    cloud: FakeCloud,
    manager: Arc<DriveManager>,
    root: tempfile::TempDir,
}

/// A manager whose data lives under `root`, as a (re)launch finds it.
async fn launch(root: &Path) -> Arc<DriveManager> {
    let broadcaster = Arc::new(EventBroadcaster::new(16));
    let drives: Arc<RwLock<HashMap<String, Arc<Mount>>>> = Arc::new(RwLock::new(HashMap::new()));
    let (command_tx, command_rx) = mpsc::unbounded_channel();
    let config_dir = root.join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let manager = Arc::new(DriveManager {
        heartbeat_manager: HeartbeatManager::new(drives.clone(), broadcaster.clone()),
        drives,
        saved_drives: Default::default(),
        config_dir,
        inventory: Arc::new(InventoryDb::with_path(root.join("meta.db")).unwrap()),
        command_tx,
        command_rx: Arc::new(Mutex::new(Some(command_rx))),
        processor_handle: Arc::new(Mutex::new(None)),
        summary_notifier: Arc::new(SummaryNotifier::new(broadcaster.clone())),
        event_broadcaster: broadcaster,
        sidebar_backend: Arc::new(NoSidebar),
        vfs_mount_test_hook: std::sync::Mutex::new(None),
        glyphs: Default::default(),
    });
    manager.spawn_command_processor().await;
    manager
}

fn drive(name: &str, server: &str, sync_path: PathBuf, mode: DriveMode) -> DriveConfig {
    DriveConfig {
        id: uuid::Uuid::new_v4().to_string(),
        name: name.to_string(),
        instance_url: server.to_string(),
        remote_path: BASE.to_string(),
        credentials: Credentials {
            access_token: Some(format!("access-{name}")),
            refresh_token: format!("refresh-{name}"),
            refresh_expires: "2099-01-01T00:00:00Z".to_string(),
            access_expires: Some("2099-01-01T00:00:00Z".to_string()),
        },
        sync_path,
        enabled: true,
        user_id: "u".to_string(),
        sse_client_id: uuid::Uuid::new_v4().to_string(),
        max_file_size_mb: 0,
        mode,
        sidebar: crate::sidebar::SidebarSettings { enabled: false, added: false },
        propagate_deletes: true,
        ..Default::default()
    }
}

async fn until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !cond() {
        assert!(tokio::time::Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

impl App {
    async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        Self { cloud: FakeCloud::start().await, manager: launch(root.path()).await, root }
    }

    /// The app quits and starts again on the same data.
    async fn relaunch(&mut self) {
        self.manager.shutdown().await;
        self.manager = launch(self.root.path()).await;
        self.manager.load().await.expect("launch");
    }

    fn dir(&self) -> PathBuf {
        self.root.path().join("Drive")
    }

    fn write(&self, rel: &str, content: &[u8]) -> PathBuf {
        let path = self.dir().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, content).unwrap();
        path
    }

    fn read(&self, rel: &str) -> Vec<u8> {
        std::fs::read(self.dir().join(rel)).unwrap_or_else(|e| panic!("{rel}: {e}"))
    }

    fn mirror(&self) -> DriveConfig {
        drive("Mirror", &self.cloud.uri(), self.dir(), DriveMode::FullMirror)
    }

    /// Adds the mirror drive the way the add-drive window does, and waits
    /// for its first sync.
    async fn add_mirror(&self) -> String {
        let id = self.manager.add_drive(self.mirror()).await.expect("add the drive");
        self.manager.persist().await.unwrap();
        self.sync(&id).await;
        // A watcher just started misses what happens in its first instants.
        tokio::time::sleep(Duration::from_secs(1)).await;
        id
    }

    /// One full sync, and everything it queued.
    async fn sync(&self, id: &str) {
        let mount = self.manager.get_drive(id).await.unwrap();
        {
            let _lock = mount.sync_lock.lock().await;
            crate::drive::sync::full_sync(&mount, &self.dir(), BASE).await.expect("full sync");
        }
        self.idle(id).await;
    }

    async fn idle(&self, id: &str) {
        let mount = self.manager.get_drive(id).await.unwrap();
        until("the queue to empty", || {
            mount.task_queue.list_active_tasks().unwrap().is_empty() && mount.task_queue.inflight_count() == 0
        })
        .await;
    }

    fn conflicts(&self, id: &str) -> Vec<String> {
        self.manager.inventory.query_conflicts(Some(id)).unwrap().into_iter().map(|m| m.local_path).collect()
    }

    async fn resolve(&self, id: &str, path: &Path, choice: ConflictResolution) {
        self.manager.resolve_conflict(id, path.to_str().unwrap(), choice).await.expect("resolve");
        self.idle(id).await;
    }
}

/// Longer than the watcher's debounce (2 s) plus what it triggers.
async fn watcher_settles() {
    tokio::time::sleep(Duration::from_secs(6)).await;
}

// ------------------------------------------- conflicts on untracked files

/// A folder that already held its own `cv.docx` when the drive was added.
async fn conflicted() -> (App, String, PathBuf) {
    let app = App::new().await;
    app.cloud.put("cv.docx", b"the version kept on the server");
    let path = app.write("cv.docx", b"the local version");
    let id = app.add_mirror().await;
    assert_eq!(app.conflicts(&id), vec![path.to_str().unwrap()], "the user is asked");
    (app, id, path)
}

#[tokio::test(flavor = "multi_thread")]
async fn keep_remote_brings_the_server_version_and_the_next_sync_keeps_it() {
    let (app, id, path) = conflicted().await;

    app.resolve(&id, &path, ConflictResolution::KeepRemote).await;
    assert_eq!(app.read("cv.docx"), b"the version kept on the server");

    app.sync(&id).await;
    watcher_settles().await;
    assert_eq!(app.read("cv.docx"), b"the version kept on the server");
    assert_eq!(app.cloud.writes(), Vec::<String>::new(), "nothing may be sent to the server");
    assert!(app.conflicts(&id).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn keep_local_sends_the_local_version_and_the_next_sync_keeps_it() {
    let (app, id, path) = conflicted().await;

    app.resolve(&id, &path, ConflictResolution::KeepLocal).await;
    app.sync(&id).await;

    assert_eq!(app.cloud.content("cv.docx").unwrap(), b"the local version");
    assert_eq!(app.read("cv.docx"), b"the local version");
    assert_eq!(app.cloud.writes(), vec!["upload cv.docx"], "sent once");
    assert!(app.conflicts(&id).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn keep_both_leaves_the_two_versions_on_both_sides() {
    let (app, id, path) = conflicted().await;

    app.resolve(&id, &path, ConflictResolution::KeepBoth).await;
    app.sync(&id).await;
    // The watcher reports the rename of the local file to its copy.
    watcher_settles().await;
    app.sync(&id).await;

    assert_eq!(app.read("cv.docx"), b"the version kept on the server");
    assert_eq!(app.cloud.content("cv.docx").unwrap(), b"the version kept on the server");
    let copy = app.cloud.names().into_iter().find(|n| n.contains("conflicted copy")).expect("the copy is uploaded");
    assert_eq!(app.cloud.content(&copy).unwrap(), b"the local version");
    assert_eq!(app.read(&copy), b"the local version");
    assert_eq!(app.cloud.writes(), vec![format!("upload {copy}")], "the server's version was touched");
}

/// The local file is renamed to its copy before the server's version is
/// back: that rename must not carry the server's file along.
#[tokio::test(flavor = "multi_thread")]
async fn keep_both_never_moves_the_server_version_when_its_download_is_late() {
    let (app, id, path) = conflicted().await;
    app.cloud.fail_downloads(true);

    app.resolve(&id, &path, ConflictResolution::KeepBoth).await;
    watcher_settles().await;
    app.idle(&id).await;

    assert_eq!(app.cloud.content("cv.docx").unwrap(), b"the version kept on the server");
    assert!(!app.cloud.writes().iter().any(|w| w.starts_with("delete") || w.starts_with("rename")), "{:?}", app.cloud.writes());
}

/// Merely saving a file whose conflict is unresolved must not pick a side.
#[tokio::test(flavor = "multi_thread")]
async fn saving_a_conflicted_file_does_not_overwrite_the_server_version() {
    let (app, id, _path) = conflicted().await;

    app.write("cv.docx", b"the local version, saved again");
    watcher_settles().await;
    app.sync(&id).await;

    assert_eq!(app.cloud.content("cv.docx").unwrap(), b"the version kept on the server");
    assert_eq!(app.read("cv.docx"), b"the local version, saved again");
    assert_eq!(app.conflicts(&id).len(), 1, "still the user's to resolve");
}

/// An upload queued before the conflict was found (or left by an earlier
/// session) runs after it: same rule.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_already_queued_does_not_run_over_a_conflict() {
    let (app, id, path) = conflicted().await;
    let mount = app.manager.get_drive(&id).await.unwrap();

    mount.task_queue.enqueue(crate::tasks::TaskPayload::upload(&path)).await.unwrap();
    app.idle(&id).await;

    assert_eq!(app.cloud.content("cv.docx").unwrap(), b"the version kept on the server");
}

/// "Keep remote", but the download fails: the next sync must not take the
/// leftover local file for an edit to upload.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_keep_remote_never_turns_into_an_upload() {
    let (app, id, path) = conflicted().await;
    app.cloud.fail_downloads(true);

    app.resolve(&id, &path, ConflictResolution::KeepRemote).await;
    app.write("cv.docx", b"touched while waiting");
    watcher_settles().await;
    app.sync(&id).await;

    assert_eq!(app.cloud.content("cv.docx").unwrap(), b"the version kept on the server");
    assert_eq!(app.cloud.writes(), Vec::<String>::new());
    assert_eq!(app.conflicts(&id).len(), 1, "the user is asked again");
}

/// "Keep mine", then the app quits before the upload: the choice still
/// holds at the next sync instead of leaving the file frozen for good.
#[tokio::test(flavor = "multi_thread")]
async fn an_interrupted_keep_local_is_sent_at_the_next_sync() {
    let (app, id, path) = conflicted().await;
    app.manager.inventory.mark_as_conflicted(path.to_str().unwrap(), Some(ConflictState::Override)).unwrap();

    app.sync(&id).await;

    assert_eq!(app.cloud.content("cv.docx").unwrap(), b"the local version");
}

// --------------------------------------------------- drives.json

impl App {
    fn drives_file(&self) -> PathBuf {
        self.root.path().join("config/drives.json")
    }

    /// Writes `drives.json` as an earlier session left it.
    fn save_drives(&self, drives: &[DriveConfig]) {
        let state = DriveState { drives: drives.to_vec() };
        std::fs::write(self.drives_file(), serde_json::to_string(&state).unwrap()).unwrap();
    }

    /// The ids in `drives.json`, sorted.
    fn saved_ids(&self) -> Vec<String> {
        let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(self.drives_file()).unwrap()).unwrap();
        let mut ids: Vec<String> =
            saved["drives"].as_array().unwrap().iter().map(|d| d["id"].as_str().unwrap().to_string()).collect();
        ids.sort();
        ids
    }

    async fn info(&self, id: &str) -> DriveInfo {
        self.manager.get_drives_info().await.unwrap().into_iter().find(|d| d.id == id).expect("the drive is listed")
    }
}

fn sorted(ids: &[&DriveConfig]) -> Vec<String> {
    let mut ids: Vec<String> = ids.iter().map(|c| c.id.clone()).collect();
    ids.sort();
    ids
}

/// A drive's tokens are refreshed while the ones after it in the file are
/// still being started: saving them must not drop those from the file.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_refresh_during_launch_keeps_the_drives_not_started_yet() {
    let app = App::new().await;
    // The second drive's server takes its time to answer (its icon is
    // fetched on the way): the launch stands still between the two.
    let slow = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::any())
        .respond_with(wiremock::ResponseTemplate::new(404).set_delay(Duration::from_secs(3)))
        .mount(&slow)
        .await;
    let first = app.mirror();
    let second = drive("Slow", &slow.uri(), app.root.path().join("Slow"), DriveMode::FullMirror);
    app.save_drives(&[first.clone(), second.clone()]);

    let manager = app.manager.clone();
    let loading = tokio::spawn(async move { manager.load().await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while app.manager.get_drive(&first.id).await.is_none() {
        assert!(tokio::time::Instant::now() < deadline, "the first drive never started");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let mount = app.manager.get_drive(&first.id).await.unwrap();
    mount
        .command_tx
        .send(MountCommand::RefreshCredentials {
            credentials: cloudreve_api::models::user::Token {
                access_token: "fresh-access".into(),
                refresh_token: "fresh-refresh".into(),
                access_expires: "2099-01-01T00:00:00Z".into(),
                refresh_expires: "2099-01-01T00:00:00Z".into(),
            },
        })
        .unwrap();
    let file = app.drives_file();
    until("the refreshed tokens to be saved", || std::fs::read_to_string(&file).unwrap().contains("fresh-refresh")).await;

    assert!(app.manager.get_drive(&second.id).await.is_none(), "too late: the second drive is already up");
    assert_eq!(app.saved_ids(), sorted(&[&first, &second]));
    loading.await.unwrap().unwrap();
    assert_eq!(app.saved_ids(), sorted(&[&first, &second]));
}

/// A mirror drive whose folder cannot be opened at launch (here its parent
/// is not a folder; in real life a disk the user cannot write to) stays
/// listed and saved, with the reason; "Retry" starts it once fixed.
#[tokio::test(flavor = "multi_thread")]
async fn a_mirror_drive_that_fails_to_start_is_kept_and_can_be_retried() {
    let mut app = App::new().await;
    app.cloud.put("hello.txt", b"hello");
    let blocker = app.root.path().join("Disk");
    std::fs::write(&blocker, b"not a folder").unwrap();
    let mut config = app.mirror();
    config.sync_path = blocker.join("Drive");
    app.save_drives(&[config.clone()]);

    app.manager.load().await.expect("one failing drive must not fail the launch");

    let info = app.info(&config.id).await;
    assert!(matches!(info.status, DriveInfoStatus::MountFailed), "{:?}", info.status);
    assert!(info.mount_error.clone().unwrap().contains("Disk/Drive"), "{:?}", info.mount_error);
    let summary = app.manager.get_status_summary(None).await.unwrap();
    assert_eq!(summary.mount_errors.get(&config.id), info.mount_error.as_ref(), "the popup shows it too");

    app.manager.persist().await.unwrap();
    assert_eq!(app.saved_ids(), vec![config.id.clone()], "erased from drives.json");
    app.manager.resume_drive(&config.id).await.expect_err("still broken");
    assert!(app.info(&config.id).await.mount_error.is_some());

    // Still there at the next launch, and Retry works once it is fixed.
    app.relaunch().await;
    std::fs::remove_file(&blocker).unwrap();
    std::fs::create_dir(&blocker).unwrap();
    app.manager.resume_drive(&config.id).await.expect("retry");
    assert!(app.info(&config.id).await.mount_error.is_none());
    let file = config.sync_path.join("hello.txt");
    until("the drive to sync", || file.exists()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn removing_a_drive_takes_it_out_of_the_file() {
    let app = App::new().await;
    let keep = app.mirror();
    let gone = drive("Other", &app.cloud.uri(), app.root.path().join("Other"), DriveMode::FullMirror);
    app.save_drives(&[keep.clone(), gone.clone()]);
    app.manager.load().await.unwrap();

    app.manager.remove_drive(&gone.id).await.unwrap().expect("was there");
    app.manager.persist().await.unwrap();

    assert_eq!(app.saved_ids(), vec![keep.id]);
}

/// The cleanup of a removed drive fails halfway: it is stopped and its
/// cache is gone, so it must not come back at the next launch.
#[tokio::test(flavor = "multi_thread")]
async fn a_drive_whose_removal_fails_halfway_does_not_come_back() {
    use diesel::RunQueryDsl;
    let (app, id) = synced().await;
    let other = drive("Other", &app.cloud.uri(), app.root.path().join("Other"), DriveMode::FullMirror);
    app.manager.add_drive(other.clone()).await.unwrap();
    app.manager.persist().await.unwrap();
    assert_eq!(app.saved_ids().len(), 2);
    {
        let mut conn = app.manager.inventory.connection().unwrap();
        diesel::sql_query("ALTER TABLE file_metadata RENAME TO unavailable").execute(&mut conn).unwrap();
    }

    // As the `remove_drive` command does, which does not save after an error.
    let failed = app.manager.remove_drive_checked(&id, false).await.expect_err("the cleanup cannot work");

    assert!(matches!(failed, RemoveDriveError::Failed { .. }), "{failed:?}");
    assert!(app.manager.get_drive(&id).await.is_none());
    assert_eq!(app.saved_ids(), vec![other.id]);
    assert_eq!(app.read("a.txt"), b"a.txt", "the files on this computer stay");
    assert_eq!(app.cloud.names(), vec!["a.txt", "b.txt", "docs/c.txt"]);
}

/// A drive written by a newer version, with something this one does not
/// know: the others still work, and it is not lost for that newer version.
#[tokio::test(flavor = "multi_thread")]
async fn a_saved_drive_this_version_cannot_read_neither_blocks_the_others_nor_is_lost() {
    let app = App::new().await;
    let good = app.mirror();
    let mut odd = serde_json::to_value(drive("Odd", "http://127.0.0.1:9", app.root.path().join("Odd"), DriveMode::FullMirror)).unwrap();
    odd["mode"] = "some_future_mode".into();
    let file = serde_json::json!({ "drives": [odd, good] });
    std::fs::write(app.drives_file(), file.to_string()).unwrap();

    app.manager.load().await.expect("launch");
    app.manager.persist().await.unwrap();

    assert!(app.manager.get_drive(&good.id).await.is_some());
    let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(app.drives_file()).unwrap()).unwrap();
    assert!(saved["drives"].as_array().unwrap().contains(&odd), "{saved}");
}

/// `drives.json` cut short (a power cut, a full disk): the drives come back
/// from the last good copy instead of the app starting with none.
#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_drive_list_is_restored_at_launch() {
    let mut app = App::new().await;
    let config = app.mirror();
    app.save_drives(&[config.clone()]);
    app.manager.load().await.unwrap();
    app.manager.persist().await.unwrap();

    std::fs::write(app.drives_file(), br#"{"drives": [{"id": "#).unwrap();
    app.relaunch().await;

    assert!(app.manager.get_drive(&config.id).await.is_some(), "the drive is gone");
    assert_eq!(app.saved_ids(), vec![config.id]);
}

/// No copy to restore from: the app starts empty and works.
#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_drive_list_with_no_copy_does_not_stop_the_app() {
    let app = App::new().await;
    std::fs::write(app.drives_file(), b"\0\0\0\0").unwrap();

    app.manager.load().await.expect("the launch goes on");

    let id = app.add_mirror().await;
    assert_eq!(app.saved_ids(), vec![id]);
}

// ------------------------------------------------- a sync folder that is gone

/// A synced drive with three small files: few enough that no mass-deletion
/// guard would step in.
async fn synced() -> (App, String) {
    let app = App::new().await;
    for name in ["a.txt", "b.txt", "docs/c.txt"] {
        app.cloud.put(name, name.as_bytes());
    }
    let id = app.add_mirror().await;
    assert_eq!(app.read("docs/c.txt"), b"docs/c.txt");
    (app, id)
}

impl App {
    /// The disk goes away. Moved, not deleted: a deleted folder's inode can
    /// be given to the next one made on Linux.
    fn unplug(&self) {
        std::fs::rename(self.dir(), self.root.path().join("unplugged")).unwrap();
    }

    fn plug_back(&self) {
        let _ = std::fs::remove_dir(self.dir());
        std::fs::rename(self.root.path().join("unplugged"), self.dir()).unwrap();
    }

    async fn assert_stopped(&self, id: &str) {
        let info = self.info(id).await;
        assert!(matches!(info.status, DriveInfoStatus::MountFailed), "{:?}", info.status);
        assert!(info.mount_error.unwrap().contains("Drive"));
        assert_eq!(self.cloud.names(), vec!["a.txt", "b.txt", "docs/c.txt"]);
        assert_eq!(self.cloud.writes(), Vec::<String>::new());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sync_folder_missing_at_launch_is_not_recreated_and_nothing_is_deleted_in_the_cloud() {
    let (mut app, id) = synced().await;
    app.manager.shutdown().await;
    app.unplug();
    // Left from the last session: replayed at launch, it would create the
    // folder again.
    let left = crate::inventory::NewTaskRecord::new(
        uuid::Uuid::new_v4().to_string(),
        id.clone(),
        "download".to_string(),
        app.dir().join("a.txt").to_string_lossy().to_string(),
    );
    app.manager.inventory.insert_task_if_not_exist(&left).unwrap();

    app.relaunch().await;
    app.manager.start_sync(&id).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;

    assert!(!app.dir().exists(), "the folder was created again on the wrong disk");
    app.assert_stopped(&id).await;
    app.manager.resume_drive(&id).await.expect_err("still unplugged");

    app.plug_back();
    app.manager.resume_drive(&id).await.expect("retry with the disk back");
    app.sync(&id).await;
    assert!(app.info(&id).await.mount_error.is_none());
    assert_eq!(app.cloud.writes(), Vec::<String>::new());
    assert_eq!(app.read("a.txt"), b"a.txt");
}

/// A disk mounted through `/etc/fstab`: without it, its mountpoint is an
/// empty folder, not a missing one.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_mountpoint_is_not_taken_for_an_emptied_folder() {
    let (mut app, id) = synced().await;
    app.manager.shutdown().await;
    app.unplug();
    std::fs::create_dir(app.dir()).unwrap();

    app.relaunch().await;
    app.manager.start_sync(&id).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;

    app.assert_stopped(&id).await;
    assert_eq!(std::fs::read_dir(app.dir()).unwrap().count(), 0, "written to the wrong disk");
}

/// The disk goes away while the app runs, and comes back: the drive stops,
/// then starts again by itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_disk_unplugged_while_running_stops_the_drive_until_it_is_back() {
    let (app, id) = synced().await;
    app.unplug();
    std::fs::create_dir(app.dir()).unwrap();
    app.manager.start_sync(&id).await.unwrap();
    let mount = app.manager.get_drive(&id).await.unwrap();
    until("the drive to stop", || mount.mount_problem().is_some()).await;
    app.assert_stopped(&id).await;

    app.plug_back();
    app.cloud.put("later.txt", b"added meanwhile");
    // What the periodic sync sends.
    app.manager.start_sync(&id).await.unwrap();

    let later = app.dir().join("later.txt");
    until("the drive to sync again", || later.exists()).await;
    assert!(app.info(&id).await.mount_error.is_none());
    assert_eq!(app.cloud.writes(), Vec::<String>::new());
}

/// The user emptied the folder while the app was closed: it is the same
/// folder, so what was deleted here is deleted in the cloud, as documented.
#[tokio::test(flavor = "multi_thread")]
async fn a_folder_emptied_while_the_app_was_closed_is_emptied_in_the_cloud() {
    let (mut app, id) = synced().await;
    app.manager.shutdown().await;
    for entry in ["a.txt", "b.txt"] {
        std::fs::remove_file(app.dir().join(entry)).unwrap();
    }
    std::fs::remove_dir_all(app.dir().join("docs")).unwrap();

    app.relaunch().await;
    app.sync(&id).await;

    assert_eq!(app.cloud.names(), Vec::<String>::new());
    assert!(app.info(&id).await.mount_error.is_none());
}

/// The first launch of a version that records the folder, on a drive saved
/// without it: business as usual.
#[tokio::test(flavor = "multi_thread")]
async fn a_drive_saved_before_the_folder_was_recorded_starts_normally() {
    let (mut app, id) = synced().await;
    app.manager.shutdown().await;
    let mut config = app.manager.get_drive(&id).await.unwrap().get_config().await;
    config.sync_root_id = None;
    app.save_drives(&[config]);

    app.relaunch().await;

    assert!(app.info(&id).await.mount_error.is_none());
    let file = app.drives_file();
    until("the folder to be recorded", || std::fs::read_to_string(&file).unwrap().contains("sync_root_id")).await;
}

/// A conflict is still listed while the disk is away (the drive stopped, or
/// left paused). Settling it then would put a file in the bare mountpoint,
/// which would pass for the synced folder: everything else in it would look
/// deleted, and go from the cloud.
#[tokio::test(flavor = "multi_thread")]
async fn a_conflict_settled_without_the_disk_touches_nothing() {
    for paused in [false, true] {
        for choice in [ConflictResolution::KeepRemote, ConflictResolution::KeepBoth, ConflictResolution::KeepLocal] {
            let what = format!("{choice:?}, paused: {paused}");
            let (mut app, id, path) = conflicted().await;
            app.cloud.put("a.txt", b"one");
            app.cloud.put("b.txt", b"two");
            app.sync(&id).await;
            if paused {
                app.manager.pause_drive(&id).await.unwrap();
            }
            app.manager.shutdown().await;
            app.unplug();
            std::fs::create_dir(app.dir()).unwrap();

            app.relaunch().await;
            let refused = app.manager.resolve_conflict(&id, path.to_str().unwrap(), choice).await;
            // One queued by any other way does not get further either.
            let mount = app.manager.get_drive(&id).await.unwrap();
            let task = crate::tasks::TaskPayload::download(app.dir().join("a.txt")).with_force_override(true);
            mount.task_queue.enqueue(task).await.unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
            app.manager.resume_drive(&id).await.expect_err(&what);
            app.manager.start_sync(&id).await.unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;

            let message = refused.expect_err(&what).to_string();
            assert!(message.contains("Drive"), "{what}: {message}");
            assert_eq!(std::fs::read_dir(app.dir()).unwrap().count(), 0, "{what}: written to the wrong disk");
            assert_eq!(app.cloud.writes(), Vec::<String>::new(), "{what}");
            assert_eq!(app.cloud.names(), vec!["a.txt", "b.txt", "cv.docx"], "{what}");

            app.plug_back();
            app.manager.resume_drive(&id).await.expect(&what);
            app.sync(&id).await;
            assert_eq!(app.conflicts(&id).len(), 1, "{what}: still the user's to settle");
            assert_eq!(app.read("cv.docx"), b"the local version", "{what}");
            assert_eq!(app.cloud.writes(), Vec::<String>::new(), "{what}");
        }
    }
}

// ------------------------------------------------------- resume

/// Resuming a drive whose folder cannot be opened fails, and says why;
/// "Retry" is then not taken for a resume of a drive already running.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_resume_can_be_retried_and_does_not_stop_the_other_drives() {
    let (app, id) = synced().await;
    let other = drive("Other", &app.cloud.uri(), app.root.path().join("Other"), DriveMode::FullMirror);
    app.manager.add_drive(other.clone()).await.unwrap();
    app.manager.pause_drive(&id).await.unwrap();
    app.manager.pause_drive(&other.id).await.unwrap();
    app.unplug();

    app.manager.resume_drive(&id).await.expect_err("the folder is gone");
    app.manager.resume_drive(&other.id).await.expect("the other drive is fine");
    assert!(app.info(&id).await.mount_error.is_some());
    assert!(!app.info(&other.id).await.paused);
    app.manager.resume_drive(&id).await.expect_err("Retry really tries again");

    app.plug_back();
    app.cloud.put("later.txt", b"added meanwhile");
    app.manager.resume_drive(&id).await.expect("retry");
    let later = app.dir().join("later.txt");
    until("the drive to sync again", || later.exists()).await;
}

// ------------------------- a local file never synced, met by a transfer

/// A file appears on the web under a name an unsynced local file has: the
/// download must not replace the local one.
#[tokio::test(flavor = "multi_thread")]
async fn a_download_never_replaces_a_local_file_it_does_not_know() {
    let (app, id) = synced().await;
    let mount = app.manager.get_drive(&id).await.unwrap();
    *mount.fs_watcher_for_tests().lock().await = None;
    let path = app.write("new.txt", b"written here");
    app.cloud.put("new.txt", b"added on the web");

    // What a server event queues.
    mount.task_queue.enqueue(crate::tasks::TaskPayload::download(&path)).await.unwrap();
    app.idle(&id).await;

    assert_eq!(app.read("new.txt"), b"written here");
    assert_eq!(app.conflicts(&id), vec![path.to_str().unwrap()]);
    app.resolve(&id, &path, ConflictResolution::KeepRemote).await;
    assert_eq!(app.read("new.txt"), b"added on the web");
}

/// The other way round: the upload of a new file finds the name taken.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_never_replaces_a_server_file_it_does_not_know() {
    let (app, id) = synced().await;
    let mount = app.manager.get_drive(&id).await.unwrap();
    *mount.fs_watcher_for_tests().lock().await = None;
    for (name, local) in [("new.txt", &b"written here"[..]), ("empty.txt", &b""[..])] {
        app.cloud.put(name, b"added on the web");
        let path = app.write(name, local);

        mount.task_queue.enqueue(crate::tasks::TaskPayload::upload(&path)).await.unwrap();
        app.idle(&id).await;

        assert_eq!(app.cloud.content(name).unwrap(), b"added on the web", "{name}");
        assert_eq!(app.read(name), local, "{name}");
        assert!(app.conflicts(&id).contains(&path.to_str().unwrap().to_string()), "{name}: the user is not asked");
    }
    assert_eq!(app.cloud.writes(), Vec::<String>::new());
}

/// An upload that landed, but whose confirmation never came back: the same
/// file on both sides is not a conflict.
#[tokio::test(flavor = "multi_thread")]
async fn the_same_file_met_by_an_upload_or_a_download_is_adopted() {
    let (app, id) = synced().await;
    let mount = app.manager.get_drive(&id).await.unwrap();
    *mount.fs_watcher_for_tests().lock().await = None;
    for (name, upload) in [("up.txt", true), ("down.txt", false)] {
        app.cloud.put(name, b"the same on both sides");
        let path = app.write(name, b"the same on both sides");
        let task = if upload { crate::tasks::TaskPayload::upload(&path) } else { crate::tasks::TaskPayload::download(&path) };

        mount.task_queue.enqueue(task).await.unwrap();
        app.idle(&id).await;

        let row = app.manager.inventory.query_by_path(path.to_str().unwrap()).unwrap().expect("tracked");
        assert_eq!(row.etag, app.cloud.etag(name));
    }
    assert!(app.conflicts(&id).is_empty());
    assert_eq!(app.cloud.writes(), Vec::<String>::new());
}

/// The user saves a file while a new version of it, or a first one, is
/// coming in: what they just wrote is not replaced.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_saved_during_its_download_is_not_replaced() {
    let (app, id) = synced().await;
    let mount = app.manager.get_drive(&id).await.unwrap();
    *mount.fs_watcher_for_tests().lock().await = None;
    app.cloud.put("a.txt", b"a new version from the web");
    app.cloud.put("fresh.txt", b"a new file from the web");
    app.cloud.delay_downloads(Duration::from_secs(2));

    for name in ["a.txt", "fresh.txt"] {
        mount.task_queue.enqueue(crate::tasks::TaskPayload::download(app.dir().join(name))).await.unwrap();
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    app.write("a.txt", b"saved just now, here");
    app.write("fresh.txt", b"created just now, here");
    app.idle(&id).await;

    assert_eq!(app.read("a.txt"), b"saved just now, here");
    assert_eq!(app.read("fresh.txt"), b"created just now, here");
    assert_eq!(app.conflicts(&id).len(), 2);
}

// ------------------------------- accents: one file, two ways to write it

/// "é" as one character, what the web and Windows write.
#[cfg(target_os = "macos")]
const NFC: &str = "r\u{e9}sum\u{e9}.txt";
/// "é" as "e" plus an accent, what some Mac apps and old disks write.
#[cfg(target_os = "macos")]
const NFD: &str = "re\u{301}sume\u{301}.txt";

/// The folder already holds the server's file, its name written the other
/// way: one file, neither uploaded next to the other nor downloaded again.
#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread")]
async fn a_name_accented_differently_on_the_server_is_the_same_file() {
    let app = App::new().await;
    app.cloud.put(NFC, b"the same text");
    app.write(NFD, b"the same text");

    let id = app.add_mirror().await;
    app.sync(&id).await;

    assert_eq!(app.cloud.names(), vec![NFC]);
    assert_eq!(app.cloud.writes(), Vec::<String>::new());
    assert!(app.conflicts(&id).is_empty());

    // An edit goes to that file, not to a new one.
    app.write(NFD, b"the same text, and more");
    watcher_settles().await;
    app.sync(&id).await;
    assert_eq!(app.cloud.names(), vec![NFC]);
    assert_eq!(app.cloud.content(NFC).unwrap(), b"the same text, and more");
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread")]
async fn a_name_accented_differently_with_another_content_is_a_conflict() {
    let app = App::new().await;
    app.cloud.put(NFC, b"the server's");
    app.write(NFD, b"the local one, longer");

    let id = app.add_mirror().await;

    assert_eq!(app.conflicts(&id).len(), 1);
    assert_eq!(app.read(NFD), b"the local one, longer");
    assert_eq!(app.cloud.content(NFC).unwrap(), b"the server's");
}

/// A file the server holds under the decomposed name (sent by an earlier
/// version) keeps it: edited, renamed or deleted here, it is that file.
#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_the_server_has_under_the_decomposed_name_keeps_it() {
    let mut app = App::new().await;
    let folder = "e\u{301}te\u{301}";
    app.cloud.put(&format!("{folder}/{NFD}"), b"one");
    app.cloud.put("other.txt", b"other");
    let id = app.add_mirror().await;

    app.write(&format!("{folder}/{NFC}"), b"edited here");
    watcher_settles().await;
    app.sync(&id).await;
    assert_eq!(app.cloud.names(), vec![format!("{folder}/{NFD}"), "other.txt".to_string()]);
    assert_eq!(app.cloud.content(&format!("{folder}/{NFD}")).unwrap(), b"edited here");

    // Found by the full sync alone: the app was closed.
    app.manager.shutdown().await;
    app.write(&format!("{folder}/new.txt"), b"new");
    app.relaunch().await;
    app.sync(&id).await;
    assert!(app.cloud.content(&format!("{folder}/new.txt")).is_some(), "{:?}", app.cloud.names());
    assert_eq!(app.cloud.names().len(), 3);

    tokio::time::sleep(Duration::from_secs(1)).await;
    std::fs::remove_dir_all(app.dir().join(folder)).unwrap();
    watcher_settles().await;
    app.sync(&id).await;
    assert_eq!(app.cloud.names(), vec!["other.txt"]);
}

/// A new file gets the composed name on the server, as from any other
/// system.
#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread")]
async fn a_new_file_is_sent_once_under_the_composed_name() {
    let (app, id) = synced().await;

    app.write(NFD, b"brand new");
    watcher_settles().await;
    app.sync(&id).await;
    app.sync(&id).await;

    assert_eq!(app.cloud.writes(), vec![format!("upload {NFC}")]);
}

// --------------------------------------- links inside the sync folder

/// A link back to the folder itself (an endless tree), one to a folder of
/// the drive (everything twice), one to a file elsewhere: none is sent.
#[tokio::test(flavor = "multi_thread")]
async fn links_inside_the_folder_are_not_followed() {
    use std::os::unix::fs::symlink;
    let app = App::new().await;
    app.write("docs/real.txt", b"real");
    let secret = app.root.path().join("elsewhere.txt");
    std::fs::write(&secret, b"not for the cloud").unwrap();
    symlink(app.dir(), app.dir().join("loop")).unwrap();
    symlink(app.dir().join("docs"), app.dir().join("docs-again")).unwrap();
    symlink(&secret, app.dir().join("linked.txt")).unwrap();

    let id = app.add_mirror().await;
    // And one made while the drive runs.
    symlink(app.dir().join("docs"), app.dir().join("live")).unwrap();
    watcher_settles().await;
    app.idle(&id).await;

    assert_eq!(app.cloud.names(), vec!["docs/real.txt"]);
}

/// Files synced through a link by an earlier version: no longer followed is
/// not deleted. And what changes there on the server is not written through
/// the link.
#[tokio::test(flavor = "multi_thread")]
async fn a_synced_folder_replaced_by_a_link_keeps_its_cloud_copy() {
    let (mut app, id) = synced().await;
    app.manager.shutdown().await;
    let moved = app.root.path().join("docs-moved");
    std::fs::rename(app.dir().join("docs"), &moved).unwrap();
    std::os::unix::fs::symlink(&moved, app.dir().join("docs")).unwrap();
    app.cloud.put("docs/c.txt", b"changed on the web");
    app.cloud.put("docs/d.txt", b"new on the web");

    app.relaunch().await;
    app.sync(&id).await;

    assert_eq!(app.cloud.names(), vec!["a.txt", "b.txt", "docs/c.txt", "docs/d.txt"]);
    assert_eq!(app.cloud.writes(), Vec::<String>::new());
    assert_eq!(std::fs::read(moved.join("c.txt")).unwrap(), b"docs/c.txt");
    assert!(!moved.join("d.txt").exists());
}

// ------------------------------------------- the app's own folder

/// The home folder holds `~/.cloudreve`: syncing it would send the sign-in
/// tokens to the server. Same for that folder itself, and one inside it.
#[tokio::test(flavor = "multi_thread")]
async fn a_drive_cannot_hold_the_apps_own_data() {
    let app = App::new().await;
    let data = crate::utils::app_dir::app_data_root().unwrap();
    std::fs::create_dir_all(&data).unwrap();
    let link = app.root.path().join("Shortcut");
    std::os::unix::fs::symlink(&data, &link).unwrap();

    for folder in [data.parent().unwrap().to_path_buf(), data.clone(), data.join("logs"), link] {
        for mode in [DriveMode::FullMirror, DriveMode::OnDemand] {
            let config = drive("Home", &app.cloud.uri(), folder.clone(), mode);
            let err = app.manager.add_drive(config).await.expect_err(&folder.display().to_string());
            assert!(err.to_string().contains("sign-in"), "{}: {err}", folder.display());
        }
    }
    assert!(app.manager.get_drives_info().await.unwrap().is_empty());
}

// ------------------------------------ same name, same size

/// A drive added on a folder that already has files of the same names and
/// sizes: the same ones are adopted, cheaply; one that differs, wherever it
/// does, is a conflict.
#[tokio::test(flavor = "multi_thread")]
async fn files_of_the_same_size_are_compared_before_being_adopted() {
    const BIG: usize = 20 * 1024 * 1024;
    let app = App::new().await;
    let big: Vec<u8> = (0..BIG).map(|i| (i % 251) as u8).collect();
    let mut big_edited = big.clone();
    big_edited[BIG / 2 + 10] ^= 1;
    app.cloud.put("same.txt", b"exactly the same");
    app.cloud.put("other.txt", b"version A");
    app.cloud.put("big-same.bin", &big);
    app.cloud.put("big-other.bin", &big);
    app.write("same.txt", b"exactly the same");
    app.write("other.txt", b"version B");
    app.write("big-same.bin", &big);
    app.write("big-other.bin", &big_edited);

    let id = app.add_mirror().await;

    let mut conflicts = app.conflicts(&id);
    conflicts.sort();
    let expected: Vec<String> =
        ["big-other.bin", "other.txt"].iter().map(|n| app.dir().join(n).to_string_lossy().to_string()).collect();
    assert_eq!(conflicts, expected);
    let row = |name: &str| app.manager.inventory.query_by_path(app.dir().join(name).to_str().unwrap()).unwrap().unwrap();
    assert_eq!(row("same.txt").etag, app.cloud.etag("same.txt"));
    assert_eq!(row("big-same.bin").etag, app.cloud.etag("big-same.bin"));
    assert_eq!(app.read("other.txt"), b"version B");
    assert_eq!(app.cloud.writes(), Vec::<String>::new());
    assert!(app.cloud.bytes_served() < 2 * 1024 * 1024, "downloaded {} bytes to compare", app.cloud.bytes_served());
}

// ------------------------------- deleted on the web while the app was closed

#[tokio::test(flavor = "multi_thread")]
async fn a_file_deleted_on_the_web_while_the_app_was_closed_is_kept_and_not_sent_back() {
    let (mut app, id) = synced().await;
    app.manager.shutdown().await;
    app.cloud.remove("a.txt");
    app.cloud.remove("b.txt");
    app.write("b.txt", b"changed here before anyone knew");

    app.relaunch().await;
    for _ in 0..3 {
        app.sync(&id).await;
    }

    assert_eq!(app.read("a.txt"), b"a.txt");
    assert_eq!(app.cloud.content("a.txt"), None, "sent back");
    assert_eq!(app.cloud.content("b.txt").unwrap(), b"changed here before anyone knew", "local work was lost");

    // Changed later on, it is a new file.
    tokio::time::sleep(Duration::from_secs(1)).await;
    app.write("a.txt", b"I need this one after all");
    watcher_settles().await;
    app.idle(&id).await;
    assert_eq!(app.cloud.content("a.txt").unwrap(), b"I need this one after all");
    assert!(app.conflicts(&id).is_empty());
}

/// Restored from the server's trash: synced again as if nothing happened.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_comes_back_on_the_server_is_synced_again() {
    let (app, id) = synced().await;
    app.cloud.remove("a.txt");
    app.sync(&id).await;

    app.cloud.put("a.txt", b"another version");
    app.sync(&id).await;
    assert_eq!(app.read("a.txt"), b"another version");

    app.cloud.remove("a.txt");
    app.sync(&id).await;
    std::fs::remove_file(app.dir().join("a.txt")).unwrap();
    watcher_settles().await;
    app.sync(&id).await;
    assert!(!app.dir().join("a.txt").exists());
    assert_eq!(app.cloud.writes(), Vec::<String>::new());
}

// ------------------------------------------------ a pause survives a restart

#[tokio::test(flavor = "multi_thread")]
async fn a_paused_mirror_drive_is_still_paused_after_a_restart() {
    let (mut app, id) = synced().await;
    app.manager.pause_drive(&id).await.unwrap();

    app.relaunch().await;
    app.cloud.put("later.txt", b"added meanwhile");
    app.write("mine.txt", b"written while paused");
    app.manager.start_sync(&id).await.unwrap();
    watcher_settles().await;

    let info = app.info(&id).await;
    assert!(info.paused);
    assert!(matches!(info.status, DriveInfoStatus::Paused), "{:?}", info.status);
    let summary = app.manager.get_status_summary(None).await.unwrap();
    assert_eq!(summary.paused_drives, vec![id.clone()]);
    assert!(summary.mount_errors.is_empty(), "paused is not a problem: {:?}", summary.mount_errors);
    assert!(!app.dir().join("later.txt").exists(), "synced while paused");
    assert_eq!(app.cloud.writes(), Vec::<String>::new());

    app.manager.resume_drive(&id).await.unwrap();
    let later = app.dir().join("later.txt");
    until("the drive to catch up", || later.exists() && app.cloud.content("mine.txt").is_some()).await;

    app.relaunch().await;
    let info = app.info(&id).await;
    assert!(!matches!(info.status, DriveInfoStatus::Paused), "{:?}", info.status);
    assert!(!info.paused, "resumed, then paused again by the restart");
}

/// Not mounted at launch, but its unsent changes still count: removing the
/// drive warns about them. Mounted once resumed.
#[tokio::test(flavor = "multi_thread")]
async fn a_paused_on_demand_drive_is_still_paused_after_a_restart() {
    let mut app = App::new().await;
    app.manager.install_vfs_mount_hook_for_tests(MountTestHook::new());
    let config = drive("Lazy", &app.cloud.uri(), app.dir(), DriveMode::OnDemand);
    let id = app.manager.add_drive(config).await.unwrap();
    app.manager.pause_drive(&id).await.unwrap();

    app.manager.shutdown().await;
    app.manager = launch(app.root.path()).await;
    let hook = MountTestHook::new();
    app.manager.install_vfs_mount_hook_for_tests(hook.clone());
    app.manager.load().await.unwrap();

    assert!(app.info(&id).await.paused);
    assert_eq!(hook.mount_count(), 0, "mounted although paused");
    assert!(app.manager.get_drive(&id).await.unwrap().vfs.lock().await.is_some(), "its unsent changes are not counted");

    app.manager.resume_drive(&id).await.unwrap();
    assert_eq!(hook.mount_count(), 1);
    assert!(!app.info(&id).await.paused);
    app.manager.remove_drive(&id).await.unwrap();
}

/// Saved again while its previous version is being sent: that save goes up
/// too, instead of being taken for the version just sent.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_saved_during_its_upload_is_sent_again() {
    let (app, id) = synced().await;
    let mount = app.manager.get_drive(&id).await.unwrap();
    *mount.fs_watcher_for_tests().lock().await = None;
    app.cloud.delay_uploads(Duration::from_secs(3));
    let path = app.write("notes.txt", b"version 1");
    mount.task_queue.enqueue(crate::tasks::TaskPayload::upload(&path)).await.unwrap();

    tokio::time::sleep(Duration::from_millis(1500)).await;
    app.write("notes.txt", b"version 2");
    app.idle(&id).await;
    app.sync(&id).await;

    assert_eq!(app.cloud.content("notes.txt").unwrap(), b"version 2");
    assert!(app.conflicts(&id).is_empty());
}

/// The comparison gets an error page instead of the file: that says nothing
/// about the file, so no conflict; a later sync settles it.
#[tokio::test(flavor = "multi_thread")]
async fn an_error_page_met_while_comparing_is_not_a_conflict() {
    let app = App::new().await;
    app.cloud.put("same.txt", b"exactly the same");
    app.cloud.expire_links(true);
    app.write("same.txt", b"exactly the same");
    let id = app.add_mirror().await;
    assert!(app.conflicts(&id).is_empty());

    app.cloud.expire_links(false);
    app.sync(&id).await;

    let path = app.dir().join("same.txt");
    let row = app.manager.inventory.query_by_path(path.to_str().unwrap()).unwrap().expect("tracked");
    assert_eq!(row.etag, app.cloud.etag("same.txt"));
}

// ------------------------------------------- an upload cut short

fn has(app: &App, name: &str, content: &[u8]) -> bool {
    app.cloud.content(name).as_deref() == Some(content)
}

/// The server lists a file from the moment its upload starts, and goes on
/// for hours after it was cut. That is no reason to leave it unsent.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_cut_by_a_pause_is_sent_when_the_drive_resumes() {
    let (app, id) = synced().await;
    app.cloud.stall_uploads(true);
    app.write("new.txt", b"written here");
    app.write("a.txt", b"edited here");
    until("both uploads to start", || app.cloud.uploading().len() == 2).await;

    app.manager.pause_drive(&id).await.unwrap();
    app.cloud.stall_uploads(false);
    assert_eq!(app.cloud.uploading().len(), 2, "precondition: listed as being uploaded");
    app.manager.resume_drive(&id).await.unwrap();

    until("both files to be sent", || has(&app, "new.txt", b"written here") && has(&app, "a.txt", b"edited here")).await;
    app.sync(&id).await;
    let mut writes = app.cloud.writes();
    writes.sort();
    assert_eq!(writes, vec!["upload a.txt", "upload new.txt"], "sent once");
    assert_eq!(app.cloud.uploading(), Vec::<String>::new(), "left unfinished on the server");
    assert!(app.conflicts(&id).is_empty());
}

/// The connection is lost mid-upload: giving the upload up on the server
/// fails too, and so does the next attempt. Sent once it is back.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_cut_by_the_network_is_sent_once_it_is_back() {
    let (app, id) = synced().await;
    let mount = app.manager.get_drive(&id).await.unwrap();
    *mount.fs_watcher_for_tests().lock().await = None;
    app.cloud.cut_uploads(true);
    app.write("new.txt", b"written here");
    app.write("a.txt", b"edited here");
    app.sync(&id).await;
    app.sync(&id).await;
    assert_eq!(app.cloud.uploading().len(), 2, "precondition: listed as being uploaded");
    assert_eq!(app.cloud.writes(), Vec::<String>::new());

    app.cloud.cut_uploads(false);
    app.sync(&id).await;

    assert!(has(&app, "new.txt", b"written here"), "{:?}", app.cloud.content("new.txt"));
    assert!(has(&app, "a.txt", b"edited here"), "{:?}", app.cloud.content("a.txt"));
    assert_eq!(app.cloud.uploading(), Vec::<String>::new());
    assert!(app.conflicts(&id).is_empty());
}

/// Another computer's unfinished upload is not ours to take over.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_another_computer_is_uploading_is_left_alone() {
    let (app, id) = synced().await;
    let mount = app.manager.get_drive(&id).await.unwrap();
    *mount.fs_watcher_for_tests().lock().await = None;
    app.cloud.start_upload("theirs.txt", 1000);
    app.write("theirs.txt", b"a file of the same name");

    app.sync(&id).await;

    assert_eq!(app.cloud.uploading(), vec!["theirs.txt"]);
    assert_eq!(app.cloud.writes(), Vec::<String>::new());
    assert_eq!(app.read("theirs.txt"), b"a file of the same name");
}

// --------------------- a folder deleted on the web during a full sync

impl App {
    /// What the app does when told that `rel` changed on the server.
    async fn server_event(&self, id: &str, rel: &str) {
        let mount = self.manager.get_drive(id).await.unwrap();
        mount
            .command_tx
            .send(MountCommand::Sync {
                local_paths: vec![self.dir().join(rel)],
                mode: crate::drive::sync::SyncMode::RemoteChanged,
                user_initiated: false,
            })
            .unwrap();
    }
}

/// The files of the folder wait in the queue, behind long downloads, when a
/// full sync finds them gone from the server.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_sync_does_not_keep_the_files_of_a_folder_being_deleted() {
    let (app, id) = synced().await;
    app.cloud.delay_downloads(Duration::from_secs(4));
    for name in ["long-1.bin", "long-2.bin"] {
        app.cloud.put(name, b"takes both places of the queue");
        app.server_event(&id, name).await;
    }
    let mount = app.manager.get_drive(&id).await.unwrap();
    until("the queue to be busy", || mount.task_queue.inflight_count() == 2).await;
    app.cloud.remove("docs/c.txt");
    app.server_event(&id, "docs").await;
    let file = app.dir().join("docs/c.txt");
    let queued = || mount.task_queue.list_active_tasks().unwrap().iter().any(|t| Path::new(&t.local_path) == file);
    until("the deleted file to be queued", queued).await;

    app.sync(&id).await;

    assert!(!file.exists(), "kept although it was deleted on the web while the app was listening");
    assert_eq!(app.read("a.txt"), b"a.txt");
    assert_eq!(app.cloud.writes(), Vec::<String>::new());
}

/// The server's event comes while the full sync is running: it waits for
/// the sync to end, which must not settle the file in its place.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_sync_leaves_a_file_to_the_event_that_waits_for_it() {
    let (app, id) = synced().await;
    let mount = app.manager.get_drive(&id).await.unwrap();
    let running = mount.sync_lock.lock().await;
    app.cloud.remove("docs/c.txt");
    app.server_event(&id, "docs").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    crate::drive::sync::full_sync(&mount, &app.dir(), BASE).await.unwrap();
    drop(running);

    let file = app.dir().join("docs/c.txt");
    until("the file to be deleted here too", || !file.exists()).await;

    // Nothing is left pending: one deleted unnoticed later on is kept.
    app.cloud.remove("a.txt");
    app.sync(&id).await;
    app.sync(&id).await;
    assert_eq!(app.read("a.txt"), b"a.txt");
    let row = app.manager.inventory.query_by_path(app.dir().join("a.txt").to_str().unwrap()).unwrap();
    assert!(row.expect("tracked").is_gone_from_server());
}

impl App {
    /// `name` as a version before this one left it: its upload cut short,
    /// and the unfinished file the server listed taken for the synced one.
    async fn adopted_from_an_unfinished_upload(&self, id: &str, name: &str, content: &[u8], etag: &str) {
        self.cloud.stall_uploads(true);
        let path = self.write(name, content);
        until("the upload to start", || self.cloud.uploading().contains(&name.to_string())).await;
        let mount = self.manager.get_drive(id).await.unwrap();
        mount.task_queue.cancel_by_path(&path).await.unwrap();
        self.cloud.stall_uploads(false);
        let row = crate::inventory::MetadataEntry::new(uuid::Uuid::parse_str(id).unwrap(), path.to_str().unwrap(), false)
            .with_etag(etag)
            .with_size(content.len() as i64)
            .with_local_mtime(crate::inventory::local_mtime_secs(&path));
        self.manager.inventory.upsert(&row).unwrap();
    }
}

/// Such a file is sent, whether the server still lists the unfinished
/// upload or has dropped it.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_taken_for_synced_while_its_upload_was_unfinished_is_sent() {
    for expired in [false, true] {
        for etag in ["", "an-unfinished-version"] {
            let what = format!("expired: {expired}, etag: {etag:?}");
            let (app, id) = synced().await;
            app.adopted_from_an_unfinished_upload(&id, "photo.raw", b"only here", etag).await;
            if expired {
                app.cloud.expire_uploads();
            }

            app.sync(&id).await;
            app.sync(&id).await;

            assert_eq!(app.cloud.content("photo.raw").as_deref(), Some(b"only here".as_slice()), "{what}");
            assert_eq!(app.read("photo.raw"), b"only here", "{what}");
            assert!(app.conflicts(&id).is_empty(), "{what}");
        }
    }
}

/// Nor is it deleted here when told that the server no longer has it.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_never_fully_sent_is_not_deleted_with_its_unfinished_upload() {
    let (app, id) = synced().await;
    app.adopted_from_an_unfinished_upload(&id, "photo.raw", b"only here", "").await;
    app.cloud.expire_uploads();

    app.server_event(&id, "photo.raw").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    app.idle(&id).await;

    assert_eq!(app.read("photo.raw"), b"only here");
}
