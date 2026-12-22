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
