use crate::drive::event_blocker::EventBlocker;
use crate::drive::ignore::IgnoreMatcher;
use crate::drive::sync_root::{self, SyncRootGone};
use crate::events::SummaryNotifier;
use crate::inventory::{InventoryDb, NewTaskRecord, TaskRecord, TaskStatus, TaskUpdate};
use crate::tasks::download::DownloadTask;
use crate::tasks::remote_ops::RemoteOps;
use crate::tasks::types::{TaskKind, TaskPayload, TaskProgress};
use crate::tasks::upload::UploadTask;
use anyhow::{Context, Result, anyhow};
use cloudreve_api::{ApiError, Client};
use dashmap::DashMap;
use serde_json::Value;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use tokio::sync::{
    Mutex, Notify, Semaphore,
    mpsc::{self, UnboundedReceiver, UnboundedSender},
};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct TaskQueueConfig {
    pub max_concurrent: usize,
}

impl Default for TaskQueueConfig {
    fn default() -> Self {
        Self { max_concurrent: 2 }
    }
}

const MAX_NETWORK_RETRIES: u32 = 5;

/// What a parked task keeps of its `custom_state` when it is replayed: all
/// of it but the offline bookkeeping. Clearing the whole state used to be
/// harmless (only that bookkeeping lived there); a `Move` task's source and
/// a download's expected etag live there too, and a rename replayed without
/// its source could only become an upload of a second copy.
fn without_offline_flags(state: Option<&Value>) -> Option<Value> {
    let mut state = state?.clone();
    if let Some(map) = state.as_object_mut() {
        map.remove("offline_waiting");
        map.remove("network_retries");
        if map.is_empty() {
            return None;
        }
    }
    Some(state)
}

/// `custom_state` of a failed download: the server lists the file but no
/// longer has its content. Only a new version can change that.
const CONTENT_MISSING_KEY: &str = "content_missing";
/// `custom_state` of a failed download: how many times in a row this version
/// failed for a reason that can pass (an error page, a cut transfer, an
/// expired link, a full disk).
const FAILURES_KEY: &str = "failures";

/// What a download that failed for good (this time) remembers for the syncs
/// to come: see `retry_delay_secs`.
fn failed_download_state(state: Option<&Value>, err: &anyhow::Error) -> Value {
    let mut state = without_offline_flags(state).filter(Value::is_object).unwrap_or_else(|| serde_json::json!({}));
    // 40081, "Entity not exist".
    let missing = err
        .chain()
        .any(|cause| matches!(cause.downcast_ref::<ApiError>(), Some(ApiError::BatchError { .. })));
    if missing {
        state[CONTENT_MISSING_KEY] = Value::Bool(true);
    } else {
        state[FAILURES_KEY] = serde_json::json!(failures(Some(&state)) + 1);
    }
    state
}

fn failures(state: Option<&Value>) -> u64 {
    state.and_then(|s| s.get(FAILURES_KEY)).and_then(Value::as_u64).unwrap_or(0)
}

/// How long after failing `failures` times in a row a download may be tried
/// again: at the next sync the first time, then after 10 minutes, 20, ... up
/// to 6 hours, so a lasting problem does not fill the task list every five
/// minutes.
fn retry_delay_secs(failures: u64) -> i64 {
    match failures {
        0 | 1 => 0,
        n => (600i64 << (n - 2).min(6)).min(6 * 3600),
    }
}

/// Whether a replayed task touches an ignored path: its own, or the source
/// of a move.
fn task_is_ignored(record: &TaskRecord, ignore: &IgnoreMatcher) -> bool {
    ignore.is_match(&record.local_path)
        || crate::tasks::move_from_state(record.custom_state.as_ref()).is_some_and(|from| ignore.is_match(&from))
}

pub(crate) fn is_network_error(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause.downcast_ref::<reqwest::Error>().is_some()
            || cause.downcast_ref::<std::io::Error>().is_some_and(|e| {
                matches!(
                    e.kind(),
                    std::io::ErrorKind::ConnectionRefused
                        | std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::ConnectionAborted
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::NotConnected
                )
            })
    })
}

/// One task counted as running. Given back on drop: a cancelled task is
/// aborted at any await, and must not stay counted for good.
struct InflightGuard(Arc<TaskQueue>);

impl InflightGuard {
    fn new(queue: &Arc<TaskQueue>) -> Self {
        queue.inflight.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(queue))
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.inflight.fetch_sub(1, Ordering::SeqCst);
        self.0.idle_notify.notify_waiters();
    }
}

pub struct TaskQueue {
    pub drive_id: String,
    pub cr_client: Arc<Client>,
    pub inventory: Arc<InventoryDb>,
    pub sync_path: PathBuf,
    pub remote_base: String,
    pub event_blocker: EventBlocker,
    pub max_file_size_mb: u64,
    config: TaskQueueConfig,
    semaphore: Arc<Semaphore>,
    command_tx: UnboundedSender<QueueCommand>,
    dispatcher_handle: Mutex<Option<JoinHandle<()>>>,
    inflight: AtomicUsize,
    idle_notify: Notify,
    shutting_down: AtomicBool,
    cancel_requested: AtomicBool,
    progress: Arc<DashMap<String, TaskProgress>>,
    notifier: Arc<SummaryNotifier>,
    task_handles: DashMap<String, JoinHandle<()>>,
    /// Maps task_id to local_path for running tasks, used for path-based cancellation
    task_paths: DashMap<String, String>,
    /// The drive's ignore rules, kept in step by `Mount::update_ignore_patterns`:
    /// a move's follow-up uploads (`RemoteOps::move_to`) must skip junk files
    /// like every other upload.
    ignore: std::sync::RwLock<IgnoreMatcher>,
    /// The drive's "delete and rename in the cloud too" switch, kept in step
    /// by `Mount::set_propagate_deletes`. Read by every delete or move when
    /// it runs, so one queued while it was on, then replayed after it was
    /// turned off (reconnection, next launch), touches nothing.
    propagate_deletes: AtomicBool,
    /// The folder the drive was synced in (`drive::sync_root::root_id`), 0
    /// when not known: the saved one until the drive starts, a task can be
    /// queued before that (a conflict resolved while paused). See
    /// `check_sync_root`.
    sync_root_id: AtomicU64,
    /// Whether the previous run's tasks were replayed (once per queue).
    leftovers_resumed: AtomicBool,
}

impl TaskQueue {
    /// `resume_on_start`: whether to replay Pending/Running tasks left in
    /// the inventory from a previous run (`resume_incomplete_tasks`).
    /// `false` for an on-demand drive (phase 4, D2) — the least-invasive
    /// seam for that: this is the queue's only constructor and its only
    /// caller (`Mount::new`), so a plain bool threaded straight through
    /// avoids a second constructor or a wrapper type just to skip one
    /// internal call. There is no local mirror for a stale on-demand task
    /// to apply to, and the queue otherwise stays inert for that mode (no
    /// fs watcher, no full sync ever enqueues into it either).
    pub async fn new(
        drive_id: impl Into<String>,
        cr_client: Arc<Client>,
        inventory: Arc<InventoryDb>,
        config: TaskQueueConfig,
        sync_path: PathBuf,
        remote_base: String,
        event_blocker: EventBlocker,
        max_file_size_mb: u64,
        notifier: Arc<SummaryNotifier>,
        ignore: &IgnoreMatcher,
        resume_on_start: bool,
        propagate_deletes: bool,
        sync_root_id: Option<u64>,
    ) -> Arc<Self> {
        let drive_id = drive_id.into();
        let max_concurrent = config.max_concurrent.max(1);
        let sanitized_config = TaskQueueConfig { max_concurrent };

        let (command_tx, command_rx) = mpsc::unbounded_channel();
        let queue = Arc::new(Self {
            drive_id,
            inventory,
            cr_client,
            sync_path,
            remote_base,
            event_blocker,
            max_file_size_mb,
            config: sanitized_config,
            semaphore: Arc::new(Semaphore::new(max_concurrent)),
            command_tx,
            dispatcher_handle: Mutex::new(None),
            inflight: AtomicUsize::new(0),
            idle_notify: Notify::new(),
            shutting_down: AtomicBool::new(false),
            cancel_requested: AtomicBool::new(false),
            progress: Arc::new(DashMap::new()),
            notifier,
            task_handles: DashMap::new(),
            task_paths: DashMap::new(),
            ignore: std::sync::RwLock::new(ignore.clone()),
            propagate_deletes: AtomicBool::new(propagate_deletes),
            sync_root_id: AtomicU64::new(sync_root_id.unwrap_or(0)),
            leftovers_resumed: AtomicBool::new(false),
        });

        queue.spawn_dispatcher(command_rx).await;
        if resume_on_start
            && let Err(err) = queue.resume_leftover_tasks(ignore).await
        {
            warn!(
                target: "tasks::queue",
                drive = %queue.drive_id,
                error = %format_args!("{err:#}"),
                "Failed to resume pending tasks from inventory"
            );
        }
        queue
    }

    /// `resume_incomplete_tasks`, once: when the queue is built, or when the
    /// drive comes up later (its folder was missing at launch).
    pub async fn resume_leftover_tasks(self: &Arc<Self>, ignore: &IgnoreMatcher) -> Result<()> {
        if self.leftovers_resumed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.resume_incomplete_tasks(ignore).await
    }

    /// See the `sync_root_id` field.
    pub fn set_sync_root_id(&self, id: Option<u64>) {
        self.sync_root_id.store(id.unwrap_or(0), Ordering::SeqCst);
    }

    /// The disk can be unplugged between two tasks, before anything else
    /// notices: a download would then create the folder again on the system
    /// disk. Reported as a connection error, so the task is parked and
    /// replayed once the folder is back.
    fn check_sync_root(&self) -> Result<()> {
        let gone = || -> Result<()> {
            Err(std::io::Error::from(std::io::ErrorKind::NotConnected))
                .with_context(|| format!("Sync folder is not reachable: {}", self.sync_path.display()))
        };
        if !self.sync_path.is_dir() {
            return gone();
        }
        let known = Some(self.sync_root_id.load(Ordering::SeqCst)).filter(|id| *id != 0);
        match sync_root::check(&self.sync_path, known, &self.inventory, &self.drive_id) {
            Err(err) if err.downcast_ref::<SyncRootGone>().is_some() => gone(),
            checked => checked,
        }
    }

    /// See the `ignore` field.
    /// See the `propagate_deletes` field. Turning it off also drops the
    /// deletes and moves still queued: they would only be skipped when
    /// they run, and the next full sync handles those paths the old way.
    pub fn set_propagate_deletes(&self, enabled: bool) {
        self.propagate_deletes.store(enabled, Ordering::SeqCst);
        if enabled {
            return;
        }
        let active = match self.inventory.list_tasks(Some(&self.drive_id), Some(&[TaskStatus::Pending, TaskStatus::Running])) {
            Ok(active) => active,
            Err(err) => {
                warn!(target: "tasks::queue", drive = %self.drive_id, error = %format_args!("{err:#}"), "Failed to list queued deletes and moves");
                return;
            }
        };
        for task in active {
            if !matches!(TaskKind::from_str(&task.task_type), Some(TaskKind::Delete | TaskKind::Move)) {
                continue;
            }
            let update = TaskUpdate { status: Some(TaskStatus::Cancelled), ..Default::default() };
            if let Err(err) = self.inventory.update_task(&task.id, update) {
                warn!(target: "tasks::queue", drive = %self.drive_id, task_id = %task.id, error = %format_args!("{err:#}"), "Failed to drop a queued delete or move");
            }
        }
        self.notifier.notify();
    }

    pub fn set_ignore_matcher(&self, matcher: IgnoreMatcher) {
        *self.ignore.write().expect("TaskQueue ignore lock poisoned") = matcher;
    }

    pub fn max_concurrent(&self) -> usize {
        self.config.max_concurrent
    }

    pub fn drive_id(&self) -> &str {
        &self.drive_id
    }

    pub async fn enqueue(&self, mut payload: TaskPayload) -> Result<String> {
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(anyhow!("task queue is shutting down"));
        }

        // A download whose content the server no longer has, for this exact
        // remote version (same etag), will fail again: don't re-enqueue it on
        // every sync. A new etag (remote file changed) makes it eligible
        // again, and force_override (explicit user action) always bypasses
        // this. One that failed for a reason that can pass is tried again,
        // less and less often (`retry_delay_secs`).
        if payload.kind == TaskKind::Download && !payload.force_override {
            if let Some(etag) = payload
                .custom_state
                .as_ref()
                .and_then(|s| s.get("remote_etag"))
                .and_then(|v| v.as_str())
                .map(str::to_string)
            {
                let latest = self.inventory.latest_task_for_path(
                    &self.drive_id,
                    payload.kind.as_str(),
                    &payload.local_path_display(),
                )?;
                if let Some(prev) = latest {
                    let prev_etag = prev
                        .custom_state
                        .as_ref()
                        .and_then(|s| s.get("remote_etag"))
                        .and_then(|v| v.as_str());
                    if prev.status == TaskStatus::Failed && prev_etag == Some(etag.as_str()) {
                        let state = prev.custom_state.as_ref();
                        let missing = state.is_some_and(|s| s.get(CONTENT_MISSING_KEY).is_some());
                        let failed = failures(state);
                        let waited = chrono::Utc::now().timestamp() - prev.updated_at;
                        if missing || waited < retry_delay_secs(failed) {
                            debug!(
                                target: "tasks::queue",
                                drive = %self.drive_id,
                                path = %payload.local_path_display(),
                                etag = %etag,
                                missing,
                                failed,
                                "Skipping download: already failed for this remote version"
                            );
                            return Ok(prev.id);
                        }
                        if let Some(state) = payload.custom_state.as_mut() {
                            state[FAILURES_KEY] = serde_json::json!(failed);
                        }
                    }
                }
            }
        }

        let task_id = payload
            .task_id
            .clone()
            .unwrap_or_else(|| Uuid::new_v4().to_string());

        let mut record = NewTaskRecord::new(
            task_id.clone(),
            self.drive_id.clone(),
            payload.kind.as_str().to_string(),
            payload.local_path_display(),
        )
        .with_priority(payload.priority);

        match (payload.total_bytes, payload.processed_bytes) {
            (Some(total), Some(processed)) => {
                record = record.with_totals(total, processed);
            }
            (Some(total), None) => {
                record = record.with_totals(total, 0);
            }
            (None, Some(processed)) => {
                record = record.with_totals(0, processed);
            }
            _ => {}
        }

        if let Some(state) = payload.custom_state.clone() {
            record = record.with_custom_state(state);
        }

        let inserted = self
            .inventory
            .insert_task_if_not_exist(&record)
            .with_context(|| format!("Failed to persist task {}", task_id))?;

        if !inserted {
            tracing::trace!(
                target: "tasks::queue",
                task_id = %task_id,
                path = %payload.local_path_display(),
                kind = %payload.kind.as_str(),
                "Task already exists, skipping enqueue"
            );
            return Ok(task_id);
        }

        let payload = payload.with_task_id(task_id.clone());
        self.dispatch_task(task_id.clone(), payload)?;
        self.notifier.notify();
        Ok(task_id)
    }

    pub fn notifier(&self) -> &Arc<SummaryNotifier> {
        &self.notifier
    }

    pub fn list_active_tasks(&self) -> Result<Vec<TaskRecord>> {
        self.inventory.list_tasks(
            Some(&self.drive_id),
            Some(&[TaskStatus::Pending, TaskStatus::Running]),
        )
    }

    pub async fn ongoing_progress(&self) -> Vec<TaskProgress> {
        self.progress
            .iter()
            .map(|entry| entry.value().clone())
            .collect()
    }

    fn dispatch_task(&self, task_id: String, payload: TaskPayload) -> Result<()> {
        let command = QueueCommand::Enqueue(QueuedTask { task_id, payload });
        self.command_tx
            .send(command)
            .context("Task dispatcher closed")?;
        Ok(())
    }

    pub async fn persist_progress(
        &self,
        task_id: &str,
        progress: f64,
        processed_bytes: Option<i64>,
        total_bytes: Option<i64>,
        custom_state: Option<Value>,
    ) -> Result<()> {
        let clamped = progress.clamp(0.0, 1.0);
        if let Some(mut entry) = self.progress.get_mut(task_id) {
            entry.update(clamped, processed_bytes, total_bytes, custom_state);
            Ok(())
        } else {
            Err(anyhow!("No progress entry for task {}", task_id))
        }
    }

    pub fn inflight_count(&self) -> usize {
        self.inflight.load(Ordering::SeqCst)
    }

    pub async fn shutdown(&self) {
        if self.shutting_down.swap(true, Ordering::SeqCst) {
            return;
        }

        self.cancel_requested.store(true, Ordering::SeqCst);

        if let Err(err) = self.command_tx.send(QueueCommand::Shutdown) {
            warn!(target: "tasks::queue", error = %format_args!("{err:#}"), "Task queue dispatcher already closed");
        }

        if let Some(handle) = self.dispatcher_handle.lock().await.take() {
            handle.abort();
        }

        self.cancel_running_tasks().await;
        self.task_handles.clear();
        self.task_paths.clear();
        self.progress.clear();
    }

    /// Re-enqueue all pending tasks that are waiting for network reconnection.
    /// Clears the `offline_waiting` flag and dispatches them for execution.
    /// Called when the SSE connection is restored.
    ///
    /// Parked tasks outlive the process, so this list can contain paths queued
    /// by an older version that had no ignore rules — or paths the user has
    /// excluded since. They are cancelled rather than skipped: a skipped task
    /// keeps its `offline_waiting` flag and comes back at every reconnection.
    pub fn re_enqueue_offline_tasks(&self, ignore: &IgnoreMatcher) -> Result<usize> {
        let records = self.inventory.list_tasks(
            Some(&self.drive_id),
            Some(&[TaskStatus::Pending]),
        )?;

        let mut count = 0;
        for record in records {
            let is_offline = record.custom_state
                .as_ref()
                .and_then(|s| s.get("offline_waiting"))
                .and_then(|v| v.as_bool())
                .unwrap_or(false);

            if !is_offline {
                continue;
            }

            if task_is_ignored(&record, ignore) {
                info!(
                    target: "tasks::queue",
                    drive = %self.drive_id,
                    task_id = %record.id,
                    path = %record.local_path,
                    "Cancelling parked task: its path is now ignored"
                );
                if let Err(err) = self.inventory.update_task(
                    &record.id,
                    TaskUpdate {
                        status: Some(TaskStatus::Cancelled),
                        custom_state: Some(None),
                        ..Default::default()
                    },
                ) {
                    warn!(
                        target: "tasks::queue",
                        drive = %self.drive_id,
                        task_id = %record.id,
                        error = ?err,
                        "Failed to cancel parked task for an ignored path"
                    );
                }
                continue;
            }

            info!(
                target: "tasks::queue",
                drive = %self.drive_id,
                task_id = %record.id,
                path = %record.local_path,
                "Re-enqueuing offline-waiting task"
            );

            if let Err(err) = self.inventory.update_task(
                &record.id,
                TaskUpdate {
                    custom_state: Some(without_offline_flags(record.custom_state.as_ref())),
                    ..Default::default()
                },
            ) {
                warn!(
                    target: "tasks::queue",
                    drive = %self.drive_id,
                    task_id = %record.id,
                    error = ?err,
                    "Failed to clear offline-waiting flag; skipping re-enqueue"
                );
                continue;
            }

            let payload = match Self::payload_from_record(&record) {
                Ok(p) => p,
                Err(err) => {
                    warn!(target: "tasks::queue", task_id = %record.id, error = %format_args!("{err:#}"), "Failed to build payload");
                    continue;
                }
            };

            if let Err(err) = self.dispatch_task(record.id.clone(), payload) {
                warn!(
                    target: "tasks::queue",
                    drive = %self.drive_id,
                    task_id = %record.id,
                    error = ?err,
                    "Failed to dispatch offline-waiting task"
                );
                continue;
            }
            count += 1;
        }

        if count > 0 {
            info!(
                target: "tasks::queue",
                drive = %self.drive_id,
                count = count,
                "Re-enqueued offline-waiting tasks"
            );
            self.notifier.notify();
        }

        Ok(count)
    }

    /// Mark all pending and running tasks as offline-waiting.
    /// This cancels any currently running tasks and updates their custom_state
    /// so the UI shows "Waiting for connection...".
    /// Called when the heartbeat detects the connection is lost.
    pub async fn force_offline_waiting(&self) -> Result<usize> {
        // Cancel any currently running tasks
        self.cancel_running_tasks().await;

        let records = self.inventory.list_tasks(
            Some(&self.drive_id),
            Some(&[TaskStatus::Pending, TaskStatus::Running]),
        )?;

        let mut count = 0;
        for record in records {
            let mut custom_state = record.custom_state.unwrap_or_default();
            custom_state["offline_waiting"] = serde_json::Value::Bool(true);

            let update = TaskUpdate {
                status: Some(TaskStatus::Pending),
                custom_state: Some(Some(custom_state)),
                ..Default::default()
            };

            if let Err(e) = self.inventory.update_task(&record.id, update) {
                warn!(
                    target: "tasks::queue",
                    drive = %self.drive_id,
                    task_id = %record.id,
                    error = ?e,
                    "Failed to mark task as offline waiting"
                );
            } else {
                count += 1;
            }
        }

        if count > 0 {
            info!(
                target: "tasks::queue",
                drive = %self.drive_id,
                count = count,
                "Marked tasks as offline waiting"
            );
            self.notifier.notify();
        }

        Ok(count)
    }

    /// Cancel all tasks for a given path or its descendants.
    /// This will:
    /// 1. Mark pending tasks in inventory as cancelled
    /// 2. Abort running tasks that match the path
    /// 3. Tasks in the channel queue will check their status upon scheduling and exit early
    ///
    /// Returns the number of tasks that were cancelled.
    pub async fn cancel_by_path(&self, path: impl AsRef<std::path::Path>) -> Result<usize> {
        let path_str = path.as_ref().to_string_lossy().to_string();

        info!(
            target: "tasks::queue",
            drive = %self.drive_id,
            path = %path_str,
            "Cancelling tasks by path"
        );

        // 1. Cancel pending tasks in inventory (this also marks running tasks as cancelled)
        let cancelled_ids = self
            .inventory
            .cancel_tasks_by_path(&self.drive_id, &path_str)
            .context("Failed to cancel tasks in inventory")?;

        let cancelled_count = cancelled_ids.len();

        // 2. Abort running task handles that match the path
        let tasks_to_abort: Vec<String> = self
            .task_paths
            .iter()
            .filter(|entry| {
                let task_path = entry.value();
                task_path == &path_str
                    || task_path.starts_with(&format!("{}{}", path_str, std::path::MAIN_SEPARATOR))
            })
            .map(|entry| entry.key().clone())
            .collect();

        for task_id in tasks_to_abort {
            if let Some((_, handle)) = self.task_handles.remove(&task_id) {
                handle.abort();
                debug!(
                    target: "tasks::queue",
                    drive = %self.drive_id,
                    task_id = %task_id,
                    "Aborted running task"
                );
            }
            self.task_paths.remove(&task_id);
            self.progress.remove(&task_id);
        }

        if cancelled_count > 0 {
            info!(
                target: "tasks::queue",
                drive = %self.drive_id,
                path = %path_str,
                count = cancelled_count,
                "Cancelled tasks by path"
            );
            self.notifier.notify();
        }

        Ok(cancelled_count)
    }

    /// Cancel all running and pending tasks without shutting down the queue.
    /// Used when pausing a drive — the queue stays alive for later resume.
    pub async fn cancel_all(&self) {
        // Abort running task handles
        self.cancel_running_tasks().await;

        // Cancel pending tasks in the DB
        if let Err(e) = self.inventory.cancel_all_active_tasks(&self.drive_id) {
            warn!(target: "tasks::queue", error = %format_args!("{e:#}"), "Failed to cancel active tasks in inventory");
        }

        self.notifier.notify();
        info!(target: "tasks::queue", drive = %self.drive_id, "All tasks cancelled (drive paused)");
    }

    async fn spawn_dispatcher(self: &Arc<Self>, command_rx: UnboundedReceiver<QueueCommand>) {
        let queue = Arc::clone(self);
        let handle = tokio::spawn(async move {
            queue.run_dispatch_loop(command_rx).await;
        });
        *self.dispatcher_handle.lock().await = Some(handle);
    }

    async fn run_dispatch_loop(self: Arc<Self>, mut command_rx: UnboundedReceiver<QueueCommand>) {
        info!(
            target: "tasks::queue",
            drive = %self.drive_id,
            concurrency = self.config.max_concurrent,
            "Task queue dispatcher started"
        );

        while let Some(command) = command_rx.recv().await {
            match command {
                QueueCommand::Enqueue(task) => {
                    self.launch_task(task).await;
                }
                QueueCommand::Shutdown => {
                    debug!(
                        target: "tasks::queue",
                        drive = %self.drive_id,
                        "Task queue dispatcher shutting down"
                    );
                    break;
                }
            }
        }

        info!(
            target: "tasks::queue",
            drive = %self.drive_id,
            "Task queue dispatcher stopped"
        );
    }

    async fn launch_task(self: &Arc<Self>, task: QueuedTask) {
        let permit = match self.semaphore.clone().acquire_owned().await {
            Ok(permit) => permit,
            Err(err) => {
                error!(
                    target: "tasks::queue",
                    drive = %self.drive_id,
                    error = %format_args!("{err:#}"),
                    "Failed to acquire semaphore permit"
                );
                if let Err(update_err) = self.inventory.update_task(
                    &task.task_id,
                    TaskUpdate {
                        status: Some(TaskStatus::Failed),
                        error: Some(Some("Failed to schedule task".to_string())),
                        ..Default::default()
                    },
                ) {
                    warn!(
                        target: "tasks::queue",
                        drive = %self.drive_id,
                        error = %update_err,
                        "Failed to persist scheduling failure"
                    );
                }
                return;
            }
        };

        let inflight = InflightGuard::new(self);
        let queue_for_execute = Arc::clone(self);
        let queue_for_notify = Arc::clone(self);
        let task_id = task.task_id.clone();
        let handle_task_id = task_id.clone();

        let handle = tokio::spawn(async move {
            // Catch panics from task execution so the queue never leaks
            // permits/counters and the task doesn't stay "Running" forever.
            let result = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(
                queue_for_execute.execute_task(task),
            ))
            .await;

            if result.is_err() {
                error!(
                    target: "tasks::queue",
                    drive = %queue_for_notify.drive_id,
                    task_id = %handle_task_id,
                    "Task panicked during execution"
                );
                if let Err(update_err) = queue_for_notify.inventory.update_task(
                    &handle_task_id,
                    TaskUpdate {
                        status: Some(TaskStatus::Failed),
                        error: Some(Some("Task panicked during execution".to_string())),
                        ..Default::default()
                    },
                ) {
                    warn!(
                        target: "tasks::queue",
                        drive = %queue_for_notify.drive_id,
                        task_id = %handle_task_id,
                        error = %update_err,
                        "Failed to persist panic failure state"
                    );
                }
                queue_for_notify.cleanup_task_entry(&handle_task_id).await;
                queue_for_notify.notifier.notify();
            }

            drop(permit);
            drop(inflight);
            queue_for_notify.task_handles.remove(&handle_task_id);
        });

        self.task_handles.insert(task_id, handle);
    }

    async fn execute_task(self: Arc<Self>, task: QueuedTask) {
        // Check if task was cancelled while in the channel queue
        match self.inventory.get_task_status(&task.task_id) {
            Ok(Some(TaskStatus::Cancelled)) => {
                debug!(
                    target: "tasks::queue",
                    drive = %self.drive_id,
                    task_id = %task.task_id,
                    "Task was cancelled before execution, skipping"
                );
                return;
            }
            Ok(Some(status)) if !status.is_active() => {
                debug!(
                    target: "tasks::queue",
                    drive = %self.drive_id,
                    task_id = %task.task_id,
                    status = ?status,
                    "Task is no longer active, skipping"
                );
                return;
            }
            Err(err) => {
                warn!(
                    target: "tasks::queue",
                    drive = %self.drive_id,
                    task_id = %task.task_id,
                    error = %format_args!("{err:#}"),
                    "Failed to check task status, proceeding with execution"
                );
            }
            _ => {}
        }

        if let Err(err) = self.inventory.update_task(
            &task.task_id,
            TaskUpdate {
                status: Some(TaskStatus::Running),
                ..Default::default()
            },
        ) {
            error!(
                target: "tasks::queue",
                drive = %self.drive_id,
                task_id = %task.task_id,
                error = %format_args!("{err:#}"),
                "Failed to mark task as running"
            );
            return;
        }
        self.notifier.notify();

        // Register task path for path-based cancellation
        self.task_paths
            .insert(task.task_id.clone(), task.payload.local_path_display());

        self.register_progress_entry(&task).await;

        match self.run_placeholder_task(&task).await {
            Ok(TaskRunState::Completed) => {
                if let Err(err) = self.inventory.update_task(
                    &task.task_id,
                    TaskUpdate {
                        status: Some(TaskStatus::Completed),
                        ..Default::default()
                    },
                ) {
                    warn!(
                        target: "tasks::queue",
                        drive = %self.drive_id,
                        task_id = %task.task_id,
                        error = %format_args!("{err:#}"),
                        "Failed to mark task as completed"
                    );
                }
                self.notifier.notify();
            }
            Ok(TaskRunState::Cancelled) => {
                if let Err(err) = self.inventory.update_task(
                    &task.task_id,
                    TaskUpdate {
                        status: Some(TaskStatus::Cancelled),
                        ..Default::default()
                    },
                ) {
                    warn!(
                        target: "tasks::queue",
                        drive = %self.drive_id,
                        task_id = %task.task_id,
                        error = %format_args!("{err:#}"),
                        "Failed to mark task as cancelled"
                    );
                }
                self.cleanup_task_entry(&task.task_id).await;
                self.notifier.notify();
                return;
            }
            Err(err) => {
                error!(
                    target: "tasks::queue",
                    drive = %self.drive_id,
                    task_id = %task.task_id,
                    error = ?err,
                    "Task execution failed"
                );

                if is_network_error(&err) {
                    let retry_count = task.payload.custom_state
                        .as_ref()
                        .and_then(|s| s.get("network_retries"))
                        .and_then(|v| v.as_u64())
                        .unwrap_or(0) as u32;

                    if retry_count < MAX_NETWORK_RETRIES {
                        warn!(
                            target: "tasks::queue",
                            drive = %self.drive_id,
                            task_id = %task.task_id,
                            retry = retry_count + 1,
                            "Network error, marking task as offline-waiting"
                        );
                        if let Err(update_err) = self.inventory.update_task(
                            &task.task_id,
                            TaskUpdate {
                                status: Some(TaskStatus::Pending),
                                // Merged, not replaced: a move's source
                                // must survive being parked.
                                custom_state: Some(Some({
                                    let mut state = task.payload.custom_state.clone()
                                        .filter(Value::is_object)
                                        .unwrap_or_else(|| serde_json::json!({}));
                                    state["network_retries"] = serde_json::json!(retry_count + 1);
                                    state["offline_waiting"] = serde_json::json!(true);
                                    state
                                })),
                                ..Default::default()
                            },
                        ) {
                            warn!(
                                target: "tasks::queue",
                                drive = %self.drive_id,
                                task_id = %task.task_id,
                                error = %update_err,
                                "Failed to persist pending state for retry"
                            );
                        }
                        self.cleanup_task_entry(&task.task_id).await;
                        self.notifier.notify();
                        return;
                    }
                }

                if let Err(update_err) = self.inventory.update_task(
                    &task.task_id,
                    TaskUpdate {
                        status: Some(TaskStatus::Failed),
                        error: Some(Some(format!("{:?}", err))),
                        custom_state: (task.payload.kind == TaskKind::Download)
                            .then(|| Some(failed_download_state(task.payload.custom_state.as_ref(), &err))),
                        ..Default::default()
                    },
                ) {
                    warn!(
                        target: "tasks::queue",
                        drive = %self.drive_id,
                        task_id = %task.task_id,
                        error = %update_err,
                        "Failed to persist task failure state"
                    );
                }
                self.cleanup_task_entry(&task.task_id).await;
                self.notifier.notify();
                return;
            }
        }

        self.cleanup_task_entry(&task.task_id).await;
    }

    async fn run_placeholder_task(&self, task: &QueuedTask) -> Result<TaskRunState> {
        info!(
            target: "tasks::queue",
            drive = %self.drive_id,
            task_id = %task.task_id,
            kind = task.payload.kind.as_str(),
            path = %task.payload.local_path_display(),
            "Executing task"
        );

        self.check_sync_root()?;
        match &task.payload.kind {
            TaskKind::Upload => {
                let mut task_executor = UploadTask::new(
                    self.inventory.clone(),
                    self.cr_client.clone(),
                    self.drive_id.as_str(),
                    &task,
                    self.sync_path.clone(),
                    self.remote_base.clone(),
                    Arc::clone(&self.progress),
                    Arc::clone(&self.notifier),
                );

                task_executor.execute().await?;
            }
            TaskKind::Download => {
                let mut task_executor = DownloadTask::new(
                    self.inventory.clone(),
                    self.cr_client.clone(),
                    self.drive_id.as_str(),
                    &task,
                    self.sync_path.clone(),
                    self.remote_base.clone(),
                    Arc::clone(&self.progress),
                    Arc::clone(&self.notifier),
                    self.max_file_size_mb,
                );

                task_executor.execute().await?;
            }
            TaskKind::Delete | TaskKind::Move => {
                let ops = RemoteOps {
                    inventory: self.inventory.clone(),
                    cr_client: self.cr_client.clone(),
                    drive_id: self.drive_id.as_str(),
                    sync_path: self.sync_path.clone(),
                    remote_base: self.remote_base.clone(),
                    ignore: self.ignore.read().expect("TaskQueue ignore lock poisoned").clone(),
                    max_file_size_mb: self.max_file_size_mb,
                    propagate: self.propagate_deletes.load(Ordering::SeqCst),
                };
                let follow_ups = match task.payload.kind {
                    TaskKind::Delete => ops.delete(&task.payload.local_path).await?,
                    _ => {
                        let from = task.payload.move_from().context("move task without a source")?;
                        ops.move_to(&from, &task.payload.local_path).await?
                    }
                };
                for follow_up in follow_ups {
                    self.enqueue(follow_up).await?;
                }
            }
        }

        // for step in 0..PLACEHOLDER_STEPS {
        //     if self.cancel_requested.load(Ordering::SeqCst) {
        //         return Ok(TaskRunState::Cancelled);
        //     }
        //     sleep(Duration::from_millis(250)).await;
        //     let progress = (step + 1) as f64 / PLACEHOLDER_STEPS as f64;
        //     let direction = match task.payload.kind {
        //         TaskKind::Upload => "upload",
        //         TaskKind::Download => "download",
        //     };
        //     let state = json!({
        //         "step": step + 1,
        //         "total_steps": PLACEHOLDER_STEPS,
        //         "local_path": task.payload.local_path_display(),
        //         "kind": direction,
        //     });
        //     if let Err(err) = self
        //         .persist_progress(
        //             &task.task_id,
        //             progress,
        //             task.payload.processed_bytes,
        //             task.payload.total_bytes,
        //             Some(state),
        //         )
        //         .await
        //     {
        //         warn!(
        //             target: "tasks::queue",
        //             drive = %self.drive_id,
        //             task_id = %task.task_id,
        //             error = %format_args!("{err:#}"),
        //             "Failed to persist placeholder progress"
        //         );
        //     }
        // }

        Ok(TaskRunState::Completed)
    }

    #[allow(dead_code)]
    async fn wait_for_idle(&self) {
        while self.inflight.load(Ordering::SeqCst) > 0 {
            self.idle_notify.notified().await;
        }
    }

    async fn register_progress_entry(&self, task: &QueuedTask) {
        self.progress.insert(
            task.task_id.clone(),
            TaskProgress::from_payload(&task.task_id, &task.payload),
        );
    }

    #[allow(dead_code)]
    async fn clear_progress_entry(&self, task_id: &str) {
        self.progress.remove(task_id);
    }

    async fn cleanup_task_entry(&self, task_id: &str) {
        self.progress.remove(task_id);
        self.task_paths.remove(task_id);
    }

    /// Replay the tasks the previous run left behind, at startup.
    ///
    /// This is the twin of `re_enqueue_offline_tasks`, one boot earlier: an
    /// upload interrupted by quitting the app comes back through here, before
    /// any reconnection event ever fires. It needs the same filter — a junk
    /// task queued by an older version would otherwise be pushed to the
    /// server at the very next launch. Cancelled, not skipped, so it does not
    /// return at every boot.
    async fn resume_incomplete_tasks(self: &Arc<Self>, ignore: &IgnoreMatcher) -> Result<()> {
        let records = self.inventory.list_tasks(
            Some(&self.drive_id),
            Some(&[TaskStatus::Pending, TaskStatus::Running]),
        )?;

        if records.is_empty() {
            return Ok(());
        }

        let mut resumed = 0usize;
        for record in records {
            if task_is_ignored(&record, ignore) {
                info!(
                    target: "tasks::queue",
                    drive = %self.drive_id,
                    task_id = %record.id,
                    path = %record.local_path,
                    "Cancelling leftover task at startup: its path is now ignored"
                );
                if let Err(err) = self.inventory.update_task(
                    &record.id,
                    TaskUpdate {
                        status: Some(TaskStatus::Cancelled),
                        custom_state: Some(None),
                        ..Default::default()
                    },
                ) {
                    warn!(
                        target: "tasks::queue",
                        drive = %self.drive_id,
                        task_id = %record.id,
                        error = ?err,
                        "Failed to cancel leftover task for an ignored path"
                    );
                }
                continue;
            }

            if record.status == TaskStatus::Running {
                if let Err(err) = self.inventory.update_task(
                    &record.id,
                    TaskUpdate {
                        status: Some(TaskStatus::Pending),
                        ..Default::default()
                    },
                ) {
                    warn!(
                        target: "tasks::queue",
                        drive = %self.drive_id,
                        task_id = %record.id,
                        error = ?err,
                        "Failed to reset task status during resume"
                    );
                    continue;
                }
            }

            let payload = match Self::payload_from_record(&record) {
                Ok(payload) => payload,
                Err(err) => {
                    warn!(
                        target: "tasks::queue",
                        drive = %self.drive_id,
                        task_id = %record.id,
                        error = %format_args!("{err:#}"),
                        "Failed to build payload for resumed task"
                    );
                    continue;
                }
            };

            if let Err(err) = self.dispatch_task(record.id.clone(), payload) {
                warn!(
                    target: "tasks::queue",
                    drive = %self.drive_id,
                    task_id = %record.id,
                    error = ?err,
                    "Failed to dispatch resumed task"
                );
                continue;
            }

            resumed += 1;
        }

        if resumed > 0 {
            info!(
                target: "tasks::queue",
                drive = %self.drive_id,
                count = resumed,
                "Resumed pending tasks from inventory"
            );
        }

        Ok(())
    }

    async fn cancel_running_tasks(&self) {
        let running: Vec<String> = self
            .progress
            .iter()
            .map(|entry| entry.key().clone())
            .collect();

        for task_id in running {
            if let Some((_, handle)) = self.task_handles.remove(&task_id) {
                handle.abort();
            }

            self.progress.remove(&task_id);
            self.task_paths.remove(&task_id);
        }
    }

    fn payload_from_record(record: &TaskRecord) -> Result<TaskPayload> {
        let kind = TaskKind::from_str(&record.task_type)
            .ok_or_else(|| anyhow!("Unknown task type {}", record.task_type))?;

        let mut payload = TaskPayload::new(kind, PathBuf::from(&record.local_path))
            .with_priority(record.priority)
            .with_task_id(record.id.clone());

        let total_bytes = record.total_bytes;
        let processed_bytes = record.processed_bytes;
        if total_bytes != 0 || processed_bytes != 0 {
            payload = payload.with_totals(processed_bytes, total_bytes);
        }

        if let Some(state) = &record.custom_state {
            payload = payload.with_custom_state(state.clone());
        }

        Ok(payload)
    }
}

#[allow(dead_code)]
pub enum TaskRunState {
    Completed,
    Cancelled,
}

enum QueueCommand {
    Enqueue(QueuedTask),
    Shutdown,
}

pub struct QueuedTask {
    pub task_id: String,
    pub payload: TaskPayload,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_download_that_keeps_failing_is_tried_less_and_less_often() {
        let minutes: Vec<i64> = (1..=9).map(|n| retry_delay_secs(n) / 60).collect();
        assert_eq!(minutes, vec![0, 10, 20, 40, 80, 160, 320, 360, 360]);
        assert_eq!(retry_delay_secs(10_000), 21_600);
    }
}
