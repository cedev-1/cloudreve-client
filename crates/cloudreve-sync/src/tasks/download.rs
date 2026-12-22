//! Download task: downloads a remote file to its local path.
//! On macOS/Linux all files are real (no virtual placeholders).

use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use cloudreve_api::{
    Client,
    api::ExplorerApi,
    models::explorer::{FileResponse, file_type, metadata::UPLOAD_SESSION_ID},
};
use dashmap::DashMap;
use futures::StreamExt;
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::{
    drive::utils::{crosses_symlink, is_inside, local_path_to_cr_uri},
    events::SummaryNotifier,
    inventory::{local_mtime_secs, ConflictState, FileMetadata, InventoryDb, MetadataEntry},
    tasks::queue::QueuedTask,
    utils::{disk_space, toast::queue_conflict_toast},
};

use super::types::TaskProgress;
use super::untracked;

/// How long a download may wait for a connection, and for the next byte: a
/// server gone silent fails the task instead of holding its worker forever.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const STALL_TIMEOUT: Duration = Duration::from_secs(60);

pub struct DownloadProgressTracker {
    total_size: u64,
    downloaded_bytes: AtomicU64,
    samples: std::sync::Mutex<Vec<(Instant, u64)>>,
    window_duration: Duration,
}

impl DownloadProgressTracker {
    pub fn new(total_size: u64) -> Self {
        Self {
            total_size,
            downloaded_bytes: AtomicU64::new(0),
            samples: std::sync::Mutex::new(Vec::with_capacity(32)),
            window_duration: Duration::from_secs(10),
        }
    }

    pub fn add_bytes(&self, bytes: u64) {
        self.downloaded_bytes.fetch_add(bytes, Ordering::SeqCst);
    }

    pub fn downloaded(&self) -> u64 {
        self.downloaded_bytes.load(Ordering::SeqCst)
    }

    pub fn create_update(&self) -> DownloadProgressUpdate {
        let downloaded = self.downloaded();
        let now = Instant::now();

        let speed = {
            let mut samples = self.samples.lock().expect("DownloadProgressTracker mutex poisoned — another thread panicked while holding the lock");
            samples.push((now, downloaded));
            let cutoff = now - self.window_duration;
            samples.retain(|(t, _)| *t >= cutoff);
            if let Some((oldest_time, oldest_bytes)) = samples.first() {
                let elapsed = now.duration_since(*oldest_time);
                if elapsed.as_millis() > 0 {
                    let bytes_diff = downloaded.saturating_sub(*oldest_bytes);
                    (bytes_diff as f64 / elapsed.as_secs_f64()) as u64
                } else {
                    0
                }
            } else {
                0
            }
        };

        let progress = if self.total_size > 0 {
            (downloaded as f64 / self.total_size as f64).clamp(0.0, 1.0)
        } else {
            1.0
        };

        let eta_seconds = if speed > 0 && downloaded < self.total_size {
            Some((self.total_size - downloaded) / speed)
        } else {
            None
        };

        DownloadProgressUpdate {
            total_size: self.total_size,
            downloaded,
            progress,
            speed_bytes_per_sec: speed,
            eta_seconds,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DownloadProgressUpdate {
    pub total_size: u64,
    pub downloaded: u64,
    pub progress: f64,
    pub speed_bytes_per_sec: u64,
    pub eta_seconds: Option<u64>,
}

pub struct InMemoryDownloadProgressReporter {
    task_id: String,
    progress_map: Arc<DashMap<String, TaskProgress>>,
    notifier: Arc<SummaryNotifier>,
}

impl InMemoryDownloadProgressReporter {
    pub fn new(
        task_id: String,
        progress_map: Arc<DashMap<String, TaskProgress>>,
        notifier: Arc<SummaryNotifier>,
    ) -> Self {
        Self { task_id, progress_map, notifier }
    }

    pub fn on_progress(&self, update: &DownloadProgressUpdate) {
        if let Some(mut entry) = self.progress_map.get_mut(&self.task_id) {
            entry.progress = update.progress;
            entry.processed_bytes = Some(update.downloaded as i64);
            entry.total_bytes = Some(update.total_size as i64);
            entry.speed_bytes_per_sec = update.speed_bytes_per_sec;
            entry.eta_seconds = update.eta_seconds;
            drop(entry);
            self.notifier.notify_throttled();
        }
    }
}

pub struct DownloadTask<'a> {
    inventory: Arc<InventoryDb>,
    cr_client: Arc<Client>,
    drive_id: &'a str,
    sync_path: PathBuf,
    remote_base: String,
    task: &'a QueuedTask,
    inventory_meta: Option<FileMetadata>,
    remote_file_info: Option<cloudreve_api::models::explorer::FileResponse>,
    cancel_token: CancellationToken,
    progress_map: Arc<DashMap<String, TaskProgress>>,
    notifier: Arc<SummaryNotifier>,
    max_file_size_mb: u64,
}

impl<'a> DownloadTask<'a> {
    pub fn new(
        inventory: Arc<InventoryDb>,
        cr_client: Arc<Client>,
        drive_id: &'a str,
        task: &'a QueuedTask,
        sync_path: PathBuf,
        remote_base: String,
        progress_map: Arc<DashMap<String, TaskProgress>>,
        notifier: Arc<SummaryNotifier>,
        max_file_size_mb: u64,
    ) -> Self {
        Self {
            inventory,
            cr_client,
            drive_id,
            inventory_meta: None,
            remote_file_info: None,
            task,
            sync_path,
            remote_base,
            cancel_token: CancellationToken::new(),
            progress_map,
            notifier,
            max_file_size_mb,
        }
    }

    #[allow(dead_code)]
    pub fn with_cancel_token(mut self, token: CancellationToken) -> Self {
        self.cancel_token = token;
        self
    }

    pub async fn execute(&mut self) -> Result<()> {
        let local_path = &self.task.payload.local_path;

        // Skip directories
        if local_path.is_dir() {
            info!(target: "tasks::download", "Skipping directory: {}", local_path.display());
            return Ok(());
        }

        // Get inventory metadata if available
        let path_str = local_path.to_str().context("invalid path")?;
        self.inventory_meta = self.inventory.query_by_path(path_str).context("failed to query inventory")?;

        self.download_file().await
    }

    async fn download_file(&mut self) -> Result<()> {
        let local_path = self.task.payload.local_path.clone();
        info!(target: "tasks::download", task_id = %self.task.task_id, path = %local_path.display(), "Starting download");

        // Defense in depth, before anything below can write or remove a
        // file: paths built from server data are already checked
        // (`safe_relative_path`), but this is the one place every download
        // passes through, whatever queued it.
        if !is_inside(&self.sync_path, &local_path) {
            anyhow::bail!("refusing to download outside the sync folder: {}", local_path.display());
        }

        // Nor through a link, wherever it leads.
        if crosses_symlink(&self.sync_path, &local_path) {
            info!(target: "tasks::download", task_id = %self.task.task_id, path = %local_path.display(), "Skipping download: a symbolic link is in the way");
            return Ok(());
        }

        // Compute remote URI
        let uri = local_path_to_cr_uri(local_path.clone(), self.sync_path.clone(), self.remote_base.clone())
            .context("failed to compute remote URI")?
            .to_string();

        // Get remote file info
        let file_info = match self.cr_client
            .get_file_info(&cloudreve_api::models::explorer::GetFileInfoService {
                uri: Some(uri.clone()),
                id: None,
                extended: None,
                folder_summary: None,
            })
            .await
        {
            Ok(info) => info,
            Err(cloudreve_api::ApiError::ApiError { code, message: _, .. }) 
                if code == 40016 || code == 404 => {
                // File no longer exists on the server — treat as a remote deletion.
                // Remove the local file if it exists so we stay in sync.
                info!(
                    target: "tasks::download",
                    task_id = %self.task.task_id,
                    path = %local_path.display(),
                    code = code,
                    "Remote file no longer exists, removing local file"
                );
                // Only what the server had and this computer did not change
                // since: a file added here and not uploaded yet, or edited
                // here after the last sync, exists nowhere else — the
                // server deleting its folder is no reason to destroy it.
                let synced_copy = self
                    .inventory_meta
                    .as_ref()
                    .is_some_and(|meta| self.inventory.is_synced_copy(meta, &local_path));
                if local_path.exists() && !local_path.is_dir() && !synced_copy {
                    info!(target: "tasks::download", task_id = %self.task.task_id, path = %local_path.display(), "Keeping a local file the server never had in this state");
                } else if local_path.exists() && !local_path.is_dir() {
                    if let Err(e) = std::fs::remove_file(&local_path) {
                        warn!(
                            target: "tasks::download",
                            task_id = %self.task.task_id,
                            path = %local_path.display(),
                            error = %format_args!("{e:#}"),
                            "Failed to remove local file mirroring remote deletion"
                        );
                    } else {
                        // Forgotten right away, well before the watcher's
                        // event for this removal comes out of its debounce:
                        // a removal with no inventory row is never sent to
                        // the server as a local delete (`drive::propagate`).
                        if let Err(e) = self.inventory.batch_delete_by_path(vec![local_path.to_str().unwrap_or_default()]) {
                            warn!(target: "tasks::download", task_id = %self.task.task_id, error = %format_args!("{e:#}"), "Failed to forget a file deleted on the server");
                        }
                        // A folder deleted on the server goes file by file
                        // (see `perform_sync`'s RemoteChanged arm): the last
                        // file out takes the folders it emptied with it.
                        // `remove_dir` only ever removes an empty folder.
                        let mut dir = local_path.parent();
                        while let Some(d) = dir {
                            if d == self.sync_path || !is_inside(&self.sync_path, d) || std::fs::remove_dir(d).is_err() {
                                break;
                            }
                            dir = d.parent();
                        }
                    }
                }
                return Ok(());
            }
            Err(e) => return Err(anyhow::Error::from(e).context("failed to get remote file info")),
        };

        // A local file never synced from here is in the way: this download
        // must not replace it. Before the size limit, which is about what to
        // transfer (see `tasks::untracked`: at most a few samples).
        if self.inventory_meta.is_none() && !self.task.payload.force_override && local_path.exists() {
            return self.settle_untracked(&local_path, &uri, &file_info).await;
        }

        // Check if the remote file exceeds the drive's size limit
        if self.max_file_size_mb > 0 {
            let max_bytes = self.max_file_size_mb * 1024 * 1024;
            if file_info.size > 0 && (file_info.size as u64) > max_bytes {
                info!(
                    target: "tasks::download",
                    task_id = %self.task.task_id,
                    path = %local_path.display(),
                    size = file_info.size,
                    limit_mb = self.max_file_size_mb,
                    "Skipping download: file exceeds size limit"
                );
                return Ok(());
            }
        }

        // If the local inventory already tracks this exact remote entity (same etag),
        // the file is already in sync — skip the download to avoid a needless
        // re-download that would generate FS events and trigger a re-upload loop.
        // Not when the user picked the server's version of a conflict: the etag
        // says nothing about what the local file holds then.
        if let Some(meta) = self.inventory_meta.as_ref().filter(|_| !self.task.payload.force_override) {
            if let Some(ref remote_etag) = file_info.primary_entity {
                if !meta.etag.is_empty() && meta.etag == *remote_etag {
                    debug!(target: "tasks::download", task_id = %self.task.task_id, path = %local_path.display(), "Local file already matches remote etag, skipping download");
                    return Ok(());
                }
            }
        }

        // Conflict guard: this is the single choke point for every download
        // (SSE, full sync, heartbeat). Never overwrite local changes silently.
        // `force_override` is set when the user explicitly resolved the conflict.
        if !self.task.payload.force_override {
            if let Some(ref meta) = self.inventory_meta {
                if meta.conflict_state.is_some() && local_path.exists() {
                    info!(target: "tasks::download", task_id = %self.task.task_id, path = %local_path.display(), "Skipping download: file has an unresolved conflict");
                    return Ok(());
                }
                if meta.is_locally_modified(&local_path) {
                    warn!(
                        target: "tasks::download",
                        task_id = %self.task.task_id,
                        path = %local_path.display(),
                        "Conflict detected: local file modified while remote also changed"
                    );
                    if let Some(path_str) = local_path.to_str() {
                        if let Err(e) = self.inventory.mark_as_conflicted(path_str, Some(ConflictState::Pending)) {
                            warn!(target: "tasks::download", error = ?e, "Failed to mark conflict");
                        }
                    }
                    queue_conflict_toast(self.drive_id, &local_path);
                    return Ok(());
                }
            }
        }

        let file_size = file_info.size as u64;

        // Never let a mirror of a remote larger than the local volume fill the
        // disk. Failing the task keeps the error visible instead of writing
        // until the machine breaks.
        let available = disk_space::available_space_for(&local_path)
            .context("failed to query available disk space")?;
        if !disk_space::fits_on_volume(file_size, available) {
            anyhow::bail!(
                "not enough disk space for {}: needs {} bytes, {} available (keeping {} bytes reserved)",
                local_path.display(),
                file_size,
                available,
                disk_space::RESERVED_BYTES
            );
        }

        self.remote_file_info = Some(file_info);

        // Get download URL
        let entity = self.remote_file_info.as_ref().and_then(|f| f.primary_entity.clone());
        let download_url = untracked::download_url(&self.cr_client, &uri, entity).await?;

        debug!(target: "tasks::download", task_id = %self.task.task_id, url = %cloudreve_api::redact::redact_url(&download_url), size = file_size, "Got download URL");

        // Create parent directory
        if let Some(parent) = local_path.parent() {
            std::fs::create_dir_all(parent).context("failed to create parent directory")?;
        }

        // Stage the download next to its destination rather than in the system
        // temp dir: a sync folder on another volume (external drive, second SSD,
        // separate /home partition) cannot be reached by a rename from there.
        // The `.cloudreve-part-` prefix keeps the local scan and the FS watcher
        // from mistaking a half-written file for a user change.
        let temp_path = local_path.with_file_name(format!(
            "{}{}",
            crate::drive::utils::PARTIAL_DOWNLOAD_PREFIX,
            self.task.task_id
        ));
        if temp_path.exists() {
            std::fs::remove_file(&temp_path).ok();
        }

        let tracker = Arc::new(DownloadProgressTracker::new(file_size));
        let reporter = InMemoryDownloadProgressReporter::new(
            self.task.task_id.clone(),
            Arc::clone(&self.progress_map),
            Arc::clone(&self.notifier),
        );

        let result = self.download_to_temp(&download_url, &temp_path, tracker.clone(), &reporter).await;

        match result {
            Ok(()) => {
                reporter.on_progress(&tracker.create_update());
                if self.changed_meanwhile(&local_path) {
                    std::fs::remove_file(&temp_path).ok();
                    return self.keep_change_made_meanwhile(&local_path);
                }
                // No event blocking here: the watcher's events for this write
                // reach `perform_sync`, whose inventory check (recorded just
                // below, long before the watcher's 2 s debounce) recognises
                // the file as just downloaded. The time-based block this
                // used also dropped a user's save made within its 5 s, which
                // then waited for the periodic full sync.
                // Atomic move temp → final path
                std::fs::rename(&temp_path, &local_path).context("failed to move downloaded file")?;
                info!(target: "tasks::download", task_id = %self.task.task_id, path = %local_path.display(), "Download complete");
                // Update inventory so 3-way sync knows this file was last synced now
                if let Some(file_info) = &self.remote_file_info {
                    let parse_ts = |s: &str| -> i64 {
                        chrono::DateTime::parse_from_rfc3339(s).map(|dt| dt.timestamp()).unwrap_or(0)
                    };
                    if let Ok(drive_uuid) = Uuid::parse_str(self.drive_id) {
                        let path_str = local_path.to_str().unwrap_or("");
                        let entry = MetadataEntry::new(drive_uuid, path_str, false)
                            .with_created_at(parse_ts(&file_info.created_at))
                            .with_updated_at(parse_ts(&file_info.updated_at))
                            .with_etag(file_info.primary_entity.clone().unwrap_or_default())
                            .with_size(file_info.size)
                            .with_local_mtime(local_mtime_secs(&local_path));
                        if let Err(e) = self.inventory.upsert(&entry) {
                            warn!(target: "tasks::download", task_id = %self.task.task_id, error = %format_args!("{e:#}"), "Failed to update inventory after download");
                        }
                    }
                }
                Ok(())
            }
            Err(e) => {
                std::fs::remove_file(&temp_path).ok();
                Err(e)
            }
        }
    }

    /// The local file was there first: adopts it if it is the server's, else
    /// leaves the choice to the user.
    async fn settle_untracked(&self, local_path: &std::path::Path, uri: &str, remote: &FileResponse) -> Result<()> {
        let uploading = remote.metadata.as_ref().is_some_and(|m| m.contains_key(UPLOAD_SESSION_ID));
        if remote.file_type == file_type::FOLDER || uploading {
            info!(target: "tasks::download", task_id = %self.task.task_id, path = %local_path.display(), uploading, "Skipping download: a local file is in the way");
            return Ok(());
        }
        let same = untracked::is_same_file(&self.cr_client, local_path, uri, remote).await?;
        let drive = Uuid::parse_str(self.drive_id).context("invalid drive_id")?;
        untracked::track(&self.inventory, drive, local_path, remote, same)?;
        if same {
            info!(target: "tasks::download", task_id = %self.task.task_id, path = %local_path.display(), "The local file is the server's: tracked as synced");
        } else {
            warn!(target: "tasks::download", task_id = %self.task.task_id, path = %local_path.display(), "Conflict detected: a local file never synced differs from the server's");
            queue_conflict_toast(self.drive_id, local_path);
        }
        Ok(())
    }

    /// The user created or saved the file while its content was coming in.
    fn changed_meanwhile(&self, local_path: &std::path::Path) -> bool {
        if self.task.payload.force_override {
            return false;
        }
        match &self.inventory_meta {
            Some(meta) => meta.is_locally_modified(local_path),
            None => local_path.exists(),
        }
    }

    fn keep_change_made_meanwhile(&self, local_path: &std::path::Path) -> Result<()> {
        warn!(target: "tasks::download", task_id = %self.task.task_id, path = %local_path.display(), "Conflict detected: local file changed while the server's was being downloaded");
        if self.inventory_meta.is_some() {
            let path_str = local_path.to_str().context("invalid path")?;
            self.inventory.mark_as_conflicted(path_str, Some(ConflictState::Pending))?;
        } else {
            let remote = self.remote_file_info.as_ref().context("remote file info not available")?;
            let drive = Uuid::parse_str(self.drive_id).context("invalid drive_id")?;
            untracked::track(&self.inventory, drive, local_path, remote, false)?;
        }
        queue_conflict_toast(self.drive_id, local_path);
        Ok(())
    }

    async fn download_to_temp(
        &self,
        url: &str,
        temp_path: &PathBuf,
        tracker: Arc<DownloadProgressTracker>,
        reporter: &InMemoryDownloadProgressReporter,
    ) -> Result<()> {
        let client = reqwest::Client::builder()
            .user_agent(crate::USER_AGENT)
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(STALL_TIMEOUT)
            .build()
            .context("failed to build the download client")?;
        let response = client.get(url).send().await.map_err(|e| e.without_url()).context("download request failed")?;

        if !response.status().is_success() {
            anyhow::bail!("Download failed with status: {}", response.status());
        }

        let mut file = tokio::fs::File::create(temp_path).await.context("failed to create temp file")?;
        let mut stream = response.bytes_stream();
        let mut last_report = Instant::now();
        const REPORT_INTERVAL: Duration = Duration::from_millis(200);

        while let Some(chunk_result) = stream.next().await {
            if self.cancel_token.is_cancelled() {
                anyhow::bail!("Download cancelled");
            }
            let chunk = chunk_result.map_err(|e| e.without_url()).context("failed to read download chunk")?;
            file.write_all(&chunk).await.context("failed to write chunk")?;
            tracker.add_bytes(chunk.len() as u64);
            if last_report.elapsed() >= REPORT_INTERVAL {
                reporter.on_progress(&tracker.create_update());
                last_report = Instant::now();
            }
        }

        file.flush().await.context("failed to flush temp file")?;

        // Cloudreve reports an expired link as a 200 with a JSON body, and a
        // proxy may answer with an HTML page: only the byte count tells
        // either (or a cut transfer) from the file.
        let received = tracker.downloaded();
        if received != tracker.total_size {
            anyhow::bail!("the server sent {received} bytes instead of the file's {}", tracker.total_size);
        }
        Ok(())
    }
}
