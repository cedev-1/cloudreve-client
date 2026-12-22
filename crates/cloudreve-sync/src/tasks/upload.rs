use std::{path::PathBuf, str::FromStr, sync::Arc, time::SystemTime};

use crate::events::SummaryNotifier;
use crate::utils::toast::queue_conflict_toast;
use crate::{
    drive::utils::{crosses_symlink, local_path_to_cr_uri},
    inventory::{ConflictState, FileMetadata, InventoryDb, MetadataEntry, NEVER_SYNCED_ETAG},
    tasks::queue::QueuedTask,
    uploader::{ProgressCallback, ProgressUpdate, UploadParams, Uploader, UploaderConfig},
};
use anyhow::{Context, Result};
use bytes::Bytes;
use cloudreve_api::{
    ApiError, Client,
    api::ExplorerApi,
    error::ErrorCode,
    models::explorer::{CreateFileService, FileResponse, FileUpdateService, file_type, metadata::UPLOAD_SESSION_ID},
};
use dashmap::DashMap;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use uuid::Uuid;

use super::types::TaskProgress;
use super::untracked;

/// The server refused because a file already has this name.
fn is_name_taken(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<ApiError>(),
            Some(ApiError::ApiError { code, .. }) if *code == ErrorCode::ObjectExisted as i32
        )
    })
}

pub struct InMemoryProgressReporter {
    task_id: String,
    progress_map: Arc<DashMap<String, TaskProgress>>,
    notifier: Arc<SummaryNotifier>,
}

impl InMemoryProgressReporter {
    pub fn new(
        task_id: String,
        progress_map: Arc<DashMap<String, TaskProgress>>,
        notifier: Arc<SummaryNotifier>,
    ) -> Self {
        Self { task_id, progress_map, notifier }
    }
}

impl ProgressCallback for InMemoryProgressReporter {
    fn on_progress(&self, update: ProgressUpdate) {
        if let Some(mut entry) = self.progress_map.get_mut(&self.task_id) {
            entry.update_from_progress(&update);
            drop(entry);
            self.notifier.notify_throttled();
        }
    }
}

/// Simple local file metadata — replaces CrPlaceholder on macOS/Linux.
struct LocalFileInfo {
    pub exists: bool,
    pub is_directory: bool,
    pub file_size: u64,
    pub last_modified: Option<SystemTime>,
}

impl LocalFileInfo {
    fn from_path(path: &PathBuf) -> Self {
        match std::fs::metadata(path) {
            Ok(meta) => Self {
                exists: true,
                is_directory: meta.is_dir(),
                file_size: meta.len(),
                last_modified: meta.modified().ok(),
            },
            Err(_) => Self {
                exists: false,
                is_directory: false,
                file_size: 0,
                last_modified: None,
            },
        }
    }
}

pub struct UploadTask<'a> {
    inventory: Arc<InventoryDb>,
    cr_client: Arc<Client>,
    drive_id: &'a str,
    sync_path: PathBuf,
    remote_base: String,
    task: &'a QueuedTask,
    local_info: Option<LocalFileInfo>,
    inventory_meta: Option<FileMetadata>,
    cancel_token: CancellationToken,
    progress_map: Arc<DashMap<String, TaskProgress>>,
    notifier: Arc<SummaryNotifier>,
}

impl<'a> UploadTask<'a> {
    pub fn new(
        inventory: Arc<InventoryDb>,
        cr_client: Arc<Client>,
        drive_id: &'a str,
        task: &'a QueuedTask,
        sync_path: PathBuf,
        remote_base: String,
        progress_map: Arc<DashMap<String, TaskProgress>>,
        notifier: Arc<SummaryNotifier>,
    ) -> Self {
        Self {
            inventory,
            cr_client,
            drive_id,
            local_info: None,
            inventory_meta: None,
            task,
            sync_path,
            remote_base,
            cancel_token: CancellationToken::new(),
            progress_map,
            notifier,
        }
    }

    #[allow(dead_code)]
    pub fn with_cancel_token(mut self, token: CancellationToken) -> Self {
        self.cancel_token = token;
        self
    }

    pub async fn execute(&mut self) -> Result<()> {
        let local_info = LocalFileInfo::from_path(&self.task.payload.local_path);

        if !local_info.exists {
            info!(target: "tasks::upload", task_id = %self.task.task_id, path = %self.task.payload.local_path_display(), "Local file does not exist, skipping");
            return Ok(());
        }

        if crosses_symlink(&self.sync_path, &self.task.payload.local_path) {
            info!(target: "tasks::upload", task_id = %self.task.task_id, path = %self.task.payload.local_path_display(), "Skipping upload: behind a symbolic link");
            return Ok(());
        }

        let is_directory = local_info.is_directory;
        let file_size = local_info.file_size;
        self.local_info = Some(local_info);

        let path_str = self.task.payload.local_path.to_str().context("invalid path")?;
        self.inventory_meta = self.inventory.query_by_path(path_str).context("failed to query inventory")?;

        // Deleted on the server, then changed here: a new file, with no
        // version there to replace.
        if self.inventory_meta.as_ref().is_some_and(|m| m.is_gone_from_server()) {
            self.inventory_meta = None;
        }

        // An upload of this very file was cut short, and the row says it is
        // synced and unchanged: it was made from the unfinished file the
        // server listed meanwhile (earlier versions did that). There is no
        // version there to replace.
        let placeholder_row = self
            .inventory_meta
            .as_ref()
            .is_some_and(|m| m.conflict_state.is_none() && !m.is_locally_modified(&self.task.payload.local_path));
        if placeholder_row && self.inventory.has_upload_session(path_str)? {
            self.inventory_meta = None;
        }

        // Whatever queued this upload (a save, a task left from before): while
        // the user has not picked a version, neither may replace the other.
        let unresolved = self
            .inventory_meta
            .as_ref()
            .is_some_and(|m| matches!(m.conflict_state, Some(ConflictState::Pending)));
        if unresolved && !self.task.payload.force_override {
            info!(target: "tasks::upload", task_id = %self.task.task_id, path = %self.task.payload.local_path_display(), "Skipping upload: file has an unresolved conflict");
            return Ok(());
        }
        // Saved again right after the user picked the server's version, which
        // is not here yet: two different files once more.
        if self.previous_version() == NEVER_SYNCED_ETAG && !self.task.payload.force_override {
            warn!(target: "tasks::upload", task_id = %self.task.task_id, path = %self.task.payload.local_path_display(), "Conflict detected: edited while the server version is being fetched");
            self.inventory.mark_as_conflicted(path_str, Some(ConflictState::Pending))?;
            queue_conflict_toast(self.drive_id, &self.task.payload.local_path);
            return Ok(());
        }

        let upload_res = match (
            is_directory,
            file_size == 0 && !self.task.payload.force_override,
            self.inventory_meta.is_none(),
        ) {
            (true, _, _) => self.create_empty_file_or_folder().await,
            (false, true, true) => self.create_empty_file_or_folder().await,
            (false, true, false) => self.clear_file_content().await,
            (false, false, _) => self.upload_file_with_uploader().await,
        };

        // The name is taken by a file this computer never saw: not this
        // upload's to replace.
        let name_taken = upload_res.as_ref().is_err_and(is_name_taken);
        if name_taken && self.inventory_meta.is_none() && !self.task.payload.force_override {
            return self.settle_untracked(upload_res).await;
        }

        self.handle_error(upload_res).await
    }

    /// Adopts the server's file if it is this one (an upload that landed
    /// without its answer), else leaves the choice to the user.
    async fn settle_untracked(&mut self, refused: Result<()>) -> Result<()> {
        let local_path = self.task.payload.local_path.clone();
        let uri = local_path_to_cr_uri(local_path.clone(), self.sync_path.clone(), self.remote_base.clone())
            .context("failed to compute remote URI")?
            .to_string();
        let remote = self.remote_info(uri.clone()).await?;
        let uploading = remote.metadata.as_ref().is_some_and(|m| m.contains_key(UPLOAD_SESSION_ID));
        if remote.file_type == file_type::FOLDER || uploading {
            return refused;
        }
        let same = untracked::is_same_file(&self.cr_client, &local_path, &uri, &remote).await?;
        let drive = Uuid::from_str(self.drive_id).context("invalid drive_id")?;
        untracked::track(&self.inventory, drive, &local_path, &remote, same)?;
        if !same {
            warn!(target: "tasks::upload", task_id = %self.task.task_id, path = %local_path.display(), "Conflict detected: the server has another file under this name");
            queue_conflict_toast(self.drive_id, &local_path);
        }
        Ok(())
    }

    async fn remote_info(&self, uri: String) -> Result<FileResponse> {
        self.cr_client
            .get_file_info(&cloudreve_api::models::explorer::GetFileInfoService {
                uri: Some(uri),
                id: None,
                extended: None,
                folder_summary: None,
            })
            .await
            .context("failed to get remote file info")
    }

    async fn handle_error(&mut self, r: Result<()>) -> Result<()> {
        match r {
            Ok(()) => Ok(()),
            Err(e) => {
                let is_conflict_error = e.chain().any(|cause| {
                    if let Some(api_err) = cause.downcast_ref::<ApiError>() {
                        matches!(
                            api_err,
                            ApiError::ApiError { code, .. }
                                if *code == ErrorCode::StaleVersion as i32
                                || *code == ErrorCode::ObjectExisted as i32
                        )
                    } else {
                        false
                    }
                });

                if is_conflict_error {
                    warn!(target: "tasks::upload", task_id = %self.task.task_id, path = %self.task.payload.local_path_display(), "Conflict detected");

                    let path_str = self.task.payload.local_path.to_str().unwrap_or_default();
                    if let Err(mark_err) = self.inventory.mark_as_conflicted(path_str, Some(ConflictState::Pending)) {
                        warn!(target: "tasks::upload", error = ?mark_err, "Failed to mark conflict");
                    }

                    queue_conflict_toast(self.drive_id, &self.task.payload.local_path);
                }

                Err(e)
            }
        }
    }

    /// The server version this upload replaces, checked by the server; empty
    /// for a new file, or when the user chose to override the server's.
    fn previous_version(&self) -> String {
        match &self.inventory_meta {
            Some(meta) if !matches!(meta.conflict_state, Some(ConflictState::Override)) => meta.etag.clone(),
            _ => String::new(),
        }
    }

    async fn clear_file_content(&mut self) -> Result<()> {
        info!(target: "tasks::upload", task_id = %self.task.task_id, path = %self.task.payload.local_path_display(), "Clearing file content");
        let uri = local_path_to_cr_uri(
            self.task.payload.local_path.clone(),
            self.sync_path.clone(),
            self.remote_base.clone(),
        ).context("failed to compute remote URI")?.to_string();
        let previous = Some(self.previous_version()).filter(|v| !v.is_empty());
        let res = self.cr_client.update_file(&FileUpdateService { uri, previous }, Bytes::new()).await;
        match res {
            Ok(file) => self.file_uploaded(&file),
            Err(e) => Err(e.into()),
        }
    }

    async fn upload_file_with_uploader(&mut self) -> Result<()> {
        let local_info = self.local_info.as_ref()
            .ok_or_else(|| anyhow::anyhow!("local file info not available — file may have been deleted before upload started"))?;
        let file_size = local_info.file_size;
        let last_modified = local_info.last_modified;
        let is_new_file = self.inventory_meta.is_none();

        info!(target: "tasks::upload", task_id = %self.task.task_id, path = %self.task.payload.local_path_display(), size = file_size, "Starting upload");

        let uri = local_path_to_cr_uri(
            self.task.payload.local_path.clone(),
            self.sync_path.clone(),
            self.remote_base.clone(),
        ).context("failed to compute remote URI")?.to_string();

        let previous_version = self.previous_version();

        let params = UploadParams {
            local_path: self.task.payload.local_path.clone(),
            remote_uri: uri,
            file_size,
            mime_type: None,
            last_modified: last_modified
                .and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
                .map(|d| d.as_millis() as i64),
            overwrite: !is_new_file || self.task.payload.force_override,
            previous_version,
            task_id: self.task.task_id.clone(),
            drive_id: self.drive_id.to_string(),
        };

        let config = UploaderConfig::default();
        let uploader = Uploader::new(self.cr_client.clone(), self.inventory.clone(), config)
            .with_cancel_token(self.cancel_token.clone());
        let progress = InMemoryProgressReporter::new(
            self.task.task_id.clone(),
            Arc::clone(&self.progress_map),
            Arc::clone(&self.notifier),
        );

        uploader.upload(params, progress).await.context("upload failed")?;

        self.finalize_upload().await
    }

    async fn finalize_upload(&mut self) -> Result<()> {
        let uri = local_path_to_cr_uri(
            self.task.payload.local_path.clone(),
            self.sync_path.clone(),
            self.remote_base.clone(),
        ).context("failed to compute remote URI")?.to_string();

        let file_info = self.remote_info(uri).await.context("upload done, but not confirmed")?;
        self.file_uploaded(&file_info)
    }

    async fn create_empty_file_or_folder(&mut self) -> Result<()> {
        info!(target: "tasks::upload", task_id = %self.task.task_id, path = %self.task.payload.local_path_display(), "Creating empty file/folder");
        let is_directory = self.local_info.as_ref().map(|i| i.is_directory).unwrap_or(false);
        let uri = local_path_to_cr_uri(
            self.task.payload.local_path.clone(),
            self.sync_path.clone(),
            self.remote_base.clone(),
        ).context("failed to compute remote URI")?.to_string();

        let res = self.cr_client.create_file(&CreateFileService {
            uri,
            file_type: if is_directory { "folder".to_string() } else { "file".to_string() },
            err_on_conflict: Some(!is_directory),
            metadata: None,
        }).await;

        match res {
            Ok(file) => self.file_uploaded(&file),
            Err(e) => Err(e.into()),
        }
    }

    fn file_uploaded(&mut self, file: &FileResponse) -> Result<()> {
        info!(target: "tasks::upload", task_id = %self.task.task_id, path = %self.task.payload.local_path_display(), "File uploaded");

        // Update inventory with remote file info
        let drive_id = Uuid::from_str(self.drive_id).context("invalid drive_id")?;
        let local_path_str = self.task.payload.local_path.to_str().unwrap_or_default().to_string();
        let is_folder = file.file_type == file_type::FOLDER;

        let parse_ts = |s: &str| -> i64 {
            chrono::DateTime::parse_from_rfc3339(s)
                .map(|dt| dt.timestamp())
                .unwrap_or(0)
        };
        // The time read before the upload, not now: a save made meanwhile was
        // not (all) sent, and must still show as a change.
        let sent_mtime = self
            .local_info
            .as_ref()
            .and_then(|info| info.last_modified)
            .and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
            .map(|d| d.as_secs() as i64);
        let entry = MetadataEntry::new(drive_id, local_path_str, is_folder)
            .with_created_at(parse_ts(&file.created_at))
            .with_updated_at(parse_ts(&file.updated_at))
            .with_etag(file.primary_entity.clone().unwrap_or_default())
            .with_size(file.size)
            .with_local_mtime(sent_mtime);
        self.inventory.upsert(&entry).context("failed to update inventory")?;
        // The server has the file: whatever attempt was still on record is over.
        self.inventory.batch_delete_upload_session_by_path(&[entry.local_path.as_str()])?;

        Ok(())
    }
}
