//! File uploader module for Cloudreve sync
//!
//! This module provides chunked file upload functionality with support for
//! multiple storage providers, encryption, resumable uploads, and progress tracking.

mod chunk;
mod encrypt;
mod error;
mod progress;
mod providers;
mod session;

use anyhow::{Context, Result};
pub use chunk::{ChunkProgress, ChunkUploader};
pub use error::{UploadError, UploadResult};
pub use progress::{ProgressCallback, ProgressUpdate};
pub use session::UploadSession;

use cloudreve_api::{Client as CrClient, api::ExplorerApi};
use reqwest::Client as HttpClient;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

/// The persistence hooks the uploader needs for resumable sessions.
/// `cloudreve-sync` backs this with `InventoryDb`; `cloudreve-vfs` uses
/// `NoSessionStore` (drafts are the persistence there).
///
/// Note: all three methods are required to keep the uploader's resume/cleanup
/// behavior unchanged — `get_upload_session_by_path` (session resume) and
/// `insert_upload_session` (session creation) are called on the same store as
/// `delete_upload_session` (session cleanup).
pub trait SessionStore: Send + Sync {
    fn get_upload_session_by_path(&self, path: &str) -> Result<Option<UploadSession>>;
    fn insert_upload_session(&self, session: &UploadSession) -> Result<()>;
    fn delete_upload_session(&self, id: &str) -> Result<()>;
}

/// A no-op `SessionStore` for callers that do not persist upload sessions
/// (e.g. `cloudreve-vfs`, where drafts are the persistence layer).
pub struct NoSessionStore;

impl SessionStore for NoSessionStore {
    fn get_upload_session_by_path(&self, _path: &str) -> Result<Option<UploadSession>> {
        Ok(None)
    }

    fn insert_upload_session(&self, _session: &UploadSession) -> Result<()> {
        Ok(())
    }

    fn delete_upload_session(&self, _id: &str) -> Result<()> {
        Ok(())
    }
}

/// Configuration for the uploader
#[derive(Debug, Clone)]
pub struct UploaderConfig {
    /// Maximum number of retry attempts per chunk
    pub max_retries: u32,
    /// Base delay between retries (exponential backoff)
    pub retry_base_delay: Duration,
    /// Maximum delay between retries
    pub retry_max_delay: Duration,
    /// Time allowed to connect to a storage provider
    pub request_timeout: Duration,
    /// How long a chunk being sent may go without a single byte leaving
    pub stall_timeout: Duration,
    /// How long the server may take to answer once a chunk is sent, on top
    /// of what its size calls for (see `chunk::answer_limit`)
    pub answer_timeout: Duration,
}

impl Default for UploaderConfig {
    fn default() -> Self {
        Self {
            max_retries: 3,
            retry_base_delay: Duration::from_secs(1),
            retry_max_delay: Duration::from_secs(30),
            request_timeout: Duration::from_secs(60),
            stall_timeout: Duration::from_secs(60),
            answer_timeout: Duration::from_secs(120),
        }
    }
}

/// Longest wait for a storage provider to assemble the chunks it received.
const COMPLETE_TIMEOUT: Duration = Duration::from_secs(300);

/// Parameters for initiating an upload
#[derive(Debug, Clone)]
pub struct UploadParams {
    /// Local file path
    pub local_path: PathBuf,
    /// Remote URI (cloudreve path)
    pub remote_uri: String,
    /// File size in bytes
    pub file_size: u64,
    /// File MIME type (optional)
    pub mime_type: Option<String>,
    /// Last modified timestamp (optional)
    pub last_modified: Option<i64>,
    /// Whether to overwrite existing file (creates new version)
    pub overwrite: bool,
    /// Previous version ETag (optional)
    pub previous_version: String,
    /// Task ID for linking with task queue
    pub task_id: String,
    /// Drive ID
    pub drive_id: String,
}

/// Main uploader struct
pub struct Uploader {
    /// Cloudreve API client for session management
    cr_client: Arc<CrClient>,
    /// HTTP client for direct uploads to storage providers
    http_client: HttpClient,
    /// Persistence hook for upload session state
    session_store: Arc<dyn SessionStore>,
    /// Uploader configuration
    config: UploaderConfig,
    /// Cancellation token for stopping uploads
    cancel_token: CancellationToken,
}

impl Uploader {
    /// Create a new uploader instance
    pub fn new(
        cr_client: Arc<CrClient>,
        session_store: Arc<dyn SessionStore>,
        config: UploaderConfig,
    ) -> Self {
        let http_client = HttpClient::builder()
            .connect_timeout(config.request_timeout)
            .build()
            .expect("Failed to create reqwest HTTP client — this should never fail unless the system is critically out of memory or TLS configuration is broken");

        Self {
            cr_client,
            http_client,
            session_store,
            config,
            cancel_token: CancellationToken::new(),
        }
    }

    /// Create uploader with a custom cancellation token
    pub fn with_cancel_token(mut self, token: CancellationToken) -> Self {
        self.cancel_token = token;
        self
    }

    /// Upload a file with progress reporting
    ///
    /// This method handles:
    /// - Creating or resuming an upload session
    /// - Splitting the file into chunks
    /// - Uploading chunks with retries
    /// - Reporting progress
    /// - Persisting state for resumability
    /// - Completing the upload
    pub async fn upload<P: ProgressCallback + 'static>(
        &self,
        params: UploadParams,
        progress: P,
    ) -> Result<()> {
        info!(
            target: "uploader",
            local_path = %params.local_path.display(),
            remote_uri = %params.remote_uri,
            file_size = params.file_size,
            "Starting upload"
        );

        if self.cancel_token.is_cancelled() {
            return Err(UploadError::Cancelled.into());
        }

        // Remove what an upload cut short left behind: the server keeps the
        // file's name taken as long as that session lives.
        let leftover = match self.get_or_create_session(&params).await? {
            Some(session) => {
                info!(
                    target: "uploader",
                    session_id = %session.session_id(),
                    "Found existing upload session, removing it"
                );
                match self.delete_remote_session(&session).await {
                    Ok(()) => {
                        self.cleanup_session(&session).await?;
                        None
                    }
                    Err(e) => {
                        warn!(
                            target: "uploader",
                            session_id = %session.session_id(),
                            error = %format_args!("{e:#}"),
                            "Failed to delete remote upload session, will continue with new session"
                        );
                        Some(session)
                    }
                }
            }
            None => {
                debug!(
                    target: "uploader",
                    "No existing session found, creating new one"
                );
                None
            }
        };
        let mut session = self.create_session(&params).await?;
        // Only now: had this failed too (still offline), the next attempt
        // would have to know which session to delete.
        if let Some(leftover) = leftover {
            self.cleanup_session(&leftover).await?;
        }

        // Create chunk uploader based on policy type
        let chunk_uploader = self.create_chunk_uploader(&session)?;

        // Upload all chunks. A token of its own: a failed chunk stops the
        // others by cancelling it, which must not cancel this uploader's
        // next `upload`. Dropping this future stops the chunk tasks too.
        let chunks_token = self.cancel_token.child_token();
        let _stop_chunks = chunks_token.clone().drop_guard();
        let progress = Arc::new(progress);
        let result = chunk_uploader
            .upload_all(
                &params.local_path,
                &mut session,
                progress,
                &chunks_token,
            )
            .await;
        // A file the provider did not assemble is no more uploaded than one
        // with a chunk missing: its session has to go all the same, or the
        // server keeps the name taken until it expires.
        let result = match result {
            Ok(()) => self.complete_upload(&session).await,
            Err(e) => Err(e),
        };

        match result {
            Ok(()) => {
                // Clean up session from database
                self.cleanup_session(&session).await?;
                info!(
                    target: "uploader",
                    local_path = %params.local_path.display(),
                    "Upload completed successfully"
                );
                Ok(())
            }
            Err(e) => {
                error!(
                    target: "uploader",
                    local_path = %params.local_path.display(),
                    error = %format_args!("{e:#}"),
                    "Upload failed"
                );
                // Kept in the database when the server could not be told: the
                // next attempt deletes it, or the server would go on listing
                // the file as being uploaded and refuse it.
                match self.delete_remote_session(&session).await {
                    Ok(()) => self.cleanup_session(&session).await?,
                    Err(e) => warn!(
                        target: "uploader",
                        local_path = %params.local_path.display(),
                        error = %format_args!("{e:#}"),
                        "Failed to delete remote upload session"
                    ),
                }
                Err(e)
            }
        }
    }

    /// Cancel the current upload
    #[allow(dead_code)]
    pub fn cancel(&self) {
        self.cancel_token.cancel();
    }

    /// Check if upload is cancelled
    #[allow(dead_code)]
    pub fn is_cancelled(&self) -> bool {
        self.cancel_token.is_cancelled()
    }

    /// Get or create an upload session
    async fn get_or_create_session(
        &self,
        params: &UploadParams,
    ) -> UploadResult<Option<UploadSession>> {
        // Try to load existing session from database
        match self
            .session_store
            .get_upload_session_by_path(&params.local_path.to_string_lossy().to_string())
        {
            Ok(Some(session)) => {
                // Check if session is still valid
                if session.is_expired() {
                    info!(
                        target: "uploader",
                        task_id = %params.task_id,
                        "Existing session expired, will create new one"
                    );
                    // Delete expired session (best-effort; a stale row is harmless
                    // but should not go unnoticed)
                    if let Err(e) = self.session_store.delete_upload_session(&session.id) {
                        warn!(
                            target: "uploader",
                            task_id = %params.task_id,
                            session_id = %session.id,
                            error = %format_args!("{e:#}"),
                            "Failed to delete expired upload session"
                        );
                    }
                    Ok(None)
                } else {
                    Ok(Some(session))
                }
            }
            Ok(None) => Ok(None),
            Err(e) => {
                warn!(
                    target: "uploader",
                    task_id = %params.task_id,
                    error = %format_args!("{e:#}"),
                    "Failed to load existing session, will create new one"
                );
                Ok(None)
            }
        }
    }

    /// Create a new upload session via Cloudreve API
    async fn create_session(&self, params: &UploadParams) -> Result<UploadSession> {
        use cloudreve_api::models::explorer::UploadSessionRequest;

        let request = UploadSessionRequest {
            uri: params.remote_uri.clone(),
            size: params.file_size as i64,
            policy_id: "".to_string(),
            last_modified: params.last_modified,
            previous: if params.previous_version.is_empty() {
                None
            } else {
                Some(params.previous_version.clone())
            },
            entity_type: if params.overwrite {
                Some("version".to_string())
            } else {
                None
            },
            mime_type: params.mime_type.clone(),
            metadata: None,
            encryption_supported: Some(vec![
                cloudreve_api::models::explorer::EncryptionCipher::Aes256Ctr,
            ]),
        };

        let credential = self
            .cr_client
            .create_upload_session(&request)
            .await
            .context("failed to create upload session")?;

        debug!(
            target: "uploader",
            session_id = %credential.session_id,
            chunk_size = credential.chunk_size,
            "Upload session created"
        );

        // Create session object
        let session = UploadSession::new(
            params.task_id.clone(),
            params.drive_id.clone(),
            params.local_path.to_string_lossy().to_string(),
            params.remote_uri.clone(),
            params.file_size,
            credential,
        );

        // Persist session to database
        self.session_store
            .insert_upload_session(&session)
            .map_err(|e| UploadError::DatabaseError(e.to_string()))?;

        Ok(session)
    }

    /// Create appropriate chunk uploader based on policy type
    fn create_chunk_uploader(&self, session: &UploadSession) -> UploadResult<ChunkUploader> {
        let policy_type = if session.is_relay() {
            providers::PolicyType::Local
        } else {
            session.policy_type()
        };
        let uploader = ChunkUploader::new(
            self.http_client.clone(),
            self.cr_client.clone(),
            policy_type,
            self.config.clone(),
        );
        Ok(uploader)
    }

    /// Complete the upload (provider-specific finalization)
    async fn complete_upload(&self, session: &UploadSession) -> Result<()> {
        let policy_type = session.policy_type();
        debug!(
            target: "uploader",
            session_id = %session.session_id(),
            policy_type = ?policy_type,
            "Completing upload"
        );

        tokio::select! {
            done = providers::complete_upload(&self.http_client, &self.cr_client, session) => done,
            _ = tokio::time::sleep(COMPLETE_TIMEOUT) => {
                Err(UploadError::CompletionFailed("timed out".to_string()).into())
            }
            _ = self.cancel_token.cancelled() => Err(UploadError::Cancelled.into()),
        }
    }

    /// Clean up session from database
    async fn cleanup_session(&self, session: &UploadSession) -> UploadResult<()> {
        self.session_store
            .delete_upload_session(&session.id)
            .map_err(|e| UploadError::DatabaseError(e.to_string()))?;
        Ok(())
    }

    /// Delete the remote upload session (cancel on server side)
    pub async fn delete_remote_session(&self, session: &UploadSession) -> UploadResult<()> {
        use cloudreve_api::models::explorer::DeleteUploadSessionService;

        let request = DeleteUploadSessionService {
            id: session.session_id().to_string(),
            uri: session.remote_uri.clone(),
        };

        self.cr_client
            .delete_upload_session(&request)
            .await
            .map_err(|e| UploadError::SessionDeletionFailed(e.to_string()))?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cloudreve_api::models::explorer::UploadCredential;

    fn dummy_session() -> UploadSession {
        let credential = UploadCredential {
            session_id: "session-1".to_string(),
            expires: 0,
            chunk_size: 4096,
            upload_urls: None,
            credential: String::new(),
            upload_id: String::new(),
            callback_secret: String::new(),
            ak: None,
            key_time: None,
            complete_url: None,
            storage_policy: None,
            uri: "cloudreve://my/file.txt".to_string(),
            mime_type: None,
            upload_policy: None,
            encrypt_metadata: None,
        };
        UploadSession::new(
            "task-1".to_string(),
            "drive-1".to_string(),
            "/local/file.txt".to_string(),
            "cloudreve://my/file.txt".to_string(),
            4096,
            credential,
        )
    }

    #[test]
    fn the_null_session_store_is_a_no_op() {
        let store = NoSessionStore;
        let session = dummy_session();

        // Insert is a no-op: it never errors and never actually persists anything.
        assert!(store.insert_upload_session(&session).is_ok());

        // Lookup always reports "nothing found", regardless of what was "inserted".
        assert!(
            store
                .get_upload_session_by_path("/local/file.txt")
                .unwrap()
                .is_none()
        );

        // Delete is a no-op too: it never errors, even for a session that was
        // never stored.
        assert!(store.delete_upload_session(&session.id).is_ok());
    }
}
