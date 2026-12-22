mod db;
mod models;
pub(crate) mod schema;

pub use db::{InventoryDb, RecentTasks};
pub use models::{
    local_mtime_secs, ConflictState, DriveProps, DrivePropsUpdate, FileMetadata, MetadataEntry,
    NewTaskRecord, TaskRecord, TaskStatus, TaskUpdate, GONE_FROM_SERVER_KEY, NEVER_SYNCED_ETAG,
};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
