use super::InventoryDb;
use crate::inventory::{
    ConflictState, FileMetadata, MetadataEntry,
};
use anyhow::{Context, Result};
use diesel::prelude::*;
use diesel::sql_types::Text;
use std::collections::HashMap;
use uuid::Uuid;

use crate::inventory::schema::file_metadata::{self, dsl as file_metadata_dsl};
use crate::inventory::schema::upload_sessions::dsl as upload_sessions_dsl;

impl InventoryDb {
    pub fn batch_insert(&self, entries: &[MetadataEntry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }

        let rows: Vec<NewFileMetadata> = entries
            .iter()
            .map(NewFileMetadata::try_from)
            .collect::<Result<_>>()?;

        let mut conn = self.connection()?;
        diesel::insert_into(file_metadata::table)
            .values(&rows)
            .execute(&mut conn)
            .context("Failed to batch insert inventory metadata")?;
        Ok(())
    }

    pub fn nuke_drive(&self, drive: &str) -> Result<()> {
        let mut conn = self.connection()?;
        diesel::delete(
            file_metadata_dsl::file_metadata.filter(file_metadata_dsl::drive_id.eq(drive)),
        )
        .execute(&mut conn)
        .context("Failed to delete inventory rows for drive")?;
        diesel::delete(upload_sessions_dsl::upload_sessions.filter(upload_sessions_dsl::drive_id.eq(drive)))
            .execute(&mut conn)
            .context("Failed to delete the upload sessions of a drive")?;
        Ok(())
    }

    /// Insert a new file metadata entry
    pub fn insert(&self, entry: &MetadataEntry) -> Result<usize> {
        let mut conn = self.connection()?;
        let new_entry = NewFileMetadata::try_from(entry)?;
        diesel::insert_into(file_metadata::table)
            .values(&new_entry)
            .execute(&mut conn)
            .context("Failed to insert inventory metadata")
    }

    /// Update an existing file metadata entry by local path
    pub fn update(&self, entry: &MetadataEntry) -> Result<bool> {
        let mut conn = self.connection()?;
        let changeset = FileMetadataChangeset::from_entry(entry)?;
        let rows_affected = diesel::update(
            file_metadata_dsl::file_metadata
                .filter(file_metadata_dsl::local_path.eq(&entry.local_path)),
        )
        .set(changeset)
        .execute(&mut conn)
        .context("Failed to update inventory metadata")?;
        Ok(rows_affected > 0)
    }

    /// Insert or update a file metadata entry (upsert based on local_path)
    pub fn upsert(&self, entry: &MetadataEntry) -> Result<usize> {
        let mut conn = self.connection()?;
        let insert_data = NewFileMetadata::try_from(entry)?;
        let update_data = FileMetadataChangeset::from_entry(entry)?;

        diesel::insert_into(file_metadata::table)
            .values(&insert_data)
            .on_conflict(file_metadata::local_path)
            .do_update()
            .set(update_data)
            .execute(&mut conn)
            .context("Failed to upsert inventory metadata")
    }

    /// Query file metadata by local path
    pub fn query_by_path(&self, path: &str) -> Result<Option<FileMetadata>> {
        let mut conn = self.connection()?;
        let row = file_metadata_dsl::file_metadata
            .filter(file_metadata_dsl::local_path.eq(path))
            .first::<FileMetadataRow>(&mut conn)
            .optional()
            .context("Failed to query inventory metadata by path")?;

        row.map(FileMetadata::try_from).transpose()
    }

    /// Query file metadata by id
    pub fn query_by_id(&self, id: i64) -> Result<Option<FileMetadata>> {
        let mut conn = self.connection()?;
        let row = file_metadata_dsl::file_metadata
            .filter(file_metadata_dsl::id.eq(id))
            .first::<FileMetadataRow>(&mut conn)
            .optional()
            .context("Failed to query inventory metadata by id")?;

        row.map(FileMetadata::try_from).transpose()
    }

    /// Whether the local file is exactly what was last synced: the server had
    /// it too, so removing it here with the server's copy loses nothing. Not
    /// one whose upload was cut short: what the server had was unfinished.
    pub fn is_synced_copy(&self, file: &FileMetadata, local_path: &std::path::Path) -> bool {
        file.is_synced_copy(local_path) && matches!(self.has_upload_session(&file.local_path), Ok(false))
    }

    /// Batch delete file metadata by local path
    pub fn batch_delete_by_path(&self, paths: Vec<&str>) -> Result<bool> {
        if paths.is_empty() {
            return Ok(false);
        }

        let affected = {
            let mut conn = self.connection()?;
            (&mut *conn)
                .transaction::<i64, diesel::result::Error, _>(|tx_conn| {
                    let mut total: i64 = 0;
                    for path in &paths {
                        total += diesel::delete(
                            file_metadata_dsl::file_metadata
                                .filter(file_metadata_dsl::local_path.eq(path)),
                        )
                        .execute(tx_conn)? as i64;

                        // Not `LIKE`: `_` and `%` in a folder name are
                        // wildcards there, and took look-alike siblings.
                        let prefix = format!("{}/", path);
                        total += diesel::sql_query(
                            "DELETE FROM file_metadata WHERE substr(local_path, 1, length(?)) = ?",
                        )
                        .bind::<Text, _>(&prefix)
                        .bind::<Text, _>(&prefix)
                        .execute(tx_conn)? as i64;
                    }
                    Ok(total)
                })
                .context("Failed to batch delete inventory metadata")?
        }; // conn is dropped here, releasing it back to the pool

        // Delete upload sessions - now safe to acquire a new connection
        self.batch_delete_upload_session_by_path(&paths)?;
        Ok(affected > 0)
    }

    /// The row at `path` and every row below it (`path` being a folder):
    /// what a delete or a move of `path` carries along. Prefix-matched
    /// exactly: `LIKE` only narrows the scan — its `_` and `%` are
    /// wildcards, and it ignores ASCII case — then the prefix is checked.
    pub fn query_under(&self, path: &str) -> Result<Vec<FileMetadata>> {
        let mut conn = self.connection()?;
        let prefix = format!("{}{}", path, std::path::MAIN_SEPARATOR);
        let rows = file_metadata_dsl::file_metadata
            .filter(
                file_metadata_dsl::local_path
                    .eq(path)
                    .or(file_metadata_dsl::local_path.like(format!("{prefix}%"))),
            )
            .load::<FileMetadataRow>(&mut conn)
            .context("Failed to query inventory metadata under a path")?;
        rows.into_iter()
            .filter(|r| r.local_path == path || r.local_path.starts_with(&prefix))
            .map(FileMetadata::try_from)
            .collect()
    }

    /// Whether anything is tracked at or below `path`.
    fn tracks(&self, path: &std::path::Path) -> bool {
        let Some(path) = path.to_str() else { return false };
        let Ok(mut conn) = self.connection() else { return false };
        // Everything below `path` sorts between `path/` and `path0` ('0' is
        // the character after '/').
        let found: Option<i64> = file_metadata_dsl::file_metadata
            .filter(
                file_metadata_dsl::local_path.eq(path).or(file_metadata_dsl::local_path
                    .ge(format!("{path}/"))
                    .and(file_metadata_dsl::local_path.lt(format!("{path}0")))),
            )
            .select(file_metadata_dsl::id)
            .first(&mut conn)
            .optional()
            .ok()
            .flatten();
        found.is_some()
    }

    /// `path`, as reported by the disk or its watcher, the way the inventory
    /// (hence the server) spells it: see `drive::utils::name_key`. A name not
    /// tracked in any spelling is given in NFC, what every other system
    /// writes. Only the part under `root` is looked at.
    pub fn known_spelling(&self, root: &std::path::Path, path: &std::path::Path) -> std::path::PathBuf {
        use unicode_normalization::UnicodeNormalization;
        let rel = match path.strip_prefix(root) {
            Ok(rel) if cfg!(target_os = "macos") && !rel.to_str().is_none_or(str::is_ascii) => rel,
            _ => return path.to_path_buf(),
        };
        let mut out = root.to_path_buf();
        for part in rel.iter() {
            let Some(name) = part.to_str().filter(|n| !n.is_ascii()) else {
                out.push(part);
                continue;
            };
            let nfc: String = name.nfc().collect();
            let nfd: String = name.nfd().collect();
            let known = [name, nfc.as_str(), nfd.as_str()].into_iter().find(|n| self.tracks(&out.join(n)));
            let spelling = known.unwrap_or(nfc.as_str());
            out.push(spelling);
        }
        out
    }

    /// How many files (not folders) a drive tracks.
    pub fn count_files_for_drive(&self, drive_id: &str) -> Result<i64> {
        let mut conn = self.connection()?;
        file_metadata_dsl::file_metadata
            .filter(file_metadata_dsl::drive_id.eq(drive_id))
            .filter(file_metadata_dsl::is_folder.eq(false))
            .count()
            .get_result(&mut conn)
            .context("Failed to count the files of a drive")
    }

    /// Hands the local paths of the files (not folders) a drive tracks to
    /// `done`, until it answers `true`. Read a page at a time: the first file
    /// often settles what the caller wants to know.
    pub fn visit_tracked_files(&self, drive_id: &str, mut done: impl FnMut(&std::path::Path) -> bool) -> Result<()> {
        let mut last_id = i64::MIN;
        loop {
            let page = {
                let mut conn = self.connection()?;
                file_metadata_dsl::file_metadata
                    .filter(file_metadata_dsl::drive_id.eq(drive_id))
                    .filter(file_metadata_dsl::is_folder.eq(false))
                    .filter(file_metadata_dsl::id.gt(last_id))
                    .order(file_metadata_dsl::id.asc())
                    .limit(500)
                    .select((file_metadata_dsl::id, file_metadata_dsl::local_path))
                    .load::<(i64, String)>(&mut conn)
                    .context("Failed to list the files of a drive")?
            };
            let Some((id, _)) = page.last() else { return Ok(()) };
            last_id = *id;
            if page.iter().any(|(_, path)| done(std::path::Path::new(path))) {
                return Ok(());
            }
        }
    }

    /// Query all file metadata entries for a specific drive
    pub fn query_all_for_drive(&self, drive_id: &str) -> Result<Vec<FileMetadata>> {
        let mut conn = self.connection()?;
        let rows = file_metadata_dsl::file_metadata
            .filter(file_metadata_dsl::drive_id.eq(drive_id))
            .load::<FileMetadataRow>(&mut conn)
            .context("Failed to query inventory metadata for drive")?;
        rows.into_iter().map(FileMetadata::try_from).collect()
    }

    /// Get total count of entries in the database
    pub fn count(&self) -> Result<i64> {
        let mut conn = self.connection()?;
        file_metadata_dsl::file_metadata
            .count()
            .get_result(&mut conn)
            .context("Failed to count inventory metadata")
    }

    /// Clear all entries from the database
    pub fn clear(&self) -> Result<()> {
        let mut conn = self.connection()?;
        diesel::delete(file_metadata::table)
            .execute(&mut conn)
            .context("Failed to clear inventory metadata")?;
        Ok(())
    }

    /// Rename or move a file/folder and update all its descendants.
    /// Uses two UPDATE queries: one for the exact path, one for descendants.
    /// Only replaces the prefix portion to avoid issues with duplicate path segments.
    ///
    /// Returns the number of rows updated.
    pub fn rename_path(&self, old_path: &str, new_path: &str) -> Result<usize> {
        if old_path == new_path {
            return Ok(0);
        }

        let mut conn = self.connection()?;
        let old_prefix = format!("{}{}", old_path, std::path::MAIN_SEPARATOR);
        let new_prefix = format!("{}{}", new_path, std::path::MAIN_SEPARATOR);

        let total = (&mut *conn)
            .transaction::<usize, diesel::result::Error, _>(|tx_conn| {
                let exact = diesel::update(
                    file_metadata_dsl::file_metadata
                        .filter(file_metadata_dsl::local_path.eq(old_path)),
                )
                .set((file_metadata_dsl::local_path.eq(new_path),))
                .execute(tx_conn)?;

                let descendants = diesel::sql_query(
                    "UPDATE file_metadata \
                     SET local_path = ? || substr(local_path, length(?) + 1) \
                     WHERE substr(local_path, 1, length(?)) = ?",
                )
                .bind::<Text, _>(&new_prefix)
                .bind::<Text, _>(&old_prefix)
                .bind::<Text, _>(&old_prefix)
                .bind::<Text, _>(&old_prefix)
                .execute(tx_conn)?;

                Ok(exact + descendants)
            })
            .context("Failed to rename metadata path")?;

        Ok(total)
    }

    /// Query all files with a pending conflict, optionally filtered by drive.
    pub fn query_conflicts(&self, drive_id: Option<&str>) -> Result<Vec<FileMetadata>> {
        let mut conn = self.connection()?;
        let mut query = file_metadata_dsl::file_metadata
            .filter(file_metadata_dsl::conflict_state.eq(ConflictState::Pending.as_str()))
            .into_boxed();
        if let Some(drive) = drive_id {
            query = query.filter(file_metadata_dsl::drive_id.eq(drive.to_string()));
        }
        let rows = query
            .load::<FileMetadataRow>(&mut conn)
            .context("Failed to query conflicted files")?;
        rows.into_iter().map(FileMetadata::try_from).collect()
    }

    /// Records that `file` is no longer on the server, or is there again.
    /// See `FileMetadata::is_gone_from_server`.
    pub fn set_gone_from_server(&self, file: &FileMetadata, gone: bool) -> Result<()> {
        let mut metadata = file.metadata.clone();
        if gone {
            metadata.insert(crate::inventory::GONE_FROM_SERVER_KEY.to_string(), "1".to_string());
        } else {
            metadata.remove(crate::inventory::GONE_FROM_SERVER_KEY);
        }
        let json = serde_json::to_string(&metadata).context("Failed to serialize metadata map")?;
        let mut conn = self.connection()?;
        diesel::update(file_metadata_dsl::file_metadata.filter(file_metadata_dsl::id.eq(file.id)))
            .set(file_metadata_dsl::metadata.eq(json))
            .execute(&mut conn)
            .context("Failed to record a file deleted on the server")?;
        Ok(())
    }

    /// The user gave up the local version of a conflicted file: clears the
    /// conflict, and makes the row match no server version
    /// (`NEVER_SYNCED_ETAG`). Should the download that follows not get
    /// through, the next sync still sees two different files instead of a
    /// local edit to upload.
    pub fn release_conflict(&self, path: &str) -> Result<bool> {
        let mut conn = self.connection()?;
        let rows_affected = diesel::update(
            file_metadata_dsl::file_metadata.filter(file_metadata_dsl::local_path.eq(path)),
        )
        .set((
            file_metadata_dsl::conflict_state.eq(None::<String>),
            file_metadata_dsl::etag.eq(crate::inventory::NEVER_SYNCED_ETAG),
        ))
        .execute(&mut conn)
        .context("Failed to release a conflict")?;
        Ok(rows_affected > 0)
    }

    /// Mark a file as conflicted by setting its conflict_state.
    /// Pass `None` to clear the conflict state.
    ///
    /// Returns true if a row was updated.
    pub fn mark_as_conflicted(&self, path: &str, state: Option<ConflictState>) -> Result<bool> {
        let mut conn = self.connection()?;
        let state_str = state.map(|s| s.as_str().to_string());
        let rows_affected = diesel::update(
            file_metadata_dsl::file_metadata.filter(file_metadata_dsl::local_path.eq(path)),
        )
        .set(file_metadata_dsl::conflict_state.eq(state_str))
        .execute(&mut conn)
        .context("Failed to update conflict state")?;
        Ok(rows_affected > 0)
    }
}

// =========================================================================
// Row Types
// =========================================================================

#[derive(Queryable)]
struct FileMetadataRow {
    id: i64,
    drive_id: String,
    is_folder: bool,
    local_path: String,
    created_at: i64,
    updated_at: i64,
    etag: String,
    metadata: String,
    props: Option<String>,
    permissions: String,
    shared: bool,
    size: i64,
    conflict_state: Option<String>,
}

#[derive(Insertable)]
#[diesel(table_name = file_metadata)]
struct NewFileMetadata {
    drive_id: String,
    is_folder: bool,
    local_path: String,
    created_at: i64,
    updated_at: i64,
    etag: String,
    metadata: String,
    props: Option<String>,
    permissions: String,
    shared: bool,
    size: i64,
    conflict_state: Option<String>,
}

#[derive(AsChangeset)]
#[diesel(table_name = file_metadata)]
struct FileMetadataChangeset {
    drive_id: String,
    is_folder: bool,
    updated_at: i64,
    etag: String,
    metadata: String,
    props: Option<String>,
    permissions: String,
    shared: bool,
    size: i64,
    /// Use Option<Option<String>> so that:
    /// - Some(None) explicitly sets conflict_state to NULL
    /// - Some(Some(value)) sets it to a value
    conflict_state: Option<Option<String>>,
}

impl TryFrom<FileMetadataRow> for FileMetadata {
    type Error = anyhow::Error;

    fn try_from(row: FileMetadataRow) -> Result<Self> {
        let metadata_map: HashMap<String, String> =
            serde_json::from_str(&row.metadata).context("Failed to deserialize metadata column")?;
        let props_value = match row.props {
            Some(json) => {
                Some(serde_json::from_str(&json).context("Failed to deserialize props column")?)
            }
            None => None,
        };
        let conflict_state = row
            .conflict_state
            .as_deref()
            .and_then(ConflictState::from_str);

        Ok(FileMetadata {
            id: row.id,
            drive_id: Uuid::parse_str(&row.drive_id).context("Failed to parse drive_id column")?,
            is_folder: row.is_folder,
            local_path: row.local_path,
            created_at: row.created_at,
            updated_at: row.updated_at,
            etag: row.etag,
            metadata: metadata_map,
            props: props_value,
            permissions: row.permissions,
            shared: row.shared,
            size: row.size,
            conflict_state,
        })
    }
}

impl TryFrom<&MetadataEntry> for NewFileMetadata {
    type Error = anyhow::Error;

    fn try_from(entry: &MetadataEntry) -> Result<Self> {
        Ok(Self {
            drive_id: entry.drive_id.to_string(),
            is_folder: entry.is_folder,
            local_path: entry.local_path.clone(),
            created_at: entry.created_at,
            updated_at: entry.updated_at,
            etag: entry.etag.clone(),
            metadata: serde_json::to_string(&entry.metadata)
                .context("Failed to serialize metadata map")?,
            props: entry
                .props
                .as_ref()
                .map(|p| serde_json::to_string(p))
                .transpose()
                .context("Failed to serialize props field")?,
            permissions: entry.permissions.clone(),
            shared: entry.shared,
            size: entry.size,
            conflict_state: entry.conflict_state.map(|s| s.as_str().to_string()),
        })
    }
}

impl FileMetadataChangeset {
    fn from_entry(entry: &MetadataEntry) -> Result<Self> {
        Ok(Self {
            drive_id: entry.drive_id.to_string(),
            is_folder: entry.is_folder,
            updated_at: entry.updated_at,
            etag: entry.etag.clone(),
            metadata: serde_json::to_string(&entry.metadata)
                .context("Failed to serialize metadata map")?,
            props: entry
                .props
                .as_ref()
                .map(|p| serde_json::to_string(p))
                .transpose()
                .context("Failed to serialize props field")?,
            permissions: entry.permissions.clone(),
            shared: entry.shared,
            size: entry.size,
            // Use Some(...) to always update the column, even when clearing to NULL
            conflict_state: Some(entry.conflict_state.map(|s| s.as_str().to_string())),
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::inventory::{ConflictState, InventoryDb, MetadataEntry};
    use uuid::Uuid;

    fn test_db() -> (tempfile::TempDir, InventoryDb) {
        let dir = tempfile::tempdir().unwrap();
        let db = InventoryDb::with_path(dir.path().join("test.db")).unwrap();
        (dir, db)
    }

    fn entry(drive: Uuid, path: &str, etag: &str) -> MetadataEntry {
        MetadataEntry::new(drive, path, false).with_etag(etag).with_size(10)
    }

    /// Full conflict lifecycle: flag → listed → resolved → gone.
    #[test]
    fn conflict_lifecycle() {
        let (_dir, db) = test_db();
        let drive = Uuid::new_v4();
        db.upsert(&entry(drive, "/sync/a.txt", "v1")).unwrap();

        // Flag the conflict
        assert!(db.mark_as_conflicted("/sync/a.txt", Some(ConflictState::Pending)).unwrap());
        let conflicts = db.query_conflicts(Some(&drive.to_string())).unwrap();
        assert_eq!(conflicts.len(), 1);
        assert_eq!(conflicts[0].conflict_state, Some(ConflictState::Pending));

        // Resolve it
        assert!(db.mark_as_conflicted("/sync/a.txt", None).unwrap());
        assert!(db.query_conflicts(Some(&drive.to_string())).unwrap().is_empty());
        assert!(db.query_by_path("/sync/a.txt").unwrap().unwrap().conflict_state.is_none());
    }

    /// query_conflicts must only return conflicts of the requested drive.
    #[test]
    fn conflicts_are_scoped_per_drive() {
        let (_dir, db) = test_db();
        let drive_a = Uuid::new_v4();
        let drive_b = Uuid::new_v4();
        db.upsert(&entry(drive_a, "/a/file.txt", "v1")).unwrap();
        db.upsert(&entry(drive_b, "/b/file.txt", "v1")).unwrap();
        db.mark_as_conflicted("/a/file.txt", Some(ConflictState::Pending)).unwrap();

        assert_eq!(db.query_conflicts(Some(&drive_a.to_string())).unwrap().len(), 1);
        assert!(db.query_conflicts(Some(&drive_b.to_string())).unwrap().is_empty());
        assert_eq!(db.query_conflicts(None).unwrap().len(), 1);
    }

    /// A successful transfer upserts the entry: this must clear the
    /// conflict marker (the file is in sync again).
    #[test]
    fn upsert_after_transfer_clears_conflict() {
        let (_dir, db) = test_db();
        let drive = Uuid::new_v4();
        db.upsert(&entry(drive, "/sync/a.txt", "v1")).unwrap();
        db.mark_as_conflicted("/sync/a.txt", Some(ConflictState::Pending)).unwrap();

        // What upload/download tasks do after a successful transfer
        db.upsert(&entry(drive, "/sync/a.txt", "v2")).unwrap();

        let meta = db.query_by_path("/sync/a.txt").unwrap().unwrap();
        assert!(meta.conflict_state.is_none(), "transfer must clear the conflict");
        assert_eq!(meta.etag, "v2");
    }

    /// Only files with a Pending state are user-facing conflicts;
    /// Override (user chose to keep local) must not be listed.
    #[test]
    fn override_state_is_not_a_pending_conflict() {
        let (_dir, db) = test_db();
        let drive = Uuid::new_v4();
        db.upsert(&entry(drive, "/sync/a.txt", "v1")).unwrap();
        db.mark_as_conflicted("/sync/a.txt", Some(ConflictState::Override)).unwrap();

        assert!(db.query_conflicts(None).unwrap().is_empty());
    }

    /// What a folder delete or move carries along: the folder's own row
    /// and everything below it — not a sibling whose name merely starts
    /// the same, nor one that only matches as a SQL `LIKE` pattern (`_`
    /// is a wildcard there).
    #[test]
    fn rows_under_a_folder_are_exactly_its_own() {
        let (_dir, db) = test_db();
        let drive = Uuid::new_v4();
        for p in ["/s/my_docs/a.txt", "/s/my_docs/sub/b.txt", "/s/myXdocs/c.txt", "/s/my_docs2/d.txt", "/s/other.txt"] {
            db.upsert(&entry(drive, p, "e")).unwrap();
        }

        let mut under: Vec<String> = db.query_under("/s/my_docs").unwrap().into_iter().map(|m| m.local_path).collect();
        under.sort();

        assert_eq!(under, vec!["/s/my_docs/a.txt", "/s/my_docs/sub/b.txt"]);
        assert_eq!(db.query_under("/s/other.txt").unwrap().len(), 1, "a file is under itself");
    }

    /// Renaming a folder moves its rows only; a `LIKE` prefix also took a
    /// sibling's rows along when the name held a `_`.
    #[test]
    fn renaming_a_folder_leaves_look_alike_siblings_alone() {
        let (_dir, db) = test_db();
        let drive = Uuid::new_v4();
        db.upsert(&entry(drive, "/s/my_docs/a.txt", "e-a")).unwrap();
        db.upsert(&entry(drive, "/s/myXdocs/c.txt", "e-c")).unwrap();

        db.rename_path("/s/my_docs", "/s/papers").unwrap();

        assert_eq!(db.query_by_path("/s/papers/a.txt").unwrap().map(|m| m.etag), Some("e-a".into()));
        assert!(db.query_by_path("/s/myXdocs/c.txt").unwrap().is_some(), "a sibling was renamed too");
    }

    /// Forgetting a deleted folder forgets its rows only: a look-alike
    /// sibling losing its rows would see its files re-uploaded, or deleted
    /// on the server after a later local delete went unnoticed.
    #[test]
    fn forgetting_a_folder_leaves_look_alike_siblings_alone() {
        let (_dir, db) = test_db();
        let drive = Uuid::new_v4();
        db.upsert(&entry(drive, "/s/my_docs/a.txt", "e-a")).unwrap();
        db.upsert(&entry(drive, "/s/myXdocs/c.txt", "e-c")).unwrap();

        db.batch_delete_by_path(vec!["/s/my_docs"]).unwrap();

        assert!(db.query_by_path("/s/my_docs/a.txt").unwrap().is_none());
        assert!(db.query_by_path("/s/myXdocs/c.txt").unwrap().is_some(), "a sibling was forgotten too");
    }

    /// The size of a drive, as the mass-deletion guard sees it: its files,
    /// not its folders, and not another drive's.
    #[test]
    fn a_drive_counts_its_own_files_only() {
        let (_dir, db) = test_db();
        let drive = Uuid::new_v4();
        let other = Uuid::new_v4();
        db.upsert(&entry(drive, "/s/a.txt", "e")).unwrap();
        db.upsert(&entry(drive, "/s/b.txt", "e")).unwrap();
        db.upsert(&MetadataEntry::new(drive, "/s/dir", true)).unwrap();
        db.upsert(&entry(other, "/t/c.txt", "e")).unwrap();

        assert_eq!(db.count_files_for_drive(&drive.to_string()).unwrap(), 2);
    }

    /// Marking a path that is not tracked must not invent an entry.
    #[test]
    fn marking_unknown_path_is_a_noop() {
        let (_dir, db) = test_db();
        assert!(!db.mark_as_conflicted("/nowhere.txt", Some(ConflictState::Pending)).unwrap());
        assert!(db.query_conflicts(None).unwrap().is_empty());
    }
}
