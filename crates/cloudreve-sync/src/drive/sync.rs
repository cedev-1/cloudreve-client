use crate::drive::mounts::{DriveMode, Mount};
use crate::drive::propagate;
use crate::drive::utils::{crosses_symlink, is_partial_download, name_key, remote_path_to_local_relative_path};
use crate::inventory::FileMetadata;
use crate::tasks::{TaskKind, TaskPayload, untracked};
use crate::utils::disk_space;
use crate::utils::toast::send_low_disk_space_toast;
use anyhow::{Context, Result};
use cloudreve_api::{
    api::explorer::ExplorerApiExt,
    models::{
        common::ListAllRes,
        explorer::{FileResponse, ListResponse, file_type},
        uri::CrUri,
    },
};
use notify_debouncer_full::DebouncedEvent;
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
};
use uuid::Uuid;

/// Sync direction / trigger mode
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncMode {
    /// Local file changed — upload to remote
    LocalChanged,
    /// Remote file changed — download to local
    RemoteChanged,
    /// Full bidirectional sync
    Full,
}

/// Groups of filesystem events reduced to affected paths
pub struct GroupedFsEvents {
    pub changed: Vec<PathBuf>,
    pub deleted: Vec<PathBuf>,
    /// `(from, to)`: renames and moves inside the watched folder that the
    /// watcher could pair up (`Modify(Name(Both))`). One it could not pair
    /// arrives as a change or a removal of each path on its own.
    pub renamed: Vec<(PathBuf, PathBuf)>,
}

impl GroupedFsEvents {
    pub fn all_paths(&self) -> Vec<PathBuf> {
        let mut paths = self.changed.clone();
        paths.extend(self.deleted.iter().cloned());
        paths
    }
}

/// Reduce a list of debounced FS events into changed/deleted path sets
pub fn group_fs_events(events: Vec<DebouncedEvent>) -> GroupedFsEvents {
    use notify_debouncer_full::notify::event::EventKind;
    use notify_debouncer_full::notify::event::{ModifyKind, RenameMode};
    let mut changed = HashSet::new();
    let mut deleted = HashSet::new();
    let mut renamed: Vec<(PathBuf, PathBuf)> = Vec::new();

    for event in events {
        if let (EventKind::Modify(ModifyKind::Name(RenameMode::Both)), [from, to]) = (&event.kind, event.paths.as_slice()) {
            if is_partial_download(from) || is_partial_download(to) {
                // Our own download landing (`.cloudreve-part-…` → name):
                // a change of `to`, never a rename to send to the server.
                if !is_partial_download(to) {
                    deleted.remove(to);
                    changed.insert(to.clone());
                }
                continue;
            }
            // A rename chain in one batch (a → b, then b → c) is one move.
            if let Some(prev) = renamed.iter_mut().find(|(_, t)| t == from) {
                prev.1 = to.clone();
            } else {
                renamed.push((from.clone(), to.clone()));
            }
            deleted.remove(to);
            changed.remove(from);
            continue;
        }
        for path in &event.paths {
            // Our own partial downloads live in the sync folder; reacting to
            // them would upload a half-written file back to the server.
            if is_partial_download(path) {
                continue;
            }
            match event.kind {
                EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(RenameMode::From)) => {
                    changed.remove(path);
                    deleted.insert(path.clone());
                }
                EventKind::Create(_) | EventKind::Modify(_) => {
                    deleted.remove(path);
                    changed.insert(path.clone());
                }
                _ => {}
            }
        }
    }

    GroupedFsEvents {
        changed: changed.into_iter().collect(),
        deleted: deleted.into_iter().collect(),
        renamed,
    }
}

/// A download of `remote` to `local`, pinned to the version listed.
fn download_payload(local: PathBuf, remote: &FileResponse) -> TaskPayload {
    let mut payload = TaskPayload::download(local).with_totals(0, remote.size);
    if let Some(etag) = &remote.primary_entity {
        payload = payload.with_custom_state(serde_json::json!({ "remote_etag": etag }));
    }
    payload
}

/// `local`, which the server lists as being uploaded: queues it again when
/// it is this computer's upload that was cut short (a pause, a lost
/// connection). Nothing else would before the server drops the unfinished
/// one, hours later. A no-op while that upload is still queued or running.
async fn resume_cut_upload(mount: &Mount, local: PathBuf) -> Result<()> {
    let ours = mount.inventory.has_upload_session(local.to_str().unwrap_or(""))?;
    let Ok(meta) = std::fs::metadata(&local) else { return Ok(()) };
    if !ours || !mount.is_file_size_allowed(meta.len()).await {
        return Ok(());
    }
    mount.task_queue.enqueue(TaskPayload::upload(local)).await?;
    Ok(())
}

/// Total size of the remote files that have no local copy yet — the bytes a
/// sync would have to write to disk. Saturates rather than wrapping so an
/// absurd remote size can never look small.
fn bytes_to_download(
    remote_map: &HashMap<PathBuf, &FileResponse>,
    local_set: &HashSet<PathBuf>,
) -> u64 {
    remote_map
        .iter()
        .filter(|(rel, _)| !local_set.contains(*rel))
        .fold(0u64, |acc, (_, f)| acc.saturating_add(f.size.max(0) as u64))
}

/// Notify the user when `needed` bytes will not fit on the sync volume.
async fn warn_if_sync_will_not_fit(mount: &Mount, local_root: &PathBuf, needed: u64) {
    if needed == 0 {
        return;
    }
    match disk_space::available_space_for(local_root) {
        Ok(available) if !disk_space::fits_on_volume(needed, available) => {
            let name = mount.get_config().await.name;
            send_low_disk_space_toast(&mount.id, &name, needed, available);
        }
        Ok(_) => {}
        Err(e) => {
            tracing::warn!(
                target: "drive::sync",
                id = %mount.id,
                error = %format_args!("{e:#}"),
                "Failed to query available disk space"
            );
        }
    }
}

/// Perform a full bidirectional sync between local and remote using 3-way comparison.
///
/// State sources:
/// - **DB** : last known synced state (populated after each upload/download)
/// - **Local** : current local filesystem state
/// - **Remote** : current remote server state
///
/// Decision table (DB | Local | Remote):
/// - `(true, false, true)` : deleted locally → delete on the server (into its
///   trash) if the server copy is still the synced one, else download the
///   server's newer version back; a folder gone with all its known content
///   goes as one item; nothing is deleted when it is a mass deletion (see
///   `drive::propagate`). A local rename made offline shows up as this plus
///   `(false, true, false)` for the new name: offline renames are not paired.
/// - `(true, true, false)` : deleted from server → keep the local copy, and do not
///   send it back while it stays unchanged. (Deleted while this computer is
///   listening, it is removed here too, by the download task; found out
///   later, it is not: nothing tells a deletion from a server restored from
///   an old backup, and the local copy may be the last one.) Changed here
///   since, or never synced: forgotten, so it goes up as a new file
/// - `(true, false, false)` : deleted from both → clean DB entry
/// - `(false, true, false)` : new local file → upload
/// - `(false, false, true)` : new remote file → download
/// - `(false, true, true)` : exists on both sides, not yet tracked → mark as synced in DB
///   when it is the same file, else flag a conflict (a folder that already
///   had files when the drive was added, or a drive re-added on its old
///   folder). See `tasks::untracked` for how the two are told apart.
/// - `(true, true, true)` : already in sync, SSE handles live changes
///
/// A file the server lists as being uploaded has no content there yet: never
/// downloaded nor compared, only sent again when it is this computer's own
/// upload that was cut short.
///
/// Paths a queued delete or move is about to act on are left alone.
pub async fn full_sync(mount: &Mount, local_root: &PathBuf, remote_path: &str) -> Result<()> {
    // Unreachable guard (D2): an on-demand drive never triggers a full sync
    // — no fs watcher event enqueues `SyncMode::Full`, and `DriveManager`
    // skips both the initial and periodic `FullSync` command for it. This
    // is the single choke point every full-sync path (`perform_sync`'s
    // `SyncMode::Full` branch and `perform_full_sync`) funnels through, so
    // one guard here covers both call sites documented in the plan.
    if mount.get_config().await.mode == DriveMode::OnDemand {
        tracing::warn!(
            target: "drive::sync",
            id = %mount.id,
            "full_sync called for an on-demand drive — this should be unreachable; on-demand \
             drives never trigger a full sync"
        );
        return Ok(());
    }
    if mount.is_paused() {
        tracing::info!(target: "drive::sync", id = %mount.id, "Sync skipped: drive is paused");
        return Ok(());
    }
    if mount.mount_problem().is_some() {
        tracing::info!(target: "drive::sync", id = %mount.id, "Sync skipped: the sync folder is not usable");
        return Ok(());
    }
    tracing::info!(target: "drive::sync", id = %mount.id, remote = remote_path, "Starting 3-way full sync");

    let remote_base = CrUri::new(remote_path)?;

    // The three states are matched by `name_key`; `spelling` gives back the
    // path to act on, as the server (else the inventory) writes it.

    // 1. Remote state, listed
    let remote_files = list_remote_recursive(&mount.cr_client, &remote_base).await?;

    // 2. Local state
    let local_files = walk_local(local_root.clone()).await?;
    let local_set: HashSet<PathBuf> = local_files
        .iter()
        .filter_map(|p| p.strip_prefix(local_root).ok().map(name_key))
        .collect();
    // After the walk: a disk unplugged on the way must not read as files
    // deleted by the user (see `drive::sync_root`).
    mount.check_sync_root().await?;

    // 3. DB state (last known synced state)
    let db_entries = load_db_entries(mount.inventory.clone(), mount.id.clone()).await?;
    let mut db_map: HashMap<PathBuf, &FileMetadata> = HashMap::new();
    for entry in db_entries.iter().filter(|e| !e.is_folder) {
        let Ok(rel) = Path::new(&entry.local_path).strip_prefix(local_root) else { continue };
        let key = name_key(rel);
        // Both spellings tracked for one local file: go by the NFC one.
        if rel == key || !db_map.contains_key(&key) {
            db_map.insert(key, entry);
        }
    }
    let db_set: HashSet<PathBuf> = db_map.keys().cloned().collect();

    let mut remote_map: HashMap<PathBuf, &FileResponse> = HashMap::new();
    let mut spelling: HashMap<PathBuf, PathBuf> = HashMap::new();
    for f in remote_files.iter().filter(|f| f.file_type != file_type::FOLDER) {
        let Ok(uri) = CrUri::new(&f.path) else { continue };
        let rel = match remote_path_to_local_relative_path(&uri, &remote_base) {
            Ok(rel) => rel,
            Err(e) => {
                tracing::warn!(target: "drive::sync", id = %mount.id, error = %format_args!("{e:#}"), "Skipping a listed entry with an unsafe path");
                continue;
            }
        };
        let key = name_key(&rel);
        // The server can hold both spellings as two files, this folder only
        // one: the one it was synced with, else the NFC one. The other is
        // left alone on the server.
        if remote_map.contains_key(&key) {
            let tracked = db_map.get(&key).map(|e| PathBuf::from(&e.local_path));
            let preferred = match &tracked {
                Some(path) => *path == local_root.join(&rel),
                None => rel == key,
            };
            tracing::warn!(target: "drive::sync", id = %mount.id, path = %rel.display(), "Two files on the server differ only by how an accent is written, syncing one of them");
            if !preferred {
                continue;
            }
        }
        remote_map.insert(key.clone(), f);
        spelling.insert(key, rel);
    }

    // Warn up front if the whole sync cannot fit. This does not stop the sync:
    // whatever fits is still worth downloading, and the per-file guard in the
    // download task is the hard stop. Without this warning the user would only
    // see files failing one by one with no explanation.
    warn_if_sync_will_not_fit(mount, local_root, bytes_to_download(&remote_map, &local_set)).await;

    // 4. Union of all known paths
    let all_paths: HashSet<PathBuf> = remote_map
        .keys()
        .chain(local_set.iter())
        .chain(db_set.iter())
        .cloned()
        .collect();

    // Remote folders, for deleting a folder gone locally as one item.
    let folder_spelling: HashMap<PathBuf, PathBuf> = remote_files
        .iter()
        .filter(|f| f.file_type == file_type::FOLDER)
        .filter_map(|f| remote_path_to_local_relative_path(&CrUri::new(&f.path).ok()?, &remote_base).ok())
        .map(|rel| (name_key(&rel), rel))
        .collect();
    let remote_folders: HashSet<PathBuf> = folder_spelling.keys().cloned().collect();
    // Paths a queued delete or move is about to act on: planning anything
    // else for them now would turn a rename into a delete plus an upload.
    let busy = propagate::busy_paths(mount)?;
    // Paths a queued download is about to check: what became of them on the
    // server is its to settle.
    let downloading: HashSet<String> = mount
        .task_queue
        .list_active_tasks()?
        .into_iter()
        .filter(|t| t.task_type == TaskKind::Download.as_str())
        .map(|t| t.local_path)
        .collect();
    // The drive's "delete and rename in the cloud too" switch, read once
    // for the whole merge.
    let propagate_deletes = mount.propagates_deletes().await;
    // Files deleted locally whose server copy is still the synced one.
    let mut delete_candidates: Vec<PathBuf> = Vec::new();

    let drive_uuid = Uuid::parse_str(&mount.id).ok();

    // One snapshot for the whole merge: a Settings save landing mid-loop must
    // not apply the new rules to half the tree and the old ones to the rest.
    let ignore = mount.ignore_matcher.read().await.clone();

    // A file with an active upload session has no downloadable entity yet
    // (the listing shows it, but downloading it fails with "Entity not exist").
    let is_uploading = |f: &FileResponse| {
        f.metadata.as_ref().is_some_and(|m| {
            m.contains_key(cloudreve_api::models::explorer::metadata::UPLOAD_SESSION_ID)
        })
    };

    for rel in &all_paths {
        let tracked_path = db_map.get(rel).map(|e| PathBuf::from(&e.local_path));
        let local_path = match (spelling.get(rel), &tracked_path) {
            (Some(remote_rel), _) => local_root.join(remote_rel),
            (None, Some(tracked)) => tracked.clone(),
            // New here: in the folder the server has, however it writes it.
            (None, None) => rel
                .ancestors()
                .skip(1)
                .find_map(|dir| Some((folder_spelling.get(dir)?, rel.strip_prefix(dir).ok()?)))
                .map(|(dir, rest)| local_root.join(dir).join(rest))
                .unwrap_or_else(|| local_root.join(rel)),
        };
        let in_remote = remote_map.contains_key(rel);
        let in_local = local_set.contains(rel);
        let in_db = db_set.contains(rel);
        let path_str = local_path.to_str().unwrap_or("").to_string();

        // Ignored paths are excluded from the merge entirely, whatever their
        // state. Checking only the "new file" branches would leave anything
        // already in the inventory churning forever: the (true, true, true)
        // branch below compares etags and would keep pulling down a `.DS_Store`
        // every time another machine's Finder rewrote it.
        //
        // A tracked row is left in place, dormant — NOT deleted. It is the
        // only memory of what was last synced: without it, a file edited
        // while a pattern covered it comes back through the
        // (false, true, true) arm once the pattern is removed and gets
        // stamped "in sync" as-is, silently dropping the edit (and any
        // pending conflict_state with it).
        if ignore.is_match(&local_path) {
            continue;
        }
        if propagate::is_busy(&busy, &local_path) {
            continue;
        }
        // Behind a link, which the walk does not follow: not deleted here
        // (it was synced by a version that did follow it, or the user moved
        // the folder away and left a link), nor missing.
        if !in_local && crosses_symlink(local_root, &local_path) {
            continue;
        }
        // The server's file is now spelled the other way: its row follows,
        // every task looks it up by the server's spelling.
        if let Some(tracked) = tracked_path.filter(|t| *t != local_path) {
            let tracked = tracked.to_string_lossy().to_string();
            mount
                .inventory
                .rename_path(&tracked, &path_str)
                .context("Failed to respell a file in the inventory")?;
        }

        match (in_db, in_local, in_remote) {
            // Deleted locally (still on server) → delete it there too, unless
            // the server changed it since: its change wins, it comes back.
            (true, false, true) => {
                if !propagate_deletes {
                    // Switched off: forget it, don't re-download, don't
                    // touch the server.
                    mount
                        .inventory
                        .batch_delete_by_path(vec![&path_str])
                        .context("Failed to forget locally-deleted file in inventory")?;
                    continue;
                }
                if let (Some(db_entry), Some(rf)) = (db_map.get(rel), remote_map.get(rel)) {
                    let remote_etag = rf.primary_entity.clone().unwrap_or_default();
                    let unchanged = db_entry.conflict_state.is_none()
                        && !is_uploading(rf)
                        && !db_entry.etag.is_empty()
                        && remote_etag == db_entry.etag;
                    if unchanged {
                        delete_candidates.push(rel.clone());
                        continue;
                    }
                    if is_uploading(rf) || !mount.is_file_size_allowed(rf.size as u64).await {
                        continue;
                    }
                    tracing::info!(
                        target: "drive::sync",
                        path = %rel.display(),
                        "Deleted locally but changed on the server since the last sync, downloading it back"
                    );
                    mount.task_queue.enqueue(download_payload(local_path, rf)).await?;
                }
            }
            // Deleted from server (still local) → keep the local copy; only
            // one with changes the server never had goes back up
            (true, true, false) => {
                let Some(db_entry) = db_map.get(rel) else { continue };
                if db_entry.is_gone_from_server() && !db_entry.is_locally_modified(&local_path) {
                    continue;
                }
                if mount.inventory.is_synced_copy(db_entry, &local_path) {
                    // Deleted just now, with this computer listening: the
                    // copy here goes too, by the download task. Marked as
                    // kept, it would stay for good.
                    if downloading.contains(&path_str) || mount.remote_change_pending(&local_path) {
                        continue;
                    }
                    tracing::info!(target: "drive::sync", path = %rel.display(), "Deleted on the server, keeping the local copy without sending it back");
                    mount.inventory.set_gone_from_server(db_entry, true)?;
                    continue;
                }
                mount
                    .inventory
                    .batch_delete_by_path(vec![&path_str])
                    .context("Failed to forget server-deleted file in inventory")?;
            }
            // Deleted from both → clean DB
            (true, false, false) => {
                mount
                    .inventory
                    .batch_delete_by_path(vec![&path_str])
                    .context("Failed to clean inventory entry for file deleted on both sides")?;
            }
            // New local file → upload
            (false, true, false) => {
                if let Ok(meta) = std::fs::metadata(&local_path) {
                    if !mount.is_file_size_allowed(meta.len()).await {
                        tracing::debug!(
                            target: "drive::sync",
                            path = %rel.display(),
                            size = meta.len(),
                            "Skipping upload: file exceeds size limit"
                        );
                        continue;
                    }
                }
                mount.task_queue.enqueue(TaskPayload::upload(local_path)).await?;
            }
            // New remote file → download
            (false, false, true) => {
                if let Some(rf) = remote_map.get(rel) {
                    if is_uploading(rf) {
                        tracing::debug!(
                            target: "drive::sync",
                            path = %rel.display(),
                            "Skipping download: remote file is still being uploaded"
                        );
                        continue;
                    }
                    if !mount.is_file_size_allowed(rf.size as u64).await {
                        tracing::debug!(
                            target: "drive::sync",
                            path = %rel.display(),
                            size = rf.size,
                            "Skipping download: file exceeds size limit"
                        );
                        continue;
                    }
                    let mut payload = TaskPayload::download(local_path).with_totals(0, rf.size);
                    if let Some(etag) = &rf.primary_entity {
                        payload = payload
                            .with_custom_state(serde_json::json!({ "remote_etag": etag }));
                    }
                    mount.task_queue.enqueue(payload).await?;
                }
            }
            // Exists on both sides but not tracked → one file, marked as
            // synced in DB, or two: the user picks one, as for an edit on
            // both sides.
            (false, true, true) => {
                if let (Some(rf), Some(uuid)) = (remote_map.get(rel), drive_uuid) {
                    // The server has no content to compare with yet: this
                    // file's own upload most of the time.
                    if is_uploading(rf) {
                        resume_cut_upload(mount, local_path).await?;
                        continue;
                    }
                    match untracked::same_at_a_glance(&local_path, rf) {
                        Ok(Some(same)) => {
                            untracked::track(&mount.inventory, uuid, &local_path, rf, same)?;
                            if !same {
                                tracing::warn!(
                                    target: "drive::sync",
                                    path = %rel.display(),
                                    remote_size = rf.size,
                                    "Conflict detected: a file not yet synced differs between local and remote"
                                );
                                crate::utils::toast::queue_conflict_toast(&mount.id, &local_path);
                                mount.task_queue.notifier().notify();
                            }
                        }
                        // Same size, changed at different times: the download
                        // task compares them, and only transfers what that takes.
                        Ok(None) => {
                            mount.task_queue.enqueue(download_payload(local_path, rf)).await?;
                        }
                        // Gone since the walk: the next sync sees it.
                        Err(e) => {
                            tracing::debug!(target: "drive::sync", path = %rel.display(), error = %format_args!("{e:#}"), "Skipping a file that cannot be read");
                        }
                    }
                }
            }
            // Already tracked and present everywhere → check for modifications
            (true, true, true) => {
                if let (Some(db_entry), Some(rf)) = (db_map.get(rel), remote_map.get(rel)) {
                    if db_entry.is_gone_from_server() {
                        // Restored from the server's trash: synced as before.
                        mount.inventory.set_gone_from_server(db_entry, false)?;
                    }
                    // The user chose this version over the server's, and the
                    // upload did not get through (paused, app quit, refused):
                    // queue it again (a no-op while it is still queued).
                    if db_entry.conflict_state == Some(crate::inventory::ConflictState::Override) {
                        mount
                            .task_queue
                            .enqueue(TaskPayload::upload(local_path).with_force_override(true))
                            .await?;
                        continue;
                    }
                    // Files with an unresolved conflict are frozen: no transfer
                    // until the user resolves them.
                    if db_entry.conflict_state.is_some() {
                        tracing::debug!(
                            target: "drive::sync",
                            path = %rel.display(),
                            "Skipping transfer: file has an unresolved conflict"
                        );
                        continue;
                    }

                    // Check if remote was modified (etag changed)
                    let remote_etag = rf.primary_entity.clone().unwrap_or_default();
                    let remote_changed = !remote_etag.is_empty()
                        && !db_entry.etag.is_empty()
                        && remote_etag != db_entry.etag;
                    let local_changed = db_entry.is_locally_modified(&local_path);

                    // Taken for synced while its own upload was under way
                    // (see `UploadTask::execute`). A new version cut short
                    // still shows as a local change below.
                    if is_uploading(rf) && !local_changed {
                        resume_cut_upload(mount, local_path).await?;
                        continue;
                    }

                    // Both sides modified since last sync → conflict, let the user decide
                    if remote_changed && local_changed {
                        tracing::warn!(
                            target: "drive::sync",
                            path = %rel.display(),
                            db_etag = %db_entry.etag,
                            remote_etag = %remote_etag,
                            "Conflict detected: both local and remote modified since last sync"
                        );
                        mount
                            .inventory
                            .mark_as_conflicted(
                                &path_str,
                                Some(crate::inventory::ConflictState::Pending),
                            )
                            .context("Failed to persist conflict state in inventory")?;
                        crate::utils::toast::queue_conflict_toast(&mount.id, &local_path);
                        mount.task_queue.notifier().notify();
                        continue;
                    }

                    if remote_changed {
                        if !mount.is_file_size_allowed(rf.size as u64).await {
                            tracing::debug!(
                                target: "drive::sync",
                                path = %rel.display(),
                                size = rf.size,
                                "Skipping download: file exceeds size limit"
                            );
                            continue;
                        }
                        tracing::info!(
                            target: "drive::sync",
                            path = %rel.display(),
                            db_etag = %db_entry.etag,
                            remote_etag = %remote_etag,
                            "Remote file modified since last sync, downloading"
                        );
                        let mut payload =
                            TaskPayload::download(local_path).with_totals(0, rf.size);
                        if !remote_etag.is_empty() {
                            payload = payload.with_custom_state(
                                serde_json::json!({ "remote_etag": remote_etag }),
                            );
                        }
                        mount.task_queue.enqueue(payload).await?;
                    } else if local_changed {
                        let local_size = std::fs::metadata(&local_path)
                            .map(|m| m.len() as i64)
                            .unwrap_or(0);
                        if !mount.is_file_size_allowed(local_size as u64).await {
                            tracing::debug!(
                                target: "drive::sync",
                                path = %rel.display(),
                                size = local_size,
                                "Skipping upload: file exceeds size limit"
                            );
                            continue;
                        }
                        tracing::info!(
                            target: "drive::sync",
                            path = %rel.display(),
                            db_size = db_entry.size,
                            local_size = local_size,
                            "Local file modified since last sync, uploading"
                        );
                        mount.task_queue.enqueue(TaskPayload::upload(local_path)).await?;
                    }
                }
            }
            (false, false, false) => {}
        }
    }

    if !delete_candidates.is_empty() {
        if propagate::is_mass_deletion(delete_candidates.len(), db_set.len()) {
            mount.hold_mass_deletion(delete_candidates.len()).await;
        } else {
            let units = propagate::deletion_units(
                &delete_candidates,
                remote_map.keys(),
                &remote_folders,
                |rel| local_root.join(rel).exists(),
                |rel| !ignore.is_match(local_root.join(rel)),
            );
            for unit in units {
                let unit = spelling.get(&unit).or(folder_spelling.get(&unit)).unwrap_or(&unit);
                mount.task_queue.enqueue(TaskPayload::delete(local_root.join(unit))).await?;
            }
        }
    }

    tracing::info!(target: "drive::sync", id = %mount.id, "Full sync complete");
    Ok(())
}

/// Page size used for the very first request. The server advertises its own
/// limit in `props.max_page_size`, but that only arrives *with* a response, so
/// the first call has to guess conservatively.
const INITIAL_PAGE_SIZE: i32 = 100;

/// List all remote files recursively starting from `base`.
///
/// Every directory is read to its last page. Cloudreve paginates either by
/// offset or by cursor depending on the storage policy; `list_files_all` handles
/// both and reports whether more remains. Stopping early would not just miss
/// files: an already-synced file that fell past the boundary would look deleted
/// from the server, lose its inventory row, and get re-uploaded on the next pass.
pub(crate) async fn list_remote_recursive(client: &cloudreve_api::Client, base: &CrUri) -> Result<Vec<FileResponse>> {
    let mut all = Vec::new();
    let mut dirs = vec![base.clone()];
    // Learned from the first response, then reused for every later directory.
    let mut server_page_size: Option<i32> = None;

    while let Some(dir) = dirs.pop() {
        let uri = dir.to_string();
        // Frozen for the whole directory: changing the page size mid-listing
        // would shift the offset windows and skip or duplicate entries.
        let page_size = server_page_size.unwrap_or(INITIAL_PAGE_SIZE);
        let mut previous: Option<ListAllRes<ListResponse>> = None;
        let mut last_position: Option<(i32, Option<String>)> = None;

        loop {
            let mut response = client
                .list_files_all(previous.as_ref(), &uri, page_size)
                .await
                .context("Failed to list remote directory")?;

            if server_page_size.is_none() && response.res.props.max_page_size > 0 {
                server_page_size = Some(response.res.props.max_page_size);
            }

            for item in std::mem::take(&mut response.res.files) {
                if item.file_type == file_type::FOLDER {
                    if let Ok(child_uri) = CrUri::new(&item.path) {
                        dirs.push(child_uri);
                    }
                }
                all.push(item);
            }

            if !response.more {
                break;
            }

            // A server that keeps announcing more pages while handing back the
            // same position would loop forever; fail loudly instead.
            let position = (
                response.res.pagination.page,
                response.res.pagination.next_token.clone(),
            );
            if last_position.as_ref() == Some(&position) {
                anyhow::bail!("Remote listing of {uri} is not advancing past page {}", position.0);
            }
            last_position = Some(position);

            previous = Some(response);
        }
    }

    Ok(all)
}

/// Read the last-known synced state for a drive, off the runtime thread.
///
/// Diesel is a synchronous driver and this query loads every row for the drive,
/// so on a large inventory it holds whichever thread calls it for the duration.
async fn load_db_entries(
    inventory: std::sync::Arc<crate::inventory::InventoryDb>,
    drive_id: String,
) -> Result<Vec<FileMetadata>> {
    tokio::task::spawn_blocking(move || inventory.query_all_for_drive(&drive_id))
        .await
        .context("Inventory read panicked")?
}

/// Walk local directory and collect all file paths (excluding directories).
///
/// Refuses to scan a root that is not a reachable directory. An ejected volume,
/// an unmounted share or a deleted folder would otherwise scan as empty, and the
/// 3-way merge would read that as the user having deleted every file: the whole
/// inventory gets purged, local-only files are re-uploaded when the volume comes
/// back, and edits made in the meantime are re-registered against the remote
/// etag and never uploaded. An empty *reachable* folder stays legitimate.
///
/// Runs on the blocking pool. Every `read_dir`/`is_dir` here is a synchronous
/// syscall, and on a large sync folder the walk takes long enough that doing it
/// on a runtime thread stalls every other task on that thread — downloads,
/// uploads and the UI's status polling included.
pub(crate) async fn walk_local(root: PathBuf) -> Result<Vec<PathBuf>> {
    tokio::task::spawn_blocking(move || {
        if !root.is_dir() {
            anyhow::bail!(
                "Sync folder is not reachable: {} (deleted, or its volume is not mounted)",
                root.display()
            );
        }
        let mut files = Vec::new();
        let device = device_of(&root);
        walk_dir_recursive(&root, device, &mut files)?;
        Ok(files)
    })
    .await
    .context("Local walk panicked")?
}

/// The device (`st_dev`) `path` lives on, `None` when it cannot be read.
fn device_of(path: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).ok().map(|m| m.dev())
}

/// `device`: the sync folder's. A directory on another device is a volume
/// mounted inside the folder (an external disk, a network share, another
/// drive's on-demand mount): not part of this drive. Walking into it would
/// upload all of it, and unmounting it would then look like the user
/// deleting every file.
fn walk_dir_recursive(dir: &Path, device: Option<u64>, files: &mut Vec<PathBuf>) -> Result<()> {
    // Only the root is a hard requirement; a subdirectory removed mid-walk is
    // ordinary churn, not a reason to abort the whole sync.
    if !dir.is_dir() {
        return Ok(());
    }
    for entry in std::fs::read_dir(dir).context("Failed to read directory")? {
        let entry = entry?;
        let path = entry.path();
        // Links are not followed: see `crosses_symlink`.
        if entry.file_type()?.is_symlink() {
            continue;
        }
        if path.is_dir() {
            if device.is_some() && device_of(&path) != device {
                tracing::debug!(target: "drive::sync", path = %path.display(), "Not scanning a volume mounted inside the sync folder");
                continue;
            }
            walk_dir_recursive(&path, device, files)?;
        } else if !is_partial_download(&path) {
            // A download in flight is not a local file the user created.
            files.push(path);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use notify_debouncer_full::DebouncedEvent;
    use notify_debouncer_full::notify::event::{
        CreateKind, Event, EventKind, ModifyKind, RemoveKind,
    };
    use std::time::Instant;

    fn ev(kind: EventKind, path: &str) -> DebouncedEvent {
        DebouncedEvent::new(Event::new(kind).add_path(PathBuf::from(path)), Instant::now())
    }

    /// Partial downloads live inside the sync folder while they are being
    /// written. Treating one as a local change would upload a half-written
    /// file back to the server.
    #[test]
    fn partial_downloads_are_not_reported_as_local_changes() {
        let grouped = group_fs_events(vec![
            ev(EventKind::Create(CreateKind::File), "/sync/.cloudreve-part-abc123"),
            ev(EventKind::Modify(ModifyKind::Any), "/sync/.cloudreve-part-abc123"),
            ev(EventKind::Create(CreateKind::File), "/sync/real.txt"),
        ]);

        assert_eq!(grouped.changed, vec![PathBuf::from("/sync/real.txt")]);
    }

    /// Nor may a partial download be picked up by the local scan: full_sync
    /// would see an untracked local file and upload it.
    #[tokio::test]
    async fn the_local_scan_skips_partial_downloads() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("real.txt"), b"x").unwrap();
        std::fs::write(dir.path().join(".cloudreve-part-abc123"), b"x").unwrap();

        let found = walk_local(dir.path().to_path_buf()).await.unwrap();

        assert_eq!(found, vec![dir.path().join("real.txt")]);
    }

    fn sized(size: i64) -> FileResponse {
        FileResponse { size, ..Default::default() }
    }

    /// Only files missing locally have to be written to disk.
    #[test]
    fn files_already_present_locally_do_not_count_towards_the_download_size() {
        let here = sized(300);
        let missing = sized(700);
        let remote = HashMap::from([
            (PathBuf::from("here.bin"), &here),
            (PathBuf::from("missing.bin"), &missing),
        ]);
        let local = HashSet::from([PathBuf::from("here.bin")]);

        assert_eq!(bytes_to_download(&remote, &local), 700);
    }

    /// A remote far larger than u64 can express must not wrap around to a
    /// small number and defeat the guard.
    #[test]
    fn absurd_remote_sizes_saturate_instead_of_overflowing() {
        let a = sized(i64::MAX);
        let b = sized(i64::MAX);
        let c = sized(i64::MAX);
        let remote = HashMap::from([
            (PathBuf::from("a"), &a),
            (PathBuf::from("b"), &b),
            (PathBuf::from("c"), &c),
        ]);

        assert_eq!(bytes_to_download(&remote, &HashSet::new()), u64::MAX);
    }

    /// An editor that saves via "write temp + delete + recreate" must end up
    /// as a change, not a deletion — otherwise the file would vanish.
    #[test]
    fn delete_then_recreate_is_a_change() {
        let grouped = group_fs_events(vec![
            ev(EventKind::Remove(RemoveKind::File), "/sync/doc.txt"),
            ev(EventKind::Create(CreateKind::File), "/sync/doc.txt"),
        ]);

        assert_eq!(grouped.changed, vec![PathBuf::from("/sync/doc.txt")]);
        assert!(grouped.deleted.is_empty());
    }

    /// A file created then deleted within the debounce window is a deletion:
    /// it must not be uploaded.
    #[test]
    fn create_then_delete_is_a_deletion() {
        let grouped = group_fs_events(vec![
            ev(EventKind::Create(CreateKind::File), "/sync/tmp.bin"),
            ev(EventKind::Modify(ModifyKind::Any), "/sync/tmp.bin"),
            ev(EventKind::Remove(RemoveKind::File), "/sync/tmp.bin"),
        ]);

        assert!(grouped.changed.is_empty());
        assert_eq!(grouped.deleted, vec![PathBuf::from("/sync/tmp.bin")]);
    }

    fn rename(from: &str, to: &str) -> DebouncedEvent {
        use notify_debouncer_full::notify::event::RenameMode;
        DebouncedEvent::new(
            Event::new(EventKind::Modify(ModifyKind::Name(RenameMode::Both)))
                .add_path(PathBuf::from(from))
                .add_path(PathBuf::from(to)),
            Instant::now(),
        )
    }

    /// A rename the watcher paired up must reach the server as a rename,
    /// not as an upload of the new name: neither path is a "change".
    #[test]
    fn a_paired_rename_is_a_rename_not_a_change() {
        let grouped = group_fs_events(vec![rename("/sync/draft.txt", "/sync/final.txt")]);

        assert_eq!(grouped.renamed, vec![(PathBuf::from("/sync/draft.txt"), PathBuf::from("/sync/final.txt"))]);
        assert!(grouped.changed.is_empty(), "{:?}", grouped.changed);
        assert!(grouped.deleted.is_empty());
    }

    /// Our own download lands with a rename from its partial file: that is
    /// a new local file, never a rename to send to the server.
    #[test]
    fn a_download_landing_is_not_a_rename() {
        let grouped = group_fs_events(vec![rename("/sync/.cloudreve-part-abc", "/sync/photo.jpg")]);

        assert!(grouped.renamed.is_empty());
        assert_eq!(grouped.changed, vec![PathBuf::from("/sync/photo.jpg")]);
    }

    /// Moved out of the watched folder (to the Trash, to the Desktop): the
    /// watcher only sees it leave — a deletion.
    #[test]
    fn a_move_out_of_the_folder_is_a_deletion() {
        use notify_debouncer_full::notify::event::RenameMode;
        let grouped = group_fs_events(vec![ev(EventKind::Modify(ModifyKind::Name(RenameMode::From)), "/sync/old.txt")]);

        assert_eq!(grouped.deleted, vec![PathBuf::from("/sync/old.txt")]);
        assert!(grouped.changed.is_empty());
    }

    /// Renamed twice before the batch went out: one move, first name to
    /// last.
    #[test]
    fn a_rename_chain_is_one_move() {
        let grouped = group_fs_events(vec![rename("/sync/a.txt", "/sync/b.txt"), rename("/sync/b.txt", "/sync/c.txt")]);

        assert_eq!(grouped.renamed, vec![(PathBuf::from("/sync/a.txt"), PathBuf::from("/sync/c.txt"))]);
    }

    /// Repeated modifications of the same file collapse into a single change.
    #[test]
    fn repeated_modifications_are_deduplicated() {
        let grouped = group_fs_events(vec![
            ev(EventKind::Modify(ModifyKind::Any), "/sync/log.txt"),
            ev(EventKind::Modify(ModifyKind::Any), "/sync/log.txt"),
            ev(EventKind::Modify(ModifyKind::Any), "/sync/log.txt"),
        ]);

        assert_eq!(grouped.changed.len(), 1);
        assert!(grouped.deleted.is_empty());
    }

    /// The local walk must not run on the runtime thread.
    ///
    /// A single-threaded runtime only polls other tasks when the current one
    /// yields. So a task spawned just before the walk can only have run if the
    /// walk reached an await point — which is exactly what offloading to the
    /// blocking pool provides. Called inline, the walk never yields and the flag
    /// stays false however long it takes. No timing involved: the assertion
    /// distinguishes the two implementations outright.
    #[tokio::test(flavor = "current_thread")]
    async fn the_local_walk_yields_to_the_runtime() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.txt"), b"x").unwrap();

        let ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = ran.clone();
        tokio::spawn(async move {
            flag.store(true, std::sync::atomic::Ordering::SeqCst);
        });

        let files = walk_local(dir.path().to_path_buf()).await.unwrap();

        assert_eq!(files.len(), 1);
        assert!(
            ran.load(std::sync::atomic::Ordering::SeqCst),
            "the local walk blocked the runtime: a concurrently spawned task never got to run"
        );
    }

    /// Same requirement for the inventory read. Diesel is a synchronous driver:
    /// `query_all_for_drive` loads every row for the drive and holds the calling
    /// thread for the whole query.
    #[tokio::test(flavor = "current_thread")]
    async fn the_inventory_read_yields_to_the_runtime() {
        let dir = tempfile::tempdir().unwrap();
        let db = std::sync::Arc::new(
            crate::inventory::InventoryDb::with_path(dir.path().join("meta.db")).unwrap(),
        );

        let ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = ran.clone();
        tokio::spawn(async move {
            flag.store(true, std::sync::atomic::Ordering::SeqCst);
        });

        let entries = load_db_entries(db, Uuid::new_v4().to_string()).await.unwrap();

        assert!(entries.is_empty());
        assert!(
            ran.load(std::sync::atomic::Ordering::SeqCst),
            "the inventory read blocked the runtime: a concurrently spawned task never got to run"
        );
    }
}
