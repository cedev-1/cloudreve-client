//! Files deleted while an app still has them open, on the NFS mount.
//!
//! POSIX keeps such a file readable until its last close, which NFSv3 (no
//! OPEN, no CLOSE) cannot do: the macOS client renames it to `.nfs.<id>`
//! instead, and removes that when the last descriptor closes. Passed on as
//! is, that put `.nfs.*` files in the cloud: scratch files uploaded under
//! that name, and leftovers for good when the app or the Mac stopped before
//! the close.
//!
//! So while one is open it is not listed, and its local changes are not
//! uploaded. Its bytes stay readable all along, and its folder can be renamed. A file the server
//! already has IS renamed there meanwhile — deleting it at once would lose
//! what the app has not read yet. Every such path is written down before
//! the rename, and what is left is deleted at unmount or at the next mount.
//!
//! Whoever would start an upload asks [`is_deleted_open_path`] first: the
//! flush of files left open, the retries, the resume at launch.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use cloudreve_api::models::uri::{canonical_uri, child_uri, names_under, uri_name};

use crate::tree::NodeId;
use crate::vfs::Vfs;

/// Whether the macOS client made this name up for a deleted open file:
/// `.nfs.` then hexadecimal counters (`nfs_vnops.c`, `nfs_sillyrename`).
pub(crate) fn is_deleted_open_name(name: &str) -> bool {
    name.strip_prefix(".nfs.")
        .is_some_and(|id| id.len() >= 4 && id.bytes().all(|b| b.is_ascii_hexdigit() || b == b'.'))
}

/// [`is_deleted_open_name`] for the file at `remote_path`: nobody can see it
/// any more, so its draft is never uploaded (`crate::writeback`).
pub(crate) fn is_deleted_open_path(remote_path: &str) -> bool {
    is_deleted_open_name(&uri_name(remote_path))
}

struct DeletedFile {
    parent: NodeId,
    name: String,
    path: String,
}

pub(crate) struct DeletedOpenFiles {
    vfs: Arc<Vfs>,
    journal: Option<PathBuf>,
    /// The remote paths in the journal.
    paths: std::sync::Mutex<BTreeSet<String>>,
    files: tokio::sync::Mutex<HashMap<NodeId, DeletedFile>>,
    /// Held across a rename to a `.nfs.` name and across the removal of each
    /// leftover, so a leftover's name reused meanwhile is never deleted.
    renaming: tokio::sync::Mutex<()>,
}

impl DeletedOpenFiles {
    /// `journal` holds the paths across restarts; without one (tests) they
    /// are only remembered in memory.
    pub(crate) fn new(vfs: Arc<Vfs>, journal: Option<PathBuf>) -> Arc<Self> {
        let paths = journal
            .as_ref()
            .and_then(|path| std::fs::read(path).ok())
            .and_then(|raw| serde_json::from_slice::<Vec<String>>(&raw).ok())
            .unwrap_or_default();
        Arc::new(Self {
            vfs,
            journal,
            paths: std::sync::Mutex::new(paths.into_iter().collect()),
            files: Default::default(),
            renaming: Default::default(),
        })
    }

    /// The client deletes `name`, still open: renames it to `new_name`, a
    /// [`is_deleted_open_name`] name in the same folder.
    pub(crate) async fn rename(&self, parent: NodeId, name: &str, new_name: &str) -> Result<()> {
        let _renaming = self.renaming.lock().await;
        let folder = self.vfs.tree().getattr(parent).await?;
        let node = self.vfs.lookup(parent, name).await?.map(|(id, _)| id);
        let path = folder.map(|folder| child_uri(&folder.remote_path, new_name));
        if let Some(path) = &path {
            // First: a crash right after the rename must find it. A rename
            // that then fails leaves a path to nothing, dropped later.
            self.update_journal(|paths| paths.insert(path.clone()));
        }
        self.vfs.rename(parent, name, parent, new_name).await?;
        if let (Some(node), Some(path)) = (node, path) {
            let file = DeletedFile { parent, name: new_name.to_string(), path };
            self.files.lock().await.insert(node, file);
        }
        Ok(())
    }

    /// Any other rename. The deleted files inside a folder go along with it:
    /// so must what is written down about them.
    pub(crate) async fn rename_around(&self, parent: NodeId, name: &str, new_parent: NodeId, new_name: &str) -> Result<()> {
        let is_dir = self.vfs.lookup(parent, name).await?.is_some_and(|(_, attr)| attr.is_dir);
        if !is_dir {
            return self.vfs.rename(parent, name, new_parent, new_name).await;
        }
        let _renaming = self.renaming.lock().await;
        // Again: it may have moved while this waited.
        let source = self.vfs.lookup(parent, name).await?;
        let new_folder = self.vfs.tree().getattr(new_parent).await?;
        let (Some((_, source)), Some(new_folder)) = (source, new_folder) else {
            return self.vfs.rename(parent, name, new_parent, new_name).await;
        };
        let from = format!("{}/", source.remote_path);
        let to = format!("{}/", child_uri(&new_folder.remote_path, &crate::tree::to_nfc(new_name)));
        let moved = |path: &str| path.strip_prefix(&from).map(|rest| format!("{to}{rest}"));

        // Both places are written down until the rename is known to be done,
        // as in `rename`.
        let before: Vec<String> = self.paths.lock().unwrap().iter().filter(|path| path.starts_with(&from)).cloned().collect();
        if !before.is_empty() {
            self.update_journal(|paths| {
                paths.extend(before.iter().filter_map(|path| moved(path)));
                true
            });
        }
        self.vfs.rename(parent, name, new_parent, new_name).await?;
        for file in self.files.lock().await.values_mut() {
            if let Some(path) = moved(&file.path) {
                file.path = path;
            }
        }
        if !before.is_empty() {
            self.update_journal(|paths| {
                paths.retain(|path| !before.contains(path));
                true
            });
        }
        Ok(())
    }

    /// The client's last descriptor on a deleted file closed.
    pub(crate) async fn remove(&self, parent: NodeId, name: &str) -> Result<()> {
        let deleted = {
            let mut files = self.files.lock().await;
            let node = files.iter().find(|(_, f)| f.parent == parent && f.name == name).map(|(node, _)| *node);
            node.and_then(|node| files.remove(&node).map(|file| (node, file)))
        };
        let Some((node, file)) = deleted else {
            return self.vfs.unlink(parent, name).await;
        };
        match self.vfs.unlink(parent, name).await {
            Ok(()) => {
                self.update_journal(|paths| paths.remove(&file.path));
                Ok(())
            }
            Err(err) => {
                // The client ignores this. Still hidden, and in the journal:
                // removed at unmount or at the next mount.
                self.files.lock().await.insert(node, file);
                Err(err)
            }
        }
    }

    /// The deleted files of folder `dir`, not to be listed.
    pub(crate) async fn in_folder(&self, dir: NodeId) -> HashSet<NodeId> {
        self.files.lock().await.iter().filter(|(_, f)| f.parent == dir).map(|(node, _)| *node).collect()
    }

    /// Deletes what earlier mounts left behind: what the journal names, and
    /// the drafts of such files, which nothing else would ever end.
    #[cfg_attr(not(target_os = "macos"), allow(dead_code))]
    pub(crate) async fn remove_leftovers(&self) {
        let mut paths = self.paths.lock().unwrap().clone();
        paths.extend(self.vfs.deleted_open_drafts().await);
        for path in paths {
            let _renaming = self.renaming.lock().await;
            if self.files.lock().await.values().any(|f| f.path == path) {
                continue; // open right now
            }
            match self.remove_path(&path).await {
                Ok(()) => self.update_journal(|paths| paths.remove(&path)),
                Err(err) => {
                    tracing::warn!(drive = %self.vfs.drive_label(), err = %format!("{err:#}"), "vfs: a deleted file could not be removed yet");
                }
            }
        }
    }

    /// Unmounted: no descriptor is left, every deleted file can go.
    #[cfg_attr(not(target_os = "macos"), allow(dead_code))]
    pub(crate) async fn remove_all(&self) {
        let files: Vec<(NodeId, String)> =
            self.files.lock().await.values().map(|f| (f.parent, f.name.clone())).collect();
        for (parent, name) in files {
            if let Err(err) = self.remove(parent, &name).await {
                tracing::warn!(drive = %self.vfs.drive_label(), err = %format!("{err:#}"), "vfs: a deleted file could not be removed yet");
            }
        }
        self.remove_leftovers().await;
    }

    #[cfg_attr(not(target_os = "macos"), allow(dead_code))]
    async fn remove_path(&self, path: &str) -> Result<()> {
        let mut folder = self.vfs.tree().root();
        let Some(root) = self.vfs.tree().getattr(folder).await? else { return Ok(()) };
        let Some(mut names) = names_under(&root.remote_path, &canonical_uri(path)) else { return Ok(()) };
        // Whatever the journal says, nothing else is ever deleted here.
        let Some(name) = names.pop().filter(|name| is_deleted_open_name(name)) else { return Ok(()) };
        for ancestor in names {
            match self.vfs.lookup(folder, &ancestor).await? {
                Some((node, _)) => folder = node,
                None => return Ok(()), // gone with its folder
            }
        }
        match self.vfs.lookup(folder, &name).await? {
            Some((_, attr)) if !attr.is_dir => self.vfs.unlink(folder, &name).await,
            _ => Ok(()),
        }
    }

    fn update_journal(&self, change: impl FnOnce(&mut BTreeSet<String>) -> bool) {
        let mut paths = self.paths.lock().unwrap();
        if !change(&mut paths) {
            return;
        }
        let Some(journal) = &self.journal else { return };
        let written = if paths.is_empty() {
            std::fs::remove_file(journal).or_else(|err| match err.kind() {
                std::io::ErrorKind::NotFound => Ok(()),
                _ => Err(err),
            })
        } else {
            let temporary = journal.with_extension("tmp");
            serde_json::to_vec(&paths.iter().collect::<Vec<_>>())
                .map_err(std::io::Error::other)
                .and_then(|raw| std::fs::write(&temporary, raw))
                .and_then(|()| std::fs::rename(&temporary, journal))
        };
        if let Err(err) = written {
            tracing::warn!(journal = %journal.display(), %err, "vfs: cannot record the deleted open files");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_clients_own_names_are_recognized() {
        for name in [".nfs.20051026.0f3c", ".nfs.00000001.0001"] {
            assert!(is_deleted_open_name(name), "{name}");
        }
        for name in [".nfs", ".nfs.", ".nfs.txt", ".nfs.notes.txt", "x.nfs.00000001", ".nfs-00000001"] {
            assert!(!is_deleted_open_name(name), "{name}");
        }
    }
}
