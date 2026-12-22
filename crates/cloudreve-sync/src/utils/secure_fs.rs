//! Helpers for persisting sensitive data (OAuth tokens, credentials) with
//! restrictive filesystem permissions so other local users cannot read them.

use anyhow::{Context, Result};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Write `contents` to `path`, ensuring the file is only readable and writable
/// by the current user (mode `0600` on Unix), and never half-written: the new
/// content goes to a temporary file next to it, reaches the disk, and then
/// takes the name in one step. A crash, a power cut or a full disk leaves the
/// previous content, not an empty or cut file.
///
/// The permissions are those of the new file, so a file created before this
/// hardening (with the default `0644` umask) is tightened on the next save.
pub fn write_private<P: AsRef<Path>, C: AsRef<[u8]>>(path: P, contents: C) -> Result<()> {
    use std::io::Write;
    static COUNTER: AtomicU64 = AtomicU64::new(0);

    let path = path.as_ref();
    // A link (a config kept in a dotfiles folder) stays one: its target is
    // what gets replaced.
    let target = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let name = target.file_name().unwrap_or_default().to_string_lossy().to_string();
    let temp = target.with_file_name(format!(
        ".{name}.tmp-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));

    let written = (|| {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            // 0600 from the start: it never exists with loose permissions.
            options.mode(0o600);
        }
        let mut f = options.open(&temp)?;
        f.write_all(contents.as_ref())?;
        f.sync_all()?;
        std::fs::rename(&temp, &target)
    })();
    if let Err(e) = written {
        let _ = std::fs::remove_file(&temp);
        return Err(e).with_context(|| format!("Failed to write file {}", path.display()));
    }
    // The rename itself reaches the disk with the folder. Best effort: the
    // content is safe either way.
    if let Some(dir) = target.parent().and_then(|d| std::fs::File::open(d).ok()) {
        let _ = dir.sync_all();
    }
    Ok(())
}

/// Where `write_with_backup` keeps the last good copy of `path`.
fn backup_path(path: &Path) -> PathBuf {
    path.with_file_name(format!("{}.bak", path.file_name().unwrap_or_default().to_string_lossy()))
}

/// [`write_private`], plus a second copy next to the file for
/// [`load_or_recover`] to fall back on.
pub fn write_with_backup(path: &Path, contents: &str) -> Result<()> {
    write_private(path, contents)?;
    if let Err(e) = write_private(backup_path(path), contents) {
        tracing::warn!(target: "secure_fs", path = %path.display(), error = %format_args!("{e:#}"), "Failed to keep a backup copy");
    }
    Ok(())
}

/// What [`load_or_recover`] found.
#[derive(Debug, PartialEq)]
pub enum Loaded<T> {
    /// No such file.
    Missing,
    Intact(T),
    /// The file was damaged: set aside, and replaced by its last good copy.
    Restored(T),
    /// The file was damaged and set aside, and there is no usable copy.
    Lost,
}

/// Reads `path`, written by [`write_with_backup`]. A file that cannot be read
/// or that `parse` refuses is kept next to it as `<name>.damaged-<time>`, for
/// whoever wants to look into it, and its last good copy takes its place.
pub fn load_or_recover<T>(path: &Path, parse: impl Fn(&str) -> Result<T>) -> Loaded<T> {
    let backup = backup_path(path);
    let read = std::fs::read_to_string(path);
    if read.as_ref().is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound) {
        return Loaded::Missing;
    }
    let error = match read.context("cannot be read").and_then(|content| Ok((parse(&content)?, content))) {
        Ok((value, content)) => {
            // The first launch with backups, or a file edited by hand.
            if std::fs::read_to_string(&backup).ok().as_deref() != Some(content.as_str()) {
                let _ = write_private(&backup, &content);
            }
            return Loaded::Intact(value);
        }
        Err(e) => e,
    };

    let good = std::fs::read_to_string(&backup).ok().and_then(|content| Some((parse(&content).ok()?, content)));
    let aside = path.with_file_name(format!(
        "{}.damaged-{}",
        path.file_name().unwrap_or_default().to_string_lossy(),
        chrono::Local::now().format("%Y%m%d-%H%M%S")
    ));
    // This can run before the log file is open (the settings are what says
    // where logs go), hence stderr too.
    eprintln!("{} is damaged ({error:#}), kept as {}", path.display(), aside.display());
    tracing::error!(target: "secure_fs", path = %path.display(), aside = %aside.display(), error = %format_args!("{error:#}"), restored = good.is_some(), "Damaged file set aside");

    match good {
        Some((value, content)) => {
            // Linked, not moved: should the app die right here, the damaged
            // file is still there to be recovered from the next time.
            if std::fs::hard_link(path, &aside).is_err() {
                let _ = std::fs::rename(path, &aside);
            }
            let _ = write_private(path, &content);
            Loaded::Restored(value)
        }
        None => {
            let _ = std::fs::rename(path, &aside);
            Loaded::Lost
        }
    }
}

/// Restrict an existing file to owner-only read/write (`0600`) on Unix.
/// No-op on non-Unix platforms.
pub fn restrict_file<P: AsRef<Path>>(path: P) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let path = path.as_ref();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("Failed to set permissions on {}", path.display()))?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

/// Creates `path` and any missing parent as owner-only (`0700` on Unix)
/// directories. Only what this call creates gets that mode: a folder that
/// already exists — one the user picked — keeps its own permissions.
pub fn create_private_dir_all<P: AsRef<Path>>(path: P) -> std::io::Result<()> {
    let path = path.as_ref();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new().recursive(true).mode(0o700).create(path)
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(path)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn credential_file_is_written_owner_only() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("drives.json");
        write_private(&file, b"{\"token\":\"secret\"}").unwrap();
        let mode = std::fs::metadata(&file).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "credential file must not be group/world readable");
    }

    #[test]
    fn rewriting_tightens_existing_world_readable_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("drives.json");
        std::fs::write(&file, b"old").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
        write_private(&file, b"new").unwrap();
        let mode = std::fs::metadata(&file).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> =
            std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().to_string()).collect();
        names.sort();
        names
    }

    /// A reader (or a crash) at any moment finds one whole version: whoever
    /// had the old file open still reads all of it after the save.
    #[test]
    fn a_save_replaces_the_file_in_one_step() {
        use std::io::Read;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("drives.json");
        write_private(&file, b"the previous version").unwrap();
        let mut open = std::fs::File::open(&file).unwrap();

        write_private(&file, b"new").unwrap();

        let mut seen = String::new();
        open.read_to_string(&mut seen).unwrap();
        assert_eq!(seen, "the previous version", "the file was emptied in place");
        assert_eq!(std::fs::read(&file).unwrap(), b"new");
        assert_eq!(names(dir.path()), vec!["drives.json"], "no temporary file left");
    }

    /// A save that cannot be done (disk full, folder read-only) reports it
    /// and leaves the previous version.
    #[test]
    fn a_failed_save_keeps_the_previous_version() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("drives.json");
        write_private(&file, b"the previous version").unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500)).unwrap();

        let saved = write_private(&file, b"new");

        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(saved.is_err());
        assert_eq!(std::fs::read(&file).unwrap(), b"the previous version");
    }

    #[test]
    fn a_linked_file_stays_a_link() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("dotfiles.json");
        std::fs::write(&real, b"old").unwrap();
        let link = dir.path().join("config.json");
        std::os::unix::fs::symlink(&real, &link).unwrap();

        write_private(&link, b"new").unwrap();

        assert!(link.symlink_metadata().unwrap().file_type().is_symlink());
        assert_eq!(std::fs::read(&real).unwrap(), b"new");
    }

    fn number(content: &str) -> Result<u32> {
        Ok(content.trim().parse()?)
    }

    #[test]
    fn a_damaged_file_gives_way_to_its_last_good_copy_and_is_kept_aside() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("n.json");
        write_with_backup(&file, "41").unwrap();
        write_with_backup(&file, "42").unwrap();
        // What a power cut leaves of a file written in place.
        std::fs::write(&file, b"").unwrap();

        assert_eq!(load_or_recover(&file, number), Loaded::Restored(42));

        assert_eq!(load_or_recover(&file, number), Loaded::Intact(42), "put back for the next launch");
        let aside: Vec<_> = names(dir.path()).into_iter().filter(|n| n.starts_with("n.json.damaged-")).collect();
        assert_eq!(aside.len(), 1);
        assert_eq!(std::fs::read(dir.path().join(&aside[0])).unwrap(), b"");
        let mode = std::fs::metadata(dir.path().join("n.json.bak")).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "the copy holds the same tokens");
    }

    #[test]
    fn a_damaged_file_without_a_copy_is_kept_aside() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("n.json");
        std::fs::write(&file, b"12, or so").unwrap();

        assert_eq!(load_or_recover(&file, number), Loaded::Lost);

        assert_eq!(load_or_recover(&file, number), Loaded::Missing, "the next launch starts afresh");
        let names = names(dir.path());
        assert_eq!(names.len(), 1, "{names:?}");
        assert_eq!(std::fs::read(dir.path().join(&names[0])).unwrap(), b"12, or so");
    }

    /// A file saved by a version without backups gets one at its first read.
    #[test]
    fn a_file_from_an_older_version_is_backed_up_when_read() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("n.json");
        std::fs::write(&file, b"7").unwrap();
        assert_eq!(load_or_recover(&file, number), Loaded::Intact(7));

        std::fs::write(&file, b"garbage").unwrap();
        assert_eq!(load_or_recover(&file, number), Loaded::Restored(7));
    }
}

/// Restrict a directory to owner-only access (`0700`) on Unix so its contents
/// (config, credentials) are not enumerable by other local users.
/// No-op on non-Unix platforms.
pub fn restrict_dir<P: AsRef<Path>>(path: P) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let path = path.as_ref();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("Failed to set permissions on {}", path.display()))?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}
