# Files on demand (Beta)

> [!CAUTION]
> Files on demand is in **Beta**: it may have bugs, use it at your own risk and keep a backup of important files.

When you add a drive, you choose how its files are kept on your computer:

- **Download everything** — every file is copied to your computer and kept in sync. Files open without internet, but use as much disk space as your cloud.
- **Files on demand** (Beta) — all your files and folders show up in the drive folder right away, but they use no disk space until you open them. Opening a file downloads it; files you opened recently stay on your computer, so they open instantly next time.

The drive's folder cannot be your home folder itself, nor any folder that holds the app's own data (`~/.cloudreve`), which includes your sign-in: pick or create a folder inside your home folder.

The choice is made when you add the drive and cannot be changed afterwards. To switch, remove the drive and add it again (your files stay in the cloud).

## What to expect

- **Opening a file** for the first time needs an internet connection. Large files start opening before they are fully downloaded (video and audio players can start right away).
- **Saving or adding a file** works like on any folder. The upload starts a couple of seconds after the app finishes writing, or after 30 seconds without a change in a file the app keeps open. The menu bar / tray popup shows how many files are waiting to upload.
- **Offline**: folders you already browsed and files you already opened stay available. Changes you make are kept and uploaded as soon as the connection is back, also after quitting or restarting the app.
- **Changes made elsewhere** (web interface, another computer) appear in the folder within a few seconds.
- **Same file changed in two places**: nothing is overwritten. Your version is uploaded next to the other one as a *conflicted copy*, and you get a notification. The same happens to a file that was being written when the computer lost power, since its end may be missing.
- **File names**: Cloudreve does not accept `\ / : * ? " < > |` in a name. Such a name is refused as soon as you give it, with an "invalid argument" error (in Finder, a `/` counts as a `:`). A file named that way before this check existed stays in the folder and is uploaded once you rename it.
- **Deleting a file** in the drive folder deletes it from your cloud. The drive has no trash of its own: on macOS, Finder offers *Delete Immediately*; on Linux, the file manager offers to delete permanently (the cloud's own trash still applies if your Cloudreve server has one).
- **Cache**: opened files are kept in `~/.cloudreve/vfs-cache/` (at most 10 GB, less on a nearly full disk); the oldest are removed first. Files with changes not uploaded yet are never removed.
- **Finder tags and other file metadata** (macOS) and file-manager view settings are kept on this computer only and are forgotten when the app quits.
- **Removing the drive** empties the folder on this computer; your files stay in the cloud. If some changes are not uploaded yet, the app warns you first.

## A "Download everything" drive on a folder that already has files

The files already in the folder are matched with those in your cloud by name:

- **Only on one side**: uploaded, or downloaded.
- **The same file on both sides**: kept, nothing is transferred. When the sizes match but not the modification dates, the app compares the contents: small files entirely, large ones (over 768 KB) at their start, middle and end, so it does not have to download them again.
- **Two different files with the same name**: neither is replaced. The popup lists them and lets you keep your version, the cloud's, or both.

The same applies later, whenever a file arrives under a name already taken on the other side. On macOS, a name with accents is the same whichever of the two ways of writing accents it uses.

## Deleting and renaming in a "Download everything" drive

This follows the drive's **Delete and rename in the cloud too** switch, on by default when you add a drive and changeable at any time in **Settings › Drives**. Drives added with an older version keep it off until you turn it on: an update never starts deleting in your cloud by itself. When it is off, nothing you delete here is deleted from your cloud: since the drive keeps a copy of everything in your cloud, a file deleted here is **downloaded again** within about ten minutes (to stop syncing some files, use the ignore patterns), and a renamed file is uploaded again under its new name, while the old name comes back. When it is on:

- **Deleting** a file or folder deletes it from your cloud too, into the Cloudreve trash: restore it from the web interface if it was a mistake. Deleted while the app was closed or offline, it is deleted at the next sync.
- **Renaming or moving** a file or folder inside the drive renames or moves it in your cloud (no second copy under the new name). A rename made while the app was closed is applied as a delete of the old name plus an upload of the new one; the old version stays in the trash.
- **Changed elsewhere first**: if a file you deleted here was changed on the server since it was last synced, the server's version wins: it is downloaded back instead of deleted.
- **Many files at once**: deleting 200 files or more at once, or more than half of the drive, looks like an accident. Nothing is deleted from your cloud and you get a notification; if it was intended, delete them on the web interface.
- Nothing is deleted from your cloud while the drive is paused (deletions made meanwhile are sent when it resumes), nor when the sync folder itself is missing (an unplugged disk, a folder deleted or moved away): see below. Ignored files (system junk, your ignore patterns) never cause a deletion.

### Deleting in the cloud

A file deleted from the web or another device while the app is running and connected is deleted from this computer too, unless you changed it since it was last synced.

If it was deleted while the app was closed or offline, the copy on this computer is **kept**, because it may be the last one, but it is not sent back to your cloud. Delete it here if you no longer need it. If you do want it back in your cloud, save it again or rename it: it is then uploaded as a new file. A file you had already changed is uploaded by itself.

### What is not synced

Symbolic links inside the folder are not followed: neither a linked folder's content nor a linked file is sent to your cloud. If you replace a synced folder with a link to it, its copy in the cloud stays there and simply stops being updated.

### When the sync folder is missing

If the folder of a "Download everything" drive is gone, or is suddenly another, empty folder (a disk that is not mounted), the drive stops and says so, with a **Retry** button. Nothing is deleted in your cloud and nothing is downloaded to the wrong disk. Plug the disk back in, or put the folder back: the drive starts again within five minutes, or right away with **Retry**. If the folder is gone for good, remove the drive and add it again.

Emptying the folder yourself is different: the folder is still the same one, so your deletions are sent to your cloud as described above, even if the app was closed.

The exception is a drive synced to an external disk itself rather than to a folder on it: once none of its synced files is left there, the app cannot tell it from another disk plugged in at the same place, so it stops as above instead of emptying your cloud. Pick a folder on the disk to avoid this.

## Pausing

A paused drive stays paused until you resume it, also after quitting or restarting the app. While it is paused, the folder of a "Files on demand" drive is empty; a "Download everything" drive keeps its files but does not sync them.

## Requirements

- **macOS**: nothing to install. The drive is served by the app itself and mounted with the system's network file system support. The first time, macOS may ask whether Cloudreve can access files on a network volume: click **Allow**.
- **Linux**: FUSE 3 (the `fuse3` package). It is already installed on most desktops; otherwise:
  - Ubuntu / Debian: `sudo apt install fuse3`
  - Fedora: `sudo dnf install fuse3`
  - Arch: `sudo pacman -S fuse3`

  The `.deb` package requires it: install it with `sudo apt install ./Cloudreve*.deb`, which brings FUSE along (`dpkg -i` does not, and leaves the app unconfigured without it). The `.rpm` only recommends it: `sudo dnf install ./Cloudreve*.rpm` installs it unless weak dependencies are turned off. With the AppImage, install it yourself. Your user needs access to `/dev/fuse` (the default on desktop distributions).

## Troubleshooting

When a drive can't be opened, the app says why and what to do, in the popup and in **Settings › Drives**, with a **Retry** button. The usual causes:

| Message | What to do |
|---|---|
| The folder already contains files | Files on demand needs an empty folder. Move its contents elsewhere (or pick another folder), then click Retry. |
| Files on demand needs FUSE | Linux only: install the `fuse3` package (see above), then click Retry. |
| macOS blocked Cloudreve | Open **System Settings › Privacy & Security › Files and Folders**, allow Cloudreve to access **Network Volumes**, then click Retry. |
| The folder is still held by an earlier session | The app was closed abruptly and the old drive is still attached. Close any window or terminal open in that folder, then click Retry. If it keeps happening, restart your computer. |

The drive folder shows as broken or "Transport endpoint is not connected" (Linux) after a crash: just start the app again, it cleans this up by itself.

Detailed logs are in `~/.cloudreve/logs` (**Settings › Open log folder**) — include them when reporting a problem.

For developers: see [vfs-architecture.md](vfs-architecture.md).
