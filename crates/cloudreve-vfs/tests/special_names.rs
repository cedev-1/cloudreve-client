//! Names holding characters a `cloudreve://` uri gives a meaning to, or that
//! have several encoded spellings. The server reads uris with Go's
//! `url.Parse`: sent as is, `Invoice #1.pdf`, `Invoice #2.pdf` and
//! `Invoice #3.pdf` were all the file `Invoice `, each replacing the one
//! before, and `100% done` was refused. The mock reads them the same way
//! (`common::server_path`).

mod common;

use std::time::Duration;

use cloudreve_vfs::tree::NodeId;
use cloudreve_vfs::vfs::{InvalidNameError, Vfs, VfsEvent, DEFAULT_CACHE_MAX_BYTES};
use common::{name_of, remote_file, server_path, uri_of, VfsTestEnv, REMOTE_BASE};
use sha2::{Digest, Sha256};
use tokio::sync::mpsc::UnboundedReceiver;

const NAMES: [&str; 8] =
    ["a b", "\u{e9}", "#1", "100% done", "%20", "a+b", "a&b=c", "\u{1f389}"];

fn open_vfs(env: &VfsTestEnv) -> (Vfs, UnboundedReceiver<VfsEvent>) {
    let (vfs, rx) = Vfs::new(env.client(), REMOTE_BASE.into(), env.cache_dir(), DEFAULT_CACHE_MAX_BYTES).unwrap();
    vfs.set_debounce_for_tests(Duration::from_millis(20));
    (vfs, rx)
}

async fn env() -> VfsTestEnv {
    let env = VfsTestEnv::new().await;
    env.set_remote_files(vec![]).await;
    env.expect_uploads().await;
    env.expect_namespace_ops().await;
    env
}

async fn write_new(vfs: &Vfs, dir: NodeId, name: &str, content: &[u8]) {
    let (_, h) = vfs.create(dir, name).await.unwrap_or_else(|e| panic!("create {name:?}: {e:#}"));
    vfs.write(h, 0, content).await.unwrap();
    vfs.close(h).await.unwrap();
}

async fn names_in(vfs: &Vfs, dir: NodeId) -> Vec<String> {
    let mut names: Vec<String> = vfs.readdir(dir).await.unwrap().into_iter().map(|(_, a)| a.name).collect();
    names.sort();
    names
}

async fn node_of(vfs: &Vfs, dir: NodeId, name: &str) -> NodeId {
    vfs.lookup(dir, name).await.unwrap().unwrap_or_else(|| panic!("{name:?} not found")).0
}

#[tokio::test]
async fn numbered_invoices_all_reach_the_server_each_with_its_own_content() {
    let env = env().await;
    let (vfs, _rx) = open_vfs(&env);
    let root = vfs.tree().root();
    for n in 1..=3 {
        write_new(&vfs, root, &format!("Invoice #{n}.pdf"), format!("invoice number {n}").as_bytes()).await;
        vfs.wait_for_writeback_idle().await;
    }

    let expected = ["Invoice #1.pdf", "Invoice #2.pdf", "Invoice #3.pdf"];
    let mut uploaded = env.uploaded_names();
    uploaded.sort();
    assert_eq!(uploaded, expected);
    for (i, name) in expected.iter().enumerate() {
        let content = format!("invoice number {}", i + 1);
        assert_eq!(env.uploaded_content(name).as_deref(), Some(content.as_bytes()));
        assert_eq!(env.remote_entry(&uri_of(name)).unwrap().0, content.len() as i64);
    }
    vfs.tree().invalidate_path(REMOTE_BASE).await;
    assert_eq!(names_in(&vfs, root).await, expected);
    assert_eq!(vfs.unsynced_file_count().await, 0);
}

#[tokio::test]
async fn a_file_is_created_then_edited_in_place() {
    for name in NAMES {
        let env = env().await;
        let (vfs, mut rx) = open_vfs(&env);
        let root = vfs.tree().root();
        write_new(&vfs, root, name, b"first").await;
        vfs.wait_for_writeback_idle().await;
        assert_eq!(env.uploaded_content(name).as_deref(), Some(&b"first"[..]), "{name:?}");

        // The server's own spelling of the path from here on.
        vfs.tree().invalidate_path(REMOTE_BASE).await;
        let node = node_of(&vfs, root, name).await;
        let h = vfs.open(node).await.unwrap();
        assert_eq!(vfs.read(h, 0, 100).await.unwrap().as_ref(), b"first", "{name:?}");
        vfs.write(h, 5, b" and second").await.unwrap();
        vfs.close(h).await.unwrap();
        vfs.wait_for_writeback_idle().await;

        assert_eq!(env.uploaded_content(name).as_deref(), Some(&b"first and second"[..]), "{name:?}");
        assert_eq!(env.uploaded_names(), vec![name.to_string()], "an edit of {name:?} went elsewhere");
        assert_eq!(names_in(&vfs, root).await, vec![name.to_string()]);
        assert_eq!(vfs.unsynced_file_count().await, 0);
        while let Ok(event) = rx.try_recv() {
            assert!(!matches!(event, VfsEvent::ConflictSaved { .. }), "false conflict on {name:?}: {event:?}");
        }
    }
}

#[tokio::test]
async fn an_atomic_save_replaces_the_file() {
    for name in NAMES {
        let env = env().await;
        env.add_remote_file(name, b"old".to_vec(), "e1").await;
        let (vfs, _rx) = open_vfs(&env);
        let root = vfs.tree().root();
        let temporary = format!("{name}.tmp");
        write_new(&vfs, root, &temporary, b"saved safely").await;
        vfs.rename(root, &temporary, root, name).await.unwrap_or_else(|e| panic!("rename onto {name:?}: {e:#}"));
        vfs.wait_for_writeback_idle().await;

        assert_eq!(env.remote_entry(&uri_of(name)).map(|(size, _)| size), Some(12), "{name:?}");
        assert_eq!(env.remote_entry(&uri_of(&temporary)), None, "{name:?}");
        vfs.tree().invalidate_path(REMOTE_BASE).await;
        assert_eq!(names_in(&vfs, root).await, vec![name.to_string()]);
    }
}

/// A remote file replacing another: the replaced one is moved aside first.
#[tokio::test]
async fn a_server_file_renamed_over_another_takes_its_place() {
    for name in NAMES {
        let env = env().await;
        let source = format!("new {name}");
        env.set_remote_files(vec![remote_file(name, 3, "old"), remote_file(&source, 5, "new")]).await;
        let (vfs, _rx) = open_vfs(&env);
        let root = vfs.tree().root();
        vfs.rename(root, &source, root, name).await.unwrap_or_else(|e| panic!("{name:?}: {e:#}"));

        assert_eq!(env.remote_entry(&uri_of(name)), Some((5, "new".to_string())), "{name:?}");
        assert_eq!(names_in(&vfs, root).await, vec![name.to_string()], "{name:?}");
        assert_eq!(env.delete_call_count(), 1);
    }
}

#[tokio::test]
async fn folders_are_made_renamed_and_removed_with_what_they_hold() {
    for name in NAMES {
        let env = env().await;
        let (vfs, _rx) = open_vfs(&env);
        let root = vfs.tree().root();
        let dir = vfs.mkdir(root, name).await.unwrap_or_else(|e| panic!("mkdir {name:?}: {e:#}"));
        write_new(&vfs, dir, name, b"inside").await;
        vfs.wait_for_writeback_idle().await;
        assert!(env.remote_entry(&uri_of(&format!("{name}/{name}"))).is_some(), "{name:?}");

        let renamed = format!("{name} (2)");
        vfs.rename(root, name, root, &renamed).await.unwrap_or_else(|e| panic!("rename {name:?}: {e:#}"));
        assert_eq!(names_in(&vfs, root).await, vec![renamed.clone()]);
        let file = node_of(&vfs, dir, name).await;
        let h = vfs.open(file).await.unwrap();
        assert_eq!(vfs.read(h, 0, 100).await.unwrap().as_ref(), b"inside", "{name:?}");
        vfs.close(h).await.unwrap();

        // To another folder under another name, then gone.
        vfs.rename(dir, name, root, "out").await.unwrap_or_else(|e| panic!("move {name:?}: {e:#}"));
        assert!(env.remote_entry(&uri_of("out")).is_some(), "{name:?}");
        vfs.rename(root, "out", dir, name).await.unwrap_or_else(|e| panic!("move back {name:?}: {e:#}"));
        assert!(env.remote_entry(&uri_of(&format!("{renamed}/{name}"))).is_some(), "{name:?}");
        vfs.unlink(dir, name).await.unwrap();
        vfs.unlink(root, &renamed).await.unwrap();
        assert_eq!(names_in(&vfs, root).await, Vec::<String>::new());
    }
}

#[tokio::test]
async fn a_change_announced_by_the_server_is_seen_whatever_its_spelling() {
    for name in NAMES {
        let env = env().await;
        env.set_remote_files(vec![remote_file(name, 3, "e1")]).await;
        let (vfs, _rx) = open_vfs(&env);
        let root = vfs.tree().root();
        let node = node_of(&vfs, root, name).await;
        let mut size = 3;
        for spelling in [uri_of(name), lowercase_escapes(&uri_of(name))] {
            size += 1;
            env.set_remote_files(vec![remote_file(name, size, &format!("e{size}"))]).await;
            vfs.remote_changed(&spelling).await;
            assert_eq!(vfs.getattr(node).await.unwrap().unwrap().size, size as u64, "{spelling}");
        }
    }
}

/// `%C3` as `%c3`.
fn lowercase_escapes(uri: &str) -> String {
    let mut parts = uri.split('%');
    let first = parts.next().unwrap_or_default().to_string();
    parts.fold(first, |uri, part| format!("{uri}%{}{}", part[..2].to_lowercase(), &part[2..]))
}

#[tokio::test]
async fn an_edit_racing_a_server_edit_is_kept_as_a_readable_conflict_copy() {
    for name in NAMES {
        let env = env().await;
        env.add_remote_file(name, b"original".to_vec(), "e1").await;
        let (vfs, mut rx) = open_vfs(&env);
        let root = vfs.tree().root();
        let h = vfs.open(node_of(&vfs, root, name).await).await.unwrap();
        vfs.write(h, 0, b"mine!").await.unwrap();
        env.set_remote_etag(name, "e-theirs").await;
        vfs.close(h).await.unwrap();
        vfs.wait_for_writeback_idle().await;

        let copy = loop {
            match rx.try_recv().unwrap_or_else(|_| panic!("no conflict seen on {name:?}")) {
                VfsEvent::ConflictSaved { original, conflict_copy } => {
                    assert_eq!(server_path(&original), Some(format!("{REMOTE_BASE}/{name}")));
                    break name_of(&conflict_copy);
                }
                _ => {}
            }
        };
        assert!(copy.starts_with(&format!("{name} (conflict 2")), "{copy:?}");
        assert_eq!(env.uploaded_content(&copy).as_deref(), Some(&b"mine!nal"[..]), "{name:?}");
        assert_eq!(env.remote_entry(&uri_of(name)), Some((8, "e-theirs".to_string())), "{name:?}");
        vfs.tree().invalidate_path(REMOTE_BASE).await;
        let mut expected = vec![name.to_string(), copy];
        expected.sort();
        assert_eq!(names_in(&vfs, root).await, expected);
    }
}

#[tokio::test]
async fn a_file_not_uploaded_yet_is_found_again_after_a_restart() {
    for name in NAMES {
        let env = env().await;
        {
            let (vfs, _rx) = open_vfs(&env);
            vfs.set_debounce_for_tests(Duration::from_secs(3600));
            write_new(&vfs, vfs.tree().root(), name, b"only copy").await;
            vfs.shutdown();
        }
        let (vfs, _rx) = open_vfs(&env);
        vfs.wait_for_writeback_idle().await;
        assert_eq!(env.uploaded_content(name).as_deref(), Some(&b"only copy"[..]), "{name:?}");
        assert_eq!(names_in(&vfs, vfs.tree().root()).await, vec![name.to_string()]);
    }
}

/// The draft a version before encoded paths left for `name`, created here.
fn leave_old_draft(env: &VfsTestEnv, name: &str, content: &str) {
    let path = format!("{REMOTE_BASE}/{name}");
    let hash: String = Sha256::digest(path.as_bytes())[..8].iter().map(|b| format!("{b:02x}")).collect();
    let dir = env.cache_dir().join("drafts").join(hash);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("data"), content).unwrap();
    let meta = serde_json::json!({
        "remote_path": path, "base_etag": "", "size": content.len(), "state": "Pending", "last_write_unix": 1780000000,
    });
    std::fs::write(dir.join("draft.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
}

#[tokio::test]
async fn drafts_left_by_an_older_version_upload_under_their_real_names() {
    let env = env().await;
    for name in NAMES {
        leave_old_draft(&env, name, &format!("content of {name}"));
    }
    let (vfs, _rx) = open_vfs(&env);
    vfs.wait_for_writeback_idle().await;

    for name in NAMES {
        let expected = format!("content of {name}");
        assert_eq!(env.uploaded_content(name).as_deref(), Some(expected.as_bytes()), "{name:?}");
    }
    let mut expected = NAMES.map(str::to_string).to_vec();
    expected.sort();
    assert_eq!(names_in(&vfs, vfs.tree().root()).await, expected);
    assert_eq!(vfs.unsynced_file_count().await, 0);
}

/// Refused at once, not kept as a file whose upload fails forever.
#[tokio::test]
async fn names_the_server_never_accepts_are_refused_when_given() {
    let env = env().await;
    env.set_remote_files(vec![remote_file("report.txt", 3, "e1")]).await;
    let (vfs, _rx) = open_vfs(&env);
    let root = vfs.tree().root();
    let refused = |what: &str, result: anyhow::Result<()>| {
        let err = result.err().unwrap_or_else(|| panic!("{what} accepted"));
        assert!(err.downcast_ref::<InvalidNameError>().is_some(), "{what}: {err:#}");
    };
    for name in ["12:30.txt", "what?", "a*b", "a\\b", "say \"hi\"", "a<b", "a>b", "a|b"] {
        refused(&format!("create {name}"), vfs.create(root, name).await.map(|_| ()));
        refused(&format!("mkdir {name}"), vfs.mkdir(root, name).await.map(|_| ()));
        refused(&format!("rename to {name}"), vfs.rename(root, "report.txt", root, name).await);
    }
    assert_eq!(names_in(&vfs, root).await, vec!["report.txt".to_string()]);
    assert_eq!(vfs.unsynced_file_count().await, 0);
    assert_eq!(env.create_file_call_count() + env.rename_call_count() + env.upload_session_count(), 0);

    // Local-only files never go to the server: any name will do.
    write_new(&vfs, root, "._12:30.txt", b"attributes").await;
}

/// Metadata files whose own names need encoding stay on this computer.
#[tokio::test]
async fn lock_files_and_folder_icons_are_never_uploaded() {
    let env = env().await;
    let (vfs, _rx) = open_vfs(&env);
    let root = vfs.tree().root();
    for name in [".~lock.Budget 2026.ods#", "~$report.docx", "Icon\r", "._100% #1.pdf"] {
        write_new(&vfs, root, name, b"local").await;
        assert_eq!(vfs.lookup(root, name).await.unwrap().unwrap().1.size, 5, "{name:?}");
    }
    vfs.wait_for_writeback_idle().await;
    assert_eq!(env.uploaded_names(), Vec::<String>::new());
}

/// Refreshing an open Finder window goes through the disk path, plain names.
#[tokio::test]
async fn folders_are_refreshed_by_their_plain_path() {
    let env = env().await;
    env.set_remote_files(vec![common::remote_dir("Invoices #2026 \u{e9}")]).await;
    let (vfs, _rx) = open_vfs(&env);
    let root = vfs.tree().root();
    let dir = node_of(&vfs, root, "Invoices #2026 \u{e9}").await;
    vfs.readdir(dir).await.unwrap();
    let nudged = vfs.record_nudges_for_tests();
    vfs.remote_changed(&uri_of("Invoices #2026 \u{e9}/100%.pdf")).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(*nudged.lock().unwrap(), vec!["Invoices #2026 \u{e9}".to_string()]);
    vfs.stop_nudging().await;
}
