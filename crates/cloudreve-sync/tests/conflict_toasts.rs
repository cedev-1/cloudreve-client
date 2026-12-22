//! A drive added on a folder that already has other versions of its files
//! finds many conflicts at once: the user gets one notification about them,
//! not one per file. Its own file: the notifier is process-wide.

mod common;

use std::time::Duration;

use common::{TestEnv, remote_file};

#[tokio::test(flavor = "multi_thread")]
async fn conflicts_found_together_are_told_in_one_notification() {
    let (tx, mut toasts) = tokio::sync::mpsc::unbounded_channel();
    cloudreve_sync::utils::toast::init_os_notifier(tx);
    let env = TestEnv::new().await;
    let mut remote = Vec::new();
    for i in 0..7 {
        let name = format!("photo-{i}.jpg");
        env.write_local(&name, b"the local one");
        remote.push(remote_file(&name, 4096, &format!("etag-{i}")));
    }
    env.set_remote_files(remote).await;

    env.full_sync().await.unwrap();

    let (title, body) =
        tokio::time::timeout(Duration::from_secs(10), toasts.recv()).await.expect("a notification").unwrap();
    assert!(title.contains('7'), "says how many: {title}");
    assert!(body.contains("Cloudreve"), "says what to do: {body}");
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(toasts.try_recv().is_err(), "one notification only");

    // A single one names its file. (Another drive: the first one stays quiet
    // for a minute.)
    let other = TestEnv::new().await;
    other.write_local("cv.docx", b"the local version");
    other.set_remote_files(vec![remote_file("cv.docx", 4096, "etag-cv")]).await;
    other.full_sync().await.unwrap();
    let (_, body) =
        tokio::time::timeout(Duration::from_secs(10), toasts.recv()).await.expect("a notification").unwrap();
    assert!(body.contains("cv.docx"), "{body}");
}
