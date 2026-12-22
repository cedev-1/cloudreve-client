//! A local file never synced from here, and a file of the same name on the
//! server: one file, or two?
//!
//! Neither side may silently replace the other, so this is decided wherever
//! the two meet: a download finding the local file in its way, an upload the
//! server refuses because the name is taken, and `full_sync`.
//! - Sizes differ → two files: a conflict, the user picks.
//! - Same size, and the local file was last changed when the server's was →
//!   one file. (An upload carries the local modification time along.)
//! - Same size only: compared. Whole up to [`WHOLE_BYTES`], beyond that its
//!   start, middle and end — a drive added again on its old folder must not
//!   cost a second download of everything in it, and two different files of
//!   the very same size that agree in all three places are not something
//!   users run into.
//!
//! One file is adopted as synced, nothing is transferred.

use std::os::unix::fs::FileExt;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use cloudreve_api::{
    Client,
    api::ExplorerApi,
    models::explorer::{FileResponse, FileURLService},
};
use futures::StreamExt;
use uuid::Uuid;

use crate::inventory::{ConflictState, InventoryDb, MetadataEntry, NEVER_SYNCED_ETAG, local_mtime_secs};

/// Files up to this size are compared whole.
const WHOLE_BYTES: u64 = 3 * SAMPLE_BYTES;
/// How much is compared at the start, middle and end of a larger one.
const SAMPLE_BYTES: u64 = 256 * 1024;

fn unix_secs(rfc3339: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(rfc3339).map(|dt| dt.timestamp()).unwrap_or(0)
}

/// What can be told without asking the server for any content: `None` when
/// only a comparison can tell.
pub(crate) fn same_at_a_glance(local: &Path, remote: &FileResponse) -> Result<Option<bool>> {
    let size = std::fs::metadata(local).context("failed to read the local file")?.len();
    if size != remote.size.max(0) as u64 {
        return Ok(Some(false));
    }
    let same_time = local_mtime_secs(local) == Some(unix_secs(&remote.updated_at));
    Ok((size == 0 || same_time).then_some(true))
}

/// Whether `local` holds what the server has at `uri` (see the module doc).
pub(crate) async fn is_same_file(client: &Client, local: &Path, uri: &str, remote: &FileResponse) -> Result<bool> {
    if let Some(answer) = same_at_a_glance(local, remote)? {
        return Ok(answer);
    }
    let url = download_url(client, uri, remote.primary_entity.clone()).await?;
    let size = remote.size as u64;
    let ranges = if size <= WHOLE_BYTES {
        vec![(0, size)]
    } else {
        vec![(0, SAMPLE_BYTES), (size / 2, SAMPLE_BYTES), (size - SAMPLE_BYTES, SAMPLE_BYTES)]
    };
    // As for a download: a server gone silent fails the task.
    let http = reqwest::Client::builder()
        .user_agent(crate::USER_AGENT)
        .connect_timeout(Duration::from_secs(30))
        .read_timeout(Duration::from_secs(60))
        .build()
        .context("failed to build the download client")?;
    let file = std::fs::File::open(local).context("failed to open the local file")?;
    for (start, len) in ranges {
        let response = http
            .get(&url)
            .header("Range", format!("bytes={start}-{}", start + len - 1))
            .send()
            .await
            .map_err(|e| e.without_url())
            .context("failed to fetch the server's file to compare it")?;
        // Anything but 206 is the whole file: ranges are not supported.
        let whole = response.status() != reqwest::StatusCode::PARTIAL_CONTENT;
        if !response.status().is_success() {
            anyhow::bail!("failed to fetch the server's file to compare it: {}", response.status());
        }
        // An expired link is a 200 with a JSON body, a proxy can answer with
        // a page: not the file, so nothing to conclude from it.
        if whole && response.content_length().is_some_and(|sent| sent != size) {
            anyhow::bail!("the server sent something else than the file to compare");
        }
        let expected = if whole { size } else { len };
        let mut offset = if whole { 0 } else { start };
        let end = offset + expected;
        let mut body = response.bytes_stream();
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(|e| e.without_url()).context("failed to read the server's file")?;
            let mut here = vec![0u8; chunk.len()];
            if offset + chunk.len() as u64 > end || file.read_exact_at(&mut here, offset).is_err() || here[..] != chunk[..] {
                return Ok(false);
            }
            offset += chunk.len() as u64;
        }
        if offset != end {
            anyhow::bail!("the server's file was cut short while comparing it");
        }
        if whole {
            break;
        }
    }
    Ok(true)
}

/// A signed url for the content of `uri`.
pub(crate) async fn download_url(client: &Client, uri: &str, entity: Option<String>) -> Result<String> {
    let mut request = FileURLService::default();
    request.uris.push(uri.to_string());
    request.entity = entity;
    let url_res = client.get_file_url(&request).await.context("failed to get download URL")?;
    let raw = url_res.urls.first().context("no download URL")?.url.clone();
    // The server may return a URL with its internally configured SiteURL as the origin
    // (e.g. http://localhost:5212/...) even when the client is talking to a remote host.
    // Rewrite the origin to match the base_url this client is connected to.
    Ok(client.rewrite_url_origin(&raw))
}

/// Starts tracking `local`: as synced with `remote`, or as in conflict with
/// it.
pub(crate) fn track(inventory: &InventoryDb, drive: Uuid, local: &Path, remote: &FileResponse, same: bool) -> Result<()> {
    let path = local.to_str().context("invalid path")?;
    let etag = if same { remote.primary_entity.clone().unwrap_or_default() } else { NEVER_SYNCED_ETAG.to_string() };
    let mut entry = MetadataEntry::new(drive, path, false)
        .with_created_at(unix_secs(&remote.created_at))
        .with_updated_at(unix_secs(&remote.updated_at))
        .with_etag(etag)
        .with_size(remote.size)
        .with_local_mtime(local_mtime_secs(local));
    entry.conflict_state = (!same).then_some(ConflictState::Pending);
    inventory.upsert(&entry).context("failed to start tracking a file")?;
    if same {
        // An upload that landed without its answer: over, not cut short.
        inventory.batch_delete_upload_session_by_path(&[path])?;
    }
    Ok(())
}
