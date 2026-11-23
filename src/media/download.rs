//! The download queue behind the media ledger.
//!
//! An inbound attachment is recorded the moment its event lands and streamed
//! to the store in the background. A turn that mentions the handle waits only
//! a short budget; if the transfer is still running the model gets a
//! `media://` reference plus its progress instead of a silent miss.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::{
    FILE_FETCH_TIMEOUT, FetchProgress, MEDIA_FETCH_TIMEOUT, MediaClass, MediaFetcher, MediaStore,
};
use crate::database::Database;
use crate::database::events::StoredEvent;
use crate::database::media::{MediaRecord, NewMedia, STATUS_DOWNLOADING, STATUS_PENDING};
use crate::event::{EventOrigin, MediaHandle, Part};

/// How long a turn waits for its attachments before it starts without them.
pub const TURN_MEDIA_WAIT: Duration = Duration::from_secs(10);

/// How often a running transfer writes its byte count into the ledger.
const PROGRESS_TICK: Duration = Duration::from_secs(1);

/// How often a waiter re-reads the ledger.
const POLL_TICK: Duration = Duration::from_millis(100);

/// A background transfer is not racing a turn, so it gets a generous budget:
/// a 200 MB file over a slow uplink is still a legitimate transfer.
fn download_budget(class: MediaClass) -> Duration {
    match class {
        MediaClass::Media => MEDIA_FETCH_TIMEOUT * 2,
        MediaClass::File => FILE_FETCH_TIMEOUT * 6,
    }
}

/// One attachment to fetch, with everything the ledger row and the fetcher
/// need. The fetcher travels with the request because it belongs to the
/// channel the event came in on.
pub struct DownloadRequest {
    /// The store id, also the ledger key and the tail of the `media://` URI.
    pub id: String,
    pub event_id: Option<u64>,
    pub thread_id: Option<String>,
    pub channel: String,
    pub class: MediaClass,
    pub handle: MediaHandle,
    pub file_name: Option<String>,
    pub mime: Option<String>,
    pub kind: String,
    /// Where the bytes are copied once the transfer commits, inside the
    /// scope's inbox; the store remains the canonical ledger copy.
    pub inbox: Option<std::path::PathBuf>,
    pub fetcher: Arc<dyn MediaFetcher>,
}

/// Runs inbound transfers in the background and answers "is it ready yet?"
pub struct MediaDownloads {
    db: Arc<Database>,
    store: Arc<MediaStore>,
    slots: Arc<Semaphore>,
}

impl MediaDownloads {
    /// `concurrency` bounds how many transfers run at once; the rest queue in
    /// the ledger as `pending`.
    pub fn new(store: Arc<MediaStore>, db: Arc<Database>, concurrency: usize) -> Arc<Self> {
        Arc::new(Self {
            db,
            store,
            slots: Arc::new(Semaphore::new(concurrency.max(1))),
        })
    }

    /// Record the attachment and start fetching it. Returns whether this call
    /// created the row — a repeat of the same handle is a no-op.
    pub async fn enqueue(self: &Arc<Self>, request: DownloadRequest) -> Result<bool> {
        let inserted = self
            .db
            .insert_media_pending(NewMedia {
                id: &request.id,
                event_id: request.event_id,
                thread_id: request.thread_id.as_deref(),
                channel: &request.channel,
                file_name: request.file_name.as_deref(),
                mime: request.mime.as_deref(),
                kind: &request.kind,
            })
            .await?;

        if !inserted {
            return Ok(false);
        }

        // Bytes already on disk (a row pruned earlier, a manual copy) are ready
        // without a transfer.
        if let Ok(path) = self.store.path(&request.id)
            && path.is_file()
        {
            let size = std::fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
            // Copy first: a row that reads `ready` must already be visible in
            // the inbox.
            copy_to_inbox(&path, request.inbox.as_deref());
            self.db
                .mark_media_ready(&request.id, size, &path.to_string_lossy())
                .await?;
            return Ok(true);
        }

        let this = Arc::clone(self);
        tokio::spawn(async move { this.run(request).await });

        Ok(true)
    }

    async fn run(self: Arc<Self>, request: DownloadRequest) {
        let Ok(_permit) = self.slots.clone().acquire_owned().await else {
            return;
        };

        match self.transfer(&request).await {
            Ok(size) => {
                tracing::debug!(target: "media", "stored {} ({size} bytes)", request.id);
            }
            Err(error) => {
                tracing::warn!(
                    target: "media",
                    "downloading {} failed: {error:#}",
                    request.id
                );
                let _ = self
                    .db
                    .mark_media_failed(&request.id, &format!("{error:#}"))
                    .await;
            }
        }
    }

    async fn transfer(&self, request: &DownloadRequest) -> Result<u64> {
        self.db.mark_media_downloading(&request.id, None).await?;

        let destination = self.store.path(&request.id)?;
        let partial = destination.with_extension("part");
        let progress = Arc::new(FetchProgress::new(None));

        let ticker = tokio::spawn({
            let db = Arc::clone(&self.db);
            let id = request.id.clone();
            let progress = Arc::clone(&progress);
            async move {
                loop {
                    tokio::time::sleep(PROGRESS_TICK).await;
                    let _ = db
                        .update_media_progress(&id, progress.done(), progress.total())
                        .await;
                }
            }
        });

        let fetched = tokio::time::timeout(
            download_budget(request.class),
            request
                .fetcher
                .fetch_to(&request.handle, request.class, &partial, &progress),
        )
        .await;

        ticker.abort();

        let size = match fetched {
            Ok(Ok(size)) => size,
            Ok(Err(error)) => {
                let _ = std::fs::remove_file(&partial);
                return Err(error);
            }
            Err(_) => {
                let _ = std::fs::remove_file(&partial);
                return Err(anyhow::anyhow!(
                    "download timed out after {}s",
                    download_budget(request.class).as_secs()
                ));
            }
        };

        std::fs::rename(&partial, &destination)
            .map_err(|error| anyhow::anyhow!("committing {}: {error}", destination.display()))?;
        // Copy first: a row that reads `ready` must already be visible in the
        // inbox.
        copy_to_inbox(&destination, request.inbox.as_deref());
        self.db
            .mark_media_ready(&request.id, size, &destination.to_string_lossy())
            .await?;

        Ok(size)
    }

    /// Wait until every id is terminal (`ready`/`failed`, or unknown to the
    /// ledger) or the budget runs out. Returns the rows as they are now.
    pub async fn wait_ready(&self, ids: &[String], budget: Duration) -> Vec<MediaRecord> {
        let deadline = Instant::now() + budget;

        loop {
            let mut records = Vec::with_capacity(ids.len());
            let mut waiting = false;

            for id in ids {
                match self.db.media_record(id).await {
                    Ok(Some(record)) => {
                        waiting |=
                            matches!(record.status.as_str(), STATUS_PENDING | STATUS_DOWNLOADING);
                        records.push(record);
                    }
                    Ok(None) => {}
                    Err(error) => {
                        tracing::warn!(target: "media", "reading ledger row {id} failed: {error:#}");
                    }
                }
            }

            if !waiting || Instant::now() >= deadline {
                return records;
            }

            tokio::time::sleep(POLL_TICK).await;
        }
    }

    /// Wait for the attachments of `events`, which is what a turn does before
    /// it hands the batch to the model.
    pub async fn await_events(&self, events: &[StoredEvent], budget: Duration) -> Vec<MediaRecord> {
        let ids = inbound_ids(events);
        if ids.is_empty() {
            return Vec::new();
        }

        self.wait_ready(&ids, budget).await
    }
}

/// The store ids the batch references, in order, without duplicates.
pub fn inbound_ids(events: &[StoredEvent]) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();

    for stored in events {
        let EventOrigin::Platform(platform) = &stored.event.origin else {
            continue;
        };

        for part in &platform.parts {
            let Some(media) = super::part_media(part) else {
                continue;
            };
            let Some(uri) = &media.uri else {
                continue;
            };
            let Ok(id) = MediaStore::uri_id(uri) else {
                continue;
            };
            if !ids.iter().any(|seen| seen == id) {
                ids.push(id.to_string());
            }
        }
    }

    ids
}

/// The ledger `kind` for a part.
pub fn part_kind(part: &Part) -> &'static str {
    match part {
        Part::Photo { .. } => "photo",
        Part::Voice { .. } => "voice",
        Part::Document { .. } => "document",
        Part::Sticker { .. } => "sticker",
        Part::Text { .. } => "text",
    }
}

/// The file name a part announces, if any.
pub fn part_file_name(part: &Part) -> Option<&str> {
    match part {
        Part::Document { file_name, .. } => file_name.as_deref(),
        _ => None,
    }
}

pub use crate::database::media::is_available;

/// Copy a committed transfer into the scope inbox. The inbox is a visible,
/// durable convenience for the model; the store stays the ledger's copy, so a
/// copy failure must never turn a successful transfer into a failure.
fn copy_to_inbox(source: &Path, inbox: Option<&Path>) {
    let Some(destination) = inbox else {
        return;
    };
    if let Some(parent) = destination.parent()
        && let Err(error) = std::fs::create_dir_all(parent)
    {
        tracing::warn!(target: "media", "creating inbox {} failed: {error}", parent.display());
        return;
    }
    if let Err(error) = std::fs::copy(source, destination) {
        tracing::warn!(
            target: "media",
            "copying {} to {} failed: {error}",
            source.display(),
            destination.display()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::media::STATUS_READY;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FakeFetcher {
        bytes: &'static [u8],
        calls: AtomicUsize,
        fail: bool,
    }

    impl MediaFetcher for FakeFetcher {
        fn fetch<'a>(
            &'a self,
            _handle: &MediaHandle,
            _class: MediaClass,
        ) -> super::super::BoxedFetchFuture<'a, Result<Vec<u8>>> {
            Box::pin(async move { Ok(self.bytes.to_vec()) })
        }

        fn fetch_to<'a>(
            &'a self,
            _handle: &MediaHandle,
            _class: MediaClass,
            dest: &'a Path,
            progress: &'a FetchProgress,
        ) -> super::super::BoxedFetchFuture<'a, Result<u64>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                if self.fail {
                    return Err(anyhow::anyhow!("cdn said no"));
                }

                std::fs::write(dest, self.bytes)?;
                progress.set_total(self.bytes.len() as u64);
                progress.advance(self.bytes.len() as u64);

                Ok(self.bytes.len() as u64)
            })
        }
    }

    fn request(id: &str, fetcher: Arc<dyn MediaFetcher>) -> DownloadRequest {
        DownloadRequest {
            id: id.to_string(),
            event_id: Some(7),
            thread_id: Some("qq:direct:default:1:dm".to_string()),
            channel: "qq".to_string(),
            class: MediaClass::File,
            handle: MediaHandle("https://gchat.qpic.cn/x.zip".to_string()),
            file_name: Some("x.zip".to_string()),
            mime: Some("application/zip".to_string()),
            kind: "document".to_string(),
            inbox: None,
            fetcher,
        }
    }

    #[tokio::test]
    async fn a_transfer_lands_on_disk_and_in_the_ledger() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let store = Arc::new(MediaStore::new(crate::workspace::temp_base("downloads")).unwrap());
        let downloads = MediaDownloads::new(Arc::clone(&store), Arc::clone(&db), 1);
        let fetcher: Arc<dyn MediaFetcher> = Arc::new(FakeFetcher {
            bytes: b"zip bytes",
            calls: AtomicUsize::new(0),
            fail: false,
        });

        assert!(
            downloads
                .enqueue(request("abc.zip", fetcher))
                .await
                .unwrap()
        );

        let records = downloads
            .wait_ready(&["abc.zip".to_string()], Duration::from_secs(5))
            .await;

        assert_eq!(records.len(), 1);
        assert_eq!(records[0].status, STATUS_READY);
        assert_eq!(records[0].size, 9);
        assert_eq!(
            store.resolve("media://inbound/abc.zip").unwrap(),
            store.path("abc.zip").unwrap()
        );
        assert_eq!(
            std::fs::read(store.path("abc.zip").unwrap()).unwrap(),
            b"zip bytes"
        );
    }

    #[tokio::test]
    async fn a_committed_transfer_is_copied_into_the_scope_inbox() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let store =
            Arc::new(MediaStore::new(crate::workspace::temp_base("downloads-inbox")).unwrap());
        let downloads = MediaDownloads::new(Arc::clone(&store), Arc::clone(&db), 1);
        let fetcher: Arc<dyn MediaFetcher> = Arc::new(FakeFetcher {
            bytes: b"zip bytes",
            calls: AtomicUsize::new(0),
            fail: false,
        });
        let inbox = crate::workspace::temp_base("downloads-inbox-target").join("inbox/7/x.zip");
        let mut request = request("inbox.zip", fetcher);
        request.inbox = Some(inbox.clone());

        downloads.enqueue(request).await.unwrap();
        downloads
            .wait_ready(&["inbox.zip".to_string()], Duration::from_secs(5))
            .await;

        assert_eq!(std::fs::read(&inbox).unwrap(), b"zip bytes");
    }

    #[tokio::test]
    async fn a_failed_transfer_is_recorded_with_its_reason() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let store =
            Arc::new(MediaStore::new(crate::workspace::temp_base("downloads-fail")).unwrap());
        let downloads = MediaDownloads::new(Arc::clone(&store), Arc::clone(&db), 1);
        let fetcher: Arc<dyn MediaFetcher> = Arc::new(FakeFetcher {
            bytes: b"",
            calls: AtomicUsize::new(0),
            fail: true,
        });

        downloads
            .enqueue(request("bad.zip", fetcher))
            .await
            .unwrap();
        let records = downloads
            .wait_ready(&["bad.zip".to_string()], Duration::from_secs(5))
            .await;

        assert_eq!(records.len(), 1);
        assert_eq!(records[0].status, "failed");
        assert_eq!(records[0].error.as_deref(), Some("cdn said no"));
        assert!(!store.path("bad.zip").unwrap().exists());
    }

    #[tokio::test]
    async fn the_same_handle_is_recorded_once() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let store =
            Arc::new(MediaStore::new(crate::workspace::temp_base("downloads-once")).unwrap());
        let downloads = MediaDownloads::new(Arc::clone(&store), Arc::clone(&db), 1);

        let first: Arc<dyn MediaFetcher> = Arc::new(FakeFetcher {
            bytes: b"once",
            calls: AtomicUsize::new(0),
            fail: false,
        });
        let second: Arc<dyn MediaFetcher> = Arc::new(FakeFetcher {
            bytes: b"twice",
            calls: AtomicUsize::new(0),
            fail: false,
        });

        assert!(downloads.enqueue(request("same.zip", first)).await.unwrap());
        assert!(
            !downloads
                .enqueue(request("same.zip", second))
                .await
                .unwrap()
        );
    }
}
