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
use crate::database::media::{
    DIRECTION_INBOUND, MediaFilter, MediaRecord, NewMedia, STATUS_DOWNLOADING, STATUS_PENDING,
};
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
        // without a transfer. An empty file does not count: it would record a
        // ready row whose bytes are nothing, and the fetcher still has the
        // handle.
        if let Ok(path) = self.store.path(&request.id)
            && self.store.contains(&request.id)
        {
            let size = std::fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
            let digest = super::digest_of(&path).ok();
            // Mirror first: a row that reads `ready` must already be visible in
            // the inbox.
            mirror_to_inbox(&path, request.inbox.as_deref());
            self.db
                .mark_media_ready(
                    &request.id,
                    size,
                    &path.to_string_lossy(),
                    digest.as_deref(),
                    super::sniff_file(&path),
                )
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

        let digest = match super::digest_of(&destination) {
            Ok(digest) => Some(digest),
            Err(error) => {
                tracing::warn!(
                    target: "media",
                    "hashing {} failed: {error:#}",
                    destination.display()
                );
                None
            }
        };

        // The channel made its claim before the bytes existed; now that they
        // are on disk the header gets the last word. QQ's file channel labels
        // every picture `file`, which left the webui without a thumbnail and
        // `read_media` unable to attach it.
        let mime = super::sniff_file(&destination);

        // A re-sent attachment gets a fresh id (its platform URL carries a new
        // signature) but often the very same bytes. Link it to the copy already
        // stored: the handle stays per-message, the bytes live once.
        if let Some(digest) = digest.as_deref()
            && let Some(existing) = self.duplicate_of(&destination, digest).await
        {
            match link_over(&existing, &destination) {
                Ok(()) => tracing::debug!(
                    target: "media",
                    "linked {} to the bytes of {}",
                    request.id,
                    existing.display()
                ),
                Err(error) => tracing::warn!(
                    target: "media",
                    "linking {} to {} failed: {error}",
                    destination.display(),
                    existing.display()
                ),
            }
        }

        // Mirror first: a row that reads `ready` must already be visible in the
        // inbox.
        mirror_to_inbox(&destination, request.inbox.as_deref());
        self.db
            .mark_media_ready(
                &request.id,
                size,
                &destination.to_string_lossy(),
                digest.as_deref(),
                mime,
            )
            .await?;

        Ok(size)
    }

    /// An already-stored file with the same content digest as `destination`,
    /// if the ledger knows one. Candidates whose bytes vanished are skipped.
    async fn duplicate_of(&self, destination: &Path, digest: &str) -> Option<std::path::PathBuf> {
        let candidates = match self.db.media_paths_with_digest(digest).await {
            Ok(paths) => paths,
            Err(error) => {
                tracing::warn!(target: "media", "looking up digest {digest} failed: {error:#}");
                return None;
            }
        };

        candidates
            .into_iter()
            .map(std::path::PathBuf::from)
            .find(|path| path != destination && path.is_file())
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
        Part::Animation { .. } => "animation",
        Part::Video { .. } => "video",
        Part::Audio { .. } => "audio",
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

/// Replace `destination` with a hard link to `source`, keeping the name
/// continuously present: the link is made beside it first and renamed over.
fn link_over(source: &Path, destination: &Path) -> std::io::Result<()> {
    let staging = destination.with_extension("link");
    let _ = std::fs::remove_file(&staging);
    std::fs::hard_link(source, &staging)?;

    match std::fs::rename(&staging, destination) {
        Ok(()) => Ok(()),
        Err(error) => {
            let _ = std::fs::remove_file(&staging);
            Err(error)
        }
    }
}

/// Fill in the content identity of rows stored before the ledger carried one,
/// so a re-sent picture can be linked to the copy already on disk. Best-effort:
/// a row whose bytes are gone is skipped, and the store reconciliation removes
/// it anyway.
pub async fn backfill_digests(db: &Database) -> Result<usize> {
    let mut filled = 0;
    let filter = MediaFilter {
        direction: Some(DIRECTION_INBOUND.to_string()),
        class: None,
    };
    let mut records = db.list_media(&filter, 10_000).await?;
    // Oldest first, so the earliest copy of a picture keeps the bytes and later
    // duplicates become links to it.
    records.sort_by_key(|record| record.created_at);

    for record in records {
        if record.digest.is_some() || !is_available(&record.status) {
            continue;
        }
        let Some(path) = record.path.as_deref().map(Path::new) else {
            continue;
        };
        if !path.is_file() {
            continue;
        }

        match super::digest_of(path) {
            Ok(digest) => {
                db.set_media_digest(&record.id, &digest).await?;
                filled += 1;
                link_stored_duplicate(db, path, &digest).await;
            }
            Err(error) => tracing::warn!(
                target: "media",
                "hashing {} failed: {error:#}",
                path.display()
            ),
        }
    }

    Ok(filled)
}

/// Correct the mime of rows stored before the ledger kept the channel's claim
/// and the bytes' verdict apart. Rows this pass has seen carry a `declared_mime`
/// (possibly empty), so each is looked at once; rows that arrive now are sniffed
/// when they are committed.
pub async fn backfill_mimes(db: &Database) -> Result<usize> {
    let mut relabelled = 0;
    let records = db.list_media(&MediaFilter::default(), 10_000).await?;

    for record in records {
        if record.declared_mime.is_some() || !is_available(&record.status) {
            continue;
        }
        let Some(path) = record.path.as_deref().map(Path::new) else {
            continue;
        };
        if !path.is_file() {
            continue;
        }

        let sniffed = super::sniff_file(path);
        if let Some(mime) = sniffed
            && Some(mime) != record.mime.as_deref()
        {
            tracing::info!(
                target: "media",
                "relabelled {} from {} to {mime} by its header",
                record.id,
                record.mime.as_deref().unwrap_or("-"),
            );
            relabelled += 1;
        }
        db.set_media_mime(&record.id, record.mime.as_deref().unwrap_or(""), sniffed)
            .await?;
    }

    Ok(relabelled)
}

/// Replace an already-stored file with a link to another row holding the same
/// bytes, so pre-existing duplicates stop occupying disk. Best-effort.
async fn link_stored_duplicate(db: &Database, path: &Path, digest: &str) {
    let Ok(candidates) = db.media_paths_with_digest(digest).await else {
        return;
    };

    let Some(existing) = candidates
        .into_iter()
        .map(std::path::PathBuf::from)
        .find(|candidate| candidate != path && candidate.is_file())
    else {
        return;
    };

    match link_over(&existing, path) {
        Ok(()) => tracing::debug!(
            target: "media",
            "linked {} to the bytes of {}",
            path.display(),
            existing.display()
        ),
        Err(error) => tracing::warn!(
            target: "media",
            "linking {} to {} failed: {error}",
            path.display(),
            existing.display()
        ),
    }
}

/// Mirror a committed transfer into the scope inbox as a hard link, so the
/// bytes the model reads are the same bytes the store keeps. The inbox is a
/// visible, durable convenience; the store stays the ledger's copy, so neither
/// a link nor a copy failure may turn a successful transfer into a failure.
/// Cross-device inboxes (a workspace on another filesystem) fall back to a copy.
fn mirror_to_inbox(source: &Path, inbox: Option<&Path>) {
    let Some(destination) = inbox else {
        return;
    };
    if let Some(parent) = destination.parent()
        && let Err(error) = std::fs::create_dir_all(parent)
    {
        tracing::warn!(target: "media", "creating inbox {} failed: {error}", parent.display());
        return;
    }

    let _ = std::fs::remove_file(destination);
    if std::fs::hard_link(source, destination).is_ok() {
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

    /// A minimal JPEG: enough of a header for the sniffer to name the type.
    const JPEG: &[u8] = b"\xFF\xD8\xFF\xE0\x00\x10JFIF\x00\x01\x01\x00\x00\x01\x00\x01\x00\x00";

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
    async fn a_committed_transfer_is_linked_into_the_scope_inbox() {
        use std::os::unix::fs::MetadataExt;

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
        assert_eq!(
            std::fs::metadata(&inbox).unwrap().ino(),
            std::fs::metadata(store.path("inbox.zip").unwrap())
                .unwrap()
                .ino(),
            "the inbox mirror must share the store's bytes, not duplicate them"
        );
    }

    #[tokio::test]
    async fn a_re_sent_attachment_shares_the_bytes_already_stored() {
        use std::os::unix::fs::MetadataExt;

        let db = Arc::new(Database::in_memory().await.unwrap());
        let store =
            Arc::new(MediaStore::new(crate::workspace::temp_base("downloads-dedup")).unwrap());
        let downloads = MediaDownloads::new(Arc::clone(&store), Arc::clone(&db), 1);

        // Same picture, two dispatches: QQ signs a new URL each time, so the
        // ids differ while the bytes do not.
        let bytes: &'static [u8] = b"the very same photo";
        downloads
            .enqueue(request(
                "first.jpg",
                Arc::new(FakeFetcher {
                    bytes,
                    calls: AtomicUsize::new(0),
                    fail: false,
                }),
            ))
            .await
            .unwrap();
        downloads
            .wait_ready(&["first.jpg".to_string()], Duration::from_secs(5))
            .await;

        downloads
            .enqueue(request(
                "second.jpg",
                Arc::new(FakeFetcher {
                    bytes,
                    calls: AtomicUsize::new(0),
                    fail: false,
                }),
            ))
            .await
            .unwrap();
        let records = downloads
            .wait_ready(&["second.jpg".to_string()], Duration::from_secs(5))
            .await;

        assert_eq!(records[0].status, STATUS_READY);
        assert_eq!(records[0].size, 19);
        let first = std::fs::metadata(store.path("first.jpg").unwrap()).unwrap();
        let second = std::fs::metadata(store.path("second.jpg").unwrap()).unwrap();
        assert_eq!(second.ino(), first.ino());
        assert_eq!(second.nlink(), 2);
        assert_eq!(
            std::fs::read(store.path("second.jpg").unwrap()).unwrap(),
            bytes
        );
    }

    #[tokio::test]
    async fn a_row_stored_before_digests_gets_one_at_startup() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let store =
            Arc::new(MediaStore::new(crate::workspace::temp_base("downloads-backfill")).unwrap());
        let path = store.path("old.jpg").unwrap();
        std::fs::write(&path, b"legacy bytes").unwrap();

        db.insert_media_pending(NewMedia {
            id: "old.jpg",
            event_id: Some(3),
            thread_id: None,
            channel: "qq",
            file_name: None,
            mime: Some("image/jpeg"),
            kind: "photo",
        })
        .await
        .unwrap();
        db.mark_media_ready("old.jpg", 12, &path.display().to_string(), None, None)
            .await
            .unwrap();

        assert_eq!(backfill_digests(&db).await.unwrap(), 1);

        let record = db.media_record("old.jpg").await.unwrap().unwrap();
        assert_eq!(record.digest, Some(super::super::digest_of(&path).unwrap()));
    }

    #[tokio::test]
    async fn backfilling_links_duplicates_stored_before_content_addressing() {
        use std::os::unix::fs::MetadataExt;

        let db = Arc::new(Database::in_memory().await.unwrap());
        let store = Arc::new(
            MediaStore::new(crate::workspace::temp_base("downloads-backfill-dupes")).unwrap(),
        );

        for id in ["old-a.jpg", "old-b.jpg"] {
            let path = store.path(id).unwrap();
            std::fs::write(&path, b"the same legacy photo").unwrap();
            db.insert_media_pending(NewMedia {
                id,
                event_id: Some(1),
                thread_id: None,
                channel: "qq",
                file_name: None,
                mime: Some("image/jpeg"),
                kind: "photo",
            })
            .await
            .unwrap();
            db.mark_media_ready(id, 21, &path.display().to_string(), None, None)
                .await
                .unwrap();
        }

        assert_eq!(backfill_digests(&db).await.unwrap(), 2);

        let first = std::fs::metadata(store.path("old-a.jpg").unwrap()).unwrap();
        let second = std::fs::metadata(store.path("old-b.jpg").unwrap()).unwrap();
        assert_eq!(second.ino(), first.ino());
        assert_eq!(second.nlink(), 2);
    }

    #[tokio::test]
    async fn different_bytes_are_never_linked() {
        use std::os::unix::fs::MetadataExt;

        let db = Arc::new(Database::in_memory().await.unwrap());
        let store =
            Arc::new(MediaStore::new(crate::workspace::temp_base("downloads-distinct")).unwrap());
        let downloads = MediaDownloads::new(Arc::clone(&store), Arc::clone(&db), 1);

        for (id, bytes) in [("one.jpg", &b"aaaa"[..]), ("two.jpg", &b"bbbb"[..])] {
            downloads
                .enqueue(request(
                    id,
                    Arc::new(FakeFetcher {
                        bytes,
                        calls: AtomicUsize::new(0),
                        fail: false,
                    }),
                ))
                .await
                .unwrap();
            downloads
                .wait_ready(&[id.to_string()], Duration::from_secs(5))
                .await;
        }

        assert_ne!(
            std::fs::metadata(store.path("one.jpg").unwrap())
                .unwrap()
                .ino(),
            std::fs::metadata(store.path("two.jpg").unwrap())
                .unwrap()
                .ino()
        );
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

    #[tokio::test]
    async fn the_bytes_decide_the_mime_when_the_channel_says_file() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let store =
            Arc::new(MediaStore::new(crate::workspace::temp_base("downloads-mime")).unwrap());
        let downloads = MediaDownloads::new(Arc::clone(&store), Arc::clone(&db), 1);

        // QQ's file channel labels a JPEG payload `file`, and the gateway used
        // to keep that claim in the ledger.
        let mut request = request(
            "Image_1794986796574_259.jpg",
            Arc::new(FakeFetcher {
                bytes: JPEG,
                calls: AtomicUsize::new(0),
                fail: false,
            }),
        );
        request.mime = Some("file".to_string());
        request.kind = "document".to_string();

        downloads.enqueue(request).await.unwrap();
        let records = downloads
            .wait_ready(
                &["Image_1794986796574_259.jpg".to_string()],
                Duration::from_secs(5),
            )
            .await;

        assert_eq!(records[0].status, STATUS_READY);
        assert_eq!(records[0].mime, Some("image/jpeg".to_string()));
        assert_eq!(records[0].declared_mime, Some("file".to_string()));
    }

    #[tokio::test]
    async fn a_row_stored_before_the_claim_was_kept_is_relabelled_at_startup() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let store = Arc::new(
            MediaStore::new(crate::workspace::temp_base("downloads-mime-backfill")).unwrap(),
        );
        let path = store.path("legacy.jpg").unwrap();
        std::fs::write(&path, JPEG).unwrap();

        db.insert_media_pending(NewMedia {
            id: "legacy.jpg",
            event_id: Some(2),
            thread_id: None,
            channel: "qq",
            file_name: None,
            mime: Some("file"),
            kind: "document",
        })
        .await
        .unwrap();
        db.mark_media_ready(
            "legacy.jpg",
            JPEG.len() as u64,
            &path.display().to_string(),
            None,
            None,
        )
        .await
        .unwrap();
        // The row predates the column, so it has never been looked at.
        db.write(|conn| {
            conn.execute(
                "UPDATE media SET declared_mime = NULL WHERE id = 'legacy.jpg'",
                [],
            )?;
            Ok(())
        })
        .await
        .unwrap();

        assert_eq!(backfill_mimes(&db).await.unwrap(), 1);

        let record = db.media_record("legacy.jpg").await.unwrap().unwrap();
        assert_eq!(record.mime, Some("image/jpeg".to_string()));
        assert_eq!(record.declared_mime, Some("file".to_string()));
        // A second start has nothing left to look at.
        assert_eq!(backfill_mimes(&db).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn an_old_ledger_gains_the_declared_mime_column() {
        let dir = crate::workspace::temp_base("downloads-legacy-schema");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("weftic.db");

        // The media table as it shipped before this column: a row inserted then
        // must still read back once the migration adds it.
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE media (
                   id           TEXT PRIMARY KEY,
                   direction    TEXT NOT NULL,
                   event_id     INTEGER,
                   thread_id    TEXT,
                   channel      TEXT NOT NULL DEFAULT '',
                   file_name    TEXT,
                   mime         TEXT,
                   kind         TEXT NOT NULL DEFAULT 'file',
                   size         INTEGER NOT NULL DEFAULT 0,
                   bytes_done   INTEGER NOT NULL DEFAULT 0,
                   status       TEXT NOT NULL,
                   path         TEXT,
                   error        TEXT,
                   created_at   INTEGER NOT NULL,
                   ready_at     INTEGER,
                   last_used_at INTEGER,
                   digest       TEXT
                 );",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO media (id, direction, channel, mime, kind, status, created_at)
                 VALUES ('old.jpg', 'inbound', 'qq', 'file', 'document', 'failed', 1)",
                [],
            )
            .unwrap();
        }

        let db = Database::new(&path).await.unwrap();
        let record = db.media_record("old.jpg").await.unwrap().unwrap();
        assert_eq!(record.mime, Some("file".to_string()));
        assert_eq!(record.declared_mime, None);

        // The bytes are gone, so the startup pass has nothing to read; the row
        // keeps its claim until the ledger drops it.
        assert_eq!(backfill_mimes(&db).await.unwrap(), 0);
    }
}
