//! The gateway's media store and the channel-agnostic fetch seam (§11.5).
//!
//! Bytes live under one account-level root, outside any session workspace, and
//! are addressed by the stable `media://inbound/<id>` handle stored on the
//! event. This is a *second* resolver next to `Workspace`; the two are kept
//! separate on purpose.
//!
//! Transfers are tracked in the media ledger (`database::media`) and driven by
//! `download::MediaDownloads`, so a large attachment downloads in the
//! background while the turn that mentions it goes on.

pub mod download;

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, anyhow, bail};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use genai::chat::ContentPart;

use crate::database::events::StoredEvent;
use crate::event::{Event, EventOrigin, Media, MediaHandle, Part};
use crate::identity::fnv1a;
use crate::projection::InlineMedia;

/// Cap for media the gateway inlines or previews (images, voice, video,
/// stickers); the public Telegram Bot API cannot serve more than 20 MiB.
pub const MEDIA_MAX_BYTES: usize = 20 * 1024 * 1024;
/// Cap for a file the user sent as a document. This is a gateway preference,
/// not a platform ceiling: QQ hands over a signed CDN URL with no size field,
/// so the only inbound limit is ours. A document is streamed to disk and
/// handed to the model as a path, never inlined.
pub const FILE_MAX_BYTES: usize = 200 * 1024 * 1024;
/// Downloaded media older than this is pruned on startup.
pub const MEDIA_TTL: Duration = Duration::from_secs(60 * 60 * 24 * 7);
/// How long a single media download may take before it is abandoned.
pub const MEDIA_FETCH_TIMEOUT: Duration = Duration::from_secs(30);
/// Files are up to ten times the media cap, so they get their own budget.
pub const FILE_FETCH_TIMEOUT: Duration = Duration::from_secs(300);

pub type BoxedFetchFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// What an inbound part is: something the model can look at (photo, voice,
/// video, sticker) or a file transfer. The two have different caps and
/// different fetch budgets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaClass {
    Media,
    File,
}

impl MediaClass {
    pub fn of(part: &Part) -> Self {
        match part {
            Part::Document { .. } => Self::File,
            Part::Photo { .. } | Part::Voice { .. } | Part::Sticker { .. } => Self::Media,
            Part::Text { .. } => Self::Media,
        }
    }

    /// The largest body this class may download.
    pub fn max_bytes(self) -> usize {
        match self {
            Self::Media => MEDIA_MAX_BYTES,
            Self::File => FILE_MAX_BYTES,
        }
    }

    pub fn fetch_timeout(self) -> Duration {
        match self {
            Self::Media => MEDIA_FETCH_TIMEOUT,
            Self::File => FILE_FETCH_TIMEOUT,
        }
    }
}

/// Bytes landing so far in one transfer, shared between a streaming fetcher
/// and whoever reports progress into the ledger.
#[derive(Debug, Default)]
pub struct FetchProgress {
    done: AtomicU64,
    /// `0` means the channel did not announce a length.
    total: AtomicU64,
}

impl FetchProgress {
    /// Start a transfer, with the announced length when the channel has one.
    pub fn new(total: Option<u64>) -> Self {
        Self {
            done: AtomicU64::new(0),
            total: AtomicU64::new(total.unwrap_or(0)),
        }
    }

    pub fn done(&self) -> u64 {
        self.done.load(Ordering::Relaxed)
    }

    /// The total, when the channel announced one up front or mid-body.
    pub fn total(&self) -> Option<u64> {
        match self.total.load(Ordering::Relaxed) {
            0 => None,
            total => Some(total),
        }
    }

    pub fn set_total(&self, total: u64) {
        self.total.store(total, Ordering::Relaxed);
    }

    /// Record `bytes` more as written, returning the new total written.
    pub fn advance(&self, bytes: u64) -> u64 {
        self.done.fetch_add(bytes, Ordering::Relaxed) + bytes
    }
}

/// Fetch raw bytes for a platform media handle. Implemented per channel. The
/// channel decides whether its own limits are tighter than `class.max_bytes()`.
pub trait MediaFetcher: Send + Sync {
    fn fetch<'a>(
        &'a self,
        handle: &MediaHandle,
        class: MediaClass,
    ) -> BoxedFetchFuture<'a, Result<Vec<u8>>>;

    /// Stream one handle into `dest`, reporting progress as bytes land.
    ///
    /// The default buffers the whole body first, which is fine for a channel
    /// whose cap is a few MiB; a channel that accepts large files overrides
    /// this so memory stays at roughly one block.
    fn fetch_to<'a>(
        &'a self,
        handle: &'a MediaHandle,
        class: MediaClass,
        dest: &'a Path,
        progress: &'a FetchProgress,
    ) -> BoxedFetchFuture<'a, Result<u64>> {
        Box::pin(async move {
            let bytes = self.fetch(handle, class).await?;
            if bytes.len() > class.max_bytes() {
                bail!(
                    "media too large: {} bytes (cap {})",
                    bytes.len(),
                    class.max_bytes()
                );
            }

            std::fs::write(dest, &bytes).with_context(|| format!("writing {}", dest.display()))?;
            progress.set_total(bytes.len() as u64);
            progress.advance(bytes.len() as u64);

            Ok(bytes.len() as u64)
        })
    }
}

pub struct MediaStore {
    root: PathBuf,
}

impl MediaStore {
    pub fn new(root: PathBuf) -> Result<Self> {
        std::fs::create_dir_all(&root)
            .with_context(|| format!("creating media store {}", root.display()))?;
        let root = root
            .canonicalize()
            .with_context(|| format!("resolving media store {}", root.display()))?;

        Ok(Self { root })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The stable id for a platform handle: FNV-1a hex (like identity refs) plus
    /// an extension derived from the mime, when we know one.
    pub fn id_for(handle: &MediaHandle, mime: Option<&str>) -> String {
        let hash = format!("{:016x}", fnv1a(handle.0.as_bytes()));

        match mime.and_then(extension_for) {
            Some(extension) => format!("{hash}.{extension}"),
            None => hash,
        }
    }

    /// The `media://` handle for a platform handle.
    pub fn uri(handle: &MediaHandle, mime: Option<&str>) -> String {
        format!("media://inbound/{}", Self::id_for(handle, mime))
    }

    /// The single path component behind a `media://inbound/<id>` URI.
    pub fn uri_id(uri: &str) -> Result<&str> {
        uri.strip_prefix("media://inbound/")
            .ok_or_else(|| anyhow!("invalid-path: expected `media://inbound/<id>`, got `{uri}`"))
    }

    /// Resolve a `media://inbound/<id>` URI to a path inside the store.
    pub fn resolve(&self, uri: &str) -> Result<PathBuf> {
        self.path(Self::uri_id(uri)?)
    }

    /// Resolve a bare id to a path, rejecting anything that is not one component.
    pub fn path(&self, id: &str) -> Result<PathBuf> {
        if id.is_empty() || id == "." || id == ".." || id.contains(['/', '\\']) {
            bail!("path-not-allowed: `{id}` is not a single path component");
        }

        Ok(self.root.join(id))
    }

    pub fn contains(&self, id: &str) -> bool {
        self.path(id).map(|path| path.is_file()).unwrap_or(false)
    }

    /// Store `bytes` under `id` atomically, with the media cap.
    pub fn save(&self, id: &str, bytes: &[u8]) -> Result<()> {
        self.save_with_cap(id, bytes, MEDIA_MAX_BYTES)
    }

    /// Store `bytes` under `id`, rejecting anything over `cap`.
    pub fn save_with_cap(&self, id: &str, bytes: &[u8], cap: usize) -> Result<()> {
        if bytes.len() > cap {
            bail!("media too large: {} bytes (cap {cap})", bytes.len());
        }

        let path = self.path(id)?;
        let temporary = path.with_extension("part");

        std::fs::write(&temporary, bytes)
            .with_context(|| format!("writing {}", temporary.display()))?;
        std::fs::rename(&temporary, &path)
            .with_context(|| format!("committing {}", path.display()))?;

        Ok(())
    }

    /// Remove files older than `ttl`, returning how many were deleted.
    pub fn prune(&self, ttl: Duration) -> usize {
        let Some(cutoff) = SystemTime::now().checked_sub(ttl) else {
            return 0;
        };

        let Ok(entries) = std::fs::read_dir(&self.root) else {
            return 0;
        };

        let mut removed = 0;
        for entry in entries.flatten() {
            let Ok(metadata) = entry.metadata() else {
                continue;
            };

            if metadata.is_file()
                && metadata.modified().is_ok_and(|mtime| mtime < cutoff)
                && std::fs::remove_file(entry.path()).is_ok()
            {
                removed += 1;
            }
        }

        removed
    }
}

/// The MD5 of a stored file, as lowercase hex. It is the *content* identity
/// behind a `media://` handle: a re-sent picture arrives as a new platform URL
/// (QQ signs a fresh one every time), so the handle differs while the bytes do
/// not. Streamed through the hasher, so a document at the 200 MiB cap never
/// lands in memory.
pub fn digest_of(path: &Path) -> Result<String> {
    use md5::{Digest, Md5};

    let mut file = std::fs::File::open(path)
        .with_context(|| format!("opening {} for hashing", path.display()))?;
    let mut hasher = Md5::new();
    std::io::copy(&mut file, &mut hasher).with_context(|| format!("hashing {}", path.display()))?;

    Ok(format!("{:x}", hasher.finalize()))
}

/// Inlines a resolvable image media part as a binary content part, so a
/// vision-capable model sees the pixels (§11.5). Anything else — non-images, a
/// missing file, a read error — stays a `media://` text reference.
pub struct ImageInliner {
    store: Arc<MediaStore>,
}

impl ImageInliner {
    pub fn new(store: Arc<MediaStore>) -> Self {
        Self { store }
    }
}

impl InlineMedia for ImageInliner {
    fn inline(&self, media: &Media) -> Option<ContentPart> {
        let uri = media.uri.as_deref()?;

        if !media
            .mime
            .as_deref()
            .is_some_and(|mime| mime.starts_with("image/"))
        {
            return None;
        }

        let path = self.store.resolve(uri).ok()?;
        let bytes = std::fs::read(&path).ok()?;

        // The stored extension came from the platform's mime, and platforms are
        // not always honest about it (QQ labels JPEG payloads `image/png`).
        // genai derives the data-URL mime from the extension, so label what the
        // bytes actually are; an unrecognised stream keeps the extension's mime.
        match sniff_image_mime(&bytes) {
            Some(mime) => Some(ContentPart::from_binary_base64(
                mime,
                BASE64.encode(&bytes),
                path.file_name()
                    .and_then(|name| name.to_str())
                    .map(str::to_string),
            )),
            None => ContentPart::from_binary_file(&path).ok(),
        }
    }
}

/// Recognise an image format by its magic bytes: a platform's declared mime can
/// be wrong (QQ stamps JPEG payloads `image/png`), the header cannot.
fn sniff_image_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Some("image/jpeg");
    }
    if bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]) {
        return Some("image/png");
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Some("image/gif");
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    if bytes.starts_with(b"BM") {
        return Some("image/bmp");
    }

    None
}

/// A file extension for a mime type, when we know one.
fn extension_for(mime: &str) -> Option<&'static str> {
    let extension = match mime {
        "image/jpeg" => "jpg",
        "image/png" => "png",
        "image/gif" => "gif",
        "image/webp" => "webp",
        "video/webm" => "webm",
        "video/mp4" => "mp4",
        "audio/ogg" => "ogg",
        "audio/mpeg" => "mp3",
        "audio/mp4" => "m4a",
        "application/pdf" => "pdf",
        "application/x-tgsticker" => "tgs",
        "application/octet-stream" => "bin",
        "text/plain" => "txt",
        _ => return None,
    };

    Some(extension)
}

/// Download and store any media the batch references but the store is missing.
/// Best-effort: failures only warn, so a missing file degrades to an
/// unavailable reference rather than failing the turn.
pub async fn ensure_loaded(events: &[StoredEvent], fetcher: &dyn MediaFetcher, store: &MediaStore) {
    for stored in events {
        let EventOrigin::Platform(platform) = &stored.event.origin else {
            continue;
        };

        for part in &platform.parts {
            let Some(media) = part_media(part) else {
                continue;
            };
            let class = MediaClass::of(part);
            let Some(uri) = &media.uri else {
                continue;
            };
            let Ok(id) = MediaStore::uri_id(uri) else {
                continue;
            };
            if store.contains(id) {
                continue;
            }

            match tokio::time::timeout(class.fetch_timeout(), fetcher.fetch(&media.handle, class))
                .await
            {
                Ok(Ok(bytes)) => match store.save_with_cap(id, &bytes, class.max_bytes()) {
                    Ok(()) => {
                        tracing::debug!(target: "media", "stored {uri} ({} bytes)", bytes.len());
                    }
                    Err(error) => {
                        tracing::warn!(target: "media", "storing {uri} failed: {error:#}");
                    }
                },
                Ok(Err(error)) => {
                    tracing::warn!(target: "media", "fetching {uri} failed: {error:#}");
                }
                Err(_) => {
                    tracing::warn!(target: "media", "fetching {uri} timed out");
                }
            }
        }
    }
}

/// Fill each media part's `uri` with its `media://` handle before the event is
/// stored. Pure and in-memory: the bytes are fetched later, in the session task.
pub fn tag_event(event: &mut Event) {
    let EventOrigin::Platform(platform) = &mut event.origin else {
        return;
    };

    for part in &mut platform.parts {
        let media = match part {
            Part::Photo { media, .. }
            | Part::Voice { media, .. }
            | Part::Document { media, .. }
            | Part::Sticker { media } => media,
            Part::Text { .. } => continue,
        };

        if media.uri.is_none() {
            media.uri = Some(MediaStore::uri(media.key(), media.mime.as_deref()));
        }
    }
}

/// The media a part carries, if it carries one.
pub fn part_media(part: &Part) -> Option<&Media> {
    match part {
        Part::Photo { media, .. }
        | Part::Voice { media, .. }
        | Part::Document { media, .. }
        | Part::Sticker { media } => Some(media),
        Part::Text { .. } => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::event::{ActorRef, Event, EventId, EventOrigin};

    fn store() -> MediaStore {
        MediaStore::new(crate::workspace::temp_base("media")).unwrap()
    }

    fn handle(file_id: &str) -> MediaHandle {
        MediaHandle(file_id.to_string())
    }

    fn media_part(file_id: &str, uri: Option<String>) -> Part {
        Part::Photo {
            media: Media {
                handle: handle(file_id),
                unique_id: MediaHandle::default(),
                uri,
                mime: Some("image/jpeg".to_string()),
            },
            caption: None,
        }
    }

    #[test]
    fn a_digest_is_the_known_md5_of_the_bytes() {
        let store = store();
        store.save("abc.jpg", b"abc").unwrap();

        assert_eq!(
            digest_of(&store.path("abc.jpg").unwrap()).unwrap(),
            "900150983cd24fb0d6963f7d28e17f72"
        );
    }

    #[test]
    fn a_digest_changes_with_the_bytes() {
        let store = store();
        store.save("one.jpg", b"aaaa").unwrap();
        store.save("two.jpg", b"bbbb").unwrap();

        assert_ne!(
            digest_of(&store.path("one.jpg").unwrap()).unwrap(),
            digest_of(&store.path("two.jpg").unwrap()).unwrap()
        );
    }

    #[test]
    fn the_image_inliner_accepts_resolvable_images_only() {
        let store = Arc::new(store());
        let handle = handle("file");
        let id = MediaStore::id_for(&handle, Some("image/jpeg"));
        store.save(&id, b"bytes").unwrap();

        let inliner = ImageInliner::new(store);
        let image = Media {
            handle: handle.clone(),
            unique_id: MediaHandle::default(),
            uri: Some(MediaStore::uri(&handle, Some("image/jpeg"))),
            mime: Some("image/jpeg".to_string()),
        };

        assert!(inliner.inline(&image).is_some());
        assert!(
            inliner
                .inline(&Media {
                    mime: Some("application/x-tgsticker".to_string()),
                    ..image.clone()
                })
                .is_none()
        );
        assert!(
            inliner
                .inline(&Media {
                    uri: Some("media://inbound/absent.jpg".to_string()),
                    ..image.clone()
                })
                .is_none()
        );
    }

    #[test]
    fn the_image_inliner_labels_the_stream_by_its_magic_bytes() {
        let store = Arc::new(store());
        let handle = handle("lying");
        // QQ stamps every photo `image/png`, so the store key ends in `.png`
        // even when the stream is a JPEG.
        let id = MediaStore::id_for(&handle, Some("image/png"));
        store
            .save(&id, &[0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 0x4A, 0x46])
            .unwrap();

        let inliner = ImageInliner::new(store);
        let image = Media {
            handle: handle.clone(),
            unique_id: MediaHandle::default(),
            uri: Some(MediaStore::uri(&handle, Some("image/png"))),
            mime: Some("image/png".to_string()),
        };

        let part = inliner.inline(&image).expect("inlined");
        let binary = part.as_binary().expect("a binary part");

        assert_eq!(binary.content_type, "image/jpeg");
        assert_eq!(binary.name.as_deref(), Some(id.as_str()));
    }

    #[test]
    fn the_store_key_prefers_the_unique_id() {
        let media = Media::new(
            handle("download-handle"),
            handle("stable-id"),
            Some("image/jpeg".to_string()),
        );

        assert_eq!(media.key(), &handle("stable-id"));

        let fallback = Media::new(handle("only"), MediaHandle::default(), None);
        assert_eq!(fallback.key(), &handle("only"));
    }

    fn stored_media(part: Part) -> StoredEvent {
        let mut event = Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "default", "1"),
            ActorRef::new("member_a"),
            "1".to_string(),
            "",
        );
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.parts = vec![part];

        StoredEvent {
            id: EventId(1),
            event,
        }
    }

    struct FakeFetcher(Option<Vec<u8>>);

    impl MediaFetcher for FakeFetcher {
        fn fetch<'a>(
            &'a self,
            _handle: &MediaHandle,
            _class: MediaClass,
        ) -> BoxedFetchFuture<'a, Result<Vec<u8>>> {
            let result = match &self.0 {
                Some(bytes) => Ok(bytes.clone()),
                None => Err(anyhow!("boom")),
            };
            Box::pin(async move { result })
        }
    }

    #[test]
    fn a_handle_maps_to_a_stable_id_and_uri() {
        let handle = handle("file");

        assert_eq!(
            MediaStore::id_for(&handle, Some("image/webp")),
            MediaStore::id_for(&handle, Some("image/webp"))
        );
        assert_eq!(
            MediaStore::uri(&handle, Some("image/webp")),
            format!(
                "media://inbound/{}",
                MediaStore::id_for(&handle, Some("image/webp"))
            )
        );
    }

    #[test]
    fn a_known_mime_selects_the_extension() {
        let handle = handle("file");

        assert!(MediaStore::id_for(&handle, Some("image/webp")).ends_with(".webp"));
        assert!(MediaStore::id_for(&handle, Some("application/x-tgsticker")).ends_with(".tgs"));
        assert_eq!(
            MediaStore::id_for(&handle, None),
            MediaStore::id_for(&handle, Some("application/x-unknown"))
        );
    }

    #[test]
    fn resolve_rejects_anything_but_an_inbound_id() {
        let store = store();

        assert!(store.resolve("file:///etc/passwd").is_err());
        assert!(store.resolve("media://outbound/x").is_err());
        assert!(store.resolve("media://inbound/a/b").is_err());
        assert!(store.resolve("media://inbound/..").is_err());
        assert_eq!(
            store.resolve("media://inbound/abc").unwrap(),
            store.root().join("abc")
        );
    }

    #[test]
    fn save_commits_atomically_and_contains_reports_it() {
        let store = store();

        assert!(!store.contains("abc"));
        store.save("abc", b"bytes").unwrap();
        assert!(store.contains("abc"));
        assert_eq!(std::fs::read(store.root().join("abc")).unwrap(), b"bytes");
    }

    #[test]
    fn a_document_gets_the_file_cap_and_media_keeps_the_smaller_one() {
        let document = Part::Document {
            media: Media {
                handle: handle("doc"),
                unique_id: MediaHandle::default(),
                uri: None,
                mime: Some("application/zip".to_string()),
            },
            file_name: Some("a.zip".to_string()),
            caption: None,
        };
        let photo = media_part("photo", None);

        assert_eq!(MediaClass::of(&document), MediaClass::File);
        assert_eq!(MediaClass::of(&photo), MediaClass::Media);
        assert_eq!(MediaClass::of(&document).max_bytes(), FILE_MAX_BYTES);
        assert_eq!(MediaClass::of(&photo).max_bytes(), MEDIA_MAX_BYTES);
        assert_eq!(
            MediaClass::of(&document).fetch_timeout(),
            FILE_FETCH_TIMEOUT
        );
        assert_eq!(MediaClass::of(&photo).fetch_timeout(), MEDIA_FETCH_TIMEOUT);
    }

    #[test]
    fn save_rejects_a_file_over_the_cap() {
        let store = store();
        let too_big = vec![0u8; MEDIA_MAX_BYTES + 1];

        let error = store.save("big", &too_big).unwrap_err();

        assert!(error.to_string().starts_with("media too large:"), "{error}");
    }

    #[test]
    fn prune_removes_old_files_and_keeps_fresh_ones() {
        let store = store();
        store.save("old", b"x").unwrap();
        store.save("new", b"y").unwrap();

        let old = std::fs::File::options()
            .write(true)
            .open(store.root().join("old"))
            .unwrap();
        old.set_modified(SystemTime::now() - Duration::from_secs(60 * 60 * 24 * 30))
            .unwrap();

        assert_eq!(store.prune(MEDIA_TTL), 1);
        assert!(!store.contains("old"));
        assert!(store.contains("new"));
    }

    #[tokio::test]
    async fn ensure_loaded_stores_missing_media() {
        let store = store();
        let uri = MediaStore::uri(&handle("file"), Some("image/jpeg"));
        let events = vec![stored_media(media_part("file", Some(uri.clone())))];

        let fetcher = FakeFetcher(Some(b"bytes".to_vec()));
        ensure_loaded(&events, &fetcher, &store).await;

        let id = MediaStore::id_for(&handle("file"), Some("image/jpeg"));
        assert_eq!(std::fs::read(store.root().join(&id)).unwrap(), b"bytes");
    }

    #[tokio::test]
    async fn ensure_loaded_degrades_on_a_fetch_error() {
        let store = store();
        let uri = MediaStore::uri(&handle("file"), Some("image/jpeg"));
        let events = vec![stored_media(media_part("file", Some(uri)))];

        ensure_loaded(&events, &FakeFetcher(None), &store).await;

        assert!(!store.contains(&MediaStore::id_for(&handle("file"), Some("image/jpeg"))));
    }
}
