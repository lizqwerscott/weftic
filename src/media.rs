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
use std::io::Read;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use crate::llm::{Binary, ChatMessage, ContentPart};
use anyhow::{Context, Result, anyhow, bail};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;

use crate::database::events::StoredEvent;
use crate::event::{Event, EventOrigin, Media, MediaForm, MediaHandle, Part};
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
/// How many pictures one request may carry inline. History keeps handles, not
/// bytes, so this is the only place that decides what the wire actually gets.
pub const REQUEST_IMAGE_COUNT: usize = 4;
/// Total bytes of inline media one request may carry.
pub const REQUEST_IMAGE_BYTES: usize = 8 * 1024 * 1024;
/// A single picture heavier than this is never inlined: paying 4 MiB per
/// request for one photo costs more than the look is worth, and the handle
/// still names the file. `read_media` reports the same limit, so the tool and
/// the request agree about what the model can actually see.
pub const REQUEST_IMAGE_MAX_BYTES: usize = 4 * 1024 * 1024;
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
            Part::Animation { .. } | Part::Video { .. } | Part::Audio { .. } => Self::Media,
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

    /// Whether the store holds bytes for `id`. A file that exists but is empty
    /// counts as missing: an interrupted copy can leave one behind, and every
    /// caller of this method wants to fetch or skip real bytes, not a name.
    pub fn contains(&self, id: &str) -> bool {
        let Ok(path) = self.path(id) else {
            return false;
        };

        path.metadata()
            .is_ok_and(|meta| meta.is_file() && meta.len() > 0)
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
        let path = self.store.resolve(uri).ok()?;

        // The event's mime is the platform's claim, made before the bytes
        // existed, and a picture can be labelled something no one would inline
        // (QQ's file channel calls a JPEG `file`). Look at the file's head: the
        // bytes decide, the claim only keeps what the sniffer does not know.
        let claimed_image = media
            .mime
            .as_deref()
            .is_some_and(|mime| mime.starts_with("image/"));
        // Only pictures are inlined. A sticker's .tgs sniffs as gzip and a
        // video container as itself, and neither is something the model can
        // look at - the projection leaves those as a label.
        let sniffed = sniff_image_mime(&head_of(&path)?);
        if !claimed_image && sniffed.is_none() {
            return None;
        }

        // The stored extension came from the platform's mime, and platforms are
        // not always honest about it (QQ labels JPEG payloads `image/png`). The
        // handle carries whatever mime we label it with, so label what the bytes
        // actually are; an unrecognised stream keeps the extension's mime.
        match sniffed {
            Some(mime) => Some(ContentPart::from_binary_media(
                mime,
                uri,
                path.file_name()
                    .and_then(|name| name.to_str())
                    .map(str::to_string),
            )),
            // An image the sniffer does not recognise still travels as a handle:
            // the request expands it under the budget, and the trace keeps the
            // reference instead of a copy of the bytes.
            None => Some(ContentPart::from_binary_media(
                media.mime.clone()?,
                uri,
                path.file_name()
                    .and_then(|name| name.to_str())
                    .map(str::to_string),
            )),
        }
    }
}

/// One upload, as the request needs it: the bytes stay in the store, and only
/// the provider's id travels back.
pub type UploadFuture<'a> = Pin<Box<dyn Future<Output = Result<String>> + Send + 'a>>;

/// A provider's file store, as the request path sees it. A Responses-shaped
/// provider can name an upload instead of carrying its bytes, which is what
/// keeps one 8 MiB picture from being paid for in every step of every turn.
pub trait MediaUploader: Send + Sync {
    /// Upload one media handle and return the provider's file id. Repeating the
    /// call for the same handle returns the same id without uploading again.
    fn upload<'a>(
        &'a self,
        media_id: &'a str,
        mime: &'a str,
        bytes: &'a [u8],
        name: Option<&'a str>,
    ) -> UploadFuture<'a>;
}

/// The provider's file store with the `media_files` table as its cache: an
/// upload is permanent, so a picture is uploaded once and then named by id.
pub struct FilesUploader {
    files: crate::llm::files::FilesClient,
    database: Arc<crate::database::Database>,
}

impl FilesUploader {
    pub fn new(
        files: crate::llm::files::FilesClient,
        database: Arc<crate::database::Database>,
    ) -> Self {
        Self { files, database }
    }
}

impl MediaUploader for FilesUploader {
    fn upload<'a>(
        &'a self,
        media_id: &'a str,
        mime: &'a str,
        bytes: &'a [u8],
        name: Option<&'a str>,
    ) -> UploadFuture<'a> {
        Box::pin(async move {
            let now = crate::event::Timestamp::now().as_millis();
            if let Some(cached) = self.database.media_file(media_id, now).await? {
                return Ok(cached.file_id);
            }

            let uploaded = self
                .files
                .upload(name.unwrap_or("media"), mime, bytes)
                .await?;
            self.database
                .remember_media_file(crate::database::media_files::MediaFile {
                    media_id: media_id.to_string(),
                    file_id: uploaded.id.clone(),
                    bytes: uploaded.bytes,
                    purpose: crate::llm::files::FILES_PURPOSE.to_string(),
                    uploaded_at: now,
                    expires_at: uploaded.expires_at,
                })
                .await?;
            Ok(uploaded.id)
        })
    }
}
/// How a request spends its inline media budget.
#[derive(Debug, Clone, Copy)]
pub struct MediaBudget {
    /// How many pictures may ride in one request.
    pub images: usize,
    /// Total raw bytes of media one request may carry.
    pub bytes: usize,
    /// A single picture heavier than this is never inlined.
    pub per_image: usize,
}

impl Default for MediaBudget {
    fn default() -> Self {
        Self {
            images: REQUEST_IMAGE_COUNT,
            bytes: REQUEST_IMAGE_BYTES,
            per_image: REQUEST_IMAGE_MAX_BYTES,
        }
    }
}

/// Resolve the `media://` references in `messages` into the bytes a provider
/// needs, newest first, until the budget is spent.
///
/// Newest first is the whole point: the picture this turn is working on gets
/// the budget, and an older one that no longer fits becomes a one-line note
/// naming its handle instead of riding along a hundred more times. Returns how
/// many pictures were inlined.
pub async fn materialize_media(
    messages: &mut [ChatMessage],
    store: &MediaStore,
    budget: MediaBudget,
    uploader: Option<&dyn MediaUploader>,
) -> usize {
    let (mut inlined, mut spent) = (0usize, 0usize);

    for message in messages.iter_mut().rev() {
        let parts = std::mem::take(message.content.parts_mut());
        let mut rebuilt = Vec::with_capacity(parts.len());
        for part in parts.into_iter().rev() {
            rebuilt
                .push(resolve_part(part, store, budget, &mut spent, &mut inlined, uploader).await);
        }
        rebuilt.reverse();
        *message.content.parts_mut() = rebuilt;
    }

    inlined
}

async fn resolve_part(
    part: ContentPart,
    store: &MediaStore,
    budget: MediaBudget,
    spent: &mut usize,
    inlined: &mut usize,
    uploader: Option<&dyn MediaUploader>,
) -> ContentPart {
    match part {
        ContentPart::Binary(binary) => {
            match inline_media(&binary, store, budget, spent, inlined, uploader).await {
                Ok(binary) => ContentPart::Binary(binary),
                Err(note) => ContentPart::Text(note),
            }
        }
        // A tool result can carry pictures too (that is how `read_media`
        // answers on a Responses-shaped provider), so the same budget applies
        // inside the response as at message level.
        ContentPart::ToolResponse(mut response) => {
            if response.attachments.iter().any(carries_media) {
                let attachments = std::mem::take(&mut response.attachments);
                let mut kept = Vec::with_capacity(attachments.len());
                for attachment in attachments.into_iter().rev() {
                    // Attachments are one level deep: a tool result cannot
                    // hold another result, so no recursion is needed here.
                    let attachment = match attachment {
                        ContentPart::Binary(binary) => {
                            match inline_media(&binary, store, budget, spent, inlined, uploader)
                                .await
                            {
                                Ok(binary) => ContentPart::Binary(binary),
                                Err(note) => ContentPart::Text(note),
                            }
                        }
                        other => other,
                    };
                    kept.push(attachment);
                }
                kept.reverse();
                response.attachments = kept;
            }
            ContentPart::ToolResponse(response)
        }
        other => other,
    }
}

fn carries_media(part: &ContentPart) -> bool {
    match part {
        ContentPart::Binary(binary) => binary.media_uri().is_some(),
        _ => false,
    }
}

async fn inline_media(
    binary: &Binary,
    store: &MediaStore,
    budget: MediaBudget,
    spent: &mut usize,
    inlined: &mut usize,
    uploader: Option<&dyn MediaUploader>,
) -> Result<Binary, String> {
    let Some(uri) = binary.media_uri() else {
        return Ok(binary.clone());
    };

    let path = match store.resolve(uri) {
        Ok(path) => path,
        Err(error) => {
            return Err(left_out(
                binary,
                uri,
                None,
                &format!("the store could not resolve it ({error})"),
                false,
            ));
        }
    };
    let mut content_type = binary.content_type.clone();
    let mut size = std::fs::metadata(&path)
        .ok()
        .map(|meta| meta.len() as usize);
    let picture = binary.content_type.starts_with("image/");
    let mut shrunk: Option<Vec<u8>> = None;

    if picture && size.is_some_and(|size| size > budget.per_image) {
        // A heavy photo is still worth seeing: make it lighter instead of
        // handing the model a note about a file it cannot open.
        match compact_image(&path, COMPACT_MAX_SIDE, budget.per_image).await {
            Some((mime, bytes)) => {
                tracing::debug!(
                    target: "media",
                    uri,
                    original = size,
                    compacted = bytes.len(),
                    %mime,
                    "the picture is heavier than the per-image limit; sending a lighter copy"
                );
                size = Some(bytes.len());
                content_type = mime;
                shrunk = Some(bytes);
            }
            None => {
                return Err(left_out(
                    binary,
                    uri,
                    size,
                    &format!(
                        "it is heavier than the {} per-image limit and could not be made lighter",
                        human_bytes(budget.per_image)
                    ),
                    false,
                ));
            }
        }
    }
    if picture && *inlined >= budget.images {
        return Err(left_out(
            binary,
            uri,
            size,
            "this request already carries its media budget",
            true,
        ));
    }

    // A picture the provider already holds costs a request nothing: name it by
    // id and skip both the size budget and the base64 payload. Anything the
    // store cannot upload falls back to the bytes, which is why the budget is
    // checked again below.
    let uploads = picture && uploader.is_some();
    if !uploads && *spent + size.unwrap_or(0) > budget.bytes {
        return Err(left_out(
            binary,
            uri,
            size,
            "this request already carries its media budget",
            true,
        ));
    }

    let bytes = match shrunk {
        Some(bytes) => bytes,
        None => match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) => {
                return Err(left_out(
                    binary,
                    uri,
                    size,
                    &format!("the store could not read it ({error})"),
                    false,
                ));
            }
        },
    };

    // An empty file is not a payload: handing the provider an empty base64 body
    // makes it answer about a picture it cannot see, which reads as if the
    // media had been sent.
    if bytes.is_empty() {
        return Err(left_out(
            binary,
            uri,
            Some(0),
            "the store has the file but no bytes in it",
            false,
        ));
    }

    if uploads && let Some(uploader) = uploader {
        match uploader
            .upload(uri, &content_type, &bytes, binary.name.as_deref())
            .await
        {
            Ok(file_id) => {
                *inlined += 1;
                tracing::trace!(
                    target: "media",
                    uri,
                    file_id = %file_id,
                    "the request names the uploaded picture by id"
                );
                return Ok(Binary::from_file_id(
                    content_type,
                    file_id,
                    binary.name.clone(),
                ));
            }
            Err(error) => {
                tracing::warn!(
                    target: "media",
                    uri,
                    %error,
                    "the provider refused the upload; sending the bytes inline"
                );
            }
        }
    }

    if *spent + bytes.len() > budget.bytes {
        return Err(left_out(
            binary,
            uri,
            Some(bytes.len()),
            "this request already carries its media budget",
            true,
        ));
    }

    *spent += bytes.len();
    if picture {
        *inlined += 1;
    }

    Ok(Binary::from_base64(
        content_type,
        BASE64.encode(&bytes),
        binary.name.clone(),
    ))
}

/// The note that stands in for a picture the request could not carry. It names
/// the handle so the model knows what it is missing, and says plainly whether
/// asking again can help.
fn left_out(
    binary: &Binary,
    uri: &str,
    size: Option<usize>,
    reason: &str,
    retryable: bool,
) -> String {
    let weight = size
        .map(|size| format!(", {}", human_bytes(size)))
        .unwrap_or_default();
    let advice = if retryable {
        "It is still in the store: call read_media on the handle to bring it back into view."
    } else {
        "The bytes are still in the store, but this request cannot carry them; ask the user for a smaller copy if the picture matters."
    };

    format!(
        "[{}{weight}] {uri} was left out of this request: {reason}. {advice}",
        binary.content_type
    )
}

fn human_bytes(bytes: usize) -> String {
    const UNITS: [&str; 3] = ["KiB", "MiB", "GiB"];
    if bytes < 1024 {
        return format!("{bytes} B");
    }

    let mut value = bytes as f64 / 1024.0;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}

/// Recognise an image format by its magic bytes: a platform's declared mime can
/// be wrong (QQ stamps JPEG payloads `image/png`), the header cannot.
fn sniff_image_mime(bytes: &[u8]) -> Option<&'static str> {
    sniff_mime(bytes).filter(|mime| mime.starts_with("image/"))
}

/// How a media file behaves: a still picture, a frame animation, or a motion
/// video. The container decides, not the platform's claim: a .gif stays
/// animated even when it holds one frame, and a sticker's .tgs or .webm is
/// never a still picture.
pub fn sniff_media_form(bytes: &[u8]) -> MediaForm {
    use MediaForm::{Animated, Motion, Still};

    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Animated;
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        // Only an animated WEBP carries an ANIM chunk; a still one never does.
        return if bytes.windows(4).any(|window| window == b"ANIM") {
            Animated
        } else {
            Still
        };
    }
    if bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]) {
        // APNG marks itself with an acTL chunk beside IHDR.
        return if bytes.windows(4).any(|window| window == b"acTL") {
            Animated
        } else {
            Still
        };
    }
    if bytes.len() >= 12 && &bytes[4..8] == b"ftyp" {
        return Motion;
    }
    // Matroska/WebM: the EBML header.
    if bytes.starts_with(&[0x1A, 0x45, 0xDF, 0xA3]) {
        return Motion;
    }

    Still
}

/// One still frame from a video or a motion sticker.
///
/// A model looks at pictures, not at containers: a webm sticker has to become
/// a PNG before anyone can see it. The frame half a second in is usually the
/// pose that carries the emotion, while the first frame of a cut-in is often
/// an empty background; short clips fall back to their very first frame.
///
/// Returns `None` when ffmpeg is missing or the file cannot be decoded, so the
/// caller can say why instead of attaching nothing.
pub async fn video_frame(path: &Path) -> Option<Vec<u8>> {
    for seek in ["0.5", "0"] {
        let output = tokio::process::Command::new("ffmpeg")
            .args(["-v", "error", "-ss", seek, "-i"])
            .arg(path)
            .args(["-frames:v", "1", "-f", "image2pipe", "-vcodec", "png", "-"])
            .output()
            .await
            .ok()?;
        if output.status.success() && !output.stdout.is_empty() {
            return Some(output.stdout);
        }
    }
    None
}

/// Width every frame of a contact sheet is scaled to before tiling. Small
/// enough that six of them still travel as one inline picture.
const CONTACT_SHEET_FRAME_WIDTH: u32 = 320;

/// Width a lone picture is scaled to when it becomes an image for a model.
/// Wider than a sheet's tiles: one picture can afford the detail, and text on a
/// screenshot is unreadable at 320.
const SINGLE_FRAME_WIDTH: u32 = 768;

/// The longest side a picture keeps when it has to be made lighter. Big enough
/// for faces and captions, small enough that a phone photo lands under the
/// per-request budget.
pub const COMPACT_MAX_SIDE: u32 = 1536;

/// The longest span a sheet covers. A long clip is understood from its first
/// two minutes — where the point of a message usually is — instead of costing
/// more frames.
const CONTACT_SHEET_WINDOW_SECS: f64 = 120.0;

/// A few frames of a clip tiled into one PNG, in reading order.
///
/// A model reads a picture, not a timeline: a six second gif and a one minute
/// video both have to become images before anyone can see what happens in
/// them. Frames are sampled evenly — one every two seconds — and capped at
/// `max_frames` and at the sheet's six tiles, so a longer clip is understood
/// less precisely rather than costing more calls. A still picture, a clip with
/// no readable duration, and a decode failure all fall back to a single frame.
pub async fn contact_sheet(path: &Path, max_frames: usize) -> Option<Vec<u8>> {
    if max_frames == 0 {
        return None;
    }
    let Some(duration) = media_duration(path).await else {
        return best_single_frame(path).await;
    };
    let window = duration.clamp(0.5, CONTACT_SHEET_WINDOW_SECS);
    let frames = sheet_frames(window, max_frames);
    if frames == 1 {
        return best_single_frame(path).await;
    }

    let (cols, rows) = sheet_shape(frames);
    let filter = format!(
        "fps={frames}/{window:.3},scale={CONTACT_SHEET_FRAME_WIDTH}:-2,tile={cols}x{rows}:padding=4:margin=4"
    );
    let output = tokio::process::Command::new("ffmpeg")
        .args(["-v", "error", "-t", &format!("{window:.3}"), "-i"])
        .arg(path)
        .args([
            "-vf",
            &filter,
            "-frames:v",
            "1",
            "-f",
            "image2pipe",
            "-vcodec",
            "png",
            "-",
        ])
        .output()
        .await
        .ok()?;
    if output.status.success() && !output.stdout.is_empty() {
        return Some(output.stdout);
    }
    // A container ffmpeg can decode but cannot tile still deserves one frame.
    best_single_frame(path).await
}

/// A scaled frame, or the old unscaled one when ffmpeg can decode but not
/// resize. Never silent: the caller turns `None` into an explanation.
async fn best_single_frame(path: &Path) -> Option<Vec<u8>> {
    match scaled_frame(path).await {
        Some(frame) => Some(frame),
        None => video_frame(path).await,
    }
}

/// How many pictures a clip of `window` seconds gets, within the cap.
fn sheet_frames(window: f64, max_frames: usize) -> usize {
    let wanted = ((window / 2.0).ceil() as usize).clamp(1, max_frames.min(6));
    // Only 1, 2, 3, 4 and 6 tile into a full rectangle; 5 would leave a hole.
    [6, 4, 3, 2, 1]
        .into_iter()
        .find(|frames| *frames <= wanted)
        .unwrap_or(1)
}

/// The tile grid that holds `frames` pictures without an empty cell.
fn sheet_shape(frames: usize) -> (usize, usize) {
    match frames {
        2 => (2, 1),
        3 => (3, 1),
        4 => (2, 2),
        6 => (3, 2),
        _ => (1, 1),
    }
}

/// One frame scaled to the sheet width, for stills and for the fallback path.
async fn scaled_frame(path: &Path) -> Option<Vec<u8>> {
    let filter = format!(
        "scale=w='min({SINGLE_FRAME_WIDTH},iw)':h='min({SINGLE_FRAME_WIDTH},ih)':force_original_aspect_ratio=decrease"
    );
    let output = tokio::process::Command::new("ffmpeg")
        .args(["-v", "error", "-i"])
        .arg(path)
        .args([
            "-vf",
            &filter,
            "-frames:v",
            "1",
            "-f",
            "image2pipe",
            "-vcodec",
            "png",
            "-",
        ])
        .output()
        .await
        .ok()?;
    if output.status.success() && !output.stdout.is_empty() {
        Some(output.stdout)
    } else {
        None
    }
}

/// A picture made lighter, keeping its colours and — while PNG still fits —
/// its transparency.
///
/// A model reads pixels, not file sizes: refusing a heavy photo leaves it
/// explaining a handle instead of looking at the picture. The longest side is
/// capped, PNG is tried before JPEG so a sticker keeps its transparent edges,
/// and only when even JPEG is too heavy is the picture made smaller again.
/// Returns `None` when ffmpeg cannot decode it or no size fits, so the caller
/// keeps its original explanation rather than attaching nothing silently.
pub async fn compact_image(
    path: &Path,
    max_side: u32,
    max_bytes: usize,
) -> Option<(String, Vec<u8>)> {
    for side in [max_side, max_side / 2, 512] {
        if side == 0 {
            continue;
        }
        if let Some(png) = encode_picture(path, side, false).await
            && png.len() <= max_bytes
        {
            return Some(("image/png".to_string(), png));
        }
        if let Some(jpeg) = encode_picture(path, side, true).await
            && jpeg.len() <= max_bytes
        {
            return Some(("image/jpeg".to_string(), jpeg));
        }
    }
    None
}

/// One scaled still frame, as PNG (lossless, keeps alpha) or JPEG (lighter).
async fn encode_picture(path: &Path, max_side: u32, jpeg: bool) -> Option<Vec<u8>> {
    let filter = format!(
        "scale=w='min({max_side},iw)':h='min({max_side},ih)':force_original_aspect_ratio=decrease"
    );
    let mut command = tokio::process::Command::new("ffmpeg");
    command.args(["-v", "error", "-i"]).arg(path).args([
        "-vf",
        &filter,
        "-frames:v",
        "1",
        "-f",
        "image2pipe",
    ]);
    if jpeg {
        command.args(["-vcodec", "mjpeg", "-q:v", "3"]);
    } else {
        command.args(["-vcodec", "png"]);
    }
    let output = command.arg("-").output().await.ok()?;
    if output.status.success() && !output.stdout.is_empty() {
        Some(output.stdout)
    } else {
        None
    }
}

/// Seconds of playback, or `None` when the container carries no duration
/// (a still picture) or ffprobe is missing.
async fn media_duration(path: &Path) -> Option<f64> {
    let output = tokio::process::Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-show_entries",
            "format=duration",
            "-of",
            "default=nokey=1:noprint_wrappers=1",
        ])
        .arg(path)
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?;
    let duration: f64 = text.trim().parse().ok()?;
    (duration.is_finite() && duration > 0.0).then_some(duration)
}

/// How much of a file the sniffer looks at. Every signature below lives in the
/// first block, so a document at the 200 MiB cap is never read into memory.
pub const SNIFF_BYTES: usize = 4096;

/// Recognise a media type by its magic bytes.
///
/// Deliberately conservative: a stream whose header is not recognised returns
/// `None`, so whatever the channel claimed stays in place instead of being
/// replaced by a guess. Covers what the gateway actually carries — pictures,
/// documents, archives and the audio/video containers the channels pass
/// through — not the whole mime registry.
pub fn sniff_mime(bytes: &[u8]) -> Option<&'static str> {
    // Pictures.
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Some("image/jpeg");
    }
    if bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]) {
        return Some("image/png");
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Some("image/gif");
    }
    if bytes.starts_with(b"BM") {
        return Some("image/bmp");
    }
    // ISO base media: MP4, QuickTime, HEIC and AVIF share the `ftyp` box, the
    // major brand after it decides which one this is.
    if bytes.len() >= 12 && &bytes[4..8] == b"ftyp" {
        return Some(match &bytes[8..12] {
            b"avif" | b"avis" => "image/avif",
            b"heic" | b"heix" | b"hevc" | b"hevx" | b"mif1" | b"msf1" => "image/heic",
            b"qt  " => "video/quicktime",
            _ => "video/mp4",
        });
    }

    // RIFF containers: WAV and WEBP share the header, the subtype decides.
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" {
        match &bytes[8..12] {
            b"WEBP" => return Some("image/webp"),
            b"WAVE" => return Some("audio/wav"),
            _ => {}
        }
    }

    // Documents and archives.
    if bytes.starts_with(b"%PDF-") {
        return Some("application/pdf");
    }
    if bytes.starts_with(b"PK\x03\x04") || bytes.starts_with(b"PK\x05\x06") {
        return Some("application/zip");
    }
    if bytes.starts_with(&[0x1F, 0x8B]) {
        return Some("application/gzip");
    }
    if bytes.starts_with(&[0x37, 0x7A, 0xBC, 0xAF, 0x27, 0x1C]) {
        return Some("application/x-7z-compressed");
    }
    if bytes.starts_with(b"Rar!\x1A\x07") {
        return Some("application/vnd.rar");
    }

    // Audio.
    if bytes.starts_with(b"fLaC") {
        return Some("audio/flac");
    }
    if bytes.starts_with(b"OggS") {
        return Some("audio/ogg");
    }
    if bytes.starts_with(b"ID3") {
        return Some("audio/mpeg");
    }
    // A bare MPEG frame sync, without an ID3 tag in front.
    if bytes.len() >= 2
        && bytes[0] == 0xFF
        && matches!(bytes[1], 0xE2 | 0xE3 | 0xF2 | 0xF3 | 0xFA | 0xFB)
    {
        return Some("audio/mpeg");
    }

    None
}

/// `sniff_mime` for a file on disk, reading only its head. `None` when the file
/// cannot be read or the header is not a signature we know.
pub fn sniff_file(path: &Path) -> Option<&'static str> {
    sniff_mime(&head_of(path)?)
}

/// The first `SNIFF_BYTES` of a file.
fn head_of(path: &Path) -> Option<Vec<u8>> {
    let mut head = [0u8; SNIFF_BYTES];
    let mut file = std::fs::File::open(path).ok()?;
    let read = file.read(&mut head).ok()?;

    Some(head[..read].to_vec())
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
            | Part::Sticker { media, .. }
            | Part::Animation { media, .. }
            | Part::Video { media, .. }
            | Part::Audio { media, .. } => media,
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
        | Part::Sticker { media, .. }
        | Part::Animation { media, .. }
        | Part::Video { media, .. }
        | Part::Audio { media, .. } => Some(media),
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
            form: crate::event::MediaForm::Still,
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
    fn the_image_inliner_reads_a_picture_the_channel_called_a_file() {
        let store = Arc::new(store());
        let inliner = ImageInliner::new(store.clone());
        let picture = handle("file-channel");
        let id = MediaStore::id_for(&picture, Some("file"));
        store
            .save(
                &id,
                &[0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 0x4A, 0x46, 0x49, 0x46],
            )
            .unwrap();

        let media = Media {
            handle: picture.clone(),
            unique_id: MediaHandle::default(),
            uri: Some(MediaStore::uri(&picture, Some("file"))),
            mime: Some("file".to_string()),
        };

        let part = inliner.inline(&media).expect("inlined");
        assert_eq!(
            part.as_binary().expect("a binary part").content_type,
            "image/jpeg"
        );

        // A document that claims the same thing stays a text reference.
        let document = handle("file-channel-doc");
        let id = MediaStore::id_for(&document, Some("file"));
        store.save(&id, b"PK\x03\x04archive").unwrap();
        assert!(
            inliner
                .inline(&Media {
                    handle: document.clone(),
                    unique_id: MediaHandle::default(),
                    uri: Some(MediaStore::uri(&document, Some("file"))),
                    mime: Some("file".to_string()),
                })
                .is_none()
        );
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

    /// An empty file is not a stored picture: a copy that emptied its own source
    /// leaves exactly this, and treating it as present hands the model an empty
    /// payload instead of a note about missing bytes.
    #[test]
    fn an_empty_file_is_not_bytes_the_store_has() {
        let store = store();
        std::fs::write(store.root().join("empty.jpg"), b"").unwrap();

        assert!(!store.contains("empty.jpg"));

        store.save("empty.jpg", b"x").unwrap();
        assert!(store.contains("empty.jpg"));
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

    #[test]
    fn a_header_names_the_type_a_channel_may_have_misreported() {
        assert_eq!(
            sniff_mime(b"\xFF\xD8\xFF\xE0\x00\x10JFIF"),
            Some("image/jpeg")
        );
        assert_eq!(
            sniff_mime(b"\x89PNG\r\n\x1A\n\x00\x00\x00\rIHDR"),
            Some("image/png")
        );
        assert_eq!(sniff_mime(b"GIF89a\x01\x00"), Some("image/gif"));
        assert_eq!(
            sniff_mime(b"RIFF\x24\x00\x00\x00WEBPVP8 "),
            Some("image/webp")
        );
        assert_eq!(
            sniff_mime(b"RIFF\x24\x00\x00\x00WAVEfmt "),
            Some("audio/wav")
        );
        assert_eq!(
            sniff_mime(b"\x00\x00\x00\x18ftypheic\x00\x00\x00\x00"),
            Some("image/heic")
        );
        assert_eq!(sniff_mime(b"\x00\x00\x00\x18ftypmp42"), Some("video/mp4"));
        assert_eq!(sniff_mime(b"%PDF-1.7\n"), Some("application/pdf"));
        assert_eq!(sniff_mime(b"PK\x03\x04\x14\x00"), Some("application/zip"));
        assert_eq!(sniff_mime(b"\x1F\x8B\x08\x00"), Some("application/gzip"));
        assert_eq!(sniff_mime(b"ID3\x04\x00"), Some("audio/mpeg"));
        assert_eq!(sniff_mime(b"fLaC\x00\x00"), Some("audio/flac"));
        assert_eq!(sniff_mime(b"OggS\x00\x02"), Some("audio/ogg"));
    }

    #[test]
    fn an_unrecognised_header_keeps_the_channel_claim() {
        assert_eq!(sniff_mime(b""), None);
        assert_eq!(sniff_mime(b"just some text"), None);
        assert_eq!(sniff_mime(b"PK"), None);
        // A WAV is a recognised type, but still not something to inline.
        assert_eq!(sniff_image_mime(b"RIFF\x24\x00\x00\x00WAVEfmt "), None);
    }

    #[test]
    fn the_container_decides_whether_media_is_still_or_moving() {
        assert_eq!(sniff_media_form(b"GIF89a\x01\x00"), MediaForm::Animated);
        assert_eq!(
            sniff_media_form(b"\x89PNG\r\n\x1A\n\x00\x00\x00\rIHDR"),
            MediaForm::Still,
        );
        // An APNG carries the animation-control chunk beside IHDR.
        assert_eq!(
            sniff_media_form(b"\x89PNG\r\n\x1A\n\x00\x00\x00\racTL"),
            MediaForm::Animated,
        );
        assert_eq!(
            sniff_media_form(b"RIFF\x24\x00\x00\x00WEBPVP8 "),
            MediaForm::Still,
        );
        assert_eq!(
            sniff_media_form(b"RIFF\x24\x00\x00\x00WEBPVP8XANIM"),
            MediaForm::Animated,
        );
        assert_eq!(
            sniff_media_form(b"\x00\x00\x00\x18ftypmp42"),
            MediaForm::Motion,
        );
        // Matroska/WebM, which is what a video sticker arrives as.
        assert_eq!(
            sniff_media_form(b"\x1A\x45\xDF\xA3\x01\x00"),
            MediaForm::Motion,
        );
        // A gzip stream (a .tgs sticker) is not a picture and not a video.
        assert_eq!(sniff_media_form(b"\x1F\x8B\x08\x00"), MediaForm::Still);
        assert_eq!(sniff_media_form(b""), MediaForm::Still);
        assert_eq!(sniff_media_form(b"just some text"), MediaForm::Still);
    }

    #[test]
    fn a_longer_clip_gets_more_frames_up_to_the_sheet_cap() {
        // One frame every two seconds, rounded up, then the largest rectangle
        // that fits: a longer clip is understood less precisely, never with
        // more tiles than the sheet holds.
        assert_eq!(sheet_frames(0.5, 6), 1);
        assert_eq!(sheet_frames(2.0, 6), 1);
        assert_eq!(sheet_frames(4.0, 6), 2);
        assert_eq!(sheet_frames(6.0, 6), 3);
        assert_eq!(sheet_frames(8.0, 6), 4);
        assert_eq!(
            sheet_frames(10.0, 6),
            4,
            "five frames have no full rectangle"
        );
        assert_eq!(sheet_frames(12.0, 6), 6);
        assert_eq!(sheet_frames(119.0, 6), 6);
        assert_eq!(sheet_frames(120.0, 3), 3);
        assert_eq!(sheet_frames(120.0, 1), 1);
    }

    #[test]
    fn every_sheet_shape_is_a_full_rectangle() {
        for (frames, (cols, rows)) in [
            (1, (1, 1)),
            (2, (2, 1)),
            (3, (3, 1)),
            (4, (2, 2)),
            (6, (3, 2)),
        ] {
            assert_eq!(sheet_shape(frames), (cols, rows));
            assert_eq!(cols * rows, frames);
        }
    }

    #[tokio::test]
    async fn a_six_second_clip_comes_back_as_three_tiles() {
        if std::process::Command::new("ffmpeg")
            .arg("-version")
            .output()
            .is_err()
        {
            eprintln!("skipping: ffmpeg is not installed");
            return;
        }

        let dir = crate::workspace::temp_base("sheet");
        std::fs::create_dir_all(&dir).expect("a temp dir");
        let path = dir.join("clip.mp4");
        let made = std::process::Command::new("ffmpeg")
            .args([
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "color=c=red:s=64x64:d=6:r=10",
                "-c:v",
                "libx264",
                "-pix_fmt",
                "yuv420p",
                "-y",
            ])
            .arg(&path)
            .status()
            .expect("ffmpeg runs");
        if !made.success() {
            eprintln!("skipping: this ffmpeg has no libx264");
            return;
        }

        let sheet = contact_sheet(&path, 6).await.expect("a sheet");
        assert!(sheet.starts_with(b"\x89PNG"));
        let width = u32::from_be_bytes([sheet[16], sheet[17], sheet[18], sheet[19]]);
        // Three 320px tiles side by side, plus padding: one tile would be 320.
        assert!(width > 900, "expected a three-tile strip, got {width}px");
    }

    fn picture(store: &MediaStore, id: &str, size: usize) -> (String, ContentPart) {
        let handle = handle(id);
        let name = MediaStore::id_for(&handle, Some("image/png"));
        store.save(&name, &vec![0x89u8; size]).unwrap();
        let uri = MediaStore::uri(&handle, Some("image/png"));

        (
            uri.clone(),
            ContentPart::from_binary_media("image/png", uri, None),
        )
    }

    fn bytes_of(part: &ContentPart) -> Vec<u8> {
        let binary = part.as_binary().expect("a binary part");
        let crate::llm::BinarySource::Base64(payload) = &binary.source else {
            panic!("expected the bytes on the wire, got {:?}", binary.source);
        };

        BASE64.decode(payload.as_ref()).expect("valid base64")
    }

    #[tokio::test]
    async fn a_media_handle_becomes_bytes_only_for_the_wire() {
        let store = store();
        let (_uri, part) = picture(&store, "wire", 8);
        let mut messages = vec![ChatMessage::user(crate::llm::MessageContent::from_parts(
            vec![ContentPart::from_text("look at this"), part],
        ))];

        let inlined = materialize_media(&mut messages, &store, MediaBudget::default(), None).await;

        assert_eq!(inlined, 1);
        let parts = messages[0].content.parts();
        assert_eq!(parts[0].as_text(), Some("look at this"));
        assert_eq!(bytes_of(&parts[1]), vec![0x89u8; 8]);
        assert_eq!(
            parts[1].as_binary().expect("binary").content_type,
            "image/png"
        );
    }

    #[tokio::test]
    async fn the_budget_keeps_the_newest_pictures_and_notes_the_rest() {
        let store = store();
        let mut messages = Vec::new();
        let mut uris = Vec::new();
        for index in 0..5 {
            let (uri, part) = picture(&store, &format!("p{index}"), 8);
            uris.push(uri);
            messages.push(ChatMessage::user(crate::llm::MessageContent::from_parts(
                vec![part],
            )));
        }

        let budget = MediaBudget {
            images: 2,
            bytes: REQUEST_IMAGE_BYTES,
            per_image: REQUEST_IMAGE_MAX_BYTES,
        };
        let inlined = materialize_media(&mut messages, &store, budget, None).await;

        assert_eq!(inlined, 2);
        for (index, message) in messages.iter().enumerate() {
            let part = &message.content.parts()[0];
            if index >= 3 {
                assert_eq!(bytes_of(part), vec![0x89u8; 8], "message {index}");
                continue;
            }

            assert_eq!(
                part.as_text().expect("a note"),
                format!(
                    "[image/png, 8 B] {} was left out of this request: this request already carries its media budget. It is still in the store: call read_media on the handle to bring it back into view.",
                    uris[index]
                )
            );
        }
    }

    #[tokio::test]
    async fn a_picture_that_cannot_be_made_lighter_is_not_sent_at_all() {
        let store = store();
        let (uri, part) = picture(&store, "heavy", 8);
        let mut messages = vec![ChatMessage::user(crate::llm::MessageContent::from_parts(
            vec![part],
        ))];

        let budget = MediaBudget {
            images: REQUEST_IMAGE_COUNT,
            bytes: REQUEST_IMAGE_BYTES,
            per_image: 4,
        };
        let inlined = materialize_media(&mut messages, &store, budget, None).await;

        assert_eq!(inlined, 0);
        assert_eq!(
            messages[0].content.parts()[0].as_text().expect("a note"),
            format!(
                "[image/png, 8 B] {uri} was left out of this request: it is heavier than the 4 B per-image limit and could not be made lighter. The bytes are still in the store, but this request cannot carry them; ask the user for a smaller copy if the picture matters."
            )
        );
    }

    #[tokio::test]
    async fn a_heavy_picture_is_shrunk_instead_of_left_out() {
        if tokio::process::Command::new("ffmpeg")
            .arg("-version")
            .output()
            .await
            .is_err()
        {
            eprintln!("skipping: ffmpeg is not installed");
            return;
        }

        let store = store();
        let handle = handle("heavy-real");
        let name = MediaStore::id_for(&handle, Some("image/png"));
        let path = store.path(&name).expect("store path");
        // Compression level 0 keeps the file heavy: the point is that the
        // picture is too big on disk, not that it is hard to decode.
        let made = tokio::process::Command::new("ffmpeg")
            .args([
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "color=c=red:s=1600x1600:d=1",
                "-frames:v",
                "1",
                "-c:v",
                "png",
                "-compression_level",
                "0",
            ])
            .arg("-y")
            .arg(&path)
            .status()
            .await
            .map(|status| status.success())
            .unwrap_or(false);
        if !made {
            eprintln!("skipping: this ffmpeg cannot write a png");
            return;
        }
        assert!(
            std::fs::metadata(&path).expect("written picture").len() > 200_000,
            "the fixture must be heavier than the budget"
        );

        let uri = MediaStore::uri(&handle, Some("image/png"));
        let part = ContentPart::from_binary_media("image/png", uri, Some("big.png".to_string()));
        let mut messages = vec![ChatMessage::user(crate::llm::MessageContent::from_parts(
            vec![part],
        ))];
        let budget = MediaBudget {
            images: REQUEST_IMAGE_COUNT,
            bytes: REQUEST_IMAGE_BYTES,
            per_image: 200_000,
        };

        assert_eq!(
            materialize_media(&mut messages, &store, budget, None).await,
            1
        );
        let binary = messages[0].content.parts()[0]
            .as_binary()
            .expect("the lighter copy rides along");
        assert!(
            binary.content_type == "image/png" || binary.content_type == "image/jpeg",
            "unexpected type: {}",
            binary.content_type
        );
        let bytes = bytes_of(&messages[0].content.parts()[0]);
        assert!(
            bytes.len() <= 200_000,
            "the copy must fit the per-image budget, got {}",
            bytes.len()
        );
    }

    #[tokio::test]
    async fn a_tool_result_spends_the_same_budget_as_a_message() {
        let store = store();
        let (first_uri, first) = picture(&store, "tool-old", 8);
        let (_second_uri, second) = picture(&store, "tool-new", 8);
        let response = crate::llm::ToolResponse::new("call-1", "attached")
            .with_attachments(vec![first, second]);
        let mut messages = vec![ChatMessage::tool(crate::llm::MessageContent::from_parts(
            vec![ContentPart::ToolResponse(response)],
        ))];

        let budget = MediaBudget {
            images: 1,
            bytes: REQUEST_IMAGE_BYTES,
            per_image: REQUEST_IMAGE_MAX_BYTES,
        };
        let inlined = materialize_media(&mut messages, &store, budget, None).await;

        assert_eq!(inlined, 1);
        let ContentPart::ToolResponse(response) = &messages[0].content.parts()[0] else {
            panic!("expected the tool result to stay a tool result");
        };
        assert_eq!(response.attachments.len(), 2, "a note replaces the picture");
        assert_eq!(
            response.attachments[0].as_text().expect("a note"),
            format!(
                "[image/png, 8 B] {first_uri} was left out of this request: this request already carries its media budget. It is still in the store: call read_media on the handle to bring it back into view."
            )
        );
        assert_eq!(bytes_of(&response.attachments[1]), vec![0x89u8; 8]);
        assert_eq!(response.content, "attached");
    }

    #[tokio::test]
    async fn a_handle_the_store_cannot_resolve_is_described_instead_of_sent() {
        let store = store();
        let uri = "media://inbound/absent.png";
        let path = store.resolve(uri).expect("the handle still names a path");
        let error = std::fs::read(&path).expect_err("nothing on disk");
        let mut messages = vec![ChatMessage::user(crate::llm::MessageContent::from_parts(
            vec![ContentPart::from_binary_media("image/png", uri, None)],
        ))];

        let inlined = materialize_media(&mut messages, &store, MediaBudget::default(), None).await;

        assert_eq!(inlined, 0);
        assert_eq!(
            messages[0].content.parts()[0].as_text().expect("a note"),
            format!(
                "[image/png] {uri} was left out of this request: the store could not read it ({error}). The bytes are still in the store, but this request cannot carry them; ask the user for a smaller copy if the picture matters."
            )
        );
    }
    struct FakeUploads {
        uploads: std::sync::Mutex<Vec<String>>,
        refuse: bool,
    }

    impl FakeUploads {
        fn new(refuse: bool) -> Self {
            Self {
                uploads: std::sync::Mutex::new(Vec::new()),
                refuse,
            }
        }

        fn calls(&self) -> Vec<String> {
            self.uploads.lock().expect("not poisoned").clone()
        }
    }

    impl MediaUploader for FakeUploads {
        fn upload<'a>(
            &'a self,
            media_id: &'a str,
            _mime: &'a str,
            _bytes: &'a [u8],
            _name: Option<&'a str>,
        ) -> UploadFuture<'a> {
            Box::pin(async move {
                self.uploads
                    .lock()
                    .expect("not poisoned")
                    .push(media_id.to_string());
                if self.refuse {
                    return Err(anyhow!("the provider said no"));
                }
                Ok(format!(
                    "file-api-{}",
                    media_id.replace(|c: char| !c.is_alphanumeric(), "-")
                ))
            })
        }
    }

    fn one_picture(store: &MediaStore, id: &str) -> (String, Vec<ChatMessage>) {
        let (uri, part) = picture(store, id, 8);
        let messages = vec![ChatMessage::user(crate::llm::MessageContent::from_parts(
            vec![part],
        ))];
        (uri, messages)
    }

    #[tokio::test]
    async fn an_uploaded_picture_travels_as_a_file_id() {
        let store = store();
        let (uri, mut messages) = one_picture(&store, "upload");
        let uploads = FakeUploads::new(false);

        let inlined = materialize_media(
            &mut messages,
            &store,
            MediaBudget::default(),
            Some(&uploads),
        )
        .await;

        assert_eq!(inlined, 1);
        let binary = messages[0].content.parts()[0]
            .as_binary()
            .expect("a binary part");
        assert_eq!(
            uploads.calls(),
            vec![uri],
            "the handle is uploaded, not bytes"
        );
        let expected = format!(
            "file-api-{}",
            uploads.calls()[0].replace(|c: char| !c.is_alphanumeric(), "-")
        );
        assert_eq!(binary.file_id(), Some(expected.as_str()));
        assert_eq!(
            binary.clone().into_url(),
            format!("file-api://{expected}"),
            "an upload has no data URL to send"
        );
    }

    #[tokio::test]
    async fn an_upload_that_fails_falls_back_to_the_bytes() {
        let store = store();
        let (uri, mut messages) = one_picture(&store, "refused");
        let uploads = FakeUploads::new(true);

        let inlined = materialize_media(
            &mut messages,
            &store,
            MediaBudget::default(),
            Some(&uploads),
        )
        .await;

        assert_eq!(inlined, 1);
        assert_eq!(uploads.calls(), vec![uri]);
        assert_eq!(bytes_of(&messages[0].content.parts()[0]), vec![0x89u8; 8]);
    }

    #[tokio::test]
    async fn an_upload_does_not_spend_the_byte_budget() {
        let store = store();
        let (_uri, mut messages) = one_picture(&store, "cheap");
        let uploads = FakeUploads::new(false);
        let budget = MediaBudget {
            images: REQUEST_IMAGE_COUNT,
            bytes: 1,
            per_image: REQUEST_IMAGE_MAX_BYTES,
        };

        let inlined = materialize_media(&mut messages, &store, budget, Some(&uploads)).await;

        assert_eq!(
            inlined, 1,
            "a named upload costs the request nothing, so the byte budget never sees it"
        );
        assert_eq!(uploads.calls().len(), 1);
    }

    #[tokio::test]
    async fn a_picture_over_the_count_budget_is_never_uploaded() {
        let store = store();
        let (_old_uri, old) = picture(&store, "old", 8);
        let (_new_uri, new) = picture(&store, "new", 8);
        let mut messages = vec![
            ChatMessage::user(crate::llm::MessageContent::from_parts(vec![old])),
            ChatMessage::user(crate::llm::MessageContent::from_parts(vec![new])),
        ];
        let uploads = FakeUploads::new(false);
        let budget = MediaBudget {
            images: 1,
            bytes: REQUEST_IMAGE_BYTES,
            per_image: REQUEST_IMAGE_MAX_BYTES,
        };

        let inlined = materialize_media(&mut messages, &store, budget, Some(&uploads)).await;

        assert_eq!(inlined, 1);
        assert_eq!(uploads.calls().len(), 1, "the note never spends an upload");
        assert!(messages[0].content.parts()[0].as_text().is_some());
        assert!(messages[1].content.parts()[0].as_binary().is_some());
    }
}
