//! The QQ REST API: the endpoints this channel needs, with failures classified
//! as retryable or not so the sender knows whether a repeat can help.

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use anyhow::anyhow;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

use crate::channel::qqbot::msgid::PassiveReply;
use crate::channel::qqbot::token::TokenManager;
use crate::channel::sender::{ReplyAnchor, SentMessage};
use crate::channel::{ChannelChatType, DeliveryTarget};

pub const API_BASE: &str = "https://api.sgroup.qq.com";

/// The direct upload carries the bytes base64-encoded in a JSON body, and the
/// platform refuses anything larger than this.
pub const DIRECT_UPLOAD_MAX_BYTES: usize = 5 * 1024 * 1024;

/// `upload_prepare` wants the MD5 of the first 10 002 432 bytes (about 9.54
/// MiB) next to the checksums of the whole file.
pub const PREPARE_MD5_PREFIX_BYTES: usize = 10_002_432;

/// The three checksums `upload_prepare` announces for a file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileHashes {
    pub md5: String,
    pub sha1: String,
    pub md5_10m: String,
}

/// Hash the first `len` bytes of `path` in one streaming pass, so a file too
/// large to hold in memory can still be announced. A file shorter than
/// announced is an error, not a partial hash.
pub fn file_hashes(path: &Path, len: u64) -> std::io::Result<FileHashes> {
    use std::io::Read as _;

    let mut file = std::fs::File::open(path)?;
    let mut md5 = checksum::Md5::new();
    let mut sha1 = checksum::Sha1::new();
    let mut head = checksum::Md5::new();
    let mut head_len = 0usize;
    let mut total = 0u64;
    let mut buffer = vec![0u8; 1024 * 1024];

    loop {
        let read = file.read(&mut buffer)?;

        if read == 0 {
            break;
        }

        let chunk = &buffer[..read];
        md5.update(chunk);
        sha1.update(chunk);

        if head_len < PREPARE_MD5_PREFIX_BYTES {
            let take = (PREPARE_MD5_PREFIX_BYTES - head_len).min(chunk.len());
            head.update(&chunk[..take]);
            head_len += take;
        }

        total += read as u64;
    }

    if total != len {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!("file is {total} bytes, {len} were announced"),
        ));
    }

    Ok(FileHashes {
        md5: checksum::hex(&md5.finish()),
        sha1: checksum::hex(&sha1.finish()),
        md5_10m: checksum::hex(&head.finish()),
    })
}

/// A failed API call. `retryable` marks transport failures and
/// server-side rejections: anything a repeat might survive.
pub struct ApiError {
    pub retryable: bool,
    pub source: anyhow::Error,
}

impl std::fmt::Debug for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiError")
            .field("retryable", &self.retryable)
            .field("source", &format!("{:#}", self.source))
            .finish()
    }
}

impl std::error::Error for ApiError {}

impl ApiError {
    fn transport(source: anyhow::Error) -> Self {
        Self {
            retryable: true,
            source,
        }
    }

    fn rejected(source: anyhow::Error) -> Self {
        Self {
            retryable: false,
            source,
        }
    }

    fn status(status: StatusCode, path: &str, body: &Value) -> Self {
        Self {
            retryable: status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS,
            source: anyhow!("qq api `{path}` returned {status}: {body}"),
        }
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:#}", self.source)
    }
}

pub struct ApiClient {
    http: reqwest::Client,
    token: Arc<TokenManager>,
    base: String,
    /// Pinned by unit tests so they never call the app-token endpoint.
    #[cfg(test)]
    static_token: Option<String>,
}

impl ApiClient {
    pub fn new(token: Arc<TokenManager>) -> Arc<Self> {
        Self::with_base(token, None)
    }

    /// `base` overrides the production OpenAPI host; the sandbox uses a
    /// different host, and events only flow through the host they belong to.
    pub fn with_base(token: Arc<TokenManager>, base: Option<String>) -> Arc<Self> {
        Arc::new(Self {
            http: reqwest::Client::new(),
            token,
            base: base.unwrap_or_else(|| API_BASE.to_owned()),
            #[cfg(test)]
            static_token: None,
        })
    }

    /// A client for `base` that sends a fixed bearer token, so tests can point
    /// it at a local mock without reaching the token endpoint.
    #[cfg(test)]
    pub fn for_test(base: impl Into<String>, token: &str) -> Arc<Self> {
        Arc::new(Self {
            http: reqwest::Client::new(),
            token: TokenManager::new("app", "secret"),
            base: base.into(),
            static_token: Some(token.to_string()),
        })
    }

    pub fn token(&self) -> &TokenManager {
        &self.token
    }

    pub async fn invalidate_token(&self) {
        self.token.invalidate().await;
    }

    /// The one-shot WebSocket URL. It is fetched again for every reconnect.
    pub async fn gateway_url(&self) -> Result<String, ApiError> {
        let value = self.request(Method::GET, "/gateway", None).await?;

        value
            .get("url")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| {
                ApiError::rejected(anyhow!("qq `/gateway` response has no `url`: {value}"))
            })
    }

    /// Post one message: passive when `body` carries a `msg_id`,
    /// active otherwise.
    pub async fn send_message(
        &self,
        target: &DeliveryTarget,
        body: &Value,
    ) -> Result<SentMessage, ApiError> {
        let path = match target.chat_type() {
            ChannelChatType::Group => format!("/v2/groups/{}/messages", target.target_id()),
            ChannelChatType::Direct => format!("/v2/users/{}/messages", target.target_id()),
        };

        let value = self.request(Method::POST, &path, Some(body)).await?;
        let id = value.get("id").and_then(Value::as_str).unwrap_or_default();

        // `ref_idx` is the handle a later `message_reference` quotes; without
        // it a reply to this message can only be shown as an empty reference.
        Ok(SentMessage::new(id).with_ref_key(parse_ref_idx(&value)))
    }

    /// Upload bytes and return the `file_info` handle a media message carries.
    /// One-shot: the bytes travel base64-encoded in the request body, so this
    /// path stops at `DIRECT_UPLOAD_MAX_BYTES`; everything larger goes through
    /// [`Self::upload_media_chunked`].
    pub async fn upload_media(
        &self,
        target: &DeliveryTarget,
        file_type: MediaFileType,
        file_name: &str,
        bytes: &[u8],
    ) -> Result<String, ApiError> {
        let path = files_path(target);
        let file_data = BASE64.encode(bytes);
        let body = upload_body(file_type, &file_data, file_name);
        let value = self.request(Method::POST, &path, Some(&body)).await?;

        file_info_at(&path, &value)
    }

    /// The chunked upload, for anything the one-shot body cannot carry: ask
    /// for a part plan, PUT every part to its presigned URL, tell the platform
    /// each part landed, then merge the parts into one `file_info`.
    ///
    /// Retrying is the caller's call: a failure anywhere restarts the whole
    /// flow, which is also what mints fresh presigned URLs.
    pub async fn upload_media_chunked(
        &self,
        target: &DeliveryTarget,
        file_type: MediaFileType,
        file_name: &str,
        bytes: &[u8],
    ) -> Result<String, ApiError> {
        let plan = self
            .upload_prepare(target, file_type, file_name, bytes)
            .await?;
        let blocks = split_blocks(bytes, plan.block_size);
        let mut index = 0;

        self.upload_chunked_blocks(
            target,
            file_type,
            file_name,
            bytes.len() as u64,
            &plan,
            move |_offset, _expected| {
                let block = blocks[index].to_vec();
                index += 1;

                Ok(block)
            },
        )
        .await
    }

    /// The chunked upload for a file too large to hold in memory: the
    /// checksums are hashed in one streaming pass, and every part is read from
    /// disk just before it is PUT, so memory stays at one block.
    pub async fn upload_media_chunked_path(
        &self,
        target: &DeliveryTarget,
        file_type: MediaFileType,
        file_name: &str,
        len: u64,
        path: &Path,
    ) -> Result<String, ApiError> {
        let display = path.display().to_string();
        let hashes = {
            let path = path.to_path_buf();

            tokio::task::spawn_blocking(move || file_hashes(&path, len))
                .await
                .map_err(|error| ApiError::transport(anyhow!("hashing {display}: {error}")))?
                .map_err(|error| ApiError::transport(anyhow!("hashing {display}: {error}")))?
        };

        let plan = self
            .upload_prepare_hashed(target, file_type, file_name, len, &hashes)
            .await?;

        let label = display;
        let mut file = std::fs::File::open(path)
            .map_err(|error| ApiError::transport(anyhow!("reading {label}: {error}")))?;

        self.upload_chunked_blocks(
            target,
            file_type,
            file_name,
            len,
            &plan,
            move |offset, expected| {
                use std::io::{Read as _, Seek as _, SeekFrom};

                file.seek(SeekFrom::Start(offset))
                    .map_err(|error| ApiError::transport(anyhow!("reading {label}: {error}")))?;

                let mut block = vec![0u8; expected];
                file.read_exact(&mut block)
                    .map_err(|error| ApiError::transport(anyhow!("reading {label}: {error}")))?;

                Ok(block)
            },
        )
        .await
    }

    /// PUT every announced part and merge them. `read_block` gets the block
    /// offset and size and runs between network hops, so a synchronous local
    /// read of one block is cheaper than a task hop.
    async fn upload_chunked_blocks<F>(
        &self,
        target: &DeliveryTarget,
        file_type: MediaFileType,
        file_name: &str,
        len: u64,
        plan: &UploadPlan,
        mut read_block: F,
    ) -> Result<String, ApiError>
    where
        F: FnMut(u64, usize) -> Result<Vec<u8>, ApiError>,
    {
        let sizes = block_sizes(len, plan.block_size);

        if sizes.len() != plan.parts.len() {
            return Err(ApiError::rejected(anyhow!(
                "qq `{}` announced {} parts for {} blocks of {} bytes",
                prepare_path(target),
                plan.parts.len(),
                sizes.len(),
                plan.block_size
            )));
        }

        let mut offset = 0u64;

        for (part, expected) in plan.parts.iter().zip(&sizes) {
            let block = read_block(offset, *expected)?;

            if block.len() != *expected {
                return Err(ApiError::rejected(anyhow!(
                    "qq `{}` part {} needs {} bytes, read {}",
                    prepare_path(target),
                    part.index,
                    expected,
                    block.len()
                )));
            }

            if let Some(announced) = part.block_size
                && announced != block.len()
            {
                return Err(ApiError::rejected(anyhow!(
                    "qq `{}` part {} announces {} bytes, the plan needs {}",
                    prepare_path(target),
                    part.index,
                    announced,
                    block.len()
                )));
            }

            self.put_part(&part.presigned_url, &block).await?;
            self.upload_part_finish(target, &plan.upload_id, part.index, &block)
                .await?;

            offset += *expected as u64;
        }

        self.upload_merge(target, file_type, file_name, &plan.upload_id)
            .await
    }

    /// Step one: announce the file and receive the part plan.
    pub async fn upload_prepare(
        &self,
        target: &DeliveryTarget,
        file_type: MediaFileType,
        file_name: &str,
        bytes: &[u8],
    ) -> Result<UploadPlan, ApiError> {
        let path = prepare_path(target);
        let body = upload_prepare_body(file_type, file_name, bytes);
        let value = self.request(Method::POST, &path, Some(&body)).await?;

        parse_upload_plan(&path, &value)
    }

    /// Step one for a file whose hashes were computed while streaming it.
    pub async fn upload_prepare_hashed(
        &self,
        target: &DeliveryTarget,
        file_type: MediaFileType,
        file_name: &str,
        len: u64,
        hashes: &FileHashes,
    ) -> Result<UploadPlan, ApiError> {
        let path = prepare_path(target);
        let body = upload_prepare_body_with(file_type, file_name, len, hashes);
        let value = self.request(Method::POST, &path, Some(&body)).await?;

        parse_upload_plan(&path, &value)
    }

    /// Step three: tell the platform one part is complete.
    pub async fn upload_part_finish(
        &self,
        target: &DeliveryTarget,
        upload_id: &str,
        part_index: u32,
        block: &[u8],
    ) -> Result<(), ApiError> {
        let path = part_finish_path(target);
        let body = upload_part_finish_body(upload_id, part_index, block.len(), block);
        self.request(Method::POST, &path, Some(&body)).await?;

        Ok(())
    }

    /// Step four: merge the parts; the reply carries the `file_info`.
    pub async fn upload_merge(
        &self,
        target: &DeliveryTarget,
        file_type: MediaFileType,
        file_name: &str,
        upload_id: &str,
    ) -> Result<String, ApiError> {
        let path = files_path(target);
        let body = upload_merge_body(file_type, file_name, upload_id);
        let value = self.request(Method::POST, &path, Some(&body)).await?;

        file_info_at(&path, &value)
    }

    /// Step two: PUT one block to its presigned URL. The URL carries its own
    /// signature, so this deliberately sends no Authorization header.
    async fn put_part(&self, presigned_url: &str, block: &[u8]) -> Result<(), ApiError> {
        let label = redacted_url(presigned_url);

        let response = self
            .http
            .put(presigned_url)
            .body(block.to_vec())
            .send()
            .await
            .map_err(|error| ApiError::transport(anyhow!("qq upload part {label}: {error}")))?;

        let status = response.status();

        if status.is_success() {
            return Ok(());
        }

        let bytes = response.bytes().await.unwrap_or_default();
        let value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
        };

        Err(ApiError::status(status, &label, &value))
    }

    /// The bearer token for one call. Tests pin one, so they never reach the
    /// app-token endpoint.
    async fn bearer(&self) -> Result<String, ApiError> {
        #[cfg(test)]
        if let Some(token) = &self.static_token {
            return Ok(token.clone());
        }

        self.token.access_token().await.map_err(ApiError::transport)
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, ApiError> {
        let token = self.bearer().await?;

        let mut request = self
            .http
            .request(method, format!("{}{path}", self.base))
            .header("Authorization", format!("QQBot {token}"));

        if let Some(body) = body {
            request = request.json(body);
        }

        let response = request
            .send()
            .await
            .map_err(|error| ApiError::transport(anyhow!("qq api `{path}`: {error}")))?;

        let status = response.status();
        let bytes = response.bytes().await.map_err(|error| {
            ApiError::transport(anyhow!("reading the qq api response for `{path}`: {error}"))
        })?;

        // Some endpoints answer with no body at all; anything else is JSON.
        let value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
        };

        if status == StatusCode::UNAUTHORIZED {
            self.token.invalidate().await;
        }

        if status.is_success() {
            Ok(value)
        } else {
            Err(ApiError::status(status, path, &value))
        }
    }
}

/// The upload classification QQ wants for a file: the `file_type` of the
/// one-shot upload endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaFileType {
    /// `1`: images.
    Image,
    /// `2`: videos.
    Video,
    /// `3`: voice; the platform only accepts silk here.
    Voice,
    /// `4`: everything else, including wav/mp3 audio.
    File,
}

impl MediaFileType {
    fn code(self) -> u8 {
        match self {
            Self::Image => 1,
            Self::Video => 2,
            Self::Voice => 3,
            Self::File => 4,
        }
    }
}

/// The one-shot upload body. QQ wants `file_name` for plain files only.
pub fn upload_body(file_type: MediaFileType, file_data: &str, file_name: &str) -> Value {
    let mut body = json!({
        "file_type": file_type.code(),
        "file_data": file_data,
        "srv_send_msg": false,
    });

    if file_type == MediaFileType::File {
        body["file_name"] = json!(file_name);
    }

    body
}

/// The part plan `upload_prepare` hands back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadPlan {
    pub upload_id: String,
    pub block_size: usize,
    pub parts: Vec<UploadPart>,
}

/// One part of a chunked upload. The platform numbers parts from zero.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadPart {
    pub index: u32,
    /// Pre-signed: it already carries its own authorization, in the query.
    pub presigned_url: String,
    /// The size the platform announced for this part, when it said one.
    pub block_size: Option<usize>,
}

/// Cut `bytes` into the blocks `upload_prepare` announced. The last block is
/// whatever is left over; an empty file has no blocks at all.
pub fn split_blocks(bytes: &[u8], block_size: usize) -> Vec<&[u8]> {
    bytes.chunks(block_size).collect()
}

/// The sizes of the blocks a file of `len` bytes is cut into: every block is
/// `block_size` except the last, and an empty file has no blocks at all.
pub fn block_sizes(len: u64, block_size: usize) -> Vec<usize> {
    if block_size == 0 || len == 0 {
        return Vec::new();
    }

    let block_size = block_size as u64;
    let count = len.div_ceil(block_size);
    let mut sizes = vec![block_size as usize; count as usize - 1];
    sizes.push((len - (count - 1) * block_size) as usize);

    sizes
}

/// The `upload_prepare` body: size plus the three checksums the platform
/// asks for — whole-file MD5, whole-file SHA-1, and the MD5 of the first
/// `PREPARE_MD5_PREFIX_BYTES` bytes.
pub fn upload_prepare_body(file_type: MediaFileType, file_name: &str, bytes: &[u8]) -> Value {
    let head = &bytes[..bytes.len().min(PREPARE_MD5_PREFIX_BYTES)];

    upload_prepare_body_with(
        file_type,
        file_name,
        bytes.len() as u64,
        &FileHashes {
            md5: checksum::md5_hex(bytes),
            sha1: checksum::sha1_hex(bytes),
            md5_10m: checksum::md5_hex(head),
        },
    )
}

/// The same body for a file whose checksums were computed without reading it
/// into memory.
pub fn upload_prepare_body_with(
    file_type: MediaFileType,
    file_name: &str,
    len: u64,
    hashes: &FileHashes,
) -> Value {
    json!({
        "file_type": file_type.code(),
        "file_size": len.to_string(),
        "file_name": file_name,
        "md5": hashes.md5,
        "sha1": hashes.sha1,
        "md5_10m": hashes.md5_10m,
    })
}

/// The `upload_part_finish` body: which task, which part, how big it is, and
/// the part's own MD5.
pub fn upload_part_finish_body(
    upload_id: &str,
    part_index: u32,
    block_size: usize,
    block: &[u8],
) -> Value {
    json!({
        "upload_id": upload_id,
        "part_index": part_index,
        "block_size": block_size.to_string(),
        "md5": checksum::md5_hex(block),
    })
}

/// The merge body: `upload_id` replaces `file_data` (and `url`), so the
/// platform stitches the uploaded parts together server-side.
pub fn upload_merge_body(file_type: MediaFileType, file_name: &str, upload_id: &str) -> Value {
    json!({
        "file_type": file_type.code(),
        "srv_send_msg": false,
        "file_name": file_name,
        "upload_id": upload_id,
    })
}

fn parse_upload_plan(path: &str, value: &Value) -> Result<UploadPlan, ApiError> {
    let upload_id = value
        .get("upload_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| ApiError::rejected(anyhow!("qq `{path}` has no `upload_id`: {value}")))?
        .to_string();

    let block_size = value
        .get("block_size")
        .and_then(decimal)
        .filter(|size| *size > 0)
        .ok_or_else(|| {
            ApiError::rejected(anyhow!("qq `{path}` has no usable `block_size`: {value}"))
        })?;

    let announced = value
        .get("parts")
        .and_then(Value::as_array)
        .ok_or_else(|| ApiError::rejected(anyhow!("qq `{path}` has no `parts`: {value}")))?;

    let mut parts = Vec::with_capacity(announced.len());

    for part in announced {
        let index = part
            .get("index")
            .and_then(Value::as_u64)
            .and_then(|index| u32::try_from(index).ok())
            .ok_or_else(|| {
                ApiError::rejected(anyhow!("qq `{path}` part has no `index`: {part}"))
            })?;
        let presigned_url = part
            .get("presigned_url")
            .and_then(Value::as_str)
            .filter(|url| !url.is_empty())
            .ok_or_else(|| {
                ApiError::rejected(anyhow!(
                    "qq `{path}` part {index} has no `presigned_url`: {part}"
                ))
            })?
            .to_string();

        parts.push(UploadPart {
            index,
            presigned_url,
            block_size: part.get("block_size").and_then(decimal),
        });
    }

    Ok(UploadPlan {
        upload_id,
        block_size,
        parts,
    })
}

/// The platform writes byte counts as decimal strings; accept a JSON number
/// too, since that is what older replies used.
fn decimal(value: &Value) -> Option<usize> {
    match value {
        Value::String(text) => text.trim().parse().ok(),
        Value::Number(number) => number.as_u64().and_then(|n| usize::try_from(n).ok()),
        _ => None,
    }
}

/// A presigned URL without its query string: the query holds the signature,
/// which must never end up in a log or an error message.
fn redacted_url(url: &str) -> String {
    let end = url.find(['?', '#']).unwrap_or(url.len());

    url[..end].to_string()
}

fn file_info_at(path: &str, value: &Value) -> Result<String, ApiError> {
    value
        .get("file_info")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| ApiError::rejected(anyhow!("qq `{path}` has no `file_info`: {value}")))
}

fn files_path(target: &DeliveryTarget) -> String {
    match target.chat_type() {
        ChannelChatType::Group => format!("/v2/groups/{}/files", target.target_id()),
        ChannelChatType::Direct => format!("/v2/users/{}/files", target.target_id()),
    }
}

fn prepare_path(target: &DeliveryTarget) -> String {
    match target.chat_type() {
        ChannelChatType::Group => format!("/v2/groups/{}/upload_prepare", target.target_id()),
        ChannelChatType::Direct => format!("/v2/users/{}/upload_prepare", target.target_id()),
    }
}

fn part_finish_path(target: &DeliveryTarget) -> String {
    match target.chat_type() {
        ChannelChatType::Group => format!("/v2/groups/{}/upload_part_finish", target.target_id()),
        ChannelChatType::Direct => format!("/v2/users/{}/upload_part_finish", target.target_id()),
    }
}

/// A media message: `msg_type: 7` carries the uploaded `file_info`, and the
/// caption becomes the message text.
pub fn media_message_body(
    file_info: &str,
    caption: Option<&str>,
    passive: Option<&PassiveReply>,
) -> Value {
    let mut body = json!({ "msg_type": 7, "media": { "file_info": file_info } });

    if let Some(caption) = caption {
        body["content"] = json!(caption);
    }

    if let Some(passive) = passive {
        body["msg_id"] = json!(passive.msg_id);
        body["msg_seq"] = json!(passive.msg_seq);
    }

    body
}
/// The send response's `ext_info.ref_idx`: the handle a later
/// `message_reference` quotes this message by, when the platform returned it.
fn parse_ref_idx(value: &Value) -> Option<String> {
    value
        .pointer("/ext_info/ref_idx")
        .and_then(Value::as_str)
        .map(str::to_string)
}

/// How one outgoing text message is encoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageFormat {
    /// `msg_type: 0` — plain text.
    Text,
    /// `msg_type: 2` — markdown. Only bots granted markdown may send it.
    Markdown,
}

/// A text message body. With a `PassiveReply` it answers that inbound
/// message inside the window; without one it is a standalone (active) message.
/// `reply` adds the visible quote block (independent of the passive slot).
pub fn message_body(
    content: &str,
    passive: Option<&PassiveReply>,
    format: MessageFormat,
    reply: Option<&ReplyAnchor>,
) -> Value {
    let mut body = match format {
        MessageFormat::Text => json!({ "content": content, "msg_type": 0 }),
        MessageFormat::Markdown => json!({ "markdown": { "content": content }, "msg_type": 2 }),
    };

    if let Some(passive) = passive {
        body["msg_id"] = json!(passive.msg_id);
        body["msg_seq"] = json!(passive.msg_seq);
    }

    if let Some(reply) = reply {
        body["message_reference"] = json!({ "message_id": reply.key });
    }

    body
}

/// MD5 and SHA-1, which upload_prepare wants as whole-file checksums.
///
/// The crate only ever reports these digests, never verifies one, so the two
/// algorithms live here rather than as dependencies; the reference vectors in
/// the tests pin them.
mod checksum {
    pub(super) fn md5_hex(bytes: &[u8]) -> String {
        let mut hasher = Md5::new();
        hasher.update(bytes);

        hex(&hasher.finish())
    }

    pub(super) fn sha1_hex(bytes: &[u8]) -> String {
        let mut hasher = Sha1::new();
        hasher.update(bytes);

        hex(&hasher.finish())
    }

    pub(super) fn hex(bytes: &[u8]) -> String {
        let mut out = String::with_capacity(bytes.len() * 2);

        for byte in bytes {
            out.push_str(&format!("{byte:02x}"));
        }

        out
    }

    pub(super) struct Md5 {
        state: [u32; 4],
        buffer: Vec<u8>,
        length: u64,
    }

    impl Md5 {
        pub(super) fn new() -> Self {
            Self {
                state: [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476],
                buffer: Vec::with_capacity(64),
                length: 0,
            }
        }

        pub(super) fn update(&mut self, bytes: &[u8]) {
            self.length = self.length.wrapping_add(bytes.len() as u64);

            for byte in bytes {
                self.buffer.push(*byte);

                if self.buffer.len() == 64 {
                    self.compress();
                }
            }
        }

        fn compress(&mut self) {
            let mut block = [0u8; 64];
            block.copy_from_slice(&self.buffer[..64]);

            let mut words = [0u32; 16];

            for (i, word) in words.iter_mut().enumerate() {
                *word = u32::from_le_bytes([
                    block[i * 4],
                    block[i * 4 + 1],
                    block[i * 4 + 2],
                    block[i * 4 + 3],
                ]);
            }

            // The per-round shift, chosen by the position within the round.
            let shifts: [u32; 16] = [7, 12, 17, 22, 5, 9, 14, 20, 4, 11, 16, 23, 6, 10, 15, 21];
            // The RFC 1321 constant table.
            let table: [u32; 64] = [
                0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
                0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
                0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
                0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
                0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
                0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
                0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
                0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
                0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
                0xeb86d391,
            ];

            let mut a = self.state[0];
            let mut b = self.state[1];
            let mut c = self.state[2];
            let mut d = self.state[3];

            for i in 0..64 {
                let (f, g) = match i / 16 {
                    0 => ((b & c) | (!b & d), i),
                    1 => ((d & b) | (!d & c), (5 * i + 1) % 16),
                    2 => (b ^ c ^ d, (3 * i + 5) % 16),
                    _ => (c ^ (b | !d), (7 * i) % 16),
                };

                let mixed = a
                    .wrapping_add(f)
                    .wrapping_add(table[i])
                    .wrapping_add(words[g])
                    .rotate_left(shifts[(i % 4) + 4 * (i / 16)]);

                a = d;
                d = c;
                c = b;
                b = b.wrapping_add(mixed);
            }

            self.state[0] = self.state[0].wrapping_add(a);
            self.state[1] = self.state[1].wrapping_add(b);
            self.state[2] = self.state[2].wrapping_add(c);
            self.state[3] = self.state[3].wrapping_add(d);
            self.buffer.drain(..64);
        }

        pub(super) fn finish(mut self) -> [u8; 16] {
            let bit_length = self.length.wrapping_mul(8);

            self.buffer.push(0x80);
            while self.buffer.len() % 64 != 56 {
                self.buffer.push(0);
            }
            self.buffer.extend_from_slice(&bit_length.to_le_bytes());

            while !self.buffer.is_empty() {
                self.compress();
            }

            let mut digest = [0u8; 16];

            for (i, word) in self.state.iter().enumerate() {
                digest[i * 4..i * 4 + 4].copy_from_slice(&word.to_le_bytes());
            }

            digest
        }
    }

    pub(super) struct Sha1 {
        state: [u32; 5],
        buffer: Vec<u8>,
        length: u64,
    }

    impl Sha1 {
        pub(super) fn new() -> Self {
            Self {
                state: [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476, 0xc3d2e1f0],
                buffer: Vec::with_capacity(64),
                length: 0,
            }
        }

        pub(super) fn update(&mut self, bytes: &[u8]) {
            self.length = self.length.wrapping_add(bytes.len() as u64);

            for byte in bytes {
                self.buffer.push(*byte);

                if self.buffer.len() == 64 {
                    self.compress();
                }
            }
        }

        fn compress(&mut self) {
            let mut block = [0u8; 64];
            block.copy_from_slice(&self.buffer[..64]);

            let mut words = [0u32; 80];

            for (i, word) in words.iter_mut().take(16).enumerate() {
                *word = u32::from_be_bytes([
                    block[i * 4],
                    block[i * 4 + 1],
                    block[i * 4 + 2],
                    block[i * 4 + 3],
                ]);
            }

            for i in 16..80 {
                words[i] =
                    (words[i - 3] ^ words[i - 8] ^ words[i - 14] ^ words[i - 16]).rotate_left(1);
            }

            let mut h = self.state;

            for (i, word) in words.iter().enumerate() {
                let (f, k) = match i / 20 {
                    0 => ((h[1] & h[2]) | (!h[1] & h[3]), 0x5a827999u32),
                    1 => (h[1] ^ h[2] ^ h[3], 0x6ed9eba1),
                    2 => ((h[1] & h[2]) | (h[1] & h[3]) | (h[2] & h[3]), 0x8f1bbcdc),
                    _ => (h[1] ^ h[2] ^ h[3], 0xca62c1d6),
                };

                let temp = h[0]
                    .rotate_left(5)
                    .wrapping_add(f)
                    .wrapping_add(h[4])
                    .wrapping_add(k)
                    .wrapping_add(*word);

                h[4] = h[3];
                h[3] = h[2];
                h[2] = h[1].rotate_left(30);
                h[1] = h[0];
                h[0] = temp;
            }

            for (slot, add) in self.state.iter_mut().zip(h) {
                *slot = slot.wrapping_add(add);
            }

            self.buffer.drain(..64);
        }

        pub(super) fn finish(mut self) -> [u8; 20] {
            let bit_length = self.length.wrapping_mul(8);

            self.buffer.push(0x80);
            while self.buffer.len() % 64 != 56 {
                self.buffer.push(0);
            }
            self.buffer.extend_from_slice(&bit_length.to_be_bytes());

            while !self.buffer.is_empty() {
                self.compress();
            }

            let mut digest = [0u8; 20];

            for (i, word) in self.state.iter().enumerate() {
                digest[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
            }

            digest
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use axum::Router;
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::{HeaderMap, Uri};
    use axum::response::{IntoResponse, Response};
    use axum::routing::any;

    use super::*;
    use crate::channel::Channel;

    /// One request the mock QQ API saw.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Recorded {
        method: String,
        path: String,
        authorization: Option<String>,
        body: Vec<u8>,
    }

    #[derive(Clone)]
    struct MockConfig {
        block_size: usize,
        prepare_status: StatusCode,
        prepare_body: Option<Value>,
        part_status: StatusCode,
        finish_status: StatusCode,
        merge_status: StatusCode,
        merge_body: Value,
        /// When set, every part lies about its size in the prepare reply.
        announced_part_size: Option<usize>,
    }

    impl Default for MockConfig {
        fn default() -> Self {
            Self {
                block_size: 4,
                prepare_status: StatusCode::OK,
                prepare_body: None,
                part_status: StatusCode::OK,
                finish_status: StatusCode::OK,
                merge_status: StatusCode::OK,
                merge_body: json!({"file_uuid": "uuid-1", "file_info": "info-1", "ttl": 0}),
                announced_part_size: None,
            }
        }
    }

    struct MockState {
        config: MockConfig,
        base: String,
        requests: Mutex<Vec<Recorded>>,
    }

    /// A local stand-in for the QQ OpenAPI host.
    struct MockQq {
        base: String,
        state: Arc<MockState>,
    }

    impl MockQq {
        async fn start() -> Self {
            Self::with(MockConfig::default()).await
        }

        async fn with(config: MockConfig) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("binding the mock qq api");
            let base = format!(
                "http://{}",
                listener.local_addr().expect("the mock qq api address")
            );
            let state = Arc::new(MockState {
                config,
                base: base.clone(),
                requests: Mutex::new(Vec::new()),
            });
            let app = Router::new()
                .fallback(any(handle))
                .with_state(state.clone());

            tokio::spawn(async move {
                axum::serve(listener, app)
                    .await
                    .expect("serving the mock qq api");
            });

            Self { base, state }
        }

        fn api(&self) -> Arc<ApiClient> {
            ApiClient::for_test(self.base.clone(), "test-token")
        }

        fn target(&self) -> DeliveryTarget {
            DeliveryTarget::group(Channel::QQ, "default", "G1")
        }

        fn requests(&self) -> Vec<Recorded> {
            self.state.requests.lock().unwrap().clone()
        }

        fn paths(&self) -> Vec<String> {
            self.requests()
                .into_iter()
                .map(|request| request.path)
                .collect()
        }

        /// The part PUT bodies, ordered by part index.
        fn part_bodies(&self) -> Vec<Vec<u8>> {
            let mut parts: Vec<(u32, Vec<u8>)> = self
                .requests()
                .into_iter()
                .filter(|request| request.method == "PUT")
                .map(|request| {
                    let index = request
                        .path
                        .rsplit('/')
                        .next()
                        .expect("a part path")
                        .parse()
                        .expect("a part index");

                    (index, request.body)
                })
                .collect();

            parts.sort_by_key(|(index, _)| *index);

            parts.into_iter().map(|(_, body)| body).collect()
        }

        fn bodies_to(&self, suffix: &str) -> Vec<Value> {
            self.requests()
                .into_iter()
                .filter(|request| request.path.ends_with(suffix))
                .map(|request| serde_json::from_slice(&request.body).expect("a json body"))
                .collect()
        }

        fn last_body_to(&self, suffix: &str) -> Value {
            self.bodies_to(suffix)
                .pop()
                .unwrap_or_else(|| panic!("no request ending in {suffix}"))
        }
    }

    async fn handle(
        State(state): State<Arc<MockState>>,
        method: Method,
        uri: Uri,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        let path = uri.path().to_string();

        state.requests.lock().unwrap().push(Recorded {
            method: method.as_str().to_string(),
            path: path.clone(),
            authorization: headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string),
            body: body.to_vec(),
        });

        if method == Method::PUT {
            return if state.config.part_status.is_success() {
                StatusCode::OK.into_response()
            } else {
                (
                    state.config.part_status,
                    axum::Json(json!({"error": "denied"})),
                )
                    .into_response()
            };
        }

        if path.ends_with("/upload_prepare") {
            if !state.config.prepare_status.is_success() {
                return (
                    state.config.prepare_status,
                    axum::Json(json!({"code": 40093001})),
                )
                    .into_response();
            }

            if let Some(reply) = &state.config.prepare_body {
                return axum::Json(reply.clone()).into_response();
            }

            return axum::Json(prepare_reply(&state, &body)).into_response();
        }

        if path.ends_with("/upload_part_finish") {
            return if state.config.finish_status.is_success() {
                StatusCode::OK.into_response()
            } else {
                (
                    state.config.finish_status,
                    axum::Json(json!({"code": 40093001})),
                )
                    .into_response()
            };
        }

        if path.ends_with("/files") {
            return (
                state.config.merge_status,
                axum::Json(state.config.merge_body.clone()),
            )
                .into_response();
        }

        (StatusCode::NOT_FOUND, "unexpected mock qq path").into_response()
    }

    /// A realistic upload_prepare reply: one part per block_size, each with a
    /// presigned URL that points back at the mock.
    fn prepare_reply(state: &MockState, body: &[u8]) -> Value {
        let request: Value = serde_json::from_slice(body).expect("a json upload_prepare body");
        let file_size: usize = request
            .get("file_size")
            .and_then(Value::as_str)
            .expect("a string file_size")
            .parse()
            .expect("a numeric file_size");
        let block_size = state.config.block_size;
        let parts: Vec<Value> = (0..file_size.div_ceil(block_size))
            .map(|index| {
                let start = index * block_size;
                let size = (file_size - start).min(block_size);

                json!({
                    "index": index,
                    "presigned_url": format!("{}/part/{index}?sign=secret", state.base),
                    "block_size": state
                        .config
                        .announced_part_size
                        .unwrap_or(size)
                        .to_string(),
                })
            })
            .collect();

        json!({
            "upload_id": "upload-1",
            "block_size": block_size.to_string(),
            "parts": parts,
            "upload_config": {"concurrency": 1, "retry_timeout": 300, "retry_delay": 1},
        })
    }

    async fn chunked_error(api: &ApiClient, target: &DeliveryTarget, bytes: &[u8]) -> ApiError {
        api.upload_media_chunked(target, MediaFileType::File, "a.bin", bytes)
            .await
            .expect_err("a failed chunked upload")
    }

    #[test]
    fn a_plain_message_carries_no_passive_fields() {
        assert_eq!(
            message_body("hi", None, MessageFormat::Text, None),
            json!({"content": "hi", "msg_type": 0})
        );
    }

    #[test]
    fn a_markdown_message_carries_markdown_instead_of_content() {
        assert_eq!(
            message_body("**hi**", None, MessageFormat::Markdown, None),
            json!({"markdown": {"content": "**hi**"}, "msg_type": 2})
        );
    }

    #[test]
    fn a_passive_message_names_its_inbound_message() {
        let passive = PassiveReply {
            msg_id: "msg-1".to_string(),
            msg_seq: 7,
        };

        assert_eq!(
            message_body("hi", Some(&passive), MessageFormat::Text, None),
            json!({"content": "hi", "msg_type": 0, "msg_id": "msg-1", "msg_seq": 7})
        );
    }

    #[test]
    fn the_send_response_handle_is_read_from_ext_info() {
        assert_eq!(
            parse_ref_idx(&json!({"id": "m1", "ext_info": {"ref_idx": "REFIDX_1=="}})),
            Some("REFIDX_1==".to_string())
        );
        assert_eq!(parse_ref_idx(&json!({"id": "m1"})), None);
    }

    #[test]
    fn a_quote_names_the_message_it_references() {
        let anchor = ReplyAnchor::new("REFIDX_abc==").with_quote(Some("ignored".to_string()));

        assert_eq!(
            message_body("hi", None, MessageFormat::Text, Some(&anchor)),
            json!({
                "content": "hi",
                "msg_type": 0,
                "message_reference": {"message_id": "REFIDX_abc=="},
            })
        );
    }

    #[test]
    fn server_errors_are_retryable() {
        let error = ApiError::status(
            StatusCode::SERVICE_UNAVAILABLE,
            "/gateway",
            &json!({"message": "busy"}),
        );

        assert!(error.retryable);
        assert_eq!(
            error.to_string(),
            "qq api `/gateway` returned 503 Service Unavailable: {\"message\":\"busy\"}"
        );
    }

    #[test]
    fn rate_limits_are_retryable() {
        let error = ApiError::status(StatusCode::TOO_MANY_REQUESTS, "/gateway", &Value::Null);

        assert!(error.retryable);
    }

    #[test]
    fn client_errors_are_not_retryable() {
        let error = ApiError::status(StatusCode::BAD_REQUEST, "/gateway", &Value::Null);

        assert!(!error.retryable);
    }

    #[test]
    fn an_image_upload_carries_no_file_name() {
        assert_eq!(
            upload_body(MediaFileType::Image, "aGk=", "x.png"),
            json!({"file_type": 1, "file_data": "aGk=", "srv_send_msg": false})
        );
    }

    #[test]
    fn a_plain_file_upload_names_the_file() {
        assert_eq!(
            upload_body(MediaFileType::File, "aGk=", "a.pdf")["file_name"],
            json!("a.pdf")
        );
    }

    #[test]
    fn a_media_message_carries_the_caption_and_the_reply_window() {
        let passive = PassiveReply {
            msg_id: "msg-1".to_string(),
            msg_seq: 7,
        };

        assert_eq!(
            media_message_body("info-1", Some("look"), Some(&passive)),
            json!({
                "msg_type": 7,
                "media": {"file_info": "info-1"},
                "content": "look",
                "msg_id": "msg-1",
                "msg_seq": 7,
            })
        );
    }

    #[test]
    fn a_captionless_media_message_has_no_content() {
        assert_eq!(
            media_message_body("info-1", None, None),
            json!({"msg_type": 7, "media": {"file_info": "info-1"}})
        );
    }

    #[test]
    fn blocks_split_on_the_announced_size() {
        let chunks = split_blocks(b"0123456789", 4);

        assert_eq!(chunks, vec![&b"0123"[..], &b"4567"[..], &b"89"[..]]);
    }

    #[test]
    fn a_single_block_holds_the_whole_file() {
        assert_eq!(split_blocks(b"0123456789", 16), vec![&b"0123456789"[..]]);
    }

    #[test]
    fn a_one_byte_file_is_one_block() {
        assert_eq!(split_blocks(b"x", 4), vec![&b"x"[..]]);
    }

    #[test]
    fn an_empty_file_has_no_blocks() {
        assert_eq!(split_blocks(b"", 4), Vec::<&[u8]>::new());
    }

    #[test]
    fn md5_matches_the_rfc_1321_vectors() {
        assert_eq!(checksum::md5_hex(b""), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(
            checksum::md5_hex(b"abc"),
            "900150983cd24fb0d6963f7d28e17f72"
        );
        assert_eq!(
            checksum::md5_hex(b"message digest"),
            "f96b697d7cb7938d525a2f31aaf161d0"
        );
        assert_eq!(
            checksum::md5_hex(b"abcdefghijklmnopqrstuvwxyz"),
            "c3fcd3d76192e4007dfb496cca67e13b"
        );
        assert_eq!(
            checksum::md5_hex(
                b"12345678901234567890123456789012345678901234567890123456789012345678901234567890"
            ),
            "57edf4a22be3c955ac49da2e2107b67a"
        );
    }

    #[test]
    fn md5_survives_the_block_boundary_padding() {
        // 56 bytes is where the length no longer fits the first block, 64 bytes
        // is a full block, and 65 bytes forces the second one.
        assert_eq!(
            checksum::md5_hex(&[b'a'; 56]),
            "3b0c8ac703f828b04c6c197006d17218"
        );
        assert_eq!(
            checksum::md5_hex(&[b'a'; 64]),
            "014842d480b571495a4a0363793f7367"
        );
        assert_eq!(
            checksum::md5_hex(&[b'a'; 65]),
            "c743a45e0d2e6a95cb859adae0248435"
        );
    }

    #[test]
    fn sha1_matches_the_fips_vectors() {
        assert_eq!(
            checksum::sha1_hex(b""),
            "da39a3ee5e6b4b0d3255bfef95601890afd80709"
        );
        assert_eq!(
            checksum::sha1_hex(b"abc"),
            "a9993e364706816aba3e25717850c26c9cd0d89d"
        );
        assert_eq!(
            checksum::sha1_hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            "84983e441c3bd26ebaae4aa1f95129e5e54670f1"
        );
    }

    #[test]
    fn the_prepare_body_carries_the_documented_checksums() {
        assert_eq!(
            upload_prepare_body(MediaFileType::File, "a.bin", b"abc"),
            json!({
                "file_type": 4,
                "file_size": "3",
                "file_name": "a.bin",
                "md5": "900150983cd24fb0d6963f7d28e17f72",
                "sha1": "a9993e364706816aba3e25717850c26c9cd0d89d",
                "md5_10m": "900150983cd24fb0d6963f7d28e17f72",
            })
        );
    }

    #[test]
    fn only_the_first_ten_mebibytes_feed_the_prefix_checksum() {
        let mut bytes = vec![b'a'; PREPARE_MD5_PREFIX_BYTES];
        bytes.push(b'z');

        let body = upload_prepare_body(MediaFileType::File, "big.bin", &bytes);

        assert_eq!(
            body["md5_10m"],
            json!(checksum::md5_hex(&bytes[..PREPARE_MD5_PREFIX_BYTES]))
        );
        assert_ne!(body["md5"], body["md5_10m"]);
        assert_eq!(body["sha1"], json!(checksum::sha1_hex(&bytes)));
        assert_eq!(body["file_size"], json!(bytes.len().to_string()));
    }

    #[test]
    fn the_part_finish_body_names_the_task_the_part_and_its_size() {
        assert_eq!(
            upload_part_finish_body("upload-1", 2, 2, b"ij"),
            json!({
                "upload_id": "upload-1",
                "part_index": 2,
                "block_size": "2",
                "md5": checksum::md5_hex(b"ij"),
            })
        );
    }

    #[test]
    fn the_merge_body_replaces_file_data_with_the_upload_id() {
        assert_eq!(
            upload_merge_body(MediaFileType::File, "a.bin", "upload-1"),
            json!({
                "file_type": 4,
                "srv_send_msg": false,
                "file_name": "a.bin",
                "upload_id": "upload-1",
            })
        );
    }

    #[test]
    fn a_presigned_url_loses_its_signature_before_it_reaches_a_message() {
        assert_eq!(
            redacted_url("https://cdn.example/part/0?sign=secret"),
            "https://cdn.example/part/0"
        );
        assert_eq!(
            redacted_url("https://cdn.example/part/0"),
            "https://cdn.example/part/0"
        );
    }

    #[tokio::test]
    async fn a_chunked_upload_puts_each_block_and_finishes_it() {
        let mock = MockQq::start().await;
        let api = mock.api();

        let file_info = api
            .upload_media_chunked(&mock.target(), MediaFileType::File, "a.bin", b"0123456789")
            .await
            .expect("a chunked upload");

        assert_eq!(file_info, "info-1");
        assert_eq!(
            mock.paths(),
            vec![
                "/v2/groups/G1/upload_prepare",
                "/part/0",
                "/v2/groups/G1/upload_part_finish",
                "/part/1",
                "/v2/groups/G1/upload_part_finish",
                "/part/2",
                "/v2/groups/G1/upload_part_finish",
                "/v2/groups/G1/files",
            ]
        );
        assert_eq!(
            mock.part_bodies(),
            vec![b"0123".to_vec(), b"4567".to_vec(), b"89".to_vec()]
        );
        assert_eq!(
            mock.bodies_to("/upload_part_finish"),
            vec![
                json!({"upload_id": "upload-1", "part_index": 0, "block_size": "4", "md5": checksum::md5_hex(b"0123")}),
                json!({"upload_id": "upload-1", "part_index": 1, "block_size": "4", "md5": checksum::md5_hex(b"4567")}),
                json!({"upload_id": "upload-1", "part_index": 2, "block_size": "2", "md5": checksum::md5_hex(b"89")}),
            ]
        );
        assert_eq!(
            mock.last_body_to("/files"),
            json!({
                "file_type": 4,
                "srv_send_msg": false,
                "file_name": "a.bin",
                "upload_id": "upload-1",
            })
        );
        assert_eq!(
            mock.last_body_to("/upload_prepare")["file_size"],
            json!("10")
        );
    }

    #[tokio::test]
    async fn a_path_upload_streams_the_same_blocks_from_disk() {
        let mock = MockQq::start().await;
        let api = mock.api();
        let dir = crate::workspace::temp_base("qq-path-upload");
        let path = dir.join("a.bin");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(&path, b"0123456789").unwrap();

        let file_info = api
            .upload_media_chunked_path(&mock.target(), MediaFileType::File, "a.bin", 10, &path)
            .await
            .expect("a chunked upload from a path");

        assert_eq!(file_info, "info-1");
        assert_eq!(
            mock.part_bodies(),
            vec![b"0123".to_vec(), b"4567".to_vec(), b"89".to_vec()]
        );
        assert_eq!(
            mock.last_body_to("/upload_prepare"),
            json!({
                "file_type": 4,
                "file_size": "10",
                "file_name": "a.bin",
                "md5": checksum::md5_hex(b"0123456789"),
                "sha1": checksum::sha1_hex(b"0123456789"),
                "md5_10m": checksum::md5_hex(b"0123456789"),
            })
        );
    }

    #[test]
    fn file_hashes_match_the_in_memory_ones_and_reject_a_short_file() {
        let dir = crate::workspace::temp_base("qq-hashes");
        let path = dir.join("a.bin");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(&path, b"abcdef").unwrap();

        let hashes = file_hashes(&path, 6).unwrap();

        assert_eq!(hashes.md5, checksum::md5_hex(b"abcdef"));
        assert_eq!(hashes.sha1, checksum::sha1_hex(b"abcdef"));
        assert_eq!(hashes.md5_10m, checksum::md5_hex(b"abcdef"));

        let error = file_hashes(&path, 7).unwrap_err();

        assert_eq!(error.to_string(), "file is 6 bytes, 7 were announced");
    }

    #[test]
    fn block_sizes_match_the_split_blocks() {
        assert_eq!(block_sizes(10, 4), vec![4, 4, 2]);
        assert_eq!(block_sizes(8, 4), vec![4, 4]);
        assert_eq!(block_sizes(1, 4), vec![1]);
        assert_eq!(block_sizes(0, 4), Vec::<usize>::new());
    }

    #[tokio::test]
    async fn only_the_qq_calls_carry_the_bearer_token() {
        let mock = MockQq::start().await;
        let api = mock.api();

        api.upload_media_chunked(&mock.target(), MediaFileType::File, "a.bin", b"abcd")
            .await
            .expect("a chunked upload");

        let requests = mock.requests();

        assert_eq!(
            requests[0].authorization.as_deref(),
            Some("QQBot test-token")
        );
        assert_eq!(requests[1].method, "PUT");
        assert_eq!(requests[1].authorization, None);
    }

    #[tokio::test]
    async fn a_direct_chat_uploads_through_the_user_endpoints() {
        let mock = MockQq::start().await;
        let api = mock.api();
        let target = DeliveryTarget::direct(Channel::QQ, "default", "U1");

        api.upload_media_chunked(&target, MediaFileType::File, "a.bin", b"abcd")
            .await
            .expect("a chunked upload");

        assert_eq!(
            mock.paths(),
            vec![
                "/v2/users/U1/upload_prepare",
                "/part/0",
                "/v2/users/U1/upload_part_finish",
                "/v2/users/U1/files",
            ]
        );
    }

    #[tokio::test]
    async fn a_small_file_still_uses_the_one_shot_upload() {
        let mock = MockQq::start().await;
        let api = mock.api();

        let file_info = api
            .upload_media(&mock.target(), MediaFileType::File, "a.bin", b"abc")
            .await
            .expect("a one-shot upload");

        assert_eq!(file_info, "info-1");
        assert_eq!(mock.paths(), vec!["/v2/groups/G1/files"]);
        assert_eq!(
            mock.last_body_to("/files"),
            json!({
                "file_type": 4,
                "srv_send_msg": false,
                "file_name": "a.bin",
                "file_data": "YWJj",
            })
        );
    }

    #[tokio::test]
    async fn a_failed_prepare_reports_the_status_and_stays_retryable() {
        let mock = MockQq::with(MockConfig {
            prepare_status: StatusCode::SERVICE_UNAVAILABLE,
            ..MockConfig::default()
        })
        .await;
        let api = mock.api();

        let error = chunked_error(&api, &mock.target(), b"abcd").await;

        assert_eq!(
            error.to_string(),
            format!(
                "qq api `/v2/groups/G1/upload_prepare` returned 503 Service Unavailable: {}",
                json!({"code": 40093001})
            )
        );
        assert!(error.retryable);
        assert_eq!(mock.paths(), vec!["/v2/groups/G1/upload_prepare"]);
    }

    #[tokio::test]
    async fn a_failed_part_put_stops_the_upload_and_redacts_the_signature() {
        let mock = MockQq::with(MockConfig {
            part_status: StatusCode::FORBIDDEN,
            ..MockConfig::default()
        })
        .await;
        let api = mock.api();

        let error = chunked_error(&api, &mock.target(), b"0123456789").await;

        assert_eq!(
            error.to_string(),
            format!(
                "qq api `{}/part/0` returned 403 Forbidden: {}",
                mock.base,
                json!({"error": "denied"})
            )
        );
        assert!(!error.retryable);
        assert_eq!(
            mock.paths(),
            vec!["/v2/groups/G1/upload_prepare", "/part/0"]
        );
    }

    #[tokio::test]
    async fn a_failed_part_finish_aborts_before_the_merge() {
        let mock = MockQq::with(MockConfig {
            finish_status: StatusCode::BAD_REQUEST,
            ..MockConfig::default()
        })
        .await;
        let api = mock.api();

        let error = chunked_error(&api, &mock.target(), b"abcd").await;

        assert_eq!(
            error.to_string(),
            format!(
                "qq api `/v2/groups/G1/upload_part_finish` returned 400 Bad Request: {}",
                json!({"code": 40093001})
            )
        );
        assert!(!error.retryable);
        assert!(!mock.paths().iter().any(|path| path.ends_with("/files")));
    }

    #[tokio::test]
    async fn a_merge_without_file_info_is_rejected() {
        let mock = MockQq::with(MockConfig {
            merge_body: json!({"file_uuid": "uuid-1", "ttl": 0}),
            ..MockConfig::default()
        })
        .await;
        let api = mock.api();

        let error = chunked_error(&api, &mock.target(), b"abcd").await;

        assert_eq!(
            error.to_string(),
            format!(
                "qq `/v2/groups/G1/files` has no `file_info`: {}",
                json!({"file_uuid": "uuid-1", "ttl": 0})
            )
        );
        assert!(!error.retryable);
    }

    #[tokio::test]
    async fn a_prepare_reply_without_upload_id_is_rejected() {
        let reply = json!({"block_size": "4", "parts": []});
        let mock = MockQq::with(MockConfig {
            prepare_body: Some(reply.clone()),
            ..MockConfig::default()
        })
        .await;
        let api = mock.api();

        let error = chunked_error(&api, &mock.target(), b"abcd").await;

        assert_eq!(
            error.to_string(),
            format!("qq `/v2/groups/G1/upload_prepare` has no `upload_id`: {reply}")
        );
    }

    #[tokio::test]
    async fn a_prepare_reply_without_a_usable_block_size_is_rejected() {
        let reply = json!({"upload_id": "upload-1", "block_size": "0", "parts": []});
        let mock = MockQq::with(MockConfig {
            prepare_body: Some(reply.clone()),
            ..MockConfig::default()
        })
        .await;
        let api = mock.api();

        let error = chunked_error(&api, &mock.target(), b"abcd").await;

        assert_eq!(
            error.to_string(),
            format!("qq `/v2/groups/G1/upload_prepare` has no usable `block_size`: {reply}")
        );
    }

    #[tokio::test]
    async fn a_part_plan_that_mismatches_the_blocks_is_rejected() {
        let reply = json!({
            "upload_id": "upload-1",
            "block_size": "4",
            "parts": [{"index": 0, "presigned_url": "http://127.0.0.1:1/part/0"}],
        });
        let mock = MockQq::with(MockConfig {
            prepare_body: Some(reply),
            ..MockConfig::default()
        })
        .await;
        let api = mock.api();

        let error = chunked_error(&api, &mock.target(), b"0123456789").await;

        assert_eq!(
            error.to_string(),
            "qq `/v2/groups/G1/upload_prepare` announced 1 parts for 3 blocks of 4 bytes"
        );
        assert_eq!(mock.paths(), vec!["/v2/groups/G1/upload_prepare"]);
    }

    #[tokio::test]
    async fn a_part_that_announces_the_wrong_size_is_rejected() {
        let mock = MockQq::with(MockConfig {
            announced_part_size: Some(3),
            ..MockConfig::default()
        })
        .await;
        let api = mock.api();

        let error = chunked_error(&api, &mock.target(), b"0123456789").await;

        assert_eq!(
            error.to_string(),
            "qq `/v2/groups/G1/upload_prepare` part 0 announces 3 bytes, the plan needs 4"
        );
        assert!(!error.retryable);
        assert_eq!(mock.paths(), vec!["/v2/groups/G1/upload_prepare"]);
    }
}
