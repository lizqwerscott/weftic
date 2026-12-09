//! Telegram outbound: rich messages, with a plain-text fallback.

use std::borrow::Cow;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use reqwest::Body;
use reqwest::multipart::{Form, Part};
use serde_json::Value;
use tokio::fs::File;

use crate::channel::draft::DraftRegistry;
use crate::channel::sender::{
    BoxedSendFuture, ChannelSender, FileSource, OutboundFile, ReplyAnchor, SendIntent, SentMessage,
};
use crate::channel::telegram::client::{Envelope, TelegramClient};
use crate::channel::text::to_plain_text;

/// Telegram Bot API: an uploaded document may be at most 50 MiB.
const MAX_FILE_BYTES: u64 = 50 * 1024 * 1024;
/// `sendPhoto` is capped lower than documents; larger images go as documents.
const PHOTO_MAX_BYTES: u64 = 10 * 1024 * 1024;
/// `sendSticker` takes a webp, tgs or webm of at most this many bytes.
const STICKER_MAX_BYTES: u64 = 512 * 1024;
/// A video sticker (VP9 webm) is capped at 256 KB and a tgs (gzipped Lottie)
/// at 64 KB; only a still webp/png may use the full 512 KB.
const VIDEO_STICKER_MAX_BYTES: u64 = 256 * 1024;
const ANIMATED_STICKER_MAX_BYTES: u64 = 64 * 1024;
/// The Bot API rejects captions longer than this.
const CAPTION_MAX_CHARS: usize = 1024;

pub struct TelegramSender {
    client: Arc<TelegramClient>,
    chat_id: String,
    max_attempts: u32,
    /// Shared with the poller when the draft shows a stop button: a press
    /// names a draft id, and this is where that id is looked up. `None` means
    /// no button, so previews only need ids that are unique per call.
    drafts: Option<Arc<DraftRegistry>>,
}

impl TelegramSender {
    pub fn new(client: Arc<TelegramClient>, chat_id: impl Into<String>, max_attempts: u32) -> Self {
        Self {
            client,
            chat_id: chat_id.into(),
            max_attempts: max_attempts.max(1),
            drafts: None,
        }
    }

    /// Share the registry the poller fills when a reader presses stop. This is
    /// also what puts the stop button on the draft: a button nobody hears is
    /// worse than none.
    pub fn with_drafts(mut self, drafts: Arc<DraftRegistry>) -> Self {
        self.drafts = Some(drafts);
        self
    }

    async fn send_once(
        &self,
        text: &str,
        reply: Option<&ReplyAnchor>,
    ) -> Result<SentMessage, AttemptError> {
        let rich = rich_body(&self.chat_id, text, reply).map_err(AttemptError::rejected)?;
        match self.client.post("sendRichMessage", &rich).await {
            Ok(response) => match parse_sent(&response) {
                Ok(sent) => {
                    tracing::info!(target: "telegram", "sent rich message {}", sent.id);
                    return Ok(sent);
                }
                Err(error) => {
                    tracing::warn!(target: "telegram", "rich send rejected, falling back: {error:#}");
                }
            },
            Err(error) => {
                tracing::warn!(target: "telegram", "rich send failed, falling back: {error:#}");
            }
        }

        // The plain fallback keeps the quote: `sendMessage` documents
        // `reply_parameters`, so a rich endpoint that rejects it must not cost
        // the quote too.
        let sent = match self.send_plain(text, reply).await {
            Ok(sent) => sent,
            Err(error) if reply.is_some_and(|anchor| anchor.quote.is_some()) => {
                // The quote is the suspect: a fragment that is not an exact
                // substring of the original fails the whole send. Keep the
                // anchor, drop the fragment.
                tracing::warn!(
                    target: "telegram",
                    "plain send with a quote failed, retrying with the anchor only: {:#}",
                    error.source
                );

                let stripped = reply.map(ReplyAnchor::without_quote);
                self.send_plain(text, stripped.as_ref()).await?
            }
            Err(error) => return Err(error),
        };

        tracing::info!(target: "telegram", "sent message {}", sent.id);
        Ok(sent)
    }

    async fn send_plain(
        &self,
        text: &str,
        reply: Option<&ReplyAnchor>,
    ) -> Result<SentMessage, AttemptError> {
        // The fallback exists because the rich send was rejected; posting the
        // raw markdown would show the user every marker as literal text.
        let body = plain_body(&self.chat_id, &to_plain_text(text), reply)
            .map_err(AttemptError::rejected)?;
        let response = self
            .client
            .post("sendMessage", &body)
            .await
            .map_err(AttemptError::transport)?;
        parse_sent(&response).map_err(AttemptError::rejected)
    }

    async fn edit_once(&self, message_id: &str, text: &str) -> Result<(), AttemptError> {
        let rich = rich_edit_body(&self.chat_id, message_id, text);
        match self.client.post("editMessageText", &rich).await {
            Ok(response) => match parse_edited(&response) {
                Ok(()) => {
                    tracing::info!(target: "telegram", "edited rich message {message_id}");
                    return Ok(());
                }
                Err(error) => {
                    tracing::warn!(target: "telegram", "rich edit rejected, falling back: {error:#}");
                }
            },
            Err(error) => {
                tracing::warn!(target: "telegram", "rich edit failed, falling back: {error:#}");
            }
        }

        let plain = plain_edit_body(&self.chat_id, message_id, &to_plain_text(text));
        let response = self
            .client
            .post("editMessageText", &plain)
            .await
            .map_err(AttemptError::transport)?;
        parse_edited(&response).map_err(AttemptError::rejected)?;
        tracing::info!(target: "telegram", "edited message {message_id}");
        Ok(())
    }

    async fn send_file_once(&self, file: &OutboundFile<'_>) -> Result<SentMessage, AttemptError> {
        let (method, field) = upload_method(file);
        let form = self
            .file_form(file, field)
            .await
            .map_err(AttemptError::rejected)?;
        let response = self
            .client
            .post_file(method, form)
            .await
            .map_err(AttemptError::transport)?;
        let sent = parse_sent_with(method, &response).map_err(AttemptError::rejected)?;

        tracing::info!(
            target: "telegram",
            "sent file {} as {method} message {}",
            file.file_name,
            sent.id
        );
        Ok(sent)
    }

    /// The multipart body for one upload: `chat_id`, the optional caption, and
    /// the bytes themselves. A path streams from disk; bytes go in as-is.
    async fn file_form(&self, file: &OutboundFile<'_>, field: &str) -> Result<Form> {
        let part = match &file.source {
            FileSource::Bytes(bytes) => {
                Part::bytes(bytes.to_vec()).file_name(file.file_name.to_owned())
            }
            FileSource::Path(path) => {
                let handle = File::open(path)
                    .await
                    .with_context(|| format!("opening file {} to send", path.display()))?;
                let len = handle
                    .metadata()
                    .await
                    .with_context(|| format!("reading file metadata {}", path.display()))?
                    .len();

                if len != file.len {
                    return Err(anyhow!(
                        "file is {len} bytes, but {} bytes were announced",
                        file.len
                    ));
                }

                Part::stream_with_length(Body::from(handle), len)
                    .file_name(file.file_name.to_owned())
            }
        };

        let mime = file.mime.unwrap_or("application/octet-stream");
        let part = part
            .mime_str(mime)
            .map_err(|error| anyhow!("invalid mime `{mime}` for {}: {error}", file.file_name))?;

        let mut form = Form::new().text("chat_id", self.chat_id.clone());
        // `sendSticker` has no caption: a sticker is a message of its own.
        if let Some(caption) = file
            .caption
            .filter(|_| file.intent != SendIntent::Sticker)
            .map(truncate_caption)
            .filter(|c| !c.is_empty())
        {
            form = form.text("caption", caption);
        }

        Ok(form.part(field.to_owned(), part))
    }
}

impl ChannelSender for TelegramSender {
    fn format(&self) -> crate::channel::capabilities::TextFormat {
        // `send_once` always tries `sendRichMessage` first; the plain fallback
        // is a degradation, not the contract.
        crate::channel::capabilities::TextFormat::Rich
    }

    fn send_message<'a>(
        &'a self,
        text: &'a str,
        reply: Option<&'a ReplyAnchor>,
    ) -> BoxedSendFuture<'a, Result<SentMessage>> {
        Box::pin(async move {
            let mut attempt = 0;

            loop {
                attempt += 1;
                match self.send_once(text, reply).await {
                    Ok(sent) => return Ok(sent),
                    Err(error) => {
                        tracing::warn!(
                            target: "telegram",
                            "send attempt {attempt}/{} failed: {error}",
                            self.max_attempts
                        );
                        if !error.retryable || attempt >= self.max_attempts {
                            return Err(error.source);
                        }
                    }
                }
            }
        })
    }

    fn edit_message<'a>(
        &'a self,
        message_id: &'a str,
        text: &'a str,
    ) -> BoxedSendFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut attempt = 0;

            loop {
                attempt += 1;
                match self.edit_once(message_id, text).await {
                    Ok(()) => return Ok(()),
                    Err(error) => {
                        tracing::warn!(
                            target: "telegram",
                            "edit attempt {attempt}/{} failed: {error}",
                            self.max_attempts
                        );
                        if !error.retryable || attempt >= self.max_attempts {
                            return Err(error.source);
                        }
                    }
                }
            }
        })
    }

    fn supports_files(&self) -> bool {
        true
    }

    fn max_file_bytes(&self) -> usize {
        MAX_FILE_BYTES as usize
    }

    fn supports_stickers(&self) -> bool {
        true
    }

    fn max_sticker_bytes(&self) -> usize {
        STICKER_MAX_BYTES as usize
    }

    fn supports_reactions(&self) -> bool {
        true
    }

    /// `setMessageReaction`, with one emoji. Telegram ignores a reaction the
    /// chat does not allow, and reports a message it cannot see as an error.
    fn react<'a>(&'a self, key: &'a str, emoji: &'a str) -> BoxedSendFuture<'a, Result<()>> {
        let message_id = match key.parse::<i64>() {
            Ok(id) => id,
            Err(_) => {
                return Box::pin(async move {
                    Err(anyhow!(
                        "telegram reacts by numeric message id, but got `{key}`"
                    ))
                });
            }
        };
        let body = serde_json::json!({
            "chat_id": self.chat_id,
            "message_id": message_id,
            "reaction": [{ "type": "emoji", "emoji": emoji }],
        });

        Box::pin(async move {
            let response = self.client.post("setMessageReaction", &body).await?;
            Envelope::<Value>::decode("setMessageReaction", &response)?
                .into_result("setMessageReaction")?;

            Ok(())
        })
    }

    /// `sendMessageDraft` only works in a private chat, and Bot API ids make
    /// that visible: users have positive ids, groups and channels negative.
    fn supports_drafts(&self) -> bool {
        self.chat_id.parse::<i64>().is_ok_and(|id| id > 0)
    }

    fn draft_registry(&self) -> Option<&Arc<DraftRegistry>> {
        self.drafts.as_ref()
    }

    /// `can_stop` puts a stop button on the draft; pressing it makes Telegram
    /// send `stopped_message_generation`, which the poller turns into a stop.
    fn send_draft<'a>(&'a self, draft_id: u32, text: &'a str) -> BoxedSendFuture<'a, Result<()>> {
        let mut body = serde_json::json!({
            "chat_id": self.chat_id,
            "draft_id": draft_id,
            "text": text,
        });
        if self.drafts.is_some() {
            body["can_stop"] = serde_json::json!(true);
        }

        Box::pin(async move {
            let response = self.client.post("sendMessageDraft", &body).await?;
            Envelope::<Value>::decode("sendMessageDraft", &response)?
                .into_result("sendMessageDraft")?;

            Ok(())
        })
    }
    fn send_file<'a>(&'a self, file: OutboundFile<'a>) -> BoxedSendFuture<'a, Result<SentMessage>> {
        Box::pin(async move {
            match file.intent {
                SendIntent::Sticker => check_sticker_size(file.len, file.mime, file.file_name)?,
                _ => check_file_size(file.len)?,
            }
            let mut attempt = 0;

            loop {
                attempt += 1;
                match self.send_file_once(&file).await {
                    Ok(sent) => return Ok(sent),
                    Err(error) => {
                        tracing::warn!(
                            target: "telegram",
                            "file send attempt {attempt}/{} failed: {error}",
                            self.max_attempts
                        );
                        if !error.retryable || attempt >= self.max_attempts {
                            return Err(error.source);
                        }
                    }
                }
            }
        })
    }
}

/// A failed delivery attempt: `retryable` marks transport-level failures (the
/// request never got an answer), which are worth retrying.
struct AttemptError {
    retryable: bool,
    source: anyhow::Error,
}

impl AttemptError {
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
}

impl std::fmt::Display for AttemptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#}", self.source)
    }
}

/// Telegram parses `rich_message.markdown` as CommonMark: a lone newline is a
/// soft break, so QQ-style line-per-sentence text collapses into one paragraph.
/// Give every single newline two trailing spaces (a CommonMark hard break) so
/// both channels show the same lines. Paragraph breaks and fenced code blocks
/// keep their source exactly.
fn hard_breaks(text: &str) -> Cow<'_, str> {
    if !text.contains('\n') {
        return Cow::Borrowed(text);
    }

    let normalized = text.replace("\r\n", "\n");
    let lines: Vec<&str> = normalized.split('\n').collect();
    let mut out = String::with_capacity(normalized.len() + 16);
    let mut in_fence = false;

    for (index, line) in lines.iter().enumerate() {
        out.push_str(line);
        let Some(next) = lines.get(index + 1) else {
            break;
        };
        let fence_line = is_fence_line(line);
        let next_to_fence = fence_line || is_fence_line(next);
        let inside = in_fence;
        if fence_line {
            in_fence = !in_fence;
        }
        let single =
            !inside && !next_to_fence && !line.trim().is_empty() && !next.trim().is_empty();
        if single {
            out.push_str("  ");
        }
        out.push('\n');
    }

    Cow::Owned(out)
}

fn is_fence_line(line: &str) -> bool {
    let trimmed = line.trim_start();
    trimmed.starts_with("```") || trimmed.starts_with("~~~")
}

fn rich_body(chat_id: &str, text: &str, reply: Option<&ReplyAnchor>) -> Result<serde_json::Value> {
    let markdown = hard_breaks(text);
    let mut body =
        serde_json::json!({ "chat_id": chat_id, "rich_message": { "markdown": markdown } });
    attach_reply(&mut body, reply)?;

    Ok(body)
}

fn plain_body(chat_id: &str, text: &str, reply: Option<&ReplyAnchor>) -> Result<serde_json::Value> {
    let mut body = serde_json::json!({ "chat_id": chat_id, "text": text });
    attach_reply(&mut body, reply)?;

    Ok(body)
}

/// Both send shapes carry `reply_parameters`; a rich body that dropped it
/// would lose the reply the plain fallback keeps.
fn attach_reply(body: &mut serde_json::Value, reply: Option<&ReplyAnchor>) -> Result<()> {
    let Some(reply) = reply else {
        return Ok(());
    };

    let message_id: i64 = reply
        .key
        .parse()
        .map_err(|_| anyhow!("telegram reply key `{}` is not a message id", reply.key))?;

    let mut parameters = serde_json::json!({
        "message_id": message_id,
        "allow_sending_without_reply": true,
    });

    if let Some(quote) = &reply.quote {
        parameters["quote"] = serde_json::Value::String(quote.clone());
    }

    body["reply_parameters"] = parameters;

    Ok(())
}

fn rich_edit_body(chat_id: &str, message_id: &str, text: &str) -> serde_json::Value {
    let markdown = hard_breaks(text);
    serde_json::json!({
        "chat_id": chat_id,
        "message_id": message_id,
        "rich_message": { "markdown": markdown },
    })
}

fn plain_edit_body(chat_id: &str, message_id: &str, text: &str) -> serde_json::Value {
    serde_json::json!({ "chat_id": chat_id, "message_id": message_id, "text": text })
}

fn parse_sent(body: &str) -> Result<SentMessage> {
    parse_sent_with("sendMessage", body)
}

fn parse_sent_with(method: &str, body: &str) -> Result<SentMessage> {
    let result = Envelope::<Value>::decode(method, body)?
        .into_result(method)?
        .ok_or_else(|| anyhow!("telegram {method} returned no result"))?;

    let message_id = result
        .get("message_id")
        .and_then(Value::as_i64)
        .ok_or_else(|| anyhow!("telegram {method} response has no message_id"))?;

    Ok(SentMessage::new(message_id.to_string()))
}

/// The Bot API method and the multipart field that carries the bytes. The mime
/// decides; the extension is only a fallback for callers that did not set one.
fn upload_method(file: &OutboundFile<'_>) -> (&'static str, &'static str) {
    // An explicit intent wins over the mime: the caller knows what it wants
    // the file to arrive as, and a sticker is not a document however it is
    // labelled.
    match file.intent {
        SendIntent::Auto => {}
        SendIntent::Document => return ("sendDocument", "document"),
        SendIntent::Animation => return ("sendAnimation", "animation"),
        SendIntent::Sticker => return ("sendSticker", "sticker"),
        SendIntent::Photo => return ("sendPhoto", "photo"),
    }

    let mime = file.mime.unwrap_or_default();
    let extension = file
        .file_name
        .rsplit_once('.')
        .map(|(_, extension)| extension.to_ascii_lowercase())
        .unwrap_or_default();

    let is = |prefix: &str| mime.starts_with(prefix);
    let extension_is = |set: &[&str]| set.contains(&extension.as_str());

    if is("image/gif") || extension == "gif" {
        ("sendAnimation", "animation")
    } else if is("video/") || extension_is(&["mp4", "mov"]) {
        ("sendVideo", "video")
    } else if is("audio/ogg") || is("audio/opus") || extension_is(&["ogg", "opus"]) {
        ("sendVoice", "voice")
    } else if is("audio/") || extension_is(&["mp3", "wav", "m4a", "silk", "flac"]) {
        ("sendAudio", "audio")
    } else if (is("image/") || extension_is(&["png", "jpg", "jpeg", "webp", "bmp"]))
        && file.len <= PHOTO_MAX_BYTES
    {
        ("sendPhoto", "photo")
    } else {
        ("sendDocument", "document")
    }
}

/// The Bot API rejects captions over 1024 characters; cut on a char boundary
/// rather than split a multi-byte character.
fn truncate_caption(caption: &str) -> String {
    caption.chars().take(CAPTION_MAX_CHARS).collect()
}

fn check_file_size(len: u64) -> Result<()> {
    if len > MAX_FILE_BYTES {
        return Err(anyhow!(
            "file is {len} bytes, telegram accepts at most {MAX_FILE_BYTES} bytes"
        ));
    }

    Ok(())
}

/// The sticker path has its own, much smaller cap.
fn check_sticker_size(len: u64, mime: Option<&str>, name: &str) -> Result<()> {
    let (cap, format) = match sticker_format(mime, name) {
        Format::Still => (STICKER_MAX_BYTES, "webp"),
        Format::Video => (VIDEO_STICKER_MAX_BYTES, "webm"),
        Format::Animated => (ANIMATED_STICKER_MAX_BYTES, "tgs"),
    };
    if len > cap {
        return Err(anyhow!(
            "sticker is {len} bytes, telegram accepts at most {cap} bytes for a {format} sticker"
        ));
    }

    Ok(())
}

enum Format {
    Still,
    Video,
    Animated,
}

// The mime is authoritative, but a sticker picked from the library may carry
// only a name; the extension is the same fact in that case.
fn sticker_format(mime: Option<&str>, name: &str) -> Format {
    match mime {
        Some("video/webm") => Format::Video,
        Some("application/x-tgsticker") => Format::Animated,
        Some(_) => Format::Still,
        None if name.ends_with(".webm") => Format::Video,
        None if name.ends_with(".tgs") => Format::Animated,
        None => Format::Still,
    }
}

fn parse_edited(body: &str) -> Result<()> {
    Envelope::<Value>::decode("editMessageText", body)?.into_result("editMessageText")?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_explicit_intent_wins_over_the_mime() {
        let sticker = OutboundFile::from_bytes(b"x", "a.webp")
            .with_mime(Some("image/webp"))
            .with_intent(SendIntent::Sticker);
        assert_eq!(upload_method(&sticker), ("sendSticker", "sticker"));

        let animation = OutboundFile::from_bytes(b"x", "a.gif")
            .with_mime(Some("image/gif"))
            .with_intent(SendIntent::Animation);
        assert_eq!(upload_method(&animation), ("sendAnimation", "animation"));

        let document = OutboundFile::from_bytes(b"x", "a.png")
            .with_mime(Some("image/png"))
            .with_intent(SendIntent::Document);
        assert_eq!(upload_method(&document), ("sendDocument", "document"));

        let photo = OutboundFile::from_bytes(b"x", "a.mp4")
            .with_mime(Some("video/mp4"))
            .with_intent(SendIntent::Photo);
        assert_eq!(upload_method(&photo), ("sendPhoto", "photo"));
    }

    #[test]
    fn an_auto_intent_keeps_the_mime_decision() {
        let gif = OutboundFile::from_bytes(b"x", "a.gif").with_mime(Some("image/gif"));
        assert_eq!(upload_method(&gif), ("sendAnimation", "animation"));

        let png = OutboundFile::from_bytes(b"x", "a.png").with_mime(Some("image/png"));
        assert_eq!(upload_method(&png), ("sendPhoto", "photo"));
    }

    #[test]
    fn a_sticker_is_capped_by_the_sticker_limit_not_the_file_limit() {
        check_sticker_size(STICKER_MAX_BYTES, Some("image/webp"), "a.webp").unwrap();
        check_sticker_size(VIDEO_STICKER_MAX_BYTES, Some("video/webm"), "a.webm").unwrap();
        check_sticker_size(ANIMATED_STICKER_MAX_BYTES, None, "a.tgs").unwrap();

        assert_eq!(
            check_sticker_size(STICKER_MAX_BYTES + 1, Some("image/webp"), "a.webp")
                .unwrap_err()
                .to_string(),
            format!(
                "sticker is {} bytes, telegram accepts at most {STICKER_MAX_BYTES} bytes for a webp sticker",
                STICKER_MAX_BYTES + 1
            )
        );
        assert_eq!(
            check_sticker_size(VIDEO_STICKER_MAX_BYTES + 1, Some("video/webm"), "b.webm")
                .unwrap_err()
                .to_string(),
            format!(
                "sticker is {} bytes, telegram accepts at most {VIDEO_STICKER_MAX_BYTES} bytes for a webm sticker",
                VIDEO_STICKER_MAX_BYTES + 1
            )
        );
        assert_eq!(
            check_sticker_size(ANIMATED_STICKER_MAX_BYTES + 1, None, "c.tgs")
                .unwrap_err()
                .to_string(),
            format!(
                "sticker is {} bytes, telegram accepts at most {ANIMATED_STICKER_MAX_BYTES} bytes for a tgs sticker",
                ANIMATED_STICKER_MAX_BYTES + 1
            )
        );
    }

    #[test]
    fn parse_sent_reads_the_message_id() {
        let sent = parse_sent(r#"{"ok":true,"result":{"message_id":42}}"#).unwrap();

        assert_eq!(sent, SentMessage::new("42"));
    }

    #[test]
    fn parse_sent_rejects_an_error_response() {
        let error =
            parse_sent(r#"{"ok":false,"description":"Bad Request: chat not found"}"#).unwrap_err();

        assert_eq!(
            error.to_string(),
            "telegram sendMessage failed: Bad Request: chat not found"
        );
    }

    #[test]
    fn parse_sent_rejects_a_response_without_a_result() {
        let error = parse_sent(r#"{"ok":true}"#).unwrap_err();

        assert_eq!(error.to_string(), "telegram sendMessage returned no result");
    }

    #[test]
    fn parse_sent_reports_a_non_json_body() {
        let error = parse_sent("<html>502</html>").unwrap_err();

        assert_eq!(
            format!("{error:#}"),
            "decoding telegram sendMessage response: expected value at line 1 column 1"
        );
    }

    #[test]
    fn parse_edited_accepts_an_ok_response() {
        parse_edited(r#"{"ok":true,"result":true}"#).unwrap();
    }

    #[test]
    fn parse_edited_rejects_an_error_response() {
        let error =
            parse_edited(r#"{"ok":false,"description":"message to edit not found"}"#).unwrap_err();

        assert_eq!(
            error.to_string(),
            "telegram editMessageText failed: message to edit not found"
        );
    }

    #[test]
    fn rich_body_wraps_the_text_as_markdown() {
        assert_eq!(
            rich_body("123", "**hi**", None).unwrap(),
            serde_json::json!({"chat_id": "123", "rich_message": {"markdown": "**hi**"}})
        );
    }

    #[test]
    fn rich_body_turns_single_newlines_into_hard_breaks() {
        assert_eq!(
            rich_body("123", "第一句\n第二句", None).unwrap(),
            serde_json::json!({"chat_id": "123", "rich_message": {"markdown": "第一句  \n第二句"}})
        );
    }

    #[test]
    fn rich_body_keeps_paragraph_breaks_and_fences() {
        let text = "开头\n\n```\na\nb\n```\n结尾";

        assert_eq!(
            rich_body("123", text, None).unwrap()["rich_message"]["markdown"],
            serde_json::json!(text)
        );
    }

    #[test]
    fn rich_edit_body_turns_single_newlines_into_hard_breaks() {
        assert_eq!(
            rich_edit_body("123", "42", "a\nb"),
            serde_json::json!({
                "chat_id": "123",
                "message_id": "42",
                "rich_message": {"markdown": "a  \nb"},
            })
        );
    }

    #[test]
    fn plain_body_never_touches_newlines() {
        assert_eq!(
            plain_body("123", "a\nb", None).unwrap()["text"],
            serde_json::json!("a\nb")
        );
    }

    #[test]
    fn hard_breaks_leaves_single_line_text_borrowed() {
        assert!(matches!(
            hard_breaks("一句话"),
            std::borrow::Cow::Borrowed(_)
        ));
    }

    #[test]
    fn hard_breaks_normalizes_crlf() {
        assert_eq!(hard_breaks("a\r\nb").as_ref(), "a  \nb");
    }

    #[test]
    fn hard_breaks_breaks_a_list_but_not_blank_lines() {
        assert_eq!(
            hard_breaks("清单：\n- 一\n- 二\n\n结尾").as_ref(),
            "清单：  \n- 一  \n- 二\n\n结尾"
        );
    }

    #[test]
    fn plain_body_sends_the_text_as_is() {
        assert_eq!(
            plain_body("123", "**hi**", None).unwrap(),
            serde_json::json!({"chat_id": "123", "text": "**hi**"})
        );
    }

    #[test]
    fn both_send_shapes_carry_the_reply_parameters() {
        let anchor = ReplyAnchor::new("42").with_quote(Some("a fragment".to_string()));

        for body in [
            rich_body("123", "hi", Some(&anchor)).unwrap(),
            plain_body("123", "hi", Some(&anchor)).unwrap(),
        ] {
            assert_eq!(
                body["reply_parameters"],
                serde_json::json!({
                    "message_id": 42,
                    "quote": "a fragment",
                    "allow_sending_without_reply": true,
                })
            );
        }
    }

    #[test]
    fn an_anchor_without_a_quote_leaves_the_quote_out() {
        let body = plain_body("123", "hi", Some(&ReplyAnchor::new("42"))).unwrap();

        assert_eq!(
            body["reply_parameters"],
            serde_json::json!({"message_id": 42, "allow_sending_without_reply": true})
        );
    }

    #[test]
    fn a_non_numeric_reply_key_is_rejected_with_its_text() {
        let error = plain_body("123", "hi", Some(&ReplyAnchor::new("REFIDX_1"))).unwrap_err();

        assert_eq!(
            error.to_string(),
            "telegram reply key `REFIDX_1` is not a message id"
        );
    }

    #[test]
    fn rich_edit_body_targets_a_message() {
        assert_eq!(
            rich_edit_body("123", "42", "**hi**"),
            serde_json::json!({
                "chat_id": "123",
                "message_id": "42",
                "rich_message": {"markdown": "**hi**"},
            })
        );
    }

    #[test]
    fn plain_edit_body_targets_a_message() {
        assert_eq!(
            plain_edit_body("123", "42", "**hi**"),
            serde_json::json!({"chat_id": "123", "message_id": "42", "text": "**hi**"})
        );
    }

    #[test]
    fn transport_failures_are_retryable() {
        let error = AttemptError::transport(anyhow::anyhow!("connection reset"));

        assert!(error.retryable);
        assert_eq!(error.to_string(), "connection reset");
    }

    #[test]
    fn api_rejections_are_not_retryable() {
        let error = AttemptError::rejected(anyhow::anyhow!(
            "telegram sendMessage failed: chat not found"
        ));

        assert!(!error.retryable);
        assert_eq!(
            error.to_string(),
            "telegram sendMessage failed: chat not found"
        );
    }

    fn file_with<'a>(name: &'a str, mime: Option<&'a str>) -> OutboundFile<'a> {
        OutboundFile::from_bytes(b"x", name).with_mime(mime)
    }

    #[test]
    fn upload_method_follows_the_file_type() {
        let cases = [
            ("note.md", Some("text/markdown"), "sendDocument", "document"),
            ("photo.png", Some("image/png"), "sendPhoto", "photo"),
            ("anim.gif", Some("image/gif"), "sendAnimation", "animation"),
            ("clip.mp4", Some("video/mp4"), "sendVideo", "video"),
            ("track.mp3", Some("audio/mpeg"), "sendAudio", "audio"),
            ("voice.ogg", Some("audio/ogg"), "sendVoice", "voice"),
            ("raw.bin", None, "sendDocument", "document"),
            ("photo.bmp", None, "sendPhoto", "photo"),
        ];

        for (name, mime, method, field) in cases {
            assert_eq!(
                upload_method(&file_with(name, mime)),
                (method, field),
                "{name}"
            );
        }
    }

    #[test]
    fn a_big_image_goes_as_a_document() {
        let file = OutboundFile {
            len: PHOTO_MAX_BYTES + 1,
            ..file_with("big.png", Some("image/png"))
        };

        assert_eq!(upload_method(&file), ("sendDocument", "document"));
    }

    #[test]
    fn captions_are_cut_at_1024_characters() {
        let caption = "喵".repeat(CAPTION_MAX_CHARS + 5);
        let truncated = truncate_caption(&caption);

        assert_eq!(truncated.chars().count(), CAPTION_MAX_CHARS);
        assert!(truncated.chars().all(|character| character == '喵'));
        assert_eq!(truncate_caption("short"), "short");
    }

    #[test]
    fn oversized_files_are_rejected_before_any_upload() {
        let error = check_file_size(MAX_FILE_BYTES + 1).unwrap_err();

        assert_eq!(
            error.to_string(),
            format!(
                "file is {} bytes, telegram accepts at most {MAX_FILE_BYTES} bytes",
                MAX_FILE_BYTES + 1
            )
        );
        check_file_size(MAX_FILE_BYTES).unwrap();
    }

    #[test]
    fn file_send_errors_name_the_upload_method() {
        let error = parse_sent_with(
            "sendDocument",
            r#"{"ok":false,"description":"Bad Request: file is too big"}"#,
        )
        .unwrap_err();

        assert_eq!(
            error.to_string(),
            "telegram sendDocument failed: Bad Request: file is too big"
        );
    }

    #[tokio::test]
    async fn sending_a_file_uploads_multipart_and_parses_the_message_id() {
        use std::sync::{Arc, Mutex};

        use axum::body::Bytes;
        use axum::http::{HeaderMap, Uri};

        let captured = Arc::new(Mutex::new(None));
        let sink = captured.clone();

        let app = axum::Router::new().fallback(move |headers: HeaderMap, uri: Uri, body: Bytes| {
            let sink = sink.clone();
            async move {
                let content_type = headers
                    .get(axum::http::header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_default()
                    .to_string();
                let content_length = headers
                    .get(axum::http::header::CONTENT_LENGTH)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.parse::<u64>().ok())
                    .unwrap_or(0);

                *sink.lock().unwrap() = Some((
                    uri.path().to_string(),
                    content_type,
                    content_length,
                    body.to_vec(),
                ));

                axum::Json(serde_json::json!({"ok": true, "result": {"message_id": 7}}))
            }
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let client = Arc::new(TelegramClient::with_base(
            "token",
            format!("http://{address}"),
        ));
        let sender = TelegramSender::new(client, "12345", 1);

        let path = std::env::temp_dir().join(format!(
            "weftic-telegram-{}-{}.md",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(&path, b"# hello").unwrap();
        let len = std::fs::metadata(&path).unwrap().len();

        let file = OutboundFile::from_path(&path, len, "note.md")
            .with_mime(Some("text/markdown"))
            .with_caption(Some("summary"));
        let sent = sender.send_file(file).await.unwrap();
        std::fs::remove_file(&path).unwrap();

        assert_eq!(sent, SentMessage::new("7"));

        let (request_path, content_type, content_length, body) = captured
            .lock()
            .unwrap()
            .take()
            .expect("the mock recorded a request");
        assert_eq!(request_path, "/bottoken/sendDocument");
        assert!(
            content_type.starts_with("multipart/form-data; boundary="),
            "{content_type}"
        );
        // Every part has a known size, so the upload carries an exact
        // Content-Length instead of going out chunked.
        assert_eq!(content_length as usize, body.len());

        let body = String::from_utf8_lossy(&body);
        assert!(body.contains("name=\"chat_id\""), "{body}");
        assert!(body.contains("12345"), "{body}");
        assert!(body.contains("name=\"caption\""), "{body}");
        assert!(body.contains("summary"), "{body}");
        assert!(body.contains("name=\"document\""), "{body}");
        assert!(body.contains("filename=\"note.md\""), "{body}");
        assert!(body.contains("Content-Type: text/markdown"), "{body}");
        assert!(body.contains("# hello"), "{body}");
    }

    #[tokio::test]
    async fn a_rejected_rich_send_falls_back_to_plain_text_without_markers() {
        use std::sync::{Arc, Mutex};

        use axum::body::Bytes;
        use axum::http::Uri;

        let plain: Arc<Mutex<Option<(String, String)>>> = Arc::new(Mutex::new(None));
        let sink = plain.clone();

        let app = axum::Router::new().fallback(move |uri: Uri, body: Bytes| {
            let sink = sink.clone();
            async move {
                if uri.path().ends_with("/sendRichMessage") {
                    return axum::Json(serde_json::json!({
                        "ok": false,
                        "description": "Bad Request: can't parse entities",
                    }));
                }

                *sink.lock().unwrap() = Some((
                    uri.path().to_string(),
                    String::from_utf8_lossy(&body).into_owned(),
                ));
                axum::Json(serde_json::json!({"ok": true, "result": {"message_id": 11}}))
            }
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let client = Arc::new(TelegramClient::with_base(
            "token",
            format!("http://{address}"),
        ));
        let sender = TelegramSender::new(client, "12345", 1);

        let sent = sender
            .send_message("# 标题\n\n- **一**\n- 二", None)
            .await
            .unwrap();

        assert_eq!(sent, SentMessage::new("11"));

        let (path, body) = plain
            .lock()
            .unwrap()
            .take()
            .expect("the fallback was posted");
        assert_eq!(path, "/bottoken/sendMessage");
        let body: serde_json::Value = serde_json::from_str(&body).unwrap();
        // The markers are gone, the structure is kept: a reader gets the
        // words the model meant, not `**一**`.
        assert_eq!(body["text"], serde_json::json!("标题\n\n- 一\n- 二"));
    }

    #[test]
    fn drafts_only_exist_in_a_private_chat() {
        let client = Arc::new(TelegramClient::with_base("token", "http://127.0.0.1:1"));

        assert!(TelegramSender::new(client.clone(), "12345", 1).supports_drafts());
        assert!(!TelegramSender::new(client.clone(), "-100123", 1).supports_drafts());
        assert!(!TelegramSender::new(client, "@a_channel", 1).supports_drafts());
    }

    #[tokio::test]
    async fn a_draft_posts_the_text_and_its_id() {
        use std::sync::{Arc, Mutex};

        use axum::body::Bytes;
        use axum::http::Uri;

        let captured: Arc<Mutex<Option<(String, String)>>> = Arc::new(Mutex::new(None));
        let sink = captured.clone();

        let app = axum::Router::new().fallback(move |uri: Uri, body: Bytes| {
            let sink = sink.clone();
            async move {
                *sink.lock().unwrap() = Some((
                    uri.path().to_string(),
                    String::from_utf8_lossy(&body).into_owned(),
                ));
                axum::Json(serde_json::json!({"ok": true, "result": true}))
            }
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let client = Arc::new(TelegramClient::with_base(
            "token",
            format!("http://{address}"),
        ));
        let sender = TelegramSender::new(client, "12345", 1);

        sender.send_draft(7, "正在想").await.unwrap();

        let (path, body) = captured
            .lock()
            .unwrap()
            .take()
            .expect("the draft was posted");
        assert_eq!(path, "/bottoken/sendMessageDraft");
        let body: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(body["chat_id"], serde_json::json!("12345"));
        assert_eq!(body["draft_id"], serde_json::json!(7));
        assert_eq!(body["text"], serde_json::json!("正在想"));
        assert!(
            body.get("can_stop").is_none(),
            "no stop button unless the channel can hear the press"
        );
    }

    #[tokio::test]
    async fn a_draft_offers_a_stop_button_only_when_the_press_can_land() {
        use std::sync::{Arc, Mutex};

        use axum::body::Bytes;

        let captured: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = captured.clone();
        let app = axum::Router::new().fallback(move |body: Bytes| {
            let sink = sink.clone();
            async move {
                sink.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&body).into_owned());
                axum::Json(serde_json::json!({"ok": true, "result": true}))
            }
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let base = format!("http://{address}");

        let client = Arc::new(TelegramClient::with_base("token", base.as_str()));
        TelegramSender::new(client.clone(), "12345", 1)
            .send_draft(7, "先")
            .await
            .unwrap();
        TelegramSender::new(client, "12345", 1)
            .with_drafts(crate::channel::draft::DraftRegistry::new())
            .send_draft(8, "后")
            .await
            .unwrap();

        let bodies = captured.lock().unwrap();
        let plain: serde_json::Value = serde_json::from_str(&bodies[0]).unwrap();
        let shared: serde_json::Value = serde_json::from_str(&bodies[1]).unwrap();
        assert!(
            plain.get("can_stop").is_none(),
            "no button when no press can reach a draft"
        );
        assert_eq!(shared["can_stop"], serde_json::json!(true));
    }

    #[test]
    fn a_sender_shares_the_registry_it_was_given() {
        use crate::channel::draft::DraftRegistry;

        let client = Arc::new(TelegramClient::with_base("token", "http://127.0.0.1:1"));
        let registry = DraftRegistry::new();
        let sender = TelegramSender::new(client, "12345", 1).with_drafts(registry.clone());

        let shared = sender
            .draft_registry()
            .expect("a sender that animates drafts shares their registry");
        shared.start();

        assert_eq!(
            registry.live_count(),
            1,
            "the poller sees the same registry"
        );
    }

    #[tokio::test]
    async fn a_rejected_draft_reports_the_method() {
        use std::sync::Arc;

        use axum::body::Bytes;

        let app = axum::Router::new().fallback(|_body: Bytes| async move {
            axum::Json(serde_json::json!({
                "ok": false,
                "description": "Bad Request: draft_id must be nonzero",
            }))
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let client = Arc::new(TelegramClient::with_base(
            "token",
            format!("http://{address}"),
        ));
        let sender = TelegramSender::new(client, "12345", 1);

        let error = sender.send_draft(0, "x").await.unwrap_err();

        assert_eq!(
            error.to_string(),
            "telegram sendMessageDraft failed: Bad Request: draft_id must be nonzero"
        );
    }
}
