//! The outbound sender: one QQ message at a time, inside the passive window
//! when an inbound message is still answerable.

use std::sync::Arc;

use anyhow::Result;
use tokio::time::sleep;
use tracing::{debug, warn};

use crate::channel::DeliveryTarget;
use crate::channel::qqbot::api::{
    ApiClient, DIRECT_UPLOAD_MAX_BYTES, MediaFileType, MessageFormat, media_message_body,
    message_body,
};
use crate::channel::qqbot::msgid::MsgIdCache;
use crate::channel::sender::{
    BoxedSendFuture, ChannelSender, FileSource, OutboundFile, ReplyAnchor, SendIntent, SentMessage,
};

/// QQ rejects longer content; anything longer is split into several messages.
pub const MAX_MESSAGE_CHARS: usize = 4000;

/// The chunked upload accepts up to 200 MB, and every QQ upload class is
/// capped there, so no larger file can go through this channel.
pub const MAX_FILE_BYTES: usize = 200 * 1024 * 1024;

const RETRY_BACKOFF: std::time::Duration = std::time::Duration::from_secs(1);

/// Refuse a file the platform would refuse anyway, before any bytes hit the
/// wire. The tool layer caps files too, but the sender is the last station
/// before the upload.
fn check_file_size(len: u64) -> Result<()> {
    if len > MAX_FILE_BYTES as u64 {
        anyhow::bail!("file is {len} bytes, QQ accepts at most {MAX_FILE_BYTES} bytes");
    }

    Ok(())
}

pub struct QqbotSender {
    api: Arc<ApiClient>,
    target: DeliveryTarget,
    msgid: Arc<MsgIdCache>,
    max_attempts: u32,
    format: MessageFormat,
}

impl QqbotSender {
    pub fn new(
        api: Arc<ApiClient>,
        target: DeliveryTarget,
        msgid: Arc<MsgIdCache>,
        max_attempts: u32,
        markdown: bool,
    ) -> Self {
        Self {
            api,
            target,
            msgid,
            max_attempts,
            format: if markdown {
                MessageFormat::Markdown
            } else {
                MessageFormat::Text
            },
        }
    }
}

/// Classify a file the way QQ wants. Voice is silk-only on this platform, so
/// ordinary audio (wav, mp3) goes up as a document instead of being rejected.
pub fn file_type_for(mime: Option<&str>, file_name: &str) -> MediaFileType {
    // QQ has no sticker message type, so a sticker travels as the picture it
    // is (and a GIF as an image, which QQ shows animated). An explicit
    // document intent overrides the mime, so a picture can be sent as a file.
    let mime = mime.unwrap_or_default().to_ascii_lowercase();
    let file_name = file_name.to_ascii_lowercase();

    if mime.starts_with("image/") {
        MediaFileType::Image
    } else if mime.starts_with("video/") {
        MediaFileType::Video
    } else if mime.contains("silk") || file_name.ends_with(".silk") {
        MediaFileType::Voice
    } else {
        MediaFileType::File
    }
}

/// The upload class an intent asks for. QQ honours the picture/animation
/// split but has no native sticker, so a sticker is an image.
fn file_type_for_intent(file: &OutboundFile<'_>) -> MediaFileType {
    match file.intent {
        SendIntent::Auto => file_type_for(file.mime, file.file_name),
        SendIntent::Document => MediaFileType::File,
        SendIntent::Photo | SendIntent::Sticker => MediaFileType::Image,
        SendIntent::Animation => {
            if file.mime.is_some_and(|mime| mime.starts_with("image/")) {
                MediaFileType::Image
            } else {
                MediaFileType::Video
            }
        }
    }
}

/// QQ's markdown renderer collapses consecutive newlines, so the `\n\n` a
/// model writes for a paragraph break renders as a single line break. A line
/// holding only U+200B survives the collapse and leaves the visible blank
/// line. Apply this before `split_text`, and only for markdown: plain text
/// keeps its newlines as written.
pub fn markdown_paragraphs(text: &str) -> String {
    const BLANK: &str = "\u{200b}";

    let normalized = text.replace("\r\n", "\n").replace('\r', "\n");
    let mut lines: Vec<&str> = Vec::new();
    let mut in_fence = false;
    let mut blank_run = false;

    for line in normalized.split('\n') {
        if !in_fence && line.trim().is_empty() {
            blank_run = true;
            continue;
        }

        if blank_run {
            if !lines.is_empty() {
                lines.push(BLANK);
            }
            blank_run = false;
        }

        if line.trim_start().starts_with("```") {
            in_fence = !in_fence;
        }

        lines.push(line);
    }

    lines.join("\n")
}

impl ChannelSender for QqbotSender {
    fn format(&self) -> crate::channel::capabilities::TextFormat {
        match self.format {
            MessageFormat::Markdown => crate::channel::capabilities::TextFormat::Markdown,
            MessageFormat::Text => crate::channel::capabilities::TextFormat::Plain,
        }
    }

    fn send_message<'a>(
        &'a self,
        text: &'a str,
        reply: Option<&'a ReplyAnchor>,
    ) -> BoxedSendFuture<'a, Result<SentMessage>> {
        Box::pin(async move {
            let rendered = match self.format {
                MessageFormat::Markdown => markdown_paragraphs(text),
                MessageFormat::Text => text.to_string(),
            };
            let chunks = split_text(&rendered);

            if chunks.is_empty() {
                anyhow::bail!("refusing to send an empty qq message");
            }

            let mut last = None;

            for (index, chunk) in chunks.into_iter().enumerate() {
                // Take one passive slot per message: each chunk is a reply to
                // the same inbound message, and QQ allows a handful of those.
                let passive = self.msgid.take(&self.target).await;
                if passive.is_none() {
                    // No inbound message is still answerable: this goes out as
                    // an active message, which a group must have enabled.
                    debug!(
                        target: "qqbot",
                        "no passive slot for {:?}; sending as an active message",
                        self.target
                    );
                }
                // The quote belongs to the message as a whole, so only the
                // first chunk carries it.
                let anchor = if index == 0 { reply } else { None };
                let body = message_body(&chunk, passive.as_ref(), self.format, anchor);

                last = Some(self.post(body).await?);
            }

            last.ok_or_else(|| anyhow::anyhow!("refusing to send an empty qq message"))
        })
    }

    /// QQ answers by the gateway's REFIDX handle, not by the event id; the
    /// adapter only surfaces that handle on inbound events, so a QQ event
    /// carries no reply key yet.
    fn reply_key(&self, event: &crate::event::PlatformEvent) -> Option<String> {
        // QQ quotes by `REFIDX_*` (the scene's `msg_idx`), not by the event id.
        event.platform_ref.clone()
    }

    fn edit_message<'a>(
        &'a self,
        _message_id: &'a str,
        _text: &'a str,
    ) -> BoxedSendFuture<'a, Result<()>> {
        Box::pin(async move { anyhow::bail!("qq does not support editing messages") })
    }

    fn supports_files(&self) -> bool {
        true
    }

    fn max_file_bytes(&self) -> usize {
        MAX_FILE_BYTES
    }

    fn send_file<'a>(&'a self, file: OutboundFile<'a>) -> BoxedSendFuture<'a, Result<SentMessage>> {
        Box::pin(async move {
            check_file_size(file.len)?;
            let file_type = file_type_for_intent(&file);
            let file_info = self.upload(file_type, &file).await?;

            // A media message is one passive reply like any other text one.
            let passive = self.msgid.take(&self.target).await;
            if passive.is_none() {
                debug!(
                    target: "qqbot",
                    "no passive slot for {:?}; sending the file as an active message",
                    self.target
                );
            }
            let body = media_message_body(&file_info, file.caption, passive.as_ref());

            self.post(body).await
        })
    }
}

impl QqbotSender {
    async fn upload(&self, file_type: MediaFileType, file: &OutboundFile<'_>) -> Result<String> {
        let mut attempt = 0;

        loop {
            // The direct body carries the bytes base64-encoded, so the platform
            // stops it at 5 MiB; anything larger goes up in parts, read from
            // disk one block at a time.
            let uploaded = if file.len <= DIRECT_UPLOAD_MAX_BYTES as u64 {
                let bytes = file.read_all()?;

                self.api
                    .upload_media(&self.target, file_type, file.file_name, &bytes)
                    .await
            } else {
                match file.source {
                    FileSource::Path(path) => {
                        self.api
                            .upload_media_chunked_path(
                                &self.target,
                                file_type,
                                file.file_name,
                                file.len,
                                path,
                            )
                            .await
                    }
                    FileSource::Bytes(bytes) => {
                        self.api
                            .upload_media_chunked(&self.target, file_type, file.file_name, bytes)
                            .await
                    }
                }
            };

            match uploaded {
                Ok(file_info) => return Ok(file_info),
                Err(error) if error.retryable && attempt + 1 < self.max_attempts => {
                    attempt += 1;
                    warn!(
                        target: "qq",
                        "upload failed (attempt {attempt}/{}): {}",
                        self.max_attempts,
                        error
                    );
                    sleep(RETRY_BACKOFF).await;
                }
                Err(error) => return Err(error.source),
            }
        }
    }

    async fn post(&self, body: serde_json::Value) -> Result<SentMessage> {
        let mut attempt = 0;

        loop {
            match self.api.send_message(&self.target, &body).await {
                Ok(sent) => return Ok(sent),
                Err(error) if error.retryable && attempt + 1 < self.max_attempts => {
                    attempt += 1;
                    warn!(
                        target: "qq",
                        "send failed (attempt {attempt}/{}): {}",
                        self.max_attempts,
                        error
                    );
                    sleep(RETRY_BACKOFF).await;
                }
                Err(error) => return Err(error.source),
            }
        }
    }
}

/// Split on character boundaries, never exceeding `MAX_MESSAGE_CHARS`.
pub fn split_text(text: &str) -> Vec<String> {
    let mut chunks = Vec::new();
    let mut current = String::new();

    for character in text.chars() {
        current.push(character);

        if current.chars().count() == MAX_MESSAGE_CHARS {
            chunks.push(std::mem::take(&mut current));
        }
    }

    if !current.is_empty() {
        chunks.push(current);
    }

    chunks
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::Channel;
    use crate::channel::qqbot::token::TokenManager;

    fn outbound<'a>(name: &'a str, mime: &'a str) -> OutboundFile<'a> {
        OutboundFile::from_bytes(b"x", name).with_mime(Some(mime))
    }

    #[test]
    fn an_explicit_intent_picks_the_upload_class() {
        let png = |intent| outbound("a.png", "image/png").with_intent(intent);

        assert_eq!(
            file_type_for_intent(&png(SendIntent::Auto)),
            MediaFileType::Image
        );
        assert_eq!(
            file_type_for_intent(&png(SendIntent::Document)),
            MediaFileType::File
        );
        assert_eq!(
            file_type_for_intent(&png(SendIntent::Photo)),
            MediaFileType::Image
        );
        // QQ has no native sticker: a sticker travels as the picture it is.
        assert_eq!(
            file_type_for_intent(&png(SendIntent::Sticker)),
            MediaFileType::Image
        );
    }

    #[test]
    fn an_animation_stays_an_image_when_the_mime_is_a_picture() {
        let gif = outbound("a.gif", "image/gif").with_intent(SendIntent::Animation);
        assert_eq!(file_type_for_intent(&gif), MediaFileType::Image);

        let mp4 = outbound("a.mp4", "video/mp4").with_intent(SendIntent::Animation);
        assert_eq!(file_type_for_intent(&mp4), MediaFileType::Video);
    }

    #[test]
    fn a_file_upload_advertises_the_platform_hard_limit() {
        let sender = QqbotSender::new(
            ApiClient::new(TokenManager::new("app", "secret")),
            DeliveryTarget::group(Channel::QQ, "default", "G1"),
            MsgIdCache::new(),
            3,
            false,
        );

        assert_eq!(sender.max_file_bytes(), MAX_FILE_BYTES);

        // The platform's 200 MB ceiling, above the 5 MiB direct-upload cap.
        const {
            assert!(MAX_FILE_BYTES == 200 * 1024 * 1024);
            assert!(DIRECT_UPLOAD_MAX_BYTES == 5 * 1024 * 1024);
            assert!(DIRECT_UPLOAD_MAX_BYTES < MAX_FILE_BYTES);
        }
    }

    #[test]
    fn a_file_over_the_platform_ceiling_is_refused_locally() {
        check_file_size(MAX_FILE_BYTES as u64).expect("a file exactly at the ceiling");

        assert_eq!(
            check_file_size(MAX_FILE_BYTES as u64 + 1)
                .expect_err("a file over the ceiling")
                .to_string(),
            format!(
                "file is {} bytes, QQ accepts at most {} bytes",
                MAX_FILE_BYTES + 1,
                MAX_FILE_BYTES
            )
        );
    }

    #[test]
    fn a_short_message_is_a_single_chunk() {
        assert_eq!(split_text("hi"), vec!["hi".to_string()]);
    }

    #[test]
    fn an_empty_message_has_no_chunks() {
        assert!(split_text("").is_empty());
    }

    #[test]
    fn a_long_message_splits_on_character_boundaries() {
        let text = "é".repeat(MAX_MESSAGE_CHARS + 5);
        let chunks = split_text(&text);

        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].chars().count(), MAX_MESSAGE_CHARS);
        assert_eq!(chunks[1].chars().count(), 5);
    }

    #[test]
    fn splitting_preserves_every_character() {
        let text = "a".repeat(MAX_MESSAGE_CHARS * 2 + 1);

        assert_eq!(split_text(&text).concat(), text);
    }

    #[test]
    fn a_paragraph_break_becomes_a_zero_width_line() {
        assert_eq!(markdown_paragraphs("a\n\nb"), "a\n\u{200b}\nb");
    }

    #[test]
    fn a_single_newline_is_left_alone() {
        assert_eq!(markdown_paragraphs("a\nb"), "a\nb");
    }

    #[test]
    fn a_run_of_blank_lines_collapses_to_one() {
        assert_eq!(markdown_paragraphs("a\n\n\n\nb"), "a\n\u{200b}\nb");
    }

    #[test]
    fn carriage_returns_are_normalized_before_the_break_is_rewritten() {
        assert_eq!(markdown_paragraphs("a\r\n\r\nb"), "a\n\u{200b}\nb");
        assert_eq!(markdown_paragraphs("a\r\rb"), "a\n\u{200b}\nb");
    }

    #[test]
    fn leading_and_trailing_blank_lines_are_dropped() {
        assert_eq!(markdown_paragraphs("\n\na\n\n"), "a");
    }

    #[test]
    fn a_fenced_code_block_keeps_its_blank_lines() {
        assert_eq!(
            markdown_paragraphs("a\n\n```\nx\n\ny\n```\n\nb"),
            "a\n\u{200b}\n```\nx\n\ny\n```\n\u{200b}\nb"
        );
    }

    #[test]
    fn the_sender_quotes_by_the_scene_reference() {
        use crate::channel::adapter::{ChannelAdapter, RawUpdate};

        let sender = QqbotSender::new(
            ApiClient::new(TokenManager::new("app", "secret")),
            DeliveryTarget::group(Channel::QQ, "default", "G1"),
            MsgIdCache::new(),
            3,
            false,
        );
        let update = RawUpdate::new(
            Channel::QQ,
            serde_json::json!({
                "op": 0,
                "t": "C2C_MESSAGE_CREATE",
                "d": {
                    "id": "msg-1",
                    "content": "hi",
                    "timestamp": "2026-01-02T03:04:05Z",
                    "author": {"user_openid": "user-1"},
                    "message_scene": {"source": "chat", "ext": ["msg_idx=REFIDX_self=="]},
                }
            }),
        );
        let event = crate::channel::qqbot::adapter::QqbotAdapter::new("default")
            .normalize(&update)
            .unwrap()
            .remove(0);
        let crate::event::EventOrigin::Platform(platform) = &event.origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            sender.reply_key(platform),
            Some("REFIDX_self==".to_string())
        );
    }
}
