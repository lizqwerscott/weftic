use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::Context;

use crate::channel::capabilities::TextFormat;
use crate::channel::draft::DraftRegistry;
use crate::event::PlatformEvent;

pub type BoxedSendFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Where a send should attach: the platform's own handle for the message being
/// answered, plus an optional exact fragment of it to quote.
///
/// The handle is whatever the channel uses to address a message — a Telegram
/// message id, a QQ REFIDX — never the gateway's internal event id. The
/// message tool resolves that translation through ChannelSender::reply_key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplyAnchor {
    pub key: String,
    /// An exact substring of the answered message; channels that cannot quote a
    /// fragment ignore it.
    pub quote: Option<String>,
}

impl ReplyAnchor {
    pub fn new(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            quote: None,
        }
    }

    pub fn with_quote(mut self, quote: Option<String>) -> Self {
        self.quote = quote;
        self
    }

    /// The same anchor without its quoted fragment: the fallback when the
    /// platform rejects the quote text but can still carry the reply.
    pub fn without_quote(&self) -> Self {
        Self {
            key: self.key.clone(),
            quote: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentMessage {
    pub id: String,
    /// The handle a later message would quote this one by, when the platform
    /// returns it on send (QQ's `ext_info.ref_idx`).
    pub ref_key: Option<String>,
}

impl SentMessage {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            ref_key: None,
        }
    }

    /// Attach the platform handle a quote would use.
    pub fn with_ref_key(mut self, ref_key: Option<String>) -> Self {
        self.ref_key = ref_key;
        self
    }
}

/// Where a file's bytes live. The tool layer always hands over a path, so a
/// sender that can stream never holds more than one block in memory; tests and
/// small in-memory callers may pass the bytes directly.
pub enum FileSource<'a> {
    Bytes(&'a [u8]),
    Path(&'a Path),
}

/// What a file should arrive as. The channel decides what it can honour; an
/// intent it cannot express falls back to its document path rather than
/// silently becoming something else.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SendIntent {
    /// Let the channel pick from the mime and the size.
    #[default]
    Auto,
    /// Always an attachment, never an inline preview.
    Document,
    /// A silent looping clip (Telegram's `sendAnimation`).
    Animation,
    /// A sticker, sent natively where the platform has stickers.
    Sticker,
    /// An inline picture.
    Photo,
}

/// One outbound file: where the bytes come from, their size, the name the
/// platform shows, an optional mime (which is what picks the QQ upload class),
/// and an optional caption that becomes the message text.
pub struct OutboundFile<'a> {
    pub source: FileSource<'a>,
    /// The size of the source, known before any of it is read.
    pub len: u64,
    pub file_name: &'a str,
    pub mime: Option<&'a str>,
    pub caption: Option<&'a str>,
    pub intent: SendIntent,
}

impl<'a> OutboundFile<'a> {
    pub fn from_bytes(bytes: &'a [u8], file_name: &'a str) -> Self {
        Self {
            source: FileSource::Bytes(bytes),
            len: bytes.len() as u64,
            file_name,
            mime: None,
            caption: None,
            intent: SendIntent::Auto,
        }
    }

    pub fn from_path(path: &'a Path, len: u64, file_name: &'a str) -> Self {
        Self {
            source: FileSource::Path(path),
            len,
            file_name,
            mime: None,
            caption: None,
            intent: SendIntent::Auto,
        }
    }

    pub fn with_mime(mut self, mime: Option<&'a str>) -> Self {
        self.mime = mime;
        self
    }

    pub fn with_caption(mut self, caption: Option<&'a str>) -> Self {
        self.caption = caption;
        self
    }

    /// Say how the file should arrive. A channel that cannot honour the
    /// intent still sends the file, as a document.
    pub fn with_intent(mut self, intent: SendIntent) -> Self {
        self.intent = intent;
        self
    }

    /// Read the whole file. Senders that cannot stream large files use this;
    /// it re-checks the length so a file that grew between the tool's size
    /// check and the read cannot slip past the channel cap.
    pub fn read_all(&self) -> anyhow::Result<Vec<u8>> {
        let bytes = match self.source {
            FileSource::Bytes(bytes) => bytes.to_vec(),
            FileSource::Path(path) => {
                std::fs::read(path).with_context(|| format!("reading file {}", path.display()))?
            }
        };

        if bytes.len() as u64 != self.len {
            anyhow::bail!(
                "file is {} bytes, but {} bytes were announced",
                bytes.len(),
                self.len
            );
        }

        Ok(bytes)
    }
}

pub trait ChannelSender: Send + Sync {
    /// How this channel renders the text `send_message` receives. It must
    /// agree with the runtime's [`ChannelCapabilities::format`], because the
    /// prompt and the tool schema both read it to tell the model which markers
    /// to write. Defaults to plain for senders that never render.
    fn format(&self) -> TextFormat {
        TextFormat::Plain
    }

    /// Send `text`, optionally as an answer to the message `reply` names.
    fn send_message<'a>(
        &'a self,
        text: &'a str,
        reply: Option<&'a ReplyAnchor>,
    ) -> BoxedSendFuture<'a, anyhow::Result<SentMessage>>;

    /// The platform handle this channel uses to answer `event`, when it has
    /// one. Telegram replies by `message_id`; QQ answers by the gateway's
    /// REFIDX handle and overrides this.
    fn reply_key(&self, event: &PlatformEvent) -> Option<String> {
        event.message_id.clone()
    }

    fn edit_message<'a>(
        &'a self,
        message_id: &'a str,
        text: &'a str,
    ) -> BoxedSendFuture<'a, anyhow::Result<()>>;

    /// Whether this channel can take `send_file`. The tool router only
    /// advertises the tool when this is true.
    fn supports_files(&self) -> bool {
        false
    }

    /// The largest file this channel accepts in one `send_file` call, in
    /// bytes. Channels override it when the platform's limit is not the
    /// gateway-wide default.
    fn max_file_bytes(&self) -> usize {
        crate::media::MEDIA_MAX_BYTES
    }

    fn send_file<'a>(
        &'a self,
        _file: OutboundFile<'a>,
    ) -> BoxedSendFuture<'a, anyhow::Result<SentMessage>> {
        Box::pin(async move { anyhow::bail!("this channel cannot send files") })
    }

    /// Whether `SendIntent::Sticker` means anything here. Telegram stores
    /// stickers natively; QQ can only show the file as an image, so it leaves
    /// this false and still sends the picture.
    fn supports_stickers(&self) -> bool {
        false
    }

    /// The largest file this channel accepts as a sticker, for the channel's
    /// own sticker limits (Telegram caps an upload at 512 KiB).
    fn max_sticker_bytes(&self) -> usize {
        crate::media::MEDIA_MAX_BYTES
    }

    /// Whether this channel can put a reaction on a message it can see.
    fn supports_reactions(&self) -> bool {
        false
    }

    /// React to the platform message `key` (the handle `reply_key` returns)
    /// with `emoji`. A reaction is not a message: nothing goes into the
    /// transcript.
    fn react<'a>(
        &'a self,
        _key: &'a str,
        _emoji: &'a str,
    ) -> BoxedSendFuture<'a, anyhow::Result<()>> {
        Box::pin(async move { anyhow::bail!("this channel cannot react to messages") })
    }

    /// Whether this channel can show a live draft of a message the model is
    /// still writing. Only Telegram private chats can (`sendMessageDraft`).
    fn supports_drafts(&self) -> bool {
        false
    }

    /// The draft bookkeeping this channel shares with its inbound side, when
    /// the reader can stop a streamed reply. Without it the tool still shows
    /// previews, but a stop press has nowhere to land.
    fn draft_registry(&self) -> Option<&Arc<DraftRegistry>> {
        None
    }

    /// Replace draft `draft_id` with `text`. The tool never has to clean up:
    /// the platform drops the draft when the real message arrives, and expires
    /// it on its own otherwise.
    fn send_draft<'a>(
        &'a self,
        _draft_id: u32,
        _text: &'a str,
    ) -> BoxedSendFuture<'a, anyhow::Result<()>> {
        Box::pin(async move { anyhow::bail!("this channel cannot show a draft") })
    }
}

#[cfg(test)]
pub mod testing {
    use std::sync::{Arc, Mutex};

    use super::*;

    /// The anchor one `send_message` carried, as the mock recorded it.
    pub type RecordedReply = Option<(String, Option<String>)>;

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct MockMessage {
        pub id: String,
        pub text: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct MockFile {
        pub id: String,
        pub file_name: String,
        pub mime: Option<String>,
        pub caption: Option<String>,
        pub bytes: Vec<u8>,
        pub intent: SendIntent,
    }

    #[derive(Default)]
    pub struct MockChannelSender {
        sent: Mutex<Vec<MockMessage>>,
        /// One entry per `send_message`, aligned with `sent`: the anchor it
        /// carried (key plus optional quote), if any.
        replies: Mutex<Vec<RecordedReply>>,
        edits: Mutex<Vec<(String, String)>>,
        files: Mutex<Vec<MockFile>>,
        next_id: Mutex<u64>,
        /// A sender that cannot take attachments, for testing the router's
        /// per-channel advertisement.
        text_only: bool,
        /// The handle the mock reports for a message it accepted, standing in
        /// for a platform that returns one on send (QQ's `ref_idx`).
        ref_key: Mutex<Option<String>>,
        /// A sender that can show a live preview, for testing that a tool
        /// streams its arguments into one.
        drafts_supported: bool,
        drafts: Mutex<Vec<(u32, String)>>,
        /// The registry the channel's inbound side would share, when a test
        /// wants to press stop on a live draft.
        draft_registry: Option<Arc<DraftRegistry>>,
        /// A sender that stores stickers natively (Telegram), for testing the
        /// per-channel advertisement.
        stickers_supported: bool,
        /// A sender that can react (Telegram), for testing the tool view.
        reactions_supported: bool,
        reactions: Mutex<Vec<(String, String)>>,
        /// A sticker cap smaller than the platform default, so a test can
        /// show a sticker is measured against the sticker limit.
        sticker_max_bytes: Option<usize>,
    }

    impl MockChannelSender {
        pub fn new() -> Arc<Self> {
            Arc::new(Self::default())
        }

        pub fn sent(&self) -> Vec<MockMessage> {
            self.sent.lock().unwrap().clone()
        }

        /// The reply anchors carried by each send, in order.
        pub fn replies(&self) -> Vec<Option<(String, Option<String>)>> {
            self.replies.lock().unwrap().clone()
        }

        pub fn edits(&self) -> Vec<(String, String)> {
            self.edits.lock().unwrap().clone()
        }

        pub fn files(&self) -> Vec<MockFile> {
            self.files.lock().unwrap().clone()
        }

        /// The (message key, emoji) pairs the sender was asked to react with.
        pub fn reactions(&self) -> Vec<(String, String)> {
            self.reactions.lock().unwrap().clone()
        }

        /// A sender that shows drafts.
        pub fn with_drafts() -> Arc<Self> {
            Arc::new(Self {
                drafts_supported: true,
                ..Self::default()
            })
        }

        /// The drafts the sender was asked to show, in order.
        pub fn drafts(&self) -> Vec<(u32, String)> {
            self.drafts.lock().unwrap().clone()
        }

        /// Wait until the recorded drafts satisfy `done`.
        ///
        /// A preview sends from a background task, so a test cannot assume the
        /// frame it pushed has already reached the sender.
        pub async fn drafts_until(
            &self,
            mut done: impl FnMut(&[(u32, String)]) -> bool,
        ) -> Vec<(u32, String)> {
            for _ in 0..400 {
                let drafts = self.drafts();
                if done(&drafts) {
                    return drafts;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            panic!("drafts never settled: {:?}", self.drafts());
        }

        /// A sender whose inbound side shares `registry`, so a stop press can
        /// reach the draft it names.
        pub fn with_draft_registry(registry: Arc<DraftRegistry>) -> Arc<Self> {
            Arc::new(Self {
                drafts_supported: true,
                draft_registry: Some(registry),
                ..Self::default()
            })
        }

        /// A sender that refuses attachments.
        pub fn text_only() -> Arc<Self> {
            Arc::new(Self {
                text_only: true,
                ..Self::default()
            })
        }

        /// A sender that stores stickers natively.
        pub fn with_stickers() -> Arc<Self> {
            Arc::new(Self {
                stickers_supported: true,
                ..Self::default()
            })
        }

        /// A sender that stores stickers natively and caps them at `bytes`.
        pub fn with_sticker_limit(bytes: usize) -> Arc<Self> {
            Arc::new(Self {
                stickers_supported: true,
                sticker_max_bytes: Some(bytes),
                ..Self::default()
            })
        }

        /// A sender that can react to messages.
        pub fn with_reactions() -> Arc<Self> {
            Arc::new(Self {
                reactions_supported: true,
                ..Self::default()
            })
        }
    }

    impl MockChannelSender {
        /// Make every send report this quote handle.
        pub fn report_ref_key(&self, ref_key: Option<String>) {
            *self.ref_key.lock().unwrap() = ref_key;
        }
    }

    impl ChannelSender for MockChannelSender {
        fn send_message<'a>(
            &'a self,
            text: &'a str,
            reply: Option<&'a ReplyAnchor>,
        ) -> BoxedSendFuture<'a, anyhow::Result<SentMessage>> {
            Box::pin(async move {
                let mut next_id = self.next_id.lock().unwrap();
                *next_id += 1;
                let id = format!("msg_{next_id}");
                self.sent.lock().unwrap().push(MockMessage {
                    id: id.clone(),
                    text: text.to_owned(),
                });
                self.replies
                    .lock()
                    .unwrap()
                    .push(reply.map(|anchor| (anchor.key.clone(), anchor.quote.clone())));
                let ref_key = self.ref_key.lock().unwrap().clone();
                Ok(SentMessage::new(id).with_ref_key(ref_key))
            })
        }

        fn edit_message<'a>(
            &'a self,
            message_id: &'a str,
            text: &'a str,
        ) -> BoxedSendFuture<'a, anyhow::Result<()>> {
            Box::pin(async move {
                self.edits
                    .lock()
                    .unwrap()
                    .push((message_id.to_owned(), text.to_owned()));
                Ok(())
            })
        }

        fn supports_files(&self) -> bool {
            !self.text_only
        }

        fn supports_stickers(&self) -> bool {
            self.stickers_supported
        }

        fn max_sticker_bytes(&self) -> usize {
            self.sticker_max_bytes
                .unwrap_or(crate::media::MEDIA_MAX_BYTES)
        }

        fn supports_reactions(&self) -> bool {
            self.reactions_supported
        }

        fn react<'a>(
            &'a self,
            key: &'a str,
            emoji: &'a str,
        ) -> BoxedSendFuture<'a, anyhow::Result<()>> {
            Box::pin(async move {
                self.reactions
                    .lock()
                    .unwrap()
                    .push((key.to_owned(), emoji.to_owned()));
                Ok(())
            })
        }

        fn supports_drafts(&self) -> bool {
            self.drafts_supported
        }

        fn draft_registry(&self) -> Option<&Arc<DraftRegistry>> {
            self.draft_registry.as_ref()
        }

        fn send_draft<'a>(
            &'a self,
            draft_id: u32,
            text: &'a str,
        ) -> BoxedSendFuture<'a, anyhow::Result<()>> {
            Box::pin(async move {
                self.drafts
                    .lock()
                    .unwrap()
                    .push((draft_id, text.to_owned()));
                Ok(())
            })
        }

        fn send_file<'a>(
            &'a self,
            file: OutboundFile<'a>,
        ) -> BoxedSendFuture<'a, anyhow::Result<SentMessage>> {
            Box::pin(async move {
                let mut next_id = self.next_id.lock().unwrap();
                *next_id += 1;
                let id = format!("msg_{next_id}");
                self.files.lock().unwrap().push(MockFile {
                    id: id.clone(),
                    file_name: file.file_name.to_owned(),
                    mime: file.mime.map(str::to_owned),
                    caption: file.caption.map(str::to_owned),
                    bytes: file.read_all()?,
                    intent: file.intent,
                });
                Ok(SentMessage::new(id))
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::{MockChannelSender, MockMessage};
    use super::*;

    #[tokio::test]
    async fn send_records_the_text_and_returns_an_increasing_id() {
        let sender = MockChannelSender::new();

        let first = sender.send_message("hello", None).await.unwrap();
        let second = sender.send_message("again", None).await.unwrap();

        assert_eq!(first.id, "msg_1");
        assert_eq!(second.id, "msg_2");
        assert_eq!(
            sender.sent(),
            vec![
                MockMessage {
                    id: "msg_1".to_string(),
                    text: "hello".to_string(),
                },
                MockMessage {
                    id: "msg_2".to_string(),
                    text: "again".to_string(),
                },
            ]
        );
    }

    #[tokio::test]
    async fn send_records_the_reply_anchor_it_carried() {
        let sender = MockChannelSender::new();

        let anchor = ReplyAnchor::new("42").with_quote(Some("a fragment".to_string()));

        sender.send_message("hi", Some(&anchor)).await.unwrap();
        sender.send_message("plain", None).await.unwrap();

        assert_eq!(
            sender.replies(),
            vec![
                Some(("42".to_string(), Some("a fragment".to_string()))),
                None,
            ]
        );
    }

    #[test]
    fn dropping_the_quote_keeps_the_reply_key() {
        let anchor = ReplyAnchor::new("42").with_quote(Some("fragment".to_string()));

        assert_eq!(anchor.without_quote(), ReplyAnchor::new("42"));
    }

    #[test]
    fn a_reply_key_defaults_to_the_platform_message_id() {
        use crate::channel::{Channel, DeliveryTarget};
        use crate::event::{
            ActorRef, Envelope, Event, EventOrigin, Part, PlatformEvent, PlatformKind, Timestamp,
        };

        let event = Event {
            delivery: crate::event::Delivery::Durable,
            origin: EventOrigin::Platform(Box::new(PlatformEvent {
                kind: PlatformKind::Message,
                target: DeliveryTarget::direct(Channel::Telegram, "acc", "chat"),
                envelope: Envelope {
                    sender: ActorRef::new("u1"),
                    sender_platform_id: "u1".to_string(),
                    sender_name: None,
                    sender_is_bot: false,
                    bot: None,
                    date: Timestamp::now(),
                    edit_date: None,
                    reply_to: None,
                    external_reply: None,
                    quote: None,
                    forward: None,
                    mentions: vec![],
                    reply_markup: None,
                },
                parts: vec![Part::Text {
                    text: "x".to_string(),
                    entities: vec![],
                }],
                message_id: Some("777".to_string()),
                platform_ref: None,
                quote_ref: None,
                thread: None,
                dedup: None,
                raw: None,
            })),
        };

        let EventOrigin::Platform(platform) = &event.origin else {
            unreachable!()
        };

        assert_eq!(
            MockChannelSender::new().reply_key(platform),
            Some("777".to_string())
        );
    }

    #[test]
    fn a_sender_defaults_to_the_gateway_media_cap() {
        assert_eq!(
            MockChannelSender::new().max_file_bytes(),
            crate::media::MEDIA_MAX_BYTES
        );
        assert_eq!(
            MockChannelSender::text_only().max_file_bytes(),
            crate::media::MEDIA_MAX_BYTES
        );
    }

    #[test]
    fn a_path_backed_file_reads_its_bytes_and_checks_the_length() {
        let dir = crate::workspace::temp_base("outbound-file");
        let path = dir.join("a.bin");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(&path, b"abcdef").unwrap();

        let file = OutboundFile::from_path(&path, 6, "a.bin");

        assert_eq!(file.read_all().unwrap(), b"abcdef".to_vec());

        let stale = OutboundFile::from_path(&path, 5, "a.bin");

        assert_eq!(
            stale.read_all().unwrap_err().to_string(),
            "file is 6 bytes, but 5 bytes were announced"
        );
    }

    #[tokio::test]
    async fn edit_records_the_target_and_new_text() {
        let sender = MockChannelSender::new();

        sender.edit_message("msg_7", "fixed").await.unwrap();

        assert_eq!(
            sender.edits(),
            vec![("msg_7".to_string(), "fixed".to_string())]
        );
    }
}
