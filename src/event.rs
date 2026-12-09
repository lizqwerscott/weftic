use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::channel::{Channel, DeliveryTarget};
use crate::thread::ThreadHint;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct EventId(pub u64);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub delivery: Delivery,
    pub origin: EventOrigin,
}

impl Event {
    /// Best-effort plain text, for paths that do not render the full projection
    /// (the fast path hands a live worker just the new event).
    pub fn plain_text(&self) -> String {
        if let EventOrigin::Runtime(runtime) = &self.origin {
            return runtime.body.clone();
        }
        let EventOrigin::Platform(platform) = &self.origin else {
            return String::new();
        };
        platform
            .parts
            .iter()
            .map(|part| match part {
                Part::Text { text, .. } => text.clone(),
                other => other.placeholder().unwrap_or_default(),
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    pub fn platform_text(
        target: DeliveryTarget,
        sender: ActorRef,
        sender_id: String,
        text: impl Into<String>,
    ) -> Self {
        Self {
            delivery: Delivery::Durable,
            origin: EventOrigin::Platform(Box::new(PlatformEvent {
                kind: PlatformKind::Message,
                target,
                envelope: Envelope {
                    sender,
                    sender_platform_id: sender_id,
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
                message_id: None,
                platform_ref: None,
                quote_ref: None,
                thread: None,
                parts: vec![Part::Text {
                    text: text.into(),
                    entities: vec![],
                }],
                dedup: None,
                raw: None,
            })),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum EventOrigin {
    Platform(Box<PlatformEvent>),
    Runtime(RuntimeEvent),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlatformEvent {
    pub kind: PlatformKind,
    pub target: DeliveryTarget,
    pub envelope: Envelope,
    pub parts: Vec<Part>,
    /// This message's own platform id — distinct from the dedup `update_id`.
    #[serde(default)]
    pub message_id: Option<String>,
    /// The handle a platform quotes this message by when `message_id` is not
    /// it: QQ uses `msg_idx` (`REFIDX_*`). Absent where `message_id` serves.
    #[serde(default)]
    pub platform_ref: Option<String>,
    /// The handle of the message this one quotes, when the platform named it
    /// without inlining its content (QQ `ref_msg_idx`).
    #[serde(default)]
    pub quote_ref: Option<String>,
    /// The platform's own thread hints (forum topic, reply parent); absent on
    /// events that predate threading.
    #[serde(default)]
    pub thread: Option<ThreadHint>,
    pub dedup: Option<DedupKey>,
    pub raw: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RuntimeEvent {
    pub kind: RuntimeKind,
    /// Where the event came from: a timer, a worker winding down, a notice.
    /// It says nothing about who should see the event.
    pub origin: InternalScope,
    /// The scope that should receive this event, when it has a recipient.
    /// Absent on events that are only kept for the memory ledger.
    #[serde(default)]
    pub audience: Option<String>,
    pub correlation_id: Option<CorrelationId>,
    /// The text the memory ledger keeps for this event. Runtime events are
    /// internal, so this is the only place their content exists.
    #[serde(default)]
    pub body: String,
}

impl RuntimeEvent {
    /// Who a memory line should attribute this event to. A worker's outcome is
    /// the worker's work, so it is not folded into a generic runtime bucket.
    pub fn speaker(&self) -> String {
        match &self.origin {
            InternalScope::WorkerTask { worker } => format!("worker:{worker}"),
            _ => format!("runtime:{:?}", self.kind),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PlatformKind {
    Message,
    EditedMessage,
    Service(ServiceKind),
    CallbackQuery,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RuntimeKind {
    Cron,
    Heartbeat,
    WorkPlan,
    ToolDone,
    Notice,
    /// A task worker was closed; its conclusion becomes long-term memory.
    WorkerOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ServiceKind {
    MemberJoined,
    MemberLeft,
    TitleChanged,
    Other(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Delivery {
    Durable,
    Ephemeral,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum InternalScope {
    Cron { job: String, run: String },
    Heartbeat,
    WorkPlan { name: String },
    WorkerTask { worker: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DedupKey {
    pub platform: Channel,
    pub platform_event_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CorrelationId(pub String);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    pub sender: ActorRef,
    pub sender_platform_id: String,
    pub sender_name: Option<String>,
    /// Whether the sender itself is a bot. This is not the bot account that
    /// received the event: every Telegram event carries that account even when
    /// a person typed the message.
    #[serde(default)]
    pub sender_is_bot: bool,
    pub bot: Option<BotRef>,
    pub date: Timestamp,
    pub edit_date: Option<Timestamp>,
    pub reply_to: Option<ReplyRef>,
    /// A reply to a message from another chat (Telegram `external_reply`), kept
    /// separate from `reply_to` because the original is never inlined.
    pub external_reply: Option<ExternalReply>,
    pub quote: Option<Quote>,
    pub forward: Option<ForwardOrigin>,
    pub mentions: Vec<Mention>,
    pub reply_markup: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ActorRef(String);

impl ActorRef {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ReplyRef {
    pub message_id: String,
    pub sender: ActorRef,
    pub sender_name: String,
    pub sender_platform_id: String,
    pub snippet: Option<String>,
}

impl ReplyRef {
    /// Whether the platform left the quoted author out. QQ inlines the
    /// content of a quoted message but never says who wrote it.
    pub fn is_anonymous(&self) -> bool {
        self.sender.as_str().is_empty()
    }
}

impl Envelope {
    /// Whether this message replies to `platform_id`, in-chat or externally.
    pub fn replies_to(&self, platform_id: &str) -> bool {
        self.reply_to
            .as_ref()
            .is_some_and(|reply| reply.sender_platform_id == platform_id)
            || self
                .external_reply
                .as_ref()
                .and_then(ExternalReply::sender_platform_id)
                == Some(platform_id)
    }
}

/// A reply to a message from another chat or forum topic (Telegram
/// `external_reply`): the original is never inlined, so there is no snippet.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExternalReply {
    /// The replied message's id, when the platform exposes it (supergroup /
    /// channel origins only).
    pub message_id: Option<String>,
    pub chat_id: Option<String>,
    pub origin: ReplyOrigin,
}

impl ExternalReply {
    /// The replied message's sender platform id, if it has one: a hidden user
    /// exposes no id.
    pub fn sender_platform_id(&self) -> Option<&str> {
        match &self.origin {
            ReplyOrigin::User(peer) | ReplyOrigin::Chat(peer) | ReplyOrigin::Channel(peer) => {
                Some(peer.platform_id.as_str())
            }
            ReplyOrigin::HiddenUser { .. } => None,
        }
    }
}

/// Where the message an external reply points at came from.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ReplyOrigin {
    User(ReplyPeer),
    Chat(ReplyPeer),
    Channel(ReplyPeer),
    HiddenUser { name: String },
}

/// A named, keyable sender behind an external reply.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ReplyPeer {
    pub actor: ActorRef,
    pub platform_id: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BotRef {
    pub actor: ActorRef,
    pub platform_id: String,
    pub username: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Quote {
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ForwardOrigin {
    pub sender_name: Option<String>,
    pub actor: Option<ActorRef>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Mention {
    pub actor: Option<ActorRef>,
    pub platform_id: Option<String>,
    pub username: Option<String>,
    pub name: String,
    pub is_bot: bool,
    pub is_self: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Part {
    Text {
        text: String,
        entities: Vec<Entity>,
    },
    Photo {
        media: Media,
        #[serde(default)]
        form: MediaForm,
        caption: Option<String>,
    },
    Voice {
        media: Media,
        duration_s: Option<u32>,
        caption: Option<String>,
    },
    Document {
        media: Media,
        file_name: Option<String>,
        caption: Option<String>,
    },
    Sticker {
        media: Media,
        #[serde(default)]
        form: MediaForm,
        #[serde(default)]
        origin: StickerOrigin,
        /// The platform's own name for the sticker: Telegram's set name, QQ's
        /// face text. Free labelling that needs no vision model.
        #[serde(default)]
        label: Option<String>,
        /// The emoji the platform associates with the sticker (Telegram's
        /// `emoji` field), when it sends one.
        #[serde(default)]
        emoji: Option<String>,
    },
    /// A silent looping GIF: Telegram's `animation`, or a GIF that arrived as a
    /// plain picture. It is media with a caption, not a reaction sticker.
    Animation {
        media: Media,
        caption: Option<String>,
    },
    Video {
        media: Media,
        /// Telegram's round `video_note`.
        #[serde(default)]
        note: bool,
        caption: Option<String>,
    },
    Audio {
        media: Media,
        title: Option<String>,
        performer: Option<String>,
    },
}

impl Part {
    /// The short marker a text-only reader shows for a media part: its caption
    /// when it has one, else a bracketed kind. `None` for text, which renders
    /// as itself.
    pub fn placeholder(&self) -> Option<String> {
        let text = match self {
            Part::Text { .. } => return None,
            Part::Photo { caption, .. } => caption.clone().unwrap_or_else(|| "[photo]".to_string()),
            Part::Voice { caption, .. } => caption.clone().unwrap_or_else(|| "[voice]".to_string()),
            Part::Document {
                file_name, caption, ..
            } => caption
                .clone()
                .or_else(|| file_name.clone())
                .unwrap_or_else(|| "[document]".to_string()),
            Part::Sticker { label, emoji, .. } => match (label, emoji) {
                (Some(label), _) => format!("[sticker: {label}]"),
                (None, Some(emoji)) => format!("[sticker: {emoji}]"),
                (None, None) => "[sticker]".to_string(),
            },
            Part::Animation { caption, .. } => {
                caption.clone().unwrap_or_else(|| "[animation]".to_string())
            }
            Part::Video { note, caption, .. } => caption.clone().unwrap_or_else(|| {
                if *note {
                    "[video note]".to_string()
                } else {
                    "[video]".to_string()
                }
            }),
            Part::Audio { title, .. } => title.clone().unwrap_or_else(|| "[audio]".to_string()),
        };

        Some(text)
    }
}

/// How a media file behaves when played. The container and codec stay in
/// [`Media::mime`]; this is what the renderer and the sender branch on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MediaForm {
    #[default]
    Still,
    /// Frames inside an image container: GIF, APNG, animated WebP, Telegram `.tgs`.
    Animated,
    /// A video container: MP4, WebM.
    Motion,
}

/// Where a sticker came from, which decides how it may be sent back.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum StickerOrigin {
    /// A Telegram sticker set.
    #[default]
    Set,
    /// A QQ 表情面板 picture, announced by a `faceType=6` token.
    Panel,
}

/// A media part: the raw platform handle for fetching plus the gateway's own
/// stable reference and mime, once known (§11.5).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Media {
    /// The platform's download handle (e.g. a Telegram `file_id`).
    pub handle: MediaHandle,
    /// The platform's stable media id (e.g. a Telegram `file_unique_id`); the
    /// store key, since a `file_id` may vary over time even for one bot.
    #[serde(default)]
    pub unique_id: MediaHandle,
    /// `media://inbound/<id>`, filled at ingest; `None` until then.
    pub uri: Option<String>,
    pub mime: Option<String>,
}

impl Media {
    pub fn new(handle: MediaHandle, unique_id: MediaHandle, mime: Option<String>) -> Self {
        Self {
            handle,
            unique_id,
            uri: None,
            mime,
        }
    }

    /// The stable identity to key the store by; falls back to `handle` when the
    /// platform gave no separate unique id.
    pub fn key(&self) -> &MediaHandle {
        if self.unique_id.0.is_empty() {
            &self.handle
        } else {
            &self.unique_id
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MediaHandle(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Entity {
    pub kind: EntityKind,
    pub offset: usize,
    pub length: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EntityKind {
    Bold,
    Italic,
    Code,
    Pre,
    Link,
    Mention,
    Other(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Timestamp(i64);

impl Timestamp {
    pub fn now() -> Self {
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_millis() as i64)
            .unwrap_or(0);
        Self(millis)
    }

    pub fn from_millis(millis: i64) -> Self {
        Self(millis)
    }

    pub fn as_millis(&self) -> i64 {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local_message(text: &str) -> Event {
        Event {
            delivery: Delivery::Durable,
            origin: EventOrigin::Platform(Box::new(PlatformEvent {
                kind: PlatformKind::Message,
                target: DeliveryTarget::direct(Channel::Webui, "default", "webui"),
                envelope: Envelope {
                    sender: ActorRef::new("member_0a1b"),
                    sender_platform_id: "webui".to_string(),
                    sender_name: None,
                    sender_is_bot: false,
                    bot: None,
                    date: Timestamp::from_millis(1_700_000_000_000),
                    edit_date: None,
                    reply_to: None,
                    external_reply: None,
                    quote: None,
                    forward: None,
                    mentions: vec![],
                    reply_markup: None,
                },
                parts: vec![Part::Text {
                    text: text.to_string(),
                    entities: vec![],
                }],
                message_id: None,
                platform_ref: None,
                quote_ref: None,
                thread: None,
                dedup: None,
                raw: None,
            })),
        }
    }

    #[test]
    fn local_text_message_carries_its_facts() {
        let event = local_message("hi");
        assert_eq!(event.delivery, Delivery::Durable);

        let EventOrigin::Platform(platform) = event.origin else {
            panic!("local input must be a platform event");
        };

        assert_eq!(platform.kind, PlatformKind::Message);
        assert_eq!(
            platform.target,
            DeliveryTarget::direct(Channel::Webui, "default", "webui")
        );
        assert_eq!(
            platform.parts,
            vec![Part::Text {
                text: "hi".to_string(),
                entities: vec![],
            }]
        );
        assert!(platform.dedup.is_none());
    }

    #[test]
    fn runtime_tool_done_links_via_correlation() {
        let event = Event {
            delivery: Delivery::Durable,
            origin: EventOrigin::Runtime(RuntimeEvent {
                kind: RuntimeKind::ToolDone,
                origin: InternalScope::Heartbeat,
                audience: None,
                correlation_id: Some(CorrelationId("call_1".to_string())),
                body: String::new(),
            }),
        };

        let EventOrigin::Runtime(runtime) = event.origin else {
            panic!("runtime origin must stay runtime");
        };

        assert_eq!(runtime.kind, RuntimeKind::ToolDone);
        assert_eq!(
            runtime.correlation_id,
            Some(CorrelationId("call_1".to_string()))
        );
    }

    #[test]
    fn a_worker_outcome_keeps_its_body_and_speaks_as_the_worker() {
        let event = Event {
            delivery: Delivery::Durable,
            origin: EventOrigin::Runtime(RuntimeEvent {
                kind: RuntimeKind::WorkerOutcome,
                origin: InternalScope::WorkerTask {
                    worker: "w7".to_string(),
                },
                audience: None,
                correlation_id: None,
                body: "任务「查黄仁勋」结束。\n结论：没有回归".to_string(),
            }),
        };

        assert_eq!(event.plain_text(), "任务「查黄仁勋」结束。\n结论：没有回归");
        let EventOrigin::Runtime(runtime) = &event.origin else {
            panic!("runtime origin must stay runtime");
        };
        assert_eq!(runtime.speaker(), "worker:w7");
    }

    #[test]
    fn direct_and_group_targets_are_distinct() {
        assert_ne!(
            DeliveryTarget::direct(Channel::Telegram, "default", "1"),
            DeliveryTarget::group(Channel::Telegram, "default", "1")
        );
    }

    #[test]
    fn dedup_key_is_scoped_to_its_platform() {
        let again = DedupKey {
            platform: Channel::Telegram,
            platform_event_id: "42".to_string(),
        };
        let first = DedupKey {
            platform: Channel::Telegram,
            platform_event_id: "42".to_string(),
        };
        let same_id_other_platform = DedupKey {
            platform: Channel::QQ,
            platform_event_id: "42".to_string(),
        };

        assert_eq!(first, again);
        assert_ne!(first, same_id_other_platform);
    }

    #[test]
    fn timestamp_round_trips_millis() {
        assert_eq!(
            Timestamp::from_millis(1_700_000_000_000).as_millis(),
            1_700_000_000_000
        );
    }
    #[test]
    fn parts_written_before_the_form_field_still_decode() {
        // `events` keeps raw JSON, so a row written before `MediaForm`
        // existed must still deserialize: the missing fields default to a
        // still, set sticker.
        let photo: Part = serde_json::from_str(
            r#"{"Photo":{"media":{"handle":"h1","uri":null,"mime":"image/webp"},"caption":null}}"#,
        )
        .unwrap();
        assert!(matches!(
            photo,
            Part::Photo {
                form: MediaForm::Still,
                ..
            }
        ));

        let sticker: Part = serde_json::from_str(
            r#"{"Sticker":{"media":{"handle":"h2","uri":null,"mime":"image/webp"}}}"#,
        )
        .unwrap();
        match sticker {
            Part::Sticker {
                form,
                origin,
                label,
                emoji,
                ..
            } => {
                assert_eq!(form, MediaForm::Still);
                assert_eq!(origin, StickerOrigin::Set);
                assert_eq!(label, None);
                assert_eq!(emoji, None);
            }
            other => panic!("expected a sticker, got {other:?}"),
        }
    }
}
