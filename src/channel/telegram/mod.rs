//! Telegram inbound normalization: a raw Telegram update JSON becomes an `Event`.

pub mod client;
pub mod poll;
pub mod runtime;
pub mod send;
pub mod stickers;

use serde::Deserialize;

use crate::channel::adapter::{AdapterError, ChannelAdapter, RawUpdate};
use crate::channel::telegram::client::BotMe;
use crate::channel::{Channel, ChannelChatType, DeliveryTarget};
use crate::event::{
    BotRef, DedupKey, Delivery, Entity, EntityKind, Envelope, Event, EventOrigin, ExternalReply,
    Media, MediaHandle, Mention, Part, PlatformEvent, PlatformKind, Quote, ReplyOrigin, ReplyPeer,
    ReplyRef, ServiceKind, Timestamp,
};
use crate::identity::member_ref;

pub struct TelegramAdapter {
    account_id: String,
    bot: BotRef,
}

impl TelegramAdapter {
    pub fn new(account_id: impl Into<String>, bot: &BotMe) -> Self {
        let account_id = account_id.into();
        let platform_id = bot.id.to_string();
        let actor = member_ref(Channel::Telegram, &account_id, &platform_id);

        Self {
            account_id,
            bot: BotRef {
                actor,
                platform_id,
                username: bot.username.clone(),
            },
        }
    }

    fn event(
        &self,
        update_id: i64,
        message: &Message,
        base_kind: PlatformKind,
        raw: &RawUpdate,
    ) -> Result<Event, AdapterError> {
        let account = self.account_id.as_str();

        let (sender_id, sender_name) = sender_identity(message)?;
        let sender = member_ref(Channel::Telegram, account, &sender_id);

        let parts = build_parts(message);
        let kind = match service_kind(message) {
            Some(service) => PlatformKind::Service(service),
            None if !parts.is_empty() => base_kind,
            None => PlatformKind::Unknown,
        };

        // A quote only means something next to the reply it belongs to, so it is
        // dropped whenever neither reply form could be resolved.
        let reply_to = message.reply_to_message.as_deref().and_then(|replied| {
            let (sender_id, sender_name) = sender_identity(replied).ok()?;
            let sender = member_ref(Channel::Telegram, account, &sender_id);

            Some(ReplyRef {
                message_id: replied.message_id.to_string(),
                sender,
                sender_platform_id: sender_id,
                sender_name,
                snippet: reply_snippet(replied),
            })
        });
        let external_reply = message
            .external_reply
            .as_ref()
            .map(|external| external_reply(external, account));

        let quote = if reply_to.is_some() || external_reply.is_some() {
            message.quote.as_ref().map(|quote| Quote {
                text: truncate_chars(&quote.text, REPLY_SNIPPET_MAX_CHARS),
            })
        } else {
            None
        };

        // Only a real forum topic forks a thread. A plain reply, or a reply to a
        // channel post, stays in the chat's one thread: Telegram fills
        // `message_thread_id` with the replied message's id even when the chat
        // has no topics at all, so the field alone proves nothing.
        let thread = (matches!(message.chat.kind.as_str(), "group" | "supergroup")
            && message.chat.is_forum == Some(true)
            && message.is_topic_message == Some(true))
        .then(|| message.message_thread_id.map(|id| id.to_string()))
        .flatten()
        .map(|topic| crate::thread::ThreadHint { topic: Some(topic) });

        let envelope = Envelope {
            sender,
            sender_platform_id: sender_id,
            sender_name: Some(sender_name),
            sender_is_bot: message.from.as_ref().is_some_and(|user| user.is_bot),
            bot: Some(self.bot.clone()),
            date: Timestamp::from_millis(message.date.saturating_mul(1000)),
            edit_date: message
                .edit_date
                .map(|seconds| Timestamp::from_millis(seconds.saturating_mul(1000))),
            reply_to,
            external_reply,
            quote,
            forward: None,
            mentions: map_mentions(message, account, &self.bot),
            reply_markup: None,
        };

        Ok(Event {
            delivery: Delivery::Durable,
            origin: EventOrigin::Platform(Box::new(PlatformEvent {
                kind,
                target: target_for(account, message),
                envelope,
                message_id: Some(message.message_id.to_string()),
                platform_ref: None,
                quote_ref: None,
                thread,
                parts,
                dedup: Some(DedupKey {
                    platform: Channel::Telegram,
                    platform_event_id: update_id.to_string(),
                }),
                raw: Some(raw.payload.clone()),
            })),
        })
    }
}

impl ChannelAdapter for TelegramAdapter {
    fn normalize(&self, raw: &RawUpdate) -> Result<Vec<Event>, AdapterError> {
        let update: Update = serde_json::from_value(raw.payload.clone()).map_err(|error| {
            AdapterError::Malformed {
                reason: error.to_string(),
            }
        })?;

        let Some((message, base_kind)) = select_message(&update) else {
            return Ok(Vec::new());
        };

        Ok(vec![self.event(
            update.update_id,
            message,
            base_kind,
            raw,
        )?])
    }
}

fn select_message(update: &Update) -> Option<(&Message, PlatformKind)> {
    if let Some(message) = &update.message {
        Some((message, PlatformKind::Message))
    } else if let Some(message) = &update.edited_message {
        Some((message, PlatformKind::EditedMessage))
    } else if let Some(message) = &update.channel_post {
        Some((message, PlatformKind::Message))
    } else {
        update
            .edited_channel_post
            .as_ref()
            .map(|message| (message, PlatformKind::EditedMessage))
    }
}

fn sender_identity(message: &Message) -> Result<(String, String), AdapterError> {
    if let Some(user) = &message.from {
        Ok((user.id.to_string(), display_name(user)))
    } else if let Some(chat) = &message.sender_chat {
        Ok((chat.id.to_string(), chat_display_name(chat)))
    } else {
        Err(AdapterError::MissingField {
            field: "message.from".to_string(),
        })
    }
}

fn chat_display_name(chat: &Chat) -> String {
    chat.title
        .clone()
        .unwrap_or_else(|| format!("chat {}", chat.id))
}

/// An external reply only exposes the origin, never the quoted text.
fn external_reply(external: &ExternalReplyInfo, account: &str) -> ExternalReply {
    ExternalReply {
        message_id: external.message_id.map(|id| id.to_string()),
        chat_id: external.chat.as_ref().map(|chat| chat.id.to_string()),
        origin: match &external.origin {
            MessageOrigin::User { sender_user } => {
                ReplyOrigin::User(reply_peer(sender_user, account))
            }
            MessageOrigin::Chat { sender_chat } => {
                ReplyOrigin::Chat(chat_peer(sender_chat, account))
            }
            MessageOrigin::Channel { chat } => ReplyOrigin::Channel(chat_peer(chat, account)),
            MessageOrigin::HiddenUser { sender_user_name } => ReplyOrigin::HiddenUser {
                name: sender_user_name.clone(),
            },
        },
    }
}

fn reply_peer(user: &User, account: &str) -> ReplyPeer {
    let platform_id = user.id.to_string();
    ReplyPeer {
        actor: member_ref(Channel::Telegram, account, &platform_id),
        platform_id,
        name: display_name(user),
    }
}

fn chat_peer(chat: &Chat, account: &str) -> ReplyPeer {
    let platform_id = chat.id.to_string();
    ReplyPeer {
        actor: member_ref(Channel::Telegram, account, &platform_id),
        platform_id,
        name: chat_display_name(chat),
    }
}

fn target_for(account: &str, message: &Message) -> DeliveryTarget {
    let target_id = message.chat.id.to_string();
    match chat_type(&message.chat) {
        ChannelChatType::Direct => DeliveryTarget::direct(Channel::Telegram, account, target_id),
        ChannelChatType::Group => DeliveryTarget::group(Channel::Telegram, account, target_id),
    }
}

fn chat_type(chat: &Chat) -> ChannelChatType {
    match chat.kind.as_str() {
        "private" => ChannelChatType::Direct,
        _ => ChannelChatType::Group,
    }
}

fn service_kind(message: &Message) -> Option<ServiceKind> {
    if message.new_chat_members.is_some() {
        Some(ServiceKind::MemberJoined)
    } else if message.left_chat_member.is_some() {
        Some(ServiceKind::MemberLeft)
    } else if message.new_chat_title.is_some() {
        Some(ServiceKind::TitleChanged)
    } else {
        None
    }
}

const REPLY_SNIPPET_MAX_CHARS: usize = 200;

/// The whole quoted message. Anything shorter is a display decision, and it
/// belongs to whoever renders the line: truncating here lost the text a worker
/// needed to understand what it was being asked about.
fn reply_snippet(replied: &Message) -> Option<String> {
    match (&replied.text, &replied.caption) {
        (Some(text), _) => Some(text.clone()),
        (None, Some(caption)) => Some(caption.clone()),
        (None, None) => media_placeholder(replied), // 纯媒体 → 占位符
    }
}

fn media_placeholder(message: &Message) -> Option<String> {
    if message.photo.is_some() {
        Some("[photo]".to_string())
    } else if message.voice.is_some() {
        Some("[voice]".to_string())
    } else if message.document.is_some() {
        Some("[document]".to_string())
    } else if message.sticker.is_some() {
        Some("[sticker]".to_string())
    } else if message.animation.is_some() {
        Some("[animation]".to_string())
    } else if message.video.is_some() {
        Some("[video]".to_string())
    } else if message.video_note.is_some() {
        Some("[video note]".to_string())
    } else if message.audio.is_some() {
        Some("[audio]".to_string())
    } else {
        message
            .dice
            .as_ref()
            .map(|dice| format!("[dice {}]", dice.emoji))
    }
}

fn truncate_chars(text: &str, max: usize) -> String {
    let mut chars = text.chars();
    let head: String = chars.by_ref().take(max).collect();
    if chars.next().is_some() {
        format!("{head}…")
    } else {
        head
    }
}

fn build_parts(message: &Message) -> Vec<Part> {
    let mut parts = Vec::new();
    let caption = message.caption.clone();

    if let Some(text) = &message.text {
        parts.push(Part::Text {
            text: text.clone(),
            entities: map_entities(message.entities.as_deref().unwrap_or(&[])),
        });
    }

    if let Some(photos) = &message.photo
        && let Some(largest) = photos.iter().max_by_key(|photo| photo.width * photo.height)
    {
        parts.push(Part::Photo {
            form: crate::event::MediaForm::Still,
            media: Media::new(
                MediaHandle(largest.file_id.clone()),
                MediaHandle(largest.file_unique_id.clone()),
                Some("image/jpeg".to_string()),
            ),
            caption: caption.clone(),
        });
    }

    if let Some(voice) = &message.voice {
        parts.push(Part::Voice {
            media: Media::new(
                MediaHandle(voice.file_id.clone()),
                MediaHandle(voice.file_unique_id.clone()),
                voice.mime_type.clone(),
            ),
            duration_s: Some(voice.duration.max(0) as u32),
            caption: caption.clone(),
        });
    }

    if let Some(document) = &message.document {
        parts.push(Part::Document {
            media: Media::new(
                MediaHandle(document.file_id.clone()),
                MediaHandle(document.file_unique_id.clone()),
                document.mime_type.clone(),
            ),
            file_name: document.file_name.clone(),
            caption: caption.clone(),
        });
    }

    if let Some(sticker) = &message.sticker {
        // A sticker is a static webp, an animated `.tgs`, or a video `.webm`.
        let (mime, form) = if sticker.is_video {
            ("video/webm", crate::event::MediaForm::Motion)
        } else if sticker.is_animated {
            ("application/x-tgsticker", crate::event::MediaForm::Animated)
        } else {
            ("image/webp", crate::event::MediaForm::Still)
        };

        parts.push(Part::Sticker {
            form,
            origin: crate::event::StickerOrigin::Set,
            label: sticker.set_name.clone(),
            emoji: sticker.emoji.clone(),
            media: Media::new(
                MediaHandle(sticker.file_id.clone()),
                MediaHandle(sticker.file_unique_id.clone()),
                Some(mime.to_string()),
            ),
        });
    }

    if let Some(animation) = &message.animation {
        parts.push(Part::Animation {
            media: Media::new(
                MediaHandle(animation.file_id.clone()),
                MediaHandle(animation.file_unique_id.clone()),
                animation
                    .mime_type
                    .clone()
                    .or_else(|| Some("video/mp4".to_string())),
            ),
            caption: caption.clone(),
        });
    }

    if let Some(video) = &message.video {
        parts.push(Part::Video {
            media: Media::new(
                MediaHandle(video.file_id.clone()),
                MediaHandle(video.file_unique_id.clone()),
                video
                    .mime_type
                    .clone()
                    .or_else(|| Some("video/mp4".to_string())),
            ),
            note: false,
            caption: caption.clone(),
        });
    }

    if let Some(video_note) = &message.video_note {
        parts.push(Part::Video {
            media: Media::new(
                MediaHandle(video_note.file_id.clone()),
                MediaHandle(video_note.file_unique_id.clone()),
                Some("video/mp4".to_string()),
            ),
            note: true,
            caption: None,
        });
    }

    if let Some(audio) = &message.audio {
        parts.push(Part::Audio {
            media: Media::new(
                MediaHandle(audio.file_id.clone()),
                MediaHandle(audio.file_unique_id.clone()),
                audio.mime_type.clone(),
            ),
            title: audio.title.clone(),
            performer: audio.performer.clone(),
        });
    }

    parts
}

fn map_entities(entities: &[MessageEntity]) -> Vec<Entity> {
    entities
        .iter()
        .map(|entity| Entity {
            kind: entity_kind(&entity.kind),
            offset: entity.offset.max(0) as usize,
            length: entity.length.max(0) as usize,
        })
        .collect()
}

fn entity_kind(kind: &str) -> EntityKind {
    match kind {
        "bold" => EntityKind::Bold,
        "italic" => EntityKind::Italic,
        "code" => EntityKind::Code,
        "pre" => EntityKind::Pre,
        "text_link" | "url" => EntityKind::Link,
        "mention" | "text_mention" => EntityKind::Mention,
        other => EntityKind::Other(other.to_string()),
    }
}

fn map_mentions(message: &Message, account: &str, bot: &BotRef) -> Vec<Mention> {
    let entities = message.entities.as_deref().unwrap_or(&[]);
    let text = message.text.as_deref();

    entities
        .iter()
        .filter_map(|entity| match entity.kind.as_str() {
            "text_mention" => {
                let user = entity.user.as_ref()?;
                let platform_id = user.id.to_string();

                Some(Mention {
                    actor: Some(member_ref(Channel::Telegram, account, &platform_id)),
                    platform_id: Some(platform_id.clone()),
                    username: user.username.clone(),
                    name: display_name(user),
                    is_bot: user.is_bot,
                    is_self: is_the_bot(Some(&platform_id), user.username.as_deref(), bot),
                })
            }
            "mention" => {
                // A bare `@username` carries no user object, so the ref is keyed
                // by the username and `platform_id` stays unknown.
                let username = mention_username(text?, entity)?;

                Some(Mention {
                    actor: None,
                    platform_id: None,
                    username: Some(username.to_string()),
                    name: username.to_string(),
                    is_bot: false,
                    is_self: is_the_bot(None, Some(username), bot),
                })
            }
            _ => None,
        })
        .collect()
}

fn is_the_bot(platform_id: Option<&str>, username: Option<&str>, bot: &BotRef) -> bool {
    platform_id == Some(bot.platform_id.as_str())
        || (username.is_some() && username == bot.username.as_deref())
}

/// Extract the `@username` behind a plain `mention` entity. Telegram measures
/// entity offsets and lengths in **UTF-16 code units**, so slicing by byte or
/// char would split non-BMP characters; `utf16_to_byte` maps the bounds and
/// `None` is returned when they do not land on character boundaries.
fn mention_username<'a>(text: &'a str, entity: &MessageEntity) -> Option<&'a str> {
    let start = utf16_to_byte(text, entity.offset.max(0) as usize)?;
    let end = utf16_to_byte(
        text,
        entity.offset.saturating_add(entity.length).max(0) as usize,
    )
    .unwrap_or(text.len());

    text.get(start..end)?.strip_prefix('@')
}

fn utf16_to_byte(text: &str, target: usize) -> Option<usize> {
    let mut units = 0;

    for (byte_idx, ch) in text.char_indices() {
        if units == target {
            return Some(byte_idx);
        }
        units += ch.len_utf16();
        if units > target {
            return None;
        }
    }

    (units == target).then_some(text.len())
}

fn display_name(user: &User) -> String {
    match (&user.first_name, &user.last_name) {
        (Some(first), Some(last)) => format!("{first} {last}"),
        (Some(first), None) => first.clone(),
        (None, Some(last)) => last.clone(),
        (None, None) => user
            .username
            .clone()
            .unwrap_or_else(|| format!("user {}", user.id)),
    }
}

#[derive(Debug, Deserialize)]
struct Update {
    update_id: i64,
    message: Option<Message>,
    edited_message: Option<Message>,
    channel_post: Option<Message>,
    edited_channel_post: Option<Message>,
}

#[derive(Debug, Deserialize)]
struct Message {
    message_id: i64,
    from: Option<User>,
    sender_chat: Option<Chat>,
    date: i64,
    edit_date: Option<i64>,
    chat: Chat,
    text: Option<String>,
    caption: Option<String>,
    entities: Option<Vec<MessageEntity>>,
    reply_to_message: Option<Box<Message>>,
    /// Forum topic id; set on the topic's messages in a supergroup.
    message_thread_id: Option<i64>,
    /// Telegram marks a message that belongs to a forum topic. A plain reply in
    /// a chat without topics does not count, even though it also fills
    /// `message_thread_id` with the id of the message it answers.
    is_topic_message: Option<bool>,
    external_reply: Option<ExternalReplyInfo>,
    quote: Option<TextQuote>,
    photo: Option<Vec<PhotoSize>>,
    voice: Option<Voice>,
    document: Option<Document>,
    sticker: Option<Sticker>,
    animation: Option<Animation>,
    video: Option<Video>,
    video_note: Option<VideoNote>,
    audio: Option<Audio>,
    dice: Option<Dice>,
    new_chat_members: Option<Vec<User>>,
    left_chat_member: Option<User>,
    new_chat_title: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Chat {
    id: i64,
    #[serde(rename = "type")]
    kind: String,
    title: Option<String>,
    /// Supergroups with topics enabled. Without it every message in the chat is
    /// one conversation, replies included.
    is_forum: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct User {
    id: i64,
    #[serde(default)]
    is_bot: bool,
    first_name: Option<String>,
    last_name: Option<String>,
    username: Option<String>,
}

#[derive(Debug, Deserialize)]
struct MessageEntity {
    #[serde(rename = "type")]
    kind: String,
    offset: i64,
    length: i64,
    user: Option<User>,
}

#[derive(Debug, Deserialize)]
struct PhotoSize {
    file_id: String,
    #[serde(default)]
    file_unique_id: String,
    width: i64,
    height: i64,
}

#[derive(Debug, Deserialize)]
struct Voice {
    file_id: String,
    #[serde(default)]
    file_unique_id: String,
    duration: i64,
    mime_type: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Document {
    file_id: String,
    #[serde(default)]
    file_unique_id: String,
    file_name: Option<String>,
    mime_type: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Sticker {
    file_id: String,
    #[serde(default)]
    file_unique_id: String,
    #[serde(default)]
    is_animated: bool,
    #[serde(default)]
    is_video: bool,
    /// The emoji this sticker stands for, as the set author tagged it.
    emoji: Option<String>,
    /// The sticker set it belongs to; `getStickerSet` expands it.
    set_name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Animation {
    file_id: String,
    #[serde(default)]
    file_unique_id: String,
    mime_type: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Video {
    file_id: String,
    #[serde(default)]
    file_unique_id: String,
    mime_type: Option<String>,
}

#[derive(Debug, Deserialize)]
struct VideoNote {
    file_id: String,
    #[serde(default)]
    file_unique_id: String,
}

#[derive(Debug, Deserialize)]
struct Audio {
    file_id: String,
    #[serde(default)]
    file_unique_id: String,
    performer: Option<String>,
    title: Option<String>,
    mime_type: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Dice {
    emoji: String,
}

#[derive(Debug, Deserialize)]
struct TextQuote {
    text: String,
}

/// A reply to a message from another chat (or a forum topic): the origin, the
/// original chat when exposed, and maybe the original message id. The quoted
/// text is not included.
#[derive(Debug, Deserialize)]
struct ExternalReplyInfo {
    origin: MessageOrigin,
    chat: Option<Chat>,
    message_id: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum MessageOrigin {
    User { sender_user: User },
    HiddenUser { sender_user_name: String },
    Chat { sender_chat: Chat },
    Channel { chat: Chat },
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::event::ActorRef;

    const BOT_ID: i64 = 424242;
    const BOT_USERNAME: &str = "weftic_bot";

    fn bot_me() -> BotMe {
        BotMe {
            id: BOT_ID,
            username: Some(BOT_USERNAME.to_string()),
            ..Default::default()
        }
    }

    fn bot_ref() -> BotRef {
        BotRef {
            actor: member_ref(Channel::Telegram, "default", &BOT_ID.to_string()),
            platform_id: BOT_ID.to_string(),
            username: Some(BOT_USERNAME.to_string()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn expected(
        kind: PlatformKind,
        target: DeliveryTarget,
        sender_id: &str,
        sender_name: &str,
        date_ms: i64,
        edit_ms: Option<i64>,
        reply_to: Option<ReplyRef>,
        message_id: &str,
        parts: Vec<Part>,
        dedup_id: &str,
        raw: Value,
    ) -> Event {
        Event {
            delivery: Delivery::Durable,
            origin: EventOrigin::Platform(Box::new(PlatformEvent {
                kind,
                target,
                envelope: Envelope {
                    sender: member_ref(Channel::Telegram, "default", sender_id),
                    sender_platform_id: sender_id.to_string(),
                    sender_name: Some(sender_name.to_string()),
                    sender_is_bot: false,
                    bot: Some(bot_ref()),
                    date: Timestamp::from_millis(date_ms),
                    edit_date: edit_ms.map(Timestamp::from_millis),
                    reply_to,
                    external_reply: None,
                    quote: None,
                    forward: None,
                    mentions: vec![],
                    reply_markup: None,
                },
                parts,
                message_id: Some(message_id.to_string()),
                platform_ref: None,
                quote_ref: None,
                thread: None,
                dedup: Some(DedupKey {
                    platform: Channel::Telegram,
                    platform_event_id: dedup_id.to_string(),
                }),
                raw: Some(raw),
            })),
        }
    }

    fn adapter() -> TelegramAdapter {
        TelegramAdapter::new("default", &bot_me())
    }

    #[test]
    fn private_text_message_maps_to_a_direct_event() {
        let payload = json!({
            "update_id": 100,
            "message": {
                "message_id": 5,
                "from": {"id": 123456, "is_bot": false, "first_name": "Ali", "last_name": "Reza", "username": "ali"},
                "date": 1_700_000_000,
                "chat": {"id": 123456, "type": "private", "first_name": "Ali"},
                "text": "hello world",
                "entities": [{"type": "bold", "offset": 0, "length": 5}]
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload.clone());

        let events = adapter().normalize(&raw).unwrap();

        assert_eq!(
            events,
            vec![expected(
                PlatformKind::Message,
                DeliveryTarget::direct(Channel::Telegram, "default", "123456"),
                "123456",
                "Ali Reza",
                1_700_000_000_000,
                None,
                None,
                "5",
                vec![Part::Text {
                    text: "hello world".to_string(),
                    entities: vec![Entity {
                        kind: EntityKind::Bold,
                        offset: 0,
                        length: 5,
                    }],
                }],
                "100",
                payload,
            )]
        );
    }

    #[test]
    fn supergroup_message_maps_to_a_group_event() {
        let payload = json!({
            "update_id": 101,
            "message": {
                "message_id": 6,
                "from": {"id": 42, "is_bot": false, "first_name": "Bob"},
                "date": 1_700_000_100,
                "chat": {"id": -1001234567890i64, "type": "supergroup", "title": "Dev"},
                "text": "hi all"
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload.clone());

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(
            platform.target,
            DeliveryTarget::group(Channel::Telegram, "default", "-1001234567890")
        );
        assert_eq!(
            platform.envelope.date,
            Timestamp::from_millis(1_700_000_100_000)
        );
        assert_eq!(platform.envelope.sender_name.as_deref(), Some("Bob"));
    }

    #[test]
    fn edited_message_maps_to_an_edited_event_with_edit_date() {
        let payload = json!({
            "update_id": 102,
            "edited_message": {
                "message_id": 7,
                "from": {"id": 9, "is_bot": false, "first_name": "Cara"},
                "date": 1_700_000_200,
                "edit_date": 1_700_000_500,
                "chat": {"id": 9, "type": "private", "first_name": "Cara"},
                "text": "fixed"
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload.clone());

        let events = adapter().normalize(&raw).unwrap();

        assert_eq!(
            events,
            vec![expected(
                PlatformKind::EditedMessage,
                DeliveryTarget::direct(Channel::Telegram, "default", "9"),
                "9",
                "Cara",
                1_700_000_200_000,
                Some(1_700_000_500_000),
                None,
                "7",
                vec![Part::Text {
                    text: "fixed".to_string(),
                    entities: vec![],
                }],
                "102",
                payload,
            )]
        );
    }

    #[test]
    fn a_bot_sender_is_marked_as_a_bot() {
        let payload = json!({
            "update_id": 104,
            "message": {
                "message_id": 8,
                "from": {"id": 424242, "is_bot": true, "first_name": "Deploy"},
                "date": 1_700_000_300,
                "chat": {"id": 9, "type": "private", "first_name": "Cara"},
                "text": "deploy finished"
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert!(platform.envelope.sender_is_bot);
        assert_eq!(
            platform
                .envelope
                .bot
                .as_ref()
                .map(|bot| bot.platform_id.as_str()),
            Some("424242")
        );
    }

    #[test]
    fn photo_message_uses_the_largest_size_and_keeps_the_caption() {
        let payload = json!({
            "update_id": 103,
            "message": {
                "message_id": 8,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_000_300,
                "chat": {"id": 5, "type": "private", "first_name": "Dee"},
                "caption": "look",
                "photo": [
                    {"file_id": "small", "file_unique_id": "small-u", "width": 90, "height": 60},
                    {"file_id": "large", "file_unique_id": "large-u", "width": 1280, "height": 720}
                ]
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload.clone());

        let events = adapter().normalize(&raw).unwrap();

        assert_eq!(
            events,
            vec![expected(
                PlatformKind::Message,
                DeliveryTarget::direct(Channel::Telegram, "default", "5"),
                "5",
                "Dee",
                1_700_000_300_000,
                None,
                None,
                "8",
                vec![Part::Photo {
                    form: crate::event::MediaForm::Still,
                    media: Media::new(
                        MediaHandle("large".to_string()),
                        MediaHandle("large-u".to_string()),
                        Some("image/jpeg".to_string()),
                    ),
                    caption: Some("look".to_string()),
                }],
                "103",
                payload,
            )]
        );
    }

    #[test]
    fn a_sticker_carries_its_kind_emoji_and_set() {
        let cases = [
            (None, "image/webp", crate::event::MediaForm::Still),
            (
                Some("is_animated"),
                "application/x-tgsticker",
                crate::event::MediaForm::Animated,
            ),
            (
                Some("is_video"),
                "video/webm",
                crate::event::MediaForm::Motion,
            ),
        ];

        for (flag, expected_mime, expected_form) in cases {
            let mut sticker = json!({
                "file_id": "s",
                "emoji": "😀",
                "set_name": "TestSet",
            });
            if let Some(flag) = flag {
                sticker[flag] = json!(true);
            }

            let payload = json!({
                "update_id": 104,
                "message": {
                    "message_id": 9,
                    "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                    "date": 1_700_000_400,
                    "chat": {"id": 5, "type": "private", "first_name": "Dee"},
                    "sticker": sticker
                }
            });
            let raw = RawUpdate::new(Channel::Telegram, payload);

            let events = adapter().normalize(&raw).unwrap();
            let EventOrigin::Platform(platform) = &events[0].origin else {
                panic!("expected a platform event");
            };
            let Part::Sticker {
                media,
                form,
                origin,
                label,
                emoji,
            } = &platform.parts[0]
            else {
                panic!("expected a sticker part");
            };

            assert_eq!(media.mime.as_deref(), Some(expected_mime));
            assert_eq!(*form, expected_form);
            assert_eq!(*origin, crate::event::StickerOrigin::Set);
            assert_eq!(label.as_deref(), Some("TestSet"));
            assert_eq!(emoji.as_deref(), Some("😀"));
        }
    }

    #[test]
    fn animation_video_notes_and_audio_become_media_parts() {
        let payload = json!({
            "update_id": 105,
            "message": {
                "message_id": 10,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_000_500,
                "chat": {"id": 5, "type": "private", "first_name": "Dee"},
                "animation": {"file_id": "an", "file_unique_id": "an-u"},
                "video": {"file_id": "v", "file_unique_id": "v-u", "mime_type": "video/quicktime"},
                "video_note": {"file_id": "vn", "file_unique_id": "vn-u"},
                "audio": {"file_id": "au", "file_unique_id": "au-u", "title": "Song", "performer": "Band"}
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        // A GIF lands in `animation` (a silent mp4 the server produced), so it
        // is playable media rather than a sticker.
        let Part::Animation { media, caption } = &platform.parts[0] else {
            panic!("expected an animation, got {:?}", platform.parts[0]);
        };
        assert_eq!(media.mime.as_deref(), Some("video/mp4"));
        assert_eq!(*caption, None);

        let Part::Video { media, note, .. } = &platform.parts[1] else {
            panic!("expected a video, got {:?}", platform.parts[1]);
        };
        assert_eq!(media.mime.as_deref(), Some("video/quicktime"));
        assert!(!*note);

        let Part::Video { media, note, .. } = &platform.parts[2] else {
            panic!("expected a video note, got {:?}", platform.parts[2]);
        };
        assert_eq!(media.mime.as_deref(), Some("video/mp4"));
        assert!(*note);

        let Part::Audio {
            media,
            title,
            performer,
        } = &platform.parts[3]
        else {
            panic!("expected an audio, got {:?}", platform.parts[3]);
        };
        assert_eq!(media.mime, None);
        assert_eq!(title.as_deref(), Some("Song"));
        assert_eq!(performer.as_deref(), Some("Band"));
    }
    #[test]
    fn reply_message_is_recorded_as_a_structured_reference() {
        let payload = json!({
            "update_id": 104,
            "message": {
                "message_id": 9,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_000_400,
                "chat": {"id": 5, "type": "private", "first_name": "Dee"},
                "text": "answering",
                "reply_to_message": {
                    "message_id": 3,
                    "from": {"id": 7, "is_bot": false, "first_name": "Quinn"},
                    "date": 1_700_000_000,
                    "chat": {"id": 5, "type": "private"},
                    "text": "question"
                }
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload.clone());

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(
            platform.envelope.reply_to,
            Some(ReplyRef {
                message_id: "3".to_string(),
                sender: member_ref(Channel::Telegram, "default", "7"),
                sender_name: "Quinn".to_string(),
                sender_platform_id: "7".to_string(),
                snippet: Some("question".to_string()),
            })
        );
    }

    #[test]
    fn a_forum_topic_is_recorded_as_a_thread_hint() {
        let payload = json!({
            "update_id": 150,
            "message": {
                "message_id": 30,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_000_400,
                "chat": {
                    "id": -100,
                    "type": "supergroup",
                    "title": "dev",
                    "is_forum": true
                },
                "message_thread_id": 42,
                "is_topic_message": true,
                "text": "in topic"
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(
            platform.thread,
            Some(crate::thread::ThreadHint {
                topic: Some("42".to_string()),
            })
        );
    }

    #[test]
    fn a_plain_group_reply_stays_in_the_chat_thread() {
        let payload = json!({
            "update_id": 151,
            "message": {
                "message_id": 31,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_000_400,
                "chat": {"id": -100, "type": "supergroup", "title": "dev"},
                "text": "answering in the group",
                "reply_to_message": {
                    "message_id": 7,
                    "from": {"id": 7, "is_bot": false, "first_name": "Quinn"},
                    "date": 1_700_000_000,
                    "chat": {"id": -100, "type": "supergroup"},
                    "text": "question"
                }
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert!(platform.thread.is_none(), "thread: {:?}", platform.thread);
    }

    #[test]
    fn a_direct_chat_carries_no_thread_hint() {
        let payload = json!({
            "update_id": 152,
            "message": {
                "message_id": 32,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_000_400,
                "chat": {"id": 5, "type": "private", "first_name": "Dee"},
                "text": "direct"
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert!(platform.thread.is_none());
    }

    #[test]
    fn quote_reply_captures_the_quoted_fragment() {
        let payload = json!({
            "update_id": 116,
            "message": {
                "message_id": 22,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_001_500,
                "chat": {"id": 5, "type": "private", "first_name": "Dee"},
                "text": "answering",
                "reply_to_message": {
                    "message_id": 3,
                    "from": {"id": 7, "is_bot": false, "first_name": "Quinn"},
                    "date": 1_700_000_000,
                    "chat": {"id": 5, "type": "private"},
                    "text": "the original question"
                },
                "quote": {
                    "text": "original question",
                    "entities": [],
                    "position": 4,
                    "is_manual": true
                }
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload.clone());

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(
            platform.envelope.quote,
            Some(Quote {
                text: "original question".to_string(),
            })
        );
    }

    #[test]
    fn a_message_without_a_quote_carries_none() {
        let payload = json!({
            "update_id": 117,
            "message": {
                "message_id": 23,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_001_600,
                "chat": {"id": 5, "type": "private", "first_name": "Dee"},
                "text": "plain"
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(platform.envelope.quote, None);
    }

    #[test]
    fn external_reply_from_another_chat_becomes_an_external_reply() {
        let payload = json!({
            "update_id": 118,
            "message": {
                "message_id": 24,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_001_700,
                "chat": {"id": 5, "type": "private", "first_name": "Dee"},
                "text": "answering elsewhere",
                "external_reply": {
                    "origin": {
                        "type": "channel",
                        "date": 1_700_000_000,
                        "chat": {"id": -100999, "type": "channel", "title": "News"},
                        "message_id": 55
                    },
                    "chat": {"id": -100999, "type": "channel", "title": "News"},
                    "message_id": 55
                }
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(platform.envelope.reply_to, None);
        assert_eq!(
            platform.envelope.external_reply,
            Some(ExternalReply {
                message_id: Some("55".to_string()),
                chat_id: Some("-100999".to_string()),
                origin: ReplyOrigin::Channel(ReplyPeer {
                    actor: member_ref(Channel::Telegram, "default", "-100999"),
                    platform_id: "-100999".to_string(),
                    name: "News".to_string(),
                }),
            })
        );
    }

    #[test]
    fn external_reply_from_a_hidden_user_keeps_the_origin_without_an_id() {
        let payload = json!({
            "update_id": 119,
            "message": {
                "message_id": 25,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_001_800,
                "chat": {"id": 5, "type": "private", "first_name": "Dee"},
                "text": "answering",
                "external_reply": {
                    "origin": {
                        "type": "hidden_user",
                        "date": 1_700_000_000,
                        "sender_user_name": "Anonymous"
                    }
                }
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(
            platform.envelope.external_reply,
            Some(ExternalReply {
                message_id: None,
                chat_id: None,
                origin: ReplyOrigin::HiddenUser {
                    name: "Anonymous".to_string(),
                },
            })
        );
    }

    #[test]
    fn a_long_quote_is_truncated_like_the_reply_snippet() {
        let long = "q".repeat(REPLY_SNIPPET_MAX_CHARS + 10);
        let payload = json!({
            "update_id": 120,
            "message": {
                "message_id": 26,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_001_900,
                "chat": {"id": 5, "type": "private", "first_name": "Dee"},
                "text": "answering",
                "reply_to_message": {
                    "message_id": 3,
                    "from": {"id": 7, "is_bot": false, "first_name": "Quinn"},
                    "date": 1_700_000_000,
                    "chat": {"id": 5, "type": "private"},
                    "text": "the original question"
                },
                "quote": { "text": long }
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(
            platform.envelope.quote,
            Some(Quote {
                text: format!("{}…", "q".repeat(REPLY_SNIPPET_MAX_CHARS)),
            })
        );
    }

    #[test]
    fn a_quote_without_a_resolvable_reply_is_dropped() {
        let payload = json!({
            "update_id": 121,
            "message": {
                "message_id": 27,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_002_000,
                "chat": {"id": 5, "type": "private", "first_name": "Dee"},
                "text": "answering",
                "reply_to_message": {
                    "message_id": 3,
                    "date": 1_700_000_000,
                    "chat": {"id": 5, "type": "private"},
                    "text": "question"
                },
                "quote": { "text": "question" }
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(platform.envelope.reply_to, None);
        assert_eq!(platform.envelope.quote, None);
    }

    #[test]
    fn reply_without_a_resolvable_sender_degrades_to_no_reference() {
        let payload = json!({
            "update_id": 109,
            "message": {
                "message_id": 13,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_000_800,
                "chat": {"id": 5, "type": "private", "first_name": "Dee"},
                "text": "answering",
                "reply_to_message": {
                    "message_id": 3,
                    "date": 1_700_000_000,
                    "chat": {"id": 5, "type": "private"},
                    "text": "question"
                }
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload.clone());

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(platform.envelope.reply_to, None);
    }

    #[test]
    fn reply_snippet_uses_a_placeholder_for_media_without_text() {
        let replied: Message = serde_json::from_value(json!({
            "message_id": 1,
            "date": 0,
            "chat": {"id": 1, "type": "private"},
            "photo": [{"file_id": "f", "width": 1, "height": 1}]
        }))
        .unwrap();

        assert_eq!(reply_snippet(&replied), Some("[photo]".to_string()));
    }

    #[test]
    fn reply_snippet_keeps_the_whole_quoted_text() {
        let long = "a".repeat(REPLY_SNIPPET_MAX_CHARS + 10);
        let replied: Message = serde_json::from_value(json!({
            "message_id": 1,
            "date": 0,
            "chat": {"id": 1, "type": "private"},
            "text": long
        }))
        .unwrap();

        assert_eq!(reply_snippet(&replied), Some(long));
    }

    #[test]
    fn member_joined_is_a_service_event_without_parts() {
        let payload = json!({
            "update_id": 105,
            "message": {
                "message_id": 10,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_000_500,
                "chat": {"id": -1001234567890i64, "type": "supergroup", "title": "Dev"},
                "new_chat_members": [{"id": 77, "is_bot": false, "first_name": "Eve"}]
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload.clone());

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(
            platform.kind,
            PlatformKind::Service(ServiceKind::MemberJoined)
        );
        assert_eq!(platform.parts, vec![]);
    }

    #[test]
    fn text_mention_entity_becomes_a_mention_and_is_kept_out_of_prompts_as_ref() {
        let payload = json!({
            "update_id": 106,
            "message": {
                "message_id": 11,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_000_600,
                "chat": {"id": 5, "type": "private", "first_name": "Dee"},
                "text": "hi @bot",
                "entities": [
                    {"type": "text_mention", "offset": 3, "length": 4,
                     "user": {"id": 999, "is_bot": true, "first_name": "Bot"}}
                ]
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload.clone());

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(
            platform.envelope.mentions,
            vec![Mention {
                actor: Some(ActorRef::new("member_0cfb80403eaf3ae6")),
                platform_id: Some("999".to_string()),
                username: None,
                name: "Bot".to_string(),
                is_bot: true,
                is_self: false,
            }]
        );
    }

    #[test]
    fn the_event_carries_the_bot_identity() {
        let payload = json!({
            "update_id": 111,
            "message": {
                "message_id": 15,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_001_000,
                "chat": {"id": 5, "type": "private", "first_name": "Dee"},
                "text": "hello"
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(platform.envelope.bot, Some(bot_ref()));
    }

    #[test]
    fn the_event_carries_its_own_message_id() {
        let payload = json!({
            "update_id": 115,
            "message": {
                "message_id": 21,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_001_400,
                "chat": {"id": 5, "type": "private", "first_name": "Dee"},
                "text": "hello"
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        // The message id is its own fact, distinct from the update id in `dedup`.
        assert_eq!(platform.message_id.as_deref(), Some("21"));
        assert_eq!(
            platform
                .dedup
                .as_ref()
                .map(|dedup| dedup.platform_event_id.as_str()),
            Some("115")
        );
    }

    #[test]
    fn mentioning_the_bot_marks_the_mention_as_self() {
        let payload = json!({
            "update_id": 110,
            "message": {
                "message_id": 14,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_000_900,
                "chat": {"id": -1001234567890i64, "type": "supergroup", "title": "Dev"},
                "text": "@weftic_bot hi",
                "entities": [
                    {"type": "text_mention", "offset": 0, "length": 11,
                     "user": {"id": 424242, "is_bot": true, "first_name": "Weftic", "username": "weftic_bot"}}
                ]
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        let mention = &platform.envelope.mentions[0];
        assert_eq!(mention.platform_id.as_deref(), Some("424242"));
        assert_eq!(mention.username.as_deref(), Some("weftic_bot"));
        assert!(mention.is_self);
    }

    #[test]
    fn a_plain_username_mention_is_captured_and_the_bot_is_marked_self() {
        let payload = json!({
            "update_id": 112,
            "message": {
                "message_id": 16,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_001_100,
                "chat": {"id": -1001234567890i64, "type": "supergroup", "title": "Dev"},
                "text": "hey @weftic_bot please",
                "entities": [{"type": "mention", "offset": 4, "length": 11}]
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(
            platform.envelope.mentions,
            vec![Mention {
                actor: None,
                platform_id: None,
                username: Some("weftic_bot".to_string()),
                name: "weftic_bot".to_string(),
                is_bot: false,
                is_self: true,
            }]
        );
    }

    #[test]
    fn a_plain_username_mention_of_someone_else_is_not_self() {
        let payload = json!({
            "update_id": 113,
            "message": {
                "message_id": 17,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_001_200,
                "chat": {"id": -1001234567890i64, "type": "supergroup", "title": "Dev"},
                "text": "cc @alice",
                "entities": [{"type": "mention", "offset": 3, "length": 6}]
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        let mention = &platform.envelope.mentions[0];
        assert_eq!(mention.username.as_deref(), Some("alice"));
        assert_eq!(mention.platform_id, None);
        assert!(!mention.is_self);
    }

    #[test]
    fn mention_offsets_are_utf16_code_units() {
        // The emoji is one char but two UTF-16 code units, so `@weftic_bot`
        // starts at code unit 3 — not at byte / char offset 2.
        let payload = json!({
            "update_id": 114,
            "message": {
                "message_id": 18,
                "from": {"id": 5, "is_bot": false, "first_name": "Dee"},
                "date": 1_700_001_300,
                "chat": {"id": -1001234567890i64, "type": "supergroup", "title": "Dev"},
                "text": "\u{1F44D} @weftic_bot",
                "entities": [{"type": "mention", "offset": 3, "length": 11}]
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let events = adapter().normalize(&raw).unwrap();

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(
            platform.envelope.mentions[0].username.as_deref(),
            Some("weftic_bot")
        );
        assert!(platform.envelope.mentions[0].is_self);
    }

    #[test]
    fn a_message_without_a_sender_is_rejected() {
        let payload = json!({
            "update_id": 107,
            "message": {
                "message_id": 12,
                "date": 1_700_000_700,
                "chat": {"id": 1, "type": "private"},
                "text": "who am i"
            }
        });
        let raw = RawUpdate::new(Channel::Telegram, payload);

        let error = adapter().normalize(&raw).unwrap_err();

        assert_eq!(
            error,
            AdapterError::MissingField {
                field: "message.from".to_string(),
            }
        );
    }

    #[test]
    fn an_update_without_a_message_is_dropped() {
        let raw = RawUpdate::new(
            Channel::Telegram,
            json!({"update_id": 108, "poll": {"id": "1", "question": "?"}}),
        );

        let events = adapter().normalize(&raw).unwrap();

        assert!(events.is_empty());
    }

    #[test]
    fn a_non_object_payload_is_malformed() {
        let raw = RawUpdate::new(Channel::Telegram, json!("not an update"));

        let error = adapter().normalize(&raw).unwrap_err();

        let AdapterError::Malformed { reason } = error else {
            panic!("expected a malformed adapter error");
        };
        assert_eq!(
            reason,
            "invalid type: string \"not an update\", expected struct Update"
        );
    }
}
