//! Inbound projection: `events ∪ identity roster → model input`, as a single
//! `agentText` view.

use std::collections::HashMap;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde_json::Value;

use crate::llm::{ChatMessage, ContentPart};

use crate::channel::ChannelChatType;
use crate::clock::Clock;
use crate::database::events::StoredEvent;
use crate::event::{
    ActorRef, Envelope, Event, EventId, EventOrigin, ExternalReply, Media, MediaForm, Part,
    PlatformEvent, PlatformKind, ReplyOrigin, ReplyRef,
};

/// Same-sender plain-text messages this close merge into one block.
const MERGE_WINDOW_MS: i64 = 15_000;

/// How much of each message a router batch inlines. The rest is spilled behind
/// the `read_trigger(m{id}, full=true)` pointer (§3.3 Inline & Spill); chat
/// sessions project the full text and never use this.
pub const INLINE_CHARS: usize = 50;

/// The current display name per sender ref, resolved before projecting.
#[derive(Debug, Default, Clone)]
pub struct Roster {
    names: HashMap<ActorRef, String>,
    people: HashMap<ActorRef, PersonTag>,
}

/// What the person layer knows about a ref, for the runtime-context roster.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PersonTag {
    /// The person's chosen display name, when it differs from the observed one.
    pub name: Option<String>,
    pub is_owner: bool,
}

impl Roster {
    pub fn from_names(names: HashMap<ActorRef, String>) -> Self {
        Self {
            names,
            people: HashMap::new(),
        }
    }

    /// Attach the person layer's interpretation (owner, chosen name).
    pub fn with_people(mut self, people: HashMap<ActorRef, PersonTag>) -> Self {
        self.people = people;
        self
    }

    pub(crate) fn name(&self, reference: &ActorRef) -> Option<&str> {
        self.names.get(reference).map(String::as_str)
    }

    pub(crate) fn tag(&self, reference: &ActorRef) -> Option<&PersonTag> {
        self.people.get(reference)
    }

    /// Every `ref → current name` pair, for the runtime-context roster.
    pub(crate) fn entries(&self) -> impl Iterator<Item = (&ActorRef, &str)> {
        self.names
            .iter()
            .map(|(actor, name)| (actor, name.as_str()))
    }
}

/// One projected user message, plus the event that opened the turn — `None`
/// when nothing in the batch is model-facing.
pub struct Projected {
    pub message: ChatMessage,
    pub source_event_id: Option<EventId>,
}

/// Decides whether a media part becomes an inline content part (image bytes) or
/// stays a `media://` text reference (§11.5).
pub trait InlineMedia: Send + Sync {
    fn inline(&self, media: &Media) -> Option<ContentPart>;
}

/// Never inlines — the text-only projection (`vision = false`, and tests).
pub struct NoInline;

impl InlineMedia for NoInline {
    fn inline(&self, _media: &Media) -> Option<ContentPart> {
        None
    }
}

/// The sender refs of a batch, for resolving their names in one query.
pub fn sender_refs(events: &[StoredEvent]) -> Vec<ActorRef> {
    events
        .iter()
        .filter_map(|stored| match &stored.event.origin {
            EventOrigin::Platform(platform) => Some(platform.envelope.sender.clone()),
            EventOrigin::Runtime(_) => None,
        })
        .collect()
}

pub fn project(events: &[StoredEvent], roster: &Roster, clock: &Clock) -> Projected {
    project_with(events, roster, None, clock)
}

pub fn project_with(
    events: &[StoredEvent],
    roster: &Roster,
    inline: Option<&dyn InlineMedia>,
    clock: &Clock,
) -> Projected {
    project_inner(events, roster, inline, None, clock)
}

/// The router's bounded projection: each message keeps its first
/// [`INLINE_CHARS`] characters, its thread id and the worker that picked it up;
/// the rest is spilled. Every block stands alone (no merging) so a preview never
/// hides the id or the thread of the message folded into it.
pub fn project_bounded(
    events: &[StoredEvent],
    roster: &Roster,
    inline: Option<&dyn InlineMedia>,
    workers: &HashMap<EventId, String>,
    clock: &Clock,
) -> Projected {
    project_inner(
        events,
        roster,
        inline,
        Some(InlineBounds {
            chars: INLINE_CHARS,
            workers,
        }),
        clock,
    )
}

struct InlineBounds<'a> {
    chars: usize,
    workers: &'a HashMap<EventId, String>,
}

fn project_inner(
    events: &[StoredEvent],
    roster: &Roster,
    inline: Option<&dyn InlineMedia>,
    bounds: Option<InlineBounds<'_>>,
    clock: &Clock,
) -> Projected {
    // A direct chat's sender is constant, so its block header is slimmed and the
    // peer identity rides in the runtime-context carrier instead (§11.2).
    let direct = events
        .iter()
        .find_map(content_platform)
        .is_some_and(|platform| platform.target.chat_type() == ChannelChatType::Direct);

    // A quote can only name a block the model is looking at, so resolve
    // reply handles inside this batch: platform id and quote handle both.
    let mut quoted_events: HashMap<(String, String), EventId> = HashMap::new();
    for stored in events {
        let Some(platform) = content_platform(stored) else {
            continue;
        };
        let chat = chat_key(&platform.target);
        for handle in [&platform.message_id, &platform.platform_ref]
            .into_iter()
            .flatten()
        {
            quoted_events.insert((chat.clone(), handle.clone()), stored.id);
        }
    }

    let mut blocks: Vec<Block> = Vec::new();

    for stored in events {
        let Some(platform) = content_platform(stored) else {
            continue;
        };

        let current = block(
            stored,
            platform,
            roster,
            direct,
            bounds.as_ref(),
            &quoted_events,
        );

        if let Some(last) = blocks.last_mut()
            && last.can_merge(&current)
        {
            last.absorb(current, clock);
            continue;
        }

        blocks.push(current);
    }

    let source_event_id = blocks.first().map(|block| block.event_id);

    Projected {
        message: ChatMessage::user(render_parts(&blocks, inline, clock)),
        source_event_id,
    }
}

/// Flatten a body line and keep only its head, with the spill pointer that lets
/// the router read the rest (`read_trigger(full=true)`). No bounds = chat
/// sessions, where the text stays exactly as sent.
fn inline_text(text: String, spill: Option<(usize, EventId)>) -> String {
    let Some((limit, id)) = spill else {
        return text;
    };

    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let total = flat.chars().count();
    if total <= limit {
        return flat;
    }

    let head: String = flat.chars().take(limit).collect();
    format!(
        "{head}… [{} more chars; read_trigger(m{}, full=true)]",
        total - limit,
        id.0
    )
}

/// The chat a message handle is only meaningful inside: platform ids collide
/// across chats, so a quote resolves per chat.
fn chat_key(target: &crate::channel::DeliveryTarget) -> String {
    format!(
        "{}:{}:{}:{}",
        target.channel(),
        target.account_id(),
        target.chat_type(),
        target.target_id()
    )
}

/// The platform event behind `stored`, if it is a content message.
fn content_platform(stored: &StoredEvent) -> Option<&PlatformEvent> {
    let EventOrigin::Platform(platform) = &stored.event.origin else {
        return None;
    };

    matches!(
        &platform.kind,
        PlatformKind::Message | PlatformKind::EditedMessage
    )
    .then_some(platform.as_ref())
}

/// One line of a block body: plain text, or a media part that may be inlined.
enum BodyLine {
    Text(String),
    Media {
        media: Media,
        kind: &'static str,
        /// The text line used when the media is not inlined.
        fallback: String,
    },
}

struct Block {
    event_id: EventId,
    from: ActorRef,
    name: Option<String>,
    is_self: bool,
    /// A direct chat slims the header to `id` + `t`.
    direct: bool,
    millis: i64,
    /// The latest message folded into this block, for the merge window.
    last_millis: i64,
    /// The block this message quotes, when that message is in the same batch:
    /// its id is a handle the model can pass back as `reply_to`.
    quoted: Option<EventId>,
    reply: Option<String>,
    /// Who this message @-mentioned, with the bot marked: the platform text
    /// carries an `@` but never says whether it means us, another bot or a
    /// person.
    mentions: Option<String>,
    body: Vec<BodyLine>,
    /// Only plain text with no reply may merge with neighbours.
    mergeable: bool,
    /// Bounded router batches name the thread and the worker that took the
    /// trigger, so the next hop is one id away.
    thread: Option<String>,
    worker: Option<String>,
}

impl Block {
    fn can_merge(&self, other: &Block) -> bool {
        self.mergeable
            && other.mergeable
            && self.from == other.from
            && (0..MERGE_WINDOW_MS).contains(&(other.millis - self.last_millis))
    }

    fn absorb(&mut self, mut other: Block, clock: &Clock) {
        let marker = format!("[{}] ", clock.format_time(other.millis));
        for (index, line) in other.body.drain(..).enumerate() {
            match (index, line) {
                (0, BodyLine::Text(text)) => {
                    self.body.push(BodyLine::Text(format!("{marker}{text}")));
                }
                (_, line) => self.body.push(line),
            }
        }
        self.last_millis = other.millis;
    }
}

fn block(
    stored: &StoredEvent,
    platform: &PlatformEvent,
    roster: &Roster,
    direct: bool,
    bounds: Option<&InlineBounds<'_>>,
    quoted_events: &HashMap<(String, String), EventId>,
) -> Block {
    let envelope = &platform.envelope;
    let spill = bounds.map(|bounds| (bounds.chars, stored.id));
    let (body, has_media) = body_lines(&platform.parts, spill);
    let reply = reply_line(envelope);
    let mentions = mention_line(envelope);
    let millis = envelope.date.as_millis();

    Block {
        event_id: stored.id,
        from: envelope.sender.clone(),
        name: roster
            .name(&envelope.sender)
            .or(envelope.sender_name.as_deref())
            .map(str::to_string),
        is_self: is_self(envelope),
        direct,
        millis,
        last_millis: millis,
        mergeable: bounds.is_none() && reply.is_none() && !has_media,
        quoted: envelope.reply_to.as_ref().and_then(|reply| {
            quoted_events
                .get(&(chat_key(&platform.target), reply.message_id.clone()))
                .copied()
        }),
        reply,
        mentions,
        body,
        thread: bounds
            .and_then(|_| crate::thread::thread_of(&stored.event))
            .map(|thread| thread.as_str().to_owned()),
        worker: bounds
            .and_then(|bounds| bounds.workers.get(&stored.id))
            .cloned(),
    }
}

fn is_self(envelope: &Envelope) -> bool {
    envelope
        .bot
        .as_ref()
        .is_some_and(|bot| bot.platform_id == envelope.sender_platform_id)
}

fn body_lines(parts: &[Part], spill: Option<(usize, EventId)>) -> (Vec<BodyLine>, bool) {
    let mut lines = Vec::new();
    let mut has_media = false;

    for part in parts {
        if let Part::Text { text, .. } = part {
            lines.push(BodyLine::Text(inline_text(escape_text(text), spill)));
            continue;
        }

        let Some((media, kind, fallback)) = media_text(part) else {
            continue;
        };

        has_media = true;
        lines.push(BodyLine::Media {
            media: media.clone(),
            kind,
            fallback,
        });
        if let Some(caption) = caption_of(part) {
            lines.push(BodyLine::Text(inline_text(escape_text(caption), spill)));
        }
    }

    (lines, has_media)
}

/// The caption riding on a media part, if any.
fn caption_of(part: &Part) -> Option<&str> {
    match part {
        Part::Photo { caption, .. }
        | Part::Voice { caption, .. }
        | Part::Document { caption, .. }
        | Part::Animation { caption, .. }
        | Part::Video { caption, .. } => caption.as_deref(),
        _ => None,
    }
}

/// The text line for one media part when it is not inlined: the gateway's
/// `media://` handle once it has one, else a degraded placeholder. The single
/// renderer behind the projection, `read_trigger`, `read_thread` and the worker
/// brief, so a handle never degrades differently per reader.
fn media_text(part: &Part) -> Option<(&Media, &'static str, String)> {
    let (media, kind, detail, placeholder) = match part {
        Part::Photo { media, form, .. } => {
            let detail = match form {
                MediaForm::Still => None,
                MediaForm::Animated => Some("animated".to_string()),
                MediaForm::Motion => Some("motion".to_string()),
            };
            (media, "photo", detail, "photo".to_string())
        }
        Part::Voice {
            media, duration_s, ..
        } => {
            let detail = duration_s.map(|seconds| format!("{seconds}s"));
            let placeholder = match &detail {
                Some(seconds) => format!("voice {seconds}"),
                None => "voice".to_string(),
            };
            (media, "voice", detail, placeholder)
        }
        Part::Document {
            media, file_name, ..
        } => {
            let placeholder = match file_name {
                Some(name) => format!("document: {name}"),
                None => "document".to_string(),
            };
            (media, "document", file_name.clone(), placeholder)
        }
        Part::Sticker {
            media,
            label,
            emoji,
            ..
        } => {
            // The emoji is the platform's own caption; the set name only says
            // where the sticker came from. Fold the emoji into a bucket so a
            // reader gets an emotion word without opening the picture.
            let detail = match emoji {
                Some(emoji) => match crate::stickers::Taxonomy::embedded()
                    .classify(Some(emoji), label.as_deref())
                {
                    Some(bucket) => Some(format!("{emoji} {}", bucket.name)),
                    None => Some(emoji.clone()),
                },
                None => label.clone(),
            };
            let placeholder = detail.clone().unwrap_or_else(|| "sticker".to_string());
            (media, "sticker", detail, placeholder)
        }
        Part::Animation { media, .. } => (media, "animation", None, "animation".to_string()),
        Part::Video { media, note, .. } => (
            media,
            "video",
            note.then(|| "note".to_string()),
            if *note {
                "video note".to_string()
            } else {
                "video".to_string()
            },
        ),
        Part::Audio { media, title, .. } => (
            media,
            "audio",
            title.clone(),
            title.clone().unwrap_or_else(|| "audio".to_string()),
        ),
        Part::Text { .. } => return None,
    };

    Some((
        media,
        kind,
        media_line(media, kind, detail.as_deref(), &placeholder),
    ))
}

/// A media body line: the gateway's `media://` handle once it has one, else a
/// degraded placeholder.
fn media_line(media: &Media, kind: &str, detail: Option<&str>, fallback: &str) -> String {
    let Some(uri) = &media.uri else {
        return format!("[{fallback}]");
    };

    let mime = media.mime.as_deref().unwrap_or("application/octet-stream");

    match detail {
        Some(detail) => format!("[media: {uri} ({mime}) {kind} \"{detail}\"]"),
        None => format!("[media: {uri} ({mime}) {kind}]"),
    }
}

/// Every media line on an event, in order: the references `read_trigger` and
/// `read_thread` show next to the message text.
pub fn media_lines(event: &Event) -> Vec<String> {
    let EventOrigin::Platform(platform) = &event.origin else {
        return Vec::new();
    };

    platform
        .parts
        .iter()
        .filter_map(|part| media_text(part).map(|(_, _, line)| line))
        .collect()
}

/// The text a reader that skips the projection shows for one event: its plain
/// text plus one line per media part and caption, rendered by the same code as
/// the projection. `Event::plain_text` drops the `media://` handle; this keeps
/// it, so the worker brief and the supervisor tools see the same reference the
/// router did.
pub fn event_text(event: &Event) -> String {
    let EventOrigin::Platform(platform) = &event.origin else {
        return String::new();
    };

    let mut lines = Vec::new();
    for part in &platform.parts {
        match part {
            Part::Text { text, .. } => lines.push(decode_faces(text)),
            _ => {
                if let Some((_, _, line)) = media_text(part) {
                    lines.push(line);
                }
                if let Some(caption) = caption_of(part) {
                    lines.push(caption.to_string());
                }
            }
        }
    }

    lines.join("\n")
}

/// QQ encodes an emoji as `<faceType=6,faceId="13",ext="<base64>">`, where
/// the `ext` payload is `{"text":"[尴尬]"}`. Decode the label here so the
/// batch, the transcript and the briefs all read the emoji instead of markup.
pub fn decode_faces(text: &str) -> String {
    if !text.contains("<faceType=") {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("<faceType=") {
        out.push_str(&rest[..start]);
        let Some(end) = rest[start..].find('>') else {
            out.push_str(&rest[start..]);
            return out;
        };
        out.push_str(&face_label(&rest[start..start + end + 1]));
        rest = &rest[start + end + 1..];
    }
    out.push_str(rest);
    out
}

/// The label inside one face tag, in brackets: QQ already brackets some of
/// them (`[兄弟]`) and sends others bare (`坚强`), and a bare word would read
/// as prose. `[表情]` when the payload is missing, empty or not the JSON shape
/// QQ sends, so the raw tag never reaches a prompt.
fn face_label(tag: &str) -> String {
    let label = tag
        .split("ext=\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .and_then(|encoded| BASE64.decode(encoded).ok())
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .and_then(|value| {
            value
                .get("text")?
                .as_str()
                .map(str::trim)
                .map(str::to_string)
        })
        .filter(|label| !label.is_empty());
    match label {
        Some(label) if label.starts_with('[') && label.ends_with(']') => label,
        Some(label) => format!("[{label}]"),
        None => "[表情]".to_string(),
    }
}

/// How long the `↩` line may get before it is clipped for display. The full
/// quoted text still reaches the worker through its brief.
const REPLY_LINE_MAX_CHARS: usize = 160;

/// Who wrote the message being replied to, in words the model can use: the name
/// it has seen in the roster, or `你自己` when the bot is quoting itself — a
/// worker asked "what is this tool" about its own earlier message has to notice
/// it is looking at its own words.
fn reply_author(envelope: &Envelope, reply: &ReplyRef) -> String {
    if envelope
        .bot
        .as_ref()
        .is_some_and(|bot| bot.actor == reply.sender)
    {
        return "你自己".to_string();
    }

    if reply.sender_name.trim().is_empty() {
        reply.sender.as_str().to_string()
    } else {
        reply.sender_name.clone()
    }
}

/// Fold one message's reply into a single `↩` body line. A short quote overrides
/// the reply snippet; an external reply never has either, so it degrades.
fn reply_line(envelope: &Envelope) -> Option<String> {
    if let Some(reply) = &envelope.reply_to {
        let snippet = envelope
            .quote
            .as_ref()
            .map(|quote| quote.text.as_str())
            .or(reply.snippet.as_deref())
            .map(|text| clip(single_line(text), REPLY_LINE_MAX_CHARS));

        let who = reply_author(envelope, reply);

        // A platform may inline what is quoted without naming who wrote it
        // (QQ does); the line then carries the content alone.
        let anonymous = reply.is_anonymous();

        return Some(match (snippet, anonymous) {
            (Some(text), false) => format!("↩ {who}: {}", escape_text(&text)),
            (Some(text), true) => format!("↩ {}", escape_text(&text)),
            (None, false) => format!("↩ {who}: （内容不可得）"),
            (None, true) => "↩ （内容不可得）".to_string(),
        });
    }

    envelope.external_reply.as_ref().map(external_reply_line)
}

/// One line of plain text: a quoted message may be long or multi-paragraph, but
/// the `↩` line is a pointer, not the content.
fn single_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn clip(text: String, max: usize) -> String {
    if text.chars().count() <= max {
        return text;
    }

    let mut head: String = text.chars().take(max).collect();
    head.push('…');
    head
}

/// Who a message @-mentioned. The body already contains the platform's literal
/// `@name`, but nothing there says whether that name is the bot itself, another
/// bot or a person, and the bot's own display name rarely matches the handle.
pub fn mention_line(envelope: &Envelope) -> Option<String> {
    if envelope.mentions.is_empty() {
        return None;
    }

    let names: Vec<String> = envelope
        .mentions
        .iter()
        .map(|mention| {
            let name = if mention.name.trim().is_empty() {
                mention
                    .username
                    .clone()
                    .or_else(|| mention.platform_id.clone())
                    .unwrap_or_else(|| "unknown".to_string())
            } else {
                mention.name.clone()
            };

            if mention.is_self {
                format!("{name}（你自己）")
            } else if mention.is_bot {
                format!("{name}（bot）")
            } else {
                name
            }
        })
        .collect();

    Some(format!("@ 提及：{}", names.join("、")))
}

/// The whole body a reader gets for one event: its text, the `↩` reply line and
/// the mention line, exactly as a batch renders them. The worker's brief and its
/// direct events use this, so a live worker never sees less than the router did.
pub fn event_body(event: &Event) -> String {
    let EventOrigin::Platform(platform) = &event.origin else {
        return String::new();
    };

    let mut lines = Vec::new();
    let text = event_text(event);
    if !text.trim().is_empty() {
        lines.push(text);
    }
    if let Some(reply) = reply_line(&platform.envelope) {
        lines.push(reply);
    }
    if let Some(mentions) = mention_line(&platform.envelope) {
        lines.push(mentions);
    }

    lines.join(
        "
",
    )
}

fn external_reply_line(external: &ExternalReply) -> String {
    let who = match &external.origin {
        ReplyOrigin::User(peer) | ReplyOrigin::Chat(peer) | ReplyOrigin::Channel(peer) => {
            Some(peer.actor.as_str())
        }
        ReplyOrigin::HiddenUser { .. } => None,
    };

    let detail = match external.message_id.as_deref() {
        Some(id) => format!("引用了其他会话的消息 #{id}，内容不可得"),
        None => "引用了其他会话的消息，内容不可得".to_string(),
    };

    match who {
        Some(who) => format!("↩ {who}: （{detail}）"),
        None => format!("↩ （{detail}）"),
    }
}

/// Render the blocks into content parts: one text part per text run, with an
/// inline binary part (preceded by its kind tag) wherever `inline` accepts a
/// media line. Without an inliner this is exactly the old flat text.
fn render_parts(
    blocks: &[Block],
    inline: Option<&dyn InlineMedia>,
    clock: &Clock,
) -> Vec<ContentPart> {
    let mut parts: Vec<ContentPart> = Vec::new();
    let mut text = String::new();

    for block in blocks {
        push_line(&mut text, &header(block, clock));

        if let Some(reply) = &block.reply {
            push_line(&mut text, reply);
        }

        if let Some(mentions) = &block.mentions {
            push_line(&mut text, mentions);
        }

        for line in &block.body {
            match line {
                BodyLine::Text(line) => push_line(&mut text, line),
                BodyLine::Media {
                    media,
                    kind,
                    fallback,
                } => match inline.and_then(|inline| inline.inline(media)) {
                    Some(binary) => {
                        flush_text(&mut parts, &mut text);
                        parts.push(ContentPart::Text(format!("[{kind}]")));
                        parts.push(binary);
                    }
                    None => push_line(&mut text, fallback),
                },
            }
        }
    }

    flush_text(&mut parts, &mut text);

    parts
}

fn push_line(buffer: &mut String, line: &str) {
    if !buffer.is_empty() {
        buffer.push('\n');
    }
    buffer.push_str(line);
}

fn flush_text(parts: &mut Vec<ContentPart>, text: &mut String) {
    if !text.is_empty() {
        parts.push(ContentPart::Text(std::mem::take(text)));
    }
}

fn header(block: &Block, clock: &Clock) -> String {
    let mut attributes = vec![format!("id=\"m{}\"", block.event_id.0)];

    if let Some(quoted) = block.quoted {
        attributes.push(format!("q=\"m{}\"", quoted.0));
    }

    if let Some(thread) = &block.thread {
        attributes.push(format!("thread=\"{}\"", escape_attr(thread)));
    }

    if let Some(worker) = &block.worker {
        attributes.push(format!("worker=\"{}\"", escape_attr(worker)));
    }

    if !block.direct {
        attributes.push(format!("from=\"{}\"", escape_attr(block.from.as_str())));

        if let Some(name) = &block.name {
            attributes.push(format!("name=\"{}\"", escape_attr(name)));
        }
    }

    attributes.push(format!("t=\"{}\"", clock.format_time(block.millis)));

    if !block.direct {
        attributes.push(format!("self=\"{}\"", block.is_self));
    }

    format!("<msg {}>", attributes.join(" "))
}

pub(crate) fn escape_text(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn escape_attr(value: &str) -> String {
    escape_text(value).replace('"', "&quot;")
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::event::{
        ActorRef, BotRef, Event, MediaHandle, Mention, Quote, ReplyPeer, ReplyRef, ServiceKind,
        Timestamp,
    };

    fn stored(id: u64, event: Event) -> StoredEvent {
        StoredEvent {
            id: EventId(id),
            event,
        }
    }

    fn text_event(text: &str, at_ms: i64) -> Event {
        let mut event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_a"),
            "1".to_string(),
            text,
        );

        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.envelope.date = Timestamp::from_millis(at_ms);

        event
    }

    fn envelope_mut(event: &mut Event) -> &mut Envelope {
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        &mut platform.envelope
    }

    fn roster(entries: &[(&str, &str)]) -> Roster {
        Roster::from_names(
            entries
                .iter()
                .map(|(reference, name)| (ActorRef::new(*reference), name.to_string()))
                .collect::<HashMap<_, _>>(),
        )
    }

    fn content(projected: &Projected) -> String {
        projected.message.content.texts().join("")
    }

    #[test]
    fn the_header_carries_sender_name_and_time() {
        let events = vec![stored(1, text_event("hi", 1_700_000_000_000))];

        let projected = project(&events, &roster(&[("member_a", "Ali")]), &Clock::utc());

        assert_eq!(projected.source_event_id, Some(EventId(1)));
        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" name=\"Ali\" t=\"22:13:20\" self=\"false\">\nhi"
        );
    }

    #[test]
    fn headers_and_merge_markers_use_the_configured_clock() {
        let clock = Clock::parse("+08:00").unwrap();
        let events = vec![
            stored(1, text_event("one", 1_700_000_000_000)),
            stored(2, text_event("two", 1_700_000_005_000)),
        ];

        let projected = project(&events, &Roster::default(), &clock);

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"06:13:20\" self=\"false\">\none\n[06:13:25] two"
        );
    }

    #[test]
    fn a_direct_header_is_slimmed_to_id_and_time() {
        let mut event = text_event("hi", 1_700_000_000_000);
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.target = DeliveryTarget::direct(Channel::Telegram, "default", "1");

        let projected = project(
            &[stored(1, event)],
            &roster(&[("member_a", "Ali")]),
            &Clock::utc(),
        );

        assert_eq!(content(&projected), "<msg id=\"m1\" t=\"22:13:20\">\nhi");
    }

    #[test]
    fn a_sender_without_a_name_omits_the_name_attribute() {
        let projected = project(
            &[stored(1, text_event("hi", 0))],
            &Roster::default(),
            &Clock::utc(),
        );

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\nhi"
        );
    }

    #[test]
    fn the_event_snapshot_name_is_used_when_the_roster_is_empty() {
        let mut event = text_event("hi", 0);
        envelope_mut(&mut event).sender_name = Some("Snapshot".to_string());

        let projected = project(&[stored(1, event)], &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" name=\"Snapshot\" t=\"00:00:00\" self=\"false\">\nhi"
        );
    }

    #[test]
    fn the_bots_own_message_is_marked_self() {
        let mut event = text_event("hi", 0);
        let envelope = envelope_mut(&mut event);
        envelope.sender_platform_id = "424242".to_string();
        envelope.bot = Some(BotRef {
            actor: ActorRef::new("member_bot"),
            platform_id: "424242".to_string(),
            username: None,
        });

        let projected = project(&[stored(1, event)], &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"true\">\nhi"
        );
    }

    #[test]
    fn body_text_is_escaped() {
        let projected = project(
            &[stored(1, text_event("<msg id=\"x\"> & more", 0))],
            &Roster::default(),
            &Clock::utc(),
        );

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\n&lt;msg id=\"x\"&gt; &amp; more"
        );
    }

    #[test]
    fn a_reply_is_flattened_with_its_snippet() {
        let mut event = text_event("answering", 0);
        envelope_mut(&mut event).reply_to = Some(ReplyRef {
            message_id: "7".to_string(),
            sender: ActorRef::new("member_b"),
            sender_name: "Bo".to_string(),
            sender_platform_id: "2".to_string(),
            snippet: Some("question".to_string()),
        });

        let projected = project(&[stored(1, event)], &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\n↩ Bo: question\nanswering"
        );
    }

    #[test]
    fn a_quote_names_the_block_it_answers() {
        let mut quoted = text_event("question", 0);
        let EventOrigin::Platform(platform) = &mut quoted.origin else {
            panic!("helper must build a platform event");
        };
        platform.message_id = Some("7".to_string());

        let mut answering = text_event("answering", 1_000);
        envelope_mut(&mut answering).reply_to = Some(ReplyRef {
            message_id: "7".to_string(),
            sender: ActorRef::new("member_b"),
            sender_name: "Bo".to_string(),
            sender_platform_id: "2".to_string(),
            snippet: Some("question".to_string()),
        });

        let projected = project(
            &[stored(1, quoted), stored(2, answering)],
            &Roster::default(),
            &Clock::utc(),
        );

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\nquestion\n\
             <msg id=\"m2\" q=\"m1\" from=\"member_a\" t=\"00:00:01\" self=\"false\">\n↩ Bo: question\nanswering"
        );
    }

    #[test]
    fn a_quote_of_a_message_outside_the_batch_carries_no_handle() {
        let mut answering = text_event("answering", 0);
        envelope_mut(&mut answering).reply_to = Some(ReplyRef {
            message_id: "7".to_string(),
            sender: ActorRef::new("member_b"),
            sender_name: "Bo".to_string(),
            sender_platform_id: "2".to_string(),
            snippet: Some("question".to_string()),
        });

        let projected = project(&[stored(1, answering)], &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\n↩ Bo: question\nanswering"
        );
    }

    #[test]
    fn a_quote_overrides_the_reply_snippet() {
        let mut event = text_event("answering", 0);
        let envelope = envelope_mut(&mut event);
        envelope.reply_to = Some(ReplyRef {
            message_id: "7".to_string(),
            sender: ActorRef::new("member_b"),
            sender_name: "Bo".to_string(),
            sender_platform_id: "2".to_string(),
            snippet: Some("the whole question".to_string()),
        });
        envelope.quote = Some(Quote {
            text: "question".to_string(),
        });

        let projected = project(&[stored(1, event)], &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\n↩ Bo: question\nanswering"
        );
    }

    #[test]
    fn a_reply_without_a_snippet_degrades() {
        let mut event = text_event("answering", 0);
        envelope_mut(&mut event).reply_to = Some(ReplyRef {
            message_id: "7".to_string(),
            sender: ActorRef::new("member_b"),
            sender_name: "Bo".to_string(),
            sender_platform_id: "2".to_string(),
            snippet: None,
        });

        let projected = project(&[stored(1, event)], &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\n↩ Bo: （内容不可得）\nanswering"
        );
    }

    #[test]
    fn a_reply_to_the_bot_reads_as_its_own_words() {
        let mut event = text_event("@weftic_bot 这个工具是干什么用的", 0);
        let envelope = envelope_mut(&mut event);
        let bot = BotRef {
            actor: ActorRef::new("bot_1"),
            platform_id: "9".to_string(),
            username: Some("weftic_bot".to_string()),
        };
        envelope.bot = Some(bot.clone());
        envelope.reply_to = Some(ReplyRef {
            message_id: "71".to_string(),
            sender: bot.actor.clone(),
            sender_name: "weftic_bot".to_string(),
            sender_platform_id: "9".to_string(),
            snippet: Some("CmdPalm · https://github.com/rahatsagor/CmdPalm".to_string()),
        });

        let projected = project(&[stored(1, event)], &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\n↩ 你自己: \
             CmdPalm · https://github.com/rahatsagor/CmdPalm\n@weftic_bot 这个工具是干什么用的"
        );
    }

    #[test]
    fn a_reply_line_names_a_person_it_does_not_identify() {
        let mut event = text_event("answering", 0);
        envelope_mut(&mut event).reply_to = Some(ReplyRef {
            message_id: "7".to_string(),
            sender: ActorRef::new("member_b"),
            sender_name: String::new(),
            sender_platform_id: "2".to_string(),
            snippet: Some("question".to_string()),
        });

        let projected = project(&[stored(1, event)], &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\n↩ member_b: question\nanswering"
        );
    }

    #[test]
    fn a_mention_line_says_who_was_named() {
        let mut event = text_event("@weftic_bot @ops 你们看", 0);
        envelope_mut(&mut event).mentions = vec![
            Mention {
                actor: None,
                platform_id: None,
                username: Some("weftic_bot".to_string()),
                name: "weftic_bot".to_string(),
                is_bot: true,
                is_self: true,
            },
            Mention {
                actor: Some(ActorRef::new("member_b")),
                platform_id: Some("2".to_string()),
                username: None,
                name: "小王".to_string(),
                is_bot: false,
                is_self: false,
            },
            Mention {
                actor: None,
                platform_id: None,
                username: Some("other_bot".to_string()),
                name: String::new(),
                is_bot: true,
                is_self: false,
            },
        ];

        let projected = project(&[stored(1, event)], &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\n\
             @ 提及：weftic_bot（你自己）、小王、other_bot（bot）\n@weftic_bot @ops 你们看"
        );
    }

    #[test]
    fn the_event_body_gathers_text_reply_and_mentions() {
        let mut event = text_event("@weftic_bot 这个工具是干什么用的", 0);
        let envelope = envelope_mut(&mut event);
        envelope.reply_to = Some(ReplyRef {
            message_id: "71".to_string(),
            sender: ActorRef::new("member_b"),
            sender_name: "Bo".to_string(),
            sender_platform_id: "2".to_string(),
            snippet: Some("CmdPalm 仓库".to_string()),
        });
        envelope.mentions = vec![Mention {
            actor: None,
            platform_id: None,
            username: Some("weftic_bot".to_string()),
            name: "weftic_bot".to_string(),
            is_bot: true,
            is_self: true,
        }];

        assert_eq!(
            event_body(&event),
            "@weftic_bot 这个工具是干什么用的\n↩ Bo: CmdPalm 仓库\n@ 提及：weftic_bot（你自己）"
        );
    }

    #[test]
    fn an_event_without_a_reply_or_mentions_bodies_to_its_text() {
        let event = text_event("just words", 0);

        assert_eq!(event_body(&event), "just words");
    }
    #[test]
    fn an_anonymous_reply_carries_only_what_was_quoted() {
        let mut event = text_event("answering", 0);
        envelope_mut(&mut event).reply_to = Some(ReplyRef {
            message_id: "REFIDX_1==".to_string(),
            sender: ActorRef::new(String::new()),
            sender_name: String::new(),
            sender_platform_id: String::new(),
            snippet: Some("question".to_string()),
        });

        let projected = project(&[stored(1, event)], &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\n↩ question\nanswering"
        );
    }

    #[test]
    fn an_external_reply_degrades_to_an_unavailable_note() {
        let mut event = text_event("answering", 0);
        envelope_mut(&mut event).external_reply = Some(ExternalReply {
            message_id: Some("55".to_string()),
            chat_id: Some("-100".to_string()),
            origin: ReplyOrigin::Channel(ReplyPeer {
                actor: ActorRef::new("member_c"),
                platform_id: "-100".to_string(),
                name: "News".to_string(),
            }),
        });

        let projected = project(&[stored(1, event)], &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\n↩ member_c: （引用了其他会话的消息 #55，内容不可得）\nanswering"
        );
    }

    #[test]
    fn plain_messages_from_one_sender_merge_within_the_window() {
        let events = vec![
            stored(1, text_event("one", 1_700_000_000_000)),
            stored(2, text_event("two", 1_700_000_005_000)),
        ];

        let projected = project(&events, &Roster::default(), &Clock::utc());

        assert_eq!(projected.source_event_id, Some(EventId(1)));
        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"22:13:20\" self=\"false\">\none\n[22:13:25] two"
        );
    }

    #[test]
    fn plain_messages_beyond_the_window_stay_separate() {
        let events = vec![
            stored(1, text_event("one", 1_700_000_000_000)),
            stored(2, text_event("two", 1_700_000_020_000)),
        ];

        let projected = project(&events, &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"22:13:20\" self=\"false\">\none\n<msg id=\"m2\" from=\"member_a\" t=\"22:13:40\" self=\"false\">\ntwo"
        );
    }

    #[test]
    fn a_media_message_breaks_the_merge() {
        let mut media = text_event("", 1_700_000_005_000);
        let EventOrigin::Platform(platform) = &mut media.origin else {
            panic!("helper must build a platform event");
        };
        platform.parts = vec![Part::Photo {
            form: crate::event::MediaForm::Still,
            media: Media::new(
                MediaHandle("file".to_string()),
                MediaHandle("unique".to_string()),
                Some("image/jpeg".to_string()),
            ),
            caption: Some("look".to_string()),
        }];

        let events = vec![
            stored(1, text_event("one", 1_700_000_000_000)),
            stored(2, media),
        ];

        let projected = project(&events, &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"22:13:20\" self=\"false\">\none\n<msg id=\"m2\" from=\"member_a\" t=\"22:13:25\" self=\"false\">\n[photo]\nlook"
        );
    }

    #[test]
    fn a_stored_media_part_renders_its_media_uri() {
        let mut media = text_event("", 0);
        let EventOrigin::Platform(platform) = &mut media.origin else {
            panic!("helper must build a platform event");
        };
        let mut stored_media = Media::new(
            MediaHandle("file".to_string()),
            MediaHandle("unique".to_string()),
            Some("image/jpeg".to_string()),
        );
        stored_media.uri = Some("media://inbound/abc".to_string());
        platform.parts = vec![
            Part::Text {
                text: "look".to_string(),
                entities: vec![],
            },
            Part::Photo {
                form: crate::event::MediaForm::Still,
                media: stored_media,
                caption: None,
            },
        ];

        let projected = project(&[stored(1, media)], &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\nlook\n[media: media://inbound/abc (image/jpeg) photo]"
        );
    }

    #[test]
    fn a_media_line_names_its_kind() {
        let mut media = text_event("", 0);
        let EventOrigin::Platform(platform) = &mut media.origin else {
            panic!("helper must build a platform event");
        };
        platform.parts = vec![Part::Sticker {
            form: crate::event::MediaForm::Still,
            origin: crate::event::StickerOrigin::Set,
            label: None,
            emoji: None,
            media: Media {
                handle: MediaHandle("file".to_string()),
                unique_id: MediaHandle("unique".to_string()),
                uri: Some("media://inbound/x.tgs".to_string()),
                mime: Some("application/x-tgsticker".to_string()),
            },
        }];

        let projected = project(&[stored(1, media)], &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\n[media: media://inbound/x.tgs (application/x-tgsticker) sticker]"
        );
    }

    #[test]
    fn a_sticker_line_names_the_emotion_its_emoji_stands_for() {
        let mut media = text_event("", 0);
        let EventOrigin::Platform(platform) = &mut media.origin else {
            panic!("helper must build a platform event");
        };
        platform.parts = vec![Part::Sticker {
            form: crate::event::MediaForm::Motion,
            origin: crate::event::StickerOrigin::Set,
            label: Some("WeChat_HatsuneMiku2020".to_string()),
            emoji: Some("😅".to_string()),
            media: Media {
                handle: MediaHandle("file".to_string()),
                unique_id: MediaHandle("unique".to_string()),
                uri: Some("media://inbound/x.webm".to_string()),
                mime: Some("video/webm".to_string()),
            },
        }];

        let projected = project(&[stored(1, media)], &Roster::default(), &Clock::utc());

        assert_eq!(
            content(&projected),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\n[media: media://inbound/x.webm (video/webm) sticker \"😅 无语\"]"
        );
    }

    #[test]
    fn event_text_keeps_the_media_handle() {
        let mut event = text_event("解压一下", 0);
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.parts.push(Part::Document {
            media: Media {
                handle: MediaHandle("file".to_string()),
                unique_id: MediaHandle("unique".to_string()),
                uri: Some("media://inbound/x.zip".to_string()),
                mime: Some("application/zip".to_string()),
            },
            file_name: Some("a.ctsu".to_string()),
            caption: Some("密码 ctsu".to_string()),
        });

        assert_eq!(
            event_text(&event),
            "解压一下\n[media: media://inbound/x.zip (application/zip) document \"a.ctsu\"]\n密码 ctsu"
        );
        assert_eq!(
            media_lines(&event),
            vec![
                "[media: media://inbound/x.zip (application/zip) document \"a.ctsu\"]".to_string()
            ]
        );
        assert_eq!(event.plain_text(), "解压一下\n密码 ctsu");
    }

    #[test]
    fn a_face_tag_decodes_to_the_label_qq_sent() {
        let markup = "<faceType=3,faceId=\"349\",ext=\"eyJ0ZXh0Ijoi5Z2a5by6In0=\">";
        // QQ sends bare labels and pre-bracketed ones; a bare word would read
        // like prose in the middle of a sentence.
        assert_eq!(
            decode_faces(&format!("{markup}买了个2t的")),
            "[坚强]买了个2t的"
        );
        assert_eq!(
            decode_faces("<faceType=6,faceId=\"2\",ext=\"eyJ0ZXh0IjoiW+WFhOW8n10ifQ==\">"),
            "[兄弟]"
        );
        // A face whose payload is empty is a sticker; it has no name to show.
        assert_eq!(
            decode_faces("<faceType=6,faceId=\"0\",ext=\"eyJ0ZXh0IjoiIn0=\">"),
            "[表情]"
        );
        assert_eq!(decode_faces("<faceType=1,faceId=\"1\">"), "[表情]");
        assert_eq!(decode_faces("没有表情"), "没有表情");
    }

    #[test]
    fn event_text_decodes_faces_and_keeps_media_handles() {
        let mut event = text_event(
            "<faceType=6,faceId=\"2\",ext=\"eyJ0ZXh0IjoiW+WFhOW8n10ifQ==\">",
            0,
        );
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.parts.push(Part::Photo {
            form: crate::event::MediaForm::Still,
            media: Media {
                handle: MediaHandle("file".to_string()),
                unique_id: MediaHandle("unique".to_string()),
                uri: Some("media://inbound/a.jpg".to_string()),
                mime: Some("image/jpeg".to_string()),
            },
            caption: None,
        });

        assert_eq!(
            event_text(&event),
            "[兄弟]\n[media: media://inbound/a.jpg (image/jpeg) photo]"
        );
    }

    struct FakeInline;

    impl InlineMedia for FakeInline {
        fn inline(&self, media: &Media) -> Option<ContentPart> {
            media
                .uri
                .is_some()
                .then(|| ContentPart::from_binary_base64("image/jpeg", "ZmFrZQ==", None))
        }
    }

    fn photo_event(uri: Option<&str>, caption: Option<&str>) -> Event {
        let mut event = text_event("", 0);
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        let mut media = Media::new(
            MediaHandle("file".to_string()),
            MediaHandle("unique".to_string()),
            Some("image/jpeg".to_string()),
        );
        media.uri = uri.map(str::to_string);
        platform.parts = vec![
            Part::Text {
                text: "look".to_string(),
                entities: vec![],
            },
            Part::Photo {
                form: MediaForm::Still,
                media,
                caption: caption.map(str::to_string),
            },
        ];

        event
    }

    #[test]
    fn an_inlined_image_becomes_a_binary_part_in_place() {
        let events = vec![stored(
            1,
            photo_event(Some("media://inbound/x.jpg"), Some("a cat")),
        )];

        let projected = project_with(
            &events,
            &Roster::default(),
            Some(&FakeInline),
            &Clock::utc(),
        );

        let parts = projected.message.content.parts();
        assert_eq!(parts.len(), 4, "{parts:?}");
        assert_eq!(
            projected.message.content.texts(),
            vec![
                "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\nlook",
                "[photo]",
                "a cat",
            ]
        );
        assert!(parts[2].is_binary(), "{parts:?}");
    }

    #[test]
    fn a_media_part_stays_text_when_not_inlined() {
        let events = vec![stored(1, photo_event(Some("media://inbound/x.jpg"), None))];

        let projected = project_with(&events, &Roster::default(), Some(&NoInline), &Clock::utc());

        assert_eq!(
            projected.message.content.texts().join("\n"),
            "<msg id=\"m1\" from=\"member_a\" t=\"00:00:00\" self=\"false\">\nlook\n[media: media://inbound/x.jpg (image/jpeg) photo]"
        );
        assert!(!projected.message.content.contains_binary());
    }

    #[test]
    fn a_bounded_batch_inlines_the_head_and_carries_the_next_hop() {
        let events = vec![
            stored(1, text_event("short", 0)),
            stored(
                2,
                text_event(
                    "a long message that keeps going well past the fifty character inline budget",
                    1_000,
                ),
            ),
        ];
        let mut workers = HashMap::new();
        workers.insert(EventId(2), "w1".to_string());

        let projected = project_bounded(&events, &Roster::default(), None, &workers, &Clock::utc());
        let text = content(&projected);

        assert_eq!(text.matches("<msg ").count(), 2);
        assert!(text.contains(
            "<msg id=\"m1\" thread=\"telegram:group:default:-100:group\" from=\"member_a\""
        ));
        assert!(text.contains("worker=\"w1\""));
        assert!(text.contains("\nshort"));
        assert!(text.contains("… ["));
        assert!(text.contains("read_trigger(m2, full=true)"));
        assert!(!text.contains("[00:00:01]"), "{text}");
    }

    #[test]
    fn a_service_message_projects_to_nothing() {
        let mut event = text_event("", 0);
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.kind = PlatformKind::Service(ServiceKind::MemberJoined);
        platform.parts = vec![];

        let projected = project(&[stored(1, event)], &Roster::default(), &Clock::utc());

        assert_eq!(projected.source_event_id, None);
        assert_eq!(content(&projected), "");
    }
}
