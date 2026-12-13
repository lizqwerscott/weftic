//! Normalizing QQ dispatches into domain events.
//!
//! The message dispatches this channel subscribes to are modeled:
//! `C2C_MESSAGE_CREATE` (a direct chat), `GROUP_AT_MESSAGE_CREATE` (a group
//! message that mentions the bot) and `GROUP_MESSAGE_CREATE` (the full-mode
//! variant: every group message, with `mentions[].is_you` marking a bot
//! mention). Everything else — interactions, friend and group lifecycle — is
//! ignored until a feature needs it.

use serde_json::Value;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

use crate::channel::adapter::{AdapterError, ChannelAdapter, RawUpdate};
use crate::channel::{Channel, DeliveryTarget};
use crate::event::{
    ActorRef, DedupKey, Delivery, Envelope, Event, EventOrigin, Media, MediaHandle, Mention, Part,
    PlatformEvent, PlatformKind, ReplyRef, Timestamp,
};
use crate::identity::member_ref;

const C2C_MESSAGE_CREATE: &str = "C2C_MESSAGE_CREATE";
const GROUP_AT_MESSAGE_CREATE: &str = "GROUP_AT_MESSAGE_CREATE";
/// The full-mode group dispatch: sent for every group message once the bot has
/// "receive all messages" enabled. The bot mention is carried in `mentions`.
const GROUP_MESSAGE_CREATE: &str = "GROUP_MESSAGE_CREATE";

/// A message dispatch that quotes another one; QQ inlines the quoted message
/// under `msg_elements` only for this type.
const QUOTE_MESSAGE_TYPE: u64 = 103;

/// A card / mini-program dispatch: `content` is empty and the payload lives
/// under `ark_data`.
const CARD_MESSAGE_TYPE: u64 = 3;

/// How much of a card's text is kept as the message body.
const CARD_TEXT_MAX_CHARS: usize = 500;

/// How much of the quoted message the projection keeps, matching the
/// Telegram adapter's cap.
const QUOTE_SNIPPET_MAX_CHARS: usize = 200;

pub struct QqbotAdapter {
    account_id: String,
}

impl QqbotAdapter {
    pub fn new(account_id: impl Into<String>) -> Self {
        Self {
            account_id: account_id.into(),
        }
    }
}

impl ChannelAdapter for QqbotAdapter {
    fn normalize(&self, raw: &RawUpdate) -> Result<Vec<Event>, AdapterError> {
        let kind = raw
            .payload
            .get("t")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::MissingField {
                field: "t".to_string(),
            })?;

        let data = raw
            .payload
            .get("d")
            .ok_or_else(|| AdapterError::MissingField {
                field: "d".to_string(),
            })?;

        let event = match kind {
            C2C_MESSAGE_CREATE => Some(self.direct(data)?),
            GROUP_AT_MESSAGE_CREATE => Some(self.group(data, true)?),
            GROUP_MESSAGE_CREATE => Some(self.group(data, mentions_bot(data))?),
            _ => None,
        };

        Ok(event.into_iter().collect())
    }
}

impl QqbotAdapter {
    fn direct(&self, data: &Value) -> Result<Event, AdapterError> {
        let openid = field(data, "author.user_openid")?;
        let target = DeliveryTarget::direct(Channel::QQ, &self.account_id, openid);

        self.event(data, target, openid, Vec::new(), body(data, "content"))
    }

    /// A group message. `mentioned` says whether the bot itself was @'d: in
    /// full mode every message arrives, so the flag comes from `is_you`.
    fn group(&self, data: &Value, mentioned: bool) -> Result<Event, AdapterError> {
        let group_openid = field(data, "group_openid")?;
        let member_openid = field(data, "author.member_openid")?;
        let target = DeliveryTarget::group(Channel::QQ, &self.account_id, group_openid);

        // In full mode QQ puts the mention in the content as `<@openid>`; turn
        // it back into text so the model never sees raw openids.
        let mut content = clean_group_content(body(data, "content"), data);

        // A card and a bare quote both arrive with an empty `content`. Without
        // a stand-in body the soft filter would treat them as noise and drop
        // them before the Router ever sees them.
        if content.is_empty() {
            content = body_text(data).unwrap_or_default();
        }

        // QQ does not put an @ of the bot in the content of the AT dispatch:
        // synthesize it so the access gate and the prompt see a real mention.
        let mentions = if mentioned {
            vec![Mention {
                actor: None,
                platform_id: None,
                username: None,
                name: "bot".to_string(),
                is_bot: true,
                is_self: true,
            }]
        } else {
            Vec::new()
        };

        self.event(data, target, member_openid, mentions, &content)
    }

    fn event(
        &self,
        data: &Value,
        target: DeliveryTarget,
        sender_platform_id: &str,
        mentions: Vec<Mention>,
        content: &str,
    ) -> Result<Event, AdapterError> {
        let message_id = field(data, "id")?;
        let sender = member_ref(Channel::QQ, &self.account_id, sender_platform_id);
        // Both quote handles live in `message_scene.ext`; `message_id` (the
        // `ROBOT1.0_*` id) only feeds passive replies, never a reference.
        let platform_ref = scene_value(data, "msg_idx").map(str::to_string);
        let quote_ref = scene_value(data, "ref_msg_idx").map(str::to_string);
        let reply_to = quoted_message(data, quote_ref.as_deref());

        // The attachment records carry the only stable thing QQ sends about
        // media: the digest inside the url (see `content_id`). Dump them a
        // trace level below the message line, since a report of "the wrong
        // picture came back" is answered by these fields, not by the body.
        let attachments = data
            .get("attachments")
            .filter(|value| value.as_array().is_none_or(|list| !list.is_empty()));
        if let Some(attachments) = attachments {
            tracing::trace!(target: "qq", attachments = %attachments, "inbound attachments");
        }

        Ok(Event {
            delivery: Delivery::Durable,
            origin: EventOrigin::Platform(Box::new(PlatformEvent {
                kind: PlatformKind::Message,
                target,
                envelope: Envelope {
                    sender,
                    sender_platform_id: sender_platform_id.to_string(),
                    sender_name: author_name(data),
                    sender_is_bot: author_is_bot(data),
                    bot: None,
                    date: timestamp(data),
                    edit_date: None,
                    reply_to,
                    external_reply: None,
                    quote: None,
                    forward: None,
                    mentions,
                    reply_markup: None,
                },
                parts: text_and_attachments(content, data),
                message_id: Some(message_id.to_string()),
                platform_ref,
                quote_ref,
                thread: None,
                dedup: Some(DedupKey {
                    platform: Channel::QQ,
                    platform_event_id: message_id.to_string(),
                }),
                raw: None,
            })),
        })
    }
}

/// One `key=value` entry of `message_scene.ext`, which is where QQ puts the
/// two handles a quote needs: `msg_idx` for this message, `ref_msg_idx` for
/// the one it answers.
fn scene_value<'a>(data: &'a Value, key: &str) -> Option<&'a str> {
    data.get("message_scene")?
        .get("ext")?
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .find_map(|entry| {
            let (name, value) = entry.split_once('=')?;
            (name == key).then_some(value)
        })
}

/// The message this one quotes, when QQ inlined it. QQ carries the quoted
/// content but never its author, so the reply is anonymous until the
/// reference index fills the author in.
fn quoted_message(data: &Value, quote_ref: Option<&str>) -> Option<ReplyRef> {
    Some(ReplyRef {
        message_id: quote_ref.unwrap_or_default().to_string(),
        sender: ActorRef::new(String::new()),
        sender_name: String::new(),
        sender_platform_id: String::new(),
        snippet: Some(quoted_snippet(data, quote_ref)?),
    })
}

/// A text quote arrives as `message_type = 103` with the quoted message under
/// `msg_elements`; every other type only names it (`ref_msg_idx`).
fn quoted_snippet(data: &Value, quote_ref: Option<&str>) -> Option<String> {
    if data.get("message_type").and_then(Value::as_u64) != Some(QUOTE_MESSAGE_TYPE) {
        return None;
    }

    let elements = data.get("msg_elements").and_then(Value::as_array)?;
    let element = elements
        .iter()
        .find(|element| {
            quote_ref.is_some_and(|wanted| {
                element.get("msg_idx").and_then(Value::as_str) == Some(wanted)
            })
        })
        .or_else(|| elements.first())?;

    let content = element
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or_default();
    // The quoted body arrives in the same wire form as a body, so it gets the
    // same two rewrites: a 表情 panel sticker carries only its
    // `<faceType=6,...>` token in `content`, and verbatim that token is base64
    // noise that reads like an empty message; a mention stays a raw openid
    // placeholder unless it is turned back into text.
    let content = clean_group_content(&render_faces(content, false), data);
    let content = content.trim();
    if !content.is_empty() {
        return Some(truncate_chars(content, QUOTE_SNIPPET_MAX_CHARS));
    }

    attachment_placeholder(element)
}

/// A quoted image or file has no text, so the projection gets a marker instead
/// of an empty snippet.
fn attachment_placeholder(element: &Value) -> Option<String> {
    element
        .get("attachments")?
        .as_array()?
        .iter()
        .find_map(|item| {
            let content_type = item
                .get("content_type")
                .and_then(Value::as_str)?
                .to_ascii_lowercase();
            Some(
                if is_voice(&content_type) {
                    "[voice]"
                } else if content_type.starts_with("image/") {
                    "[image]"
                } else {
                    "[file]"
                }
                .to_string(),
            )
        })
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

/// Whether the full-mode `mentions` list contains the bot itself. Only
/// `is_you` is authoritative; an `@全体成员` entry has `scope = all` and does
/// not address this bot directly.
fn mentions_bot(data: &Value) -> bool {
    data.get("mentions")
        .and_then(Value::as_array)
        .is_some_and(|mentions| {
            mentions
                .iter()
                .any(|mention| mention.get("is_you").and_then(Value::as_bool) == Some(true))
        })
}

/// Full-mode group messages embed mentions as `<@member_openid>` (and
/// `<@all>`), while `mentions` carries the display names. Rewrite them into
/// `@name` and drop any placeholder without a matching entry, so no openid
/// leaks into the prompt.
fn clean_group_content(content: &str, data: &Value) -> String {
    let mut text = content.replace("<@all>", "@全体成员");

    if let Some(mentions) = data.get("mentions").and_then(Value::as_array) {
        for mention in mentions {
            let id = mention
                .get("member_openid")
                .and_then(Value::as_str)
                .or_else(|| mention.get("id").and_then(Value::as_str));
            let name = mention
                .get("member_nickname")
                .and_then(Value::as_str)
                .or_else(|| mention.get("username").and_then(Value::as_str))
                .unwrap_or("成员");

            if let Some(id) = id {
                text = text.replace(&format!("<@{id}>"), &format!("@{name}"));
            }
        }
    }

    while let Some(start) = text.find("<@") {
        let Some(end) = text[start..].find('>') else {
            break;
        };
        text.replace_range(start..start + end + 1, "");
    }

    text.trim().to_string()
}

/// A body for dispatches whose `content` is empty: a card's readable fields,
/// or a marker for a bare quote whose text only lives in `msg_elements`.
fn body_text(data: &Value) -> Option<String> {
    if data.get("message_type").and_then(Value::as_u64) == Some(CARD_MESSAGE_TYPE) {
        return card_text(data);
    }
    if data.get("message_type").and_then(Value::as_u64) == Some(QUOTE_MESSAGE_TYPE) {
        return Some("[quote]".to_string());
    }
    None
}

/// The readable part of a QQ card: its prompt and the common `fields` keys.
/// QQ sends `fields` either as an object or as a `key`/`value` array.
fn card_text(data: &Value) -> Option<String> {
    let ark = data.get("ark_data")?;
    let mut pieces: Vec<String> = Vec::new();

    for key in ["prompt", "ark_name"] {
        if let Some(value) = ark.get(key).and_then(Value::as_str) {
            push_unique(&mut pieces, value);
        }
    }
    if let Some(fields) = ark.get("fields") {
        for key in ["title", "desc", "source", "jump_url"] {
            if let Some(value) = fields.get(key).and_then(Value::as_str) {
                push_unique(&mut pieces, value);
            }
        }
        if let Some(items) = fields.as_array() {
            for item in items {
                let value = item
                    .get("value")
                    .and_then(Value::as_str)
                    .or_else(|| item.as_str());
                if let Some(value) = value {
                    push_unique(&mut pieces, value);
                }
            }
        }
    }

    let text = pieces.join(" ");
    if text.is_empty() {
        None
    } else {
        Some(truncate_chars(&text, CARD_TEXT_MAX_CHARS))
    }
}

fn push_unique(pieces: &mut Vec<String>, value: &str) {
    let value = value.trim();
    if !value.is_empty() && !pieces.iter().any(|piece| piece == value) {
        pieces.push(value.to_string());
    }
}

/// The message body as parts: the text (always present, possibly empty) then
/// one part per attachment, in the order QQ listed them.
fn text_and_attachments(content: &str, data: &Value) -> Vec<Part> {
    let attachments = data
        .get("attachments")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();

    // A 表情 panel sticker arrives as a `faceType=6` token plus the picture.
    // The token is not readable text and the picture is not a photo, so the
    // pair becomes a `Sticker`. A caption typed next to the sticker stays
    // text: only the token is dropped, never the words around it.
    let images: Vec<usize> = attachments
        .iter()
        .enumerate()
        .filter(|(_, item)| is_image(item))
        .map(|(index, _)| index)
        .collect();
    let sticker = (has_panel_token(content) && images.len() == 1).then(|| images[0]);

    let mut parts = vec![Part::Text {
        text: render_faces(content, sticker.is_some()),
        entities: Vec::new(),
    }];

    parts.extend(
        attachments
            .iter()
            .enumerate()
            .filter_map(|(index, item)| attachment_part(item, Some(index) == sticker)),
    );

    parts
}

/// Whether an attachment is an image, using the same rules that pick its mime.
fn is_image(item: &Value) -> bool {
    photo_mime(content_type(item), item).is_some()
}

fn content_type(item: &Value) -> &str {
    item.get("content_type")
        .and_then(Value::as_str)
        .unwrap_or_default()
}

/// Whether the body mentions the 表情 panel marker. The panel sends
/// `faceType=6` with no name; the picture is the sticker.
fn has_panel_token(content: &str) -> bool {
    content.contains("<faceType=6,")
}

/// QQ inlines a face as `<faceType=<kind>,faceId="<id>",ext="<base64>">`. The
/// `ext` is a small JSON object whose `text` names the face (`faceId="174"`
/// is `无畏`), and `faceType=6,faceId="0"` is how a picture picked from the
/// QQ 表情 panel is announced — the picture itself arrives as an ordinary
/// attachment. Left verbatim the token is base64 noise in the prompt, so both
/// kinds become a readable marker.
fn render_faces(content: &str, drop_panel: bool) -> String {
    let mut text = String::with_capacity(content.len());
    let mut rest = content;

    while let Some(start) = rest.find("<faceType=") {
        let Some(end) = rest[start..].find('>') else {
            break;
        };
        text.push_str(&rest[..start]);
        let token = &rest[start..start + end + 1];
        // The panel token is replaced by the `Sticker` part, not shown twice.
        if !(drop_panel && token.starts_with("<faceType=6,")) {
            text.push_str(&face_marker(token));
        }
        rest = &rest[start + end + 1..];
    }
    text.push_str(rest);
    text
}

fn face_marker(token: &str) -> String {
    match face_text(token) {
        Some(name) => format!("[表情:{name}]"),
        None => "[表情]".to_string(),
    }
}

/// The `text` field of a face's `ext` payload, when the platform sent one:
/// `eyJ0ZXh0Ijoi5peg5aWIIn0=` decodes to `{"text":"无畏"}`. An empty text is
/// the 表情 panel's own marker, so it stays unnamed.
fn face_text(token: &str) -> Option<String> {
    let ext = face_attribute(token, "ext")?;
    let decoded = URL_SAFE_NO_PAD
        .decode(ext.trim_end_matches('='))
        .or_else(|_| URL_SAFE_NO_PAD.decode(&ext))
        .ok()?;
    let value: Value = serde_json::from_slice(&decoded).ok()?;

    value
        .get("text")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_string)
}

/// One quoted attribute of a face token. The payload is a flat
/// `key=value,key="value",…` list, and the values that matter are quoted.
fn face_attribute(token: &str, wanted: &str) -> Option<String> {
    let needle = format!("{wanted}=\"");
    let start = token.find(&needle)? + needle.len();
    let rest = &token[start..];
    let end = rest.find('"')?;

    Some(rest[..end].to_string())
}

/// One inbound attachment. QQ describes media with a flat record: a
/// `content_type`, a (sometimes protocol-relative) `url`, and, for voice, a
/// transcoded wav plus the platform's own speech-to-text.
fn attachment_part(item: &Value, as_sticker: bool) -> Option<Part> {
    let content_type = item
        .get("content_type")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_lowercase();
    // The declared size keys the identity together with the digest. For voice
    // it describes the silk original, not the wav that gets downloaded, which
    // is cosmetic: the key only has to stay stable across resends.
    let size = item.get("size").and_then(Value::as_u64);

    if is_voice(&content_type) {
        // The wav URL is what a model can actually consume; the silk original
        // is kept only when no wav was offered.
        let (url, mime) = match attachment_url(item, "voice_wav_url") {
            Some(wav) => (wav, Some("audio/wav".to_string())),
            None => (attachment_url(item, "url")?, None),
        };

        return Some(Part::Voice {
            media: attachment_media(url, mime, size),
            duration_s: None,
            caption: item
                .get("asr_refer_text")
                .and_then(Value::as_str)
                .filter(|text| !text.is_empty())
                .map(str::to_string),
        });
    }

    if as_sticker && let Some(mime) = photo_mime(&content_type, item) {
        // The panel's own images are gifs as often as not; the bytes confirm
        // the form later, the mime is the first opinion.
        let form = if mime == "image/gif" {
            crate::event::MediaForm::Animated
        } else {
            crate::event::MediaForm::Still
        };
        return Some(Part::Sticker {
            form,
            origin: crate::event::StickerOrigin::Panel,
            label: None,
            emoji: None,
            media: attachment_media(attachment_url(item, "url")?, Some(mime), size),
        });
    }

    if let Some(mime) = photo_mime(&content_type, item) {
        return Some(Part::Photo {
            form: crate::event::MediaForm::Still,
            media: attachment_media(attachment_url(item, "url")?, Some(mime), size),
            caption: None,
        });
    }

    Some(Part::Document {
        media: attachment_media(
            attachment_url(item, "url")?,
            (!content_type.is_empty()).then_some(content_type),
            size,
        ),
        file_name: item
            .get("filename")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .map(str::to_string),
        caption: None,
    })
}

/// The mime to record for a photo. QQ documents `content_type` as a MIME type,
/// but it also sends a bare `image`/`photo` for some media and leaves the field
/// empty on others, so the filename is the second opinion. A stream whose subtype
/// is wrong is corrected by the magic bytes when the image is inlined.
fn photo_mime(content_type: &str, item: &Value) -> Option<String> {
    if content_type.starts_with("image/") {
        return Some(content_type.to_string());
    }

    let from_name = item
        .get("filename")
        .and_then(Value::as_str)
        .and_then(image_extension_mime);

    match content_type {
        "image" | "photo" => Some(from_name.unwrap_or_else(|| "image/jpeg".to_string())),
        "" => from_name,
        _ => None,
    }
}

/// The mime for an image file name, when the extension names a format the model
/// can be handed. QQ's own filenames are something like `photo.jpg`.
fn image_extension_mime(name: &str) -> Option<String> {
    let extension = name.rsplit('.').next()?.to_ascii_lowercase();
    let mime = match extension.as_str() {
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "bmp" => "image/bmp",
        _ => return None,
    };

    Some(mime.to_string())
}

fn is_voice(content_type: &str) -> bool {
    content_type == "voice"
        || content_type.starts_with("audio/")
        || content_type.contains("silk")
        || content_type.contains("amr")
}

fn attachment_media(url: String, mime: Option<String>, size: Option<u64>) -> Media {
    let handle = MediaHandle(url);

    // The URL expires; the digest inside it does not. Keying on the URL would
    // give one picture a new identity every time it is sent again.
    let unique_id = content_id(&handle.0).map_or_else(
        || handle.clone(),
        |digest| {
            MediaHandle(match size {
                // The digest is the platform's word, not ours: folding the declared
                // size into the key means a picture whose digest field drifted
                // still lands on its own row instead of borrowing bytes the store
                // already holds under the same key.
                Some(size) => format!("{digest}:{size}"),
                None => digest,
            })
        },
    );

    Media::new(handle, unique_id, mime)
}

/// The content address inside a QQ attachment URL.
///
/// The `fileid` query parameter is a base64url protobuf frame, and its field 2
/// is the SHA-1 of the bytes: hashing two downloads gives exactly the frame's
/// `fileid[2]`, and resending a picture mints a new `fileid` and `rkey`
/// around the same digest. The URL itself expires, so the digest is the only
/// stable identity an attachment has.
fn content_id(url: &str) -> Option<String> {
    let fileid = url.split_once("fileid=")?.1.split(['&', '#']).next()?;
    let frame = URL_SAFE_NO_PAD.decode(fileid.trim_end_matches('=')).ok()?;
    let digest = protobuf_field(&frame, CONTENT_DIGEST_FIELD)?;

    (digest.len() == CONTENT_DIGEST_BYTES).then(|| hex(digest))
}

/// The SHA-1 of the attachment bytes, per the observed `fileid` layout.
const CONTENT_DIGEST_FIELD: u64 = 2;
const CONTENT_DIGEST_BYTES: usize = 20;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Walk a protobuf frame and return the length-delimited field `wanted`.
/// Unknown wire types end the walk: a frame we cannot read is not a frame we
/// should guess at.
fn protobuf_field(bytes: &[u8], wanted: u64) -> Option<&[u8]> {
    let mut rest = bytes;

    while !rest.is_empty() {
        let (tag, used) = varint(rest)?;
        rest = &rest[used..];

        match tag & 7 {
            0 => rest = &rest[varint(rest)?.1..],
            1 => rest = rest.get(8..)?,
            2 => {
                let (length, used) = varint(rest)?;
                let length = usize::try_from(length).ok()?;
                let value = rest.get(used..)?.get(..length)?;

                if tag >> 3 == wanted {
                    return Some(value);
                }

                rest = &rest[used + length..];
            }
            5 => rest = rest.get(4..)?,
            _ => return None,
        }
    }

    None
}

fn varint(bytes: &[u8]) -> Option<(u64, usize)> {
    let mut value = 0u64;

    for (index, byte) in bytes.iter().enumerate().take(10) {
        value |= u64::from(byte & 0x7f) << (7 * index);

        if byte & 0x80 == 0 {
            return Some((value, index + 1));
        }
    }

    None
}

/// QQ sends protocol-relative URLs ("//host/path") often enough that the
/// scheme has to be filled in here rather than left to the fetcher.
fn attachment_url(item: &Value, key: &str) -> Option<String> {
    let raw = item.get(key).and_then(Value::as_str)?.trim();

    if raw.is_empty() {
        return None;
    }

    match raw.strip_prefix("//") {
        Some(rest) => Some(format!("https://{rest}")),
        None => Some(raw.to_string()),
    }
}

/// QQ marks bot authors with `author.bot` on both C2C and group events. An
/// absent flag means a human; every inbound event type we consume is a user
/// message, so the flag is the only authoritative signal.
fn author_is_bot(data: &Value) -> bool {
    data.pointer("/author/bot")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

/// The sender's display name. QQ carries two: `username` (account level,
/// what the platform shows everywhere) and `member_nickname` (what the group
/// shows, absent in direct messages). Prefer the group nickname, since that is
/// what the other members see in that conversation.
fn author_name(data: &Value) -> Option<String> {
    let author = data.get("author")?;
    ["member_nickname", "nickname", "username"]
        .iter()
        .find_map(|key| author.get(*key).and_then(Value::as_str))
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
}

/// Read a dotted path out of the dispatch body as a string.
fn field<'a>(data: &'a Value, path: &str) -> Result<&'a str, AdapterError> {
    data.pointer(&format!("/{}", path.replace('.', "/")))
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::MissingField {
            field: format!("d.{path}"),
        })
}

/// The message body, when the dispatch carries one. QQ omits `content` on some
/// media-only events, so a missing body is an empty message, not a malformed one:
/// the attachments are the whole point of such a dispatch.
fn body<'a>(data: &'a Value, path: &str) -> &'a str {
    data.pointer(&format!("/{}", path.replace('.', "/")))
        .and_then(Value::as_str)
        .unwrap_or_default()
}

/// QQ sends an RFC 3339 string; fall back to the local clock rather than
/// dropping the message over a cosmetic field.
fn timestamp(data: &Value) -> Timestamp {
    data.get("timestamp")
        .and_then(Value::as_str)
        .and_then(|value| {
            time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).ok()
        })
        .map(|parsed| Timestamp::from_millis((parsed.unix_timestamp_nanos() / 1_000_000) as i64))
        .unwrap_or_else(Timestamp::now)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn raw(kind: &str, data: Value) -> RawUpdate {
        RawUpdate::new(Channel::QQ, json!({"op": 0, "t": kind, "d": data}))
    }

    fn adapter() -> QqbotAdapter {
        QqbotAdapter::new("default")
    }

    #[test]
    fn an_attachment_is_keyed_by_the_digest_inside_the_url() {
        // One picture posted twice ten seconds apart: QQ minted a new `fileid`
        // and a new `rkey` each time, while field 2 (the SHA-1 of the bytes)
        // stayed the same. A different picture carries a different digest.
        let first = concat!(
            "https://multimedia.nt.qq.com.cn/download?appid=1406&fileid=",
            "EhTyMMgKoo3va2zjw58f4xlEcNPqvRjgtwkg_goowtz73KDAmAMyBHByb2RQgLsvWhBz4Xql3_TBTjXMBCbTzeJ5egLEUYIBAm5q",
            "&rkey=CAISONPsN0nSR8aLWAKthyUCuHZf_a-ELiSyBelSYxhGqHCeldPbBk717QcH92jiRF3-Hs44KWSgJZiL&spec=0",
        );
        let again = concat!(
            "https://multimedia.nt.qq.com.cn/download?appid=1406&fileid=",
            "EhTyMMgKoo3va2zjw58f4xlEcNPqvRjgtwkg_goozuGm36DAmAMyBHByb2RQgLsvWhBWbMz-teX4czVxX0JBV11segLhN4IBAm5q",
            "&rkey=CAISONPsN0nSR8aLTehjKpJ-SLEsCEfYrdYSp6AwLAkvTEJQOhBVeXfaGB1xSd0UkBt88Snz2DObm0CA&spec=0",
        );
        let other = concat!(
            "https://multimedia.nt.qq.com.cn/download?appid=1406&fileid=",
            "EhRppJ3EvzJ5x81Xfo6hmg_9swArCRiwnQcg_goohNP73KDAmAMyBHByb2RQgLsvWhCFHoERm5AThDfdojr2DjpGegJVw4IBAm5q",
            "&rkey=CAISONPsN0nSR8aLWAKthyUCuHZf_a-ELiSyBelSYxhGqHCeKK69wZxvOpTMB55MdZOoqi4GzmGHUISb&spec=0",
        );

        let key = |url: &str| attachment_media(url.to_string(), None, None).unique_id;

        assert_eq!(
            key(first).0,
            "f230c80aa28def6b6ce3c39f1fe3194470d3eabd".to_string(),
            "the digest is what sha1sum reports for the downloaded bytes",
        );
        assert_eq!(key(again), key(first), "a resend keeps the identity");
        assert_ne!(key(other), key(first), "another picture is another key");
    }

    #[test]
    fn the_declared_size_is_part_of_the_identity() {
        // Field 2 is the platform's word, not ours. If it ever drifts to a
        // value shared by two different pictures, the declared size keeps them
        // apart, so a resend can never be answered with bytes already stored.
        let url = concat!(
            "https://multimedia.nt.qq.com.cn/download?appid=1406&fileid=",
            "EhTyMMgKoo3va2zjw58f4xlEcNPqvRjgtwkg_goowtz73KDAmAMyBHByb2RQgLsvWhBz4Xql3_TBTjXMBCbTzeJ5egLEUYIBAm5q",
            "&rkey=CAISONPsN0nSR8aLWAKthyUCuHZf_a-ELiSyBelSYxhGqHCeldPbBk717QcH92jiRF3-Hs44KWSgJZiL&spec=0",
        );
        let key = |size: Option<u64>| attachment_media(url.to_string(), None, size).unique_id;

        assert_eq!(
            key(Some(154_592)).0,
            "f230c80aa28def6b6ce3c39f1fe3194470d3eabd:154592",
        );
        assert_eq!(key(Some(154_592)), key(Some(154_592)));
        assert_ne!(key(Some(154_592)), key(Some(154_593)));
        assert_ne!(key(None), key(Some(154_592)));
    }

    #[test]
    fn an_attachment_url_without_a_fileid_is_its_own_key() {
        // Nothing to decode: the old behaviour stays the fallback.
        let url = "https://example.test/photo.jpg?x=1";
        let media = attachment_media(url.to_string(), Some("image/jpeg".to_string()), None);

        assert_eq!(media.unique_id.0, url);
    }

    #[test]
    fn a_fileid_without_a_digest_field_falls_back_to_the_url() {
        // `CgFh` decodes to field 1 = "a": valid protobuf, no field 2.
        let url = "https://example.test/photo.jpg?fileid=CgFh";
        let media = attachment_media(url.to_string(), None, None);

        assert_eq!(media.unique_id.0, url);
    }

    fn direct_payload() -> Value {
        json!({
            "id": "msg-1",
            "content": "hi",
            "timestamp": "2026-01-02T03:04:05Z",
            "author": {"user_openid": "user-1"},
        })
    }

    fn group_payload() -> Value {
        json!({
            "id": "msg-2",
            "content": "hi all",
            "timestamp": "2026-01-02T03:04:05Z",
            "group_openid": "group-1",
            "author": {"member_openid": "member-1"},
        })
    }

    #[test]
    fn a_group_message_carries_the_group_nickname_of_the_sender() {
        let mut payload = group_payload();
        payload["author"] =
            json!({"member_openid": "member-1", "member_nickname": "小明", "username": "ming"});

        let events = adapter()
            .normalize(&raw(GROUP_AT_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(platform.envelope.sender_name.as_deref(), Some("小明"));
    }

    #[test]
    fn a_system_face_token_becomes_its_name() {
        // Captured from a live group: the platform sends the small face as an
        // inline token whose `ext` names it. `5peg5aWI` is `无奈`.
        let mut payload = group_payload();
        payload["content"] = json!(r#"<faceType=1,faceId="174",ext="eyJ0ZXh0Ijoi5peg5aWIIn0=">"#);

        let events = adapter()
            .normalize(&raw(GROUP_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            platform.parts,
            vec![Part::Text {
                text: "[表情:无奈]".to_string(),
                entities: Vec::new(),
            }],
        );
    }

    #[test]
    fn a_face_panel_sticker_becomes_a_sticker() {
        // The 表情 panel announces a store sticker as `faceType=6,faceId="0"`
        // with no name; the picture itself is a plain `image/jpeg` attachment.
        // The token and the picture are one sticker, not text plus a photo.
        let mut payload = group_payload();
        payload["content"] = json!(r#"<faceType=6,faceId="0",ext="eyJ0ZXh0IjoiIn0=">"#);
        payload["attachments"] = json!([{
            "content_type": "image/jpeg",
            "size": 23641,
            "url": "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=EhRx6buLjHNQ_1c1ExfynM3K6qiwWxjZuAEg_wootpujovfAmAMyBHByb2RQgLsvWhA&rkey=probe&spec=0",
        }]);

        let events = adapter()
            .normalize(&raw(GROUP_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            platform.parts[0],
            Part::Text {
                text: String::new(),
                entities: Vec::new(),
            },
        );
        let Part::Sticker {
            media,
            form,
            origin,
            ..
        } = &platform.parts[1]
        else {
            panic!("expected a sticker, got {:?}", platform.parts[1]);
        };
        assert_eq!(media.mime.as_deref(), Some("image/jpeg"));
        assert_eq!(*form, crate::event::MediaForm::Still);
        assert_eq!(*origin, crate::event::StickerOrigin::Panel);
    }

    #[test]
    fn a_panel_sticker_beside_words_keeps_the_words_and_the_picture() {
        // The panel token and a picture can share a message with text: the
        // words are the sentence and the picture is its reaction. Dropping
        // either one loses part of what was said.
        let mut payload = group_payload();
        payload["content"] = json!(r#"哈哈哈<faceType=6,faceId="0",ext="eyJ0ZXh0IjoiIn0=">"#);
        payload["attachments"] = json!([{
            "content_type": "image/gif",
            "size": 1024,
            "url": "https://multimedia.nt.qq.com.cn/download?fileid=gif",
        }]);

        let events = adapter()
            .normalize(&raw(GROUP_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            platform.parts[0],
            Part::Text {
                text: "哈哈哈".to_string(),
                entities: Vec::new(),
            },
        );
        let Part::Sticker { form, origin, .. } = &platform.parts[1] else {
            panic!("expected a sticker, got {:?}", platform.parts[1]);
        };
        // A panel sticker can be a GIF; the bytes decide that, not the token.
        assert_eq!(*form, crate::event::MediaForm::Animated);
        assert_eq!(*origin, crate::event::StickerOrigin::Panel);
    }

    #[test]
    fn a_direct_message_falls_back_to_the_account_name() {
        let mut payload = direct_payload();
        payload["author"] = json!({"user_openid": "user-1", "username": "阿伟"});

        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(platform.envelope.sender_name.as_deref(), Some("阿伟"));
    }

    #[test]
    fn a_sender_without_a_name_stays_unnamed() {
        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, direct_payload()))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(platform.envelope.sender_name, None);
    }
    #[test]
    fn a_bot_author_is_marked_as_a_bot() {
        let mut payload = direct_payload();
        payload["author"] = json!({"user_openid": "bot-1", "bot": true});

        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert!(platform.envelope.sender_is_bot);
    }

    #[test]
    fn a_group_bot_author_is_marked_as_a_bot() {
        let mut payload = group_payload();
        payload["author"] = json!({"member_openid": "bot-1", "bot": true});

        let events = adapter()
            .normalize(&raw(GROUP_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert!(platform.envelope.sender_is_bot);
    }

    #[test]
    fn a_missing_bot_flag_means_a_human_author() {
        let events = adapter()
            .normalize(&raw(GROUP_AT_MESSAGE_CREATE, group_payload()))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert!(!platform.envelope.sender_is_bot);
    }

    #[test]
    fn a_c2c_message_becomes_a_direct_event() {
        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, direct_payload()))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            platform.target,
            DeliveryTarget::direct(Channel::QQ, "default", "user-1")
        );
        assert_eq!(platform.envelope.sender_platform_id, "user-1");
        assert_eq!(platform.message_id.as_deref(), Some("msg-1"));
        assert_eq!(
            platform.dedup,
            Some(DedupKey {
                platform: Channel::QQ,
                platform_event_id: "msg-1".to_string()
            })
        );
        assert_eq!(
            platform.parts,
            vec![Part::Text {
                text: "hi".to_string(),
                entities: vec![]
            }]
        );
        assert!(platform.envelope.mentions.is_empty());
        assert_eq!(
            platform.envelope.date,
            Timestamp::from_millis(1_767_323_045_000)
        );
    }

    #[test]
    fn a_group_message_targets_the_group_and_synthesizes_a_self_mention() {
        let events = adapter()
            .normalize(&raw(GROUP_AT_MESSAGE_CREATE, group_payload()))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            platform.target,
            DeliveryTarget::group(Channel::QQ, "default", "group-1")
        );
        assert_eq!(platform.envelope.sender_platform_id, "member-1");
        assert_eq!(
            platform.envelope.sender,
            member_ref(Channel::QQ, "default", "member-1")
        );
        assert_eq!(platform.envelope.mentions.len(), 1);
        assert!(platform.envelope.mentions[0].is_self);
    }

    fn quote_payload() -> Value {
        let mut payload = direct_payload();
        payload["message_scene"] = json!({
            "source": "chat",
            "ext": [
                "msg_idx=REFIDX_self==",
                "ref_msg_idx=REFIDX_quoted==",
                "auth_token=x"
            ]
        });
        payload
    }

    fn quoted(platform: &PlatformEvent) -> &ReplyRef {
        platform
            .envelope
            .reply_to
            .as_ref()
            .expect("an inlined quote")
    }

    #[test]
    fn a_card_without_content_becomes_readable_text() {
        let mut payload = group_payload();
        payload["content"] = json!("");
        payload["message_type"] = json!(3);
        payload["ark_data"] = json!({
            "prompt": "[QQ小程序]天气",
            "ark_name": "weather",
            "fields": {
                "title": "今日天气",
                "desc": "晴，26 度",
                "jump_url": "https://example.test/weather"
            }
        });

        let events = adapter()
            .normalize(&raw(GROUP_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        let Part::Text { text, .. } = &platform.parts[0] else {
            panic!("the card body must be text");
        };

        assert_eq!(
            text,
            "[QQ小程序]天气 weather 今日天气 晴，26 度 https://example.test/weather"
        );
    }

    #[test]
    fn a_card_with_array_fields_keeps_their_values() {
        let mut payload = group_payload();
        payload["content"] = json!("");
        payload["message_type"] = json!(3);
        payload["ark_data"] = json!({
            "fields": [
                {"key": "title", "value": "标题"},
                {"key": "desc", "value": "描述"}
            ]
        });

        let events = adapter()
            .normalize(&raw(GROUP_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        let Part::Text { text, .. } = &platform.parts[0] else {
            panic!("the card body must be text");
        };

        assert_eq!(text, "标题 描述");
    }

    #[test]
    fn a_bare_quote_gets_a_body_marker() {
        let mut payload = group_payload();
        payload["content"] = json!("");
        payload["message_type"] = json!(103);
        payload["message_scene"] = json!({
            "source": "chat",
            "ext": ["msg_idx=REFIDX_self==", "ref_msg_idx=REFIDX_quoted=="]
        });
        payload["msg_elements"] = json!([
            {"msg_idx": "REFIDX_quoted==", "message_type": 0, "content": "原始内容"}
        ]);

        let events = adapter()
            .normalize(&raw(GROUP_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        let Part::Text { text, .. } = &platform.parts[0] else {
            panic!("the quote body must be text");
        };

        assert_eq!(text, "[quote]");
        assert_eq!(quoted(platform).snippet.as_deref(), Some("原始内容"));
    }

    #[test]
    fn a_quote_dispatch_inlines_the_quoted_message() {
        let mut payload = quote_payload();
        payload["message_type"] = json!(103);
        payload["msg_elements"] = json!([
            {"msg_idx": "REFIDX_other==", "message_type": 0, "content": "别的"},
            {"msg_idx": "REFIDX_quoted==", "message_type": 0, "content": "原始内容"}
        ]);

        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(platform.platform_ref.as_deref(), Some("REFIDX_self=="));
        assert_eq!(platform.quote_ref.as_deref(), Some("REFIDX_quoted=="));

        let reply = quoted(platform);
        assert_eq!(reply.message_id, "REFIDX_quoted==");
        assert_eq!(reply.snippet.as_deref(), Some("原始内容"));
        assert!(reply.is_anonymous());
    }

    #[test]
    fn a_reference_without_content_keeps_only_the_handle() {
        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, quote_payload()))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(platform.platform_ref.as_deref(), Some("REFIDX_self=="));
        assert_eq!(platform.quote_ref.as_deref(), Some("REFIDX_quoted=="));
        assert!(platform.envelope.reply_to.is_none());
    }

    #[test]
    fn a_quoted_image_becomes_a_placeholder() {
        let mut payload = quote_payload();
        payload["message_type"] = json!(103);
        payload["msg_elements"] = json!([{
            "msg_idx": "REFIDX_quoted==",
            "message_type": 103,
            "content": "",
            "attachments": [
                {"content_type": "image/png", "url": "https://example.test/a.png"}
            ]
        }]);

        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(quoted(platform).snippet.as_deref(), Some("[image]"));
    }

    #[test]
    fn a_quoted_panel_sticker_becomes_a_face_marker() {
        let mut payload = quote_payload();
        payload["message_type"] = json!(103);
        payload["msg_elements"] = json!([{
            "msg_idx": "REFIDX_quoted==",
            "message_type": 103,
            "content": "<faceType=6,faceId=\"0\",ext=\"eyJ0ZXh0IjoiIn0=\">"
        }]);

        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        // Left verbatim the token reads as base64 noise, and the model takes
        // the quote for an empty message.
        assert_eq!(quoted(platform).snippet.as_deref(), Some("[表情]"));
    }

    #[test]
    fn a_quoted_face_stays_named_next_to_its_text() {
        let mut payload = quote_payload();
        payload["message_type"] = json!(103);
        payload["msg_elements"] = json!([{
            "msg_idx": "REFIDX_quoted==",
            "message_type": 0,
            "content": "<faceType=1,faceId=\"174\",ext=\"eyJ0ZXh0Ijoi5peg55WPIn0=\">看这个"
        }]);

        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            quoted(platform).snippet.as_deref(),
            Some("[表情:无畏]看这个")
        );
    }

    #[test]
    fn a_quote_snippet_is_bounded_by_character_count() {
        let mut payload = quote_payload();
        payload["message_type"] = json!(103);
        payload["msg_elements"] = json!([{
            "msg_idx": "REFIDX_quoted==",
            "message_type": 0,
            "content": "a".repeat(QUOTE_SNIPPET_MAX_CHARS + 5)
        }]);

        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            quoted(platform).snippet.as_deref(),
            Some(format!("{}…", "a".repeat(QUOTE_SNIPPET_MAX_CHARS)).as_str())
        );
    }

    #[test]
    fn a_quoted_mention_never_leaks_an_openid() {
        let mut payload = full_group_payload("<@member-2> 你好");
        payload["message_type"] = json!(103);
        payload["message_scene"] = json!({
            "source": "chat",
            "ext": ["msg_idx=REFIDX_self==", "ref_msg_idx=REFIDX_quoted=="]
        });
        payload["msg_elements"] = json!([{
            "msg_idx": "REFIDX_quoted==",
            "message_type": 0,
            "content": "<@member-2> 你好 <@ghost> 在吗"
        }]);

        let events = adapter()
            .normalize(&raw(GROUP_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        // The named mention is readable; the one without an entry is dropped
        // rather than shown as an openid.
        assert_eq!(
            quoted(platform).snippet.as_deref(),
            Some("@小红 你好  在吗")
        );
    }

    #[test]
    fn a_message_without_a_scene_carries_no_quote_handles() {
        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, direct_payload()))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert!(platform.platform_ref.is_none());
        assert!(platform.quote_ref.is_none());
        assert!(platform.envelope.reply_to.is_none());
    }

    fn full_group_payload(content: &str) -> Value {
        json!({
            "id": "msg-3",
            "content": content,
            "timestamp": "2026-01-02T03:04:05Z",
            "group_openid": "group-1",
            "author": {"member_openid": "member-1", "member_nickname": "小明"},
            "mentions": [
                {"member_openid": "bot-1", "username": "weftic", "is_you": true, "scope": "single"},
                {"member_openid": "member-2", "username": "小红", "is_you": false, "scope": "single"}
            ]
        })
    }

    #[test]
    fn a_full_mode_group_mention_is_normalized() {
        let events = adapter()
            .normalize(&raw(
                GROUP_MESSAGE_CREATE,
                full_group_payload("<@bot-1> 中午好"),
            ))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            platform.target,
            DeliveryTarget::group(Channel::QQ, "default", "group-1")
        );
        assert_eq!(platform.envelope.mentions.len(), 1);
        assert!(platform.envelope.mentions[0].is_self);
        assert_eq!(
            platform.parts,
            vec![Part::Text {
                text: "@weftic 中午好".to_string(),
                entities: vec![]
            }]
        );
    }

    #[test]
    fn a_full_mode_group_message_without_the_bot_is_kept_as_context() {
        let mut payload = full_group_payload("<@member-2> 你好");
        payload["mentions"] = json!([
            {"member_openid": "member-2", "username": "小红", "is_you": false, "scope": "single"}
        ]);

        let events = adapter()
            .normalize(&raw(GROUP_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert!(platform.envelope.mentions.is_empty());
        assert_eq!(
            platform.parts,
            vec![Part::Text {
                text: "@小红 你好".to_string(),
                entities: vec![]
            }]
        );
    }

    #[test]
    fn an_at_all_is_not_a_bot_mention() {
        let mut payload = full_group_payload("<@all> 注意");
        payload["mentions"] = json!([
            {"member_openid": "all", "username": "全体成员", "is_you": false, "scope": "all"}
        ]);

        let events = adapter()
            .normalize(&raw(GROUP_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert!(platform.envelope.mentions.is_empty());
        assert_eq!(
            platform.parts,
            vec![Part::Text {
                text: "@全体成员 注意".to_string(),
                entities: vec![]
            }]
        );
    }

    #[test]
    fn an_unmatched_mention_placeholder_is_removed() {
        let mut payload = full_group_payload("<@ghost> hi");
        payload["mentions"] = json!([]);

        let events = adapter()
            .normalize(&raw(GROUP_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert!(platform.envelope.mentions.is_empty());
        assert_eq!(
            platform.parts,
            vec![Part::Text {
                text: "hi".to_string(),
                entities: vec![]
            }]
        );
    }

    #[test]
    fn an_unrelated_dispatch_produces_no_events() {
        let events = adapter().normalize(&raw("FRIEND_ADD", json!({}))).unwrap();

        assert!(events.is_empty());
    }

    #[test]
    fn a_missing_type_is_reported() {
        let error = adapter()
            .normalize(&RawUpdate::new(Channel::QQ, json!({"d": {}})))
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "platform update is missing required field `t`"
        );
    }

    #[test]
    fn a_missing_openid_is_reported() {
        let error = adapter()
            .normalize(&raw(
                C2C_MESSAGE_CREATE,
                json!({"id": "msg-1", "content": "hi", "author": {}}),
            ))
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "platform update is missing required field `d.author.user_openid`"
        );
    }

    #[test]
    fn a_bad_timestamp_falls_back_to_now() {
        let soon = Timestamp::now().as_millis();
        let events = adapter()
            .normalize(&raw(
                C2C_MESSAGE_CREATE,
                json!({
                    "id": "msg-1",
                    "content": "hi",
                    "timestamp": "not a date",
                    "author": {"user_openid": "user-1"},
                }),
            ))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert!(platform.envelope.date.as_millis() >= soon);
    }

    fn handle(url: &str) -> MediaHandle {
        MediaHandle(url.to_string())
    }

    #[test]
    fn an_image_attachment_becomes_a_photo_part() {
        let mut payload = direct_payload();
        payload["content"] = json!("");
        payload["attachments"] = json!([{
            "content_type": "image/png",
            "url": "//gchat.qpic.cn/x.png",
            "filename": "x.png",
        }]);

        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(platform.parts.len(), 2);
        assert_eq!(
            platform.parts[1],
            Part::Photo {
                form: crate::event::MediaForm::Still,
                media: Media::new(
                    handle("https://gchat.qpic.cn/x.png"),
                    handle("https://gchat.qpic.cn/x.png"),
                    Some("image/png".to_string()),
                ),
                caption: None,
            }
        );
    }

    #[test]
    fn an_image_only_dispatch_needs_no_content() {
        let mut payload = direct_payload();
        payload.as_object_mut().unwrap().remove("content");
        payload["attachments"] = json!([{
            "content_type": "image/jpeg",
            "url": "https://multimedia.nt.qq.com.cn/a.jpg",
            "filename": "a.jpg",
        }]);

        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(platform.parts.len(), 2);
        assert_eq!(
            platform.parts[1],
            Part::Photo {
                form: crate::event::MediaForm::Still,
                media: Media::new(
                    handle("https://multimedia.nt.qq.com.cn/a.jpg"),
                    handle("https://multimedia.nt.qq.com.cn/a.jpg"),
                    Some("image/jpeg".to_string()),
                ),
                caption: None,
            }
        );
    }

    #[test]
    fn a_bare_image_type_is_still_a_photo() {
        let mut payload = direct_payload();
        payload["attachments"] = json!([{
            "content_type": "image",
            "url": "https://multimedia.nt.qq.com.cn/a",
        }]);

        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            platform.parts[1],
            Part::Photo {
                form: crate::event::MediaForm::Still,
                media: Media::new(
                    handle("https://multimedia.nt.qq.com.cn/a"),
                    handle("https://multimedia.nt.qq.com.cn/a"),
                    Some("image/jpeg".to_string()),
                ),
                caption: None,
            }
        );
    }

    #[test]
    fn a_photo_with_an_empty_type_falls_back_to_the_filename() {
        let mut payload = direct_payload();
        payload["attachments"] = json!([{
            "url": "https://multimedia.nt.qq.com.cn/a",
            "filename": "a.PNG",
        }]);

        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            platform.parts[1],
            Part::Photo {
                form: crate::event::MediaForm::Still,
                media: Media::new(
                    handle("https://multimedia.nt.qq.com.cn/a"),
                    handle("https://multimedia.nt.qq.com.cn/a"),
                    Some("image/png".to_string()),
                ),
                caption: None,
            }
        );
    }

    #[test]
    fn a_voice_attachment_prefers_the_wav_and_keeps_the_asr_text() {
        let mut payload = direct_payload();
        payload["attachments"] = json!([{
            "content_type": "voice",
            "url": "https://multimedia.nt.qq.com.cn/a.silk",
            "voice_wav_url": "//multimedia.nt.qq.com.cn/a.wav",
            "asr_refer_text": "你好",
        }]);

        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            platform.parts[1],
            Part::Voice {
                media: Media::new(
                    handle("https://multimedia.nt.qq.com.cn/a.wav"),
                    handle("https://multimedia.nt.qq.com.cn/a.wav"),
                    Some("audio/wav".to_string()),
                ),
                duration_s: None,
                caption: Some("你好".to_string()),
            }
        );
    }

    #[test]
    fn an_unclassified_attachment_becomes_a_document() {
        let mut payload = direct_payload();
        payload["attachments"] = json!([{
            "content_type": "application/pdf",
            "url": "https://multimedia.nt.qq.com.cn/a.pdf",
            "filename": "a.pdf",
        }]);

        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            platform.parts[1],
            Part::Document {
                media: Media::new(
                    handle("https://multimedia.nt.qq.com.cn/a.pdf"),
                    handle("https://multimedia.nt.qq.com.cn/a.pdf"),
                    Some("application/pdf".to_string()),
                ),
                file_name: Some("a.pdf".to_string()),
                caption: None,
            }
        );
    }

    #[test]
    fn an_attachment_without_a_url_is_skipped() {
        let mut payload = direct_payload();
        payload["attachments"] = json!([{ "content_type": "image/png" }]);

        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, payload))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            platform.parts,
            vec![Part::Text {
                text: "hi".to_string(),
                entities: vec![],
            }]
        );
    }
}
