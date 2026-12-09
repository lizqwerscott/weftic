//! Access gate: who may start a turn at all.
//!
//! Default deny — a principal must be listed, or match one of the sender cells
//! configured for its chat. A denied message is dropped silently (no refusal
//! text, no turn); the caller still records it for audit/dedup.

use std::sync::Arc;

use arc_swap::ArcSwap;
use serde::Deserialize;

use crate::channel::{Channel, ChannelChatType, DeliveryTarget};
use crate::event::{Envelope, Event, EventOrigin, Part};

/// One cell of the admission matrix: who may open a turn here without
/// addressing the bot.
///
/// `ignore` (the default) means nobody — the hard trigger is the only way in.
/// `soft` lets the cheap lexical candidate filter below decide: obvious noise
/// stays out, everything that might be for the bot reaches the Router.
/// `allow` means everyone in the chat. A list means exactly those senders; in
/// the config file it may hold `[people]` names, which are expanded to
/// `channel:id` principals before the gate sees them.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Waiver {
    /// No one; only an addressed message opens a turn.
    #[default]
    Nobody,
    /// Everyone in the chat.
    Everyone,
    /// The lexical candidate filter decides per message.
    Soft,
    /// Only these principals, e.g. `telegram:123456`.
    Senders(Vec<String>),
}

impl Waiver {
    /// Whether `sender` (a `channel:id` principal) may open a turn here.
    pub fn allows(&self, sender: &str) -> bool {
        match self {
            Self::Nobody | Self::Soft => false,
            Self::Everyone => true,
            Self::Senders(senders) => senders.iter().any(|entry| entry == sender),
        }
    }
}

impl<'de> Deserialize<'de> for Waiver {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Word(String),
            Senders(Vec<String>),
        }

        match Raw::deserialize(deserializer)? {
            Raw::Word(word) => match word.as_str() {
                "ignore" => Ok(Self::Nobody),
                "soft" => Ok(Self::Soft),
                "allow" => Ok(Self::Everyone),
                other => Err(serde::de::Error::custom(format!(
                    "expected `ignore`, `soft`, `allow`, or a list of `channel:id` accounts, got `{other}`"
                ))),
            },
            Raw::Senders(senders) => Ok(Self::Senders(senders)),
        }
    }
}

/// Surface + per-group access policy, loaded from `[access]`.
#[derive(Debug, Default, Clone, PartialEq, Eq, Deserialize)]
pub struct AccessPolicy {
    /// Principals allowed to open a DM, e.g. `telegram:123456`.
    #[serde(default)]
    pub dm_allow: Vec<String>,
    /// Groups the bot participates in.
    #[serde(default)]
    pub groups: Vec<GroupAccess>,
    /// Cells for groups that are not in `groups`. An unlisted DM stays governed
    /// by `dm_allow`; this only speaks about chats discovered at runtime.
    #[serde(default)]
    pub unlisted: UnlistedAccess,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GroupAccess {
    /// Group target id, e.g. `telegram:-100123`.
    pub id: String,
    /// Members that must be ignored, e.g. `telegram:999`; default is allow-all.
    #[serde(default)]
    pub deny: Vec<String>,
    /// Who may open a turn here without addressing the bot. An addressed
    /// message is always admitted in a listed group, and an un-addressed one
    /// always keeps its bytes; this only lifts the trigger requirement.
    #[serde(default)]
    pub unaddressed: Waiver,
}

/// The cells of an unlisted chat, split by whether the message addresses the
/// bot. Both default to `ignore`, so an unlisted chat admits nothing.
#[derive(Debug, Default, Clone, PartialEq, Eq, Deserialize)]
pub struct UnlistedAccess {
    /// A message that @s the bot, replies to it, is a `/command`, or answers a
    /// known Thread.
    #[serde(default)]
    pub addressed: Waiver,
    /// A message that does not address the bot. Only matches when the bot can
    /// read the whole chat (no privacy mode), which is why it stays off.
    #[serde(default)]
    pub unaddressed: Waiver,
}

/// The live policy: one immutable snapshot, swapped whole when the operator
/// edits the rules. Readers never block and never see a half-applied edit.
pub struct AccessStore {
    policy: ArcSwap<AccessPolicy>,
}

impl AccessStore {
    pub fn new(policy: AccessPolicy) -> Self {
        Self {
            policy: ArcSwap::from_pointee(policy),
        }
    }

    pub fn policy(&self) -> Arc<AccessPolicy> {
        self.policy.load_full()
    }

    pub fn replace(&self, policy: AccessPolicy) {
        self.policy.store(Arc::new(policy));
    }
}

impl Default for AccessStore {
    fn default() -> Self {
        Self::new(AccessPolicy::default())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    Granted,
    Denied,
}

/// What the caller knows about the message this one replies to.
///
/// Neither fact is in the event itself. Thread membership lives in the
/// database, and QQ inlines a quoted message without naming its author, so
/// "this answers the bot" has to come from the gateway's own outbound record.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReplyContext {
    /// The parent message already belongs to a Thread the bot knows.
    pub in_thread: bool,
    /// The parent message is one this bot sent.
    pub quotes_the_bot: bool,
}

impl ReplyContext {
    /// Whether the reply itself is an explicit address to the bot.
    ///
    /// Continuing a Thread counts because the bot already took part in that
    /// conversation, and so does answering its own message — even on a channel
    /// that hides the author.
    pub fn addressed(self) -> bool {
        self.in_thread || self.quotes_the_bot
    }
}

impl AccessPolicy {
    pub fn decide(&self, event: &Event) -> Admission {
        self.decide_with_thread_names(event, ReplyContext::default(), &[])
    }

    /// Whether the sender explicitly addressed the bot, independent of whether
    /// the chat itself is admitted. DMs and the WebUI are always addressed;
    /// a group message must mention / reply to / name the bot or start with a
    /// slash. This is the Router's `explicit` signal; it is not the admission
    /// result (a soft-trigger candidate is admitted without being addressed).
    pub fn addressed(&self, event: &Event, names: &[String]) -> bool {
        let EventOrigin::Platform(platform) = &event.origin else {
            return false;
        };
        match platform.target.channel() {
            Channel::Webui => true,
            _ => match platform.target.chat_type() {
                ChannelChatType::Direct => true,
                ChannelChatType::Group => triggers(&platform.envelope, &platform.parts, names),
            },
        }
    }

    /// Admission for a group message that answers a message the caller could
    /// resolve — one in a known Thread, or one the bot itself sent.
    ///
    /// A reply is an explicit act of joining that conversation even when it
    /// neither mentions the bot nor starts with a slash. The caller resolves
    /// the parent through `message_refs` first; an unresolved parent is still
    /// not a trigger, so an ordinary side reply stays denied.
    ///
    /// `names` are the configured names the bot answers to when a message opens
    /// with them. The platform username is always checked; configured names
    /// cover bots (and displays) that have no username in the event.
    pub fn decide_with_thread_names(
        &self,
        event: &Event,
        reply: ReplyContext,
        names: &[String],
    ) -> Admission {
        let EventOrigin::Platform(platform) = &event.origin else {
            // Runtime events are produced internally, not by an external principal.
            return Admission::Granted;
        };

        let target = &platform.target;

        match target.channel() {
            // The local entry is implicitly the owner.
            Channel::Webui => Admission::Granted,
            _ => match target.chat_type() {
                ChannelChatType::Direct => self.decide_direct(target),
                ChannelChatType::Group => {
                    self.decide_group(target, &platform.envelope, &platform.parts, reply, names)
                }
            },
        }
    }

    /// Whether the chat itself is admitted, ignoring the group trigger rules.
    ///
    /// A listed group's un-addressed message opens no turn, but it still
    /// belongs to a conversation the bot is allowed to watch: it is stored and
    /// shown to the model through `read_thread` / `read_trigger`, so its
    /// attachments must be readable rather than dangling `media://` handles.
    /// An unlisted chat, or a sender on the group's deny list, admits nothing
    /// unless one of its `[access]` cells names this sender — not even the
    /// bytes of a message nobody will answer.
    pub fn chat_admitted(&self, event: &Event) -> bool {
        let EventOrigin::Platform(platform) = &event.origin else {
            return true;
        };

        let target = &platform.target;

        match target.channel() {
            Channel::Webui => true,
            _ => match target.chat_type() {
                ChannelChatType::Direct => self.direct_admitted(target),
                ChannelChatType::Group => self.group_admitted(target, &platform.envelope),
            },
        }
    }

    fn decide_direct(&self, target: &DeliveryTarget) -> Admission {
        if self.direct_admitted(target) {
            Admission::Granted
        } else {
            Admission::Denied
        }
    }

    /// The DM half of [`Self::chat_admitted`]: this principal may talk to the bot.
    fn direct_admitted(&self, target: &DeliveryTarget) -> bool {
        self.dm_allow
            .iter()
            .any(|entry| entry == &principal(target))
    }

    /// The group half of [`Self::chat_admitted`]: a listed group is receivable
    /// unless this sender is muted in it; an unlisted chat is receivable only
    /// when one of its cells lets this sender through. Both gates apply to
    /// every message of the chat, whether or not it names the bot.
    fn group_admitted(&self, target: &DeliveryTarget, envelope: &Envelope) -> bool {
        let sender = sender_principal(target, envelope);

        match self.listed_group(target) {
            Some(group) => !group.deny.iter().any(|entry| entry == &sender),
            None => {
                self.unlisted.addressed.allows(&sender)
                    || self.unlisted.unaddressed.allows(&sender)
                    || self.unlisted.unaddressed == Waiver::Soft
            }
        }
    }

    fn listed_group(&self, target: &DeliveryTarget) -> Option<&GroupAccess> {
        self.groups
            .iter()
            .find(|group| group.id == principal(target))
    }

    fn decide_group(
        &self,
        target: &DeliveryTarget,
        envelope: &Envelope,
        parts: &[Part],
        reply: ReplyContext,
        names: &[String],
    ) -> Admission {
        let sender = sender_principal(target, envelope);
        let addressed = reply.addressed() || triggers(envelope, parts, names);

        let Some(group) = self.listed_group(target) else {
            // An unlisted chat has no row to fall back on: its cells decide.
            if addressed {
                return if self.unlisted.addressed.allows(&sender) {
                    Admission::Granted
                } else {
                    Admission::Denied
                };
            }
            return if self.unlisted.unaddressed.allows(&sender)
                || (self.unlisted.unaddressed == Waiver::Soft
                    && soft_candidate(envelope, parts, names))
            {
                Admission::Granted
            } else {
                Admission::Denied
            };
        };

        // The mute list outranks every cell: a muted member is not admitted
        // even by the group's own waiver.
        if group.deny.iter().any(|entry| entry == &sender) {
            return Admission::Denied;
        }

        if addressed {
            return Admission::Granted;
        }

        // An explicit waiver is stronger than the lexical filter below.
        if group.unaddressed.allows(&sender) {
            return Admission::Granted;
        }

        if group.unaddressed == Waiver::Soft && soft_candidate(envelope, parts, names) {
            return Admission::Granted;
        }

        Admission::Denied
    }
}

/// Whether an un-addressed group message is worth a Router look under the
/// `soft` cell. This is a cheap, deterministic filter, not a judgement: it
/// only drops messages that are clearly not for the bot, and lets everything
/// ambiguous through. The Router has the thread and Ticket context to decide.
///
/// Dropped: empty/punctuation-only messages, a message that addresses another
/// person without naming the bot, and a reply to another person without naming
/// the bot. Kept: media, bare links, acknowledgements/laughter, and anything
/// that names the bot. A broadcast such as `@全体成员` is not an address to
/// another person; it only drops when it is the entire message.
fn soft_candidate(envelope: &Envelope, parts: &[Part], names: &[String]) -> bool {
    let has_media = parts.iter().any(|part| !matches!(part, Part::Text { .. }));
    let text = text_of(parts).unwrap_or_default();

    if text_mentions_bot(text, envelope, names) {
        return true;
    }
    if mentions_another_person(envelope, text, names) {
        return false;
    }
    if replies_to_another_person(envelope) {
        return false;
    }
    if has_media {
        return true;
    }

    has_content(&strip_mentions(text))
}

/// Whether any of the bot's names appears anywhere in the text. A message that
/// says "铃喵，你看下" while also @-ing someone else is still for the bot.
fn text_mentions_bot(text: &str, envelope: &Envelope, names: &[String]) -> bool {
    let lower = text.to_lowercase();
    let username = envelope
        .bot
        .as_ref()
        .and_then(|bot| bot.username.as_deref());

    names
        .iter()
        .map(String::as_str)
        .chain(username)
        .any(|name| !name.is_empty() && lower.contains(&name.to_lowercase()))
}

/// Whether the message addresses someone who is not the bot. A broadcast
/// (`@全体成员` / `@all`) is not a person and does not count.
fn mentions_another_person(envelope: &Envelope, text: &str, names: &[String]) -> bool {
    let structured = envelope.mentions.iter().any(|mention| {
        !mention.is_self
            && !is_broadcast(&mention.name)
            && !is_broadcast(&mention.username.clone().unwrap_or_default())
    });
    if structured {
        return true;
    }

    mention_tokens(text)
        .into_iter()
        .filter(|token| !is_broadcast(token))
        .any(|token| {
            !names
                .iter()
                .any(|name| token.eq_ignore_ascii_case(name.trim_start_matches('@')))
        })
}

/// Whether this message replies to a known person who is not the bot. A reply
/// whose author the platform hid (QQ) is not treated as another person.
fn replies_to_another_person(envelope: &Envelope) -> bool {
    let Some(bot_id) = envelope.bot.as_ref().map(|bot| bot.platform_id.as_str()) else {
        return false;
    };

    if let Some(reply) = &envelope.reply_to {
        let sender = reply.sender_platform_id.as_str();
        if !sender.is_empty() && sender != bot_id {
            return true;
        }
    }
    if let Some(reply) = &envelope.external_reply
        && let Some(sender) = reply.sender_platform_id()
        && !sender.is_empty()
        && sender != bot_id
    {
        return true;
    }

    false
}

fn is_broadcast(name: &str) -> bool {
    matches!(
        name.trim().trim_start_matches('@').to_lowercase().as_str(),
        "全体成员" | "all" | "everyone" | "所有人"
    )
}

/// `@name` tokens in plain text. The platform mention entities already cover
/// Telegram; this catches QQ, which only synthesizes the bot's own mention.
fn mention_tokens(text: &str) -> Vec<&str> {
    mention_spans(text)
        .into_iter()
        .map(|(start, end)| &text[start + 1..end])
        .collect()
}

fn strip_mentions(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    for (start, end) in mention_spans(text) {
        out.push_str(&text[cursor..start]);
        cursor = end;
    }
    out.push_str(&text[cursor..]);
    out
}

/// Byte spans of `@name` occurrences. An `@` preceded by an ASCII word
/// character, `/`, or `:` is an email/URL fragment, not a mention.
fn mention_spans(text: &str) -> Vec<(usize, usize)> {
    let mut spans = Vec::new();
    let mut chars = text.char_indices().peekable();

    while let Some((index, character)) = chars.next() {
        if character != '@' || !starts_mention(text, index) {
            continue;
        }
        let mut end = index + 1;
        while let Some(&(next_index, next)) = chars.peek() {
            if next.is_whitespace() || is_mention_delimiter(next) {
                break;
            }
            chars.next();
            end = next_index + next.len_utf8();
        }
        if end > index + 1 {
            spans.push((index, end));
        }
    }

    spans
}

fn starts_mention(text: &str, index: usize) -> bool {
    text[..index].chars().next_back().is_none_or(|previous| {
        !(previous.is_ascii_alphanumeric() || matches!(previous, '/' | ':' | '.' | '_' | '@'))
    })
}

fn is_mention_delimiter(character: char) -> bool {
    (character.is_ascii_punctuation() && !matches!(character, '_' | '-'))
        || "，。！？、；：…—·“”‘’（）【】《》〈〉「」『』".contains(character)
}

/// Whether the text has anything besides whitespace, mention markers, and
/// punctuation. Emoji count as content; a bare sticker/reaction byte does not.
fn has_content(text: &str) -> bool {
    text.chars()
        .any(|character| !character.is_whitespace() && !is_punctuation(character))
}

fn is_punctuation(character: char) -> bool {
    character.is_ascii_punctuation()
        || "，。！？、；：…—·～“”‘’（）【】《》〈〉「」『』".contains(character)
}

/// `channel:target_id`, the same shape as `[permissions].owner` entries.
fn principal(target: &DeliveryTarget) -> String {
    format!("{}:{}", target.channel(), target.target_id())
}

/// `channel:sender_platform_id`, the shape the cells and deny lists use.
fn sender_principal(target: &DeliveryTarget, envelope: &Envelope) -> String {
    format!("{}:{}", target.channel(), envelope.sender_platform_id)
}

/// A group message wakes the bot when it mentions the bot, replies to the
/// bot, starts with one of the bot's names, or is a `/command`; anything else
/// is dropped without opening a turn.
fn triggers(envelope: &Envelope, parts: &[Part], names: &[String]) -> bool {
    if envelope.mentions.iter().any(|mention| mention.is_self) {
        return true;
    }

    if envelope
        .bot
        .as_ref()
        .is_some_and(|bot| envelope.replies_to(&bot.platform_id))
    {
        return true;
    }

    text_of(parts).is_some_and(|text| {
        let text = text.trim_start();
        text.starts_with('/') || starts_with_bot_name(text, envelope.bot.as_ref(), names)
    })
}

/// Whether a message opens with a name the bot answers to, followed by a
/// separator. `@name` without a mention entity behaves the same as a plain
/// `name`: the separator is what makes the name an address rather than the
/// first word of an ordinary sentence.
fn starts_with_bot_name(text: &str, bot: Option<&crate::event::BotRef>, names: &[String]) -> bool {
    // A name still opens the message when it is quoted or follows an
    // interjection mark: 「铃喵」今天上线吗, ……铃喵, “铃喵”. Leading
    // punctuation carries no content, so it does not hide the call. This
    // also strips a leading '@' (an ASCII punctuation character).
    let text = text.trim_start_matches(|character: char| {
        character.is_whitespace() || is_punctuation(character)
    });
    if names.iter().any(|name| starts_with_name(text, name)) {
        return true;
    }

    bot.and_then(|bot| bot.username.as_deref())
        .is_some_and(|name| starts_with_name(text, name))
}

fn starts_with_name(text: &str, name: &str) -> bool {
    let name = name.trim().trim_start_matches('@');
    if name.is_empty() {
        return false;
    }

    let Some(head) = text.get(..name.len()) else {
        return false;
    };
    if !head.eq_ignore_ascii_case(name) {
        return false;
    }

    // Calling the bot by name and immediately asking a question is the common
    // shape in Chinese chat ("小冰，你觉得呢"), where the separator is a comma
    // rather than a space. A bare name is a call too; only a name glued to the
    // next word ("小冰球") is part of an ordinary sentence.
    text[name.len()..]
        .chars()
        .next()
        .is_none_or(|next| next.is_whitespace() || is_mention_delimiter(next))
}

fn text_of(parts: &[Part]) -> Option<&str> {
    parts.iter().find_map(|part| match part {
        Part::Text { text, .. } => Some(text.as_str()),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::Channel;
    use figment::{Figment, providers::Serialized};

    use crate::event::{ActorRef, BotRef, Media, MediaHandle, Mention, ReplyRef};

    fn bot() -> BotRef {
        BotRef {
            actor: ActorRef::new("member_bot"),
            platform_id: "424242".to_string(),
            username: Some("weftic_bot".to_string()),
        }
    }

    fn platform_event(target: DeliveryTarget, text: &str) -> Event {
        Event::platform_text(target, ActorRef::new("member_x"), "0".to_string(), text)
    }

    fn envelope_mut(event: &mut Event) -> &mut Envelope {
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        &mut platform.envelope
    }

    fn direct(chat: &str) -> DeliveryTarget {
        DeliveryTarget::direct(Channel::Telegram, "default", chat)
    }

    fn group(chat: &str) -> DeliveryTarget {
        DeliveryTarget::group(Channel::Telegram, "default", chat)
    }

    fn policy(dm_allow: &[&str], groups: &[(&str, &[&str])]) -> AccessPolicy {
        AccessPolicy {
            dm_allow: dm_allow.iter().map(|s| s.to_string()).collect(),
            groups: groups
                .iter()
                .map(|(id, deny)| GroupAccess {
                    id: id.to_string(),
                    deny: deny.iter().map(|s| s.to_string()).collect(),
                    unaddressed: Default::default(),
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn webui_is_always_granted() {
        let event = platform_event(
            DeliveryTarget::direct(Channel::Webui, "default", "webui"),
            "hi",
        );

        assert_eq!(AccessPolicy::default().decide(&event), Admission::Granted);
    }

    #[test]
    fn a_listed_dm_is_granted() {
        let policy = policy(&["telegram:123456"], &[]);
        let event = platform_event(direct("123456"), "hi");

        assert_eq!(policy.decide(&event), Admission::Granted);
    }

    #[test]
    fn an_unlisted_dm_is_denied() {
        let event = platform_event(direct("999"), "hi");

        assert_eq!(AccessPolicy::default().decide(&event), Admission::Denied);
    }

    #[test]
    fn an_unlisted_group_is_denied() {
        let mut event = platform_event(group("-100"), "@weftic_bot hi");
        envelope_mut(&mut event).mentions.push(Mention {
            actor: Some(ActorRef::new("member_bot")),
            platform_id: Some("424242".to_string()),
            username: Some("weftic_bot".to_string()),
            name: "weftic_bot".to_string(),
            is_bot: true,
            is_self: true,
        });

        assert_eq!(AccessPolicy::default().decide(&event), Admission::Denied);
    }

    #[test]
    fn a_listed_group_without_a_trigger_is_denied() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let event = platform_event(group("-100"), "just chatting");

        assert_eq!(policy.decide(&event), Admission::Denied);
    }

    #[test]
    fn a_listed_group_admits_its_chat_even_without_a_trigger() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let event = platform_event(group("-100"), "just chatting");

        // No turn opens, but the chat is allowed: its record keeps its bytes.
        assert_eq!(policy.decide(&event), Admission::Denied);
        assert!(policy.chat_admitted(&event));
    }

    #[test]
    fn an_unlisted_group_admits_no_chat() {
        let event = platform_event(group("-100"), "just chatting");

        assert_eq!(AccessPolicy::default().decide(&event), Admission::Denied);
        assert!(!AccessPolicy::default().chat_admitted(&event));
    }

    #[test]
    fn a_denied_member_admits_no_chat() {
        let policy = policy(&[], &[("telegram:-100", &["telegram:0"])]);
        let event = platform_event(group("-100"), "just chatting");

        assert!(!policy.chat_admitted(&event));
    }

    #[test]
    fn a_listed_dm_admits_its_chat() {
        let policy = policy(&["telegram:123456"], &[]);
        let event = platform_event(direct("123456"), "hi");

        assert!(policy.chat_admitted(&event));
    }

    #[test]
    fn an_unlisted_dm_admits_no_chat() {
        let event = platform_event(direct("999"), "hi");

        assert!(!AccessPolicy::default().chat_admitted(&event));
    }

    #[test]
    fn the_webui_admits_its_chat() {
        let event = platform_event(
            DeliveryTarget::direct(Channel::Webui, "default", "webui"),
            "hi",
        );

        assert!(AccessPolicy::default().chat_admitted(&event));
    }

    #[test]
    fn a_mention_of_the_bot_triggers_a_listed_group() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let mut event = platform_event(group("-100"), "@weftic_bot hi");
        envelope_mut(&mut event).mentions.push(Mention {
            actor: Some(ActorRef::new("member_bot")),
            platform_id: Some("424242".to_string()),
            username: Some("weftic_bot".to_string()),
            name: "weftic_bot".to_string(),
            is_bot: true,
            is_self: true,
        });

        assert_eq!(policy.decide(&event), Admission::Granted);
    }

    #[test]
    fn a_reply_to_the_bot_triggers_a_listed_group() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let mut event = platform_event(group("-100"), "and then?");
        let envelope = envelope_mut(&mut event);
        envelope.bot = Some(bot());
        envelope.reply_to = Some(ReplyRef {
            message_id: "7".to_string(),
            sender: ActorRef::new("member_bot"),
            sender_name: "weftic_bot".to_string(),
            sender_platform_id: "424242".to_string(),
            snippet: None,
        });

        assert_eq!(policy.decide(&event), Admission::Granted);
    }

    #[test]
    fn a_reply_inside_a_known_thread_triggers_a_listed_group() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let mut event = platform_event(group("-100"), "and then?");
        let envelope = envelope_mut(&mut event);
        envelope.reply_to = Some(ReplyRef {
            message_id: "7".to_string(),
            sender: ActorRef::new("member_alice"),
            sender_name: "Alice".to_string(),
            sender_platform_id: "111".to_string(),
            snippet: None,
        });

        // Without the Thread resolution the reply is an ordinary side message;
        // with it, answering a message in the Thread is an explicit trigger.
        assert_eq!(policy.decide(&event), Admission::Denied);
        assert_eq!(
            policy.decide_with_thread_names(
                &event,
                ReplyContext {
                    in_thread: true,
                    ..Default::default()
                },
                &[]
            ),
            Admission::Granted
        );
    }

    #[test]
    fn a_direct_message_is_explicit() {
        let event = platform_event(direct("123456"), "hi");

        assert!(AccessPolicy::default().addressed(&event, &[]));
    }

    #[test]
    fn an_unaddressed_group_message_is_not_explicit() {
        let event = platform_event(group("-100"), "just chatting");

        assert!(!AccessPolicy::default().addressed(&event, &[]));
    }

    #[test]
    fn a_mention_makes_a_group_message_explicit() {
        let mut event = platform_event(group("-100"), "@weftic_bot hi");
        envelope_mut(&mut event).mentions.push(Mention {
            actor: Some(ActorRef::new("member_bot")),
            platform_id: Some("424242".to_string()),
            username: Some("weftic_bot".to_string()),
            name: "weftic_bot".to_string(),
            is_bot: true,
            is_self: true,
        });

        assert!(AccessPolicy::default().addressed(&event, &[]));
    }

    #[test]
    fn a_name_prefix_makes_a_group_message_explicit() {
        let event = platform_event(group("-100"), "铃喵 今天上线吗");

        assert!(AccessPolicy::default().addressed(&event, &["铃喵".to_string()]));
    }

    #[test]
    fn a_reply_to_the_bot_makes_a_group_message_explicit() {
        let mut event = platform_event(group("-100"), "and then?");
        let envelope = envelope_mut(&mut event);
        envelope.bot = Some(bot());
        envelope.reply_to = Some(ReplyRef {
            message_id: "7".to_string(),
            sender: ActorRef::new("member_bot"),
            sender_name: "weftic_bot".to_string(),
            sender_platform_id: "424242".to_string(),
            snippet: None,
        });

        assert!(AccessPolicy::default().addressed(&event, &[]));
    }

    #[test]
    fn a_reply_to_the_bot_counts_when_the_platform_hides_the_author() {
        // QQ inlines the quoted message but leaves its author empty, and its
        // envelope carries no bot ref at all: the event alone can never say
        // the bot was addressed. The caller fills that in from the gateway's
        // own outbound record, so the reply has to pass without an @ or slash.
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let mut event = platform_event(group("-100"), "这个换B站的 我去看看");
        envelope_mut(&mut event).reply_to = Some(ReplyRef {
            message_id: "REFIDX_bot".to_string(),
            sender: ActorRef::new(""),
            sender_name: String::new(),
            sender_platform_id: String::new(),
            snippet: None,
        });

        assert_eq!(policy.decide(&event), Admission::Denied);
        assert_eq!(
            policy.decide_with_thread_names(
                &event,
                ReplyContext {
                    quotes_the_bot: true,
                    ..Default::default()
                },
                &[]
            ),
            Admission::Granted
        );
    }

    #[test]
    fn a_command_triggers_a_listed_group() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let event = platform_event(group("-100"), "/status");

        assert_eq!(policy.decide(&event), Admission::Granted);
    }

    #[test]
    fn a_name_prefix_triggers_a_listed_group() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let event = platform_event(group("-100"), "铃喵 今天上线吗");
        let names = vec!["铃喵".to_string()];

        assert_eq!(
            policy.decide_with_thread_names(&event, ReplyContext::default(), &names),
            Admission::Granted
        );
    }

    #[test]
    fn a_configured_name_prefix_is_not_a_trigger_without_the_names() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let event = platform_event(group("-100"), "铃喵 今天上线吗");

        assert_eq!(policy.decide(&event), Admission::Denied);
    }

    #[test]
    fn a_name_prefix_with_punctuation_is_a_call() {
        // The usual Chinese shape: the name, a comma, then the question. A
        // whitespace-only separator would drop this message entirely.
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let event = platform_event(group("-100"), "铃喵，今天上线吗");
        let names = vec!["铃喵".to_string()];

        assert!(AccessPolicy::default().addressed(&event, &names));
        assert_eq!(
            policy.decide_with_thread_names(&event, ReplyContext::default(), &names),
            Admission::Granted
        );
    }

    #[test]
    fn a_bare_bot_name_is_a_call() {
        let event = platform_event(group("-100"), "铃喵");

        assert!(AccessPolicy::default().addressed(&event, &["铃喵".to_string()]));
    }

    #[test]
    fn a_quoted_bot_name_is_a_call() {
        // Leading punctuation is how a name gets quoted or prefixed by an
        // interjection mark; it does not turn the call into an ordinary
        // sentence.
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let names = vec!["铃喵".to_string()];
        for text in ["「铃喵」今天上线吗", "……铃喵，在吗", "“铃喵” 在吗"]
        {
            let event = platform_event(group("-100"), text);
            assert!(AccessPolicy::default().addressed(&event, &names), "{text}");
            assert_eq!(
                policy.decide_with_thread_names(&event, ReplyContext::default(), &names),
                Admission::Granted,
                "{text}"
            );
        }
    }

    #[test]
    fn a_name_glued_to_the_next_word_is_not_a_call() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let event = platform_event(group("-100"), "铃喵喵今天上线吗");
        let names = vec!["铃喵".to_string()];

        assert!(!AccessPolicy::default().addressed(&event, &names));
        assert_eq!(
            policy.decide_with_thread_names(&event, ReplyContext::default(), &names),
            Admission::Denied
        );
    }

    #[test]
    fn a_bot_username_prefix_triggers_a_listed_group() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let mut event = platform_event(group("-100"), "weftic_bot hi");
        envelope_mut(&mut event).bot = Some(bot());

        assert_eq!(policy.decide(&event), Admission::Granted);
    }

    #[test]
    fn a_bot_username_prefix_is_case_insensitive_and_accepts_at() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let mut event = platform_event(group("-100"), "  @Weftic_Bot hi");
        envelope_mut(&mut event).bot = Some(bot());

        assert_eq!(policy.decide(&event), Admission::Granted);
    }

    #[test]
    fn a_bot_username_without_a_separator_is_not_a_trigger() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let mut event = platform_event(group("-100"), "weftic_botter hi");
        envelope_mut(&mut event).bot = Some(bot());

        assert_eq!(policy.decide(&event), Admission::Denied);
    }

    #[test]
    fn a_bot_username_in_the_middle_is_not_a_trigger() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let mut event = platform_event(group("-100"), "hi weftic_bot");
        envelope_mut(&mut event).bot = Some(bot());

        assert_eq!(policy.decide(&event), Admission::Denied);
    }

    fn soft_policy() -> AccessPolicy {
        waiver_policy(Waiver::Soft)
    }

    #[test]
    fn a_hard_trigger_still_wins_with_a_soft_cell() {
        let policy = soft_policy();
        let event = mentioning_bot(platform_event(group("-100"), "@weftic_bot hi"));

        assert_eq!(policy.decide(&event), Admission::Granted);
    }

    #[test]
    fn soft_drops_empty_and_punctuation_only_messages() {
        let policy = soft_policy();

        for text in ["", "？", "。。。", "  ，  "] {
            let event = platform_event(group("-100"), text);
            assert_eq!(policy.decide(&event), Admission::Denied, "text: {text:?}");
        }
    }

    #[test]
    fn soft_keeps_an_ordinary_request_or_acknowledgement() {
        let policy = soft_policy();

        for text in ["这个怎么弄", "能不能帮我看看这个", "收到", "哈哈哈哈"] {
            let event = platform_event(group("-100"), text);
            assert_eq!(policy.decide(&event), Admission::Granted, "text: {text:?}");
        }
    }

    #[test]
    fn soft_drops_a_message_addressed_to_someone_else() {
        let policy = soft_policy();
        let event = platform_event(group("-100"), "@张三 这个怎么弄");

        assert_eq!(policy.decide(&event), Admission::Denied);
    }

    #[test]
    fn soft_keeps_a_message_that_also_names_the_bot() {
        let policy = soft_policy();
        let event = platform_event(group("-100"), "@张三 铃喵 你看下");
        let names = vec!["铃喵".to_string()];

        assert_eq!(
            policy.decide_with_thread_names(&event, ReplyContext::default(), &names),
            Admission::Granted
        );
    }

    #[test]
    fn soft_drops_a_reply_to_another_person() {
        let policy = soft_policy();
        let mut event = platform_event(group("-100"), "这个怎么弄");
        let envelope = envelope_mut(&mut event);
        envelope.bot = Some(bot());
        envelope.reply_to = Some(ReplyRef {
            message_id: "7".to_string(),
            sender: ActorRef::new("member_alice"),
            sender_name: "Alice".to_string(),
            sender_platform_id: "111".to_string(),
            snippet: None,
        });

        assert_eq!(policy.decide(&event), Admission::Denied);
    }

    #[test]
    fn soft_keeps_a_reply_whose_author_is_hidden() {
        let policy = soft_policy();
        let mut event = platform_event(group("-100"), "这个怎么弄");
        let envelope = envelope_mut(&mut event);
        envelope.bot = Some(bot());
        envelope.reply_to = Some(ReplyRef {
            message_id: "7".to_string(),
            sender: ActorRef::new(""),
            sender_name: String::new(),
            sender_platform_id: String::new(),
            snippet: None,
        });

        assert_eq!(policy.decide(&event), Admission::Granted);
    }

    #[test]
    fn soft_keeps_a_bare_link() {
        let policy = soft_policy();
        let event = platform_event(group("-100"), "https://example.com/thing");

        assert_eq!(policy.decide(&event), Admission::Granted);
    }

    #[test]
    fn soft_keeps_media_without_any_text() {
        let policy = soft_policy();
        let mut event = platform_event(group("-100"), "");
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.parts = vec![Part::Sticker {
            form: crate::event::MediaForm::Still,
            origin: crate::event::StickerOrigin::Set,
            label: None,
            emoji: None,
            media: Media::new(
                MediaHandle("handle".to_string()),
                MediaHandle("unique".to_string()),
                None,
            ),
        }];

        assert_eq!(policy.decide(&event), Admission::Granted);
    }

    #[test]
    fn soft_treats_a_broadcast_as_no_address() {
        let policy = soft_policy();

        let only_broadcast = platform_event(group("-100"), "@全体成员");
        assert_eq!(policy.decide(&only_broadcast), Admission::Denied);

        let with_body = platform_event(group("-100"), "@全体成员 今晚发版");
        assert_eq!(policy.decide(&with_body), Admission::Granted);
    }

    #[test]
    fn soft_is_not_an_everyone_waiver() {
        let policy = soft_policy();

        let noise = platform_event(group("-100"), "？？");
        assert_eq!(policy.decide(&noise), Admission::Denied);
        assert!(policy.chat_admitted(&noise));

        let candidate = platform_event(group("-100"), "这个怎么弄");
        assert_eq!(policy.decide(&candidate), Admission::Granted);
    }

    #[test]
    fn an_explicit_sender_waiver_outranks_soft() {
        let policy = waiver_policy(Waiver::Senders(vec!["telegram:0".to_string()]));
        let event = platform_event(group("-100"), "？？");

        assert_eq!(policy.decide(&event), Admission::Granted);
    }

    #[test]
    fn soft_works_for_the_unlisted_cell() {
        let policy = AccessPolicy {
            unlisted: UnlistedAccess {
                addressed: Waiver::Nobody,
                unaddressed: Waiver::Soft,
            },
            ..Default::default()
        };

        let candidate = platform_event(group("-100"), "这个怎么弄");
        assert_eq!(policy.decide(&candidate), Admission::Granted);
        assert!(policy.chat_admitted(&candidate));

        let noise = platform_event(group("-100"), "？？");
        assert_eq!(policy.decide(&noise), Admission::Denied);
    }

    #[test]
    fn a_denied_member_is_dropped_before_the_trigger_check() {
        let policy = policy(&[], &[("telegram:-100", &["telegram:999"])]);
        let mut event = platform_event(group("-100"), "@weftic_bot hi");
        let envelope = envelope_mut(&mut event);
        envelope.sender_platform_id = "999".to_string();
        envelope.mentions.push(Mention {
            actor: Some(ActorRef::new("member_bot")),
            platform_id: Some("424242".to_string()),
            username: Some("weftic_bot".to_string()),
            name: "weftic_bot".to_string(),
            is_bot: true,
            is_self: true,
        });

        assert_eq!(policy.decide(&event), Admission::Denied);
    }
    fn waiver_policy(waiver: Waiver) -> AccessPolicy {
        AccessPolicy {
            groups: vec![GroupAccess {
                id: "telegram:-100".to_string(),
                deny: Vec::new(),
                unaddressed: waiver,
            }],
            ..Default::default()
        }
    }

    #[derive(Debug, Deserialize)]
    struct Cell {
        cell: Waiver,
    }

    fn cell(value: serde_json::Value) -> Result<Cell, String> {
        Figment::new()
            .merge(Serialized::defaults(value))
            .extract()
            .map_err(|error| error.to_string())
    }

    #[test]
    fn a_cell_reads_ignore_soft_allow_or_a_sender_list() {
        assert_eq!(
            cell(serde_json::json!({"cell": "ignore"})).unwrap().cell,
            Waiver::Nobody
        );
        assert_eq!(
            cell(serde_json::json!({"cell": "soft"})).unwrap().cell,
            Waiver::Soft
        );
        assert_eq!(
            cell(serde_json::json!({"cell": "allow"})).unwrap().cell,
            Waiver::Everyone
        );
        assert_eq!(
            cell(serde_json::json!({"cell": ["telegram:1"]}))
                .unwrap()
                .cell,
            Waiver::Senders(vec!["telegram:1".to_string()])
        );
    }

    #[test]
    fn an_unknown_cell_word_is_named_in_the_error() {
        use serde::de::{IntoDeserializer, value::Error as ValueError};

        let error = Waiver::deserialize("everyone".into_deserializer())
            .map_err(|error: ValueError| error)
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "expected `ignore`, `soft`, `allow`, or a list of `channel:id` accounts, got `everyone`"
        );
    }

    fn mentioning_bot(mut event: Event) -> Event {
        envelope_mut(&mut event).mentions.push(Mention {
            actor: Some(ActorRef::new("member_bot")),
            platform_id: Some("424242".to_string()),
            username: Some("weftic_bot".to_string()),
            name: "weftic_bot".to_string(),
            is_bot: true,
            is_self: true,
        });
        event
    }

    #[test]
    fn a_named_sender_opens_a_listed_group_without_a_trigger() {
        let policy = waiver_policy(Waiver::Senders(vec!["telegram:0".to_string()]));
        let event = platform_event(group("-100"), "just chatting");

        assert_eq!(policy.decide(&event), Admission::Granted);
        assert!(policy.chat_admitted(&event));
    }

    #[test]
    fn a_named_sender_does_not_open_the_group_for_others() {
        let policy = waiver_policy(Waiver::Senders(vec!["telegram:999".to_string()]));
        let event = platform_event(group("-100"), "just chatting");

        assert_eq!(policy.decide(&event), Admission::Denied);
        assert!(policy.chat_admitted(&event));
    }

    #[test]
    fn an_everyone_waiver_opens_the_whole_group() {
        let policy = waiver_policy(Waiver::Everyone);
        let event = platform_event(group("-100"), "just chatting");

        assert_eq!(policy.decide(&event), Admission::Granted);
    }

    #[test]
    fn the_deny_list_outranks_the_waiver() {
        let mut policy = waiver_policy(Waiver::Everyone);
        policy.groups[0].deny = vec!["telegram:0".to_string()];
        let event = platform_event(group("-100"), "just chatting");

        assert_eq!(policy.decide(&event), Admission::Denied);
        assert!(!policy.chat_admitted(&event));
    }

    #[test]
    fn an_unlisted_group_cell_admits_an_unaddressed_message() {
        let policy = AccessPolicy {
            unlisted: UnlistedAccess {
                addressed: Waiver::Nobody,
                unaddressed: Waiver::Senders(vec!["telegram:0".to_string()]),
            },
            ..Default::default()
        };
        let event = platform_event(group("-100"), "just chatting");

        assert_eq!(policy.decide(&event), Admission::Granted);
        assert!(policy.chat_admitted(&event));
    }

    #[test]
    fn an_unlisted_group_cell_admits_an_addressed_message() {
        let policy = AccessPolicy {
            unlisted: UnlistedAccess {
                addressed: Waiver::Everyone,
                unaddressed: Waiver::Nobody,
            },
            ..Default::default()
        };
        let event = mentioning_bot(platform_event(group("-100"), "@weftic_bot hi"));

        assert_eq!(policy.decide(&event), Admission::Granted);
        assert!(policy.chat_admitted(&event));
    }

    #[test]
    fn an_unlisted_group_without_a_matching_cell_denies_a_mention() {
        let event = mentioning_bot(platform_event(group("-100"), "@weftic_bot hi"));

        assert_eq!(AccessPolicy::default().decide(&event), Admission::Denied);
    }

    #[test]
    fn a_waived_message_is_granted_before_soft() {
        let policy = waiver_policy(Waiver::Senders(vec!["telegram:0".to_string()]));
        let event = platform_event(group("-100"), "just chatting");

        assert_eq!(policy.decide(&event), Admission::Granted);
    }
}
