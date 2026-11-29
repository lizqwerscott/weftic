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
    /// Only these principals, e.g. `telegram:123456`.
    Senders(Vec<String>),
}

impl Waiver {
    /// Whether `sender` (a `channel:id` principal) may open a turn here.
    pub fn allows(&self, sender: &str) -> bool {
        match self {
            Self::Nobody => false,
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
                "allow" => Ok(Self::Everyone),
                other => Err(serde::de::Error::custom(format!(
                    "expected `ignore`, `allow`, or a list of `channel:id` accounts, got `{other}`"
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
    /// A group message that names the bot (or matches a router watch) without
    /// a hard trigger; the judge decides whether the router should see it.
    NeedsReview,
}

/// The soft-trigger inputs: configured bot names and whether the thread has an
/// active watch. The hard triggers are checked first and never need this.
#[derive(Debug, Clone, Copy)]
pub struct SoftTrigger<'a> {
    pub names: &'a [String],
    pub watch: bool,
    /// The thread saw a router turn recently, so an un-addressed message may be
    /// a follow-up to that conversation.
    pub followup: bool,
    /// A cheap lexical score (question / direct request) crossed its threshold.
    pub heuristic: bool,
}

impl AccessPolicy {
    pub fn decide(&self, event: &Event) -> Admission {
        self.decide_with(event, None)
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

    /// Admission with the optional soft-trigger layer. `soft = None` is the
    /// plain hard-trigger policy (what tests and disabled configs see).
    pub fn decide_with(&self, event: &Event, soft: Option<SoftTrigger<'_>>) -> Admission {
        self.decide_with_thread(event, soft, false)
    }

    /// Admission for a group message that answers a message in a known Thread.
    ///
    /// A reply is an explicit act of joining that conversation even when it
    /// neither mentions the bot nor starts with a slash. The caller resolves
    /// the parent through `message_refs` first; an unresolved parent is still
    /// not a trigger, so an ordinary side reply stays denied.
    pub fn decide_with_thread(
        &self,
        event: &Event,
        soft: Option<SoftTrigger<'_>>,
        in_thread: bool,
    ) -> Admission {
        let names = soft.map(|soft| soft.names).unwrap_or(&[]);
        self.decide_with_thread_names(event, soft, in_thread, names)
    }

    /// Admission with additional names the bot answers to when a message opens
    /// with them. The platform username is always checked; configured names
    /// cover bots (and displays) that have no username in the event.
    pub fn decide_with_thread_names(
        &self,
        event: &Event,
        soft: Option<SoftTrigger<'_>>,
        in_thread: bool,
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
                ChannelChatType::Group => self.decide_group(
                    target,
                    &platform.envelope,
                    &platform.parts,
                    soft,
                    in_thread,
                    names,
                ),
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
                self.unlisted.addressed.allows(&sender) || self.unlisted.unaddressed.allows(&sender)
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
        soft: Option<SoftTrigger<'_>>,
        in_thread: bool,
        names: &[String],
    ) -> Admission {
        let sender = sender_principal(target, envelope);
        let addressed = in_thread || triggers(envelope, parts, names);

        let Some(group) = self.listed_group(target) else {
            // An unlisted chat has no row to fall back on: its cells decide.
            let cell = if addressed {
                &self.unlisted.addressed
            } else {
                &self.unlisted.unaddressed
            };
            return if cell.allows(&sender) {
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

        // An explicit waiver is stronger than the heuristic soft layer below.
        if group.unaddressed.allows(&sender) {
            return Admission::Granted;
        }

        let Some(soft) = soft else {
            return Admission::Denied;
        };
        if soft.watch || soft.followup || soft.heuristic {
            return Admission::NeedsReview;
        }
        let Some(text) = text_of(parts) else {
            return Admission::Denied;
        };
        let lower = text.to_lowercase();
        if soft
            .names
            .iter()
            .any(|name| !name.is_empty() && lower.contains(&name.to_lowercase()))
        {
            Admission::NeedsReview
        } else {
            Admission::Denied
        }
    }
}

/// Lexical score for an un-addressed group message. Positive signals are a
/// direct request and a question aimed at someone; a short reaction ("哦",
/// "哈哈") suppresses it. The manager compares this with
/// `reply_decision.heuristic_threshold`.
pub fn heuristic_score(text: &str) -> i32 {
    let text = text.trim();
    if text.is_empty() {
        return 0;
    }

    let mut score = 0;
    if [
        "帮我",
        "帮忙",
        "能不能",
        "可不可以",
        "可以帮",
        "麻烦",
        "请帮",
    ]
    .iter()
    .any(|word| text.contains(word))
    {
        score += 3;
    }
    let question = text.ends_with('?')
        || text.ends_with('？')
        || ["怎么", "为什么", "什么", "哪", "谁", "多少", "如何", "是否"]
            .iter()
            .any(|word| text.contains(word));
    if question {
        score += 1;
    }
    if text.contains('你') {
        score += 1;
    }
    if text.chars().count() <= 3 && ["哦", "嗯", "好", "行", "哈哈", "草"].contains(&text) {
        score -= 3;
    }
    score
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

/// Whether a message opens with a name the bot answers to, followed by
/// whitespace. `@name` without a mention entity behaves the same as a plain
/// `name`: the separator is what makes the name an address rather than the
/// first word of an ordinary sentence.
fn starts_with_bot_name(text: &str, bot: Option<&crate::event::BotRef>, names: &[String]) -> bool {
    let text = text.strip_prefix('@').unwrap_or(text);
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

    text[name.len()..]
        .chars()
        .next()
        .is_some_and(char::is_whitespace)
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

    use crate::event::{ActorRef, BotRef, Mention, ReplyRef};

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
            policy.decide_with_thread(&event, None, true),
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
            policy.decide_with(
                &event,
                Some(SoftTrigger {
                    names: &names,
                    watch: false,
                    followup: false,
                    heuristic: false
                })
            ),
            Admission::Granted
        );
    }

    #[test]
    fn a_configured_name_prefix_triggers_without_the_soft_layer() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let event = platform_event(group("-100"), "铃喵 今天上线吗");
        let names = vec!["铃喵".to_string()];

        assert_eq!(
            policy.decide_with_thread_names(&event, None, false, &names),
            Admission::Granted
        );
        assert_eq!(policy.decide(&event), Admission::Denied);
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

    #[test]
    fn a_watch_in_a_listed_group_needs_review() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let event = platform_event(group("-100"), "deploy is green");
        let names = Vec::new();

        assert_eq!(
            policy.decide_with(
                &event,
                Some(SoftTrigger {
                    names: &names,
                    watch: true,
                    followup: false,
                    heuristic: false
                })
            ),
            Admission::NeedsReview
        );
    }

    #[test]
    fn a_hard_trigger_beats_the_soft_layer() {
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
        let names = vec!["铃喵".to_string()];

        assert_eq!(
            policy.decide_with(
                &event,
                Some(SoftTrigger {
                    names: &names,
                    watch: false,
                    followup: false,
                    heuristic: false
                })
            ),
            Admission::Granted
        );
    }

    #[test]
    fn a_followup_after_a_router_turn_needs_review() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let event = platform_event(group("-100"), "你现在在干什么");
        let names = Vec::new();

        assert_eq!(
            policy.decide_with(
                &event,
                Some(SoftTrigger {
                    names: &names,
                    watch: false,
                    followup: true,
                    heuristic: false
                })
            ),
            Admission::NeedsReview
        );
        assert_eq!(policy.decide(&event), Admission::Denied);
    }

    #[test]
    fn without_the_soft_layer_a_name_is_denied() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let event = platform_event(group("-100"), "铃喵 今天上线吗");

        assert_eq!(policy.decide(&event), Admission::Denied);
    }

    #[test]
    fn a_heuristic_match_needs_review() {
        let policy = policy(&[], &[("telegram:-100", &[])]);
        let event = platform_event(group("-100"), "能不能帮我看看这个");
        let names = Vec::new();

        assert_eq!(
            policy.decide_with(
                &event,
                Some(SoftTrigger {
                    names: &names,
                    watch: false,
                    followup: false,
                    heuristic: true
                })
            ),
            Admission::NeedsReview
        );
    }

    #[test]
    fn heuristic_score_separates_requests_from_noise() {
        assert_eq!(heuristic_score("能不能帮我看看这个？"), 4);
        assert_eq!(heuristic_score("这个怎么弄"), 1);

        assert_eq!(heuristic_score("你在干嘛"), 1);
        assert_eq!(heuristic_score("哦"), -3);
        assert_eq!(heuristic_score("哈哈哈"), 0);
        assert_eq!(heuristic_score(""), 0);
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
    fn a_cell_reads_ignore_allow_or_a_sender_list() {
        assert_eq!(
            cell(serde_json::json!({"cell": "ignore"})).unwrap().cell,
            Waiver::Nobody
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
            "expected `ignore`, `allow`, or a list of `channel:id` accounts, got `everyone`"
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
    fn a_waived_message_is_granted_before_the_soft_layer() {
        let policy = waiver_policy(Waiver::Senders(vec!["telegram:0".to_string()]));
        let event = platform_event(group("-100"), "just chatting");

        assert_eq!(
            policy.decide_with(
                &event,
                Some(SoftTrigger {
                    names: &[],
                    watch: true,
                    followup: false,
                    heuristic: false
                })
            ),
            Admission::Granted
        );
    }
}
