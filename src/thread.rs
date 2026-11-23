//! Threads: the deterministic event stream a message belongs to (§v4 §3.1).
//!
//! A thread is keyed by platform, chat container, and anchor: a forum topic,
//! the message a reply points at, or the chat itself. Threads are what
//! subscriptions attach to and what the router's `message` tool addresses.

use std::fmt;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Deserialize, Serialize};

use crate::channel::{Channel, ChannelChatType, DeliveryTarget};
use crate::event::{Event, EventOrigin};

/// The fields of a message that decide its thread anchor.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ThreadHint {
    /// A forum topic id (Telegram `message_thread_id`).
    #[serde(default)]
    pub topic: Option<String>,
    /// The message this one replies to; the immediate parent is the best anchor
    /// the platform gives us without walking the chain ourselves.
    #[serde(default)]
    pub reply_root: Option<String>,
}

const THREAD_FIELD_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// A stable, opaque thread key: `<channel>:<chat_type>:<account>:<target>:<anchor>`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ThreadId(String);

impl ThreadId {
    pub fn new(target: &DeliveryTarget, anchor: &str) -> Self {
        let account = utf8_percent_encode(target.account_id(), THREAD_FIELD_ENCODE_SET);
        let target_id = utf8_percent_encode(target.target_id(), THREAD_FIELD_ENCODE_SET);
        let anchor = utf8_percent_encode(anchor, THREAD_FIELD_ENCODE_SET);
        Self(format!(
            "{}:{}:{}:{}:{}",
            target.channel(),
            target.chat_type(),
            account,
            target_id,
            anchor
        ))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// A short, human-facing label for prompts and logs: `研发群（整群）`.
    pub fn label(&self) -> &str {
        self.0.rsplit(':').next().unwrap_or(&self.0)
    }
}

impl fmt::Display for ThreadId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<String> for ThreadId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for ThreadId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

/// The thread a platform event belongs to; `None` for runtime events, which
/// have no delivery target yet.
pub fn thread_of(event: &Event) -> Option<ThreadId> {
    let EventOrigin::Platform(platform) = &event.origin else {
        return None;
    };

    Some(ThreadId::new(&platform.target, &anchor_of(event)?))
}

/// The anchor that keys the thread: topic, reply parent, chat, or `dm`.
pub fn anchor_of(event: &Event) -> Option<String> {
    let EventOrigin::Platform(platform) = &event.origin else {
        return None;
    };

    Some(match platform.target.chat_type() {
        ChannelChatType::Direct => "dm".to_string(),
        ChannelChatType::Group => {
            let hint = platform.thread.as_ref();
            match hint.and_then(|hint| hint.topic.clone()) {
                Some(topic) => format!("topic:{topic}"),
                None => hint
                    .and_then(|hint| hint.reply_root.clone())
                    .map(|root| format!("msg:{root}"))
                    .unwrap_or_else(|| "group".to_string()),
            }
        }
    })
}

/// The platform a thread lives on, for storage.
pub fn thread_platform(event: &Event) -> Option<Channel> {
    match &event.origin {
        EventOrigin::Platform(platform) => Some(*platform.target.channel()),
        EventOrigin::Runtime(_) => None,
    }
}

/// The chat container a thread belongs to:
/// `<channel>:<chat_type>:<account>:<target>`.
///
/// A chat outlives its threads — a group has one chat and many threads (one per
/// topic or reply chain). Scope, membership and admission are chat-level facts.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ChatId(String);

impl ChatId {
    pub fn new(target: &DeliveryTarget) -> Self {
        let account = utf8_percent_encode(target.account_id(), THREAD_FIELD_ENCODE_SET);
        let target_id = utf8_percent_encode(target.target_id(), THREAD_FIELD_ENCODE_SET);
        Self(format!(
            "{}:{}:{}:{}",
            target.channel(),
            target.chat_type(),
            account,
            target_id
        ))
    }

    /// The chat of an existing thread: every segment but the anchor.
    pub fn from_thread(thread: &ThreadId) -> Self {
        match thread.as_str().rsplit_once(':') {
            Some((chat, _anchor)) => Self(chat.to_string()),
            None => Self(thread.as_str().to_string()),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ChatId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<String> for ChatId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for ChatId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

/// The chat a message arrived in, as the chat ledger records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatDescriptor {
    pub id: ChatId,
    pub channel: Channel,
    pub chat_type: ChannelChatType,
    pub account_id: String,
    pub platform_id: String,
}

impl ChatDescriptor {
    pub fn from_event(event: &Event) -> Option<Self> {
        let EventOrigin::Platform(platform) = &event.origin else {
            return None;
        };

        let target = &platform.target;

        Some(Self {
            id: ChatId::new(target),
            channel: *target.channel(),
            chat_type: target.chat_type(),
            account_id: target.account_id().to_string(),
            platform_id: target.target_id().to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::Channel;
    use crate::event::{ActorRef, Envelope, Part, PlatformEvent, PlatformKind, Timestamp};

    fn platform_event(
        target: DeliveryTarget,
        thread: Option<ThreadHint>,
        message_id: &str,
    ) -> Event {
        Event {
            delivery: crate::event::Delivery::Durable,
            origin: EventOrigin::Platform(Box::new(PlatformEvent {
                kind: PlatformKind::Message,
                target,
                envelope: Envelope {
                    sender: ActorRef::new("member_1"),
                    sender_platform_id: "1".to_string(),
                    sender_name: None,
                    bot: None,
                    date: Timestamp::from_millis(0),
                    edit_date: None,
                    reply_to: None,
                    external_reply: None,
                    quote: None,
                    forward: None,
                    mentions: vec![],
                    reply_markup: None,
                },
                message_id: Some(message_id.to_string()),
                platform_ref: None,
                quote_ref: None,
                parts: vec![Part::Text {
                    text: "hi".to_string(),
                    entities: vec![],
                }],
                dedup: None,
                raw: None,
                thread,
            })),
        }
    }

    fn group() -> DeliveryTarget {
        DeliveryTarget::group(Channel::Telegram, "default", "-100")
    }

    #[test]
    fn a_forum_topic_is_one_thread() {
        let hint = ThreadHint {
            topic: Some("42".to_string()),
            reply_root: Some("7".to_string()),
        };
        let first = thread_of(&platform_event(group(), Some(hint.clone()), "10"));
        let second = thread_of(&platform_event(group(), Some(hint), "11"));

        assert_eq!(first, second);
        assert_eq!(
            first.unwrap().as_str(),
            "telegram:group:default:-100:topic%3A42"
        );
    }

    #[test]
    fn different_topics_are_different_threads() {
        let one = thread_of(&platform_event(
            group(),
            Some(ThreadHint {
                topic: Some("42".to_string()),
                reply_root: None,
            }),
            "10",
        ));
        let two = thread_of(&platform_event(
            group(),
            Some(ThreadHint {
                topic: Some("99".to_string()),
                reply_root: None,
            }),
            "10",
        ));

        assert_ne!(one, two);
    }

    #[test]
    fn a_reply_anchors_on_its_parent() {
        let reply = thread_of(&platform_event(
            group(),
            Some(ThreadHint {
                topic: None,
                reply_root: Some("7".to_string()),
            }),
            "10",
        ));

        assert_eq!(
            reply.unwrap().as_str(),
            "telegram:group:default:-100:msg%3A7"
        );
    }

    #[test]
    fn a_plain_group_is_one_thread() {
        let first = thread_of(&platform_event(group(), None, "10"));
        let second = thread_of(&platform_event(group(), None, "11"));

        assert_eq!(first, second);
        assert_eq!(first.unwrap().as_str(), "telegram:group:default:-100:group");
    }

    #[test]
    fn a_direct_chat_is_one_thread() {
        let target = DeliveryTarget::direct(Channel::Webui, "default", "lizqwer");
        let first = thread_of(&platform_event(target.clone(), None, "10"));
        let second = thread_of(&platform_event(target, None, "11"));

        assert_eq!(first, second);
        assert_eq!(first.unwrap().as_str(), "webui:direct:default:lizqwer:dm");
    }

    #[test]
    fn separators_in_ids_are_encoded() {
        let target = DeliveryTarget::group(Channel::QQ, "a:b", "x:y/z");
        let thread = ThreadId::new(&target, "group");

        assert_eq!(thread.as_str(), "qq:group:a%3Ab:x%3Ay%2Fz:group");
    }

    #[test]
    fn a_chat_is_the_thread_without_its_anchor() {
        let target = DeliveryTarget::group(Channel::Telegram, "default", "-100");
        let thread = ThreadId::new(&target, "topic:7");

        assert_eq!(ChatId::new(&target).as_str(), "telegram:group:default:-100");
        assert_eq!(
            ChatId::from_thread(&thread).as_str(),
            "telegram:group:default:-100"
        );
    }

    #[test]
    fn a_chat_encodes_like_its_thread() {
        let target = DeliveryTarget::group(Channel::QQ, "a:b", "x:y/z");

        assert_eq!(ChatId::new(&target).as_str(), "qq:group:a%3Ab:x%3Ay%2Fz");
    }

    #[test]
    fn two_threads_of_one_group_share_their_chat() {
        let hint = ThreadHint {
            topic: Some("7".to_string()),
            reply_root: None,
        };
        let topic = thread_of(&platform_event(group(), Some(hint), "10")).unwrap();
        let whole = thread_of(&platform_event(group(), None, "11")).unwrap();

        assert_ne!(topic, whole);
        assert_eq!(ChatId::from_thread(&topic), ChatId::from_thread(&whole));
    }

    #[test]
    fn a_descriptor_names_the_chat_a_message_arrived_in() {
        let event = platform_event(group(), None, "10");
        let chat = ChatDescriptor::from_event(&event).unwrap();

        assert_eq!(chat.id.as_str(), "telegram:group:default:-100");
        assert_eq!(chat.chat_type, ChannelChatType::Group);
        assert_eq!(chat.account_id, "default");
        assert_eq!(chat.platform_id, "-100");
    }

    #[test]
    fn runtime_events_have_no_thread() {
        let event = Event {
            delivery: crate::event::Delivery::Durable,
            origin: EventOrigin::Runtime(crate::event::RuntimeEvent {
                kind: crate::event::RuntimeKind::Heartbeat,
                scope: crate::event::InternalScope::Heartbeat,
                correlation_id: None,
                body: String::new(),
            }),
        };

        assert!(thread_of(&event).is_none());
    }
}
