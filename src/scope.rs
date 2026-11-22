//! Which conversations share a router and a memory.
//!
//! A scope is an audience: two chats may only share one when the same people
//! can see both. The derivation here is deliberately dumb — it answers the
//! owner's private chats, one person's direct chats across channels, and
//! "every chat on its own" — and an explicit union always wins.

use crate::channel::ChannelChatType;
use crate::thread::ChatDescriptor;

/// The scope every runtime event (WebUI, internal) belongs to: the owner alone.
pub const OWNER_SCOPE: &str = "owner";

/// How a chat ended up in its scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScopeRule {
    /// The operator put this chat in a named group.
    Union,
    /// A direct chat with the owner: the audience is the owner alone.
    Owner,
    /// A direct chat with one known person: the audience is that person.
    Person,
    /// Everything else: the chat is its own audience.
    Chat,
}

impl ScopeRule {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Union => "union",
            Self::Owner => "owner",
            Self::Person => "person",
            Self::Chat => "chat",
        }
    }
}

/// The scope a chat belongs to, plus the rule that produced it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeChoice {
    pub scope: String,
    pub rule: ScopeRule,
}

impl ScopeChoice {
    /// Every runtime event belongs to the owner.
    pub fn owner() -> Self {
        Self {
            scope: OWNER_SCOPE.to_string(),
            rule: ScopeRule::Owner,
        }
    }

    /// The scope of a direct chat, named after the person on the other side.
    pub fn person(person_id: &str) -> Self {
        Self {
            scope: format!("dm:{person_id}"),
            rule: ScopeRule::Person,
        }
    }

    /// A chat nobody put anywhere else: it is its own audience.
    pub fn chat(chat: &ChatDescriptor) -> Self {
        Self {
            scope: format!("chat:{}", chat.id.as_str()),
            rule: ScopeRule::Chat,
        }
    }
}

/// Decide a chat's scope. `union` is the operator's explicit choice, `peer` is
/// the person on the other side of a direct chat (id, is_owner).
pub fn derive_scope(
    chat: &ChatDescriptor,
    union: Option<&str>,
    peer: Option<(&str, bool)>,
) -> ScopeChoice {
    if let Some(union) = union {
        return ScopeChoice {
            scope: union.to_string(),
            rule: ScopeRule::Union,
        };
    }
    if chat.chat_type == ChannelChatType::Direct {
        match peer {
            Some((_, true)) => return ScopeChoice::owner(),
            Some((person_id, false)) => return ScopeChoice::person(person_id),
            None => {}
        }
    }
    ScopeChoice::chat(chat)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::Channel;
    use crate::thread::ChatId;

    fn chat(chat_type: ChannelChatType, target: &str) -> ChatDescriptor {
        ChatDescriptor {
            id: ChatId::from(format!("telegram:{chat_type}:default:{target}")),
            channel: Channel::Telegram,
            chat_type,
            account_id: "default".to_string(),
            platform_id: target.to_string(),
        }
    }

    #[test]
    fn a_direct_chat_with_the_owner_is_the_owner_scope() {
        let choice = derive_scope(
            &chat(ChannelChatType::Direct, "42"),
            None,
            Some(("person_1", true)),
        );

        assert_eq!(choice, ScopeChoice::owner());
    }

    #[test]
    fn a_direct_chat_with_a_known_person_is_that_persons_scope() {
        let choice = derive_scope(
            &chat(ChannelChatType::Direct, "42"),
            None,
            Some(("person_1", false)),
        );

        assert_eq!(choice.scope, "dm:person_1");
        assert_eq!(choice.rule, ScopeRule::Person);
    }

    #[test]
    fn a_stranger_in_a_direct_chat_gets_their_own_chat_scope() {
        let choice = derive_scope(&chat(ChannelChatType::Direct, "42"), None, None);

        assert_eq!(choice.scope, "chat:telegram:direct:default:42");
        assert_eq!(choice.rule, ScopeRule::Chat);
    }

    #[test]
    fn a_group_is_its_own_audience_even_when_the_peer_is_known() {
        let choice = derive_scope(
            &chat(ChannelChatType::Group, "-100"),
            None,
            Some(("person_1", false)),
        );

        assert_eq!(choice.scope, "chat:telegram:group:default:-100");
        assert_eq!(choice.rule, ScopeRule::Chat);
    }

    #[test]
    fn an_explicit_union_beats_every_other_rule() {
        let choice = derive_scope(
            &chat(ChannelChatType::Direct, "42"),
            Some("work"),
            Some(("person_1", true)),
        );

        assert_eq!(choice.scope, "work");
        assert_eq!(choice.rule, ScopeRule::Union);
    }
}
