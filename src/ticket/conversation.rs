//! Conversations: the stable anchor for Threads and Triggers.

use anyhow::{Result, bail};
use serde_json::Value;

/// What kind of place a Conversation represents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConversationKind {
    Dm,
    Group,
    Pr,
    Email,
}

impl ConversationKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Dm => "dm",
            Self::Group => "group",
            Self::Pr => "pr",
            Self::Email => "email",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "dm" => Ok(Self::Dm),
            "group" => Ok(Self::Group),
            "pr" => Ok(Self::Pr),
            "email" => Ok(Self::Email),
            other => bail!("unknown conversation kind {other}"),
        }
    }
}

/// One chat, PR, issue or mail thread. The scope is fixed at ingest time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conversation {
    pub id: String,
    pub source: String,
    pub account: String,
    pub external_id: String,
    pub kind: ConversationKind,
    pub scope: String,
    pub created_at: i64,
    pub meta: Value,
}

impl Conversation {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: impl Into<String>,
        source: impl Into<String>,
        account: impl Into<String>,
        external_id: impl Into<String>,
        kind: ConversationKind,
        scope: impl Into<String>,
        created_at: i64,
    ) -> Result<Self> {
        let id = id.into();
        let source = source.into();
        let account = account.into();
        let external_id = external_id.into();
        let scope = scope.into();
        if id.is_empty() {
            bail!("conversation id must not be empty");
        }
        if source.is_empty() {
            bail!("conversation {id} must name a source");
        }
        if account.is_empty() {
            bail!("conversation {id} must name an account");
        }
        if external_id.is_empty() {
            bail!("conversation {id} must name an external id");
        }
        if scope.is_empty() {
            bail!("conversation {id} must belong to a scope");
        }
        Ok(Self {
            id,
            source,
            account,
            external_id,
            kind,
            scope,
            created_at,
            meta: Value::Object(Default::default()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_conversation_keeps_its_scope() {
        let conversation = Conversation::new(
            "c1",
            "telegram",
            "bot",
            "-100",
            ConversationKind::Group,
            "chat:-100",
            1,
        )
        .unwrap();
        assert_eq!(conversation.scope, "chat:-100");
        assert_eq!(conversation.kind.as_str(), "group");
        assert_eq!(conversation.meta, Value::Object(Default::default()));
    }

    #[test]
    fn a_conversation_requires_a_scope() {
        let error = Conversation::new(
            "c1",
            "telegram",
            "bot",
            "-100",
            ConversationKind::Group,
            "",
            1,
        )
        .unwrap_err()
        .to_string();
        assert_eq!(error, "conversation c1 must belong to a scope");
    }

    #[test]
    fn conversation_kinds_round_trip() {
        for kind in [
            ConversationKind::Dm,
            ConversationKind::Group,
            ConversationKind::Pr,
            ConversationKind::Email,
        ] {
            assert_eq!(ConversationKind::parse(kind.as_str()).unwrap(), kind);
        }
        assert_eq!(
            ConversationKind::parse("forum").unwrap_err().to_string(),
            "unknown conversation kind forum"
        );
    }
}
