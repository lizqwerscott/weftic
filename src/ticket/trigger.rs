//! Triggers and message refs: inbound events and the reply edges between them.

use anyhow::{Result, bail};
use serde_json::Value;

use crate::ticket::quote::{QuoteRef, QuoteSource};

/// Why an inbound event exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerKind {
    Notify,
    Work,
    Observe,
}

impl TriggerKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Notify => "notify",
            Self::Work => "work",
            Self::Observe => "observe",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "notify" => Ok(Self::Notify),
            "work" => Ok(Self::Work),
            "observe" => Ok(Self::Observe),
            other => bail!("unknown trigger kind {other}"),
        }
    }
}

/// Which side of the conversation a message came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageDirection {
    Inbound,
    Outbound,
}

impl MessageDirection {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Inbound => "inbound",
            Self::Outbound => "outbound",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "inbound" => Ok(Self::Inbound),
            "outbound" => Ok(Self::Outbound),
            other => bail!("unknown message direction {other}"),
        }
    }
}

/// Fields known when an inbound event is recorded. The thread is resolved later.
#[derive(Debug, Clone)]
pub struct TriggerDraft {
    pub id: String,
    pub conversation_id: String,
    pub scope: String,
    pub source: String,
    pub kind: TriggerKind,
    pub actor_id: Option<String>,
    pub human: bool,
    pub addressed: bool,
    pub reply_to: Option<String>,
    pub quote_of: Option<String>,
    pub source_thread_id: Option<String>,
    pub at: i64,
    pub text: Option<String>,
    pub meta: Value,
}

impl TriggerDraft {
    pub fn new(
        id: impl Into<String>,
        conversation_id: impl Into<String>,
        scope: impl Into<String>,
        source: impl Into<String>,
        kind: TriggerKind,
        at: i64,
    ) -> Self {
        Self {
            id: id.into(),
            conversation_id: conversation_id.into(),
            scope: scope.into(),
            source: source.into(),
            kind,
            actor_id: None,
            human: true,
            addressed: false,
            reply_to: None,
            quote_of: None,
            source_thread_id: None,
            at,
            text: None,
            meta: Value::Object(Default::default()),
        }
    }
}

/// One inbound event. An absent thread id means unresolved, not a new Thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Trigger {
    pub id: String,
    pub conversation_id: String,
    pub scope: String,
    pub thread_id: Option<String>,
    pub source: String,
    pub kind: TriggerKind,
    pub actor_id: Option<String>,
    pub human: bool,
    pub addressed: bool,
    pub reply_to: Option<String>,
    pub quote_of: Option<String>,
    pub source_thread_id: Option<String>,
    pub at: i64,
    pub text: Option<String>,
    pub meta: Value,
}

impl Trigger {
    pub fn new(draft: TriggerDraft) -> Result<Self> {
        if draft.id.is_empty() {
            bail!("trigger id must not be empty");
        }
        if draft.conversation_id.is_empty() {
            bail!("trigger {} must belong to a conversation", draft.id);
        }
        if draft.scope.is_empty() {
            bail!("trigger {} must belong to a scope", draft.id);
        }
        if draft.source.is_empty() {
            bail!("trigger {} must name a source", draft.id);
        }
        Ok(Self {
            id: draft.id,
            conversation_id: draft.conversation_id,
            scope: draft.scope,
            thread_id: None,
            source: draft.source,
            kind: draft.kind,
            actor_id: draft.actor_id,
            human: draft.human,
            addressed: draft.addressed,
            reply_to: draft.reply_to,
            quote_of: draft.quote_of,
            source_thread_id: draft.source_thread_id,
            at: draft.at,
            text: draft.text,
            meta: if draft.meta.is_null() {
                Value::Object(Default::default())
            } else {
                draft.meta
            },
        })
    }

    /// Attach a resolved Thread. This is the only way the thread id changes.
    pub fn resolve_to(&mut self, thread_id: impl Into<String>) -> Result<()> {
        let thread_id = thread_id.into();
        if thread_id.is_empty() {
            bail!("trigger {} cannot resolve to an empty thread", self.id);
        }
        self.thread_id = Some(thread_id);
        Ok(())
    }

    /// The bounded reply pointers captured at ingest. Triggers written before
    /// the capture existed fall back to the bare `reply_to`/`quote_of` ids.
    pub fn replies(&self) -> Vec<QuoteRef> {
        let mut captured: Vec<QuoteRef> = self
            .meta
            .get("replies")
            .and_then(|value| serde_json::from_value(value.clone()).ok())
            .unwrap_or_default();
        captured.retain(|reply| !reply.reference.is_empty());
        if !captured.is_empty() {
            return captured;
        }

        let mut fallback = Vec::new();
        if let Some(reference) = self.reply_to.as_deref().filter(|id| !id.is_empty()) {
            fallback.push(QuoteRef::from_reference(reference, QuoteSource::Reply));
        }
        if let Some(reference) = self.quote_of.as_deref().filter(|id| !id.is_empty())
            && !fallback.iter().any(|reply| reply.reference == reference)
        {
            fallback.push(QuoteRef::from_reference(reference, QuoteSource::Quote));
        }
        fallback
    }
}

/// A platform message mapped to the Thread (and optionally Ticket) it belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageRef {
    pub conversation_id: String,
    pub external_message_id: String,
    pub thread_id: Option<String>,
    pub ticket_id: Option<String>,
    pub trigger_id: Option<String>,
    pub direction: MessageDirection,
    pub at: i64,
}

impl MessageRef {
    pub fn new(
        conversation_id: impl Into<String>,
        external_message_id: impl Into<String>,
        direction: MessageDirection,
        at: i64,
    ) -> Result<Self> {
        let conversation_id = conversation_id.into();
        let external_message_id = external_message_id.into();
        if conversation_id.is_empty() {
            bail!("message ref must belong to a conversation");
        }
        if external_message_id.is_empty() {
            bail!("message ref must name an external message");
        }
        Ok(Self {
            conversation_id,
            external_message_id,
            thread_id: None,
            ticket_id: None,
            trigger_id: None,
            direction,
            at,
        })
    }

    pub fn in_thread(mut self, thread_id: impl Into<String>) -> Self {
        self.thread_id = Some(thread_id.into());
        self
    }

    pub fn for_ticket(mut self, ticket_id: impl Into<String>) -> Self {
        self.ticket_id = Some(ticket_id.into());
        self
    }

    pub fn with_trigger(mut self, trigger_id: impl Into<String>) -> Self {
        self.trigger_id = Some(trigger_id.into());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn draft() -> TriggerDraft {
        TriggerDraft::new(
            "tr-1",
            "c1",
            "chat:-100",
            "telegram",
            TriggerKind::Observe,
            1,
        )
    }

    #[test]
    fn a_trigger_starts_unresolved() {
        let trigger = Trigger::new(draft()).unwrap();
        assert_eq!(trigger.thread_id, None);
        assert_eq!(trigger.kind, TriggerKind::Observe);
    }

    #[test]
    fn a_trigger_can_be_resolved() {
        let mut trigger = Trigger::new(draft()).unwrap();
        trigger.resolve_to("t1").unwrap();
        assert_eq!(trigger.thread_id.as_deref(), Some("t1"));
        assert_eq!(
            trigger.resolve_to("").unwrap_err().to_string(),
            "trigger tr-1 cannot resolve to an empty thread"
        );
    }

    #[test]
    fn a_trigger_requires_a_scope() {
        let mut draft = draft();
        draft.scope = String::new();
        let error = Trigger::new(draft).unwrap_err().to_string();
        assert_eq!(error, "trigger tr-1 must belong to a scope");
    }

    #[test]
    fn a_message_ref_may_have_no_thread() {
        let reference = MessageRef::new("c1", "42", MessageDirection::Inbound, 3).unwrap();
        assert_eq!(reference.thread_id, None);
        let reference = reference
            .in_thread("t1")
            .for_ticket("tk1")
            .with_trigger("tr-1");
        assert_eq!(reference.thread_id.as_deref(), Some("t1"));
        assert_eq!(reference.ticket_id.as_deref(), Some("tk1"));
        assert_eq!(reference.trigger_id.as_deref(), Some("tr-1"));
    }

    #[test]
    fn a_trigger_without_captured_replies_falls_back_to_its_parent_ids() {
        let mut draft = draft();
        draft.reply_to = Some("42".to_string());
        // The same parent appears in both fields; the fallback must not repeat it.
        draft.quote_of = Some("42".to_string());
        let trigger = Trigger::new(draft).unwrap();

        let replies = trigger.replies();
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].reference, "42");
        assert_eq!(replies[0].source, QuoteSource::Reply);
        assert_eq!(replies[0].preview, None);
    }

    #[test]
    fn captured_replies_are_preferred_over_the_bare_parent_ids() {
        let mut draft = draft();
        draft.reply_to = Some("42".to_string());
        draft.meta = serde_json::json!({
            "replies": [{
                "ref": "42",
                "source": "reply",
                "actor_name": "Ada",
                "preview": "which page?"
            }]
        });
        let trigger = Trigger::new(draft).unwrap();

        let replies = trigger.replies();
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].actor_name.as_deref(), Some("Ada"));
        assert_eq!(replies[0].preview.as_deref(), Some("which page?"));
    }

    #[test]
    fn message_ref_requires_an_external_message() {
        let error = MessageRef::new("c1", "", MessageDirection::Outbound, 3)
            .unwrap_err()
            .to_string();
        assert_eq!(error, "message ref must name an external message");
    }
}
