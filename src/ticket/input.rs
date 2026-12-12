//! External inputs to a Ticket, from `docs/design/ticket-model.md` §8.4.
//!
//! Inputs are work material, not state changes: reports and lifecycle events
//! live elsewhere. A `trigger` input always names the trigger and the fanout
//! that delivered it.

use anyhow::{Result, bail};
use serde_json::{Value, json};

use crate::ticket::ReplyBlock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TicketInputKind {
    Trigger,
    Note,
    Text,
    PolicyChanged,
    Resumed,
    Answer,
}

impl TicketInputKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Trigger => "trigger",
            Self::Note => "note",
            Self::Text => "text",
            Self::PolicyChanged => "policy_changed",
            Self::Resumed => "resumed",
            Self::Answer => "answer",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TicketInput {
    pub id: String,
    pub ticket_id: String,
    pub kind: TicketInputKind,
    pub trigger_id: Option<String>,
    pub fanout_id: Option<String>,
    pub question_id: Option<String>,
    pub body: String,
    pub at: i64,
    pub read_at: Option<i64>,
    pub delivered_to: Option<String>,
    pub delivered_at: Option<i64>,
    pub meta: String,
}

impl TicketInput {
    pub fn new(
        id: impl Into<String>,
        ticket_id: impl Into<String>,
        kind: TicketInputKind,
        body: impl Into<String>,
        at: i64,
    ) -> Result<Self> {
        let input = Self::base(id, ticket_id, kind, body, at);
        input.validate()?;
        Ok(input)
    }

    fn base(
        id: impl Into<String>,
        ticket_id: impl Into<String>,
        kind: TicketInputKind,
        body: impl Into<String>,
        at: i64,
    ) -> Self {
        Self {
            id: id.into(),
            ticket_id: ticket_id.into(),
            kind,
            trigger_id: None,
            fanout_id: None,
            question_id: None,
            body: body.into(),
            at,
            read_at: None,
            delivered_to: None,
            delivered_at: None,
            meta: "{}".to_string(),
        }
    }

    pub fn trigger(
        id: impl Into<String>,
        ticket_id: impl Into<String>,
        trigger_id: impl Into<String>,
        fanout_id: impl Into<String>,
        body: impl Into<String>,
        at: i64,
    ) -> Result<Self> {
        let mut input = Self::base(id, ticket_id, TicketInputKind::Trigger, body, at);
        input.trigger_id = Some(trigger_id.into());
        input.fanout_id = Some(fanout_id.into());
        input.validate()?;
        Ok(input)
    }

    /// The first input of a resumed attempt. It names the Trigger that
    /// reopened the Ticket, so the Report can be routed back to the
    /// conversation the person used.
    pub fn resumed(
        id: impl Into<String>,
        ticket_id: impl Into<String>,
        trigger_id: impl Into<String>,
        body: impl Into<String>,
        at: i64,
    ) -> Result<Self> {
        let mut input = Self::base(id, ticket_id, TicketInputKind::Resumed, body, at);
        input.trigger_id = Some(trigger_id.into());
        input.validate()?;
        Ok(input)
    }

    /// A reply to a Question. The body is the person's original text; the
    /// Router must not rewrite it. The question is closed in the same
    /// transaction by `Database::answer_question`.
    pub fn answer(
        id: impl Into<String>,
        ticket_id: impl Into<String>,
        question_id: impl Into<String>,
        trigger_id: impl Into<String>,
        body: impl Into<String>,
        at: i64,
    ) -> Result<Self> {
        let mut input = Self::base(id, ticket_id, TicketInputKind::Answer, body, at);
        input.question_id = Some(question_id.into());
        input.trigger_id = Some(trigger_id.into());
        input.validate()?;
        Ok(input)
    }

    /// Mark the input as handed to an Assignment. The first delivery is the
    /// one recorded; a redelivery does not move the timestamp backwards.
    pub fn deliver_to(&mut self, assignment_id: impl Into<String>, at: i64) {
        if self.delivered_at.is_none() {
            self.delivered_at = Some(at);
            self.delivered_to = Some(assignment_id.into());
        }
    }

    pub fn mark_read(&mut self, at: i64) {
        if self.read_at.is_none() {
            self.read_at = Some(at);
        }
    }

    pub fn is_delivered(&self) -> bool {
        self.delivered_at.is_some()
    }

    /// Attach the reply pointers that came with this input. They live in the
    /// existing meta JSON so no schema changes; an empty slice leaves meta as-is.
    pub fn with_replies(mut self, replies: Vec<ReplyBlock>) -> Self {
        if replies.is_empty() {
            return self;
        }
        let mut meta = serde_json::from_str::<Value>(&self.meta)
            .ok()
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}));
        if let Ok(replies) = serde_json::to_value(replies) {
            meta["replies"] = replies;
            self.meta = meta.to_string();
        }
        self
    }

    pub fn replies(&self) -> Vec<ReplyBlock> {
        serde_json::from_str::<Value>(&self.meta)
            .ok()
            .and_then(|meta| meta.get("replies").cloned())
            .and_then(|replies| serde_json::from_value(replies).ok())
            .unwrap_or_default()
    }

    fn validate(&self) -> Result<()> {
        if self.id.is_empty() {
            bail!("ticket input id must not be empty");
        }
        if self.ticket_id.is_empty() {
            bail!("ticket input ticket_id must not be empty");
        }
        if self.kind == TicketInputKind::Trigger && self.trigger_id.is_none() {
            bail!("trigger input {} must name a trigger", self.id);
        }
        if self.kind != TicketInputKind::Trigger && self.fanout_id.is_some() {
            bail!("only trigger input {} may name a fanout", self.id);
        }
        if self.kind == TicketInputKind::Answer && self.question_id.is_none() {
            bail!("answer input {} must name a question", self.id);
        }
        if self.kind != TicketInputKind::Answer && self.question_id.is_some() {
            bail!("only answer input {} may name a question", self.id);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trigger_input_requires_a_trigger() {
        let error =
            TicketInput::new("i1", "t1", TicketInputKind::Trigger, "hello", 10).unwrap_err();
        assert_eq!(error.to_string(), "trigger input i1 must name a trigger");
    }

    #[test]
    fn trigger_input_records_fanout_and_delivery() {
        let mut input = TicketInput::trigger("i1", "t1", "tr1", "f1", "hello", 10).unwrap();
        input.deliver_to("a1", 20);
        assert_eq!(input.trigger_id.as_deref(), Some("tr1"));
        assert_eq!(input.fanout_id.as_deref(), Some("f1"));
        assert_eq!(input.delivered_to.as_deref(), Some("a1"));
        assert_eq!(input.delivered_at, Some(20));
    }

    #[test]
    fn note_cannot_name_a_fanout() {
        let mut input = TicketInput::new("i1", "t1", TicketInputKind::Note, "note", 10).unwrap();
        input.fanout_id = Some("f1".to_string());
        let error = input.validate().unwrap_err();
        assert_eq!(error.to_string(), "only trigger input i1 may name a fanout");
    }

    #[test]
    fn replies_round_trip_through_meta() {
        let mut quote = ReplyBlock::from_ref(&crate::ticket::QuoteRef::from_reference(
            "m1",
            crate::ticket::QuoteSource::Reply,
        ));
        quote.trigger_id = Some("tr1".to_string());
        quote.thread_id = Some("th1".to_string());
        let input = TicketInput::trigger("i1", "t1", "tr1", "f1", "hello", 10)
            .unwrap()
            .with_replies(vec![quote.clone()]);
        assert_eq!(input.replies(), vec![quote]);
    }
}
