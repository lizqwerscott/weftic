//! Persistent questions asked by a Worker or by the Router.
//!
//! A Question is a conversation contract, not a Report and not a
//! TicketInput: `open` means someone is waiting for a person's answer;
//! `answered` names the inbound Trigger and the TicketInput that carried the
//! answer. A question without a Ticket is a Router clarification.

use anyhow::{Result, bail};

/// How long a Question waits for a person before it is expired.
pub const QUESTION_TTL_MS: i64 = 7 * 24 * 60 * 60 * 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuestionSource {
    Worker,
    Router,
}

impl QuestionSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Worker => "worker",
            Self::Router => "router",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "worker" => Ok(Self::Worker),
            "router" => Ok(Self::Router),
            other => bail!("unknown question source {other}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuestionStatus {
    Open,
    Answered,
    Expired,
}

impl QuestionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Answered => "answered",
            Self::Expired => "expired",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "open" => Ok(Self::Open),
            "answered" => Ok(Self::Answered),
            "expired" => Ok(Self::Expired),
            other => bail!("unknown question status {other}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Question {
    pub id: String,
    pub scope: String,
    pub conversation_id: String,
    pub thread_id: Option<String>,
    pub ticket_id: Option<String>,
    pub assignment_id: Option<String>,
    pub report_id: Option<String>,
    pub source: QuestionSource,
    pub text: String,
    pub status: QuestionStatus,
    /// The outbound message the user is expected to reply to.
    pub asked_message_ref: Option<String>,
    pub answer_trigger_id: Option<String>,
    pub answer_input_id: Option<String>,
    /// The inbound events this question is waiting on. Router clarifications
    /// use them to return the original input to the Router once answered.
    pub event_ids: Vec<String>,
    /// The person's answer text, kept for Router clarifications that have no
    /// TicketInput to carry it.
    pub answer_text: Option<String>,
    pub created_at: i64,
    pub answered_at: Option<i64>,
    pub expires_at: Option<i64>,
}

impl Question {
    /// A Worker question is always attached to a Ticket and the Assignment
    /// that asked it. The report is kept so the Router can find the question
    /// from the report card.
    #[allow(clippy::too_many_arguments)]
    pub fn worker(
        id: impl Into<String>,
        scope: impl Into<String>,
        conversation_id: impl Into<String>,
        thread_id: Option<String>,
        ticket_id: impl Into<String>,
        assignment_id: impl Into<String>,
        report_id: impl Into<String>,
        text: impl Into<String>,
        created_at: i64,
    ) -> Result<Self> {
        let question = Self {
            id: id.into(),
            scope: scope.into(),
            conversation_id: conversation_id.into(),
            thread_id,
            ticket_id: Some(ticket_id.into()),
            assignment_id: Some(assignment_id.into()),
            report_id: Some(report_id.into()),
            source: QuestionSource::Worker,
            text: text.into(),
            status: QuestionStatus::Open,
            asked_message_ref: None,
            answer_trigger_id: None,
            answer_input_id: None,
            event_ids: Vec::new(),
            answer_text: None,
            created_at,
            answered_at: None,
            expires_at: Some(created_at.saturating_add(QUESTION_TTL_MS)),
        };
        question.validate()?;
        Ok(question)
    }

    /// A Router clarification has no Ticket yet; answering it resolves
    /// ownership rather than waking a Worker.
    pub fn router(
        id: impl Into<String>,
        scope: impl Into<String>,
        conversation_id: impl Into<String>,
        thread_id: Option<String>,
        text: impl Into<String>,
        created_at: i64,
    ) -> Result<Self> {
        let question = Self {
            id: id.into(),
            scope: scope.into(),
            conversation_id: conversation_id.into(),
            thread_id,
            ticket_id: None,
            assignment_id: None,
            report_id: None,
            source: QuestionSource::Router,
            text: text.into(),
            status: QuestionStatus::Open,
            asked_message_ref: None,
            answer_trigger_id: None,
            answer_input_id: None,
            event_ids: Vec::new(),
            answer_text: None,
            created_at,
            answered_at: None,
            expires_at: Some(created_at.saturating_add(QUESTION_TTL_MS)),
        };
        question.validate()?;
        Ok(question)
    }

    pub fn is_open(&self) -> bool {
        self.status == QuestionStatus::Open
    }

    /// Remember which outbound message carries the question. This is what a
    /// later `reply_to` resolves against.
    pub fn mark_asked(&mut self, message_ref: impl Into<String>) -> Result<()> {
        if !self.is_open() {
            bail!("question {} is not open", self.id);
        }
        self.asked_message_ref = Some(message_ref.into());
        self.validate()
    }

    /// Close the question with the inbound answer. The caller persists the
    /// `TicketInput` in the same transaction.
    pub fn answer(
        &mut self,
        trigger_id: impl Into<String>,
        input_id: impl Into<String>,
        at: i64,
    ) -> Result<()> {
        if self.source != QuestionSource::Worker {
            bail!("question {} is not a worker question", self.id);
        }
        if !self.is_open() {
            bail!("question {} is already {}", self.id, self.status.as_str());
        }
        self.status = QuestionStatus::Answered;
        self.answer_trigger_id = Some(trigger_id.into());
        self.answer_input_id = Some(input_id.into());
        self.answered_at = Some(at);
        self.validate()
    }

    /// Close a Router clarification with the person's answer. There is no
    /// TicketInput: the original events are returned to the Router instead.
    pub fn answer_router(
        &mut self,
        trigger_id: impl Into<String>,
        text: impl Into<String>,
        at: i64,
    ) -> Result<()> {
        if self.source != QuestionSource::Router {
            bail!("question {} is not a router question", self.id);
        }
        if !self.is_open() {
            bail!("question {} is already {}", self.id, self.status.as_str());
        }
        if self.event_ids.is_empty() {
            bail!("router question {} has no held events", self.id);
        }
        self.status = QuestionStatus::Answered;
        self.answer_trigger_id = Some(trigger_id.into());
        self.answer_input_id = None;
        self.answer_text = Some(text.into());
        self.answered_at = Some(at);
        self.validate()
    }

    fn validate(&self) -> Result<()> {
        if self.id.is_empty() {
            bail!("question id must not be empty");
        }
        if self.scope.is_empty() {
            bail!("question {} must belong to a scope", self.id);
        }
        if self.conversation_id.is_empty() {
            bail!("question {} must belong to a conversation", self.id);
        }
        if self.text.trim().is_empty() {
            bail!("question {} must have text", self.id);
        }
        match self.source {
            QuestionSource::Worker => {
                if self.ticket_id.as_deref().unwrap_or_default().is_empty() {
                    bail!("worker question {} must name a ticket", self.id);
                }
                if self.assignment_id.as_deref().unwrap_or_default().is_empty() {
                    bail!("worker question {} must name an assignment", self.id);
                }
                if self.report_id.as_deref().unwrap_or_default().is_empty() {
                    bail!("worker question {} must name a report", self.id);
                }
            }
            QuestionSource::Router => {
                if self.ticket_id.is_some()
                    || self.assignment_id.is_some()
                    || self.report_id.is_some()
                {
                    bail!(
                        "router question {} cannot name a ticket, assignment, or report",
                        self.id
                    );
                }
            }
        }
        let has_answer = self.answer_trigger_id.is_some()
            || self.answer_input_id.is_some()
            || self.answered_at.is_some();
        match self.status {
            QuestionStatus::Answered => match self.source {
                QuestionSource::Worker => {
                    if self.answer_trigger_id.is_none()
                        || self.answer_input_id.is_none()
                        || self.answered_at.is_none()
                    {
                        bail!("answered question {} must name its answer", self.id);
                    }
                }
                QuestionSource::Router => {
                    if self.answer_trigger_id.is_none()
                        || self.answer_input_id.is_some()
                        || self.answered_at.is_none()
                        || self
                            .answer_text
                            .as_deref()
                            .unwrap_or_default()
                            .trim()
                            .is_empty()
                    {
                        bail!(
                            "answered router question {} must name its trigger and text",
                            self.id
                        );
                    }
                }
            },
            QuestionStatus::Open | QuestionStatus::Expired => {
                if has_answer || self.answer_text.is_some() {
                    bail!(
                        "{} question {} cannot carry an answer",
                        self.status.as_str(),
                        self.id
                    );
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_worker_question_requires_its_ticket_and_report() {
        let error = Question::worker(
            "q1",
            "chat:1",
            "",
            None,
            "t1",
            "a1",
            "r1",
            "which file?",
            10,
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "question q1 must belong to a conversation"
        );
        let error = Question::worker(
            "q1",
            "chat:1",
            "c1",
            None,
            "",
            "a1",
            "r1",
            "which file?",
            10,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "worker question q1 must name a ticket");
        let error = Question::worker(
            "q1",
            "chat:1",
            "c1",
            None,
            "t1",
            "a1",
            "",
            "which file?",
            10,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "worker question q1 must name a report");
    }

    #[test]
    fn a_question_can_be_asked_and_answered_once() {
        let mut question = Question::worker(
            "q1",
            "chat:1",
            "c1",
            None,
            "t1",
            "a1",
            "r1",
            "which file?",
            10,
        )
        .unwrap();
        question.mark_asked("ref-1").unwrap();
        assert_eq!(question.asked_message_ref.as_deref(), Some("ref-1"));
        question.answer("trig:2", "answer:q1", 20).unwrap();
        assert_eq!(question.status, QuestionStatus::Answered);
        let error = question.answer("trig:3", "answer:q1:2", 30).unwrap_err();
        assert_eq!(error.to_string(), "question q1 is already answered");
    }
}
