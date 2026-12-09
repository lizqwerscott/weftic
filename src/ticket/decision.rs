//! The Slow Path decision contract.
//!
//! The internal decision contract shared by action tools, replay and tests.
//! The live Router executes each action immediately; this type validates one
//! decision and the optional batch coverage used by `apply_decisions`. Parsing and
//! validation live here, away from the database and the model, so a malformed
//! answer is rejected before any write. Coverage is checked separately against
//! the exact set of events and reports in the batch.

use std::collections::BTreeSet;

use anyhow::{Context, Result, bail};
use serde_json::{Map, Value};

use crate::stickers::Taxonomy;

/// How an attach/dispatch decision names its Thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ThreadChoice {
    /// Create a Thread rooted at the earliest event in `event_ids`. The
    /// optional root must be one of those events.
    New { root_trigger_id: Option<String> },
    /// Reuse an existing Thread.
    Existing(String),
}

/// The Router's action for one decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouterAction {
    Attach,
    Dispatch,
    Message,
    Ignore,
    ReplyTicket,
    AnswerQuestion,
    Clarify,
}

impl RouterAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Attach => "attach",
            Self::Dispatch => "dispatch",
            Self::Message => "message",
            Self::Ignore => "ignore",
            Self::ReplyTicket => "reply_ticket",
            Self::AnswerQuestion => "answer_question",
            Self::Clarify => "clarify",
        }
    }
}

/// The model-facing part of a dispatch mandate. The executor fills in the
/// identity, actor, scope, and timestamps; the Router only explains why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MandateIntent {
    pub reason: Option<String>,
}

/// One decision. `text` is the model-authored reply for `message`; it is never
/// assembled by the host, so several messages in one batch can say different
/// things.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouterDecision {
    pub action: RouterAction,
    pub thread: Option<ThreadChoice>,
    pub ticket_id: Option<String>,
    pub event_ids: Vec<String>,
    pub report_ids: Vec<String>,
    pub target_id: Option<String>,
    pub question_id: Option<String>,
    pub text: Option<String>,
    /// A bucket id whose sticker may ride along with this reply. The runtime
    /// decides whether this one gets a picture (the per-picture cooldown, an
    /// empty bucket, a channel that cannot carry it); the model only names how
    /// the reply feels.
    pub sticker: Option<String>,
    /// An event id whose platform message the reply should quote: one of
    /// `event_ids`, or an earlier message from a ticket this batch covers.
    /// The host resolves it and translates it; the model never sees a
    /// platform id.
    pub reply_to: Option<String>,
    /// A short user-visible acknowledgement carried by attach/dispatch. It is
    /// part of the same decision that consumes the event, so acknowledging a
    /// request and starting/attaching work never covers an event twice.
    pub acknowledgement: Option<String>,
    pub mandate: Option<MandateIntent>,
    /// Routing context the Router wants the Worker to see. It is not a plan or
    /// acceptance criteria; it exists because a fresh Worker cannot see the
    /// conversation the event came from.
    pub note: Option<String>,
    /// Save an attach's inputs without claiming an Assignment. The events still
    /// land on the Ticket (including media), but no Worker turn starts; the next
    /// attach without defer delivers every undelivered input in one turn.
    pub defer: bool,
    pub reason: Option<String>,
}

/// An event id names a stored message, so it is `m` followed by digits. This
/// only checks the shape; whether that message belongs to this batch or to a
/// ticket the batch covers is a database question the runtime answers.
fn is_event_id(id: &str) -> bool {
    id.strip_prefix('m').is_some_and(|digits| {
        !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
    })
}

impl RouterDecision {
    fn parse(value: &Value) -> Result<Self> {
        let object = value
            .as_object()
            .ok_or_else(|| anyhow::anyhow!("decision must be a JSON object"))?;
        ensure_only(
            object,
            &[
                "action",
                "thread",
                "ticket_id",
                "event_ids",
                "report_ids",
                "target_id",
                "question_id",
                "text",
                "sticker",
                "reply_to",
                "acknowledgement",
                "mandate",
                "note",
                "defer",
                "reason",
            ],
            "decision",
        )?;

        let action = match required_string(object, "action", "decision")?.as_str() {
            "attach" => RouterAction::Attach,
            "dispatch" => RouterAction::Dispatch,
            "message" => RouterAction::Message,
            "ignore" => RouterAction::Ignore,
            "reply_ticket" => RouterAction::ReplyTicket,
            "answer_question" => RouterAction::AnswerQuestion,
            "clarify" => RouterAction::Clarify,
            other => bail!(
                "decision.action must be attach, dispatch, message, ignore, reply_ticket, answer_question, or clarify, not {other}"
            ),
        };

        let decision = Self {
            action,
            thread: match object.get("thread") {
                None | Some(Value::Null) => None,
                Some(value) => Some(parse_thread(value)?),
            },
            ticket_id: optional_string(object, "ticket_id", "decision")?,
            event_ids: id_list(object, "event_ids", "decision")?,
            report_ids: id_list(object, "report_ids", "decision")?,
            target_id: optional_string(object, "target_id", "decision")?,
            question_id: optional_string(object, "question_id", "decision")?,
            text: optional_string(object, "text", "decision")?,
            sticker: optional_string(object, "sticker", "decision")?,
            reply_to: optional_string(object, "reply_to", "decision")?,
            acknowledgement: optional_string(object, "acknowledgement", "decision")?,
            mandate: match object.get("mandate") {
                None | Some(Value::Null) => None,
                Some(value) => Some(parse_mandate(value)?),
            },
            note: optional_string(object, "note", "decision")?,
            defer: optional_bool(object, "defer", "decision")?,
            reason: optional_string(object, "reason", "decision")?,
        };
        decision.validate()?;
        Ok(decision)
    }

    /// Validate the decision in isolation. Cross-decision and database
    /// checks (scope, conversation, target ownership) happen later.
    pub fn validate(&self) -> Result<()> {
        let what = self.action.as_str();
        if self.event_ids.is_empty() && self.report_ids.is_empty() {
            bail!("{what} decision must name event_ids or report_ids");
        }
        if let Some(sticker) = &self.sticker {
            if self.action != RouterAction::Message {
                bail!("{what} decision cannot carry a sticker");
            }
            let taxonomy = Taxonomy::embedded();
            if taxonomy.get(sticker).is_none() {
                let buckets: Vec<&str> = taxonomy.all().iter().map(|e| e.id.as_str()).collect();
                bail!(
                    "{what} decision names sticker {sticker}, which is not a bucket: use one of {}",
                    buckets.join(", ")
                );
            }
        }
        if !self.event_ids.is_empty() && !self.report_ids.is_empty() {
            bail!("{what} decision cannot mix event_ids and report_ids");
        }
        if let Some(reply_to) = &self.reply_to {
            if !matches!(
                self.action,
                RouterAction::Message | RouterAction::ReplyTicket | RouterAction::Clarify
            ) {
                bail!("{what} decision cannot quote a message");
            }
            if !is_event_id(reply_to) {
                bail!("{what} decision names reply_to {reply_to} which is not an event id");
            }
        }

        match self.action {
            RouterAction::Attach => {
                if self.thread.is_none() {
                    bail!("attach decision needs a thread");
                }
                if self.ticket_id.is_none() {
                    bail!("attach decision needs a ticket_id");
                }
                if !self.report_ids.is_empty() {
                    bail!("attach decision cannot carry report_ids");
                }
                reject_text_and_target(self)?;
                if self.mandate.is_some() {
                    bail!("attach decision cannot carry a mandate");
                }
            }
            RouterAction::Dispatch => {
                if self.thread.is_none() {
                    bail!("dispatch decision needs a thread");
                }
                if self.ticket_id.is_some() {
                    bail!("dispatch decision creates a Ticket and cannot name ticket_id");
                }
                if !self.report_ids.is_empty() {
                    bail!("dispatch decision cannot carry report_ids");
                }
                reject_text_and_target(self)?;
                if self.mandate.is_none() {
                    bail!("dispatch decision needs a mandate");
                }
            }
            RouterAction::Message => {
                if self.ticket_id.is_some() {
                    bail!("message decision cannot carry a ticket_id");
                }
                if self.text.is_none() {
                    bail!("message decision needs text");
                }
                if self.target_id.is_some() && self.report_ids.is_empty() {
                    bail!("message decision cannot carry target_id without report_ids");
                }
                if self.mandate.is_some() {
                    bail!("message decision cannot carry a mandate");
                }
            }
            RouterAction::Ignore => {
                if self.ticket_id.is_some() {
                    bail!("ignore decision cannot carry a ticket_id");
                }
                if self.text.is_some() {
                    bail!("ignore decision cannot carry text");
                }
                if self.target_id.is_some() {
                    bail!("ignore decision cannot carry target_id");
                }
                if self.mandate.is_some() {
                    bail!("ignore decision cannot carry a mandate");
                }
            }
            RouterAction::ReplyTicket => {
                if self.thread.is_some() {
                    bail!("reply_ticket decision cannot carry a thread");
                }
                if self.ticket_id.is_none() {
                    bail!("reply_ticket decision needs a ticket_id");
                }
                if !self.report_ids.is_empty() {
                    bail!("reply_ticket decision cannot carry report_ids");
                }
                if self.text.is_none() {
                    bail!("reply_ticket decision needs text");
                }
                if self.target_id.is_some() {
                    bail!("reply_ticket decision cannot carry target_id");
                }
                if self.mandate.is_some() {
                    bail!("reply_ticket decision cannot carry a mandate");
                }
            }
            RouterAction::AnswerQuestion => {
                if self.question_id.is_none() {
                    bail!("answer_question decision needs a question_id");
                }
                if self.thread.is_some() {
                    bail!("answer_question decision cannot carry a thread");
                }
                if self.ticket_id.is_some() {
                    bail!("answer_question decision cannot carry a ticket_id");
                }
                if !self.report_ids.is_empty() {
                    bail!("answer_question decision cannot carry report_ids");
                }
                if self.target_id.is_some() {
                    bail!("answer_question decision cannot carry target_id");
                }
                if self.text.is_some() {
                    bail!("answer_question decision cannot carry text");
                }
                if self.acknowledgement.is_some() {
                    bail!("answer_question decision cannot carry acknowledgement");
                }
                if self.mandate.is_some() {
                    bail!("answer_question decision cannot carry a mandate");
                }
                if self.note.is_some() {
                    bail!("answer_question decision cannot carry a note");
                }
            }
            RouterAction::Clarify => {
                if self.question_id.is_some() {
                    bail!("clarify decision creates a question and cannot name question_id");
                }
                if self.thread.is_some() {
                    bail!("clarify decision cannot carry a thread");
                }
                if self.ticket_id.is_some() {
                    bail!("clarify decision cannot carry a ticket_id");
                }
                if !self.report_ids.is_empty() {
                    bail!("clarify decision cannot carry report_ids");
                }
                if self.target_id.is_some() {
                    bail!("clarify decision cannot carry target_id");
                }
                if self
                    .text
                    .as_deref()
                    .is_none_or(|text| text.trim().is_empty())
                {
                    bail!("clarify decision needs a question in text");
                }
                if self.acknowledgement.is_some() {
                    bail!("clarify decision cannot carry acknowledgement");
                }
                if self.mandate.is_some() {
                    bail!("clarify decision cannot carry a mandate");
                }
                if self.note.is_some() {
                    bail!("clarify decision cannot carry a note");
                }
            }
        }

        if self.defer {
            if self.action != RouterAction::Attach {
                bail!("{what} decision cannot defer");
            }
            if self.acknowledgement.is_none() {
                bail!("deferring attach decision needs an acknowledgement");
            }
        }

        if let Some(acknowledgement) = &self.acknowledgement {
            if !matches!(self.action, RouterAction::Attach | RouterAction::Dispatch) {
                bail!("{what} decision cannot carry acknowledgement");
            }
            if acknowledgement.trim().is_empty() {
                bail!("{what} decision cannot carry an empty acknowledgement");
            }
            if acknowledgement.chars().count() > 1_000 {
                bail!("{what} decision acknowledgement must be at most 1000 characters");
            }
        }

        if let Some(note) = &self.note {
            // Both actions hand work to a fresh Worker: dispatch uses the note
            // as supplementary context, attach needs it because a follow-up
            // like "画吧" carries no subject of its own.
            if !matches!(self.action, RouterAction::Attach | RouterAction::Dispatch) {
                bail!("{what} decision cannot carry a note");
            }
            if note.trim().is_empty() {
                bail!("{what} decision cannot carry an empty note");
            }
            if note.chars().count() > 30 {
                bail!("{what} note must be at most 30 characters");
            }
        }

        if let Some(ThreadChoice::New {
            root_trigger_id: Some(root),
        }) = &self.thread
            && !self.event_ids.contains(root)
        {
            bail!("{what} decision names root_trigger_id {root} which is not one of its event_ids");
        }
        Ok(())
    }
}

fn reject_text_and_target(decision: &RouterDecision) -> Result<()> {
    if decision.text.is_some() {
        bail!("{} decision cannot carry text", decision.action.as_str());
    }
    if decision.target_id.is_some() {
        bail!(
            "{} decision cannot carry target_id",
            decision.action.as_str()
        );
    }
    Ok(())
}

/// A parsed internal decision set (used by replay and the legacy test maker).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecisionSet {
    pub decisions: Vec<RouterDecision>,
}

impl DecisionSet {
    /// Parse the Router answer. The whole answer is rejected if any decision
    /// is malformed, so no partial write is possible.
    pub fn parse(output: &str) -> Result<Self> {
        let value: Value =
            serde_json::from_str(output).context("router output is not valid JSON")?;
        let object = value
            .as_object()
            .ok_or_else(|| anyhow::anyhow!("router output must be a JSON object"))?;
        ensure_only(object, &["decisions"], "router output")?;
        let decisions = object
            .get("decisions")
            .ok_or_else(|| anyhow::anyhow!("router output needs a decisions array"))?;
        let decisions = decisions
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("router output.decisions must be an array"))?;
        if decisions.is_empty() {
            bail!("router output has no decisions");
        }
        let mut parsed = Vec::with_capacity(decisions.len());
        for decision in decisions {
            parsed.push(RouterDecision::parse(decision)?);
        }
        Ok(Self { decisions: parsed })
    }

    /// Each event and report must be covered exactly once.
    pub fn validate_coverage(&self, events: &[String], reports: &[String]) -> Result<()> {
        let events: BTreeSet<&str> = events.iter().map(String::as_str).collect();
        let reports: BTreeSet<&str> = reports.iter().map(String::as_str).collect();
        let mut seen_events = BTreeSet::new();
        let mut seen_reports = BTreeSet::new();

        for decision in &self.decisions {
            for event in &decision.event_ids {
                if !events.contains(event.as_str()) {
                    bail!("decision covers event {event} which is not in the batch");
                }
                if !seen_events.insert(event.as_str()) {
                    bail!("event {event} is covered by more than one decision");
                }
            }
            for report in &decision.report_ids {
                if !reports.contains(report.as_str()) {
                    bail!("decision covers report {report} which is not in the batch");
                }
                if !seen_reports.insert(report.as_str()) {
                    bail!("report {report} is covered by more than one decision");
                }
            }
        }

        if let Some(event) = events.iter().find(|event| !seen_events.contains(*event)) {
            bail!("event {event} is not covered by any decision");
        }
        if let Some(report) = reports
            .iter()
            .find(|report| !seen_reports.contains(*report))
        {
            bail!("report {report} is not covered by any decision");
        }
        Ok(())
    }
}

fn parse_thread(value: &Value) -> Result<ThreadChoice> {
    let object = value
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("decision.thread must be a JSON object"))?;
    ensure_only(
        object,
        &["mode", "thread_id", "root_trigger_id"],
        "decision.thread",
    )?;
    match required_string(object, "mode", "decision.thread")?.as_str() {
        "new" => {
            if object.contains_key("thread_id") {
                bail!("decision.thread cannot carry thread_id when mode is new");
            }
            Ok(ThreadChoice::New {
                root_trigger_id: optional_string(object, "root_trigger_id", "decision.thread")?,
            })
        }
        "existing" => {
            if object.contains_key("root_trigger_id") {
                bail!("decision.thread cannot carry root_trigger_id when mode is existing");
            }
            Ok(ThreadChoice::Existing(required_string(
                object,
                "thread_id",
                "decision.thread",
            )?))
        }
        other => bail!("decision.thread.mode must be new or existing, not {other}"),
    }
}

fn parse_mandate(value: &Value) -> Result<MandateIntent> {
    let object = value
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("decision.mandate must be a JSON object"))?;
    Ok(MandateIntent {
        reason: optional_string(object, "reason", "decision.mandate")?,
    })
}

fn ensure_only(object: &Map<String, Value>, allowed: &[&str], what: &str) -> Result<()> {
    for key in object.keys() {
        if !allowed.contains(&key.as_str()) {
            bail!("{what} has unknown field {key}");
        }
    }
    Ok(())
}

fn required_string(object: &Map<String, Value>, key: &str, what: &str) -> Result<String> {
    optional_string(object, key, what)?.ok_or_else(|| anyhow::anyhow!("{what} needs {key}"))
}

fn optional_string(object: &Map<String, Value>, key: &str, what: &str) -> Result<Option<String>> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if !value.trim().is_empty() => Ok(Some(value.clone())),
        Some(Value::String(_)) => bail!("{what}.{key} must not be empty"),
        Some(_) => bail!("{what}.{key} must be a string"),
    }
}

fn optional_bool(object: &Map<String, Value>, key: &str, what: &str) -> Result<bool> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(false),
        Some(Value::Bool(value)) => Ok(*value),
        Some(_) => bail!("{what}.{key} must be a boolean"),
    }
}

fn id_list(object: &Map<String, Value>, key: &str, what: &str) -> Result<Vec<String>> {
    let Some(value) = object.get(key) else {
        return Ok(Vec::new());
    };
    if value.is_null() {
        return Ok(Vec::new());
    }
    let items = value
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("{what}.{key} must be an array"))?;
    let mut ids = Vec::with_capacity(items.len());
    for item in items {
        let id = item
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("{what}.{key} must contain strings"))?;
        if id.trim().is_empty() {
            bail!("{what}.{key} must not contain an empty id");
        }
        if ids.iter().any(|seen| seen == id) {
            bail!("{what}.{key} names {id} more than once");
        }
        ids.push(id.to_string());
    }
    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_mixed_batch() {
        let output = r#"
        {
          "decisions": [
            {
              "action": "dispatch",
              "thread": {"mode": "new", "root_trigger_id": "m42"},
              "event_ids": ["m42", "m43"],
              "mandate": {"reason": "one new task"},
              "reason": "same new task"
            },
            {"action": "message", "report_ids": ["r10"], "text": "done"},
            {"action": "ignore", "event_ids": ["m44"], "reason": "banter"}
          ]
        }
        "#;
        let set = DecisionSet::parse(output).unwrap();
        assert_eq!(set.decisions.len(), 3);
        assert_eq!(set.decisions[0].action, RouterAction::Dispatch);
        assert_eq!(
            set.decisions[0].thread,
            Some(ThreadChoice::New {
                root_trigger_id: Some("m42".to_string())
            })
        );
        assert_eq!(set.decisions[1].text.as_deref(), Some("done"));
    }

    #[test]
    fn attach_and_dispatch_can_carry_an_acknowledgement() {
        let set = DecisionSet::parse(
            r#"{"decisions":[{"action":"dispatch","thread":{"mode":"new"},"event_ids":["m1"],"mandate":{},"acknowledgement":"I'll take a look."}]}"#,
        )
        .unwrap();
        assert_eq!(
            set.decisions[0].acknowledgement.as_deref(),
            Some("I'll take a look.")
        );

        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"hi","acknowledgement":"hi"}]}"#,
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "message decision cannot carry acknowledgement"
        );

        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"dispatch","thread":{"mode":"new"},"event_ids":["m1"],"mandate":{},"acknowledgement":"  "}]}"#,
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "decision.acknowledgement must not be empty"
        );
    }

    #[test]
    fn a_dispatch_note_is_short_routing_context() {
        let set = DecisionSet::parse(
            r#"{"decisions":[{"action":"dispatch","thread":{"mode":"new"},"event_ids":["m1"],"mandate":{},"note":"接着上一张画"}]}"#,
        )
        .unwrap();
        assert_eq!(set.decisions[0].note.as_deref(), Some("接着上一张画"));

        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"hi","note":"x"}]}"#,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "message decision cannot carry a note");

        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"dispatch","thread":{"mode":"new"},"event_ids":["m1"],"mandate":{},"note":"1234567890123456789012345678901"}]}"#,
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "dispatch note must be at most 30 characters"
        );
    }

    #[test]
    fn a_reply_names_a_stored_message_to_quote() {
        let set = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1","m2"],"text":"hi","reply_to":"m2"}]}"#,
        )
        .unwrap();
        assert_eq!(set.decisions[0].reply_to.as_deref(), Some("m2"));

        // An id outside this batch parses: the runtime decides whether the
        // message belongs to a ticket the batch covers.
        let set = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"hi","reply_to":"m9"}]}"#,
        )
        .unwrap();
        assert_eq!(set.decisions[0].reply_to.as_deref(), Some("m9"));

        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"hi","reply_to":"m nine"}]}"#,
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "message decision names reply_to m nine which is not an event id"
        );

        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"ignore","event_ids":["m1"],"reply_to":"m1"}]}"#,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "ignore decision cannot quote a message");
    }

    #[test]
    fn a_sticker_names_a_bucket_and_only_a_message_carries_one() {
        let set = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"好耶","sticker":"celebrate"}]}"#,
        )
        .unwrap();
        assert_eq!(set.decisions[0].sticker.as_deref(), Some("celebrate"));

        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"hi","sticker":"happy"}]}"#,
        )
        .unwrap_err();
        let buckets: Vec<&str> = Taxonomy::embedded()
            .all()
            .iter()
            .map(|emotion| emotion.id.as_str())
            .collect();
        assert_eq!(
            error.to_string(),
            format!(
                "message decision names sticker happy, which is not a bucket: use one of {}",
                buckets.join(", ")
            )
        );

        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"ignore","event_ids":["m1"],"sticker":"laugh"}]}"#,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "ignore decision cannot carry a sticker");
    }

    #[test]
    fn only_attach_can_defer_and_defer_asks_first() {
        let set = DecisionSet::parse(
            r#"{"decisions":[{"action":"attach","thread":{"mode":"existing","thread_id":"th-1"},"ticket_id":"t1","event_ids":["m1"],"acknowledgement":"要拿着重画还是当配色参考？","defer":true}]}"#,
        )
        .unwrap();
        assert!(set.decisions[0].defer);

        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"hi","defer":true}]}"#,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "message decision cannot defer");

        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"attach","thread":{"mode":"existing","thread_id":"th-1"},"ticket_id":"t1","event_ids":["m1"],"defer":true}]}"#,
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "deferring attach decision needs an acknowledgement"
        );
    }

    #[test]
    fn an_attach_note_is_routing_context() {
        let set = DecisionSet::parse(
            r#"{"decisions":[{"action":"attach","thread":{"mode":"existing","thread_id":"th-1"},"ticket_id":"t1","event_ids":["m1"],"note":"继续画机械动力娘（Create 模组拟人娘）"}]}"#,
        )
        .unwrap();
        assert_eq!(
            set.decisions[0].note.as_deref(),
            Some("继续画机械动力娘（Create 模组拟人娘）")
        );
    }

    #[test]
    fn a_dispatch_mandate_keeps_the_routers_reason() {
        let set = DecisionSet::parse(
            r#"{"decisions":[{"action":"dispatch","thread":{"mode":"new"},"event_ids":["m1"],"mandate":{"reason":"draw it"}}]}"#,
        )
        .unwrap();
        assert_eq!(
            set.decisions[0].mandate.as_ref().unwrap().reason.as_deref(),
            Some("draw it")
        );
    }

    #[test]
    fn accepts_a_message_that_assigns_a_thread() {
        let set = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","thread":{"mode":"new"},"event_ids":["m1"],"text":"hi"}]}"#,
        )
        .unwrap();
        assert_eq!(
            set.decisions[0].thread,
            Some(ThreadChoice::New {
                root_trigger_id: None
            })
        );
    }

    #[test]
    fn accepts_an_ignore_that_assigns_an_existing_thread() {
        let set = DecisionSet::parse(
            r#"{"decisions":[{"action":"ignore","thread":{"mode":"existing","thread_id":"th-1"},"event_ids":["m1"],"reason":"banter"}]}"#,
        )
        .unwrap();
        assert_eq!(
            set.decisions[0].thread,
            Some(ThreadChoice::Existing("th-1".to_string()))
        );
    }

    #[test]
    fn rejects_a_decision_that_mixes_events_and_reports() {
        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"ignore","event_ids":["m1"],"report_ids":["r1"]}]}"#,
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "ignore decision cannot mix event_ids and report_ids"
        );
    }

    #[test]
    fn rejects_a_message_without_text() {
        let error =
            DecisionSet::parse(r#"{"decisions":[{"action":"message","event_ids":["m1"]}]}"#)
                .unwrap_err();
        assert_eq!(error.to_string(), "message decision needs text");
    }

    #[test]
    fn rejects_an_attach_without_a_ticket() {
        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"attach","thread":{"mode":"existing","thread_id":"t1"},"event_ids":["m1"]}]}"#,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "attach decision needs a ticket_id");
    }

    #[test]
    fn rejects_a_dispatch_without_a_mandate() {
        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"dispatch","thread":{"mode":"new"},"event_ids":["m1"]}]}"#,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "dispatch decision needs a mandate");
    }

    #[test]
    fn a_reply_ticket_decision_carries_the_reply_text() {
        let set = DecisionSet::parse(
            r#"{"decisions":[{"action":"reply_ticket","ticket_id":"t1","event_ids":["m1"],"text":"it is running"}]}"#,
        )
        .unwrap();
        assert_eq!(set.decisions[0].action, RouterAction::ReplyTicket);
        assert_eq!(set.decisions[0].text.as_deref(), Some("it is running"));

        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"reply_ticket","ticket_id":"t1","event_ids":["m1"]}]}"#,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "reply_ticket decision needs text");
    }

    #[test]
    fn rejects_a_target_on_an_event_message() {
        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"target_id":"tt1","text":"hi"}]}"#,
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "message decision cannot carry target_id without report_ids"
        );
    }

    #[test]
    fn rejects_unknown_fields() {
        let error = DecisionSet::parse(
            r#"{"decisions":[{"action":"ignore","event_ids":["m1"],"foo":true}]}"#,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "decision has unknown field foo");
    }

    #[test]
    fn rejects_duplicate_ids_within_a_decision() {
        let error =
            DecisionSet::parse(r#"{"decisions":[{"action":"ignore","event_ids":["m1","m1"]}]}"#)
                .unwrap_err();
        assert_eq!(
            error.to_string(),
            "decision.event_ids names m1 more than once"
        );
    }

    #[test]
    fn coverage_requires_every_event_and_report_exactly_once() {
        let set = DecisionSet::parse(
            r#"{"decisions":[{"action":"ignore","event_ids":["m1"]},{"action":"ignore","report_ids":["r1"]}]}"#,
        )
        .unwrap();
        let events = vec!["m1".to_string()];
        let reports = vec!["r1".to_string()];
        set.validate_coverage(&events, &reports).unwrap();

        let only_events =
            DecisionSet::parse(r#"{"decisions":[{"action":"ignore","event_ids":["m1"]}]}"#)
                .unwrap();
        let missing = only_events
            .validate_coverage(&events, &["r2".to_string()])
            .unwrap_err();
        assert_eq!(
            missing.to_string(),
            "report r2 is not covered by any decision"
        );

        let duplicate = DecisionSet::parse(
            r#"{"decisions":[{"action":"ignore","event_ids":["m1"]},{"action":"ignore","event_ids":["m1"]}]}"#,
        )
        .unwrap()
        .validate_coverage(&events, &[])
        .unwrap_err();
        assert_eq!(
            duplicate.to_string(),
            "event m1 is covered by more than one decision"
        );
    }
}
