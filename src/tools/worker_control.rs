//! Worker session controls: answer, ask, and handback.
//!
//! These are session-only tools. The global catalog stays unchanged, so a
//! normal chat session never sees them; `AgentWorkerRunner` adds them to the
//! worker's normal tool groups.

use std::sync::Arc;

use anyhow::{Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::database::Database;
use crate::event::Timestamp;
use crate::permissions::ToolGroup;
use crate::ticket::ReportState;
use crate::tools::{BoxedFuture, Tool, ToolContext};

async fn require_worker(database: &Database, ctx: &ToolContext) -> Result<crate::ticket::Worker> {
    database
        .ticket_worker_by_session(ctx.session_key.as_str())
        .await?
        .ok_or_else(|| anyhow::anyhow!("this tool is only available in a ticket worker session"))
}

pub struct AnswerTool {
    database: Arc<Database>,
}

impl AnswerTool {
    pub fn new(database: Arc<Database>) -> Self {
        Self { database }
    }
}

#[derive(Deserialize)]
pub struct AnswerArgs {
    /// Atomic facts the Router can rewrite; not a finished user-facing message.
    pub facts: String,
    #[serde(default)]
    pub refs: Vec<String>,
    /// What you observed while answering: tool results, status, command output.
    #[serde(default)]
    pub evidence: Vec<String>,
}

impl Tool for AnswerTool {
    type Args = AnswerArgs;

    const NAME: &'static str = "answer";
    const GROUP: ToolGroup = ToolGroup::Report;

    fn description(&self) -> &str {
        "Answer a question about existing work with facts, not with a user-facing script. The Router rewrites the facts in the character voice. Do not call this after doing new work; use report for that."
    }

    fn system_description(&self) -> &str {
        "Use answer when the person asks about existing work — status, result, workflow, model, or why something happened — without starting a new job. Put the atomic facts in facts: what was run, what the result was, which file or model or workflow was used, and any refs the Router can quote. Put tool results or status observations in evidence, not in refs. Do not add a greeting, an apology, or a persona; the Router owns the wording. This does not change the Ticket state or end the Assignment; use report for finished work or progress. If you cannot answer from the ticket and its inputs, use ask instead of inventing."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "facts": {"type": "string", "description": "atomic facts and observations; no persona or final wording"},
                "refs": {"type": "array", "items": {"type": "string"}, "description": "files, media, or message ids that support the facts"},
                "evidence": {"type": "array", "items": {"type": "string"}, "description": "tool results or observations that support the facts"}
            },
            "required": ["facts"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            if args.facts.trim().is_empty() {
                bail!("facts must not be empty");
            }
            let database = self.database.as_ref();
            let worker = require_worker(database, &ctx).await?;
            let _ = worker;
            let meta =
                json!({"worker_reply": "answer", "refs": args.refs, "evidence": args.evidence})
                    .to_string();
            let id = database
                .report_from_session(
                    ctx.session_key.as_str(),
                    ReportState::Progress,
                    &args.facts,
                    None,
                    Some(&args.facts),
                    &meta,
                    Timestamp::now().as_millis(),
                )
                .await?;
            Ok(format!("answer recorded for {id}"))
        })
    }
}

pub struct AskTool {
    database: Arc<Database>,
}

impl AskTool {
    pub fn new(database: Arc<Database>) -> Self {
        Self { database }
    }
}

#[derive(Deserialize)]
pub struct AskArgs {
    /// What is missing, not the final wording of the question.
    pub missing: String,
}

impl Tool for AskTool {
    type Args = AskArgs;

    const NAME: &'static str = "ask";
    const GROUP: ToolGroup = ToolGroup::Report;

    fn description(&self) -> &str {
        "Ask the person for missing information. Record what is missing; the Router turns it into the actual question in the character voice."
    }

    fn system_description(&self) -> &str {
        "Use ask when the ticket and its inputs do not contain enough to answer or to proceed. missing should name the fact or choice you need, plus options when they are known. This creates a Question and wakes the Router; the Router asks the person, and the answer comes back as a new input. Do not use ask to report progress or to hand back a ticket."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "missing": {"type": "string", "description": "the missing fact or choice, with options if known"}
            },
            "required": ["missing"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            if args.missing.trim().is_empty() {
                bail!("missing must not be empty");
            }
            let database = self.database.as_ref();
            let _ = require_worker(database, &ctx).await?;
            let meta = json!({"worker_reply": "ask"}).to_string();
            let id = database
                .report_from_session(
                    ctx.session_key.as_str(),
                    ReportState::Waiting,
                    "worker needs more information",
                    Some(&args.missing),
                    None,
                    &meta,
                    Timestamp::now().as_millis(),
                )
                .await?;
            Ok(format!("question recorded for {id}"))
        })
    }
}

pub struct HandbackTool {
    database: Arc<Database>,
}

impl HandbackTool {
    pub fn new(database: Arc<Database>) -> Self {
        Self { database }
    }
}

#[derive(Deserialize)]
pub struct HandbackArgs {
    /// Why this input does not belong to this Ticket.
    pub reason: String,
}

impl Tool for HandbackTool {
    type Args = HandbackArgs;

    const NAME: &'static str = "handback";
    const GROUP: ToolGroup = ToolGroup::Report;

    fn description(&self) -> &str {
        "Return this input to the Router when it is not about this Ticket or needs a new Ticket. Do not use it for new work that belongs to this same Ticket; that is normal work."
    }

    fn system_description(&self) -> &str {
        "Use handback only when the input is misrouted: it belongs to another Ticket, or it needs a new Ticket that this Worker cannot create. Explain the mismatch in reason. This records a blocked report and puts the original event back in front of the Router, then ends this Assignment; the Router decides where it really belongs. New work that is part of this Ticket must be done here, not handed back."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "reason": {"type": "string", "description": "why this input does not belong to this Ticket"}
            },
            "required": ["reason"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            if args.reason.trim().is_empty() {
                bail!("reason must not be empty");
            }
            let database = self.database.as_ref();
            let worker = require_worker(database, &ctx).await?;
            let assignment = worker
                .active_assignment()
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("worker {} has no active assignment", worker.id))?;
            let ticket = database
                .load_ticket(&assignment.ticket_id)
                .await?
                .ok_or_else(|| {
                    anyhow::anyhow!("assignment {} names a missing ticket", assignment.id)
                })?;
            let now = Timestamp::now().as_millis();
            // Return every event that was waiting for this turn, not just the
            // latest one: a handback of a merged burst must not strand the
            // other events on the ended Assignment.
            let mut trigger_ids: Vec<String> = database
                .undelivered_inputs(&ticket.id)
                .await?
                .into_iter()
                .filter_map(|input| input.trigger_id)
                .collect();
            let meta = json!({"worker_reply": "handback"}).to_string();
            let report_id = database
                .report_from_session(
                    ctx.session_key.as_str(),
                    ReportState::Blocked,
                    &args.reason,
                    None,
                    None,
                    &meta,
                    now,
                )
                .await?;
            let report = database
                .load_report(&report_id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("handback report {report_id} disappeared"))?;
            if trigger_ids.is_empty() {
                let trigger_id = report.trigger_id.as_deref().ok_or_else(|| {
                    anyhow::anyhow!("handback needs a delivered trigger to return to the router")
                })?;
                trigger_ids.push(trigger_id.to_string());
            }
            trigger_ids.sort();
            trigger_ids.dedup();
            for trigger_id in &trigger_ids {
                database
                    .enqueue_router_event(&ticket.scope, trigger_id, now)
                    .await?;
            }
            if let Err(error) =
                crate::ticket::delivery::deliver_event_ids(database, &ticket.scope, &trigger_ids)
                    .await
            {
                tracing::warn!(
                    target: "ticket_worker",
                    "could not deliver the router cards for handback {report_id}: {error:#}"
                );
            }
            database
                .end_assignment(&assignment.id, "handback", now)
                .await?;
            Ok(format!("handback recorded for {report_id}"))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn fixture() -> (Arc<Database>, ToolContext) {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let mut draft = crate::ticket::TicketDraft::new(
            "t1",
            "Fix",
            crate::ticket::TicketKind::Conversation,
            "chat:1",
        );
        draft.initial_thread_id = Some("th-1".to_string());
        let ticket = crate::ticket::TicketService::create(
            draft,
            crate::ticket::Mandate {
                id: "m1".to_string(),
                ticket_id: "t1".to_string(),
                actor: "owner".to_string(),
                source: "telegram".to_string(),
                basis_trigger_id: None,
                scope: "chat:1".to_string(),
                strength: crate::ticket::MandateStrength::Explicit,
                policy_version: "v1".to_string(),
                created_at: 10,
                expires_at: None,
            },
            crate::ticket::TicketTargetDraft {
                id: "tt1".to_string(),
                conversation_id: "c-1".to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();
        let mut worker = crate::ticket::Worker::new(
            "w1",
            "chat:1",
            crate::ticket::WorkerKind::Task,
            "worker",
            "Worker",
            "agent:worker:1",
            30,
        );
        let assignment = worker.claim("a1", "t1", 31).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();
        db.save_ticket_input(
            &crate::ticket::TicketInput::trigger("in1", "t1", "trig:1", "f1", "draw", 32).unwrap(),
        )
        .await
        .unwrap();
        db.mark_ticket_input_delivered("in1", "a1", 33)
            .await
            .unwrap();
        let mut ctx = crate::tools::test_context();
        ctx.db = Some(db.clone());
        ctx.session_key = crate::channel::SessionKey::from("agent:worker:1");
        ctx.scope = "chat:1".to_string();
        (db, ctx)
    }

    #[tokio::test]
    async fn an_answer_is_a_visible_progress_report_with_facts() {
        let (db, ctx) = fixture().await;
        let tool = AnswerTool::new(db.clone());
        let result = tool
            .call(
                AnswerArgs {
                    facts: "workflow: ComfyUI; model: flux".to_string(),
                    refs: vec!["f1".to_string()],
                    evidence: vec!["service_status(draw): up".to_string()],
                },
                ctx,
            )
            .await
            .unwrap();
        assert!(
            result.starts_with("answer recorded for report:"),
            "{result}"
        );
        let reports = db.unrelayed_reports_in_scope("chat:1").await.unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].state, ReportState::Progress);
        assert_eq!(
            reports[0].answers.as_deref(),
            Some("workflow: ComfyUI; model: flux")
        );
        assert!(reports[0].meta.contains("\"worker_reply\":\"answer\""));
        assert!(reports[0].meta.contains("service_status(draw): up"));
    }

    #[tokio::test]
    async fn an_ask_creates_a_worker_question() {
        let (db, ctx) = fixture().await;
        let tool = AskTool::new(db.clone());
        let result = tool
            .call(
                AskArgs {
                    missing: "which model should I use?".to_string(),
                },
                ctx,
            )
            .await
            .unwrap();
        assert!(
            result.starts_with("question recorded for report:"),
            "{result}"
        );
        let questions = db.open_questions_for_scope("chat:1", 10).await.unwrap();
        assert_eq!(questions.len(), 1);
        assert_eq!(questions[0].text, "which model should I use?");
        assert_eq!(questions[0].ticket_id.as_deref(), Some("t1"));
    }

    #[tokio::test]
    async fn a_handback_ends_the_assignment_and_returns_the_event() {
        let (db, ctx) = fixture().await;
        let tool = HandbackTool::new(db.clone());
        let result = tool
            .call(
                HandbackArgs {
                    reason: "this belongs to t2".to_string(),
                },
                ctx,
            )
            .await
            .unwrap();
        assert!(
            result.starts_with("handback recorded for report:"),
            "{result}"
        );
        let assignment = db.load_assignment("a1").await.unwrap().unwrap();
        assert_eq!(assignment.state, crate::ticket::AssignmentState::Ended);
        assert_eq!(assignment.ended_reason.as_deref(), Some("handback"));
        assert!(
            db.pending_router_scopes()
                .await
                .unwrap()
                .iter()
                .any(|scope| scope == "chat:1")
        );
        let reports = db.unrelayed_reports_in_scope("chat:1").await.unwrap();
        assert!(
            reports
                .iter()
                .any(|report| report.state == ReportState::Blocked)
        );
    }

    #[tokio::test]
    async fn control_tools_reject_empty_payloads() {
        let (db, ctx) = fixture().await;
        let answer = AnswerTool::new(db.clone())
            .call(
                AnswerArgs {
                    facts: "   ".to_string(),
                    refs: Vec::new(),
                    evidence: Vec::new(),
                },
                ctx.clone(),
            )
            .await
            .unwrap_err();
        assert_eq!(answer.to_string(), "facts must not be empty");
        let ask = AskTool::new(db.clone())
            .call(
                AskArgs {
                    missing: "".to_string(),
                },
                ctx.clone(),
            )
            .await
            .unwrap_err();
        assert_eq!(ask.to_string(), "missing must not be empty");
        let handback = HandbackTool::new(db.clone())
            .call(
                HandbackArgs {
                    reason: "\n".to_string(),
                },
                ctx,
            )
            .await
            .unwrap_err();
        assert_eq!(handback.to_string(), "reason must not be empty");
        assert!(
            db.unrelayed_reports_in_scope("chat:1")
                .await
                .unwrap()
                .is_empty()
        );
    }
}
