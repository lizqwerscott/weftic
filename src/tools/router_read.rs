//! Read-only context tools for the Ticket Router.
//!
//! The prompt carries summaries and read handles, not full bodies. These
//! tools are the only way the Router can pull a Thread or a Ticket into the
//! the current turn's transcript (capped on persist); they never write a decision
//! or change a Ticket.

use anyhow::{Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::permissions::ToolGroup;
use crate::tools::{BoxedFuture, Tool, ToolContext};

const MAX_THREAD_MESSAGES: usize = 50;
const MAX_INPUTS: usize = 20;
const MAX_BODY: usize = 2_000;

pub struct ReadThreadTool;

#[derive(Deserialize)]
pub struct ReadThreadArgs {
    pub thread_id: String,
    #[serde(default)]
    pub limit: Option<usize>,
}

impl Tool for ReadThreadTool {
    type Args = ReadThreadArgs;

    const NAME: &'static str = "read_thread";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Read the recent messages of one Thread in the current scope. Use it when an event refers to earlier context that the summary does not explain."
    }

    fn system_description(&self) -> &str {
        "Read-only. Returns messages from one Thread (oldest first), including Fast Path and Ticket messages. It does not consume events, produce decisions, or change a Ticket. Use it only for a specific ambiguous reference; a read result is not a batch item."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "thread_id": {"type": "string", "description": "Thread id from an event card or an observable read handle."},
                "limit": {"type": "integer", "minimum": 1, "maximum": MAX_THREAD_MESSAGES, "description": "Maximum messages, defaults to 20."}
            },
            "required": ["thread_id"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let db = ctx
                .db
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("read_thread requires the ticket database"))?;
            let limit = args.limit.unwrap_or(20).clamp(1, MAX_THREAD_MESSAGES);
            let Some((conversation_id, turns)) = db
                .router_thread_messages(&ctx.scope, &args.thread_id, limit)
                .await?
            else {
                bail!(
                    "thread {} does not exist in scope {}",
                    args.thread_id,
                    ctx.scope
                );
            };

            let mut out = String::new();
            out.push_str(&format!("thread: {}\n", args.thread_id));
            out.push_str(&format!("conversation: {conversation_id}\n"));
            out.push_str(&format!("scope: {}\n", ctx.scope));
            if turns.is_empty() {
                out.push_str("(no text messages)\n");
            } else {
                for turn in turns {
                    out.push_str(&format!(
                        "- [{}] at {}: {}\n",
                        turn.role.as_str(),
                        turn.at,
                        truncate(&turn.text, MAX_BODY)
                    ));
                }
            }
            Ok(out)
        })
    }
}

pub struct ReadTicketTool;

#[derive(Deserialize)]
pub struct ReadTicketArgs {
    pub ticket_id: String,
}

impl Tool for ReadTicketTool {
    type Args = ReadTicketArgs;

    const NAME: &'static str = "read_ticket";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Read one Ticket's state, mandate, inputs, reports and assignments. Use it before replying to or re-dispatching a Ticket whose history is not clear from its card."
    }

    fn system_description(&self) -> &str {
        "Read-only. Returns a Ticket in the current scope. It does not send a message, attach a Thread, or change the Ticket; after reading, still submit a decision for the batch item that led you here."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "ticket_id": {"type": "string", "description": "Ticket id from an open ticket or a report card."}
            },
            "required": ["ticket_id"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let db = ctx
                .db
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("read_ticket requires the ticket database"))?;
            let Some(ticket) = db.load_ticket(&args.ticket_id).await? else {
                bail!("ticket {} does not exist", args.ticket_id);
            };
            if ticket.scope != ctx.scope {
                bail!(
                    "ticket {} is in scope {}, not {}",
                    ticket.id,
                    ticket.scope,
                    ctx.scope
                );
            }

            let inputs = db.ticket_inputs(&ticket.id, MAX_INPUTS).await?;
            let reports = db.ticket_reports(&ticket.id).await?;
            let assignments = db.ticket_assignments(&ticket.id).await?;

            let mut out = String::new();
            out.push_str(&format!("ticket: {}\n", ticket.id));
            out.push_str(&format!("title: {}\n", ticket.title));
            out.push_str(&format!("kind: {}\n", ticket.kind.as_str()));
            out.push_str(&format!("scope: {}\n", ticket.scope));
            out.push_str(&format!(
                "origin_trigger: {}\n",
                opt(&ticket.origin_trigger_id)
            ));
            out.push_str(&format!(
                "origin_thread: {}\n",
                opt(&ticket.origin_thread_id)
            ));
            match &ticket.ended {
                None => out.push_str("ended: no\n"),
                Some(end) => out.push_str(&format!(
                    "ended: {} at {} reason={}\n",
                    end.outcome.as_str(),
                    end.at,
                    end.reason.as_deref().unwrap_or("—")
                )),
            }
            out.push_str(&format!(
                "mandate: {} actor={} source={} scope={}\n",
                ticket.mandate.strength.as_str(),
                ticket.mandate.actor,
                ticket.mandate.source,
                ticket.mandate.scope
            ));

            out.push_str("inputs:\n");
            if inputs.is_empty() {
                out.push_str("  (none)\n");
            }
            for input in inputs {
                out.push_str(&format!(
                    "- {} [{}] at {} delivered={} read={}: {}\n",
                    input.id,
                    input.kind,
                    input.at,
                    input.delivered_at.is_some(),
                    input.read_at.is_some(),
                    truncate(&input.body, MAX_BODY)
                ));
            }

            out.push_str(&format!("reports: {}\n", reports.len()));
            if reports.is_empty() {
                out.push_str("  (none)\n");
            }
            for report in reports {
                out.push_str(&format!(
                    "- {} [{}] at {} worker={} relayed={}: {}\n",
                    report.id,
                    report.state,
                    report.at,
                    report.worker_name.as_deref().unwrap_or("—"),
                    report.relayed_at.is_some(),
                    truncate(&report.summary, MAX_BODY)
                ));
                if let Some(question) = report.question {
                    out.push_str(&format!(
                        "    question: {}\n",
                        truncate(&question, MAX_BODY)
                    ));
                }
                if let Some(answers) = report.answers {
                    out.push_str(&format!("    answers: {}\n", truncate(&answers, MAX_BODY)));
                }
            }

            out.push_str(&format!("assignments: {}\n", assignments.len()));
            if assignments.is_empty() {
                out.push_str("  (none)\n");
            }
            for assignment in assignments {
                out.push_str(&format!(
                    "- {} state={} worker={} started={} ended={} reason={}\n",
                    assignment.id,
                    assignment.state,
                    assignment.worker_name,
                    assignment
                        .started_at
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| "—".to_string()),
                    assignment
                        .ended_at
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| "—".to_string()),
                    assignment.ended_reason.as_deref().unwrap_or("—")
                ));
            }
            Ok(out)
        })
    }
}

fn opt(value: &Option<String>) -> &str {
    value.as_deref().unwrap_or("—")
}

fn truncate(text: &str, limit: usize) -> String {
    let mut chars = text.chars();
    let mut out: String = chars.by_ref().take(limit).collect();
    if chars.next().is_some() {
        out.push('…');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncates_at_a_character_boundary() {
        assert_eq!(truncate("abcdef", 3), "abc…");
        assert_eq!(truncate("abc", 3), "abc");
    }
}
#[cfg(test)]
mod handler_tests {
    use std::sync::Arc;

    use super::*;
    use crate::database::Database;
    use crate::ticket::{
        Conversation, ConversationKind, Mandate, MandateStrength, Thread, TicketDraft, TicketKind,
        TicketService, TicketTargetDraft, Trigger, TriggerDraft, TriggerKind,
    };
    use crate::tools::test_context;

    fn context(db: Arc<Database>, scope: &str) -> ToolContext {
        let mut ctx = test_context();
        ctx.db = Some(db);
        ctx.scope = scope.to_string();
        ctx
    }

    async fn seed_thread(db: &Database) {
        let conversation = Conversation::new(
            "conv:1",
            "telegram",
            "bot",
            "1",
            ConversationKind::Dm,
            "dm:owner",
            1,
        )
        .unwrap();
        db.save_conversation(&conversation).await.unwrap();
        let thread = Thread::reply_chain("th-1", &conversation, "telegram", "m1", 1).unwrap();
        db.save_thread(&thread).await.unwrap();
        for (id, text, at) in [("m1", "第一句", 5), ("m2", "第二句", 6)] {
            let mut draft =
                TriggerDraft::new(id, "conv:1", "dm:owner", "telegram", TriggerKind::Work, at);
            draft.human = true;
            draft.addressed = true;
            draft.text = Some(text.to_string());
            db.save_trigger(&Trigger::new(draft).unwrap())
                .await
                .unwrap();
            db.set_trigger_thread(id, "th-1").await.unwrap();
        }
    }

    async fn seed_ticket(db: &Database) {
        let conversation = Conversation::new(
            "conv:1",
            "telegram",
            "bot",
            "1",
            ConversationKind::Dm,
            "chat:1",
            1,
        )
        .unwrap();
        db.save_conversation(&conversation).await.unwrap();
        let thread = Thread::reply_chain("th-1", &conversation, "telegram", "m1", 1).unwrap();
        db.save_thread(&thread).await.unwrap();
        let mut draft = TicketDraft::new("t1", "Fix", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some("th-1".to_string());
        draft.origin_trigger_id = Some("m1".to_string());
        let ticket = TicketService::create(
            draft,
            Mandate {
                id: "mandate:t1".to_string(),
                ticket_id: "t1".to_string(),
                actor: "owner".to_string(),
                source: "telegram".to_string(),
                basis_trigger_id: Some("m1".to_string()),
                scope: "chat:1".to_string(),
                strength: MandateStrength::Explicit,
                policy_version: "v1".to_string(),
                created_at: 1,
                expires_at: None,
            },
            TicketTargetDraft {
                id: "target:t1".to_string(),
                conversation_id: "conv:1".to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();
    }

    #[tokio::test]
    async fn read_thread_returns_the_thread_in_this_scope() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        seed_thread(&db).await;
        let out = ReadThreadTool
            .call(
                ReadThreadArgs {
                    thread_id: "th-1".to_string(),
                    limit: Some(10),
                },
                context(db.clone(), "dm:owner"),
            )
            .await
            .unwrap();
        assert!(out.contains("thread: th-1"));
        assert!(out.contains("conversation: conv:1"));
        assert!(out.contains("第一句"));
        assert!(out.contains("第二句"));

        let err = ReadThreadTool
            .call(
                ReadThreadArgs {
                    thread_id: "th-1".to_string(),
                    limit: None,
                },
                context(db, "dm:other"),
            )
            .await
            .unwrap_err();
        assert_eq!(
            format!("{err}"),
            "thread th-1 does not exist in scope dm:other"
        );
    }

    #[tokio::test]
    async fn read_ticket_returns_the_ticket_in_this_scope() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        seed_ticket(&db).await;
        let out = ReadTicketTool
            .call(
                ReadTicketArgs {
                    ticket_id: "t1".to_string(),
                },
                context(db.clone(), "chat:1"),
            )
            .await
            .unwrap();
        assert!(out.contains("ticket: t1"));
        assert!(out.contains("title: Fix"));
        assert!(out.contains("inputs:\n  (none)"));

        let err = ReadTicketTool
            .call(
                ReadTicketArgs {
                    ticket_id: "t1".to_string(),
                },
                context(db, "chat:2"),
            )
            .await
            .unwrap_err();
        assert_eq!(format!("{err}"), "ticket t1 is in scope chat:1, not chat:2");
    }
}
