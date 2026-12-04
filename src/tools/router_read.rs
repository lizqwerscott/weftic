//! Read-only context tools for the Ticket Router.
//!
//! The prompt carries summaries and read handles, not full bodies. These
//! tools are the only way the Router can pull a Thread or a Ticket into the
//! the current turn's transcript (capped on persist); they never write a decision
//! or change a Ticket.

use anyhow::{Result, bail};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::permissions::ToolGroup;
use crate::tools::{BoxedFuture, Tool, ToolContext};

const MAX_THREAD_MESSAGES: usize = 50;
const MAX_INPUTS: usize = 20;
const MAX_BODY: usize = 2_000;
const MAX_READ_BODY: usize = 4_000;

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

/// Unified read-only resource reader for the Router.
///
/// `read_thread` and `read_ticket` remain as aliases for older prompts. The
/// `read_resource` tool adds message/report kinds and an opaque cursor for
/// paged Thread/Ticket-input history. It never mutates a Ticket or consumes a batch
/// item.
pub struct ReadTool;

#[derive(Deserialize)]
pub struct ReadArgs {
    pub kind: String,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
}

const LIST_KINDS: &[&str] = &["tickets", "threads", "questions"];

impl Tool for ReadTool {
    type Args = ReadArgs;

    const NAME: &'static str = "read_resource";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Read one Thread, message, Ticket or report by id, or list the Ticket, Thread and question ids of this scope."
    }

    fn system_description(&self) -> &str {
        "Read-only. kind=\"thread\"/\"message\"/\"ticket\"/\"report\" needs an id and returns that body (threads and tickets are paginated with cursor). kind=\"tickets\"/\"threads\"/\"questions\" needs no id and returns one line per id in this scope, so you can find out which Ticket or Thread exists before reading or attaching. It does not consume events, produce decisions, or change a Ticket. A read result is not a batch item."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "kind": {
                    "type": "string",
                    "enum": ["thread", "message", "ticket", "report", "tickets", "threads", "questions"],
                    "description": "thread, message, ticket and report read one id; tickets, threads and questions list the ids of this scope."
                },
                "id": {
                    "type": "string",
                    "description": "Thread id, trigger id, ticket id, or report id from a card. Omit it for tickets, threads and questions."
                },
                "cursor": {
                    "type": "string",
                    "description": "Opaque cursor from a previous read of the same id."
                },
                "limit": {
                    "type": "integer",
                    "description": "Maximum entries to return (default 20, max 50)."
                }
            },
            "required": ["kind"]
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let db = ctx
                .db
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("read_resource requires the ticket database"))?;
            let kind = args.kind.as_str();
            let limit = args.limit.unwrap_or(20).clamp(1, MAX_THREAD_MESSAGES);
            if LIST_KINDS.contains(&kind) {
                let mut out = format!("kind: {kind}\n\n");
                out.push_str(&list_body(db, &ctx.scope, kind, limit).await?);
                return Ok(out);
            }
            let id = args
                .id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty());
            let Some(id) = id else {
                bail!("read kind {kind} needs an id");
            };
            if !matches!(kind, "thread" | "message" | "ticket" | "report") {
                bail!(
                    "read kind must be thread, message, ticket, report, tickets, threads or questions, not {kind}"
                );
            }
            let offset = match args.cursor.as_deref() {
                Some(cursor) => decode_cursor(cursor, kind, id)?,
                None => 0,
            };
            let (body, has_more, next_offset) = match kind {
                "thread" => {
                    let (body, has_more) =
                        read_thread_body(db, &ctx.scope, id, offset, limit).await?;
                    (body, has_more, has_more.then_some(offset + limit))
                }
                "ticket" => {
                    let (body, has_more) =
                        read_ticket_body(db, &ctx.scope, id, offset, limit).await?;
                    (body, has_more, has_more.then_some(offset + limit))
                }
                "message" => (read_message_body(db, &ctx.scope, id).await?, false, None),
                "report" => (read_report_body(db, &ctx.scope, id).await?, false, None),
                _ => unreachable!(),
            };
            let cursor = next_offset.map(|offset| encode_cursor(kind, id, offset));
            let mut out = String::new();
            out.push_str(&format!("kind: {kind}\n"));
            out.push_str(&format!("id: {id}\n"));
            out.push_str(&format!("cursor: {}\n", cursor.as_deref().unwrap_or("—")));
            out.push_str(&format!(
                "has_more: {}\n\n",
                if has_more { "yes" } else { "no" }
            ));
            out.push_str(&body);
            Ok(out)
        })
    }
}

async fn list_body(
    db: &crate::database::Database,
    scope: &str,
    kind: &str,
    limit: usize,
) -> Result<String> {
    match kind {
        "tickets" => list_tickets(db, scope, limit).await,
        "threads" => list_threads(db, scope, limit).await,
        "questions" => list_questions(db, scope, limit).await,
        other => bail!("list kind must be tickets, threads or questions, not {other}"),
    }
}

fn ticket_line(ticket: &crate::ticket::Ticket) -> String {
    let mut line = format!(
        "- {}  kind: {}  title: \"{}\"",
        ticket.id,
        ticket.kind.as_str(),
        truncate(&ticket.title, 60)
    );
    let threads: Vec<&str> = ticket
        .subscriptions
        .iter()
        .filter(|sub| sub.mode == crate::ticket::SubscriptionMode::Member)
        .map(|sub| sub.thread_id.as_str())
        .collect();
    if !threads.is_empty() {
        line.push_str(&format!("  member_threads: {}", threads.join(", ")));
    }
    if let Some(end) = &ticket.ended {
        line.push_str(&format!("  ended: {} at {}", end.outcome.as_str(), end.at));
    }
    line.push('\n');
    line
}

async fn list_tickets(db: &crate::database::Database, scope: &str, limit: usize) -> Result<String> {
    let open = db.open_tickets_for_scope(scope, limit).await?;
    let ended = db.ended_conversation_tickets_for_scope(scope, 5).await?;
    let mut out = format!("open tickets: {}\n", open.len());
    if open.is_empty() {
        out.push_str("(none)\n");
    }
    for ticket in &open {
        out.push_str(&ticket_line(ticket));
    }
    out.push_str(&format!("recently ended: {}\n", ended.len()));
    if ended.is_empty() {
        out.push_str("(none)\n");
    }
    for ticket in &ended {
        out.push_str(&ticket_line(ticket));
    }
    out.push_str(
        "(read_resource(kind=\"ticket\", id=…) returns its inputs, reports and assignments.)\n",
    );
    Ok(out)
}

async fn list_threads(db: &crate::database::Database, scope: &str, limit: usize) -> Result<String> {
    let threads = db.threads_for_scope(scope, limit).await?;
    let mut out = format!("threads: {}\n", threads.len());
    if threads.is_empty() {
        out.push_str("(none)\n");
    }
    let mut conversation = String::new();
    for thread in &threads {
        if thread.conversation_id != conversation {
            conversation.clone_from(&thread.conversation_id);
            out.push_str(&format!("- conversation: {conversation}\n"));
        }
        out.push_str(&format!(
            "  - {}  messages: {}  last_at: {}",
            thread.id,
            thread.messages,
            thread
                .last_at
                .map(|at| at.to_string())
                .unwrap_or_else(|| "—".to_string())
        ));
        match &thread.ticket_id {
            Some(ticket) => out.push_str(&format!("  watched_by: {ticket}")),
            None => out.push_str("  unwatched"),
        }
        if let Some(text) = &thread.last_text {
            out.push_str(&format!("  last: \"{}\"", truncate(text, 80)));
        }
        out.push('\n');
    }
    out.push_str("(read_resource(kind=\"thread\", id=…) returns one Thread's messages; read_resource(kind=\"ticket\", id=…) returns a Ticket.)\n");
    Ok(out)
}

async fn list_questions(
    db: &crate::database::Database,
    scope: &str,
    limit: usize,
) -> Result<String> {
    let questions = db.open_questions_for_scope(scope, limit).await?;
    let mut out = format!("open questions: {}\n", questions.len());
    if questions.is_empty() {
        out.push_str("(none)\n");
    }
    for question in &questions {
        out.push_str(&format!(
            "- {}  source: {}  ticket: {}  \"{}\"\n",
            question.id,
            question.source.as_str(),
            question.ticket_id.as_deref().unwrap_or("—"),
            truncate(&question.text, 120)
        ));
    }
    Ok(out)
}

async fn read_thread_body(
    db: &crate::database::Database,
    scope: &str,
    thread_id: &str,
    offset: usize,
    limit: usize,
) -> Result<(String, bool)> {
    let Some((conversation_id, turns, has_more)) = db
        .router_thread_page(scope, thread_id, offset, limit)
        .await?
    else {
        bail!("thread {thread_id} does not exist in scope {scope}");
    };
    let mut out = String::new();
    out.push_str(&format!("thread: {thread_id}\n"));
    out.push_str(&format!("conversation: {conversation_id}\n"));
    out.push_str(&format!("scope: {scope}\n"));
    if turns.is_empty() {
        out.push_str("(no text messages)\n");
    } else {
        for turn in turns {
            out.push_str(&format!(
                "- [{}] at {}: {}\n",
                turn.role.as_str(),
                turn.at,
                truncate(&turn.text, MAX_READ_BODY)
            ));
        }
    }
    Ok((out, has_more))
}

async fn read_ticket_body(
    db: &crate::database::Database,
    scope: &str,
    ticket_id: &str,
    offset: usize,
    limit: usize,
) -> Result<(String, bool)> {
    let Some(ticket) = db.load_ticket(ticket_id).await? else {
        bail!("ticket {ticket_id} does not exist");
    };
    if ticket.scope != scope {
        bail!(
            "ticket {} is in scope {}, not {}",
            ticket.id,
            ticket.scope,
            scope
        );
    }
    let (inputs, has_more) = db.ticket_inputs_page(&ticket.id, offset, limit).await?;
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
            truncate(&input.body, MAX_READ_BODY)
        ));
    }

    out.push_str(&format!("reports: {}\n", reports.len()));
    if reports.is_empty() {
        out.push_str("  (none)\n");
    }
    for report in reports.iter().take(MAX_INPUTS) {
        out.push_str(&format!(
            "- {} [{}] at {} worker={} relayed={}: {}\n",
            report.id,
            report.state,
            report.at,
            report.worker_name.as_deref().unwrap_or("—"),
            report.relayed_at.is_some(),
            truncate(&report.summary, MAX_READ_BODY)
        ));
        if let Some(question) = &report.question {
            out.push_str(&format!(
                "    question: {}\n",
                truncate(question, MAX_READ_BODY)
            ));
        }
        if let Some(answers) = &report.answers {
            out.push_str(&format!(
                "    answers: {}\n",
                truncate(answers, MAX_READ_BODY)
            ));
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
    Ok((out, has_more))
}

async fn read_message_body(
    db: &crate::database::Database,
    scope: &str,
    trigger_id: &str,
) -> Result<String> {
    let Some(trigger) = db.load_trigger(trigger_id).await? else {
        bail!("message {trigger_id} does not exist");
    };
    if trigger.scope != scope {
        bail!(
            "message {} is in scope {}, not {}",
            trigger.id,
            trigger.scope,
            scope
        );
    }
    let mut out = String::new();
    out.push_str(&format!("message: {}\n", trigger.id));
    out.push_str(&format!("conversation: {}\n", trigger.conversation_id));
    out.push_str(&format!("thread: {}\n", opt(&trigger.thread_id)));
    out.push_str(&format!("kind: {}\n", trigger.kind.as_str()));
    out.push_str(&format!(
        "human: {}\naddressed: {}\n",
        trigger.human, trigger.addressed
    ));
    out.push_str(&format!("at: {}\n", trigger.at));
    out.push_str(&format!("reply_to: {}\n", opt(&trigger.reply_to)));
    out.push_str(&format!("quote_of: {}\n", opt(&trigger.quote_of)));
    out.push_str(&format!(
        "text:\n{}\n",
        truncate(trigger.text.as_deref().unwrap_or(""), MAX_READ_BODY)
    ));
    Ok(out)
}

async fn read_report_body(
    db: &crate::database::Database,
    scope: &str,
    report_id: &str,
) -> Result<String> {
    let Some(report) = db.load_report(report_id).await? else {
        bail!("report {report_id} does not exist");
    };
    let Some(ticket) = db.load_ticket(&report.ticket_id).await? else {
        bail!(
            "report {} names missing ticket {}",
            report.id,
            report.ticket_id
        );
    };
    if ticket.scope != scope {
        bail!(
            "report {} belongs to scope {}, not {}",
            report.id,
            ticket.scope,
            scope
        );
    }
    let mut out = String::new();
    out.push_str(&format!("report: {}\n", report.id));
    out.push_str(&format!("ticket: {} ({})\n", ticket.id, ticket.title));
    out.push_str(&format!("assignment: {}\n", report.assignment_id));
    out.push_str(&format!("state: {}\n", report.state.as_str()));
    out.push_str(&format!("at: {}\n", report.at));
    out.push_str(&format!("relayed: {}\n", report.relayed_at.is_some()));
    out.push_str(&format!(
        "summary:\n{}\n",
        truncate(&report.summary, MAX_READ_BODY)
    ));
    if let Some(question) = &report.question {
        out.push_str(&format!(
            "question:\n{}\n",
            truncate(question, MAX_READ_BODY)
        ));
    }
    if let Some(answers) = &report.answers {
        out.push_str(&format!("answers:\n{}\n", truncate(answers, MAX_READ_BODY)));
    }
    Ok(out)
}

fn encode_cursor(kind: &str, id: &str, offset: usize) -> String {
    URL_SAFE_NO_PAD.encode(format!("{kind}\n{id}\n{offset}"))
}

fn decode_cursor(cursor: &str, kind: &str, id: &str) -> Result<usize> {
    let decoded = URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| anyhow::anyhow!("invalid read cursor"))?;
    let decoded = String::from_utf8(decoded).map_err(|_| anyhow::anyhow!("invalid read cursor"))?;
    let mut parts = decoded.split('\n');
    let cursor_kind = parts.next().unwrap_or_default();
    let cursor_id = parts.next().unwrap_or_default();
    let offset = parts.next().unwrap_or_default();
    if cursor_kind != kind || cursor_id != id {
        bail!("read cursor does not belong to {kind} {id}");
    }
    let offset = offset
        .parse::<usize>()
        .map_err(|_| anyhow::anyhow!("invalid read cursor"))?;
    if offset > 100_000 {
        bail!("read cursor is too far into the resource");
    }
    Ok(offset)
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
    async fn read_resource_pages_a_thread_with_a_cursor() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        seed_thread(&db).await;
        let first = ReadTool
            .call(
                ReadArgs {
                    kind: "thread".to_string(),
                    id: Some("th-1".to_string()),
                    cursor: None,
                    limit: Some(1),
                },
                context(db.clone(), "dm:owner"),
            )
            .await
            .unwrap();
        assert!(first.contains("has_more: yes"), "{first}");
        assert!(first.contains("第二句"), "{first}");
        assert!(!first.contains("第一句"), "{first}");
        let cursor = first
            .lines()
            .find_map(|line| line.strip_prefix("cursor: "))
            .unwrap()
            .to_string();
        assert_ne!(cursor, "—");

        let second = ReadTool
            .call(
                ReadArgs {
                    kind: "thread".to_string(),
                    id: Some("th-1".to_string()),
                    cursor: Some(cursor),
                    limit: Some(1),
                },
                context(db.clone(), "dm:owner"),
            )
            .await
            .unwrap();
        assert!(second.contains("has_more: no"), "{second}");
        assert!(second.contains("第一句"), "{second}");
        assert!(!second.contains("第二句"), "{second}");

        let wrong = ReadTool
            .call(
                ReadArgs {
                    kind: "thread".to_string(),
                    id: Some("th-1".to_string()),
                    cursor: Some("not-a-cursor".to_string()),
                    limit: None,
                },
                context(db, "dm:owner"),
            )
            .await
            .unwrap_err();
        assert_eq!(format!("{wrong}"), "invalid read cursor");
    }

    #[tokio::test]
    async fn read_resource_lists_ticket_ids_without_an_id() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        seed_ticket(&db).await;
        let out = ReadTool
            .call(
                ReadArgs {
                    kind: "tickets".to_string(),
                    id: None,
                    cursor: None,
                    limit: None,
                },
                context(db.clone(), "chat:1"),
            )
            .await
            .unwrap();
        assert!(out.contains("open tickets: 1"), "{out}");
        assert!(
            out.contains("- t1  kind: conversation  title: \"Fix\""),
            "{out}"
        );
        assert!(out.contains("member_threads: th-1"), "{out}");

        let threads = ReadTool
            .call(
                ReadArgs {
                    kind: "threads".to_string(),
                    id: None,
                    cursor: None,
                    limit: None,
                },
                context(db.clone(), "chat:1"),
            )
            .await
            .unwrap();
        assert!(threads.contains("threads: 1"), "{threads}");
        assert!(threads.contains("- th-1  messages: 0"), "{threads}");
        assert!(threads.contains("watched_by: t1"), "{threads}");

        let empty = ReadTool
            .call(
                ReadArgs {
                    kind: "questions".to_string(),
                    id: None,
                    cursor: None,
                    limit: None,
                },
                context(db, "chat:1"),
            )
            .await
            .unwrap();
        assert!(empty.contains("open questions: 0"), "{empty}");

        let missing = ReadTool
            .call(
                ReadArgs {
                    kind: "ticket".to_string(),
                    id: None,
                    cursor: None,
                    limit: None,
                },
                context(Arc::new(Database::in_memory().await.unwrap()), "chat:1"),
            )
            .await
            .unwrap_err();
        assert_eq!(format!("{missing}"), "read kind ticket needs an id");
    }

    #[tokio::test]
    async fn read_resource_pages_ticket_inputs_and_checks_scope() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        seed_ticket(&db).await;
        for (id, text, at) in [("m1", "第一句", 5), ("m2", "第二句", 6)] {
            let mut draft =
                TriggerDraft::new(id, "conv:1", "chat:1", "telegram", TriggerKind::Work, at);
            draft.human = true;
            draft.addressed = true;
            draft.text = Some(text.to_string());
            db.save_trigger(&Trigger::new(draft).unwrap())
                .await
                .unwrap();
            db.set_trigger_thread(id, "th-1").await.unwrap();
        }
        db.attach_trigger("t1", "th-1", "input:1", "m1", "fanout:1", "第一句", 30)
            .await
            .unwrap();
        db.attach_trigger("t1", "th-1", "input:2", "m2", "fanout:2", "第二句", 31)
            .await
            .unwrap();

        let first = ReadTool
            .call(
                ReadArgs {
                    kind: "ticket".to_string(),
                    id: Some("t1".to_string()),
                    cursor: None,
                    limit: Some(1),
                },
                context(db.clone(), "chat:1"),
            )
            .await
            .unwrap();
        assert!(first.contains("has_more: yes"), "{first}");
        assert!(first.contains("第二句"), "{first}");
        assert!(!first.contains("第一句"), "{first}");

        let err = ReadTool
            .call(
                ReadArgs {
                    kind: "ticket".to_string(),
                    id: Some("t1".to_string()),
                    cursor: None,
                    limit: None,
                },
                context(db, "chat:2"),
            )
            .await
            .unwrap_err();
        assert_eq!(format!("{err}"), "ticket t1 is in scope chat:1, not chat:2");
    }

    #[tokio::test]
    async fn read_resource_reads_a_message_in_scope() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        seed_thread(&db).await;
        let out = ReadTool
            .call(
                ReadArgs {
                    kind: "message".to_string(),
                    id: Some("m1".to_string()),
                    cursor: None,
                    limit: None,
                },
                context(db.clone(), "dm:owner"),
            )
            .await
            .unwrap();
        assert!(out.contains("message: m1"), "{out}");
        assert!(out.contains("text:\n第一句"), "{out}");

        let err = ReadTool
            .call(
                ReadArgs {
                    kind: "message".to_string(),
                    id: Some("m1".to_string()),
                    cursor: None,
                    limit: None,
                },
                context(db, "dm:other"),
            )
            .await
            .unwrap_err();
        assert_eq!(
            format!("{err}"),
            "message m1 is in scope dm:owner, not dm:other"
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
