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
use std::collections::HashSet;

use crate::event::Timestamp;
use crate::permissions::ToolGroup;
use crate::ticket::quote::{render_reply_lines, resolve_reply_blocks};
use crate::tools::{BoxedFuture, Tool, ToolContext};

const MAX_THREAD_MESSAGES: usize = 50;
const DEFAULT_PAGE: usize = 20;
const MAX_INPUTS: usize = 20;
const MAX_BODY: usize = 2_000;
const MAX_READ_BODY: usize = 4_000;
const MAX_REPORT_PREVIEW: usize = 200;
const MAX_REPORT_REFS: usize = 400;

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
        "Read the recent messages of one Thread."
    }

    fn system_description(&self) -> &str {
        "read_thread is read-only: messages come oldest first, including Fast Path ones and recorded bot replies. A read result is not a batch item and never covers an event; use it only for a specific ambiguous reference."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "thread_id": {"type": "string", "description": "Thread id from an event card or an observable read handle."},
                "limit": {"type": "integer", "minimum": 1, "maximum": MAX_THREAD_MESSAGES, "description": format!("Maximum messages to return, defaults to {DEFAULT_PAGE}.")}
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
            let limit = args
                .limit
                .unwrap_or(DEFAULT_PAGE)
                .clamp(1, MAX_THREAD_MESSAGES);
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
            let newest_at = turns.iter().map(|turn| turn.at).max();

            let mut out = String::new();
            out.push_str(&format!("thread: {}\n", args.thread_id));
            out.push_str(&format!("conversation: {conversation_id}\n"));
            out.push_str(&format!("scope: {}\n", ctx.scope));
            append_thread_participation(db, &args.thread_id, &mut out).await;
            if turns.is_empty() {
                out.push_str("(no text messages)\n");
            } else {
                for turn in turns {
                    out.push_str(&format!(
                        "- [{}] at {}: {}\n",
                        turn.role.as_str(),
                        stamp(turn.at),
                        truncate(&turn.text, MAX_BODY)
                    ));
                }
            }
            request_thread_summary(db, &args.thread_id, newest_at).await;
            Ok(out)
        })
    }
}

pub struct SearchThreadsTool;

#[derive(Deserialize)]
pub struct SearchThreadsArgs {
    pub query: String,
    #[serde(default)]
    pub limit: Option<usize>,
}

impl Tool for SearchThreadsTool {
    type Args = SearchThreadsArgs;

    const NAME: &'static str = "search_threads";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Search Thread summaries and raw messages in this scope by keyword."
    }

    fn system_description(&self) -> &str {
        "search_threads searches Thread summaries first, then raw messages as a fallback for cold Threads without a summary. Raw hits are marked [message] and are only a pointer: call read_thread for the original conversation."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Words to look for in Thread summaries, titles and raw messages."},
                "limit": {"type": "integer", "minimum": 1, "maximum": 20, "description": "Maximum hits to return, defaults to 5."}
            },
            "required": ["query"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let db = ctx
                .db
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("search_threads requires the ticket database"))?;
            let query = args.query.trim();
            if query.is_empty() {
                bail!("search_threads needs a non-empty query");
            }
            let limit = args.limit.unwrap_or(5).clamp(1, 20);
            let mut hits = db.search_thread_memory(&ctx.scope, query, limit).await?;
            let mut seen: HashSet<String> = hits.iter().map(|hit| hit.id.clone()).collect();
            if hits.len() < limit {
                for hit in db.search_thread_messages(&ctx.scope, query, limit).await? {
                    if seen.insert(hit.id.clone()) {
                        hits.push(hit);
                        if hits.len() == limit {
                            break;
                        }
                    }
                }
            }
            let mut out = format!("search_threads: {query}\n");
            if hits.is_empty() {
                out.push_str("(no matching Thread)\n");
                return Ok(out);
            }
            let now = crate::database::inbox::now_ms();
            for hit in hits {
                let title = hit
                    .title
                    .as_deref()
                    .filter(|title| !title.trim().is_empty())
                    .unwrap_or("(untitled)");
                let ticket = hit.ticket_id.as_deref().unwrap_or("-");
                let open = hit.open_loops.first().map(String::as_str).unwrap_or("-");
                out.push_str(&format!(
                    "- {} \"{}\" | {} | {} | ticket {} | open: {} | read_thread({})\n",
                    hit.id,
                    truncate(title, 60),
                    truncate(hit.summary.trim(), 240),
                    stamp(hit.last_at),
                    ticket,
                    truncate(open, 80),
                    hit.id
                ));
                if let Ok(participation) = db.participation_of_thread(&hit.id, now).await
                    && let Some(line) = crate::ticket::participation_text(participation)
                {
                    out.push_str(&format!("  {line}\n"));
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
        "Read one Ticket: state, goal, inputs, reports and assignments."
    }

    fn system_description(&self) -> &str {
        "read_ticket is read-only and changes nothing. Reading is context, not an action: still submit a decision for the batch item that led you here."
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
                    stamp(end.at),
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
                    stamp(input.at),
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
                    stamp(report.at),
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
/// One string names the resource, exactly as the prompt prints it:
/// `tickets`, `threads`, `questions` and `reports` list a scope;
/// `thread/<id>`, `message/<id>`, `ticket/<id>`, `ticket/<id>/reports` and
/// `report/<id>` read one. `read_thread` and `read_ticket` remain as
/// aliases for older prompts. It never mutates a Ticket or consumes a batch
/// item.
pub struct ReadTool;

#[derive(Deserialize)]
pub struct ReadArgs {
    pub resource: String,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
}

/// What one resource path names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Resource<'a> {
    List(&'a str),
    Thread(&'a str),
    Message(&'a str),
    Ticket(&'a str),
    TicketReports(&'a str),
    Report(&'a str),
}

impl Resource<'_> {
    /// Only resources with a stable order and more rows than one page.
    fn paginates(self) -> bool {
        match self {
            Self::Thread(_) | Self::Ticket(_) | Self::TicketReports(_) => true,
            Self::List(name) => name == "reports",
            Self::Message(_) | Self::Report(_) => false,
        }
    }
}

const RESOURCE_HINT: &str = "use tickets, threads, questions, reports, thread/<id>, message/<id>, ticket/<id>, ticket/<id>/reports or report/<id>";

fn parse_resource(path: &str) -> Result<Resource<'_>> {
    let mut segments = path.split('/');
    let head = segments.next().unwrap_or_default();
    let rest: Vec<&str> = segments.collect();
    match (head, rest.as_slice()) {
        ("tickets" | "threads" | "questions" | "reports", []) => Ok(Resource::List(head)),
        ("thread", []) => bail!("resource thread needs an id: thread/<id>"),
        ("message", []) => bail!("resource message needs an id: message/<id>"),
        ("ticket", []) => bail!("resource ticket needs an id: ticket/<id>"),
        ("report", []) => bail!("resource report needs an id: report/<id>"),
        ("thread", [id]) if !id.is_empty() => Ok(Resource::Thread(id)),
        ("message", [id]) if !id.is_empty() => Ok(Resource::Message(id)),
        ("ticket", [id]) if !id.is_empty() => Ok(Resource::Ticket(id)),
        ("ticket", [id, "reports"]) if !id.is_empty() => Ok(Resource::TicketReports(id)),
        ("report", [id]) if !id.is_empty() => Ok(Resource::Report(id)),
        _ => bail!("unknown resource {path}; {RESOURCE_HINT}"),
    }
}

impl Tool for ReadTool {
    type Args = ReadArgs;

    const NAME: &'static str = "read_resource";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Read one resource by path: lists, a Thread, a message, a Ticket, a Ticket's reports or a report."
    }

    fn system_description(&self) -> &str {
        "read_resource is read-only context and never a batch item. The list paths (tickets, threads, questions, reports) show which ids exist in this scope; report/<id> is the only place that shows a report's refs. Thread and Ticket paths return one page and an opaque cursor for the next."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "resource": {
                    "type": "string",
                    "description": "A path: tickets, threads, questions, reports, thread/<thread_id>, message/<trigger_id>, ticket/<ticket_id>, ticket/<ticket_id>/reports or report/<report_id>."
                },
                "cursor": {
                    "type": "string",
                    "description": "Opaque cursor from a previous read of the same resource; only paginated paths return one."
                },
                "limit": {
                    "type": "integer",
                    "description": format!("Maximum entries to return, defaults to {DEFAULT_PAGE}.")
                }
            },
            "required": ["resource"]
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let db = ctx
                .db
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("read_resource requires the ticket database"))?;
            let path = args.resource.trim().trim_matches('/');
            if path.is_empty() {
                bail!("read_resource needs a resource; {RESOURCE_HINT}");
            }
            let resource = parse_resource(path)?;
            let limit = args
                .limit
                .unwrap_or(DEFAULT_PAGE)
                .clamp(1, MAX_THREAD_MESSAGES);
            let offset = match args.cursor.as_deref() {
                Some(cursor) if resource.paginates() => decode_cursor(cursor, path)?,
                Some(_) => bail!("resource {path} does not paginate"),
                None => 0,
            };
            let (body, has_more, next_offset) = match resource {
                Resource::List("reports") => {
                    let (body, has_more) = list_reports(db, &ctx.scope, offset, limit).await?;
                    (body, has_more, has_more.then_some(offset + limit))
                }
                Resource::List(kind) => {
                    (list_body(db, &ctx.scope, kind, limit).await?, false, None)
                }
                Resource::Thread(id) => {
                    let (body, has_more) =
                        read_thread_body(db, &ctx.scope, id, offset, limit).await?;
                    (body, has_more, has_more.then_some(offset + limit))
                }
                Resource::Ticket(id) => {
                    let (body, has_more) =
                        read_ticket_body(db, &ctx.scope, id, offset, limit).await?;
                    (body, has_more, has_more.then_some(offset + limit))
                }
                Resource::TicketReports(id) => {
                    let (body, has_more) =
                        read_ticket_reports_body(db, &ctx.scope, id, offset, limit).await?;
                    (body, has_more, has_more.then_some(offset + limit))
                }
                Resource::Message(id) => {
                    (read_message_body(db, &ctx.scope, id).await?, false, None)
                }
                Resource::Report(id) => (read_report_body(db, &ctx.scope, id).await?, false, None),
            };
            let cursor = next_offset.map(|offset| encode_cursor(path, offset));
            let mut out = String::new();
            out.push_str(&format!("resource: {path}\n"));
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
        other => bail!("list resource must be tickets, threads, questions or reports, not {other}"),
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
        line.push_str(&format!(
            "  ended: {} at {}",
            end.outcome.as_str(),
            stamp(end.at)
        ));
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
        "(read_resource(resource=\"ticket/<id>\") returns its inputs, reports and assignments; resource=\"ticket/<id>/reports\" lists its reports.)\n",
    );
    Ok(out)
}

async fn list_threads(db: &crate::database::Database, scope: &str, limit: usize) -> Result<String> {
    let threads = db
        .threads_for_scope(scope, limit, crate::database::inbox::now_ms())
        .await?;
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
            thread.last_at.map(stamp).unwrap_or_else(|| "—".to_string())
        ));
        match &thread.ticket_id {
            Some(ticket) => out.push_str(&format!("  watched_by: {ticket}")),
            None => out.push_str("  unwatched"),
        }
        if let Some(text) = &thread.last_text {
            out.push_str(&format!("  last: \"{}\"", truncate(text, 80)));
        }
        out.push('\n');
        if let Some(line) = crate::ticket::participation_text(thread.participation) {
            out.push_str(&format!("    {line}\n"));
        }
    }
    out.push_str("(read_resource(resource=\"thread/<id>\") returns one Thread's messages; resource=\"ticket/<id>\" returns a Ticket.)\n");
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

/// Visible Reports of one scope, newest first. Each card carries the refs
/// (files the Worker produced) and the path that reads the whole report.
async fn list_reports(
    db: &crate::database::Database,
    scope: &str,
    offset: usize,
    limit: usize,
) -> Result<(String, bool)> {
    let (reports, has_more) = db.reports_in_scope(scope, offset, limit).await?;
    let mut out = format!("reports: {}\n", reports.len());
    if reports.is_empty() {
        out.push_str("(none)\n");
    }
    for report in &reports {
        out.push_str(&report_line(report));
    }
    out.push_str(
        "(read_resource(resource=\"report/<id>\") returns one report in full; resource=\"ticket/<id>/reports\" lists one Ticket's reports.)\n",
    );
    Ok((out, has_more))
}

/// Add one Thread's ledger line to a header. The Router reads a Thread from
/// several paths (read_thread, read_resource(thread/<id>), search_threads,
/// threads); they all print the same fact so a Thread does not look quieter
/// depending on how it was opened.
async fn append_thread_participation(
    db: &crate::database::Database,
    thread_id: &str,
    out: &mut String,
) {
    if let Ok(participation) = db
        .participation_of_thread(thread_id, crate::database::inbox::now_ms())
        .await
        && let Some(line) = crate::ticket::participation_text(participation)
    {
        out.push_str(&format!("{line}\n"));
    }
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
    let newest_at = turns.iter().map(|turn| turn.at).max();
    let mut out = String::new();
    out.push_str(&format!("thread: {thread_id}\n"));
    out.push_str(&format!("conversation: {conversation_id}\n"));
    out.push_str(&format!("scope: {scope}\n"));
    append_thread_participation(db, thread_id, &mut out).await;
    if turns.is_empty() {
        out.push_str("(no text messages)\n");
    } else {
        for turn in turns {
            out.push_str(&format!(
                "- [{}] at {}: {}\n",
                turn.role.as_str(),
                stamp(turn.at),
                truncate(&turn.text, MAX_READ_BODY)
            ));
        }
    }
    request_thread_summary(db, thread_id, newest_at).await;
    Ok((out, has_more))
}

/// A read is the discovery point for a cold Thread. Queue one summary request
/// only when the cached summary is missing, failed, or older than what was just
/// read; the summarizer drains the queue on its next tick.
async fn request_thread_summary(
    db: &crate::database::Database,
    thread_id: &str,
    newest_at: Option<i64>,
) {
    let Some(newest_at) = newest_at else {
        return;
    };
    if let Ok(Some(memory)) = db.thread_memory(thread_id).await
        && memory.status == crate::ticket::ThreadMemoryStatus::Ok
        && newest_at <= memory.source_at
    {
        return;
    }
    if let Err(error) = db
        .enqueue_thread_memory(thread_id, "read", Timestamp::now().as_millis())
        .await
    {
        tracing::warn!(target: "ticket", "queueing a Thread summary failed: {error:#}");
    }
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
            stamp(end.at),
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
        // A trigger input is a message the Router can quote, so show the event
        // id it writes in reply_to rather than the internal input id.
        let id = if input.kind == "trigger" {
            input.trigger_id.as_deref().unwrap_or(&input.id)
        } else {
            &input.id
        };
        out.push_str(&format!(
            "- {id} [{}] at {} delivered={} read={}: {}\n",
            input.kind,
            stamp(input.at),
            input.delivered_at.is_some(),
            input.read_at.is_some(),
            truncate(&input.body, MAX_READ_BODY)
        ));
    }

    out.push_str(&format!("reports: {}\n", reports.len()));
    if reports.is_empty() {
        out.push_str("  (none)\n");
    }
    for row in reports.iter().take(MAX_INPUTS) {
        out.push_str(&ticket_report_line(db, row).await?);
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

/// One Ticket's Reports as cards, newest first, paged without loading the
/// rest of the Ticket.
async fn read_ticket_reports_body(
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
    let reports = db.ticket_reports(&ticket.id).await?;
    let start = offset.min(reports.len());
    let mut out = format!("ticket: {}\nreports: {}\n", ticket.id, reports.len());
    let mut shown = 0;
    for row in reports.iter().skip(start).take(limit) {
        out.push_str(&ticket_report_line(db, row).await?);
        shown += 1;
    }
    if shown == 0 {
        out.push_str("(none on this page)\n");
    }
    Ok((out, reports.len() > start + shown))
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
    out.push_str(&format!("at: {}\n", stamp(trigger.at)));
    let replies = resolve_reply_blocks(db, &trigger.conversation_id, &trigger.replies()).await?;
    for line in render_reply_lines(&replies) {
        out.push_str(&line);
        out.push('\n');
    }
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
    out.push_str(&format!("at: {}\n", stamp(report.at)));
    out.push_str(&format!("relayed: {}\n", report.relayed_at.is_some()));
    out.push_str(&format!(
        "worker_reply: {}\n",
        report.worker_reply().as_deref().unwrap_or("—")
    ));
    out.push_str(&format!(
        "summary:\n{}\n",
        truncate(&report.summary, MAX_READ_BODY)
    ));
    let refs = report.refs();
    out.push_str(&format!(
        "refs:\n{}\n",
        if refs.is_empty() {
            "(none)".to_string()
        } else {
            refs.join("\n")
        }
    ));
    let evidence = report.evidence();
    if !evidence.is_empty() {
        out.push_str(&format!(
            "evidence:\n{}\n",
            truncate(&evidence.join("\n"), MAX_READ_BODY)
        ));
    }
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

/// One Report as a card: identity, summary, the files it produced, and the
/// path that reads the whole thing. The refs must appear here: a path the
/// Router never sees can never reach the user.
fn report_line(report: &crate::ticket::Report) -> String {
    let mut line = format!(
        "- {}  ticket: {}  state: {}  at: {}",
        report.id,
        report.ticket_id,
        report.state.as_str(),
        stamp(report.at)
    );
    if let Some(worker_reply) = report.worker_reply() {
        line.push_str(&format!("  worker_reply: {worker_reply}"));
    }
    line.push('\n');
    line.push_str(&format!(
        "  summary: \"{}\"\n",
        truncate(&report.summary, MAX_REPORT_PREVIEW)
    ));
    if let Some(question) = &report.question {
        line.push_str(&format!(
            "  question: \"{}\"\n",
            truncate(question, MAX_REPORT_PREVIEW)
        ));
    }
    let refs = report.refs();
    if !refs.is_empty() {
        line.push_str(&format!(
            "  refs: {}\n",
            truncate(&refs.join(", "), MAX_REPORT_REFS)
        ));
    }
    line.push_str(&format!(
        "  read: read_resource(resource=\"report/{}\")\n",
        report.id
    ));
    line
}

/// A Report card for the Ticket-console row. The console query does not
/// select the report meta, so the full Report is loaded for its refs; the
/// fallback row still carries the read path.
async fn ticket_report_line(
    db: &crate::database::Database,
    row: &crate::database::ticket_console::TicketReportRow,
) -> Result<String> {
    if let Some(report) = db.load_report(&row.id).await? {
        return Ok(report_line(&report));
    }
    let mut line = format!(
        "- {}  ticket: {}  state: {}  at: {}  worker: {}  relayed: {}",
        row.id,
        row.ticket_id,
        row.state,
        stamp(row.at),
        row.worker_name.as_deref().unwrap_or("—"),
        row.relayed_at.is_some()
    );
    line.push('\n');
    line.push_str(&format!(
        "  summary: \"{}\"\n",
        truncate(&row.summary, MAX_REPORT_PREVIEW)
    ));
    if let Some(question) = &row.question {
        line.push_str(&format!(
            "  question: \"{}\"\n",
            truncate(question, MAX_REPORT_PREVIEW)
        ));
    }
    line.push_str(&format!(
        "  read: read_resource(resource=\"report/{}\")\n",
        row.id
    ));
    Ok(line)
}

fn encode_cursor(resource: &str, offset: usize) -> String {
    URL_SAFE_NO_PAD.encode(format!("{resource}\n{offset}"))
}

fn decode_cursor(cursor: &str, resource: &str) -> Result<usize> {
    let decoded = URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| anyhow::anyhow!("invalid read cursor"))?;
    let decoded = String::from_utf8(decoded).map_err(|_| anyhow::anyhow!("invalid read cursor"))?;
    let mut parts = decoded.split('\n');
    let cursor_resource = parts.next().unwrap_or_default();
    if cursor_resource != resource {
        bail!("read cursor does not belong to {resource}");
    }
    let offset = parts
        .next()
        .unwrap_or_default()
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

/// The one way this module prints an instant: "14:07 (2m ago)", from the same
/// formatter the Router's batch cards use, so a message reads the same whether it
/// arrived in a card or was pulled by path.
fn stamp(at: i64) -> String {
    crate::clock::process().at_stamp(at, crate::database::inbox::now_ms())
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
        Conversation, ConversationKind, Mandate, MandateStrength, MessageDirection, MessageRef,
        Report, ReportState, Thread, ThreadMemory, TicketDraft, TicketKind, TicketService,
        TicketTargetDraft, Trigger, TriggerDraft, TriggerKind,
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
    async fn read_resource_reads_a_report_and_lists_reports() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        seed_ticket(&db).await;
        let mut report = Report::new("r1", "t1", "a1", ReportState::Ready, "画好了", 40);
        report.meta = r#"{"refs":["/workspace/out.png"],"worker_reply":"answer"}"#.to_string();
        db.save_worker(&crate::ticket::Worker::new(
            "w1",
            "chat:1",
            crate::ticket::WorkerKind::Task,
            "worker",
            "Worker",
            "agent:worker:1",
            30,
        ))
        .await
        .unwrap();
        let mut worker = db.load_worker("w1").await.unwrap().unwrap();
        worker.claim("a1", "t1", 30).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&worker.active_assignment().unwrap().clone())
            .await
            .unwrap();
        db.save_report(&report).await.unwrap();

        let one = ReadTool
            .call(
                ReadArgs {
                    resource: "report/r1".to_string(),
                    cursor: None,
                    limit: None,
                },
                context(db.clone(), "chat:1"),
            )
            .await
            .unwrap();
        assert!(one.contains("resource: report/r1"), "{one}");
        assert!(one.contains("worker_reply: answer"), "{one}");
        assert!(one.contains("refs:\n/workspace/out.png"), "{one}");
        assert!(one.contains("summary:\n画好了"), "{one}");

        let list = ReadTool
            .call(
                ReadArgs {
                    resource: "reports".to_string(),
                    cursor: None,
                    limit: None,
                },
                context(db.clone(), "chat:1"),
            )
            .await
            .unwrap();
        assert!(list.contains("resource: reports"), "{list}");
        // The list prints the same stamp the batch cards use, never a raw millis.
        let at = super::stamp(40);
        assert!(
            list.contains(&format!("- r1  ticket: t1  state: ready  at: {at}")),
            "{list}"
        );
        assert!(list.contains("  refs: /workspace/out.png"), "{list}");
        assert!(
            list.contains("  read: read_resource(resource=\"report/r1\")"),
            "{list}"
        );

        let nested = ReadTool
            .call(
                ReadArgs {
                    resource: "ticket/t1/reports".to_string(),
                    cursor: None,
                    limit: None,
                },
                context(db.clone(), "chat:1"),
            )
            .await
            .unwrap();
        assert!(nested.contains("ticket: t1\nreports: 1"), "{nested}");

        let unknown = ReadTool
            .call(
                ReadArgs {
                    resource: "ticket/t1/inputs".to_string(),
                    cursor: None,
                    limit: None,
                },
                context(db, "chat:1"),
            )
            .await
            .unwrap_err();
        assert_eq!(
            format!("{unknown}"),
            "unknown resource ticket/t1/inputs; use tickets, threads, questions, reports, thread/<id>, message/<id>, ticket/<id>, ticket/<id>/reports or report/<id>"
        );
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
    async fn a_thread_ledger_is_visible_in_every_read_path() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let now = crate::database::inbox::now_ms();
        let conversation = Conversation::new(
            "conv:1",
            "telegram",
            "bot",
            "1",
            ConversationKind::Dm,
            "dm:owner",
            now - 10_000,
        )
        .unwrap();
        db.save_conversation(&conversation).await.unwrap();
        let thread =
            Thread::reply_chain("th-1", &conversation, "telegram", "m1", now - 10_000).unwrap();
        db.save_thread(&thread).await.unwrap();
        let outbound = MessageRef::new("conv:1", "out-1", MessageDirection::Outbound, now - 2_000)
            .unwrap()
            .in_thread("th-1");
        db.save_message_ref_and_thread_outbound(&outbound, "message", "好的")
            .await
            .unwrap();
        let mut memory = ThreadMemory::new("th-1", "一个话题");
        memory.source_at = now - 2_000;
        db.save_thread_memory(&memory).await.unwrap();
        let expected = "参与(24h): 你 1 条 / 被回 0 条 / 连续 1 条没人接";
        let ledger = db.participation_of_thread("th-1", now).await.unwrap();
        assert_eq!(ledger.talked, 1, "{ledger:?}");

        let one = ReadThreadTool
            .call(
                ReadThreadArgs {
                    thread_id: "th-1".to_string(),
                    limit: None,
                },
                context(db.clone(), "dm:owner"),
            )
            .await
            .unwrap();
        assert!(one.contains(expected), "{one}");

        let search = SearchThreadsTool
            .call(
                SearchThreadsArgs {
                    query: "话题".to_string(),
                    limit: None,
                },
                context(db.clone(), "dm:owner"),
            )
            .await
            .unwrap();
        assert!(search.contains(expected), "{search}");

        let listing = ReadTool
            .call(
                ReadArgs {
                    resource: "threads".to_string(),
                    cursor: None,
                    limit: None,
                },
                context(db, "dm:owner"),
            )
            .await
            .unwrap();
        assert!(listing.contains(expected), "{listing}");
    }

    #[tokio::test]
    async fn search_threads_returns_a_read_handle() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        seed_thread(&db).await;
        let mut memory = ThreadMemory::new("th-1", "部署完成，等验证");
        memory.open_loops = vec!["等验证".to_string()];
        memory.source_at = 6;
        db.save_thread_memory(&memory).await.unwrap();

        let out = SearchThreadsTool
            .call(
                SearchThreadsArgs {
                    query: "部署".to_string(),
                    limit: None,
                },
                context(db.clone(), "dm:owner"),
            )
            .await
            .unwrap();
        assert!(out.contains("search_threads: 部署"), "{out}");
        assert!(out.contains("- th-1"), "{out}");
        assert!(out.contains("部署完成，等验证"), "{out}");
        assert!(out.contains("open: 等验证"), "{out}");
        assert!(out.contains("read_thread(th-1)"), "{out}");

        let empty = SearchThreadsTool
            .call(
                SearchThreadsArgs {
                    query: "不存在".to_string(),
                    limit: None,
                },
                context(db, "dm:owner"),
            )
            .await
            .unwrap();
        assert!(empty.contains("(no matching Thread)"), "{empty}");
    }

    #[tokio::test]
    async fn search_threads_falls_back_to_raw_messages_and_reading_queues_a_summary() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        seed_thread(&db).await;

        let out = SearchThreadsTool
            .call(
                SearchThreadsArgs {
                    query: "第二句".to_string(),
                    limit: None,
                },
                context(db.clone(), "dm:owner"),
            )
            .await
            .unwrap();
        assert!(out.contains("- th-1"), "{out}");
        assert!(out.contains("[message] 第二句"), "{out}");
        assert!(out.contains("read_thread(th-1)"), "{out}");

        ReadThreadTool
            .call(
                ReadThreadArgs {
                    thread_id: "th-1".to_string(),
                    limit: Some(10),
                },
                context(db.clone(), "dm:owner"),
            )
            .await
            .unwrap();
        assert_eq!(db.thread_memory_jobs(10).await.unwrap(), vec!["th-1"]);
    }

    #[tokio::test]
    async fn read_resource_shows_reply_pointers_instead_of_bare_ids() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        seed_thread(&db).await;
        db.save_message_ref(
            &MessageRef::new("conv:1", "m1", MessageDirection::Inbound, 5)
                .unwrap()
                .in_thread("th-1")
                .with_trigger("m1"),
        )
        .await
        .unwrap();
        let mut draft =
            TriggerDraft::new("m3", "conv:1", "dm:owner", "telegram", TriggerKind::Work, 7);
        draft.human = true;
        draft.addressed = true;
        draft.text = Some("追问".to_string());
        draft.reply_to = Some("m1".to_string());
        db.save_trigger(&Trigger::new(draft).unwrap())
            .await
            .unwrap();
        db.set_trigger_thread("m3", "th-1").await.unwrap();

        let out = ReadTool
            .call(
                ReadArgs {
                    resource: "message/m3".to_string(),
                    cursor: None,
                    limit: None,
                },
                context(db, "dm:owner"),
            )
            .await
            .unwrap();
        assert!(
            out.contains(
                "replies_to: ref=m1  trigger=m1  by=unknown  at=5  thread=th-1  preview=(unavailable)  read=read_resource(message/m1)"
            ),
            "{out}"
        );
        assert!(!out.contains("reply_to:"), "{out}");
        assert!(!out.contains("quote_of:"), "{out}");
    }

    #[tokio::test]
    async fn read_resource_pages_a_thread_with_a_cursor() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        seed_thread(&db).await;
        let first = ReadTool
            .call(
                ReadArgs {
                    resource: "thread/th-1".to_string(),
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
                    resource: "thread/th-1".to_string(),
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
                    resource: "thread/th-1".to_string(),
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
                    resource: "tickets".to_string(),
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
                    resource: "threads".to_string(),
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
                    resource: "questions".to_string(),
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
                    resource: "ticket".to_string(),
                    cursor: None,
                    limit: None,
                },
                context(Arc::new(Database::in_memory().await.unwrap()), "chat:1"),
            )
            .await
            .unwrap_err();
        assert_eq!(
            format!("{missing}"),
            "resource ticket needs an id: ticket/<id>"
        );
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
                    resource: "ticket/t1".to_string(),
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
        assert!(
            first.contains("- m2 [trigger]"),
            "a trigger input shows the event id the Router can quote: {first}"
        );
        assert!(!first.contains("- input:2 [trigger]"), "{first}");

        let err = ReadTool
            .call(
                ReadArgs {
                    resource: "ticket/t1".to_string(),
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
                    resource: "message/m1".to_string(),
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
                    resource: "message/m1".to_string(),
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
