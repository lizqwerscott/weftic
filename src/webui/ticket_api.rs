//! Read-only Ticket console endpoints.
//!
//! These are deliberately separate from the legacy handlers: they read the
//! Conversation/Thread/Trigger/Ticket graph and never touch the old event
//! ledger. That lets the console explain one causal chain without changing
//! the diagnostics pages.

use std::collections::{BTreeMap, BTreeSet};

use axum::{
    Json,
    extract::{Path, Query, State},
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::database::{
    Database,
    bursts::BurstConsoleWindow,
    route_decisions::RouteDecisionRecord,
    ticket_console::{
        TicketAssignmentRow, TicketConversationRow, TicketInputRow, TicketLinkRow, TicketListRow,
        TicketReportRow, TicketRouterScopeRow, TicketThreadListRow, TicketThreadRow,
        TicketTriggerRow, TicketWorkerRow, TriggerPage, TriggerQuery,
    },
};
use crate::event::EventOrigin;
use crate::ticket::{Follow, Mandate, Subscription, Ticket, TicketEnd, TicketTarget};

use super::{
    ApiError, AppState,
    views::{iso, parts_text},
};

const FLOW_CONVERSATIONS: usize = 200;
const FLOW_TICKETS: usize = 100;
const DETAIL_TICKETS: usize = 100;
const DETAIL_REPORTS: usize = 50;
const DETAIL_INPUTS: usize = 50;
const DETAIL_DECISIONS: usize = 200;
/// One page of a Conversation's Triggers; the console walks back from there.
const DETAIL_TRIGGERS: usize = 60;
const DETAIL_TRIGGERS_MAX: usize = 200;
const ROUTER_DECISIONS: usize = 30;
const BURST_WINDOWS: usize = 50;

#[derive(Debug, Deserialize)]
pub struct TicketParams {
    state: Option<String>,
    scope: Option<String>,
    limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub struct ThreadParams {
    scope: Option<String>,
    kind: Option<String>,
    limit: Option<usize>,
}

/// Window over one Conversation's Triggers.
///
/// `before` is the scroll-up cursor, a Trigger id: the query resolves it to the
/// `(at, id)` row value so a page boundary inside one millisecond still moves.
#[derive(Debug, Deserialize)]
pub struct ConversationParams {
    limit: Option<usize>,
    since: Option<i64>,
    until: Option<i64>,
    before: Option<String>,
    thread: Option<String>,
}

impl ConversationParams {
    fn trigger_query(&self) -> TriggerQuery {
        TriggerQuery {
            since: self.since,
            until: self.until,
            thread: self.thread.clone(),
            before: self.before.clone(),
            limit: self
                .limit
                .unwrap_or(DETAIL_TRIGGERS)
                .clamp(1, DETAIL_TRIGGERS_MAX),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct WorkerParams {
    scope: Option<String>,
    state: Option<String>,
    limit: Option<usize>,
}

pub async fn dead_outbox(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let rows = state
        .db
        .dead_outbound(50)
        .await
        .map_err(ApiError::internal)?;
    let items: Vec<Value> = rows
        .iter()
        .map(|row| {
            json!({
                "id": row.id,
                "conversation_id": row.conversation_id,
                "kind": row.kind,
                "text": row.text,
                "path": row.path,
                "report_ids": row.report_ids,
                "question_ids": row.question_ids,
                "attempts": row.attempts,
                "last_error": row.last_error,
                "dead_at": row.dead_at.map(iso),
            })
        })
        .collect();
    let total = state
        .db
        .dead_outbound_count()
        .await
        .map_err(ApiError::internal)?;
    Ok(Json(
        json!({ "count": items.len(), "total": total, "items": items }),
    ))
}

pub async fn requeue_outbox(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<Value>, ApiError> {
    let now = crate::event::Timestamp::now().as_millis();
    let changed = state
        .db
        .requeue_dead_outbound(id, now)
        .await
        .map_err(ApiError::internal)?;
    if !changed {
        return Err(ApiError::not_found(format!("dead outbound {id} not found")));
    }
    Ok(Json(json!({ "requeued": id })))
}

pub async fn requeue_all_outbox(
    State(state): State<AppState>,
    Query(params): Query<TicketParams>,
) -> Result<Json<Value>, ApiError> {
    let now = crate::event::Timestamp::now().as_millis();
    let limit = params.limit.unwrap_or(50).clamp(1, 500);
    let requeued = state
        .db
        .requeue_dead_outbound_bulk(limit, now)
        .await
        .map_err(ApiError::internal)?;
    Ok(Json(json!({ "requeued": requeued })))
}

pub async fn flow(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let db = &state.db;
    let counts = db
        .ticket_console_counts()
        .await
        .map_err(ApiError::internal)?;
    let dead_outbound = db.dead_outbound_count().await.map_err(ApiError::internal)?;
    let conversations = db
        .ticket_conversations(FLOW_CONVERSATIONS)
        .await
        .map_err(ApiError::internal)?;
    let tickets = db
        .ticket_list(FLOW_TICKETS)
        .await
        .map_err(ApiError::internal)?;
    let router = db
        .ticket_router_scopes()
        .await
        .map_err(ApiError::internal)?;

    let mut channels: BTreeMap<String, (i64, i64, i64)> = BTreeMap::new();
    for conversation in &conversations {
        let entry = channels
            .entry(conversation.source.clone())
            .or_insert((0, 0, 0));
        entry.0 += 1;
        entry.1 += conversation.open_ticket_count;
        entry.2 += conversation.pending_count;
    }

    Ok(Json(json!({
        "counts": {
            "conversations": counts.conversations,
            "open_tickets": counts.open_tickets,
            "pending_events": counts.pending_events,
            "pending_reports": counts.pending_reports,
            "running_assignments": counts.running_assignments,
            "active_workers": counts.active_workers,
            "dead_outbound": dead_outbound,
        },
        "channels": channels.iter().map(|(source, (conversations, open_tickets, pending))| json!({
            "source": source,
            "conversations": conversations,
            "open_tickets": open_tickets,
            "pending": pending,
        })).collect::<Vec<_>>(),
        "conversations": conversations.iter().map(conversation_view).collect::<Vec<_>>(),
        "tickets": tickets.iter().map(ticket_list_view).collect::<Vec<_>>(),
        "router": router.iter().map(router_scope_view).collect::<Vec<_>>(),
    })))
}

pub async fn conversation_detail(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(params): Query<ConversationParams>,
) -> Result<Json<Value>, ApiError> {
    let db = &state.db;
    let query = params.trigger_query();
    let Some((conversation, threads, page, links)) = db
        .ticket_conversation(&id, &query)
        .await
        .map_err(ApiError::internal)?
    else {
        return Err(ApiError::not_found(format!("conversation {id} not found")));
    };
    let tickets = db
        .tickets_for_conversation(&id, DETAIL_TICKETS)
        .await
        .map_err(ApiError::internal)?;
    let reports = db
        .ticket_reports_for_conversation(&id, DETAIL_REPORTS)
        .await
        .map_err(ApiError::internal)?;
    let decisions = db
        .last_route_decisions(&conversation.scope, DETAIL_DECISIONS)
        .await
        .map_err(ApiError::internal)?;
    let trigger_ids: BTreeSet<&str> = page
        .rows
        .iter()
        .map(|trigger| trigger.id.as_str())
        .collect();
    let report_ids: BTreeSet<&str> = reports.iter().map(|report| report.id.as_str()).collect();
    let decisions = decisions
        .iter()
        .filter(|decision| {
            decision
                .event_ids
                .iter()
                .any(|id| trigger_ids.contains(id.as_str()))
                || decision
                    .report_ids
                    .iter()
                    .any(|id| report_ids.contains(id.as_str()))
        })
        .map(decision_view)
        .collect::<Vec<_>>();

    Ok(Json(json!({
        "conversation": conversation_view(&TicketConversationRow {
            id: conversation.id.clone(),
            source: conversation.source.clone(),
            account: conversation.account.clone(),
            external_id: conversation.external_id.clone(),
            kind: conversation.kind.as_str().to_string(),
            scope: conversation.scope.clone(),
            created_at: conversation.created_at,
            meta: conversation.meta.to_string(),
            thread_count: threads.len() as i64,
            trigger_count: page.tally.total,
            ticket_count: tickets.len() as i64,
            open_ticket_count: tickets.iter().filter(|ticket| ticket.ended_at.is_none()).count() as i64,
            pending_count: page.tally.pending,
            last_at: page.tally.last_at,
            last_text: page.tally.last_text.clone(),
        }),
        "threads": threads.iter().map(thread_view).collect::<Vec<_>>(),
        "triggers": page.rows.iter().map(trigger_view).collect::<Vec<_>>(),
        "trigger_page": trigger_page_view(&page),
        // The page is a window, so its links are too: a conversation-wide list
        // would grow with every scroll-up and duplicate what the client holds.
        "links": links
            .iter()
            .filter(|link| trigger_ids.contains(link.trigger_id.as_str()))
            .map(link_view)
            .collect::<Vec<_>>(),
        "tickets": tickets.iter().map(ticket_list_view).collect::<Vec<_>>(),
        "reports": reports.iter().map(report_view).collect::<Vec<_>>(),
        "decisions": decisions,
    })))
}

pub async fn threads(
    State(state): State<AppState>,
    Query(params): Query<ThreadParams>,
) -> Result<Json<Value>, ApiError> {
    let limit = params.limit.unwrap_or(100).clamp(1, 500);
    let kind = params.kind.as_deref().unwrap_or("all");
    if !matches!(kind, "all" | "reply_chain" | "source_thread") {
        return Err(ApiError::bad_request(
            "kind must be one of all, reply_chain, source_thread",
        ));
    }
    let kind = (kind != "all").then_some(kind);
    let now = crate::database::inbox::now_ms();
    let rows = state
        .db
        .ticket_threads(limit, kind, params.scope.as_deref(), now)
        .await
        .map_err(ApiError::internal)?;
    Ok(Json(json!({
        "threads": rows.iter().map(thread_list_view).collect::<Vec<_>>(),
    })))
}

pub async fn workers(
    State(state): State<AppState>,
    Query(params): Query<WorkerParams>,
) -> Result<Json<Value>, ApiError> {
    let limit = params.limit.unwrap_or(100).clamp(1, 500);
    let lifecycle = params.state.as_deref().unwrap_or("all");
    if !matches!(lifecycle, "all" | "active" | "dormant" | "closed") {
        return Err(ApiError::bad_request(
            "state must be one of all, active, dormant, closed",
        ));
    }
    let lifecycle = (lifecycle != "all").then_some(lifecycle);
    let rows = state
        .db
        .ticket_workers(params.scope.as_deref(), lifecycle, limit)
        .await
        .map_err(ApiError::internal)?;
    Ok(Json(json!({
        "total": rows.len(),
        "workers": rows.iter().map(worker_row_view).collect::<Vec<_>>(),
    })))
}

pub async fn tickets(
    State(state): State<AppState>,
    Query(params): Query<TicketParams>,
) -> Result<Json<Value>, ApiError> {
    let limit = params.limit.unwrap_or(100).clamp(1, 500);
    let state_filter = params.state.as_deref().unwrap_or("all");
    if !matches!(state_filter, "all" | "open" | "ended") {
        return Err(ApiError::bad_request(
            "state must be one of all, open, ended",
        ));
    }
    let rows = state
        .db
        .ticket_list(1000)
        .await
        .map_err(ApiError::internal)?;
    let mut rows: Vec<TicketListRow> = rows
        .into_iter()
        .filter(|ticket| match state_filter {
            "open" => ticket.ended_at.is_none(),
            "ended" => ticket.ended_at.is_some(),
            _ => true,
        })
        .filter(|ticket| {
            params
                .scope
                .as_deref()
                .map(|scope| ticket.scope == scope)
                .unwrap_or(true)
        })
        .collect();
    rows.truncate(limit);
    Ok(Json(json!({
        "tickets": rows.iter().map(ticket_list_view).collect::<Vec<_>>(),
    })))
}

pub async fn ticket_detail(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let db = &state.db;
    let Some(ticket) = db.load_ticket(&id).await.map_err(ApiError::internal)? else {
        return Err(ApiError::not_found(format!("ticket {id} not found")));
    };
    let assignments = db
        .ticket_assignments(&id)
        .await
        .map_err(ApiError::internal)?;
    let reports = db.ticket_reports(&id).await.map_err(ApiError::internal)?;
    let inputs = db
        .ticket_inputs(&id, DETAIL_INPUTS)
        .await
        .map_err(ApiError::internal)?;
    let decisions = db
        .last_route_decisions(&ticket.scope, DETAIL_DECISIONS)
        .await
        .map_err(ApiError::internal)?;
    let report_ids: BTreeSet<&str> = reports.iter().map(|report| report.id.as_str()).collect();
    let decisions = decisions
        .iter()
        .filter(|decision| {
            decision.ticket_id.as_deref() == Some(id.as_str())
                || decision
                    .report_ids
                    .iter()
                    .any(|report_id| report_ids.contains(report_id.as_str()))
        })
        .map(decision_view)
        .collect::<Vec<_>>();

    Ok(Json(json!({
        "ticket": ticket_view(&ticket),
        "assignments": assignments.iter().map(assignment_view).collect::<Vec<_>>(),
        "reports": reports.iter().map(report_view).collect::<Vec<_>>(),
        "inputs": inputs.iter().map(input_view).collect::<Vec<_>>(),
        "decisions": decisions,
    })))
}

pub async fn router(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let db = &state.db;
    let scopes = db
        .ticket_router_scopes()
        .await
        .map_err(ApiError::internal)?;
    let mut views = Vec::with_capacity(scopes.len());
    for scope in &scopes {
        let decisions = db
            .last_route_decisions(&scope.scope, ROUTER_DECISIONS)
            .await
            .map_err(ApiError::internal)?;
        let mut view = router_scope_view(scope);
        view["decisions"] = Value::Array(decisions.iter().map(decision_view).collect());
        views.push(view);
    }
    Ok(Json(json!({ "scopes": views })))
}

#[derive(Debug, Deserialize)]
pub struct BurstParams {
    limit: Option<usize>,
}

/// Windows waiting in the burst layer, plus header counters.
///
/// This is the transport-side view: it explains why a message has not reached
/// the router yet. The router console shows the other side of the same queue.
pub async fn bursts(
    State(state): State<AppState>,
    Query(params): Query<BurstParams>,
) -> Result<Json<Value>, ApiError> {
    let limit = params.limit.unwrap_or(BURST_WINDOWS).clamp(1, 200);
    let now = crate::event::Timestamp::now().as_millis();
    let console = state
        .db
        .burst_console(now, limit)
        .await
        .map_err(ApiError::internal)?;
    let mut windows = Vec::with_capacity(console.windows.len());
    for window in &console.windows {
        windows.push(burst_window_view(&state.db, window, now).await?);
    }
    let stats = &console.stats;
    Ok(Json(json!({
        "now": iso(now),
        "stats": {
            "open_windows": stats.open_windows,
            "open_events": stats.open_events,
            "due_windows": stats.due_windows,
            "pending_flush": stats.pending_flush,
            "oldest_first_at": stats.oldest_first_at.map(iso),
            "flushed_24h": stats.flushed_24h,
            "flushed_events_24h": stats.flushed_events_24h,
        },
        "count": windows.len(),
        "windows": windows,
    })))
}

async fn burst_window_view(
    db: &Database,
    window: &BurstConsoleWindow,
    now: i64,
) -> Result<Value, ApiError> {
    let burst = &window.burst;
    let mut events = Vec::with_capacity(window.events.len());
    let mut has_media = false;
    let mut has_addressed = false;
    for event in &window.events {
        has_media |= event.has_media;
        has_addressed |= event.addressed;
        let (actor, sender, text) = match db
            .get_event(event.event_id)
            .await
            .map_err(ApiError::internal)?
        {
            Some(record) => match &record.event.origin {
                EventOrigin::Platform(platform) => (
                    Some(platform.envelope.sender_platform_id.clone()),
                    platform.envelope.sender_name.clone(),
                    parts_text(&platform.parts),
                ),
                EventOrigin::Runtime(_) => (None, None, String::new()),
            },
            None => (None, None, String::new()),
        };
        events.push(json!({
            "event_id": event.event_id.0,
            "at": iso(event.at),
            "at_ms": event.at,
            "addressed": event.addressed,
            "has_media": event.has_media,
            "actor": actor,
            "sender": sender,
            "text": text,
        }));
    }
    let lifecycle = if burst.sealed_at.is_some() {
        "sealed"
    } else if burst.settle_at <= now || burst.hard_cap_at <= now {
        "due"
    } else {
        "waiting"
    };
    Ok(json!({
        "id": burst.id,
        "scope": burst.scope,
        "conversation_id": burst.conversation_id,
        "platform_thread": burst.platform_thread,
        "sender": burst.sender,
        "state": lifecycle,
        "first_at": iso(burst.first_at),
        "first_at_ms": burst.first_at,
        "last_at": iso(burst.last_at),
        "last_at_ms": burst.last_at,
        "settle_at": iso(burst.settle_at),
        "settle_at_ms": burst.settle_at,
        "hard_cap_at": iso(burst.hard_cap_at),
        "hard_cap_at_ms": burst.hard_cap_at,
        "sealed_at": burst.sealed_at.map(iso),
        "remaining_ms": burst.settle_at - now,
        "hard_remaining_ms": burst.hard_cap_at - now,
        "event_count": events.len(),
        "has_media": has_media,
        "has_addressed": has_addressed,
        "events": events,
    }))
}

fn conversation_view(row: &TicketConversationRow) -> Value {
    json!({
        "id": row.id,
        "source": row.source,
        "account": row.account,
        "external_id": row.external_id,
        "kind": row.kind,
        "scope": row.scope,
        "created_at": iso(row.created_at),
        "thread_count": row.thread_count,
        "trigger_count": row.trigger_count,
        "ticket_count": row.ticket_count,
        "open_ticket_count": row.open_ticket_count,
        "pending_count": row.pending_count,
        "last_at": row.last_at.map(iso),
        "last_text": row.last_text,
    })
}

fn thread_list_view(row: &TicketThreadListRow) -> Value {
    json!({
        "id": row.id,
        "conversation_id": row.conversation_id,
        "source": row.source,
        "external_id": row.external_id,
        "conversation_kind": row.conversation_kind,
        "scope": row.scope,
        "kind": row.kind,
        "title": row.title,
        "root_trigger_id": row.root_trigger_id,
        "created_at": iso(row.created_at),
        "last_at": iso(row.last_at),
        "trigger_count": row.trigger_count,
        "ticket_count": row.ticket_count,
        "open_ticket_count": row.open_ticket_count,
        "pending_count": row.pending_count,
        "last_text": row.last_text,
        "participation": {
            "talked": row.participation.talked,
            "answered": row.participation.answered,
            "streak": row.participation.streak,
            "last_out_at": row.participation.last_out_at.map(iso),
        },
    })
}

fn thread_view(row: &TicketThreadRow) -> Value {
    json!({
        "id": row.id,
        "conversation_id": row.conversation_id,
        "kind": row.kind,
        "title": row.title,
        "root_trigger_id": row.root_trigger_id,
        "external_id": row.external_id,
        "created_at": iso(row.created_at),
        "last_at": iso(row.last_at),
        "trigger_count": row.trigger_count,
    })
}

fn trigger_view(row: &TicketTriggerRow) -> Value {
    json!({
        "id": row.id,
        "conversation_id": row.conversation_id,
        "scope": row.scope,
        "thread_id": row.thread_id,
        "source": row.source,
        "kind": row.kind,
        "actor_id": row.actor_id,
        "human": row.human,
        "addressed": row.addressed,
        "reply_to": row.reply_to,
        "quote_of": row.quote_of,
        "at": iso(row.at),
        "text": row.text,
        "pending": row.pending,
    })
}

fn link_view(row: &TicketLinkRow) -> Value {
    json!({
        "trigger_id": row.trigger_id,
        "ticket_id": row.ticket_id,
        "title": row.title,
        "state": row.state,
    })
}

fn trigger_page_view(page: &TriggerPage) -> Value {
    json!({
        "total": page.tally.total,
        "pending": page.tally.pending,
        "has_more": page.has_more,
    })
}

fn worker_row_view(row: &TicketWorkerRow) -> Value {
    let assignment = row.active_assignment_id.as_ref().map(|id| {
        json!({
            "id": id,
            "ticket_id": row.active_ticket_id.clone(),
            "ticket_title": row.active_ticket_title.clone(),
            "state": row.active_assignment_state.clone(),
            "started_at": row.active_started_at.map(iso),
            "idle_at": row.active_idle_at.map(iso),
        })
    });
    json!({
        "id": row.id.clone(),
        "scope": row.scope.clone(),
        "kind": row.kind.clone(),
        "role": row.role.clone(),
        "name": row.name.clone(),
        "session_key": row.session_key.clone(),
        "lifecycle": row.lifecycle.clone(),
        "created_at": iso(row.created_at),
        "last_active_at": iso(row.last_active_at),
        "dormant_at": row.dormant_at.map(iso),
        "closed_at": row.closed_at.map(iso),
        "resume_count": row.resume_count,
        "assignment": assignment,
        "assignment_count": row.assignment_count,
        "report_count": row.report_count,
        "last_report_at": row.last_report_at.map(iso),
    })
}

fn ticket_list_view(row: &TicketListRow) -> Value {
    json!({
        "id": row.id,
        "title": row.title,
        "kind": row.kind,
        "scope": row.scope,
        "created_at": iso(row.created_at),
        "updated_at": iso(row.updated_at),
        "ended_at": row.ended_at.map(iso),
        "outcome": row.outcome,
        "end_reason": row.end_reason,
        "origin_conversation_id": row.origin_conversation_id,
        "origin_source": row.origin_source,
        "origin_external_id": row.origin_external_id,
        "assignment_id": row.assignment_id,
        "assignment_state": row.assignment_state,
        "worker_id": row.worker_id,
        "worker_name": row.worker_name,
        "worker_session_key": row.worker_session_key,
        "report_count": row.report_count,
        "unrelayed_reports": row.unrelayed_reports,
        "last_report_at": row.last_report_at.map(iso),
        "subscription_count": row.subscription_count,
    })
}

fn report_view(row: &TicketReportRow) -> Value {
    json!({
        "id": row.id,
        "ticket_id": row.ticket_id,
        "ticket_title": row.ticket_title,
        "assignment_id": row.assignment_id,
        "worker_id": row.worker_id,
        "worker_name": row.worker_name,
        "state": row.state,
        "summary": row.summary,
        "question": row.question,
        "answers": row.answers,
        "at": iso(row.at),
        "relayed_at": row.relayed_at.map(iso),
        "user_message_id": row.user_message_id,
    })
}

fn assignment_view(row: &TicketAssignmentRow) -> Value {
    json!({
        "id": row.id,
        "ticket_id": row.ticket_id,
        "worker_id": row.worker_id,
        "worker_name": row.worker_name,
        "worker_session_key": row.worker_session_key,
        "worker_lifecycle": row.worker_lifecycle,
        "state": row.state,
        "created_at": iso(row.created_at),
        "started_at": row.started_at.map(iso),
        "ended_at": row.ended_at.map(iso),
        "ended_reason": row.ended_reason,
        "idle_at": row.idle_at.map(iso),
    })
}

fn input_view(row: &TicketInputRow) -> Value {
    json!({
        "id": row.id,
        "ticket_id": row.ticket_id,
        "kind": row.kind,
        "trigger_id": row.trigger_id,
        "body": row.body,
        "at": iso(row.at),
        "read_at": row.read_at.map(iso),
        "delivered_to": row.delivered_to,
        "delivered_at": row.delivered_at.map(iso),
    })
}

fn router_scope_view(row: &TicketRouterScopeRow) -> Value {
    json!({
        "scope": row.scope,
        "events": row.events,
        "reports": row.reports,
        "oldest_at": iso(row.oldest_at),
    })
}

fn decision_view(row: &RouteDecisionRecord) -> Value {
    json!({
        "id": row.id,
        "batch_id": row.batch_id,
        "decision_index": row.decision_index,
        "scope": row.scope,
        "action": row.action,
        "status": row.status,
        "event_ids": row.event_ids,
        "report_ids": row.report_ids,
        "ticket_id": row.ticket_id,
        "thread": row.thread,
        "target_id": row.target_id,
        "text": row.text,
        "reason": row.reason,
        "error": row.error,
        "created_at": iso(row.created_at),
    })
}

fn ticket_view(ticket: &Ticket) -> Value {
    let ended = ticket.ended.as_ref().map(ticket_end_view);
    json!({
        "id": ticket.id,
        "title": ticket.title,
        "kind": ticket.kind.as_str(),
        "scope": ticket.scope,
        "origin_trigger_id": ticket.origin_trigger_id,
        "origin_thread_id": ticket.origin_thread_id,
        "mandate": mandate_view(&ticket.mandate),
        "targets": ticket.targets.iter().map(target_view).collect::<Vec<_>>(),
        "subscriptions": ticket.subscriptions.iter().map(subscription_view).collect::<Vec<_>>(),
        "follows": ticket.follows.iter().map(follow_view).collect::<Vec<_>>(),
        "created_at": iso(ticket.created_at),
        "updated_at": iso(ticket.updated_at),
        "ended": ended,
        "meta": ticket.meta,
    })
}

fn ticket_end_view(end: &TicketEnd) -> Value {
    json!({
        "at": iso(end.at),
        "outcome": end.outcome.as_str(),
        "reason": end.reason,
    })
}

fn mandate_view(mandate: &Mandate) -> Value {
    json!({
        "id": mandate.id,
        "ticket_id": mandate.ticket_id,
        "actor": mandate.actor,
        "source": mandate.source,
        "basis_trigger_id": mandate.basis_trigger_id,
        "scope": mandate.scope,
        "strength": mandate.strength.as_str(),
        "policy_version": mandate.policy_version,
        "created_at": iso(mandate.created_at),
        "expires_at": mandate.expires_at.map(iso),
    })
}

fn target_view(target: &TicketTarget) -> Value {
    json!({
        "id": target.id,
        "ticket_id": target.ticket_id,
        "conversation_id": target.conversation_id,
        "platform_thread_id": target.platform_thread_id,
        "is_origin": target.is_origin,
        "created_at": iso(target.created_at),
    })
}

fn subscription_view(subscription: &Subscription) -> Value {
    json!({
        "ticket_id": subscription.ticket_id,
        "thread_id": subscription.thread_id,
        "mode": subscription.mode.as_str(),
        "input_policy": subscription.input_policy.as_str(),
        "created_at": iso(subscription.created_at),
    })
}

fn follow_view(follow: &Follow) -> Value {
    json!({
        "ticket_id": follow.ticket_id,
        "thread_id": follow.thread_id,
        "own": follow.own,
        "closed_at": follow.closed_at.map(iso),
        "outcome": follow.outcome.map(|outcome| outcome.as_str()),
    })
}
