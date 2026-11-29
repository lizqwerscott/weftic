//! HTTP handlers for the read-only webui API.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use axum::{
    Json,
    extract::{Path, Query, State},
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    access::Waiver,
    channel::SessionKey,
    database::{
        Database,
        access::{AccessRule, RemoveOutcome},
        call_metrics::CallMetricRow,
        events::{EventQuery, StoredEvent},
        memory::{STATUS_FAILED, Segment},
        persons::PersonRow,
    },
    event::{ActorRef, EventOrigin},
    session::history::TurnStatus,
};

use super::{
    ApiError, AppState,
    views::{
        SessionView, TurnView, UsageView, call_view, cron_run_view, cron_view, event_view,
        job_view, message_view, report_view, thread_view, tool_view, worker_view,
    },
};

const DEFAULT_LIMIT: usize = 200;
const MAX_LIMIT: usize = 1000;
/// Memory segments are long; the drawer reads 50 at a time.
const DEFAULT_SEGMENTS: usize = 50;
const MAX_SEGMENTS: usize = 200;
/// Events inlined under one segment in the detail panel.
const SEGMENT_EVENTS: usize = 200;
/// How many facts the person drawer shows.
const DEFAULT_FACTS: usize = 100;

/// How many earlier names to show per ref; a rename history longer than this
/// says nothing the first few do not.
const NAME_HISTORY_LIMIT: usize = 8;

pub async fn health() -> Json<Value> {
    Json(json!({ "ok": true }))
}

pub async fn overview(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let db = &state.db;
    let (threads, _) = db.list_threads(1).await.map_err(ApiError::internal)?;
    let mut keys = db.session_keys().await.map_err(ApiError::internal)?;
    if !keys.iter().any(|key| crate::router::is_router_key(key)) {
        keys.push(
            crate::router::router_session_key(crate::scope::OWNER_SCOPE)
                .as_str()
                .to_string(),
        );
    }
    let statuses = db
        .worker_status_counts()
        .await
        .map_err(ApiError::internal)?;
    let (reports, _) = db.list_reports(None, 1).await.map_err(ApiError::internal)?;
    let events = db.event_count().await.map_err(ApiError::internal)?;
    let workers_running: usize = statuses
        .iter()
        .find(|(status, _)| status == "running")
        .map(|(_, count)| *count)
        .unwrap_or_default();
    let workers_failed: usize = statuses
        .iter()
        .find(|(status, _)| status == "failed")
        .map(|(_, count)| *count)
        .unwrap_or_default();
    let spend = db.total_usage().await.map_err(ApiError::internal)?;
    let batches = db
        .recent_router_batches(20)
        .await
        .map_err(ApiError::internal)?;
    let recent = db.recent_events(8).await.map_err(ApiError::internal)?;

    Ok(Json(json!({
        "counts": {
            "events": events,
            "threads": threads,
            "sessions": keys.len(),
            "workers_running": workers_running,
            "workers_dormant": statuses
                .iter()
                .find(|(status, _)| status == "dormant")
                .map(|(_, count)| *count)
                .unwrap_or_default(),
            "workers_closed": statuses
                .iter()
                .find(|(status, _)| status == "closed")
                .map(|(_, count)| *count)
                .unwrap_or_default(),
            "workers_failed": workers_failed,
            "reports": reports,
        },
        "spend": {
            "prompt_tokens": spend.prompt_tokens,
            "completion_tokens": spend.completion_tokens,
            "calls": spend.calls,
        },
        "router_batches": batches.iter().map(|batch| json!({
            "at": super::views::iso(batch.at),
            "event_count": batch.event_count,
            "report_count": batch.report_count,
            "outbound": batch.outbound,
            "model": batch.model,
        })).collect::<Vec<_>>(),
        "recent_events": recent.iter().map(event_view).collect::<Vec<_>>(),
    })))
}

#[derive(Debug, Deserialize)]
pub struct EventsParams {
    route: Option<String>,
    thread_id: Option<String>,
    channel: Option<String>,
    limit: Option<usize>,
}

pub async fn events(
    State(state): State<AppState>,
    Query(params): Query<EventsParams>,
) -> Result<Json<Value>, ApiError> {
    let (total, rows) = state
        .db
        .list_events(EventQuery {
            route: params.route,
            thread: params.thread_id,
            channel: params.channel,
            limit: clamp_limit(params.limit),
            offset: 0,
        })
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "total": total,
        "events": rows.iter().map(event_view).collect::<Vec<_>>(),
    })))
}

#[derive(Debug, Deserialize)]
pub struct PageParams {
    limit: Option<usize>,
}

#[derive(Deserialize)]
pub struct DecisionParams {
    thread_id: Option<String>,
    outcome: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
pub struct EvaluationParams {
    thread_id: Option<String>,
    limit: Option<usize>,
}

pub async fn reply_decisions(
    State(state): State<AppState>,
    Query(params): Query<DecisionParams>,
) -> Result<Json<Value>, ApiError> {
    let rows = state
        .db
        .reply_decisions(
            params.thread_id.as_deref(),
            params.outcome.as_deref(),
            clamp_limit(params.limit),
        )
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "total": rows.len(),
        "decisions": rows.iter().map(decision_view).collect::<Vec<_>>(),
    })))
}

pub async fn reply_evaluations(
    State(state): State<AppState>,
    Query(params): Query<EvaluationParams>,
) -> Result<Json<Value>, ApiError> {
    let rows = state
        .db
        .reply_evaluations(params.thread_id.as_deref(), clamp_limit(params.limit))
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "total": rows.len(),
        "evaluations": rows.iter().map(evaluation_view).collect::<Vec<_>>(),
    })))
}

#[derive(Debug, Deserialize)]
pub struct ChatsParams {
    limit: Option<usize>,
}

/// Re-derive the chat ledger from the event log. Everything the ledger holds is
/// a function of the events, so this is safe to run more than once and is the
/// repair path for a database that predates the ledger.
pub async fn rebuild_ledger(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let rebuilt = state
        .db
        .rebuild_ledger()
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "events": rebuilt.events,
        "chats": rebuilt.chats,
        "memberships": rebuilt.memberships,
        "scoped": rebuilt.scoped,
    })))
}

pub async fn chats(
    State(state): State<AppState>,
    Query(params): Query<ChatsParams>,
) -> Result<Json<Value>, ApiError> {
    let rows = state
        .db
        .list_chats(clamp_limit(params.limit))
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "total": rows.len(),
        "chats": rows.iter().map(chat_json).collect::<Vec<_>>(),
    })))
}

pub async fn chat_detail(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let db = &state.db;
    let Some(chat) = db.chat(&id).await.map_err(ApiError::internal)? else {
        return Err(ApiError::not_found(format!("chat {id} not found")));
    };
    let members = db.chat_members(&id).await.map_err(ApiError::internal)?;

    Ok(Json(json!({
        "chat": chat_json(&chat),
        "members": members.iter().map(|member| json!({
            "ref": member.member_ref,
            "alias": member.alias,
            "display_name": member.display_name,
            "first_seen": super::views::iso(member.first_seen),
            "last_seen": super::views::iso(member.last_seen),
            "messages": member.messages,
        })).collect::<Vec<_>>(),
    })))
}

fn chat_json(row: &crate::database::chats::ChatRow) -> Value {
    json!({
        "id": row.id,
        "channel": row.channel,
        "chat_type": row.chat_type,
        "account_id": row.account_id,
        "platform_id": row.platform_id,
        "title": row.title,
        "members": row.members,
        "first_seen": super::views::iso(row.first_seen),
        "last_seen": super::views::iso(row.last_seen),
    })
}

pub async fn scopes(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let summaries = state
        .db
        .scope_summaries()
        .await
        .map_err(ApiError::internal)?;
    let aliases = state.db.scope_aliases().await.map_err(ApiError::internal)?;

    Ok(Json(json!({
        "total": summaries.len(),
        "aliases": aliases.iter().map(|(from, into)| json!({
            "from": from,
            "into": into,
        })).collect::<Vec<_>>(),
        "scopes": summaries.iter().map(|entry| json!({
            "scope": entry.scope,
            "rule": entry.rule,
            "events": entry.events,
            "chats": entry.chats.iter().map(|chat| json!({
                "id": chat.chat_id,
                "channel": chat.channel,
                "chat_type": chat.chat_type,
                "title": chat.title,
                "last_seen": super::views::iso(chat.last_seen),
            })).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
    })))
}

#[derive(Debug, Deserialize)]
pub struct UnionRequest {
    chat_id: String,
    scope: String,
}

/// Put a chat into a named union. Takes effect on the chat's next event: the
/// scope is materialised when an event arrives, not when the rule is written.
pub async fn set_union(
    State(state): State<AppState>,
    Json(body): Json<UnionRequest>,
) -> Result<Json<Value>, ApiError> {
    state
        .db
        .set_union(&body.scope, &body.chat_id)
        .await
        .map_err(|error| ApiError::bad_request(format!("{error:#}")))?;

    Ok(Json(json!({
        "chat_id": body.chat_id,
        "scope": body.scope.trim(),
    })))
}

pub async fn clear_union(
    State(state): State<AppState>,
    Path(chat_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let removed = state
        .db
        .clear_union(&chat_id)
        .await
        .map_err(ApiError::internal)?;
    if !removed {
        return Err(ApiError::not_found(format!(
            "chat {chat_id} is not in a union"
        )));
    }

    Ok(Json(json!({ "chat_id": chat_id })))
}

#[derive(Debug, Deserialize)]
pub struct MergeRequest {
    from: String,
    into: String,
}

/// Merge one scope into another. The alias routes new events; the rows the old
/// name had already collected are re-labelled in the same transaction, and the
/// counts come back so the client can say what moved.
pub async fn merge_scopes(
    State(state): State<AppState>,
    Json(body): Json<MergeRequest>,
) -> Result<Json<Value>, ApiError> {
    let moved = state
        .db
        .merge_scope(&body.from, &body.into)
        .await
        .map_err(|error| ApiError::bad_request(format!("{error:#}")))?;

    Ok(Json(json!({
        "from": body.from.trim(),
        "into": body.into.trim(),
        "moved": { "events": moved.events, "segments": moved.segments },
    })))
}

pub async fn unmerge_scopes(
    State(state): State<AppState>,
    Path(from): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let removed = state
        .db
        .unmerge_scope(&from)
        .await
        .map_err(ApiError::internal)?;
    if !removed {
        return Err(ApiError::not_found(format!("scope {from} has no alias")));
    }

    Ok(Json(json!({ "from": from })))
}

/// Who can see a scope: its chats and everyone observed in them. This is the
/// preview the operator sees before merging two audiences together.
pub async fn scope_audience(
    State(state): State<AppState>,
    Path(scope): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let chats = state
        .db
        .chats_in_scope(&scope)
        .await
        .map_err(ApiError::internal)?;

    let mut seen: BTreeMap<String, Value> = BTreeMap::new();
    for chat in &chats {
        let members = state
            .db
            .chat_members(&chat.chat_id)
            .await
            .map_err(ApiError::internal)?;
        for member in members {
            seen.entry(member.member_ref.clone()).or_insert_with(|| {
                json!({
                    "ref": member.member_ref,
                    "alias": member.alias,
                    "display_name": member.display_name,
                    "messages": member.messages,
                })
            });
        }
    }

    Ok(Json(json!({
        "scope": scope,
        "chats": chats.iter().map(|chat| json!({
            "id": chat.chat_id,
            "channel": chat.channel,
            "chat_type": chat.chat_type,
            "title": chat.title,
        })).collect::<Vec<_>>(),
        "people": seen.into_values().collect::<Vec<_>>(),
    })))
}

#[derive(Debug, Deserialize)]
pub struct AccessRuleRequest {
    kind: String,
    subject: String,
    #[serde(default)]
    actor: Option<String>,
}

pub async fn access(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let db = &state.db;
    let rules = db.access_rules().await.map_err(ApiError::internal)?;
    let policy = state.access.policy();

    Ok(Json(json!({
        "rules": rules.iter().map(rule_json).collect::<Vec<_>>(),
        "policy": {
            "dm_allow": policy.dm_allow,
            "groups": policy.groups.iter().map(|group| json!({
                "id": group.id,
                "deny": group.deny,
                "unaddressed": waiver_json(&group.unaddressed),
            })).collect::<Vec<_>>(),
            "unlisted": {
                "addressed": waiver_json(&policy.unlisted.addressed),
                "unaddressed": waiver_json(&policy.unlisted.unaddressed),
            },
        },
    })))
}

pub async fn add_access_rule(
    State(state): State<AppState>,
    Json(body): Json<AccessRuleRequest>,
) -> Result<Json<Value>, ApiError> {
    let id = state
        .db
        .add_access_rule(&body.kind, &body.subject, body.actor.as_deref())
        .await
        .map_err(|error| ApiError::bad_request(error.to_string()))?;
    publish_access(&state).await?;

    let rule = state
        .db
        .access_rule(id)
        .await
        .map_err(ApiError::internal)?
        .ok_or_else(|| ApiError::not_found(format!("access rule {id} not found")))?;

    Ok(Json(json!({ "rule": rule_json(&rule) })))
}

pub async fn delete_access_rule(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<Value>, ApiError> {
    match state
        .db
        .remove_access_rule(id)
        .await
        .map_err(ApiError::internal)?
    {
        RemoveOutcome::Removed => {}
        RemoveOutcome::NotFound => {
            return Err(ApiError::not_found(format!("access rule {id} not found")));
        }
        RemoveOutcome::Locked => {
            return Err(ApiError::conflict(format!(
                "access rule {id} comes from the config file; edit [access] and restart"
            )));
        }
    }
    publish_access(&state).await?;

    Ok(Json(json!({ "removed": true, "id": id })))
}

/// Republish the gate after a rule change, so it applies to the next event.
/// The table is the only source: cells are rows too, so a plain rebuild is
/// enough.
async fn publish_access(state: &AppState) -> Result<(), ApiError> {
    let policy = state.db.access_policy().await.map_err(ApiError::internal)?;
    state.access.replace(policy);

    Ok(())
}

fn rule_json(rule: &AccessRule) -> Value {
    json!({
        "id": rule.id,
        "kind": rule.kind,
        "subject": rule.subject,
        "actor": rule.actor,
        "source": rule.source,
        "created_at": super::views::iso(rule.created_at),
    })
}

/// A cell in the same shape the config file accepts: `ignore`, `allow`, or a
/// list of `channel:id` principals.
fn waiver_json(waiver: &Waiver) -> Value {
    match waiver {
        Waiver::Nobody => json!("ignore"),
        Waiver::Everyone => json!("allow"),
        Waiver::Senders(senders) => json!(senders),
    }
}

#[derive(Debug, Deserialize)]
pub struct ClaimRequest {
    refs: Vec<String>,
    #[serde(default)]
    display_name: Option<String>,
    #[serde(default)]
    is_owner: bool,
}

#[derive(Debug, Deserialize)]
pub struct UnlinkRequest {
    #[serde(rename = "ref")]
    reference: String,
}

pub async fn persons(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let rows = state.db.list_persons().await.map_err(ApiError::internal)?;

    Ok(Json(json!({
        "total": rows.len(),
        "persons": rows.iter().map(person_json).collect::<Vec<_>>(),
    })))
}

pub async fn person_detail(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let db = &state.db;
    let Some(person) = db.person(&id).await.map_err(ApiError::internal)? else {
        return Err(ApiError::not_found(format!("person {id} not found")));
    };
    let refs = db.person_refs(&id).await.map_err(ApiError::internal)?;
    let chats = db.person_chats(&id).await.map_err(ApiError::internal)?;
    let actors: Vec<ActorRef> = refs
        .iter()
        .map(|reference| ActorRef::new(reference.clone()))
        .collect();
    let histories = db
        .name_histories(&actors, NAME_HISTORY_LIMIT)
        .await
        .map_err(ApiError::internal)?;
    let facts = db
        .person_facts_for(&id, DEFAULT_FACTS)
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "person": person_json(&PersonRow { person, refs: refs.clone() }),
        "identities": refs.iter().map(|reference| {
            let actor = ActorRef::new(reference.clone());
            json!({
                "ref": reference,
                "names": name_history_json(histories.get(&actor)),
            })
        }).collect::<Vec<_>>(),
        "chats": chats.iter().map(|chat| json!({
            "chat_id": chat.chat_id,
            "channel": chat.channel,
            "chat_type": chat.chat_type,
            "platform_id": chat.platform_id,
            "alias": chat.alias,
            "last_seen": super::views::iso(chat.last_seen),
        })).collect::<Vec<_>>(),
        "facts": facts.iter().map(fact_json).collect::<Vec<_>>(),
    })))
}

/// A segment as the memory page reads it: the digest expanded, plus the raw
/// error text for a failed attempt so the page can explain the retry.
fn segment_json(segment: &Segment) -> Value {
    let digest = crate::memory::digest_of(segment);
    json!({
        "id": segment.id,
        "handle": segment.handle(),
        "scope": segment.scope,
        "event_lo": segment.event_lo,
        "event_hi": segment.event_hi,
        "status": segment.status,
        "model": segment.model,
        "prompt_ver": segment.prompt_ver,
        "created_at": super::views::iso(segment.created_at),
        "summary": digest.summary,
        "decisions": digest.decisions,
        "open_loops": digest.open_loops,
        "people": digest.people.iter().map(|person| json!({
            "actor": person.actor,
            "fact": person.fact,
        })).collect::<Vec<_>>(),
        "cues": digest.cues,
        "error": (segment.status == STATUS_FAILED).then(|| segment.digest.clone()),
    })
}

fn stored_event_json(stored: &StoredEvent) -> Value {
    let mut view = json!({
        "id": stored.id.0,
        "sender": "",
        "name": Value::Null,
        "text": crate::projection::event_text(&stored.event),
        "at": Value::Null,
    });
    if let EventOrigin::Platform(platform) = &stored.event.origin {
        view["sender"] = json!(platform.envelope.sender.as_str());
        view["name"] = json!(platform.envelope.sender_name);
        view["at"] = json!(super::views::iso(platform.envelope.date.as_millis()));
    }
    view
}

fn fact_json(row: &crate::database::memory::PersonFactRecord) -> Value {
    json!({
        "actor_ref": row.actor_ref,
        "fact": row.fact,
        "segment_id": row.segment_id,
        "updated_at": super::views::iso(row.updated_at),
    })
}

pub async fn memory_scopes(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let rows = state.db.memory_scopes().await.map_err(ApiError::internal)?;

    Ok(Json(json!({
        "total": rows.len(),
        "scopes": rows.iter().map(|row| json!({
            "scope": row.scope,
            "last_event_id": row.last_event_id,
            "last_distilled_at": (row.last_distilled_at > 0)
                .then(|| super::views::iso(row.last_distilled_at)),
            "pending": row.pending,
            "segments": row.segments,
            "ok": row.ok,
            "failed": row.failed,
            "last_segment_at": row.last_segment_at.map(super::views::iso),
        })).collect::<Vec<_>>(),
    })))
}

#[derive(Debug, Deserialize)]
pub struct MemorySegmentsQuery {
    scope: String,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    offset: Option<usize>,
}

pub async fn memory_segments(
    State(state): State<AppState>,
    Query(params): Query<MemorySegmentsQuery>,
) -> Result<Json<Value>, ApiError> {
    let limit = params
        .limit
        .unwrap_or(DEFAULT_SEGMENTS)
        .clamp(1, MAX_SEGMENTS);
    let offset = params.offset.unwrap_or(0);
    let db = &state.db;
    let total = db
        .segment_count(&params.scope)
        .await
        .map_err(ApiError::internal)?;
    let rows = db
        .segments_of_scope(&params.scope, limit, offset)
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "scope": params.scope,
        "total": total,
        "limit": limit,
        "offset": offset,
        "segments": rows.iter().map(segment_json).collect::<Vec<_>>(),
    })))
}

pub async fn memory_segment(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<Value>, ApiError> {
    let db = &state.db;
    let Some(segment) = db.segment(id).await.map_err(ApiError::internal)? else {
        return Err(ApiError::not_found(format!("segment s{id} not found")));
    };
    let events = db
        .events_in_scope(
            &segment.scope,
            segment.event_lo,
            segment.event_hi,
            SEGMENT_EVENTS,
        )
        .await
        .map_err(ApiError::internal)?;
    let facts = db
        .facts_of_segment(segment.id)
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "segment": segment_json(&segment),
        "events": events.iter().map(stored_event_json).collect::<Vec<_>>(),
        "facts": facts.iter().map(fact_json).collect::<Vec<_>>(),
    })))
}

pub async fn claim_person(
    State(state): State<AppState>,
    Json(body): Json<ClaimRequest>,
) -> Result<Json<Value>, ApiError> {
    if body.refs.is_empty() {
        return Err(ApiError::bad_request("a claim needs at least one ref"));
    }

    let refs: Vec<ActorRef> = body
        .refs
        .iter()
        .map(|reference| ActorRef::new(reference.clone()))
        .collect();
    let id = state
        .db
        .claim(&refs, body.display_name, body.is_owner)
        .await
        .map_err(ApiError::internal)?;
    let person = state
        .db
        .person(&id)
        .await
        .map_err(ApiError::internal)?
        .ok_or_else(|| ApiError::not_found(format!("person {id} not found")))?;
    // A claim changes who the peer of their private chats is, so those chats
    // have to move to their new scope now rather than at their next message.
    // Merge may have folded several persons into this one: resync every ref the
    // surviving person now owns, not only the refs named in this request.
    let refs = state
        .db
        .person_refs(&id)
        .await
        .map_err(ApiError::internal)?;
    let all: Vec<ActorRef> = refs
        .iter()
        .map(|reference| ActorRef::new(reference.clone()))
        .collect();
    let merged = state
        .db
        .resync_chats_of(&all)
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "person": person_json(&PersonRow { person, refs }),
        "merged": {
            "chats": merged.chats,
            "events": merged.events,
            "segments": merged.segments,
        },
    })))
}

pub async fn unlink_person(
    State(state): State<AppState>,
    Json(body): Json<UnlinkRequest>,
) -> Result<Json<Value>, ApiError> {
    let removed = state
        .db
        .unclaim(&ActorRef::new(body.reference.clone()))
        .await
        .map_err(ApiError::internal)?;
    if !removed {
        return Err(ApiError::not_found(format!(
            "ref {} is not linked to a person",
            body.reference
        )));
    }
    // Undo the routing half of the claim: the chat derives to its own scope
    // again, so new events stop sharing. The rows a merge already re-labelled
    // stay where they are (same rule as removing a scope alias).
    let merged = state
        .db
        .resync_chats_of(&[ActorRef::new(body.reference.clone())])
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "removed": true,
        "ref": body.reference,
        "split": {
            "chats": merged.chats,
            "events": merged.events,
            "segments": merged.segments,
        },
    })))
}

pub async fn unclaimed_identities(
    State(state): State<AppState>,
    Query(params): Query<PageParams>,
) -> Result<Json<Value>, ApiError> {
    let rows = state
        .db
        .unclaimed_refs(clamp_limit(params.limit))
        .await
        .map_err(ApiError::internal)?;
    let refs: Vec<ActorRef> = rows
        .iter()
        .map(|row| ActorRef::new(row.reference.clone()))
        .collect();
    let histories = state
        .db
        .name_histories(&refs, NAME_HISTORY_LIMIT)
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "total": rows.len(),
        "identities": rows.iter().map(|row| {
            let reference = ActorRef::new(row.reference.clone());
            json!({
                "ref": row.reference,
                "name": row.name,
                "names": name_history_json(histories.get(&reference)),
                "chats": row.chats,
                "last_seen": super::views::iso(row.last_seen),
            })
        }).collect::<Vec<_>>(),
    })))
}

/// The names a ref was seen under, newest sighting first.
fn name_history_json(history: Option<&Vec<crate::database::identities::NameRecord>>) -> Value {
    match history {
        None => json!([]),
        Some(records) => json!(
            records
                .iter()
                .map(|record| json!({
                    "name": record.name,
                    "first_seen": super::views::iso(record.first_seen),
                    "last_seen": super::views::iso(record.last_seen),
                }))
                .collect::<Vec<_>>()
        ),
    }
}

fn person_json(row: &PersonRow) -> Value {
    json!({
        "id": row.person.id,
        "display_name": row.person.display_name,
        "is_owner": row.person.is_owner,
        "is_bot": row.person.is_bot,
        "refs": row.refs,
        "created_at": super::views::iso(row.person.created_at),
        "updated_at": super::views::iso(row.person.updated_at),
    })
}

pub async fn threads(
    State(state): State<AppState>,
    Query(params): Query<PageParams>,
) -> Result<Json<Value>, ApiError> {
    let (total, rows) = state
        .db
        .list_threads(clamp_limit(params.limit))
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "total": total,
        "threads": rows.iter().map(thread_view).collect::<Vec<_>>(),
    })))
}

pub async fn thread_detail(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let db = &state.db;
    let Some(thread) = db.thread_row(&id).await.map_err(ApiError::internal)? else {
        return Err(ApiError::not_found(format!("thread {id} not found")));
    };
    let (_, events) = db
        .list_events(EventQuery {
            route: None,
            thread: Some(id.clone()),
            channel: None,
            limit: MAX_LIMIT,
            offset: 0,
        })
        .await
        .map_err(ApiError::internal)?;
    let (_, workers) = db
        .list_workers(None, Some(id.clone()), MAX_LIMIT)
        .await
        .map_err(ApiError::internal)?;
    let (_, reports) = db
        .list_reports(Some(id.clone()), MAX_LIMIT)
        .await
        .map_err(ApiError::internal)?;
    let decisions = db
        .reply_decisions(Some(&id), None, 20)
        .await
        .map_err(ApiError::internal)?;
    let evaluations = db
        .reply_evaluations(Some(&id), 20)
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "thread": thread_view(&thread),
        "events": events.iter().map(event_view).collect::<Vec<_>>(),
        "workers": workers.iter().map(worker_view).collect::<Vec<_>>(),
        "reports": reports.iter().map(report_view).collect::<Vec<_>>(),
        "reply_decisions": decisions.iter().map(decision_view).collect::<Vec<_>>(),
        "reply_evaluations": evaluations.iter().map(evaluation_view).collect::<Vec<_>>(),
    })))
}

pub async fn sessions(
    State(state): State<AppState>,
    Query(params): Query<PageParams>,
) -> Result<Json<Value>, ApiError> {
    let limit = clamp_limit(params.limit);
    let mut keys: BTreeSet<String> = state
        .db
        .session_keys()
        .await
        .map_err(ApiError::internal)?
        .into_iter()
        .collect();
    for scope in state
        .db
        .ticket_router_scopes_all()
        .await
        .map_err(ApiError::internal)?
    {
        keys.insert(
            crate::ticket::ticket_router_session_key(&scope)
                .as_str()
                .to_string(),
        );
    }

    let mut views = Vec::new();
    for key in &keys {
        if let Some(view) = session_view(&state, key).await? {
            views.push(view);
        }
    }
    views.sort_by(|a, b| b.last_active_at.cmp(&a.last_active_at));

    Ok(Json(json!({
        "total": views.len(),
        "sessions": views.into_iter().take(limit).collect::<Vec<_>>(),
    })))
}

pub async fn session_detail(
    State(state): State<AppState>,
    Path(key): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let session = session_view(&state, &key)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("session {key} not found")))?;

    let turns = session_turns(&state.db, &session.key).await?;
    Ok(Json(json!({ "session": session, "turns": turns })))
}

pub async fn trajectory(
    State(state): State<AppState>,
    Path((key, idx)): Path<(String, i64)>,
) -> Result<Json<Value>, ApiError> {
    let db = &state.db;
    if session_view(&state, &key).await?.is_none() {
        return Err(ApiError::not_found(format!("session {key} not found")));
    }
    let session_key = SessionKey::from(key.as_str());

    let Some(row) = db
        .turn_trace(&session_key, idx)
        .await
        .map_err(ApiError::internal)?
    else {
        return Ok(Json(json!({
            "session_key": key,
            "turn_idx": idx,
            "partial": true,
            "partial_reason": "no prompt snapshot for this turn (it predates tracing)",
            "assembled": { "system": "", "carrier": "", "tools": [], "messages": [] },
            "calls": [],
        })));
    };

    let tools: Vec<Value> =
        serde_json::from_str(row.tools_json.as_deref().unwrap_or_default()).unwrap_or_default();
    let assembled: Vec<genai::chat::ChatMessage> =
        serde_json::from_str(row.assembled_json.as_deref().unwrap_or_default()).unwrap_or_default();
    let calls: Vec<crate::session::trace::CallTrace> =
        serde_json::from_str(row.calls_json.as_deref().unwrap_or_default()).unwrap_or_default();

    Ok(Json(json!({
        "session_key": key,
        "turn_idx": idx,
        "partial": false,
        "partial_reason": null,
        "assembled": {
            "system": row.system.unwrap_or_default(),
            "carrier": row.carrier.unwrap_or_default(),
            "tools": tools.iter().map(tool_view).collect::<Vec<_>>(),
            "messages": assembled.iter().map(message_view).collect::<Vec<_>>(),
        },
        "calls": calls.iter().map(call_view).collect::<Vec<_>>(),
    })))
}

#[derive(Debug, Deserialize)]
pub struct WorkerParams {
    status: Option<String>,
    thread_id: Option<String>,
    limit: Option<usize>,
}

pub async fn workers(
    State(state): State<AppState>,
    Query(params): Query<WorkerParams>,
) -> Result<Json<Value>, ApiError> {
    let (total, rows) = state
        .db
        .list_workers(params.status, params.thread_id, clamp_limit(params.limit))
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "total": total,
        "workers": rows.iter().map(worker_view).collect::<Vec<_>>(),
    })))
}

#[derive(Debug, Deserialize)]
pub struct CronParams {
    scope: Option<String>,
    limit: Option<usize>,
}

/// Every scheduled job, disabled ones included: the webui answers "what is set
/// to run", which is not the same question the ticker asks.
pub async fn crons(
    State(state): State<AppState>,
    Query(params): Query<CronParams>,
) -> Result<Json<Value>, ApiError> {
    let rows = state
        .db
        .list_crons(params.scope, clamp_limit(params.limit))
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "total": rows.len(),
        "crons": rows.iter().map(cron_view).collect::<Vec<_>>(),
    })))
}

/// The runs of one job, newest first, so a bad firing is visible without ssh.
pub async fn cron_runs(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(params): Query<JobParams>,
) -> Result<Json<Value>, ApiError> {
    if state
        .db
        .cron_job(&id)
        .await
        .map_err(ApiError::internal)?
        .is_none()
    {
        return Err(ApiError::not_found(format!("no such cron job: {id}")));
    }
    let rows = state
        .db
        .cron_runs(&id, clamp_limit(params.limit))
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "total": rows.len(),
        "runs": rows.iter().map(cron_run_view).collect::<Vec<_>>(),
    })))
}

#[derive(Debug, Deserialize)]
pub struct JobParams {
    limit: Option<usize>,
}

pub async fn jobs(
    State(state): State<AppState>,
    Query(params): Query<JobParams>,
) -> Result<Json<Value>, ApiError> {
    let rows = state
        .db
        .all_jobs(clamp_limit(params.limit))
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "total": rows.len(),
        "jobs": rows.iter().map(job_view).collect::<Vec<_>>(),
    })))
}

pub async fn reports(
    State(state): State<AppState>,
    Query(params): Query<ThreadParams>,
) -> Result<Json<Value>, ApiError> {
    let (total, rows) = state
        .db
        .list_reports(params.thread_id, clamp_limit(params.limit))
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "total": total,
        "reports": rows.iter().map(report_view).collect::<Vec<_>>(),
    })))
}

#[derive(Debug, Deserialize)]
pub struct ThreadParams {
    thread_id: Option<String>,
    limit: Option<usize>,
}

/// Build the session list/detail record. None means the key is unknown to the db
/// and is neither the router nor a worker session.
async fn session_view(state: &AppState, key: &str) -> Result<Option<SessionView>, ApiError> {
    let db = &state.db;
    let session_key = SessionKey::from(key);
    let ticket_router_scope = crate::ticket::ticket_router_scope(key);
    let ticket_worker = db
        .ticket_worker_by_session(key)
        .await
        .map_err(ApiError::internal)?;
    let legacy_worker = db
        .worker_by_session(&session_key)
        .await
        .map_err(ApiError::internal)?;
    let is_legacy_router = crate::router::is_router_key(key);
    let stats = db
        .session_stats(&session_key)
        .await
        .map_err(ApiError::internal)?;

    let known = ticket_router_scope.is_some()
        || ticket_worker.is_some()
        || is_legacy_router
        || legacy_worker.is_some()
        || stats.turn_count > 0;
    if !known {
        return Ok(None);
    }

    let (kind, label, thread_id, role, mode, template) = if let Some(scope) = ticket_router_scope {
        (
            "router".to_string(),
            format!("Ticket Router · {scope}"),
            None,
            "owner".to_string(),
            "chat".to_string(),
            "ticket_router.j2".to_string(),
        )
    } else if let Some(worker) = &ticket_worker {
        (
            worker.kind.as_str().to_string(),
            if worker.name.trim().is_empty() {
                worker.id.clone()
            } else {
                worker.name.clone()
            },
            None,
            worker.role.clone(),
            "chat".to_string(),
            "worker_task.j2".to_string(),
        )
    } else if is_legacy_router {
        (
            "router".to_string(),
            "Router".to_string(),
            None,
            "owner".to_string(),
            "chat".to_string(),
            "router.j2".to_string(),
        )
    } else if let Some(worker) = &legacy_worker {
        (
            worker.kind.clone(),
            if worker.name.trim().is_empty() {
                clip(&worker.brief, 60)
            } else {
                worker.name.clone()
            },
            Some(worker.thread_id.clone()),
            worker.role.clone(),
            "ops".to_string(),
            format!("worker_{}.j2", worker.kind),
        )
    } else {
        let label = session_key
            .parse()
            .map(|target| target.target_id().to_owned())
            .unwrap_or_else(|| key.to_string());
        (
            "platform".to_string(),
            label,
            None,
            "member".to_string(),
            "chat".to_string(),
            String::new(),
        )
    };

    let usage = db
        .session_usage(&session_key)
        .await
        .map_err(ApiError::internal)?;
    let status = if let Some(worker) = &ticket_worker {
        match worker.lifecycle.as_str() {
            "active" => "live",
            "closed" => "closed",
            _ => "idle",
        }
    } else if ticket_router_scope.is_some() {
        if recently_active(stats.last_active) {
            "live"
        } else {
            "idle"
        }
    } else {
        match &legacy_worker {
            Some(worker) if worker.status == "running" => "live",
            Some(_) => "idle",
            None if recently_active(stats.last_active) => "live",
            None => "idle",
        }
    };

    let last_active = stats
        .last_active
        .or_else(|| ticket_worker.as_ref().map(|worker| worker.last_active_at));

    Ok(Some(SessionView {
        key: key.to_string(),
        kind,
        label,
        thread_id,
        role,
        mode,
        template,
        turn_count: stats.turn_count,
        last_active_at: last_active.map(super::views::iso),
        status: status.to_string(),
        usage: UsageView::from_totals(usage),
    }))
}

async fn session_turns(db: &Arc<Database>, key: &str) -> Result<Vec<TurnView>, ApiError> {
    let session_key = SessionKey::from(key);
    let traces = db
        .list_turn_traces(&session_key)
        .await
        .map_err(ApiError::internal)?;
    let calls = db
        .session_calls(&session_key)
        .await
        .map_err(ApiError::internal)?;

    if traces.is_empty() {
        let history = db
            .load_history(&session_key)
            .await
            .map_err(ApiError::internal)?;
        let stats = db
            .session_stats(&session_key)
            .await
            .map_err(ApiError::internal)?;
        return Ok(history
            .turns
            .iter()
            .enumerate()
            .map(|(idx, turn)| TurnView {
                turn_idx: idx as i64,
                status: match turn.status() {
                    TurnStatus::Failed(_) => "failed",
                    _ => "complete",
                }
                .to_string(),
                started_at: stats.last_active.map(super::views::iso).unwrap_or_default(),
                duration_ms: 0,
                source_event_id: turn
                    .steps()
                    .iter()
                    .find_map(|step| step.source_event_id())
                    .map(|id| id.0 as i64),
                input_preview: turn
                    .steps()
                    .iter()
                    .find(|step| matches!(step.data().role, genai::chat::ChatRole::User))
                    .map(|step| clip(&step.data().content.texts().join("\n"), 120))
                    .unwrap_or_default(),
                step_count: turn.steps().len() as i64,
                usage: UsageView::default(),
            })
            .collect());
    }

    let mut usage_by_turn: std::collections::BTreeMap<i64, UsageView> = Default::default();
    for (turn, group) in &group_calls(&calls) {
        let mut usage = UsageView::default();
        for call in group {
            usage.prompt_tokens += call.prompt_tokens;
            usage.completion_tokens += call.completion_tokens;
            usage.cached_tokens += call.cached_tokens;
            usage.reasoning_tokens += call.reasoning_tokens;
        }
        usage_by_turn.insert(*turn, usage);
    }

    Ok(traces
        .iter()
        .map(|row| TurnView {
            turn_idx: row.turn_idx,
            status: row.status.clone(),
            started_at: super::views::iso(row.started_at),
            duration_ms: row.duration_ms,
            source_event_id: row.source_event_id,
            input_preview: row.input_preview.clone(),
            step_count: row.step_count,
            usage: usage_by_turn
                .get(&row.turn_idx)
                .copied()
                .unwrap_or_default(),
        })
        .collect())
}

fn group_calls(calls: &[CallMetricRow]) -> Vec<(i64, Vec<&CallMetricRow>)> {
    let mut groups: Vec<(i64, Vec<&CallMetricRow>)> = Vec::new();
    for call in calls {
        match groups.last_mut() {
            Some((turn, group)) if *turn == call.turn_idx => group.push(call),
            _ => groups.push((call.turn_idx, vec![call])),
        }
    }
    groups
}

fn recently_active(last: Option<i64>) -> bool {
    let Some(last) = last else { return false };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or_default();
    now - last <= 120_000
}

fn clamp_limit(limit: Option<usize>) -> usize {
    limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT)
}

fn decision_view(row: &crate::database::decisions::ReplyDecision) -> Value {
    json!({
        "id": row.id,
        "event_id": row.event_id,
        "thread_id": row.thread_id,
        "cause": row.cause,
        "outcome": row.outcome,
        "notify": row.notify,
        "confidence": row.confidence,
        "reason": clip(&row.reason, 500),
        "at": super::views::iso(row.created_at),
    })
}

fn evaluation_view(row: &crate::database::replies::ReplyEvaluation) -> Value {
    json!({
        "id": row.id,
        "thread_id": row.thread_id,
        "reply": clip(&row.reply, 1000),
        "score": row.score,
        "reason": clip(&row.reason, 500),
        "at": super::views::iso(row.created_at),
    })
}

fn clip(text: &str, max: usize) -> String {
    let mut out: String = text.chars().take(max).collect();
    if text.chars().count() > max {
        out.push('…');
    }
    out
}
