//! Read-only queries for the Ticket console.
//!
//! The console answers a different question than the legacy pages: how one
//! Conversation's messages became Router decisions and Tickets. These queries
//! only read the new tables; the old `events` / `legacy_threads` views stay
//! available for diagnostics.

use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};

use crate::database::Database;
use crate::database::ticket_threads::{load_conversation, load_participations};
use crate::ticket::{Conversation, ThreadParticipation};

#[derive(Debug, Clone)]
pub struct TicketConversationRow {
    pub id: String,
    pub source: String,
    pub account: String,
    pub external_id: String,
    pub kind: String,
    pub scope: String,
    pub created_at: i64,
    pub meta: String,
    pub thread_count: i64,
    pub trigger_count: i64,
    pub ticket_count: i64,
    pub open_ticket_count: i64,
    pub pending_count: i64,
    pub last_at: Option<i64>,
    pub last_text: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TicketThreadRow {
    pub id: String,
    pub conversation_id: String,
    pub kind: String,
    pub title: Option<String>,
    pub root_trigger_id: Option<String>,
    pub external_id: Option<String>,
    pub created_at: i64,
    pub last_at: i64,
    pub trigger_count: i64,
}

/// A Thread joined with the Conversation that anchors it, for the Threads list.
#[derive(Debug, Clone)]
pub struct TicketThreadListRow {
    pub id: String,
    pub conversation_id: String,
    pub source: String,
    pub external_id: String,
    pub conversation_kind: String,
    pub scope: String,
    pub kind: String,
    pub title: Option<String>,
    pub root_trigger_id: Option<String>,
    pub created_at: i64,
    pub last_at: i64,
    pub trigger_count: i64,
    pub ticket_count: i64,
    pub open_ticket_count: i64,
    pub pending_count: i64,
    pub last_text: Option<String>,
    /// How much the bot has said here in the last day, and how much came back.
    pub participation: ThreadParticipation,
}

#[derive(Debug, Clone)]
pub struct TicketTriggerRow {
    pub id: String,
    pub conversation_id: String,
    pub scope: String,
    pub thread_id: Option<String>,
    pub source: String,
    pub kind: String,
    pub actor_id: Option<String>,
    pub human: bool,
    pub addressed: bool,
    pub reply_to: Option<String>,
    pub quote_of: Option<String>,
    pub at: i64,
    pub text: Option<String>,
    pub pending: bool,
}

#[derive(Debug, Clone)]
pub struct TicketLinkRow {
    pub trigger_id: String,
    pub ticket_id: String,
    pub title: String,
    pub state: String,
}

/// Which slice of a Conversation's Triggers to read.
///
/// A busy group chat can hold tens of thousands of Triggers, so the console
/// never reads a whole conversation: it reads the newest page and walks
/// backwards with `before`.
#[derive(Debug, Clone, Default)]
pub struct TriggerQuery {
    /// Inclusive lower bound on `at` (epoch milliseconds).
    pub since: Option<i64>,
    /// Inclusive upper bound on `at` (epoch milliseconds).
    pub until: Option<i64>,
    pub thread: Option<String>,
    /// Exclusive cursor: an id; only Triggers strictly older than it.
    pub before: Option<String>,
    pub limit: usize,
}

impl TriggerQuery {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            ..Self::default()
        }
    }
}

/// What a Conversation holds overall, independent of the page that was read.
#[derive(Debug, Clone, Default)]
pub struct TriggerTally {
    pub total: i64,
    pub pending: i64,
    pub last_at: Option<i64>,
    pub last_text: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TriggerPage {
    /// Oldest first, so callers can render them in arrival order.
    pub rows: Vec<TicketTriggerRow>,
    pub tally: TriggerTally,
    /// True when Triggers older than `rows[0]` still exist.
    pub has_more: bool,
}

#[derive(Debug, Clone)]
pub struct TicketReportRow {
    pub id: String,
    pub ticket_id: String,
    pub ticket_title: String,
    pub assignment_id: String,
    pub worker_id: Option<String>,
    pub worker_name: Option<String>,
    pub state: String,
    pub summary: String,
    pub question: Option<String>,
    pub answers: Option<String>,
    pub at: i64,
    pub relayed_at: Option<i64>,
    pub user_message_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TicketAssignmentRow {
    pub id: String,
    pub ticket_id: String,
    pub worker_id: String,
    pub worker_name: String,
    pub worker_session_key: String,
    pub worker_lifecycle: String,
    pub state: String,
    pub created_at: i64,
    pub started_at: Option<i64>,
    pub ended_at: Option<i64>,
    pub ended_reason: Option<String>,
    pub idle_at: Option<i64>,
}

/// A Worker joined with its current Assignment and the Ticket that Assignment
/// serves. The Worker list is about execution identities, not Tickets.
#[derive(Debug, Clone)]
pub struct TicketWorkerRow {
    pub id: String,
    pub scope: String,
    pub kind: String,
    pub role: String,
    pub name: String,
    pub session_key: String,
    pub lifecycle: String,
    pub created_at: i64,
    pub last_active_at: i64,
    pub dormant_at: Option<i64>,
    pub closed_at: Option<i64>,
    pub resume_count: i64,
    pub active_assignment_id: Option<String>,
    pub active_ticket_id: Option<String>,
    pub active_ticket_title: Option<String>,
    pub active_assignment_state: Option<String>,
    pub active_started_at: Option<i64>,
    pub active_idle_at: Option<i64>,
    pub assignment_count: i64,
    pub report_count: i64,
    pub last_report_at: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct TicketListRow {
    pub id: String,
    pub title: String,
    pub kind: String,
    pub scope: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub ended_at: Option<i64>,
    pub outcome: Option<String>,
    pub end_reason: Option<String>,
    pub origin_conversation_id: Option<String>,
    pub origin_source: Option<String>,
    pub origin_external_id: Option<String>,
    pub assignment_id: Option<String>,
    pub assignment_state: Option<String>,
    pub worker_id: Option<String>,
    pub worker_name: Option<String>,
    pub worker_session_key: Option<String>,
    pub report_count: i64,
    pub unrelayed_reports: i64,
    pub last_report_at: Option<i64>,
    pub subscription_count: i64,
}

#[derive(Debug, Clone)]
pub struct TicketRouterScopeRow {
    pub scope: String,
    pub events: i64,
    pub reports: i64,
    pub oldest_at: i64,
}

#[derive(Debug, Clone)]
pub struct TicketInputRow {
    pub id: String,
    pub ticket_id: String,
    pub kind: String,
    pub trigger_id: Option<String>,
    pub body: String,
    pub at: i64,
    pub read_at: Option<i64>,
    pub delivered_to: Option<String>,
    pub delivered_at: Option<i64>,
}

#[derive(Debug, Clone, Copy)]
pub struct TicketConsoleCounts {
    pub conversations: i64,
    pub open_tickets: i64,
    pub pending_events: i64,
    pub pending_reports: i64,
    pub running_assignments: i64,
    pub active_workers: i64,
}

const CONVERSATION_SELECT: &str = "
    SELECT c.id, c.source, c.account, c.external_id, c.kind, c.scope, c.created_at, c.meta,
           (SELECT COUNT(*) FROM threads t WHERE t.conversation_id = c.id),
           (SELECT COUNT(*) FROM triggers tr WHERE tr.conversation_id = c.id),
           (SELECT COUNT(DISTINCT t.id) FROM tickets t
              JOIN ticket_targets tt ON tt.ticket_id = t.id
             WHERE tt.conversation_id = c.id),
           (SELECT COUNT(DISTINCT t.id) FROM tickets t
              JOIN ticket_targets tt ON tt.ticket_id = t.id
             WHERE tt.conversation_id = c.id AND t.ended_at IS NULL),
           (SELECT COUNT(*) FROM triggers tr
             WHERE tr.conversation_id = c.id
               AND EXISTS (SELECT 1 FROM router_pending rp
                            WHERE rp.scope = tr.scope AND rp.kind = 'event'
                              AND rp.item_id = tr.id)),
           (SELECT MAX(at) FROM triggers WHERE conversation_id = c.id),
           (SELECT text FROM triggers WHERE conversation_id = c.id
             ORDER BY at DESC, id DESC LIMIT 1)
      FROM conversations c
";

const TICKET_SELECT: &str = "
    SELECT t.id, t.title, t.kind, t.scope, t.created_at, t.updated_at,
           t.ended_at, t.outcome, t.end_reason,
           tt.conversation_id, c.source, c.external_id,
           a.id, a.state, w.id, w.name, w.session_key,
           (SELECT COUNT(*) FROM reports r WHERE r.ticket_id = t.id),
           (SELECT COUNT(*) FROM reports r WHERE r.ticket_id = t.id AND r.relayed_at IS NULL),
           (SELECT MAX(at) FROM reports WHERE ticket_id = t.id),
           (SELECT COUNT(*) FROM subscriptions s WHERE s.ticket_id = t.id)
      FROM tickets t
      LEFT JOIN ticket_targets tt ON tt.ticket_id = t.id AND tt.is_origin = 1
      LEFT JOIN conversations c ON c.id = tt.conversation_id
      LEFT JOIN assignments a ON a.ticket_id = t.id AND a.state IN ('pending', 'running')
      LEFT JOIN workers w ON w.id = a.worker_id
";

fn conversation_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TicketConversationRow> {
    Ok(TicketConversationRow {
        id: row.get(0)?,
        source: row.get(1)?,
        account: row.get(2)?,
        external_id: row.get(3)?,
        kind: row.get(4)?,
        scope: row.get(5)?,
        created_at: row.get(6)?,
        meta: row.get(7)?,
        thread_count: row.get(8)?,
        trigger_count: row.get(9)?,
        ticket_count: row.get(10)?,
        open_ticket_count: row.get(11)?,
        pending_count: row.get(12)?,
        last_at: row.get(13)?,
        last_text: row.get(14)?,
    })
}

fn ticket_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TicketListRow> {
    Ok(TicketListRow {
        id: row.get(0)?,
        title: row.get(1)?,
        kind: row.get(2)?,
        scope: row.get(3)?,
        created_at: row.get(4)?,
        updated_at: row.get(5)?,
        ended_at: row.get(6)?,
        outcome: row.get(7)?,
        end_reason: row.get(8)?,
        origin_conversation_id: row.get(9)?,
        origin_source: row.get(10)?,
        origin_external_id: row.get(11)?,
        assignment_id: row.get(12)?,
        assignment_state: row.get(13)?,
        worker_id: row.get(14)?,
        worker_name: row.get(15)?,
        worker_session_key: row.get(16)?,
        report_count: row.get(17)?,
        unrelayed_reports: row.get(18)?,
        last_report_at: row.get(19)?,
        subscription_count: row.get(20)?,
    })
}

impl Database {
    pub async fn ticket_conversations(&self, limit: usize) -> Result<Vec<TicketConversationRow>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        self.read(move |conn| {
            let sql = format!(
                "{CONVERSATION_SELECT} ORDER BY COALESCE(
                 (SELECT MAX(at) FROM triggers WHERE conversation_id = c.id), c.created_at) DESC, c.id LIMIT ?1"
            );
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map([limit], conversation_row)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Threads for the console, newest activity first. `kind` and `scope` are
    /// filtered in SQL: they used to be applied after the newest 500 rows were
    /// loaded, so a scope whose Threads had fallen past that window looked empty.
    pub async fn ticket_threads(
        &self,
        limit: usize,
        kind: Option<&str>,
        scope: Option<&str>,
        now: i64,
    ) -> Result<Vec<TicketThreadListRow>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let kind = kind.map(str::to_string);
        let scope = scope.map(str::to_string);
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT th.id, th.conversation_id, c.source, c.external_id, c.kind, c.scope,
                        th.kind, th.title, th.root_trigger_id, th.created_at,
                        COALESCE((SELECT MAX(at) FROM triggers tr WHERE tr.thread_id = th.id), th.last_at),
                        (SELECT COUNT(*) FROM triggers tr WHERE tr.thread_id = th.id),
                        (SELECT COUNT(DISTINCT s.ticket_id) FROM subscriptions s WHERE s.thread_id = th.id),
                        (SELECT COUNT(DISTINCT s.ticket_id) FROM subscriptions s
                           JOIN tickets tk ON tk.id = s.ticket_id
                          WHERE s.thread_id = th.id AND tk.ended_at IS NULL),
                        (SELECT COUNT(*) FROM triggers tr
                          WHERE tr.thread_id = th.id
                            AND EXISTS (SELECT 1 FROM router_pending rp
                                         WHERE rp.scope = tr.scope AND rp.kind = 'event'
                                           AND rp.item_id = tr.id)),
                        (SELECT text FROM triggers tr
                          WHERE tr.thread_id = th.id ORDER BY tr.at DESC, tr.id DESC LIMIT 1)
                   FROM threads th
                   JOIN conversations c ON c.id = th.conversation_id
                  WHERE (?2 IS NULL OR th.kind = ?2)
                    AND (?3 IS NULL OR c.scope = ?3)
                  ORDER BY COALESCE((SELECT MAX(at) FROM triggers tr WHERE tr.thread_id = th.id), th.last_at) DESC, th.id LIMIT ?1",
            )?;
            let rows = stmt.query_map(params![limit, kind, scope], |row| {
                Ok(TicketThreadListRow {
                    id: row.get(0)?,
                    conversation_id: row.get(1)?,
                    source: row.get(2)?,
                    external_id: row.get(3)?,
                    conversation_kind: row.get(4)?,
                    scope: row.get(5)?,
                    kind: row.get(6)?,
                    title: row.get(7)?,
                    root_trigger_id: row.get(8)?,
                    created_at: row.get(9)?,
                    last_at: row.get(10)?,
                    trigger_count: row.get(11)?,
                    ticket_count: row.get(12)?,
                    open_ticket_count: row.get(13)?,
                    pending_count: row.get(14)?,
                    last_text: row.get(15)?,
                    participation: ThreadParticipation::default(),
                })
            })?;
            let mut rows = rows.collect::<rusqlite::Result<Vec<_>>>()?;
            let ids = rows.iter().map(|row| row.id.clone()).collect::<Vec<_>>();
            let mut participation = load_participations(conn, &ids, now)?;
            for row in &mut rows {
                row.participation = participation.remove(&row.id).unwrap_or_default();
            }
            Ok(rows)
        })
        .await
    }

    pub async fn ticket_conversation(
        &self,
        id: &str,
        query: &TriggerQuery,
    ) -> Result<
        Option<(
            Conversation,
            Vec<TicketThreadRow>,
            TriggerPage,
            Vec<TicketLinkRow>,
        )>,
    > {
        let id = id.to_string();
        let query = query.clone();
        self.read(move |conn| {
            let Some(conversation) = load_conversation(conn, &id)? else {
                return Ok(None);
            };
            let threads = conversation_threads(conn, &id)?;
            let page = conversation_triggers(conn, &id, &query)?;
            let links = conversation_ticket_links(conn, &id)?;
            Ok(Some((conversation, threads, page, links)))
        })
        .await
    }

    pub async fn ticket_list(&self, limit: usize) -> Result<Vec<TicketListRow>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        self.read(move |conn| {
            let sql = format!("{TICKET_SELECT} ORDER BY t.updated_at DESC, t.id LIMIT ?1");
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map([limit], ticket_row)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn tickets_for_conversation(
        &self,
        conversation_id: &str,
        limit: usize,
    ) -> Result<Vec<TicketListRow>> {
        let conversation_id = conversation_id.to_string();
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        self.read(move |conn| {
            let sql = format!(
                "{TICKET_SELECT}
                 WHERE EXISTS (SELECT 1 FROM ticket_targets x
                                WHERE x.ticket_id = t.id AND x.conversation_id = ?1)
                 ORDER BY t.updated_at DESC, t.id LIMIT ?2"
            );
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(params![conversation_id, limit], ticket_row)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn ticket_reports_for_conversation(
        &self,
        conversation_id: &str,
        limit: usize,
    ) -> Result<Vec<TicketReportRow>> {
        let conversation_id = conversation_id.to_string();
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT r.id, r.ticket_id, t.title, r.assignment_id, w.id, w.name,
                        r.state, r.summary, r.question, r.answers, r.at,
                        r.relayed_at, r.user_message_id
                   FROM reports r
                   JOIN tickets t ON t.id = r.ticket_id
                   JOIN (SELECT DISTINCT ticket_id FROM ticket_targets WHERE conversation_id = ?1) x
                     ON x.ticket_id = r.ticket_id
                   LEFT JOIN assignments a ON a.id = r.assignment_id
                   LEFT JOIN workers w ON w.id = a.worker_id
                  ORDER BY r.at DESC, r.id DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![conversation_id, limit], |row| {
                Ok(TicketReportRow {
                    id: row.get(0)?,
                    ticket_id: row.get(1)?,
                    ticket_title: row.get(2)?,
                    assignment_id: row.get(3)?,
                    worker_id: row.get(4)?,
                    worker_name: row.get(5)?,
                    state: row.get(6)?,
                    summary: row.get(7)?,
                    question: row.get(8)?,
                    answers: row.get(9)?,
                    at: row.get(10)?,
                    relayed_at: row.get(11)?,
                    user_message_id: row.get(12)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn ticket_assignments(&self, ticket_id: &str) -> Result<Vec<TicketAssignmentRow>> {
        let ticket_id = ticket_id.to_string();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT a.id, a.ticket_id, a.worker_id, w.name, w.session_key, w.lifecycle,
                        a.state, a.created_at, a.started_at, a.ended_at, a.ended_reason, a.idle_at
                   FROM assignments a
                   JOIN workers w ON w.id = a.worker_id
                  WHERE a.ticket_id = ?1
                  ORDER BY a.created_at DESC, a.id DESC",
            )?;
            let rows = stmt.query_map([ticket_id], |row| {
                Ok(TicketAssignmentRow {
                    id: row.get(0)?,
                    ticket_id: row.get(1)?,
                    worker_id: row.get(2)?,
                    worker_name: row.get(3)?,
                    worker_session_key: row.get(4)?,
                    worker_lifecycle: row.get(5)?,
                    state: row.get(6)?,
                    created_at: row.get(7)?,
                    started_at: row.get(8)?,
                    ended_at: row.get(9)?,
                    ended_reason: row.get(10)?,
                    idle_at: row.get(11)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn ticket_reports(&self, ticket_id: &str) -> Result<Vec<TicketReportRow>> {
        let ticket_id = ticket_id.to_string();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT r.id, r.ticket_id, t.title, r.assignment_id, w.id, w.name,
                        r.state, r.summary, r.question, r.answers, r.at,
                        r.relayed_at, r.user_message_id
                   FROM reports r
                   JOIN tickets t ON t.id = r.ticket_id
                   LEFT JOIN assignments a ON a.id = r.assignment_id
                   LEFT JOIN workers w ON w.id = a.worker_id
                  WHERE r.ticket_id = ?1
                  ORDER BY r.at DESC, r.id DESC",
            )?;
            let rows = stmt.query_map([ticket_id], |row| {
                Ok(TicketReportRow {
                    id: row.get(0)?,
                    ticket_id: row.get(1)?,
                    ticket_title: row.get(2)?,
                    assignment_id: row.get(3)?,
                    worker_id: row.get(4)?,
                    worker_name: row.get(5)?,
                    state: row.get(6)?,
                    summary: row.get(7)?,
                    question: row.get(8)?,
                    answers: row.get(9)?,
                    at: row.get(10)?,
                    relayed_at: row.get(11)?,
                    user_message_id: row.get(12)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Every scope a Router session can exist for, including scopes whose
    /// queue is currently empty (they still have a trace to inspect).
    pub async fn ticket_router_scopes_all(&self) -> Result<Vec<String>> {
        self.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT scope FROM conversations
                 UNION SELECT scope FROM router_pending
                 UNION SELECT scope FROM route_decisions
                 ORDER BY scope",
            )?;
            let rows = stmt.query_map([], |row| row.get(0))?;
            Ok(rows.collect::<rusqlite::Result<Vec<String>>>()?)
        })
        .await
    }

    /// Workers with their current Assignment, newest activity first.
    pub async fn ticket_workers(
        &self,
        scope: Option<&str>,
        lifecycle: Option<&str>,
        limit: usize,
    ) -> Result<Vec<TicketWorkerRow>> {
        let scope = scope.map(str::to_owned);
        let lifecycle = lifecycle.map(str::to_owned);
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT w.id, w.scope, w.kind, w.role, w.name, w.session_key, w.lifecycle,
                        w.created_at, w.last_active_at, w.dormant_at, w.closed_at, w.resume_count,
                        a.id, a.ticket_id, t.title, a.state, a.started_at, a.idle_at,
                        (SELECT COUNT(*) FROM assignments ax WHERE ax.worker_id = w.id),
                        (SELECT COUNT(*) FROM reports r
                           JOIN assignments ax ON ax.id = r.assignment_id
                          WHERE ax.worker_id = w.id),
                        (SELECT MAX(r.at) FROM reports r
                           JOIN assignments ax ON ax.id = r.assignment_id
                          WHERE ax.worker_id = w.id)
                   FROM workers w
                   LEFT JOIN assignments a ON a.worker_id = w.id
                        AND a.state IN ('pending', 'running')
                   LEFT JOIN tickets t ON t.id = a.ticket_id
                  WHERE (?1 IS NULL OR w.scope = ?1)
                    AND (?2 IS NULL OR w.lifecycle = ?2)
                  ORDER BY w.last_active_at DESC, w.id LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![scope, lifecycle, limit], |row| {
                Ok(TicketWorkerRow {
                    id: row.get(0)?,
                    scope: row.get(1)?,
                    kind: row.get(2)?,
                    role: row.get(3)?,
                    name: row.get(4)?,
                    session_key: row.get(5)?,
                    lifecycle: row.get(6)?,
                    created_at: row.get(7)?,
                    last_active_at: row.get(8)?,
                    dormant_at: row.get(9)?,
                    closed_at: row.get(10)?,
                    resume_count: row.get(11)?,
                    active_assignment_id: row.get(12)?,
                    active_ticket_id: row.get(13)?,
                    active_ticket_title: row.get(14)?,
                    active_assignment_state: row.get(15)?,
                    active_started_at: row.get(16)?,
                    active_idle_at: row.get(17)?,
                    assignment_count: row.get(18)?,
                    report_count: row.get(19)?,
                    last_report_at: row.get(20)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn ticket_router_scopes(&self) -> Result<Vec<TicketRouterScopeRow>> {
        self.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT scope,
                        SUM(CASE WHEN kind = 'event' THEN 1 ELSE 0 END),
                        SUM(CASE WHEN kind = 'report' THEN 1 ELSE 0 END),
                        MIN(enqueued_at)
                   FROM router_pending GROUP BY scope ORDER BY MIN(enqueued_at), scope",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok(TicketRouterScopeRow {
                    scope: row.get(0)?,
                    events: row.get(1)?,
                    reports: row.get(2)?,
                    oldest_at: row.get(3)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn ticket_inputs(
        &self,
        ticket_id: &str,
        limit: usize,
    ) -> Result<Vec<TicketInputRow>> {
        Ok(self.ticket_inputs_page(ticket_id, 0, limit).await?.0)
    }

    /// One page of a Ticket's inputs, newest first. `has_more` means an older
    /// page exists; the Router's `read` tool exposes this as an opaque cursor.
    pub async fn ticket_inputs_page(
        &self,
        ticket_id: &str,
        offset: usize,
        limit: usize,
    ) -> Result<(Vec<TicketInputRow>, bool)> {
        let ticket_id = ticket_id.to_string();
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let fetch = limit.saturating_add(1);
        let offset = i64::try_from(offset).unwrap_or(i64::MAX);
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, ticket_id, kind, trigger_id, body, at, read_at, delivered_to, delivered_at
                   FROM ticket_inputs WHERE ticket_id = ?1
                  ORDER BY at DESC, id DESC LIMIT ?2 OFFSET ?3",
            )?;
            let rows = stmt.query_map(params![ticket_id, fetch, offset], |row| {
                Ok(TicketInputRow {
                    id: row.get(0)?,
                    ticket_id: row.get(1)?,
                    kind: row.get(2)?,
                    trigger_id: row.get(3)?,
                    body: row.get(4)?,
                    at: row.get(5)?,
                    read_at: row.get(6)?,
                    delivered_to: row.get(7)?,
                    delivered_at: row.get(8)?,
                })
            })?;
            let mut inputs = rows.collect::<rusqlite::Result<Vec<_>>>()?;
            let has_more = inputs.len() > usize::try_from(limit).unwrap_or(usize::MAX);
            if has_more {
                inputs.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
            }
            Ok((inputs, has_more))
        })
        .await
    }

    pub async fn ticket_console_counts(&self) -> Result<TicketConsoleCounts> {
        self.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT
                     (SELECT COUNT(*) FROM conversations),
                     (SELECT COUNT(*) FROM tickets WHERE ended_at IS NULL),
                     (SELECT COUNT(*) FROM router_pending WHERE kind = 'event'),
                     (SELECT COUNT(*) FROM router_pending WHERE kind = 'report'),
                     (SELECT COUNT(*) FROM assignments WHERE state IN ('pending', 'running')),
                     (SELECT COUNT(*) FROM workers WHERE lifecycle = 'active')",
            )?;
            let counts = stmt.query_row([], |row| {
                Ok(TicketConsoleCounts {
                    conversations: row.get(0)?,
                    open_tickets: row.get(1)?,
                    pending_events: row.get(2)?,
                    pending_reports: row.get(3)?,
                    running_assignments: row.get(4)?,
                    active_workers: row.get(5)?,
                })
            })?;
            Ok(counts)
        })
        .await
    }
}

fn conversation_threads(conn: &Connection, conversation_id: &str) -> Result<Vec<TicketThreadRow>> {
    let mut stmt = conn.prepare(
        "SELECT t.id, t.conversation_id, t.kind, t.title, t.root_trigger_id,
                t.external_id, t.created_at, t.last_at,
                (SELECT COUNT(*) FROM triggers tr WHERE tr.thread_id = t.id)
           FROM threads t WHERE t.conversation_id = ?1 ORDER BY t.last_at DESC, t.id",
    )?;
    let rows = stmt.query_map([conversation_id], |row| {
        Ok(TicketThreadRow {
            id: row.get(0)?,
            conversation_id: row.get(1)?,
            kind: row.get(2)?,
            title: row.get(3)?,
            root_trigger_id: row.get(4)?,
            external_id: row.get(5)?,
            created_at: row.get(6)?,
            last_at: row.get(7)?,
            trigger_count: row.get(8)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

fn trigger_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TicketTriggerRow> {
    Ok(TicketTriggerRow {
        id: row.get(0)?,
        conversation_id: row.get(1)?,
        scope: row.get(2)?,
        thread_id: row.get(3)?,
        source: row.get(4)?,
        kind: row.get(5)?,
        actor_id: row.get(6)?,
        human: row.get(7)?,
        addressed: row.get(8)?,
        reply_to: row.get(9)?,
        quote_of: row.get(10)?,
        at: row.get(11)?,
        text: row.get(12)?,
        pending: row.get(13)?,
    })
}

/// Triggers in the conversation, oldest first, newest page included.
///
/// `query.limit` counts the page; `?5` is the cursor Trigger, compared as the
/// row value `(at, id)` so Triggers sharing a timestamp cannot be skipped or
/// repeated when a page boundary falls inside them.
fn conversation_triggers(
    conn: &Connection,
    conversation_id: &str,
    query: &TriggerQuery,
) -> Result<TriggerPage> {
    let limit = i64::try_from(query.limit.max(1)).unwrap_or(i64::MAX);
    let mut stmt = conn.prepare(
        "SELECT tr.id, tr.conversation_id, tr.scope, tr.thread_id, tr.source, tr.kind,
                tr.actor_id, tr.human, tr.addressed, tr.reply_to, tr.quote_of, tr.at, tr.text,
                EXISTS (SELECT 1 FROM router_pending rp
                         WHERE rp.scope = tr.scope AND rp.kind = 'event' AND rp.item_id = tr.id)
           FROM triggers tr
          WHERE tr.conversation_id = ?1
            AND (?2 IS NULL OR tr.at >= ?2)
            AND (?3 IS NULL OR tr.at <= ?3)
            AND (?4 IS NULL OR tr.thread_id = ?4)
            AND (?5 IS NULL OR (tr.at, tr.id) <
                 (SELECT c.at, c.id FROM triggers c WHERE c.id = ?5))
          ORDER BY tr.at DESC, tr.id DESC
          LIMIT ?6",
    )?;
    let mut rows = stmt
        .query_map(
            params![
                conversation_id,
                query.since,
                query.until,
                query.thread,
                query.before,
                limit + 1
            ],
            trigger_row,
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    // The extra row is only there to answer "is there more"; drop it before
    // handing the page back, then flip into arrival order.
    let has_more = rows.len() as i64 > limit;
    if has_more {
        rows.pop();
    }
    rows.reverse();
    Ok(TriggerPage {
        rows,
        tally: trigger_tally(conn, conversation_id)?,
        has_more,
    })
}

/// Conversation-wide counts and the newest Trigger, whatever page was read.
fn trigger_tally(conn: &Connection, conversation_id: &str) -> Result<TriggerTally> {
    let (total, pending, last_at) = conn.query_row(
        "SELECT COUNT(*),
                COALESCE(SUM(EXISTS (SELECT 1 FROM router_pending rp
                                      WHERE rp.scope = tr.scope AND rp.kind = 'event'
                                        AND rp.item_id = tr.id)), 0),
                MAX(tr.at)
           FROM triggers tr WHERE tr.conversation_id = ?1",
        [conversation_id],
        |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Option<i64>>(2)?,
            ))
        },
    )?;
    let last_text = match last_at {
        Some(at) => conn
            .query_row(
                "SELECT text FROM triggers WHERE conversation_id = ?1 AND at = ?2
                  ORDER BY id DESC LIMIT 1",
                params![conversation_id, at],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten(),
        None => None,
    };
    Ok(TriggerTally {
        total,
        pending,
        last_at,
        last_text,
    })
}

fn conversation_ticket_links(
    conn: &Connection,
    conversation_id: &str,
) -> Result<Vec<TicketLinkRow>> {
    let mut stmt = conn.prepare(
        "SELECT ti.trigger_id, ti.ticket_id, t.title,
                CASE WHEN t.ended_at IS NULL THEN 'open' ELSE 'ended' END
           FROM ticket_inputs ti
           JOIN tickets t ON t.id = ti.ticket_id
           JOIN triggers tr ON tr.id = ti.trigger_id
          WHERE tr.conversation_id = ?1 AND ti.trigger_id IS NOT NULL
          ORDER BY ti.at, ti.id",
    )?;
    let rows = stmt.query_map([conversation_id], |row| {
        Ok(TicketLinkRow {
            trigger_id: row.get(0)?,
            ticket_id: row.get(1)?,
            title: row.get(2)?,
            state: row.get(3)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_thread_row_joins_its_conversation_and_counts() {
        let db = Database::in_memory().await.expect("in-memory db");
        db.write(|conn| {
            conn.execute(
                "INSERT INTO conversations
                   (id, source, account, external_id, kind, scope, created_at)
                 VALUES ('c1', 'telegram', 'bot', 'dev', 'group', 'chat:dev', 10)",
                [],
            )?;
            conn.execute(
                "INSERT INTO threads
                   (id, conversation_id, source, kind, root_trigger_id, created_at, last_at)
                 VALUES ('th1', 'c1', 'telegram', 'reply_chain', 'tr1', 10, 10)",
                [],
            )?;
            conn.execute(
                "INSERT INTO triggers
                   (id, conversation_id, scope, thread_id, source, kind, human, at, text)
                 VALUES ('tr1', 'c1', 'chat:dev', 'th1', 'telegram', 'work', 1, 20, 'hello')",
                [],
            )?;
            conn.execute(
                "INSERT INTO router_pending (scope, kind, item_id, enqueued_at)
                 VALUES ('chat:dev', 'event', 'tr1', 20)",
                [],
            )?;
            conn.execute(
                "INSERT INTO message_refs
                   (conversation_id, external_message_id, thread_id, direction, at)
                 VALUES ('c1', 'out1', 'th1', 'outbound', 30)",
                [],
            )?;
            Ok(())
        })
        .await
        .expect("seed");

        let rows = db
            .ticket_threads(10, None, None, 100)
            .await
            .expect("threads");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "th1");
        assert_eq!(rows[0].source, "telegram");
        assert_eq!(rows[0].external_id, "dev");
        assert_eq!(rows[0].scope, "chat:dev");
        assert_eq!(rows[0].last_at, 20);
        assert_eq!(rows[0].trigger_count, 1);
        assert_eq!(rows[0].pending_count, 1);
        assert_eq!(rows[0].last_text.as_deref(), Some("hello"));
        assert_eq!(rows[0].participation.talked, 1);
        assert_eq!(rows[0].participation.answered, 0);
        assert_eq!(rows[0].participation.streak, 1);
    }

    #[tokio::test]
    async fn thread_rows_keep_their_own_participation() {
        let db = Database::in_memory().await.expect("in-memory db");
        db.write(|conn| {
            conn.execute(
                "INSERT INTO conversations
                   (id, source, account, external_id, kind, scope, created_at)
                 VALUES ('c1', 'telegram', 'bot', 'dev', 'group', 'chat:dev', 10)",
                [],
            )?;
            for (id, root, last_at) in [("th1", "tr1", 20), ("th2", "tr2", 30)] {
                conn.execute(
                    "INSERT INTO threads
                       (id, conversation_id, source, kind, root_trigger_id, created_at, last_at)
                     VALUES (?1, 'c1', 'telegram', 'reply_chain', ?2, 10, ?3)",
                    params![id, root, last_at],
                )?;
            }
            for (ref_id, thread_id, at) in [("out1", "th1", 25), ("out2", "th2", 35)] {
                conn.execute(
                    "INSERT INTO message_refs
                       (conversation_id, external_message_id, thread_id, direction, at)
                     VALUES ('c1', ?1, ?2, 'outbound', ?3)",
                    params![ref_id, thread_id, at],
                )?;
            }
            Ok(())
        })
        .await
        .expect("seed");

        let rows = db
            .ticket_threads(10, None, None, 100)
            .await
            .expect("threads");
        let th1 = rows.iter().find(|row| row.id == "th1").expect("th1");
        let th2 = rows.iter().find(|row| row.id == "th2").expect("th2");
        assert_eq!(th1.participation.talked, 1);
        assert_eq!(th1.participation.last_out_at, Some(25));
        assert_eq!(th2.participation.talked, 1);
        assert_eq!(th2.participation.last_out_at, Some(35));
        assert_eq!(
            db.ticket_threads(10, Some("reply_chain"), Some("chat:dev"), 100)
                .await
                .expect("filtered threads")
                .len(),
            2
        );
        assert!(
            db.ticket_threads(10, None, Some("chat:elsewhere"), 100)
                .await
                .expect("empty scope")
                .is_empty()
        );
    }

    fn trigger_ids(page: &TriggerPage) -> Vec<&str> {
        page.rows.iter().map(|row| row.id.as_str()).collect()
    }

    async fn seed_four_triggers(db: &Database) {
        db.write(|conn| {
            conn.execute(
                "INSERT INTO conversations
                   (id, source, account, external_id, kind, scope, created_at)
                 VALUES ('c1', 'telegram', 'bot', 'dev', 'group', 'chat:dev', 10)",
                [],
            )?;
            for (id, root) in [("th1", "tr1"), ("th2", "tr4")] {
                conn.execute(
                    "INSERT INTO threads
                       (id, conversation_id, source, kind, root_trigger_id, created_at, last_at)
                     VALUES (?1, 'c1', 'telegram', 'reply_chain', ?2, 10, 10)",
                    params![id, root],
                )?;
            }
            for (id, at, thread) in [
                ("tr1", 10, "th1"),
                ("tr2", 20, "th1"),
                ("tr3", 30, "th1"),
                ("tr4", 40, "th2"),
            ] {
                conn.execute(
                    "INSERT INTO triggers
                       (id, conversation_id, scope, thread_id, source, kind, human, at, text)
                     VALUES (?1, 'c1', 'chat:dev', ?3, 'telegram', 'work', 1, ?2, ?1)",
                    params![id, at, thread],
                )?;
            }
            Ok(())
        })
        .await
        .expect("seed");
    }

    #[tokio::test]
    async fn a_trigger_page_is_the_newest_window_and_tallies_the_whole_conversation() {
        let db = Database::in_memory().await.expect("in-memory db");
        seed_four_triggers(&db).await;

        let (_, _, page, _) = db
            .ticket_conversation("c1", &TriggerQuery::new(2))
            .await
            .expect("query")
            .expect("conversation");
        assert_eq!(trigger_ids(&page), vec!["tr3", "tr4"]);
        assert!(page.has_more);
        // The tally is about the conversation, not the page.
        assert_eq!(page.tally.total, 4);
        assert_eq!(page.tally.last_at, Some(40));
        assert_eq!(page.tally.last_text.as_deref(), Some("tr4"));

        let (_, _, windowed, _) = db
            .ticket_conversation(
                "c1",
                &TriggerQuery {
                    since: Some(25),
                    ..TriggerQuery::new(10)
                },
            )
            .await
            .expect("query")
            .expect("conversation");
        assert_eq!(trigger_ids(&windowed), vec!["tr3", "tr4"]);
        assert!(!windowed.has_more);
        assert_eq!(windowed.tally.total, 4);

        let (_, _, threaded, _) = db
            .ticket_conversation(
                "c1",
                &TriggerQuery {
                    thread: Some("th2".to_string()),
                    ..TriggerQuery::new(10)
                },
            )
            .await
            .expect("query")
            .expect("conversation");
        assert_eq!(trigger_ids(&threaded), vec!["tr4"]);
    }

    #[tokio::test]
    async fn a_trigger_page_walks_back_from_its_cursor_id() {
        let db = Database::in_memory().await.expect("in-memory db");
        seed_four_triggers(&db).await;
        // Same millisecond as tr3: the id has to break the tie, or a page
        // boundary inside one timestamp drops or repeats a Trigger.
        db.write(|conn| {
            conn.execute(
                "INSERT INTO triggers
                   (id, conversation_id, scope, thread_id, source, kind, human, at, text)
                 VALUES ('tr2b', 'c1', 'chat:dev', 'th1', 'telegram', 'work', 1, 20, 'tie')",
                [],
            )?;
            Ok(())
        })
        .await
        .expect("seed");

        let (_, _, newest, _) = db
            .ticket_conversation("c1", &TriggerQuery::new(2))
            .await
            .expect("query")
            .expect("conversation");
        assert_eq!(trigger_ids(&newest), vec!["tr3", "tr4"]);

        let (_, _, older, _) = db
            .ticket_conversation(
                "c1",
                &TriggerQuery {
                    before: Some("tr3".to_string()),
                    ..TriggerQuery::new(2)
                },
            )
            .await
            .expect("query")
            .expect("conversation");
        assert_eq!(trigger_ids(&older), vec!["tr2", "tr2b"]);
        assert!(older.has_more);

        // The client walks back from the oldest row it now holds, i.e. tr2.
        let (_, _, oldest, _) = db
            .ticket_conversation(
                "c1",
                &TriggerQuery {
                    before: Some("tr2".to_string()),
                    ..TriggerQuery::new(2)
                },
            )
            .await
            .expect("query")
            .expect("conversation");
        assert_eq!(trigger_ids(&oldest), vec!["tr1"]);
        assert!(!oldest.has_more);
    }
}
