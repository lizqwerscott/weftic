//! The Router's decision audit.
//!
//! Applying a decision also resolves its queued event/report in the same
//! transaction that writes the audit row. A failed decision is recorded too,
//! but its queue entries stay put for the next Router turn.

use anyhow::{Result, bail};
use rusqlite::{Connection, params};
use serde_json::json;

use crate::database::Database;
use crate::ticket::{BREATH_WINDOW_MS, RouterDecision, ScopeBreath, ThreadChoice};

/// One decision to audit. The caller owns the batch identity; the decision
/// itself is borrowed so the executor can keep using it after the write.
pub struct RouteDecisionWrite<'a> {
    pub batch_id: &'a str,
    pub decision_index: usize,
    pub scope: &'a str,
    pub decision: &'a RouterDecision,
    pub error: Option<&'a str>,
    pub applied: bool,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteDecisionRecord {
    pub id: i64,
    pub batch_id: String,
    pub decision_index: i64,
    pub scope: String,
    pub action: String,
    pub status: String,
    pub event_ids: Vec<String>,
    pub report_ids: Vec<String>,
    pub ticket_id: Option<String>,
    pub thread: Option<String>,
    pub target_id: Option<String>,
    pub text: Option<String>,
    pub reason: Option<String>,
    pub error: Option<String>,
    pub created_at: i64,
}

struct StoredDecision {
    batch_id: String,
    decision_index: usize,
    scope: String,
    action: &'static str,
    status: &'static str,
    event_ids: Vec<String>,
    report_ids: Vec<String>,
    ticket_id: Option<String>,
    thread: Option<String>,
    target_id: Option<String>,
    text: Option<String>,
    reason: Option<String>,
    error: Option<String>,
    applied: bool,
    now: i64,
}

impl StoredDecision {
    fn from_write(write: RouteDecisionWrite<'_>) -> Self {
        let decision = write.decision;
        Self {
            batch_id: write.batch_id.to_string(),
            decision_index: write.decision_index,
            scope: write.scope.to_string(),
            action: decision.action.as_str(),
            status: if write.applied { "applied" } else { "failed" },
            event_ids: decision.event_ids.clone(),
            report_ids: decision.report_ids.clone(),
            ticket_id: decision.ticket_id.clone(),
            thread: thread_json(decision.thread.as_ref()),
            target_id: decision.target_id.clone(),
            text: decision.text.clone(),
            reason: decision
                .reason
                .clone()
                .or_else(|| decision.mandate.as_ref().and_then(|m| m.reason.clone())),
            error: write.error.map(str::to_owned),
            applied: write.applied,
            now: write.now,
        }
    }
}

impl Database {
    pub(crate) async fn init_route_decision_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS route_decisions (
                     id             INTEGER PRIMARY KEY AUTOINCREMENT,
                     batch_id       TEXT NOT NULL,
                     decision_index INTEGER NOT NULL,
                     scope          TEXT NOT NULL,
                     action         TEXT NOT NULL,
                     status         TEXT NOT NULL CHECK(status IN ('applied','failed')),
                     event_ids      TEXT NOT NULL DEFAULT '[]',
                     report_ids     TEXT NOT NULL DEFAULT '[]',
                     ticket_id      TEXT,
                     thread         TEXT,
                     target_id      TEXT,
                     text           TEXT,
                     reason         TEXT,
                     error          TEXT,
                     created_at     INTEGER NOT NULL,
                     UNIQUE(batch_id, decision_index)
                 );
                 CREATE INDEX IF NOT EXISTS route_decisions_scope_at
                     ON route_decisions(scope, created_at);",
            )?;
            Ok(())
        })
        .await
    }

    /// Record one decision. When `applied`, the queued event/report rows are
    /// removed in the same transaction as the audit insert.
    pub async fn record_route_decision(&self, write: RouteDecisionWrite<'_>) -> Result<()> {
        if write.batch_id.is_empty() {
            bail!("route decision has no batch id");
        }
        if write.scope.is_empty() {
            bail!("route decision {} has no scope", write.decision_index);
        }
        let stored = StoredDecision::from_write(write);
        self.write(move |conn| {
            save_route_decision(conn, &stored)?;
            if stored.applied {
                resolve_decided(conn, &stored)?;
            }
            Ok(())
        })
        .await
    }

    pub async fn route_decisions_for_batch(
        &self,
        batch_id: &str,
    ) -> Result<Vec<RouteDecisionRecord>> {
        let batch_id = batch_id.to_string();
        self.read(move |conn| load_route_decisions(conn, "WHERE batch_id = ?1", &[batch_id], None))
            .await
    }

    pub async fn last_route_decisions(
        &self,
        scope: &str,
        limit: usize,
    ) -> Result<Vec<RouteDecisionRecord>> {
        let scope = scope.to_string();
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        self.read(move |conn| {
            load_route_decisions(
                conn,
                "WHERE scope = ?1 ORDER BY id DESC LIMIT ?2",
                &[scope],
                Some(limit),
            )
        })
        .await
    }

    /// Participation in one scope over the window ending at `now`: messages the
    /// bot sent (applied `message` decisions), human messages, and how many
    /// humans wrote after the bot's last message. Counted from tables that are
    /// already written, so it needs no bookkeeping of its own and still works
    /// in chats where messages never join a Thread.
    pub async fn scope_breath(&self, scope: &str, now: i64) -> Result<ScopeBreath> {
        let scope = scope.to_string();
        let since = now - BREATH_WINDOW_MS;
        self.read(move |conn| {
            let (you, last_out_at): (i64, Option<i64>) = conn.query_row(
                "SELECT COUNT(*), MAX(created_at) FROM route_decisions \
                 WHERE scope = ?1 AND action = 'message' AND status = 'applied' \
                 AND created_at >= ?2 AND created_at <= ?3",
                params![&scope, since, now],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let humans: i64 = conn.query_row(
                "SELECT COUNT(*) FROM triggers WHERE scope = ?1 AND human = 1 \
                 AND at >= ?2 AND at <= ?3",
                params![&scope, since, now],
                |row| row.get(0),
            )?;
            let humans_since_last = match last_out_at {
                Some(at) => Some(conn.query_row(
                    "SELECT COUNT(*) FROM triggers WHERE scope = ?1 AND human = 1 \
                     AND at > ?2 AND at <= ?3",
                    params![&scope, at, now],
                    |row| row.get::<_, i64>(0),
                )?),
                None => None,
            };
            Ok(ScopeBreath {
                you,
                humans,
                last_out_at,
                humans_since_last,
            })
        })
        .await
    }
}

fn save_route_decision(conn: &Connection, stored: &StoredDecision) -> Result<()> {
    let index = i64::try_from(stored.decision_index)?;
    let event_ids = serde_json::to_string(&stored.event_ids)?;
    let report_ids = serde_json::to_string(&stored.report_ids)?;
    conn.execute(
        "INSERT INTO route_decisions
             (batch_id, decision_index, scope, action, status, event_ids,
              report_ids, ticket_id, thread, target_id, text, reason, error,
              created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
         ON CONFLICT(batch_id, decision_index) DO UPDATE SET
             scope = excluded.scope,
             action = excluded.action,
             status = excluded.status,
             event_ids = excluded.event_ids,
             report_ids = excluded.report_ids,
             ticket_id = excluded.ticket_id,
             thread = excluded.thread,
             target_id = excluded.target_id,
             text = excluded.text,
             reason = excluded.reason,
             error = excluded.error,
             created_at = excluded.created_at",
        params![
            stored.batch_id,
            index,
            stored.scope,
            stored.action,
            stored.status,
            event_ids,
            report_ids,
            stored.ticket_id,
            stored.thread,
            stored.target_id,
            stored.text,
            stored.reason,
            stored.error,
            stored.now,
        ],
    )?;
    Ok(())
}

fn thread_json(thread: Option<&ThreadChoice>) -> Option<String> {
    let value = match thread? {
        ThreadChoice::New { root_trigger_id } => json!({
            "kind": "new",
            "root_trigger_id": root_trigger_id,
        }),
        ThreadChoice::Existing(id) => json!({
            "kind": "existing",
            "thread_id": id,
        }),
    };
    Some(value.to_string())
}

fn resolve_decided(conn: &Connection, stored: &StoredDecision) -> Result<()> {
    for id in &stored.event_ids {
        conn.execute(
            "DELETE FROM router_pending WHERE scope = ?1 AND kind = 'event' AND item_id = ?2",
            params![stored.scope, id],
        )?;
    }
    for id in &stored.report_ids {
        conn.execute(
            "DELETE FROM router_pending WHERE scope = ?1 AND kind = 'report' AND item_id = ?2",
            params![stored.scope, id],
        )?;
    }
    Ok(())
}

fn load_route_decisions(
    conn: &Connection,
    filter: &str,
    params: &[String],
    limit: Option<i64>,
) -> Result<Vec<RouteDecisionRecord>> {
    let sql = format!(
        "SELECT id, batch_id, decision_index, scope, action, status,
                event_ids, report_ids, ticket_id, thread, target_id,
                text, reason, error, created_at
           FROM route_decisions {filter}"
    );
    let mut stmt = conn.prepare(&sql)?;
    let map = |row: &rusqlite::Row<'_>| {
        Ok(RouteDecisionRecord {
            id: row.get(0)?,
            batch_id: row.get(1)?,
            decision_index: row.get(2)?,
            scope: row.get(3)?,
            action: row.get(4)?,
            status: row.get(5)?,
            event_ids: serde_json::from_str(&row.get::<_, String>(6)?).unwrap_or_default(),
            report_ids: serde_json::from_str(&row.get::<_, String>(7)?).unwrap_or_default(),
            ticket_id: row.get(8)?,
            thread: row.get(9)?,
            target_id: row.get(10)?,
            text: row.get(11)?,
            reason: row.get(12)?,
            error: row.get(13)?,
            created_at: row.get(14)?,
        })
    };
    let rows = match limit {
        Some(limit) => stmt.query_map(params![params[0], limit], map)?,
        None => stmt.query_map(params![params[0]], map)?,
    };
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Conversation, ConversationKind, RouterAction, Trigger, TriggerDraft, TriggerKind,
    };

    async fn db_with_event() -> Database {
        let db = Database::in_memory().await.unwrap();
        db.save_conversation(
            &Conversation::new(
                "conv:1",
                "telegram",
                "bot",
                "-100",
                ConversationKind::Group,
                "chat:-100",
                1,
            )
            .unwrap(),
        )
        .await
        .unwrap();
        let trigger = Trigger::new(TriggerDraft::new(
            "m1",
            "conv:1",
            "chat:-100",
            "telegram",
            TriggerKind::Work,
            10,
        ))
        .unwrap();
        db.save_trigger(&trigger).await.unwrap();
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        db
    }

    fn decision() -> RouterDecision {
        RouterDecision {
            action: RouterAction::Ignore,
            thread: None,
            ticket_id: None,
            event_ids: vec!["m1".to_string()],
            report_ids: vec![],
            target_id: None,
            question_id: None,
            text: None,
            sticker: None,
            reply_to: None,
            acknowledgement: None,
            mandate: None,
            note: None,
            defer: false,
            reason: Some("chatter".to_string()),
        }
    }

    fn write<'a>(
        batch_id: &'a str,
        decision: &'a RouterDecision,
        applied: bool,
        error: Option<&'a str>,
    ) -> RouteDecisionWrite<'a> {
        RouteDecisionWrite {
            batch_id,
            decision_index: 0,
            scope: "chat:-100",
            decision,
            error,
            applied,
            now: 20,
        }
    }

    #[tokio::test]
    async fn an_applied_decision_is_audited_and_leaves_the_queue() {
        let db = db_with_event().await;
        db.record_route_decision(write("route:1", &decision(), true, None))
            .await
            .unwrap();
        let rows = db.route_decisions_for_batch("route:1").await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].status, "applied");
        assert_eq!(rows[0].action, "ignore");
        assert_eq!(rows[0].reason.as_deref(), Some("chatter"));
        assert_eq!(rows[0].event_ids, vec!["m1".to_string()]);
        assert!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .events
                .is_empty()
        );
    }

    #[tokio::test]
    async fn scope_breath_counts_sent_messages_and_humans_after_them() {
        let db = db_with_event().await;
        for (id, at, human) in [("m2", 500, true), ("m3", 2_000, true), ("m4", 3_000, true)] {
            let mut draft =
                TriggerDraft::new(id, "conv:1", "chat:-100", "telegram", TriggerKind::Work, at);
            draft.human = human;
            let trigger = Trigger::new(draft).unwrap();
            db.save_trigger(&trigger).await.unwrap();
        }
        let mut sent = decision();
        sent.action = RouterAction::Message;
        sent.text = Some("在".to_string());
        let mut applied = write("route:3", &sent, true, None);
        applied.now = 2_500;
        db.record_route_decision(applied).await.unwrap();
        let ignored_decision = decision();
        let ignored = write("route:4", &ignored_decision, true, None);
        db.record_route_decision(ignored).await.unwrap();
        // A clock that ran ahead must not leak future rows into the window.
        let mut future = TriggerDraft::new(
            "m5",
            "conv:1",
            "chat:-100",
            "telegram",
            TriggerKind::Work,
            700_000,
        );
        future.human = true;
        db.save_trigger(&Trigger::new(future).unwrap())
            .await
            .unwrap();
        let mut future_sent = decision();
        future_sent.action = RouterAction::Message;
        future_sent.text = Some("以后".to_string());
        let mut future_applied = write("route:5", &future_sent, true, None);
        future_applied.now = 700_000;
        db.record_route_decision(future_applied).await.unwrap();

        let breath = db
            .scope_breath("chat:-100", BREATH_WINDOW_MS + 1_000)
            .await
            .unwrap();
        assert_eq!(
            breath,
            ScopeBreath {
                you: 1,
                humans: 2,
                last_out_at: Some(2_500),
                humans_since_last: Some(1),
            }
        );
    }

    #[tokio::test]
    async fn a_failed_decision_keeps_its_item_queued() {
        let db = db_with_event().await;
        db.record_route_decision(write(
            "route:2",
            &decision(),
            false,
            Some("platform is down"),
        ))
        .await
        .unwrap();
        let rows = db.route_decisions_for_batch("route:2").await.unwrap();
        assert_eq!(rows[0].status, "failed");
        assert_eq!(rows[0].error.as_deref(), Some("platform is down"));
        assert_eq!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .events
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn a_decision_can_be_replayed_without_duplicating_the_audit() {
        let db = db_with_event().await;
        for _ in 0..2 {
            db.record_route_decision(write("route:3", &decision(), true, None))
                .await
                .unwrap();
        }
        assert_eq!(
            db.route_decisions_for_batch("route:3").await.unwrap().len(),
            1
        );
    }
}
