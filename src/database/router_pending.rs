//! The durable queue in front of a scope's Router.
//!
//! Fast Path decides synchronously. Anything it cannot deliver is recorded here
//! with an idempotent `(scope, kind, item_id)` key, so a crash between ingest and
//! the Router turn loses nothing. A Router turn removes an item only after its
//! decision has been applied.

use anyhow::{Result, bail};
use rusqlite::{Connection, params};

use crate::database::Database;
use crate::database::ticket_threads::load_trigger;
use crate::database::ticket_workers::load_report;
use crate::database::tickets::load_ticket;
use crate::ticket::RouterBatch;

pub(crate) fn enqueue_router_item(
    conn: &Connection,
    scope: &str,
    kind: &str,
    item_id: &str,
    at: i64,
) -> Result<()> {
    if scope.is_empty() {
        bail!("router item {item_id} has no scope");
    }
    if item_id.is_empty() {
        bail!("router item has an empty id");
    }
    if kind != "event" && kind != "report" {
        bail!("router item {item_id} has unknown kind {kind}");
    }
    conn.execute(
        "INSERT OR IGNORE INTO router_pending (scope, kind, item_id, enqueued_at)
         VALUES (?1, ?2, ?3, ?4)",
        params![scope, kind, item_id, at],
    )?;
    Ok(())
}

impl Database {
    pub async fn enqueue_router_event(&self, scope: &str, trigger_id: &str, at: i64) -> Result<()> {
        let (scope, trigger_id) = (scope.to_string(), trigger_id.to_string());
        self.write(move |conn| enqueue_router_item(conn, &scope, "event", &trigger_id, at))
            .await
    }

    pub async fn enqueue_router_report(&self, scope: &str, report_id: &str, at: i64) -> Result<()> {
        let (scope, report_id) = (scope.to_string(), report_id.to_string());
        self.write(move |conn| enqueue_router_item(conn, &scope, "report", &report_id, at))
            .await
    }

    /// Scopes with at least one pending item. The Router loop uses this to
    /// find work without scanning every known scope.
    pub async fn pending_router_scopes(&self) -> Result<Vec<String>> {
        self.read(|conn| {
            let mut stmt =
                conn.prepare("SELECT DISTINCT scope FROM router_pending ORDER BY scope")?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Load at most `limit` pending items for one scope, oldest first.
    pub async fn pending_router_batch(&self, scope: &str, limit: usize) -> Result<RouterBatch> {
        let scope = scope.to_string();
        self.read(move |conn| {
            let limit = i64::try_from(limit).unwrap_or(i64::MAX);
            let mut stmt = conn.prepare(
                "SELECT kind, item_id FROM router_pending
                  WHERE scope = ?1
                  ORDER BY enqueued_at, item_id
                  LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![scope, limit], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            let mut events = Vec::new();
            let mut reports = Vec::new();
            for row in rows {
                let (kind, item_id) = row?;
                match kind.as_str() {
                    "event" => {
                        let trigger = load_trigger(conn, &item_id)?.ok_or_else(|| {
                            anyhow::anyhow!("router pending event {item_id} does not exist")
                        })?;
                        if trigger.scope != scope {
                            bail!(
                                "router pending event {item_id} belongs to scope {}, not {scope}",
                                trigger.scope
                            );
                        }
                        events.push(trigger);
                    }
                    "report" => {
                        let report = load_report(conn, &item_id)?.ok_or_else(|| {
                            anyhow::anyhow!("router pending report {item_id} does not exist")
                        })?;
                        let ticket = load_ticket(conn, &report.ticket_id)?.ok_or_else(|| {
                            anyhow::anyhow!(
                                "router pending report {item_id} names missing ticket {}",
                                report.ticket_id
                            )
                        })?;
                        if ticket.scope != scope {
                            bail!(
                                "router pending report {item_id} belongs to scope {}, not {scope}",
                                ticket.scope
                            );
                        }
                        reports.push(report);
                    }
                    other => bail!("router pending item {item_id} has unknown kind {other}"),
                }
            }
            Ok(RouterBatch {
                scope,
                events,
                reports,
            })
        })
        .await
    }

    /// Remove an event after its decision has been applied. Returns false when
    /// the item was already gone.
    pub async fn resolve_router_event(&self, scope: &str, trigger_id: &str) -> Result<bool> {
        self.resolve_router_item(scope, "event", trigger_id).await
    }

    pub async fn resolve_router_report(&self, scope: &str, report_id: &str) -> Result<bool> {
        self.resolve_router_item(scope, "report", report_id).await
    }

    async fn resolve_router_item(&self, scope: &str, kind: &str, item_id: &str) -> Result<bool> {
        let (scope, kind, item_id) = (scope.to_string(), kind.to_string(), item_id.to_string());
        self.write(move |conn| {
            let changed = conn.execute(
                "DELETE FROM router_pending
                  WHERE scope = ?1 AND kind = ?2 AND item_id = ?3",
                params![scope, kind, item_id],
            )?;
            Ok(changed > 0)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Conversation, ConversationKind, Mandate, MandateStrength, Report, ReportState, TicketDraft,
        TicketKind, TicketService, TicketTargetDraft, Trigger, TriggerDraft, TriggerKind,
    };

    async fn conversation(db: &Database) {
        db.save_conversation(
            &Conversation::new(
                "conv:1",
                "telegram",
                "acct",
                "chat:1",
                ConversationKind::Group,
                "chat:1",
                1,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    }

    fn trigger(id: &str) -> Trigger {
        let mut draft =
            TriggerDraft::new(id, "conv:1", "chat:1", "telegram", TriggerKind::Work, 10);
        draft.human = true;
        draft.addressed = true;
        Trigger::new(draft).unwrap()
    }

    async fn ticket(db: &Database) -> String {
        conversation(db).await;
        let mut draft = TicketDraft::new("t1", "Fix", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some("th-1".to_string());
        let ticket = TicketService::create(
            draft,
            Mandate {
                id: "m1".to_string(),
                ticket_id: "t1".to_string(),
                actor: "owner".to_string(),
                source: "telegram".to_string(),
                basis_trigger_id: None,
                scope: "chat:1".to_string(),
                strength: MandateStrength::Explicit,
                policy_version: "v1".to_string(),
                created_at: 10,
                expires_at: None,
            },
            TicketTargetDraft {
                id: "tt1".to_string(),
                conversation_id: "conv:1".to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();
        "t1".to_string()
    }

    #[tokio::test]
    async fn pending_batch_loads_events_and_reports_oldest_first() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db).await;
        let event = trigger("trig:1");
        db.save_trigger(&event).await.unwrap();
        db.enqueue_router_event("chat:1", &event.id, 10)
            .await
            .unwrap();
        let ticket = ticket(&db).await;
        let report = Report::new("r1", &ticket, "a1", ReportState::Ready, "done", 20);
        // The report needs an existing assignment for its foreign key.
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
        worker.claim("a1", &ticket, 30).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&worker.active_assignment().unwrap().clone())
            .await
            .unwrap();
        db.save_report(&report).await.unwrap();
        db.enqueue_router_report("chat:1", &report.id, 20)
            .await
            .unwrap();

        let batch = db.pending_router_batch("chat:1", 10).await.unwrap();
        assert_eq!(batch.events.len(), 1);
        assert_eq!(batch.reports.len(), 1);
        assert_eq!(batch.events[0].id, "trig:1");
        assert_eq!(batch.reports[0].id, "r1");
    }

    #[tokio::test]
    async fn enqueue_is_idempotent_and_resolve_removes_only_that_scope() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db).await;
        let event = trigger("trig:1");
        db.save_trigger(&event).await.unwrap();
        db.enqueue_router_event("chat:1", &event.id, 10)
            .await
            .unwrap();
        db.enqueue_router_event("chat:1", &event.id, 10)
            .await
            .unwrap();
        assert!(!db.resolve_router_event("chat:2", &event.id).await.unwrap());
        assert!(db.resolve_router_event("chat:1", &event.id).await.unwrap());
        assert!(
            db.pending_router_batch("chat:1", 10)
                .await
                .unwrap()
                .is_empty()
        );
    }
}
