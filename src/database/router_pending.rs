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

    /// Enqueue a whole burst window in one transaction.
    ///
    /// A sweep must never see a prefix of a timing window: if the rows became
    /// visible one by one, the Router could claim the first member before the
    /// second was queued and route the window as two batches. One commit makes
    /// the window atomic, and the caller wakes the Router once afterwards.
    pub async fn enqueue_router_events(&self, scope: &str, items: &[(String, i64)]) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let scope = scope.to_string();
        let items = items.to_vec();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            for (trigger_id, at) in &items {
                enqueue_router_item(&tx, &scope, "event", trigger_id, *at)?;
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }

    pub async fn enqueue_router_report(&self, scope: &str, report_id: &str, at: i64) -> Result<()> {
        let (scope, report_id) = (scope.to_string(), report_id.to_string());
        self.write(move |conn| enqueue_router_item(conn, &scope, "report", &report_id, at))
            .await
    }

    /// Whether one item is still waiting for this scope's Router. A decision
    /// tool uses this to accept a batch item that was steered in after the turn
    /// was claimed, and to refuse an id that nothing is waiting on.
    pub async fn router_item_pending(
        &self,
        scope: &str,
        kind: &str,
        item_id: &str,
    ) -> Result<bool> {
        let (scope, kind, item_id) = (scope.to_string(), kind.to_string(), item_id.to_string());
        self.read(move |conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM router_pending WHERE scope = ?1 AND kind = ?2 AND item_id = ?3",
                params![scope, kind, item_id],
                |row| row.get(0),
            )?;
            Ok(count > 0)
        })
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
            let rows = stmt
                .query_map(params![scope, limit], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let (batch, _) = load_router_batch(conn, &scope, rows)?;
            Ok(batch)
        })
        .await
    }

    /// Claim unleased items for one scope and load them. The batch holds at
    /// least `limit` items, but never splits a burst: every item enqueued at
    /// the same millisecond as the last one is claimed too, so one window is
    /// always routed as one batch even if it is larger than the limit. The
    /// lease is committed with the loaded batch, so a second Router cannot see
    /// the same rows. A failed batch must release the lease; otherwise it
    /// expires on its own.
    pub async fn claim_router_batch(
        &self,
        scope: &str,
        limit: usize,
        owner: &str,
        now: i64,
        lease_until: i64,
    ) -> Result<RouterBatch> {
        let scope = scope.to_string();
        let owner = owner.to_string();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            let limit = i64::try_from(limit).unwrap_or(i64::MAX);
            let last_offset = (limit - 1).max(0);
            let rows = {
                let mut stmt = tx.prepare(
                    "SELECT kind, item_id FROM router_pending
                      WHERE scope = ?1
                        AND (lease_until IS NULL OR lease_until <= ?2)
                        AND enqueued_at <= COALESCE(
                            (SELECT enqueued_at FROM router_pending
                              WHERE scope = ?1
                                AND (lease_until IS NULL OR lease_until <= ?2)
                              ORDER BY enqueued_at, item_id
                              LIMIT 1 OFFSET ?3), 9223372036854775807)
                      ORDER BY enqueued_at, item_id",
                )?;
                stmt.query_map(params![scope, now, last_offset], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?
            };
            for (kind, item_id) in &rows {
                let changed = tx.execute(
                    "UPDATE router_pending
                        SET lease_until = ?1, lease_owner = ?2
                      WHERE scope = ?3 AND kind = ?4 AND item_id = ?5
                        AND (lease_until IS NULL OR lease_until <= ?6)",
                    params![lease_until, owner, scope, kind, item_id, now],
                )?;
                if changed == 0 {
                    bail!("router item {item_id} was claimed by another worker");
                }
            }
            let (batch, bad) = load_router_batch(&tx, &scope, rows)?;
            for item in bad {
                tracing::warn!(
                    target: "ticket_router",
                    "quarantining router pending {} {}: {}",
                    item.kind,
                    item.item_id,
                    item.reason
                );
                tx.execute(
                    "DELETE FROM router_pending
                      WHERE scope = ?1 AND kind = ?2 AND item_id = ?3",
                    params![scope, item.kind, item.item_id],
                )?;
            }
            tx.commit()?;
            Ok(batch)
        })
        .await
    }

    /// Extend a live claim before its lease expires. A Router turn can outlast
    /// the initial lease (a slow model call); only the owner may renew it.
    pub async fn renew_router_claim(
        &self,
        scope: &str,
        owner: &str,
        lease_until: i64,
    ) -> Result<bool> {
        let scope = scope.to_string();
        let owner = owner.to_string();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE router_pending
                    SET lease_until = ?3
                  WHERE scope = ?1 AND lease_owner = ?2",
                params![scope, owner, lease_until],
            )?;
            Ok(changed > 0)
        })
        .await
    }

    /// Give a scope's failed batch back to the next tick without waiting for
    /// the lease to expire.
    pub async fn release_router_claim(&self, scope: &str, owner: &str) -> Result<()> {
        let scope = scope.to_string();
        let owner = owner.to_string();
        self.write(move |conn| {
            conn.execute(
                "UPDATE router_pending
                    SET lease_until = NULL, lease_owner = NULL
                  WHERE scope = ?1 AND lease_owner = ?2",
                params![scope, owner],
            )?;
            Ok(())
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

struct BadRouterItem {
    kind: String,
    item_id: String,
    reason: String,
}

/// Load a batch and collect rows that can never resolve. A bad row must not
/// block every good row in the scope behind a permanent error; the caller
/// (the claim transaction) deletes the bad rows.
fn load_router_batch(
    conn: &Connection,
    scope: &str,
    rows: Vec<(String, String)>,
) -> Result<(RouterBatch, Vec<BadRouterItem>)> {
    let mut events = Vec::new();
    let mut reports = Vec::new();
    let mut bad = Vec::new();
    for (kind, item_id) in rows {
        match kind.as_str() {
            "event" => {
                let Some(trigger) = load_trigger(conn, &item_id)? else {
                    bad.push(BadRouterItem {
                        kind,
                        item_id: item_id.clone(),
                        reason: format!("event {item_id} does not exist"),
                    });
                    continue;
                };
                if trigger.scope != scope {
                    bad.push(BadRouterItem {
                        kind,
                        item_id: item_id.clone(),
                        reason: format!(
                            "event {item_id} belongs to scope {}, not {scope}",
                            trigger.scope
                        ),
                    });
                    continue;
                }
                events.push(trigger);
            }
            "report" => {
                let Some(report) = load_report(conn, &item_id)? else {
                    bad.push(BadRouterItem {
                        kind,
                        item_id: item_id.clone(),
                        reason: format!("report {item_id} does not exist"),
                    });
                    continue;
                };
                let Some(ticket) = load_ticket(conn, &report.ticket_id)? else {
                    bad.push(BadRouterItem {
                        kind,
                        item_id: item_id.clone(),
                        reason: format!(
                            "report {item_id} names missing ticket {}",
                            report.ticket_id
                        ),
                    });
                    continue;
                };
                if ticket.scope != scope {
                    bad.push(BadRouterItem {
                        kind,
                        item_id: item_id.clone(),
                        reason: format!(
                            "report {item_id} belongs to scope {}, not {scope}",
                            ticket.scope
                        ),
                    });
                    continue;
                }
                reports.push(report);
            }
            other => bad.push(BadRouterItem {
                kind: kind.clone(),
                item_id: item_id.clone(),
                reason: format!("unknown kind {other}"),
            }),
        }
    }
    Ok((
        RouterBatch {
            scope: scope.to_string(),
            events,
            reports,
        },
        bad,
    ))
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
    async fn a_window_enqueue_makes_every_member_visible_at_once() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db).await;
        for id in ["trig:1", "trig:2"] {
            db.save_trigger(&trigger(id)).await.unwrap();
        }

        db.enqueue_router_events(
            "chat:1",
            &[("trig:1".to_string(), 10), ("trig:2".to_string(), 11)],
        )
        .await
        .unwrap();
        db.enqueue_router_events("chat:1", &[]).await.unwrap();
        // Re-enqueueing the same window is idempotent, like the single-row path.
        db.enqueue_router_events(
            "chat:1",
            &[("trig:1".to_string(), 10), ("trig:2".to_string(), 11)],
        )
        .await
        .unwrap();

        let batch = db.pending_router_batch("chat:1", 10).await.unwrap();
        assert_eq!(
            batch
                .events
                .iter()
                .map(|event| event.id.as_str())
                .collect::<Vec<_>>(),
            vec!["trig:1", "trig:2"],
            "the whole window must be claimable as one batch"
        );
    }

    #[tokio::test]
    async fn a_claim_takes_the_whole_window_even_past_the_limit() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db).await;
        for id in ["trig:1", "trig:2", "trig:3", "trig:4"] {
            db.save_trigger(&trigger(id)).await.unwrap();
        }
        // One burst window enqueues every member with the same timestamp; the
        // next window starts later.
        db.enqueue_router_events(
            "chat:1",
            &[
                ("trig:1".to_string(), 10),
                ("trig:2".to_string(), 10),
                ("trig:3".to_string(), 10),
            ],
        )
        .await
        .unwrap();
        db.enqueue_router_event("chat:1", "trig:4", 20)
            .await
            .unwrap();

        let batch = db
            .claim_router_batch("chat:1", 2, "router-a", 100, 200)
            .await
            .unwrap();
        assert_eq!(
            batch
                .events
                .iter()
                .map(|event| event.id.as_str())
                .collect::<Vec<_>>(),
            vec!["trig:1", "trig:2", "trig:3"],
            "the limit must not split a window"
        );
    }

    #[tokio::test]
    async fn a_claim_is_exclusive_until_it_is_released() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db).await;
        let event = trigger("trig:1");
        db.save_trigger(&event).await.unwrap();
        db.enqueue_router_event("chat:1", &event.id, 10)
            .await
            .unwrap();

        let first = db
            .claim_router_batch("chat:1", 10, "router-a", 100, 200)
            .await
            .unwrap();
        assert_eq!(first.events.len(), 1);

        let second = db
            .claim_router_batch("chat:1", 10, "router-b", 100, 200)
            .await
            .unwrap();
        assert!(second.events.is_empty());
        assert!(second.reports.is_empty());

        db.release_router_claim("chat:1", "router-a").await.unwrap();
        let third = db
            .claim_router_batch("chat:1", 10, "router-b", 101, 201)
            .await
            .unwrap();
        assert_eq!(third.events.len(), 1);
    }

    #[tokio::test]
    async fn only_the_owner_can_renew_a_claim() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db).await;
        let event = trigger("trig:1");
        db.save_trigger(&event).await.unwrap();
        db.enqueue_router_event("chat:1", &event.id, 10)
            .await
            .unwrap();

        let first = db
            .claim_router_batch("chat:1", 10, "router-a", 100, 200)
            .await
            .unwrap();
        assert_eq!(first.events.len(), 1);

        assert!(
            !db.renew_router_claim("chat:1", "router-b", 300)
                .await
                .unwrap()
        );
        assert!(
            db.renew_router_claim("chat:1", "router-a", 300)
                .await
                .unwrap()
        );

        let still_leased = db
            .claim_router_batch("chat:1", 10, "router-b", 250, 300)
            .await
            .unwrap();
        assert!(still_leased.events.is_empty());

        db.release_router_claim("chat:1", "router-a").await.unwrap();
        let next = db
            .claim_router_batch("chat:1", 10, "router-b", 301, 400)
            .await
            .unwrap();
        assert_eq!(next.events.len(), 1);
    }

    #[tokio::test]
    async fn a_bad_pending_row_does_not_block_the_good_rows() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db).await;
        let event = trigger("trig:1");
        db.save_trigger(&event).await.unwrap();
        db.enqueue_router_event("chat:1", &event.id, 10)
            .await
            .unwrap();
        db.enqueue_router_event("chat:1", "trig:missing", 11)
            .await
            .unwrap();

        let batch = db
            .claim_router_batch("chat:1", 10, "router-a", 100, 200)
            .await
            .unwrap();
        assert_eq!(batch.events.len(), 1);
        assert_eq!(batch.events[0].id, "trig:1");

        db.release_router_claim("chat:1", "router-a").await.unwrap();
        let pending = db.pending_router_batch("chat:1", 10).await.unwrap();
        assert_eq!(pending.events.len(), 1);
        assert_eq!(pending.events[0].id, "trig:1");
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
