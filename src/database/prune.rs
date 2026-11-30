//! Retention sweep for audit rows that are not part of any live state.
//!
//! Tickets, Threads, inputs, assignments, reports and Questions are the
//! authoritative history and are deliberately not pruned here. This module
//! only removes rows whose job is done: route decisions, turn traces, old
//! transcript turns, and dead outbox deliveries. It is exposed as the
//! `prune` binary so an operator decides when to run it.

use anyhow::Result;
use rusqlite::params;

use crate::database::Database;

/// Everything older than `before` (Unix milliseconds) is eligible.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrunePolicy {
    pub before: i64,
}

impl PrunePolicy {
    pub fn older_than(now: i64, days: u64) -> Self {
        let window = i64::try_from(days)
            .unwrap_or(i64::MAX)
            .saturating_mul(24 * 60 * 60 * 1_000);
        Self {
            before: now.saturating_sub(window),
        }
    }
}

/// How many rows each table lost.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PruneReport {
    pub route_decisions: usize,
    pub turn_traces: usize,
    pub messages: usize,
    pub dead_outbox: usize,
}

impl PruneReport {
    pub fn total(&self) -> usize {
        self.route_decisions + self.turn_traces + self.messages + self.dead_outbox
    }
}

impl Database {
    /// Delete audit and delivery rows older than `policy.before` in one
    /// transaction. Ticket state is never touched.
    pub async fn prune_before(&self, policy: PrunePolicy) -> Result<PruneReport> {
        self.write(move |conn| {
            let tx = conn.transaction()?;
            let route_decisions = tx.execute(
                "DELETE FROM route_decisions WHERE created_at < ?1",
                params![policy.before],
            )?;
            let turn_traces = tx.execute(
                "DELETE FROM turn_traces WHERE started_at < ?1",
                params![policy.before],
            )?;
            let messages = tx.execute(
                "DELETE FROM messages WHERE created_at < ?1",
                params![policy.before],
            )?;
            let dead_outbox = tx.execute(
                "DELETE FROM outbound_outbox
                  WHERE dead_at IS NOT NULL AND dead_at < ?1",
                params![policy.before],
            )?;
            tx.commit()?;
            Ok(PruneReport {
                route_decisions,
                turn_traces,
                messages,
                dead_outbox,
            })
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn memory_database() -> Database {
        let dir = crate::workspace::temp_base("prune");
        std::fs::create_dir_all(&dir).unwrap();
        Database::new(&dir.join("weftic.db")).await.unwrap()
    }

    #[tokio::test]
    async fn pruning_removes_only_rows_older_than_the_cutoff() {
        let database = memory_database().await;
        let old = 1_000;
        let fresh = 2_000;
        database
            .write(move |conn| {
                conn.execute(
                    "INSERT INTO route_decisions
                         (batch_id, decision_index, scope, action, status, created_at)
                     VALUES ('old', 0, 's', 'ignore', 'applied', ?1),
                            ('fresh', 0, 's', 'ignore', 'applied', ?2)",
                    params![old, fresh],
                )?;
                conn.execute(
                    "INSERT INTO messages
                         (session_key, turn_idx, step_idx, role, content, created_at)
                     VALUES ('k', 0, 0, 'user', 'old', ?1),
                            ('k', 1, 0, 'user', 'fresh', ?2)",
                    params![old, fresh],
                )?;
                conn.execute(
                    "INSERT INTO turn_traces
                         (session_key, turn_idx, status, started_at, duration_ms,
                          input_preview, step_count)
                     VALUES ('k', 0, 'ok', ?1, 1, 'old', 1),
                            ('k', 1, 'ok', ?2, 1, 'fresh', 1)",
                    params![old, fresh],
                )?;
                conn.execute(
                    "INSERT INTO outbound_outbox
                         (conversation_id, kind, next_attempt_at, created_at, dead_at)
                     VALUES ('c', 'text', ?1, ?1, ?1),
                            ('c', 'text', ?2, ?2, NULL)",
                    params![old, fresh],
                )?;
                Ok(())
            })
            .await
            .unwrap();

        let report = database
            .prune_before(PrunePolicy { before: 1_500 })
            .await
            .unwrap();
        assert_eq!(report.route_decisions, 1);
        assert_eq!(report.messages, 1);
        assert_eq!(report.turn_traces, 1);
        assert_eq!(report.dead_outbox, 1);
        assert_eq!(report.total(), 4);

        let remaining: i64 = database
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT (SELECT COUNT(*) FROM route_decisions)
                          + (SELECT COUNT(*) FROM messages)
                          + (SELECT COUNT(*) FROM turn_traces)
                          + (SELECT COUNT(*) FROM outbound_outbox)",
                    [],
                    |row| row.get(0),
                )?)
            })
            .await
            .unwrap();
        assert_eq!(remaining, 4);
    }

    #[tokio::test]
    async fn an_empty_database_prunes_nothing() {
        let database = memory_database().await;
        let report = database
            .prune_before(PrunePolicy { before: i64::MAX })
            .await
            .unwrap();
        assert_eq!(report, PruneReport::default());
    }
}
