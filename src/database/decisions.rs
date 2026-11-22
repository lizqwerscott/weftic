//! Every soft-trigger decision the reply judge layer made, including the ones
//! that never reached the router.
//!
//! The access gate only stores "blocked" on the event; this table keeps the
//! why: which soft trigger fired, whether the judge said yes, and (when it did
//! not) whether that was a decline, a low confidence, a timeout, a parse
//! failure or a budget/cooldown skip.

use anyhow::Result;
use rusqlite::{OptionalExtension, params, types::Value};

use crate::database::Database;
use crate::event::Timestamp;

#[derive(Debug, Clone, PartialEq)]
pub struct ReplyDecision {
    pub id: i64,
    pub event_id: i64,
    pub thread_id: String,
    pub cause: String,
    pub outcome: String,
    pub notify: bool,
    pub confidence: Option<f64>,
    pub reason: String,
    pub created_at: i64,
}

impl Database {
    pub(crate) async fn init_reply_decision_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS reply_decisions (
                     id         INTEGER PRIMARY KEY AUTOINCREMENT,
                     event_id   INTEGER NOT NULL,
                     thread_id  TEXT NOT NULL,
                     cause      TEXT NOT NULL,
                     outcome    TEXT NOT NULL,
                     notify     INTEGER NOT NULL,
                     confidence REAL,
                     reason     TEXT NOT NULL,
                     created_at INTEGER NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS reply_decisions_thread
                     ON reply_decisions (thread_id, id);
                 CREATE INDEX IF NOT EXISTS reply_decisions_outcome
                     ON reply_decisions (outcome, id);",
            )?;
            Ok(())
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn append_reply_decision(
        &self,
        event_id: i64,
        thread: &str,
        cause: &str,
        outcome: &str,
        notify: bool,
        confidence: Option<f64>,
        reason: &str,
    ) -> Result<i64> {
        let thread = thread.to_owned();
        let cause = cause.to_owned();
        let outcome = outcome.to_owned();
        let reason = reason.to_owned();
        let now = Timestamp::now().as_millis();
        self.write(move |conn| {
            conn.execute(
                "INSERT INTO reply_decisions
                     (event_id, thread_id, cause, outcome, notify, confidence, reason, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    event_id,
                    thread,
                    cause,
                    outcome,
                    notify as i64,
                    confidence,
                    reason,
                    now
                ],
            )?;
            Ok(conn.last_insert_rowid())
        })
        .await
    }

    /// Newest decisions first. Every filter is optional.
    pub async fn reply_decisions(
        &self,
        thread: Option<&str>,
        outcome: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ReplyDecision>> {
        let mut sql = String::from(
            "SELECT id, event_id, thread_id, cause, outcome, notify, confidence, reason, created_at
               FROM reply_decisions
              WHERE 1 = 1",
        );
        let mut values: Vec<Value> = Vec::new();
        if let Some(thread) = thread {
            sql.push_str(" AND thread_id = ?");
            values.push(Value::Text(thread.to_owned()));
        }
        if let Some(outcome) = outcome {
            sql.push_str(" AND outcome = ?");
            values.push(Value::Text(outcome.to_owned()));
        }
        sql.push_str(" ORDER BY id DESC LIMIT ?");
        values.push(Value::Integer(limit as i64));

        self.read(move |conn| {
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(rusqlite::params_from_iter(values), |row| {
                Ok(ReplyDecision {
                    id: row.get(0)?,
                    event_id: row.get(1)?,
                    thread_id: row.get(2)?,
                    cause: row.get(3)?,
                    outcome: row.get(4)?,
                    notify: row.get::<_, i64>(5)? != 0,
                    confidence: row.get(6)?,
                    reason: row.get(7)?,
                    created_at: row.get(8)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// The newest decision for one event, if any.
    pub async fn reply_decision_for_event(&self, event_id: i64) -> Result<Option<ReplyDecision>> {
        self.read(move |conn| {
            let decision = conn
                .query_row(
                    "SELECT id, event_id, thread_id, cause, outcome, notify, confidence, reason, created_at
                       FROM reply_decisions
                      WHERE event_id = ?1
                      ORDER BY id DESC
                      LIMIT 1",
                    params![event_id],
                    |row| {
                        Ok(ReplyDecision {
                            id: row.get(0)?,
                            event_id: row.get(1)?,
                            thread_id: row.get(2)?,
                            cause: row.get(3)?,
                            outcome: row.get(4)?,
                            notify: row.get::<_, i64>(5)? != 0,
                            confidence: row.get(6)?,
                            reason: row.get(7)?,
                            created_at: row.get(8)?,
                        })
                    },
                )
                .optional()?;
            Ok(decision)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn decisions_round_trip_and_filter() {
        let database = Database::in_memory().await.unwrap();
        database
            .append_reply_decision(
                1,
                "telegram:-100:group",
                "name",
                "granted",
                true,
                Some(0.8),
                "asked the bot",
            )
            .await
            .unwrap();
        database
            .append_reply_decision(
                2,
                "telegram:-100:group",
                "heuristic",
                "timeout",
                false,
                None,
                "timed out after 4000ms",
            )
            .await
            .unwrap();
        database
            .append_reply_decision(
                3,
                "telegram:-200:group",
                "watch",
                "budget",
                false,
                None,
                "20 calls in 10 min",
            )
            .await
            .unwrap();

        let all = database.reply_decisions(None, None, 10).await.unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].event_id, 3);

        let thread = database
            .reply_decisions(Some("telegram:-100:group"), None, 10)
            .await
            .unwrap();
        assert_eq!(thread.len(), 2);

        let timeouts = database
            .reply_decisions(None, Some("timeout"), 10)
            .await
            .unwrap();
        assert_eq!(timeouts.len(), 1);
        assert_eq!(timeouts[0].cause, "heuristic");
        assert!(!timeouts[0].notify);
        assert_eq!(timeouts[0].confidence, None);

        let one = database
            .reply_decision_for_event(1)
            .await
            .unwrap()
            .expect("decision");
        assert!(one.notify);
        assert_eq!(one.confidence, Some(0.8));
    }
}
