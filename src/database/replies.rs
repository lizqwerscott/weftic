//! Self-evaluations of replies the router actually sent.
//!
//! These rows are calibration data, not a decision input: the judge keeps its
//! own thresholds, and the evaluator only records whether a delivered reply
//! fit the conversation.

use anyhow::Result;
use rusqlite::params;

use crate::database::Database;
use crate::event::Timestamp;

#[derive(Debug, Clone, PartialEq)]
pub struct ReplyEvaluation {
    pub id: i64,
    pub thread_id: String,
    pub reply: String,
    pub score: f64,
    pub reason: String,
    pub created_at: i64,
}

impl Database {
    pub(crate) async fn init_reply_eval_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS reply_evaluations (
                     id         INTEGER PRIMARY KEY AUTOINCREMENT,
                     thread_id  TEXT NOT NULL,
                     reply      TEXT NOT NULL,
                     score      REAL NOT NULL,
                     reason     TEXT NOT NULL,
                     created_at INTEGER NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS reply_evaluations_thread
                     ON reply_evaluations (thread_id, id);",
            )?;
            Ok(())
        })
        .await
    }

    pub async fn append_reply_evaluation(
        &self,
        thread: &str,
        reply: &str,
        score: f64,
        reason: &str,
    ) -> Result<i64> {
        let thread = thread.to_owned();
        let reply = reply.to_owned();
        let reason = reason.to_owned();
        let now = Timestamp::now().as_millis();
        self.write(move |conn| {
            conn.execute(
                "INSERT INTO reply_evaluations (thread_id, reply, score, reason, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![thread, reply, score, reason, now],
            )?;
            Ok(conn.last_insert_rowid())
        })
        .await
    }

    /// Newest evaluations, optionally restricted to one thread.
    pub async fn reply_evaluations(
        &self,
        thread: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ReplyEvaluation>> {
        let thread = thread.map(str::to_owned);
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, thread_id, reply, score, reason, created_at
                   FROM reply_evaluations
                  WHERE (?1 IS NULL OR thread_id = ?1)
                  ORDER BY id DESC
                  LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![thread, limit as i64], |row| {
                Ok(ReplyEvaluation {
                    id: row.get(0)?,
                    thread_id: row.get(1)?,
                    reply: row.get(2)?,
                    score: row.get(3)?,
                    reason: row.get(4)?,
                    created_at: row.get(5)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Newest evaluations for a thread, for tests and inspection.
    pub async fn reply_evaluations_for(&self, thread: &str) -> Result<Vec<ReplyEvaluation>> {
        let thread = thread.to_owned();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, thread_id, reply, score, reason, created_at
                   FROM reply_evaluations
                  WHERE thread_id = ?1
                  ORDER BY id ASC",
            )?;
            let rows = stmt.query_map(params![thread], |row| {
                Ok(ReplyEvaluation {
                    id: row.get(0)?,
                    thread_id: row.get(1)?,
                    reply: row.get(2)?,
                    score: row.get(3)?,
                    reason: row.get(4)?,
                    created_at: row.get(5)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_evaluation_round_trips() {
        let database = Database::in_memory().await.unwrap();
        let id = database
            .append_reply_evaluation("telegram:-100:group", "在的", 0.8, "answered directly")
            .await
            .unwrap();
        assert_eq!(id, 1);

        let rows = database
            .reply_evaluations_for("telegram:-100:group")
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].reply, "在的");
        assert_eq!(rows[0].score, 0.8);
        assert_eq!(rows[0].reason, "answered directly");
    }
}
