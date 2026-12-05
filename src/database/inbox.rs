//! The pending-message queue behind full duplex.
//!
//! A session's inbox is what it still has to see: messages that arrived while
//! a turn was running (`step`) and messages that wait for the next turn
//! (`turn`). Rows hold the *rendered* text the transcript would carry; the raw
//! words a person typed stay in `events` as the single record of them.

use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use crate::database::Database;
use crate::event::EventId;

/// Where a pending message belongs: the running turn, or the next one.
pub const STEP: &str = "step";
pub const TURN: &str = "turn";

/// Milliseconds since the epoch: the unit every queue column uses.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or(0)
}

/// One row waiting for a session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingMessage {
    pub id: i64,
    pub body: String,
    pub source: String,
    pub event_id: Option<EventId>,
    /// The durable row this message stands for, when the producer can name one
    /// (a `TicketInput` id, for example). It lets the consumer mark exactly the
    /// rows it actually saw.
    pub source_key: Option<String>,
    /// Whether this row may start a turn on its own. `false` is an injection
    /// that only the running (or next) turn should see.
    pub wake: bool,
}

impl Database {
    pub(crate) async fn init_inbox_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS inbox (
                     id          INTEGER PRIMARY KEY,
                     session_key TEXT NOT NULL,
                     target      TEXT NOT NULL,
                     body        TEXT NOT NULL,
                     source      TEXT NOT NULL,
                     event_id    INTEGER,
                     source_key  TEXT,
                     wake        INTEGER NOT NULL DEFAULT 1,
                     created_at  INTEGER NOT NULL,
                     claimed_at  INTEGER
                 );
                 CREATE INDEX IF NOT EXISTS inbox_pending
                     ON inbox(session_key, claimed_at, target, id);
                 -- One row per event per session: a redelivered event must not
                 -- queue twice.
                 CREATE UNIQUE INDEX IF NOT EXISTS inbox_event
                     ON inbox(session_key, event_id) WHERE event_id IS NOT NULL;",
            )?;
            crate::database::ticket_workers::ensure_column(
                conn,
                "inbox",
                "wake",
                "INTEGER NOT NULL DEFAULT 1",
            )?;
            crate::database::ticket_workers::ensure_column(conn, "inbox", "source_key", "TEXT")?;
            conn.execute_batch(
                "CREATE UNIQUE INDEX IF NOT EXISTS inbox_source
                     ON inbox(session_key, source_key) WHERE source_key IS NOT NULL;",
            )?;
            Ok(())
        })
        .await
    }

    /// Queue one rendered message. False when this event is already queued for
    /// the session (the unique index rejects it).
    #[allow(clippy::too_many_arguments)]
    pub async fn enqueue_message(
        &self,
        session_key: &str,
        target: &str,
        body: &str,
        source: &str,
        event_id: Option<EventId>,
        source_key: Option<&str>,
        wake: bool,
        now: i64,
    ) -> Result<bool> {
        let session_key = session_key.to_string();
        let target = target.to_string();
        let body = body.to_string();
        let source = source.to_string();
        let source_key = source_key.map(str::to_string);
        self.write(move |conn| {
            let rows = conn.execute(
                "INSERT OR IGNORE INTO inbox
                     (session_key, target, body, source, event_id, source_key, wake, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    session_key,
                    target,
                    body,
                    source,
                    event_id.map(|id| id.0 as i64),
                    source_key,
                    if wake { 1 } else { 0 },
                    now
                ],
            )?;
            Ok(rows > 0)
        })
        .await
    }

    /// Take up to `limit` messages for a session, marking them claimed so no
    /// other claim can see them. The caller acks them once its turn is written.
    pub async fn claim_messages(
        &self,
        session_key: &str,
        target: &str,
        limit: usize,
        now: i64,
        require_wake: bool,
    ) -> Result<Vec<PendingMessage>> {
        let session_key = session_key.to_string();
        let target = target.to_string();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            let rows: Vec<PendingMessage> = {
                let mut statement = tx.prepare(
                    "SELECT id, body, source, event_id, source_key, wake FROM inbox
                     WHERE session_key = ?1 AND target = ?2 AND claimed_at IS NULL
                       AND (?4 = 0 OR wake = 1)
                     ORDER BY id LIMIT ?3",
                )?;
                statement
                    .query_map(
                        params![
                            session_key,
                            target,
                            limit as i64,
                            if require_wake { 1 } else { 0 }
                        ],
                        |row| {
                            Ok(PendingMessage {
                                id: row.get(0)?,
                                body: row.get(1)?,
                                source: row.get(2)?,
                                event_id: row
                                    .get::<_, Option<i64>>(3)?
                                    .map(|id| EventId(id as u64)),
                                source_key: row.get::<_, Option<String>>(4)?,
                                wake: row.get::<_, i64>(5)? != 0,
                            })
                        },
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?
            };
            for row in &rows {
                tx.execute(
                    "UPDATE inbox SET claimed_at = ?1 WHERE id = ?2",
                    params![now, row.id],
                )?;
            }
            tx.commit()?;
            Ok(rows)
        })
        .await
    }

    /// How many messages are still waiting (claimed or not) for a session.
    pub async fn pending_count(&self, session_key: &str, target: &str) -> Result<usize> {
        let session_key = session_key.to_string();
        let target = target.to_string();
        self.read(move |conn| {
            let count: Option<i64> = conn
                .query_row(
                    "SELECT COUNT(*) FROM inbox
                     WHERE session_key = ?1 AND target = ?2 AND claimed_at IS NULL",
                    params![session_key, target],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(count.unwrap_or(0) as usize)
        })
        .await
    }

    /// Which of these durable sources the session has already queued, claimed
    /// or not. A producer renders a batch item only when its source is absent,
    /// so one event or report never reaches the transcript twice.
    pub async fn queued_sources(
        &self,
        session_key: &str,
        keys: &[String],
    ) -> Result<std::collections::HashSet<String>> {
        let session_key = session_key.to_string();
        let keys = keys.to_vec();
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT source_key FROM inbox WHERE session_key = ?1 AND source_key IS NOT NULL",
            )?;
            let queued: std::collections::HashSet<String> = statement
                .query_map(params![session_key], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<_>>()?;
            Ok(keys
                .into_iter()
                .filter(|key| queued.contains(key))
                .collect())
        })
        .await
    }

    /// Forget messages whose turn is safely written.
    pub async fn ack_messages(&self, ids: &[i64]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let ids = ids.to_vec();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            for id in &ids {
                tx.execute("DELETE FROM inbox WHERE id = ?1", params![id])?;
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }

    /// Put claimed messages back in the queue: the turn that took them did not
    /// finish, so the next one has to see them.
    pub async fn restore_messages(&self, ids: &[i64]) -> Result<usize> {
        if ids.is_empty() {
            return Ok(0);
        }
        let ids = ids.to_vec();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            let mut restored = 0;
            for id in &ids {
                restored += tx.execute(
                    "UPDATE inbox SET claimed_at = NULL WHERE id = ?1",
                    params![id],
                )?;
            }
            tx.commit()?;
            Ok(restored)
        })
        .await
    }

    /// Un-claim everything a crash left claimed: at-least-once beats silent loss.
    pub async fn restore_all_messages(&self, session_key: Option<&str>) -> Result<usize> {
        let session_key = session_key.map(|key| key.to_string());
        self.write(move |conn| {
            let restored = match session_key {
                Some(key) => conn.execute(
                    "UPDATE inbox SET claimed_at = NULL WHERE claimed_at IS NOT NULL AND session_key = ?1",
                    params![key],
                )?,
                None => conn.execute(
                    "UPDATE inbox SET claimed_at = NULL WHERE claimed_at IS NOT NULL",
                    [],
                )?,
            };
            Ok(restored)
        })
        .await
    }

    /// Drop every message queued for a session (its worker is gone).
    pub async fn clear_messages(&self, session_key: &str) -> Result<usize> {
        let session_key = session_key.to_string();
        self.write(move |conn| {
            let removed = conn.execute(
                "DELETE FROM inbox WHERE session_key = ?1",
                params![session_key],
            )?;
            Ok(removed)
        })
        .await
    }

    /// Drop queued rows that stand for these durable sources and were never
    /// claimed. A turn that starts with the same inputs renders them itself, so
    /// a leftover steer row must not make the model see them twice.
    pub async fn clear_messages_by_sources(
        &self,
        session_key: &str,
        sources: &[String],
    ) -> Result<usize> {
        if sources.is_empty() {
            return Ok(0);
        }
        let session_key = session_key.to_string();
        let sources = sources.to_vec();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            let mut removed = 0;
            for source in &sources {
                removed += tx.execute(
                    "DELETE FROM inbox WHERE session_key = ?1 AND source_key = ?2 AND claimed_at IS NULL",
                    params![session_key, source],
                )?;
            }
            tx.commit()?;
            Ok(removed)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_source_key_dedupes_and_a_discard_only_removes_unclaimed_rows() {
        let database = Database::in_memory().await.unwrap();
        assert!(
            database
                .enqueue_message("s", STEP, "first", "message", None, Some("in1"), true, 1)
                .await
                .unwrap()
        );
        assert!(
            !database
                .enqueue_message("s", STEP, "second", "message", None, Some("in1"), true, 2)
                .await
                .unwrap()
        );
        let claimed = database
            .claim_messages("s", STEP, 10, 3, false)
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].source_key.as_deref(), Some("in1"));
        assert_eq!(
            database
                .clear_messages_by_sources("s", &["in1".to_string()])
                .await
                .unwrap(),
            0,
            "a claimed row belongs to the running turn",
        );
        database.restore_messages(&[claimed[0].id]).await.unwrap();
        assert_eq!(
            database
                .clear_messages_by_sources("s", &["in1".to_string()])
                .await
                .unwrap(),
            1,
        );
        assert!(
            database
                .claim_messages("s", STEP, 10, 4, false)
                .await
                .unwrap()
                .is_empty()
        );
    }
}
