//! Durable acknowledgements for attach/dispatch.
//!
//! An acknowledgement is part of the decision that consumes an event, not a
//! second message decision. It is written to an outbox in the same logical
//! action, then sent by the Router service. The unique trigger_id makes a
//! retried decision reuse the row instead of sending a second confirmation.

use anyhow::{Result, bail};
use rusqlite::{Connection, params};

use crate::database::Database;

/// The fields needed to enqueue one acknowledgement.
pub struct AckDraft<'a> {
    pub trigger_id: &'a str,
    pub ticket_id: &'a str,
    pub conversation_id: &'a str,
    pub thread_id: Option<&'a str>,
    pub text: &'a str,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AckRecord {
    pub id: String,
    pub trigger_id: String,
    pub ticket_id: String,
    pub conversation_id: String,
    pub thread_id: Option<String>,
    pub text: String,
    pub attempts: i64,
    pub created_at: i64,
}

impl Database {
    pub(crate) async fn init_router_ack_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS router_acks (
                     id              TEXT PRIMARY KEY,
                     trigger_id      TEXT NOT NULL,
                     ticket_id       TEXT NOT NULL,
                     conversation_id TEXT NOT NULL,
                     thread_id       TEXT,
                     text            TEXT NOT NULL,
                     status          TEXT NOT NULL DEFAULT 'pending'
                                     CHECK(status IN ('pending','sent','failed')),
                     message_id      TEXT,
                     attempts        INTEGER NOT NULL DEFAULT 0,
                     last_error      TEXT,
                     created_at      INTEGER NOT NULL,
                     sent_at         INTEGER,
                     UNIQUE(trigger_id, ticket_id, conversation_id)
                 );
                 CREATE INDEX IF NOT EXISTS router_acks_pending
                     ON router_acks(status, created_at);",
            )?;
            if has_single_column_unique_index(conn, "router_acks", "trigger_id")? {
                migrate_router_acks(conn)?;
            }
            Ok(())
        })
        .await
    }

    /// Enqueue one acknowledgement. A retried decision with the same trigger
    /// reuses the existing row, including a row that was already sent.
    pub async fn enqueue_ack(&self, draft: AckDraft<'_>) -> Result<bool> {
        if draft.trigger_id.is_empty() {
            bail!("acknowledgement has no trigger id");
        }
        if draft.text.trim().is_empty() {
            bail!("acknowledgement for {} is empty", draft.trigger_id);
        }
        let id = format!(
            "ack:{}:{}:{}",
            draft.trigger_id, draft.ticket_id, draft.conversation_id
        );
        let trigger_id = draft.trigger_id.to_string();
        let ticket_id = draft.ticket_id.to_string();
        let conversation_id = draft.conversation_id.to_string();
        let thread_id = draft.thread_id.map(str::to_owned);
        let text = draft.text.to_string();
        let now = draft.now;
        self.write(move |conn| {
            let changed = conn.execute(
                "INSERT INTO router_acks
                     (id, trigger_id, ticket_id, conversation_id, thread_id,
                      text, status, attempts, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending', 0, ?7)
                 ON CONFLICT(trigger_id, ticket_id, conversation_id) DO UPDATE SET
                     text = excluded.text,
                     thread_id = excluded.thread_id
                 WHERE router_acks.status IN ('pending','failed')
                   AND (router_acks.text <> excluded.text
                        OR router_acks.thread_id IS NOT excluded.thread_id)",
                params![
                    id,
                    trigger_id,
                    ticket_id,
                    conversation_id,
                    thread_id,
                    text,
                    now
                ],
            )?;
            Ok(changed > 0)
        })
        .await
    }

    /// Acknowledgements that still need a send attempt. Failed rows are retried
    /// a bounded number of times; a successful row is never selected again.
    pub async fn pending_acks(&self, limit: usize) -> Result<Vec<AckRecord>> {
        let limit = i64::try_from(limit.max(1)).unwrap_or(i64::MAX);
        self.read(move |conn| load_acks(conn, limit)).await
    }

    pub async fn mark_ack_sent(&self, id: &str, message_id: &str, at: i64) -> Result<()> {
        let id = id.to_string();
        let message_id = message_id.to_string();
        self.write(move |conn| {
            conn.execute(
                "UPDATE router_acks
                    SET status = 'sent', message_id = ?2, sent_at = ?3,
                        last_error = NULL
                  WHERE id = ?1",
                params![id, message_id, at],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn mark_ack_failed(&self, id: &str, error: &str) -> Result<()> {
        let id = id.to_string();
        let error = error.to_string();
        self.write(move |conn| {
            conn.execute(
                "UPDATE router_acks
                    SET status = 'failed', attempts = attempts + 1,
                        last_error = ?2
                  WHERE id = ?1",
                params![id, error],
            )?;
            Ok(())
        })
        .await
    }
}

fn has_single_column_unique_index(conn: &Connection, table: &str, column: &str) -> Result<bool> {
    let mut stmt = conn.prepare(&format!("PRAGMA index_list('{table}')"))?;
    let indexes = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(1)?, row.get::<_, i64>(2)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (name, unique) in indexes {
        if unique == 0 {
            continue;
        }
        let mut info = conn.prepare(&format!("PRAGMA index_info('{name}')"))?;
        let columns = info
            .query_map([], |row| row.get::<_, String>(2))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if columns.len() == 1 && columns[0] == column {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Older installs declared `trigger_id UNIQUE`, which swallowed a second
/// acknowledgement for the same trigger in another conversation. Rebuild the
/// table around `(trigger_id, ticket_id, conversation_id)` and keep every row.
fn migrate_router_acks(conn: &mut Connection) -> Result<()> {
    let tx = conn.transaction()?;
    tx.execute_batch(
        "ALTER TABLE router_acks RENAME TO router_acks_old;
         CREATE TABLE router_acks (
             id              TEXT PRIMARY KEY,
             trigger_id      TEXT NOT NULL,
             ticket_id       TEXT NOT NULL,
             conversation_id TEXT NOT NULL,
             thread_id       TEXT,
             text            TEXT NOT NULL,
             status          TEXT NOT NULL DEFAULT 'pending'
                             CHECK(status IN ('pending','sent','failed')),
             message_id      TEXT,
             attempts        INTEGER NOT NULL DEFAULT 0,
             last_error      TEXT,
             created_at      INTEGER NOT NULL,
             sent_at         INTEGER,
             UNIQUE(trigger_id, ticket_id, conversation_id)
         );
         INSERT INTO router_acks
             (id, trigger_id, ticket_id, conversation_id, thread_id, text,
              status, message_id, attempts, last_error, created_at, sent_at)
         SELECT id, trigger_id, ticket_id, conversation_id, thread_id, text,
                status, message_id, attempts, last_error, created_at, sent_at
           FROM router_acks_old;
         DROP TABLE router_acks_old;
         CREATE INDEX IF NOT EXISTS router_acks_pending
             ON router_acks(status, created_at);",
    )?;
    tx.commit()?;
    Ok(())
}

fn load_acks(conn: &Connection, limit: i64) -> Result<Vec<AckRecord>> {
    let mut stmt = conn.prepare(
        "SELECT id, trigger_id, ticket_id, conversation_id, thread_id,
                text, attempts, created_at
           FROM router_acks
          WHERE status IN ('pending','failed') AND attempts < 5
          ORDER BY created_at, id
          LIMIT ?1",
    )?;
    let rows = stmt.query_map([limit], |row| {
        Ok(AckRecord {
            id: row.get(0)?,
            trigger_id: row.get(1)?,
            ticket_id: row.get(2)?,
            conversation_id: row.get(3)?,
            thread_id: row.get(4)?,
            text: row.get(5)?,
            attempts: row.get(6)?,
            created_at: row.get(7)?,
        })
    })?;
    let mut acks = Vec::new();
    for row in rows {
        acks.push(row?);
    }
    Ok(acks)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_ack_is_unique_per_trigger_and_is_removed_after_sending() {
        let database = Database::in_memory().await.unwrap();
        let draft = || AckDraft {
            trigger_id: "trig:1",
            ticket_id: "ticket:1",
            conversation_id: "conv:1",
            thread_id: Some("thread:1"),
            text: "On it.",
            now: 10,
        };

        assert!(database.enqueue_ack(draft()).await.unwrap());
        assert!(!database.enqueue_ack(draft()).await.unwrap());

        let pending = database.pending_acks(20).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].text, "On it.");
        assert_eq!(pending[0].thread_id.as_deref(), Some("thread:1"));

        database
            .mark_ack_failed(&pending[0].id, "temporary failure")
            .await
            .unwrap();
        assert_eq!(database.pending_acks(20).await.unwrap().len(), 1);

        database
            .mark_ack_sent(&pending[0].id, "msg:1", 20)
            .await
            .unwrap();
        assert!(database.pending_acks(20).await.unwrap().is_empty());
        assert!(!database.enqueue_ack(draft()).await.unwrap());
    }

    #[test]
    fn migrating_an_old_ack_table_keeps_its_rows() {
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE router_acks (
                 id TEXT PRIMARY KEY,
                 trigger_id TEXT NOT NULL UNIQUE,
                 ticket_id TEXT NOT NULL,
                 conversation_id TEXT NOT NULL,
                 thread_id TEXT,
                 text TEXT NOT NULL,
                 status TEXT NOT NULL DEFAULT 'pending',
                 message_id TEXT,
                 attempts INTEGER NOT NULL DEFAULT 0,
                 last_error TEXT,
                 created_at INTEGER NOT NULL,
                 sent_at INTEGER
             );
             INSERT INTO router_acks
                 (id, trigger_id, ticket_id, conversation_id, text, created_at)
             VALUES ('ack:trig:1', 'trig:1', 'ticket:1', 'conv:1', 'On it.', 10);",
        )
        .unwrap();

        migrate_router_acks(&mut conn).unwrap();
        let rows: i64 = conn
            .query_row("SELECT COUNT(*) FROM router_acks", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 1);
        assert!(!has_single_column_unique_index(&conn, "router_acks", "trigger_id").unwrap());
        let text: String = conn
            .query_row(
                "SELECT text FROM router_acks WHERE id = 'ack:trig:1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(text, "On it.");
    }

    #[tokio::test]
    async fn a_pending_ack_takes_the_latest_text_and_a_new_conversation() {
        let database = Database::in_memory().await.unwrap();
        let draft = |text: &'static str, conversation: &'static str| AckDraft {
            trigger_id: "trig:1",
            ticket_id: "ticket:1",
            conversation_id: conversation,
            thread_id: Some("thread:1"),
            text,
            now: 10,
        };

        assert!(
            database
                .enqueue_ack(draft("On it.", "conv:1"))
                .await
                .unwrap()
        );
        assert!(
            database
                .enqueue_ack(draft("Revised.", "conv:1"))
                .await
                .unwrap()
        );
        assert!(
            database
                .enqueue_ack(draft("Other chat.", "conv:2"))
                .await
                .unwrap()
        );

        let mut pending = database.pending_acks(20).await.unwrap();
        pending.sort_by(|a, b| a.conversation_id.cmp(&b.conversation_id));
        assert_eq!(pending.len(), 2);
        assert_eq!(pending[0].text, "Revised.");
        assert_eq!(pending[1].conversation_id, "conv:2");

        database
            .mark_ack_sent(&pending[0].id, "msg:1", 20)
            .await
            .unwrap();
        assert!(
            !database
                .enqueue_ack(draft("Too late.", "conv:1"))
                .await
                .unwrap()
        );
        let pending = database.pending_acks(20).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].conversation_id, "conv:2");
    }

    #[tokio::test]
    async fn an_empty_acknowledgement_is_rejected() {
        let database = Database::in_memory().await.unwrap();
        let error = database
            .enqueue_ack(AckDraft {
                trigger_id: "trig:1",
                ticket_id: "ticket:1",
                conversation_id: "conv:1",
                thread_id: None,
                text: "  ",
                now: 10,
            })
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "acknowledgement for trig:1 is empty");
    }
}
