//! Durable outbound deliveries.
//!
//! A Router reply that the channel refused (an active message the QQ group does
//! not allow, a transient API failure) is not a failed decision: the events and
//! reports it covers are already answered. The delivery waits here instead and
//! the Router service retries it, so a message cannot disappear because the
//! platform said no once.

use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::database::Database;

/// How a queued delivery reaches the chat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryKind {
    Text,
    File,
}

impl DeliveryKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::File => "file",
        }
    }

    fn parse(raw: &str) -> Result<Self> {
        match raw {
            "text" => Ok(Self::Text),
            "file" => Ok(Self::File),
            other => anyhow::bail!("outbox row has unknown delivery kind {other}"),
        }
    }
}

/// One delivery waiting for a channel that will accept it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedDelivery {
    pub id: i64,
    pub conversation_id: String,
    pub thread_id: Option<String>,
    /// Platform message id this delivery answers, when the Router asked to
    /// quote one.
    pub reply_key: Option<String>,
    pub kind: DeliveryKind,
    pub text: Option<String>,
    pub path: Option<String>,
    pub caption: Option<String>,
    pub report_ids: Vec<String>,
    /// Questions whose asked_message_ref must be filled when this retry wins.
    pub question_ids: Vec<String>,
    pub attempts: i64,
    pub created_at: i64,
}

/// State of one keyed outbox row, used to suppress a duplicate send when a
/// decision is retried after its audit write failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutboxState {
    pub id: i64,
    pub sent_at: Option<i64>,
    pub dead_at: Option<i64>,
}

/// One delivery that exhausted its retries and will never be sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadDelivery {
    pub id: i64,
    pub conversation_id: String,
    pub kind: String,
    pub text: Option<String>,
    pub path: Option<String>,
    pub report_ids: Vec<String>,
    pub question_ids: Vec<String>,
    pub attempts: i64,
    pub last_error: Option<String>,
    pub dead_at: Option<i64>,
}

/// What to enqueue. `text` and `path` are mutually exclusive, chosen by `kind`.
pub struct DeliveryDraft<'a> {
    pub conversation_id: &'a str,
    pub thread_id: Option<&'a str>,
    /// Platform message id the sent message should quote.
    pub reply_key: Option<&'a str>,
    pub kind: DeliveryKind,
    pub text: Option<&'a str>,
    pub path: Option<&'a str>,
    pub caption: Option<&'a str>,
    pub report_ids: &'a [String],
    pub question_ids: &'a [String],
    /// Stable key for the decision that produced this delivery. Reusing a key
    /// makes a retried decision reuse the existing row instead of sending again.
    pub idempotency_key: Option<&'a str>,
    pub attempts: i64,
    pub next_attempt_at: i64,
    pub last_error: Option<&'a str>,
    pub now: i64,
}

impl Database {
    pub(crate) async fn init_outbound_outbox_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS outbound_outbox (
                     id              INTEGER PRIMARY KEY AUTOINCREMENT,
                     conversation_id TEXT NOT NULL,
                     thread_id       TEXT,
                     reply_key       TEXT,
                     kind            TEXT NOT NULL CHECK(kind IN ('text','file')),
                     text            TEXT,
                     path            TEXT,
                     caption         TEXT,
                     report_ids      TEXT NOT NULL DEFAULT '[]',
                     question_ids    TEXT NOT NULL DEFAULT '[]',
                     attempts        INTEGER NOT NULL DEFAULT 0,
                     next_attempt_at INTEGER NOT NULL,
                     last_error      TEXT,
                     created_at      INTEGER NOT NULL,
                     dead_at         INTEGER,
                     sent_at         INTEGER,
                     idempotency_key TEXT
                 );
                 CREATE INDEX IF NOT EXISTS outbound_outbox_due
                     ON outbound_outbox(dead_at, next_attempt_at);
                 CREATE UNIQUE INDEX IF NOT EXISTS outbound_outbox_key
                     ON outbound_outbox(idempotency_key)
                  WHERE idempotency_key IS NOT NULL;",
            )?;
            crate::database::ticket_workers::ensure_column(
                conn,
                "outbound_outbox",
                "question_ids",
                "TEXT NOT NULL DEFAULT '[]'",
            )?;
            crate::database::ticket_workers::ensure_column(
                conn,
                "outbound_outbox",
                "sent_at",
                "INTEGER",
            )?;
            crate::database::ticket_workers::ensure_column(
                conn,
                "outbound_outbox",
                "reply_key",
                "TEXT",
            )?;
            crate::database::ticket_workers::ensure_column(
                conn,
                "outbound_outbox",
                "idempotency_key",
                "TEXT",
            )?;
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS outbound_outbox_key
                     ON outbound_outbox(idempotency_key)
                  WHERE idempotency_key IS NOT NULL",
                [],
            )?;
            Ok(())
        })
        .await
    }

    /// Queue one delivery and report whether this call inserted the row. A
    /// keyed row that already exists is returned with `inserted = false`, so
    /// the caller can skip the send and let the existing row finish.
    pub async fn reserve_outbound(&self, draft: DeliveryDraft<'_>) -> Result<Option<(i64, bool)>> {
        if draft.conversation_id.is_empty() {
            anyhow::bail!("outbox delivery has no conversation");
        }
        let conversation_id = draft.conversation_id.to_string();
        let thread_id = draft.thread_id.map(str::to_owned);
        let reply_key = draft.reply_key.map(str::to_owned);
        let kind = draft.kind.as_str().to_string();
        let text = draft.text.map(str::to_owned);
        let path = draft.path.map(str::to_owned);
        let caption = draft.caption.map(str::to_owned);
        let has_reports = !draft.report_ids.is_empty();
        let report_ids = serde_json::to_string(draft.report_ids)?;
        let question_ids = serde_json::to_string(draft.question_ids)?;
        let idempotency_key = draft.idempotency_key.map(str::to_owned);
        let attempts = draft.attempts;
        let next_attempt_at = draft.next_attempt_at;
        let last_error = draft.last_error.map(str::to_owned);
        let now = draft.now;
        self.write(move |conn| {
            if has_reports && has_waiting(conn, &conversation_id, &report_ids)? {
                return Ok(None);
            }
            let changed = conn.execute(
                "INSERT OR IGNORE INTO outbound_outbox
                     (conversation_id, thread_id, reply_key, kind, text, path, caption,
                      report_ids, question_ids, attempts, next_attempt_at, last_error,
                      created_at, idempotency_key)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                params![
                    conversation_id,
                    thread_id,
                    reply_key,
                    kind,
                    text,
                    path,
                    caption,
                    report_ids,
                    question_ids,
                    attempts,
                    next_attempt_at,
                    last_error,
                    now,
                    idempotency_key
                ],
            )?;
            if changed == 0 {
                let existing = conn.query_row(
                    "SELECT id FROM outbound_outbox WHERE idempotency_key = ?1",
                    params![idempotency_key],
                    |row| row.get(0),
                )?;
                return Ok(Some((existing, false)));
            }
            Ok(Some((conn.last_insert_rowid(), true)))
        })
        .await
    }

    /// Queue one delivery. Returns the row id, or `None` when an equivalent
    /// delivery is already waiting: a retried decision must not send twice.
    pub async fn enqueue_outbound(&self, draft: DeliveryDraft<'_>) -> Result<Option<i64>> {
        Ok(self
            .reserve_outbound(draft)
            .await?
            .map(|(id, _inserted)| id))
    }

    /// Deliveries whose retry is due, oldest first.
    pub async fn due_outbound(&self, now: i64, limit: usize) -> Result<Vec<QueuedDelivery>> {
        let limit = i64::try_from(limit.max(1)).unwrap_or(i64::MAX);
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, conversation_id, thread_id, reply_key, kind, text, path, caption,
                        report_ids, question_ids, attempts, created_at
                   FROM outbound_outbox
                  WHERE dead_at IS NULL AND sent_at IS NULL AND next_attempt_at <= ?1
                  ORDER BY next_attempt_at, id
                  LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![now, limit], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, Option<String>>(6)?,
                    row.get::<_, Option<String>>(7)?,
                    row.get::<_, String>(8)?,
                    row.get::<_, String>(9)?,
                    row.get::<_, i64>(10)?,
                    row.get::<_, i64>(11)?,
                ))
            })?;
            let mut deliveries = Vec::new();
            for row in rows {
                let (
                    id,
                    conversation_id,
                    thread_id,
                    reply_key,
                    kind,
                    text,
                    path,
                    caption,
                    report_ids,
                    question_ids,
                    attempts,
                    created_at,
                ) = row?;
                deliveries.push(QueuedDelivery {
                    id,
                    conversation_id,
                    thread_id,
                    reply_key,
                    kind: DeliveryKind::parse(&kind)?,
                    text,
                    path,
                    caption,
                    report_ids: parse_ids(&report_ids, "report_ids")?,
                    question_ids: parse_ids(&question_ids, "question_ids")?,
                    attempts,
                    created_at,
                });
            }
            Ok(deliveries)
        })
        .await
    }

    /// A new inbound message reopens the channel's reply window, so a delivery
    /// waiting on that window need not wait out its backoff.
    pub async fn expedite_outbound(&self, conversation_id: &str, now: i64) -> Result<usize> {
        let conversation_id = conversation_id.to_string();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE outbound_outbox
                    SET next_attempt_at = ?2
                  WHERE conversation_id = ?1 AND dead_at IS NULL AND next_attempt_at > ?2",
                params![conversation_id, now],
            )?;
            Ok(changed)
        })
        .await
    }

    /// Mark the row delivered but keep it until the route decision is audited.
    /// A retry of the same decision can then see `sent_at` and skip the send.
    pub async fn mark_outbound_sent(&self, id: i64, at: i64) -> Result<()> {
        self.write(move |conn| {
            conn.execute(
                "UPDATE outbound_outbox SET sent_at = ?2 WHERE id = ?1",
                params![id, at],
            )?;
            Ok(())
        })
        .await
    }

    /// Delete a keyed row after its decision audit committed. Rows that have
    /// not been sent are left for the retry loop.
    pub async fn finish_outbound(&self, key: &str) -> Result<usize> {
        let key = key.to_string();
        self.write(move |conn| {
            let changed = conn.execute(
                "DELETE FROM outbound_outbox
                  WHERE idempotency_key = ?1 AND sent_at IS NOT NULL",
                params![key],
            )?;
            Ok(changed)
        })
        .await
    }

    /// Look up a keyed row to decide whether a decision was already delivered.
    pub async fn outbound_by_key(&self, key: &str) -> Result<Option<OutboxState>> {
        let key = key.to_string();
        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT id, sent_at, dead_at FROM outbound_outbox
                      WHERE idempotency_key = ?1",
                    params![key],
                    |row| {
                        Ok(OutboxState {
                            id: row.get(0)?,
                            sent_at: row.get(1)?,
                            dead_at: row.get(2)?,
                        })
                    },
                )
                .optional()?)
        })
        .await
    }

    /// Remove a row that can never be delivered. Used when the first attempt
    /// fails fatally before any retry is scheduled.
    pub async fn delete_outbound(&self, id: i64) -> Result<()> {
        self.write(move |conn| {
            conn.execute("DELETE FROM outbound_outbox WHERE id = ?1", params![id])?;
            Ok(())
        })
        .await
    }

    /// Record a failed attempt and when to try again.
    pub async fn mark_outbound_retry(
        &self,
        id: i64,
        error: &str,
        next_attempt_at: i64,
    ) -> Result<()> {
        let error = error.to_string();
        self.write(move |conn| {
            conn.execute(
                "UPDATE outbound_outbox
                    SET attempts = attempts + 1, last_error = ?2, next_attempt_at = ?3
                  WHERE id = ?1",
                params![id, error, next_attempt_at],
            )?;
            Ok(())
        })
        .await
    }

    /// Give up on one delivery. The row stays for the WebUI / SQL audit instead
    /// of vanishing silently.
    pub async fn mark_outbound_dead(&self, id: i64, error: &str, at: i64) -> Result<()> {
        let error = error.to_string();
        self.write(move |conn| {
            conn.execute(
                "UPDATE outbound_outbox
                    SET attempts = attempts + 1, last_error = ?2, dead_at = ?3
                  WHERE id = ?1",
                params![id, error, at],
            )?;
            Ok(())
        })
        .await
    }

    /// Number of rows that exhausted their retries. Non-zero means user-visible
    /// output was lost and someone needs to inspect the payload.
    pub async fn dead_outbound_count(&self) -> Result<i64> {
        self.read(|conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*) FROM outbound_outbox WHERE dead_at IS NOT NULL",
                [],
                |row| row.get(0),
            )?)
        })
        .await
    }

    /// Most recent dead deliveries, for the operator panel.
    pub async fn dead_outbound(&self, limit: usize) -> Result<Vec<DeadDelivery>> {
        self.read(move |conn| {
            let limit = i64::try_from(limit).unwrap_or(i64::MAX);
            let mut stmt = conn.prepare(
                "SELECT id, conversation_id, kind, text, path, report_ids, question_ids,
                        attempts, last_error, dead_at
                   FROM outbound_outbox
                  WHERE dead_at IS NOT NULL
                  ORDER BY dead_at DESC, id DESC
                  LIMIT ?1",
            )?;
            let rows = stmt.query_map(params![limit], |row| {
                let report_ids: String = row.get(5)?;
                let question_ids: String = row.get(6)?;
                Ok(DeadDelivery {
                    id: row.get(0)?,
                    conversation_id: row.get(1)?,
                    kind: row.get(2)?,
                    text: row.get(3)?,
                    path: row.get(4)?,
                    report_ids: serde_json::from_str(&report_ids).unwrap_or_default(),
                    question_ids: serde_json::from_str(&question_ids).unwrap_or_default(),
                    attempts: row.get(7)?,
                    last_error: row.get(8)?,
                    dead_at: row.get(9)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Put a dead row back into the due queue. The row keeps its idempotency
    /// key, so an earlier successful send still suppresses a duplicate.
    pub async fn requeue_dead_outbound(&self, id: i64, now: i64) -> Result<bool> {
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE outbound_outbox
                    SET dead_at = NULL, attempts = 0, next_attempt_at = ?2, last_error = NULL
                  WHERE id = ?1 AND dead_at IS NOT NULL",
                params![id, now],
            )?;
            Ok(changed > 0)
        })
        .await
    }

    /// Put the oldest dead rows back into the due queue, up to `limit`.
    ///
    /// This is the operator's compensation path: dead deliveries are never
    /// re-sent automatically, because the payload may be stale by the time
    /// someone notices. Requeue is explicit and keeps every idempotency key.
    pub async fn requeue_dead_outbound_bulk(&self, limit: usize, now: i64) -> Result<usize> {
        self.write(move |conn| {
            let limit = i64::try_from(limit).unwrap_or(i64::MAX);
            let changed = conn.execute(
                "UPDATE outbound_outbox
                    SET dead_at = NULL, attempts = 0, next_attempt_at = ?1, last_error = NULL
                  WHERE id IN (
                        SELECT id FROM outbound_outbox
                         WHERE dead_at IS NOT NULL
                         ORDER BY dead_at, id
                         LIMIT ?2
                  )",
                params![now, limit],
            )?;
            Ok(changed)
        })
        .await
    }

    /// Undelivered rows, for diagnostics.
    pub async fn pending_outbound_count(&self) -> Result<i64> {
        self.read(|conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*) FROM outbound_outbox
                  WHERE dead_at IS NULL AND sent_at IS NULL",
                [],
                |row| row.get(0),
            )?)
        })
        .await
    }
}

fn has_waiting(conn: &Connection, conversation_id: &str, report_ids: &str) -> Result<bool> {
    let count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM outbound_outbox
          WHERE conversation_id = ?1 AND report_ids = ?2 AND dead_at IS NULL",
        params![conversation_id, report_ids],
        |row| row.get(0),
    )?;
    Ok(count > 0)
}

fn parse_ids(raw: &str, field: &str) -> Result<Vec<String>> {
    let value: Value =
        serde_json::from_str(raw).with_context(|| format!("outbox {field} {raw}"))?;
    let ids = value
        .as_array()
        .with_context(|| format!("outbox {field} is not an array"))?
        .iter()
        .map(|id| {
            id.as_str()
                .map(str::to_owned)
                .with_context(|| format!("outbox {field} item {id} is not a string"))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn db() -> Database {
        Database::in_memory().await.unwrap()
    }

    fn draft<'a>(
        conversation_id: &'a str,
        text: &'a str,
        reports: &'a [String],
    ) -> DeliveryDraft<'a> {
        DeliveryDraft {
            conversation_id,
            thread_id: Some("th1"),
            reply_key: None,
            kind: DeliveryKind::Text,
            text: Some(text),
            path: None,
            caption: None,
            report_ids: reports,
            question_ids: &[],
            idempotency_key: None,
            attempts: 0,
            next_attempt_at: 100,
            last_error: None,
            now: 100,
        }
    }

    #[tokio::test]
    async fn a_queued_reply_keeps_the_message_it_quotes() {
        let database = db().await;
        let id = database
            .enqueue_outbound(DeliveryDraft {
                reply_key: Some("77"),
                ..draft("conv:1", "hi", &[])
            })
            .await
            .unwrap()
            .unwrap();
        let due = database.due_outbound(100, 10).await.unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].id, id);
        assert_eq!(due[0].reply_key.as_deref(), Some("77"));
    }

    #[tokio::test]
    async fn a_queued_delivery_is_due_after_its_retry_time() {
        let database = db().await;
        assert_eq!(
            database
                .enqueue_outbound(draft("conv:1", "hi", &[]))
                .await
                .unwrap(),
            Some(1)
        );
        assert!(database.due_outbound(99, 10).await.unwrap().is_empty());
        let due = database.due_outbound(100, 10).await.unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].text.as_deref(), Some("hi"));
    }

    #[tokio::test]
    async fn the_same_report_is_not_queued_twice() {
        let database = db().await;
        let reports = vec!["report:1".to_string()];
        assert!(
            database
                .enqueue_outbound(draft("conv:1", "第一版", &reports))
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            database
                .enqueue_outbound(draft("conv:1", "第二版", &reports))
                .await
                .unwrap(),
            None
        );
        assert_eq!(database.pending_outbound_count().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn a_dead_delivery_is_visible_and_can_be_requeued() {
        let database = db().await;
        let id = database
            .enqueue_outbound(draft("conv:1", "lost", &[]))
            .await
            .unwrap()
            .unwrap();
        database
            .mark_outbound_dead(id, "no permission", 200)
            .await
            .unwrap();
        assert_eq!(database.dead_outbound_count().await.unwrap(), 1);
        let dead = database.dead_outbound(10).await.unwrap();
        assert_eq!(dead.len(), 1);
        assert_eq!(dead[0].id, id);
        assert_eq!(dead[0].kind, "text");
        assert_eq!(dead[0].last_error.as_deref(), Some("no permission"));
        assert!(database.requeue_dead_outbound(id, 300).await.unwrap());
        assert_eq!(database.dead_outbound_count().await.unwrap(), 0);
        let due = database.due_outbound(300, 10).await.unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].id, id);
    }

    #[tokio::test]
    async fn a_bulk_requeue_only_touches_the_oldest_dead_rows() {
        let database = db().await;
        let first = database
            .enqueue_outbound(draft("conv:1", "first", &[]))
            .await
            .unwrap()
            .unwrap();
        let second = database
            .enqueue_outbound(draft("conv:1", "second", &[]))
            .await
            .unwrap()
            .unwrap();
        database
            .mark_outbound_dead(first, "no permission", 200)
            .await
            .unwrap();
        database
            .mark_outbound_dead(second, "no permission", 201)
            .await
            .unwrap();

        assert_eq!(
            database.requeue_dead_outbound_bulk(1, 300).await.unwrap(),
            1
        );
        assert_eq!(database.dead_outbound_count().await.unwrap(), 1);
        let due = database.due_outbound(300, 10).await.unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].id, first);
        assert_eq!(due[0].attempts, 0);
        assert!(database.dead_outbound(10).await.unwrap()[0].id == second);
    }

    #[tokio::test]
    async fn a_keyed_delivery_is_reserved_only_once() {
        let database = db().await;
        let mut first = draft("conv:1", "hi", &[]);
        first.idempotency_key = Some("message:test");
        let (id, inserted) = database.reserve_outbound(first).await.unwrap().unwrap();
        assert!(inserted);
        let mut second = draft("conv:1", "hi", &[]);
        second.idempotency_key = Some("message:test");
        let (same, inserted) = database.reserve_outbound(second).await.unwrap().unwrap();
        assert_eq!(same, id);
        assert!(!inserted);
        assert_eq!(database.pending_outbound_count().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn a_retry_pushes_the_delivery_into_the_future() {
        let database = db().await;
        let id = database
            .enqueue_outbound(draft("conv:1", "hi", &[]))
            .await
            .unwrap()
            .unwrap();
        database
            .mark_outbound_retry(id, "boom", 5_000)
            .await
            .unwrap();
        assert!(database.due_outbound(4_999, 10).await.unwrap().is_empty());
        let due = database.due_outbound(5_000, 10).await.unwrap();
        assert_eq!(due[0].attempts, 1);
    }

    #[tokio::test]
    async fn a_dead_delivery_is_kept_but_never_due_again() {
        let database = db().await;
        let id = database
            .enqueue_outbound(draft("conv:1", "hi", &[]))
            .await
            .unwrap()
            .unwrap();
        database
            .mark_outbound_dead(id, "no permission", 100)
            .await
            .unwrap();
        assert!(database.due_outbound(9_999, 10).await.unwrap().is_empty());
        assert_eq!(database.pending_outbound_count().await.unwrap(), 0);
    }
}
