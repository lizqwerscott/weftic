//! Durable outbound deliveries.
//!
//! A Router reply that the channel refused (an active message the QQ group does
//! not allow, a transient API failure) is not a failed decision: the events and
//! reports it covers are already answered. The delivery waits here instead and
//! the Router service retries it, so a message cannot disappear because the
//! platform said no once.

use anyhow::{Context, Result};
use rusqlite::{Connection, params};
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
    pub kind: DeliveryKind,
    pub text: Option<String>,
    pub path: Option<String>,
    pub caption: Option<String>,
    pub report_ids: Vec<String>,
    pub attempts: i64,
    pub created_at: i64,
}

/// What to enqueue. `text` and `path` are mutually exclusive, chosen by `kind`.
pub struct DeliveryDraft<'a> {
    pub conversation_id: &'a str,
    pub thread_id: Option<&'a str>,
    pub kind: DeliveryKind,
    pub text: Option<&'a str>,
    pub path: Option<&'a str>,
    pub caption: Option<&'a str>,
    pub report_ids: &'a [String],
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
                     kind            TEXT NOT NULL CHECK(kind IN ('text','file')),
                     text            TEXT,
                     path            TEXT,
                     caption         TEXT,
                     report_ids      TEXT NOT NULL DEFAULT '[]',
                     attempts        INTEGER NOT NULL DEFAULT 0,
                     next_attempt_at INTEGER NOT NULL,
                     last_error      TEXT,
                     created_at      INTEGER NOT NULL,
                     dead_at         INTEGER
                 );
                 CREATE INDEX IF NOT EXISTS outbound_outbox_due
                     ON outbound_outbox(dead_at, next_attempt_at);",
            )?;
            Ok(())
        })
        .await
    }

    /// Queue one delivery. Returns the new row id, or `None` when an equivalent
    /// delivery is already waiting: a retried decision must not send twice.
    pub async fn enqueue_outbound(&self, draft: DeliveryDraft<'_>) -> Result<Option<i64>> {
        if draft.conversation_id.is_empty() {
            anyhow::bail!("outbox delivery has no conversation");
        }
        let conversation_id = draft.conversation_id.to_string();
        let thread_id = draft.thread_id.map(str::to_owned);
        let kind = draft.kind.as_str().to_string();
        let text = draft.text.map(str::to_owned);
        let path = draft.path.map(str::to_owned);
        let caption = draft.caption.map(str::to_owned);
        let report_ids = serde_json::to_string(draft.report_ids)?;
        let attempts = draft.attempts;
        let next_attempt_at = draft.next_attempt_at;
        let last_error = draft.last_error.map(str::to_owned);
        let now = draft.now;
        self.write(move |conn| {
            if !report_ids.is_empty() && has_waiting(conn, &conversation_id, &report_ids)? {
                return Ok(None);
            }
            conn.execute(
                "INSERT INTO outbound_outbox
                     (conversation_id, thread_id, kind, text, path, caption,
                      report_ids, attempts, next_attempt_at, last_error, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                params![
                    conversation_id,
                    thread_id,
                    kind,
                    text,
                    path,
                    caption,
                    report_ids,
                    attempts,
                    next_attempt_at,
                    last_error,
                    now
                ],
            )?;
            Ok(Some(conn.last_insert_rowid()))
        })
        .await
    }

    /// Deliveries whose retry is due, oldest first.
    pub async fn due_outbound(&self, now: i64, limit: usize) -> Result<Vec<QueuedDelivery>> {
        let limit = i64::try_from(limit.max(1)).unwrap_or(i64::MAX);
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, conversation_id, thread_id, kind, text, path, caption,
                        report_ids, attempts, created_at
                   FROM outbound_outbox
                  WHERE dead_at IS NULL AND next_attempt_at <= ?1
                  ORDER BY next_attempt_at, id
                  LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![now, limit], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, Option<String>>(6)?,
                    row.get::<_, String>(7)?,
                    row.get::<_, i64>(8)?,
                    row.get::<_, i64>(9)?,
                ))
            })?;
            let mut deliveries = Vec::new();
            for row in rows {
                let (
                    id,
                    conversation_id,
                    thread_id,
                    kind,
                    text,
                    path,
                    caption,
                    report_ids,
                    attempts,
                    created_at,
                ) = row?;
                deliveries.push(QueuedDelivery {
                    id,
                    conversation_id,
                    thread_id,
                    kind: DeliveryKind::parse(&kind)?,
                    text,
                    path,
                    caption,
                    report_ids: parse_report_ids(&report_ids)?,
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

    pub async fn mark_outbound_sent(&self, id: i64) -> Result<()> {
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

    /// Undelivered rows, for diagnostics.
    pub async fn pending_outbound_count(&self) -> Result<i64> {
        self.read(|conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*) FROM outbound_outbox WHERE dead_at IS NULL",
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

fn parse_report_ids(raw: &str) -> Result<Vec<String>> {
    let value: Value =
        serde_json::from_str(raw).with_context(|| format!("outbox report_ids {raw}"))?;
    let ids = value
        .as_array()
        .context("outbox report_ids is not an array")?
        .iter()
        .map(|id| {
            id.as_str()
                .map(str::to_owned)
                .with_context(|| format!("outbox report id {id} is not a string"))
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
            kind: DeliveryKind::Text,
            text: Some(text),
            path: None,
            caption: None,
            report_ids: reports,
            attempts: 0,
            next_attempt_at: 100,
            last_error: None,
            now: 100,
        }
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
