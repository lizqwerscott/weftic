//! The legacy `legacy_threads` table: one row per event stream, plus the delivery target
//! needed to send back to it.

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use rusqlite::{OptionalExtension, params};
use serde_json;

use crate::channel::DeliveryTarget;
use crate::database::Database;
use crate::event::Event;
use crate::thread::{ThreadId, anchor_of, thread_of};

/// One legacy `legacy_threads` row plus the counters the webui lists it with.
#[derive(Debug, Clone)]
pub struct ThreadRow {
    pub thread_id: String,
    pub platform: String,
    pub container: String,
    pub anchor: String,
    pub target_json: String,
    pub created_at: i64,
    pub event_count: usize,
    pub last_event_at: Option<i64>,
    pub worker_count: usize,
    pub report_count: usize,
    pub subscribers: Vec<(String, String)>,
}

impl Database {
    pub(crate) async fn init_threads_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS legacy_threads (
                     thread_id   TEXT PRIMARY KEY,
                     platform    TEXT NOT NULL,
                     container   TEXT NOT NULL,
                     anchor      TEXT NOT NULL,
                     target_json TEXT NOT NULL,
                     created_at  INTEGER NOT NULL
                 );",
            )?;
            Ok(())
        })
        .await
    }

    /// Record the event's thread (idempotent) and return it.
    pub async fn ensure_thread(&self, event: &Event) -> Result<Option<ThreadId>> {
        let Some(thread) = thread_of(event) else {
            return Ok(None);
        };
        let crate::event::EventOrigin::Platform(platform) = &event.origin else {
            return Ok(None);
        };

        let anchor = anchor_of(event).unwrap_or_default();
        let platform_name = platform.target.channel().to_string();
        let container = format!(
            "{}:{}",
            platform.target.chat_type(),
            platform.target.target_id()
        );
        let target_json = serde_json::to_string(&platform.target)
            .context("serializing the thread's delivery target")?;
        let thread_id = thread.as_str().to_string();
        let created_at = now_millis();

        self.write(move |conn| {
            conn.execute(
                "INSERT OR IGNORE INTO legacy_threads
                     (thread_id, platform, container, anchor, target_json, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    thread_id,
                    platform_name,
                    container,
                    anchor,
                    target_json,
                    created_at
                ],
            )?;
            Ok(())
        })
        .await?;

        Ok(Some(thread))
    }

    /// Record a thread that no event derives on its own (a task thread): the
    /// chat comes from the target, the anchor from the thread key.
    pub async fn ensure_thread_for(
        &self,
        thread: &ThreadId,
        target: &DeliveryTarget,
    ) -> Result<()> {
        let anchor = percent_encoding::percent_decode_str(thread.anchor())
            .decode_utf8_lossy()
            .into_owned();
        let platform_name = target.channel().to_string();
        let container = format!("{}:{}", target.chat_type(), target.target_id());
        let target_json =
            serde_json::to_string(target).context("serializing the thread's delivery target")?;
        let thread_id = thread.as_str().to_string();
        let created_at = now_millis();

        self.write(move |conn| {
            conn.execute(
                "INSERT OR IGNORE INTO legacy_threads
                     (thread_id, platform, container, anchor, target_json, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    thread_id,
                    platform_name,
                    container,
                    anchor,
                    target_json,
                    created_at
                ],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn thread_target(&self, thread: &ThreadId) -> Result<Option<DeliveryTarget>> {
        let thread_id = thread.as_str().to_string();

        self.read(move |conn| {
            let target_json: Option<String> = conn
                .query_row(
                    "SELECT target_json FROM legacy_threads WHERE thread_id = ?1",
                    params![thread_id],
                    |row| row.get(0),
                )
                .optional()?;

            let Some(target_json) = target_json else {
                return Ok(None);
            };

            let target = serde_json::from_str(&target_json)
                .with_context(|| format!("deserializing the target of thread `{thread_id}`"))?;
            Ok(Some(target))
        })
        .await
    }

    /// Threads with the counters the webui shows, most recently active first.
    pub async fn list_threads(&self, limit: usize) -> Result<(usize, Vec<ThreadRow>)> {
        self.read(move |conn| {
            let total: i64 =
                conn.query_row("SELECT COUNT(*) FROM legacy_threads", [], |row| row.get(0))?;
            let mut stmt = conn.prepare(
                "SELECT t.thread_id, t.platform, t.container, t.anchor, t.target_json, t.created_at,
                        (SELECT COUNT(*) FROM events e WHERE e.thread_id = t.thread_id),
                        (SELECT MAX(e.created_at) FROM events e WHERE e.thread_id = t.thread_id),
                        (SELECT COUNT(*) FROM worker_state w WHERE w.thread_id = t.thread_id),
                        (SELECT COUNT(*) FROM worker_reports r WHERE r.thread_id = t.thread_id)
                   FROM legacy_threads t
                  ORDER BY COALESCE((SELECT MAX(e.created_at) FROM events e
                                      WHERE e.thread_id = t.thread_id), t.created_at) DESC,
                           t.thread_id LIMIT ?1",
            )?;
            let rows = stmt.query_map(params![limit as i64], |row| {
                Ok(ThreadRow {
                    thread_id: row.get(0)?,
                    platform: row.get(1)?,
                    container: row.get(2)?,
                    anchor: row.get(3)?,
                    target_json: row.get(4)?,
                    created_at: row.get(5)?,
                    event_count: row.get::<_, i64>(6)? as usize,
                    last_event_at: row.get(7)?,
                    worker_count: row.get::<_, i64>(8)? as usize,
                    report_count: row.get::<_, i64>(9)? as usize,
                    subscribers: Vec::new(),
                })
            })?;
            let mut rows = rows.collect::<rusqlite::Result<Vec<_>>>()?;
            for row in &mut rows {
                let mut subs = conn.prepare(
                    "SELECT subscriber_key, kind FROM thread_subscriptions
                      WHERE thread_id = ?1 ORDER BY created_at, subscriber_key",
                )?;
                row.subscribers = subs
                    .query_map(params![row.thread_id], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
            }
            Ok((total as usize, rows))
        })
        .await
    }

    /// One thread with its counters (or `None` when it was never recorded).
    pub async fn thread_row(&self, thread_id: &str) -> Result<Option<ThreadRow>> {
        let thread_id = thread_id.to_owned();
        let (_, rows) = self.list_threads(1_000_000).await?;
        Ok(rows.into_iter().find(|row| row.thread_id == thread_id))
    }

    /// The thread recorded for an event; a test/diagnostic reader until the
    /// dispatcher starts consuming it.
    pub async fn event_thread(&self, id: crate::event::EventId) -> Result<Option<String>> {
        self.read(move |conn| {
            let thread: Option<String> = conn
                .query_row(
                    "SELECT thread_id FROM events WHERE id = ?1",
                    params![id.0 as i64],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()?
                .flatten();
            Ok(thread)
        })
        .await
    }
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::event::{
        ActorRef, Delivery, Envelope, Event, EventOrigin, Part, PlatformEvent, PlatformKind,
        Timestamp,
    };
    use crate::thread::ThreadHint;

    fn group_event(topic: &str) -> Event {
        Event {
            delivery: Delivery::Durable,
            origin: EventOrigin::Platform(Box::new(PlatformEvent {
                kind: PlatformKind::Message,
                target: DeliveryTarget::group(Channel::Telegram, "default", "-100"),
                envelope: Envelope {
                    sender: ActorRef::new("member_1"),
                    sender_platform_id: "1".to_string(),
                    sender_name: None,
                    sender_is_bot: false,
                    bot: None,
                    date: Timestamp::from_millis(0),
                    edit_date: None,
                    reply_to: None,
                    external_reply: None,
                    quote: None,
                    forward: None,
                    mentions: vec![],
                    reply_markup: None,
                },
                message_id: Some("30".to_string()),
                platform_ref: None,
                quote_ref: None,
                thread: Some(ThreadHint {
                    topic: Some(topic.to_string()),
                }),
                parts: vec![Part::Text {
                    text: "hi".to_string(),
                    entities: vec![],
                }],
                dedup: None,
                raw: None,
            })),
        }
    }

    #[tokio::test]
    async fn ensure_thread_is_idempotent_and_keeps_the_target() {
        let database = Database::in_memory().await.unwrap();
        let event = group_event("42");

        let thread = database.ensure_thread(&event).await.unwrap().unwrap();
        let again = database.ensure_thread(&event).await.unwrap().unwrap();

        assert_eq!(thread, again);
        assert_eq!(
            database.thread_target(&thread).await.unwrap(),
            Some(DeliveryTarget::group(Channel::Telegram, "default", "-100"))
        );
    }

    #[tokio::test]
    async fn appending_an_event_records_its_thread() {
        let database = Database::in_memory().await.unwrap();
        let event = group_event("42");

        let crate::database::events::AppendOutcome::Appended(id) =
            database.append_event(&event).await.unwrap()
        else {
            panic!("first append must be new");
        };
        database.ensure_thread(&event).await.unwrap();

        assert_eq!(
            database.event_thread(id).await.unwrap().as_deref(),
            Some("telegram:group:default:-100:topic%3A42")
        );
    }

    #[tokio::test]
    async fn a_runtime_event_has_no_thread() {
        let database = Database::in_memory().await.unwrap();
        let event = Event {
            delivery: Delivery::Durable,
            origin: EventOrigin::Runtime(crate::event::RuntimeEvent {
                kind: crate::event::RuntimeKind::Heartbeat,
                origin: crate::event::InternalScope::Heartbeat,
                audience: None,
                correlation_id: None,
                body: String::new(),
            }),
        };

        assert!(database.ensure_thread(&event).await.unwrap().is_none());
    }
}
