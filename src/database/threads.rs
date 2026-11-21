//! The `threads` table: one row per event stream, plus the delivery target
//! needed to send back to it.

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use rusqlite::{OptionalExtension, params};
use serde_json;

use crate::channel::DeliveryTarget;
use crate::database::Database;
use crate::event::Event;
use crate::thread::{ThreadId, anchor_of, thread_of};

impl Database {
    pub(crate) async fn init_threads_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS threads (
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
                "INSERT OR IGNORE INTO threads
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

    pub async fn thread_target(&self, thread: &ThreadId) -> Result<Option<DeliveryTarget>> {
        let thread_id = thread.as_str().to_string();

        self.read(move |conn| {
            let target_json: Option<String> = conn
                .query_row(
                    "SELECT target_json FROM threads WHERE thread_id = ?1",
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
                thread: Some(ThreadHint {
                    topic: Some(topic.to_string()),
                    reply_root: None,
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
                scope: crate::event::InternalScope::Heartbeat,
                correlation_id: None,
            }),
        };

        assert!(database.ensure_thread(&event).await.unwrap().is_none());
    }
}
