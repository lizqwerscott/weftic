//! Transport-level burst grouping before the Ticket runtime sees an event.
//!
//! A burst is a short, ordered run of messages from the same sender in the same
//! conversation/topic. It is deliberately a transport concern: it does not know
//! about Threads, Tickets or query/work semantics. Sealing a burst produces one
//! batch that ingest routes exactly once.

use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use crate::database::Database;
use crate::event::{Event, EventId, EventOrigin, Part, PlatformEvent, PlatformKind};

/// Timing and size limits for one burst.
#[derive(Debug, Clone, Copy)]
pub struct BurstSettings {
    pub text_settle_ms: i64,
    pub media_settle_ms: i64,
    pub text_hard_cap_ms: i64,
    pub media_hard_cap_ms: i64,
    pub max_events: usize,
}

impl Default for BurstSettings {
    fn default() -> Self {
        Self {
            text_settle_ms: 8_000,
            media_settle_ms: 15_000,
            text_hard_cap_ms: 30_000,
            media_hard_cap_ms: 60_000,
            max_events: 50,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Burst {
    pub id: String,
    pub conversation_id: String,
    pub scope: String,
    pub sender: String,
    pub platform_thread: String,
    pub first_at: i64,
    pub last_at: i64,
    pub settle_at: i64,
    pub hard_cap_at: i64,
    pub sealed_at: Option<i64>,
    pub flushed_at: Option<i64>,
    pub attempts: i64,
    pub next_attempt_at: i64,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BurstEvent {
    pub event_id: EventId,
    pub at: i64,
    pub addressed: bool,
    pub has_media: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BurstAppend {
    /// The event joined an open burst and will be routed when it seals.
    Buffered { burst_id: String },
    /// This event is not eligible for transport grouping; ingest it now.
    NotBurstable,
}

impl Database {
    pub(crate) async fn init_burst_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS bursts (
                     id                TEXT PRIMARY KEY,
                     conversation_id   TEXT NOT NULL,
                     scope             TEXT NOT NULL,
                     sender            TEXT NOT NULL,
                     platform_thread   TEXT NOT NULL DEFAULT '',
                     first_at          INTEGER NOT NULL,
                     last_at           INTEGER NOT NULL,
                     settle_at         INTEGER NOT NULL,
                     hard_cap_at       INTEGER NOT NULL,
                     sealed_at         INTEGER,
                     flushed_at        INTEGER,
                     attempts          INTEGER NOT NULL DEFAULT 0,
                     next_attempt_at   INTEGER NOT NULL DEFAULT 0,
                     last_error        TEXT
                 );
                 CREATE UNIQUE INDEX IF NOT EXISTS bursts_open
                     ON bursts(conversation_id, sender, platform_thread)
                     WHERE sealed_at IS NULL AND flushed_at IS NULL;
                 CREATE INDEX IF NOT EXISTS bursts_due
                     ON bursts(flushed_at, next_attempt_at, settle_at, hard_cap_at);
                 CREATE TABLE IF NOT EXISTS burst_events (
                     burst_id   TEXT NOT NULL REFERENCES bursts(id) ON DELETE CASCADE,
                     event_id   INTEGER NOT NULL,
                     at         INTEGER NOT NULL,
                     addressed  INTEGER NOT NULL CHECK(addressed IN (0, 1)),
                     has_media  INTEGER NOT NULL CHECK(has_media IN (0, 1)),
                     PRIMARY KEY(burst_id, event_id)
                 );
                 CREATE INDEX IF NOT EXISTS burst_events_event ON burst_events(event_id);",
            )?;
            Ok(())
        })
        .await
    }

    /// Add one event to the open burst for its sender and conversation, or
    /// start a new burst. The event itself is already durable in events.
    pub async fn append_to_burst(
        &self,
        event: &Event,
        event_id: EventId,
        scope: &str,
        addressed: bool,
        settings: &BurstSettings,
        now: i64,
    ) -> Result<BurstAppend> {
        if scope.is_empty() {
            return Ok(BurstAppend::NotBurstable);
        }
        let EventOrigin::Platform(platform) = &event.origin else {
            return Ok(BurstAppend::NotBurstable);
        };
        if platform.kind != PlatformKind::Message || platform.envelope.sender_is_bot {
            return Ok(BurstAppend::NotBurstable);
        }
        let sender = burst_sender(platform);
        if sender.is_empty() {
            return Ok(BurstAppend::NotBurstable);
        }
        let conversation_id = crate::ticket::ingest::conversation_id_for(platform);
        let platform_thread = platform
            .thread
            .as_ref()
            .and_then(|thread| thread.topic.clone())
            .unwrap_or_default();
        let has_media = has_media(platform);
        let settle_ms = if has_media {
            settings.media_settle_ms
        } else {
            settings.text_settle_ms
        };
        let hard_cap_ms = if has_media {
            settings.media_hard_cap_ms
        } else {
            settings.text_hard_cap_ms
        };
        let max_events = settings.max_events.max(1);
        let event_id_i64 = event_id.0 as i64;
        let added_at = now;
        let addressed_i64 = i64::from(addressed);
        let has_media_i64 = i64::from(has_media);
        let scope = scope.to_string();
        let conversation_id_for_write = conversation_id.clone();
        let platform_thread_for_write = platform_thread.clone();
        let sender_for_write = sender.clone();
        let settings = *settings;

        self.write(move |conn| {
            let tx = conn.transaction()?;
            let existing: Option<String> = tx
                .query_row(
                    "SELECT id
                       FROM bursts
                      WHERE conversation_id = ?1 AND sender = ?2 AND platform_thread = ?3
                        AND sealed_at IS NULL AND flushed_at IS NULL
                      ORDER BY first_at DESC LIMIT 1",
                    params![
                        conversation_id_for_write,
                        sender_for_write,
                        platform_thread_for_write
                    ],
                    |row| row.get(0),
                )
                .optional()?;

            let mut burst_id = existing.unwrap_or_else(|| format!("burst:{event_id_i64}"));

            // The event may already be in this burst after a retry. Do not
            // extend a window or count it twice.
            let already: Option<i64> = tx
                .query_row(
                    "SELECT 1 FROM burst_events WHERE burst_id = ?1 AND event_id = ?2",
                    params![burst_id, event_id_i64],
                    |row| row.get(0),
                )
                .optional()?;
            if already.is_some() {
                tx.commit()?;
                return Ok(BurstAppend::Buffered { burst_id });
            }

            // A hard event cap seals the current burst and starts a new one;
            // the sealed burst is picked up by the next due scan.
            let count: i64 = tx.query_row(
                "SELECT COUNT(*) FROM burst_events WHERE burst_id = ?1",
                params![burst_id],
                |row| row.get(0),
            )?;
            if count >= max_events as i64 {
                tx.execute(
                    "UPDATE bursts
                        SET sealed_at = ?1, settle_at = MIN(settle_at, ?1)
                      WHERE id = ?2",
                    params![added_at, burst_id],
                )?;
                burst_id = format!("burst:{event_id_i64}");
            }

            let exists: Option<i64> = tx
                .query_row(
                    "SELECT 1 FROM bursts WHERE id = ?1",
                    params![burst_id],
                    |row| row.get(0),
                )
                .optional()?;
            if exists.is_none() {
                tx.execute(
                    "INSERT INTO bursts
                         (id, conversation_id, scope, sender, platform_thread, first_at, last_at,
                          settle_at, hard_cap_at, sealed_at, flushed_at, attempts, next_attempt_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6, ?7, ?8, NULL, NULL, 0, 0)",
                    params![
                        burst_id,
                        conversation_id_for_write,
                        scope,
                        sender_for_write,
                        platform_thread_for_write,
                        added_at,
                        added_at + settle_ms,
                        added_at + hard_cap_ms,
                    ],
                )?;
            }

            tx.execute(
                "INSERT INTO burst_events (burst_id, event_id, at, addressed, has_media)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    burst_id,
                    event_id_i64,
                    added_at,
                    addressed_i64,
                    has_media_i64
                ],
            )?;

            let media_now: i64 = tx.query_row(
                "SELECT MAX(has_media) FROM burst_events WHERE burst_id = ?1",
                params![burst_id],
                |row| row.get(0),
            )?;
            let window = if media_now != 0 {
                settings.media_settle_ms
            } else {
                settings.text_settle_ms
            };
            let hard_cap = if media_now != 0 {
                settings.media_hard_cap_ms
            } else {
                settings.text_hard_cap_ms
            };
            let first_at: i64 = tx.query_row(
                "SELECT first_at FROM bursts WHERE id = ?1",
                params![burst_id],
                |row| row.get(0),
            )?;
            tx.execute(
                "UPDATE bursts
                    SET last_at = ?1,
                        settle_at = MIN(?2, ?1 + ?3),
                        hard_cap_at = MAX(hard_cap_at, ?4 + ?5)
                  WHERE id = ?6",
                params![
                    added_at,
                    added_at + window,
                    window,
                    first_at,
                    hard_cap,
                    burst_id
                ],
            )?;

            tx.commit()?;
            Ok(BurstAppend::Buffered { burst_id })
        })
        .await
    }

    pub async fn load_burst(&self, id: &str) -> Result<Option<Burst>> {
        let id = id.to_string();
        self.read(move |conn| {
            let burst = conn
                .query_row(
                    "SELECT id, conversation_id, scope, sender, platform_thread, first_at, last_at,
                            settle_at, hard_cap_at, sealed_at, flushed_at, attempts,
                            next_attempt_at, last_error
                       FROM bursts WHERE id = ?1",
                    params![id],
                    row_to_burst,
                )
                .optional()?;
            Ok(burst)
        })
        .await
    }

    pub async fn burst_events(&self, burst_id: &str) -> Result<Vec<BurstEvent>> {
        let burst_id = burst_id.to_string();
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT event_id, at, addressed, has_media
                   FROM burst_events WHERE burst_id = ?1 ORDER BY at, event_id",
            )?;
            let rows = statement.query_map(params![burst_id], |row| {
                Ok(BurstEvent {
                    event_id: EventId(row.get::<_, i64>(0)? as u64),
                    at: row.get(1)?,
                    addressed: row.get::<_, i64>(2)? != 0,
                    has_media: row.get::<_, i64>(3)? != 0,
                })
            })?;
            let mut events = Vec::new();
            for row in rows {
                events.push(row?);
            }
            Ok(events)
        })
        .await
    }

    /// Bursts whose settle window, hard cap or explicit seal is due.
    pub async fn due_bursts(&self, now: i64, limit: usize) -> Result<Vec<Burst>> {
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT id, conversation_id, scope, sender, platform_thread, first_at, last_at,
                        settle_at, hard_cap_at, sealed_at, flushed_at, attempts,
                        next_attempt_at, last_error
                   FROM bursts
                  WHERE flushed_at IS NULL
                    AND next_attempt_at <= ?1
                    AND (sealed_at IS NOT NULL OR settle_at <= ?1 OR hard_cap_at <= ?1)
                  ORDER BY first_at, id
                  LIMIT ?2",
            )?;
            let rows = statement.query_map(params![now, limit as i64], row_to_burst)?;
            let mut bursts = Vec::new();
            for row in rows {
                bursts.push(row?);
            }
            Ok(bursts)
        })
        .await
    }

    pub async fn mark_burst_flushed(&self, burst_id: &str, now: i64) -> Result<()> {
        let burst_id = burst_id.to_string();
        self.write(move |conn| {
            conn.execute(
                "UPDATE bursts
                    SET flushed_at = ?1, next_attempt_at = 0, last_error = NULL
                  WHERE id = ?2",
                params![now, burst_id],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn mark_burst_error(&self, burst_id: &str, now: i64, error: &str) -> Result<()> {
        let burst_id = burst_id.to_string();
        let error = error.to_string();
        self.write(move |conn| {
            conn.execute(
                "UPDATE bursts
                    SET attempts = attempts + 1,
                        next_attempt_at = ?1,
                        last_error = ?2
                  WHERE id = ?3",
                params![now + 5_000, error, burst_id],
            )?;
            Ok(())
        })
        .await
    }
}

fn row_to_burst(row: &rusqlite::Row<'_>) -> rusqlite::Result<Burst> {
    Ok(Burst {
        id: row.get(0)?,
        conversation_id: row.get(1)?,
        scope: row.get(2)?,
        sender: row.get(3)?,
        platform_thread: row.get(4)?,
        first_at: row.get(5)?,
        last_at: row.get(6)?,
        settle_at: row.get(7)?,
        hard_cap_at: row.get(8)?,
        sealed_at: row.get(9)?,
        flushed_at: row.get(10)?,
        attempts: row.get(11)?,
        next_attempt_at: row.get(12)?,
        last_error: row.get(13)?,
    })
}

fn burst_sender(platform: &PlatformEvent) -> String {
    let sender = platform.envelope.sender.as_str().trim();
    if !sender.is_empty() {
        return sender.to_string();
    }
    platform.envelope.sender_platform_id.trim().to_string()
}

fn has_media(platform: &PlatformEvent) -> bool {
    platform
        .parts
        .iter()
        .any(|part| !matches!(part, Part::Text { .. }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::event::{ActorRef, Event};
    use crate::ticket::ingest::conversation_id_for;

    fn event(text: &str, sender: &str) -> Event {
        Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "bot", "-100"),
            ActorRef::new(sender),
            "1".to_string(),
            text,
        )
    }

    async fn append(db: &Database, event: &Event, id: u64, now: i64) -> String {
        match db
            .append_to_burst(
                event,
                EventId(id),
                "chat:-100",
                false,
                &BurstSettings::default(),
                now,
            )
            .await
            .unwrap()
        {
            BurstAppend::Buffered { burst_id } => burst_id,
            BurstAppend::NotBurstable => panic!("event should be burstable"),
        }
    }

    #[tokio::test]
    async fn one_sender_extends_one_burst() {
        let db = Database::in_memory().await.unwrap();
        let first = event("one", "alice");
        let second = event("two", "alice");
        let burst = append(&db, &first, 1, 1_000).await;
        let again = append(&db, &second, 2, 2_000).await;
        assert_eq!(burst, again);
        assert_eq!(db.burst_events(&burst).await.unwrap().len(), 2);
        let loaded = db.load_burst(&burst).await.unwrap().unwrap();
        assert_eq!(loaded.last_at, 2_000);
        assert_eq!(loaded.settle_at, 10_000);
    }

    #[tokio::test]
    async fn a_different_sender_gets_a_different_burst() {
        let db = Database::in_memory().await.unwrap();
        let alice = event("one", "alice");
        let bob = event("two", "bob");
        let one = append(&db, &alice, 1, 1_000).await;
        let two = append(&db, &bob, 2, 1_000).await;
        assert_ne!(one, two);
    }

    #[tokio::test]
    async fn max_events_seals_the_old_burst() {
        let db = Database::in_memory().await.unwrap();
        let settings = BurstSettings {
            max_events: 1,
            ..BurstSettings::default()
        };
        let first = event("one", "alice");
        let second = event("two", "alice");
        let one = match db
            .append_to_burst(&first, EventId(1), "chat:-100", false, &settings, 1_000)
            .await
            .unwrap()
        {
            BurstAppend::Buffered { burst_id } => burst_id,
            BurstAppend::NotBurstable => panic!("first"),
        };
        let two = match db
            .append_to_burst(&second, EventId(2), "chat:-100", false, &settings, 2_000)
            .await
            .unwrap()
        {
            BurstAppend::Buffered { burst_id } => burst_id,
            BurstAppend::NotBurstable => panic!("second"),
        };
        assert_ne!(one, two);
        let old = db.load_burst(&one).await.unwrap().unwrap();
        assert!(old.sealed_at.is_some());
    }

    #[tokio::test]
    async fn bot_messages_do_not_burst() {
        let db = Database::in_memory().await.unwrap();
        let mut event = event("from bot", "bot");
        if let EventOrigin::Platform(platform) = &mut event.origin {
            platform.envelope.sender_is_bot = true;
        }
        assert_eq!(
            db.append_to_burst(
                &event,
                EventId(1),
                "chat:-100",
                false,
                &BurstSettings::default(),
                1_000
            )
            .await
            .unwrap(),
            BurstAppend::NotBurstable
        );
    }

    #[test]
    fn conversation_id_is_stable() {
        let event = event("one", "alice");
        let EventOrigin::Platform(platform) = &event.origin else {
            panic!()
        };
        assert!(conversation_id_for(platform).starts_with("conv:"));
    }
}
