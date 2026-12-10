//! Transport-level burst grouping before the Ticket runtime sees an event.
//!
//! A burst is a short, ordered run of messages in one conversation/topic. It is
//! deliberately a transport concern: it does not know about Threads, Tickets or
//! what an input asks for. Sealing a burst produces one batch that ingest routes
//! exactly once. Senders are recorded, not used as a key: a switch of speaker
//! only shortens the settle window.

use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use crate::channel::ChannelChatType;
use crate::database::Database;
use crate::event::{Event, EventId, EventOrigin, Part, PlatformEvent, PlatformKind};

/// Timing and size limits for one burst.
#[derive(Debug, Clone, Copy)]
pub struct BurstSettings {
    pub text_settle_ms: i64,
    pub media_settle_ms: i64,
    pub addressed_settle_ms: i64,
    pub sender_switch_settle_ms: i64,
    pub dm_settle_ms: i64,
    pub text_hard_cap_ms: i64,
    pub media_hard_cap_ms: i64,
    pub max_events: usize,
}

impl Default for BurstSettings {
    fn default() -> Self {
        Self {
            text_settle_ms: 8_000,
            media_settle_ms: 15_000,
            addressed_settle_ms: 3_500,
            sender_switch_settle_ms: 1_000,
            dm_settle_ms: 6_000,
            text_hard_cap_ms: 30_000,
            media_hard_cap_ms: 60_000,
            max_events: 50,
        }
    }
}

/// How many failed flushes a window gets before it stops being retried.
///
/// A burst whose events disagree with its conversation's scope can never
/// flush, so retrying it forever only burns a tick every 5s and floods the
/// log. After this many attempts the window is parked: `next_attempt_at`
/// moves out of reach and the console keeps showing it with its last error.
pub const MAX_BURST_FLUSH_ATTEMPTS: i64 = 12;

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

/// Header counters for the burst console.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BurstConsoleStats {
    /// Windows still accepting messages.
    pub open_windows: usize,
    pub open_events: usize,
    /// Unflushed windows whose settle window or hard cap has passed.
    pub due_windows: usize,
    /// Sealed but not yet flushed into the router queue.
    pub pending_flush: usize,
    pub oldest_first_at: Option<i64>,
    pub flushed_24h: usize,
    pub flushed_events_24h: usize,
}

/// One unflushed window plus its events, as the console shows it.
#[derive(Debug, Clone)]
pub struct BurstConsoleWindow {
    pub burst: Burst,
    pub events: Vec<BurstEvent>,
}

#[derive(Debug, Clone, Default)]
pub struct BurstConsole {
    pub stats: BurstConsoleStats,
    pub windows: Vec<BurstConsoleWindow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BurstAppend {
    /// The event joined an open burst and will be routed when it seals.
    Buffered { burst_id: String },
    /// This event is not eligible for transport grouping; ingest it now.
    NotBurstable,
}

/// Older databases key bursts by sender as well. Rebuild the open-burst
/// unique index so one window covers a whole conversation/topic: keep the
/// newest open window per key and seal the rest, so the new index can be
/// created without losing buffered events.
fn migrate_burst_open_index(conn: &rusqlite::Connection) -> Result<()> {
    let old_sql: Option<String> = conn
        .query_row(
            "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'bursts_open'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    let Some(sql) = old_sql else {
        return Ok(());
    };
    if !sql.contains("sender") {
        return Ok(());
    }
    conn.execute_batch(
        "DROP INDEX bursts_open;
         UPDATE bursts
            SET sealed_at = first_at, settle_at = MIN(settle_at, first_at)
          WHERE sealed_at IS NULL AND flushed_at IS NULL
            AND rowid NOT IN (
                SELECT MAX(rowid) FROM bursts
                 WHERE sealed_at IS NULL AND flushed_at IS NULL
                 GROUP BY conversation_id, platform_thread
            );
         CREATE UNIQUE INDEX bursts_open
             ON bursts(conversation_id, platform_thread)
             WHERE sealed_at IS NULL AND flushed_at IS NULL;",
    )?;
    Ok(())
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
                     ON bursts(conversation_id, platform_thread)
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
            migrate_burst_open_index(conn)?;
            Ok(())
        })
        .await
    }

    /// Add one event to the open burst for its conversation/topic, or start a
    /// new burst. The event itself is already durable in events.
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
        let is_dm = platform.target.chat_type() == ChannelChatType::Direct;
        let has_media = has_media(platform);
        let first_window = if is_dm {
            settings.dm_settle_ms
        } else if has_media {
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
            let existing: Option<(String, String, i64, String)> = tx
                .query_row(
                    "SELECT id, sender, settle_at, scope
                       FROM bursts
                      WHERE conversation_id = ?1 AND platform_thread = ?2
                        AND sealed_at IS NULL AND flushed_at IS NULL
                      ORDER BY first_at DESC LIMIT 1",
                    params![conversation_id_for_write, platform_thread_for_write],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?;

            let mut burst_id = existing
                .as_ref()
                .map(|(id, ..)| id.clone())
                .unwrap_or_else(|| format!("burst:{event_id_i64}"));
            let mut switched = existing
                .as_ref()
                .is_some_and(|(_, last_sender, ..)| last_sender != &sender_for_write);
            // A window must never hold two authorization scopes: a burst that
            // mixes them can never flush (the conversation owns one scope).
            // Seal the stale window and open a fresh one instead of appending.
            let scope_changed = existing
                .as_ref()
                .is_some_and(|(_, _, _, open_scope)| open_scope != &scope);
            if scope_changed {
                tx.execute(
                    "UPDATE bursts
                        SET sealed_at = ?1, settle_at = MIN(settle_at, ?1)
                      WHERE id = ?2",
                    params![added_at, burst_id],
                )?;
                burst_id = format!("burst:{event_id_i64}");
                switched = false;
            }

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
                switched = false;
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
                        added_at + first_window,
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
            let window = if is_dm && media_now == 0 {
                settings.dm_settle_ms
            } else if media_now != 0 {
                settings.media_settle_ms
            } else if switched {
                settings.sender_switch_settle_ms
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
            // A window that is already due stops extending: a message that
            // arrives in the tick gap still joins it, but it cannot push the
            // deadline out again.
            //
            // Once a message in the window addresses the bot, the window may
            // not outlive `addressed_settle_ms` counted from the first such
            // message: a direct question should not wait out the ordinary
            // text window. The cap only ever shortens an open burst; a later
            // unaddressed message cannot push it back out. DMs are always
            // addressed, so they are governed by `dm_settle_ms` instead.
            let first_addressed: Option<i64> = tx.query_row(
                "SELECT MIN(at) FROM burst_events WHERE burst_id = ?1 AND addressed = 1",
                params![burst_id],
                |row| row.get(0),
            )?;
            let current_settle: i64 = tx.query_row(
                "SELECT settle_at FROM bursts WHERE id = ?1",
                params![burst_id],
                |row| row.get(0),
            )?;
            let settle = if current_settle <= added_at {
                current_settle
            } else {
                let computed = added_at + window;
                match first_addressed {
                    // An addressed question only ever shortens the open
                    // window. Everything else takes the newest message as
                    // the new reference point: a switch resets the deadline
                    // to now + sender_switch_settle_ms, so an active
                    // back-and-forth keeps the window open instead of
                    // cutting it one second after the first switch.
                    Some(first) if !is_dm => computed
                        .min(first + settings.addressed_settle_ms)
                        .min(current_settle),
                    _ => computed,
                }
            };
            tx.execute(
                "UPDATE bursts
                    SET last_at = ?1,
                        settle_at = MIN(?2, MAX(hard_cap_at, ?3)),
                        hard_cap_at = MAX(hard_cap_at, ?3),
                        sender = ?5
                  WHERE id = ?4",
                params![
                    added_at,
                    settle,
                    first_at + hard_cap,
                    burst_id,
                    sender_for_write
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

    /// Unflushed windows (open or sealed) plus header counters, for the console.
    ///
    /// The window list is capped by `limit`; the counters always describe the
    /// whole table so the header stays honest while the list scrolls.
    pub async fn burst_console(&self, now: i64, limit: usize) -> Result<BurstConsole> {
        self.read(move |conn| {
            let open_windows = conn.query_row(
                "SELECT COUNT(*) FROM bursts WHERE sealed_at IS NULL AND flushed_at IS NULL",
                [],
                |row| row.get::<_, i64>(0),
            )? as usize;
            let open_events = conn.query_row(
                "SELECT COUNT(*) FROM burst_events e JOIN bursts b ON b.id = e.burst_id
                  WHERE b.sealed_at IS NULL AND b.flushed_at IS NULL",
                [],
                |row| row.get::<_, i64>(0),
            )? as usize;
            let due_windows = conn.query_row(
                "SELECT COUNT(*) FROM bursts
                  WHERE flushed_at IS NULL AND next_attempt_at <= ?1
                    AND (sealed_at IS NOT NULL OR settle_at <= ?1 OR hard_cap_at <= ?1)",
                params![now],
                |row| row.get::<_, i64>(0),
            )? as usize;
            let pending_flush = conn.query_row(
                "SELECT COUNT(*) FROM bursts WHERE sealed_at IS NOT NULL AND flushed_at IS NULL",
                [],
                |row| row.get::<_, i64>(0),
            )? as usize;
            let oldest_first_at = conn.query_row(
                "SELECT MIN(first_at) FROM bursts WHERE sealed_at IS NULL AND flushed_at IS NULL",
                [],
                |row| row.get::<_, Option<i64>>(0),
            )?;
            let since = now - 86_400_000;
            let flushed_24h = conn.query_row(
                "SELECT COUNT(*) FROM bursts WHERE flushed_at IS NOT NULL AND flushed_at >= ?1",
                params![since],
                |row| row.get::<_, i64>(0),
            )? as usize;
            let flushed_events_24h = conn.query_row(
                "SELECT COUNT(*) FROM burst_events e JOIN bursts b ON b.id = e.burst_id
                  WHERE b.flushed_at IS NOT NULL AND b.flushed_at >= ?1",
                params![since],
                |row| row.get::<_, i64>(0),
            )? as usize;
            let stats = BurstConsoleStats {
                open_windows,
                open_events,
                due_windows,
                pending_flush,
                oldest_first_at,
                flushed_24h,
                flushed_events_24h,
            };

            let mut windows = Vec::new();
            {
                let mut statement = conn.prepare(
                    "SELECT id, conversation_id, scope, sender, platform_thread, first_at, last_at,
                            settle_at, hard_cap_at, sealed_at, flushed_at, attempts,
                            next_attempt_at, last_error
                       FROM bursts
                      WHERE flushed_at IS NULL
                      ORDER BY first_at, id
                      LIMIT ?1",
                )?;
                let rows = statement.query_map(params![limit as i64], row_to_burst)?;
                for row in rows {
                    windows.push(row?);
                }
            }
            let mut out = Vec::with_capacity(windows.len());
            for burst in windows {
                let mut statement = conn.prepare(
                    "SELECT event_id, at, addressed, has_media
                       FROM burst_events WHERE burst_id = ?1 ORDER BY at, event_id",
                )?;
                let events = statement
                    .query_map(params![burst.id.as_str()], |row| {
                        Ok(BurstEvent {
                            event_id: EventId(row.get::<_, i64>(0)? as u64),
                            at: row.get(1)?,
                            addressed: row.get::<_, i64>(2)? != 0,
                            has_media: row.get::<_, i64>(3)? != 0,
                        })
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                out.push(BurstConsoleWindow { burst, events });
            }
            Ok(BurstConsole {
                stats,
                windows: out,
            })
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
                        next_attempt_at = CASE
                            WHEN attempts + 1 >= ?1 THEN ?2
                            ELSE ?3
                        END,
                        last_error = ?4
                  WHERE id = ?5",
                params![
                    MAX_BURST_FLUSH_ATTEMPTS,
                    i64::MAX,
                    now + 5_000,
                    error,
                    burst_id
                ],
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
    // A sticker is media the model can see, but not media worth waiting for:
    // nobody follows a meme with the text that completes it, so one must not
    // stretch the text window to the photo settle (nor the hard cap to 60s).
    platform
        .parts
        .iter()
        .any(|part| !matches!(part, Part::Text { .. } | Part::Sticker { .. }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::event::{ActorRef, Event, Media, MediaHandle};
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
        append_addressed(db, event, id, false, now).await
    }

    async fn append_addressed(
        db: &Database,
        event: &Event,
        id: u64,
        addressed: bool,
        now: i64,
    ) -> String {
        match db
            .append_to_burst(
                event,
                EventId(id),
                "chat:-100",
                addressed,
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
    async fn a_scope_change_opens_a_new_window() {
        let db = Database::in_memory().await.unwrap();
        let first = append(&db, &event("one", "alice"), 1, 1_000).await;
        let second = match db
            .append_to_burst(
                &event("two", "alice"),
                EventId(2),
                "chat:-200",
                false,
                &BurstSettings::default(),
                2_000,
            )
            .await
            .unwrap()
        {
            BurstAppend::Buffered { burst_id } => burst_id,
            BurstAppend::NotBurstable => panic!("event should be burstable"),
        };
        assert_ne!(first, second);
        let sealed = db.load_burst(&first).await.unwrap().unwrap();
        assert_eq!(sealed.sealed_at, Some(2_000));
        assert_eq!(sealed.scope, "chat:-100");
        let opened = db.load_burst(&second).await.unwrap().unwrap();
        assert_eq!(opened.scope, "chat:-200");
        assert_eq!(db.burst_events(&second).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_burst_stops_retrying_after_too_many_failed_flushes() {
        let db = Database::in_memory().await.unwrap();
        let burst = append(&db, &event("one", "alice"), 1, 1_000).await;
        for attempt in 0..MAX_BURST_FLUSH_ATTEMPTS {
            db.mark_burst_error(&burst, 1_000 + attempt, "refusing to mix scopes")
                .await
                .unwrap();
        }
        let parked = db.load_burst(&burst).await.unwrap().unwrap();
        assert_eq!(parked.attempts, MAX_BURST_FLUSH_ATTEMPTS);
        assert_eq!(parked.next_attempt_at, i64::MAX);
        let due = db.due_bursts(10_000_000, 10).await.unwrap();
        assert!(
            due.is_empty(),
            "a parked burst must not be picked up again, but the scan returned {:?}",
            due.iter().map(|burst| burst.id.clone()).collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn an_addressed_message_caps_its_own_window() {
        let db = Database::in_memory().await.unwrap();
        let burst = append_addressed(&db, &event("hi", "alice"), 1, true, 1_000).await;
        let loaded = db.load_burst(&burst).await.unwrap().unwrap();
        assert_eq!(loaded.settle_at, 4_500);
    }

    #[tokio::test]
    async fn later_messages_do_not_extend_an_addressed_burst() {
        let db = Database::in_memory().await.unwrap();
        let burst = append_addressed(&db, &event("hi", "alice"), 1, true, 1_000).await;
        append(&db, &event("ps", "alice"), 2, 2_000).await;
        let loaded = db.load_burst(&burst).await.unwrap().unwrap();
        assert_eq!(loaded.settle_at, 4_500);
    }

    #[tokio::test]
    async fn an_addressed_message_shortens_an_open_burst() {
        let db = Database::in_memory().await.unwrap();
        let burst = append(&db, &event("one", "alice"), 1, 1_000).await;
        append_addressed(&db, &event("@bot", "alice"), 2, true, 5_000).await;
        let loaded = db.load_burst(&burst).await.unwrap().unwrap();
        assert_eq!(loaded.settle_at, 8_500);
    }

    #[tokio::test]
    async fn a_different_sender_joins_the_same_burst_and_shortens_it() {
        let db = Database::in_memory().await.unwrap();
        let one = append(&db, &event("one", "alice"), 1, 1_000).await;
        let two = append(&db, &event("two", "bob"), 2, 2_000).await;
        assert_eq!(one, two);
        let loaded = db.load_burst(&one).await.unwrap().unwrap();
        assert_eq!(loaded.settle_at, 3_000);
        // The next message from the first speaker is a switch again, so the
        // window keeps tracking whoever spoke last.
        let EventOrigin::Platform(last) = &event("x", "bob").origin else {
            panic!()
        };
        assert_eq!(loaded.sender, burst_sender(last));
        // A switch resets the deadline from the newest message; it can move
        // it slightly later so an active back-and-forth is not cut off.
        append(&db, &event("four", "alice"), 4, 2_500).await;
        let loaded = db.load_burst(&one).await.unwrap().unwrap();
        assert_eq!(loaded.settle_at, 3_500);
    }

    #[tokio::test]
    async fn a_dm_window_uses_the_dm_settle_time() {
        let db = Database::in_memory().await.unwrap();
        let dm = Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "bot", "42"),
            ActorRef::new("alice"),
            "1".to_string(),
            "hi",
        );
        let burst = append_addressed(&db, &dm, 1, true, 1_000).await;
        let loaded = db.load_burst(&burst).await.unwrap().unwrap();
        assert_eq!(loaded.settle_at, 7_000);
    }

    #[tokio::test]
    async fn a_sticker_does_not_stretch_the_window_as_media() {
        // A meme is media the model can see, but nobody completes a sticker
        // with text, so it keeps the text settle and the 30s hard cap.
        let db = Database::in_memory().await.unwrap();
        let mut sticker = event("", "alice");
        let EventOrigin::Platform(platform) = &mut sticker.origin else {
            panic!("helper must build a platform event");
        };
        platform.parts = vec![Part::Sticker {
            form: crate::event::MediaForm::Still,
            origin: crate::event::StickerOrigin::Set,
            label: None,
            emoji: None,
            media: Media::new(
                MediaHandle("handle".to_string()),
                MediaHandle("unique".to_string()),
                None,
            ),
        }];

        let burst = append(&db, &sticker, 1, 1_000).await;
        let loaded = db.load_burst(&burst).await.unwrap().unwrap();

        assert_eq!(loaded.settle_at, 9_000, "sticker keeps the text settle");
        assert_eq!(
            loaded.hard_cap_at, 31_000,
            "sticker keeps the text hard cap"
        );
    }

    #[tokio::test]
    async fn a_message_after_the_deadline_joins_but_does_not_extend() {
        let db = Database::in_memory().await.unwrap();
        let burst = append(&db, &event("one", "alice"), 1, 1_000).await;
        append(&db, &event("late", "alice"), 2, 12_000).await;
        let loaded = db.load_burst(&burst).await.unwrap().unwrap();
        assert_eq!(loaded.settle_at, 9_000);
        assert_eq!(loaded.last_at, 12_000);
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
    async fn the_open_burst_index_is_rebuilt_without_the_sender() {
        let db = Database::in_memory().await.unwrap();
        db.write(|conn| {
            conn.execute_batch(
                "DROP INDEX bursts_open;
                 CREATE UNIQUE INDEX bursts_open
                     ON bursts(conversation_id, sender, platform_thread)
                     WHERE sealed_at IS NULL AND flushed_at IS NULL;
                 INSERT INTO bursts
                     (id, conversation_id, scope, sender, platform_thread, first_at, last_at,
                      settle_at, hard_cap_at)
                 VALUES
                     ('burst:old', 'conv:1', 'chat:1', 'alice', '', 1_000, 1_000, 9_000, 31_000),
                     ('burst:new', 'conv:1', 'chat:1', 'bob', '', 2_000, 2_000, 10_000, 32_000);",
            )?;
            Ok(())
        })
        .await
        .unwrap();

        db.init_burst_schema().await.unwrap();

        let columns: Vec<String> = db
            .read(|conn| {
                let mut stmt = conn.prepare("SELECT name FROM pragma_index_info('bursts_open')")?;
                let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await
            .unwrap();
        assert_eq!(
            columns,
            vec!["conversation_id".to_string(), "platform_thread".to_string()]
        );

        let open: i64 = db
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT COUNT(*) FROM bursts WHERE sealed_at IS NULL",
                    [],
                    |row| row.get(0),
                )?)
            })
            .await
            .unwrap();
        assert_eq!(open, 1, "the older open window must be sealed");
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

    #[tokio::test]
    async fn the_console_lists_unflushed_windows_and_counts_them() {
        let db = Database::in_memory().await.unwrap();
        let burst = append(&db, &event("one", "alice"), 1, 1_000).await;
        append(&db, &event("two", "bob"), 2, 2_000).await;

        let console = db.burst_console(2_500, 50).await.unwrap();
        assert_eq!(console.stats.open_windows, 1);
        assert_eq!(console.stats.open_events, 2);
        assert_eq!(console.stats.due_windows, 0);
        assert_eq!(console.stats.pending_flush, 0);
        assert_eq!(console.stats.oldest_first_at, Some(1_000));
        assert_eq!(console.stats.flushed_24h, 0);
        assert_eq!(console.windows.len(), 1);
        assert_eq!(console.windows[0].burst.id, burst);
        assert_eq!(console.windows[0].events.len(), 2);

        let console = db.burst_console(99_999, 50).await.unwrap();
        assert_eq!(console.stats.due_windows, 1);

        db.mark_burst_flushed(&burst, 100_000).await.unwrap();
        let console = db.burst_console(100_001, 50).await.unwrap();
        assert_eq!(console.stats.open_windows, 0);
        assert_eq!(console.stats.due_windows, 0);
        assert!(console.windows.is_empty());
        assert_eq!(console.stats.flushed_24h, 1);
        assert_eq!(console.stats.flushed_events_24h, 2);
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
