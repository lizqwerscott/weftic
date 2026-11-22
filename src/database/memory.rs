//! Memory segments: closed windows of a scope's log, distilled once and frozen.
//!
//! `events` stays the truth. A segment is a derived row over a contiguous event
//! id range plus a cursor that remembers the highest id already folded in, so a
//! restart resumes where distillation stopped instead of redoing the log.

use anyhow::{Context, Result};
use rusqlite::{OptionalExtension, params};

use crate::database::Database;
use crate::database::events::StoredEvent;
use crate::event::{EventId, Timestamp};

/// A segment the model can read; the digest is the JSON it was distilled into.
pub const STATUS_OK: &str = "ok";
/// A distill attempt that failed. The cursor does not move, so the window is
/// retried; only the newest failure per window is kept.
pub const STATUS_FAILED: &str = "failed";

/// One frozen summary of `[event_lo, event_hi]` inside one scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    pub id: i64,
    pub scope: String,
    pub event_lo: i64,
    pub event_hi: i64,
    /// The distilled JSON: summary, decisions, open loops, people, cues.
    pub digest: String,
    pub model: String,
    pub prompt_ver: String,
    pub status: String,
    pub created_at: i64,
}

impl Segment {
    /// How the model refers to this segment, e.g. `s12`.
    pub fn handle(&self) -> String {
        format!("s{}", self.id)
    }
}

/// One row to write into `memory_segments`.
#[derive(Debug, Clone)]
pub struct NewSegment<'a> {
    pub scope: &'a str,
    pub event_lo: i64,
    pub event_hi: i64,
    /// The distilled JSON, or the error text of a failed attempt.
    pub digest: &'a str,
    pub model: &'a str,
    pub prompt_ver: &'a str,
    pub status: &'a str,
}

/// A scope with undistilled events, as the service sees it on one tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingScope {
    pub scope: String,
    /// How many events sit after the cursor.
    pub events: i64,
    /// The newest event's arrival time, for the quiet-scope trigger.
    pub last_event_at: i64,
}

impl Database {
    pub(crate) async fn init_memory_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS memory_segments (
                     id         INTEGER PRIMARY KEY AUTOINCREMENT,
                     scope      TEXT NOT NULL,
                     event_lo   INTEGER NOT NULL,
                     event_hi   INTEGER NOT NULL,
                     digest     TEXT NOT NULL,
                     model      TEXT NOT NULL,
                     prompt_ver TEXT NOT NULL,
                     status     TEXT NOT NULL,
                     created_at INTEGER NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS memory_segments_scope
                     ON memory_segments(scope, event_lo DESC);
                 CREATE TABLE IF NOT EXISTS memory_cursors (
                     scope             TEXT PRIMARY KEY,
                     last_event_id     INTEGER NOT NULL,
                     last_distilled_at INTEGER NOT NULL
                 );",
            )?;

            Ok(())
        })
        .await
    }

    /// Scopes with events after their cursor. A scope is due when it has at
    /// least `threshold` pending events, or when its newest event is older than
    /// `idle_before` — so a quiet chat still closes its last segment.
    pub async fn pending_scopes(
        &self,
        threshold: i64,
        idle_before: i64,
    ) -> Result<Vec<PendingScope>> {
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT e.scope, COUNT(*), MAX(e.created_at)
                   FROM events e
                   LEFT JOIN memory_cursors c ON c.scope = e.scope
                  WHERE e.scope IS NOT NULL
                    AND e.id > COALESCE(c.last_event_id, 0)
                  GROUP BY e.scope
                 HAVING COUNT(*) >= ?1 OR MAX(e.created_at) <= ?2
                  ORDER BY MAX(e.created_at) ASC",
            )?;
            let rows = statement.query_map(params![threshold, idle_before], |row| {
                Ok(PendingScope {
                    scope: row.get(0)?,
                    events: row.get(1)?,
                    last_event_at: row.get(2)?,
                })
            })?;

            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// The highest event id this scope has already folded into a segment.
    pub async fn memory_cursor(&self, scope: &str) -> Result<i64> {
        let scope = scope.to_owned();
        self.read(move |conn| {
            let last: Option<i64> = conn
                .query_row(
                    "SELECT last_event_id FROM memory_cursors WHERE scope = ?1",
                    params![scope],
                    |row| row.get(0),
                )
                .optional()?;

            Ok(last.unwrap_or(0))
        })
        .await
    }

    /// Events in `scope` after `after`, oldest first, capped at `limit`.
    pub async fn unsegmented_events(
        &self,
        scope: &str,
        after: i64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let scope = scope.to_owned();
        let limit = limit as i64;
        let rows = self
            .read(move |conn| {
                let mut statement = conn.prepare(
                    "SELECT id, data FROM events
                      WHERE scope = ?1 AND id > ?2
                      ORDER BY id ASC LIMIT ?3",
                )?;
                let rows = statement.query_map(params![scope, after, limit], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                })?;

                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await?;

        rows.into_iter()
            .map(|(id, data)| {
                let event = serde_json::from_str(&data)
                    .with_context(|| format!("deserializing stored event {id}"))?;
                Ok(StoredEvent {
                    id: EventId(id as u64),
                    event,
                })
            })
            .collect()
    }

    /// Events of `scope` inside an id range, oldest first.
    pub async fn events_in_scope(
        &self,
        scope: &str,
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let scope = scope.to_owned();
        let limit = limit as i64;
        let rows = self
            .read(move |conn| {
                let mut statement = conn.prepare(
                    "SELECT id, data FROM events
                      WHERE scope = ?1 AND id >= ?2 AND id <= ?3
                      ORDER BY id ASC LIMIT ?4",
                )?;
                let rows = statement.query_map(params![scope, lo, hi, limit], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                })?;

                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await?;

        rows.into_iter()
            .map(|(id, data)| {
                let event = serde_json::from_str(&data)
                    .with_context(|| format!("deserializing stored event {id}"))?;
                Ok(StoredEvent {
                    id: EventId(id as u64),
                    event,
                })
            })
            .collect()
    }

    /// Write a segment, and — for a successful one — advance the cursor in the
    /// same transaction. A failed window replaces its own earlier failure row,
    /// so a broken model does not pile up rows on every retry.
    pub async fn record_segment(&self, segment: NewSegment<'_>) -> Result<i64> {
        let NewSegment {
            scope,
            event_lo,
            event_hi,
            digest,
            model,
            prompt_ver,
            status,
        } = segment;
        let scope = scope.to_owned();
        let digest = digest.to_owned();
        let model = model.to_owned();
        let prompt_ver = prompt_ver.to_owned();
        let status = status.to_owned();
        let now = Timestamp::now().as_millis();

        self.write(move |conn| {
            let tx = conn.transaction()?;
            if status == STATUS_FAILED {
                tx.execute(
                    "DELETE FROM memory_segments
                      WHERE scope = ?1 AND event_lo = ?2 AND event_hi = ?3 AND status = ?4",
                    params![scope, event_lo, event_hi, STATUS_FAILED],
                )?;
            }
            tx.execute(
                "INSERT INTO memory_segments
                     (scope, event_lo, event_hi, digest, model, prompt_ver, status, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    scope, event_lo, event_hi, digest, model, prompt_ver, status, now
                ],
            )?;
            let id = tx.last_insert_rowid();

            if status == STATUS_OK {
                tx.execute(
                    "INSERT INTO memory_cursors (scope, last_event_id, last_distilled_at)
                     VALUES (?1, ?2, ?3)
                     ON CONFLICT(scope) DO UPDATE SET
                         last_event_id = excluded.last_event_id,
                         last_distilled_at = excluded.last_distilled_at",
                    params![scope, event_hi, now],
                )?;
            }

            tx.commit()?;
            Ok(id)
        })
        .await
    }

    /// The newest successful segments of a scope, oldest first so a carrier
    /// reads like a timeline.
    pub async fn recent_segments(&self, scope: &str, limit: usize) -> Result<Vec<Segment>> {
        let scope = scope.to_owned();
        let limit = limit as i64;
        let mut segments = self
            .read(move |conn| {
                let mut statement = conn.prepare(
                    "SELECT id, scope, event_lo, event_hi, digest, model, prompt_ver, status,
                            created_at
                       FROM memory_segments
                      WHERE scope = ?1 AND status = 'ok'
                      ORDER BY event_lo DESC LIMIT ?2",
                )?;
                let rows = statement.query_map(params![scope, limit], segment_row)?;

                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await?;

        segments.reverse();
        Ok(segments)
    }

    /// One segment by its numeric id, whatever its status.
    pub async fn segment(&self, id: i64) -> Result<Option<Segment>> {
        self.read(move |conn| {
            let segment = conn
                .query_row(
                    "SELECT id, scope, event_lo, event_hi, digest, model, prompt_ver, status,
                            created_at
                       FROM memory_segments WHERE id = ?1",
                    params![id],
                    segment_row,
                )
                .optional()?;

            Ok(segment)
        })
        .await
    }

    /// When the last distill attempt for this window failed, in epoch millis.
    pub async fn failed_segment_at(
        &self,
        scope: &str,
        event_lo: i64,
        event_hi: i64,
    ) -> Result<Option<i64>> {
        let scope = scope.to_owned();
        self.read(move |conn| {
            let at: Option<i64> = conn
                .query_row(
                    "SELECT created_at FROM memory_segments
                      WHERE scope = ?1 AND event_lo = ?2 AND event_hi = ?3 AND status = 'failed'
                      ORDER BY created_at DESC LIMIT 1",
                    params![scope, event_lo, event_hi],
                    |row| row.get(0),
                )
                .optional()?;

            Ok(at)
        })
        .await
    }
}

fn segment_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Segment> {
    Ok(Segment {
        id: row.get(0)?,
        scope: row.get(1)?,
        event_lo: row.get(2)?,
        event_hi: row.get(3)?,
        digest: row.get(4)?,
        model: row.get(5)?,
        prompt_ver: row.get(6)?,
        status: row.get(7)?,
        created_at: row.get(8)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::database::events::AppendOutcome;
    use crate::event::{ActorRef, Event};

    async fn database() -> Database {
        Database::in_memory().await.expect("in-memory database")
    }

    async fn scoped_event(database: &Database, scope: &str, text: &str) -> i64 {
        let event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_a"),
            format!("{scope}-{text}"),
            text,
        );
        let AppendOutcome::Appended(id) = database.append_event(&event).await.unwrap() else {
            panic!("the fixture event should be new")
        };
        database.set_event_scope(id, scope).await.unwrap();
        id.0 as i64
    }

    #[tokio::test]
    async fn a_scope_is_due_once_it_has_enough_pending_events() {
        let database = database().await;
        scoped_event(&database, "chat:-100", "one").await;
        scoped_event(&database, "chat:-100", "two").await;
        scoped_event(&database, "chat:-100", "three").await;
        scoped_event(&database, "chat:-200", "alone").await;

        let due = database.pending_scopes(3, 0).await.unwrap();

        assert_eq!(due.len(), 1, "{due:?}");
        assert_eq!(due[0].scope, "chat:-100");
        assert_eq!(due[0].events, 3);
        assert!(due[0].last_event_at > 0);
    }

    #[tokio::test]
    async fn a_quiet_scope_is_due_on_idle() {
        let database = database().await;
        scoped_event(&database, "chat:-100", "one").await;

        assert!(database.pending_scopes(10, 0).await.unwrap().is_empty());

        let just_now = Timestamp::now().as_millis() + 1_000;
        let due = database.pending_scopes(10, just_now).await.unwrap();

        assert_eq!(due.len(), 1);
        assert_eq!(due[0].scope, "chat:-100");
        assert_eq!(due[0].events, 1);
    }

    #[tokio::test]
    async fn a_successful_segment_advances_the_cursor_and_hides_its_events() {
        let database = database().await;
        scoped_event(&database, "chat:-100", "one").await;
        let hi = scoped_event(&database, "chat:-100", "two").await;

        let id = database
            .record_segment(NewSegment {
                scope: "chat:-100",
                event_lo: 1,
                event_hi: hi,
                digest: "{\"summary\":\"x\"}",
                model: "scripted",
                prompt_ver: "seg-v1",
                status: STATUS_OK,
            })
            .await
            .unwrap();

        assert_eq!(database.memory_cursor("chat:-100").await.unwrap(), hi);
        assert!(
            database
                .unsegmented_events("chat:-100", hi, 10)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(database.pending_scopes(1, 0).await.unwrap().is_empty());

        let segments = database.recent_segments("chat:-100", 5).await.unwrap();
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].id, id);
        assert_eq!(segments[0].event_hi, hi);
    }

    #[tokio::test]
    async fn a_failed_segment_keeps_the_cursor_and_replaces_itself() {
        let database = database().await;
        scoped_event(&database, "chat:-100", "one").await;

        let first = database
            .record_segment(NewSegment {
                scope: "chat:-100",
                event_lo: 1,
                event_hi: 1,
                digest: "model said no",
                model: "scripted",
                prompt_ver: "seg-v1",
                status: STATUS_FAILED,
            })
            .await
            .unwrap();
        let second = database
            .record_segment(NewSegment {
                scope: "chat:-100",
                event_lo: 1,
                event_hi: 1,
                digest: "model said no again",
                model: "scripted",
                prompt_ver: "seg-v1",
                status: STATUS_FAILED,
            })
            .await
            .unwrap();

        assert_eq!(database.memory_cursor("chat:-100").await.unwrap(), 0);
        assert!(database.segment(first).await.unwrap().is_none());
        let stored = database.segment(second).await.unwrap().expect("kept row");
        assert_eq!(stored.status, STATUS_FAILED);
        assert_eq!(stored.digest, "model said no again");
        assert!(
            database
                .recent_segments("chat:-100", 5)
                .await
                .unwrap()
                .is_empty(),
            "a failed segment is not recent memory"
        );
        assert!(
            database
                .failed_segment_at("chat:-100", 1, 1)
                .await
                .unwrap()
                .is_some()
        );
    }
}
