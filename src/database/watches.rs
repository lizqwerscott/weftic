//! Router watches: a thread the router asked the judge to pay attention to.
//!
//! One note per thread, with a TTL. The judge reads it as extra context; the
//! access gate treats an active watch like a soft mention.

use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use crate::database::Database;
use crate::event::Timestamp;

#[derive(Debug, Clone, PartialEq)]
pub struct ThreadWatch {
    pub thread_id: String,
    pub note: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub expires_at: i64,
}

impl Database {
    pub(crate) async fn init_watch_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS thread_watches (
                     thread_id  TEXT PRIMARY KEY,
                     note       TEXT NOT NULL,
                     created_at INTEGER NOT NULL,
                     updated_at INTEGER NOT NULL,
                     expires_at INTEGER NOT NULL
                 );",
            )?;
            Ok(())
        })
        .await
    }

    /// Install or replace the watch for a thread. `ttl_secs` is clamped by the
    /// caller; the store only converts it to an absolute deadline.
    pub async fn set_watch(&self, thread: &str, note: &str, ttl_secs: i64) -> Result<ThreadWatch> {
        let thread_id = thread.to_owned();
        let note = note.to_owned();
        let now = Timestamp::now().as_millis();
        let expires_at = now.saturating_add(ttl_secs.saturating_mul(1_000));
        let watch = ThreadWatch {
            thread_id: thread_id.clone(),
            note,
            created_at: now,
            updated_at: now,
            expires_at,
        };
        let stored = watch.clone();
        self.write(move |conn| {
            conn.execute(
                "INSERT INTO thread_watches (thread_id, note, created_at, updated_at, expires_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(thread_id) DO UPDATE SET
                     note = excluded.note,
                     updated_at = excluded.updated_at,
                     expires_at = excluded.expires_at",
                params![
                    stored.thread_id,
                    stored.note,
                    stored.created_at,
                    stored.updated_at,
                    stored.expires_at
                ],
            )?;
            Ok(())
        })
        .await?;
        Ok(watch)
    }

    /// Remove a thread's watch; returns whether one existed.
    pub async fn clear_watch(&self, thread: &str) -> Result<bool> {
        let thread_id = thread.to_owned();
        self.write(move |conn| {
            let removed = conn.execute(
                "DELETE FROM thread_watches WHERE thread_id = ?1",
                params![thread_id],
            )?;
            Ok(removed > 0)
        })
        .await
    }

    /// The active watch for a thread, if it has not expired yet.
    pub async fn watch(&self, thread: &str) -> Result<Option<ThreadWatch>> {
        let thread_id = thread.to_owned();
        let now = Timestamp::now().as_millis();
        self.read(move |conn| {
            let watch = conn
                .query_row(
                    "SELECT thread_id, note, created_at, updated_at, expires_at
                       FROM thread_watches
                      WHERE thread_id = ?1 AND expires_at > ?2",
                    params![thread_id, now],
                    |row| {
                        Ok(ThreadWatch {
                            thread_id: row.get(0)?,
                            note: row.get(1)?,
                            created_at: row.get(2)?,
                            updated_at: row.get(3)?,
                            expires_at: row.get(4)?,
                        })
                    },
                )
                .optional()?;
            Ok(watch)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn db() -> Database {
        Database::in_memory().await.unwrap()
    }

    #[tokio::test]
    async fn a_watch_round_trips_and_clears() {
        let database = db().await;

        let watch = database
            .set_watch("telegram:group:default:-100:group", "watch the deploy", 60)
            .await
            .unwrap();
        assert_eq!(watch.note, "watch the deploy");
        assert_eq!(watch.expires_at, watch.updated_at + 60_000);

        let loaded = database
            .watch("telegram:group:default:-100:group")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded, watch);

        assert!(
            database
                .clear_watch("telegram:group:default:-100:group")
                .await
                .unwrap()
        );
        assert!(
            !database
                .clear_watch("telegram:group:default:-100:group")
                .await
                .unwrap()
        );
        assert!(
            database
                .watch("telegram:group:default:-100:group")
                .await
                .unwrap()
                .is_none()
        );
    }
}
