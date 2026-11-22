//! Workers and their reports: task-level helpers the router dispatches.
//!
//! A worker has a session key of its own (it never speaks), a thread it was
//! dispatched for, and a status. Its `report` calls land in `worker_reports`
//! and wake the router, which is the only layer allowed to speak.

use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use crate::channel::SessionKey;
use crate::database::Database;
use crate::event::Timestamp;
use crate::thread::ThreadId;

fn worker_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<WorkerRecord> {
    Ok(WorkerRecord {
        id: row.get(0)?,
        kind: row.get(1)?,
        thread_id: row.get(2)?,
        session_key: row.get(3)?,
        role: row.get(4)?,
        status: row.get(5)?,
        brief: row.get(6)?,
        name: row.get(7)?,
        created_at: row.get(8)?,
        finished_at: row.get(9)?,
        trigger_event_id: row.get(10)?,
    })
}

/// One `worker_state` row.
#[derive(Debug, Clone)]
pub struct WorkerRecord {
    pub id: String,
    pub kind: String,
    pub thread_id: String,
    pub session_key: String,
    pub role: String,
    pub status: String,
    pub brief: String,
    /// Short human label shown in session lists; falls back to the brief.
    pub name: String,
    /// The event that asked for this work; one live worker per trigger.
    pub trigger_event_id: Option<i64>,
    pub created_at: i64,
    pub finished_at: Option<i64>,
}

/// A worker plus the aggregate counters the webui shows.
#[derive(Debug, Clone)]
pub struct WorkerListRow {
    pub worker: WorkerRecord,
    pub reports_count: usize,
    pub turns: usize,
}

/// One `worker_reports` row.
#[derive(Debug, Clone)]
pub struct WorkerReport {
    pub id: i64,
    pub worker_id: String,
    pub thread_id: String,
    pub intent: String,
    pub digest: String,
    pub refs: Vec<String>,
    pub created_at: i64,
}

impl Database {
    pub(crate) async fn init_workers_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS worker_state (
                     id          TEXT PRIMARY KEY,
                     kind        TEXT NOT NULL,
                     thread_id   TEXT NOT NULL,
                     session_key TEXT NOT NULL UNIQUE,
                     role        TEXT NOT NULL,
                     status      TEXT NOT NULL,
                     brief       TEXT NOT NULL,
                     trigger_event_id INTEGER,
                     created_at  INTEGER NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS worker_reports (
                     id         INTEGER PRIMARY KEY AUTOINCREMENT,
                     worker_id  TEXT NOT NULL,
                     thread_id  TEXT NOT NULL,
                     intent     TEXT NOT NULL,
                     digest     TEXT NOT NULL,
                     refs       TEXT NOT NULL,
                     created_at INTEGER NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS subscriptions (
                     thread_id      TEXT NOT NULL,
                     subscriber_key TEXT NOT NULL,
                     kind           TEXT NOT NULL,
                     created_at     INTEGER NOT NULL,
                     PRIMARY KEY (thread_id, subscriber_key)
                 );
                 CREATE INDEX IF NOT EXISTS worker_reports_worker ON worker_reports(worker_id);",
            )?;
            let finished: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM pragma_table_info('worker_state') WHERE name = 'finished_at'",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            if finished.is_none() {
                conn.execute_batch("ALTER TABLE worker_state ADD COLUMN finished_at INTEGER;")?;
            }
            let named: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM pragma_table_info('worker_state') WHERE name = 'name'",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            if named.is_none() {
                conn.execute_batch(
                    "ALTER TABLE worker_state ADD COLUMN name TEXT NOT NULL DEFAULT '';",
                )?;
            }
            let triggered: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM pragma_table_info('worker_state') WHERE name = 'trigger_event_id'",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            if triggered.is_none() {
                conn.execute_batch(
                    "ALTER TABLE worker_state ADD COLUMN trigger_event_id INTEGER;",
                )?;
            }
            Ok(())
        })
        .await
    }

    pub async fn create_worker(&self, worker: &WorkerRecord) -> Result<()> {
        let worker = worker.clone();
        self.write(move |conn| {
            conn.execute(
                "INSERT INTO worker_state
                   (id, kind, thread_id, session_key, role, status, brief, name,
                    trigger_event_id, created_at, finished_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                params![
                    worker.id,
                    worker.kind,
                    worker.thread_id,
                    worker.session_key,
                    worker.role,
                    worker.status,
                    worker.brief,
                    worker.name,
                    worker.trigger_event_id,
                    worker.created_at,
                    worker.finished_at,
                ],
            )?;
            Ok(())
        })
        .await
    }

    /// Every live worker subscribed to this thread, oldest first. This is the
    /// fast path's lookup: a thread with live workers bypasses the router and
    /// broadcasts to all of them.
    pub async fn live_workers_for(&self, thread: &ThreadId) -> Result<Vec<WorkerRecord>> {
        let thread_id = thread.as_str().to_owned();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, kind, thread_id, session_key, role, status, brief, name,
                        created_at, finished_at, trigger_event_id
                   FROM worker_state
                  WHERE thread_id = ?1 AND status IN ('running', 'idle')
                  ORDER BY created_at, id",
            )?;
            let rows = stmt.query_map(params![thread_id], |row| {
                Ok(WorkerRecord {
                    id: row.get(0)?,
                    kind: row.get(1)?,
                    thread_id: row.get(2)?,
                    session_key: row.get(3)?,
                    role: row.get(4)?,
                    status: row.get(5)?,
                    brief: row.get(6)?,
                    name: row.get(7)?,
                    created_at: row.get(8)?,
                    finished_at: row.get(9)?,
                    trigger_event_id: row.get(10)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Every worker that ever worked a thread, oldest first. The thread view
    /// lists all of them, not only the live ones, so a finished worker is still
    /// one hop away.
    pub async fn workers_for_thread(&self, thread: &ThreadId) -> Result<Vec<WorkerRecord>> {
        let thread_id = thread.as_str().to_owned();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, kind, thread_id, session_key, role, status, brief, name,
                        created_at, finished_at, trigger_event_id
                   FROM worker_state
                  WHERE thread_id = ?1
                  ORDER BY created_at, id",
            )?;
            let rows = stmt.query_map(params![thread_id], |row| {
                Ok(WorkerRecord {
                    id: row.get(0)?,
                    kind: row.get(1)?,
                    thread_id: row.get(2)?,
                    session_key: row.get(3)?,
                    role: row.get(4)?,
                    status: row.get(5)?,
                    brief: row.get(6)?,
                    name: row.get(7)?,
                    created_at: row.get(8)?,
                    finished_at: row.get(9)?,
                    trigger_event_id: row.get(10)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// The live worker started for this trigger message, if any.
    pub async fn live_worker_for_trigger(
        &self,
        thread: &ThreadId,
        trigger: i64,
    ) -> Result<Option<String>> {
        let thread_id = thread.as_str().to_owned();
        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT id FROM worker_state
                      WHERE thread_id = ?1 AND status IN ('running', 'idle')
                        AND trigger_event_id = ?2
                      ORDER BY created_at, id LIMIT 1",
                    params![thread_id, trigger],
                    |row| row.get::<_, String>(0),
                )
                .optional()?)
        })
        .await
    }

    /// Move a live worker between running and idle; terminal states are left
    /// untouched so a late update cannot resurrect a finished worker.
    pub async fn set_worker_status(&self, id: &str, status: &str) -> Result<()> {
        let id = id.to_owned();
        let status = status.to_owned();
        self.write(move |conn| {
            conn.execute(
                "UPDATE worker_state SET status = ?2
                  WHERE id = ?1 AND status IN ('running', 'idle')",
                params![id, status],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn worker_status(&self, id: &str) -> Result<Option<String>> {
        let id = id.to_owned();
        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT status FROM worker_state WHERE id = ?1",
                    params![id],
                    |row| row.get::<_, String>(0),
                )
                .optional()?)
        })
        .await
    }

    pub async fn report_count(&self, worker_id: &str) -> Result<usize> {
        let id = worker_id.to_owned();
        let count: i64 = self
            .read(move |conn| {
                Ok(conn.query_row(
                    "SELECT COUNT(*) FROM worker_reports WHERE worker_id = ?1",
                    params![id],
                    |row| row.get(0),
                )?)
            })
            .await?;
        Ok(count as usize)
    }
    pub async fn finish_worker(&self, id: &str, status: &str) -> Result<()> {
        let id = id.to_owned();
        let status = status.to_owned();
        self.write(move |conn| {
            conn.execute(
                "UPDATE worker_state SET status = ?1, finished_at = ?3 WHERE id = ?2",
                params![status, id, Timestamp::now().as_millis()],
            )?;
            Ok(())
        })
        .await
    }

    /// Close the workers a previous process left live. Their inboxes died with
    /// that process, so leaving a row `running` would let a later dispatch
    /// "reuse" a worker that can never answer.
    pub async fn interrupt_orphaned_workers(&self) -> Result<usize> {
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE worker_state SET status = 'done', finished_at = ?1
                  WHERE status IN ('running', 'idle')",
                params![Timestamp::now().as_millis()],
            )?;
            Ok(changed)
        })
        .await
    }

    pub async fn worker_by_id(&self, id: &str) -> Result<Option<WorkerRecord>> {
        let id = id.to_string();
        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT id, kind, thread_id, session_key, role, status, brief, name,
                            created_at, finished_at, trigger_event_id
                       FROM worker_state WHERE id = ?1",
                    params![id],
                    |row| {
                        Ok(WorkerRecord {
                            id: row.get(0)?,
                            kind: row.get(1)?,
                            thread_id: row.get(2)?,
                            session_key: row.get(3)?,
                            role: row.get(4)?,
                            status: row.get(5)?,
                            brief: row.get(6)?,
                            name: row.get(7)?,
                            created_at: row.get(8)?,
                            finished_at: row.get(9)?,
                            trigger_event_id: row.get(10)?,
                        })
                    },
                )
                .optional()?)
        })
        .await
    }

    pub async fn reports_by_worker(
        &self,
        worker_id: &str,
        limit: usize,
    ) -> Result<Vec<WorkerReport>> {
        let worker_id = worker_id.to_string();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, worker_id, thread_id, intent, digest, refs, created_at
                   FROM worker_reports WHERE worker_id = ?1
                  ORDER BY id DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![worker_id, limit as i64], |row| {
                let refs_json: String = row.get(5)?;
                Ok(WorkerReport {
                    id: row.get(0)?,
                    worker_id: row.get(1)?,
                    thread_id: row.get(2)?,
                    intent: row.get(3)?,
                    digest: row.get(4)?,
                    refs: serde_json::from_str(&refs_json).unwrap_or_default(),
                    created_at: row.get(6)?,
                })
            })?;
            let reports = rows.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(reports)
        })
        .await
    }

    pub async fn worker_by_session(
        &self,
        session_key: &SessionKey,
    ) -> Result<Option<WorkerRecord>> {
        let key = session_key.to_string();
        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT id, kind, thread_id, session_key, role, status, brief, name,
                            created_at, finished_at, trigger_event_id
                       FROM worker_state WHERE session_key = ?1",
                    params![key],
                    worker_row,
                )
                .optional()?)
        })
        .await
    }

    /// The highest worker number ever recorded (`w7` → 7), zero when no worker
    /// exists. The spawn counter lives in memory, so a restart has to seed from
    /// here or it would hand out a persisted id again and hit the unique
    /// `session_key`.
    pub async fn worker_seq_floor(&self) -> Result<u64> {
        self.read(|conn| {
            let floor: i64 = conn.query_row(
                "SELECT COALESCE(MAX(CAST(SUBSTR(id, 2) AS INTEGER)), 0)
                   FROM worker_state
                  WHERE id GLOB 'w[0-9]*'",
                [],
                |row| row.get(0),
            )?;
            Ok(u64::try_from(floor).unwrap_or(0))
        })
        .await
    }

    pub async fn worker(&self, id: &str) -> Result<Option<WorkerRecord>> {
        let id = id.to_string();
        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT id, kind, thread_id, session_key, role, status, brief, name,
                            created_at, finished_at, trigger_event_id
                       FROM worker_state WHERE id = ?1",
                    params![id],
                    worker_row,
                )
                .optional()?)
        })
        .await
    }

    pub async fn append_worker_report(
        &self,
        worker_id: &str,
        thread_id: &ThreadId,
        intent: &str,
        digest: &str,
        refs: &[String],
        now: Timestamp,
    ) -> Result<WorkerReport> {
        let report = WorkerReport {
            id: 0,
            worker_id: worker_id.to_owned(),
            thread_id: thread_id.as_str().to_owned(),
            intent: intent.to_owned(),
            digest: digest.to_owned(),
            refs: refs.to_vec(),
            created_at: now.as_millis(),
        };
        let row = report.clone();
        let refs_json = serde_json::to_string(&row.refs)?;
        let id = self
            .write(move |conn| {
                conn.execute(
                "INSERT INTO worker_reports (worker_id, thread_id, intent, digest, refs, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    row.worker_id,
                    row.thread_id,
                    row.intent,
                    row.digest,
                    refs_json,
                    row.created_at
                ],
            )?;
                Ok(conn.last_insert_rowid())
            })
            .await?;

        let mut report = report;
        report.id = id;
        Ok(report)
    }

    pub async fn subscribe(&self, thread: &ThreadId, subscriber: &str, kind: &str) -> Result<()> {
        let thread = thread.as_str().to_owned();
        let subscriber = subscriber.to_owned();
        let kind = kind.to_owned();
        let created_at = Timestamp::now().as_millis();
        self.write(move |conn| {
            conn.execute(
                "INSERT OR REPLACE INTO subscriptions
                   (thread_id, subscriber_key, kind, created_at)
                 VALUES (?1, ?2, ?3, ?4)",
                params![thread, subscriber, kind, created_at],
            )?;
            Ok(())
        })
        .await
    }

    /// Drop every subscription a subscriber holds. A worker that may follow
    /// several threads must lose all of them when it stops; leaving one behind
    /// feeds a finished worker forever.
    pub async fn unsubscribe_all(&self, subscriber: &str) -> Result<usize> {
        let subscriber = subscriber.to_string();
        self.write(move |conn| {
            Ok(conn.execute(
                "DELETE FROM subscriptions WHERE subscriber_key = ?1",
                params![subscriber],
            )?)
        })
        .await
    }

    pub async fn unsubscribe(&self, thread: &ThreadId, subscriber: &str) -> Result<()> {
        let thread = thread.as_str().to_owned();
        let subscriber = subscriber.to_owned();
        self.write(move |conn| {
            conn.execute(
                "DELETE FROM subscriptions WHERE thread_id = ?1 AND subscriber_key = ?2",
                params![thread, subscriber],
            )?;
            Ok(())
        })
        .await
    }

    /// The thread's subscribers, oldest first.
    pub async fn subscribers(&self, thread: &ThreadId) -> Result<Vec<String>> {
        let thread = thread.as_str().to_owned();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT subscriber_key FROM subscriptions WHERE thread_id = ?1
                  ORDER BY created_at, subscriber_key",
            )?;
            let rows = stmt.query_map(params![thread], |row| row.get::<_, String>(0))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Every thread a subscriber is attached to, oldest first. A worker can
    /// follow several threads (§3.2), so this is the worker's full fan-out —
    /// the `thread_id` column only names the thread it was dispatched for.
    pub async fn threads_for_subscriber(&self, subscriber: &str) -> Result<Vec<(String, String)>> {
        let subscriber = subscriber.to_owned();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT thread_id, kind FROM subscriptions WHERE subscriber_key = ?1
                  ORDER BY created_at, thread_id",
            )?;
            let rows = stmt.query_map(params![subscriber], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Every report recorded for a thread, oldest first.
    pub async fn reports_for_thread(&self, thread: &ThreadId) -> Result<Vec<WorkerReport>> {
        let thread = thread.as_str().to_owned();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, worker_id, thread_id, intent, digest, refs, created_at
                   FROM worker_reports WHERE thread_id = ?1 ORDER BY id",
            )?;
            let rows = stmt.query_map(params![thread], |row| {
                let refs: String = row.get(5)?;
                Ok(WorkerReport {
                    id: row.get(0)?,
                    worker_id: row.get(1)?,
                    thread_id: row.get(2)?,
                    intent: row.get(3)?,
                    digest: row.get(4)?,
                    refs: serde_json::from_str(&refs).unwrap_or_default(),
                    created_at: row.get(6)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Workers with their report/turn counts, newest first.
    pub async fn list_workers(
        &self,
        status: Option<String>,
        thread: Option<String>,
        limit: usize,
    ) -> Result<(usize, Vec<WorkerListRow>)> {
        self.read(move |conn| {
            let total: i64 = conn.query_row(
                "SELECT COUNT(*) FROM worker_state
                  WHERE (?1 IS NULL OR status = ?1) AND (?2 IS NULL OR thread_id = ?2)",
                params![status, thread],
                |row| row.get(0),
            )?;
            let mut stmt = conn.prepare(
                "SELECT w.id, w.kind, w.thread_id, w.session_key, w.role, w.status, w.brief,
                        w.name, w.created_at, w.finished_at, w.trigger_event_id,
                        (SELECT COUNT(*) FROM worker_reports r WHERE r.worker_id = w.id),
                        (SELECT COUNT(DISTINCT m.turn_idx) FROM messages m
                          WHERE m.session_key = w.session_key)
                   FROM worker_state w
                  WHERE (?1 IS NULL OR w.status = ?1) AND (?2 IS NULL OR w.thread_id = ?2)
                  ORDER BY w.created_at DESC, w.id DESC LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![status, thread, limit as i64], |row| {
                Ok(WorkerListRow {
                    worker: WorkerRecord {
                        id: row.get(0)?,
                        kind: row.get(1)?,
                        thread_id: row.get(2)?,
                        session_key: row.get(3)?,
                        role: row.get(4)?,
                        status: row.get(5)?,
                        brief: row.get(6)?,
                        name: row.get(7)?,
                        created_at: row.get(8)?,
                        finished_at: row.get(9)?,
                        trigger_event_id: row.get(10)?,
                    },
                    reports_count: row.get::<_, i64>(11)? as usize,
                    turns: row.get::<_, i64>(12)? as usize,
                })
            })?;
            let rows = rows.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((total as usize, rows))
        })
        .await
    }

    /// Reports across threads (or one thread), newest first.
    pub async fn list_reports(
        &self,
        thread: Option<String>,
        limit: usize,
    ) -> Result<(usize, Vec<WorkerReport>)> {
        self.read(move |conn| {
            let total: i64 = conn.query_row(
                "SELECT COUNT(*) FROM worker_reports WHERE (?1 IS NULL OR thread_id = ?1)",
                params![thread],
                |row| row.get(0),
            )?;
            let mut stmt = conn.prepare(
                "SELECT id, worker_id, thread_id, intent, digest, refs, created_at
                   FROM worker_reports WHERE (?1 IS NULL OR thread_id = ?1)
                  ORDER BY id DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![thread, limit as i64], |row| {
                let refs: String = row.get(5)?;
                Ok(WorkerReport {
                    id: row.get(0)?,
                    worker_id: row.get(1)?,
                    thread_id: row.get(2)?,
                    intent: row.get(3)?,
                    digest: row.get(4)?,
                    refs: serde_json::from_str(&refs).unwrap_or_default(),
                    created_at: row.get(6)?,
                })
            })?;
            let rows = rows.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((total as usize, rows))
        })
        .await
    }

    pub async fn worker_status_counts(&self) -> Result<Vec<(String, usize)>> {
        self.read(|conn| {
            let mut stmt =
                conn.prepare("SELECT status, COUNT(*) FROM worker_state GROUP BY status")?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)? as usize))
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn running_task_count(&self) -> Result<usize> {
        self.read(|conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM worker_state WHERE kind = 'task' AND status = 'running'",
                [],
                |row| row.get(0),
            )?;
            Ok(count as usize)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};

    async fn db() -> Database {
        Database::in_memory().await.unwrap()
    }

    fn thread() -> ThreadId {
        ThreadId::new(
            &DeliveryTarget::direct(Channel::Webui, "default", "webui"),
            "dm",
        )
    }

    fn worker(id: &str, session: &str) -> WorkerRecord {
        WorkerRecord {
            id: id.to_string(),
            kind: "task".to_string(),
            thread_id: thread().as_str().to_string(),
            session_key: session.to_string(),
            role: "ops".to_string(),
            status: "running".to_string(),
            brief: "fix CI".to_string(),
            name: "fix CI".to_string(),
            trigger_event_id: None,
            created_at: 0,
            finished_at: None,
        }
    }

    #[tokio::test]
    async fn workers_left_live_by_a_dead_process_are_closed_on_startup() {
        let db = db().await;
        db.create_worker(&worker("w1", "agent:main:worker:w1"))
            .await
            .unwrap();
        db.create_worker(&worker("w2", "agent:main:worker:w2"))
            .await
            .unwrap();
        db.set_worker_status("w2", "idle").await.unwrap();
        db.create_worker(&worker("w3", "agent:main:worker:w3"))
            .await
            .unwrap();
        db.finish_worker("w3", "done").await.unwrap();
        let finished = db.worker("w3").await.unwrap().unwrap().finished_at;

        assert_eq!(db.interrupt_orphaned_workers().await.unwrap(), 2);
        for id in ["w1", "w2"] {
            let worker = db.worker(id).await.unwrap().unwrap();
            assert_eq!(worker.status, "done");
            assert!(worker.finished_at.is_some());
        }
        let untouched = db.worker("w3").await.unwrap().unwrap();
        assert_eq!(untouched.status, "done");
        assert_eq!(untouched.finished_at, finished);
        assert_eq!(db.interrupt_orphaned_workers().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn the_worker_seq_floor_tracks_the_highest_recorded_id() {
        let db = db().await;
        assert_eq!(db.worker_seq_floor().await.unwrap(), 0);
        db.create_worker(&worker("w1", "agent:main:worker:w1"))
            .await
            .unwrap();
        db.create_worker(&worker("w9", "agent:main:worker:w9"))
            .await
            .unwrap();
        assert_eq!(db.worker_seq_floor().await.unwrap(), 9);
    }

    #[tokio::test]
    async fn a_live_worker_is_found_by_its_trigger() {
        let db = db().await;
        let thread = thread();
        for (id, trigger) in [("w1", 11_i64), ("w2", 12)] {
            let mut record = worker(id, &format!("agent:main:worker:{id}"));
            record.trigger_event_id = Some(trigger);
            db.create_worker(&record).await.unwrap();
        }

        assert_eq!(
            db.live_worker_for_trigger(&thread, 11)
                .await
                .unwrap()
                .as_deref(),
            Some("w1")
        );
        assert_eq!(
            db.live_worker_for_trigger(&thread, 12)
                .await
                .unwrap()
                .as_deref(),
            Some("w2")
        );
        assert_eq!(db.live_worker_for_trigger(&thread, 13).await.unwrap(), None);

        db.finish_worker("w1", "done").await.unwrap();
        assert_eq!(db.live_worker_for_trigger(&thread, 11).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_worker_is_found_by_its_session_key() {
        let db = db().await;
        db.create_worker(&worker("w1", "agent:main:worker:w1"))
            .await
            .unwrap();

        let found = db
            .worker_by_session(&SessionKey::from("agent:main:worker:w1"))
            .await
            .unwrap()
            .expect("worker");
        assert_eq!(found.id, "w1");
        assert_eq!(found.status, "running");
        assert_eq!(
            db.worker_by_session(&SessionKey::from("agent:main:worker:w2"))
                .await
                .unwrap()
                .map(|w| w.id),
            None
        );
    }

    #[tokio::test]
    async fn a_report_is_stored_and_workers_finish_and_subscribe() {
        let db = db().await;
        db.create_worker(&worker("w1", "agent:main:worker:w1"))
            .await
            .unwrap();
        db.subscribe(&thread(), "w1", "task").await.unwrap();
        assert_eq!(db.subscribers(&thread()).await.unwrap(), vec!["w1"]);
        assert_eq!(
            db.threads_for_subscriber("w1").await.unwrap(),
            vec![(thread().as_str().to_owned(), "task".to_owned())]
        );

        let report = db
            .append_worker_report(
                "w1",
                &thread(),
                "done",
                "CI is green",
                &["event:42".to_string()],
                Timestamp::now(),
            )
            .await
            .unwrap();
        assert_eq!(report.intent, "done");
        assert_eq!(report.refs, vec!["event:42".to_string()]);

        db.finish_worker("w1", "done").await.unwrap();
        assert_eq!(db.running_task_count().await.unwrap(), 0);
        db.unsubscribe(&thread(), "w1").await.unwrap();
        assert!(db.subscribers(&thread()).await.unwrap().is_empty());
    }
}
