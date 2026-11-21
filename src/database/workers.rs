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
    pub created_at: i64,
}

/// One `worker_reports` row.
#[derive(Debug, Clone)]
pub struct WorkerReport {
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
            Ok(())
        })
        .await
    }

    pub async fn create_worker(&self, worker: &WorkerRecord) -> Result<()> {
        let worker = worker.clone();
        self.write(move |conn| {
            conn.execute(
                "INSERT INTO worker_state
                   (id, kind, thread_id, session_key, role, status, brief, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    worker.id,
                    worker.kind,
                    worker.thread_id,
                    worker.session_key,
                    worker.role,
                    worker.status,
                    worker.brief,
                    worker.created_at,
                ],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn finish_worker(&self, id: &str, status: &str) -> Result<()> {
        let id = id.to_owned();
        let status = status.to_owned();
        self.write(move |conn| {
            conn.execute(
                "UPDATE worker_state SET status = ?1 WHERE id = ?2",
                params![status, id],
            )?;
            Ok(())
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
                    "SELECT id, kind, thread_id, session_key, role, status, brief, created_at
                       FROM worker_state WHERE session_key = ?1",
                    params![key],
                    |row| {
                        Ok(WorkerRecord {
                            id: row.get(0)?,
                            kind: row.get(1)?,
                            thread_id: row.get(2)?,
                            session_key: row.get(3)?,
                            role: row.get(4)?,
                            status: row.get(5)?,
                            brief: row.get(6)?,
                            created_at: row.get(7)?,
                        })
                    },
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
            worker_id: worker_id.to_owned(),
            thread_id: thread_id.as_str().to_owned(),
            intent: intent.to_owned(),
            digest: digest.to_owned(),
            refs: refs.to_vec(),
            created_at: now.as_millis(),
        };
        let row = report.clone();
        let refs_json = serde_json::to_string(&row.refs)?;
        self.write(move |conn| {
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
            Ok(())
        })
        .await?;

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

    /// Every report recorded for a thread, oldest first.
    pub async fn reports_for_thread(&self, thread: &ThreadId) -> Result<Vec<WorkerReport>> {
        let thread = thread.as_str().to_owned();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT worker_id, thread_id, intent, digest, refs, created_at
                   FROM worker_reports WHERE thread_id = ?1 ORDER BY id",
            )?;
            let rows = stmt.query_map(params![thread], |row| {
                let refs: String = row.get(4)?;
                Ok(WorkerReport {
                    worker_id: row.get(0)?,
                    thread_id: row.get(1)?,
                    intent: row.get(2)?,
                    digest: row.get(3)?,
                    refs: serde_json::from_str(&refs).unwrap_or_default(),
                    created_at: row.get(5)?,
                })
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
            created_at: 0,
        }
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
