//! Workers and their reports: task-level helpers the router dispatches.
//!
//! A worker has a session key of its own (it never speaks), a thread it was
//! dispatched for, and a status. Its `report` calls land in `worker_reports`
//! and wake the router, which is the only layer allowed to speak.

use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use crate::channel::SessionKey;
use crate::database::Database;
use crate::event::{EventId, Timestamp};
use crate::thread::{ChatId, ThreadId};

/// Every column of `worker_state`, in the order [`worker_row`] reads them.
/// Spelled once so a new column cannot drift between queries.
const WORKER_COLUMNS: &str = "id, kind, thread_id, session_key, role, status, brief, name, \
     created_at, finished_at, trigger_event_id, scope, last_active_at, closed_at, \
     resume_count, close_reason, owner_sender, origin";

/// [`WORKER_COLUMNS`] qualified for a query that joins or aliases the table.
const WORKER_COLUMNS_ALIASED: &str = "w.id, w.kind, w.thread_id, w.session_key, w.role, \
     w.status, w.brief, w.name, w.created_at, w.finished_at, w.trigger_event_id, w.scope, \
     w.last_active_at, w.closed_at, w.resume_count, w.close_reason, w.owner_sender, w.origin";

/// SQLite integers are signed; event ids never are.
fn as_i64(event: EventId) -> i64 {
    i64::try_from(event.0).unwrap_or(i64::MAX)
}

fn as_event(id: i64) -> EventId {
    EventId(u64::try_from(id).unwrap_or(0))
}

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
        scope: row.get(11)?,
        last_active_at: row.get(12)?,
        closed_at: row.get(13)?,
        resume_count: u32::try_from(row.get::<_, i64>(14)?).unwrap_or(0),
        close_reason: row.get(15)?,
        owner_sender: row.get(16)?,
        origin: row.get(17)?,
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
    /// The audience scope the worker belongs to, written when it sleeps and
    /// kept current by [`Database::relabel`]. Empty on rows made before the
    /// column existed until startup reconciles them from their home thread.
    pub scope: String,
    /// Last time the worker did anything (a turn, a report, or falling asleep).
    pub last_active_at: i64,
    /// When a human/router closed the task; closed rows keep everything.
    pub closed_at: Option<i64>,
    pub resume_count: u32,
    pub close_reason: String,
    /// Who asked for this work: the platform actor of the trigger message.
    /// Messages from this person, while the topic is live, are almost always
    /// follow-ups to it, so they are candidates for the direct path.
    pub owner_sender: String,
    /// "interactive" or "scheduled": which pool this worker was counted in.
    pub origin: String,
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
                 CREATE TABLE IF NOT EXISTS thread_subscriptions (
                     thread_id      TEXT NOT NULL,
                     subscriber_key TEXT NOT NULL,
                     kind           TEXT NOT NULL,
                     created_at     INTEGER NOT NULL,
                     PRIMARY KEY (thread_id, subscriber_key)
                 );
                 CREATE INDEX IF NOT EXISTS worker_reports_worker ON worker_reports(worker_id);
                 CREATE TABLE IF NOT EXISTS worker_events (
                     event_id   INTEGER NOT NULL,
                     worker_id  TEXT NOT NULL,
                     thread_id  TEXT NOT NULL,
                     status     TEXT NOT NULL,
                     note       TEXT,
                     created_at INTEGER NOT NULL,
                     settled_at INTEGER,
                     PRIMARY KEY (event_id, worker_id)
                 );
                 CREATE INDEX IF NOT EXISTS worker_events_worker
                     ON worker_events(worker_id, status);",
            )?;

            // Columns added after the first deployment. Each is nullable or
            // defaulted so the ALTER succeeds on a table with rows in it.
            for (name, ddl) in [
                ("finished_at", "ALTER TABLE worker_state ADD COLUMN finished_at INTEGER;"),
                (
                    "name",
                    "ALTER TABLE worker_state ADD COLUMN name TEXT NOT NULL DEFAULT '';",
                ),
                (
                    "trigger_event_id",
                    "ALTER TABLE worker_state ADD COLUMN trigger_event_id INTEGER;",
                ),
                (
                    "scope",
                    "ALTER TABLE worker_state ADD COLUMN scope TEXT NOT NULL DEFAULT '';",
                ),
                (
                    "last_active_at",
                    "ALTER TABLE worker_state ADD COLUMN last_active_at INTEGER NOT NULL DEFAULT 0;",
                ),
                (
                    "closed_at",
                    "ALTER TABLE worker_state ADD COLUMN closed_at INTEGER;",
                ),
                (
                    "resume_count",
                    "ALTER TABLE worker_state ADD COLUMN resume_count INTEGER NOT NULL DEFAULT 0;",
                ),
                (
                    "close_reason",
                    "ALTER TABLE worker_state ADD COLUMN close_reason TEXT NOT NULL DEFAULT '';",
                ),
                (
                    "owner_sender",
                    "ALTER TABLE worker_state ADD COLUMN owner_sender TEXT NOT NULL DEFAULT '';",
                ),
                (
                    "origin",
                    "ALTER TABLE worker_state ADD COLUMN origin TEXT NOT NULL DEFAULT 'interactive';",
                ),
            ] {
                let present: Option<i64> = conn
                    .query_row(
                        "SELECT 1 FROM pragma_table_info('worker_state') WHERE name = ?1",
                        params![name],
                        |row| row.get(0),
                    )
                    .optional()?;
                if present.is_none() {
                    conn.execute_batch(ddl)?;
                }
            }
            // After the column exists, so an old table upgrades cleanly.
            conn.execute_batch(
                "CREATE INDEX IF NOT EXISTS worker_state_scope
                     ON worker_state(scope, status, last_active_at);
                 CREATE INDEX IF NOT EXISTS worker_state_thread
                     ON worker_state(thread_id, status);",
            )?;
            conn.execute(
                "UPDATE worker_state SET last_active_at = created_at WHERE last_active_at = 0",
                [],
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
                   (id, kind, thread_id, session_key, role, status, brief, name,
                    trigger_event_id, created_at, finished_at, scope, last_active_at,
                    closed_at, resume_count, close_reason, owner_sender, origin)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14,
                         ?15, ?16, ?17, ?18)",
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
                    worker.scope,
                    worker.last_active_at,
                    worker.closed_at,
                    i64::from(worker.resume_count),
                    worker.close_reason,
                    worker.owner_sender,
                    worker.origin,
                ],
            )?;
            Ok(())
        })
        .await
    }

    /// Every live worker subscribed to this thread, oldest first. This is the
    /// fast path's lookup: a thread with live workers bypasses the router and
    /// broadcasts to all of them.
    /// Workers that ever took this event into their ledger, live or not.
    pub async fn workers_for_event(&self, event: EventId) -> Result<Vec<String>> {
        let event_id = as_i64(event);
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT DISTINCT worker_id FROM worker_events WHERE event_id = ?1 ORDER BY worker_id",
            )?;
            let rows = stmt.query_map(params![event_id], |row| row.get::<_, String>(0))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn live_workers_for(&self, thread: &ThreadId) -> Result<Vec<WorkerRecord>> {
        let thread_id = thread.as_str().to_owned();
        let sql = format!(
            "SELECT {WORKER_COLUMNS}
               FROM worker_state
              WHERE thread_id = ?1 AND status IN ('running', 'idle')
              ORDER BY created_at, id"
        );
        self.read(move |conn| {
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(params![thread_id], worker_row)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Every worker that ever worked a thread, oldest first. The thread view
    /// lists all of them, not only the live ones, so a finished worker is still
    /// one hop away.
    pub async fn workers_for_thread(&self, thread: &ThreadId) -> Result<Vec<WorkerRecord>> {
        let thread_id = thread.as_str().to_owned();
        let sql = format!(
            "SELECT {WORKER_COLUMNS}
               FROM worker_state
              WHERE thread_id = ?1
              ORDER BY created_at, id"
        );
        self.read(move |conn| {
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(params![thread_id], worker_row)?;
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

    /// The live worker started for this trigger message anywhere in the chat.
    pub async fn live_worker_for_trigger_in_chat(
        &self,
        chat: &ChatId,
        trigger: i64,
    ) -> Result<Option<String>> {
        let prefix = chat.as_str().to_owned();
        let len = prefix.len() as i64;
        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT id FROM worker_state
                      WHERE status IN ('running', 'idle') AND trigger_event_id = ?2
                        AND substr(thread_id, 1, ?3) = ?1
                      ORDER BY created_at, id LIMIT 1",
                    params![prefix, trigger, len],
                    |row| row.get::<_, String>(0),
                )
                .optional()?)
        })
        .await
    }

    /// Everery live worker whose thread lives in this chat.
    pub async fn live_workers_in_chat(&self, chat: &ChatId) -> Result<Vec<WorkerRecord>> {
        let prefix = chat.as_str().to_owned();
        let len = prefix.len() as i64;
        let sql = format!(
            "SELECT {WORKER_COLUMNS}
               FROM worker_state
              WHERE status IN ('running', 'idle')
                AND substr(thread_id, 1, ?2) = ?1
              ORDER BY created_at, id"
        );
        self.read(move |conn| {
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(params![prefix, len], worker_row)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// The live subscribers of a thread: who should see its events.
    pub async fn live_subscribers(&self, thread: &ThreadId) -> Result<Vec<String>> {
        let thread_id = thread.as_str().to_owned();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT s.subscriber_key FROM thread_subscriptions s
                   JOIN worker_state w ON w.id = s.subscriber_key
                  WHERE s.thread_id = ?1 AND w.status IN ('running', 'idle')
                  ORDER BY s.created_at, s.subscriber_key",
            )?;
            let rows = stmt.query_map(params![thread_id], |row| row.get::<_, String>(0))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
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
    /// End a worker. A closed row is the human's decision, so a late turn
    /// finishing after `close_task` must not overwrite it.
    pub async fn finish_worker(&self, id: &str, status: &str) -> Result<()> {
        let id = id.to_owned();
        let status = status.to_owned();
        self.write(move |conn| {
            conn.execute(
                "UPDATE worker_state SET status = ?1, finished_at = ?3
                  WHERE id = ?2 AND status <> 'closed'",
                params![status, id, Timestamp::now().as_millis()],
            )?;
            Ok(())
        })
        .await
    }

    /// Put a live worker to sleep: it keeps its session, workspace and reports
    /// but stops following the thread. Returns false when the row was no longer
    /// live (closed underneath us).
    pub async fn sleep_worker(&self, id: &str, scope: &str, now: Timestamp) -> Result<bool> {
        let id = id.to_owned();
        let scope = scope.to_owned();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE worker_state
                    SET status = 'dormant', last_active_at = ?3, scope = ?2
                  WHERE id = ?1 AND status IN ('running', 'idle')",
                params![id, scope, now.as_millis()],
            )?;
            Ok(changed > 0)
        })
        .await
    }

    /// Wake a sleeping worker. The transition is atomic so two router turns
    /// cannot both resume the same task.
    pub async fn wake_worker(&self, id: &str, scope: &str, now: Timestamp) -> Result<bool> {
        let id = id.to_owned();
        let scope = scope.to_owned();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE worker_state
                    SET status = 'running', last_active_at = ?3, scope = ?2,
                        resume_count = resume_count + 1
                  WHERE id = ?1 AND status = 'dormant'",
                params![id, scope, now.as_millis()],
            )?;
            Ok(changed > 0)
        })
        .await
    }

    /// Close a task for good. Everything it produced stays reachable; only the
    /// status changes.
    pub async fn close_worker(&self, id: &str, reason: &str, now: Timestamp) -> Result<bool> {
        let id = id.to_owned();
        let reason = reason.to_owned();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE worker_state
                    SET status = 'closed', closed_at = ?3, last_active_at = ?3,
                        close_reason = ?2
                  WHERE id = ?1 AND status IN ('running', 'idle', 'dormant')",
                params![id, reason, now.as_millis()],
            )?;
            Ok(changed > 0)
        })
        .await
    }

    /// Record activity without changing status.
    pub async fn touch_worker(&self, id: &str, now: Timestamp) -> Result<()> {
        let id = id.to_owned();
        self.write(move |conn| {
            conn.execute(
                "UPDATE worker_state SET last_active_at = ?2 WHERE id = ?1",
                params![id, now.as_millis()],
            )?;
            Ok(())
        })
        .await
    }

    /// Re-anchor a worker to the scope its home thread now resolves to. Called
    /// at startup and after a scope merge for rows the old ledger predates.
    pub async fn set_worker_scope(&self, id: &str, scope: &str) -> Result<()> {
        let id = id.to_owned();
        let scope = scope.to_owned();
        self.write(move |conn| {
            conn.execute(
                "UPDATE worker_state SET scope = ?2 WHERE id = ?1",
                params![id, scope],
            )?;
            Ok(())
        })
        .await
    }

    /// Sleeping tasks in one scope, most recently active first. The router
    /// re-ranks these by "is it this batch's thread" before showing three.
    pub async fn dormant_workers_for_scope(
        &self,
        scope: &str,
        limit: usize,
    ) -> Result<Vec<WorkerRecord>> {
        let scope = scope.to_owned();
        let sql = format!(
            "SELECT {WORKER_COLUMNS}
               FROM worker_state
              WHERE kind = 'task' AND status = 'dormant' AND scope = ?1
              ORDER BY last_active_at DESC, id
              LIMIT ?2"
        );
        self.read(move |conn| {
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(params![scope, limit as i64], worker_row)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Sleeping tasks regardless of scope, for the startup reconcile.
    pub async fn dormant_workers(&self, limit: usize) -> Result<Vec<WorkerRecord>> {
        let sql = format!(
            "SELECT {WORKER_COLUMNS}
               FROM worker_state
              WHERE status = 'dormant'
              ORDER BY last_active_at DESC, id
              LIMIT ?1"
        );
        self.read(move |conn| {
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(params![limit as i64], worker_row)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// How much transcript a resumed worker is carrying: turns and characters.
    /// Characters are the cheap stand-in for tokens in the resume preamble.
    pub async fn history_size(&self, session_key: &SessionKey) -> Result<(usize, usize)> {
        let key = session_key.to_string();
        self.read(move |conn| {
            let (turns, chars): (i64, i64) = conn.query_row(
                "SELECT COUNT(DISTINCT turn_idx), COALESCE(SUM(LENGTH(content)), 0)
                   FROM messages WHERE session_key = ?1",
                params![key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            Ok((turns as usize, chars as usize))
        })
        .await
    }

    /// Recover workers a previous process left live. They were running when the
    /// process died, so there is no live inbox — but their transcript is
    /// intact, so they become dormant instead of dead and can be resumed.
    pub async fn interrupt_orphaned_workers(&self) -> Result<usize> {
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE worker_state
                    SET status = 'dormant', finished_at = NULL, last_active_at = ?1
                  WHERE status IN ('running', 'idle')",
                params![Timestamp::now().as_millis()],
            )?;
            Ok(changed)
        })
        .await
    }

    pub async fn worker_by_id(&self, id: &str) -> Result<Option<WorkerRecord>> {
        let id = id.to_string();
        let sql = format!("SELECT {WORKER_COLUMNS} FROM worker_state WHERE id = ?1");
        self.read(move |conn| Ok(conn.query_row(&sql, params![id], worker_row).optional()?))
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
        let sql = format!("SELECT {WORKER_COLUMNS} FROM worker_state WHERE session_key = ?1");
        self.read(move |conn| Ok(conn.query_row(&sql, params![key], worker_row).optional()?))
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
        let sql = format!("SELECT {WORKER_COLUMNS} FROM worker_state WHERE id = ?1");
        self.read(move |conn| Ok(conn.query_row(&sql, params![id], worker_row).optional()?))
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

    /// Whether this worker already sent a progress report at or after
    /// `since_ms`. Progress is cheap for the model to reach for, so the host
    /// caps it per worker instead of trusting the prompt.
    pub async fn has_progress_report_since(&self, worker_id: &str, since_ms: i64) -> Result<bool> {
        let worker_id = worker_id.to_string();
        self.read(move |conn| {
            let found: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM worker_reports
                     WHERE worker_id = ?1 AND intent = 'progress' AND created_at >= ?2
                     LIMIT 1",
                    params![worker_id, since_ms],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(found.is_some())
        })
        .await
    }

    /// Which human messages a worker is responsible for, and what it did with
    /// them. The fast path records every event it hands a live worker, so a
    /// message cannot disappear just because the worker stayed silent: whatever
    /// is still `owned` when the worker goes to wait is handed back to the
    /// router (see [`Database::settle_owned_worker_events`]).
    pub async fn record_worker_event(
        &self,
        worker_id: &str,
        thread_id: &ThreadId,
        event_id: EventId,
        now: Timestamp,
    ) -> Result<()> {
        let worker_id = worker_id.to_owned();
        let thread_id = thread_id.as_str().to_owned();
        let event = as_i64(event_id);
        let at = now.as_millis();
        self.write(move |conn| {
            conn.execute(
                "INSERT OR IGNORE INTO worker_events
                   (event_id, worker_id, thread_id, status, created_at)
                 VALUES (?1, ?2, ?3, 'owned', ?4)",
                params![event, worker_id, thread_id, at],
            )?;
            Ok(())
        })
        .await
    }

    /// The last few events this worker settled, newest first, with how each
    /// one ended. The breaker reads these to notice a person whose messages
    /// this topic keeps handing back.
    pub async fn recent_settled_worker_events(
        &self,
        worker_id: &str,
        limit: usize,
    ) -> Result<Vec<(EventId, String)>> {
        let worker_id = worker_id.to_owned();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT event_id, status FROM worker_events
                  WHERE worker_id = ?1 AND status <> 'owned'
                  ORDER BY settled_at DESC, event_id DESC
                  LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![worker_id, limit as i64], |row| {
                Ok((as_event(row.get::<_, i64>(0)?), row.get::<_, String>(1)?))
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Events this worker still owns, oldest first.
    pub async fn owned_worker_events(&self, worker_id: &str) -> Result<Vec<EventId>> {
        let worker_id = worker_id.to_owned();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT event_id FROM worker_events
                  WHERE worker_id = ?1 AND status = 'owned'
                  ORDER BY event_id",
            )?;
            let rows = stmt.query_map(params![worker_id], |row| row.get::<_, i64>(0))?;
            Ok(rows
                .collect::<rusqlite::Result<Vec<_>>>()?
                .into_iter()
                .map(as_event)
                .collect())
        })
        .await
    }

    /// Other workers that still own this event and are still live, i.e. who
    /// else the user is still waiting on for it. Empty when this worker is the
    /// only one holding it.
    pub async fn event_owners_elsewhere(
        &self,
        event_id: EventId,
        worker_id: &str,
    ) -> Result<Vec<String>> {
        let worker_id = worker_id.to_owned();
        let event = as_i64(event_id);
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT DISTINCT owned.worker_id
                   FROM worker_events owned
                   JOIN worker_state worker ON worker.id = owned.worker_id
                  WHERE owned.event_id = ?1
                    AND owned.worker_id <> ?2
                    AND owned.status = 'owned'
                    AND worker.status IN ('running', 'idle')
                  ORDER BY owned.worker_id",
            )?;
            let rows = stmt.query_map(params![event, worker_id], |row| row.get::<_, String>(0))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn worker_event_status(
        &self,
        worker_id: &str,
        event_id: EventId,
    ) -> Result<Option<String>> {
        let worker_id = worker_id.to_owned();
        let event = as_i64(event_id);
        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT status FROM worker_events WHERE worker_id = ?1 AND event_id = ?2",
                    params![worker_id, event],
                    |row| row.get::<_, String>(0),
                )
                .optional()?)
        })
        .await
    }

    /// Move these events out of `owned`, recording what the worker did with
    /// them. Rows that already left `owned` stay put: a second tool call in the
    /// same turn must not rewrite the first outcome. Returns the ids that
    /// actually moved, i.e. the events the router has to account for.
    pub async fn settle_worker_events(
        &self,
        worker_id: &str,
        event_ids: &[EventId],
        status: &str,
        note: Option<&str>,
        now: Timestamp,
    ) -> Result<Vec<EventId>> {
        if event_ids.is_empty() {
            return Ok(Vec::new());
        }
        let worker_id = worker_id.to_owned();
        let status = status.to_owned();
        let note = note.map(str::to_owned);
        let at = now.as_millis();
        let events = event_ids.iter().copied().map(as_i64).collect::<Vec<_>>();
        self.write(move |conn| {
            let mut moved = Vec::new();
            for event in events {
                let changed = conn.execute(
                    "UPDATE worker_events SET status = ?3, note = ?4, settled_at = ?5
                      WHERE worker_id = ?1 AND event_id = ?2 AND status = 'owned'",
                    params![worker_id, event, status, note, at],
                )?;
                if changed > 0 {
                    moved.push(event);
                }
            }
            Ok(moved)
        })
        .await
        .map(|moved| moved.into_iter().map(as_event).collect())
    }

    /// Settle everything the worker still owns. This is the wait-point sweep:
    /// what it leaves behind is exactly what the router has to pick up.
    pub async fn settle_owned_worker_events(
        &self,
        worker_id: &str,
        status: &str,
        note: Option<&str>,
        now: Timestamp,
    ) -> Result<Vec<EventId>> {
        let owned = self.owned_worker_events(worker_id).await?;
        self.settle_worker_events(worker_id, &owned, status, note, now)
            .await
    }

    pub async fn subscribe(&self, thread: &ThreadId, subscriber: &str, kind: &str) -> Result<()> {
        let thread = thread.as_str().to_owned();
        let subscriber = subscriber.to_owned();
        let kind = kind.to_owned();
        let created_at = Timestamp::now().as_millis();
        self.write(move |conn| {
            conn.execute(
                "INSERT OR REPLACE INTO thread_subscriptions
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
                "DELETE FROM thread_subscriptions WHERE subscriber_key = ?1",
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
                "DELETE FROM thread_subscriptions WHERE thread_id = ?1 AND subscriber_key = ?2",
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
                "SELECT subscriber_key FROM thread_subscriptions WHERE thread_id = ?1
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
                "SELECT thread_id, kind FROM thread_subscriptions WHERE subscriber_key = ?1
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
            let sql = format!(
                "SELECT {WORKER_COLUMNS_ALIASED},
                        (SELECT COUNT(*) FROM worker_reports r WHERE r.worker_id = w.id) AS reports_count,
                        (SELECT COUNT(DISTINCT m.turn_idx) FROM messages m
                          WHERE m.session_key = w.session_key) AS turns
                   FROM worker_state w
                  WHERE (?1 IS NULL OR w.status = ?1) AND (?2 IS NULL OR w.thread_id = ?2)
                  ORDER BY w.created_at DESC, w.id DESC LIMIT ?3"
            );
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(params![status, thread, limit as i64], |row| {
                Ok(WorkerListRow {
                    worker: worker_row(row)?,
                    // Read the counts by name: worker_row owns the prefix
                    // positions, so a new column must not shift these.
                    reports_count: row.get::<_, i64>("reports_count")? as usize,
                    turns: row.get::<_, i64>("turns")? as usize,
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

    /// Running task workers inside one scope: what the per-scope cap counts.
    /// Running task workers in one scope, narrowed to one pool: the interactive
    /// pool answers people, the scheduled pool carries out cron jobs, and each
    /// has its own cap so a noisy cron cannot starve somebody waiting.
    pub async fn running_task_count_in_scope_for(
        &self,
        scope: &str,
        origin: &str,
    ) -> Result<usize> {
        let scope = scope.to_owned();
        let origin = origin.to_owned();
        self.read(move |conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM worker_state WHERE kind = 'task' AND status = 'running'\n                 AND scope = ?1 AND origin = ?2",
                params![scope, origin],
                |row| row.get(0),
            )?;
            Ok(count as usize)
        })
        .await
    }

    pub async fn running_task_count_for(&self, origin: &str) -> Result<usize> {
        let origin = origin.to_owned();
        self.read(move |conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM worker_state WHERE kind = 'task' AND status = 'running'\n                 AND origin = ?1",
                [&origin],
                |row| row.get(0),
            )?;
            Ok(count as usize)
        })
        .await
    }

    pub async fn running_task_count_in_scope(&self, scope: &str) -> Result<usize> {
        let scope = scope.to_owned();
        self.read(move |conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM worker_state WHERE kind = 'task' AND status = 'running' AND scope = ?1",
                [&scope],
                |row| row.get(0),
            )?;
            Ok(count as usize)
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

    fn at(ms: i64) -> Timestamp {
        Timestamp::from_millis(ms)
    }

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
            scope: String::new(),
            last_active_at: 0,
            closed_at: None,
            resume_count: 0,
            close_reason: String::new(),
            owner_sender: String::new(),
            origin: "interactive".to_owned(),
        }
    }

    #[tokio::test]
    async fn workers_left_live_by_a_dead_process_go_to_sleep_on_startup() {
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
            assert_eq!(worker.status, "dormant");
            assert!(worker.finished_at.is_none());
        }
        let untouched = db.worker("w3").await.unwrap().unwrap();
        assert_eq!(untouched.status, "done");
        assert_eq!(untouched.finished_at, finished);
        assert_eq!(db.interrupt_orphaned_workers().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn sleeping_a_task_keeps_its_session_and_records_the_scope() {
        let db = db().await;
        db.create_worker(&worker("w1", "agent:main:worker:w1"))
            .await
            .unwrap();

        assert!(db.sleep_worker("w1", "group:g", at(500)).await.unwrap());
        let slept = db.worker("w1").await.unwrap().unwrap();
        assert_eq!(slept.status, "dormant");
        assert_eq!(slept.scope, "group:g");
        assert_eq!(slept.last_active_at, 500);
        assert!(slept.finished_at.is_none());
        assert_eq!(slept.session_key, "agent:main:worker:w1");
        assert!(!db.sleep_worker("w1", "group:g", at(600)).await.unwrap());
    }

    #[tokio::test]
    async fn waking_a_task_counts_the_resume() {
        let db = db().await;
        db.create_worker(&worker("w1", "agent:main:worker:w1"))
            .await
            .unwrap();
        db.sleep_worker("w1", "group:g", at(500)).await.unwrap();

        assert!(db.wake_worker("w1", "group:g", at(900)).await.unwrap());
        let woken = db.worker("w1").await.unwrap().unwrap();
        assert_eq!(woken.status, "running");
        assert_eq!(woken.resume_count, 1);
        assert_eq!(woken.last_active_at, 900);
        assert!(!db.wake_worker("w1", "group:g", at(1_000)).await.unwrap());
    }

    #[tokio::test]
    async fn closing_a_task_cannot_be_undone_by_a_late_finish() {
        let db = db().await;
        db.create_worker(&worker("w1", "agent:main:worker:w1"))
            .await
            .unwrap();

        assert!(
            db.close_worker("w1", "主人说不用了", at(700))
                .await
                .unwrap()
        );
        let closed = db.worker("w1").await.unwrap().unwrap();
        assert_eq!(closed.status, "closed");
        assert_eq!(closed.close_reason, "主人说不用了");
        assert_eq!(closed.closed_at, Some(700));
        assert!(closed.finished_at.is_none());

        db.finish_worker("w1", "done").await.unwrap();
        assert_eq!(
            db.worker("w1").await.unwrap().unwrap().status,
            "closed",
            "a late finish must not reopen a closed task"
        );
        assert!(!db.close_worker("w1", "again", at(800)).await.unwrap());
    }

    #[tokio::test]
    async fn sleeping_tasks_are_listed_by_scope_newest_first() {
        let db = db().await;
        for (id, scope, stamp) in [
            ("w1", "scope:a", 100_i64),
            ("w2", "scope:a", 300),
            ("w3", "scope:b", 200),
            ("w4", "", 400),
        ] {
            db.create_worker(&worker(id, &format!("agent:main:worker:{id}")))
                .await
                .unwrap();
            db.sleep_worker(id, scope, at(stamp)).await.unwrap();
        }
        db.create_worker(&worker("w5", "agent:main:worker:w5"))
            .await
            .unwrap();

        let ids = |workers: Vec<WorkerRecord>| {
            workers
                .into_iter()
                .map(|worker| worker.id)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            ids(db.dormant_workers_for_scope("scope:a", 10).await.unwrap()),
            vec!["w2".to_string(), "w1".to_string()]
        );
        assert_eq!(
            ids(db.dormant_workers_for_scope("scope:a", 1).await.unwrap()),
            vec!["w2".to_string()]
        );
        assert_eq!(
            ids(db.dormant_workers_for_scope("scope:b", 10).await.unwrap()),
            vec!["w3".to_string()]
        );
        assert!(
            db.dormant_workers_for_scope("scope:c", 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn history_size_counts_turns_and_characters() {
        use crate::session::history::{SessionStep, SessionTurn};

        let db = db().await;
        let key = SessionKey::from("agent:main:worker:w1".to_string());
        assert_eq!(db.history_size(&key).await.unwrap(), (0, 0));

        let turn = SessionTurn::from_steps(vec![SessionStep::new(
            genai::chat::ChatMessage::user("查一下黄仁勋"),
            None,
        )]);
        db.append_turn(&key, 0, &turn).await.unwrap();
        let (turns, chars) = db.history_size(&key).await.unwrap();
        assert_eq!(turns, 1);
        assert!(chars > 0);

        db.append_turn(&key, 1, &turn).await.unwrap();
        let (turns, more) = db.history_size(&key).await.unwrap();
        assert_eq!(turns, 2);
        assert!(more > chars);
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

    #[tokio::test]
    async fn an_owned_event_is_settled_once_and_keeps_its_first_outcome() {
        let db = db().await;
        db.record_worker_event("w1", &thread(), EventId(41), at(100))
            .await
            .unwrap();
        db.record_worker_event("w1", &thread(), EventId(42), at(101))
            .await
            .unwrap();
        assert_eq!(
            db.owned_worker_events("w1").await.unwrap(),
            vec![EventId(41), EventId(42)]
        );

        let moved = db
            .settle_worker_events("w1", &[EventId(41), EventId(42)], "answered", None, at(200))
            .await
            .unwrap();
        assert_eq!(moved, vec![EventId(41), EventId(42)]);
        assert!(db.owned_worker_events("w1").await.unwrap().is_empty());

        assert!(
            db.settle_worker_events("w1", &[EventId(41)], "declined", Some("not mine"), at(300))
                .await
                .unwrap()
                .is_empty(),
            "a settled event must not be settled again"
        );
        assert_eq!(
            db.worker_event_status("w1", EventId(41))
                .await
                .unwrap()
                .as_deref(),
            Some("answered")
        );
    }

    #[tokio::test]
    async fn the_wait_point_settles_exactly_what_that_worker_owns() {
        let db = db().await;
        db.record_worker_event("w1", &thread(), EventId(7), at(10))
            .await
            .unwrap();
        db.record_worker_event("w1", &thread(), EventId(8), at(11))
            .await
            .unwrap();
        db.record_worker_event("w2", &thread(), EventId(9), at(12))
            .await
            .unwrap();

        assert_eq!(
            db.settle_owned_worker_events("w1", "missed", Some("no exit"), at(20))
                .await
                .unwrap(),
            vec![EventId(7), EventId(8)]
        );
        assert_eq!(
            db.worker_event_status("w1", EventId(8))
                .await
                .unwrap()
                .as_deref(),
            Some("missed")
        );
        assert_eq!(
            db.owned_worker_events("w2").await.unwrap(),
            vec![EventId(9)]
        );
        assert!(
            db.settle_owned_worker_events("w1", "missed", None, at(30))
                .await
                .unwrap()
                .is_empty()
        );
    }
}
