//! Scheduled jobs: what fires at a wall-clock time, and the record of each run.
//!
//! A job belongs to a scope (who it is for) and carries one of three actions:
//! run a command, remind the user, or start a worker. The gateway decides how
//! to deliver; this module only stores the schedule and the run history.

use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use crate::database::Database;

#[derive(Debug, Clone, PartialEq)]
pub struct CronJob {
    pub id: String,
    /// The audience: which router, which memory partition.
    pub scope: String,
    /// `shell`, `remind` or `task`.
    pub kind: String,
    /// An inline command, for `kind = "shell"`.
    pub command: Option<String>,
    /// A script inside the scope workspace, for `kind = "shell"`.
    pub script_path: Option<String>,
    pub interpreter: Option<String>,
    pub workdir: Option<String>,
    /// What to say, for `kind = "remind"`.
    pub prompt: Option<String>,
    /// What to do, for `kind = "task"`.
    pub brief: Option<String>,
    pub name: Option<String>,
    /// Where the job was scheduled from. Context only, never a delivery target.
    pub origin_thread: Option<String>,
    /// The session that created the job; must be the router of `scope`.
    pub created_by: String,
    /// A five-field cron expression: `minute hour day month weekday`.
    pub schedule: String,
    pub timezone: String,
    /// `always`, `on_failure`, `on_change` or `never`.
    pub notify: String,
    pub next_run_at: i64,
    pub last_run_at: Option<i64>,
    pub last_result: Option<String>,
    pub fail_count: i64,
    pub enabled: bool,
    pub created_at: i64,
    /// `cron`, `once` or `every`: how `schedule` is read.
    pub recurrence: String,
    /// The instant a `once` job fires, epoch ms.
    pub run_at: Option<i64>,
    /// The interval of an `every` job, in seconds.
    pub every_secs: Option<i64>,
    /// Stop after this many firings; `None` keeps going.
    pub max_runs: Option<i64>,
    /// How many times the job has fired.
    pub runs: i64,
}

impl CronJob {
    /// The line a batch shows: what fired and why it is worth a look.
    pub fn describe(&self) -> String {
        let what = match self.kind.as_str() {
            "shell" => match (&self.script_path, &self.command) {
                (Some(path), _) => path.clone(),
                (None, Some(command)) => command.clone(),
                (None, None) => "(no command)".to_string(),
            },
            "remind" => self.prompt.clone().unwrap_or_default(),
            "task" => self.brief.clone().unwrap_or_default(),
            other => format!("({other})"),
        };
        let name = self.name.clone().unwrap_or_else(|| self.id.clone());
        let repeat = match (self.max_runs, self.runs) {
            (Some(max), _) => format!("{} · {}/{} 次", self.schedule, self.runs, max),
            (None, 0) => self.schedule.clone(),
            (None, runs) => format!("{} · 已跑 {runs} 次", self.schedule),
        };
        format!("{name}（{repeat}）· {what}")
    }
}

fn ensure_column(conn: &rusqlite::Connection, name: &str, ddl: &str) -> rusqlite::Result<()> {
    let exists: Option<String> = conn
        .query_row(
            "SELECT name FROM pragma_table_info('cron_job') WHERE name = ?1",
            rusqlite::params![name],
            |row| row.get(0),
        )
        .optional()?;
    if exists.is_none() {
        conn.execute(&format!("ALTER TABLE cron_job ADD COLUMN {name} {ddl}"), [])?;
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq)]
pub struct CronRun {
    pub job_id: String,
    pub scheduled_at: i64,
    pub status: String,
    pub exit_code: Option<i64>,
    pub output: Option<String>,
    /// The worker a `task` run started, if it started one.
    pub worker_id: Option<String>,
    /// The thread that worker watches.
    pub thread_id: Option<String>,
    /// The event this run produced, so a batch line traces back to it.
    pub event_id: Option<i64>,
    pub started_at: i64,
    pub finished_at: Option<i64>,
}

/// What one run turned out to be. `shell` fills the exit code and output,
/// `task` fills the worker and thread, `remind` usually fills neither. Every
/// kind records the event it produced.
#[derive(Debug, Clone, Copy, Default)]
pub struct CronOutcome<'a> {
    pub exit_code: Option<i64>,
    pub output: Option<&'a str>,
    pub worker_id: Option<&'a str>,
    pub thread_id: Option<&'a str>,
    pub event_id: Option<i64>,
}

impl Database {
    pub(crate) async fn init_crons_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS cron_job (
                     id            TEXT PRIMARY KEY,
                     scope         TEXT NOT NULL,
                     kind          TEXT NOT NULL,
                     command       TEXT,
                     script_path   TEXT,
                     interpreter   TEXT,
                     workdir       TEXT,
                     prompt        TEXT,
                     brief         TEXT,
                     name          TEXT,
                     origin_thread TEXT,
                     created_by    TEXT NOT NULL,
                     schedule      TEXT NOT NULL,
                     timezone      TEXT NOT NULL,
                     notify        TEXT NOT NULL,
                     next_run_at   INTEGER NOT NULL,
                     last_run_at   INTEGER,
                     last_result   TEXT,
                     fail_count    INTEGER NOT NULL DEFAULT 0,
                     enabled       INTEGER NOT NULL DEFAULT 1,
                     created_at    INTEGER NOT NULL,
                     recurrence    TEXT NOT NULL DEFAULT 'cron',
                     run_at        INTEGER,
                     every_secs    INTEGER,
                     max_runs      INTEGER,
                     runs          INTEGER NOT NULL DEFAULT 0
                 );
                 CREATE TABLE IF NOT EXISTS cron_run (
                     job_id       TEXT NOT NULL,
                     scheduled_at INTEGER NOT NULL,
                     status       TEXT NOT NULL,
                     exit_code    INTEGER,
                     output       TEXT,
                     worker_id    TEXT,
                     thread_id    TEXT,
                     event_id     INTEGER,
                     started_at   INTEGER NOT NULL,
                     finished_at  INTEGER,
                     PRIMARY KEY (job_id, scheduled_at)
                 );
                 CREATE INDEX IF NOT EXISTS cron_job_due
                     ON cron_job(enabled, next_run_at);
                 CREATE INDEX IF NOT EXISTS cron_run_status
                     ON cron_run(status, started_at);",
            )?;
            // Existing databases predate the recurrence columns.
            for (name, ddl) in [
                ("recurrence", "TEXT NOT NULL DEFAULT 'cron'"),
                ("run_at", "INTEGER"),
                ("every_secs", "INTEGER"),
                ("max_runs", "INTEGER"),
                ("runs", "INTEGER NOT NULL DEFAULT 0"),
            ] {
                ensure_column(conn, name, ddl)?;
            }
            Ok(())
        })
        .await
    }

    pub async fn create_cron(&self, job: &CronJob) -> Result<()> {
        let job = job.clone();
        self.write(move |conn| {
            conn.execute(
                "INSERT INTO cron_job (
                     id, scope, kind, command, script_path, interpreter, workdir,
                     prompt, brief, name, origin_thread, created_by, schedule,
                     timezone, notify, next_run_at, last_run_at, last_result,
                     fail_count, enabled, created_at, recurrence, run_at,
                     every_secs, max_runs, runs
                 ) VALUES (
                     ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13,
                     ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24,
                     ?25, ?26
                 )",
                params![
                    job.id,
                    job.scope,
                    job.kind,
                    job.command,
                    job.script_path,
                    job.interpreter,
                    job.workdir,
                    job.prompt,
                    job.brief,
                    job.name,
                    job.origin_thread,
                    job.created_by,
                    job.schedule,
                    job.timezone,
                    job.notify,
                    job.next_run_at,
                    job.last_run_at,
                    job.last_result,
                    job.fail_count,
                    job.enabled as i64,
                    job.created_at,
                    job.recurrence,
                    job.run_at,
                    job.every_secs,
                    job.max_runs,
                    job.runs,
                ],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn cron_job(&self, id: &str) -> Result<Option<CronJob>> {
        let id = id.to_owned();
        self.read(move |conn| {
            let job = conn
                .query_row(
                    &format!("SELECT {CRON_COLUMNS} FROM cron_job WHERE id = ?1"),
                    params![id],
                    cron_row,
                )
                .optional()?;
            Ok(job)
        })
        .await
    }

    pub async fn crons_for_scope(&self, scope: &str) -> Result<Vec<CronJob>> {
        let scope = scope.to_owned();
        self.read(move |conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {CRON_COLUMNS} FROM cron_job WHERE scope = ?1 ORDER BY next_run_at"
            ))?;
            let rows = stmt.query_map(params![scope], cron_row)?;
            let mut jobs = Vec::new();
            for row in rows {
                jobs.push(row?);
            }
            Ok(jobs)
        })
        .await
    }

    /// Jobs that are due, oldest first. The caller advances `next_run_at` after
    /// it has actually run one, so a crash means a retry rather than a skip —
    /// which is why the run table, not this query, is the idempotency guard.
    /// Enabled jobs closest to running first, so the ticker can sleep until the
    /// earliest one. Stagger is applied by the caller, which knows the window.
    pub async fn upcoming_crons(&self, limit: usize) -> Result<Vec<CronJob>> {
        self.read(move |conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {CRON_COLUMNS} FROM cron_job
                 WHERE enabled = 1
                 ORDER BY next_run_at LIMIT ?1"
            ))?;
            let rows = stmt.query_map(params![limit as i64], cron_row)?;
            let mut jobs = Vec::new();
            for row in rows {
                jobs.push(row?);
            }
            Ok(jobs)
        })
        .await
    }

    /// Every job, disabled ones included, for the webui: it shows what exists,
    /// not only what is about to fire.
    pub async fn list_crons(&self, scope: Option<String>, limit: usize) -> Result<Vec<CronJob>> {
        self.read(move |conn| {
            let mut jobs = Vec::new();
            match scope {
                Some(scope) => {
                    let mut stmt = conn.prepare(&format!(
                        "SELECT {CRON_COLUMNS} FROM cron_job WHERE scope = ?1
                         ORDER BY enabled DESC, next_run_at LIMIT ?2"
                    ))?;
                    let rows = stmt.query_map(params![scope, limit as i64], cron_row)?;
                    for row in rows {
                        jobs.push(row?);
                    }
                }
                None => {
                    let mut stmt = conn.prepare(&format!(
                        "SELECT {CRON_COLUMNS} FROM cron_job
                         ORDER BY enabled DESC, next_run_at LIMIT ?1"
                    ))?;
                    let rows = stmt.query_map(params![limit as i64], cron_row)?;
                    for row in rows {
                        jobs.push(row?);
                    }
                }
            }
            Ok(jobs)
        })
        .await
    }

    /// When the earliest enabled job wants to run, so the ticker can sleep
    /// until then instead of polling.
    pub async fn next_due_at(&self) -> Result<Option<i64>> {
        self.read(|conn| {
            let next: Option<i64> = conn.query_row(
                "SELECT MIN(next_run_at) FROM cron_job WHERE enabled = 1",
                [],
                |row| row.get(0),
            )?;
            Ok(next)
        })
        .await
    }

    pub async fn due_crons(&self, now_ms: i64, limit: usize) -> Result<Vec<CronJob>> {
        self.read(move |conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {CRON_COLUMNS} FROM cron_job
                 WHERE enabled = 1 AND next_run_at <= ?1
                 ORDER BY next_run_at LIMIT ?2"
            ))?;
            let rows = stmt.query_map(params![now_ms, limit as i64], cron_row)?;
            let mut jobs = Vec::new();
            for row in rows {
                jobs.push(row?);
            }
            Ok(jobs)
        })
        .await
    }

    /// A run that got through clears the failure streak; only the host's own
    /// errors add to it, so the two counters live in different places.
    pub async fn reset_cron_failures(&self, id: &str) -> Result<()> {
        let id = id.to_owned();
        self.write(move |conn| {
            conn.execute(
                "UPDATE cron_job SET fail_count = 0 WHERE id = ?1",
                params![id],
            )?;
            Ok(())
        })
        .await
    }

    /// Record one firing.
    ///
    /// `next_run_at = None` means the job has no future — it ran once, or used
    /// up `max_runs` — so it is disabled instead of being rescheduled. The run
    /// counter moves on every attempt, failures included: "how many times has
    /// this fired" is a different question from "did it succeed".
    pub async fn reschedule_cron(
        &self,
        id: &str,
        next_run_at: Option<i64>,
        last_run_at: i64,
        last_result: &str,
    ) -> Result<()> {
        let id = id.to_owned();
        let last_result = last_result.to_owned();
        self.write(move |conn| {
            conn.execute(
                "UPDATE cron_job
                    SET runs = runs + 1,
                        next_run_at = COALESCE(?2, next_run_at),
                        last_run_at = ?3,
                        last_result = ?4,
                        enabled = CASE WHEN ?2 IS NULL THEN 0 ELSE enabled END
                  WHERE id = ?1",
                params![id, next_run_at, last_run_at, last_result],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn remove_cron(&self, id: &str) -> Result<()> {
        let id = id.to_owned();
        self.write(move |conn| {
            conn.execute("DELETE FROM cron_job WHERE id = ?1", params![id])?;
            conn.execute("DELETE FROM cron_run WHERE job_id = ?1", params![id])?;
            Ok(())
        })
        .await
    }

    pub async fn set_cron_enabled(&self, id: &str, enabled: bool) -> Result<()> {
        let id = id.to_owned();
        self.write(move |conn| {
            conn.execute(
                "UPDATE cron_job SET enabled = ?2 WHERE id = ?1",
                params![id, enabled as i64],
            )?;
            Ok(())
        })
        .await
    }

    /// Count a failed run and disable the job once it has failed too often.
    /// Returns the failure count after this one.
    pub async fn fail_cron(&self, id: &str, max_failures: i64, reason: &str) -> Result<i64> {
        let id = id.to_owned();
        let reason = reason.to_owned();
        self.write(move |conn| {
            conn.execute(
                "UPDATE cron_job SET fail_count = fail_count + 1, last_result = ?2
                 WHERE id = ?1",
                params![id, reason],
            )?;
            let failures: i64 = conn.query_row(
                "SELECT fail_count FROM cron_job WHERE id = ?1",
                params![id],
                |row| row.get(0),
            )?;
            if failures >= max_failures {
                conn.execute("UPDATE cron_job SET enabled = 0 WHERE id = ?1", params![id])?;
            }
            Ok(failures)
        })
        .await
    }

    /// Claim one run of a job. False means another tick already claimed it —
    /// the row is the guard that keeps a side-effecting job from running twice.
    pub async fn claim_cron_run(
        &self,
        job_id: &str,
        scheduled_at: i64,
        now_ms: i64,
    ) -> Result<bool> {
        let job_id = job_id.to_owned();
        self.write(move |conn| {
            let inserted = conn.execute(
                "INSERT OR IGNORE INTO cron_run
                     (job_id, scheduled_at, status, started_at)
                 VALUES (?1, ?2, 'running', ?3)",
                params![job_id, scheduled_at, now_ms],
            )?;
            Ok(inserted == 1)
        })
        .await
    }

    /// Close a run. `status` is what the host managed to do (`done`, `failed`,
    /// `unknown`); what the work itself achieved lives in the worker or the
    /// exit code, never in this column.
    pub async fn finish_cron_run(
        &self,
        job_id: &str,
        scheduled_at: i64,
        status: &str,
        outcome: CronOutcome<'_>,
        now_ms: i64,
    ) -> Result<()> {
        let job_id = job_id.to_owned();
        let status = status.to_owned();
        let output = outcome.output.map(str::to_owned);
        let worker_id = outcome.worker_id.map(str::to_owned);
        let thread_id = outcome.thread_id.map(str::to_owned);
        self.write(move |conn| {
            conn.execute(
                "UPDATE cron_run SET status = ?3, exit_code = ?4, output = ?5,
                        worker_id = ?6, thread_id = ?7, event_id = ?8,
                        finished_at = ?9
                 WHERE job_id = ?1 AND scheduled_at = ?2",
                params![
                    job_id,
                    scheduled_at,
                    status,
                    outcome.exit_code,
                    output,
                    worker_id,
                    thread_id,
                    outcome.event_id,
                    now_ms
                ],
            )?;
            Ok(())
        })
        .await
    }

    /// Runs that were claimed but never finished: a crash between claim and
    /// completion. They are reported, never re-run.
    pub async fn unfinished_cron_runs(&self) -> Result<Vec<CronRun>> {
        self.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT job_id, scheduled_at, status, exit_code, output, worker_id, thread_id, event_id, started_at, finished_at
                 FROM cron_run WHERE status = 'running' ORDER BY started_at",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok(CronRun {
                    job_id: row.get(0)?,
                    scheduled_at: row.get(1)?,
                    status: row.get(2)?,
                    exit_code: row.get(3)?,
                    output: row.get(4)?,
                    worker_id: row.get(5)?,
                    thread_id: row.get(6)?,
                    event_id: row.get(7)?,
                    started_at: row.get(8)?,
                    finished_at: row.get(9)?,
                })
            })?;
            let mut runs = Vec::new();
            for row in rows {
                runs.push(row?);
            }
            Ok(runs)
        })
        .await
    }

    pub async fn cron_runs(&self, job_id: &str, limit: usize) -> Result<Vec<CronRun>> {
        let job_id = job_id.to_owned();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT job_id, scheduled_at, status, exit_code, output, worker_id, thread_id, event_id, started_at, finished_at
                 FROM cron_run WHERE job_id = ?1
                 ORDER BY scheduled_at DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![job_id, limit as i64], |row| {
                Ok(CronRun {
                    job_id: row.get(0)?,
                    scheduled_at: row.get(1)?,
                    status: row.get(2)?,
                    exit_code: row.get(3)?,
                    output: row.get(4)?,
                    worker_id: row.get(5)?,
                    thread_id: row.get(6)?,
                    event_id: row.get(7)?,
                    started_at: row.get(8)?,
                    finished_at: row.get(9)?,
                })
            })?;
            let mut runs = Vec::new();
            for row in rows {
                runs.push(row?);
            }
            Ok(runs)
        })
        .await
    }
}

const CRON_COLUMNS: &str = "id, scope, kind, command, script_path, interpreter, workdir, \
     prompt, brief, name, origin_thread, created_by, schedule, timezone, notify, \
     next_run_at, last_run_at, last_result, fail_count, enabled, created_at, \
     recurrence, run_at, every_secs, max_runs, runs";

fn cron_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<CronJob> {
    Ok(CronJob {
        id: row.get(0)?,
        scope: row.get(1)?,
        kind: row.get(2)?,
        command: row.get(3)?,
        script_path: row.get(4)?,
        interpreter: row.get(5)?,
        workdir: row.get(6)?,
        prompt: row.get(7)?,
        brief: row.get(8)?,
        name: row.get(9)?,
        origin_thread: row.get(10)?,
        created_by: row.get(11)?,
        schedule: row.get(12)?,
        timezone: row.get(13)?,
        notify: row.get(14)?,
        next_run_at: row.get(15)?,
        last_run_at: row.get(16)?,
        last_result: row.get(17)?,
        fail_count: row.get(18)?,
        enabled: row.get::<_, i64>(19)? != 0,
        created_at: row.get(20)?,
        recurrence: row.get(21)?,
        run_at: row.get(22)?,
        every_secs: row.get(23)?,
        max_runs: row.get(24)?,
        runs: row.get(25)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a_job(id: &str, next_run_at: i64) -> CronJob {
        CronJob {
            id: id.to_string(),
            scope: "owner".to_string(),
            kind: "shell".to_string(),
            command: Some("echo hi".to_string()),
            script_path: None,
            interpreter: None,
            workdir: None,
            prompt: None,
            brief: None,
            name: Some("每天备份".to_string()),
            origin_thread: None,
            created_by: "agent:main:router:owner".to_string(),
            schedule: "0 0 3 * * *".to_string(),
            timezone: "Asia/Shanghai".to_string(),
            notify: "on_failure".to_string(),
            next_run_at,
            last_run_at: None,
            last_result: None,
            fail_count: 0,
            enabled: true,
            created_at: 0,
            recurrence: "cron".to_string(),
            run_at: None,
            every_secs: None,
            max_runs: None,
            runs: 0,
        }
    }

    #[tokio::test]
    async fn only_due_jobs_are_listed_and_rescheduling_clears_them() {
        let database = Database::in_memory().await.unwrap();
        database.create_cron(&a_job("c1", 1_000)).await.unwrap();
        database.create_cron(&a_job("c2", 9_000)).await.unwrap();

        let due = database.due_crons(5_000, 10).await.unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].id, "c1");

        database
            .reschedule_cron("c1", Some(20_000), 5_000, "ok")
            .await
            .unwrap();
        assert!(database.due_crons(5_000, 10).await.unwrap().is_empty());
        let job = database.cron_job("c1").await.unwrap().unwrap();
        assert_eq!(job.next_run_at, 20_000);
        assert_eq!(job.last_result.as_deref(), Some("ok"));
    }

    #[tokio::test]
    async fn a_run_can_be_claimed_only_once() {
        let database = Database::in_memory().await.unwrap();
        database.create_cron(&a_job("c1", 1_000)).await.unwrap();

        assert!(database.claim_cron_run("c1", 1_000, 1_000).await.unwrap());
        assert!(!database.claim_cron_run("c1", 1_000, 1_500).await.unwrap());

        let outcome = CronOutcome {
            exit_code: Some(0),
            output: Some("hi"),
            ..Default::default()
        };
        database
            .finish_cron_run("c1", 1_000, "done", outcome, 2_000)
            .await
            .unwrap();
        let runs = database.cron_runs("c1", 5).await.unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].status, "done");
        assert_eq!(runs[0].output.as_deref(), Some("hi"));
    }

    #[tokio::test]
    async fn an_unfinished_run_is_reported_not_rerun() {
        let database = Database::in_memory().await.unwrap();
        database.create_cron(&a_job("c1", 1_000)).await.unwrap();
        database.claim_cron_run("c1", 1_000, 1_000).await.unwrap();

        let unfinished = database.unfinished_cron_runs().await.unwrap();
        assert_eq!(unfinished.len(), 1);
        assert_eq!(unfinished[0].job_id, "c1");
        // Still claimed, so a later tick cannot start it a second time.
        assert!(!database.claim_cron_run("c1", 1_000, 3_000).await.unwrap());
    }

    #[tokio::test]
    async fn a_job_is_disabled_after_too_many_failures() {
        let database = Database::in_memory().await.unwrap();
        database.create_cron(&a_job("c1", 1_000)).await.unwrap();

        assert_eq!(database.fail_cron("c1", 3, "boom").await.unwrap(), 1);
        assert_eq!(database.fail_cron("c1", 3, "boom").await.unwrap(), 2);
        assert!(database.cron_job("c1").await.unwrap().unwrap().enabled);
        assert_eq!(database.fail_cron("c1", 3, "boom").await.unwrap(), 3);
        assert!(!database.cron_job("c1").await.unwrap().unwrap().enabled);
    }

    #[tokio::test]
    async fn a_task_run_records_the_worker_it_started() {
        let database = Database::in_memory().await.unwrap();
        let mut job = a_job("c1", 1_000);
        job.kind = "task".to_string();
        job.command = None;
        job.brief = Some("查一下发布情况".to_string());
        database.create_cron(&job).await.unwrap();
        database.claim_cron_run("c1", 1_000, 1_000).await.unwrap();

        let outcome = CronOutcome {
            worker_id: Some("w13"),
            thread_id: Some("qq:group:default:1:msg%3A9"),
            event_id: Some(77),
            ..Default::default()
        };
        database
            .finish_cron_run("c1", 1_000, "done", outcome, 2_000)
            .await
            .unwrap();

        let runs = database.cron_runs("c1", 5).await.unwrap();
        assert_eq!(runs[0].status, "done");
        assert_eq!(runs[0].worker_id.as_deref(), Some("w13"));
        assert_eq!(
            runs[0].thread_id.as_deref(),
            Some("qq:group:default:1:msg%3A9")
        );
        assert_eq!(runs[0].event_id, Some(77));
    }

    #[tokio::test]
    async fn a_job_describes_itself_for_a_batch() {
        let job = a_job("c1", 0);
        assert_eq!(job.describe(), "每天备份（0 0 3 * * *）· echo hi");
    }
}
