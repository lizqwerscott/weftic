//! Persistence for the Ticket runtime's scheduled jobs and runs.
//!
//! The legacy `cron_job` / `cron_run` tables belong to the super-agent. These
//! plural tables are the Ticket model: every job names its conversation and
//! every firing has an explicit run row.

use anyhow::{Result, bail};
use rusqlite::{Connection, OptionalExtension, params};

use crate::database::Database;
use crate::database::ticket_inputs::save_input;
use crate::database::ticket_threads::{save_conversation_row, save_trigger_row};
use crate::database::ticket_workers::{save_assignment, save_worker};
use crate::ticket::cron::{
    CronJobKind, CronNotify, CronOverlap, CronRunStatus, TicketCronJob, TicketCronRun,
};
use crate::ticket::{Assignment, Conversation, Ticket, TicketInput, Trigger, Worker};

/// What the scheduler should do after asking to fire one occurrence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CronClaim {
    /// The run row is `running`; execute it now.
    Started(TicketCronRun),
    /// Overlap policy `skip`: a skipped row was recorded.
    Skipped(TicketCronRun),
    /// Overlap policy `queue`: the row is `pending` and waits for a slot.
    Queued(TicketCronRun),
}

impl Database {
    pub(crate) async fn init_ticket_cron_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS cron_jobs (
                     id              TEXT PRIMARY KEY,
                     source          TEXT NOT NULL,
                     conversation_id TEXT NOT NULL REFERENCES conversations(id),
                     scope           TEXT NOT NULL,
                     kind            TEXT NOT NULL CHECK(kind IN ('shell','remind','task')),
                     notify          TEXT NOT NULL CHECK(notify IN ('always','on_failure','on_change','never')),
                     rrule           TEXT NOT NULL,
                     next_at         INTEGER NOT NULL,
                     overlap_policy  TEXT NOT NULL DEFAULT 'skip' CHECK(overlap_policy IN ('skip','queue','replace','parallel')),
                     enabled         INTEGER NOT NULL DEFAULT 1,
                     command         TEXT,
                     script_path     TEXT,
                     interpreter     TEXT,
                     workdir         TEXT,
                     prompt          TEXT,
                     brief           TEXT,
                     name            TEXT,
                     timezone        TEXT NOT NULL DEFAULT 'local',
                     max_runs        INTEGER,
                     runs            INTEGER NOT NULL DEFAULT 0,
                     last_result     TEXT,
                     fail_count      INTEGER NOT NULL DEFAULT 0,
                     meta            TEXT NOT NULL DEFAULT '{}'
                 );
                 CREATE INDEX IF NOT EXISTS cron_jobs_due ON cron_jobs(enabled, next_at);
                 CREATE INDEX IF NOT EXISTS cron_jobs_scope ON cron_jobs(scope, next_at);

                 CREATE TABLE IF NOT EXISTS cron_runs (
                     id           TEXT PRIMARY KEY,
                     job_id       TEXT NOT NULL REFERENCES cron_jobs(id) ON DELETE CASCADE,
                     trigger_id   TEXT,
                     status       TEXT NOT NULL CHECK(status IN ('pending','running','succeeded','failed','skipped','cancelled')),
                     scheduled_at INTEGER NOT NULL,
                     started_at   INTEGER NOT NULL,
                     finished_at  INTEGER,
                     output       TEXT,
                     error        TEXT,
                     meta         TEXT NOT NULL DEFAULT '{}'
                 );
                 CREATE INDEX IF NOT EXISTS cron_runs_job ON cron_runs(job_id, scheduled_at DESC);
                 CREATE INDEX IF NOT EXISTS cron_runs_active ON cron_runs(job_id, status)
                     WHERE status IN ('pending','running');"
            )?;
            Ok(())
        })
        .await
    }

    /// A process that dies mid-run leaves `running` rows behind. They must not
    /// be executed a second time on restart, so close them as failed; the due
    /// job then sees an existing run, records the occurrence as skipped, and
    /// advances instead of firing it again.
    pub async fn recover_interrupted_ticket_cron_runs(&self, now: i64) -> Result<usize> {
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE cron_runs
                    SET status = 'failed',
                        error = COALESCE(error, 'interrupted by restart'),
                        finished_at = ?1
                  WHERE status = 'running'",
                [now],
            )?;
            Ok(changed)
        })
        .await
    }

    pub async fn save_ticket_cron_job(&self, job: &TicketCronJob) -> Result<()> {
        job.validate()?;
        let job = job.clone();
        self.write(move |conn| save_cron_job(conn, &job)).await
    }

    pub async fn load_ticket_cron_job(&self, id: &str) -> Result<Option<TicketCronJob>> {
        let id = id.to_string();
        self.read(move |conn| load_cron_job(conn, &id)).await
    }

    pub async fn ticket_cron_jobs_for_scope(&self, scope: &str) -> Result<Vec<TicketCronJob>> {
        let scope = scope.to_string();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, source, conversation_id, scope, kind, notify, rrule, next_at,
                        overlap_policy, enabled, command, script_path, interpreter, workdir,
                        prompt, brief, name, timezone, max_runs, runs, last_result, fail_count, meta
                   FROM cron_jobs WHERE scope = ?1 ORDER BY next_at, id",
            )?;
            let rows = stmt.query_map([scope], cron_job_from_row)?;
            let mut jobs = Vec::new();
            for row in rows {
                jobs.push(cron_job_from_raw(row?)?);
            }
            Ok(jobs)
        })
        .await
    }

    /// Enabled jobs whose next occurrence is due. The scheduler runs them in
    /// `next_at` order, so a late job does not starve an older one.
    pub async fn due_ticket_cron_jobs(&self, now: i64, limit: usize) -> Result<Vec<TicketCronJob>> {
        self.read(move |conn| {
            let limit = i64::try_from(limit).unwrap_or(i64::MAX);
            let mut stmt = conn.prepare(
                "SELECT id, source, conversation_id, scope, kind, notify, rrule, next_at,
                        overlap_policy, enabled, command, script_path, interpreter, workdir,
                        prompt, brief, name, timezone, max_runs, runs, last_result, fail_count, meta
                   FROM cron_jobs
                  WHERE enabled = 1 AND next_at <= ?1
                  ORDER BY next_at, id LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![now, limit], cron_job_from_row)?;
            let mut jobs = Vec::new();
            for row in rows {
                jobs.push(cron_job_from_raw(row?)?);
            }
            Ok(jobs)
        })
        .await
    }

    /// Claim one occurrence. The write transaction serializes two schedulers,
    /// and the run id makes a repeated claim idempotent.
    pub async fn claim_ticket_cron_run(
        &self,
        job_id: &str,
        scheduled_at: i64,
        now: i64,
    ) -> Result<CronClaim> {
        let job_id = job_id.to_string();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            let job = load_cron_job(&tx, &job_id)?
                .ok_or_else(|| anyhow::anyhow!("cron job {job_id} does not exist"))?;
            let run_id = format!("run:{}:{scheduled_at}", job.id);
            if let Some(existing) = load_cron_run(&tx, &run_id)? {
                let claim = match existing.status {
                    CronRunStatus::Running => CronClaim::Started(existing),
                    CronRunStatus::Pending => CronClaim::Queued(existing),
                    _ => CronClaim::Skipped(existing),
                };
                tx.commit()?;
                return Ok(claim);
            }

            let active = active_cron_runs(&tx, &job.id)?;
            if active.is_empty() {
                let run = new_run(&run_id, &job.id, scheduled_at, now, CronRunStatus::Running);
                insert_run(&tx, &run)?;
                tx.commit()?;
                return Ok(CronClaim::Started(run));
            }

            match job.overlap_policy {
                CronOverlap::Parallel => {
                    let run = new_run(&run_id, &job.id, scheduled_at, now, CronRunStatus::Running);
                    insert_run(&tx, &run)?;
                    tx.commit()?;
                    Ok(CronClaim::Started(run))
                }
                CronOverlap::Queue => {
                    let run = new_run(&run_id, &job.id, scheduled_at, now, CronRunStatus::Pending);
                    insert_run(&tx, &run)?;
                    tx.commit()?;
                    Ok(CronClaim::Queued(run))
                }
                CronOverlap::Replace => {
                    for active in active {
                        tx.execute(
                            "UPDATE cron_runs SET status = 'cancelled', finished_at = ?2
                              WHERE id = ?1",
                            params![active.id, now],
                        )?;
                    }
                    let run = new_run(&run_id, &job.id, scheduled_at, now, CronRunStatus::Running);
                    insert_run(&tx, &run)?;
                    tx.commit()?;
                    Ok(CronClaim::Started(run))
                }
                CronOverlap::Skip => {
                    let mut run =
                        new_run(&run_id, &job.id, scheduled_at, now, CronRunStatus::Skipped);
                    run.finished_at = Some(now);
                    run.output = Some("overlap: an earlier run is still active".to_string());
                    insert_run(&tx, &run)?;
                    tx.commit()?;
                    Ok(CronClaim::Skipped(run))
                }
            }
        })
        .await
    }

    /// Pending runs whose job currently has no running occurrence. A queued
    /// occurrence waits until the earlier run finishes.
    pub async fn pending_ticket_cron_runs(&self, limit: usize) -> Result<Vec<TicketCronRun>> {
        self.read(move |conn| {
            let limit = i64::try_from(limit).unwrap_or(i64::MAX);
            let mut stmt = conn.prepare(
                "SELECT r.id, r.job_id, r.trigger_id, r.status, r.scheduled_at, r.started_at,
                        r.finished_at, r.output, r.error, r.meta
                   FROM cron_runs r
                   JOIN cron_jobs j ON j.id = r.job_id
                  WHERE r.status = 'pending' AND j.enabled = 1
                    AND NOT EXISTS (
                        SELECT 1 FROM cron_runs o
                         WHERE o.job_id = r.job_id AND o.status = 'running' AND o.id <> r.id
                    )
                  ORDER BY r.scheduled_at, r.id LIMIT ?1",
            )?;
            let rows = stmt.query_map([limit], cron_run_from_row)?;
            let mut runs = Vec::new();
            for row in rows {
                runs.push(cron_run_from_raw(row?)?);
            }
            Ok(runs)
        })
        .await
    }

    /// Start a queued run if no other occurrence of the same job is running.
    pub async fn start_pending_ticket_cron_run(&self, run_id: &str, now: i64) -> Result<bool> {
        let run_id = run_id.to_string();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            let Some(run) = load_cron_run(&tx, &run_id)? else {
                tx.commit()?;
                return Ok(false);
            };
            if run.status != CronRunStatus::Pending {
                tx.commit()?;
                return Ok(false);
            }
            let running: i64 = tx.query_row(
                "SELECT COUNT(*) FROM cron_runs WHERE job_id = ?1 AND status = 'running'",
                [&run.job_id],
                |row| row.get(0),
            )?;
            if running > 0 {
                tx.commit()?;
                return Ok(false);
            }
            tx.execute(
                "UPDATE cron_runs SET status = 'running', started_at = ?2 WHERE id = ?1",
                params![run.id, now],
            )?;
            tx.commit()?;
            Ok(true)
        })
        .await
    }

    pub async fn finish_ticket_cron_run(
        &self,
        run_id: &str,
        status: CronRunStatus,
        trigger_id: Option<&str>,
        output: Option<&str>,
        error: Option<&str>,
        now: i64,
    ) -> Result<()> {
        if status.is_active() {
            bail!("cron run {run_id} cannot finish as {}", status.as_str());
        }
        let run_id = run_id.to_string();
        let trigger_id = trigger_id.map(str::to_owned);
        let output = output.map(str::to_owned);
        let error = error.map(str::to_owned);
        self.write(move |conn| {
            conn.execute(
                "UPDATE cron_runs
                    SET status = ?2, trigger_id = ?3, output = ?4, error = ?5, finished_at = ?6
                  WHERE id = ?1 AND status IN ('pending','running')",
                params![run_id, status.as_str(), trigger_id, output, error, now],
            )?;
            Ok(())
        })
        .await
    }

    /// Move a job to its next occurrence and record the outcome. `runs` counts
    /// completed firings; `fail_count` counts host failures, not a command's
    /// non-zero exit.
    #[allow(clippy::too_many_arguments)]
    pub async fn reschedule_ticket_cron_job(
        &self,
        job_id: &str,
        next_at: i64,
        runs: i64,
        last_result: Option<&str>,
        fail_count: i64,
        enabled: bool,
        now: i64,
    ) -> Result<()> {
        let job_id = job_id.to_string();
        let last_result = last_result.map(str::to_owned);
        self.write(move |conn| {
            conn.execute(
                "UPDATE cron_jobs
                    SET next_at = ?2, runs = ?3, last_result = ?4, fail_count = ?5,
                        enabled = ?6
                  WHERE id = ?1",
                params![
                    job_id,
                    next_at,
                    runs,
                    last_result,
                    fail_count,
                    enabled as i64
                ],
            )?;
            let _ = now;
            Ok(())
        })
        .await
    }

    pub async fn set_ticket_cron_enabled(&self, job_id: &str, enabled: bool) -> Result<()> {
        let job_id = job_id.to_string();
        self.write(move |conn| {
            conn.execute(
                "UPDATE cron_jobs SET enabled = ?2 WHERE id = ?1",
                params![job_id, enabled as i64],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn remove_ticket_cron_job(&self, job_id: &str) -> Result<()> {
        let job_id = job_id.to_string();
        self.write(move |conn| {
            conn.execute("DELETE FROM cron_jobs WHERE id = ?1", [job_id])?;
            Ok(())
        })
        .await
    }

    /// Save a fired task as one unit: the audit Trigger, the automation Ticket,
    /// its note, and the Worker claim. A crash must not leave a Ticket with no
    /// executor or a claimed Worker with no Ticket.
    pub async fn save_cron_task(
        &self,
        conversation: &Conversation,
        trigger: &Trigger,
        ticket: &Ticket,
        input: &TicketInput,
        worker: &Worker,
        assignment: &Assignment,
    ) -> Result<()> {
        let conversation = conversation.clone();
        let trigger = trigger.clone();
        let ticket = ticket.clone();
        let input = input.clone();
        let worker = worker.clone();
        let assignment = assignment.clone();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            save_conversation_row(&tx, &conversation)?;
            save_trigger_row(&tx, &trigger)?;
            crate::database::tickets::save_ticket_graph(&tx, &ticket)?;
            save_input(&tx, &input)?;
            save_worker(&tx, &worker)?;
            save_assignment(&tx, &assignment)?;
            tx.commit()?;
            Ok(())
        })
        .await
    }
}

fn new_run(
    id: &str,
    job_id: &str,
    scheduled_at: i64,
    now: i64,
    status: CronRunStatus,
) -> TicketCronRun {
    TicketCronRun {
        id: id.to_string(),
        job_id: job_id.to_string(),
        trigger_id: None,
        status,
        scheduled_at,
        started_at: now,
        finished_at: None,
        output: None,
        error: None,
        meta: "{}".to_string(),
    }
}

fn insert_run(conn: &Connection, run: &TicketCronRun) -> Result<()> {
    conn.execute(
        "INSERT INTO cron_runs (id, job_id, trigger_id, status, scheduled_at, started_at, finished_at, output, error, meta)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            run.id,
            run.job_id,
            run.trigger_id,
            run.status.as_str(),
            run.scheduled_at,
            run.started_at,
            run.finished_at,
            run.output,
            run.error,
            run.meta,
        ],
    )?;
    Ok(())
}

fn active_cron_runs(conn: &Connection, job_id: &str) -> Result<Vec<TicketCronRun>> {
    let mut stmt = conn.prepare(
        "SELECT id, job_id, trigger_id, status, scheduled_at, started_at, finished_at, output, error, meta
           FROM cron_runs WHERE job_id = ?1 AND status IN ('pending','running')
          ORDER BY started_at, id",
    )?;
    let rows = stmt.query_map([job_id], cron_run_from_row)?;
    let mut runs = Vec::new();
    for row in rows {
        runs.push(cron_run_from_raw(row?)?);
    }
    Ok(runs)
}

fn save_cron_job(conn: &Connection, job: &TicketCronJob) -> Result<()> {
    conn.execute(
        "INSERT INTO cron_jobs (
             id, source, conversation_id, scope, kind, notify, rrule, next_at,
             overlap_policy, enabled, command, script_path, interpreter, workdir,
             prompt, brief, name, timezone, max_runs, runs, last_result, fail_count, meta
         ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23)
         ON CONFLICT(id) DO UPDATE SET
             source = excluded.source, conversation_id = excluded.conversation_id,
             scope = excluded.scope, kind = excluded.kind, notify = excluded.notify,
             rrule = excluded.rrule, next_at = excluded.next_at,
             overlap_policy = excluded.overlap_policy, enabled = excluded.enabled,
             command = excluded.command, script_path = excluded.script_path,
             interpreter = excluded.interpreter, workdir = excluded.workdir,
             prompt = excluded.prompt, brief = excluded.brief, name = excluded.name,
             timezone = excluded.timezone, max_runs = excluded.max_runs, runs = excluded.runs,
             last_result = excluded.last_result, fail_count = excluded.fail_count,
             meta = excluded.meta",
        params![
            job.id,
            job.source,
            job.conversation_id,
            job.scope,
            job.kind.as_str(),
            job.notify.as_str(),
            job.rrule,
            job.next_at,
            job.overlap_policy.as_str(),
            job.enabled as i64,
            job.command,
            job.script_path,
            job.interpreter,
            job.workdir,
            job.prompt,
            job.brief,
            job.name,
            job.timezone,
            job.max_runs,
            job.runs,
            job.last_result,
            job.fail_count,
            job.meta,
        ],
    )?;
    Ok(())
}

fn load_cron_job(conn: &Connection, id: &str) -> Result<Option<TicketCronJob>> {
    let row = conn
        .query_row(
            "SELECT id, source, conversation_id, scope, kind, notify, rrule, next_at,
                    overlap_policy, enabled, command, script_path, interpreter, workdir,
                    prompt, brief, name, timezone, max_runs, runs, last_result, fail_count, meta
               FROM cron_jobs WHERE id = ?1",
            [id],
            cron_job_from_row,
        )
        .optional()?;
    row.map(cron_job_from_raw).transpose()
}

fn load_cron_run(conn: &Connection, id: &str) -> Result<Option<TicketCronRun>> {
    let row = conn
        .query_row(
            "SELECT id, job_id, trigger_id, status, scheduled_at, started_at, finished_at, output, error, meta
               FROM cron_runs WHERE id = ?1",
            [id],
            cron_run_from_row,
        )
        .optional()?;
    row.map(cron_run_from_raw).transpose()
}

struct RawCronJob {
    id: String,
    source: String,
    conversation_id: String,
    scope: String,
    kind: String,
    notify: String,
    rrule: String,
    next_at: i64,
    overlap_policy: String,
    enabled: i64,
    command: Option<String>,
    script_path: Option<String>,
    interpreter: Option<String>,
    workdir: Option<String>,
    prompt: Option<String>,
    brief: Option<String>,
    name: Option<String>,
    timezone: String,
    max_runs: Option<i64>,
    runs: i64,
    last_result: Option<String>,
    fail_count: i64,
    meta: String,
}

fn cron_job_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawCronJob> {
    Ok(RawCronJob {
        id: row.get(0)?,
        source: row.get(1)?,
        conversation_id: row.get(2)?,
        scope: row.get(3)?,
        kind: row.get(4)?,
        notify: row.get(5)?,
        rrule: row.get(6)?,
        next_at: row.get(7)?,
        overlap_policy: row.get(8)?,
        enabled: row.get(9)?,
        command: row.get(10)?,
        script_path: row.get(11)?,
        interpreter: row.get(12)?,
        workdir: row.get(13)?,
        prompt: row.get(14)?,
        brief: row.get(15)?,
        name: row.get(16)?,
        timezone: row.get(17)?,
        max_runs: row.get(18)?,
        runs: row.get(19)?,
        last_result: row.get(20)?,
        fail_count: row.get(21)?,
        meta: row.get(22)?,
    })
}

fn cron_job_from_raw(raw: RawCronJob) -> Result<TicketCronJob> {
    Ok(TicketCronJob {
        id: raw.id,
        source: raw.source,
        conversation_id: raw.conversation_id,
        scope: raw.scope,
        kind: CronJobKind::parse(&raw.kind)?,
        notify: CronNotify::parse(&raw.notify)?,
        rrule: raw.rrule,
        next_at: raw.next_at,
        overlap_policy: CronOverlap::parse(&raw.overlap_policy)?,
        enabled: raw.enabled != 0,
        command: raw.command,
        script_path: raw.script_path,
        interpreter: raw.interpreter,
        workdir: raw.workdir,
        prompt: raw.prompt,
        brief: raw.brief,
        name: raw.name,
        timezone: raw.timezone,
        max_runs: raw.max_runs,
        runs: raw.runs,
        last_result: raw.last_result,
        fail_count: raw.fail_count,
        meta: raw.meta,
    })
}

struct RawCronRun {
    id: String,
    job_id: String,
    trigger_id: Option<String>,
    status: String,
    scheduled_at: i64,
    started_at: i64,
    finished_at: Option<i64>,
    output: Option<String>,
    error: Option<String>,
    meta: String,
}

fn cron_run_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawCronRun> {
    Ok(RawCronRun {
        id: row.get(0)?,
        job_id: row.get(1)?,
        trigger_id: row.get(2)?,
        status: row.get(3)?,
        scheduled_at: row.get(4)?,
        started_at: row.get(5)?,
        finished_at: row.get(6)?,
        output: row.get(7)?,
        error: row.get(8)?,
        meta: row.get(9)?,
    })
}

fn cron_run_from_raw(raw: RawCronRun) -> Result<TicketCronRun> {
    Ok(TicketCronRun {
        id: raw.id,
        job_id: raw.job_id,
        trigger_id: raw.trigger_id,
        status: CronRunStatus::parse(&raw.status)?,
        scheduled_at: raw.scheduled_at,
        started_at: raw.started_at,
        finished_at: raw.finished_at,
        output: raw.output,
        error: raw.error,
        meta: raw.meta,
    })
}
