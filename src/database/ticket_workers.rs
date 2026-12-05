//! Persistence for Workers, Assignments and Reports.
//!
//! These tables are separate from the legacy `worker_state` table. The old
//! table conflated worker identity, assignment and thread state; the new model
//! keeps the execution identity (`workers`) apart from the claim
//! (`assignments`) and the output (`reports`).

use anyhow::{Result, bail};
use rusqlite::{Connection, OptionalExtension, params};

use crate::database::Database;
use crate::ticket::{
    Assignment, AssignmentState, Report, ReportState, Worker, WorkerKind, WorkerLifecycle,
};

/// The work a scope holds right now: open Tickets, running Assignments, and
/// Workers that are still available for a claim.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TaskCounts {
    pub open_tickets: usize,
    pub running_assignments: usize,
    pub live_workers: usize,
    pub pending_reports: usize,
}

impl Database {
    pub(crate) async fn init_ticket_worker_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS workers (
                     id             TEXT PRIMARY KEY,
                     scope          TEXT NOT NULL,
                     kind           TEXT NOT NULL DEFAULT 'task' CHECK(kind IN ('task', 'resident')),
                     role           TEXT NOT NULL,
                     name           TEXT NOT NULL DEFAULT '',
                     session_key    TEXT NOT NULL UNIQUE,
                     lifecycle      TEXT NOT NULL DEFAULT 'active' CHECK(lifecycle IN ('active', 'dormant', 'closed')),
                     created_at     INTEGER NOT NULL,
                     last_active_at INTEGER NOT NULL,
                     dormant_at     INTEGER,
                     closed_at      INTEGER,
                     resume_count   INTEGER NOT NULL DEFAULT 0,
                     meta           TEXT NOT NULL DEFAULT '{}',
                     CHECK (
                         (lifecycle = 'active' AND dormant_at IS NULL AND closed_at IS NULL) OR
                         (lifecycle = 'dormant' AND dormant_at IS NOT NULL AND closed_at IS NULL) OR
                         (lifecycle = 'closed' AND closed_at IS NOT NULL)
                     )
                 );
                 CREATE INDEX IF NOT EXISTS workers_scope_lifecycle ON workers(scope, lifecycle);

                 CREATE TABLE IF NOT EXISTS assignments (
                     id            TEXT PRIMARY KEY,
                     ticket_id     TEXT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
                     worker_id     TEXT NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
                     state         TEXT NOT NULL CHECK(state IN ('pending', 'running', 'ended')),
                     created_at    INTEGER NOT NULL,
                     started_at    INTEGER,
                     ended_at      INTEGER,
                     ended_reason  TEXT,
                     delivered_at  INTEGER,
                     idle_at       INTEGER,
                     meta          TEXT NOT NULL DEFAULT '{}',
                     CHECK (
                         (state = 'pending' AND started_at IS NULL AND ended_at IS NULL AND ended_reason IS NULL) OR
                         (state = 'running' AND started_at IS NOT NULL AND ended_at IS NULL AND ended_reason IS NULL) OR
                         (state = 'ended' AND ended_at IS NOT NULL AND ended_reason IS NOT NULL)
                     )
                 );
                 CREATE UNIQUE INDEX IF NOT EXISTS assignments_one_active ON assignments(ticket_id)
                     WHERE state IN ('pending', 'running');
                 CREATE UNIQUE INDEX IF NOT EXISTS assignments_one_active_per_worker ON assignments(worker_id)
                     WHERE state IN ('pending', 'running');

                 CREATE TABLE IF NOT EXISTS reports (
                     id              TEXT PRIMARY KEY,
                     ticket_id       TEXT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
                     assignment_id   TEXT NOT NULL REFERENCES assignments(id) ON DELETE CASCADE,
                     trigger_id      TEXT,
                     fanout_id       TEXT,
                     state           TEXT NOT NULL CHECK(state IN ('progress', 'waiting', 'ready', 'blocked', 'failed', 'dropped')),
                     summary         TEXT NOT NULL,
                     question        TEXT,
                     answers         TEXT,
                     at              INTEGER NOT NULL,
                     relayed_at      INTEGER,
                     user_message_id TEXT,
                     meta            TEXT NOT NULL DEFAULT '{}'
                 );
                 CREATE INDEX IF NOT EXISTS reports_ticket_at ON reports(ticket_id, at);
                 CREATE INDEX IF NOT EXISTS reports_unrelayed ON reports(at) WHERE relayed_at IS NULL;

                 CREATE TABLE IF NOT EXISTS router_pending (
                     scope       TEXT NOT NULL,
                     kind        TEXT NOT NULL CHECK(kind IN ('event', 'report')),
                     item_id     TEXT NOT NULL,
                     enqueued_at INTEGER NOT NULL,
                     PRIMARY KEY(scope, kind, item_id)
                 );
                 CREATE INDEX IF NOT EXISTS router_pending_scope_at
                     ON router_pending(scope, enqueued_at);"
            )?;
            ensure_column(conn, "assignments", "delivered_at", "INTEGER")?;
            ensure_column(conn, "assignments", "lease_until", "INTEGER")?;
            ensure_column(conn, "assignments", "lease_owner", "TEXT")?;
            ensure_column(conn, "assignments", "progress_at", "INTEGER")?;
            conn.execute(
                "CREATE INDEX IF NOT EXISTS assignments_lease ON assignments(lease_until)",
                [],
            )?;
            ensure_column(conn, "router_pending", "lease_until", "INTEGER")?;
            ensure_column(conn, "router_pending", "lease_owner", "TEXT")?;
            Ok(())
        })
        .await
    }

    /// Insert or update a Worker. The active Assignment is stored separately.
    pub async fn save_worker(&self, worker: &Worker) -> Result<()> {
        let worker = worker.clone();
        self.write(move |conn| save_worker(conn, &worker)).await
    }

    pub async fn load_worker(&self, id: &str) -> Result<Option<Worker>> {
        let id = id.to_string();
        self.read(move |conn| load_worker(conn, &id)).await
    }

    /// Insert or update the state of an Assignment.
    pub async fn save_assignment(&self, assignment: &Assignment) -> Result<()> {
        let assignment = assignment.clone();
        self.write(move |conn| save_assignment(conn, &assignment))
            .await
    }

    pub async fn load_assignment(&self, id: &str) -> Result<Option<Assignment>> {
        let id = id.to_string();
        self.read(move |conn| load_assignment(conn, &id)).await
    }

    pub async fn ticket_worker_by_session(&self, session_key: &str) -> Result<Option<Worker>> {
        let session_key = session_key.to_string();
        let id = self
            .read(move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT id FROM workers WHERE session_key = ?1",
                        [session_key],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()?)
            })
            .await?;
        match id {
            Some(id) => self.load_worker(&id).await,
            None => Ok(None),
        }
    }

    /// Assignments that have work to do: a pending claim, or a running claim
    /// with at least one undelivered TicketInput. Tickets that already ended and
    /// Workers that are dormant or closed are not runnable.
    pub async fn assignments_ready_for_turn(&self, limit: usize) -> Result<Vec<Assignment>> {
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT a.id, a.ticket_id, a.worker_id, a.state, a.created_at,
                        a.started_at, a.ended_at, a.ended_reason, a.delivered_at, a.idle_at, a.meta,
                        a.lease_until, a.lease_owner, a.progress_at
                   FROM assignments a
                   JOIN tickets t ON t.id = a.ticket_id
                   JOIN workers w ON w.id = a.worker_id
                  WHERE t.ended_at IS NULL
                    AND w.lifecycle = 'active'
                    AND w.scope = t.scope
                    AND a.state IN ('pending', 'running')
                    AND EXISTS (
                        SELECT 1 FROM ticket_inputs i
                         WHERE i.ticket_id = a.ticket_id
                           AND i.delivered_at IS NULL
                    )
                  ORDER BY a.created_at, a.id
                  LIMIT ?1",
            )?;
            let rows = stmt.query_map([limit as i64], assignment_from_row)?;
            let mut assignments = Vec::new();
            for row in rows {
                assignments.push(assignment_from_raw(row?)?);
            }
            Ok(assignments)
        })
        .await
    }

    /// Claim up to `limit` runnable Assignments for this process. A claim is
    /// recorded as a lease: another process must not pick the same Assignment
    /// until the lease expires. The candidate query and the per-row update are
    /// one transaction so two claimers cannot both win.
    pub async fn claim_assignments(
        &self,
        limit: usize,
        owner: &str,
        now: i64,
        lease_until: i64,
    ) -> Result<Vec<Assignment>> {
        let owner = owner.to_string();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            let ids = {
                let mut stmt = tx.prepare(
                    "SELECT a.id
                       FROM assignments a
                       JOIN tickets t ON t.id = a.ticket_id
                       JOIN workers w ON w.id = a.worker_id
                      WHERE t.ended_at IS NULL
                        AND w.lifecycle = 'active'
                        AND w.scope = t.scope
                        AND a.state IN ('pending', 'running')
                        AND (a.lease_until IS NULL OR a.lease_until <= ?2)
                        AND EXISTS (
                            SELECT 1 FROM ticket_inputs i
                             WHERE i.ticket_id = a.ticket_id
                               AND i.delivered_at IS NULL
                        )
                      ORDER BY a.created_at, a.id
                      LIMIT ?1",
                )?;
                let rows =
                    stmt.query_map(params![limit as i64, now], |row| row.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            let mut claimed = Vec::new();
            for id in ids {
                let changed = tx.execute(
                    "UPDATE assignments
                        SET lease_until = ?2, lease_owner = ?3
                      WHERE id = ?1
                        AND state IN ('pending', 'running')
                        AND (lease_until IS NULL OR lease_until <= ?4)",
                    params![&id, lease_until, owner.as_str(), now],
                )?;
                if changed == 1 {
                    let assignment = load_assignment(&tx, &id)?.ok_or_else(|| {
                        anyhow::anyhow!("assignment {id} disappeared while claiming")
                    })?;
                    claimed.push(assignment);
                }
            }
            tx.commit()?;
            Ok(claimed)
        })
        .await
    }

    /// Extend a lease only while this process still owns it.
    pub async fn renew_assignment_lease(
        &self,
        assignment_id: &str,
        owner: &str,
        lease_until: i64,
    ) -> Result<bool> {
        let assignment_id = assignment_id.to_string();
        let owner = owner.to_string();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE assignments
                    SET lease_until = ?3
                  WHERE id = ?1
                    AND lease_owner = ?2
                    AND state IN ('pending', 'running')",
                params![assignment_id, owner, lease_until],
            )?;
            Ok(changed == 1)
        })
        .await
    }

    /// Drop a lease held by this process. A stale owner cannot release a newer
    /// claim because the owner comparison is part of the update.
    pub async fn release_assignment_lease(&self, assignment_id: &str, owner: &str) -> Result<bool> {
        let assignment_id = assignment_id.to_string();
        let owner = owner.to_string();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE assignments
                    SET lease_until = NULL, lease_owner = NULL
                  WHERE id = ?1 AND lease_owner = ?2",
                params![assignment_id, owner],
            )?;
            Ok(changed == 1)
        })
        .await
    }

    /// The most recent Assignment for a Ticket, ended or not. Attach uses it
    /// to give the Ticket another turn without inventing a fresh Worker when
    /// the previous one is still usable.
    pub async fn last_assignment_for_ticket(&self, ticket_id: &str) -> Result<Option<Assignment>> {
        let ticket_id = ticket_id.to_string();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, ticket_id, worker_id, state, created_at, started_at,
                        ended_at, ended_reason, delivered_at, idle_at, meta, lease_until, lease_owner,
                        progress_at
                   FROM assignments
                  WHERE ticket_id = ?1
                  ORDER BY created_at DESC, id DESC
                  LIMIT 1",
            )?;
            let mut rows = stmt.query_map([ticket_id], assignment_from_row)?;
            match rows.next() {
                Some(row) => Ok(Some(assignment_from_raw(row?)?)),
                None => Ok(None),
            }
        })
        .await
    }

    /// Give an open Ticket a live Assignment before new input is attached.
    /// A still-active Assignment is reused; otherwise the last Worker is
    /// woken or a new one is created. This is deliberately application-level:
    /// the partial unique indexes still reject a duplicate active claim.
    pub async fn ensure_ticket_assignment(
        &self,
        ticket_id: &str,
        now: i64,
    ) -> Result<Option<Assignment>> {
        let ticket = self
            .load_ticket(ticket_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("ticket {ticket_id} does not exist"))?;
        if ticket.ended.is_some() {
            return Ok(None);
        }
        if let Some(assignment) = self.live_assignment_for_ticket(ticket_id).await? {
            return Ok(Some(assignment));
        }
        let previous = self.last_assignment_for_ticket(ticket_id).await?;
        let mut worker = match previous {
            Some(assignment) => self.load_worker(&assignment.worker_id).await?,
            None => None,
        }
        .filter(|worker| {
            worker.lifecycle != WorkerLifecycle::Closed && worker.scope == ticket.scope
        });
        if let Some(candidate) = &worker
            && let Some(active) = candidate.active_assignment()
            && active.ticket_id != ticket_id
        {
            worker = None;
        }
        if let Some(worker) = &mut worker {
            if worker.lifecycle == WorkerLifecycle::Dormant {
                worker.wake(now)?;
            }
            if let Some(active) = worker.active_assignment() {
                return Ok(Some(active.clone()));
            }
        }
        let mut worker = match worker {
            Some(worker) => worker,
            None => Worker::new(
                format!("worker:{ticket_id}:{now}"),
                ticket.scope.clone(),
                WorkerKind::Task,
                "worker",
                "Weft",
                format!("agent:main:worker:worker:{ticket_id}:{now}"),
                now,
            ),
        };
        let assignment = worker.claim(format!("assignment:{ticket_id}:{now}"), ticket_id, now)?;
        self.save_worker(&worker).await?;
        self.save_assignment(&assignment).await?;
        Ok(Some(assignment))
    }

    /// The running Assignment for a Ticket whose Worker is still active.
    /// A running Assignment on a dormant or closed Worker is not deliverable.
    pub async fn live_assignment_for_ticket(&self, ticket_id: &str) -> Result<Option<Assignment>> {
        let ticket_id = ticket_id.to_string();
        self.read(move |conn| {
            let row = conn
                .query_row(
                    "SELECT a.id, a.ticket_id, a.worker_id, a.state, a.created_at,
                            a.started_at, a.ended_at, a.ended_reason, a.delivered_at, a.idle_at, a.meta,
                            a.lease_until, a.lease_owner, a.progress_at
                       FROM assignments a
                       JOIN workers w ON w.id = a.worker_id
                      WHERE a.ticket_id = ?1 AND a.state = 'running'
                        AND w.lifecycle = 'active'
                      ORDER BY a.created_at DESC, a.id DESC LIMIT 1",
                    [ticket_id],
                    assignment_from_row,
                )
                .optional()?;
            row.map(assignment_from_raw).transpose()
        })
        .await
    }

    /// Count the open Tickets, running Assignments, and active Workers in
    /// one scope. This is the `/status` view of the Ticket model; legacy
    /// `worker_state` counts stay separate.
    pub async fn task_counts_in_scope(&self, scope: &str) -> Result<TaskCounts> {
        let scope = scope.to_string();
        self.read(move |conn| {
            Ok(conn.query_row(
                "SELECT
                     (SELECT COUNT(*) FROM tickets
                       WHERE scope = ?1 AND ended_at IS NULL),
                     (SELECT COUNT(*) FROM assignments a
                        JOIN tickets t ON t.id = a.ticket_id
                       WHERE t.scope = ?1 AND a.state = 'running'),
                     (SELECT COUNT(*) FROM workers
                       WHERE scope = ?1 AND lifecycle = 'active'),
                     (SELECT COUNT(*) FROM reports r
                        JOIN tickets t ON t.id = r.ticket_id
                       WHERE t.scope = ?1 AND r.relayed_at IS NULL
                         AND (r.state IN ('waiting', 'ready', 'blocked', 'failed', 'dropped')
                              OR (r.state = 'progress'
                                  AND trim(COALESCE(r.answers, '')) <> '')))",
                [scope],
                |row| {
                    Ok(TaskCounts {
                        open_tickets: row.get::<_, i64>(0)? as usize,
                        running_assignments: row.get::<_, i64>(1)? as usize,
                        live_workers: row.get::<_, i64>(2)? as usize,
                        pending_reports: row.get::<_, i64>(3)? as usize,
                    })
                },
            )?)
        })
        .await
    }

    /// Insert or update a Report. Relay state is part of the row, so a
    /// successful delivery is recorded by saving the same Report again.
    pub async fn save_report(&self, report: &Report) -> Result<()> {
        let report = report.clone();
        self.write(move |conn| save_report(conn, &report)).await
    }

    pub async fn report_count_for_assignment(&self, assignment_id: &str) -> Result<usize> {
        let assignment_id = assignment_id.to_string();
        self.read(move |conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM reports WHERE assignment_id = ?1",
                [assignment_id],
                |row| row.get(0),
            )?;
            Ok(usize::try_from(count).unwrap_or(usize::MAX))
        })
        .await
    }

    pub async fn load_report(&self, id: &str) -> Result<Option<Report>> {
        let id = id.to_string();
        self.read(move |conn| load_report(conn, &id)).await
    }

    /// The newest progress report already recorded for a ticket. Used to
    /// throttle progress relays: a Worker may report progress often, but the
    /// Router should only wake the user once per window.
    pub async fn last_progress_at(&self, ticket_id: &str) -> Result<Option<i64>> {
        let ticket_id = ticket_id.to_string();
        self.read(move |conn| {
            let at = conn.query_row(
                "SELECT MAX(at) FROM reports WHERE ticket_id = ?1 AND state = 'progress'",
                [ticket_id],
                |row| row.get::<_, Option<i64>>(0),
            )?;
            Ok(at)
        })
        .await
    }

    /// Visible Reports that have not been relayed yet, oldest first.
    ///
    /// Silence (`progress` without answers) stays out: the Router has nothing
    /// to decide for it. Ticket scope is checked by joining `tickets`.
    pub async fn unrelayed_reports_in_scope(&self, scope: &str) -> Result<Vec<Report>> {
        let scope = scope.to_string();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT r.id, r.ticket_id, r.assignment_id, r.trigger_id, r.fanout_id,
                        r.state, r.summary, r.question, r.answers, r.at,
                        r.relayed_at, r.user_message_id, r.meta
                   FROM reports r
                   JOIN tickets t ON t.id = r.ticket_id
                  WHERE t.scope = ?1 AND r.relayed_at IS NULL
                    AND (r.state IN ('waiting', 'ready', 'blocked', 'failed', 'dropped')
                         OR (r.state = 'progress'
                             AND trim(COALESCE(r.answers, '')) <> ''))
                  ORDER BY r.at, r.id",
            )?;
            let rows = stmt.query_map([scope], report_from_row)?;
            let mut reports = Vec::new();
            for row in rows {
                reports.push(report_from_raw(row?)?);
            }
            Ok(reports)
        })
        .await
    }

    /// Visible Reports in one scope, newest first, for the Router's reports
    /// list. A silent progress Report stays out: the Router has nothing to
    /// decide for it. has_more comes from asking for one row too many.
    pub async fn reports_in_scope(
        &self,
        scope: &str,
        offset: usize,
        limit: usize,
    ) -> Result<(Vec<Report>, bool)> {
        let scope = scope.to_string();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT r.id, r.ticket_id, r.assignment_id, r.trigger_id, r.fanout_id,
                        r.state, r.summary, r.question, r.answers, r.at,
                        r.relayed_at, r.user_message_id, r.meta
                   FROM reports r
                   JOIN tickets t ON t.id = r.ticket_id
                  WHERE t.scope = ?1
                    AND (r.state IN ('waiting', 'ready', 'blocked', 'failed', 'dropped')
                         OR (r.state = 'progress'
                             AND trim(COALESCE(r.answers, '')) <> ''))
                  ORDER BY r.at DESC, r.id DESC
                  LIMIT ?2 OFFSET ?3",
            )?;
            let fetch = i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX);
            let skip = i64::try_from(offset).unwrap_or(i64::MAX);
            let rows = stmt.query_map(params![scope, fetch, skip], report_from_row)?;
            let mut reports = Vec::new();
            for row in rows {
                reports.push(report_from_raw(row?)?);
            }
            let has_more = reports.len() > limit;
            reports.truncate(limit);
            Ok((reports, has_more))
        })
        .await
    }

    /// Mark one Report as deliberately not shown to the user.
    ///
    /// `ignore` resolves the queue, but the report still counts as unrelayed
    /// until this write; keeping the two states separate lets the console show
    /// "seen, no message" without inventing a user message id.
    pub async fn silence_report(&self, id: &str, at: i64) -> Result<bool> {
        let id = id.to_string();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE reports SET relayed_at = ?2
                  WHERE id = ?1 AND relayed_at IS NULL",
                params![id, at],
            )?;
            Ok(changed > 0)
        })
        .await
    }

    /// Mark one Report as relayed. Returns false when it was already relayed
    /// (or does not exist), so retries cannot double-send.
    pub async fn mark_report_relayed(
        &self,
        id: &str,
        user_message_id: &str,
        at: i64,
    ) -> Result<bool> {
        let id = id.to_string();
        let user_message_id = user_message_id.to_string();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE reports SET relayed_at = ?2, user_message_id = ?3
                  WHERE id = ?1 AND relayed_at IS NULL",
                params![id, at, user_message_id],
            )?;
            Ok(changed > 0)
        })
        .await
    }
}

pub(crate) fn ensure_column(
    conn: &Connection,
    table: &str,
    name: &str,
    ddl: &str,
) -> rusqlite::Result<()> {
    let exists: bool = conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM pragma_table_info('{table}') WHERE name = ?1)"),
        [name],
        |row| row.get(0),
    )?;
    if !exists {
        conn.execute(&format!("ALTER TABLE {table} ADD COLUMN {name} {ddl}"), [])?;
    }
    Ok(())
}

pub(crate) fn save_worker(conn: &Connection, worker: &Worker) -> Result<()> {
    conn.execute(
        "INSERT INTO workers
             (id, scope, kind, role, name, session_key, lifecycle, created_at,
              last_active_at, dormant_at, closed_at, resume_count, meta)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
         ON CONFLICT(id) DO UPDATE SET
             scope = excluded.scope,
             kind = excluded.kind,
             role = excluded.role,
             name = excluded.name,
             session_key = excluded.session_key,
             lifecycle = excluded.lifecycle,
             last_active_at = excluded.last_active_at,
             dormant_at = excluded.dormant_at,
             closed_at = excluded.closed_at,
             resume_count = excluded.resume_count,
             meta = excluded.meta",
        params![
            worker.id,
            worker.scope,
            worker.kind.as_str(),
            worker.role,
            worker.name,
            worker.session_key,
            worker.lifecycle.as_str(),
            worker.created_at,
            worker.last_active_at,
            worker.dormant_at,
            worker.closed_at,
            worker.resume_count as i64,
            worker.meta,
        ],
    )?;
    Ok(())
}

pub(crate) fn load_worker(conn: &Connection, id: &str) -> Result<Option<Worker>> {
    let row = conn
        .query_row(
            "SELECT id, scope, kind, role, name, session_key, lifecycle, created_at,
                    last_active_at, dormant_at, closed_at, resume_count, meta
             FROM workers WHERE id = ?1",
            [id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, i64>(7)?,
                    row.get::<_, i64>(8)?,
                    row.get::<_, Option<i64>>(9)?,
                    row.get::<_, Option<i64>>(10)?,
                    row.get::<_, i64>(11)?,
                    row.get::<_, String>(12)?,
                ))
            },
        )
        .optional()?;
    let Some((
        id,
        scope,
        kind,
        role,
        name,
        session_key,
        lifecycle,
        created_at,
        last_active_at,
        dormant_at,
        closed_at,
        resume_count,
        meta,
    )) = row
    else {
        return Ok(None);
    };

    let mut worker = Worker::new(
        id,
        scope,
        parse_worker_kind(&kind)?,
        role,
        name,
        session_key,
        created_at,
    );
    worker.lifecycle = parse_worker_lifecycle(&lifecycle)?;
    worker.last_active_at = last_active_at;
    worker.dormant_at = dormant_at;
    worker.closed_at = closed_at;
    worker.meta = meta;
    worker.resume_count = u32::try_from(resume_count).map_err(|_| {
        anyhow::anyhow!(
            "worker {} has invalid resume_count {resume_count}",
            worker.id
        )
    })?;

    if let Some(assignment) = active_assignment_for_worker(conn, &worker.id)? {
        worker.attach_active_assignment(assignment);
    }
    Ok(Some(worker))
}

/// End an Assignment and release its Worker inside an existing transaction.
/// Returns the already-ended Assignment unchanged.
pub(crate) fn end_assignment_in_conn(
    conn: &Connection,
    assignment_id: &str,
    reason: &str,
    now: i64,
) -> Result<Assignment> {
    let assignment = load_assignment(conn, assignment_id)?
        .ok_or_else(|| anyhow::anyhow!("assignment {assignment_id} does not exist"))?;
    if assignment.state == AssignmentState::Ended {
        return Ok(assignment);
    }
    let mut worker = load_worker(conn, &assignment.worker_id)?.ok_or_else(|| {
        anyhow::anyhow!(
            "assignment {assignment_id} names worker {} which does not exist",
            assignment.worker_id
        )
    })?;
    let ended = worker.end_assignment(assignment_id, reason, now)?;
    save_worker(conn, &worker)?;
    save_assignment(conn, &ended)?;
    Ok(ended)
}

pub(crate) fn save_assignment(conn: &Connection, assignment: &Assignment) -> Result<()> {
    conn.execute(
        "INSERT INTO assignments
             (id, ticket_id, worker_id, state, created_at, started_at, ended_at, ended_reason, delivered_at, idle_at, meta, lease_until, lease_owner, progress_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
         ON CONFLICT(id) DO UPDATE SET
             state = excluded.state,
             started_at = excluded.started_at,
             ended_at = excluded.ended_at,
             ended_reason = excluded.ended_reason,
             delivered_at = excluded.delivered_at,
             idle_at = excluded.idle_at,
             meta = excluded.meta,
             lease_until = excluded.lease_until,
             lease_owner = excluded.lease_owner,
             progress_at = excluded.progress_at",
        params![
            assignment.id,
            assignment.ticket_id,
            assignment.worker_id,
            assignment.state.as_str(),
            assignment.created_at,
            assignment.started_at,
            assignment.ended_at,
            assignment.ended_reason,
            assignment.delivered_at,
            assignment.idle_at,
            assignment.meta,
            assignment.lease_until,
            assignment.lease_owner,
            assignment.progress_at,
        ],
    )?;
    Ok(())
}

pub(crate) fn load_assignment(conn: &Connection, id: &str) -> Result<Option<Assignment>> {
    let row = conn
        .query_row(
            "SELECT id, ticket_id, worker_id, state, created_at, started_at,
                    ended_at, ended_reason, delivered_at, idle_at, meta, lease_until, lease_owner,
                    progress_at
             FROM assignments WHERE id = ?1",
            [id],
            assignment_from_row,
        )
        .optional()?;
    row.map(assignment_from_raw).transpose()
}

fn active_assignment_for_worker(conn: &Connection, worker_id: &str) -> Result<Option<Assignment>> {
    let row = conn
        .query_row(
            "SELECT id, ticket_id, worker_id, state, created_at, started_at,
                    ended_at, ended_reason, delivered_at, idle_at, meta, lease_until, lease_owner,
                    progress_at
             FROM assignments
             WHERE worker_id = ?1 AND state IN ('pending', 'running')
             ORDER BY created_at DESC, id DESC LIMIT 1",
            [worker_id],
            assignment_from_row,
        )
        .optional()?;
    row.map(assignment_from_raw).transpose()
}

struct RawAssignment {
    id: String,
    ticket_id: String,
    worker_id: String,
    state: String,
    created_at: i64,
    started_at: Option<i64>,
    ended_at: Option<i64>,
    ended_reason: Option<String>,
    delivered_at: Option<i64>,
    idle_at: Option<i64>,
    meta: String,
    lease_until: Option<i64>,
    lease_owner: Option<String>,
    progress_at: Option<i64>,
}

fn assignment_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawAssignment> {
    Ok(RawAssignment {
        id: row.get(0)?,
        ticket_id: row.get(1)?,
        worker_id: row.get(2)?,
        state: row.get(3)?,
        created_at: row.get(4)?,
        started_at: row.get(5)?,
        ended_at: row.get(6)?,
        ended_reason: row.get(7)?,
        delivered_at: row.get(8)?,
        idle_at: row.get(9)?,
        meta: row.get(10)?,
        lease_until: row.get(11)?,
        lease_owner: row.get(12)?,
        progress_at: row.get(13)?,
    })
}

fn assignment_from_raw(raw: RawAssignment) -> Result<Assignment> {
    Ok(Assignment {
        id: raw.id,
        ticket_id: raw.ticket_id,
        worker_id: raw.worker_id,
        state: parse_assignment_state(&raw.state)?,
        created_at: raw.created_at,
        started_at: raw.started_at,
        ended_at: raw.ended_at,
        ended_reason: raw.ended_reason,
        delivered_at: raw.delivered_at,
        idle_at: raw.idle_at,
        meta: raw.meta,
        lease_until: raw.lease_until,
        lease_owner: raw.lease_owner,
        progress_at: raw.progress_at,
    })
}

pub(crate) fn save_report(conn: &Connection, report: &Report) -> Result<()> {
    conn.execute(
        "INSERT INTO reports
             (id, ticket_id, assignment_id, trigger_id, fanout_id, state, summary,
              question, answers, at, relayed_at, user_message_id, meta)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
         ON CONFLICT(id) DO UPDATE SET
             state = excluded.state,
             summary = excluded.summary,
             question = excluded.question,
             answers = excluded.answers,
             at = excluded.at,
             relayed_at = COALESCE(reports.relayed_at, excluded.relayed_at),
             user_message_id = COALESCE(reports.user_message_id, excluded.user_message_id),
             meta = excluded.meta",
        params![
            report.id,
            report.ticket_id,
            report.assignment_id,
            report.trigger_id,
            report.fanout_id,
            report.state.as_str(),
            report.summary,
            report.question,
            report.answers,
            report.at,
            report.relayed_at,
            report.user_message_id,
            report.meta,
        ],
    )?;
    Ok(())
}

struct RawReport {
    id: String,
    ticket_id: String,
    assignment_id: String,
    trigger_id: Option<String>,
    fanout_id: Option<String>,
    state: String,
    summary: String,
    question: Option<String>,
    answers: Option<String>,
    at: i64,
    relayed_at: Option<i64>,
    user_message_id: Option<String>,
    meta: String,
}

pub(crate) fn load_report(conn: &Connection, id: &str) -> Result<Option<Report>> {
    let row = conn
        .query_row(
            "SELECT id, ticket_id, assignment_id, trigger_id, fanout_id, state,
                    summary, question, answers, at, relayed_at, user_message_id, meta
             FROM reports WHERE id = ?1",
            [id],
            report_from_row,
        )
        .optional()?;
    row.map(report_from_raw).transpose()
}

fn report_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawReport> {
    Ok(RawReport {
        id: row.get(0)?,
        ticket_id: row.get(1)?,
        assignment_id: row.get(2)?,
        trigger_id: row.get(3)?,
        fanout_id: row.get(4)?,
        state: row.get(5)?,
        summary: row.get(6)?,
        question: row.get(7)?,
        answers: row.get(8)?,
        at: row.get(9)?,
        relayed_at: row.get(10)?,
        user_message_id: row.get(11)?,
        meta: row.get(12)?,
    })
}

fn report_from_raw(raw: RawReport) -> Result<Report> {
    Ok(Report {
        id: raw.id,
        ticket_id: raw.ticket_id,
        assignment_id: raw.assignment_id,
        trigger_id: raw.trigger_id,
        fanout_id: raw.fanout_id,
        state: parse_report_state(&raw.state)?,
        summary: raw.summary,
        question: raw.question,
        answers: raw.answers,
        at: raw.at,
        relayed_at: raw.relayed_at,
        user_message_id: raw.user_message_id,
        meta: raw.meta,
    })
}

fn parse_worker_kind(raw: &str) -> Result<WorkerKind> {
    match raw {
        "task" => Ok(WorkerKind::Task),
        "resident" => Ok(WorkerKind::Resident),
        other => bail!("unknown worker kind {other}"),
    }
}

fn parse_worker_lifecycle(raw: &str) -> Result<WorkerLifecycle> {
    match raw {
        "active" => Ok(WorkerLifecycle::Active),
        "dormant" => Ok(WorkerLifecycle::Dormant),
        "closed" => Ok(WorkerLifecycle::Closed),
        other => bail!("unknown worker lifecycle {other}"),
    }
}

fn parse_assignment_state(raw: &str) -> Result<AssignmentState> {
    match raw {
        "pending" => Ok(AssignmentState::Pending),
        "running" => Ok(AssignmentState::Running),
        "ended" => Ok(AssignmentState::Ended),
        other => bail!("unknown assignment state {other}"),
    }
}

fn parse_report_state(raw: &str) -> Result<ReportState> {
    match raw {
        "progress" => Ok(ReportState::Progress),
        "waiting" => Ok(ReportState::Waiting),
        "ready" => Ok(ReportState::Ready),
        "blocked" => Ok(ReportState::Blocked),
        "failed" => Ok(ReportState::Failed),
        "dropped" => Ok(ReportState::Dropped),
        other => bail!("unknown report state {other}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Mandate, MandateStrength, Ticket, TicketDraft, TicketKind, TicketService, TicketTargetDraft,
    };

    async fn db_with_ticket() -> Database {
        let db = Database::in_memory().await.unwrap();
        db.save_ticket(&ticket()).await.unwrap();
        db
    }

    fn ticket() -> Ticket {
        let mut draft = TicketDraft::new("t1", "Fix", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some("th-1".to_string());
        TicketService::create(
            draft,
            Mandate {
                id: "m-t1".to_string(),
                ticket_id: "t1".to_string(),
                actor: "owner".to_string(),
                source: "telegram".to_string(),
                basis_trigger_id: None,
                scope: "chat:1".to_string(),
                strength: MandateStrength::Explicit,
                policy_version: "v1".to_string(),
                created_at: 10,
                expires_at: None,
            },
            TicketTargetDraft {
                id: "tt-1".to_string(),
                conversation_id: "c-1".to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap()
    }

    fn worker() -> Worker {
        Worker::new(
            "w1",
            "chat:1",
            WorkerKind::Task,
            "ops",
            "Weft",
            "session-1",
            10,
        )
    }

    #[tokio::test]
    async fn worker_round_trips_with_active_assignment() {
        let db = db_with_ticket().await;
        let mut worker = worker();
        let assignment = worker.claim("a1", "t1", 11).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();

        let loaded = db.load_worker("w1").await.unwrap().unwrap();
        assert_eq!(loaded.id, "w1");
        assert_eq!(loaded.active_assignment(), Some(&assignment));
    }

    #[tokio::test]
    async fn assignment_round_trips_delivery_idle_and_meta() {
        let db = db_with_ticket().await;
        let mut worker = worker();
        worker.claim("a1", "t1", 11).unwrap();
        worker.start("a1", 12).unwrap();
        worker.mark_delivered("a1", 13).unwrap();
        worker.meta = r#"{"branch":"fix"}"#.to_string();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(worker.active_assignment().unwrap())
            .await
            .unwrap();

        let loaded = db.load_assignment("a1").await.unwrap().unwrap();
        assert_eq!(loaded.delivered_at, Some(13));
        assert_eq!(loaded.idle_at, None);
        assert_eq!(loaded.meta, "{}");
        let loaded_worker = db.load_worker("w1").await.unwrap().unwrap();
        assert_eq!(loaded_worker.meta, r#"{"branch":"fix"}"#);

        worker.mark_idle("a1", 14).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(worker.active_assignment().unwrap())
            .await
            .unwrap();
        let loaded = db.load_assignment("a1").await.unwrap().unwrap();
        assert_eq!(loaded.delivered_at, Some(13));
        assert_eq!(loaded.idle_at, Some(14));
    }

    #[tokio::test]
    async fn task_counts_track_open_tickets_running_assignments_and_live_workers() {
        let db = db_with_ticket().await;
        let mut worker = worker();
        worker.claim("a1", "t1", 11).unwrap();
        worker.start("a1", 12).unwrap();
        let assignment = worker.active_assignment().unwrap().clone();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();

        assert_eq!(
            db.task_counts_in_scope("chat:1").await.unwrap(),
            TaskCounts {
                open_tickets: 1,
                running_assignments: 1,
                live_workers: 1,
                pending_reports: 0,
            }
        );
        assert_eq!(
            db.task_counts_in_scope("chat:2").await.unwrap(),
            TaskCounts::default()
        );
    }

    #[tokio::test]
    async fn starting_and_ending_an_assignment_round_trips() {
        let db = db_with_ticket().await;
        let mut worker = worker();
        worker.claim("a1", "t1", 11).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(worker.active_assignment().unwrap())
            .await
            .unwrap();

        worker.start("a1", 12).unwrap();
        db.save_assignment(worker.active_assignment().unwrap())
            .await
            .unwrap();
        let loaded = db.load_assignment("a1").await.unwrap().unwrap();
        assert_eq!(loaded.state, AssignmentState::Running);
        assert_eq!(loaded.started_at, Some(12));

        let ended = worker.end_assignment("a1", "done", 13).unwrap();
        db.save_assignment(&ended).await.unwrap();
        let loaded = db.load_worker("w1").await.unwrap().unwrap();
        assert!(loaded.active_assignment().is_none());
    }

    #[tokio::test]
    async fn report_round_trips_and_records_relay() {
        let db = db_with_ticket().await;
        let mut worker = worker();
        worker.claim("a1", "t1", 11).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(worker.active_assignment().unwrap())
            .await
            .unwrap();

        let mut report = Report::new("r1", "t1", "a1", ReportState::Ready, "done", 14);
        db.save_report(&report).await.unwrap();
        let loaded = db.load_report("r1").await.unwrap().unwrap();
        assert_eq!(loaded, report);

        report.relayed_at = Some(15);
        report.user_message_id = Some("m-1".to_string());
        db.save_report(&report).await.unwrap();
        let loaded = db.load_report("r1").await.unwrap().unwrap();
        assert_eq!(loaded.relayed_at, Some(15));
        assert_eq!(loaded.user_message_id.as_deref(), Some("m-1"));
    }

    #[tokio::test]
    async fn pending_reports_skip_silent_progress_and_relay_only_once() {
        let db = db_with_ticket().await;
        let mut worker = worker();
        worker.claim("a1", "t1", 11).unwrap();
        worker.start("a1", 12).unwrap();
        let assignment = worker.active_assignment().unwrap().clone();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();

        let ready = Report::new("r1", "t1", "a1", ReportState::Ready, "done", 13);
        let silent = Report::new("r2", "t1", "a1", ReportState::Progress, "working", 14);
        let mut answered = Report::new("r3", "t1", "a1", ReportState::Progress, "working", 15);
        answered.answers = Some("ok".to_string());
        for report in [&ready, &silent, &answered] {
            db.save_report(report).await.unwrap();
        }

        assert_eq!(
            db.unrelayed_reports_in_scope("chat:1").await.unwrap(),
            vec![ready.clone(), answered.clone()]
        );
        assert_eq!(
            db.unrelayed_reports_in_scope("chat:2").await.unwrap(),
            vec![]
        );
        assert_eq!(
            db.task_counts_in_scope("chat:1")
                .await
                .unwrap()
                .pending_reports,
            2
        );

        assert!(db.mark_report_relayed("r1", "m-1", 20).await.unwrap());
        assert!(!db.mark_report_relayed("r1", "m-1", 21).await.unwrap());
        assert_eq!(
            db.unrelayed_reports_in_scope("chat:1").await.unwrap(),
            vec![answered]
        );
        assert_eq!(
            db.task_counts_in_scope("chat:1")
                .await
                .unwrap()
                .pending_reports,
            1
        );
    }

    #[tokio::test]
    async fn ready_assignments_need_an_undelivered_input() {
        let db = db_with_ticket().await;
        let mut worker = worker();
        let assignment = worker.claim("a1", "t1", 11).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();
        assert!(db.assignments_ready_for_turn(10).await.unwrap().is_empty());

        db.save_ticket_input(
            &crate::ticket::TicketInput::trigger("i1", "t1", "tr1", "f1", "work", 12).unwrap(),
        )
        .await
        .unwrap();
        let ready = db.assignments_ready_for_turn(10).await.unwrap();
        assert_eq!(ready, vec![assignment.clone()]);

        db.mark_ticket_input_delivered("i1", "a1", 13)
            .await
            .unwrap();
        assert!(db.assignments_ready_for_turn(10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn ensure_assignment_reuses_the_worker_after_a_turn_ends() {
        let db = db_with_ticket().await;
        let mut worker = worker();
        worker.claim("a1", "t1", 11).unwrap();
        worker.start("a1", 12).unwrap();
        let first = worker.active_assignment().unwrap().clone();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&first).await.unwrap();

        assert_eq!(
            db.ensure_ticket_assignment("t1", 13).await.unwrap(),
            Some(first.clone())
        );

        let ended = worker.end_assignment("a1", "turn_finished", 14).unwrap();
        db.save_assignment(&ended).await.unwrap();
        db.save_worker(&worker).await.unwrap();

        let next = db
            .ensure_ticket_assignment("t1", 15)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next.id, "assignment:t1:15");
        assert_eq!(next.worker_id, "w1");
        assert_eq!(next.state, AssignmentState::Pending);
        assert_eq!(
            db.load_worker("w1")
                .await
                .unwrap()
                .unwrap()
                .active_assignment(),
            Some(&next)
        );
    }

    #[tokio::test]
    async fn a_ticket_worker_is_found_by_its_session_key() {
        let db = db_with_ticket().await;
        let mut worker = worker();
        let assignment = worker.claim("a1", "t1", 11).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();

        let loaded = db
            .ticket_worker_by_session("session-1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded.id, "w1");
        assert_eq!(loaded.active_assignment(), Some(&assignment));
        assert!(
            db.ticket_worker_by_session("missing")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn load_missing_rows_are_none() {
        let db = db_with_ticket().await;
        assert!(db.load_worker("missing").await.unwrap().is_none());
        assert!(db.load_assignment("missing").await.unwrap().is_none());
        assert!(db.load_report("missing").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_lease_is_exclusive_until_its_owner_releases_it() {
        let db = db_with_ticket().await;
        let mut worker = worker();
        let assignment = worker.claim("a1", "t1", 11).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();
        db.save_ticket_input(
            &crate::ticket::TicketInput::trigger("i1", "t1", "tr1", "f1", "work", 12).unwrap(),
        )
        .await
        .unwrap();

        let first = db.claim_assignments(10, "p1", 20, 120).await.unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].lease_owner.as_deref(), Some("p1"));
        assert_eq!(first[0].lease_until, Some(120));

        let second = db.claim_assignments(10, "p2", 21, 121).await.unwrap();
        assert!(second.is_empty());
        assert!(!db.renew_assignment_lease("a1", "p2", 200).await.unwrap());
        assert!(db.renew_assignment_lease("a1", "p1", 200).await.unwrap());
        assert!(db.release_assignment_lease("a1", "p1").await.unwrap());

        let third = db.claim_assignments(10, "p2", 22, 122).await.unwrap();
        assert_eq!(third.len(), 1);
        assert_eq!(third[0].lease_owner.as_deref(), Some("p2"));
    }
}
