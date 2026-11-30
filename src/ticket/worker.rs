//! Worker / Assignment lifecycle from `docs/design/ticket-model.md` §8.6-8.7.
//!
//! A Worker is an execution identity, not a Ticket. It can serve multiple
//! Tickets sequentially, but it may hold at most one active Assignment. The
//! Assignment state is the only source of truth for whether the Worker is
//! currently executing; `WorkerLifecycle` only says active / dormant / closed.

use anyhow::{Result, bail};

/// The lifecycle of a Worker. `running` and `idle` are deliberately absent:
/// those are derived from the active Assignment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerLifecycle {
    Active,
    Dormant,
    Closed,
}

impl WorkerLifecycle {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Dormant => "dormant",
            Self::Closed => "closed",
        }
    }
}

/// What kind of executor this is. `Resident` is reserved for a future
/// conversation agent; the MVP only creates `Task` workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerKind {
    Task,
    Resident,
}

impl WorkerKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Task => "task",
            Self::Resident => "resident",
        }
    }
}

/// The state of a single Ticket-to-Worker claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AssignmentState {
    Pending,
    Running,
    Ended,
}

impl AssignmentState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Ended => "ended",
        }
    }
}

/// A Ticket's claim on a Worker. The Worker may have at most one active
/// (`pending` or `running`) Assignment at a time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment {
    pub id: String,
    pub ticket_id: String,
    pub worker_id: String,
    pub state: AssignmentState,
    pub created_at: i64,
    pub started_at: Option<i64>,
    pub ended_at: Option<i64>,
    pub ended_reason: Option<String>,
    pub delivered_at: Option<i64>,
    pub idle_at: Option<i64>,
    /// Last sign of actual work from the agent, as opposed to the lease
    /// heartbeat, which only proves the process is alive.
    pub progress_at: Option<i64>,
    pub meta: String,
    /// Time until which another process must leave this Assignment alone.
    pub lease_until: Option<i64>,
    /// The process that currently holds the lease.
    pub lease_owner: Option<String>,
}

impl Assignment {
    pub fn is_active(&self) -> bool {
        matches!(
            self.state,
            AssignmentState::Pending | AssignmentState::Running
        )
    }
}

/// An execution identity. It owns its session and workspace binding; a Ticket
/// owns work, and an Assignment connects the two for a period of time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Worker {
    pub id: String,
    pub scope: String,
    pub kind: WorkerKind,
    pub role: String,
    pub name: String,
    pub session_key: String,
    pub lifecycle: WorkerLifecycle,
    pub created_at: i64,
    pub last_active_at: i64,
    pub dormant_at: Option<i64>,
    pub closed_at: Option<i64>,
    pub resume_count: u32,
    pub meta: String,
    active_assignment: Option<Assignment>,
}

impl Worker {
    pub fn new(
        id: impl Into<String>,
        scope: impl Into<String>,
        kind: WorkerKind,
        role: impl Into<String>,
        name: impl Into<String>,
        session_key: impl Into<String>,
        now: i64,
    ) -> Self {
        Self {
            id: id.into(),
            scope: scope.into(),
            kind,
            role: role.into(),
            name: name.into(),
            session_key: session_key.into(),
            lifecycle: WorkerLifecycle::Active,
            created_at: now,
            last_active_at: now,
            dormant_at: None,
            closed_at: None,
            resume_count: 0,
            meta: "{}".to_string(),
            active_assignment: None,
        }
    }

    pub fn active_assignment(&self) -> Option<&Assignment> {
        self.active_assignment.as_ref()
    }

    /// Reattach an Assignment loaded from persistence. The caller is
    /// responsible for loading only a pending or running row.
    pub(crate) fn attach_active_assignment(&mut self, assignment: Assignment) {
        self.active_assignment = Some(assignment);
    }

    /// Claim a Ticket for this Worker. The Worker must be active and must not
    /// already hold an active Assignment.
    pub fn claim(
        &mut self,
        assignment_id: impl Into<String>,
        ticket_id: impl Into<String>,
        now: i64,
    ) -> Result<Assignment> {
        if self.lifecycle != WorkerLifecycle::Active {
            bail!(
                "worker {} is not active (lifecycle: {})",
                self.id,
                self.lifecycle.as_str()
            );
        }
        if let Some(active) = &self.active_assignment {
            bail!(
                "worker {} already has active assignment {}",
                self.id,
                active.id
            );
        }

        let assignment = Assignment {
            id: assignment_id.into(),
            ticket_id: ticket_id.into(),
            worker_id: self.id.clone(),
            state: AssignmentState::Pending,
            created_at: now,
            started_at: None,
            ended_at: None,
            ended_reason: None,
            delivered_at: None,
            idle_at: None,
            progress_at: None,
            meta: "{}".to_string(),
            lease_until: None,
            lease_owner: None,
        };
        self.last_active_at = now;
        self.active_assignment = Some(assignment.clone());
        Ok(assignment)
    }

    /// Move the active Assignment from pending to running.
    pub fn start(&mut self, assignment_id: &str, now: i64) -> Result<()> {
        let assignment = self.active_mut(assignment_id)?;
        if assignment.state != AssignmentState::Pending {
            bail!(
                "assignment {} is not pending (state: {})",
                assignment_id,
                assignment.state.as_str()
            );
        }
        assignment.state = AssignmentState::Running;
        assignment.started_at = Some(now);
        self.last_active_at = now;
        Ok(())
    }

    /// Record that input was handed to this Worker. The Assignment stays
    /// running; a later `mark_idle` records that the turn ended with no
    /// pending input, and new delivery clears that idle marker again.
    pub fn mark_delivered(&mut self, assignment_id: &str, now: i64) -> Result<()> {
        let assignment = self.active_mut(assignment_id)?;
        if assignment.state != AssignmentState::Running {
            bail!(
                "assignment {} is not running (state: {})",
                assignment_id,
                assignment.state.as_str()
            );
        }
        assignment.delivered_at = Some(now);
        assignment.idle_at = None;
        self.last_active_at = now;
        Ok(())
    }

    /// Record that the current turn ended with no pending input. The
    /// Assignment stays running; `idle_at` is just a marker.
    pub fn mark_idle(&mut self, assignment_id: &str, now: i64) -> Result<()> {
        let assignment = self.active_mut(assignment_id)?;
        if assignment.state != AssignmentState::Running {
            bail!(
                "assignment {} is not running (state: {})",
                assignment_id,
                assignment.state.as_str()
            );
        }
        assignment.idle_at = Some(now);
        assignment.lease_until = None;
        assignment.lease_owner = None;
        self.last_active_at = now;
        Ok(())
    }

    /// End and release the active Assignment. The Worker remains active.
    pub fn end_assignment(
        &mut self,
        assignment_id: &str,
        reason: impl Into<String>,
        now: i64,
    ) -> Result<Assignment> {
        let mut assignment = self.active_mut(assignment_id)?.clone();
        if assignment.state == AssignmentState::Ended {
            bail!("assignment {} is already ended", assignment_id);
        }
        assignment.state = AssignmentState::Ended;
        assignment.ended_at = Some(now);
        assignment.ended_reason = Some(reason.into());
        assignment.lease_until = None;
        assignment.lease_owner = None;
        self.last_active_at = now;
        self.active_assignment = None;
        Ok(assignment)
    }

    /// Sleep after ending the Assignment. A Worker with an active Assignment
    /// must not enter `dormant`.
    pub fn sleep(&mut self, now: i64) -> Result<()> {
        if self.lifecycle != WorkerLifecycle::Active {
            bail!(
                "worker {} is not active (lifecycle: {})",
                self.id,
                self.lifecycle.as_str()
            );
        }
        if let Some(active) = &self.active_assignment {
            bail!(
                "worker {} cannot sleep with active assignment {}",
                self.id,
                active.id
            );
        }
        self.lifecycle = WorkerLifecycle::Dormant;
        self.dormant_at = Some(now);
        self.last_active_at = now;
        Ok(())
    }

    /// Wake a dormant Worker. The caller creates a new Assignment afterwards;
    /// the Worker stays active while it waits for one.
    pub fn wake(&mut self, now: i64) -> Result<()> {
        if self.lifecycle != WorkerLifecycle::Dormant {
            bail!(
                "worker {} is not dormant (lifecycle: {})",
                self.id,
                self.lifecycle.as_str()
            );
        }
        self.lifecycle = WorkerLifecycle::Active;
        self.dormant_at = None;
        self.resume_count += 1;
        self.last_active_at = now;
        Ok(())
    }

    /// Close the Worker permanently. It must not hold an active Assignment.
    pub fn close(&mut self, now: i64) -> Result<()> {
        if self.lifecycle == WorkerLifecycle::Closed {
            bail!("worker {} is already closed", self.id);
        }
        if let Some(active) = &self.active_assignment {
            bail!(
                "worker {} cannot close with active assignment {}",
                self.id,
                active.id
            );
        }
        self.lifecycle = WorkerLifecycle::Closed;
        self.closed_at = Some(now);
        self.last_active_at = now;
        Ok(())
    }

    fn active_mut(&mut self, assignment_id: &str) -> Result<&mut Assignment> {
        let assignment = match &mut self.active_assignment {
            Some(assignment) => assignment,
            None => bail!("worker {} has no active assignment", self.id),
        };
        if assignment.id != assignment_id {
            bail!(
                "worker {} has active assignment {}, not {}",
                self.id,
                assignment.id,
                assignment_id
            );
        }
        Ok(assignment)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn worker() -> Worker {
        Worker::new(
            "w1",
            "owner",
            WorkerKind::Task,
            "ops",
            "Weft",
            "session-1",
            10,
        )
    }

    #[test]
    fn new_worker_is_active_without_assignment() {
        let worker = worker();
        assert_eq!(worker.lifecycle, WorkerLifecycle::Active);
        assert!(worker.active_assignment().is_none());
        assert_eq!(worker.resume_count, 0);
    }

    #[test]
    fn claim_requires_active_and_empty_worker() {
        let mut worker = worker();
        let assignment = worker.claim("a1", "t1", 11).unwrap();
        assert_eq!(assignment.state, AssignmentState::Pending);
        assert_eq!(worker.active_assignment().unwrap().id, "a1");

        let error = worker.claim("a2", "t2", 12).unwrap_err().to_string();
        assert_eq!(error, "worker w1 already has active assignment a1");
    }

    #[test]
    fn start_and_idle_keep_one_assignment() {
        let mut worker = worker();
        worker.claim("a1", "t1", 11).unwrap();
        worker.start("a1", 12).unwrap();
        worker.mark_idle("a1", 13).unwrap();

        let assignment = worker.active_assignment().unwrap();
        assert_eq!(assignment.state, AssignmentState::Running);
        assert_eq!(assignment.started_at, Some(12));
        assert_eq!(assignment.idle_at, Some(13));
    }

    #[test]
    fn delivery_clears_idle_until_the_next_turn_finishes() {
        let mut w = worker();
        w.claim("a1", "t1", 11).unwrap();
        w.start("a1", 12).unwrap();
        w.mark_idle("a1", 13).unwrap();
        w.mark_delivered("a1", 14).unwrap();

        let assignment = w.active_assignment().unwrap();
        assert_eq!(assignment.delivered_at, Some(14));
        assert_eq!(assignment.idle_at, None);

        let error = {
            let mut pending = worker();
            pending.claim("a1", "t1", 11).unwrap();
            pending.mark_delivered("a1", 12).unwrap_err().to_string()
        };
        assert_eq!(error, "assignment a1 is not running (state: pending)");
    }

    #[test]
    fn end_assignment_releases_worker() {
        let mut worker = worker();
        worker.claim("a1", "t1", 11).unwrap();
        worker.start("a1", 12).unwrap();
        let ended = worker.end_assignment("a1", "done", 13).unwrap();

        assert_eq!(ended.state, AssignmentState::Ended);
        assert_eq!(ended.ended_at, Some(13));
        assert_eq!(ended.ended_reason.as_deref(), Some("done"));
        assert!(worker.active_assignment().is_none());
        assert_eq!(worker.lifecycle, WorkerLifecycle::Active);
    }

    #[test]
    fn sleep_requires_no_active_assignment() {
        let mut worker = worker();
        worker.claim("a1", "t1", 11).unwrap();
        let error = worker.sleep(12).unwrap_err().to_string();
        assert_eq!(error, "worker w1 cannot sleep with active assignment a1");
    }

    #[test]
    fn sleep_wake_and_close_are_ordered() {
        let mut worker = worker();
        worker.sleep(11).unwrap();
        assert_eq!(worker.lifecycle, WorkerLifecycle::Dormant);
        assert_eq!(worker.dormant_at, Some(11));

        worker.wake(12).unwrap();
        assert_eq!(worker.lifecycle, WorkerLifecycle::Active);
        assert_eq!(worker.resume_count, 1);
        assert_eq!(worker.dormant_at, None);

        worker.close(13).unwrap();
        assert_eq!(worker.lifecycle, WorkerLifecycle::Closed);
        assert_eq!(worker.closed_at, Some(13));

        let error = worker.wake(14).unwrap_err().to_string();
        assert_eq!(error, "worker w1 is not dormant (lifecycle: closed)");
    }

    #[test]
    fn close_requires_no_active_assignment() {
        let mut worker = worker();
        worker.claim("a1", "t1", 11).unwrap();
        let error = worker.close(12).unwrap_err().to_string();
        assert_eq!(error, "worker w1 cannot close with active assignment a1");
    }

    #[test]
    fn unknown_assignment_is_rejected() {
        let mut worker = worker();
        worker.claim("a1", "t1", 11).unwrap();
        let error = worker.start("a2", 12).unwrap_err().to_string();
        assert_eq!(error, "worker w1 has active assignment a1, not a2");
    }
}
