//! Scheduler transitions for Assignments.
//!
//! `dispatch` creates a pending Assignment. Starting and ending it are separate
//! transactions because they can happen long after the Ticket was created and
//! must keep the Worker's cached active Assignment in sync with the row.

use anyhow::{Result, bail};

use crate::database::Database;
use crate::database::ticket_workers::{
    end_assignment_in_conn, load_assignment, load_worker, save_assignment, save_worker,
};
use crate::ticket::{Assignment, AssignmentState};

impl Database {
    /// Move a pending Assignment to running. Already-running is idempotent.
    pub async fn start_assignment(&self, assignment_id: &str, now: i64) -> Result<Assignment> {
        let assignment_id = assignment_id.to_string();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            let assignment = load_assignment(&tx, &assignment_id)?
                .ok_or_else(|| anyhow::anyhow!("assignment {assignment_id} does not exist"))?;
            if assignment.state == AssignmentState::Running {
                return Ok(assignment);
            }
            if assignment.state == AssignmentState::Ended {
                bail!("assignment {assignment_id} has ended");
            }
            let mut worker = load_worker(&tx, &assignment.worker_id)?.ok_or_else(|| {
                anyhow::anyhow!(
                    "assignment {assignment_id} names worker {} which does not exist",
                    assignment.worker_id
                )
            })?;
            worker.start(&assignment_id, now)?;
            let running = worker
                .active_assignment()
                .cloned()
                .expect("start leaves the assignment attached");
            save_worker(&tx, &worker)?;
            save_assignment(&tx, &running)?;
            tx.commit()?;
            Ok(running)
        })
        .await
    }

    /// Record model/tool progress for an Assignment. The lease heartbeat only
    /// proves the process is alive; this timestamp proves the turn is moving.
    pub async fn mark_assignment_progress(&self, assignment_id: &str, at: i64) -> Result<bool> {
        let assignment_id = assignment_id.to_string();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE assignments SET progress_at = ?2 WHERE id = ?1 AND state != 'ended'",
                rusqlite::params![assignment_id, at],
            )?;
            Ok(changed > 0)
        })
        .await
    }

    /// Record that input was handed to the Assignment's Worker.
    pub async fn mark_assignment_delivered(
        &self,
        assignment_id: &str,
        now: i64,
    ) -> Result<Assignment> {
        let assignment_id = assignment_id.to_string();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            let assignment = load_assignment(&tx, &assignment_id)?
                .ok_or_else(|| anyhow::anyhow!("assignment {assignment_id} does not exist"))?;
            if assignment.state == AssignmentState::Ended {
                bail!("assignment {assignment_id} has ended");
            }
            let mut worker = load_worker(&tx, &assignment.worker_id)?.ok_or_else(|| {
                anyhow::anyhow!(
                    "assignment {assignment_id} names worker {} which does not exist",
                    assignment.worker_id
                )
            })?;
            worker.mark_delivered(&assignment_id, now)?;
            let delivered = worker
                .active_assignment()
                .cloned()
                .expect("mark_delivered leaves the assignment attached");
            save_worker(&tx, &worker)?;
            save_assignment(&tx, &delivered)?;
            tx.commit()?;
            Ok(delivered)
        })
        .await
    }

    /// Record that the current turn ended with no pending input. Returns
    /// `None` when a new input arrived while the turn was running, so a
    /// concurrently queued message cannot be mistaken for an idle Worker.
    pub async fn mark_assignment_idle(
        &self,
        assignment_id: &str,
        now: i64,
    ) -> Result<Option<Assignment>> {
        let assignment_id = assignment_id.to_string();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            let assignment = load_assignment(&tx, &assignment_id)?
                .ok_or_else(|| anyhow::anyhow!("assignment {assignment_id} does not exist"))?;
            if assignment.state == AssignmentState::Ended {
                bail!("assignment {assignment_id} has ended");
            }
            let pending: bool = tx.query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM ticket_inputs
                      WHERE ticket_id = ?1 AND delivered_at IS NULL
                 )",
                [&assignment.ticket_id],
                |row| row.get(0),
            )?;
            if pending {
                return Ok(None);
            }
            let mut worker = load_worker(&tx, &assignment.worker_id)?.ok_or_else(|| {
                anyhow::anyhow!(
                    "assignment {assignment_id} names worker {} which does not exist",
                    assignment.worker_id
                )
            })?;
            worker.mark_idle(&assignment_id, now)?;
            let idle = worker
                .active_assignment()
                .cloned()
                .expect("mark_idle leaves the assignment attached");
            save_worker(&tx, &worker)?;
            save_assignment(&tx, &idle)?;
            tx.commit()?;
            Ok(Some(idle))
        })
        .await
    }

    /// End a running or pending Assignment and release its Worker.
    pub async fn end_assignment(
        &self,
        assignment_id: &str,
        reason: &str,
        now: i64,
    ) -> Result<Assignment> {
        let assignment_id = assignment_id.to_string();
        let reason = reason.to_string();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            let ended = end_assignment_in_conn(&tx, &assignment_id, &reason, now)?;
            tx.commit()?;
            Ok(ended)
        })
        .await
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Conversation, ConversationKind, Mandate, MandateStrength, TicketDraft, TicketKind,
        TicketService, TicketTargetDraft, Worker, WorkerKind, WorkerLifecycle,
    };

    async fn setup() -> (Database, Assignment) {
        let db = Database::in_memory().await.unwrap();
        db.save_conversation(
            &Conversation::new(
                "c-1",
                "telegram",
                "bot",
                "-1",
                ConversationKind::Group,
                "chat:1",
                1,
            )
            .unwrap(),
        )
        .await
        .unwrap();
        let mut draft = TicketDraft::new("t1", "Fix", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some("th-1".to_string());
        let ticket = TicketService::create(
            draft,
            Mandate {
                id: "m1".to_string(),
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
                id: "tt1".to_string(),
                conversation_id: "c-1".to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();

        let mut worker = Worker::new(
            "w1",
            "chat:1",
            WorkerKind::Task,
            "worker",
            "Worker",
            "agent:worker:1",
            1,
        );
        let assignment = worker.claim("a1", "t1", 30).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();
        (db, assignment)
    }

    #[tokio::test]
    async fn starting_a_pending_assignment_marks_the_worker_running() {
        let (db, _) = setup().await;
        let assignment = db.start_assignment("a1", 40).await.unwrap();
        assert_eq!(assignment.state, AssignmentState::Running);
        assert_eq!(assignment.started_at, Some(40));

        let worker = db.load_worker("w1").await.unwrap().unwrap();
        let active = worker.active_assignment().unwrap();
        assert_eq!(active.state, AssignmentState::Running);
        assert_eq!(
            db.load_assignment("a1").await.unwrap().unwrap().state,
            AssignmentState::Running
        );
    }

    #[tokio::test]
    async fn starting_a_running_assignment_is_idempotent() {
        let (db, _) = setup().await;
        db.start_assignment("a1", 40).await.unwrap();
        let again = db.start_assignment("a1", 50).await.unwrap();
        assert_eq!(again.started_at, Some(40));
    }

    #[tokio::test]
    async fn ending_an_assignment_releases_the_worker() {
        let (db, _) = setup().await;
        db.start_assignment("a1", 40).await.unwrap();
        let ended = db.end_assignment("a1", "done", 50).await.unwrap();
        assert_eq!(ended.state, AssignmentState::Ended);
        assert_eq!(ended.ended_reason.as_deref(), Some("done"));

        let worker = db.load_worker("w1").await.unwrap().unwrap();
        assert!(worker.active_assignment().is_none());
        assert_eq!(worker.lifecycle, WorkerLifecycle::Active);
    }

    #[tokio::test]
    async fn ending_an_ended_assignment_is_idempotent() {
        let (db, _) = setup().await;
        let first = db.end_assignment("a1", "done", 50).await.unwrap();
        let second = db.end_assignment("a1", "again", 60).await.unwrap();
        assert_eq!(first, second);
    }

    #[tokio::test]
    async fn an_unknown_assignment_is_rejected() {
        let (db, _) = setup().await;
        let error = db.start_assignment("nope", 40).await.unwrap_err();
        assert_eq!("assignment nope does not exist", error.to_string());
    }
}
