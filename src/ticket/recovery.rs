//! Startup recovery for Assignments left behind by a previous process.
//!
//! There is no process registry yet, so at gateway start every pending or
//! running Assignment is orphaned. It is ended with `worker_lost`; the Worker
//! stays active and can take new work.

use anyhow::Result;

use crate::database::Database;
use crate::database::ticket_workers::{load_worker, save_assignment, save_worker};

impl Database {
    /// End every pending/running Assignment. Returns how many were ended.
    pub async fn recover_orphaned_assignments(&self, now: i64) -> Result<usize> {
        self.write(move |conn| {
            let tx = conn.transaction()?;
            let ids = {
                let mut stmt = tx.prepare(
                    "SELECT id FROM assignments WHERE state IN ('pending', 'running') ORDER BY created_at, id",
                )?;
                let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            let mut ended = 0;
            for id in ids {
                let assignment = crate::database::ticket_workers::load_assignment(&tx, &id)?
                    .expect("selected assignment exists");
                let mut worker = load_worker(&tx, &assignment.worker_id)?
                    .expect("assignment has a worker");
                let lost = worker.end_assignment(&id, "worker_lost", now)?;
                save_worker(&tx, &worker)?;
                save_assignment(&tx, &lost)?;
                ended += 1;
            }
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
        Assignment, AssignmentState, Conversation, ConversationKind, Mandate, MandateStrength,
        TicketDraft, TicketKind, TicketService, TicketTargetDraft, Worker, WorkerKind,
    };

    async fn worker_with_assignment() -> (Database, Assignment) {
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
        let assignment = worker.claim("a1", "t1", 2).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();
        (db, assignment)
    }

    #[tokio::test]
    async fn orphaned_assignments_are_ended_and_workers_released() {
        let (db, _) = worker_with_assignment().await;
        assert_eq!(db.recover_orphaned_assignments(10).await.unwrap(), 1);

        let assignment = db.load_assignment("a1").await.unwrap().unwrap();
        assert_eq!(assignment.state, AssignmentState::Ended);
        assert_eq!(assignment.ended_reason.as_deref(), Some("worker_lost"));
        let worker = db.load_worker("w1").await.unwrap().unwrap();
        assert!(worker.active_assignment().is_none());
    }

    #[tokio::test]
    async fn recovery_is_a_no_op_when_nothing_is_active() {
        let (db, _) = worker_with_assignment().await;
        db.recover_orphaned_assignments(10).await.unwrap();
        assert_eq!(db.recover_orphaned_assignments(20).await.unwrap(), 0);
    }
}
