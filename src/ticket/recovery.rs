//! Startup recovery for Assignments left behind by a previous process.
//!
//! There is no process registry yet, so at gateway start every pending or
//! running Assignment is orphaned. It is ended with `worker_lost`; the Worker
//! stays active and can take new work.

use std::collections::BTreeSet;

use anyhow::Result;

use crate::database::Database;
use crate::database::ticket_workers::{load_worker, save_assignment, save_worker};

impl Database {
    /// End every pending/running Assignment. Returns how many were ended.
    pub async fn recover_orphaned_assignments(&self, now: i64) -> Result<usize> {
        let (ended, ticket_ids) = self
            .write(move |conn| {
                let tx = conn.transaction()?;
            let ids = {
                let mut stmt = tx.prepare(
                    "SELECT id FROM assignments WHERE state IN ('pending', 'running') ORDER BY created_at, id",
                )?;
                let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            let ticket_ids = {
                let mut stmt = tx.prepare(
                    "SELECT DISTINCT ticket_id FROM assignments WHERE state IN ('pending', 'running')",
                )?;
                let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<BTreeSet<_>>>()?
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
            Ok((ended, ticket_ids))
        })
        .await?;
        // The inputs the lost Assignment had not delivered are still in
        // `ticket_inputs`. Re-create one Assignment per affected Ticket so they
        // are not stranded until a human sends another message.
        for ticket_id in ticket_ids {
            if !self.undelivered_inputs(&ticket_id).await?.is_empty() {
                self.ensure_ticket_assignment(&ticket_id, now).await?;
            }
        }
        Ok(ended)
    }

    /// End Assignments whose lease expired without a heartbeat, then give
    /// their undelivered inputs a fresh Assignment. This is the periodic
    /// counterpart to startup recovery: a crashed worker no longer strands
    /// inputs until the next gateway restart.
    pub async fn recover_expired_assignments(&self, now: i64) -> Result<usize> {
        let (ended, ticket_ids) = self
            .write(move |conn| {
                let tx = conn.transaction()?;
                let candidates = {
                    let mut stmt = tx.prepare(
                        "SELECT id, ticket_id FROM assignments
                          WHERE state IN ('pending', 'running')
                            AND lease_until IS NOT NULL
                            AND lease_until <= ?1
                          ORDER BY created_at, id",
                    )?;
                    let rows = stmt.query_map([now], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })?;
                    rows.collect::<rusqlite::Result<Vec<_>>>()?
                };
                let mut ended = 0;
                let mut ticket_ids = BTreeSet::new();
                for (id, ticket_id) in candidates {
                    let changed = tx.execute(
                        "UPDATE assignments
                            SET lease_until = NULL, lease_owner = NULL
                          WHERE id = ?1
                            AND lease_until IS NOT NULL
                            AND lease_until <= ?2",
                        rusqlite::params![&id, now],
                    )?;
                    if changed == 0 {
                        continue;
                    }
                    let assignment = crate::database::ticket_workers::load_assignment(&tx, &id)?
                        .expect("selected assignment exists");
                    let mut worker =
                        load_worker(&tx, &assignment.worker_id)?.expect("assignment has a worker");
                    let lost = worker.end_assignment(&id, "lease_expired", now)?;
                    save_worker(&tx, &worker)?;
                    save_assignment(&tx, &lost)?;
                    ticket_ids.insert(ticket_id);
                    ended += 1;
                }
                tx.commit()?;
                Ok((ended, ticket_ids))
            })
            .await?;
        for ticket_id in ticket_ids {
            if !self.undelivered_inputs(&ticket_id).await?.is_empty() {
                self.ensure_ticket_assignment(&ticket_id, now).await?;
            }
        }
        Ok(ended)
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
    async fn recovery_redelivers_inputs_that_were_not_delivered() {
        use crate::ticket::TicketInput;

        let (db, _) = worker_with_assignment().await;
        db.save_ticket_input(&TicketInput::trigger("in1", "t1", "tr1", "f1", "do it", 5).unwrap())
            .await
            .unwrap();

        assert_eq!(db.recover_orphaned_assignments(10).await.unwrap(), 1);

        let ready = db.assignments_ready_for_turn(10).await.unwrap();
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].ticket_id, "t1");
        assert_ne!(ready[0].id, "a1");
    }

    #[tokio::test]
    async fn recovery_is_a_no_op_when_nothing_is_active() {
        let (db, _) = worker_with_assignment().await;
        db.recover_orphaned_assignments(10).await.unwrap();
        assert_eq!(db.recover_orphaned_assignments(20).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn an_expired_lease_is_recovered_without_a_restart() {
        use crate::ticket::TicketInput;

        let (db, _) = worker_with_assignment().await;
        db.save_ticket_input(&TicketInput::trigger("in1", "t1", "tr1", "f1", "do it", 5).unwrap())
            .await
            .unwrap();

        let claimed = db.claim_assignments(10, "p1", 20, 100).await.unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].id, "a1");

        assert_eq!(db.recover_expired_assignments(101).await.unwrap(), 1);
        let old = db.load_assignment("a1").await.unwrap().unwrap();
        assert_eq!(old.state, AssignmentState::Ended);
        assert_eq!(old.ended_reason.as_deref(), Some("lease_expired"));

        let ready = db.assignments_ready_for_turn(10).await.unwrap();
        assert_eq!(ready.len(), 1);
        assert_ne!(ready[0].id, "a1");
    }
}
