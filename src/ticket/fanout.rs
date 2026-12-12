//! Fast-path fanout: a known Thread delivers one TicketInput to every
//! deliverable member, with no Router call (`docs/design/router-model.md` §5).
//!
//! A member is deliverable when its Ticket is open and has a running
//! Assignment on an active Worker. An ended Ticket is still deliverable when
//! the message comes from a person: it is resumed in place and the message
//! becomes the first input of the new attempt. Context subscriptions are
//! read-only and never receive a TicketInput. A member that cannot be
//! delivered is reported back to the caller; the caller decides whether the
//! Router runs.

use anyhow::{Result, bail};

use crate::database::Database;
use crate::ticket::quote::resolve_reply_blocks;
use crate::ticket::{TicketInput, TicketService};

/// Why a member subscription did not receive the fanout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FanoutSkip {
    TicketMissing,
    TicketEnded,
    NoLiveAssignment,
    InputPolicyMismatch,
}

impl FanoutSkip {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TicketMissing => "ticket_missing",
            Self::TicketEnded => "ticket_ended",
            Self::NoLiveAssignment => "no_live_assignment",
            Self::InputPolicyMismatch => "input_policy",
        }
    }
}

/// One Ticket that accepted the input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FanoutDelivery {
    pub ticket_id: String,
    pub input_id: String,
    pub assignment_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FanoutSkipRow {
    pub ticket_id: String,
    pub reason: FanoutSkip,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FanoutFailure {
    pub ticket_id: String,
    pub error: String,
}

/// The result of one fanout. `needs_router` is true when no member accepted
/// the input: the Router must then decide what to do with the trigger.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FanoutOutcome {
    pub delivered: Vec<FanoutDelivery>,
    pub skipped: Vec<FanoutSkipRow>,
    pub failed: Vec<FanoutFailure>,
}

impl FanoutOutcome {
    pub fn needs_router(&self) -> bool {
        self.delivered.is_empty()
            || !self.failed.is_empty()
            || self
                .skipped
                .iter()
                .any(|row| row.reason == FanoutSkip::NoLiveAssignment)
    }
}

impl Database {
    /// Deliver `trigger_id` to every member of `thread_id`. Each Ticket gets
    /// exactly one TicketInput for this fanout; a retry reuses the same input
    /// id, so it cannot enqueue the same work twice.
    #[allow(clippy::too_many_arguments)]
    pub async fn fanout_trigger(
        &self,
        scope: &str,
        thread_id: &str,
        trigger_id: &str,
        fanout_id: &str,
        body: &str,
        human: bool,
        now: i64,
    ) -> Result<FanoutOutcome> {
        if scope.is_empty() {
            bail!("fanout must name a scope");
        }
        if trigger_id.is_empty() {
            bail!("fanout must name a trigger");
        }
        if fanout_id.is_empty() {
            bail!("fanout must name a fanout id");
        }

        let subscriptions = self.member_subscriptions_in_scope(thread_id, scope).await?;
        let mut outcome = FanoutOutcome::default();
        let replies = match self.load_trigger(trigger_id).await? {
            Some(trigger) => {
                resolve_reply_blocks(self, &trigger.conversation_id, &trigger.replies()).await?
            }
            None => Vec::new(),
        };

        for subscription in subscriptions {
            let ticket_id = subscription.ticket_id.clone();
            let Some(ticket) = self.load_ticket(&ticket_id).await? else {
                outcome.skipped.push(FanoutSkipRow {
                    ticket_id,
                    reason: FanoutSkip::TicketMissing,
                });
                continue;
            };
            if !subscription.input_policy.accepts(human) {
                outcome.skipped.push(FanoutSkipRow {
                    ticket_id,
                    reason: FanoutSkip::InputPolicyMismatch,
                });
                continue;
            }
            if ticket.ended.is_some() {
                // An ended Ticket is not dead: a person talking to it resumes
                // it in place, and this message becomes the first input of the
                // new attempt. Nobody else can reopen a Ticket.
                if !human {
                    outcome.skipped.push(FanoutSkipRow {
                        ticket_id,
                        reason: FanoutSkip::TicketEnded,
                    });
                    continue;
                }
                let mut resumed = ticket.clone();
                TicketService::resume(&mut resumed, now)?;
                self.resume_ticket(&resumed).await?;

                let assignment = match self.ensure_ticket_assignment(&ticket_id, now).await? {
                    Some(assignment) => assignment,
                    None => {
                        outcome.skipped.push(FanoutSkipRow {
                            ticket_id,
                            reason: FanoutSkip::NoLiveAssignment,
                        });
                        continue;
                    }
                };
                let input_id = format!("resume:{fanout_id}:{ticket_id}");
                if let Some(existing) = self.load_ticket_input(&input_id).await? {
                    outcome.delivered.push(FanoutDelivery {
                        ticket_id,
                        input_id,
                        assignment_id: existing
                            .delivered_to
                            .unwrap_or_else(|| assignment.id.clone()),
                    });
                    continue;
                }
                let input = TicketInput::resumed(
                    input_id.clone(),
                    ticket_id.clone(),
                    trigger_id,
                    body,
                    now,
                )?
                .with_replies(replies.clone());
                match self.save_ticket_input(&input).await {
                    Ok(()) => outcome.delivered.push(FanoutDelivery {
                        ticket_id,
                        input_id,
                        assignment_id: assignment.id,
                    }),
                    Err(error) => outcome.failed.push(FanoutFailure {
                        ticket_id,
                        error: format!("{error:#}"),
                    }),
                }
                continue;
            }
            let Some(assignment) = self.live_assignment_for_ticket(&ticket_id).await? else {
                outcome.skipped.push(FanoutSkipRow {
                    ticket_id,
                    reason: FanoutSkip::NoLiveAssignment,
                });
                continue;
            };

            // One fanout produces one input per Ticket. The id is derived
            // from the fanout so a retry is idempotent.
            let input_id = format!("{fanout_id}:{ticket_id}");
            if let Some(existing) = self.load_ticket_input(&input_id).await? {
                outcome.delivered.push(FanoutDelivery {
                    ticket_id,
                    input_id,
                    assignment_id: existing
                        .delivered_to
                        .unwrap_or_else(|| assignment.id.clone()),
                });
                continue;
            }

            let input = TicketInput::trigger(
                input_id.clone(),
                ticket_id.clone(),
                trigger_id,
                fanout_id,
                body,
                now,
            )?
            .with_replies(replies.clone());
            match self.save_ticket_input(&input).await {
                Ok(()) => outcome.delivered.push(FanoutDelivery {
                    ticket_id,
                    input_id,
                    assignment_id: assignment.id,
                }),
                Err(error) => outcome.failed.push(FanoutFailure {
                    ticket_id,
                    error: format!("{error:#}"),
                }),
            }
        }

        if !outcome.delivered.is_empty() {
            crate::ticket::wake::wake_workers();
        }
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        InputPolicy, Mandate, MandateStrength, Subscription, Ticket, TicketDraft, TicketInputKind,
        TicketKind, TicketOutcome, TicketService, TicketTargetDraft, Worker, WorkerKind,
    };

    fn mandate(ticket_id: &str) -> Mandate {
        Mandate {
            id: format!("m-{ticket_id}"),
            ticket_id: ticket_id.to_string(),
            actor: "owner".to_string(),
            source: "telegram".to_string(),
            basis_trigger_id: Some("tr-1".to_string()),
            scope: "chat:1".to_string(),
            strength: MandateStrength::Explicit,
            policy_version: "v1".to_string(),
            created_at: 10,
            expires_at: None,
        }
    }

    fn ticket(id: &str, thread_id: &str) -> Ticket {
        let mut draft = TicketDraft::new(id, "work", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some(thread_id.to_string());
        TicketService::create(
            draft,
            mandate(id),
            TicketTargetDraft {
                id: format!("tt-{id}"),
                conversation_id: "c-1".to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap()
    }

    async fn live_worker(db: &Database, ticket_id: &str) -> String {
        let mut worker = Worker::new(
            "w1",
            "chat:1",
            WorkerKind::Task,
            "worker",
            "Worker",
            "agent:worker:1",
            30,
        );
        worker.claim("a1", ticket_id, 30).unwrap();
        worker.start("a1", 31).unwrap();
        let assignment = worker.active_assignment().unwrap().clone();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();
        assignment.id
    }

    #[tokio::test]
    async fn every_member_with_a_live_assignment_gets_one_input() {
        let db = Database::in_memory().await.unwrap();
        db.save_ticket(&ticket("t1", "th-1")).await.unwrap();
        live_worker(&db, "t1").await;

        let outcome = db
            .fanout_trigger("chat:1", "th-1", "tr-1", "f-1", "hello", true, 40)
            .await
            .unwrap();

        assert_eq!(
            outcome.delivered,
            vec![FanoutDelivery {
                ticket_id: "t1".to_string(),
                input_id: "f-1:t1".to_string(),
                assignment_id: "a1".to_string(),
            }]
        );
        assert!(!outcome.needs_router());

        let input = db.load_ticket_input("f-1:t1").await.unwrap().unwrap();
        assert_eq!(input.trigger_id.as_deref(), Some("tr-1"));
        assert_eq!(input.fanout_id.as_deref(), Some("f-1"));
        assert_eq!(input.body, "hello");
        assert!(!input.is_delivered());
    }

    #[tokio::test]
    async fn a_ticket_without_a_live_assignment_goes_to_the_router() {
        let db = Database::in_memory().await.unwrap();
        db.save_ticket(&ticket("t1", "th-1")).await.unwrap();

        let outcome = db
            .fanout_trigger("chat:1", "th-1", "tr-1", "f-1", "hello", true, 40)
            .await
            .unwrap();

        assert!(outcome.needs_router());
        assert_eq!(
            outcome.skipped,
            vec![FanoutSkipRow {
                ticket_id: "t1".to_string(),
                reason: FanoutSkip::NoLiveAssignment,
            }]
        );
    }

    #[tokio::test]
    async fn a_human_message_resumes_a_completed_ticket() {
        let db = Database::in_memory().await.unwrap();
        let mut ticket = ticket("t1", "th-1");
        db.save_ticket(&ticket).await.unwrap();
        live_worker(&db, "t1").await;
        TicketService::end(
            &mut ticket,
            TicketOutcome::Completed,
            Some("done".to_string()),
            35,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();
        db.end_assignment("a1", "ticket_ended", 36).await.unwrap();

        let outcome = db
            .fanout_trigger("chat:1", "th-1", "tr-1", "f-1", "one more thing", true, 40)
            .await
            .unwrap();

        assert_eq!(outcome.delivered.len(), 1);
        assert_eq!(outcome.delivered[0].input_id, "resume:f-1:t1");
        let ticket = db.load_ticket("t1").await.unwrap().unwrap();
        assert!(ticket.ended.is_none());
        let input = db
            .load_ticket_input("resume:f-1:t1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(input.kind, TicketInputKind::Resumed);
        assert_eq!(input.trigger_id.as_deref(), Some("tr-1"));
    }

    #[tokio::test]
    async fn a_human_message_resumes_a_dropped_ticket() {
        let db = Database::in_memory().await.unwrap();
        let mut ticket = ticket("t1", "th-1");
        db.save_ticket(&ticket).await.unwrap();
        live_worker(&db, "t1").await;
        TicketService::end(
            &mut ticket,
            TicketOutcome::Dropped,
            Some("gave up".to_string()),
            35,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();
        db.end_assignment("a1", "ticket_ended", 36).await.unwrap();

        let outcome = db
            .fanout_trigger("chat:1", "th-1", "tr-1", "f-1", "try again", true, 40)
            .await
            .unwrap();

        assert_eq!(outcome.delivered.len(), 1);
        assert_eq!(outcome.delivered[0].ticket_id, "t1");
        assert_eq!(outcome.delivered[0].input_id, "resume:f-1:t1");
        assert_eq!(
            outcome.delivered[0].assignment_id,
            "assignment:t1:40".to_string()
        );

        let ticket = db.load_ticket("t1").await.unwrap().unwrap();
        assert!(ticket.ended.is_none());
        let input = db
            .load_ticket_input("resume:f-1:t1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(input.kind, TicketInputKind::Resumed);
        assert_eq!(input.body, "try again");
        assert_eq!(input.trigger_id.as_deref(), Some("tr-1"));
    }

    #[tokio::test]
    async fn a_service_message_does_not_resume_a_dropped_ticket() {
        let db = Database::in_memory().await.unwrap();
        let mut ticket = ticket("t1", "th-1");
        ticket.subscriptions[0].input_policy = InputPolicy::All;
        db.save_ticket(&ticket).await.unwrap();
        live_worker(&db, "t1").await;
        TicketService::end(
            &mut ticket,
            TicketOutcome::Dropped,
            Some("gave up".to_string()),
            35,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();

        let outcome = db
            .fanout_trigger("chat:1", "th-1", "tr-1", "f-1", "status", false, 40)
            .await
            .unwrap();

        assert!(outcome.needs_router());
        assert_eq!(outcome.skipped[0].reason, FanoutSkip::TicketEnded);
        assert!(
            db.load_ticket_input("resume:f-1:t1")
                .await
                .unwrap()
                .is_none()
        );
        let ticket = db.load_ticket("t1").await.unwrap().unwrap();
        assert_eq!(
            ticket.ended.as_ref().map(|end| end.outcome),
            Some(TicketOutcome::Dropped)
        );
    }

    #[tokio::test]
    async fn context_subscriptions_do_not_receive_fanout() {
        let db = Database::in_memory().await.unwrap();
        let mut ticket = ticket("t1", "th-1");
        ticket
            .subscriptions
            .push(Subscription::context("t1", "th-context", 25).unwrap());
        db.save_ticket(&ticket).await.unwrap();

        let outcome = db
            .fanout_trigger("chat:1", "th-context", "tr-1", "f-1", "hello", true, 40)
            .await
            .unwrap();

        assert!(outcome.delivered.is_empty());
        assert!(outcome.skipped.is_empty());
        assert!(outcome.needs_router());
    }

    #[tokio::test]
    async fn input_policy_decides_which_triggers_become_work() {
        let db = Database::in_memory().await.unwrap();
        let mut ticket = ticket("t1", "th-1");
        ticket.subscriptions[0].input_policy = InputPolicy::Service;
        db.save_ticket(&ticket).await.unwrap();
        live_worker(&db, "t1").await;

        let outcome = db
            .fanout_trigger("chat:1", "th-1", "tr-1", "f-1", "hello", true, 40)
            .await
            .unwrap();
        assert!(outcome.delivered.is_empty());
        assert_eq!(
            outcome.skipped,
            vec![FanoutSkipRow {
                ticket_id: "t1".to_string(),
                reason: FanoutSkip::InputPolicyMismatch,
            }]
        );
        assert!(outcome.needs_router());

        let outcome = db
            .fanout_trigger("chat:1", "th-1", "tr-1", "f-2", "deploy", false, 41)
            .await
            .unwrap();
        assert_eq!(outcome.delivered.len(), 1);
        assert!(outcome.skipped.is_empty());
        assert!(!outcome.needs_router());
    }

    #[tokio::test]
    async fn retrying_a_fanout_reuses_the_same_input() {
        let db = Database::in_memory().await.unwrap();
        db.save_ticket(&ticket("t1", "th-1")).await.unwrap();
        live_worker(&db, "t1").await;

        let first = db
            .fanout_trigger("chat:1", "th-1", "tr-1", "f-1", "hello", true, 40)
            .await
            .unwrap();
        let second = db
            .fanout_trigger("chat:1", "th-1", "tr-1", "f-1", "hello", true, 41)
            .await
            .unwrap();

        assert_eq!(first.delivered, second.delivered);
        assert_eq!(first.delivered.len(), 1);
    }

    #[tokio::test]
    async fn fanout_requires_trigger_and_fanout_ids() {
        let db = Database::in_memory().await.unwrap();

        let error = db
            .fanout_trigger("chat:1", "th-1", "", "f-1", "hello", true, 40)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "fanout must name a trigger");

        let error = db
            .fanout_trigger("chat:1", "th-1", "tr-1", "", "hello", true, 40)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "fanout must name a fanout id");
    }
}
