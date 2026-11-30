//! Fast-path routing for one Trigger (`docs/design/router-model.md` §5).
//!
//! Routing is the deterministic part of the Router: resolve the Thread, fan
//! out to every live member Ticket, and stop. A Trigger that cannot be
//! delivered is left for the Slow Path; this service never creates a Thread,
//! a Ticket, or an Assignment.

use anyhow::Result;

use crate::database::Database;
use crate::ticket::fanout::{FanoutOutcome, FanoutSkip};
use crate::ticket::{ThreadResolution, UnresolvedReason};

/// Why a Trigger could not finish on the Fast Path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlowPathReason {
    /// No Thread could be resolved; the Router must attach or dispatch.
    Unresolved(UnresolvedReason),
    /// The Thread is known but has no member Subscription.
    NoMemberSubscription,
    /// Members exist, but none has a live Worker/Assignment.
    NoLiveAssignment,
    /// Members looked live, but no Ticket accepted the input.
    NoDelivery,
    /// Some members accepted the input and at least one write failed.
    PartialFailure,
    /// The message was not addressed to the bot. It is context for the Router,
    /// not work for a Ticket, even when its Thread is known.
    Unaddressed,
}

/// The deterministic outcome of routing one Trigger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoutePath {
    Direct,
    SlowPath(SlowPathReason),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteOutcome {
    pub thread_id: Option<String>,
    pub path: RoutePath,
    pub fanout: Option<FanoutOutcome>,
}

impl RouteOutcome {
    pub fn needs_router(&self) -> bool {
        matches!(self.path, RoutePath::SlowPath(_))
    }
}

impl Database {
    /// Resolve and fan out `trigger_id`. Safe to retry: the fanout id is
    /// derived from the Trigger, so no Ticket gets the same input twice.
    pub async fn route_trigger(&self, trigger_id: &str, now: i64) -> Result<RouteOutcome> {
        let trigger = self.load_trigger(trigger_id).await?.ok_or_else(|| {
            anyhow::anyhow!("route names trigger {trigger_id} which does not exist")
        })?;

        let thread_id = match trigger.thread_id.clone() {
            Some(thread_id) => thread_id,
            None => match self.resolve_thread(&trigger).await? {
                ThreadResolution::Known { thread_id } => {
                    self.set_trigger_thread(&trigger.id, &thread_id).await?;
                    thread_id
                }
                ThreadResolution::Unresolved { reason } => {
                    return Ok(RouteOutcome {
                        thread_id: None,
                        path: RoutePath::SlowPath(SlowPathReason::Unresolved(reason)),
                        fanout: None,
                    });
                }
            },
        };

        if !trigger.addressed {
            return Ok(RouteOutcome {
                thread_id: Some(thread_id),
                path: RoutePath::SlowPath(SlowPathReason::Unaddressed),
                fanout: None,
            });
        }

        let fanout_id = format!("fanout:{}", trigger.id);
        let body = trigger.text.as_deref().unwrap_or_default();
        let fanout = self
            .fanout_trigger(
                &trigger.scope,
                &thread_id,
                &trigger.id,
                &fanout_id,
                body,
                trigger.human,
                now,
            )
            .await?;

        let path = if !fanout.delivered.is_empty() {
            if fanout.failed.is_empty()
                && !fanout
                    .skipped
                    .iter()
                    .any(|row| row.reason == FanoutSkip::NoLiveAssignment)
            {
                RoutePath::Direct
            } else {
                RoutePath::SlowPath(SlowPathReason::PartialFailure)
            }
        } else if fanout.skipped.is_empty() {
            RoutePath::SlowPath(SlowPathReason::NoMemberSubscription)
        } else if fanout.skipped.iter().all(|row| {
            matches!(
                row.reason,
                FanoutSkip::NoLiveAssignment | FanoutSkip::TicketEnded
            )
        }) {
            RoutePath::SlowPath(SlowPathReason::NoLiveAssignment)
        } else {
            RoutePath::SlowPath(SlowPathReason::NoDelivery)
        };

        Ok(RouteOutcome {
            thread_id: Some(thread_id),
            path,
            fanout: Some(fanout),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Conversation, ConversationKind, Mandate, MandateStrength, MessageDirection, MessageRef,
        Thread, TicketDraft, TicketKind, TicketService, TicketTargetDraft, Trigger, TriggerDraft,
        TriggerKind, Worker, WorkerKind, reply_chain_id,
    };

    async fn conversation(db: &Database) {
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
    }

    async fn thread(db: &Database) -> Thread {
        let conversation = db.load_conversation("c-1").await.unwrap().unwrap();
        let thread = Thread::reply_chain(
            reply_chain_id("root-1"),
            &conversation,
            "telegram",
            "root-1",
            1,
        )
        .unwrap();
        db.save_thread(&thread).await.unwrap();
        thread
    }

    async fn ticket(db: &Database, thread: &Thread) {
        let mut draft = TicketDraft::new("t1", "Fix", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some(thread.id.clone());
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
    }

    async fn live_worker(db: &Database) {
        let mut worker = Worker::new(
            "w1",
            "chat:1",
            WorkerKind::Task,
            "worker",
            "Worker",
            "agent:worker:1",
            30,
        );
        worker.claim("a1", "t1", 30).unwrap();
        worker.start("a1", 31).unwrap();
        let assignment = worker.active_assignment().unwrap().clone();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();
    }

    async fn trigger(db: &Database, id: &str, reply_to: Option<&str>) {
        let mut draft = TriggerDraft::new(id, "c-1", "chat:1", "telegram", TriggerKind::Work, 40);
        draft.text = Some("hello".to_string());
        draft.addressed = true;
        draft.reply_to = reply_to.map(str::to_string);
        db.save_trigger(&Trigger::new(draft).unwrap())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_reply_to_a_known_thread_goes_straight_to_the_ticket() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db).await;
        let thread = thread(&db).await;
        ticket(&db, &thread).await;
        live_worker(&db).await;
        db.save_message_ref(
            &MessageRef::new("c-1", "parent", MessageDirection::Inbound, 39)
                .unwrap()
                .in_thread(&thread.id),
        )
        .await
        .unwrap();
        trigger(&db, "tr-1", Some("parent")).await;

        let outcome = db.route_trigger("tr-1", 50).await.unwrap();

        assert_eq!(outcome.path, RoutePath::Direct);
        assert_eq!(outcome.thread_id.as_deref(), Some(thread.id.as_str()));
        assert_eq!(outcome.fanout.unwrap().delivered.len(), 1);
        let stored = db.load_trigger("tr-1").await.unwrap().unwrap();
        assert_eq!(stored.thread_id.as_deref(), Some(thread.id.as_str()));
        assert!(
            db.load_ticket_input("fanout:tr-1:t1")
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn an_unknown_parent_stays_on_the_slow_path() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db).await;
        trigger(&db, "tr-1", Some("missing")).await;

        let outcome = db.route_trigger("tr-1", 50).await.unwrap();

        assert_eq!(
            outcome.path,
            RoutePath::SlowPath(SlowPathReason::Unresolved(
                UnresolvedReason::ParentMissing {
                    parent: "missing".to_string(),
                },
            ))
        );
        assert!(outcome.fanout.is_none());
    }

    #[tokio::test]
    async fn a_known_thread_without_members_goes_to_the_router() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db).await;
        let thread = thread(&db).await;
        trigger(&db, "tr-1", None).await;
        db.set_trigger_thread("tr-1", &thread.id).await.unwrap();

        let outcome = db.route_trigger("tr-1", 50).await.unwrap();

        assert_eq!(
            outcome.path,
            RoutePath::SlowPath(SlowPathReason::NoMemberSubscription)
        );
    }

    #[tokio::test]
    async fn an_unaddressed_message_never_fans_out() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db).await;
        let thread = thread(&db).await;
        ticket(&db, &thread).await;
        live_worker(&db).await;
        trigger(&db, "tr-1", None).await;
        db.set_trigger_thread("tr-1", &thread.id).await.unwrap();
        let mut trigger = db.load_trigger("tr-1").await.unwrap().unwrap();
        trigger.addressed = false;
        db.save_trigger(&trigger).await.unwrap();

        let outcome = db.route_trigger("tr-1", 50).await.unwrap();

        assert_eq!(
            outcome.path,
            RoutePath::SlowPath(SlowPathReason::Unaddressed)
        );
        assert!(outcome.fanout.is_none());
        assert!(
            db.load_ticket_input("fanout:tr-1:t1")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn a_partial_fanout_goes_to_the_router() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db).await;
        let thread = thread(&db).await;
        ticket(&db, &thread).await;
        live_worker(&db).await;

        let mut draft = TicketDraft::new("t2", "Other", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some(thread.id.clone());
        let other = TicketService::create(
            draft,
            Mandate {
                id: "m2".to_string(),
                ticket_id: "t2".to_string(),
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
                id: "tt2".to_string(),
                conversation_id: "c-1".to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap();
        db.save_ticket(&other).await.unwrap();

        trigger(&db, "tr-1", None).await;
        db.set_trigger_thread("tr-1", &thread.id).await.unwrap();

        let outcome = db.route_trigger("tr-1", 50).await.unwrap();

        assert_eq!(
            outcome.path,
            RoutePath::SlowPath(SlowPathReason::PartialFailure)
        );
        let fanout = outcome.fanout.unwrap();
        assert_eq!(fanout.delivered.len(), 1);
        assert_eq!(fanout.skipped[0].reason, FanoutSkip::NoLiveAssignment);
    }

    #[tokio::test]
    async fn another_scope_does_not_receive_the_fanout() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db).await;
        let thread = thread(&db).await;
        ticket(&db, &thread).await;
        live_worker(&db).await;
        trigger(&db, "tr-1", None).await;
        db.set_trigger_thread("tr-1", &thread.id).await.unwrap();
        let mut wrong = db.load_trigger("tr-1").await.unwrap().unwrap();
        wrong.scope = "chat:2".to_string();
        db.save_trigger(&wrong).await.unwrap();

        let outcome = db.route_trigger("tr-1", 50).await.unwrap();

        assert_eq!(
            outcome.path,
            RoutePath::SlowPath(SlowPathReason::NoMemberSubscription)
        );
        assert!(
            db.load_ticket_input("fanout:tr-1:t1")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn missing_trigger_is_an_error() {
        let db = Database::in_memory().await.unwrap();
        let error = db.route_trigger("nope", 50).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "route names trigger nope which does not exist"
        );
    }
}
