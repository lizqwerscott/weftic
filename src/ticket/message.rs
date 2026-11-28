//! Message destination planning from `docs/design/router-model.md` §7.5.
//!
//! A `message` decision never names a Thread or a platform chat. Its target
//! is derived from the events or Reports it covers; the model only gets an
//! optional `target_id` for Reports, and that is validated here.

use std::collections::BTreeMap;

use anyhow::{Result, bail};

use crate::database::Database;
use crate::ticket::{Report, Ticket, Trigger};

/// A resolved destination for one `message` decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageTarget {
    pub conversation_id: String,
    pub platform_thread_id: Option<String>,
    /// Written to `message_refs.thread_id`; never used for addressing.
    pub thread_id: Option<String>,
}

impl Database {
    /// Resolve `message(event_ids=...)`. All events must belong to one
    /// Conversation; a single shared Thread is recorded but not required.
    pub async fn plan_event_message(
        &self,
        scope: &str,
        event_ids: &[String],
    ) -> Result<MessageTarget> {
        if event_ids.is_empty() {
            bail!("message decision must name at least one event or report");
        }

        let mut conversation_id: Option<String> = None;
        let mut thread_ids: Vec<Option<String>> = Vec::new();
        for id in event_ids {
            let trigger = self.load_trigger(id).await?.ok_or_else(|| {
                anyhow::anyhow!("message names trigger {id} which does not exist")
            })?;
            if trigger.scope != scope {
                bail!(
                    "message trigger {} belongs to scope {}, not {scope}",
                    trigger.id,
                    trigger.scope
                );
            }
            let conversation = self
                .load_conversation(&trigger.conversation_id)
                .await?
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "message trigger {} names conversation {} which does not exist",
                        trigger.id,
                        trigger.conversation_id
                    )
                })?;
            if conversation.scope != scope {
                bail!(
                    "message conversation {} belongs to scope {}, not {scope}",
                    conversation.id,
                    conversation.scope
                );
            }
            match &conversation_id {
                Some(existing) if existing != &trigger.conversation_id => bail!(
                    "message events span conversations {existing} and {}",
                    trigger.conversation_id
                ),
                Some(_) => {}
                None => conversation_id = Some(trigger.conversation_id.clone()),
            }
            thread_ids.push(trigger.thread_id.clone());
        }

        Ok(MessageTarget {
            conversation_id: conversation_id.expect("non-empty event ids"),
            platform_thread_id: None,
            thread_id: shared_thread_ids(&thread_ids),
        })
    }

    /// Resolve `message(report_ids=..., target_id=...)`.
    ///
    /// `target_id` is only allowed when every Report belongs to one Ticket.
    /// Without it, Reports must share one `trigger_id` or one Ticket; their
    /// origin target is the fallback.
    pub async fn plan_report_message(
        &self,
        scope: &str,
        report_ids: &[String],
        target_id: Option<&str>,
    ) -> Result<MessageTarget> {
        if report_ids.is_empty() {
            bail!("message decision must name at least one event or report");
        }

        let mut reports: Vec<Report> = Vec::new();
        for id in report_ids {
            let report = self
                .load_report(id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("message names report {id} which does not exist"))?;
            reports.push(report);
        }

        let mut tickets: BTreeMap<String, Ticket> = BTreeMap::new();
        for report in &reports {
            if !tickets.contains_key(&report.ticket_id) {
                let ticket = self.load_ticket(&report.ticket_id).await?.ok_or_else(|| {
                    anyhow::anyhow!(
                        "report {} belongs to ticket {} which does not exist",
                        report.id,
                        report.ticket_id
                    )
                })?;
                if ticket.scope != scope {
                    bail!(
                        "message report {} belongs to scope {}, not {scope}",
                        report.id,
                        ticket.scope
                    );
                }
                tickets.insert(ticket.id.clone(), ticket);
            }
        }
        if tickets.len() > 1 && target_id.is_some() {
            bail!("message target_id cannot be used when reports span tickets");
        }

        let mut triggers: BTreeMap<String, Trigger> = BTreeMap::new();
        for report in &reports {
            let Some(trigger_id) = report.trigger_id.as_deref() else {
                continue;
            };
            if !triggers.contains_key(trigger_id)
                && let Some(trigger) = self.load_trigger(trigger_id).await?
            {
                triggers.insert(trigger_id.to_string(), trigger);
            }
        }

        // Resolve each Report's own destination first. Reports in one
        // decision must converge on one Conversation; falling back to the
        // first Ticket's origin would silently send a cross-conversation
        // Report to the wrong chat.
        let mut destinations: Vec<(String, Option<String>)> = Vec::new();
        for report in &reports {
            let destination = if let Some(target_id) = target_id {
                let ticket = tickets.values().next().expect("reports have a ticket");
                let target = ticket
                    .targets
                    .iter()
                    .find(|target| target.id == target_id)
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "message target {target_id} is not a target of ticket {}",
                            ticket.id
                        )
                    })?;
                (
                    target.conversation_id.clone(),
                    target.platform_thread_id.clone(),
                )
            } else if let Some(trigger) = report
                .trigger_id
                .as_deref()
                .and_then(|trigger_id| triggers.get(trigger_id))
            {
                (trigger.conversation_id.clone(), None)
            } else {
                let ticket = tickets.get(&report.ticket_id).expect("report has a ticket");
                origin_target(ticket)?
            };
            if !destinations.contains(&destination) {
                destinations.push(destination);
            }
        }
        let (conversation_id, platform_thread_id) = match destinations.as_slice() {
            [destination] => destination.clone(),
            [first, second, ..] => bail!(
                "message reports span conversations {} and {}; split the decision or give target_id",
                first.0,
                second.0
            ),
            [] => bail!("message decision must name at least one report"),
        };
        let conversation = self
            .load_conversation(&conversation_id)
            .await?
            .ok_or_else(|| {
                anyhow::anyhow!("message target conversation {conversation_id} does not exist")
            })?;
        if conversation.scope != scope {
            bail!(
                "message target conversation {} belongs to scope {}, not {scope}",
                conversation.id,
                conversation.scope
            );
        }

        let thread_id = self
            .report_thread(&triggers, &conversation_id, target_id, &tickets)
            .await?;
        Ok(MessageTarget {
            conversation_id,
            platform_thread_id,
            thread_id,
        })
    }
}

impl Database {
    /// The model Thread to record on an outbound reply. A shared trigger's
    /// thread wins; otherwise the Ticket's origin thread is used when the
    /// destination is that origin target. A thread from another Conversation is
    /// never recorded.
    async fn report_thread(
        &self,
        triggers: &BTreeMap<String, Trigger>,
        conversation_id: &str,
        target_id: Option<&str>,
        tickets: &BTreeMap<String, Ticket>,
    ) -> Result<Option<String>> {
        if let Some(thread_id) = shared_thread(triggers) {
            return self
                .thread_in_conversation(&thread_id, conversation_id)
                .await;
        }
        if target_id.is_some() || tickets.len() > 1 {
            return Ok(None);
        }
        let Some(ticket) = tickets.values().next() else {
            return Ok(None);
        };
        let Some(thread_id) = ticket.origin_thread_id.as_deref() else {
            return Ok(None);
        };
        self.thread_in_conversation(thread_id, conversation_id)
            .await
    }

    async fn thread_in_conversation(
        &self,
        thread_id: &str,
        conversation_id: &str,
    ) -> Result<Option<String>> {
        let Some(thread) = self.load_thread(thread_id).await? else {
            return Ok(None);
        };
        Ok((thread.conversation_id == conversation_id).then(|| thread.id.clone()))
    }
}

fn origin_target(ticket: &Ticket) -> Result<(String, Option<String>)> {
    let target = ticket
        .origin_target()
        .ok_or_else(|| anyhow::anyhow!("ticket {} has no origin target", ticket.id))?;
    Ok((
        target.conversation_id.clone(),
        target.platform_thread_id.clone(),
    ))
}

fn shared_thread(triggers: &BTreeMap<String, Trigger>) -> Option<String> {
    shared_thread_ids(
        &triggers
            .values()
            .map(|trigger| trigger.thread_id.clone())
            .collect::<Vec<_>>(),
    )
}

fn shared_thread_ids(ids: &[Option<String>]) -> Option<String> {
    let first = ids.first()?.as_ref()?;
    if ids.iter().all(|id| id.as_deref() == Some(first.as_str())) {
        Some(first.clone())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Conversation, ConversationKind, Mandate, MandateStrength, ReportState, Thread, TicketDraft,
        TicketKind, TicketService, TicketTargetDraft, TriggerDraft, TriggerKind, Worker,
        WorkerKind,
    };

    fn ticket(id: &str, target: &str) -> Ticket {
        let mut draft = TicketDraft::new(id, "Fix", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some(format!("th-{id}"));
        TicketService::create(
            draft,
            Mandate {
                id: format!("m-{id}"),
                ticket_id: id.to_string(),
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
                id: format!("tt-{id}"),
                conversation_id: target.to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap()
    }

    async fn setup() -> Database {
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
        db.save_conversation(
            &Conversation::new(
                "c-2",
                "telegram",
                "bot",
                "-2",
                ConversationKind::Group,
                "chat:1",
                1,
            )
            .unwrap(),
        )
        .await
        .unwrap();
        db.save_ticket(&ticket("t1", "c-1")).await.unwrap();
        let conversation = db.load_conversation("c-1").await.unwrap().unwrap();
        db.save_thread(
            &Thread::reply_chain("th-t1", &conversation, "telegram", "root-t1", 1).unwrap(),
        )
        .await
        .unwrap();
        let mut worker = Worker::new(
            "w1",
            "chat:1",
            WorkerKind::Task,
            "ops",
            "Weft",
            "session-1",
            10,
        );
        worker.claim("a1", "t1", 11).unwrap();
        worker.start("a1", 12).unwrap();
        let assignment = worker.active_assignment().unwrap().clone();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();
        db
    }

    async fn trigger(db: &Database, id: &str, conversation: &str, thread: Option<&str>) {
        let mut draft = TriggerDraft::new(
            id,
            conversation,
            "chat:1",
            "telegram",
            TriggerKind::Observe,
            12,
        );
        draft.text = Some("hello".to_string());
        let mut trigger = Trigger::new(draft).unwrap();
        if let Some(thread) = thread {
            let conversation = db.load_conversation(conversation).await.unwrap().unwrap();
            let thread = Thread::reply_chain(thread, &conversation, "telegram", "root", 1).unwrap();
            db.save_thread(&thread).await.unwrap();
            trigger.resolve_to(thread.id).unwrap();
        }
        db.save_trigger(&trigger).await.unwrap();
    }

    #[tokio::test]
    async fn events_must_share_one_conversation() {
        let db = setup().await;
        trigger(&db, "e1", "c-1", Some("th-1")).await;
        trigger(&db, "e2", "c-1", Some("th-1")).await;
        let target = db
            .plan_event_message("chat:1", &["e1".to_string(), "e2".to_string()])
            .await
            .unwrap();
        assert_eq!(target.conversation_id, "c-1");
        assert_eq!(target.thread_id.as_deref(), Some("th-1"));

        trigger(&db, "e3", "c-2", None).await;
        trigger(&db, "e4", "c-1", None).await;
        let error = db
            .plan_event_message("chat:1", &["e1".to_string(), "e3".to_string()])
            .await
            .unwrap_err();
        assert_eq!(
            "message events span conversations c-1 and c-2",
            error.to_string()
        );

        let target = db
            .plan_event_message("chat:1", &["e1".to_string(), "e4".to_string()])
            .await
            .unwrap();
        assert_eq!(target.thread_id, None);
    }

    #[tokio::test]
    async fn reports_fall_back_to_the_origin_target() {
        let db = setup().await;
        db.save_report(&Report::new(
            "r1",
            "t1",
            "a1",
            ReportState::Ready,
            "done",
            13,
        ))
        .await
        .unwrap();
        let target = db
            .plan_report_message("chat:1", &["r1".to_string()], None)
            .await
            .unwrap();
        assert_eq!(target.conversation_id, "c-1");
        assert_eq!(target.platform_thread_id, None);
        assert_eq!(
            target.thread_id.as_deref(),
            Some("th-t1"),
            "the reply belongs to the ticket's origin thread"
        );
    }

    #[tokio::test]
    async fn a_shared_trigger_wins_over_the_origin_target() {
        let db = setup().await;
        trigger(&db, "tr-1", "c-2", Some("th-9")).await;
        let mut first = Report::new("r1", "t1", "a1", ReportState::Ready, "done", 13);
        first.trigger_id = Some("tr-1".to_string());
        let mut second = Report::new("r2", "t1", "a1", ReportState::Waiting, "wait", 14);
        second.trigger_id = Some("tr-1".to_string());
        db.save_report(&first).await.unwrap();
        db.save_report(&second).await.unwrap();
        let target = db
            .plan_report_message("chat:1", &["r1".to_string(), "r2".to_string()], None)
            .await
            .unwrap();
        assert_eq!(target.conversation_id, "c-2");
        assert_eq!(target.thread_id.as_deref(), Some("th-9"));
    }

    #[tokio::test]
    async fn explicit_target_must_belong_to_the_ticket() {
        let db = setup().await;
        db.save_report(&Report::new(
            "r1",
            "t1",
            "a1",
            ReportState::Ready,
            "done",
            13,
        ))
        .await
        .unwrap();
        let target = db
            .plan_report_message("chat:1", &["r1".to_string()], Some("tt-t1"))
            .await
            .unwrap();
        assert_eq!(target.conversation_id, "c-1");

        let error = db
            .plan_report_message("chat:1", &["r1".to_string()], Some("tt-other"))
            .await
            .unwrap_err();
        assert_eq!(
            "message target tt-other is not a target of ticket t1",
            error.to_string()
        );
    }

    #[tokio::test]
    async fn reports_spanning_tickets_need_a_shared_trigger() {
        let db = setup().await;
        db.save_conversation(
            &Conversation::new(
                "c-2",
                "telegram",
                "bot",
                "-2",
                ConversationKind::Group,
                "chat:1",
                1,
            )
            .unwrap(),
        )
        .await
        .unwrap();
        db.save_ticket(&ticket("t2", "c-2")).await.unwrap();
        let mut worker = Worker::new(
            "w2",
            "chat:1",
            WorkerKind::Task,
            "ops",
            "Weft",
            "session-2",
            10,
        );
        worker.claim("a2", "t2", 11).unwrap();
        worker.start("a2", 12).unwrap();
        let assignment = worker.active_assignment().unwrap().clone();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();

        db.save_report(&Report::new(
            "r1",
            "t1",
            "a1",
            ReportState::Ready,
            "one",
            13,
        ))
        .await
        .unwrap();
        db.save_report(&Report::new(
            "r2",
            "t2",
            "a2",
            ReportState::Ready,
            "two",
            14,
        ))
        .await
        .unwrap();
        let error = db
            .plan_report_message("chat:1", &["r1".to_string(), "r2".to_string()], None)
            .await
            .unwrap_err();
        assert_eq!(
            "message reports span conversations c-1 and c-2; split the decision or give target_id",
            error.to_string()
        );
    }
}
