//! Group visible Reports into user-facing relay batches.
//!
//! Planning is separate from sending: the Router decides the wording and the
//! actual `message` effect marks each Report as relayed. A batch is only a
//! set of Reports that can share one send target.

use anyhow::{Result, bail};

use crate::database::Database;
use crate::ticket::Report;

/// Reports that converge on one Conversation (and platform topic). The
/// Router may send them in one message or split them; both are allowed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayBatch {
    pub conversation_id: String,
    pub platform_thread_id: Option<String>,
    pub reports: Vec<Report>,
}

impl Database {
    /// Visible, unrelayed Reports grouped by their default send target.
    ///
    /// A Report carrying a known `trigger_id` replies to that Trigger's
    /// Conversation; otherwise it falls back to the origin TicketTarget.
    /// The result is ordered by the oldest Report in each batch.
    pub async fn pending_relay_batches(&self, scope: &str) -> Result<Vec<RelayBatch>> {
        let reports = self.unrelayed_reports_in_scope(scope).await?;
        let mut batches: Vec<RelayBatch> = Vec::new();

        for report in reports {
            let ticket = self.load_ticket(&report.ticket_id).await?.ok_or_else(|| {
                anyhow::anyhow!(
                    "report {} belongs to ticket {} which does not exist",
                    report.id,
                    report.ticket_id
                )
            })?;
            if ticket.scope != scope {
                bail!(
                    "report {} belongs to scope {}, not {scope}",
                    report.id,
                    ticket.scope
                );
            }
            let origin = ticket
                .origin_target()
                .ok_or_else(|| anyhow::anyhow!("ticket {} has no origin target", ticket.id))?;

            let target = match report.trigger_id.as_deref() {
                Some(trigger_id) => match self.load_trigger(trigger_id).await? {
                    Some(trigger) => (trigger.conversation_id, None),
                    None => (
                        origin.conversation_id.clone(),
                        origin.platform_thread_id.clone(),
                    ),
                },
                None => (
                    origin.conversation_id.clone(),
                    origin.platform_thread_id.clone(),
                ),
            };

            match batches.iter_mut().find(|batch| {
                batch.conversation_id == target.0 && batch.platform_thread_id == target.1
            }) {
                Some(batch) => batch.reports.push(report),
                None => batches.push(RelayBatch {
                    conversation_id: target.0,
                    platform_thread_id: target.1,
                    reports: vec![report],
                }),
            }
        }

        Ok(batches)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Conversation, ConversationKind, Mandate, MandateStrength, ReportState, Ticket, TicketDraft,
        TicketKind, TicketService, TicketTargetDraft, Trigger, TriggerDraft, TriggerKind, Worker,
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
        db.save_ticket(&ticket("t1", "c-1")).await.unwrap();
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

    #[tokio::test]
    async fn reports_with_the_same_origin_form_one_batch() {
        let db = setup().await;
        let first = Report::new("r1", "t1", "a1", ReportState::Ready, "done", 13);
        let second = Report::new("r2", "t1", "a1", ReportState::Blocked, "need key", 14);
        db.save_report(&first).await.unwrap();
        db.save_report(&second).await.unwrap();

        let batches = db.pending_relay_batches("chat:1").await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].conversation_id, "c-1");
        assert_eq!(batches[0].platform_thread_id, None);
        assert_eq!(batches[0].reports, vec![first, second]);
    }

    #[tokio::test]
    async fn a_trigger_conversation_splits_the_batch() {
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
        let mut trigger = Trigger::new(TriggerDraft::new(
            "tr-1",
            "c-2",
            "chat:1",
            "telegram",
            TriggerKind::Observe,
            12,
        ))
        .unwrap();
        trigger.reply_to = None;
        db.save_trigger(&trigger).await.unwrap();

        let mut from_trigger = Report::new("r1", "t1", "a1", ReportState::Ready, "done", 13);
        from_trigger.trigger_id = Some("tr-1".to_string());
        let from_origin = Report::new("r2", "t1", "a1", ReportState::Waiting, "waiting", 14);
        db.save_report(&from_trigger).await.unwrap();
        db.save_report(&from_origin).await.unwrap();

        let batches = db.pending_relay_batches("chat:1").await.unwrap();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].conversation_id, "c-2");
        assert_eq!(batches[1].conversation_id, "c-1");
    }

    #[tokio::test]
    async fn silent_progress_never_becomes_a_batch() {
        let db = setup().await;
        db.save_report(&Report::new(
            "r1",
            "t1",
            "a1",
            ReportState::Progress,
            "still working",
            13,
        ))
        .await
        .unwrap();
        assert!(db.pending_relay_batches("chat:1").await.unwrap().is_empty());
        assert!(db.pending_relay_batches("chat:2").await.unwrap().is_empty());
    }
}
