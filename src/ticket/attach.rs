//! Attach an existing conversation Ticket to another Thread.
//!
//! The Subscription and the TicketInput are written in one transaction: a
//! failure must not leave a Ticket subscribed to a Thread without receiving
//! the message that caused the attach.

use anyhow::Result;

use crate::database::Database;
use crate::database::ticket_inputs::save_input;
use crate::database::tickets::{load_ticket, save_ticket_graph};
use crate::ticket::{Ticket, TicketInput, TicketService};

impl Database {
    /// `attach(thread=...)` for an existing conversation Ticket. Idempotent
    /// for an already subscribed Thread; ended Tickets are rejected.
    #[allow(clippy::too_many_arguments)]
    pub async fn attach_trigger(
        &self,
        ticket_id: &str,
        thread_id: &str,
        input_id: &str,
        trigger_id: &str,
        fanout_id: &str,
        body: &str,
        now: i64,
    ) -> Result<Ticket> {
        let ticket_id = ticket_id.to_string();
        let thread_id = thread_id.to_string();
        let input_id = input_id.to_string();
        let trigger_id = trigger_id.to_string();
        let fanout_id = fanout_id.to_string();
        let body = body.to_string();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            let mut ticket = load_ticket(&tx, &ticket_id)?.ok_or_else(|| {
                anyhow::anyhow!("attach names ticket {ticket_id} which does not exist")
            })?;
            TicketService::attach(&mut ticket, &thread_id, now)?;
            let input =
                TicketInput::trigger(input_id, &ticket.id, trigger_id, fanout_id, body, now)?;
            save_ticket_graph(&tx, &ticket)?;
            save_input(&tx, &input)?;
            tx.commit()?;
            Ok(ticket)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Conversation, ConversationKind, Mandate, MandateStrength, TicketDraft, TicketInputKind,
        TicketKind, TicketOutcome, TicketTargetDraft,
    };

    async fn setup() -> (Database, Ticket) {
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
        (db, ticket)
    }

    #[tokio::test]
    async fn attach_adds_a_member_subscription_and_one_input() {
        let (db, _) = setup().await;
        let ticket = db
            .attach_trigger("t1", "th-2", "i1", "tr-1", "f-1", "hello", 30)
            .await
            .unwrap();
        assert_eq!(ticket.subscriptions.len(), 2);
        assert!(ticket.subscriptions.iter().any(|s| s.thread_id == "th-2"));

        let input = db.load_ticket_input("i1").await.unwrap().unwrap();
        assert_eq!(input.kind, TicketInputKind::Trigger);
        assert_eq!(input.trigger_id.as_deref(), Some("tr-1"));
        assert_eq!(input.fanout_id.as_deref(), Some("f-1"));
        assert_eq!(input.body, "hello");
    }

    #[tokio::test]
    async fn attaching_the_same_thread_twice_keeps_one_subscription() {
        let (db, _) = setup().await;
        db.attach_trigger("t1", "th-2", "i1", "tr-1", "f-1", "hello", 30)
            .await
            .unwrap();
        let ticket = db
            .attach_trigger("t1", "th-2", "i2", "tr-2", "f-2", "again", 31)
            .await
            .unwrap();
        assert_eq!(ticket.subscriptions.len(), 2);
    }

    #[tokio::test]
    async fn an_ended_ticket_cannot_attach_and_writes_no_input() {
        let (db, mut ticket) = setup().await;
        TicketService::end(&mut ticket, TicketOutcome::Dropped, None, 25).unwrap();
        db.save_ticket(&ticket).await.unwrap();

        let error = db
            .attach_trigger("t1", "th-2", "i1", "tr-1", "f-1", "hello", 30)
            .await
            .unwrap_err();
        assert_eq!(
            "ticket t1 has ended and cannot attach a thread",
            error.to_string()
        );
        assert!(db.load_ticket_input("i1").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn attach_rejects_an_unknown_ticket() {
        let (db, _) = setup().await;
        let error = db
            .attach_trigger("t9", "th-2", "i1", "tr-1", "f-1", "hello", 30)
            .await
            .unwrap_err();
        assert_eq!(
            "attach names ticket t9 which does not exist",
            error.to_string()
        );
    }
}
