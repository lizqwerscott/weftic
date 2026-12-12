//! Attach an existing conversation Ticket to another Thread.
//!
//! The Subscription and the TicketInput are written in one transaction: a
//! failure must not leave a Ticket subscribed to a Thread without receiving
//! the message that caused the attach.

use anyhow::{Result, bail};

use crate::database::Database;
use crate::database::ticket_inputs::{input_for_trigger, save_input};
use crate::database::ticket_threads::{
    load_conversation, load_thread, load_trigger, set_message_ref_thread, set_trigger_thread,
};
use crate::database::tickets::{clear_ticket_ending, load_ticket, save_ticket_graph};
use crate::ticket::ingest::message_ref_ids;
use crate::ticket::quote::resolve_reply_blocks_in_tx;
use crate::ticket::{Ticket, TicketInput, TicketInputKind, TicketService};

/// One Trigger resolved into a Thread by an `attach` decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachRequest {
    pub input_id: String,
    pub trigger_id: String,
    pub fanout_id: String,
    pub body: String,
}

impl AttachRequest {
    pub fn new(
        input_id: impl Into<String>,
        trigger_id: impl Into<String>,
        fanout_id: impl Into<String>,
        body: impl Into<String>,
    ) -> Self {
        Self {
            input_id: input_id.into(),
            trigger_id: trigger_id.into(),
            fanout_id: fanout_id.into(),
            body: body.into(),
        }
    }
}

impl Database {
    /// `attach(thread=...)` for an existing conversation Ticket. Idempotent
    /// for an already subscribed Thread. Attaching to an ended Ticket resumes
    /// it first when at least one Trigger is from a person; a batch of bot
    /// Triggers alone cannot reopen it.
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
        self.attach_triggers(
            ticket_id,
            thread_id,
            vec![AttachRequest::new(input_id, trigger_id, fanout_id, body)],
            now,
        )
        .await
    }

    /// Attach several Triggers in one transaction. A decision covers every
    /// event in its batch, so a bad Trigger must not leave the earlier ones
    /// attached to a Thread the Router never fully used.
    pub async fn attach_triggers(
        &self,
        ticket_id: &str,
        thread_id: &str,
        requests: Vec<AttachRequest>,
        now: i64,
    ) -> Result<Ticket> {
        self.attach_triggers_with_note(ticket_id, thread_id, requests, None, now)
            .await
    }

    /// Attach Triggers and hand the Worker one piece of Router context in the
    /// same transaction. The Worker does not inherit the conversation, so a
    /// follow-up like "再试一次" needs the subject in this note; otherwise the
    /// Worker only sees the new Trigger's text.
    pub async fn attach_triggers_with_note(
        &self,
        ticket_id: &str,
        thread_id: &str,
        requests: Vec<AttachRequest>,
        note: Option<&str>,
        now: i64,
    ) -> Result<Ticket> {
        let ticket_id = ticket_id.to_string();
        let thread_id = thread_id.to_string();
        let note = note
            .map(str::trim)
            .filter(|note| !note.is_empty())
            .map(str::to_owned);
        let ticket = self
            .write(move |conn| {
                let tx = conn.transaction()?;
                let ticket =
                    attach_in_tx(&tx, &ticket_id, &thread_id, &requests, note.as_deref(), now)?;
                tx.commit()?;
                Ok(ticket)
            })
            .await?;
        crate::ticket::wake::wake_workers();
        Ok(ticket)
    }
}

fn attach_in_tx(
    tx: &rusqlite::Transaction<'_>,
    ticket_id: &str,
    thread_id: &str,
    requests: &[AttachRequest],
    note: Option<&str>,
    now: i64,
) -> Result<Ticket> {
    let mut ticket = load_ticket(tx, ticket_id)?
        .ok_or_else(|| anyhow::anyhow!("attach names ticket {ticket_id} which does not exist"))?;
    let thread = load_thread(tx, thread_id)?
        .ok_or_else(|| anyhow::anyhow!("attach names thread {thread_id} which does not exist"))?;
    let conversation = load_conversation(tx, &thread.conversation_id)?.ok_or_else(|| {
        anyhow::anyhow!(
            "attach thread {} names conversation {} which does not exist",
            thread.id,
            thread.conversation_id
        )
    })?;
    // Load every Trigger before touching the Ticket: a bad id must not resume
    // an ended Ticket or subscribe it to a Thread the decision never used.
    let mut triggers = Vec::with_capacity(requests.len());
    for request in requests {
        let trigger = load_trigger(tx, &request.trigger_id)?.ok_or_else(|| {
            anyhow::anyhow!(
                "attach names trigger {} which does not exist",
                request.trigger_id
            )
        })?;
        triggers.push(trigger);
    }
    // Attach is new work for this Ticket: an ended one comes back to life for
    // a person's message, keeping its Mandate, Subscriptions and history. A
    // bot message must not reopen a Ticket by itself.
    let resumed = ticket.ended.is_some();
    if resumed {
        if !triggers.iter().any(|trigger| trigger.human) {
            bail!(
                "attach cannot resume ticket {}: no trigger is from a person",
                ticket.id
            );
        }
        TicketService::resume(&mut ticket, now)?;
        // `save_ticket_graph` never reopens a row: clear the ending on this
        // transaction first, or the Ticket stays ended in the database and
        // `ensure_ticket_assignment` refuses to give the new input a Worker.
        clear_ticket_ending(tx, &ticket.id, now)?;
    }
    TicketService::attach(&mut ticket, &thread.id, now)?;
    for (request, trigger) in requests.iter().zip(triggers.iter()) {
        if thread.conversation_id != trigger.conversation_id {
            bail!(
                "attach thread {} belongs to conversation {}, not {}",
                thread.id,
                thread.conversation_id,
                trigger.conversation_id
            );
        }
        if conversation.scope != ticket.scope || trigger.scope != ticket.scope {
            bail!(
                "attach ticket {} is in scope {}, but thread {} is in scope {} and trigger {} is in scope {}",
                ticket.id,
                ticket.scope,
                thread.id,
                conversation.scope,
                trigger.id,
                trigger.scope
            );
        }
        // A fanout may already have delivered this Trigger to the Ticket under
        // its own input id. Keep that input rather than creating a second copy
        // under the Router's input id.
        if input_for_trigger(tx, &ticket.id, &trigger.id)?.is_none() {
            // A revived Ticket records the message that woke it as `resumed`;
            // an open Ticket keeps the ordinary `trigger` input.
            let input = if resumed {
                TicketInput::resumed(
                    &request.input_id,
                    &ticket.id,
                    &trigger.id,
                    &request.body,
                    now,
                )?
            } else {
                TicketInput::trigger(
                    &request.input_id,
                    &ticket.id,
                    &trigger.id,
                    &request.fanout_id,
                    &request.body,
                    now,
                )?
            };
            let replies =
                resolve_reply_blocks_in_tx(tx, &trigger.conversation_id, &trigger.replies())?;
            let input = input.with_replies(replies);
            save_input(tx, &input)?;
        }
        // The message keeps the line it already belongs to: a Ticket can watch
        // several Threads at once, and rewriting the Trigger would move the
        // message out of the discussion the person was having. Attach therefore
        // subscribes the Ticket to the Trigger's own line, and only writes an
        // owning Thread when the Trigger had none.
        let line = trigger
            .thread_id
            .clone()
            .unwrap_or_else(|| thread.id.clone());
        if line != thread.id {
            let line_thread = load_thread(tx, &line)?.ok_or_else(|| {
                anyhow::anyhow!(
                    "attach trigger {} names thread {line} which does not exist",
                    trigger.id
                )
            })?;
            if line_thread.conversation_id != trigger.conversation_id {
                bail!(
                    "attach trigger {} belongs to thread {} in conversation {}, not {}",
                    trigger.id,
                    line_thread.id,
                    line_thread.conversation_id,
                    trigger.conversation_id
                );
            }
            TicketService::attach(&mut ticket, &line, now)?;
        }
        if trigger.thread_id.is_none() && !set_trigger_thread(tx, &trigger.id, &line)? {
            bail!(
                "attach trigger {} already belongs to another thread",
                trigger.id
            );
        }
        for external_id in message_ref_ids(trigger) {
            set_message_ref_thread(tx, &trigger.conversation_id, &external_id, &line)?;
        }
    }
    if let Some(note) = note {
        let id = requests
            .first()
            .map(|request| format!("input:note:{}", request.trigger_id))
            .unwrap_or_else(|| format!("input:note:{}", ticket.id));
        let input = TicketInput::new(id, &ticket.id, TicketInputKind::Note, note, now)?;
        save_input(tx, &input)?;
    }
    save_ticket_graph(tx, &ticket)?;
    Ok(ticket)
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
        let conversation = Conversation::new(
            "c-1",
            "telegram",
            "bot",
            "-1",
            ConversationKind::Group,
            "chat:1",
            1,
        )
        .unwrap();
        db.save_conversation(&conversation).await.unwrap();
        db.save_thread(
            &crate::ticket::Thread::reply_chain("th-2", &conversation, "telegram", "tr-1", 2)
                .unwrap(),
        )
        .await
        .unwrap();
        for (id, at) in [("tr-1", 2), ("tr-2", 3)] {
            let trigger = crate::ticket::Trigger::new(crate::ticket::TriggerDraft::new(
                id,
                "c-1",
                "chat:1",
                "telegram",
                crate::ticket::TriggerKind::Work,
                at,
            ))
            .unwrap();
            db.save_trigger(&trigger).await.unwrap();
        }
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
        let trigger = db.load_trigger("tr-1").await.unwrap().unwrap();
        assert_eq!(trigger.thread_id.as_deref(), Some("th-2"));
    }

    #[tokio::test]
    async fn attach_keeps_a_message_on_its_own_line_and_watches_both() {
        let (db, _) = setup().await;
        let conversation = db.load_conversation("c-1").await.unwrap().unwrap();
        db.save_thread(
            &crate::ticket::Thread::reply_chain("th-9", &conversation, "telegram", "tr-2", 3)
                .unwrap(),
        )
        .await
        .unwrap();
        db.set_trigger_thread("tr-2", "th-9").await.unwrap();

        let ticket = db
            .attach_trigger("t1", "th-2", "i1", "tr-2", "f-1", "hello", 30)
            .await
            .unwrap();

        let trigger = db.load_trigger("tr-2").await.unwrap().unwrap();
        assert_eq!(
            trigger.thread_id.as_deref(),
            Some("th-9"),
            "attach must not move the message out of its own discussion"
        );
        assert!(ticket.subscriptions.iter().any(|s| s.thread_id == "th-2"));
        assert!(
            ticket.subscriptions.iter().any(|s| s.thread_id == "th-9"),
            "the ticket should also watch the line the message already had"
        );
        assert_eq!(ticket.subscriptions.len(), 3);
    }

    #[tokio::test]
    async fn a_route_note_is_saved_with_the_attach() {
        let (db, _) = setup().await;
        db.attach_triggers_with_note(
            "t1",
            "th-2",
            vec![AttachRequest::new("i1", "tr-1", "f-1", "画吧")],
            Some("继续画机械动力娘（Create 模组拟人娘）"),
            30,
        )
        .await
        .unwrap();

        let note = db
            .load_ticket_input("input:note:tr-1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(note.kind, TicketInputKind::Note);
        assert_eq!(note.body, "继续画机械动力娘（Create 模组拟人娘）");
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
    async fn a_human_attach_resumes_an_ended_ticket() {
        let (db, mut ticket) = setup().await;
        TicketService::end(
            &mut ticket,
            TicketOutcome::Completed,
            Some("done".to_string()),
            25,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();

        let ticket = db
            .attach_trigger("t1", "th-2", "i1", "tr-1", "f-1", "hello", 30)
            .await
            .unwrap();
        assert!(ticket.is_open());
        assert_eq!(ticket.updated_at, 30);
        assert_eq!(ticket.subscriptions.len(), 2);

        // `save_ticket_graph` never reopens a row, so the attach must also
        // clear the ended columns: the database, not just the returned copy,
        // has to be open before an Assignment can be claimed.
        let stored = db.load_ticket("t1").await.unwrap().unwrap();
        assert!(stored.is_open());
        assert_eq!(stored.updated_at, 30);
        let assignment = db.ensure_ticket_assignment("t1", 31).await.unwrap();
        assert!(assignment.is_some());

        let input = db.load_ticket_input("i1").await.unwrap().unwrap();
        assert_eq!(input.kind, TicketInputKind::Resumed);
        assert_eq!(input.trigger_id.as_deref(), Some("tr-1"));
    }

    #[tokio::test]
    async fn a_bot_attach_cannot_resume_an_ended_ticket() {
        let (db, mut ticket) = setup().await;
        let mut bot = db.load_trigger("tr-2").await.unwrap().unwrap();
        bot.human = false;
        db.save_trigger(&bot).await.unwrap();
        TicketService::end(
            &mut ticket,
            TicketOutcome::Completed,
            Some("done".to_string()),
            25,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();

        let error = db
            .attach_trigger("t1", "th-2", "i2", "tr-2", "f-2", "status", 30)
            .await
            .unwrap_err();
        assert_eq!(
            "attach cannot resume ticket t1: no trigger is from a person",
            error.to_string()
        );
        assert!(db.load_ticket_input("i2").await.unwrap().is_none());
        let ticket = db.load_ticket("t1").await.unwrap().unwrap();
        assert_eq!(
            ticket.ended.as_ref().map(|end| end.outcome),
            Some(TicketOutcome::Completed)
        );
    }

    #[tokio::test]
    async fn attach_rejects_a_thread_from_another_scope() {
        let (db, _) = setup().await;
        let other = Conversation::new(
            "c-2",
            "telegram",
            "bot",
            "-2",
            ConversationKind::Group,
            "chat:2",
            1,
        )
        .unwrap();
        db.save_conversation(&other).await.unwrap();
        db.save_thread(
            &crate::ticket::Thread::reply_chain("th-3", &other, "telegram", "tr-3", 2).unwrap(),
        )
        .await
        .unwrap();
        let trigger = crate::ticket::Trigger::new(crate::ticket::TriggerDraft::new(
            "tr-3",
            "c-2",
            "chat:2",
            "telegram",
            crate::ticket::TriggerKind::Work,
            3,
        ))
        .unwrap();
        db.save_trigger(&trigger).await.unwrap();

        let error = db
            .attach_trigger("t1", "th-3", "i-cross", "tr-3", "f-cross", "hello", 30)
            .await
            .unwrap_err();
        assert_eq!(
            "attach ticket t1 is in scope chat:1, but thread th-3 is in scope chat:2 and trigger tr-3 is in scope chat:2",
            error.to_string()
        );
        assert!(db.load_ticket_input("i-cross").await.unwrap().is_none());
        let ticket = db.load_ticket("t1").await.unwrap().unwrap();
        assert_eq!(ticket.subscriptions.len(), 1);
    }

    #[tokio::test]
    async fn a_batch_attach_rolls_back_when_a_later_trigger_does_not_match() {
        let (db, _) = setup().await;
        let other = Conversation::new(
            "c-2",
            "telegram",
            "bot",
            "-2",
            ConversationKind::Group,
            "chat:1",
            1,
        )
        .unwrap();
        db.save_conversation(&other).await.unwrap();
        let trigger = crate::ticket::Trigger::new(crate::ticket::TriggerDraft::new(
            "tr-3",
            "c-2",
            "chat:1",
            "telegram",
            crate::ticket::TriggerKind::Work,
            3,
        ))
        .unwrap();
        db.save_trigger(&trigger).await.unwrap();

        let error = db
            .attach_triggers(
                "t1",
                "th-2",
                vec![
                    AttachRequest::new("i1", "tr-1", "f-1", "hello"),
                    AttachRequest::new("i3", "tr-3", "f-3", "wrong conversation"),
                ],
                30,
            )
            .await
            .unwrap_err();
        assert_eq!(
            "attach thread th-2 belongs to conversation c-1, not c-2",
            error.to_string()
        );
        assert!(db.load_ticket_input("i1").await.unwrap().is_none());
        assert!(db.load_ticket_input("i3").await.unwrap().is_none());
        let trigger = db.load_trigger("tr-1").await.unwrap().unwrap();
        assert!(trigger.thread_id.is_none());
        let ticket = db.load_ticket("t1").await.unwrap().unwrap();
        assert_eq!(ticket.subscriptions.len(), 1);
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
