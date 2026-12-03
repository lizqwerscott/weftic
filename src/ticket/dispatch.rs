//! `dispatch` for a new conversation Ticket.
//!
//! A dispatch is one transaction: Thread (when new), Ticket, Mandate,
//! Subscription, Assignment and the triggering TicketInput all land together,
//! or none of them do. The Trigger is resolved to the Thread only after the
//! Ticket graph is written.

use anyhow::{Result, bail};

use crate::database::Database;
use crate::database::ticket_inputs::save_input;
use crate::database::ticket_threads::{
    load_conversation, load_thread, load_trigger, save_thread, set_message_ref_thread,
    set_trigger_thread,
};
use crate::database::ticket_workers::{load_worker, save_assignment, save_worker};
use crate::database::tickets::{save_ticket_graph, ticket_by_origin_trigger};
use crate::ticket::ingest::message_ref_ids;
use crate::ticket::{
    Deliverable, Mandate, Thread, Ticket, TicketDraft, TicketGoal, TicketInput, TicketInputKind,
    TicketKind, TicketService, TicketTargetDraft, Worker, reply_chain_id,
};

/// Whether `dispatch` starts a new Thread or attaches to an existing one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchThread {
    New,
    Existing(String),
}

/// Everything the Router must supply for one dispatch decision.
#[derive(Debug, Clone)]
pub struct DispatchRequest {
    pub trigger_id: String,
    pub ticket_id: String,
    pub title: String,
    pub thread: DispatchThread,
    pub mandate: Mandate,
    pub worker_id: String,
    pub assignment_id: String,
    pub input_id: String,
    pub fanout_id: String,
    pub body: String,
    /// The Router's own statement of the request, when it has one. The Router
    /// often receives a one-word follow-up ("画吧") while the real subject lives
    /// in the conversation it just read; this is the only place that subject
    /// can reach a fresh Worker. Falls back to `body` when absent.
    pub goal_text: Option<String>,
    /// The artifact the finished Ticket must produce. It becomes part of the
    /// immutable goal and is checked when the Worker reports done.
    pub expects: Deliverable,
    /// Optional short routing context for the fresh Worker. Persisted as a
    /// TicketInput of kind `note`, not as part of the Mandate.
    pub note: Option<String>,
    pub now: i64,
}

impl Database {
    /// Create a conversation Ticket and claim a Worker for it. Repeating the
    /// same Trigger returns the existing Ticket instead of duplicating work.
    pub async fn dispatch_trigger(&self, request: DispatchRequest) -> Result<Ticket> {
        let ticket = self
            .write(move |conn| {
                let tx = conn.transaction()?;
                let ticket = dispatch_in_tx(&tx, request, None)?;
                tx.commit()?;
                Ok(ticket)
            })
            .await?;
        crate::ticket::wake::wake_workers();
        Ok(ticket)
    }

    /// Same as `dispatch_trigger`, but the Worker row is inserted in the same
    /// transaction. The Router creates a Worker just for this Ticket; writing
    /// it first would leave an orphan when the Ticket graph fails to land.
    pub async fn dispatch_trigger_with_worker(
        &self,
        request: DispatchRequest,
        worker: Worker,
    ) -> Result<Ticket> {
        let ticket = self
            .write(move |conn| {
                let tx = conn.transaction()?;
                let ticket = dispatch_in_tx(&tx, request, Some(&worker))?;
                tx.commit()?;
                Ok(ticket)
            })
            .await?;
        crate::ticket::wake::wake_workers();
        Ok(ticket)
    }
}

fn dispatch_in_tx(
    tx: &rusqlite::Transaction<'_>,
    request: DispatchRequest,
    worker: Option<&Worker>,
) -> Result<Ticket> {
    let trigger = load_trigger(tx, &request.trigger_id)?.ok_or_else(|| {
        anyhow::anyhow!(
            "dispatch names trigger {} which does not exist",
            request.trigger_id
        )
    })?;
    if trigger.scope != request.mandate.scope {
        bail!(
            "dispatch trigger {} belongs to scope {}, not {}",
            trigger.id,
            trigger.scope,
            request.mandate.scope
        );
    }
    if request.mandate.ticket_id != request.ticket_id {
        bail!(
            "dispatch mandate {} names ticket {}, not {}",
            request.mandate.id,
            request.mandate.ticket_id,
            request.ticket_id
        );
    }

    if let Some(existing) = ticket_by_origin_trigger(tx, &trigger.id)? {
        return Ok(existing);
    }
    if let Some(worker) = worker
        && load_worker(tx, &worker.id)?.is_none()
    {
        save_worker(tx, worker)?;
    }

    let conversation = load_conversation(tx, &trigger.conversation_id)?.ok_or_else(|| {
        anyhow::anyhow!(
            "dispatch trigger {} names conversation {} which does not exist",
            trigger.id,
            trigger.conversation_id
        )
    })?;
    if conversation.scope != trigger.scope {
        bail!(
            "dispatch trigger {} belongs to scope {}, but conversation {} belongs to scope {}",
            trigger.id,
            trigger.scope,
            conversation.id,
            conversation.scope
        );
    }

    let thread = match &request.thread {
        // The request may already sit in a Thread the Router assigned while the
        // line was still chatter. A new Ticket joins that line instead of
        // asking the message to move into a second one.
        DispatchThread::New if trigger.thread_id.is_some() => {
            let thread_id = trigger.thread_id.as_deref().expect("checked above");
            load_thread(tx, thread_id)?.ok_or_else(|| {
                anyhow::anyhow!(
                    "dispatch trigger {} names thread {thread_id} which does not exist",
                    trigger.id
                )
            })?
        }
        DispatchThread::New => {
            let thread = Thread::reply_chain(
                reply_chain_id(&trigger.id),
                &conversation,
                &trigger.source,
                &trigger.id,
                request.now,
            )?;
            save_thread(tx, &thread)?;
            thread
        }
        DispatchThread::Existing(thread_id) => {
            let thread = load_thread(tx, thread_id)?.ok_or_else(|| {
                anyhow::anyhow!("dispatch names thread {thread_id} which does not exist")
            })?;
            if thread.conversation_id != trigger.conversation_id {
                bail!(
                    "dispatch thread {} belongs to conversation {}, not {}",
                    thread.id,
                    thread.conversation_id,
                    trigger.conversation_id
                );
            }
            thread
        }
    };

    let mut worker = load_worker(tx, &request.worker_id)?.ok_or_else(|| {
        anyhow::anyhow!(
            "dispatch names worker {} which does not exist",
            request.worker_id
        )
    })?;
    if worker.scope != conversation.scope {
        bail!(
            "dispatch worker {} belongs to scope {}, not {}",
            worker.id,
            worker.scope,
            conversation.scope
        );
    }

    let mut draft = TicketDraft::new(
        request.ticket_id.clone(),
        request.title.clone(),
        TicketKind::Conversation,
        conversation.scope.clone(),
    );
    draft.origin_trigger_id = Some(trigger.id.clone());
    draft.initial_thread_id = Some(thread.id.clone());
    // The goal must name the actual request, not merely the trigger that
    // happened to start the Ticket. A dispatch of "画吧" with the Router's
    // "画一张机械动力娘" in goal_text used to create a Ticket whose immutable
    // goal was just "画吧"; the Worker then invented its own subject.
    let goal_text = request
        .goal_text
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| request.body.trim().to_owned());
    draft.goal = Some(TicketGoal::new(
        goal_text,
        Some(trigger.id.clone()),
        request.expects,
        request.now,
    ));
    let ticket = TicketService::create(
        draft,
        request.mandate.clone(),
        TicketTargetDraft {
            id: format!("target:{}", request.ticket_id),
            conversation_id: trigger.conversation_id.clone(),
            platform_thread_id: None,
        },
        request.now,
    )?;

    let assignment = worker.claim(
        request.assignment_id.clone(),
        request.ticket_id.clone(),
        request.now,
    )?;
    let input = TicketInput::trigger(
        request.input_id.clone(),
        &request.ticket_id,
        request.trigger_id.clone(),
        request.fanout_id.clone(),
        request.body.clone(),
        request.now,
    )?;

    save_ticket_graph(tx, &ticket)?;
    save_worker(tx, &worker)?;
    save_assignment(tx, &assignment)?;
    save_input(tx, &input)?;
    if let Some(note) = request.note.as_deref() {
        let note = note.trim();
        if !note.is_empty() {
            let note = TicketInput::new(
                format!("input:note:{}", request.ticket_id),
                &request.ticket_id,
                TicketInputKind::Note,
                note,
                request.now + 1,
            )?;
            save_input(tx, &note)?;
        }
    }
    if !set_trigger_thread(tx, &trigger.id, &thread.id)? {
        bail!("dispatch trigger {} disappeared", trigger.id);
    }
    for external_id in message_ref_ids(&trigger) {
        set_message_ref_thread(tx, &trigger.conversation_id, &external_id, &thread.id)?;
    }
    Ok(ticket)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Conversation, ConversationKind, MandateStrength, MessageDirection, MessageRef,
        SubscriptionMode, Thread, Trigger, TriggerDraft, TriggerKind, Worker, WorkerKind,
        reply_chain_id,
    };

    fn mandate(scope: &str, ticket_id: &str) -> Mandate {
        Mandate {
            id: format!("m-{ticket_id}"),
            ticket_id: ticket_id.to_string(),
            actor: "owner".to_string(),
            source: "telegram".to_string(),
            basis_trigger_id: Some("tr1".to_string()),
            scope: scope.to_string(),
            strength: MandateStrength::Explicit,
            policy_version: "v1".to_string(),
            created_at: 5,
            expires_at: None,
        }
    }

    fn request(ticket_id: &str, thread: DispatchThread) -> DispatchRequest {
        DispatchRequest {
            trigger_id: "tr1".to_string(),
            ticket_id: ticket_id.to_string(),
            title: "Fix the bug".to_string(),
            thread,
            mandate: mandate("chat:1", ticket_id),
            worker_id: "w1".to_string(),
            assignment_id: format!("a-{ticket_id}"),
            input_id: format!("i-{ticket_id}"),
            fanout_id: "f-1".to_string(),
            body: "please fix this".to_string(),
            goal_text: None,
            expects: Deliverable::Image,
            note: None,
            now: 10,
        }
    }

    async fn setup(with_worker: bool) -> Database {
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
        let trigger = Trigger::new(TriggerDraft::new(
            "tr1",
            "c-1",
            "chat:1",
            "telegram",
            TriggerKind::Notify,
            5,
        ))
        .unwrap();
        db.save_trigger(&trigger).await.unwrap();
        if with_worker {
            let worker = Worker::new(
                "w1",
                "chat:1",
                WorkerKind::Task,
                "worker",
                "Worker",
                "agent:worker:1",
                1,
            );
            db.save_worker(&worker).await.unwrap();
        }
        db
    }

    #[tokio::test]
    async fn dispatch_creates_a_ticket_thread_assignment_and_input() {
        let db = setup(true).await;
        let ticket = db
            .dispatch_trigger(request("t1", DispatchThread::New))
            .await
            .unwrap();

        let goal = ticket.goal.as_ref().unwrap();
        assert_eq!(goal.text, "please fix this");
        assert_eq!(goal.expects, Deliverable::Image);
        assert_eq!(goal.source_trigger_id.as_deref(), Some("tr1"));

        let thread_id = reply_chain_id("tr1");
        assert_eq!(ticket.origin_thread_id.as_deref(), Some(thread_id.as_str()));
        assert_eq!(ticket.subscriptions.len(), 1);
        assert_eq!(ticket.subscriptions[0].mode, SubscriptionMode::Member);
        assert_eq!(ticket.subscriptions[0].thread_id, thread_id);

        let thread = db.load_thread(&thread_id).await.unwrap().unwrap();
        assert_eq!(thread.root_trigger_id.as_deref(), Some("tr1"));
        let trigger = db.load_trigger("tr1").await.unwrap().unwrap();
        assert_eq!(trigger.thread_id.as_deref(), Some(thread_id.as_str()));

        let input = db.load_ticket_input("i-t1").await.unwrap().unwrap();
        assert_eq!(input.trigger_id.as_deref(), Some("tr1"));
        assert_eq!(input.fanout_id.as_deref(), Some("f-1"));

        let worker = db.load_worker("w1").await.unwrap().unwrap();
        let assignment = worker.active_assignment().unwrap();
        assert_eq!(assignment.ticket_id, "t1");
        assert_eq!(assignment.state, crate::ticket::AssignmentState::Pending);

        assert_eq!(
            db.open_tickets_for_thread(&thread_id).await.unwrap().len(),
            1
        );
    }

    #[tokio::test]
    async fn every_message_of_a_burst_resolves_to_the_ticket_line() {
        let db = setup(true).await;
        let mut draft = TriggerDraft::new("tr1", "c-1", "chat:1", "qq", TriggerKind::Work, 5);
        draft.meta = serde_json::json!({
            "message_ids": ["m-a", "m-b"],
            "platform_refs": ["REF-A", "REF-B"],
        });
        db.save_trigger(&Trigger::new(draft).unwrap())
            .await
            .unwrap();
        for id in ["REF-A", "REF-B"] {
            db.save_message_ref(&MessageRef::new("c-1", id, MessageDirection::Inbound, 5).unwrap())
                .await
                .unwrap();
        }

        let ticket = db
            .dispatch_trigger(request("t1", DispatchThread::New))
            .await
            .unwrap();

        let thread_id = reply_chain_id("tr1");
        assert_eq!(ticket.origin_thread_id.as_deref(), Some(thread_id.as_str()));
        for id in ["REF-A", "REF-B"] {
            let reference = db.lookup_message_ref("c-1", id).await.unwrap().unwrap();
            assert_eq!(
                reference.thread_id.as_deref(),
                Some(thread_id.as_str()),
                "a reply to {id} must resolve onto the ticket line"
            );
        }
    }
    #[tokio::test]
    async fn a_new_ticket_lands_on_the_line_the_message_already_has() {
        let db = setup(true).await;
        let conversation = db.load_conversation("c-1").await.unwrap().unwrap();
        db.save_thread(&Thread::reply_chain("th-9", &conversation, "telegram", "tr0", 2).unwrap())
            .await
            .unwrap();
        db.set_trigger_thread("tr1", "th-9").await.unwrap();

        let ticket = db
            .dispatch_trigger(request("t1", DispatchThread::New))
            .await
            .unwrap();

        assert_eq!(ticket.origin_thread_id.as_deref(), Some("th-9"));
        assert_eq!(ticket.subscriptions.len(), 1);
        assert_eq!(ticket.subscriptions[0].thread_id, "th-9");
        let trigger = db.load_trigger("tr1").await.unwrap().unwrap();
        assert_eq!(trigger.thread_id.as_deref(), Some("th-9"));
        assert!(
            db.load_thread(&reply_chain_id("tr1"))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn the_router_goal_beats_a_one_word_trigger() {
        let db = setup(true).await;
        let mut request = request("t1", DispatchThread::New);
        request.body = "画吧".to_string();
        request.goal_text = Some("画一张 Minecraft 机械动力娘".to_string());
        let ticket = db.dispatch_trigger(request).await.unwrap();

        assert_eq!(
            ticket.goal.as_ref().unwrap().text,
            "画一张 Minecraft 机械动力娘"
        );
        let input = db.load_ticket_input("i-t1").await.unwrap().unwrap();
        assert_eq!(input.body, "画吧");
    }

    #[tokio::test]
    async fn a_note_reaches_the_worker_as_a_ticket_input() {
        let db = setup(true).await;
        let mut request = request("t1", DispatchThread::New);
        request.note = Some("接着上一张图继续画".to_string());
        let ticket = db.dispatch_trigger(request).await.unwrap();
        let note = db
            .load_ticket_input("input:note:t1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(note.ticket_id, ticket.id);
        assert_eq!(note.kind, TicketInputKind::Note);
        assert_eq!(note.body, "接着上一张图继续画");
        assert_eq!(note.at, 11);
    }

    #[tokio::test]
    async fn a_fresh_worker_rolls_back_with_a_failed_dispatch() {
        let db = setup(false).await;
        let worker = Worker::new(
            "w1",
            "chat:1",
            WorkerKind::Task,
            "worker",
            "Worker",
            "agent:worker:1",
            1,
        );
        let error = db
            .dispatch_trigger_with_worker(
                request("t1", DispatchThread::Existing("missing".into())),
                worker,
            )
            .await
            .unwrap_err();
        assert_eq!(
            "dispatch names thread missing which does not exist",
            error.to_string()
        );
        assert!(db.load_worker("w1").await.unwrap().is_none());
        assert!(db.load_ticket("t1").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn dispatching_the_same_trigger_twice_returns_the_first_ticket() {
        let db = setup(true).await;
        let first = db
            .dispatch_trigger(request("t1", DispatchThread::New))
            .await
            .unwrap();
        let second = db
            .dispatch_trigger(request("t2", DispatchThread::New))
            .await
            .unwrap();
        assert_eq!(first.id, second.id);
        assert!(db.load_ticket("t2").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_replayed_dispatch_does_not_create_an_orphan_worker() {
        let db = setup(true).await;
        let first = db
            .dispatch_trigger(request("t1", DispatchThread::New))
            .await
            .unwrap();
        let worker = Worker::new(
            "w2",
            "chat:1",
            WorkerKind::Task,
            "worker",
            "Worker",
            "agent:worker:2",
            1,
        );
        let second = db
            .dispatch_trigger_with_worker(request("t2", DispatchThread::New), worker)
            .await
            .unwrap();
        assert_eq!(first.id, second.id);
        assert!(db.load_worker("w2").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn dispatch_can_reuse_an_existing_thread() {
        let db = setup(true).await;
        let conversation = db.load_conversation("c-1").await.unwrap().unwrap();
        let thread =
            Thread::reply_chain("th-existing", &conversation, "telegram", "tr-old", 2).unwrap();
        db.save_thread(&thread).await.unwrap();

        let ticket = db
            .dispatch_trigger(request(
                "t1",
                DispatchThread::Existing("th-existing".into()),
            ))
            .await
            .unwrap();
        assert_eq!(ticket.origin_thread_id.as_deref(), Some("th-existing"));
        let trigger = db.load_trigger("tr1").await.unwrap().unwrap();
        assert_eq!(trigger.thread_id.as_deref(), Some("th-existing"));
    }

    #[tokio::test]
    async fn a_missing_worker_rolls_the_whole_dispatch_back() {
        let db = setup(false).await;
        let error = db
            .dispatch_trigger(request("t1", DispatchThread::New))
            .await
            .unwrap_err();
        assert_eq!(
            "dispatch names worker w1 which does not exist",
            error.to_string()
        );
        assert!(db.load_ticket("t1").await.unwrap().is_none());
        assert!(
            db.load_thread(&reply_chain_id("tr1"))
                .await
                .unwrap()
                .is_none()
        );
        assert!(db.load_ticket_input("i-t1").await.unwrap().is_none());
        assert!(
            db.load_trigger("tr1")
                .await
                .unwrap()
                .unwrap()
                .thread_id
                .is_none()
        );
    }

    #[tokio::test]
    async fn dispatch_rejects_a_worker_from_another_scope() {
        let db = setup(false).await;
        let worker = Worker::new(
            "w2",
            "chat:2",
            WorkerKind::Task,
            "worker",
            "Other",
            "agent:worker:2",
            1,
        );
        db.save_worker(&worker).await.unwrap();
        let mut request = request("t1", DispatchThread::New);
        request.worker_id = "w2".to_string();
        let error = db.dispatch_trigger(request).await.unwrap_err();
        assert_eq!(
            "dispatch worker w2 belongs to scope chat:2, not chat:1",
            error.to_string()
        );
    }
}
