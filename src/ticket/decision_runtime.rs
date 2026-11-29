//! Executing the Router's decisions against the database and a channel.
//!
//! Each decision is applied independently: a successful decision is removed
//! from `router_pending`, while a failed one stays queued for the next turn.
//! `attach` / `dispatch` write their TicketInput in the same transaction as
//! the Ticket graph; outbound replies write a `message_ref` after the platform
//! accepted the message.

use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Result, bail};
use tracing::warn;

use crate::database::Database;
use crate::database::route_decisions::RouteDecisionWrite;
use crate::database::router_acks::AckDraft;
use crate::ticket::outbox::{Delivery, FailureKind, failure_kind, queue};
use crate::ticket::{
    AttachRequest, DecisionSet, DispatchRequest, DispatchThread, Mandate, MandateIntent,
    MandateStrength, RouterAction, RouterBatch, RouterDecision, RouterOutbound, Thread,
    ThreadChoice, Ticket, Trigger, Worker, WorkerKind, outbound_ref, reply_chain_id,
};

/// One decision that could not be applied. The items it covers stay queued.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecisionFailure {
    pub index: usize,
    pub action: RouterAction,
    pub error: String,
}

/// Result of one batch. Failures are per decision, not per batch.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct AppliedBatch {
    pub batch_id: String,
    pub applied: usize,
    pub failures: Vec<DecisionFailure>,
}

impl AppliedBatch {
    pub fn is_complete(&self) -> bool {
        self.failures.is_empty()
    }
}

/// Apply every decision in `decisions` to `batch`.
///
/// Coverage is checked before anything is written, so a malformed answer
/// cannot half-apply. After that, decisions run in order; one failure does not
/// stop the others.
pub async fn apply_decisions(
    database: &Database,
    batch: &RouterBatch,
    decisions: &DecisionSet,
    outbound: &dyn RouterOutbound,
    now: i64,
) -> Result<AppliedBatch> {
    batch.validate_decisions(decisions)?;
    let batch_id = next_batch_id(&batch.scope, now);
    let mut applied = AppliedBatch {
        batch_id: batch_id.clone(),
        ..AppliedBatch::default()
    };
    for (index, decision) in decisions.decisions.iter().enumerate() {
        match apply_decision(database, batch, decision, outbound, &batch_id, index, now).await {
            Ok(()) => applied.applied += 1,
            Err(error) => applied.failures.push(DecisionFailure {
                index,
                action: decision.action,
                error: format!("{error:#}"),
            }),
        }
    }
    Ok(applied)
}

/// Apply and audit one decision without a batch-level coverage precheck.
///
/// Used by the action tools: each tool call is its own decision and its own
/// transaction. A failure is recorded as a failed route decision and leaves
/// the covered event/report queued for a later attempt.
pub async fn apply_decision(
    database: &Database,
    batch: &RouterBatch,
    decision: &RouterDecision,
    outbound: &dyn RouterOutbound,
    batch_id: &str,
    index: usize,
    now: i64,
) -> Result<()> {
    let result = apply_one(database, batch, decision, outbound, now).await;
    let error = result.as_ref().err().map(|error| format!("{error:#}"));
    database
        .record_route_decision(RouteDecisionWrite {
            batch_id,
            decision_index: index,
            scope: &batch.scope,
            decision,
            error: error.as_deref(),
            applied: error.is_none(),
            now,
        })
        .await?;
    if error.is_none()
        && let Err(flush_error) =
            crate::ticket::flush_pending_acks(database, outbound, 20, now).await
    {
        warn!(
            target: "ticket_router",
            "could not flush an acknowledgement after {}: {flush_error:#}",
            decision.action.as_str()
        );
    }
    result
}

async fn apply_one(
    database: &Database,
    batch: &RouterBatch,
    decision: &RouterDecision,
    outbound: &dyn RouterOutbound,
    now: i64,
) -> Result<()> {
    match decision.action {
        RouterAction::Attach => {
            let ticket_id = attach(database, batch, decision, now).await?;
            acknowledge(database, batch, decision, &ticket_id, now).await
        }
        RouterAction::Dispatch => {
            let ticket = dispatch(database, batch, decision, now).await?;
            acknowledge(database, batch, decision, &ticket.id, now).await
        }
        RouterAction::Message => message(database, batch, decision, outbound, now).await,
        RouterAction::ReplyTicket => reply_ticket(database, batch, decision, outbound, now).await,
        RouterAction::Ignore => ignore(database, decision, now).await,
    }
}

/// `ignore` is a deliberate decision not to answer, not a missing action.
/// Resolve its reports too, otherwise they stay "unrelayed" forever and every
/// console count claims the Router still owes the user a message.
async fn ignore(database: &Database, decision: &RouterDecision, now: i64) -> Result<()> {
    for report_id in &decision.report_ids {
        let Some(_report) = database.load_report(report_id).await? else {
            bail!("ignore names report {report_id} which does not exist");
        };
        database.silence_report(report_id, now).await?;
    }
    Ok(())
}

async fn attach(
    database: &Database,
    batch: &RouterBatch,
    decision: &RouterDecision,
    now: i64,
) -> Result<String> {
    let ticket_id = decision
        .ticket_id
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("attach decision needs a ticket_id"))?;
    let ticket = database
        .load_ticket(ticket_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("attach names ticket {ticket_id} which does not exist"))?;
    if ticket.scope != batch.scope {
        bail!(
            "attach ticket {} belongs to scope {}, not {}",
            ticket.id,
            ticket.scope,
            batch.scope
        );
    }

    let events = events_of(decision, batch)?;
    let thread = thread_for(database, batch, decision, &events, now).await?;

    let requests = events
        .iter()
        .map(|trigger| {
            AttachRequest::new(
                format!("input:{}", trigger.id),
                &trigger.id,
                format!("fanout:{}", trigger.id),
                trigger.text.as_deref().unwrap_or_default(),
            )
        })
        .collect();
    // The Worker is a fresh agent: attach must carry the Router's context
    // explicitly. The Router historically wrote the subject into `reason`
    // (audit-only) instead of `note`, so fall back to it rather than losing the
    // only description of what to continue.
    let note = decision.note.as_deref().or(decision.reason.as_deref());
    database
        .attach_triggers_with_note(&ticket.id, &thread.id, requests, note, now)
        .await?;
    // A deferred attach saves the inputs (including media) and asks the user
    // first: it must not start a Worker turn that guesses what the attachment
    // means. The next attach without defer claims the Assignment and delivers
    // every still-undelivered input in one turn.
    if !decision.defer {
        // Only claim an executor after the Thread and inputs landed: a failed
        // attach must not leave a Worker/Assignment on a Ticket with no input.
        database.ensure_ticket_assignment(&ticket.id, now).await?;
    }
    Ok(ticket.id)
}

async fn dispatch(
    database: &Database,
    batch: &RouterBatch,
    decision: &RouterDecision,
    now: i64,
) -> Result<Ticket> {
    let events = events_of(decision, batch)?;
    let root = root_event(decision, &events)?;
    let thread = match decision.thread.as_ref() {
        Some(ThreadChoice::New { .. }) => DispatchThread::New,
        Some(ThreadChoice::Existing(thread_id)) => DispatchThread::Existing(thread_id.clone()),
        None => bail!("dispatch decision needs a thread"),
    };

    let ticket_id = format!("ticket:{}", root.id);
    let mandate = mandate_for(root, &ticket_id, decision.mandate.as_ref(), now)?;
    let worker_id = format!("worker:{}", root.id);
    let worker = Worker::new(
        &worker_id,
        &root.scope,
        WorkerKind::Task,
        "worker",
        &worker_id,
        format!("agent:main:worker:{worker_id}"),
        now,
    );
    let title = title_from(root);
    let ticket = database
        .dispatch_trigger_with_worker(
            DispatchRequest {
                trigger_id: root.id.clone(),
                ticket_id: ticket_id.clone(),
                title: title.clone(),
                thread,
                mandate,
                worker_id,
                assignment_id: format!("assignment:{}", root.id),
                input_id: format!("input:{}", root.id),
                fanout_id: format!("fanout:{}", root.id),
                body: root.text.clone().unwrap_or_default(),
                goal_text: decision
                    .mandate
                    .as_ref()
                    .and_then(|mandate| mandate.reason.clone()),
                expects: decision
                    .mandate
                    .as_ref()
                    .map(|mandate| mandate.expects)
                    .unwrap_or_default(),
                note: decision.note.clone(),
                now,
            },
            worker,
        )
        .await?;

    let thread_id = ticket.origin_thread_id.as_deref().ok_or_else(|| {
        anyhow::anyhow!("ticket {} has no origin thread after dispatch", ticket.id)
    })?;
    for trigger in events.iter().filter(|trigger| trigger.id != root.id) {
        if database
            .load_ticket_input(&format!("input:{}", trigger.id))
            .await?
            .is_some()
        {
            continue;
        }
        database
            .attach_trigger(
                &ticket.id,
                thread_id,
                &format!("input:{}", trigger.id),
                &trigger.id,
                &format!("fanout:{}", trigger.id),
                trigger.text.as_deref().unwrap_or_default(),
                now,
            )
            .await?;
    }
    Ok(ticket)
}

/// Persist the optional acknowledgement carried by attach/dispatch. The
/// outbox send happens after the action is audited, so a retry of the same
/// decision reuses the row instead of sending a second confirmation.
async fn acknowledge(
    database: &Database,
    batch: &RouterBatch,
    decision: &RouterDecision,
    ticket_id: &str,
    now: i64,
) -> Result<()> {
    let Some(text) = decision.acknowledgement.as_deref() else {
        return Ok(());
    };
    let events = events_of(decision, batch)?;
    let origin = root_event(decision, &events)?;
    // Do not acknowledge bots, services, or a message nobody addressed to us.
    if !origin.human {
        return Ok(());
    }
    let target = database
        .plan_event_message(&batch.scope, &decision.event_ids)
        .await?;
    database
        .enqueue_ack(AckDraft {
            trigger_id: &origin.id,
            ticket_id,
            conversation_id: &target.conversation_id,
            thread_id: target.thread_id.as_deref(),
            text,
            now,
        })
        .await?;
    Ok(())
}

async fn message(
    database: &Database,
    batch: &RouterBatch,
    decision: &RouterDecision,
    outbound: &dyn RouterOutbound,
    now: i64,
) -> Result<()> {
    let text = decision
        .text
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("message decision needs text"))?;
    let target = plan_message_target(
        database,
        batch,
        &decision.event_ids,
        &decision.report_ids,
        decision.target_id.as_deref(),
    )
    .await?;

    if !decision.report_ids.is_empty() {
        let mut already_relayed = true;
        for report_id in &decision.report_ids {
            let report = database.load_report(report_id).await?.ok_or_else(|| {
                anyhow::anyhow!("message names report {report_id} which does not exist")
            })?;
            already_relayed &= report.relayed_at.is_some();
        }
        if already_relayed {
            return Ok(());
        }
    }

    let sent_id = match send_and_record(
        database,
        outbound,
        &target.conversation_id,
        text,
        target.thread_id.as_deref(),
        now,
    )
    .await
    {
        Ok(sent_id) => sent_id,
        Err(error) if failure_kind(&error) != FailureKind::Fatal => {
            // The events and reports are answered even though the channel said
            // no right now; keep the reply and let the Router service retry it.
            queue(
                database,
                &target.conversation_id,
                target.thread_id.as_deref(),
                &Delivery::Text(text.to_string()),
                &decision.report_ids,
                now,
                &error,
            )
            .await?;
            return Ok(());
        }
        Err(error) => return Err(error),
    };

    for report_id in &decision.report_ids {
        let Some(report) = database.load_report(report_id).await? else {
            bail!("message names report {report_id} which does not exist");
        };
        if report.relayed_at.is_none() {
            database
                .mark_report_relayed(report_id, &sent_id, now)
                .await?;
        }
    }
    Ok(())
}

async fn reply_ticket(
    database: &Database,
    batch: &RouterBatch,
    decision: &RouterDecision,
    outbound: &dyn RouterOutbound,
    now: i64,
) -> Result<()> {
    let ticket_id = decision
        .ticket_id
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("reply_ticket decision needs a ticket_id"))?;
    let ticket = database.load_ticket(ticket_id).await?.ok_or_else(|| {
        anyhow::anyhow!("reply_ticket names ticket {ticket_id} which does not exist")
    })?;
    if ticket.scope != batch.scope {
        bail!(
            "reply_ticket ticket {} belongs to scope {}, not {}",
            ticket.id,
            ticket.scope,
            batch.scope
        );
    }
    let text = decision
        .text
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("reply_ticket decision needs text"))?;
    let target = database
        .plan_event_message(&batch.scope, &decision.event_ids)
        .await?;
    match send_and_record(
        database,
        outbound,
        &target.conversation_id,
        text,
        target.thread_id.as_deref(),
        now,
    )
    .await
    {
        Ok(_) => Ok(()),
        Err(error) if failure_kind(&error) != FailureKind::Fatal => {
            queue(
                database,
                &target.conversation_id,
                target.thread_id.as_deref(),
                &Delivery::Text(text.to_string()),
                &[],
                now,
                &error,
            )
            .await?;
            Ok(())
        }
        Err(error) => Err(error),
    }
}

/// Where a `message` goes: reports name it through their Ticket, events
/// through their own Conversation. Shared by the decision path and the
/// `message` action tool, which sends files before the text.
pub(crate) async fn plan_message_target(
    database: &Database,
    batch: &RouterBatch,
    event_ids: &[String],
    report_ids: &[String],
    target_id: Option<&str>,
) -> Result<crate::ticket::MessageTarget> {
    if !report_ids.is_empty() {
        database
            .plan_report_message(&batch.scope, report_ids, target_id)
            .await
    } else {
        database.plan_event_message(&batch.scope, event_ids).await
    }
}

/// Send one workspace file and record the outbound ref, next to the text it
/// accompanies. The caller resolves the path; this only delivers and logs it.
pub(crate) async fn send_file_and_record(
    database: &Database,
    outbound: &dyn RouterOutbound,
    conversation_id: &str,
    path: &std::path::Path,
    caption: Option<&str>,
    thread_id: Option<&str>,
    now: i64,
) -> Result<String> {
    let sent = outbound.send_file(conversation_id, path, caption).await?;
    let reference_id = sent.ref_key.clone().unwrap_or_else(|| sent.id.clone());
    let reference = outbound_ref(conversation_id, &reference_id, thread_id, now)?;
    database.save_message_ref(&reference).await?;
    Ok(sent.id)
}

pub(crate) async fn send_and_record(
    database: &Database,
    outbound: &dyn RouterOutbound,
    conversation_id: &str,
    text: &str,
    thread_id: Option<&str>,
    now: i64,
) -> Result<String> {
    let sent = outbound.send(conversation_id, text).await?;
    // The platform's quote handle is what a later reply names; QQ returns it
    // separately from the passive-reply message id.
    let reference_id = sent.ref_key.clone().unwrap_or_else(|| sent.id.clone());
    let reference = outbound_ref(conversation_id, &reference_id, thread_id, now)?;
    database.save_message_ref(&reference).await?;
    Ok(sent.id)
}

async fn thread_for(
    database: &Database,
    _batch: &RouterBatch,
    decision: &RouterDecision,
    events: &[&Trigger],
    now: i64,
) -> Result<Thread> {
    let choice = decision
        .thread
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("attach decision needs a thread"))?;
    match choice {
        ThreadChoice::Existing(thread_id) => {
            let thread = database.load_thread(thread_id).await?.ok_or_else(|| {
                anyhow::anyhow!("attach names thread {thread_id} which does not exist")
            })?;
            ensure_same_conversation(&thread, events)?;
            Ok(thread)
        }
        ThreadChoice::New { root_trigger_id } => {
            let root = root_event(decision, events)?;
            if let Some(root_trigger_id) = root_trigger_id
                && root_trigger_id != &root.id
            {
                bail!(
                    "attach root {root_trigger_id} is not the selected event {}",
                    root.id
                );
            }
            let conversation = database
                .load_conversation(&root.conversation_id)
                .await?
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "attach trigger {} names conversation {} which does not exist",
                        root.id,
                        root.conversation_id
                    )
                })?;
            let thread_id = reply_chain_id(&root.id);
            if let Some(thread) = database.load_thread(&thread_id).await? {
                return Ok(thread);
            }
            let thread =
                Thread::reply_chain(thread_id, &conversation, &root.source, &root.id, now)?;
            database.save_thread(&thread).await?;
            Ok(thread)
        }
    }
}

fn ensure_same_conversation(thread: &Thread, events: &[&Trigger]) -> Result<()> {
    for event in events {
        if event.conversation_id != thread.conversation_id {
            bail!(
                "thread {} belongs to conversation {}, not {}",
                thread.id,
                thread.conversation_id,
                event.conversation_id
            );
        }
    }
    Ok(())
}

fn events_of<'a>(decision: &RouterDecision, batch: &'a RouterBatch) -> Result<Vec<&'a Trigger>> {
    let mut events = Vec::with_capacity(decision.event_ids.len());
    for id in &decision.event_ids {
        let trigger = batch
            .events
            .iter()
            .find(|trigger| &trigger.id == id)
            .ok_or_else(|| {
                anyhow::anyhow!("decision names event {id} which is not in the batch")
            })?;
        events.push(trigger);
    }
    if events.is_empty() {
        bail!("{} decision must name event_ids", decision.action.as_str());
    }
    Ok(events)
}

fn root_event<'a>(decision: &RouterDecision, events: &'a [&'a Trigger]) -> Result<&'a Trigger> {
    let root_id = match decision.thread.as_ref() {
        Some(ThreadChoice::New {
            root_trigger_id: Some(id),
        }) => Some(id.as_str()),
        _ => None,
    };
    match root_id {
        Some(id) => events
            .iter()
            .copied()
            .find(|trigger| trigger.id == id)
            .ok_or_else(|| anyhow::anyhow!("new thread root {id} is not in event_ids")),
        None => events
            .first()
            .copied()
            .ok_or_else(|| anyhow::anyhow!("dispatch decision must name event_ids")),
    }
}

fn mandate_for(
    trigger: &Trigger,
    ticket_id: &str,
    _intent: Option<&MandateIntent>,
    now: i64,
) -> Result<Mandate> {
    let actor = trigger
        .actor_id
        .as_deref()
        .filter(|actor| !actor.is_empty())
        .unwrap_or("router");
    Ok(Mandate {
        id: format!("mandate:{ticket_id}"),
        ticket_id: ticket_id.to_string(),
        actor: actor.to_string(),
        source: trigger.source.clone(),
        basis_trigger_id: Some(trigger.id.clone()),
        scope: trigger.scope.clone(),
        strength: MandateStrength::Explicit,
        policy_version: "v1".to_string(),
        created_at: now,
        expires_at: None,
    })
}

fn title_from(trigger: &Trigger) -> String {
    let title = trigger
        .text
        .as_deref()
        .unwrap_or_default()
        .lines()
        .next()
        .unwrap_or("")
        .trim();
    if title.is_empty() {
        format!("ticket {}", trigger.id)
    } else {
        title.chars().take(80).collect()
    }
}

pub(crate) fn next_batch_id(scope: &str, now: i64) -> String {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
    format!("route:{scope}:{now}:{sequence}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use crate::channel::sender::SentMessage;
    use crate::ticket::{
        Conversation, ConversationKind, MessageDirection, Report, ReportState, TicketDraft,
        TicketKind, TicketService, TicketTargetDraft, TriggerDraft, TriggerKind,
    };

    struct FakeOutbound {
        sent: Mutex<Vec<(String, String)>>,
        error: Option<String>,
    }

    impl FakeOutbound {
        fn working() -> Self {
            Self {
                sent: Mutex::new(Vec::new()),
                error: None,
            }
        }

        fn failing() -> Self {
            Self::failing_with("platform is down")
        }

        fn failing_with(error: &str) -> Self {
            Self {
                sent: Mutex::new(Vec::new()),
                error: Some(error.to_string()),
            }
        }
    }

    impl RouterOutbound for FakeOutbound {
        fn send<'a>(
            &'a self,
            conversation_id: &'a str,
            text: &'a str,
        ) -> crate::ticket::outbound::OutboundFuture<'a, Result<SentMessage>> {
            Box::pin(async move {
                if let Some(error) = &self.error {
                    bail!("{error}");
                }
                self.sent
                    .lock()
                    .unwrap()
                    .push((conversation_id.to_string(), text.to_string()));
                Ok(SentMessage::new(format!("sent-{}", conversation_id)))
            })
        }
    }

    struct QuotingOutbound;

    impl RouterOutbound for QuotingOutbound {
        fn send<'a>(
            &'a self,
            _conversation_id: &'a str,
            _text: &'a str,
        ) -> crate::ticket::outbound::OutboundFuture<'a, Result<SentMessage>> {
            Box::pin(async {
                Ok(SentMessage::new("robot-1").with_ref_key(Some("REFIDX_1".to_string())))
            })
        }
    }

    #[tokio::test]
    async fn an_outbound_ref_uses_the_platform_quote_handle() {
        let db = seeded_database().await;
        let sent_id = send_and_record(&db, &QuotingOutbound, "conv:1", "hi", None, 30)
            .await
            .unwrap();

        assert_eq!(sent_id, "robot-1");
        assert!(
            db.lookup_message_ref("conv:1", "REFIDX_1")
                .await
                .unwrap()
                .is_some(),
            "a reply names the quote handle, not the passive-reply id"
        );
        assert!(
            db.lookup_message_ref("conv:1", "robot-1")
                .await
                .unwrap()
                .is_none()
        );
    }

    async fn database() -> Database {
        Database::in_memory().await.unwrap()
    }

    fn conversation(id: &str) -> Conversation {
        Conversation::new(
            id,
            "telegram",
            "bot",
            "-100",
            ConversationKind::Group,
            "chat:-100",
            1,
        )
        .unwrap()
    }

    fn trigger(id: &str) -> Trigger {
        let mut draft =
            TriggerDraft::new(id, "conv:1", "chat:-100", "telegram", TriggerKind::Work, 10);
        draft.human = true;
        draft.addressed = true;
        draft.text = Some(format!("body {id}"));
        Trigger::new(draft).unwrap()
    }

    async fn seeded_database() -> Database {
        let db = database().await;
        db.save_conversation(&conversation("conv:1")).await.unwrap();
        for id in ["m1", "m2"] {
            db.save_trigger(&trigger(id)).await.unwrap();
        }
        db
    }

    fn batch() -> RouterBatch {
        RouterBatch {
            scope: "chat:-100".to_string(),
            events: vec![trigger("m1")],
            reports: vec![],
        }
    }

    fn two_event_batch() -> RouterBatch {
        RouterBatch {
            scope: "chat:-100".to_string(),
            events: vec![trigger("m1"), trigger("m2")],
            reports: vec![],
        }
    }

    async fn ticket(db: &Database, id: &str) {
        let mut draft = TicketDraft::new(id, "Fix", TicketKind::Conversation, "chat:-100");
        draft.initial_thread_id = Some("th-1".to_string());
        draft.origin_trigger_id = Some("m1".to_string());
        let ticket = TicketService::create(
            draft,
            Mandate {
                id: format!("mandate:{id}"),
                ticket_id: id.to_string(),
                actor: "owner".to_string(),
                source: "telegram".to_string(),
                basis_trigger_id: Some("m1".to_string()),
                scope: "chat:-100".to_string(),
                strength: MandateStrength::Explicit,
                policy_version: "v1".to_string(),
                created_at: 10,
                expires_at: None,
            },
            TicketTargetDraft {
                id: format!("target:{id}"),
                conversation_id: "conv:1".to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();
    }

    #[tokio::test]
    async fn ignore_resolves_the_queue() {
        let db = seeded_database().await;
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let decisions =
            DecisionSet::parse(r#"{"decisions":[{"action":"ignore","event_ids":["m1"]}]}"#)
                .unwrap();
        let outcome = apply_decisions(&db, &batch(), &decisions, &FakeOutbound::working(), 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        assert!(outcome.is_complete());
        assert!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .is_empty()
        );
        let audit = db
            .route_decisions_for_batch(&outcome.batch_id)
            .await
            .unwrap();
        assert_eq!(audit.len(), 1);
        assert_eq!(audit[0].action, "ignore");
        assert_eq!(audit[0].status, "applied");
        assert_eq!(audit[0].event_ids, vec!["m1".to_string()]);
    }

    #[tokio::test]
    async fn message_sends_and_records_an_outbound_ref() {
        let db = seeded_database().await;
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"hello"}]}"#,
        )
        .unwrap();
        let outbound = FakeOutbound::working();
        let outcome = apply_decisions(&db, &batch(), &decisions, &outbound, 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        assert_eq!(outbound.sent.lock().unwrap().len(), 1);
        let reference = db
            .lookup_message_ref("conv:1", "sent-conv:1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reference.direction, MessageDirection::Outbound);
        assert_eq!(reference.thread_id, None);
    }

    #[tokio::test]
    async fn a_refused_send_is_queued_instead_of_failing_the_decision() {
        let db = seeded_database().await;
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"hello"}]}"#,
        )
        .unwrap();
        let outcome = apply_decisions(&db, &batch(), &decisions, &FakeOutbound::failing(), 30)
            .await
            .unwrap();
        // The event is answered; only the delivery is outstanding.
        assert_eq!(outcome.applied, 1);
        assert!(outcome.failures.is_empty());
        assert!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .event_ids()
                .is_empty()
        );
        assert_eq!(db.pending_outbound_count().await.unwrap(), 1);
        let audit = db
            .route_decisions_for_batch(&outcome.batch_id)
            .await
            .unwrap();
        assert_eq!(audit.len(), 1);
        assert_eq!(audit[0].status, "applied");
    }

    #[tokio::test]
    async fn a_send_that_can_never_work_still_fails_the_decision() {
        let db = seeded_database().await;
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"hello"}]}"#,
        )
        .unwrap();
        let outbound = FakeOutbound::failing_with("conversation conv:1 does not exist");
        let outcome = apply_decisions(&db, &batch(), &decisions, &outbound, 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 0);
        assert_eq!(outcome.failures.len(), 1);
        assert!(
            outcome.failures[0]
                .error
                .contains("conversation conv:1 does not exist")
        );
        assert_eq!(db.pending_outbound_count().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn an_attach_moves_the_inbound_ref() {
        let db = seeded_database().await;
        ticket(&db, "t1").await;
        let thread = crate::ticket::Thread::reply_chain(
            "th-9",
            &conversation("conv:1"),
            "telegram",
            "m1",
            10,
        )
        .unwrap();
        db.save_thread(&thread).await.unwrap();
        db.save_message_ref(
            &crate::ticket::MessageRef::new(
                "conv:1",
                "m1",
                crate::ticket::MessageDirection::Inbound,
                10,
            )
            .unwrap(),
        )
        .await
        .unwrap();
        let mut trigger = trigger("m1");
        trigger.meta = serde_json::json!({"message_id": "m1"});
        db.save_trigger(&trigger).await.unwrap();
        db.attach_trigger("t1", "th-9", "i1", "m1", "f1", "body", 30)
            .await
            .unwrap();
        let reference = db
            .lookup_message_ref("conv:1", "m1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reference.thread_id.as_deref(), Some("th-9"));
    }

    #[tokio::test]
    async fn attach_creates_a_thread_and_inputs() {
        let db = seeded_database().await;
        ticket(&db, "t1").await;
        let mut decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"attach","ticket_id":"t1","thread":{"mode":"new"},"event_ids":["m1","m2"]}]}"#,
        )
        .unwrap();
        decisions.decisions[0].thread = Some(ThreadChoice::New {
            root_trigger_id: None,
        });
        let outcome = apply_decisions(
            &db,
            &two_event_batch(),
            &decisions,
            &FakeOutbound::working(),
            30,
        )
        .await
        .unwrap();
        assert_eq!(outcome.applied, 1);
        assert!(
            db.load_thread(&reply_chain_id("m1"))
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            db.load_ticket("t1")
                .await
                .unwrap()
                .unwrap()
                .subscriptions
                .len(),
            2
        );
        let assignment = db
            .load_assignment("assignment:t1:30")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(assignment.state, crate::ticket::AssignmentState::Pending);
    }

    #[tokio::test]
    async fn attach_acknowledges_the_same_event_once() {
        let db = seeded_database().await;
        ticket(&db, "t1").await;
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"attach","ticket_id":"t1","thread":{"mode":"new"},"event_ids":["m1"],"acknowledgement":"I'll add it to the existing ticket."}]}"#,
        )
        .unwrap();
        let outbound = FakeOutbound::working();
        let outcome = apply_decisions(&db, &batch(), &decisions, &outbound, 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        assert_eq!(
            outbound.sent.lock().unwrap().as_slice(),
            &[(
                "conv:1".to_string(),
                "I'll add it to the existing ticket.".to_string()
            )]
        );
    }

    #[tokio::test]
    async fn a_deferred_attach_saves_the_inputs_without_starting_a_worker() {
        let db = seeded_database().await;
        ticket(&db, "t1").await;
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"attach","ticket_id":"t1","thread":{"mode":"new"},"event_ids":["m1"],"acknowledgement":"这张图是拿着重画还是配色参考？","note":"参考图待确认","defer":true}]}"#,
        )
        .unwrap();
        let outbound = FakeOutbound::working();
        let outcome = apply_decisions(&db, &batch(), &decisions, &outbound, 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        assert_eq!(
            outbound.sent.lock().unwrap().as_slice(),
            &[(
                "conv:1".to_string(),
                "这张图是拿着重画还是配色参考？".to_string()
            )]
        );
        assert!(
            db.load_assignment("assignment:t1:30")
                .await
                .unwrap()
                .is_none(),
            "a deferred attach must not claim an Assignment"
        );
        let inputs = db.undelivered_inputs("t1").await.unwrap();
        let ids: Vec<&str> = inputs.iter().map(|input| input.id.as_str()).collect();
        assert_eq!(ids, vec!["input:m1", "input:note:m1"]);

        // The follow-up reply attaches without defer: the Assignment is
        // claimed and the Worker receives the deferred media input plus the
        // new instruction in one turn.
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"attach","ticket_id":"t1","thread":{"mode":"existing","thread_id":"thread:reply:m1"},"event_ids":["m2"]}]}"#,
        )
        .unwrap();
        let follow_up = RouterBatch {
            scope: "chat:-100".to_string(),
            events: vec![trigger("m2")],
            reports: vec![],
        };
        apply_decisions(&db, &follow_up, &decisions, &FakeOutbound::working(), 31)
            .await
            .unwrap();
        assert!(
            db.load_assignment("assignment:t1:31")
                .await
                .unwrap()
                .is_some(),
            "the next attach must claim the Assignment"
        );
        let inputs = db.undelivered_inputs("t1").await.unwrap();
        let ids: Vec<&str> = inputs.iter().map(|input| input.id.as_str()).collect();
        assert_eq!(ids, vec!["input:m1", "input:note:m1", "input:m2"]);
    }

    #[tokio::test]
    async fn dispatch_creates_a_ticket_and_assignment() {
        let db = seeded_database().await;
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"dispatch","thread":{"mode":"new"},"event_ids":["m1"],"mandate":{"reason":"needs work"}}]}"#,
        )
        .unwrap();
        let outcome = apply_decisions(&db, &batch(), &decisions, &FakeOutbound::working(), 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        let ticket = db.load_ticket("ticket:m1").await.unwrap().unwrap();
        assert_eq!(ticket.scope, "chat:-100");
        assert_eq!(ticket.origin_thread_id.as_deref(), Some("thread:reply:m1"));
        assert!(db.load_worker("worker:m1").await.unwrap().is_some());
        let assignment = db.load_assignment("assignment:m1").await.unwrap().unwrap();
        assert_eq!(assignment.state, crate::ticket::AssignmentState::Pending);
    }

    #[tokio::test]
    async fn dispatch_acknowledges_the_same_event_once() {
        let db = seeded_database().await;
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"dispatch","thread":{"mode":"new"},"event_ids":["m1"],"mandate":{"reason":"needs work"},"acknowledgement":"On it."}]}"#,
        )
        .unwrap();
        let outbound = FakeOutbound::working();
        let outcome = apply_decisions(&db, &batch(), &decisions, &outbound, 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        assert_eq!(
            outbound.sent.lock().unwrap().as_slice(),
            &[("conv:1".to_string(), "On it.".to_string())]
        );
        assert!(db.load_ticket("ticket:m1").await.unwrap().is_some());
    }

    #[tokio::test]
    async fn a_bot_event_is_not_acknowledged() {
        let db = seeded_database().await;
        let mut event = trigger("m1");
        event.human = false;
        db.save_trigger(&event).await.unwrap();
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"dispatch","thread":{"mode":"new"},"event_ids":["m1"],"mandate":{},"acknowledgement":"On it."}]}"#,
        )
        .unwrap();
        let outbound = FakeOutbound::working();
        apply_decisions(
            &db,
            &RouterBatch {
                scope: "chat:-100".to_string(),
                events: vec![event],
                reports: vec![],
            },
            &decisions,
            &outbound,
            30,
        )
        .await
        .unwrap();
        assert!(outbound.sent.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn reply_ticket_replies_to_the_events_conversation() {
        let db = seeded_database().await;
        ticket(&db, "t1").await;
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"reply_ticket","ticket_id":"t1","event_ids":["m1"],"text":"it is running"}]}"#,
        )
        .unwrap();
        let outbound = FakeOutbound::working();
        apply_decisions(&db, &batch(), &decisions, &outbound, 30)
            .await
            .unwrap();
        assert_eq!(outbound.sent.lock().unwrap()[0].1, "it is running");
    }

    #[tokio::test]
    async fn a_report_message_relays_the_report() {
        let db = seeded_database().await;
        ticket(&db, "t1").await;
        let mut worker = Worker::new(
            "w1",
            "chat:-100",
            WorkerKind::Task,
            "worker",
            "w1",
            "agent:main:worker:w1",
            10,
        );
        let assignment = worker.claim("a1", "t1", 10).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();
        let report = Report {
            id: "r1".to_string(),
            ticket_id: "t1".to_string(),
            assignment_id: "a1".to_string(),
            trigger_id: Some("m1".to_string()),
            fanout_id: None,
            state: ReportState::Ready,
            summary: "done".to_string(),
            question: None,
            answers: None,
            at: 10,
            relayed_at: None,
            user_message_id: None,
            meta: "{}".to_string(),
        };
        db.save_report(&report).await.unwrap();
        db.enqueue_router_report("chat:-100", "r1", 10)
            .await
            .unwrap();
        let mut batch = batch();
        batch.events.clear();
        batch.reports = vec![report];
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","report_ids":["r1"],"text":"done"}]}"#,
        )
        .unwrap();
        let outbound = FakeOutbound::working();
        let outcome = apply_decisions(&db, &batch, &decisions, &outbound, 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        let report = db.load_report("r1").await.unwrap().unwrap();
        assert_eq!(report.relayed_at, Some(30));
        assert_eq!(report.user_message_id.as_deref(), Some("sent-conv:1"));
    }

    #[tokio::test]
    async fn ignoring_a_report_marks_it_seen_without_a_message() {
        let db = seeded_database().await;
        ticket(&db, "t1").await;
        let mut worker = Worker::new(
            "w1",
            "chat:-100",
            WorkerKind::Task,
            "worker",
            "w1",
            "agent:main:worker:w1",
            10,
        );
        let assignment = worker.claim("a1", "t1", 10).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();
        let report = Report {
            id: "r1".to_string(),
            ticket_id: "t1".to_string(),
            assignment_id: "a1".to_string(),
            trigger_id: Some("m1".to_string()),
            fanout_id: None,
            state: ReportState::Ready,
            summary: "done".to_string(),
            question: None,
            answers: None,
            at: 10,
            relayed_at: None,
            user_message_id: None,
            meta: "{}".to_string(),
        };
        db.save_report(&report).await.unwrap();
        db.enqueue_router_report("chat:-100", "r1", 10)
            .await
            .unwrap();
        let mut batch = batch();
        batch.events.clear();
        batch.reports = vec![report];
        let decisions =
            DecisionSet::parse(r#"{"decisions":[{"action":"ignore","report_ids":["r1"]}]}"#)
                .unwrap();
        let outcome = apply_decisions(&db, &batch, &decisions, &FakeOutbound::working(), 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        let report = db.load_report("r1").await.unwrap().unwrap();
        assert_eq!(report.relayed_at, Some(30));
        assert!(report.user_message_id.is_none());
    }

    #[tokio::test]
    async fn coverage_is_checked_before_writing() {
        let db = seeded_database().await;
        let decisions =
            DecisionSet::parse(r#"{"decisions":[{"action":"ignore","event_ids":["m1"]}]}"#)
                .unwrap();
        let error = apply_decisions(
            &db,
            &two_event_batch(),
            &decisions,
            &FakeOutbound::working(),
            30,
        )
        .await
        .unwrap_err();
        assert_eq!(error.to_string(), "event m2 is not covered by any decision");
    }

    #[tokio::test]
    async fn attach_rejects_a_ticket_from_another_scope() {
        let db = seeded_database().await;
        ticket(&db, "t1").await;
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"attach","ticket_id":"t1","thread":{"mode":"new"},"event_ids":["m1","m2"]}]}"#,
        )
        .unwrap();
        let mut other = two_event_batch();
        other.scope = "chat:other".to_string();
        let outcome = apply_decisions(&db, &other, &decisions, &FakeOutbound::working(), 30)
            .await
            .unwrap();
        assert_eq!(outcome.failures.len(), 1);
        assert!(
            outcome.failures[0]
                .error
                .contains("belongs to scope chat:-100")
        );
    }
}
