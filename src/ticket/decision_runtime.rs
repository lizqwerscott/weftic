//! Executing the Router's decisions against the database and a channel.
//!
//! Each decision is applied independently: a successful decision is removed
//! from `router_pending`, while a failed one stays queued for the next turn.
//! `attach` / `dispatch` write their TicketInput in the same transaction as
//! the Ticket graph; outbound replies write a `message_ref` after the platform
//! accepted the message.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Result, bail};
use tracing::{info, warn};

use crate::database::Database;
use crate::database::outbound_outbox::{DeliveryDraft, DeliveryKind};
use crate::database::route_decisions::RouteDecisionWrite;
use crate::database::router_acks::AckDraft;
use crate::stickers::Taxonomy;
use crate::ticket::ingest::message_ref_ids;
use crate::ticket::outbox::{FailureKind, failure_kind};
use crate::ticket::quote::resolve_reply_blocks;
use crate::ticket::router_service::ticket_router_session_key;
use crate::ticket::{
    AttachRequest, DecisionSet, DispatchRequest, DispatchThread, Mandate, MandateIntent,
    MandateStrength, Question, RouterAction, RouterBatch, RouterDecision, RouterOutbound, Thread,
    ThreadChoice, Ticket, TicketInput, Trigger, Worker, WorkerKind, outbound_ref, reply_chain_id,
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
    let audit = database
        .record_route_decision(RouteDecisionWrite {
            batch_id,
            decision_index: index,
            scope: &batch.scope,
            decision,
            error: error.as_deref(),
            applied: error.is_none(),
            now,
        })
        .await;
    if audit.is_ok()
        && let Ok(Some(key)) = &result
        && let Err(finish_error) = database.finish_outbound(key).await
    {
        warn!(
            target: "ticket_router",
            "could not remove delivered outbox row {key} after audit: {finish_error:#}"
        );
    }
    audit?;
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
    // A card is only a preview of the row it names. Once the row is decided,
    // drop the card that has not been read yet, so a later turn does not offer
    // an item that is already settled.
    if result.is_ok() {
        let session_key = ticket_router_session_key(&batch.scope);
        let mut sources: Vec<String> = decision
            .event_ids
            .iter()
            .map(|id| crate::ticket::delivery::event_source(id))
            .collect();
        sources.extend(
            decision
                .report_ids
                .iter()
                .map(|id| crate::ticket::delivery::report_source(id)),
        );
        if let Err(clear_error) = database
            .clear_messages_by_sources(session_key.as_str(), &sources)
            .await
        {
            warn!(
                target: "ticket_router",
                "could not drop the delivered cards after {}: {clear_error:#}",
                decision.action.as_str()
            );
        }
    }
    result.map(|_| ())
}

async fn apply_one(
    database: &Database,
    batch: &RouterBatch,
    decision: &RouterDecision,
    outbound: &dyn RouterOutbound,
    now: i64,
) -> Result<Option<String>> {
    match decision.action {
        RouterAction::Attach => {
            let ticket_id = attach(database, batch, decision, now).await?;
            acknowledge(database, batch, decision, &ticket_id, now).await?;
            Ok(None)
        }
        RouterAction::Dispatch => {
            let ticket = dispatch(database, batch, decision, now).await?;
            acknowledge(database, batch, decision, &ticket.id, now).await?;
            Ok(None)
        }
        RouterAction::Message => {
            // A reply to chatter still names the line it belongs to, so the
            // Thread keeps the message recallable after the reply is sent.
            assign_thread(database, batch, decision, now).await?;
            message(database, batch, decision, outbound, now).await
        }
        RouterAction::Clarify => clarify(database, batch, decision, outbound, now).await,
        RouterAction::ReplyTicket => reply_ticket(database, batch, decision, outbound, now).await,
        RouterAction::AnswerQuestion => {
            answer_question(database, batch, decision, now).await?;
            Ok(None)
        }
        RouterAction::Ignore => {
            assign_thread(database, batch, decision, now).await?;
            ignore(database, decision, now).await?;
            Ok(None)
        }
    }
}

/// Give the decision's events a conversation line without any Ticket taking
/// them. `message` and `ignore` may name a Thread: an unaddressed line of
/// group chatter stays recallable with `read_thread`, and a Ticket can later
/// attach to the same Thread instead of re-deriving it from memory.
async fn assign_thread(
    database: &Database,
    batch: &RouterBatch,
    decision: &RouterDecision,
    now: i64,
) -> Result<()> {
    if decision.thread.is_none() {
        return Ok(());
    }
    let events = events_of(decision, batch)?;
    // A batch can carry a line for messages that already have one (a reply that
    // continues a Thread): do not invent an unused Thread for them.
    let nothing_to_assign = matches!(decision.thread, Some(ThreadChoice::New { .. }))
        && events.iter().all(|event| event.thread_id.is_some());
    if nothing_to_assign {
        return Ok(());
    }
    let thread = thread_for(database, batch, decision, &events, now).await?;
    for event in events {
        match event.thread_id.as_deref() {
            Some(existing) if existing == thread.id.as_str() => {}
            // Never move a message that already belongs to another line.
            Some(_) => continue,
            None => {
                if !database.set_trigger_thread(&event.id, &thread.id).await? {
                    continue;
                }
            }
        }
        for external_id in message_ref_ids(event) {
            database
                .set_message_ref_thread(&event.conversation_id, &external_id, &thread.id)
                .await?;
        }
    }
    Ok(())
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

/// Close an open Question with the person's original message. The body is
/// copied from the inbound Trigger, never from the Router's text; the Router
/// only decides which Question the event answers.
async fn answer_question(
    database: &Database,
    batch: &RouterBatch,
    decision: &RouterDecision,
    now: i64,
) -> Result<()> {
    let question_id = decision
        .question_id
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("answer_question decision needs a question_id"))?;
    let mut question = database.load_question(question_id).await?.ok_or_else(|| {
        anyhow::anyhow!("answer_question names question {question_id} which does not exist")
    })?;
    if question.scope != batch.scope {
        bail!(
            "answer_question question {} belongs to scope {}, not {}",
            question.id,
            question.scope,
            batch.scope
        );
    }
    if !question.is_open() {
        bail!(
            "question {} is already {}",
            question.id,
            question.status.as_str()
        );
    }
    let events = events_of(decision, batch)?;
    let mut texts = Vec::new();
    for event in &events {
        if event.conversation_id != question.conversation_id {
            bail!(
                "answer_question event {} belongs to conversation {}, not {}",
                event.id,
                event.conversation_id,
                question.conversation_id
            );
        }
        if let Some(text) = event.text.as_deref()
            && !text.trim().is_empty()
        {
            texts.push(text);
        }
    }
    if texts.is_empty() {
        bail!("answer_question events have no text");
    }
    let trigger_id = events
        .last()
        .map(|event| event.id.clone())
        .expect("events_of rejects an empty batch");
    let replies = match events.last() {
        Some(event) => {
            resolve_reply_blocks(database, &event.conversation_id, &event.replies()).await?
        }
        None => Vec::new(),
    };
    match question.ticket_id.clone() {
        Some(ticket_id) => {
            let input = TicketInput::answer(
                format!("answer:{}:{trigger_id}", question.id),
                &ticket_id,
                &question.id,
                &trigger_id,
                texts.join("\n"),
                now,
            )?
            .with_replies(replies);
            question.answer(&trigger_id, &input.id, now)?;
            database.answer_question(&question, &input).await?;
            database.ensure_ticket_assignment(&ticket_id, now).await?;
            crate::ticket::wake::wake_workers();
        }
        None => {
            // A Router clarification owns the original events. Answering it
            // only resolves ownership: put those events back in the batch and
            // let the Router attach/dispatch them, now with the answer visible.
            question.answer_router(&trigger_id, texts.join("\n"), now)?;
            database.answer_router_question(&question).await?;
            for event_id in &question.event_ids {
                database
                    .enqueue_router_event(&batch.scope, event_id, now)
                    .await?;
            }
            if let Err(error) = crate::ticket::delivery::deliver_event_ids(
                database,
                &batch.scope,
                &question.event_ids,
            )
            .await
            {
                warn!(
                    target: "ticket_router",
                    "could not deliver the router cards for an answered clarification: {error:#}"
                );
            }
            crate::ticket::wake::wake_router();
        }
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
        info!(
            target: "ticket_router",
            "skipping acknowledgement for non-human trigger {}",
            origin.id
        );
        return Ok(());
    }
    // A batch may carry events from more than one conversation. Each one gets
    // its own acknowledgement row; otherwise the first target silently wins.
    let mut targets: BTreeMap<&str, Option<&str>> = BTreeMap::new();
    for event in &events {
        targets
            .entry(event.conversation_id.as_str())
            .and_modify(|thread| {
                if thread.is_none() {
                    *thread = event.thread_id.as_deref();
                }
            })
            .or_insert(event.thread_id.as_deref());
    }
    for (conversation_id, thread_id) in targets {
        database
            .enqueue_ack(AckDraft {
                trigger_id: &origin.id,
                ticket_id,
                conversation_id,
                thread_id,
                text,
                now,
            })
            .await?;
    }
    Ok(())
}

#[derive(Debug)]
enum TextSend {
    Delivered {
        sent_id: String,
        sent_ref: String,
    },
    /// A retry will deliver it; the decision may be audited now.
    Queued,
    /// A previous attempt already delivered it; only the audit is missing.
    AlreadySent,
}

fn outbox_key(prefix: &str, scope: &str, ids: &[String], extra: &str, text: &str) -> String {
    let mut hasher = DefaultHasher::new();
    text.hash(&mut hasher);
    format!(
        "{prefix}:{scope}:{}:{extra}:{:x}",
        ids.join(","),
        hasher.finish()
    )
}

/// Translate the event the Router wants to quote into the platform handle the
/// channel addresses messages by. The model only ever names an event id.
///
/// A quote may name an event from this batch or an earlier message of a Ticket
/// the batch covers, so the reply can answer a message the Router is not
/// deciding about right now. Anything else is refused: the anchor has to be a
/// message in this conversation that some Ticket here already tracks.
async fn reply_key(
    database: &Database,
    batch: &RouterBatch,
    decision: &RouterDecision,
    conversation_id: &str,
) -> Result<Option<String>> {
    let Some(reply_to) = decision.reply_to.as_deref() else {
        return Ok(None);
    };
    let what = decision.action.as_str();
    if let Some(trigger) = batch.events.iter().find(|event| event.id == reply_to) {
        return Ok(message_ref_ids(trigger).into_iter().next());
    }
    let Some(trigger) = database.load_trigger(reply_to).await? else {
        bail!(
            "{what} decision names reply_to {reply_to} which is not in this batch or a stored message"
        );
    };
    if trigger.conversation_id != conversation_id {
        bail!(
            "{what} decision quotes {reply_to} from another conversation, so it cannot be attached to this reply"
        );
    }
    let tickets = batch_tickets(database, batch).await?;
    match database.ticket_of_trigger(reply_to).await? {
        None => bail!(
            "{what} decision quotes {reply_to}, which does not belong to a ticket in this batch"
        ),
        Some(ticket) if !tickets.contains(&ticket) => bail!(
            "{what} decision quotes {reply_to} from ticket {ticket}, which this batch does not cover"
        ),
        Some(_) => {}
    }
    let refs = message_ref_ids(&trigger);
    if refs.is_empty() {
        // The quote is lost, but a reply that says the right thing still
        // beats failing the whole decision over a missing handle.
        warn!("cannot quote {reply_to}: the stored message has no platform handle");
    }
    Ok(refs.into_iter().next())
}

/// Every Ticket this batch can talk about: the ones its events already belong
/// to, plus the ones its reports came from.
async fn batch_tickets(database: &Database, batch: &RouterBatch) -> Result<BTreeSet<String>> {
    let mut tickets = BTreeSet::new();
    for event in &batch.events {
        if let Some(ticket) = database.ticket_of_trigger(&event.id).await? {
            tickets.insert(ticket);
        }
    }
    for report in &batch.reports {
        tickets.insert(report.ticket_id.clone());
    }
    Ok(tickets)
}

/// Reserve the outbox row before touching the channel, then send only when this
/// call inserted it. The row stays until the decision audit commits, so a retry
/// after a failed audit sees `sent_at` and does not send again.
#[allow(clippy::too_many_arguments)]
async fn send_text_once(
    database: &Database,
    outbound: &dyn RouterOutbound,
    conversation_id: &str,
    thread_id: Option<&str>,
    reply_key: Option<&str>,
    text: &str,
    report_ids: &[String],
    question_ids: &[String],
    key: &str,
    now: i64,
) -> Result<TextSend> {
    let reserved = database
        .reserve_outbound(DeliveryDraft {
            conversation_id,
            thread_id,
            reply_key,
            kind: DeliveryKind::Text,
            text: Some(text),
            path: None,
            caption: None,
            report_ids,
            question_ids,
            idempotency_key: Some(key),
            attempts: 0,
            next_attempt_at: now,
            last_error: None,
            now,
        })
        .await?;
    let Some((row_id, inserted)) = reserved else {
        // An equivalent report delivery is already waiting.
        return Ok(TextSend::Queued);
    };
    if !inserted {
        if let Some(state) = database.outbound_by_key(key).await? {
            if state.dead_at.is_some() {
                bail!("outbound delivery {key} is already dead");
            }
            if state.sent_at.is_some() {
                return Ok(TextSend::AlreadySent);
            }
        }
        return Ok(TextSend::Queued);
    }

    match send_and_record_ref(
        database,
        outbound,
        conversation_id,
        text,
        thread_id,
        reply_key,
        now,
    )
    .await
    {
        Ok((sent_id, sent_ref)) => {
            database.mark_outbound_sent(row_id, now).await?;
            Ok(TextSend::Delivered { sent_id, sent_ref })
        }
        Err(error) if failure_kind(&error) != FailureKind::Fatal => {
            let delay = failure_kind(&error).backoff(1);
            database
                .mark_outbound_retry(row_id, &format!("{error:#}"), now + delay)
                .await?;
            Ok(TextSend::Queued)
        }
        Err(error) => {
            database
                .mark_outbound_dead(row_id, &format!("{error:#}"), now)
                .await?;
            Err(error)
        }
    }
}

async fn message(
    database: &Database,
    batch: &RouterBatch,
    decision: &RouterDecision,
    outbound: &dyn RouterOutbound,
    now: i64,
) -> Result<Option<String>> {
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
    let key = outbox_key(
        "message",
        &batch.scope,
        &decision.event_ids,
        &decision.report_ids.join(","),
        text,
    );

    if !decision.report_ids.is_empty() {
        let mut already_relayed = true;
        for report_id in &decision.report_ids {
            let report = database.load_report(report_id).await?.ok_or_else(|| {
                anyhow::anyhow!("message names report {report_id} which does not exist")
            })?;
            already_relayed &= report.relayed_at.is_some();
        }
        if already_relayed {
            // A previous attempt may have sent but failed to audit; returning
            // the key lets apply_decision delete that delivered row.
            if database
                .outbound_by_key(&key)
                .await?
                .is_some_and(|state| state.sent_at.is_some())
            {
                return Ok(Some(key));
            }
            return Ok(None);
        }
    }

    let mut question_ids = Vec::new();
    for report_id in &decision.report_ids {
        if let Some(question) = database.open_question_for_report(report_id).await? {
            question_ids.push(question.id);
        }
    }

    let reply = reply_key(database, batch, decision, &target.conversation_id).await?;

    // A sticker rides along with this reply, never on its own. Whether to send
    // one at all is the model's call; only the per-picture cooldown sits in the
    // pick. A bucket with nothing the channel can carry falls back to its emoji
    // at the end of the text, so the reply still says how it feels.
    let mut sent_text = text.to_string();
    let mut sticker: Option<String> = None;
    if let Some(emotion) = decision.sticker.as_deref() {
        match outbound
            .sticker_available(&target.conversation_id, emotion)
            .await
        {
            Ok(true) => sticker = Some(emotion.to_string()),
            Ok(false) => {
                if let Some(bucket) = Taxonomy::embedded().get(emotion) {
                    sent_text = format!("{sent_text} {}", bucket.emoji);
                }
            }
            Err(error) => {
                warn!(target: "outbound", "checking stickers for {emotion} failed: {error:#}");
            }
        }
    }

    match send_text_once(
        database,
        outbound,
        &target.conversation_id,
        target.thread_id.as_deref(),
        reply.as_deref(),
        &sent_text,
        &decision.report_ids,
        &question_ids,
        &key,
        now,
    )
    .await?
    {
        TextSend::Delivered { sent_id, sent_ref } => {
            for report_id in &decision.report_ids {
                let Some(report) = database.load_report(report_id).await? else {
                    bail!("message names report {report_id} which does not exist");
                };
                if report.relayed_at.is_none() {
                    database
                        .mark_report_relayed(report_id, &sent_id, now)
                        .await?;
                }
                if let Some(question) = database.open_question_for_report(report_id).await? {
                    database
                        .mark_question_asked(&question.id, &sent_ref)
                        .await?;
                }
            }
            if let Some(emotion) = sticker.as_deref() {
                // The words already landed; a sticker that cannot follow is
                // worth a log line, not a failed decision.
                match outbound
                    .send_sticker(&target.conversation_id, emotion)
                    .await
                {
                    Ok(Some(_sent)) => {}
                    Ok(None) => {}
                    Err(error) => {
                        warn!(target: "outbound", "sticker {emotion} did not go out with {sent_id}: {error:#}");
                    }
                }
            }
            Ok(Some(key))
        }
        TextSend::AlreadySent => Ok(Some(key)),
        TextSend::Queued => Ok(None),
    }
}

/// Ask the person which Thread/Ticket an unresolved input belongs to. The
/// original events move out of `router_pending` and are held by the Question;
/// answering it puts them back for a fresh ownership decision.
async fn clarify(
    database: &Database,
    batch: &RouterBatch,
    decision: &RouterDecision,
    outbound: &dyn RouterOutbound,
    now: i64,
) -> Result<Option<String>> {
    let text = decision
        .text
        .as_deref()
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| anyhow::anyhow!("clarify decision needs a question in text"))?;
    let target = database
        .plan_event_message(&batch.scope, &decision.event_ids)
        .await?;
    let first = decision
        .event_ids
        .first()
        .ok_or_else(|| anyhow::anyhow!("clarify decision needs at least one event"))?;
    let question_id = format!("q:clarify:{first}");
    if let Some(existing) = database.load_question(&question_id).await?
        && !existing.is_open()
    {
        bail!(
            "clarify question {} is already {}",
            existing.id,
            existing.status.as_str()
        );
    }
    let mut question = Question::router(
        &question_id,
        &batch.scope,
        &target.conversation_id,
        target.thread_id.clone(),
        text,
        now,
    )?;
    question.event_ids = decision.event_ids.clone();
    database.save_question(&question).await?;

    let key = outbox_key(
        "clarify",
        &batch.scope,
        &decision.event_ids,
        &question_id,
        text,
    );
    let question_ids = vec![question_id.clone()];
    let reply = reply_key(database, batch, decision, &target.conversation_id).await?;
    match send_text_once(
        database,
        outbound,
        &target.conversation_id,
        target.thread_id.as_deref(),
        reply.as_deref(),
        text,
        &[],
        &question_ids,
        &key,
        now,
    )
    .await?
    {
        TextSend::Delivered { sent_ref, .. } => {
            database
                .mark_question_asked(&question_id, &sent_ref)
                .await?;
            Ok(Some(key))
        }
        TextSend::AlreadySent => Ok(Some(key)),
        TextSend::Queued => Ok(None),
    }
}

async fn reply_ticket(
    database: &Database,
    batch: &RouterBatch,
    decision: &RouterDecision,
    outbound: &dyn RouterOutbound,
    now: i64,
) -> Result<Option<String>> {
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
    let key = outbox_key("reply", &batch.scope, &decision.event_ids, ticket_id, text);
    let reply = reply_key(database, batch, decision, &target.conversation_id).await?;
    match send_text_once(
        database,
        outbound,
        &target.conversation_id,
        target.thread_id.as_deref(),
        reply.as_deref(),
        text,
        &[],
        &[],
        &key,
        now,
    )
    .await?
    {
        TextSend::Delivered { .. } | TextSend::AlreadySent => Ok(Some(key)),
        TextSend::Queued => Ok(None),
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

/// How a file appears in a Thread: text only, never the path or bytes.
fn file_message_text(caption: Option<&str>) -> String {
    match caption.map(str::trim).filter(|caption| !caption.is_empty()) {
        Some(caption) => format!("[file] {caption}"),
        None => "[file]".to_string(),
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
    database
        .save_message_ref_and_thread_outbound(&reference, "file", &file_message_text(caption))
        .await?;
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
    Ok(send_and_record_ref(
        database,
        outbound,
        conversation_id,
        text,
        thread_id,
        None,
        now,
    )
    .await?
    .0)
}

/// Send text and return `(message id, platform reference id)`. The reference
/// is what a later reply names; QQ returns it separately from the passive
/// reply message id.
pub(crate) async fn send_and_record_ref(
    database: &Database,
    outbound: &dyn RouterOutbound,
    conversation_id: &str,
    text: &str,
    thread_id: Option<&str>,
    reply_key: Option<&str>,
    now: i64,
) -> Result<(String, String)> {
    let sent = outbound
        .send_reply(conversation_id, text, reply_key)
        .await?;
    let reference_id = sent.ref_key.clone().unwrap_or_else(|| sent.id.clone());
    let reference = outbound_ref(conversation_id, &reference_id, thread_id, now)?;
    database
        .save_message_ref_and_thread_outbound(&reference, "message", text)
        .await?;
    Ok((sent.id, reference_id))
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
        .ok_or_else(|| anyhow::anyhow!("{} decision needs a thread", decision.action.as_str()))?;
    match choice {
        ThreadChoice::Existing(thread_id) => {
            let thread = database.load_thread(thread_id).await?.ok_or_else(|| {
                anyhow::anyhow!(
                    "{} names thread {thread_id} which does not exist",
                    decision.action.as_str()
                )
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
                    "{} root {root_trigger_id} is not the selected event {}",
                    decision.action.as_str(),
                    root.id
                );
            }
            let conversation = database
                .load_conversation(&root.conversation_id)
                .await?
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "{} trigger {} names conversation {} which does not exist",
                        decision.action.as_str(),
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
    use crate::ticket::outbound::SentSticker;
    use crate::ticket::{
        Conversation, ConversationKind, MessageDirection, Question, Report, ReportState,
        TicketDraft, TicketInput, TicketInputKind, TicketKind, TicketService, TicketTargetDraft,
        TriggerDraft, TriggerKind,
    };

    struct FakeOutbound {
        sent: Mutex<Vec<(String, String)>>,
        error: Option<String>,
        /// The stickers that went out, as (conversation, emotion).
        stickers: Mutex<Vec<(String, String)>>,
        /// Whether the bucket has a sticker the channel can carry.
        sticker_ready: bool,
    }

    impl FakeOutbound {
        fn working() -> Self {
            Self {
                sent: Mutex::new(Vec::new()),
                error: None,
                stickers: Mutex::new(Vec::new()),
                sticker_ready: false,
            }
        }

        fn with_stickers() -> Self {
            Self {
                sent: Mutex::new(Vec::new()),
                error: None,
                stickers: Mutex::new(Vec::new()),
                sticker_ready: true,
            }
        }

        fn failing() -> Self {
            Self::failing_with("platform is down")
        }

        fn failing_with(error: &str) -> Self {
            Self {
                sent: Mutex::new(Vec::new()),
                error: Some(error.to_string()),
                stickers: Mutex::new(Vec::new()),
                sticker_ready: false,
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

        fn sticker_available<'a>(
            &'a self,
            _conversation_id: &'a str,
            _emotion: &'a str,
        ) -> crate::ticket::outbound::OutboundFuture<'a, Result<bool>> {
            Box::pin(async move { Ok(self.sticker_ready) })
        }

        fn send_sticker<'a>(
            &'a self,
            conversation_id: &'a str,
            emotion: &'a str,
        ) -> crate::ticket::outbound::OutboundFuture<'a, Result<Option<SentSticker>>> {
            Box::pin(async move {
                self.stickers
                    .lock()
                    .unwrap()
                    .push((conversation_id.to_string(), emotion.to_string()));
                Ok(Some(SentSticker {
                    message: SentMessage::new(format!("sticker-{emotion}")),
                    sticker_id: 1,
                }))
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
        ticket_from(db, id, "m1").await;
    }

    /// One conversation Ticket whose origin event is `origin`. Two Tickets can
    /// exist in the same chat, so a test can check which one owns a message.
    async fn ticket_from(db: &Database, id: &str, origin: &str) {
        let mut draft = TicketDraft::new(id, "Fix", TicketKind::Conversation, "chat:-100");
        draft.initial_thread_id = Some(format!("th-{id}"));
        draft.origin_trigger_id = Some(origin.to_string());
        let ticket = TicketService::create(
            draft,
            Mandate {
                id: format!("mandate:{id}"),
                ticket_id: id.to_string(),
                actor: "owner".to_string(),
                source: "telegram".to_string(),
                basis_trigger_id: Some(origin.to_string()),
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
    async fn an_ignore_can_put_the_event_on_a_new_line() {
        let db = seeded_database().await;
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"ignore","event_ids":["m1"],"thread":{"mode":"new"},"reason":"chatter"}]}"#,
        )
        .unwrap();
        let outcome = apply_decisions(&db, &batch(), &decisions, &FakeOutbound::working(), 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        let trigger = db.load_trigger("m1").await.unwrap().unwrap();
        let line = trigger
            .thread_id
            .expect("an ignored message still joins a line");
        let thread = db.load_thread(&line).await.unwrap().unwrap();
        assert_eq!(thread.root_trigger_id.as_deref(), Some("m1"));
        assert_eq!(thread.conversation_id, "conv:1");
    }

    #[tokio::test]
    async fn a_message_never_moves_an_event_off_its_line() {
        let db = seeded_database().await;
        let conversation = db.load_conversation("conv:1").await.unwrap().unwrap();
        let line =
            crate::ticket::Thread::reply_chain("th-old", &conversation, "telegram", "m2", 10)
                .unwrap();
        db.save_thread(&line).await.unwrap();
        db.set_trigger_thread("m1", "th-old").await.unwrap();
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"thread":{"mode":"new"},"text":"ok"}]}"#,
        )
        .unwrap();
        // The batch carries the line the message already has, as the Router sees it.
        let mut event = trigger("m1");
        event.thread_id = Some("th-old".to_string());
        let batch = RouterBatch {
            scope: "chat:-100".to_string(),
            events: vec![event],
            reports: vec![],
        };
        let outcome = apply_decisions(&db, &batch, &decisions, &FakeOutbound::working(), 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        let trigger = db.load_trigger("m1").await.unwrap().unwrap();
        assert_eq!(trigger.thread_id.as_deref(), Some("th-old"));
        assert!(
            db.load_thread(&crate::ticket::reply_chain_id("m1"))
                .await
                .unwrap()
                .is_none(),
            "a message must not invent a line the event does not need"
        );
    }

    #[tokio::test]
    async fn answer_question_closes_the_question_and_writes_the_users_text() {
        let db = seeded_database().await;
        ticket(&db, "t1").await;
        let question = Question::worker(
            "q1",
            "chat:-100",
            "conv:1",
            None,
            "t1",
            "a1",
            "r1",
            "which one?",
            10,
        )
        .unwrap();
        db.save_question(&question).await.unwrap();
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"answer_question","question_id":"q1","event_ids":["m1"]}]}"#,
        )
        .unwrap();
        let outcome = apply_decisions(&db, &batch(), &decisions, &FakeOutbound::working(), 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        assert!(outcome.is_complete());

        let answered = db.load_question("q1").await.unwrap().unwrap();
        assert_eq!(answered.status, crate::ticket::QuestionStatus::Answered);
        assert_eq!(answered.answer_trigger_id.as_deref(), Some("m1"));
        let input = db
            .load_ticket_input("answer:q1:m1")
            .await
            .unwrap()
            .expect("the answer must be a TicketInput");
        assert_eq!(input.kind, TicketInputKind::Answer);
        assert_eq!(input.question_id.as_deref(), Some("q1"));
        assert_eq!(input.body, "body m1");
        assert_eq!(answered.answer_input_id.as_deref(), Some(input.id.as_str()));
    }

    #[tokio::test]
    async fn clarify_holds_the_events_until_the_answer_puts_them_back() {
        let db = seeded_database().await;
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"clarify","event_ids":["m1"],"text":"t78 or t81?"}]}"#,
        )
        .unwrap();
        let outcome = apply_decisions(&db, &batch(), &decisions, &FakeOutbound::working(), 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        assert!(outcome.is_complete());

        let question = db
            .load_question("q:clarify:m1")
            .await
            .unwrap()
            .expect("clarify must create a Question");
        assert_eq!(question.status, crate::ticket::QuestionStatus::Open);
        assert_eq!(question.source, crate::ticket::QuestionSource::Router);
        assert_eq!(question.event_ids, vec!["m1".to_string()]);
        assert_eq!(question.asked_message_ref.as_deref(), Some("sent-conv:1"));
        assert!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .is_empty(),
            "the held event must leave the pending batch"
        );

        let answer = DecisionSet::parse(
            r#"{"decisions":[{"action":"answer_question","question_id":"q:clarify:m1","event_ids":["m2"]}]}"#,
        )
        .unwrap();
        let answer_batch = RouterBatch {
            scope: "chat:-100".to_string(),
            events: vec![trigger("m2")],
            reports: vec![],
        };
        let outcome = apply_decisions(&db, &answer_batch, &answer, &FakeOutbound::working(), 40)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        assert!(outcome.is_complete());

        let answered = db.load_question("q:clarify:m1").await.unwrap().unwrap();
        assert_eq!(answered.status, crate::ticket::QuestionStatus::Answered);
        assert_eq!(answered.answer_text.as_deref(), Some("body m2"));
        assert_eq!(answered.answer_trigger_id.as_deref(), Some("m2"));
        assert!(answered.answer_input_id.is_none());
        let pending = db.pending_router_batch("chat:-100", 10).await.unwrap();
        assert_eq!(pending.events.len(), 1);
        assert_eq!(pending.events[0].id, "m1");
    }

    #[tokio::test]
    async fn a_message_records_the_question_it_asks() {
        let db = seeded_database().await;
        ticket(&db, "t1").await;
        let assignment = db
            .ensure_ticket_assignment("t1", 10)
            .await
            .unwrap()
            .expect("an open ticket gets an assignment");
        let mut report = Report::new(
            "r1",
            "t1",
            assignment.id.clone(),
            ReportState::Waiting,
            "need a choice",
            10,
        );
        report.question = Some("which one?".to_string());
        db.save_report(&report).await.unwrap();
        let question = Question::worker(
            "q:r1",
            "chat:-100",
            "conv:1",
            None,
            "t1",
            assignment.id,
            "r1",
            "which one?",
            10,
        )
        .unwrap();
        db.save_question(&question).await.unwrap();
        let batch = RouterBatch {
            scope: "chat:-100".to_string(),
            events: vec![],
            reports: vec![report],
        };
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","report_ids":["r1"],"text":"which one?"}]}"#,
        )
        .unwrap();
        let outcome = apply_decisions(&db, &batch, &decisions, &FakeOutbound::working(), 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        let answered = db.load_question("q:r1").await.unwrap().unwrap();
        assert_eq!(answered.asked_message_ref.as_deref(), Some("sent-conv:1"));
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

    struct AnchoringOutbound {
        anchors: Mutex<Vec<Option<String>>>,
    }

    impl RouterOutbound for AnchoringOutbound {
        fn send<'a>(
            &'a self,
            _conversation_id: &'a str,
            _text: &'a str,
        ) -> crate::ticket::outbound::OutboundFuture<'a, Result<SentMessage>> {
            Box::pin(async { anyhow::bail!("the test always answers with an anchor") })
        }

        fn send_reply<'a>(
            &'a self,
            _conversation_id: &'a str,
            _text: &'a str,
            reply_key: Option<&'a str>,
        ) -> crate::ticket::outbound::OutboundFuture<'a, Result<SentMessage>> {
            Box::pin(async move {
                self.anchors
                    .lock()
                    .unwrap()
                    .push(reply_key.map(str::to_owned));
                Ok(SentMessage::new("robot-9"))
            })
        }
    }

    #[tokio::test]
    async fn a_message_quotes_the_platform_message_behind_the_event() {
        let db = seeded_database().await;
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let mut event = trigger("m1");
        event.meta = serde_json::json!({"message_id": "77", "event_id": 7});
        let batch = RouterBatch {
            scope: "chat:-100".to_string(),
            events: vec![event],
            reports: vec![],
        };
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"hello","reply_to":"m1"}]}"#,
        )
        .unwrap();
        let outbound = AnchoringOutbound {
            anchors: Mutex::new(Vec::new()),
        };
        let outcome = apply_decisions(&db, &batch, &decisions, &outbound, 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        assert_eq!(
            outbound.anchors.lock().unwrap().as_slice(),
            &[Some("77".to_string())],
            "the anchor is the platform message id, never the internal event id"
        );
    }

    #[tokio::test]
    async fn a_message_without_reply_to_sends_no_anchor() {
        let db = seeded_database().await;
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"hello"}]}"#,
        )
        .unwrap();
        let outbound = AnchoringOutbound {
            anchors: Mutex::new(Vec::new()),
        };
        apply_decisions(&db, &batch(), &decisions, &outbound, 30)
            .await
            .unwrap();
        assert_eq!(
            outbound.anchors.lock().unwrap().as_slice(),
            &[None],
            "a plain reply must not look like a quote"
        );
    }

    #[tokio::test]
    async fn a_sticker_rides_after_the_reply_when_the_bucket_has_one() {
        let db = seeded_database().await;
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"好耶","sticker":"celebrate"}]}"#,
        )
        .unwrap();
        let outbound = FakeOutbound::with_stickers();
        let outcome = apply_decisions(&db, &batch(), &decisions, &outbound, 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        assert_eq!(
            outbound.sent.lock().unwrap().as_slice(),
            &[("conv:1".to_string(), "好耶".to_string())],
            "the words go out as written when a sticker can follow"
        );
        assert_eq!(
            outbound.stickers.lock().unwrap().as_slice(),
            &[("conv:1".to_string(), "celebrate".to_string())],
            "the sticker follows the reply, never the other way round"
        );
    }

    #[tokio::test]
    async fn a_bucket_with_nothing_to_send_leaves_its_emoji_in_the_text() {
        let db = seeded_database().await;
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"好耶","sticker":"celebrate"}]}"#,
        )
        .unwrap();
        let outbound = FakeOutbound::working();
        let outcome = apply_decisions(&db, &batch(), &decisions, &outbound, 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        assert_eq!(
            outbound.sent.lock().unwrap().as_slice(),
            &[("conv:1".to_string(), "好耶 🎉".to_string())],
            "an empty bucket degrades to its emoji, not to silence"
        );
        assert!(outbound.stickers.lock().unwrap().is_empty());
    }

    async fn anchored(decisions: &str) -> (AppliedBatch, Vec<Option<String>>) {
        let db = seeded_database().await;
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let decisions = DecisionSet::parse(decisions).unwrap();
        let outbound = AnchoringOutbound {
            anchors: Mutex::new(Vec::new()),
        };
        let outcome = apply_decisions(&db, &batch(), &decisions, &outbound, 30)
            .await
            .unwrap();
        let anchors = outbound.anchors.lock().unwrap().clone();
        (outcome, anchors)
    }

    #[tokio::test]
    async fn a_reply_quotes_an_earlier_message_of_the_ticket() {
        let db = seeded_database().await;
        ticket(&db, "t1").await;
        let mut earlier = trigger("m2");
        earlier.meta = serde_json::json!({"message_id": "88"});
        db.save_trigger(&earlier).await.unwrap();
        db.save_ticket_input(
            &TicketInput::trigger("i-m2", "t1", "m2", "f-m2", "body m2", 20).unwrap(),
        )
        .await
        .unwrap();
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"about that","reply_to":"m2"}]}"#,
        )
        .unwrap();
        let outbound = AnchoringOutbound {
            anchors: Mutex::new(Vec::new()),
        };
        let outcome = apply_decisions(&db, &batch(), &decisions, &outbound, 30)
            .await
            .unwrap();
        assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
        assert_eq!(
            outbound.anchors.lock().unwrap().as_slice(),
            &[Some("88".to_string())],
            "the ticket can quote an earlier message it already tracks"
        );
    }

    #[tokio::test]
    async fn a_reply_cannot_quote_a_message_no_ticket_tracks() {
        let (outcome, anchors) = anchored(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"hello","reply_to":"m2"}]}"#,
        )
        .await;
        assert!(anchors.is_empty());
        assert_eq!(outcome.applied, 0);
        assert_eq!(
            outcome.failures[0].error,
            "message decision quotes m2, which does not belong to a ticket in this batch"
        );
    }

    #[tokio::test]
    async fn a_reply_cannot_quote_a_message_from_another_chat() {
        let db = seeded_database().await;
        db.save_conversation(
            &Conversation::new(
                "conv:2",
                "telegram",
                "bot",
                "-200",
                ConversationKind::Group,
                "chat:-200",
                1,
            )
            .unwrap(),
        )
        .await
        .unwrap();
        let mut elsewhere = trigger("m3");
        elsewhere.conversation_id = "conv:2".to_string();
        db.save_trigger(&elsewhere).await.unwrap();
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"hello","reply_to":"m3"}]}"#,
        )
        .unwrap();
        let outbound = AnchoringOutbound {
            anchors: Mutex::new(Vec::new()),
        };
        let outcome = apply_decisions(&db, &batch(), &decisions, &outbound, 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 0);
        assert_eq!(
            outcome.failures[0].error,
            "message decision quotes m3 from another conversation, so it cannot be attached to this reply"
        );
    }

    #[tokio::test]
    async fn a_reply_cannot_quote_a_message_of_another_ticket() {
        let db = seeded_database().await;
        ticket(&db, "t1").await;
        ticket_from(&db, "t2", "m2").await;
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"hello","reply_to":"m2"}]}"#,
        )
        .unwrap();
        let outbound = AnchoringOutbound {
            anchors: Mutex::new(Vec::new()),
        };
        let outcome = apply_decisions(&db, &batch(), &decisions, &outbound, 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 0);
        assert_eq!(
            outcome.failures[0].error,
            "message decision quotes m2 from ticket t2, which this batch does not cover"
        );
    }

    #[tokio::test]
    async fn a_keyed_send_is_delivered_once_before_its_audit_commits() {
        let db = seeded_database().await;
        let outbound = FakeOutbound::working();
        let key = "message:test";
        let first = send_text_once(
            &db,
            &outbound,
            "conv:1",
            None,
            None,
            "hello",
            &[],
            &[],
            key,
            30,
        )
        .await
        .unwrap();
        assert!(matches!(first, TextSend::Delivered { .. }));
        let second = send_text_once(
            &db,
            &outbound,
            "conv:1",
            None,
            None,
            "hello",
            &[],
            &[],
            key,
            31,
        )
        .await
        .unwrap();
        assert!(
            matches!(second, TextSend::AlreadySent),
            "second was {second:?}"
        );
        assert_eq!(outbound.sent.lock().unwrap().len(), 1);
        assert_eq!(
            db.outbound_by_key(key).await.unwrap().unwrap().sent_at,
            Some(30)
        );
        assert_eq!(db.finish_outbound(key).await.unwrap(), 1);
        assert!(db.outbound_by_key(key).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_delivered_message_is_not_sent_again_when_the_decision_is_retried() {
        use crate::database::outbound_outbox::{DeliveryDraft, DeliveryKind};

        let db = seeded_database().await;
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        let text = "hello";
        let key = outbox_key("message", "chat:-100", &["m1".to_string()], "", text);
        let (row_id, inserted) = db
            .reserve_outbound(DeliveryDraft {
                conversation_id: "conv:1",
                thread_id: None,
                reply_key: None,
                kind: DeliveryKind::Text,
                text: Some(text),
                path: None,
                caption: None,
                report_ids: &[],
                question_ids: &[],
                idempotency_key: Some(&key),
                attempts: 0,
                next_attempt_at: 20,
                last_error: None,
                now: 20,
            })
            .await
            .unwrap()
            .unwrap();
        assert!(inserted);
        db.mark_outbound_sent(row_id, 20).await.unwrap();

        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"message","event_ids":["m1"],"text":"hello"}]}"#,
        )
        .unwrap();
        let outbound = FakeOutbound::working();
        let outcome = apply_decisions(&db, &batch(), &decisions, &outbound, 30)
            .await
            .unwrap();
        assert_eq!(outcome.applied, 1);
        assert!(outcome.failures.is_empty());
        assert!(outbound.sent.lock().unwrap().is_empty());
        let leftover = db.outbound_by_key(&key).await.unwrap();
        assert!(leftover.is_none(), "leftover was {leftover:?}");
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
    async fn an_attach_moves_every_ref_of_a_burst() {
        let db = seeded_database().await;
        ticket(&db, "t1").await;
        let thread =
            crate::ticket::Thread::reply_chain("th-9", &conversation("conv:1"), "qq", "m1", 10)
                .unwrap();
        db.save_thread(&thread).await.unwrap();
        for id in ["REFIDX_1", "REFIDX_2"] {
            db.save_message_ref(
                &crate::ticket::MessageRef::new(
                    "conv:1",
                    id,
                    crate::ticket::MessageDirection::Inbound,
                    10,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        }
        let mut trigger = trigger("m1");
        trigger.meta = serde_json::json!({
            "message_ids": ["m1", "m2"],
            "platform_refs": ["REFIDX_1", "REFIDX_2"],
        });
        db.save_trigger(&trigger).await.unwrap();
        db.attach_trigger("t1", "th-9", "i1", "m1", "f1", "body", 30)
            .await
            .unwrap();

        for id in ["REFIDX_1", "REFIDX_2"] {
            let reference = db.lookup_message_ref("conv:1", id).await.unwrap().unwrap();
            assert_eq!(
                reference.thread_id.as_deref(),
                Some("th-9"),
                "a reply to {id} must resolve onto the attached line"
            );
        }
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
