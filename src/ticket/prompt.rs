//! Rendering one Router batch into the model-facing text.
//!
//! The prompt carries the exact event and report ids, the Thread each event
//! already belongs to, and the open Tickets in the scope. The Router may only
//! name ids that appear here; coverage is checked again before any decision is
//! applied.

use std::collections::HashMap;

use crate::ticket::{
    AmbientThread, ConversationContext, EventRelations, Question, QuestionSource, RouterBatch,
    SubscriptionMode, Ticket, TriggerKind,
};

/// How much of one message body the Router sees. A longer body is still
/// stored; the Router can read the Ticket or ask for the rest later.
const MAX_TEXT: usize = 4_000;

/// Observable history is a summary, not the transcript. The Router can call
/// `read_thread` for the full body when a reference is genuinely ambiguous.
const MAX_CONTEXT_TEXT: usize = 240;

/// Cap the whole observable section, not each Conversation: a busy batch may
/// touch many conversations and the budget must not grow with their count.
const MAX_CONTEXT_CHARS: usize = 8_000;

/// The file paths a Report carries in its `meta` JSON. The Router must see
/// them to attach the files with `message(files=[...])`; a path it never sees
/// can never reach the user.
fn report_refs(report: &crate::ticket::Report) -> Vec<String> {
    report.refs()
}

/// How the Router should read the event's intent. `explicit` means the sender
/// addressed the bot; `in_thread` is a reply inside a known Ticket chain;
/// `ambient` is an unaddressed group message admitted by a soft or explicit
/// `unaddressed` waiver (the default policy never admits one); `notify` is a
/// scheduled reminder or cron result; `service` is a bot/service post.
fn event_mode(event: &crate::ticket::Trigger) -> &'static str {
    if event.kind == TriggerKind::Notify {
        "notify"
    } else if !event.human {
        "service"
    } else if event.addressed {
        "explicit"
    } else if event.thread_id.is_some() && (event.reply_to.is_some() || event.quote_of.is_some()) {
        "in_thread"
    } else {
        "ambient"
    }
}

fn event_next_action(event: &crate::ticket::Trigger) -> &'static str {
    if event.kind == TriggerKind::Notify {
        "message the user; do not attach or dispatch"
    } else if !event.human {
        "context only; do not reply"
    } else if event.addressed {
        "message or dispatch; attach if an open Ticket already owns this Thread"
    } else if event.thread_id.is_some() && (event.reply_to.is_some() || event.quote_of.is_some()) {
        "attach; message only if no Ticket owns it"
    } else {
        "message if it is for you; attach if it continues a thread; otherwise ignore"
    }
}

fn short_title(title: &str) -> String {
    let mut out: String = title.chars().take(60).collect();
    if title.chars().count() > 60 {
        out.push('…');
    }
    out
}

fn render_event_relations(out: &mut String, relations: &EventRelations) {
    if !relations.related.is_empty() {
        out.push_str("  related_tickets: ");
        out.push_str(&relations.related.len().to_string());
        out.push('\n');
        for brief in relations.related.iter().take(3) {
            out.push_str("    - ");
            out.push_str(&brief.id);
            out.push_str(" [");
            out.push_str(&brief.state);
            out.push(']');
            if let Some(assignment) = &brief.assignment {
                out.push_str(" assignment=");
                out.push_str(assignment);
            }
            if let Some(report) = &brief.last_report {
                out.push_str(" report=");
                out.push_str(report);
            }
            out.push_str(" title=\"");
            out.push_str(&short_title(&brief.title));
            out.push_str("\"\n");
        }
    }
    if !relations.referenced.is_empty() {
        out.push_str("  referenced_tickets: ");
        out.push_str(&relations.referenced.len().to_string());
        out.push('\n');
        for brief in relations.referenced.iter().take(3) {
            out.push_str("    - ");
            out.push_str(&brief.id);
            out.push_str(" [");
            out.push_str(&brief.state);
            out.push_str("] title=\"");
            out.push_str(&short_title(&brief.title));
            out.push_str("\"\n");
        }
    }
    if !relations.delivered_to.is_empty() {
        out.push_str("  delivered_to: ");
        out.push_str(&relations.delivered_to.len().to_string());
        out.push('\n');
        for delivered in relations.delivered_to.iter().take(3) {
            out.push_str("    - ");
            out.push_str(&delivered.ticket_id);
            out.push_str(" title=\"");
            out.push_str(&short_title(&delivered.title));
            out.push_str(if delivered.delivered_at.is_some() {
                "\" delivered=yes"
            } else {
                "\" delivered=no"
            });
            out.push_str(if delivered.read_at.is_some() {
                " read=yes\n"
            } else {
                " read=no\n"
            });
        }
    }
    if !relations.handed_back.is_empty() {
        out.push_str("  handed_back: ");
        out.push_str(&relations.handed_back.len().to_string());
        out.push('\n');
        for handed in relations.handed_back.iter().take(3) {
            out.push_str("    - ");
            out.push_str(&handed.ticket_id);
            out.push_str(" [");
            out.push_str(&handed.state);
            out.push_str("] title=\"");
            out.push_str(&short_title(&handed.title));
            out.push_str("\"\n");
        }
    }
}

pub fn render_router_batch(batch: &RouterBatch, open: &[Ticket]) -> String {
    render_router_batch_with_context(batch, open, &[])
}

pub fn render_router_batch_with_context(
    batch: &RouterBatch,
    open: &[Ticket],
    contexts: &[ConversationContext],
) -> String {
    render_router_batch_with_context_and_cards(batch, open, &[], contexts, &HashMap::new())
}

/// Render one Router batch. `open` are the scope's unfinished Tickets;
/// `ended` are the recently ended conversation Tickets of the same scope,
/// listed separately so the Router can attach a follow-up to finished work
/// (which resumes it) instead of dispatching a duplicate.
pub fn render_router_batch_with_context_and_cards(
    batch: &RouterBatch,
    open: &[Ticket],
    ended: &[Ticket],
    contexts: &[ConversationContext],
    cards: &HashMap<String, EventRelations>,
) -> String {
    render_router_batch_full(batch, open, ended, contexts, cards, &[], &[])
}

/// Like `render_router_batch_with_context_and_cards`, plus the scope's open
/// Questions so the Router can answer a person's reply to a Worker question.
pub fn render_router_batch_full(
    batch: &RouterBatch,
    open: &[Ticket],
    ended: &[Ticket],
    contexts: &[ConversationContext],
    cards: &HashMap<String, EventRelations>,
    questions: &[Question],
    answered: &[Question],
) -> String {
    render_router_batch_with_scope(
        batch,
        &RouterBoard {
            open,
            ended,
            contexts,
            cards,
            questions,
            answered,
            ambient: &[],
        },
        &ScopeContext::default(),
    )
}

/// The scope's standing board as one argument: the Tickets, Questions and
/// Conversation context around a batch. Grouped so a renderer keeps one
/// argument per concept as the board gains sections.
#[derive(Debug, Clone, Copy)]
pub struct RouterBoard<'a> {
    pub open: &'a [Ticket],
    pub ended: &'a [Ticket],
    pub contexts: &'a [ConversationContext],
    pub cards: &'a HashMap<String, EventRelations>,
    pub questions: &'a [Question],
    pub answered: &'a [Question],
    /// Lines of chatter no Ticket watches, newest first.
    pub ambient: &'a [AmbientThread],
}

/// Scope-wide blocks that head a Router prompt: the folded memory of earlier
/// conversation and what is known about the people in this batch.
///
/// Like `[observable]` these are background — no decision is expected for them —
/// and every line is a handle back to the full record, never the record itself.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ScopeContext {
    pub memory: Option<String>,
    pub people: Option<String>,
}

/// Like `render_router_batch_full`, with the scope's `[memory]` and `[people]`
/// blocks ahead of `[events]`, so the Router reads who is talking and what it
/// already knows before the batch itself.
pub fn render_router_batch_with_scope(
    batch: &RouterBatch,
    board: &RouterBoard<'_>,
    scope: &ScopeContext,
) -> String {
    let open = board.open;
    let ended = board.ended;
    let contexts = board.contexts;
    let cards = board.cards;
    let questions = board.questions;
    let answered = board.answered;
    let ambient = board.ambient;

    let mut out = String::new();
    out.push_str("scope: ");
    out.push_str(&batch.scope);
    out.push('\n');
    for block in [scope.memory.as_deref(), scope.people.as_deref()]
        .into_iter()
        .flatten()
    {
        if block.trim().is_empty() {
            continue;
        }
        out.push('\n');
        out.push_str(block.trim_end());
        out.push('\n');
    }

    out.push_str("\n[events]\n");
    if batch.events.is_empty() {
        out.push_str("(none)\n");
    }
    for event in &batch.events {
        out.push_str("- event_id: ");
        out.push_str(&event.id);
        out.push('\n');
        out.push_str("  conversation_id: ");
        out.push_str(&event.conversation_id);
        out.push('\n');
        out.push_str("  source: ");
        out.push_str(&event.source);
        out.push_str("  kind: ");
        out.push_str(event.kind.as_str());
        out.push_str("  human: ");
        out.push_str(if event.human { "true" } else { "false" });
        out.push_str("  addressed: ");
        out.push_str(if event.addressed { "true" } else { "false" });
        out.push_str("  mode: ");
        out.push_str(event_mode(event));
        out.push('\n');
        out.push_str("  actor: ");
        out.push_str(event.actor_id.as_deref().unwrap_or("(unknown)"));
        out.push_str("  at: ");
        out.push_str(&event.at.to_string());
        out.push('\n');
        if let Some(thread) = &event.thread_id {
            out.push_str("  thread_id: ");
            out.push_str(thread);
            out.push('\n');
            let candidates: Vec<&Ticket> =
                open.iter()
                    .filter(|ticket| {
                        ticket.subscriptions.iter().any(|sub| {
                            sub.mode == SubscriptionMode::Member && sub.thread_id == *thread
                        })
                    })
                    .collect();
            if !candidates.is_empty() {
                out.push_str("  candidate_tickets: ");
                out.push_str(
                    &candidates
                        .iter()
                        .map(|ticket| ticket.id.as_str())
                        .collect::<Vec<_>>()
                        .join(", "),
                );
                out.push('\n');
            }
        } else {
            out.push_str("  thread_id: (unresolved)\n");
        }
        if let Some(reply_to) = &event.reply_to {
            out.push_str("  reply_to: ");
            out.push_str(reply_to);
            out.push('\n');
        }
        if let Some(quote_of) = &event.quote_of {
            out.push_str("  quote_of: ");
            out.push_str(quote_of);
            out.push('\n');
        }
        out.push_str("  next_action: ");
        out.push_str(event_next_action(event));
        out.push('\n');
        if let Some(relations) = cards.get(&event.id) {
            render_event_relations(&mut out, relations);
        }
        out.push_str("  text: ");
        out.push_str(&quote(event.text.as_deref().unwrap_or("")));
        out.push('\n');
    }

    out.push_str("\n[observable]\n");
    if contexts.is_empty() {
        out.push_str("(none)\n");
    }
    let mut remaining = MAX_CONTEXT_CHARS;
    for context in contexts {
        out.push_str("- conversation_id: ");
        out.push_str(&context.conversation_id);
        out.push('\n');
        if context.turns.is_empty() {
            out.push_str("  (no earlier messages)\n");
            continue;
        }
        for turn in &context.turns {
            if remaining == 0 {
                out.push_str("  … (observable budget exhausted; use read_thread or read_ticket)\n");
                break;
            }
            let limit = MAX_CONTEXT_TEXT.min(remaining);
            out.push_str("  [");
            out.push_str(turn.role.as_str());
            out.push_str("] at ");
            out.push_str(&turn.at.to_string());
            if let Some(thread) = &turn.thread_id {
                out.push_str(" thread=");
                out.push_str(thread);
            }
            out.push_str(": ");
            out.push_str(&quote_with_limit(&turn.text, limit));
            out.push('\n');
            remaining = remaining.saturating_sub(turn.text.chars().count().min(limit));
            if let Some(thread) = &turn.thread_id {
                out.push_str("    read: read_thread(\"");
                out.push_str(thread);
                out.push_str("\")\n");
            }
        }
        if remaining == 0 {
            break;
        }
    }
    out.push_str("(Observable is a summary for references and follow-ups; it is not a batch item and gets no decision. Read more only when needed.)\n");

    out.push_str("\n[ambient threads]\n");
    if ambient.is_empty() {
        out.push_str("(none)\n");
    }
    for thread in ambient {
        out.push_str("- thread_id: ");
        out.push_str(&thread.id);
        out.push_str("  conversation_id: ");
        out.push_str(&thread.conversation_id);
        out.push_str("  messages: ");
        out.push_str(&thread.messages.to_string());
        out.push_str("  last_at: ");
        out.push_str(&thread.last_at.to_string());
        out.push('\n');
        if let Some(text) = &thread.last_text {
            out.push_str("  last_text: ");
            out.push_str(&quote_with_limit(text, MAX_CONTEXT_TEXT));
            out.push('\n');
        }
        out.push_str("  read: read_thread(\"");
        out.push_str(&thread.id);
        out.push_str("\")\n");
    }
    out.push_str("(Ambient Threads are lines of chatter no Ticket watches: a message that continues one takes thread {\"mode\":\"existing\",\"thread_id\":...}, a message that starts a new line takes {\"mode\":\"new\"}. Do not read one unless the batch depends on it.)\n");

    out.push_str("\n[reports]\n");
    if batch.reports.is_empty() {
        out.push_str("(none)\n");
    }
    for report in &batch.reports {
        out.push_str("- report_id: ");
        out.push_str(&report.id);
        out.push('\n');
        out.push_str("  ticket_id: ");
        out.push_str(&report.ticket_id);
        out.push_str("  assignment_id: ");
        out.push_str(&report.assignment_id);
        out.push('\n');
        out.push_str("  state: ");
        out.push_str(report.state.as_str());
        out.push_str("  at: ");
        out.push_str(&report.at.to_string());
        out.push('\n');
        if let Some(worker_reply) = report.worker_reply() {
            out.push_str("  worker_reply: ");
            out.push_str(&worker_reply);
            out.push('\n');
        }
        if let Some(trigger) = &report.trigger_id {
            out.push_str("  trigger_id: ");
            out.push_str(trigger);
            out.push('\n');
        }
        out.push_str("  summary: ");
        out.push_str(&quote(&report.summary));
        out.push('\n');
        let refs = report_refs(report);
        if !refs.is_empty() {
            out.push_str("  refs: ");
            out.push_str(&refs.join(", "));
            out.push('\n');
        }
        if let Some(question) = &report.question {
            out.push_str("  question_id: q:");
            out.push_str(&report.id);
            out.push('\n');
            out.push_str("  question: ");
            out.push_str(&quote(question));
            out.push('\n');
        }
        if let Some(answers) = &report.answers {
            out.push_str("  answers: ");
            out.push_str(&quote(answers));
            out.push('\n');
        }
    }

    out.push_str("\n[open questions]\n");
    if questions.is_empty() {
        out.push_str("(none)\n");
    }
    for question in questions {
        out.push_str("- question_id: ");
        out.push_str(&question.id);
        out.push_str("  source: ");
        out.push_str(question.source.as_str());
        out.push('\n');
        if let Some(ticket) = &question.ticket_id {
            out.push_str("  ticket_id: ");
            out.push_str(ticket);
            out.push('\n');
        }
        if let Some(assignment) = &question.assignment_id {
            out.push_str("  assignment_id: ");
            out.push_str(assignment);
            out.push('\n');
        }
        if let Some(report) = &question.report_id {
            out.push_str("  report_id: ");
            out.push_str(report);
            out.push('\n');
        }
        if let Some(asked) = &question.asked_message_ref {
            out.push_str("  asked_message_ref: ");
            out.push_str(asked);
            out.push('\n');
        }
        out.push_str("  text: ");
        out.push_str(&quote(&question.text));
        out.push('\n');
    }

    out.push_str("\n[answered questions]\n");
    let mut any_answered = false;
    for question in answered
        .iter()
        .filter(|question| question.source == QuestionSource::Router)
    {
        let Some(answer) = &question.answer_text else {
            continue;
        };
        any_answered = true;
        out.push_str("- question_id: ");
        out.push_str(&question.id);
        out.push_str("  conversation_id: ");
        out.push_str(&question.conversation_id);
        out.push('\n');
        out.push_str("  question: ");
        out.push_str(&quote(&question.text));
        out.push('\n');
        out.push_str("  answer: ");
        out.push_str(&quote(answer));
        out.push('\n');
        out.push_str(
            "  note: the original events are back in this batch; attach or dispatch them now.\n",
        );
    }
    if !any_answered {
        out.push_str("(none)\n");
    }

    out.push_str("\n[open tickets]\n");
    if open.is_empty() {
        out.push_str("(none)\n");
    }
    for ticket in open {
        out.push_str("- ticket_id: ");
        out.push_str(&ticket.id);
        out.push_str("  kind: ");
        out.push_str(ticket.kind.as_str());
        out.push_str("  title: ");
        out.push_str(&quote(&ticket.title));
        out.push('\n');
        if let Some(thread) = &ticket.origin_thread_id {
            out.push_str("  origin_thread_id: ");
            out.push_str(thread);
            out.push('\n');
        }
        let threads: Vec<&str> = ticket
            .subscriptions
            .iter()
            .filter(|sub| sub.mode == crate::ticket::SubscriptionMode::Member)
            .map(|sub| sub.thread_id.as_str())
            .collect();
        if !threads.is_empty() {
            out.push_str("  member_threads: ");
            out.push_str(&threads.join(", "));
            out.push('\n');
        }
    }
    out.push_str("\n[ended tickets]\n");
    if ended.is_empty() {
        out.push_str("(none)\n");
    }
    for ticket in ended {
        out.push_str("- ticket_id: ");
        out.push_str(&ticket.id);
        out.push_str("  kind: ");
        out.push_str(ticket.kind.as_str());
        out.push_str("  title: ");
        out.push_str(&quote(&ticket.title));
        out.push('\n');
        if let Some(end) = &ticket.ended {
            out.push_str("  ended: ");
            out.push_str(end.outcome.as_str());
            out.push_str(" at ");
            out.push_str(&end.at.to_string());
            out.push('\n');
        }
        if let Some(thread) = &ticket.origin_thread_id {
            out.push_str("  origin_thread_id: ");
            out.push_str(thread);
            out.push('\n');
        }
        let conversations: Vec<&str> = ticket
            .targets
            .iter()
            .map(|target| target.conversation_id.as_str())
            .collect();
        if !conversations.is_empty() {
            out.push_str("  target_conversations: ");
            out.push_str(&conversations.join(", "));
            out.push('\n');
        }
    }
    out
}

fn quote(text: &str) -> String {
    quote_with_limit(text, MAX_TEXT)
}

fn quote_with_limit(text: &str, limit: usize) -> String {
    let mut text: String = text.chars().take(limit).collect();
    if text.chars().count() == limit {
        text.push('…');
    }
    serde_json::to_string(&text).unwrap_or_else(|_| "\"\"".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Conversation, ConversationKind, Mandate, MandateStrength, Question, Subscription,
        TicketDraft, TicketKind, TicketOutcome, TicketService, TicketTargetDraft, Trigger,
        TriggerDraft, TriggerKind,
    };

    fn trigger(id: &str, thread: Option<&str>) -> Trigger {
        let mut draft =
            TriggerDraft::new(id, "conv:1", "chat:1", "telegram", TriggerKind::Work, 10);
        draft.human = true;
        draft.addressed = true;
        draft.text = Some(format!("hello from {id}"));
        let mut trigger = Trigger::new(draft).unwrap();
        trigger.thread_id = thread.map(str::to_string);
        trigger
    }

    fn ticket() -> Ticket {
        let conversation = Conversation::new(
            "conv:1",
            "telegram",
            "acct",
            "chat:1",
            ConversationKind::Group,
            "chat:1",
            1,
        )
        .unwrap();
        let draft = TicketDraft {
            id: "ticket:m1".to_string(),
            title: "a task".to_string(),
            kind: TicketKind::Conversation,
            scope: "chat:1".to_string(),
            origin_trigger_id: Some("m1".to_string()),
            initial_thread_id: Some("thread:reply:m1".to_string()),
            goal: None,
            meta: String::new(),
        };
        let mandate = Mandate {
            id: "mandate:m1".to_string(),
            ticket_id: "ticket:m1".to_string(),
            actor: "actor".to_string(),
            source: "telegram".to_string(),
            basis_trigger_id: Some("m1".to_string()),
            scope: "chat:1".to_string(),
            strength: MandateStrength::Explicit,
            policy_version: "v1".to_string(),
            created_at: 10,
            expires_at: None,
        };
        let target = TicketTargetDraft {
            id: "target:1".to_string(),
            conversation_id: conversation.id.clone(),
            platform_thread_id: None,
        };
        let mut ticket = TicketService::create(draft, mandate, target, 10).unwrap();
        ticket
            .subscriptions
            .push(Subscription::member(ticket.id.clone(), "thread:reply:m1", 10).unwrap());
        ticket
    }

    #[test]
    fn renders_report_questions_and_open_questions() {
        let mut report = crate::ticket::Report::new(
            "r1",
            "ticket:m1",
            "a1",
            crate::ticket::ReportState::Waiting,
            "need a choice",
            10,
        );
        report.question = Some("which one?".to_string());
        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![],
            reports: vec![report],
        };
        let question = Question::worker(
            "q:r1",
            "chat:1",
            "conv:1",
            None,
            "ticket:m1",
            "a1",
            "r1",
            "which one?",
            10,
        )
        .unwrap();
        let text =
            render_router_batch_full(&batch, &[], &[], &[], &HashMap::new(), &[question], &[]);
        assert!(text.contains("question_id: q:r1"), "{text}");
        assert!(text.contains("[open questions]"), "{text}");
        assert!(text.contains("- question_id: q:r1"), "{text}");
        assert!(text.contains("text: \"which one?\""), "{text}");
    }

    #[test]
    fn renders_answered_router_questions() {
        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![],
            reports: vec![],
        };
        let mut question = Question::router(
            "q:clarify:m1",
            "chat:1",
            "conv:1",
            None,
            "which ticket?",
            10,
        )
        .unwrap();
        question.event_ids = vec!["m1".to_string()];
        question.answer_router("m2", "the t78 one", 20).unwrap();
        let text =
            render_router_batch_full(&batch, &[], &[], &[], &HashMap::new(), &[], &[question]);
        assert!(text.contains("[answered questions]"), "{text}");
        assert!(text.contains("question_id: q:clarify:m1"), "{text}");
        assert!(text.contains("question: \"which ticket?\""), "{text}");
        assert!(text.contains("answer: \"the t78 one\""), "{text}");
        assert!(text.contains("the original events are back"), "{text}");
    }

    #[test]
    fn renders_ids_threads_and_candidate_tickets() {
        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![trigger("m1", Some("thread:reply:m1")), trigger("m2", None)],
            reports: vec![],
        };
        let text = render_router_batch(&batch, &[ticket()]);
        assert!(text.contains("scope: chat:1"), "{text}");
        assert!(text.contains("event_id: m1"), "{text}");
        assert!(text.contains("candidate_tickets: ticket:m1"), "{text}");
        assert!(text.contains("mode: explicit"), "{text}");
        assert!(text.contains("event_id: m2"), "{text}");
        assert!(text.contains("thread_id: (unresolved)"), "{text}");
        assert!(text.contains("[open tickets]"), "{text}");
    }

    #[test]
    fn a_cron_notify_event_is_rendered_as_deliverable() {
        let mut event = trigger("m1", None);
        event.kind = TriggerKind::Notify;
        event.human = false;
        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![event],
            reports: vec![],
        };
        let text = render_router_batch(&batch, &[]);
        assert!(text.contains("mode: notify"), "{text}");
        assert!(
            text.contains("next_action: message the user; do not attach or dispatch"),
            "{text}"
        );
    }

    #[test]
    fn an_unaddressed_group_message_is_rendered_as_waived_ambient() {
        let mut event = trigger("m1", None);
        event.addressed = false;
        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![event],
            reports: vec![],
        };
        let text = render_router_batch(&batch, &[]);
        assert!(text.contains("mode: ambient"), "{text}");
        assert!(
            text.contains(
                "next_action: message if it is for you; attach if it continues a thread; otherwise ignore"
            ),
            "{text}"
        );
    }

    #[test]
    fn renders_ended_tickets_as_resumable_candidates() {
        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![trigger("m2", None)],
            reports: vec![],
        };
        let mut ended = ticket();
        TicketService::end(
            &mut ended,
            TicketOutcome::Completed,
            Some("done".to_string()),
            40,
        )
        .unwrap();

        let text =
            render_router_batch_with_context_and_cards(&batch, &[], &[ended], &[], &HashMap::new());
        assert!(text.contains("[open tickets]\n(none)"), "{text}");
        assert!(text.contains("[ended tickets]"), "{text}");
        assert!(text.contains("ticket_id: ticket:m1"), "{text}");
        assert!(text.contains("ended: completed at 40"), "{text}");
        assert!(text.contains("target_conversations: conv:1"), "{text}");
    }

    #[test]
    fn renders_related_referenced_and_delivered_cards() {
        use crate::ticket::{DeliveredTo, EventRelations, HandedBack, TicketBrief};

        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![trigger("m1", Some("thread:reply:m1"))],
            reports: vec![],
        };
        let cards = HashMap::from([(
            "m1".to_string(),
            EventRelations {
                related: vec![TicketBrief {
                    id: "ticket:m1".to_string(),
                    title: "a task".to_string(),
                    state: "open".to_string(),
                    assignment: Some("running".to_string()),
                    last_report: Some("ready".to_string()),
                }],
                referenced: vec![TicketBrief {
                    id: "ticket:old".to_string(),
                    title: "an old task".to_string(),
                    state: "completed".to_string(),
                    assignment: None,
                    last_report: None,
                }],
                handed_back: vec![HandedBack {
                    ticket_id: "ticket:m1".to_string(),
                    title: "a task".to_string(),
                    state: "blocked".to_string(),
                }],
                delivered_to: vec![DeliveredTo {
                    ticket_id: "ticket:m1".to_string(),
                    title: "a task".to_string(),
                    delivered_at: Some(5),
                    read_at: None,
                }],
            },
        )]);

        let text = render_router_batch_with_context_and_cards(&batch, &[], &[], &[], &cards);
        assert!(text.contains("next_action: message or dispatch"), "{text}");
        assert!(text.contains("related_tickets: 1"), "{text}");
        assert!(text.contains("handed_back: 1"), "{text}");
        assert!(text.contains("ticket:m1 [blocked]"), "{text}");
        assert!(
            text.contains("ticket:m1 [open] assignment=running report=ready"),
            "{text}"
        );
        assert!(text.contains("referenced_tickets: 1"), "{text}");
        assert!(text.contains("ticket:old [completed]"), "{text}");
        assert!(text.contains("delivered_to: 1"), "{text}");
        assert!(text.contains("delivered=yes read=no"), "{text}");
    }

    #[test]
    fn renders_report_refs_so_the_router_can_attach_them() {
        let mut report = crate::ticket::Report::new(
            "report:1",
            "ticket:m1",
            "assignment:m1",
            crate::ticket::ReportState::Ready,
            "画好了",
            20,
        );
        report.meta =
            r#"{"refs":["images/6f3a.png","ab12"],"worker_reply":"handback"}"#.to_string();
        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![],
            reports: vec![report],
        };
        let text = render_router_batch(&batch, &[]);
        assert!(text.contains("  refs: images/6f3a.png, ab12\n"), "{text}");
        assert!(text.contains("  worker_reply: handback\n"), "{text}");
    }

    #[test]
    fn quotes_text_instead_of_splicing_it_into_the_prompt() {
        let mut event = trigger("m1", None);
        event.text = Some("line one\nline two".to_string());
        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![event],
            reports: vec![],
        };
        let text = render_router_batch(&batch, &[]);
        assert!(text.contains(r#"text: "line one\nline two""#), "{text}");
    }
    #[test]
    fn renders_observable_summaries_without_asking_for_decisions() {
        use crate::ticket::{ContextRole, ContextTurn, ConversationContext};

        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![trigger("m2", None)],
            reports: vec![],
        };
        let contexts = vec![ConversationContext {
            conversation_id: "conv:1".to_string(),
            turns: vec![
                ContextTurn {
                    role: ContextRole::User,
                    text: "第一个问题".to_string(),
                    at: 5,
                    thread_id: Some("th-1".to_string()),
                },
                ContextTurn {
                    role: ContextRole::Assistant,
                    text: "第一个回答".to_string(),
                    at: 6,
                    thread_id: None,
                },
            ],
        }];
        let text = render_router_batch_with_context(&batch, &[], &contexts);
        assert!(text.contains("[observable]"), "{text}");
        assert!(text.contains("[user] at 5 thread=th-1"), "{text}");
        assert!(text.contains("read: read_thread(\"th-1\")"), "{text}");
        assert!(text.contains("[assistant] at 6"), "{text}");
        assert!(text.contains("第一个回答"), "{text}");
        assert!(text.contains("gets no decision"), "{text}");
    }

    #[test]
    fn scope_blocks_head_the_prompt_before_the_batch() {
        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![],
            reports: vec![],
        };
        let scope = ScopeContext {
            memory: Some(
                "[memory] 更早的对话已折叠成段；要细节就调用 memory_recall(segment)\n- s3 e1200–e1340: 用户想要一个每日提醒"
                    .to_string(),
            ),
            people: Some(
                "[people] 这些人的稳定事实来自更早的对话，不是本轮内容\n- 小明 (qq:1)\n  · 住在杭州"
                    .to_string(),
            ),
        };
        let board = RouterBoard {
            open: &[],
            ended: &[],
            contexts: &[],
            cards: &HashMap::new(),
            questions: &[],
            answered: &[],
            ambient: &[],
        };
        let text = render_router_batch_with_scope(&batch, &board, &scope);
        let head = text.split("\n[events]\n").next().unwrap();
        assert_eq!(
            head,
            "scope: chat:1\n\n[memory] 更早的对话已折叠成段；要细节就调用 memory_recall(segment)\n- s3 e1200–e1340: 用户想要一个每日提醒\n\n[people] 这些人的稳定事实来自更早的对话，不是本轮内容\n- 小明 (qq:1)\n  · 住在杭州\n"
        );
    }

    #[test]
    fn empty_scope_blocks_are_skipped() {
        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![],
            reports: vec![],
        };
        let scope = ScopeContext {
            memory: Some("  \n".to_string()),
            people: Some(String::new()),
        };
        let board = RouterBoard {
            open: &[],
            ended: &[],
            contexts: &[],
            cards: &HashMap::new(),
            questions: &[],
            answered: &[],
            ambient: &[],
        };
        let scoped = render_router_batch_with_scope(&batch, &board, &scope);
        let plain = render_router_batch_full(&batch, &[], &[], &[], &HashMap::new(), &[], &[]);
        assert_eq!(scoped, plain);
    }

    #[test]
    fn ambient_threads_are_rendered_with_a_read_handle() {
        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![],
            reports: vec![],
        };
        let ambient = vec![AmbientThread {
            id: "thread:reply:trig:97".to_string(),
            conversation_id: "conv:1".to_string(),
            messages: 42,
            last_at: 1796224740000,
            last_text: Some("内存条又涨了".to_string()),
        }];
        let board = RouterBoard {
            open: &[],
            ended: &[],
            contexts: &[],
            cards: &HashMap::new(),
            questions: &[],
            answered: &[],
            ambient: &ambient,
        };
        let text = render_router_batch_with_scope(
            &batch,
            &board,
            &ScopeContext {
                memory: None,
                people: None,
            },
        );
        assert!(
            text.contains(
                "[ambient threads]\n- thread_id: thread:reply:trig:97  conversation_id: conv:1  messages: 42  last_at: 1796224740000\n  last_text: \"内存条又涨了\"\n  read: read_thread(\"thread:reply:trig:97\")"
            ),
            "{text}"
        );
    }

    #[test]
    #[ignore = "prints one rendered prompt for inspection"]
    fn rendered_prompt_sample() {
        use crate::ticket::{ContextRole, ContextTurn, ConversationContext};

        let batch = RouterBatch {
            scope: "chat:qq:group:default:8B02C52A8F5DA75DA146F0407D22A9CC".to_string(),
            events: vec![trigger("m2", Some("thread:reply:m1"))],
            reports: vec![],
        };
        let contexts = vec![ConversationContext {
            conversation_id: "conv:1".to_string(),
            turns: vec![
                ContextTurn {
                    role: ContextRole::User,
                    text: "周五晚上能升级一下服务器吗".to_string(),
                    at: 5,
                    thread_id: Some("thread:reply:m1".to_string()),
                },
                ContextTurn {
                    role: ContextRole::Assistant,
                    text: "可以，先确认备份脚本跑过再重启".to_string(),
                    at: 6,
                    thread_id: Some("thread:reply:m1".to_string()),
                },
            ],
        }];
        let scope = ScopeContext {
            memory: Some(
                "[memory] 更早的对话已折叠成段；要细节就调用 memory_recall(segment)\n- s1 e1–e40: 群里在讨论周五的服务器升级，决定先备份再重启\n  open: 备份脚本还没确认是否跑过"
                    .to_string(),
            ),
            people: Some(
                "[people] 这些人的稳定事实来自更早的对话，不是本轮内容\n- 小明 (qq:10001)\n  · 负责运维，习惯用 PVE\n- 阿岚 (qq:10002)\n  · 主要用 Windows 桌面"
                    .to_string(),
            ),
        };
        let board = RouterBoard {
            open: &[ticket()],
            ended: &[],
            contexts: &contexts,
            cards: &HashMap::new(),
            questions: &[],
            answered: &[],
            ambient: &[],
        };
        let text = render_router_batch_with_scope(&batch, &board, &scope);
        println!("{text}");
    }
}
