//! Rendering one Router batch into the model-facing text.
//!
//! The prompt carries the exact event and report ids, the Thread each event
//! already belongs to, and the open Tickets in the scope. The Router may only
//! name ids that appear here; coverage is checked again before any decision is
//! applied.

use crate::ticket::{ConversationContext, RouterBatch, SubscriptionMode, Ticket};

/// How much of one message body the Router sees. A longer body is still
/// stored; the Router can read the Ticket or ask for the rest later.
const MAX_TEXT: usize = 4_000;

/// Observable history is a summary, not the transcript. The Router can call
/// `read_thread` for the full body when a reference is genuinely ambiguous.
const MAX_CONTEXT_TEXT: usize = 240;

/// Cap the whole observable section, not each Conversation: a busy batch may
/// touch many conversations and the budget must not grow with their count.
const MAX_CONTEXT_CHARS: usize = 8_000;

/// How the Router should read the event's intent. `explicit` means the sender
/// addressed the bot; `in_thread` is a reply inside a known Ticket chain;
/// `ambient` is an unaddressed group message; `service` is a bot/service post.
fn event_mode(event: &crate::ticket::Trigger) -> &'static str {
    if !event.human {
        "service"
    } else if event.addressed {
        "explicit"
    } else if event.thread_id.is_some() && (event.reply_to.is_some() || event.quote_of.is_some()) {
        "in_thread"
    } else {
        "ambient"
    }
}

pub fn render_router_batch(batch: &RouterBatch, tickets: &[Ticket]) -> String {
    render_router_batch_with_context(batch, tickets, &[])
}

pub fn render_router_batch_with_context(
    batch: &RouterBatch,
    tickets: &[Ticket],
    contexts: &[ConversationContext],
) -> String {
    let mut out = String::new();
    out.push_str("scope: ");
    out.push_str(&batch.scope);
    out.push('\n');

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
            let candidates: Vec<&Ticket> = tickets
                .iter()
                .filter(|ticket| {
                    ticket
                        .subscriptions
                        .iter()
                        .any(|sub| sub.mode == SubscriptionMode::Member && sub.thread_id == *thread)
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
        if let Some(trigger) = &report.trigger_id {
            out.push_str("  trigger_id: ");
            out.push_str(trigger);
            out.push('\n');
        }
        out.push_str("  summary: ");
        out.push_str(&quote(&report.summary));
        out.push('\n');
        if let Some(question) = &report.question {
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

    out.push_str("\n[open tickets]\n");
    if tickets.is_empty() {
        out.push_str("(none)\n");
    }
    for ticket in tickets {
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
        Conversation, ConversationKind, Mandate, MandateStrength, Subscription, TicketDraft,
        TicketKind, TicketService, TicketTargetDraft, Trigger, TriggerDraft, TriggerKind,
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
}
