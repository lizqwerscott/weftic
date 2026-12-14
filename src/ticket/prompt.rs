//! Rendering the Router's model-facing text.
//!
//! Each event and report of a batch arrives as its own message, carrying the
//! exact ids, the Thread it belongs to and the relations that give it a Ticket
//! context. The header that opens the turn adds only the scope and a count of
//! the background; the Router reads whatever a decision needs by path. Coverage
//! is checked again before any decision is applied.

use std::collections::{HashMap, HashSet};

use crate::clock;
use crate::ticket::quote::render_reply_lines;
use crate::ticket::thread_memory::{render_scope_breath, render_threads_block};
use crate::ticket::{
    EventRelations, HotThread, ReplyBlock, ScopeBreath, SubscriptionMode, Ticket, Trigger,
    TriggerKind,
};

/// How much of one message body the Router sees. A longer body is still
/// stored; the Router can read the Ticket or ask for the rest later.
const MAX_TEXT: usize = 4_000;

/// How much of a Report summary a pull-mode card shows. The whole report is
/// one read_resource path away; the card only has to carry the decision.
const MAX_REPORT_CARD_TEXT: usize = 160;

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
/// The display name the adapter recorded for the sender, if any. The card
/// shows it beside the actor id so the Router can tell people apart without
/// opening the conversation.
fn sender_name(event: &Trigger) -> Option<&str> {
    event
        .meta
        .get("sender_name")
        .and_then(|value| value.as_str())
        .filter(|name| !name.is_empty())
}

pub(crate) fn event_mode(event: &crate::ticket::Trigger) -> &'static str {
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

fn render_event_relations(
    out: &mut String,
    relations: &EventRelations,
    seen: &mut HashSet<String>,
) {
    let related: Vec<String> = relations
        .related
        .iter()
        .take(3)
        .map(|brief| {
            let mut line = format!("{} [{}]", brief.id, brief.state);
            if let Some(assignment) = &brief.assignment {
                line.push_str(" assignment=");
                line.push_str(assignment);
            }
            if let Some(report) = &brief.last_report {
                line.push_str(" report=");
                line.push_str(report);
            }
            line.push_str(" title=\"");
            line.push_str(&short_title(&brief.title));
            line.push('"');
            line
        })
        .collect();
    render_relation_section(
        out,
        seen,
        "related_tickets",
        relations.related.len(),
        related,
    );

    let referenced: Vec<String> = relations
        .referenced
        .iter()
        .take(3)
        .map(|brief| {
            format!(
                "{} [{}] title=\"{}\"",
                brief.id,
                brief.state,
                short_title(&brief.title)
            )
        })
        .collect();
    render_relation_section(
        out,
        seen,
        "referenced_tickets",
        relations.referenced.len(),
        referenced,
    );

    let delivered: Vec<String> = relations
        .delivered_to
        .iter()
        .take(3)
        .map(|delivered| {
            format!(
                "{} title=\"{}\" delivered={} read={}",
                delivered.ticket_id,
                short_title(&delivered.title),
                if delivered.delivered_at.is_some() {
                    "yes"
                } else {
                    "no"
                },
                if delivered.read_at.is_some() {
                    "yes"
                } else {
                    "no"
                }
            )
        })
        .collect();
    render_relation_section(
        out,
        seen,
        "delivered_to",
        relations.delivered_to.len(),
        delivered,
    );

    let handed: Vec<String> = relations
        .handed_back
        .iter()
        .take(3)
        .map(|handed| {
            format!(
                "{} [{}] title=\"{}\"",
                handed.ticket_id,
                handed.state,
                short_title(&handed.title)
            )
        })
        .collect();
    render_relation_section(
        out,
        seen,
        "handed_back",
        relations.handed_back.len(),
        handed,
    );
}

/// Write one relation section, skipping lines this batch already printed.
///
/// Ten messages from one conversation used to repeat the same two Tickets and
/// the same hand-back list ten times. That information belongs to the
/// conversation, not to each message, so the second mention says so instead of
/// spending the prompt again.
fn render_relation_section(
    out: &mut String,
    seen: &mut HashSet<String>,
    header: &str,
    total: usize,
    lines: Vec<String>,
) {
    if total == 0 {
        return;
    }
    let fresh: Vec<&String> = lines.iter().filter(|line| !seen.contains(*line)).collect();
    out.push_str("  ");
    out.push_str(header);
    out.push_str(": ");
    out.push_str(&total.to_string());
    if fresh.is_empty() {
        out.push_str(" (already listed above)");
        out.push('\n');
        return;
    }
    if fresh.len() < lines.len() {
        out.push_str(" (");
        out.push_str(&(lines.len() - fresh.len()).to_string());
        out.push_str(" already listed above)");
    }
    out.push('\n');
    for line in fresh {
        out.push_str("    - ");
        out.push_str(line);
        out.push('\n');
        seen.insert(line.clone());
    }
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

/// How many platform messages a burst merged, and how long it took. A burst of
/// ten photos reads like one long sentence otherwise.
fn burst_label(event: &Trigger) -> Option<String> {
    let size = event.meta.get("burst_size")?.as_u64()?;
    if size < 2 {
        return None;
    }
    let span = event
        .meta
        .get("burst_span_ms")
        .and_then(serde_json::Value::as_u64);
    Some(match span {
        Some(span) => format!("{size} messages / {}s", span / 1000),
        None => format!("{size} messages"),
    })
}

/// A burst of photos carries one `[media: …]` line per attachment; nine of
/// them are 575 characters of handles the Router rarely needs. Collapse a run
/// into a count and point at `read_trigger(full=true)`, which still returns the
/// stored text with every handle: the storage form is untouched.
fn compact_media(text: &str, event_id: &str) -> String {
    // A burst interleaves an emoji line and a photo line per message, so a
    // media run is rarely adjacent: collect every handle, keep the rest in
    // order, and put the count where the first attachment was.
    const COLLAPSE_FROM: usize = 3;

    let mut kept: Vec<String> = Vec::new();
    let mut media: Vec<&str> = Vec::new();
    let mut summary_at: Option<usize> = None;
    for line in text.split('\n') {
        if media_kind(line).is_some() {
            if media.is_empty() {
                summary_at = Some(kept.len());
            }
            media.push(line);
            continue;
        }
        kept.push(line.to_string());
    }
    if media.len() < COLLAPSE_FROM {
        return text.to_string();
    }
    let summary = media_summary(&media, event_id);
    let at = summary_at.unwrap_or(kept.len());
    kept.insert(at.min(kept.len()), summary);
    kept.join("\n")
}

fn media_summary(media: &[&str], event_id: &str) -> String {
    let mut kinds: Vec<(&str, usize)> = Vec::new();
    for line in media {
        let kind = media_label(line);
        match kinds.iter_mut().find(|(seen, _)| *seen == kind) {
            Some((_, seen)) => *seen += 1,
            None => kinds.push((kind, 1)),
        }
    }
    let parts: Vec<String> = kinds
        .iter()
        .map(|(kind, seen)| format!("{seen} {}", plural(kind, *seen)))
        .collect();
    format!(
        "[{} attachments: {}; read_trigger(\"{event_id}\", full=true) for the handles]",
        media.len(),
        parts.join(", ")
    )
}

/// What one media line holds, in the words the prompt uses for it. A gif is
/// sent as a `photo` part but reads differently from a still, so say so.
fn media_label(line: &str) -> &str {
    let gif = media_mime(line).is_some_and(|mime| mime.eq_ignore_ascii_case("image/gif"));
    if gif {
        return "gif";
    }
    media_kind(line).unwrap_or("attachment")
}

fn media_mime(line: &str) -> Option<&str> {
    let rest = line.strip_prefix("[media: ")?;
    rest.split('(').nth(1)?.split(')').next()
}

/// The kind token in a media line: `[media: media://x.jpg (image/jpeg) photo]`.
fn media_kind(line: &str) -> Option<&str> {
    let rest = line.strip_prefix("[media: ")?;
    let after_mime = rest.split(") ").nth(1)?;
    after_mime
        .split_whitespace()
        .next()
        .map(|kind| kind.trim_end_matches(']'))
}

fn plural(kind: &str, count: usize) -> String {
    match (kind, count) {
        ("photo", 1) => "photo".to_string(),
        ("photo", _) => "photos".to_string(),
        ("voice", 1) => "voice".to_string(),
        ("voice", _) => "voices".to_string(),
        ("document", 1) => "document".to_string(),
        ("document", _) => "documents".to_string(),
        ("sticker", 1) => "sticker".to_string(),
        ("sticker", _) => "stickers".to_string(),
        ("gif", 1) => "gif".to_string(),
        ("gif", _) => "gifs".to_string(),
        (other, _) => other.to_string(),
    }
}

/// One new event as its own message: the conversation it came from and the same
/// card the `[events]` block prints. Batch items reach the Router one message at
/// a time, so a card has to carry everything a decision needs on its own.
pub fn render_event_card(
    event: &Trigger,
    open: &[Ticket],
    cards: &HashMap<String, EventRelations>,
) -> String {
    render_event_card_with_replies(event, open, cards, &[], event.at)
}

/// Render one event card with the reply pointers already resolved from
/// message_refs. Callers without a database pass an empty slice; the card then
/// falls back to the raw reply_to/quote_of ids, still without the body.
pub fn render_event_card_with_replies(
    event: &Trigger,
    open: &[Ticket],
    cards: &HashMap<String, EventRelations>,
    replies: &[ReplyBlock],
    now: i64,
) -> String {
    let mut out = String::new();
    render_event_conversation(&mut out, event);
    render_event_body(
        &mut out,
        event,
        open,
        cards,
        replies,
        now,
        &mut HashSet::new(),
    );
    out
}

fn render_event_conversation(out: &mut String, event: &Trigger) {
    out.push_str("- conversation_id: ");
    out.push_str(&event.conversation_id);
    out.push_str("  source: ");
    out.push_str(&event.source);
    out.push('\n');
}

fn render_event_body(
    out: &mut String,
    event: &Trigger,
    open: &[Ticket],
    cards: &HashMap<String, EventRelations>,
    replies: &[ReplyBlock],
    now: i64,
    seen_relations: &mut HashSet<String>,
) {
    out.push_str("  event_id: ");
    out.push_str(&event.id);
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
    let actor = event.actor_id.as_deref().unwrap_or("(unknown)");
    match sender_name(event) {
        Some(name) => {
            out.push_str(name);
            out.push_str(" (");
            out.push_str(actor);
            out.push(')');
        }
        None => out.push_str(actor),
    }
    out.push_str("  at: ");
    out.push_str(&clock::process().at_stamp(event.at, now));
    out.push('\n');
    if let Some(burst) = burst_label(event) {
        out.push_str("  burst: ");
        out.push_str(&burst);
        out.push('\n');
    }
    if let Some(thread) = &event.thread_id {
        out.push_str("  thread_id: ");
        out.push_str(thread);
        out.push('\n');
        let candidates: Vec<&Ticket> = open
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
    let fallback;
    let replies = if replies.is_empty() {
        fallback = event
            .replies()
            .iter()
            .map(|reply| {
                let mut block = ReplyBlock::from_ref(reply);
                block.thread_id = event.thread_id.clone();
                block
            })
            .collect::<Vec<_>>();
        fallback.as_slice()
    } else {
        replies
    };
    for line in render_reply_lines(replies) {
        out.push_str("  ");
        out.push_str(&line);
        out.push('\n');
    }
    out.push_str("  next_action: ");
    out.push_str(event_next_action(event));
    out.push('\n');
    if let Some(relations) = cards.get(&event.id) {
        render_event_relations(out, relations, seen_relations);
    }
    out.push_str("  text: ");
    out.push_str(&quote(&compact_media(
        event.text.as_deref().unwrap_or(""),
        &event.id,
    )));
    out.push('\n');
}

/// One Report as its own message: identity, summary, the files the Worker
/// produced, and the path that reads the rest. A Report is a batch item the
/// Router must decide on, so its card stands on its own.
pub fn render_report_card(report: &crate::ticket::Report, now: i64) -> String {
    let mut out = String::new();
    out.push_str("- report_id: ");
    out.push_str(&report.id);
    out.push_str("  ticket_id: ");
    out.push_str(&report.ticket_id);
    out.push_str("  state: ");
    out.push_str(report.state.as_str());
    out.push_str("  at: ");
    out.push_str(&clock::process().at_stamp(report.at, now));
    if let Some(worker_reply) = report.worker_reply() {
        out.push_str("  worker_reply: ");
        out.push_str(&worker_reply);
    }
    out.push('\n');
    out.push_str("  summary: ");
    out.push_str(&quote_with_limit(&report.summary, MAX_REPORT_CARD_TEXT));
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
        out.push_str("  question: ");
        out.push_str(&quote_with_limit(question, MAX_REPORT_CARD_TEXT));
        out.push('\n');
    }
    out.push_str("  read: read_resource(resource=\"report/");
    out.push_str(&report.id);
    out.push_str("\")\n");
    out
}

/// What a Router turn's header says instead of the boards: how much background
/// exists, never the background itself.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ScopeCounts {
    pub open_tickets: usize,
    pub ended_tickets: usize,
    pub open_questions: usize,
    pub answered_questions: usize,
    pub ambient_threads: usize,
}

/// The header a Router turn opens with: the scope, a count of the background, and the paths
/// that read it.
///
/// The batch's events and reports are not printed here. Each one arrived as its
/// own message, so the header stays the same size however busy the batch is, and
/// a decision rests on what the Router actually opened instead of what the
/// renderer guessed.
pub fn render_router_header(scope: &str, state: &ScopeCounts, now: i64) -> String {
    render_router_header_with_threads(scope, state, &[], None, now)
}

/// The header plus the bounded hot Thread list. Callers that do not have a
/// Thread memory service pass an empty slice and get the counts-only header.
pub fn render_router_header_with_threads(
    scope: &str,
    state: &ScopeCounts,
    threads: &[HotThread],
    scope_breath: Option<&ScopeBreath>,
    now: i64,
) -> String {
    let mut out = String::new();
    out.push_str("scope: ");
    out.push_str(scope);
    out.push('\n');
    out.push_str("now: ");
    out.push_str(&clock::process().stamp_line(now));
    out.push('\n');

    out.push_str("\n[state]\n");
    out.push_str(&format!(
        "- open tickets: {}  recently ended: {}\n",
        state.open_tickets, state.ended_tickets
    ));
    out.push_str(&format!(
        "- open questions: {}  answered: {}  unwatched threads: {}\n",
        state.open_questions, state.answered_questions, state.ambient_threads
    ));
    if let Some(line) = render_scope_breath(scope_breath, now) {
        out.push_str(&line);
    }
    if !threads.is_empty() {
        out.push_str(&render_threads_block(threads, now));
    }
    out.push_str("(Counts only: this message carries no full background. Each event and report of this turn arrives as its own message; together they are the batch you must finish. The [threads] lines are bounded summaries of recently active Threads, not their messages. Read what a decision needs by path: read_resource(resource=\"ticket/<id>\") for a Ticket and its work, resource=\"ticket/<id>/reports\" for its reports, resource=\"thread/<id>\" for the line a message belongs to, resource=\"message/<id>\" for one event's whole body and its attachment handles, resource=\"report/<id>\" for a report's full summary, refs and answers, memory_recall for folded earlier conversation, search_threads for a Thread that is not in [threads]. When you need to know which ids exist, list them: read_resource(resource=\"tickets\"|\"threads\"|\"questions\"|\"reports\"). An ambient event with related tickets, or a body saying \"that one / just now / above\", is a reason to read before deciding. The last [state] line, when present, counts who said how much across the whole scope over the last ten minutes. Each [threads] entry may carry a second line starting with 参与(24h): how many messages you sent in that Thread, how many were answered, and your unanswered streak. Both are facts about participation, not instructions.)\n");
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Conversation, ConversationKind, HotThread, Mandate, MandateStrength, Report, ReportState,
        Subscription, ThreadMemory, ThreadParticipation, TicketDraft, TicketKind,
        TicketTargetDraft, Trigger, TriggerDraft,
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
        let mut ticket = crate::ticket::TicketService::create(draft, mandate, target, 10).unwrap();
        ticket
            .subscriptions
            .push(Subscription::member(ticket.id.clone(), "thread:reply:m1", 10).unwrap());
        ticket
    }

    #[test]
    fn an_event_card_shows_the_sender_name_beside_the_actor_id() {
        // Two people in a group are distinguishable only by name here: the
        // actor id alone is a member ref the Router cannot read.
        let mut draft =
            TriggerDraft::new("m1", "conv:1", "chat:1", "telegram", TriggerKind::Work, 10);
        draft.actor_id = Some("telegram:acct:7".to_string());
        draft.meta = serde_json::json!({"sender_name": "阿伟"});
        let event = Trigger::new(draft).unwrap();

        let card = render_event_card(&event, &[], &HashMap::new());
        let actor_line = card
            .lines()
            .find(|line| line.starts_with("  actor: "))
            .expect("actor line");
        assert_eq!(actor_line, "  actor: 阿伟 (telegram:acct:7)  at: 00:00");
    }

    #[test]
    fn a_card_stamps_the_time_it_arrived_and_how_long_ago() {
        // 2026-01-01T00:00:00Z, decided 30s into the batch.
        let mut event = trigger("m1", None);
        event.at = 1_767_225_600_000;
        let card =
            render_event_card_with_replies(&event, &[], &HashMap::new(), &[], event.at + 30_000);
        assert!(card.contains("  at: 00:00 (30s ago)\n"), "{card}");
    }

    #[test]
    fn a_card_from_another_day_carries_the_date() {
        let mut event = trigger("m1", None);
        event.at = 1_767_225_600_000;
        let card = render_event_card_with_replies(
            &event,
            &[],
            &HashMap::new(),
            &[],
            event.at + 26 * 3_600_000,
        );
        assert!(card.contains("  at: 01-01 00:00 (1d ago)\n"), "{card}");
    }

    #[test]
    fn a_card_without_a_caller_clock_prints_only_the_time() {
        let mut event = trigger("m1", None);
        event.at = 1_767_225_600_000;
        let card = render_event_card(&event, &[], &HashMap::new());
        assert!(card.contains("  at: 00:00\n"), "{card}");
    }

    #[test]
    fn an_event_card_falls_back_to_the_actor_id_without_a_name() {
        let mut draft =
            TriggerDraft::new("m1", "conv:1", "chat:1", "telegram", TriggerKind::Work, 10);
        draft.actor_id = Some("telegram:acct:7".to_string());
        let event = Trigger::new(draft).unwrap();

        let card = render_event_card(&event, &[], &HashMap::new());
        let actor_line = card
            .lines()
            .find(|line| line.starts_with("  actor: "))
            .expect("actor line");
        assert_eq!(actor_line, "  actor: telegram:acct:7  at: 00:00");
    }

    #[test]
    fn a_run_of_media_renders_as_one_attachment_line() {
        let text = "好\n[media: media://inbound/a.jpg (image/jpeg) photo]\n[media: media://inbound/b.jpg (image/jpeg) photo]\n[media: media://inbound/c.gif (image/gif) photo]\n结尾";
        assert_eq!(
            super::compact_media(text, "trig:1"),
            "好\n[3 attachments: 2 photos, 1 gif; read_trigger(\"trig:1\", full=true) for the handles]\n结尾"
        );
    }

    #[test]
    fn emoji_lines_between_photos_do_not_hide_the_attachments() {
        // A burst of photos carries one emoji line per message, so the media
        // lines are not adjacent; the count still has to appear once.
        let text = "[兄弟]\n[media: media://inbound/a.jpg (image/jpeg) photo]\n[兄弟]\n[media: media://inbound/b.jpg (image/jpeg) photo]\n我台式没插满\n[兄弟]\n[media: media://inbound/c.gif (image/gif) photo]";
        assert_eq!(
            super::compact_media(text, "trig:58"),
            "[兄弟]\n[3 attachments: 2 photos, 1 gif; read_trigger(\"trig:58\", full=true) for the handles]\n[兄弟]\n我台式没插满\n[兄弟]"
        );
    }

    #[test]
    fn one_media_line_keeps_its_handle() {
        let line = "[media: media://inbound/x.png (image/png) photo]";
        assert_eq!(super::compact_media(line, "trig:1"), line);
    }

    #[test]
    fn a_burst_says_how_many_messages_it_merged() {
        let mut event = trigger("trig:58", None);
        event.meta = serde_json::json!({"burst_size": 10, "burst_span_ms": 36_000});
        let text = render_event_card(&event, &[], &HashMap::new());
        assert!(text.contains("  burst: 10 messages / 36s\n"), "{text}");
    }

    #[test]
    fn a_plain_trigger_carries_no_burst_line() {
        let text = render_event_card(&trigger("trig:1", None), &[], &HashMap::new());
        assert!(!text.contains("  burst: "), "{text}");
    }

    #[test]
    fn a_card_names_the_ids_and_the_ticket_each_relation_points_at() {
        let event = trigger("m1", Some("thread:reply:m1"));
        let text = render_event_card(&event, &[ticket()], &HashMap::new());
        assert!(
            text.starts_with("- conversation_id: conv:1  source: telegram\n"),
            "{text}"
        );
        assert!(text.contains("  event_id: m1"), "{text}");
        assert!(text.contains("  thread_id: thread:reply:m1\n"), "{text}");
        assert!(text.contains("  candidate_tickets: ticket:m1"), "{text}");
        assert!(text.contains("  mode: explicit"), "{text}");
        assert!(
            text.contains("  next_action: message or dispatch"),
            "{text}"
        );
    }

    #[test]
    fn a_card_renders_a_captured_reply_as_a_read_pointer() {
        let mut draft =
            TriggerDraft::new("m1", "conv:1", "chat:1", "telegram", TriggerKind::Work, 10);
        draft.human = true;
        draft.addressed = true;
        draft.text = Some("what does this button do?".to_string());
        draft.reply_to = Some("42".to_string());
        draft.meta = serde_json::json!({
            "replies": [{
                "ref": "42",
                "source": "reply",
                "actor_name": "Ada",
                "preview": "the exact message the user quoted"
            }]
        });
        let event = Trigger::new(draft).unwrap();

        let mut reply = ReplyBlock::from_ref(&event.replies()[0]);
        reply.trigger_id = Some("tr0".to_string());
        reply.thread_id = Some("th1".to_string());
        let text = render_event_card_with_replies(&event, &[], &HashMap::new(), &[reply], event.at);

        assert!(text.contains("replies_to: ref=42"), "{text}");
        assert!(
            text.contains("preview=\"the exact message the user quoted\""),
            "{text}"
        );
        assert!(text.contains("read=read_resource(message/tr0)"), "{text}");
        assert!(!text.contains("  reply_to: "), "{text}");
        assert!(!text.contains("  quote_of: "), "{text}");
    }

    #[test]
    fn a_cron_notify_event_is_rendered_as_deliverable() {
        let mut event = trigger("m1", None);
        event.kind = TriggerKind::Notify;
        event.human = false;
        let text = render_event_card(&event, &[], &HashMap::new());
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
        let text = render_event_card(&event, &[], &HashMap::new());
        assert!(text.contains("mode: ambient"), "{text}");
        assert!(
            text.contains(
                "next_action: message if it is for you; attach if it continues a thread; otherwise ignore"
            ),
            "{text}"
        );
    }

    #[test]
    fn renders_related_referenced_and_delivered_cards() {
        use crate::ticket::{DeliveredTo, EventRelations, HandedBack, TicketBrief};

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

        let text = render_event_card(&trigger("m1", Some("thread:reply:m1")), &[], &cards);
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
    fn quotes_text_instead_of_splicing_it_into_the_prompt() {
        let mut event = trigger("m1", None);
        event.text = Some("line one\nline two".to_string());
        let text = render_event_card(&event, &[], &HashMap::new());
        assert!(text.contains(r#"text: "line one\nline two""#), "{text}");
    }

    #[test]
    fn a_router_header_carries_counts_and_never_the_batch() {
        let state = ScopeCounts {
            open_tickets: 1,
            ended_tickets: 2,
            open_questions: 3,
            answered_questions: 4,
            ambient_threads: 5,
        };
        let text = render_router_header("chat:1", &state, 1_767_225_600_000);
        assert!(
            text.starts_with("scope: chat:1\nnow: 2026-01-01 00:00:00 (周四, UTC)\n\n[state]\n"),
            "{text}"
        );
        assert!(
            text.contains(
                "- open tickets: 1  recently ended: 2\n- open questions: 3  answered: 4  unwatched threads: 5\n"
            ),
            "{text}"
        );
        assert!(
            text.contains("Each event and report of this turn arrives as its own message"),
            "{text}"
        );
        assert!(!text.contains("[events]"), "{text}");
        assert!(!text.contains("[reports]"), "{text}");
        assert!(!text.contains("[memory]"), "{text}");
        assert!(!text.contains("hello from m1"), "{text}");
        assert!(
            text.contains("read_resource(resource=\"ticket/<id>\""),
            "{text}"
        );
    }

    #[test]
    fn a_router_header_carries_a_bounded_thread_list() {
        let state = ScopeCounts::default();
        let mut memory = ThreadMemory::new("t1", "部署完成，等验证");
        memory.open_loops = vec!["验证".to_string()];
        let thread = HotThread {
            id: "t1".to_string(),
            conversation_id: "conv:1".to_string(),
            title: Some("部署".to_string()),
            last_at: 0,
            messages: 3,
            new_messages: 3,
            last_text: None,
            ticket_id: None,
            ticket_state: None,
            memory: Some(memory),
            participation: ThreadParticipation {
                talked: 4,
                answered: 0,
                streak: 4,
                last_out_at: Some(400_000),
            },
        };
        let scope = ScopeBreath {
            you: 2,
            humans: 5,
            last_out_at: Some(500_000),
            humans_since_last: Some(3),
        };

        let text =
            render_router_header_with_threads("chat:1", &state, &[thread], Some(&scope), 1_000_000);
        assert!(text.contains("[threads] 最近活跃的 Thread"), "{text}");
        assert!(
            text.contains(
                "- 最近 10 分钟: 你 2 条 / 人类 5 条；你最后一条 00:08 (8m ago)，之后人类 3 条\n"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "- t1 \"部署\" | 部署完成，等验证 | -16m | unwatched | open: 验证 | read_thread(t1)"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "  参与(24h): 你 4 条 / 被回 0 条 / 连续 4 条没人接 → 先别开口（除非被点名）\n"
            ),
            "{text}"
        );
        assert!(!text.contains("[breath]"), "{text}");
        assert!(!text.contains("last_text"), "{text}");
    }

    #[test]
    fn an_event_card_stands_on_its_own() {
        let event = trigger("m1", Some("thread:reply:m1"));
        let open = vec![ticket()];
        let text = render_event_card(&event, &open, &HashMap::new());
        assert!(
            text.starts_with("- conversation_id: conv:1  source: telegram\n"),
            "{text}"
        );
        assert!(text.contains("  event_id: m1"), "{text}");
        assert!(text.contains("  text: \"hello from m1\"\n"), "{text}");
    }

    #[test]
    fn a_report_card_carries_its_refs_and_its_read_handle() {
        let mut report = Report::new("r1", "t1", "a1", ReportState::Ready, "画好了", 40);
        report.meta = r#"{"refs":["/workspace/out.png"],"worker_reply":"answer"}"#.to_string();
        let text = render_report_card(&report, report.at);
        assert!(
            text.starts_with(
                "- report_id: r1  ticket_id: t1  state: ready  at: 00:00  worker_reply: answer\n"
            ),
            "{text}"
        );
        assert!(text.contains("  refs: /workspace/out.png\n"), "{text}");
        assert!(
            text.contains("  read: read_resource(resource=\"report/r1\")\n"),
            "{text}"
        );
    }

    #[test]
    fn a_report_card_asks_its_question() {
        let mut report = Report::new("r1", "t1", "a1", ReportState::Waiting, "need a choice", 10);
        report.question = Some("which one?".to_string());
        let text = render_report_card(&report, report.at);
        assert!(
            text.contains("  question_id: q:r1  question: \"which one?\"\n"),
            "{text}"
        );
    }
}
