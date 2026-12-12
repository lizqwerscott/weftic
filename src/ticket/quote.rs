//! Reply pointers: how a Trigger keeps a bounded preview of the message it
//! quotes, and how Router/Worker turn that pointer into a readable line.
//!
//! The full quoted text is never copied into a Trigger or a TicketInput. A
//! Trigger stores `QuoteRef` (platform id + preview); a Worker input stores
//! `ReplyBlock` (the same pointer after `message_refs` was consulted). The body
//! stays in `triggers` / the platform and is read with `read_resource` or
//! `read_thread`.

use anyhow::Result;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use crate::database::Database;
use crate::database::ticket_threads::load_message_ref_row;
use crate::event::{ExternalReply, PlatformEvent, ReplyOrigin};
use crate::ticket::{MessageDirection, MessageRef};

pub const PREVIEW_CHARS: usize = 160;

/// Where a reply pointer came from. The source only explains the preview; the
/// read path is chosen from the resolved `message_refs` row.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuoteSource {
    #[default]
    Reply,
    Quote,
    External,
}

/// What an inbound event retains about the message it answers. `preview` is
/// one normalized line, at most [`PREVIEW_CHARS`] characters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuoteRef {
    #[serde(rename = "ref")]
    pub reference: String,
    #[serde(default)]
    pub source: QuoteSource,
    pub actor: Option<String>,
    pub actor_name: Option<String>,
    #[serde(default)]
    pub is_self: bool,
    pub preview: Option<String>,
    pub text_source: Option<String>,
    #[serde(default)]
    pub preview_truncated: bool,
    #[serde(default)]
    pub external: bool,
}

impl QuoteRef {
    pub fn from_reference(reference: impl Into<String>, source: QuoteSource) -> Self {
        Self {
            reference: reference.into(),
            source,
            actor: None,
            actor_name: None,
            is_self: false,
            preview: None,
            text_source: None,
            preview_truncated: false,
            external: false,
        }
    }
}

/// A reply pointer after `message_refs` was consulted. This is what Router
/// cards and Worker inputs render; `trigger_id`/`thread_id` are read handles.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplyBlock {
    #[serde(rename = "ref")]
    pub reference: String,
    #[serde(default)]
    pub source: QuoteSource,
    pub actor: Option<String>,
    pub actor_name: Option<String>,
    #[serde(default)]
    pub is_self: bool,
    pub preview: Option<String>,
    pub text_source: Option<String>,
    #[serde(default)]
    pub preview_truncated: bool,
    #[serde(default)]
    pub external: bool,
    pub trigger_id: Option<String>,
    pub thread_id: Option<String>,
    pub ticket_id: Option<String>,
    pub at: Option<i64>,
    pub unavailable_reason: Option<String>,
}

impl ReplyBlock {
    pub fn from_ref(reference: &QuoteRef) -> Self {
        Self {
            reference: reference.reference.clone(),
            source: reference.source,
            actor: reference.actor.clone(),
            actor_name: reference.actor_name.clone(),
            is_self: reference.is_self,
            preview: reference.preview.clone(),
            text_source: reference.text_source.clone(),
            preview_truncated: reference.preview_truncated,
            external: reference.external,
            trigger_id: None,
            thread_id: None,
            ticket_id: None,
            at: None,
            unavailable_reason: if reference.external {
                Some("external_reply".to_string())
            } else {
                None
            },
        }
    }

    fn with_reference(mut self, reference: &MessageRef) -> Self {
        self.trigger_id = reference.trigger_id.clone();
        self.thread_id = reference.thread_id.clone();
        self.ticket_id = reference.ticket_id.clone();
        self.at = Some(reference.at);
        if reference.direction == MessageDirection::Outbound && self.thread_id.is_none() {
            // The bot's text is recorded in `thread_outbound` when the
            // message belongs to a Thread; without one there is no pointer.
            self.unavailable_reason
                .get_or_insert_with(|| "outbound_not_recorded".to_string());
        }
        if self.trigger_id.is_none() && self.thread_id.is_none() {
            self.unavailable_reason
                .get_or_insert_with(|| "unresolved".to_string());
        }
        self
    }
}

/// Capture the bounded reply pointers carried by one inbound event. This never
/// touches the database: it only keeps what the platform already handed us.
pub fn capture_replies(event: &PlatformEvent) -> Vec<QuoteRef> {
    let quote_text = event
        .envelope
        .quote
        .as_ref()
        .map(|quote| quote.text.as_str())
        .filter(|text| !text.trim().is_empty());
    let bot = event.envelope.bot.as_ref().map(|bot| &bot.actor);
    let mut replies = Vec::new();

    if let Some(reply) = event.envelope.reply_to.as_ref()
        && !reply.message_id.is_empty()
    {
        let snippet = reply
            .snippet
            .as_deref()
            .filter(|text| !text.trim().is_empty());
        let (preview, truncated) = match quote_text {
            Some(text) => preview(text),
            None => snippet.map(preview).unwrap_or((None, false)),
        };
        replies.push(QuoteRef {
            reference: reply.message_id.clone(),
            source: QuoteSource::Reply,
            actor: Some(reply.sender.as_str().to_string()).filter(|actor| !actor.is_empty()),
            actor_name: Some(reply.sender_name.clone()).filter(|name| !name.is_empty()),
            is_self: bot.is_some_and(|bot| bot == &reply.sender),
            preview,
            text_source: if quote_text.is_some() {
                Some("quote".to_string())
            } else if snippet.is_some() {
                Some("reply_snippet".to_string())
            } else {
                None
            },
            preview_truncated: truncated,
            external: false,
        });
    }

    if let Some(reference) = event.quote_ref.as_deref().filter(|id| !id.is_empty())
        && !replies.iter().any(|reply| reply.reference == reference)
    {
        let (preview, truncated) = quote_text.map(preview).unwrap_or((None, false));
        replies.push(QuoteRef {
            reference: reference.to_string(),
            source: QuoteSource::Quote,
            actor: None,
            actor_name: None,
            is_self: false,
            preview,
            text_source: quote_text.map(|_| "quote".to_string()),
            preview_truncated: truncated,
            external: false,
        });
    }

    if let Some(external) = event.envelope.external_reply.as_ref() {
        let reference = external
            .message_id
            .clone()
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| {
                format!(
                    "external:{}",
                    external.chat_id.as_deref().unwrap_or("unknown")
                )
            });
        if !replies.iter().any(|reply| reply.reference == reference) {
            let (actor, actor_name) = external_actor(external);
            replies.push(QuoteRef {
                reference,
                source: QuoteSource::External,
                actor,
                actor_name,
                is_self: external_is_self(external, bot),
                preview: None,
                text_source: None,
                preview_truncated: false,
                external: true,
            });
        }
    }

    replies.truncate(2);
    replies
}

fn external_actor(external: &ExternalReply) -> (Option<String>, Option<String>) {
    match &external.origin {
        ReplyOrigin::User(peer) | ReplyOrigin::Chat(peer) | ReplyOrigin::Channel(peer) => (
            Some(peer.actor.as_str().to_string()).filter(|actor| !actor.is_empty()),
            Some(peer.name.clone()).filter(|name| !name.is_empty()),
        ),
        ReplyOrigin::HiddenUser { name } => {
            (None, Some(name.clone()).filter(|name| !name.is_empty()))
        }
    }
}

fn external_is_self(external: &ExternalReply, bot: Option<&crate::event::ActorRef>) -> bool {
    let Some(bot) = bot else {
        return false;
    };
    match &external.origin {
        ReplyOrigin::User(peer) | ReplyOrigin::Chat(peer) | ReplyOrigin::Channel(peer) => {
            &peer.actor == bot
        }
        ReplyOrigin::HiddenUser { .. } => false,
    }
}

/// Fill read handles from `message_refs`. Errors are propagated: a database
/// failure must not silently turn a readable reply into an unreadable one.
pub async fn resolve_reply_blocks(
    database: &Database,
    conversation_id: &str,
    replies: &[QuoteRef],
) -> Result<Vec<ReplyBlock>> {
    let mut blocks = Vec::with_capacity(replies.len());
    for reply in replies {
        let reference = database
            .lookup_message_ref(conversation_id, &reply.reference)
            .await?;
        blocks.push(block_for(reply, reference.as_ref()));
    }
    Ok(blocks)
}

/// The synchronous variant used inside attach/dispatch transactions.
pub(crate) fn resolve_reply_blocks_in_tx(
    conn: &Connection,
    conversation_id: &str,
    replies: &[QuoteRef],
) -> Result<Vec<ReplyBlock>> {
    let mut blocks = Vec::with_capacity(replies.len());
    for reply in replies {
        let reference = load_message_ref_row(conn, conversation_id, &reply.reference)?;
        blocks.push(block_for(reply, reference.as_ref()));
    }
    Ok(blocks)
}

fn block_for(reply: &QuoteRef, reference: Option<&MessageRef>) -> ReplyBlock {
    let block = ReplyBlock::from_ref(reply);
    match reference {
        Some(reference) => block.with_reference(reference),
        None => {
            let mut block = block;
            if block.external {
                block.unavailable_reason = Some("external_reply".to_string());
            } else {
                block.unavailable_reason = Some("not_recorded".to_string());
            }
            block
        }
    }
}

/// Render reply pointers as prompt lines. Each line is one `replies_to:` record;
/// the caller decides whether to indent it.
pub fn render_reply_lines(blocks: &[ReplyBlock]) -> Vec<String> {
    blocks.iter().map(render_reply_line).collect()
}

fn render_reply_line(block: &ReplyBlock) -> String {
    let mut fields = vec![format!("ref={}", block.reference)];
    if let Some(trigger) = block.trigger_id.as_deref() {
        fields.push(format!("trigger={trigger}"));
    }
    let by = block
        .actor_name
        .as_deref()
        .or(block.actor.as_deref())
        .unwrap_or("unknown");
    fields.push(format!("by={by}"));
    fields.push(format!(
        "at={}",
        block
            .at
            .map(|at| at.to_string())
            .unwrap_or_else(|| "-".to_string())
    ));
    if let Some(thread) = block.thread_id.as_deref() {
        fields.push(format!("thread={thread}"));
    }
    if let Some(ticket) = block.ticket_id.as_deref() {
        fields.push(format!("ticket={ticket}"));
    }
    let preview = block
        .preview
        .as_deref()
        .filter(|preview| !preview.is_empty())
        .map(|preview| format!("preview=\"{}\"", preview.replace('"', "'")))
        .unwrap_or_else(|| "preview=(unavailable)".to_string());
    fields.push(preview);
    let read = match (
        block.trigger_id.as_deref(),
        block.thread_id.as_deref(),
        block.unavailable_reason.as_deref(),
    ) {
        (Some(trigger), _, _) => format!("read_resource(message/{trigger})"),
        // A missing exact message stays unavailable even when its Thread is
        // known: read_thread returns the inbound line, not the bot's words.
        (None, _, Some(reason)) => format!("unavailable({reason})"),
        (None, Some(thread), None) => format!("read_thread({thread})"),
        (None, None, None) => "unavailable".to_string(),
    };
    fields.push(format!("read={read}"));
    if let Some(reason) = block.unavailable_reason.as_deref()
        && !read.starts_with("unavailable")
    {
        fields.push(format!("unavailable={reason}"));
    }
    format!("replies_to: {}", fields.join("  "))
}

fn preview(text: &str) -> (Option<String>, bool) {
    let normalized = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if normalized.is_empty() {
        return (None, false);
    }
    if normalized.chars().count() <= PREVIEW_CHARS {
        return (Some(normalized), false);
    }
    let mut clipped: String = normalized.chars().take(PREVIEW_CHARS - 1).collect();
    clipped.push('…');
    (Some(clipped), true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::event::{
        ActorRef, BotRef, Envelope, PlatformKind, Quote, ReplyPeer, ReplyRef, Timestamp,
    };

    fn envelope() -> Envelope {
        Envelope {
            sender: ActorRef::new("u1"),
            sender_platform_id: "u1".to_string(),
            sender_name: Some("Ada".to_string()),
            sender_is_bot: false,
            bot: Some(BotRef {
                actor: ActorRef::new("bot"),
                platform_id: "bot".to_string(),
                username: None,
            }),
            date: Timestamp::from_millis(10),
            edit_date: None,
            reply_to: None,
            external_reply: None,
            quote: None,
            forward: None,
            mentions: Vec::new(),
            reply_markup: None,
        }
    }

    fn event(envelope: Envelope, quote_ref: Option<&str>) -> PlatformEvent {
        PlatformEvent {
            kind: PlatformKind::Message,
            target: DeliveryTarget::direct(Channel::Telegram, "acct", "chat"),
            envelope,
            parts: Vec::new(),
            message_id: Some("m2".to_string()),
            platform_ref: None,
            quote_ref: quote_ref.map(str::to_string),
            thread: None,
            dedup: None,
            raw: None,
        }
    }

    #[test]
    fn a_reply_keeps_the_selected_quote_as_its_preview() {
        let mut envelope = envelope();
        envelope.reply_to = Some(ReplyRef {
            message_id: "m1".to_string(),
            sender: ActorRef::new("u2"),
            sender_name: "Bob".to_string(),
            sender_platform_id: "u2".to_string(),
            snippet: Some("full old message".to_string()),
        });
        envelope.quote = Some(Quote {
            text: "selected part".to_string(),
        });

        let replies = capture_replies(&event(envelope, None));
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].reference, "m1");
        assert_eq!(replies[0].preview.as_deref(), Some("selected part"));
        assert_eq!(replies[0].text_source.as_deref(), Some("quote"));
        assert_eq!(replies[0].actor_name.as_deref(), Some("Bob"));
        assert!(!replies[0].is_self);
    }

    #[test]
    fn a_quote_without_a_reply_uses_the_quote_handle() {
        let mut envelope = envelope();
        envelope.quote = Some(Quote {
            text: "  quoted   text ".to_string(),
        });

        let replies = capture_replies(&event(envelope, Some("q1")));
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].reference, "q1");
        assert_eq!(replies[0].source, QuoteSource::Quote);
        assert_eq!(replies[0].preview.as_deref(), Some("quoted text"));
    }

    #[test]
    fn an_external_reply_has_no_preview_and_is_marked_unreadable() {
        let mut envelope = envelope();
        envelope.external_reply = Some(ExternalReply {
            message_id: Some("x1".to_string()),
            chat_id: Some("other".to_string()),
            origin: ReplyOrigin::Channel(ReplyPeer {
                actor: ActorRef::new("bot"),
                platform_id: "bot".to_string(),
                name: "Bot".to_string(),
            }),
        });

        let replies = capture_replies(&event(envelope, None));
        assert_eq!(replies.len(), 1);
        assert!(replies[0].external);
        assert!(replies[0].is_self);
        assert_eq!(replies[0].preview, None);
    }

    #[test]
    fn a_rendered_line_names_the_read_path() {
        let block = ReplyBlock {
            reference: "m1".to_string(),
            source: QuoteSource::Reply,
            actor: None,
            actor_name: Some("Bob".to_string()),
            is_self: false,
            preview: Some("old \"text\"".to_string()),
            text_source: Some("reply_snippet".to_string()),
            preview_truncated: false,
            external: false,
            trigger_id: Some("tr-1".to_string()),
            thread_id: Some("th-1".to_string()),
            ticket_id: None,
            at: Some(20),
            unavailable_reason: None,
        };

        let line = render_reply_lines(&[block]).remove(0);
        assert_eq!(
            line,
            "replies_to: ref=m1  trigger=tr-1  by=Bob  at=20  thread=th-1  preview=\"old 'text'\"  read=read_resource(message/tr-1)"
        );
    }

    #[test]
    fn a_long_preview_is_clipped_and_marked() {
        let (preview, truncated) = preview(&"x".repeat(PREVIEW_CHARS + 20));
        assert!(truncated);
        assert_eq!(
            preview.as_deref().map(|text| text.chars().count()),
            Some(PREVIEW_CHARS)
        );
        assert!(preview.as_deref().unwrap().ends_with('…'));
    }

    #[test]
    fn an_outbound_reply_with_a_thread_points_at_read_thread() {
        let quote = QuoteRef::from_reference("m1", QuoteSource::Reply);
        let reference = MessageRef::new("c1", "m1", MessageDirection::Outbound, 20)
            .unwrap()
            .in_thread("th-1");

        let block = block_for(&quote, Some(&reference));
        let line = render_reply_lines(&[block]).remove(0);

        assert!(line.contains("thread=th-1"), "{line}");
        assert!(line.contains("read=read_thread(th-1)"), "{line}");
    }

    #[test]
    fn an_outbound_reply_without_a_thread_is_unavailable() {
        let quote = QuoteRef::from_reference("m1", QuoteSource::Reply);
        let reference = MessageRef::new("c1", "m1", MessageDirection::Outbound, 20).unwrap();

        let block = block_for(&quote, Some(&reference));
        let line = render_reply_lines(&[block]).remove(0);

        assert!(
            line.contains("read=unavailable(outbound_not_recorded)"),
            "{line}"
        );
    }
}
