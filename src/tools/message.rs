use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::llm::ToolResponse;
use anyhow::{Result, anyhow};
use serde::Deserialize;
use serde_json::json;

use crate::channel::capabilities::TextFormat;
use crate::channel::sender::{ChannelSender, ReplyAnchor, SentMessage};
use crate::channel::text::to_plain_text;
use crate::event::{EventId, EventOrigin};
use crate::permissions::ToolGroup;
use crate::thread::ThreadId;
use crate::tools::outbound::Outbound;

use super::{Tool, ToolContext};

#[derive(Deserialize)]
pub struct MessageToolArgs {
    action: String,
    text: Option<String>,
    message_id: Option<String>,
    /// Required when the router is the sender: one router speaks to many
    /// threads. Platform sessions have a bound chat and may omit it.
    thread: Option<String>,
    /// A gateway message id (`m42`), meaning "quote that message".
    reply_to: Option<String>,
    /// Exact text of the quoted message to show, when the channel can.
    quote: Option<String>,
}

enum Target {
    Fixed(Arc<dyn ChannelSender>),
    Threaded(Arc<dyn Outbound>),
}

/// Telegram wants a draft at most every so often, and rejects text past its
/// own limit; a preview that lags the model by a frame is invisible.
const DRAFT_INTERVAL: Duration = Duration::from_millis(150);
/// Push early anyway once the text grew this much, so a fast model keeps
/// typing on screen instead of waiting out the interval.
const DRAFT_CHARS_STEP: usize = 24;
/// `sendMessageDraft` accepts 4096 characters; leave room for the ellipse.
const DRAFT_MAX_CHARS: usize = 4000;

pub struct MessageTool {
    target: Target,
    /// The draft preview of the call the model is writing. The stream and the
    /// dispatch both touch it, and a `message` tool instance is per turn, so a
    /// mutex is enough.
    draft: Mutex<DraftState>,
}

#[derive(Default)]
struct DraftState {
    /// The argument JSON written so far for the call in flight.
    args: String,
    /// Which tool call `args` belongs to. Parallel calls stream interleaved, so
    /// a fragment from another call starts over instead of corrupting this
    /// one's JSON.
    index: Option<usize>,
    /// The id of the draft being written; `sendMessageDraft` requires nonzero.
    id: u32,
    /// The draft the channel's inbound side can stop. `None` on a channel that
    /// does not track drafts.
    handle: Option<Arc<crate::channel::draft::DraftHandle>>,
    /// The empty "Thinking…" draft already went out for this call.
    placeholder_shown: bool,
    pushed_at: Option<Instant>,
    pushed_chars: usize,
}

impl MessageTool {
    pub fn new(sender: Arc<dyn ChannelSender>) -> Self {
        Self {
            target: Target::Fixed(sender),
            draft: Mutex::new(DraftState::default()),
        }
    }

    /// A router view: the destination is chosen per call by `thread`.
    pub fn threaded(outbound: Arc<dyn Outbound>) -> Self {
        Self {
            target: Target::Threaded(outbound),
            draft: Mutex::new(DraftState::default()),
        }
    }

    /// The fixed prefix of a successful `send` result. The transcript backfill
    /// (§8.3) lifts the platform id out of this exact text, so it must stay
    /// stable.
    pub(crate) const SENT_PREFIX: &str = "sent message ";

    /// Lift the platform message id out of a successful `send` result, for the
    /// transcript backfill (§8.3). `None` for `edit` results and for any other
    /// tool output.
    pub(crate) fn sent_message_id_of(response: &ToolResponse) -> Option<String> {
        if response.fn_name.as_deref() != Some(MessageTool::NAME) {
            return None;
        }

        response
            .content
            .strip_prefix(Self::SENT_PREFIX)
            .filter(|id| !id.is_empty())
            .map(str::to_string)
    }

    /// Resolve `reply_to` (a projection id such as `m42`) into the handle
    /// this channel needs to quote it.
    ///
    /// Only messages the gateway has stored can be quoted: the tool never
    /// turns a bare platform id from the model into a quote anchor.
    async fn reply_anchor(
        &self,
        ctx: &ToolContext,
        reply_to: &str,
        quote: Option<String>,
        thread: Option<&ThreadId>,
    ) -> Result<ReplyAnchor> {
        let id = message_id_of(reply_to)?;
        let db = ctx.db.as_ref().ok_or_else(|| {
            anyhow!("cannot quote message `{reply_to}`: this session has no gateway database")
        })?;

        let stored = db.get_event(id).await?.ok_or_else(|| {
            anyhow!("no message `{reply_to}`: only quote ids the runtime context showed you")
        })?;

        let EventOrigin::Platform(platform) = &stored.event.origin else {
            return Err(anyhow!(
                "message `{reply_to}` did not come from a channel, so there is nothing to quote"
            ));
        };

        let key = match &self.target {
            Target::Fixed(sender) => {
                // A fixed sender only speaks to one chat, and platform ids
                // are only meaningful inside the chat they came from.
                if let Some(bound) = ctx.session_key.parse()
                    && platform.target != bound
                {
                    return Err(anyhow!(
                        "message `{reply_to}` belongs to another conversation, so it cannot be quoted here"
                    ));
                }

                sender.reply_key(platform)
            }
            Target::Threaded(outbound) => {
                let thread = thread.ok_or_else(|| {
                    anyhow!("thread is required: the router must name the thread it sends to")
                })?;

                if db.event_thread(id).await?.as_deref() != Some(thread.as_str()) {
                    return Err(anyhow!("message `{reply_to}` is not in thread `{thread}`"));
                }

                outbound.reply_key(thread, platform).await?
            }
        };

        let key = key.ok_or_else(|| {
            anyhow!("cannot quote message `{reply_to}`: this channel has no reply handle for it")
        })?;

        Ok(ReplyAnchor::new(key).with_quote(quote))
    }

    /// Record the handle the platform gave a message this tool just sent, so
    /// a later quote of it still has its text.
    async fn remember_sent(
        &self,
        ctx: &ToolContext,
        thread: Option<&ThreadId>,
        text: &str,
        sent: &SentMessage,
    ) {
        let (Some(db), Some(ref_key)) = (ctx.db.as_ref(), sent.ref_key.as_deref()) else {
            return;
        };

        let target = match (&self.target, thread) {
            (Target::Fixed(_), _) => ctx.session_key.parse(),
            (Target::Threaded(_), Some(thread)) => match db.thread_target(thread).await {
                Ok(target) => target,
                Err(error) => {
                    tracing::warn!(target: "quotes", "reading the thread target failed: {error:#}");
                    None
                }
            },
            (Target::Threaded(_), None) => None,
        };

        let Some(target) = target else {
            return;
        };

        if let Err(error) = db.record_sent_quote(&target, ref_key, text).await {
            tracing::warn!(
                target: "quotes",
                "recording a sent message's quote handle failed: {error:#}"
            );
        }
    }

    fn thread_arg(&self, thread: Option<String>) -> Result<ThreadId> {
        match &self.target {
            Target::Fixed(_) => Ok(ThreadId::from(thread.unwrap_or_default())),
            Target::Threaded(_) => thread
                .filter(|thread| !thread.is_empty())
                .map(ThreadId::from)
                .ok_or_else(|| {
                    anyhow!("thread is required: the router must name the thread it sends to")
                }),
        }
    }
}

impl MessageTool {
    /// The render format of the channel this tool writes to. `None` for a
    /// threaded view: it serves many threads, and the format is a per-thread
    /// channel property the tool cannot read synchronously.
    fn format(&self) -> Option<TextFormat> {
        match &self.target {
            Target::Fixed(sender) => Some(sender.format()),
            Target::Threaded(_) => None,
        }
    }

    /// The sender that can show a live draft, when this view talks to one
    /// chat that supports it. The threaded (router) view serves many threads
    /// with different formats, so it never previews.
    fn draft_sender(&self) -> Option<&Arc<dyn ChannelSender>> {
        match &self.target {
            Target::Fixed(sender) if sender.supports_drafts() => Some(sender),
            _ => None,
        }
    }

    /// The registry the channel's inbound side shares, when a stop press can
    /// reach this draft.
    fn draft_registry(&self) -> Option<&Arc<crate::channel::draft::DraftRegistry>> {
        match &self.target {
            Target::Fixed(sender) => sender.draft_registry(),
            Target::Threaded(_) => None,
        }
    }

    /// Append one streamed fragment and decide whether the draft should be
    /// refreshed now. `None` means: not yet, not this call's fragment, or
    /// nothing readable has been written yet.
    fn next_preview(&self, index: usize, delta: &str) -> Option<(u32, String)> {
        let mut state = self.draft.lock().unwrap();
        match state.index {
            Some(current) if current != index => return None,
            Some(_) => {}
            None => {
                state.index = Some(index);
                state.placeholder_shown = false;
                state.pushed_at = None;
                state.pushed_chars = 0;
                match self.draft_registry() {
                    Some(registry) => {
                        let handle = registry.start();
                        state.id = handle.id();
                        state.handle = Some(handle);
                    }
                    None => {
                        state.id += 1;
                        state.handle = None;
                    }
                }
            }
        }

        // The reader pressed stop: no more previews, and the reply will not be
        // sent (see `call`).
        if state
            .handle
            .as_ref()
            .is_some_and(|handle| handle.is_stopped())
        {
            return None;
        }
        state.args.push_str(delta);

        // An `edit` replaces a message the reader already has; previewing its
        // text as a fresh draft would look like a new message arriving.
        if !previews_a_send(&state.args) {
            return None;
        }

        let plain = partial_text_prefix(&state.args)
            .as_deref()
            .map(to_plain_text)
            .unwrap_or_default();
        let mut text: String = plain.chars().take(DRAFT_MAX_CHARS).collect();
        if text.chars().count() < plain.chars().count() {
            text.push('…');
        }

        // No text yet: an empty draft is Telegram's "Thinking…" placeholder.
        // It goes out once per call and does not arm the throttle, so the
        // first real words still show up immediately.
        if text.trim().is_empty() {
            if state.placeholder_shown {
                return None;
            }
            state.placeholder_shown = true;
            return Some((state.id, String::new()));
        }

        let chars = text.chars().count();
        if let Some(pushed_at) = state.pushed_at
            && pushed_at.elapsed() < DRAFT_INTERVAL
            && chars < state.pushed_chars + DRAFT_CHARS_STEP
        {
            return None;
        }

        state.pushed_at = Some(Instant::now());
        state.pushed_chars = chars;
        Some((state.id, text))
    }

    /// The call arrived: the real message replaces the draft, so the next
    /// fragment belongs to a fresh one.
    fn finish_draft(&self) {
        let mut state = self.draft.lock().unwrap();
        if let Some(handle) = state.handle.take()
            && let Some(registry) = self.draft_registry()
        {
            registry.finish(handle.id());
        }
        state.index = None;
        state.args.clear();
        state.placeholder_shown = false;
        state.pushed_at = None;
        state.pushed_chars = 0;
    }

    /// Whether the reader pressed stop on the draft this call streamed.
    fn draft_was_stopped(&self) -> bool {
        self.draft
            .lock()
            .unwrap()
            .handle
            .as_ref()
            .is_some_and(|handle| handle.is_stopped())
    }

    /// What `text` should say about rendering. It has to match what the send
    /// path does, or the model writes markers the reader sees literally.
    fn text_description(&self) -> &'static str {
        match self.format() {
            Some(TextFormat::Plain) => {
                "Message body, sent as plain text: no markdown is rendered. Required for both actions and must be non-empty."
            }
            Some(TextFormat::Markdown) => {
                "Message body, rendered as markdown: **bold**, *italic*, lists, `code`, and > quotes work; tables do not. Required for both actions and must be non-empty."
            }
            Some(TextFormat::Rich) => {
                "Message body, rendered as GitHub-Flavored Markdown: headings, lists, **bold**, `code` fences, > quotes, and tables (a `| a | b |` row over a `|---|---|` row) are formatted. Required for both actions and must be non-empty."
            }
            None => {
                "Message body. The target thread's channel renders it as markdown where it supports it and falls back to plain text otherwise. Required for both actions and must be non-empty."
            }
        }
    }
}

/// Parse a projection message id such as `m42` into the stored event id.
fn message_id_of(text: &str) -> Result<EventId> {
    text.strip_prefix('m')
        .and_then(|digits| digits.parse::<u64>().ok())
        .map(EventId)
        .ok_or_else(|| anyhow!("`{text}` is not a message id like `m42`"))
}

impl Tool for MessageTool {
    type Args = MessageToolArgs;
    const NAME: &'static str = "message";
    const GROUP: ToolGroup = ToolGroup::Outbound;

    fn description(&self) -> &str {
        match self.target {
            Target::Fixed(_) => {
                "Send or edit a message in the current conversation. action=send posts text; action=edit replaces the text of the message_id returned by an earlier send. Pass reply_to with a message id to quote that message; when a message header carries q=\"mN\", N is the id of the message it answers. The destination is fixed to the conversation this turn came from; you cannot target another chat."
            }
            Target::Threaded(_) => {
                "Send or edit a message in a thread. action=send posts text to the thread named by thread; action=edit replaces the text of message_id in that thread. Pass reply_to with a message id to quote that message in the same thread; when a message header carries q=\"mN\", N is the id of the message it answers. Every send must name its thread: you are the only voice, and you serve many threads."
            }
        }
    }

    fn system_description(&self) -> &str {
        match self.target {
            Target::Fixed(_) => {
                "Reply to the user by calling the message tool; on this channel the plain output is a private draft and is never delivered on its own."
            }
            Target::Threaded(_) => {
                "You are the only session allowed to speak. Call the message tool with an explicit thread to reply; plain output is never delivered. Workers report to you instead of speaking."
            }
        }
    }

    fn on_args_delta<'a>(&'a self, index: usize, delta: &'a str) -> super::BoxedFuture<'a, ()> {
        Box::pin(async move {
            let Some(sender) = self.draft_sender() else {
                return;
            };
            let Some((draft_id, text)) = self.next_preview(index, delta) else {
                return;
            };

            // One line per push makes the preview observable: whether the
            // placeholder went out first, and how much text each refresh held.
            tracing::debug!(
                target: "message",
                draft = draft_id,
                chars = text.chars().count(),
                placeholder = text.is_empty(),
                "draft preview",
            );

            // A preview is best effort: the message the user is owed is the
            // one `call` sends, and a failed draft must not fail the turn.
            if let Err(error) = sender.send_draft(draft_id, &text).await {
                tracing::debug!(target: "message", "draft preview failed: {error:#}");
            }
        })
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
          "type": "object",
          "properties": {
            "action": {
              "type": "string",
              "enum": ["send", "edit"],
              "description": "Use send to post a new message; edit updates a message you already sent."
            },
            "text": {
              "type": "string",
              "description": self.text_description(),
            },
            "message_id": {
              "type": "string",
              "description": "Id returned by an earlier send. Required for edit, ignored for send."
            },
            "reply_to": {
              "type": "string",
              "description": "Quote the message with this gateway id (for example m42, from a block header). Only messages you were shown can be quoted."
            },
            "quote": {
              "type": "string",
              "description": "Exact text to show inside the quote block; requires reply_to. Channels without snippet support (QQ) quote the whole message instead."
            },
            "thread": {
              "type": "string",
              "description": "Thread id from the runtime context (for example telegram:group:default:-100:topic%3A42). Required when sending as the router."
            }
          },
          "required": ["action", "text"]
        })
    }

    fn call<'a>(
        &'a self,
        args: Self::Args,
        ctx: ToolContext,
    ) -> super::BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            // Stopping the streamed preview is a request to stop the reply,
            // not just the animation: sending it anyway would ignore the one
            // thing the reader asked for.
            if self.draft_was_stopped() {
                self.finish_draft();
                return Err(anyhow!(
                    "the reader stopped this reply while it was streaming; it was not sent, and you should not resend it"
                ));
            }

            // The real message is replacing the draft, so a later call starts
            // a new one instead of appending to this call's arguments.
            self.finish_draft();

            let text = args.text.clone().unwrap_or_default();
            if text.is_empty() {
                return Err(anyhow!("text is empty"));
            }

            match args.action.as_str() {
                "send" => {
                    let thread = match &self.target {
                        Target::Fixed(_) => None,
                        Target::Threaded(_) => Some(self.thread_arg(args.thread.clone())?),
                    };

                    if let (Some(thread), Some(db)) = (thread.as_ref(), ctx.db.as_deref()) {
                        crate::tools::scope_access::ScopeAccess::new(db, &ctx.scope)
                            .permits_thread(thread)
                            .await?;
                    }

                    let reply = match args.reply_to.as_deref().filter(|id| !id.is_empty()) {
                        Some(reply_to) => Some(
                            self.reply_anchor(&ctx, reply_to, args.quote.clone(), thread.as_ref())
                                .await?,
                        ),
                        None if args.quote.is_some() => {
                            return Err(anyhow!(
                                "quote requires reply_to: name the message it comes from"
                            ));
                        }
                        None => None,
                    };

                    let sent = match &self.target {
                        Target::Fixed(sender) => sender.send_message(&text, reply.as_ref()).await?,
                        Target::Threaded(outbound) => {
                            let thread = thread
                                .as_ref()
                                .expect("a threaded send resolved its thread");
                            outbound.send(thread, &text, reply.as_ref()).await?
                        }
                    };
                    // QQ returns a handle for the message it just accepted;
                    // remember it so a reply to this message still resolves
                    // to its text.
                    if sent.ref_key.is_some() {
                        self.remember_sent(&ctx, thread.as_ref(), &text, &sent)
                            .await;
                    }
                    Ok(format!("{}{}", Self::SENT_PREFIX, sent.id))
                }
                "edit" => {
                    if args.reply_to.is_some() || args.quote.is_some() {
                        return Err(anyhow!("reply_to only applies to action `send`"));
                    }

                    let message_id = args
                        .message_id
                        .filter(|id| !id.is_empty())
                        .ok_or_else(|| anyhow!("message_id is required for action `edit`"))?;
                    match &self.target {
                        Target::Fixed(sender) => sender.edit_message(&message_id, &text).await?,
                        Target::Threaded(outbound) => {
                            let thread = self.thread_arg(args.thread)?;
                            if let Some(db) = ctx.db.as_deref() {
                                crate::tools::scope_access::ScopeAccess::new(db, &ctx.scope)
                                    .permits_thread(&thread)
                                    .await?;
                            }
                            outbound.edit(&thread, &message_id, &text).await?
                        }
                    }
                    Ok(format!("edited message {message_id}"))
                }
                other => Err(anyhow!(
                    "unknown action `{other}` (expected `send` or `edit`)"
                )),
            }
        })
    }
}

/// Read the `text` string out of a tool call's argument JSON, as far as the
/// stream has written it. Only the value of a closed quote is readable, so a
/// half-written escape or object simply yields the prefix so far.
fn partial_text_prefix(args: &str) -> Option<String> {
    partial_string_field(args, "text")
}

/// Whether the arguments streamed so far belong to a `send` call. Nothing is
/// known before `action` starts, and a prefix of it that cannot become `send`
/// (`"e"` for `edit`) settles it early.
fn previews_a_send(args: &str) -> bool {
    let Some(action) = partial_string_field(args, "action") else {
        return false;
    };

    !action.is_empty() && "send".starts_with(action.as_str())
}

/// The value of a top-level string field, as far as the argument JSON has
/// arrived. `None` means the field itself has not started.
fn partial_string_field(args: &str, key: &str) -> Option<String> {
    let needle = format!("\"{key}\"");
    let start = args.find(&needle)?;
    let rest: Vec<char> = args[start + needle.len()..].chars().collect();
    let colon = rest.iter().position(|c| *c == ':')?;
    let mut i = colon + 1;
    while rest.get(i).is_some_and(|c| c.is_whitespace()) {
        i += 1;
    }
    if rest.get(i) != Some(&'"') {
        return None;
    }
    i += 1;

    let mut out = String::new();
    while i < rest.len() {
        match rest[i] {
            '"' => break,
            '\\' => {
                i += 1;
                let Some(&escape) = rest.get(i) else {
                    break;
                };
                match escape {
                    'n' => out.push('\n'),
                    't' => out.push('\t'),
                    'r' => out.push('\r'),
                    'b' => out.push('\u{8}'),
                    'f' => out.push('\u{c}'),
                    'u' => {
                        let Some(code) = hex4(&rest, &mut i) else {
                            break;
                        };
                        if let Some(character) =
                            combine_surrogates(code, &rest, &mut i).and_then(char::from_u32)
                        {
                            out.push(character);
                        }
                    }
                    other => out.push(other),
                }
                i += 1;
            }
            character => {
                out.push(character);
                i += 1;
            }
        }
    }

    Some(out)
}

/// A character outside the BMP arrives as a surrogate pair, and only the
/// pair is a character: a lone high half is dropped instead of rendered as
/// a replacement glyph.
fn combine_surrogates(code: u32, chars: &[char], i: &mut usize) -> Option<u32> {
    if !(0xD800..0xDC00).contains(&code) {
        return Some(code);
    }
    if chars.get(*i + 1) != Some(&'\\') || chars.get(*i + 2) != Some(&'u') {
        return None;
    }
    *i += 2;
    let low = hex4(chars, i)?;
    if !(0xDC00..0xE000).contains(&low) {
        return None;
    }

    Some(0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00))
}

/// Read four hex digits starting at `i + 1` and advance `i` past them.
fn hex4(chars: &[char], i: &mut usize) -> Option<u32> {
    let mut code = 0;
    for _ in 0..4 {
        *i += 1;
        code = code * 16 + chars.get(*i)?.to_digit(16)?;
    }
    Some(code)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use crate::llm::{ToolCall, ToolResponse};
    use serde_json::json;

    use super::*;
    use crate::channel::sender::testing::{MockChannelSender, RecordedReply};
    use crate::channel::sender::{OutboundFile, SentMessage};
    use crate::channel::{Channel, DeliveryTarget, SessionKey};
    use crate::database::Database;
    use crate::event::{ActorRef, Delivery, Envelope, Event, Part, PlatformKind, Timestamp};
    use crate::tools::{BoxedFuture, ToolContext, ToolRouter};

    fn router(sender: Arc<MockChannelSender>) -> ToolRouter {
        let mut router = ToolRouter::new();
        router.register(MessageTool::new(sender)).unwrap();
        router
    }

    async fn call_with(
        router: &ToolRouter,
        ctx: &crate::tools::ToolContext,
        args: serde_json::Value,
    ) -> ToolResponse {
        router
            .dispatch(
                ctx,
                &ToolCall {
                    call_id: "call_1".to_string(),
                    fn_name: MessageTool::NAME.to_string(),
                    fn_arguments: args,
                    thought_signatures: None,
                },
            )
            .await
    }

    async fn call(router: &ToolRouter, args: serde_json::Value) -> ToolResponse {
        call_with(router, &crate::tools::test_context(), args).await
    }

    async fn dispatch(sender: &Arc<MockChannelSender>, args: serde_json::Value) -> ToolResponse {
        call(&router(sender.clone()), args).await
    }

    #[derive(Default)]
    struct MockOutbound {
        sent: Mutex<Vec<(String, String)>>,
        sent_replies: Mutex<Vec<RecordedReply>>,
        edits: Mutex<Vec<(String, String, String)>>,
    }

    impl MockOutbound {
        fn new() -> Arc<Self> {
            Arc::new(Self::default())
        }
    }

    impl Outbound for MockOutbound {
        fn send<'a>(
            &'a self,
            thread: &'a ThreadId,
            text: &'a str,
            reply: Option<&'a ReplyAnchor>,
        ) -> BoxedFuture<'a, Result<SentMessage>> {
            Box::pin(async move {
                self.sent
                    .lock()
                    .unwrap()
                    .push((thread.to_string(), text.to_string()));
                self.sent_replies
                    .lock()
                    .unwrap()
                    .push(reply.map(|anchor| (anchor.key.clone(), anchor.quote.clone())));
                Ok(SentMessage::new("out_1"))
            })
        }

        fn reply_key<'a>(
            &'a self,
            _thread: &'a ThreadId,
            event: &'a crate::event::PlatformEvent,
        ) -> BoxedFuture<'a, Result<Option<String>>> {
            Box::pin(async move { Ok(event.message_id.clone()) })
        }

        fn edit<'a>(
            &'a self,
            thread: &'a ThreadId,
            message_id: &'a str,
            text: &'a str,
        ) -> BoxedFuture<'a, Result<()>> {
            Box::pin(async move {
                self.edits.lock().unwrap().push((
                    thread.to_string(),
                    message_id.to_string(),
                    text.to_string(),
                ));
                Ok(())
            })
        }

        fn send_file<'a>(
            &'a self,
            _thread: &'a ThreadId,
            _file: OutboundFile<'a>,
        ) -> BoxedFuture<'a, Result<SentMessage>> {
            Box::pin(async move { Err(anyhow!("this mock sends text only")) })
        }

        fn file_limit<'a>(&'a self, _thread: &'a ThreadId) -> BoxedFuture<'a, Result<usize>> {
            Box::pin(async move { Ok(0) })
        }
    }

    #[tokio::test]
    async fn send_delivers_through_the_sender() {
        let sender = MockChannelSender::new();

        let response = dispatch(&sender, json!({"action": "send", "text": "hello there"})).await;

        assert_eq!(response.content, "sent message msg_1");
        assert_eq!(sender.sent().len(), 1);
        assert_eq!(sender.sent()[0].id, "msg_1");
        assert_eq!(sender.sent()[0].text, "hello there");
    }

    #[tokio::test]
    async fn edit_updates_an_existing_message() {
        let sender = MockChannelSender::new();

        let response = dispatch(
            &sender,
            json!({"action": "edit", "message_id": "msg_9", "text": "rewritten"}),
        )
        .await;

        assert_eq!(response.content, "edited message msg_9");
        assert_eq!(
            sender.edits(),
            vec![("msg_9".to_string(), "rewritten".to_string())]
        );
        assert!(sender.sent().is_empty());
    }

    #[tokio::test]
    async fn empty_text_is_rejected_before_reaching_the_sender() {
        let sender = MockChannelSender::new();

        let response = dispatch(&sender, json!({"action": "send", "text": ""})).await;

        assert_eq!(
            response.content,
            r#"{"error":"execution failed: text is empty","tool":"message"}"#
        );
        assert!(sender.sent().is_empty());
    }

    #[tokio::test]
    async fn edit_without_message_id_is_rejected() {
        let sender = MockChannelSender::new();

        let response = dispatch(&sender, json!({"action": "edit", "text": "x"})).await;

        assert_eq!(
            response.content,
            "{\"error\":\"execution failed: message_id is required for action `edit`\",\"tool\":\"message\"}"
        );
        assert!(sender.edits().is_empty());
    }

    #[tokio::test]
    async fn unknown_action_is_rejected() {
        let sender = MockChannelSender::new();

        let response = dispatch(&sender, json!({"action": "delete", "text": "x"})).await;

        assert_eq!(
            response.content,
            "{\"error\":\"execution failed: unknown action `delete` (expected `send` or `edit`)\",\"tool\":\"message\"}"
        );
        assert!(sender.sent().is_empty());
    }

    #[test]
    fn declaration_exposes_the_message_tool_name() {
        let router = router(MockChannelSender::new());

        assert_eq!(router.names(), vec!["message"]);
        assert_eq!(router.declarations()[0].name.as_str(), "message");
    }

    #[test]
    fn sent_message_id_is_lifted_only_from_a_successful_send() {
        let send = ToolResponse::new("call_1", "sent message 42").with_fn_name(MessageTool::NAME);
        assert_eq!(
            MessageTool::sent_message_id_of(&send),
            Some("42".to_string())
        );

        let edit = ToolResponse::new("call_2", "edited message 42").with_fn_name(MessageTool::NAME);
        assert_eq!(MessageTool::sent_message_id_of(&edit), None);

        let other_tool = ToolResponse::new("call_3", "sent message 42").with_fn_name("read");
        assert_eq!(MessageTool::sent_message_id_of(&other_tool), None);

        let empty_id = ToolResponse::new("call_4", "sent message ").with_fn_name(MessageTool::NAME);
        assert_eq!(MessageTool::sent_message_id_of(&empty_id), None);
    }

    #[tokio::test]
    async fn a_threaded_send_names_its_thread() {
        let outbound = MockOutbound::new();
        let mut router = ToolRouter::new();
        router
            .register(MessageTool::threaded(outbound.clone()))
            .unwrap();

        let response = call(
            &router,
            json!({"action": "send", "text": "hi", "thread": "telegram:group:default:-100:topic%3A42"}),
        )
        .await;

        assert_eq!(response.content, "sent message out_1");
        assert_eq!(
            outbound.sent.lock().unwrap().clone(),
            vec![(
                "telegram:group:default:-100:topic%3A42".to_string(),
                "hi".to_string()
            )]
        );
    }

    #[tokio::test]
    async fn a_threaded_send_without_a_thread_is_rejected() {
        let outbound = MockOutbound::new();
        let mut router = ToolRouter::new();
        router
            .register(MessageTool::threaded(outbound.clone()))
            .unwrap();

        let response = call(&router, json!({"action": "send", "text": "hi"})).await;

        assert_eq!(
            response.content,
            "{\"error\":\"execution failed: thread is required: the router must name the thread it sends to\",\"tool\":\"message\"}"
        );
        assert!(outbound.sent.lock().unwrap().is_empty());
    }

    fn telegram_event(chat: &str, message_id: Option<&str>) -> Event {
        Event {
            delivery: Delivery::Durable,
            origin: EventOrigin::Platform(Box::new(crate::event::PlatformEvent {
                kind: PlatformKind::Message,
                target: DeliveryTarget::direct(Channel::Telegram, "default", chat),
                envelope: Envelope {
                    sender: ActorRef::new("u1"),
                    sender_platform_id: "u1".to_string(),
                    sender_name: None,
                    sender_is_bot: false,
                    bot: None,
                    date: Timestamp::now(),
                    edit_date: None,
                    reply_to: None,
                    external_reply: None,
                    quote: None,
                    forward: None,
                    mentions: vec![],
                    reply_markup: None,
                },
                parts: vec![Part::Text {
                    text: "quoted text".to_string(),
                    entities: vec![],
                }],
                message_id: message_id.map(str::to_string),
                platform_ref: None,
                quote_ref: None,
                thread: None,
                dedup: None,
                raw: None,
            })),
        }
    }

    async fn stored(db: &Arc<Database>, event: &Event) -> EventId {
        match db.append_event(event).await.unwrap() {
            crate::database::events::AppendOutcome::Appended(id) => id,
            other => panic!("expected a fresh event, got {other:?}"),
        }
    }

    fn context_with_db(db: Arc<Database>, session_key: &str) -> ToolContext {
        let mut ctx = crate::tools::test_context();
        ctx.db = Some(db);
        ctx.session_key = SessionKey::from(session_key);
        ctx
    }

    #[tokio::test]
    async fn send_quotes_the_message_named_by_reply_to() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let id = stored(&db, &telegram_event("chat-1", Some("777"))).await;
        let sender = MockChannelSender::new();
        let ctx = context_with_db(db, "agent:main:telegram:default:direct:chat-1");

        let response = call_with(
            &router(sender.clone()),
            &ctx,
            json!({
                "action": "send",
                "text": "ok",
                "reply_to": format!("m{}", id.0),
                "quote": "the first half",
            }),
        )
        .await;

        assert_eq!(response.content, "sent message msg_1");
        assert_eq!(
            sender.replies(),
            vec![Some((
                "777".to_string(),
                Some("the first half".to_string())
            ))]
        );
    }

    #[tokio::test]
    async fn a_reply_without_a_quote_carries_no_snippet() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let id = stored(&db, &telegram_event("chat-1", Some("777"))).await;
        let sender = MockChannelSender::new();
        let ctx = context_with_db(db, "agent:main:telegram:default:direct:chat-1");

        call_with(
            &router(sender.clone()),
            &ctx,
            json!({"action": "send", "text": "ok", "reply_to": format!("m{}", id.0)}),
        )
        .await;

        assert_eq!(sender.replies(), vec![Some(("777".to_string(), None))]);
    }

    #[tokio::test]
    async fn a_quote_without_reply_to_is_rejected() {
        let sender = MockChannelSender::new();

        let response = dispatch(
            &sender,
            json!({"action": "send", "text": "x", "quote": "bit"}),
        )
        .await;

        assert_eq!(
            response.content,
            "{\"error\":\"execution failed: quote requires reply_to: name the message it comes from\",\"tool\":\"message\"}"
        );
        assert!(sender.sent().is_empty());
    }

    #[tokio::test]
    async fn an_unstored_reply_id_is_rejected() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let sender = MockChannelSender::new();
        let ctx = context_with_db(db, "agent:main:telegram:default:direct:chat-1");

        let response = call_with(
            &router(sender.clone()),
            &ctx,
            json!({"action": "send", "text": "x", "reply_to": "m999"}),
        )
        .await;

        assert_eq!(
            response.content,
            "{\"error\":\"execution failed: no message `m999`: only quote ids the runtime context showed you\",\"tool\":\"message\"}"
        );
        assert!(sender.sent().is_empty());
    }

    #[tokio::test]
    async fn a_malformed_reply_id_names_the_expected_shape() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let sender = MockChannelSender::new();
        let ctx = context_with_db(db, "agent:main:telegram:default:direct:chat-1");

        let response = call_with(
            &router(sender.clone()),
            &ctx,
            json!({"action": "send", "text": "x", "reply_to": "abc"}),
        )
        .await;

        assert_eq!(
            response.content,
            "{\"error\":\"execution failed: `abc` is not a message id like `m42`\",\"tool\":\"message\"}"
        );
    }

    #[tokio::test]
    async fn a_message_from_another_chat_cannot_be_quoted() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let id = stored(&db, &telegram_event("chat-2", Some("777"))).await;
        let sender = MockChannelSender::new();
        let ctx = context_with_db(db, "agent:main:telegram:default:direct:chat-1");

        let response = call_with(
            &router(sender.clone()),
            &ctx,
            json!({"action": "send", "text": "x", "reply_to": format!("m{}", id.0)}),
        )
        .await;

        assert_eq!(
            response.content,
            format!(
                "{{\"error\":\"execution failed: message `m{}` belongs to another conversation, so it cannot be quoted here\",\"tool\":\"message\"}}",
                id.0
            )
        );
        assert!(sender.sent().is_empty());
    }

    #[tokio::test]
    async fn a_message_without_a_reply_handle_cannot_be_quoted() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let id = stored(&db, &telegram_event("chat-1", None)).await;
        let sender = MockChannelSender::new();
        let ctx = context_with_db(db, "agent:main:telegram:default:direct:chat-1");

        let response = call_with(
            &router(sender.clone()),
            &ctx,
            json!({"action": "send", "text": "x", "reply_to": format!("m{}", id.0)}),
        )
        .await;

        assert_eq!(
            response.content,
            format!(
                "{{\"error\":\"execution failed: cannot quote message `m{}`: this channel has no reply handle for it\",\"tool\":\"message\"}}",
                id.0
            )
        );
    }

    #[tokio::test]
    async fn edit_rejects_a_reply_anchor() {
        let sender = MockChannelSender::new();

        let response = dispatch(
            &sender,
            json!({"action": "edit", "message_id": "msg_9", "text": "x", "reply_to": "m1"}),
        )
        .await;

        assert_eq!(
            response.content,
            "{\"error\":\"execution failed: reply_to only applies to action `send`\",\"tool\":\"message\"}"
        );
        assert!(sender.edits().is_empty());
    }

    #[tokio::test]
    async fn a_sent_message_records_the_handle_the_platform_returned() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let sender = MockChannelSender::new();
        sender.report_ref_key(Some("REFIDX_sent==".to_string()));
        let ctx = context_with_db(db.clone(), "agent:main:qq:default:direct:chat-1");

        let response = call_with(
            &router(sender.clone()),
            &ctx,
            json!({"action": "send", "text": "你好"}),
        )
        .await;

        assert_eq!(response.content, "sent message msg_1");
        let target = DeliveryTarget::direct(Channel::QQ, "default", "chat-1");
        let quote = db
            .quote_at(&target, "REFIDX_sent==")
            .await
            .unwrap()
            .expect("a recorded send");
        assert_eq!(quote.text, "你好");
        assert_eq!(quote.event_id, None);
    }

    #[tokio::test]
    async fn a_send_without_a_handle_records_nothing() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let sender = MockChannelSender::new();
        let ctx = context_with_db(db.clone(), "agent:main:qq:default:direct:chat-1");

        call_with(
            &router(sender.clone()),
            &ctx,
            json!({"action": "send", "text": "你好"}),
        )
        .await;

        let target = DeliveryTarget::direct(Channel::QQ, "default", "chat-1");
        assert!(db.quote_at(&target, "msg_1").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn the_router_quotes_inside_the_named_thread() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let event = telegram_event("chat-1", Some("777"));
        let id = stored(&db, &event).await;
        let thread = db.ensure_thread(&event).await.unwrap().unwrap();
        db.record_chat_scope("telegram:direct:default:chat-1", "owner", "owner")
            .await
            .unwrap();
        let outbound = MockOutbound::new();
        let mut router = ToolRouter::new();
        router
            .register(MessageTool::threaded(outbound.clone()))
            .unwrap();
        let ctx = context_with_db(db, "agent:main:webui:default:direct:router");

        let response = call_with(
            &router,
            &ctx,
            json!({
                "action": "send",
                "text": "x",
                "thread": thread.as_str(),
                "reply_to": format!("m{}", id.0),
            }),
        )
        .await;

        assert_eq!(response.content, "sent message out_1");
        assert_eq!(
            outbound.sent_replies.lock().unwrap().as_slice(),
            &[Some(("777".to_string(), None))]
        );
    }

    #[test]
    fn a_streamed_argument_json_yields_the_text_so_far() {
        assert_eq!(
            partial_text_prefix(r#"{"action":"send","text":"你好"#).unwrap(),
            "你好"
        );
        // A raw string keeps the escape as two characters, which is exactly
        // what the provider streams before anything unescapes it.
        assert_eq!(
            partial_text_prefix(r#"{"text":"line\none"#).unwrap(),
            "line\none"
        );
        assert_eq!(
            partial_text_prefix(r#"{"text":"a\u4f60\u597d"#).unwrap(),
            "a你好"
        );
        // A character outside the BMP arrives as a surrogate pair; only the
        // pair is a character.
        assert_eq!(
            partial_text_prefix(r#"{"text":"\ud83d\ude00"#).unwrap(),
            "😀"
        );
        assert_eq!(partial_text_prefix(r#"{"text":"\ud83d"#).unwrap(), "");
        // No value yet: the object has not reached \`text\`, or it is not a string.
        assert!(partial_text_prefix(r#"{"action":"send""#).is_none());
        assert!(partial_text_prefix(r#"{"text": nul"#).is_none());
    }

    #[test]
    fn a_preview_shows_a_placeholder_before_the_first_words() {
        let tool = MessageTool::threaded(MockOutbound::new());

        // The arguments are still `{"`: no action, so nothing is decided and
        // an `edit` is still possible.
        assert!(tool.next_preview(0, "{").is_none());

        // `action` is on its way to `send`: the reader gets Telegram's
        // "Thinking…" placeholder (an empty draft) while the model writes.
        assert_eq!(
            tool.next_preview(0, r#""action":"se"#),
            Some((1, String::new()))
        );

        // Once per call, and it does not arm the throttle: the first words
        // still show up immediately.
        assert!(tool.next_preview(0, r#"nd","#).is_none());
        assert!(tool.next_preview(0, r#""text":""#).is_none());

        let (id, text) = tool
            .next_preview(0, "你好")
            .expect("the first text goes out");
        assert_eq!(id, 1);
        assert_eq!(text, "你好");

        // Same second, barely longer: waiting for the interval keeps the
        // platform from seeing one edit per token.
        assert!(tool.next_preview(0, "，世界").is_none());

        // Growing by a step pushes anyway, so a fast model keeps typing on
        // screen instead of waiting out the interval.
        let long = "字".repeat(30);
        let (again, text) = tool
            .next_preview(0, &long)
            .expect("a whole step of new text goes out");
        assert_eq!(again, 1);
        assert_eq!(text, "你好，世界".to_string() + &long);

        // The next call gets a new draft, so the platform replaces the old one
        // instead of animating between two unrelated messages.
        tool.finish_draft();
        assert_eq!(
            tool.next_preview(0, r#"{"action":"send","text":"新一条"#)
                .map(|p| p.0),
            Some(2)
        );
    }

    #[tokio::test]
    async fn a_streamed_message_call_shows_a_draft() {
        use crate::channel::sender::testing::MockChannelSender;

        let sender = MockChannelSender::with_drafts();
        let mut router = ToolRouter::new();
        router.register(MessageTool::new(sender.clone())).unwrap();

        router
            .on_args_delta(0, "message", r#"{"action":"send","text":"先"#)
            .await;

        // A short follow-up waits for the interval; a whole step of text does
        // not, so a fast model keeps typing on screen.
        let tail = "写这一点".repeat(8);
        router.on_args_delta(0, "message", &tail).await;

        let drafts = sender.drafts();
        assert_eq!(drafts.len(), 2, "short fragments are coalesced");
        assert_eq!(drafts[0], (1, "先".to_string()));
        assert_eq!(
            drafts[1],
            (1, "先".to_string() + &tail),
            "the same draft grows instead of a new one appearing"
        );
    }

    #[tokio::test]
    async fn a_threaded_view_never_shows_a_draft() {
        use crate::channel::sender::testing::MockChannelSender;

        // The router serves many threads with different formats, so there is no
        // single chat to preview into.
        let sender = MockChannelSender::with_drafts();
        let tool = MessageTool::threaded(MockOutbound::new());

        tool.on_args_delta(0, r#"{"action":"send","text":"先写"#)
            .await;

        assert!(sender.drafts().is_empty());
    }

    #[test]
    fn a_preview_follows_one_call_when_calls_interleave() {
        let tool = MessageTool::threaded(MockOutbound::new());

        let (id, text) = tool
            .next_preview(0, r#"{"action":"send","text":"第一个"#)
            .unwrap();
        assert_eq!((id, text.as_str()), (1, "第一个"));

        // The other call's arguments cannot be appended: the JSON would be
        // garbage, and one chat cannot show two drafts at once.
        assert!(
            tool.next_preview(1, r#"{"action":"send","text":"第二个"#)
                .is_none()
        );
    }

    #[test]
    fn a_long_preview_is_cut_with_an_ellipsis() {
        let tool = MessageTool::threaded(MockOutbound::new());
        let body = "字".repeat(DRAFT_MAX_CHARS + 500);

        let (_, text) = tool
            .next_preview(0, &format!(r#"{{"action":"send","text":"{body}"#))
            .unwrap();

        assert_eq!(text.chars().count(), DRAFT_MAX_CHARS + 1);
        assert!(text.ends_with('…'));
    }

    #[test]
    fn a_preview_shows_plain_text_not_markers() {
        let tool = MessageTool::threaded(MockOutbound::new());

        let (_, text) = tool
            .next_preview(0, r#"{"action":"send","text":"**粗体**"#)
            .unwrap();

        assert_eq!(text, "粗体");
    }

    #[test]
    fn an_edit_call_never_previews() {
        // The reader already has the message this replaces; a draft of the new
        // text would look like a second message arriving before the edit.
        let editing = MessageTool::threaded(MockOutbound::new());
        assert!(
            editing
                .next_preview(0, r#"{"action":"edit","text":"改过的话"#)
                .is_none()
        );

        // A partial `action` settles it just as early: `"e"` cannot become
        // `send`.
        let partial = MessageTool::threaded(MockOutbound::new());
        assert!(partial.next_preview(0, r#"{"action":"e"#).is_none());
    }

    #[tokio::test]
    async fn a_streamed_send_shows_the_placeholder_first() {
        use crate::channel::sender::testing::MockChannelSender;

        let sender = MockChannelSender::with_drafts();
        let mut router = ToolRouter::new();
        router.register(MessageTool::new(sender.clone())).unwrap();

        // The model has picked `send` but has not written a word yet.
        router
            .on_args_delta(0, "message", r#"{"action":"send","#)
            .await;

        assert_eq!(sender.drafts(), vec![(1, String::new())]);
    }

    #[tokio::test]
    async fn stopping_the_draft_stops_the_reply() {
        use crate::channel::draft::DraftRegistry;

        let registry = DraftRegistry::new();
        let sender = MockChannelSender::with_draft_registry(registry.clone());
        let mut router = ToolRouter::new();
        router.register(MessageTool::new(sender.clone())).unwrap();

        router
            .on_args_delta(0, "message", r#"{"action":"send","text":"先写"#)
            .await;
        assert_eq!(sender.drafts().len(), 1);

        // The poller heard the press and marked the draft it named.
        assert!(registry.stop(1));

        let tail = "一点".repeat(20);
        router.on_args_delta(0, "message", &tail).await;
        assert_eq!(sender.drafts().len(), 1, "a stopped draft is not redrawn");

        // Sending anyway would be the one thing the reader asked not to happen.
        let response = call(&router, json!({"action": "send", "text": "先写" })).await;
        assert_eq!(
            response.content,
            r#"{"error":"execution failed: the reader stopped this reply while it was streaming; it was not sent, and you should not resend it","tool":"message"}"#
        );
        assert!(sender.sent().is_empty());
    }

    #[tokio::test]
    async fn a_stop_for_another_draft_leaves_this_reply_alone() {
        use crate::channel::draft::DraftRegistry;

        let registry = DraftRegistry::new();
        let sender = MockChannelSender::with_draft_registry(registry.clone());
        let mut router = ToolRouter::new();
        router.register(MessageTool::new(sender.clone())).unwrap();

        // Somebody else's draft is stopped; this call's draft keeps its id and
        // its preview.
        registry.start();
        registry.start();
        assert!(registry.stop(2));

        router
            .on_args_delta(0, "message", r#"{"action":"send","text":"继续"#)
            .await;

        assert_eq!(sender.drafts(), vec![(3, "继续".to_string())]);
        let response = call(&router, json!({"action": "send", "text": "继续"})).await;
        assert_eq!(response.content, "sent message msg_1");
    }
}
