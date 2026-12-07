//! Bookkeeping for streamed message drafts the reader can stop.
//!
//! A draft is ephemeral: the channel shows it while the model writes, and the
//! `message` tool replaces it with the real message. When the channel offers a
//! stop button, the inbound side learns the reader pressed it. The registry is
//! where the two ends meet, keyed by a draft id this process hands out.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::channel::sender::ChannelSender;
use crate::channel::text::to_plain_text;

/// One streamed draft: its id, and whether the reader asked for it to stop.
#[derive(Debug)]
pub struct DraftHandle {
    id: u32,
    stopped: AtomicBool,
}

impl DraftHandle {
    /// The id to send with the draft. Never zero, as the Bot API requires.
    pub fn id(&self) -> u32 {
        self.id
    }

    /// The reader pressed stop: no more previews, and the reply is not sent.
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Relaxed)
    }
}

/// The drafts in flight for one channel, and the ids they were given.
#[derive(Debug, Default)]
pub struct DraftRegistry {
    next: AtomicU32,
    live: Mutex<HashMap<u32, Arc<DraftHandle>>>,
}

impl DraftRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Hand out an id for a new draft. Ids are unique for the whole process,
    /// so a stop update names exactly one draft no matter which chat it came
    /// from.
    pub fn start(&self) -> Arc<DraftHandle> {
        let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
        let handle = Arc::new(DraftHandle {
            id,
            stopped: AtomicBool::new(false),
        });

        if let Ok(mut live) = self.live.lock() {
            live.insert(id, handle.clone());
        }

        handle
    }

    /// The reader pressed stop. `false` means the id was not a draft we are
    /// still showing (already sent, already stopped, or from another bot).
    pub fn stop(&self, id: u32) -> bool {
        let handle = self.live.lock().ok().and_then(|mut live| live.remove(&id));

        match handle {
            Some(handle) => {
                handle.stopped.store(true, Ordering::Relaxed);
                true
            }
            None => false,
        }
    }

    /// The draft is over: the real message went out, or the call failed.
    pub fn finish(&self, id: u32) {
        if let Ok(mut live) = self.live.lock() {
            live.remove(&id);
        }
    }

    /// How many drafts are still tracked; a leak here would grow without end.
    pub fn live_count(&self) -> usize {
        self.live.lock().map(|live| live.len()).unwrap_or(0)
    }
}

/// How often a draft may be refreshed, and how much new text makes a refresh
/// worth it before the interval has passed. The real pace comes from the chat's
/// round trip (a preview keeps one request in flight and drops the frames in
/// between), so these only keep a fast link from seeing one request per token.
pub const DRAFT_INTERVAL: Duration = Duration::from_millis(100);
const DRAFT_CHARS_STEP: usize = 12;
/// \`sendMessageDraft\` accepts 4096 characters; leave room for the ellipse.
pub const DRAFT_MAX_CHARS: usize = 4000;
/// How long a call may take to reach its text before the empty "Thinking…"
/// draft goes out. One draft costs a round trip of its own (see
/// `send_draft`), so a reply whose words come first must not spend a frame
/// saying that it is thinking.
pub const DRAFT_PLACEHOLDER_DELAY: Duration = Duration::from_millis(250);

/// Turns a tool call's streamed argument JSON into the drafts to show.
///
/// The tool owns this because the model's plain output is never delivered: the
/// only thing worth previewing is the arguments of the call that will be. The
/// preview is throttled, ends with its call, and stands aside once the reader
/// presses stop.
pub struct DraftPreview {
    /// Whether the arguments so far describe something to preview at all.
    /// \`previews_a_send\` for the outbound \`message\` tool: an \`edit\` would
    /// otherwise show up as a new message that then never arrives.
    gate: fn(&str) -> bool,
    state: Mutex<PreviewState>,
    /// The newest frame that has not reached the chat yet. One request is in
    /// flight at a time and only the latest text is kept: a slow link drops
    /// frames instead of making the model wait, and the chat's own round trip
    /// decides how often the draft refreshes.
    pending: Mutex<Option<Push>>,
    /// Whether a task is already draining `pending`.
    draining: AtomicBool,
    /// Bumped when a call finishes, so a frame queued for it is dropped rather
    /// than arriving after the real message.
    generation: AtomicU64,
}

/// One draft waiting for the request in flight to come back.
struct Push {
    generation: u64,
    sender: Arc<dyn ChannelSender>,
    draft_id: u32,
    text: String,
}

#[derive(Default)]
struct PreviewState {
    /// The argument JSON written so far for the call in flight.
    args: String,
    /// Which tool call \`args\` belongs to. Parallel calls stream interleaved, so
    /// a fragment from another call starts over instead of corrupting this
    /// one's JSON.
    index: Option<usize>,
    /// Whether the draft id and handle for this call have been claimed.
    started: bool,
    /// The id of the draft being written; \`sendMessageDraft\` requires nonzero.
    id: u32,
    /// The draft the channel's inbound side can stop. \`None\` on a channel that
    /// does not track drafts.
    handle: Option<Arc<DraftHandle>>,
    /// The empty "Thinking…" draft already went out for this call.
    placeholder_shown: bool,
    /// When the first fragment of this call arrived. The placeholder waits
    /// `DRAFT_PLACEHOLDER_DELAY` from here, so words that follow quickly are
    /// not queued behind it.
    first_fragment_at: Option<Instant>,
    pushed_at: Option<Instant>,
    pushed_chars: usize,
}

impl Default for DraftPreview {
    fn default() -> Self {
        Self::new()
    }
}

impl DraftPreview {
    /// Preview whatever the call writes.
    pub fn new() -> Self {
        Self {
            gate: |_| true,
            state: Mutex::new(PreviewState::default()),
            pending: Mutex::new(None),
            draining: AtomicBool::new(false),
            generation: AtomicU64::new(0),
        }
    }

    /// Preview \`send\` calls only: the outbound \`message\` tool also edits.
    pub fn sends_only() -> Self {
        Self {
            gate: previews_a_send,
            state: Mutex::new(PreviewState::default()),
            pending: Mutex::new(None),
            draining: AtomicBool::new(false),
            generation: AtomicU64::new(0),
        }
    }

    /// Append one streamed fragment and hand back the argument JSON so far.
    /// None means: not yet, or not this call's fragment.
    ///
    /// The caller resolves the chat and the channel from this JSON before
    /// asking take() what to send: one Router batch can span conversations,
    /// so the preview has to follow the call's own ids.
    pub fn push(&self, index: usize, delta: &str) -> Option<String> {
        let mut state = self.state.lock().unwrap();
        match state.index {
            Some(current) if current != index => return None,
            Some(_) => {}
            None => {
                state.index = Some(index);
                state.started = false;
                state.args.clear();
                state.placeholder_shown = false;
                state.first_fragment_at = Some(Instant::now());
                state.pushed_at = None;
                state.pushed_chars = 0;
            }
        }

        // The reader pressed stop: no more previews, and the reply will not be
        // sent (see the tool's \`call\`).
        if state
            .handle
            .as_ref()
            .is_some_and(|handle| handle.is_stopped())
        {
            return None;
        }
        state.args.push_str(delta);

        if !(self.gate)(&state.args) {
            return None;
        }

        Some(state.args.clone())
    }

    /// The draft to send for the call pushed above, if the throttle allows one
    /// now. The registry is the one the caller resolved for this call; the
    /// first take claims the id and the stop handle, so a fragment whose chat
    /// is not known yet cannot burn a draft id.
    pub fn take(&self, registry: Option<&Arc<DraftRegistry>>) -> Option<(u32, String)> {
        let mut state = self.state.lock().unwrap();
        if !state.started {
            state.started = true;
            match registry {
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
        if state
            .handle
            .as_ref()
            .is_some_and(|handle| handle.is_stopped())
        {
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

        // No text yet: an empty draft is Telegram's "Thinking…" placeholder. It
        // goes out once per call and does not arm the throttle, so the first
        // real words still show up immediately. It also waits a moment: the
        // words are usually the very next fragment.
        if text.trim().is_empty() {
            if state.placeholder_shown {
                return None;
            }
            // The words may be one fragment away; a placeholder sent now would
            // hold them back for a whole round trip.
            if state
                .first_fragment_at
                .is_some_and(|at| at.elapsed() < DRAFT_PLACEHOLDER_DELAY)
            {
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

    /// Push one fragment and take whatever should go out now. Only useful
    /// when the caller already knows the chat (a fixed sender); the Router
    /// resolves the chat from the JSON between push and take.
    pub fn observe(
        &self,
        index: usize,
        delta: &str,
        registry: Option<&Arc<DraftRegistry>>,
    ) -> Option<(u32, String)> {
        self.push(index, delta)?;
        self.take(registry)
    }

    /// Show one draft frame without waiting for the chat.
    ///
    /// The frame is left in a one-slot buffer that a background task drains. If
    /// a request is still on the wire the frame overwrites whatever was waiting,
    /// so the reader sees the newest text and the model is never held back by
    /// the network. Stale frames for a finished call are dropped by
    /// `drain`.
    pub fn show(self: &Arc<Self>, sender: Arc<dyn ChannelSender>, draft_id: u32, text: String) {
        *self.pending.lock().unwrap() = Some(Push {
            generation: self.generation.load(Ordering::SeqCst),
            sender,
            draft_id,
            text,
        });
        if self.draining.swap(true, Ordering::SeqCst) {
            return;
        }
        let preview = self.clone();
        tokio::spawn(async move { preview.drain().await });
    }

    /// Send whatever frames are pending, newest replacing older ones, until the
    /// slot stays empty.
    async fn drain(self: Arc<Self>) {
        loop {
            let Some(push) = self.pending.lock().unwrap().take() else {
                // Take the flag down under the lock a pusher waits on, so a
                // frame stored between the check above and here is not left
                // without a task.
                let pending = self.pending.lock().unwrap();
                if pending.is_some() {
                    continue;
                }
                self.draining.store(false, Ordering::SeqCst);
                return;
            };

            // The call finished while this frame waited: its real message is
            // already there, and a draft now would flash an older copy of it.
            if push.generation != self.generation.load(Ordering::SeqCst) {
                continue;
            }

            // A preview is best effort: the message the user is owed is the one
            // `call` sends, and a failed draft must not fail the turn.
            let started = Instant::now();
            let sent = push.sender.send_draft(push.draft_id, &push.text).await;
            // One line per push makes the preview observable: how much text each
            // refresh held, and how long the round trip took.
            tracing::debug!(
                target: "draft",
                draft = push.draft_id,
                chars = push.text.chars().count(),
                placeholder = push.text.is_empty(),
                took_ms = started.elapsed().as_millis() as u64,
                ok = sent.is_ok(),
                "draft preview",
            );
            if let Err(error) = sent {
                tracing::debug!(target: "draft", "draft preview failed: {error:#}");
            }
        }
    }

    /// The call arrived: the real message replaces the draft, so the next
    /// fragment belongs to a fresh one.
    pub fn finish(&self, registry: Option<&Arc<DraftRegistry>>) {
        let mut state = self.state.lock().unwrap();
        // Frames queued for this call must not show up after the real message,
        // so they are dropped here rather than drained later.
        self.generation.fetch_add(1, Ordering::SeqCst);
        *self.pending.lock().unwrap() = None;
        if let Some(handle) = state.handle.take()
            && let Some(registry) = registry
        {
            registry.finish(handle.id());
        }
        state.index = None;
        state.started = false;
        state.args.clear();
        state.placeholder_shown = false;
        state.first_fragment_at = None;
        state.pushed_at = None;
        state.pushed_chars = 0;
    }

    /// Whether the reader pressed stop on the draft this call streamed.
    pub fn was_stopped(&self) -> bool {
        self.state
            .lock()
            .unwrap()
            .handle
            .as_ref()
            .is_some_and(|handle| handle.is_stopped())
    }
}

/// Read the \`text\` string out of a tool call's argument JSON, as far as the
/// stream has written it. Only the value of a closed quote is readable, so a
/// half-written escape or object simply yields the prefix so far.
fn partial_text_prefix(args: &str) -> Option<String> {
    partial_string_field(args, "text")
}

/// Whether the arguments streamed so far belong to a \`send\` call. Nothing is
/// known before \`action\` starts, and a prefix of it that cannot become \`send\`
/// (\`"e"\` for \`edit\`) settles it early.
fn previews_a_send(args: &str) -> bool {
    let Some(action) = partial_string_field(args, "action") else {
        return false;
    };

    !action.is_empty() && "send".starts_with(action.as_str())
}

/// The value of a top-level string field, as far as the argument JSON has
/// arrived. \`None\` means the field itself has not started.
fn partial_string_field(args: &str, key: &str) -> Option<String> {
    partial_string_value(args, key, false)
}

/// The value of a top-level string field, but only once its closing quote is
/// written. Use this when a half-written value would name the wrong thing.
pub(crate) fn partial_string_field_complete(args: &str, key: &str) -> Option<String> {
    partial_string_value(args, key, true).filter(|value| !value.is_empty())
}

fn partial_string_value(args: &str, key: &str, closed_only: bool) -> Option<String> {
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
    let (out, closed) = read_quoted(&rest, &mut i);
    (!closed_only || closed).then_some(out)
}

/// The first complete string in a top-level array field (`"event_ids": [_]`),
/// as far as the argument JSON has arrived. `None` until that element's closing
/// quote is written, so a half-written id never becomes a conversation key.
pub(crate) fn partial_string_array_first(args: &str, key: &str) -> Option<String> {
    let needle = format!("\"{key}\"");
    let start = args.find(&needle)?;
    let rest: Vec<char> = args[start + needle.len()..].chars().collect();
    let colon = rest.iter().position(|c| *c == ':')?;
    let mut i = colon + 1;
    while rest.get(i).is_some_and(|c| c.is_whitespace()) {
        i += 1;
    }
    if rest.get(i) != Some(&'[') {
        return None;
    }
    i += 1;
    while rest.get(i).is_some_and(|c| c.is_whitespace()) {
        i += 1;
    }
    if rest.get(i) != Some(&'"') {
        return None;
    }
    let (out, closed) = read_quoted(&rest, &mut i);
    (closed && !out.is_empty()).then_some(out)
}

/// Read one JSON string starting at the quote at `i` and advance `i` past it.
/// `closed` is false when the stream stopped mid-string, in which case the
/// returned text is the readable prefix.
fn read_quoted(chars: &[char], i: &mut usize) -> (String, bool) {
    *i += 1;
    let mut out = String::new();
    while *i < chars.len() {
        match chars[*i] {
            '"' => {
                *i += 1;
                return (out, true);
            }
            '\\' => {
                *i += 1;
                let Some(&escape) = chars.get(*i) else {
                    return (out, false);
                };
                match escape {
                    'n' => out.push('\n'),
                    't' => out.push('\t'),
                    'r' => out.push('\r'),
                    'b' => out.push('\u{8}'),
                    'f' => out.push('\u{c}'),
                    'u' => {
                        let Some(code) = hex4(chars, i) else {
                            return (out, false);
                        };
                        if let Some(character) =
                            combine_surrogates(code, chars, i).and_then(char::from_u32)
                        {
                            out.push(character);
                        }
                    }
                    other => out.push(other),
                }
                *i += 1;
            }
            character => {
                out.push(character);
                *i += 1;
            }
        }
    }
    (out, false)
}

/// A character outside the BMP arrives as a surrogate pair, and only the pair
/// is a character: a lone high half is dropped instead of rendered as a
/// replacement glyph.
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

/// Read four hex digits starting at \`i + 1\` and advance \`i\` past them.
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
    use super::*;

    #[test]
    fn ids_start_at_one_and_never_repeat() {
        let registry = DraftRegistry::new();

        assert_eq!(registry.start().id(), 1);
        assert_eq!(registry.start().id(), 2);
    }

    #[test]
    fn a_stopped_draft_says_so_and_leaves_the_registry() {
        let registry = DraftRegistry::new();
        let handle = registry.start();

        assert!(registry.stop(handle.id()));
        assert!(handle.is_stopped());
        assert_eq!(registry.live_count(), 0);
    }

    #[test]
    fn stopping_an_unknown_id_is_not_an_error() {
        let registry = DraftRegistry::new();

        assert!(!registry.stop(7));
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
        // No value yet: the object has not reached text, or it is not a string.
        assert!(partial_text_prefix(r#"{"action":"send""#).is_none());
        assert!(partial_text_prefix(r#"{"text": nul"#).is_none());
    }

    #[test]
    fn a_send_only_preview_never_shows_an_edit() {
        let preview = DraftPreview::sends_only();
        assert_eq!(
            preview.observe(0, r#"{"action":"edit","text":"old text"}"#, None),
            None,
            "an edit replaces a message the reader already has"
        );

        // The same arguments on an always-preview tool do produce a draft, so
        // the gate above is what makes the difference.
        let preview = DraftPreview::new();
        assert_eq!(
            preview.observe(0, r#"{"action":"send","text":"new"}"#, None),
            Some((1, "new".to_string()))
        );
    }

    #[test]
    fn a_preview_outlives_one_fragment_and_ends_with_its_call() {
        let preview = DraftPreview::new();

        // The first fragment has no text yet, but the words are a fragment
        // away: no placeholder, so nothing is held back.
        assert_eq!(preview.observe(0, r#"{"text":""#, None), None);
        assert_eq!(
            preview.observe(0, r#"first words"#, None),
            Some((1, "first words".to_string()))
        );

        preview.finish(None);
        assert_eq!(
            preview.observe(0, r#"{"text":"next"}"#, None),
            Some((2, "next".to_string()))
        );
    }

    #[test]
    fn a_call_that_says_nothing_for_a_while_shows_the_placeholder() {
        let preview = DraftPreview::new();

        // A call whose arguments are all bookkeeping shows the empty draft
        // once the words have had their chance.
        assert_eq!(preview.observe(0, r#"{"action":"send","#, None), None);
        std::thread::sleep(DRAFT_PLACEHOLDER_DELAY);
        assert_eq!(
            preview.observe(0, r#""reason":"#, None),
            Some((1, String::new()))
        );
        // Once per call: the fragments after it only add to the arguments.
        assert_eq!(preview.observe(0, "slow", None), None);
    }

    #[tokio::test]
    async fn a_frame_waiting_for_the_chat_is_replaced_by_the_newest_one() {
        use crate::channel::sender::testing::MockChannelSender;

        let sender = MockChannelSender::with_drafts();
        let preview = Arc::new(DraftPreview::new());

        // Both frames are handed over before the task that sends them gets to
        // run, which is what a slow round trip looks like from the model's
        // side: only the newest text is worth sending.
        preview.show(sender.clone(), 1, "frame one".to_string());
        preview.show(sender.clone(), 1, "frame two".to_string());

        let drafts = sender.drafts_until(|drafts| !drafts.is_empty()).await;
        assert_eq!(drafts, vec![(1, "frame two".to_string())]);
    }

    #[tokio::test]
    async fn finishing_a_call_drops_the_frame_it_left_queued() {
        use crate::channel::sender::testing::MockChannelSender;

        let sender = MockChannelSender::with_drafts();
        let preview = Arc::new(DraftPreview::new());

        preview.show(sender.clone(), 1, "older text".to_string());
        preview.finish(None);

        // The real message is out; the frame it replaced must not follow it.
        tokio::task::yield_now().await;
        assert!(sender.drafts().is_empty());
    }

    #[test]
    fn an_event_id_is_only_read_once_its_quote_closes() {
        assert_eq!(
            partial_string_array_first(r#"{"event_ids":["m1","m2"]"#, "event_ids").unwrap(),
            "m1"
        );
        // A half-written id must not pick a chat.
        assert_eq!(
            partial_string_array_first(r#"{"event_ids":["m1"#, "event_ids"),
            None
        );
        assert_eq!(
            partial_string_array_first(r#"{"event_ids":[""]}"#, "event_ids"),
            None
        );
        assert_eq!(
            partial_string_array_first(r#"{"event_ids":[]"#, "event_ids"),
            None
        );
        assert_eq!(
            partial_string_array_first(r#"{"event_ids":"m1""#, "event_ids"),
            None
        );
    }

    #[test]
    fn a_draft_is_claimed_on_the_take_not_on_the_push() {
        let preview = DraftPreview::new();

        // Pushing only records the JSON: the caller has not resolved the chat
        // yet, so no draft id may be spent on a preview that cannot be sent.
        assert_eq!(
            preview.push(0, r#"{"text":"he"#),
            Some(r#"{"text":"he"#.to_string())
        );
        assert_eq!(
            preview.push(0, r#"llo"}"#),
            Some(r#"{"text":"hello"}"#.to_string())
        );
        assert_eq!(preview.take(None), Some((1, "hello".to_string())));
    }

    #[test]
    fn finishing_a_draft_forgets_it() {
        let registry = DraftRegistry::new();
        let handle = registry.start();

        registry.finish(handle.id());

        assert_eq!(registry.live_count(), 0);
        assert!(!handle.is_stopped());
        assert!(!registry.stop(handle.id()), "the id is gone");
    }
}
