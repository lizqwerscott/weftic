//! Session-only action tools for the Ticket Router.
//!
//! A Router turn is a normal tool-calling session. Each action tool applies one
//! `RouterDecision` immediately through `apply_decision`, which records the
//! audit row and removes the covered items from `router_pending`; the tool then
//! marks its events / reports covered. `finish_batch` only checks that the
//! batch is complete. A model that stops early leaves applied work applied and
//! the rest queued, like any other tool loop.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::channel::draft::{
    DraftPreview, partial_string_array_first, partial_string_field_complete,
};
use crate::channel::sender::ChannelSender;
use crate::database::Database;
use crate::permissions::ToolGroup;
use crate::ticket::prompt::event_mode;
use crate::ticket::{
    AppliedBatch, DecisionFailure, MandateIntent, Report, RouterBatch, RouterDecision,
    RouterOutbound, ThreadChoice, Trigger,
    decision::RouterAction,
    decision_runtime::{apply_decision, next_batch_id, plan_message_target, send_file_and_record},
    outbox::{Delivery, FailureKind, failure_kind, queue},
};
use crate::tools::{BoxedFuture, DynTool, Tool, ToolContext};

/// The current Router turn. Action tools apply their decision immediately and
/// only then mark its events/reports covered; finish_batch checks that the
/// batch is complete. A model that stops early leaves already-applied items
/// applied and the rest queued, which matches a normal tool loop.
pub struct RouterTurn {
    batch: RouterBatch,
    batch_events: BTreeSet<String>,
    batch_reports: BTreeSet<String>,
    batch_id: String,
    database: Arc<Database>,
    outbound: Arc<dyn RouterOutbound>,
    now: i64,
    inner: Mutex<DraftInner>,
}

#[derive(Debug, Default)]
struct DraftInner {
    covered_events: BTreeSet<String>,
    covered_reports: BTreeSet<String>,
    reserved_events: BTreeSet<String>,
    reserved_reports: BTreeSet<String>,
    /// Items steered in after the batch was claimed. They are pending in this
    /// scope's queue, so this turn may decide them instead of leaving them for
    /// the next one.
    late_events: Vec<Trigger>,
    late_reports: Vec<Report>,
    failures: Vec<DecisionFailure>,
    applied: usize,
    next_index: usize,
    finished: bool,
}

impl RouterTurn {
    pub fn new(
        batch: RouterBatch,
        database: Arc<Database>,
        outbound: Arc<dyn RouterOutbound>,
        now: i64,
    ) -> Self {
        Self {
            batch_events: batch.event_ids().into_iter().collect(),
            batch_reports: batch.report_ids().into_iter().collect(),
            batch_id: next_batch_id(&batch.scope, now),
            batch,
            database,
            outbound,
            now,
            inner: Mutex::new(DraftInner::default()),
        }
    }

    pub fn batch(&self) -> &RouterBatch {
        &self.batch
    }

    /// The conversation behind one event of this batch. A preview asks about
    /// the event its own reply names, because a batch can span conversations.
    fn event_conversation(&self, event_id: &str) -> Option<String> {
        self.batch
            .events
            .iter()
            .find(|event| event.id == event_id)
            .map(|event| event.conversation_id.clone())
    }

    /// The conversation behind one report of this batch, resolved the same way
    /// the decision itself will be (target included: a target overrides the
    /// report's origin, so it can name a different conversation).
    async fn report_conversation(
        &self,
        report_id: &str,
        target_id: Option<&str>,
    ) -> Option<String> {
        self.database
            .plan_report_message(&self.batch.scope, &[report_id.to_string()], target_id)
            .await
            .ok()
            .map(|target| target.conversation_id)
    }

    /// The sender that can show a live draft in that conversation, when the
    /// channel supports previews at all.
    async fn draft_sender(&self, conversation_id: &str) -> Option<Arc<dyn ChannelSender>> {
        self.outbound.draft_sender(conversation_id).await
    }

    /// Apply one decision and mark its ids covered on success.
    pub async fn apply(&self, decision: RouterDecision) -> Result<usize> {
        decision.validate()?;
        self.resolve_late(&decision.event_ids, &decision.report_ids)
            .await?;
        let (index, batch) = {
            let mut inner = self.inner.lock().await;
            if inner.finished {
                bail!("the batch is already finished");
            }
            for id in &decision.event_ids {
                if !self.known_event(&inner, id) {
                    bail!("event {id} is not in this batch");
                }
                if inner.covered_events.contains(id) {
                    bail!("event {id} is already covered");
                }
                if inner.reserved_events.contains(id) {
                    bail!("event {id} is being applied");
                }
            }
            for id in &decision.report_ids {
                if !self.known_report(&inner, id) {
                    bail!("report {id} is not in this batch");
                }
                if inner.covered_reports.contains(id) {
                    bail!("report {id} is already covered");
                }
                if inner.reserved_reports.contains(id) {
                    bail!("report {id} is being applied");
                }
            }
            inner
                .reserved_events
                .extend(decision.event_ids.iter().cloned());
            inner
                .reserved_reports
                .extend(decision.report_ids.iter().cloned());
            let index = inner.next_index;
            inner.next_index += 1;
            let batch = self.effective_batch(&inner);
            (index, batch)
        };

        let result = apply_decision(
            &self.database,
            &batch,
            &decision,
            self.outbound.as_ref(),
            &self.batch_id,
            index,
            self.now,
        )
        .await;

        let mut inner = self.inner.lock().await;
        inner
            .reserved_events
            .retain(|id| !decision.event_ids.contains(id));
        inner
            .reserved_reports
            .retain(|id| !decision.report_ids.contains(id));
        match result {
            Ok(()) => {
                inner
                    .covered_events
                    .extend(decision.event_ids.iter().cloned());
                inner
                    .covered_reports
                    .extend(decision.report_ids.iter().cloned());
                inner.applied += 1;
                Ok(inner.applied)
            }
            Err(error) => {
                let message = format!("{error:#}");
                inner.failures.push(DecisionFailure {
                    index,
                    action: decision.action,
                    error: message,
                });
                Err(error)
            }
        }
    }

    /// Admit items that arrived after the batch was claimed.
    ///
    /// In pull mode a card can be steered in while the turn is already running.
    /// The queue still holds that item and this turn is the scope's only Router,
    /// so the item joins the turn's batch here instead of waiting for the next
    /// one. An id that is neither in the batch nor pending is refused: applying
    /// it would decide work this turn never received.
    async fn resolve_late(&self, event_ids: &[String], report_ids: &[String]) -> Result<()> {
        let (events, reports) = {
            let inner = self.inner.lock().await;
            let events: Vec<String> = event_ids
                .iter()
                .filter(|id| !self.known_event(&inner, id.as_str()))
                .cloned()
                .collect();
            let reports: Vec<String> = report_ids
                .iter()
                .filter(|id| !self.known_report(&inner, id.as_str()))
                .cloned()
                .collect();
            (events, reports)
        };
        if events.is_empty() && reports.is_empty() {
            return Ok(());
        }
        let scope = self.batch.scope.as_str();
        let mut late_events = Vec::with_capacity(events.len());
        for id in &events {
            let pending = self
                .database
                .router_item_pending(scope, "event", id)
                .await?;
            match (pending, self.database.load_trigger(id).await?) {
                (true, Some(event)) => late_events.push(event),
                _ => bail!("event {id} is not in this batch and is not pending for scope {scope}"),
            }
        }
        let mut late_reports = Vec::with_capacity(reports.len());
        for id in &reports {
            let pending = self
                .database
                .router_item_pending(scope, "report", id)
                .await?;
            match (pending, self.database.load_report(id).await?) {
                (true, Some(report)) => late_reports.push(report),
                _ => bail!("report {id} is not in this batch and is not pending for scope {scope}"),
            }
        }
        let mut inner = self.inner.lock().await;
        for event in late_events {
            if !self.known_event(&inner, event.id.as_str()) {
                inner.late_events.push(event);
            }
        }
        for report in late_reports {
            if !self.known_report(&inner, report.id.as_str()) {
                inner.late_reports.push(report);
            }
        }
        Ok(())
    }

    fn known_event(&self, inner: &DraftInner, id: &str) -> bool {
        self.batch_events.contains(id) || inner.late_events.iter().any(|event| event.id == id)
    }

    fn known_report(&self, inner: &DraftInner, id: &str) -> bool {
        self.batch_reports.contains(id) || inner.late_reports.iter().any(|report| report.id == id)
    }

    /// The claimed batch plus whatever was admitted mid-turn.
    fn effective_batch(&self, inner: &DraftInner) -> RouterBatch {
        if inner.late_events.is_empty() && inner.late_reports.is_empty() {
            return self.batch.clone();
        }
        let mut batch = self.batch.clone();
        batch.events.extend(inner.late_events.iter().cloned());
        batch.reports.extend(inner.late_reports.iter().cloned());
        batch
    }

    /// Finish the turn. Every event and report must be covered exactly once.
    pub async fn finish(&self) -> Result<usize> {
        let mut inner = self.inner.lock().await;
        if inner.finished {
            return Ok(inner.applied);
        }
        if !inner.reserved_events.is_empty() || !inner.reserved_reports.is_empty() {
            bail!("actions are still being applied; finish after they return");
        }
        let missing_events: Vec<&String> = self
            .batch_events
            .difference(&inner.covered_events)
            .collect();
        let missing_reports: Vec<&String> = self
            .batch_reports
            .difference(&inner.covered_reports)
            .collect();
        if !missing_events.is_empty() || !missing_reports.is_empty() {
            let events = missing_events
                .iter()
                .map(|id| id.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            let reports = missing_reports
                .iter()
                .map(|id| id.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            bail!("batch is not covered: missing events [{events}], missing reports [{reports}]");
        }
        inner.finished = true;
        Ok(inner.applied)
    }

    /// Check ids without reserving them: sending a file covers nothing, but it
    /// must not fire for an id the batch does not hold either.
    pub async fn check_membership(
        &self,
        event_ids: &[String],
        report_ids: &[String],
    ) -> Result<()> {
        self.resolve_late(event_ids, report_ids).await?;
        let inner = self.inner.lock().await;
        if inner.finished {
            bail!("the batch is already finished");
        }
        for id in event_ids {
            if !self.known_event(&inner, id) {
                bail!("event {id} is not in this batch");
            }
            if inner.covered_events.contains(id) {
                bail!("event {id} is already covered");
            }
        }
        for id in report_ids {
            if !self.known_report(&inner, id) {
                bail!("report {id} is not in this batch");
            }
            if inner.covered_reports.contains(id) {
                bail!("report {id} is already covered");
            }
        }
        Ok(())
    }

    /// Deliver files to the same chat the text reply goes to. Sending is not a
    /// decision: the batch still needs its `message` for the text, and the
    /// file never covers an event or report.
    pub async fn send_files(
        &self,
        event_ids: &[String],
        report_ids: &[String],
        target_id: Option<&str>,
        files: &[String],
        ctx: &ToolContext,
    ) -> Result<Vec<String>> {
        if files.is_empty() {
            return Ok(Vec::new());
        }
        self.check_membership(event_ids, report_ids).await?;
        let batch = {
            let inner = self.inner.lock().await;
            self.effective_batch(&inner)
        };
        let target =
            plan_message_target(&self.database, &batch, event_ids, report_ids, target_id).await?;
        let mut sent = Vec::with_capacity(files.len());
        for raw in files {
            let path = file_path(ctx, raw)?;
            match send_file_and_record(
                &self.database,
                self.outbound.as_ref(),
                &target.conversation_id,
                &path,
                None,
                target.thread_id.as_deref(),
                self.now,
            )
            .await
            {
                Ok(id) => sent.push(id),
                Err(error) if failure_kind(&error) != FailureKind::Fatal => {
                    // The attachment is part of the answer even when the chat
                    // refuses it now; hold it and let the outbox retry.
                    queue(
                        &self.database,
                        &target.conversation_id,
                        target.thread_id.as_deref(),
                        None,
                        &Delivery::File {
                            path,
                            caption: None,
                        },
                        &[],
                        &[],
                        None,
                        self.now,
                        &error,
                    )
                    .await?;
                    sent.push(format!("queued:{raw}"));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(sent)
    }

    /// The applied/failed summary for the service and the transcript.
    pub async fn outcome(&self) -> (AppliedBatch, bool) {
        let inner = self.inner.lock().await;
        (
            AppliedBatch {
                batch_id: self.batch_id.clone(),
                applied: inner.applied,
                failures: if inner.finished {
                    Vec::new()
                } else {
                    inner.failures.clone()
                },
            },
            inner.finished,
        )
    }
}

/// Build the per-turn action tools. All share the same draft.
pub fn action_tools(draft: Arc<RouterTurn>) -> Vec<Arc<dyn DynTool>> {
    vec![
        Arc::new(MessageAction {
            draft: draft.clone(),
            preview: Arc::new(DraftPreview::new()),
            preview_sender: std::sync::Mutex::new(None),
        }),
        Arc::new(AttachAction {
            draft: draft.clone(),
        }),
        Arc::new(DispatchAction {
            draft: draft.clone(),
        }),
        Arc::new(IgnoreAction {
            draft: draft.clone(),
        }),
        Arc::new(AnswerQuestionAction {
            draft: draft.clone(),
        }),
        Arc::new(ClarifyAction {
            draft: draft.clone(),
        }),
        Arc::new(FinishAction { draft }),
    ]
}

fn check_scope(draft: &RouterTurn, ctx: &ToolContext) -> Result<()> {
    if ctx.scope != draft.batch.scope {
        bail!(
            "this batch belongs to scope {}, not {}",
            draft.batch.scope,
            ctx.scope
        );
    }
    Ok(())
}

/// Resolve a file the model named. Report refs are often written relative to
/// the workspace home while tool paths start at the cwd, so fall back to the
/// home when the cwd spelling names nothing — and only when the file is really
/// inside the home.
fn file_path(ctx: &ToolContext, raw: &str) -> Result<PathBuf> {
    let direct = ctx.workspace.resolve(raw)?;
    if direct.is_file() {
        return Ok(direct);
    }
    let raw_path = Path::new(raw);
    if raw_path.is_relative() {
        let home = ctx.workspace.home().canonicalize()?;
        let candidate = home.join(raw_path);
        if candidate.is_file() {
            let candidate = candidate.canonicalize()?;
            if candidate.starts_with(&home) {
                return Ok(candidate);
            }
        }
    }
    bail!(
        "there is no file at {}; pass a path that exists in the workspace, for example the absolute path from a report ref",
        direct.display()
    )
}

async fn applied(draft: &RouterTurn, decision: RouterDecision) -> Result<String> {
    let count = draft.apply(decision).await?;
    Ok(json!({"ok": true, "applied": count}).to_string())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ThreadArgs {
    mode: String,
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    root_trigger_id: Option<String>,
}

impl ThreadArgs {
    fn into_choice(self) -> Result<ThreadChoice> {
        match self.mode.as_str() {
            "new" => {
                if self.thread_id.is_some() {
                    bail!("thread cannot carry thread_id when mode is new");
                }
                Ok(ThreadChoice::New {
                    root_trigger_id: self.root_trigger_id,
                })
            }
            "existing" => {
                if self.root_trigger_id.is_some() {
                    bail!("thread cannot carry root_trigger_id when mode is existing");
                }
                let thread_id = self
                    .thread_id
                    .filter(|id| !id.trim().is_empty())
                    .ok_or_else(|| anyhow::anyhow!("thread mode existing needs thread_id"))?;
                Ok(ThreadChoice::Existing(thread_id))
            }
            other => bail!("thread.mode must be new or existing, not {other}"),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MandateArgs {
    #[serde(default)]
    reason: Option<String>,
}

/// Longest `note` the Worker accepts: it is routing context, not a plan.
const NOTE_MAX_CHARS: usize = 30;

/// The `thread` argument every Router action shares. The parameter semantics
/// live here once; the prompt only says which action to pick.
fn thread_parameter() -> Value {
    json!({
        "type": "object",
        "description": "The conversation line these events belong to.",
        "properties": {
            "mode": {
                "type": "string",
                "enum": ["new", "existing"],
                "description": "new opens a line rooted at this batch's earliest event; existing continues a thread_id you saw on a card or read."
            },
            "thread_id": {
                "type": "string",
                "description": "With existing: the Thread id. It must belong to the same conversation as the events; a Ticket may subscribe to several Threads."
            },
            "root_trigger_id": {
                "type": "string",
                "description": "With new: an event id from this batch to root the line; omit to use the earliest one."
            }
        },
        "required": ["mode"],
        "additionalProperties": false
    })
}

fn note_parameter() -> Value {
    json!({
        "type": "string",
        "maxLength": NOTE_MAX_CHARS,
        "description": format!(
            "What the Worker should do or continue, in at most {NOTE_MAX_CHARS} characters. It does not inherit the conversation, so a short follow-up must be spelled out here. Routing context, not a plan or acceptance criteria."
        )
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MessageArgs {
    #[serde(default)]
    event_ids: Vec<String>,
    #[serde(default)]
    report_ids: Vec<String>,
    #[serde(default)]
    target_id: Option<String>,
    text: String,
    /// Workspace files delivered to the same chat just before the text. A
    /// report's `refs` are the paths to put here; a path written inside `text`
    /// is only a string the user cannot open.
    #[serde(default)]
    files: Vec<String>,
    /// Thread this message belongs to. Pass existing when the message continues
    /// a line of chatter, new when it opens one; omit it only for a one-off
    /// reply with no topic. Omitting it leaves this reply off every Thread, so
    /// a later reply to it cannot resolve the line.
    #[serde(default)]
    thread: Option<ThreadArgs>,
    /// An event to quote in this reply: one of `event_ids`, or an earlier
    /// event id shown by `read_ticket`.
    #[serde(default)]
    reply_to: Option<String>,
    /// A bucket id (see the sticker list in your prompt) whose sticker may go
    /// out right after the text. The runtime decides whether this reply gets
    /// one; naming a bucket is a suggestion, not a guarantee.
    #[serde(default)]
    sticker: Option<String>,
    #[serde(default)]
    reason: Option<String>,
}

/// The ids a preview's chat was resolved from: the first event, the first
/// report, and the target. They arrive as the arguments stream, and each new
/// value can name a different conversation, so the sender is cached per key.
type PreviewKey = (Option<String>, Option<String>, Option<String>);

/// The sender a preview goes through, with the ids it was resolved for. The
/// inner option means "this channel cannot preview".
type PreviewSender = std::sync::Mutex<Option<(PreviewKey, Option<Arc<dyn ChannelSender>>)>>;

struct MessageAction {
    draft: Arc<RouterTurn>,
    /// The draft preview of the reply the model is writing. The stream and the
    /// call both touch it, and one tool instance serves one Router turn.
    preview: Arc<DraftPreview>,
    /// The sender a preview goes through, with the call index it belongs to:
    /// resolving it reads the conversation and the channel runtime out of the
    /// database. Parallel calls stream interleaved, and one batch can span
    /// conversations, so a sender cached for another call would draft into the
    /// wrong chat. The inner option means "cannot preview".
    preview_sender: PreviewSender,
}

impl MessageAction {
    /// The sender that shows this call's reply as a draft, when the channel
    /// supports it. Best effort: a turn whose reader cannot see a preview just
    /// sends.
    async fn preview_sender(&self, args: &str) -> Option<Arc<dyn ChannelSender>> {
        let key = preview_key(args);
        if let Some((cached_key, cached)) = self.preview_sender.lock().unwrap().clone()
            && cached_key == key
        {
            return cached;
        }
        let conversation_id = self.preview_conversation(&key).await?;
        let resolved = self.draft.draft_sender(&conversation_id).await;
        *self.preview_sender.lock().unwrap() = Some((key, resolved.clone()));
        resolved
    }

    /// The conversation this call's reply lands in: the first event it names,
    /// or else the ticket behind its first report (unless a target overrides
    /// where that lands). A half-written id names nothing, so the preview waits
    /// for a whole one instead of guessing a chat.
    async fn preview_conversation(&self, key: &PreviewKey) -> Option<String> {
        let (event, report, target) = key;
        if let Some(event_id) = event
            && let Some(conversation) = self.draft.event_conversation(event_id)
        {
            return Some(conversation);
        }
        let report_id = report.as_deref()?;
        self.draft
            .report_conversation(report_id, target.as_deref())
            .await
    }

    /// The registry the sender's inbound side shares, when a stop press can
    /// reach this draft.
    fn preview_registry(&self) -> Option<Arc<crate::channel::draft::DraftRegistry>> {
        let (_, sender) = self.preview_sender.lock().unwrap().clone()?;
        sender?.draft_registry().cloned()
    }
}

/// What the chat a preview lands in is resolved from, as far as the arguments
/// have streamed: the first event, the first report, and the target. The key
/// changes when a later field arrives, which is what re-resolves the sender
/// (a target can point at a different conversation than the report's origin).
fn preview_key(args: &str) -> PreviewKey {
    (
        partial_string_array_first(args, "event_ids"),
        partial_string_array_first(args, "report_ids"),
        partial_string_field_complete(args, "target_id"),
    )
}

impl Tool for MessageAction {
    type Args = MessageArgs;
    const NAME: &'static str = "message";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Send the final reply to the user, covering events or reports in this batch."
    }

    fn system_description(&self) -> &str {
        "message is the user-visible reply and covers what it names. It never creates a Ticket and never hands work to a Worker. A reply covers events or reports, never both; when the work should continue, choose attach or dispatch instead."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "event_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Events this reply answers. Use event_ids or report_ids, never both."
                },
                "report_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Reports this reply answers. Use event_ids or report_ids, never both."
                },
                "target_id": {
                    "type": "string",
                    "description": "With report_ids only: a target id of the report's Ticket naming where the reply goes, used when the reports span conversations."
                },
                "text": {
                    "type": "string",
                    "description": "The reply exactly as the user reads it."
                },
                "reply_to": {
                    "type": "string",
                    "description": "An event to quote: one of event_ids, or an earlier event id seen in read_ticket. Never quote the message directly above the reply, and never a message you sent yourself (those carry no event id)."
                },
                "sticker": {
                    "type": "string",
                    "enum": ["speechless", "laugh", "grin", "cry", "angry", "smug", "shy", "shock", "puzzle", "tired", "love", "approve", "reject", "mock", "fear", "melt", "celebrate", "thanks", "watch", "bye"],
                    "description": "A bucket from the sticker list in your prompt. The runtime may send a matching sticker right after the text, or nothing at all."
                },
                "files": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Workspace files sent to the same chat in their own message just before the text; a report's refs belong here. The reader sees them first, so refer to them as already delivered, never as coming below."
                },
                "thread": thread_parameter(),
                "reason": {
                    "type": "string",
                    "description": "Why this reply, for the audit log."
                }
            },
            "required": ["text"],
            "additionalProperties": false
        })
    }

    fn on_args_delta<'a>(&'a self, index: usize, delta: &'a str) -> BoxedFuture<'a, ()> {
        Box::pin(async move {
            // The chat is only known once the call names an event or report,
            // so the JSON comes back first and the draft id is claimed later.
            let Some(args) = self.preview.push(index, delta) else {
                return;
            };
            let Some(sender) = self.preview_sender(&args).await else {
                return;
            };
            let Some((draft_id, text)) = self.preview.take(sender.draft_registry()) else {
                return;
            };

            // Handing the frame over instead of awaiting it keeps the chat's
            // round trip out of the model's path: a slow link loses frames, not
            // tokens. The preview sends what it has and keeps only the newest.
            self.preview.show(sender, draft_id, text);
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            check_scope(&self.draft, &ctx)?;
            // The reader watched this text arrive and pressed stop: sending it
            // now would deliver exactly what they cancelled.
            if self.preview.was_stopped() {
                self.preview.finish(self.preview_registry().as_ref());
                bail!(
                    "the reader stopped this reply while it was streaming; it was not sent, and you should not resend it"
                );
            }
            self.preview.finish(self.preview_registry().as_ref());
            let files = self
                .draft
                .send_files(
                    &args.event_ids,
                    &args.report_ids,
                    args.target_id.as_deref(),
                    &args.files,
                    &ctx,
                )
                .await?;
            let count = self
                .draft
                .apply(RouterDecision {
                    action: RouterAction::Message,
                    thread: match args.thread {
                        Some(thread) => Some(thread.into_choice()?),
                        None => None,
                    },
                    ticket_id: None,
                    event_ids: args.event_ids,
                    report_ids: args.report_ids,
                    target_id: args.target_id,
                    question_id: None,
                    text: Some(args.text),
                    sticker: args.sticker,
                    reply_to: args.reply_to,
                    acknowledgement: None,
                    mandate: None,
                    note: None,
                    defer: false,
                    reason: args.reason,
                })
                .await?;
            let mut result = json!({"ok": true, "applied": count});
            if !files.is_empty() {
                result["files_sent"] = json!(files);
            }
            Ok(result.to_string())
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AttachArgs {
    event_ids: Vec<String>,
    ticket_id: String,
    thread: ThreadArgs,
    #[serde(default)]
    acknowledgement: Option<String>,
    /// Short routing context for the fresh Worker.
    #[serde(default)]
    note: Option<String>,
    /// Save the events without claiming an Assignment; ask first, start later.
    #[serde(default)]
    defer: bool,
    #[serde(default)]
    reason: Option<String>,
}

struct AttachAction {
    draft: Arc<RouterTurn>,
}

impl Tool for AttachAction {
    type Args = AttachArgs;
    const NAME: &'static str = "attach";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Attach this batch's events to an existing Ticket Thread. Does not create a Ticket."
    }

    fn system_description(&self) -> &str {
        "attach continues an existing Ticket and never creates one. The Worker resumes with these events as new inputs, so say what to continue in note. acknowledgement is part of this same action and is sent after the attach succeeds; never follow it with a separate message. defer saves the events on the Ticket and asks the user before the Worker starts."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "event_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Events to attach, as new inputs to the Worker."
                },
                "ticket_id": {
                    "type": "string",
                    "description": "The existing Ticket to attach to."
                },
                "thread": thread_parameter(),
                "acknowledgement": {
                    "type": "string",
                    "description": "A short user-visible confirmation, sent only after the attach succeeds."
                },
                "note": note_parameter(),
                "defer": {
                    "type": "boolean",
                    "description": "Save the events and media on the Ticket without starting the Worker, after asking the user. Requires acknowledgement; a later attach without defer starts the Worker with all undelivered inputs."
                },
                "reason": {
                    "type": "string",
                    "description": "Why this attach, for the audit log."
                },
            },
            "required": ["event_ids", "ticket_id", "thread"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            check_scope(&self.draft, &ctx)?;
            applied(
                &self.draft,
                RouterDecision {
                    action: RouterAction::Attach,
                    thread: Some(args.thread.into_choice()?),
                    ticket_id: Some(args.ticket_id),
                    event_ids: args.event_ids,
                    report_ids: Vec::new(),
                    target_id: None,
                    question_id: None,
                    text: None,
                    sticker: None,
                    reply_to: None,
                    acknowledgement: args.acknowledgement,
                    mandate: None,
                    note: args.note,
                    defer: args.defer,
                    reason: args.reason,
                },
            )
            .await
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DispatchArgs {
    event_ids: Vec<String>,
    thread: ThreadArgs,
    mandate: MandateArgs,
    #[serde(default)]
    acknowledgement: Option<String>,
    /// Short routing context the fresh Worker will see. This is not the plan.
    #[serde(default)]
    note: Option<String>,
    #[serde(default)]
    reason: Option<String>,
}

struct DispatchAction {
    draft: Arc<RouterTurn>,
}

impl Tool for DispatchAction {
    type Args = DispatchArgs;
    const NAME: &'static str = "dispatch";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Create a Ticket and hand this batch's events to a Worker. The only way to create a Ticket."
    }

    fn system_description(&self) -> &str {
        "dispatch creates a Ticket and hands it to a fresh Worker; it is the only way to create one. mandate.reason is the Ticket's immutable goal and, with note, all the Worker inherits: name the concrete object, action and delivery. acknowledgement is sent after the Ticket exists. Every Ticket gets the same tool set, so never plan which tools it needs."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "event_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Events this Ticket starts with."
                },
                "thread": thread_parameter(),
                "mandate": {
                    "type": "object",
                    "description": "What this Ticket is for. The Worker inherits nothing else.",
                    "properties": {
                        "reason": {
                            "type": "string",
                            "description": "The Ticket's immutable goal: the concrete object, the action and what delivery must satisfy."
                        }
                    },
                    "additionalProperties": false
                },
                "acknowledgement": {
                    "type": "string",
                    "description": "A short user-visible confirmation, sent only after the Ticket exists."
                },
                "note": note_parameter(),
                "reason": {
                    "type": "string",
                    "description": "Why this dispatch, for the audit log."
                },
            },
            "required": ["event_ids", "thread", "mandate"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            check_scope(&self.draft, &ctx)?;
            applied(
                &self.draft,
                RouterDecision {
                    action: RouterAction::Dispatch,
                    thread: Some(args.thread.into_choice()?),
                    ticket_id: None,
                    event_ids: args.event_ids,
                    report_ids: Vec::new(),
                    target_id: None,
                    question_id: None,
                    text: None,
                    sticker: None,
                    reply_to: None,
                    acknowledgement: args.acknowledgement,
                    mandate: Some(MandateIntent {
                        reason: args.mandate.reason,
                    }),
                    note: args.note,
                    defer: false,
                    reason: args.reason,
                },
            )
            .await
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IgnoreArgs {
    #[serde(default)]
    event_ids: Vec<String>,
    #[serde(default)]
    report_ids: Vec<String>,
    /// Cover every event in the claimed batch whose card matches these fields,
    /// instead of listing ids. Never matches reports, and never sees cards
    /// that arrived after the batch was claimed.
    #[serde(default)]
    select: Option<EventSelect>,
    /// Thread these events belong to, usually an existing line of chatter that
    /// the Router is deliberately leaving alone.
    #[serde(default)]
    thread: Option<ThreadArgs>,
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct EventSelect {
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    addressed: Option<bool>,
    #[serde(default)]
    conversation_id: Option<String>,
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    actor: Option<String>,
}

/// Every `mode` a card can carry, in the order `event_mode` documents them.
const EVENT_MODES: [&str; 5] = ["explicit", "in_thread", "ambient", "notify", "service"];

impl EventSelect {
    fn is_empty(&self) -> bool {
        self.mode.is_none()
            && self.addressed.is_none()
            && self.conversation_id.is_none()
            && self.thread_id.is_none()
            && self.actor.is_none()
    }

    fn matches(&self, event: &Trigger) -> bool {
        if let Some(mode) = &self.mode
            && event_mode(event) != mode.as_str()
        {
            return false;
        }
        if let Some(addressed) = self.addressed
            && event.addressed != addressed
        {
            return false;
        }
        if let Some(conversation_id) = &self.conversation_id
            && &event.conversation_id != conversation_id
        {
            return false;
        }
        if let Some(thread_id) = &self.thread_id
            && event.thread_id.as_deref() != Some(thread_id.as_str())
        {
            return false;
        }
        if let Some(actor) = &self.actor
            && event.actor_id.as_deref() != Some(actor.as_str())
        {
            return false;
        }
        true
    }
}

struct IgnoreAction {
    draft: Arc<RouterTurn>,
}

impl Tool for IgnoreAction {
    type Args = IgnoreArgs;
    const NAME: &'static str = "ignore";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Cover events or reports with no reply and no Ticket. select sweeps a whole line of chatter at once."
    }

    fn system_description(&self) -> &str {
        "ignore still covers the named items: it means the input needs no reply and no Ticket, not that it is invisible. Give a short reason. Pass thread so a line of chatter stays recallable with read_thread. select sweeps every event in this batch whose mode, addressed, conversation_id, thread_id or actor match; it never picks reports, cannot see cards that arrived after the batch was claimed, and cannot be combined with event_ids."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "event_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Events this decision covers."
                },
                "report_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Reports this decision covers."
                },
                "select": {
                    "type": "object",
                    "description": "Cover every event in this batch that matches these card fields. Use it instead of event_ids to leave a whole line of chatter alone without listing ids.",
                    "properties": {
                        "mode": {
                            "type": "string",
                            "enum": ["explicit", "in_thread", "ambient", "notify", "service"],
                            "description": "Only events with this mode."
                        },
                        "addressed": {
                            "type": "boolean",
                            "description": "Only events with this addressed flag."
                        },
                        "conversation_id": {
                            "type": "string",
                            "description": "Only events in this conversation."
                        },
                        "thread_id": {
                            "type": "string",
                            "description": "Only events on this Thread."
                        },
                        "actor": {
                            "type": "string",
                            "description": "Only events from this actor id."
                        }
                    },
                    "additionalProperties": false
                },
                "thread": thread_parameter(),
                "reason": {
                    "type": "string",
                    "description": "Why no reply, for the audit log."
                },
            },
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            check_scope(&self.draft, &ctx)?;
            let (event_ids, report_ids) = ignore_coverage(&self.draft, &args)?;
            applied(
                &self.draft,
                RouterDecision {
                    action: RouterAction::Ignore,
                    thread: match args.thread {
                        Some(thread) => Some(thread.into_choice()?),
                        None => None,
                    },
                    ticket_id: None,
                    event_ids,
                    report_ids,
                    target_id: None,
                    question_id: None,
                    text: None,
                    sticker: None,
                    reply_to: None,
                    acknowledgement: None,
                    mandate: None,
                    note: None,
                    defer: false,
                    reason: args.reason,
                },
            )
            .await
        })
    }
}

/// What `ignore` covers: the ids the model named, or every event in the
/// claimed batch that the `select` matches. Matching happens against the batch
/// snapshot, so a card that arrived mid-turn is never swept up, and it never
/// picks reports: those still have to be named.
fn ignore_coverage(draft: &RouterTurn, args: &IgnoreArgs) -> Result<(Vec<String>, Vec<String>)> {
    let Some(select) = &args.select else {
        return Ok((args.event_ids.clone(), args.report_ids.clone()));
    };
    if !args.event_ids.is_empty() {
        bail!("ignore takes event_ids or select, not both");
    }
    if !args.report_ids.is_empty() {
        bail!("ignore select only picks events; name report_ids explicitly");
    }
    if select.is_empty() {
        bail!(
            "ignore select needs at least one of mode, addressed, conversation_id, thread_id, or actor"
        );
    }
    if let Some(mode) = select.mode.as_deref()
        && !EVENT_MODES.contains(&mode)
    {
        bail!("ignore select.mode must be one of {EVENT_MODES:?}, not {mode:?}");
    }
    let event_ids: Vec<String> = draft
        .batch()
        .events
        .iter()
        .filter(|event| select.matches(event))
        .map(|event| event.id.clone())
        .collect();
    if event_ids.is_empty() {
        bail!("ignore select matched no event in this batch");
    }
    Ok((event_ids, Vec::new()))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AnswerQuestionArgs {
    question_id: String,
    event_ids: Vec<String>,
    #[serde(default)]
    reason: Option<String>,
}

struct AnswerQuestionAction {
    draft: Arc<RouterTurn>,
}

impl Tool for AnswerQuestionAction {
    type Args = AnswerQuestionArgs;
    const NAME: &'static str = "answer_question";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Close an open Question with the user's own words. The answer is their original text, never a Router rewrite."
    }

    fn system_description(&self) -> &str {
        "answer_question closes a Question a Worker is waiting on and writes the user's original text as the answer, then wakes the Worker. Use it only when the message answers a question already asked; a new request is attach or dispatch."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "question_id": {
                    "type": "string",
                    "description": "The open Question, written q:<report_id> on its report card."
                },
                "event_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "The user events carrying the answer; their original text is written as-is."
                },
                "reason": {
                    "type": "string",
                    "description": "Why this closes the question, for the audit log."
                }
            },
            "required": ["question_id", "event_ids"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            check_scope(&self.draft, &ctx)?;
            applied(
                &self.draft,
                RouterDecision {
                    action: RouterAction::AnswerQuestion,
                    thread: None,
                    ticket_id: None,
                    event_ids: args.event_ids,
                    report_ids: Vec::new(),
                    target_id: None,
                    question_id: Some(args.question_id),
                    text: None,
                    sticker: None,
                    reply_to: None,
                    acknowledgement: None,
                    mandate: None,
                    note: None,
                    defer: false,
                    reason: args.reason,
                },
            )
            .await
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClarifyArgs {
    question: String,
    #[serde(default)]
    event_ids: Vec<String>,
    #[serde(default)]
    reason: Option<String>,
}

struct ClarifyAction {
    draft: Arc<RouterTurn>,
}

impl Tool for ClarifyAction {
    type Args = ClarifyArgs;
    const NAME: &'static str = "clarify";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Ask which Thread or Ticket an input belongs to; the events wait for the answer."
    }

    fn system_description(&self) -> &str {
        "clarify asks instead of guessing when several Tickets or Threads are plausible or ownership is genuinely unclear. It sends the question, opens a Question without a Ticket, and holds the original events; once the user answers, answer_question puts those events back in the batch to attach or dispatch."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "question": {
                    "type": "string",
                    "description": "The question to the user, in your own voice."
                },
                "event_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Events held until the user answers."
                },
                "reason": {
                    "type": "string",
                    "description": "Why this needs asking, for the audit log."
                }
            },
            "required": ["question", "event_ids"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            check_scope(&self.draft, &ctx)?;
            applied(
                &self.draft,
                RouterDecision {
                    action: RouterAction::Clarify,
                    thread: None,
                    ticket_id: None,
                    event_ids: args.event_ids,
                    report_ids: Vec::new(),
                    target_id: None,
                    question_id: None,
                    text: Some(args.question),
                    sticker: None,
                    reply_to: None,
                    acknowledgement: None,
                    mandate: None,
                    note: None,
                    defer: false,
                    reason: args.reason,
                },
            )
            .await
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FinishArgs {}

struct FinishAction {
    draft: Arc<RouterTurn>,
}

impl Tool for FinishAction {
    type Args = FinishArgs;
    const NAME: &'static str = "finish_batch";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Finish the batch; errors and lists ids if anything is still uncovered."
    }

    fn system_description(&self) -> &str {
        "Call finish_batch once every event and report has exactly one action. It checks coverage and does not execute actions."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {},
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, _args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            check_scope(&self.draft, &ctx)?;
            let count = self.draft.finish().await?;
            Ok(json!({"ok": true, "finished": true, "applied": count}).to_string())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    use crate::channel::draft::DraftRegistry;
    use crate::channel::sender::SentMessage;
    use crate::channel::sender::testing::MockChannelSender;
    use crate::ticket::outbound::OutboundFuture;
    use crate::ticket::{RouterBatch, Trigger, TriggerDraft, TriggerKind};
    use crate::tools::test_context;

    #[derive(Default)]
    struct FakeOutbound {
        files: std::sync::Mutex<Vec<(String, std::path::PathBuf)>>,
        /// Everything that reached the chat, in order, so a test can say what
        /// the reader saw first.
        order: std::sync::Mutex<Vec<String>>,
    }

    impl FakeOutbound {
        fn files(&self) -> Vec<(String, std::path::PathBuf)> {
            self.files.lock().unwrap().clone()
        }

        fn order(&self) -> Vec<String> {
            self.order.lock().unwrap().clone()
        }
    }

    impl RouterOutbound for FakeOutbound {
        fn send<'a>(
            &'a self,
            _conversation_id: &'a str,
            text: &'a str,
        ) -> OutboundFuture<'a, anyhow::Result<SentMessage>> {
            self.order.lock().unwrap().push(format!("text:{text}"));
            Box::pin(async move { Ok(SentMessage::new("sent")) })
        }

        fn send_file<'a>(
            &'a self,
            conversation_id: &'a str,
            path: &'a std::path::Path,
            _caption: Option<&'a str>,
        ) -> OutboundFuture<'a, anyhow::Result<SentMessage>> {
            self.files
                .lock()
                .unwrap()
                .push((conversation_id.to_string(), path.to_path_buf()));
            self.order
                .lock()
                .unwrap()
                .push(format!("file:{}", path.display()));
            Box::pin(async move { Ok(SentMessage::new("file-sent")) })
        }
    }

    /// An outbound whose channels can show drafts, one per conversation, for
    /// the preview path. A batch can span conversations, so a preview has to
    /// reach the sender of the chat its own reply names.
    struct DraftOutbound {
        senders: Vec<(String, Arc<MockChannelSender>)>,
    }

    impl RouterOutbound for DraftOutbound {
        fn send<'a>(
            &'a self,
            _conversation_id: &'a str,
            _text: &'a str,
        ) -> OutboundFuture<'a, anyhow::Result<SentMessage>> {
            Box::pin(async move { Ok(SentMessage::new("sent")) })
        }

        fn draft_sender<'a>(
            &'a self,
            conversation_id: &'a str,
        ) -> OutboundFuture<'a, Option<Arc<dyn ChannelSender>>> {
            let sender = self
                .senders
                .iter()
                .find(|(id, _)| id == conversation_id)
                .map(|(_, sender)| sender.clone() as Arc<dyn ChannelSender>);
            Box::pin(async move { sender })
        }
    }

    async fn draft_turn(
        sender: Arc<MockChannelSender>,
    ) -> (Arc<RouterTurn>, Vec<Arc<dyn DynTool>>) {
        draft_turn_in(
            batch("chat:1", &["m1"]),
            vec![("conv:1".to_string(), sender)],
        )
        .await
    }

    async fn draft_turn_in(
        batch: RouterBatch,
        senders: Vec<(String, Arc<MockChannelSender>)>,
    ) -> (Arc<RouterTurn>, Vec<Arc<dyn DynTool>>) {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let outbound = Arc::new(DraftOutbound { senders });
        let turn = Arc::new(RouterTurn::new(batch, database, outbound, 10));
        let tools = action_tools(turn.clone());
        (turn, tools)
    }

    #[tokio::test]
    async fn a_router_reply_previews_its_text_while_it_streams() {
        let sender = MockChannelSender::with_drafts();
        let (_turn, tools) = draft_turn(sender.clone()).await;

        tool(&tools, "message")
            .on_args_delta(0, r#"{"event_ids":["m1"],"text":"**你好**"}"#)
            .await;

        let drafts = sender.drafts_until(|drafts| !drafts.is_empty()).await;
        assert_eq!(
            drafts,
            vec![(1, "你好".to_string())],
            "the preview is the text as the reader will see it, not the markers"
        );
    }

    #[tokio::test]
    async fn a_stopped_preview_keeps_the_reply_unsent() {
        let registry = DraftRegistry::new();
        let sender = MockChannelSender::with_draft_registry(registry.clone());
        let (turn, tools) = draft_turn(sender.clone()).await;

        tool(&tools, "message")
            .on_args_delta(0, r#"{"event_ids":["m1"],"text":"work in progress"}"#)
            .await;
        let drafts = sender.drafts_until(|drafts| !drafts.is_empty()).await;
        let (draft_id, text) = drafts[0].clone();
        assert_eq!(text, "work in progress");
        assert!(registry.stop(draft_id));

        let error = tool(&tools, "message")
            .call_json(
                json!({"event_ids": ["m1"], "text": "work in progress"}),
                ctx("chat:1"),
            )
            .await
            .map_err(failure)
            .unwrap_err();
        assert_eq!(
            error,
            "Execution { tool: \"message\", message: \"the reader stopped this reply while it was streaming; it was not sent, and you should not resend it\" }"
        );
        let (outcome, _finished) = turn.outcome().await;
        assert_eq!(outcome.applied, 0);
        assert_eq!(sender.sent().len(), 0);
    }

    #[tokio::test]
    async fn a_preview_follows_the_conversation_of_the_event_it_answers() {
        let first_registry = DraftRegistry::new();
        let first = MockChannelSender::with_draft_registry(first_registry.clone());
        let second_registry = DraftRegistry::new();
        let second = MockChannelSender::with_draft_registry(second_registry.clone());
        let (turn, _tools) = draft_turn_in(
            batch_across("chat:1", &[("m1", "conv:1"), ("m2", "conv:2")]),
            vec![
                ("conv:1".to_string(), first.clone()),
                ("conv:2".to_string(), second.clone()),
            ],
        )
        .await;
        let action = MessageAction {
            draft: turn,
            preview: Arc::new(DraftPreview::new()),
            preview_sender: std::sync::Mutex::new(None),
        };

        // A batch spans conversations, so each reply must preview where its
        // own event lives instead of reusing the first chat's sender.
        Tool::on_args_delta(&action, 0, r#"{"event_ids":["m1"],"text":"first"}"#).await;
        first.drafts_until(|drafts| !drafts.is_empty()).await;
        // The first call landed, so the next one starts from an empty preview.
        action.preview.finish(None);
        Tool::on_args_delta(&action, 1, r#"{"event_ids":["m2"],"text":"second"}"#).await;
        second.drafts_until(|drafts| !drafts.is_empty()).await;

        assert_eq!(
            first.drafts(),
            vec![(1, "first".to_string())],
            "the reply to m1 previews where m1 lives"
        );
        assert_eq!(
            second.drafts(),
            vec![(1, "second".to_string())],
            "the reply to m2 previews where m2 lives, not in the first chat"
        );
    }

    #[test]
    fn a_preview_key_only_names_whole_ids() {
        assert_eq!(preview_key(""), (None, None, None));
        assert_eq!(
            preview_key(r#"{"event_ids":["m1","m2"],"report_ids":["r1"],"target_id":"t1"}"#),
            (
                Some("m1".to_string()),
                Some("r1".to_string()),
                Some("t1".to_string())
            )
        );
        // A half-written target must not re-resolve the chat: the key would
        // name a chat the decision never asked for.
        assert_eq!(
            preview_key(r#"{"report_ids":["r1"],"target_id":"t"#),
            (None, Some("r1".to_string()), None)
        );
    }

    /// A batch whose events live in different conversations, as a scope-wide
    /// claim can hand it to one Router turn.
    fn batch_across(scope: &str, events: &[(&str, &str)]) -> RouterBatch {
        let events = events
            .iter()
            .map(|(id, conversation)| {
                let mut draft =
                    TriggerDraft::new(*id, *conversation, scope, "telegram", TriggerKind::Work, 10);
                draft.human = true;
                draft.addressed = true;
                draft.text = Some(format!("event {id}"));
                Trigger::new(draft).unwrap()
            })
            .collect();
        RouterBatch {
            scope: scope.to_string(),
            events,
            reports: Vec::new(),
        }
    }

    fn batch(scope: &str, events: &[&str]) -> RouterBatch {
        let events = events
            .iter()
            .map(|id| {
                let mut draft =
                    TriggerDraft::new(*id, "conv:1", scope, "telegram", TriggerKind::Work, 10);
                draft.human = true;
                draft.addressed = true;
                draft.text = Some(format!("event {id}"));
                Trigger::new(draft).unwrap()
            })
            .collect();
        RouterBatch {
            scope: scope.to_string(),
            events,
            reports: Vec::new(),
        }
    }

    async fn draft(batch: RouterBatch) -> Arc<RouterTurn> {
        draft_with_outbound(batch).await.0
    }

    async fn draft_with_outbound(batch: RouterBatch) -> (Arc<RouterTurn>, Arc<FakeOutbound>) {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let outbound = Arc::new(FakeOutbound::default());
        (
            Arc::new(RouterTurn::new(batch, database, outbound.clone(), 10)),
            outbound,
        )
    }

    fn ctx(scope: &str) -> ToolContext {
        let mut ctx = test_context();
        ctx.scope = scope.to_string();
        ctx
    }

    /// A workspace whose home holds `images/6f3a.png` and whose cwd is the
    /// scratch directory below it, like a Router session.
    fn file_workspace(ctx: &mut ToolContext) -> (std::path::PathBuf, std::path::PathBuf) {
        use crate::workspace::{Workspace, WorkspacePolicy};

        let home = crate::workspace::temp_base("router-files");
        std::fs::create_dir_all(home.join("images")).unwrap();
        let file = home.join("images/6f3a.png");
        std::fs::write(&file, b"png bytes").unwrap();
        let policy = WorkspacePolicy::new(&home).with_cwd(home.join(".weftic"));
        ctx.workspace = Arc::new(Workspace::new(&policy).unwrap());
        (home, file)
    }

    fn failure(error: crate::tools::ToolError) -> String {
        format!("{error:?}")
    }

    fn tool<'a>(tools: &'a [Arc<dyn DynTool>], name: &str) -> &'a Arc<dyn DynTool> {
        tools
            .iter()
            .find(|tool| tool.name() == name)
            .unwrap_or_else(|| panic!("missing tool {name}"))
    }

    #[tokio::test]
    async fn finish_reports_every_uncovered_id() {
        let draft = draft(batch("chat:1", &["m1", "m2"])).await;
        let tools = action_tools(draft.clone());
        let error = tool(&tools, "finish_batch")
            .call_json(json!({}), ctx("chat:1"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert!(
            error.contains("missing events [m1, m2]") && error.contains("missing reports []"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn actions_apply_immediately_and_then_finish() {
        let draft = draft(batch("chat:1", &["m1", "m2"])).await;
        let tools = action_tools(draft.clone());

        let first = tool(&tools, "ignore")
            .call_json(
                json!({"event_ids": ["m1"], "reason": "noise"}),
                ctx("chat:1"),
            )
            .await
            .unwrap();
        assert_eq!(first.text, r#"{"applied":1,"ok":true}"#);
        let (outcome, finished) = draft.outcome().await;
        assert_eq!(outcome.applied, 1);
        assert!(!finished);

        let second = tool(&tools, "ignore")
            .call_json(
                json!({"event_ids": ["m2"], "reason": "noise"}),
                ctx("chat:1"),
            )
            .await
            .unwrap();
        assert_eq!(second.text, r#"{"applied":2,"ok":true}"#);

        let finish = tool(&tools, "finish_batch")
            .call_json(json!({}), ctx("chat:1"))
            .await
            .unwrap();
        assert_eq!(finish.text, r#"{"applied":2,"finished":true,"ok":true}"#);
        let (outcome, finished) = draft.outcome().await;
        assert_eq!(outcome.applied, 2);
        assert!(finished);
        assert!(outcome.failures.is_empty());
    }

    /// A batch where `m2` and `m3` are ambient chatter in one thread and `m1`
    /// is addressed, like a group whose second half is not for the bot.
    fn mixed_batch(scope: &str) -> RouterBatch {
        let mut batch = batch(scope, &["m1", "m2", "m3"]);
        for event in &mut batch.events[1..] {
            event.addressed = false;
            event.thread_id = Some("thread:reply:trig:97".into());
        }
        batch
    }

    #[tokio::test]
    async fn ignore_select_covers_every_matching_event() {
        let draft = draft(mixed_batch("chat:1")).await;
        let tools = action_tools(draft.clone());

        let ignored = tool(&tools, "ignore")
            .call_json(
                json!({"select": {"mode": "ambient"}, "reason": "chatter"}),
                ctx("chat:1"),
            )
            .await
            .unwrap();
        assert_eq!(ignored.text, r#"{"applied":1,"ok":true}"#);

        let error = tool(&tools, "finish_batch")
            .call_json(json!({}), ctx("chat:1"))
            .await
            .unwrap_err();
        let crate::tools::ToolError::Execution { tool, message } = error else {
            panic!("finish_batch did not fail as an execution error");
        };
        assert_eq!(tool, "finish_batch");
        assert_eq!(
            message,
            "batch is not covered: missing events [m1], missing reports []"
        );
    }

    #[tokio::test]
    async fn ignore_select_cannot_be_mixed_with_ids() {
        let draft = draft(mixed_batch("chat:1")).await;
        let tools = action_tools(draft);
        let error = tool(&tools, "ignore")
            .call_json(
                json!({"event_ids": ["m1"], "select": {"mode": "ambient"}}),
                ctx("chat:1"),
            )
            .await
            .map_err(failure)
            .unwrap_err();
        assert_eq!(
            error,
            "Execution { tool: \"ignore\", message: \"ignore takes event_ids or select, not both\" }"
        );
    }

    #[tokio::test]
    async fn ignore_select_that_matches_nothing_fails_loudly() {
        let draft = draft(mixed_batch("chat:1")).await;
        let tools = action_tools(draft);
        let error = tool(&tools, "ignore")
            .call_json(json!({"select": {"mode": "in_thread"}}), ctx("chat:1"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert_eq!(
            error,
            "Execution { tool: \"ignore\", message: \"ignore select matched no event in this batch\" }"
        );
    }

    #[tokio::test]
    async fn ignore_select_needs_at_least_one_field() {
        let draft = draft(mixed_batch("chat:1")).await;
        let tools = action_tools(draft);
        let error = tool(&tools, "ignore")
            .call_json(json!({"select": {}}), ctx("chat:1"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert_eq!(
            error,
            "Execution { tool: \"ignore\", message: \"ignore select needs at least one of mode, addressed, conversation_id, thread_id, or actor\" }"
        );
    }

    #[tokio::test]
    async fn an_action_is_audited_as_soon_as_it_runs() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let draft = Arc::new(RouterTurn::new(
            batch("chat:1", &["m1"]),
            database.clone(),
            Arc::new(FakeOutbound::default()),
            10,
        ));
        let tools = action_tools(draft.clone());
        tool(&tools, "ignore")
            .call_json(json!({"event_ids": ["m1"]}), ctx("chat:1"))
            .await
            .unwrap();

        let rows = database.last_route_decisions("chat:1", 10).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].action, "ignore");
        assert_eq!(rows[0].status, "applied");
        assert_eq!(rows[0].event_ids, vec!["m1".to_string()]);
    }

    #[tokio::test]
    async fn a_failed_action_does_not_cover_its_event() {
        let draft = draft(batch("chat:1", &["m1"])).await;
        let tools = action_tools(draft.clone());
        let error = tool(&tools, "message")
            .call_json(json!({"event_ids": ["m1"], "text": "hi"}), ctx("chat:1"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert!(
            error.contains("message names trigger m1 which does not exist"),
            "{error}"
        );

        let (outcome, finished) = draft.outcome().await;
        assert_eq!(outcome.applied, 0);
        assert_eq!(outcome.failures.len(), 1);
        assert!(!finished);
        let error = tool(&tools, "finish_batch")
            .call_json(json!({}), ctx("chat:1"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert!(error.contains("missing events [m1]"), "{error}");
    }

    /// The batch plus extra events pending for the same scope: cards the
    /// producers steered in while this turn was already running.
    async fn seeded_with_pending(batch: RouterBatch, pending: &[&str]) -> Arc<RouterTurn> {
        use crate::ticket::{Conversation, ConversationKind};

        let database = Arc::new(Database::in_memory().await.unwrap());
        database
            .save_conversation(
                &Conversation::new(
                    "conv:1",
                    "telegram",
                    "acct",
                    "chat:1",
                    ConversationKind::Dm,
                    "chat:1",
                    1,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        for event in &batch.events {
            database.save_trigger(event).await.unwrap();
        }
        for id in pending {
            let mut draft =
                TriggerDraft::new(*id, "conv:1", "chat:1", "telegram", TriggerKind::Work, 10);
            draft.human = true;
            draft.addressed = true;
            draft.text = Some(format!("event {id}"));
            database
                .save_trigger(&Trigger::new(draft).unwrap())
                .await
                .unwrap();
            database
                .enqueue_router_event(&batch.scope, id, 10)
                .await
                .unwrap();
            crate::ticket::delivery::deliver_event_id(&database, &batch.scope, id)
                .await
                .unwrap();
        }
        Arc::new(RouterTurn::new(
            batch,
            database,
            Arc::new(FakeOutbound::default()),
            10,
        ))
    }

    #[tokio::test]
    async fn an_event_steered_during_the_turn_is_a_valid_target() {
        let draft = seeded_with_pending(batch("chat:1", &["m1"]), &["m2"]).await;
        let tools = action_tools(draft.clone());

        let result = tool(&tools, "ignore")
            .call_json(
                json!({"event_ids": ["m2"], "reason": "noise"}),
                ctx("chat:1"),
            )
            .await
            .unwrap();
        assert_eq!(result.text, r#"{"applied":1,"ok":true}"#);
        assert!(
            !draft
                .database
                .router_item_pending("chat:1", "event", "m2")
                .await
                .unwrap()
        );
        // The card for the decided event goes with it: a later turn must not
        // offer an item that is already settled.
        let key = crate::ticket::router_service::ticket_router_session_key("chat:1");
        assert_eq!(
            draft
                .database
                .pending_count(key.as_str(), crate::database::inbox::STEP)
                .await
                .unwrap(),
            0
        );

        // A late card is a valid target, not a new obligation: the batch the
        // turn opened with still has to be covered.
        let error = tool(&tools, "finish_batch")
            .call_json(json!({}), ctx("chat:1"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert!(error.contains("missing events [m1]"), "{error}");
    }

    #[tokio::test]
    async fn an_id_that_is_neither_batched_nor_pending_is_rejected() {
        let draft = draft(batch("chat:1", &["m1"])).await;
        let tools = action_tools(draft);
        let error = tool(&tools, "ignore")
            .call_json(json!({"event_ids": ["m9"]}), ctx("chat:1"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert_eq!(
            error,
            "Execution { tool: \"ignore\", message: \"event m9 is not in this batch and is not pending for scope chat:1\" }"
        );
    }
    async fn seeded(batch: RouterBatch) -> (Arc<RouterTurn>, Arc<FakeOutbound>) {
        use crate::ticket::{Conversation, ConversationKind};

        let database = Arc::new(Database::in_memory().await.unwrap());
        database
            .save_conversation(
                &Conversation::new(
                    "conv:1",
                    "telegram",
                    "acct",
                    "chat:1",
                    ConversationKind::Dm,
                    "chat:1",
                    1,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        for event in &batch.events {
            database.save_trigger(event).await.unwrap();
        }
        let outbound = Arc::new(FakeOutbound::default());
        (
            Arc::new(RouterTurn::new(batch, database, outbound.clone(), 10)),
            outbound,
        )
    }

    #[tokio::test]
    async fn message_sends_files_before_the_text() {
        let (draft, outbound) = seeded(batch("chat:1", &["m1"])).await;
        let tools = action_tools(draft.clone());
        let mut ctx = ctx("chat:1");
        let (_home, file) = file_workspace(&mut ctx);

        let result = tool(&tools, "message")
            .call_json(
                json!({"event_ids": ["m1"], "text": "画好了。", "files": ["images/6f3a.png"]}),
                ctx,
            )
            .await
            .unwrap();

        assert_eq!(
            result.text,
            r#"{"applied":1,"files_sent":["file-sent"],"ok":true}"#
        );
        assert_eq!(
            outbound.files(),
            vec![("conv:1".to_string(), file.canonicalize().unwrap())]
        );
        assert_eq!(
            outbound.order(),
            vec![
                format!("file:{}", file.canonicalize().unwrap().display()),
                "text:画好了。".to_string(),
            ],
            "the file is its own message before the text, so the text can say the file is already there"
        );
        let (outcome, _) = draft.outcome().await;
        assert_eq!(outcome.applied, 1);
    }

    #[tokio::test]
    async fn a_missing_file_leaves_the_event_queued() {
        let (draft, outbound) = seeded(batch("chat:1", &["m1"])).await;
        let tools = action_tools(draft.clone());
        let mut tool_ctx = ctx("chat:1");
        file_workspace(&mut tool_ctx);
        let missing = tool_ctx.workspace.cwd().join("images/nope.png");

        let error = tool(&tools, "message")
            .call_json(
                json!({"event_ids": ["m1"], "text": "画好了。", "files": ["images/nope.png"]}),
                tool_ctx,
            )
            .await
            .map_err(failure)
            .unwrap_err();

        assert_eq!(
            error,
            format!(
                "Execution {{ tool: \"message\", message: \"there is no file at {}; pass a path that exists in the workspace, for example the absolute path from a report ref\" }}",
                missing.display()
            )
        );
        assert!(outbound.files().is_empty());
        let (outcome, finished) = draft.outcome().await;
        assert_eq!(outcome.applied, 0);
        assert!(outcome.failures.is_empty());
        assert!(!finished);
        let error = tool(&tools, "finish_batch")
            .call_json(json!({}), ctx("chat:1"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert!(error.contains("missing events [m1]"), "{error}");
    }

    #[tokio::test]
    async fn a_partial_batch_stays_queued_for_the_next_turn() {
        let draft = draft(batch("chat:1", &["m1", "m2"])).await;
        let tools = action_tools(draft.clone());
        tool(&tools, "ignore")
            .call_json(json!({"event_ids": ["m1"]}), ctx("chat:1"))
            .await
            .unwrap();

        let (outcome, finished) = draft.outcome().await;
        assert_eq!(outcome.applied, 1);
        assert!(!finished);
        let error = tool(&tools, "finish_batch")
            .call_json(json!({}), ctx("chat:1"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert!(error.contains("missing events [m2]"), "{error}");
    }

    #[tokio::test]
    async fn a_second_action_for_the_same_event_is_rejected() {
        let draft = draft(batch("chat:1", &["m1"])).await;
        let tools = action_tools(draft.clone());
        tool(&tools, "ignore")
            .call_json(json!({"event_ids": ["m1"]}), ctx("chat:1"))
            .await
            .unwrap();
        let error = tool(&tools, "ignore")
            .call_json(json!({"event_ids": ["m1"]}), ctx("chat:1"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert!(error.contains("event m1 is already covered"), "{error}");
    }

    #[tokio::test]
    async fn an_action_outside_the_batch_is_rejected() {
        let draft = draft(batch("chat:1", &["m1"])).await;
        let tools = action_tools(draft.clone());
        let error = tool(&tools, "ignore")
            .call_json(json!({"event_ids": ["m9"]}), ctx("chat:1"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert!(error.contains("event m9 is not in this batch"), "{error}");
    }

    #[tokio::test]
    async fn an_action_for_another_scope_is_rejected() {
        let draft = draft(batch("chat:1", &["m1"])).await;
        let tools = action_tools(draft.clone());
        let error = tool(&tools, "ignore")
            .call_json(json!({"event_ids": ["m1"]}), ctx("chat:2"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert!(
            error.contains("this batch belongs to scope chat:1, not chat:2"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn every_action_is_in_the_router_group() {
        let draft = draft(batch("chat:1", &[])).await;
        let tools = action_tools(draft);
        let names: Vec<&str> = tools.iter().map(|tool| tool.name()).collect();
        assert_eq!(
            names,
            vec![
                "message",
                "attach",
                "dispatch",
                "ignore",
                "answer_question",
                "clarify",
                "finish_batch"
            ]
        );
        assert!(tools.iter().all(|tool| tool.group() == ToolGroup::Router));
    }
}
