use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow};
use genai::chat::ChatMessage;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::warn;

use crate::access::{Admission, SoftTrigger};
use crate::agent_engine::AgentEngine;
use crate::channel::{ChannelChatType, DeliveryTarget, SessionKey};
use crate::clock::Clock;
use crate::command;
use crate::config::reply_decision::ReplyDecisionConfig;
use crate::context;
use crate::database::Database;
use crate::database::events::{AppendOutcome, EventQuery, StoredEvent};
use crate::database::watches::ThreadWatch;
use crate::event::{Event, EventId, EventOrigin, Timestamp};
use crate::identity::ObservedIdentity;
use crate::media::download::{self, DownloadRequest};
use crate::media::{self, ImageInliner, MediaFetcher, MediaStore};
use crate::output::OutputSink;
use crate::projection::{self, InlineMedia, Projected, Roster};
use crate::reply_judge::{JudgeFailure, JudgeOutcome, JudgeRequest, ReplyJudge};
use crate::router::RouterRegistry;
use crate::scope::ScopeChoice;
use crate::session::Session;
use crate::session::history::{SessionTurn, TurnStatus};
use crate::session::resolver::SessionResolver;
use crate::thread::{ChatDescriptor, ChatId};
use crate::thread_judge::{LiveThread, ThreadGate, ThreadJudge, ThreadOutcome, ThreadRequest};
use crate::workspace::{Room, WorkspaceResolver};

const SESSION_QUEUE: usize = 16;
/// Upper bound on how long shutdown waits for queued turns to finish.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

pub enum SessionInput {
    Turn {
        events: Vec<StoredEvent>,
        roster: Roster,
        sink: Arc<dyn OutputSink>,
        reply: oneshot::Sender<anyhow::Result<()>>,
    },
    /// Runtime feedback that belongs to this session alone (a job finishing),
    /// never an inbound event: it opens a turn but is not ingested, routed or
    /// fanned out to subscribers.
    Notice { text: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestOutcome {
    Turn {
        event_id: EventId,
    },
    Duplicate {
        event_id: EventId,
    },
    /// Handed to the router queue; the driver does not wait for a turn.
    Dispatched {
        event_id: EventId,
    },
    /// Recorded (for audit/dedup) but the access gate refused to open a turn.
    Ignored {
        event_id: EventId,
    },
    /// Answering a `/command` directly; no session, worker or model was
    /// involved.
    Command {
        event_id: EventId,
    },
}

/// Whether a soft-trigger event may spend a judge call right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JudgeGate {
    Allowed,
    Cooldown,
    Budget,
}

#[derive(Clone)]
pub struct SessionHandle {
    tx: mpsc::Sender<SessionInput>,
}

impl SessionHandle {
    pub async fn submit(&self, input: SessionInput) -> Result<()> {
        self.tx
            .send(input)
            .await
            .map_err(|_| anyhow!("session task is gone"))
    }
}

/// A routed session: the cloneable submit handle plus the task that owns it.
struct SessionEntry {
    handle: SessionHandle,
    task: JoinHandle<()>,
}

/// Shared routing state. Every field is either immutable or internally locked,
/// so the manager can be called concurrently from many drivers (`&self`).
pub struct SessionManager {
    engine: Arc<AgentEngine>,
    resolver: SessionResolver,
    workspaces: WorkspaceResolver,
    sessions: Mutex<HashMap<SessionKey, SessionEntry>>,
    database: Arc<Database>,
    media: Arc<MediaStore>,
    agent_id: String,
    /// The fixed zone every model-facing timestamp is rendered in (§11.2).
    clock: Clock,
    /// When set, admitted events go to their scope's router instead of a chat
    /// session.
    router: Option<Arc<RouterRegistry>>,
    /// Live task workers; a subscribed thread's events bypass the router.
    workers: Option<Arc<crate::worker::WorkerManager>>,
    /// When set, admitted events are owned by the Ticket runtime: the Router
    /// consumes them from `router_pending` and Workers execute Assignments.
    /// The legacy worker/router branches below must not run as well.
    ticket_mode: bool,
    /// The inbound transfer queue behind the media ledger; without it the
    /// manager falls back to the pre-turn blocking fetch.
    downloads: Option<Arc<crate::media::download::MediaDownloads>>,
    /// Soft reply decision; `None` keeps the hard-trigger-only gate.
    reply_decision: Option<ReplyDecisionConfig>,
    /// Names that count as an address when they open a group message.
    bot_names: Vec<String>,
    judge: Option<ReplyJudge>,
    /// Chooses which live topic owns a message nothing structural claimed.
    thread_judge: Option<Arc<ThreadJudge>>,
    review_state: Arc<Mutex<ReviewState>>,
}

/// Per-thread cooldown and the global judge-call budget.
#[derive(Default)]
struct ReviewState {
    /// A thread that produced a "no" waits before spending another call.
    last_decline_by_thread: HashMap<String, Instant>,
    /// Consecutive declines on a thread; the wait doubles per decline.
    declines_by_thread: HashMap<String, u32>,
    calls: VecDeque<Instant>,
}

impl SessionManager {
    pub fn new(
        engine: Arc<AgentEngine>,
        resolver: SessionResolver,
        agent_id: impl Into<String>,
        database: Arc<Database>,
        media: Arc<MediaStore>,
        clock: Clock,
    ) -> Self {
        let workspaces =
            WorkspaceResolver::new(resolver.workspace_base().to_path_buf(), database.clone());

        Self {
            engine,
            resolver,
            workspaces,
            sessions: Mutex::new(HashMap::new()),
            database,
            media,
            agent_id: agent_id.into(),
            clock,
            router: None,
            workers: None,
            ticket_mode: false,
            downloads: None,
            reply_decision: None,
            bot_names: Vec::new(),
            judge: None,
            thread_judge: None,
            review_state: Arc::new(Mutex::new(ReviewState::default())),
        }
    }

    /// Route every admitted event to its scope's router instead of a per-chat
    /// session.
    pub fn with_router(mut self, router: Arc<RouterRegistry>) -> Self {
        self.router = Some(router);
        self
    }

    /// Enable the fast path: events for a thread with a live worker go straight
    /// to that worker instead of the router queue.
    pub fn with_workers(mut self, workers: Arc<crate::worker::WorkerManager>) -> Self {
        self.workers = Some(workers);
        self
    }

    /// Hand admitted events to the Ticket runtime. The event is recorded as a
    /// Conversation/Trigger (and queued for the Router) here, then this manager
    /// returns `Dispatched`; the legacy worker and router branches are skipped.
    pub fn with_ticket_mode(mut self, enabled: bool) -> Self {
        self.ticket_mode = enabled;
        self
    }

    /// Download inbound attachments in the background, tracked in the ledger.
    pub fn with_downloads(
        mut self,
        downloads: Arc<crate::media::download::MediaDownloads>,
    ) -> Self {
        self.downloads = Some(downloads);
        self
    }

    /// Names the bot answers to when a group message opens with one. The
    /// platform username is always checked; this covers names that never
    /// reach the envelope (for example a QQ bot with no bot identity).
    pub fn with_bot_names(mut self, names: Vec<String>) -> Self {
        self.bot_names = names;
        self
    }

    /// Enable the soft reply decision (names + watch -> judge).
    pub fn with_reply_decision(mut self, config: ReplyDecisionConfig) -> Self {
        self.judge = Some(ReplyJudge::new(self.engine.model(), config.clone()));
        self.reply_decision = Some(config);
        self
    }

    /// Let the topic judge place a message that no structural rule claimed.
    pub fn with_thread_judge(
        mut self,
        config: crate::config::thread_judge::ThreadJudgeConfig,
    ) -> Self {
        self.thread_judge = Some(Arc::new(ThreadJudge::new(self.engine.model(), config)));
        self
    }

    /// Whether a group reply points at a message that already belongs to a
    /// Ticket Thread. The parent lookup is intentionally read-only: a missing
    /// or unresolved parent stays an ordinary side message.
    async fn replies_in_known_thread(&self, event: &Event) -> bool {
        let EventOrigin::Platform(platform) = &event.origin else {
            return false;
        };
        if platform.target.chat_type() != ChannelChatType::Group {
            return false;
        }
        let reply_to = platform
            .envelope
            .reply_to
            .as_ref()
            .map(|reply| reply.message_id.as_str());
        let quote_of = platform.quote_ref.as_deref();
        if reply_to.is_none() && quote_of.is_none() {
            return false;
        }
        let conversation_id = crate::ticket::ingest::conversation_id_for(platform);
        match self
            .database
            .reply_thread(&conversation_id, reply_to, quote_of)
            .await
        {
            Ok(thread) => thread.is_some(),
            Err(error) => {
                warn!(target: "access", "reading the reply Thread failed: {error:#}");
                false
            }
        }
    }

    /// Append an inbound event (deduping it), then route it to its session.
    pub async fn ingest(
        &self,
        mut event: Event,
        sink: Arc<dyn OutputSink>,
        reply: oneshot::Sender<anyhow::Result<()>>,
    ) -> Result<IngestOutcome> {
        // Give every media part its stable `media://` handle before storing it;
        // the bytes are downloaded later, in the session task.
        media::tag_event(&mut event);
        // A platform may name the message being quoted without inlining it
        // (QQ images and older messages); the ledger fills the gap before
        // anything reads the event.
        if let Err(error) = self.database.resolve_quote(&mut event).await {
            warn!(target: "quotes", "resolving a quoted message failed: {error:#}");
        }

        let key = session_key_for(&event, &self.agent_id)?;
        // Soft triggers must be read before the gate.
        let review = self.reply_decision.as_ref().filter(|config| config.enabled);
        let thread = crate::thread::thread_of(&event);
        let watch = match thread.as_ref() {
            Some(thread) if review.is_some() => match self.database.watch(thread.as_str()).await {
                Ok(watch) => watch,
                Err(error) => {
                    warn!(target: "reply", "reading the thread watch failed: {error:#}");
                    None
                }
            },
            _ => None,
        };
        // After the router spoke on a thread, keep the next few un-addressed
        // messages reviewable instead of dropping them at the gate.
        let followup = match (thread.as_ref(), review) {
            (Some(thread), Some(config)) if config.followup_secs > 0 => {
                match self.database.last_router_event_at(thread.as_str()).await {
                    Ok(Some(at)) => {
                        let now = crate::event::Timestamp::now().as_millis();
                        now.saturating_sub(at) <= (config.followup_secs as i64) * 1_000
                    }
                    Ok(None) => false,
                    Err(error) => {
                        warn!(target: "reply", "reading the last router event failed: {error:#}");
                        false
                    }
                }
            }
            _ => false,
        };
        // The gate runs before any turn is created; a denied event is still
        // recorded below (audit + dedup), it just never reaches a session.
        let heuristic = review.is_some_and(|config| {
            config.heuristic_enabled
                && crate::access::heuristic_score(&event.plain_text()) >= config.heuristic_threshold
        });
        let soft = self
            .reply_decision
            .as_ref()
            .filter(|config| config.enabled)
            .map(|config| SoftTrigger {
                names: &config.names,
                watch: watch.is_some(),
                followup,
                heuristic,
            });
        let in_thread = self.replies_in_known_thread(&event).await;
        let admission =
            self.resolver
                .admit_with_thread_names(&event, soft, in_thread, &self.bot_names);

        match self.database.append_event(&event).await? {
            AppendOutcome::Duplicate(event_id) => Ok(IngestOutcome::Duplicate { event_id }),
            AppendOutcome::Appended(event_id) => {
                self.database.ensure_thread(&event).await?;
                if let Err(error) = self.database.record_quote(event_id, &event).await {
                    warn!(target: "quotes", "recording a quote handle failed: {error:#}");
                }
                self.record_presence(&event).await;
                let scope = self.record_scope(&event, event_id).await;

                let stored = self
                    .database
                    .get_event(event_id)
                    .await?
                    .ok_or_else(|| anyhow!("event {event_id:?} vanished right after append"))?;

                if admission == Admission::Denied {
                    self.database.mark_event_route(event_id, "blocked").await?;
                    // A dropped message opens no turn, but its attachments can
                    // still belong to the record: read_thread and read_trigger
                    // show the message to the model, and a `media://` handle
                    // with no bytes behind it is a dead end it cannot recover
                    // from (a picture posted to a group without @bot, answered
                    // by the next message, used to answer "the gateway kept no
                    // bytes"). Fetch them when the chat itself is admitted; a
                    // chat the gate does not admit keeps nothing.
                    let admitted_chat = self.resolver.chat_admitted(&stored.event);
                    if admitted_chat {
                        self.enqueue_media(&stored).await;
                    }
                    let why = if admitted_chat {
                        "no trigger"
                    } else {
                        "chat not admitted"
                    };
                    tracing::info!(target: "access", "dropped event for `{key}` ({why})");
                    return Ok(IngestOutcome::Ignored { event_id });
                }

                // A `/command` is answered right here: no media fetch, no
                // worker, no router batch, no turn. It runs after the gate and
                // the append so admission, dedup and the audit trail all stay
                // the single authority for what reached this point.
                if let Some(outcome) = self.dispatch_command(&stored, &key, &scope).await? {
                    return Ok(outcome);
                }

                // In Ticket mode this is the hand-off to the new Router: the
                // event becomes a Conversation, a Trigger and (when the
                // platform gave one) a message ref. Legacy mode leaves the new
                // tables alone. A failure here is logged, not fatal: the event
                // itself is already durable.
                let addressed = self.resolver.addressed(&stored.event, &self.bot_names);
                if self.ticket_mode
                    && let Err(error) = self
                        .database
                        .record_ingested_event(
                            &stored.event,
                            event_id,
                            &scope,
                            addressed,
                            admission != Admission::Denied,
                        )
                        .await
                {
                    warn!(target: "ticket", "recording the event in the ticket model failed: {error:#}");
                }

                // Record and start fetching attachments before anyone routes
                // the event: the router and a live worker both see the handle.
                self.enqueue_media(&stored).await;

                // In Ticket mode the new runtime owns this event from here: the
                // Router consumes slow-path batches and Workers consume
                // TicketInputs. Running the legacy branches too would answer
                // the same message twice.
                if self.ticket_mode {
                    return Ok(IngestOutcome::Dispatched { event_id });
                }

                if let (Some(workers), Some(thread)) =
                    (&self.workers, crate::thread::thread_of(&stored.event))
                {
                    // The same block a dispatch brief uses: a worker has to
                    // know who is talking and when before it can decide whether
                    // the message is its own.
                    let text = match &stored.event.origin {
                        crate::event::EventOrigin::Platform(platform) => {
                            let who = self.speaker(platform).await;
                            crate::worker::source_block(
                                event_id.0,
                                platform,
                                &crate::projection::event_body(&stored.event),
                                who.as_deref(),
                                &self.clock,
                            )
                        }
                        _ => crate::projection::event_body(&stored.event),
                    };
                    // Only a message a person typed is something a worker can
                    // owe an answer to; stickers, bot posts and service events
                    // ride along as context and never enter its ledger.
                    let classifiable = matches!(
                        &stored.event.origin,
                        crate::event::EventOrigin::Platform(platform)
                            if platform.kind == crate::event::PlatformKind::Message
                                && !platform.envelope.sender_is_bot
                    );
                    // A chat can run several topics; the message goes to the
                    // one worker that owns it, and only when that is
                    // unambiguous. Otherwise the router decides.
                    let mut owner = crate::thread_owner::owner(
                        &self.database,
                        &stored,
                        &thread,
                        crate::thread_owner::now_ms(),
                    )
                    .await?;
                    // A message nobody structurally owns may still continue
                    // one of the topics this chat is running.
                    if owner.is_none()
                        && let crate::event::EventOrigin::Platform(platform) = &stored.event.origin
                    {
                        owner = self.judge_thread(&stored, &thread, platform).await;
                    }
                    if let Some(owner) = owner
                        && workers.deliver(&owner, text, event_id, classifiable).await > 0
                    {
                        self.database.mark_event_route(event_id, "direct").await?;
                        // The fast path skips the router's tool call, not its
                        // view of the thread: keep a cheap observation so the
                        // next batch knows what the user actually said.
                        if let Some(routers) = &self.router {
                            routers.handle(&scope).observe(stored);
                        }
                        let _ = reply.send(Ok(()));
                        return Ok(IngestOutcome::Dispatched { event_id });
                    }
                }

                if admission == Admission::NeedsReview && self.router.is_none() {
                    self.database.mark_event_route(event_id, "blocked").await?;
                    tracing::info!(target: "reply", "review without a router; dropped");
                    return Ok(IngestOutcome::Ignored { event_id });
                }

                if let Some(routers) = &self.router {
                    let router = routers.handle(&scope);
                    let note = if admission == Admission::NeedsReview {
                        let thread = crate::thread::thread_of(&stored.event)
                            .ok_or_else(|| anyhow!("review event has no thread"))?;
                        let named = self.reply_decision.as_ref().is_some_and(|config| {
                            let text = stored.event.plain_text().to_lowercase();
                            config
                                .names
                                .iter()
                                .any(|name| !name.is_empty() && text.contains(&name.to_lowercase()))
                        });
                        let cause = if watch.is_some() {
                            "watch"
                        } else if named {
                            "name"
                        } else if followup {
                            "followup"
                        } else {
                            "heuristic"
                        };
                        match self.judge_gate(thread.as_str()) {
                            JudgeGate::Allowed => {}
                            JudgeGate::Cooldown => {
                                self.record_decision(
                                    event_id,
                                    thread.as_str(),
                                    cause,
                                    "cooldown",
                                    false,
                                    None,
                                    "thread is cooling down after a decline",
                                )
                                .await;
                                self.database.mark_event_route(event_id, "blocked").await?;
                                tracing::info!(target: "reply", "judge cooldown skipped `{thread}` ({cause})");
                                return Ok(IngestOutcome::Ignored { event_id });
                            }
                            JudgeGate::Budget => {
                                self.record_decision(
                                    event_id,
                                    thread.as_str(),
                                    cause,
                                    "budget",
                                    false,
                                    None,
                                    "judge budget exhausted (max_judge_per_10min)",
                                )
                                .await;
                                self.database.mark_event_route(event_id, "blocked").await?;
                                tracing::info!(target: "reply", "judge budget skipped `{thread}` ({cause})");
                                return Ok(IngestOutcome::Ignored { event_id });
                            }
                        }
                        match self
                            .run_judge(&stored, thread.as_str(), watch.as_ref())
                            .await
                        {
                            JudgeOutcome::Verdict(verdict) if verdict.notify => {
                                self.record_accept(thread.as_str());
                                self.record_decision(
                                    event_id,
                                    thread.as_str(),
                                    cause,
                                    "granted",
                                    true,
                                    Some(verdict.confidence),
                                    &verdict.reason,
                                )
                                .await;
                                tracing::info!(target: "reply", "judge admitted `{thread}` ({cause}): {}", verdict.reason);
                                Some(format!("{cause}: {}", verdict.reason))
                            }
                            JudgeOutcome::Verdict(verdict) => {
                                self.record_decline(thread.as_str());
                                self.record_decision(
                                    event_id,
                                    thread.as_str(),
                                    cause,
                                    "declined",
                                    false,
                                    Some(verdict.confidence),
                                    &verdict.reason,
                                )
                                .await;
                                tracing::info!(target: "reply", "judge declined `{thread}`: {}", verdict.reason);
                                self.database.mark_event_route(event_id, "blocked").await?;
                                return Ok(IngestOutcome::Ignored { event_id });
                            }
                            JudgeOutcome::Failed { failure, detail } => {
                                self.record_decision(
                                    event_id,
                                    thread.as_str(),
                                    cause,
                                    failure.as_str(),
                                    false,
                                    None,
                                    &detail,
                                )
                                .await;
                                tracing::info!(target: "reply", "judge {} `{thread}`: {detail}", failure.as_str());
                                self.database.mark_event_route(event_id, "blocked").await?;
                                return Ok(IngestOutcome::Ignored { event_id });
                            }
                        }
                    } else {
                        None
                    };
                    router.submit_with_note(stored, note).await?;
                    self.database.mark_event_route(event_id, "router").await?;
                    let _ = reply.send(Ok(()));
                    return Ok(IngestOutcome::Dispatched { event_id });
                }

                let roster = self.roster_for(std::slice::from_ref(&stored)).await;

                self.submit(
                    &key,
                    SessionInput::Turn {
                        events: vec![stored],
                        roster,
                        sink,
                        reply,
                    },
                )
                .await?;
                self.database.mark_event_route(event_id, "direct").await?;

                Ok(IngestOutcome::Turn { event_id })
            }
        }
    }

    /// Answer a `/command` without the model. `Ok(None)` means the text is not
    /// a command this sender may run, so it routes as usual.
    async fn dispatch_command(
        &self,
        stored: &StoredEvent,
        key: &SessionKey,
        scope: &str,
    ) -> Result<Option<IngestOutcome>> {
        let EventOrigin::Platform(platform) = &stored.event.origin else {
            return Ok(None);
        };
        // Only a typed message is a command; an edit, a service event or a
        // callback is not a fresh slash line and rides the normal path.
        if platform.kind != crate::event::PlatformKind::Message {
            return Ok(None);
        }
        // Classify before any read: a message that is not a command costs one
        // parse and nothing else.
        let text = stored.event.plain_text();
        // Ownership is per sender here: a group session is a member chat, but
        // its owner may still run owner-only commands from inside it.
        let role = self
            .resolver
            .role_for_sender(&platform.target, &platform.envelope.sender_platform_id);
        let Some(command) = command::identify(&text, role) else {
            return Ok(None);
        };
        // A channel with no sender (the local WebUI today) cannot answer, so
        // the text becomes an ordinary turn instead of being swallowed.
        let Some(sender) = self.resolver.sender_for(&platform.target) else {
            return Ok(None);
        };

        // Only an answer that declares `needs_facts` pays for the reads; every
        // other command stays query-free.
        let facts = if command.needs_facts {
            self.status_facts(key, &platform.target, scope, stored.id)
                .await
        } else {
            command::StatusFacts::default()
        };
        let request = command::Request {
            key,
            target: &platform.target,
            role,
            scope,
            sender: platform.envelope.sender_name.as_deref(),
            facts,
        };
        let answer = command.answer(&request);

        let anchor = sender
            .reply_key(platform)
            .map(crate::channel::sender::ReplyAnchor::new);
        let sent = match sender.send_message(&answer, anchor.as_ref()).await {
            Ok(sent) => sent,
            Err(error) => {
                // A failed answer must not eat the message: let it take the turn
                // path and reach the model like any other text.
                warn!(target: "command", "sending a command reply failed: {error:#}");
                return Ok(None);
            }
        };
        // The answer is already delivered, so a failed bookkeeping write must
        // not report the command as failed. Recording the exchange keeps a
        // reply to the bot answer resolvable in the Ticket model.
        let reference_id = sent.ref_key.as_deref().unwrap_or(&sent.id);
        if self.ticket_mode
            && let Err(error) = self
                .database
                .record_command_exchange(
                    &stored.event,
                    stored.id,
                    scope,
                    reference_id,
                    Timestamp::now().as_millis(),
                )
                .await
        {
            warn!(target: "command", "recording the command exchange failed: {error:#}");
        }
        if let Err(error) = self.database.mark_event_route(stored.id, "command").await {
            warn!(target: "command", "recording the command route failed: {error:#}");
        }

        Ok(Some(IngestOutcome::Command {
            event_id: stored.id,
        }))
    }

    /// The read-only facts `/status` reports. Best effort: a failed read drops
    /// its line instead of failing the answer.
    async fn status_facts(
        &self,
        key: &SessionKey,
        target: &DeliveryTarget,
        scope: &str,
        event: EventId,
    ) -> command::StatusFacts {
        // The chat's bound directory, when it has one. Read-only: commands
        // never create a workspace.
        let workspace = match self
            .database
            .chat_workspace(ChatId::new(target).as_str())
            .await
        {
            Ok(workspace) => workspace.map(|record| record.path),
            Err(error) => {
                warn!(target: "command", "reading the chat workspace failed: {error:#}");
                None
            }
        };
        // A topic is a thread only in groups; a direct chat's thread is
        // plumbing the owner does not need.
        let thread = if target.chat_type() == ChannelChatType::Group {
            match self.database.event_thread(event).await {
                Ok(thread) => thread,
                Err(error) => {
                    warn!(target: "command", "reading the event thread failed: {error:#}");
                    None
                }
            }
        } else {
            None
        };
        let stats = match self.database.session_stats(key).await {
            Ok(stats) => Some(stats),
            Err(error) => {
                warn!(target: "command", "reading the session stats failed: {error:#}");
                None
            }
        };
        let usage = match self.database.session_usage(key).await {
            Ok(usage) => Some(usage),
            Err(error) => {
                warn!(target: "command", "reading the session usage failed: {error:#}");
                None
            }
        };
        let total_usage = match self.database.total_usage().await {
            Ok(usage) => Some(usage),
            Err(error) => {
                warn!(target: "command", "reading total usage failed: {error:#}");
                None
            }
        };
        let workers = match self.database.running_task_count_in_scope(scope).await {
            Ok(workers) => Some(workers),
            Err(error) => {
                warn!(target: "command", "counting the running workers failed: {error:#}");
                None
            }
        };
        let tasks = match self.database.task_counts_in_scope(scope).await {
            Ok(counts) => Some(command::Tasks {
                open_tickets: counts.open_tickets,
                running_assignments: counts.running_assignments,
                live_workers: counts.live_workers,
                pending_reports: counts.pending_reports,
            }),
            Err(error) => {
                warn!(target: "command", "counting the open tasks failed: {error:#}");
                None
            }
        };

        command::StatusFacts {
            workspace,
            thread,
            history: stats.map(|stats| command::History {
                turns: stats.turn_count,
                last_active: stats.last_active.map(Timestamp::from_millis),
            }),
            usage: usage.map(|usage| command::Usage {
                calls: usage.calls,
                prompt_tokens: usage.prompt_tokens,
                completion_tokens: usage.completion_tokens,
                cached_tokens: usage.cached_tokens,
                reasoning_tokens: usage.reasoning_tokens,
            }),
            total_usage: total_usage.map(|usage| command::Usage {
                calls: usage.calls,
                prompt_tokens: usage.prompt_tokens,
                completion_tokens: usage.completion_tokens,
                cached_tokens: usage.cached_tokens,
                reasoning_tokens: usage.reasoning_tokens,
            }),
            workers,
            tasks,
            now: Some(Timestamp::now()),
        }
    }

    /// Ask the topic judge which live topic owns this message, if any. Best
    /// effort: every failure leaves the message to the router.
    async fn judge_thread(
        &self,
        stored: &crate::database::events::StoredEvent,
        thread: &crate::thread::ThreadId,
        platform: &crate::event::PlatformEvent,
    ) -> Option<crate::thread::ThreadId> {
        let judge = self.thread_judge.as_ref()?;
        let live = match self.database.live_workers_in_chat(&thread.chat()).await {
            Ok(live) => live,
            Err(error) => {
                warn!(target: "thread_judge", "reading the live topics failed: {error:#}");
                return None;
            }
        };
        if live.is_empty() {
            return None;
        }
        let now = crate::event::Timestamp::now();
        let body = crate::projection::event_body(&stored.event);
        if !self.thread_candidate(platform, &body, &live, now) {
            return None;
        }
        let sender = platform
            .envelope
            .sender_name
            .clone()
            .unwrap_or_else(|| platform.envelope.sender_platform_id.clone());
        match judge.permit(thread.as_str(), &sender) {
            ThreadGate::Allowed => {}
            gate => {
                let cause = match gate {
                    ThreadGate::Cooldown => "cooldown",
                    _ => "budget",
                };
                self.record_decision(
                    stored.id,
                    thread.as_str(),
                    "topic",
                    cause,
                    false,
                    None,
                    "the topic judge is not spending a call right now",
                )
                .await;
                return None;
            }
        }
        let mut roots = Vec::with_capacity(live.len());
        for worker in &live {
            let root = match worker.trigger_event_id {
                Some(id) => self
                    .database
                    .get_event(crate::event::EventId(id as u64))
                    .await
                    .ok()
                    .flatten()
                    .map(|record| record.event.plain_text())
                    .unwrap_or_default(),
                None => String::new(),
            };
            roots.push(root);
        }
        let topics: Vec<LiveThread> = live
            .iter()
            .zip(roots.iter())
            .map(|(worker, root)| LiveThread {
                id: worker.id.clone(),
                brief: worker.brief.clone(),
                owner: worker.owner_sender.clone(),
                last_active: crate::event::Timestamp::from_millis(worker.last_active_at),
                root: root.clone(),
            })
            .collect();
        let request = ThreadRequest {
            chat: thread.as_str(),
            sender: &sender,
            when: platform.envelope.date,
            now,
            text: &body,
            topics: &topics,
        };
        match judge.choose(&request).await {
            ThreadOutcome::Picked {
                topic,
                confidence,
                reason,
            } => {
                self.record_decision(
                    stored.id,
                    thread.as_str(),
                    "topic",
                    "picked",
                    true,
                    Some(confidence),
                    &reason,
                )
                .await;
                tracing::info!(target: "thread_judge", "{topic} takes `{}`: {reason}", thread);
                live.iter()
                    .find(|worker| worker.id == topic)
                    .map(|worker| crate::thread::ThreadId::from(worker.thread_id.clone()))
            }
            ThreadOutcome::NoThread { confidence, reason } => {
                self.record_decision(
                    stored.id,
                    thread.as_str(),
                    "topic",
                    "no_topic",
                    false,
                    Some(confidence),
                    &reason,
                )
                .await;
                None
            }
            ThreadOutcome::Failed { failure, detail } => {
                self.record_decision(
                    stored.id,
                    thread.as_str(),
                    "topic",
                    failure.as_str(),
                    false,
                    None,
                    &detail,
                )
                .await;
                None
            }
        }
    }

    /// Cheap rules that decide whether a message is worth a judge call: it
    /// has to be aimed at the bot, or arrive while a topic is hot *and* read
    /// like a request. Anything else goes to the router unjudged.
    fn thread_candidate(
        &self,
        platform: &crate::event::PlatformEvent,
        body: &str,
        live: &[crate::database::workers::WorkerRecord],
        now: crate::event::Timestamp,
    ) -> bool {
        // A direct chat has no crowd to filter, and nothing to protect the judge
        // budget from: every message a person typed there is worth one call,
        // because the judge is the only thing that can tell a follow-up from a
        // new request once the direct-delivery window has passed.
        if platform.target.chat_type() == ChannelChatType::Direct {
            return !body.trim().is_empty();
        }
        let envelope = &platform.envelope;
        if envelope.mentions.iter().any(|mention| mention.is_self) {
            return true;
        }
        if envelope
            .bot
            .as_ref()
            .is_some_and(|bot| envelope.replies_to(&bot.platform_id))
        {
            return true;
        }
        let config = self.reply_decision.as_ref();
        let named = config.is_some_and(|config| {
            let text = body.to_lowercase();
            config
                .names
                .iter()
                .any(|name| !name.is_empty() && text.contains(&name.to_lowercase()))
        });
        if named {
            return true;
        }
        let hot_ms = config
            .map(|config| (config.followup_secs as i64) * 1_000)
            .unwrap_or(120_000)
            .max(1_000);
        let hot = live
            .iter()
            .any(|worker| now.as_millis() - worker.last_active_at <= hot_ms);
        hot && config.is_some_and(|config| {
            config.heuristic_enabled
                && crate::access::heuristic_score(body) >= config.heuristic_threshold
        })
    }

    /// Whether this thread may spend a judge call now: per-thread cooldown,
    /// plus the global ten-minute budget.
    fn judge_gate(&self, thread: &str) -> JudgeGate {
        let Some(config) = &self.reply_decision else {
            return JudgeGate::Cooldown;
        };
        let now = Instant::now();
        let mut state = self
            .review_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state
            .calls
            .retain(|call| now.duration_since(*call) < Duration::from_secs(600));
        if state.calls.len() >= config.max_judge_per_10min {
            return JudgeGate::Budget;
        }
        if let Some(last) = state.last_decline_by_thread.get(thread) {
            let declines = state.declines_by_thread.get(thread).copied().unwrap_or(1);
            let wait = crate::config::reply_decision::backoff_delay(
                config.cooldown_secs,
                declines,
                config.backoff_max_secs,
            );
            if now.duration_since(*last) < Duration::from_secs(wait) {
                return JudgeGate::Cooldown;
            }
        }
        state.calls.push_back(now);
        JudgeGate::Allowed
    }

    /// Best effort: a decision that cannot be persisted must not change the
    /// ingest outcome, but the failure should be visible in the logs.
    #[allow(clippy::too_many_arguments)]
    async fn record_decision(
        &self,
        event_id: EventId,
        thread: &str,
        cause: &str,
        outcome: &str,
        notify: bool,
        confidence: Option<f64>,
        reason: &str,
    ) {
        if let Err(error) = self
            .database
            .append_reply_decision(
                event_id.0 as i64,
                thread,
                cause,
                outcome,
                notify,
                confidence,
                reason,
            )
            .await
        {
            warn!(target: "reply", "recording the judge decision failed: {error:#}");
        }
    }

    /// Remember a "no" so the same thread does not re-ask immediately; each
    /// consecutive decline doubles the wait.
    fn record_decline(&self, thread: &str) {
        let mut state = self
            .review_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state
            .last_decline_by_thread
            .insert(thread.to_owned(), Instant::now());
        let declines = state
            .declines_by_thread
            .entry(thread.to_owned())
            .or_insert(0);
        *declines = declines.saturating_add(1);
    }

    /// A "yes" resets the thread's backoff; the next ambiguous message starts
    /// from the base cooldown again.
    fn record_accept(&self, thread: &str) {
        let mut state = self
            .review_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.declines_by_thread.remove(thread);
        state.last_decline_by_thread.remove(thread);
    }

    /// Ask the judge about one message, with the recent thread as context.
    /// Any failure degrades to "do not wake the router".
    async fn run_judge(
        &self,
        stored: &StoredEvent,
        thread: &str,
        watch: Option<&ThreadWatch>,
    ) -> JudgeOutcome {
        let (Some(judge), Some(config)) = (self.judge.as_ref(), self.reply_decision.as_ref())
        else {
            return JudgeOutcome::Failed {
                failure: JudgeFailure::Unavailable,
                detail: "no judge is configured".to_owned(),
            };
        };
        let (_, mut recent) = self
            .database
            .list_events(EventQuery {
                thread: Some(thread.to_owned()),
                limit: config.context_messages + 1,
                ..Default::default()
            })
            .await
            .unwrap_or_else(|error| {
                warn!(target: "reply", "loading judge context failed: {error:#}");
                (0, Vec::new())
            });
        recent.retain(|event| event.id != stored.id);
        recent.truncate(config.context_messages);
        recent.reverse();

        let EventOrigin::Platform(platform) = &stored.event.origin else {
            return JudgeOutcome::Failed {
                failure: JudgeFailure::Unavailable,
                detail: "not a platform event".to_owned(),
            };
        };
        let text = stored.event.plain_text();
        if text.trim().is_empty() {
            return JudgeOutcome::Failed {
                failure: JudgeFailure::EmptyText,
                detail: "message has no text".to_owned(),
            };
        }
        let sender = platform
            .envelope
            .sender_name
            .as_deref()
            .unwrap_or(&platform.envelope.sender_platform_id);
        judge
            .judge(&JudgeRequest {
                id: stored.id,
                thread,
                text: &text,
                sender,
                recent: &recent,
                watch,
            })
            .await
    }

    /// Best-effort: record who spoke, in which chat, under which name. The
    /// event itself is the authority; anything we fail to record is re-observed
    /// on the next message, so this never fails the ingest.
    async fn record_presence(&self, event: &Event) {
        let Some(observed) = ObservedIdentity::from_event(event) else {
            return;
        };

        if let Err(error) = self.database.observe_identity(&observed).await {
            tracing::warn!(target: "identity", "recording the sender name failed: {error:#}");
        }

        let Some(chat) = ChatDescriptor::from_event(event) else {
            return;
        };

        if let Err(error) = self.database.observe_chat(&chat).await {
            tracing::warn!(target: "chats", "recording the chat failed: {error:#}");
            return;
        }

        if let Err(error) = self
            .database
            .observe_membership(&chat.id, &observed.reference, observed.name.as_deref())
            .await
        {
            tracing::warn!(target: "chats", "recording the membership failed: {error:#}");
        }
    }

    /// Record the audience this event was seen by. The chat's scope is
    /// re-derived on every event, so a claim or a union takes effect from the
    /// next message on; the snapshot on the event itself never moves.
    /// Returns the scope the event now belongs to, aliases folded in: the
    /// caller routes on it, and it is the snapshot the event keeps.
    async fn record_scope(&self, event: &Event, event_id: EventId) -> String {
        let choice = match ChatDescriptor::from_event(event) {
            Some(chat) => {
                let peer = ObservedIdentity::from_event(event).map(|observed| observed.reference);
                match self.database.decide_scope(&chat, peer.as_ref()).await {
                    Ok(choice) => {
                        if let Err(error) = self
                            .database
                            .record_chat_scope(
                                chat.id.as_str(),
                                &choice.scope,
                                choice.rule.as_str(),
                            )
                            .await
                        {
                            tracing::warn!(target: "scope", "recording the chat scope failed: {error:#}");
                        }
                        choice
                    }
                    Err(error) => {
                        tracing::warn!(target: "scope", "deciding the chat scope failed: {error:#}");
                        return crate::scope::OWNER_SCOPE.to_string();
                    }
                }
            }
            None => ScopeChoice::owner(),
        };

        // A merge is an alias, not a rewrite: resolve it here so the router and
        // the memory layer agree on the live name from the very first event.
        let scope = match self.database.resolve_scope(&choice.scope).await {
            Ok(scope) => scope,
            Err(error) => {
                tracing::warn!(target: "scope", "resolving the scope failed: {error:#}");
                choice.scope.clone()
            }
        };

        if let Err(error) = self.database.set_event_scope(event_id, &scope).await {
            tracing::warn!(target: "scope", "recording the event scope failed: {error:#}");
        }

        scope
    }

    /// The roster for a batch: sender names plus what the person layer knows.
    /// A failed lookup degrades to no names rather than dropping the turn.
    async fn roster_for(&self, events: &[StoredEvent]) -> Roster {
        let refs = projection::sender_refs(events);

        match self.database.roster_for(&refs).await {
            Ok(roster) => roster,
            Err(error) => {
                tracing::warn!(target: "identity", "resolving the roster failed: {error:#}");
                Roster::default()
            }
        }
    }

    /// Get or create the session task for `key`. The lock is held only for the
    /// map lookup / insert — never across an `await`.
    async fn ensure(&self, key: &SessionKey) -> Result<SessionHandle> {
        {
            let sessions = self
                .sessions
                .lock()
                .expect("session registry mutex poisoned");
            if let Some(entry) = sessions.get(key) {
                return Ok(entry.handle.clone());
            }
        }

        // Load the transcript before spawning the session task. This is DB I/O
        // and must not run while holding the registry mutex (§5.1).
        let target = key
            .parse()
            .ok_or_else(|| anyhow!("malformed session key `{key}`"))?;
        let chat = ChatId::new(&target);
        let scope = match self.database.chat_scope(chat.as_str()).await? {
            Some(record) => record.scope,
            None => format!("chat:{}", chat.as_str()),
        };
        let view = self.workspaces.for_scope(&scope, Room::Session).await?;
        let spec = self.resolver.spec_for(key, view.policy())?;
        let history = self.database.load_history(key).await?;
        let session = Session::new_with_history(spec, history)?;
        session.set_scope(&scope);

        let fetcher = key.parse().and_then(|target| {
            let channel = *target.channel();
            self.resolver.media_fetcher(channel)
        });
        let (tx, rx) = mpsc::channel(SESSION_QUEUE);
        let task = tokio::spawn(run_session(
            self.engine.clone(),
            session,
            rx,
            self.media.clone(),
            self.downloads.clone(),
            fetcher,
            self.database.clone(),
            self.clock,
        ));
        let handle = SessionHandle { tx };

        // Re-check under the lock: a concurrent first-touch may have won the
        // race. The loser's task sees its channel close and exits.
        let mut sessions = self
            .sessions
            .lock()
            .expect("session registry mutex poisoned");
        match sessions.entry(key.clone()) {
            Entry::Occupied(existing) => Ok(existing.get().handle.clone()),
            Entry::Vacant(vacant) => {
                vacant.insert(SessionEntry {
                    handle: handle.clone(),
                    task,
                });
                Ok(handle)
            }
        }
    }

    async fn submit(&self, key: &SessionKey, input: SessionInput) -> Result<()> {
        let handle = self.ensure(key).await?;
        handle.submit(input).await
    }

    /// Stop accepting input and wait for every session task to finish the turns
    /// already queued. Draining the map drops each `SessionHandle`, closing its
    /// channel, so a `run_session` loop exits once its queue is empty.
    ///
    /// Call this only after the drivers have stopped, otherwise a concurrent
    /// `submit` could still be holding a sender when the map is drained.
    pub async fn shutdown(&self) {
        let tasks: Vec<JoinHandle<()>> = {
            let mut sessions = self
                .sessions
                .lock()
                .expect("session registry mutex poisoned");
            sessions.drain().map(|(_, entry)| entry.task).collect()
        };

        for mut task in tasks {
            match tokio::time::timeout(DRAIN_TIMEOUT, &mut task).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::warn!("session task failed: {error}"),
                Err(_) => {
                    tracing::warn!("session task did not drain within {DRAIN_TIMEOUT:?}; aborting");
                    task.abort();
                }
            }
        }
    }
}

impl SessionManager {
    /// Record every attachment in the event and start downloading it in the
    /// background. The bytes land in the media store; the ledger row is what
    /// `read` and the webui report progress from.
    /// Who said it, by the name the roster knows: a worker deciding whether a
    /// message is its own needs the person, not an internal actor id.
    async fn speaker(&self, platform: &crate::event::PlatformEvent) -> Option<String> {
        let sender = platform.envelope.sender.clone();
        let names = self
            .database
            .current_names(std::slice::from_ref(&sender))
            .await
            .ok()?;
        names
            .get(&sender)
            .cloned()
            .or_else(|| platform.envelope.sender_name.clone())
    }

    async fn enqueue_media(&self, stored: &StoredEvent) {
        let (Some(downloads), EventOrigin::Platform(platform)) =
            (&self.downloads, &stored.event.origin)
        else {
            return;
        };

        let channel = *platform.target.channel();
        let Some(fetcher) = self.resolver.media_fetcher(channel) else {
            return;
        };

        let thread =
            crate::thread::thread_of(&stored.event).map(|thread| thread.as_str().to_owned());
        // Copies land in the scope's inbox so every chat of the scope can see
        // the attachment as an ordinary file, not only through media://.
        let chat = ChatId::new(&platform.target);
        let scope = match self.database.chat_scope(chat.as_str()).await {
            Ok(Some(record)) => record.scope,
            _ => format!("chat:{chat}"),
        };
        let inbox_dir = match self.database.resolve_scope(&scope).await {
            Ok(scope) => {
                let workspaces = WorkspaceResolver::new(
                    self.resolver.workspace_base().to_path_buf(),
                    self.database.clone(),
                );
                workspaces
                    .for_scope(&scope, Room::Session)
                    .await
                    .ok()
                    .map(|view| view.home.join("inbox").join(stored.id.0.to_string()))
            }
            Err(_) => None,
        };

        for part in &platform.parts {
            let Some(media) = media::part_media(part) else {
                continue;
            };
            let Some(uri) = &media.uri else {
                continue;
            };
            let Ok(id) = MediaStore::uri_id(uri) else {
                continue;
            };
            // Bytes already on disk need no ledger row unless one exists; the
            // ledger is the record of transfers, not of files. Still copy them
            // into the inbox, since the store itself is not visible to the model.
            if self.media.contains(id) {
                if let Some(dir) = &inbox_dir {
                    let name = inbox_file_name(download::part_file_name(part), id);
                    let destination = dir.join(name);
                    let _ = std::fs::create_dir_all(dir);
                    if let Ok(source) = self.media.path(id) {
                        let _ = std::fs::copy(&source, &destination);
                    }
                }
                continue;
            }

            let inbox = inbox_dir
                .as_ref()
                .map(|dir| dir.join(inbox_file_name(download::part_file_name(part), id)));
            let request = DownloadRequest {
                id: id.to_string(),
                event_id: Some(stored.id.0),
                thread_id: thread.clone(),
                channel: channel.to_string(),
                class: media::MediaClass::of(part),
                handle: media.handle.clone(),
                file_name: download::part_file_name(part).map(str::to_owned),
                mime: media.mime.clone(),
                kind: download::part_kind(part).to_string(),
                inbox,
                fetcher: Arc::clone(&fetcher),
            };

            if let Err(error) = downloads.enqueue(request).await {
                warn!(target: "media", "queueing {uri} failed: {error:#}");
            }
        }
    }
}

/// A single path component for an inbox copy: the platform's file name when it
/// is safe, the store id otherwise. The name is never used for the media store
/// itself, so this only has to keep the inbox tidy.
fn inbox_file_name(raw: Option<&str>, id: &str) -> String {
    let candidate = raw
        .unwrap_or(id)
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(id)
        .trim();
    if candidate.is_empty() || candidate == "." || candidate == ".." {
        id.to_owned()
    } else {
        candidate.to_owned()
    }
}

fn session_key_for(event: &Event, agent_id: &str) -> Result<SessionKey> {
    match &event.origin {
        EventOrigin::Platform(platform) => Ok(platform.target.to_session_key(agent_id)),
        EventOrigin::Runtime(runtime) => Err(anyhow!(
            "runtime event `{:?}` has no delivery target yet",
            runtime.kind
        )),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_session(
    engine: Arc<AgentEngine>,
    mut session: Session,
    mut rx: mpsc::Receiver<SessionInput>,
    media: Arc<MediaStore>,
    downloads: Option<Arc<download::MediaDownloads>>,
    fetcher: Option<Arc<dyn MediaFetcher>>,
    database: Arc<Database>,
    clock: Clock,
) {
    // Finished jobs are reported on a session-private bus; a notice opens a
    // turn of its own, so a long command never holds the model in one step.
    let mut events = crate::jobs::global().subscribe();
    let session_key = session.key().as_str().to_owned();
    let mut subscribed = true;

    loop {
        let input = tokio::select! {
            maybe = rx.recv() => match maybe {
                Some(input) => input,
                None => break,
            },
            event = events.recv(), if subscribed => match event {
                Ok(event) if event.session_key == session_key => {
                    SessionInput::Notice { text: event.text }
                }
                Ok(_) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    subscribed = false;
                    continue;
                }
            },
        };
        match input {
            SessionInput::Turn {
                events,
                roster,
                sink,
                reply,
            } => {
                // Attachments download in the background; the turn only waits
                // a short budget for them. With no queue wired (tests, an
                // older driver) fall back to fetching in place.
                match &downloads {
                    Some(downloads) => {
                        let records = downloads
                            .await_events(&events, download::TURN_MEDIA_WAIT)
                            .await;
                        for record in records
                            .iter()
                            .filter(|record| !download::is_available(&record.status))
                        {
                            tracing::info!(
                                target: "media",
                                "turn starts without {} ({}); read will report it",
                                record.id,
                                record.progress()
                            );
                        }
                    }
                    None => {
                        if let Some(fetcher) = &fetcher {
                            media::ensure_loaded(&events, fetcher.as_ref(), &media).await;
                        }
                    }
                }

                // A vision-capable model gets images inlined; anything else (or
                // a model without the flag) keeps the `media://` text reference.
                let inliner: Option<Box<dyn InlineMedia>> = engine
                    .vision()
                    .then(|| Box::new(ImageInliner::new(media.clone())) as Box<dyn InlineMedia>);

                let Projected {
                    message,
                    source_event_id,
                } = projection::project_with(&events, &roster, inliner.as_deref(), &clock);

                tracing::debug!(
                    target: "projection",
                    "projected message ({} part(s)):\n{}",
                    message.content.len(),
                    message.content.texts().join("\n")
                );

                // Nothing model-facing in the batch (e.g. a service message):
                // record it, but do not open a turn.
                let Some(source_event_id) = source_event_id else {
                    let _ = reply.send(Ok(()));
                    continue;
                };

                let carrier = context::carrier(&events, &roster, session.turn_count(), &clock);
                if let Some(carrier) = &carrier {
                    tracing::debug!(
                        target: "context",
                        "runtime-context:\n{}",
                        carrier.content.texts().join("")
                    );
                }

                let now = events
                    .iter()
                    .find_map(|stored| match &stored.event.origin {
                        EventOrigin::Platform(platform) => Some(platform.envelope.date),
                        EventOrigin::Runtime(_) => None,
                    })
                    .unwrap_or_else(Timestamp::now);

                match engine
                    .run_turn(
                        &session,
                        message,
                        carrier,
                        Some(source_event_id),
                        &sink,
                        now,
                    )
                    .await
                {
                    Ok(turn) => {
                        let outcome = match turn.status() {
                            TurnStatus::Failed(err) => Err(anyhow::Error::new(err.clone())),
                            _ => Ok(()),
                        };

                        persist_turn(&database, &mut session, turn).await;

                        let _ = reply.send(outcome);
                    }
                    Err(error) => {
                        let _ = reply.send(Err(anyhow::Error::new(error)));
                    }
                }
            }
            SessionInput::Notice { text } => {
                let now = Timestamp::now();
                let sink: Arc<dyn OutputSink> = Arc::new(crate::output::NullSink);
                match engine
                    .run_turn(&session, ChatMessage::user(text), None, None, &sink, now)
                    .await
                {
                    Ok(turn) => persist_turn(&database, &mut session, turn).await,
                    Err(error) => tracing::warn!(
                        target: "jobs",
                        "notice turn for `{}` failed: {error:#}",
                        session.key().as_str()
                    ),
                }
            }
        }
    }
}

/// Record a finished turn on the session, its transcript and its usage table.
async fn persist_turn(database: &Database, session: &mut Session, turn: SessionTurn) {
    let turn_idx = session.turn_count();
    if let Err(error) = database.append_turn(session.key(), turn_idx, &turn).await {
        tracing::error!(
            target: "transcript",
            "persisting turn {turn_idx} for `{}` failed: {error:#}",
            session.key().as_str()
        );
    }

    if let Err(error) = database
        .append_turn_meta(session.key(), turn_idx, &turn)
        .await
    {
        tracing::warn!(
            target: "transcript",
            "persisting turn trace {turn_idx} for `{}` failed: {error:#}",
            session.key().as_str()
        );
    }

    if let Err(error) = database
        .append_call_metrics(session.key(), turn_idx, turn.call_metrics())
        .await
    {
        tracing::warn!(
            target: "usage",
            "persisting usage for `{}` turn {turn_idx} failed: {error:#}",
            session.key().as_str()
        );
    }

    session.append_turn(turn);
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    use genai::chat::{ChatStreamEvent, StopReason, StreamChunk, Usage};
    use reqwest::StatusCode;

    use super::*;
    use crate::access::{AccessPolicy, GroupAccess};
    use crate::agent_engine::AgentEngine;
    use crate::channel::registry::ChannelRegistry;
    use crate::channel::registry::testing::MockRuntime;
    use crate::channel::sender::testing::MockChannelSender;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::config::channel::ChannelTemplates;
    use crate::config::model_provider::testing::{
        ScriptedModel, ScriptedReply, text_events, tool_call_events,
    };
    use crate::config::reply_decision::ReplyDecisionConfig;
    use crate::config::system_prompt::SystemPromptConfig;
    use crate::database::events::EventQuery;
    use crate::database::media::STATUS_READY;
    use crate::event::{ActorRef, DedupKey, Media, MediaHandle, Part};
    use crate::media::download::MediaDownloads;
    use crate::media::{BoxedFetchFuture, MediaClass, MediaFetcher};
    use crate::permissions::{Permissions, ToolGroup};
    use crate::system_prompt::SystemPromptManager;
    use crate::ticket::{
        Conversation, ConversationKind, MessageDirection, MessageRef, Thread, TriggerKind,
    };
    use crate::tools::{BoxedFuture, Tool, ToolContext, ToolRouter};
    use crate::worker::WorkerSettings;

    const LOCAL_SENDER: &str = "member_local";

    struct BigTool;

    impl Tool for BigTool {
        type Args = serde_json::Value;

        const NAME: &'static str = "big";
        const GROUP: ToolGroup = ToolGroup::File;

        fn description(&self) -> &str {
            "Returns a large body of text."
        }

        fn system_description(&self) -> &str {
            "Use `big` to fetch a large body of text."
        }

        fn call<'a>(
            &'a self,
            _args: serde_json::Value,
            _ctx: ToolContext,
        ) -> BoxedFuture<'a, anyhow::Result<String>> {
            Box::pin(async move { Ok("y".repeat(200_000)) })
        }
    }

    #[derive(Default)]
    struct RecordingSink {
        content: Mutex<String>,
        finished: Mutex<bool>,
        usages: Mutex<Vec<(Option<i32>, Option<i32>)>>,
        stop_reasons: Mutex<usize>,
    }

    impl RecordingSink {
        fn content(&self) -> String {
            self.content.lock().unwrap().clone()
        }

        fn finished(&self) -> bool {
            *self.finished.lock().unwrap()
        }

        /// `(prompt_tokens, completion_tokens)` per `on_usage` call.
        fn usages(&self) -> Vec<(Option<i32>, Option<i32>)> {
            self.usages.lock().unwrap().clone()
        }

        fn stop_reasons(&self) -> usize {
            *self.stop_reasons.lock().unwrap()
        }
    }

    impl OutputSink for RecordingSink {
        fn on_content(&self, chunk: &str) {
            self.content.lock().unwrap().push_str(chunk);
        }

        fn on_usage(&self, usage: &Usage) {
            self.usages
                .lock()
                .unwrap()
                .push((usage.prompt_tokens, usage.completion_tokens));
        }

        fn on_stop_reason(&self, _reason: &Option<StopReason>) {
            *self.stop_reasons.lock().unwrap() += 1;
        }

        fn finish(&self) {
            *self.finished.lock().unwrap() = true;
        }
    }

    /// The same message in a group: the sender shortcut only exists there, so
    /// tests of "the same person keeps talking to the thread" need a group.
    fn group_event(target: &str, text: &str) -> Event {
        let mut built = Event::platform_text(
            DeliveryTarget::group(Channel::Webui, "default", target),
            ActorRef::new(LOCAL_SENDER),
            "webui".to_string(),
            text,
        );
        let EventOrigin::Platform(platform) = &mut built.origin else {
            panic!("helper must build a platform event");
        };
        platform.envelope.mentions.push(crate::event::Mention {
            actor: Some(ActorRef::new("bot")),
            platform_id: Some("bot".to_string()),
            username: Some("weftic_bot".to_string()),
            name: "weftic_bot".to_string(),
            is_bot: true,
            is_self: true,
        });
        built
    }

    fn event_to(target: &str, text: &str) -> Event {
        Event::platform_text(
            DeliveryTarget::direct(Channel::Webui, "default", target),
            ActorRef::new(LOCAL_SENDER),
            "webui".to_string(),
            text,
        )
    }

    fn event(text: &str) -> Event {
        event_to("webui", text)
    }

    fn replayed_event(text: &str, platform_event_id: &str) -> Event {
        let mut built = event(text);

        let EventOrigin::Platform(platform) = &mut built.origin else {
            panic!("helper must build a platform event");
        };
        platform.dedup = Some(DedupKey {
            platform: Channel::Webui,
            platform_event_id: platform_event_id.to_string(),
        });

        built
    }

    async fn session_manager(model: Arc<ScriptedModel>) -> SessionManager {
        let database = Arc::new(Database::in_memory().await.unwrap());
        session_manager_with_database(model, database).await
    }

    async fn session_manager_with_database(
        model: Arc<ScriptedModel>,
        database: Arc<Database>,
    ) -> SessionManager {
        session_manager_full(model, database, 100, false).await
    }

    async fn session_manager_full(
        model: Arc<ScriptedModel>,
        database: Arc<Database>,
        max_iterations: usize,
        big_tool: bool,
    ) -> SessionManager {
        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::live());

        assembled(
            model,
            database,
            max_iterations,
            big_tool,
            registry,
            Permissions::default(),
            AccessPolicy::default(),
        )
        .await
    }

    /// A manager whose engine retries a failed model call `retries` times
    /// without waiting, so the failure tests stay fast.
    async fn session_manager_retrying(model: Arc<ScriptedModel>, retries: usize) -> SessionManager {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::live());

        assembled_with_tuning(
            model,
            database,
            100,
            false,
            registry,
            Permissions::default(),
            AccessPolicy::default(),
            Some(EngineTuning {
                retries,
                retry_backoff: Duration::ZERO,
            }),
        )
        .await
    }

    /// A provider answer that never opened a stream, e.g. a 503 from the
    /// gateway in front of the API. The status already carries its canonical
    /// reason, so the field stays empty and the rendered message is stable.
    fn provider_failure(status: StatusCode) -> ScriptedReply {
        ScriptedReply::Fail(genai::Error::HttpError {
            status,
            canonical_reason: String::new(),
            body: "provider said no".to_string(),
        })
    }

    /// Retry knobs for tests that script model failures; `None` keeps the
    /// engine defaults.
    #[derive(Clone, Copy)]
    struct EngineTuning {
        retries: usize,
        retry_backoff: Duration,
    }

    /// The same manager with the channel wiring under the test's control:
    /// which runtimes exist (and whether they can send) decides whether a
    /// command can be answered, and the policies decide what reaches this
    /// point at all.
    async fn assembled(
        model: Arc<ScriptedModel>,
        database: Arc<Database>,
        max_iterations: usize,
        big_tool: bool,
        registry: ChannelRegistry,
        permissions: Permissions,
        access: AccessPolicy,
    ) -> SessionManager {
        assembled_with_tuning(
            model,
            database,
            max_iterations,
            big_tool,
            registry,
            permissions,
            access,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn assembled_with_tuning(
        model: Arc<ScriptedModel>,
        database: Arc<Database>,
        max_iterations: usize,
        big_tool: bool,
        registry: ChannelRegistry,
        permissions: Permissions,
        access: AccessPolicy,
        tuning: Option<EngineTuning>,
    ) -> SessionManager {
        let config = SystemPromptConfig {
            character_path: PathBuf::from("./characters/default.md"),
        };
        // Any loadable template works for these flow tests.
        let system_prompt_manager =
            SystemPromptManager::new(&config, ["telegram_direct".to_string()]).unwrap();

        let mut tool_router = ToolRouter::new();
        tool_router.register_builtin_tools().unwrap();
        if big_tool {
            tool_router.register(BigTool).unwrap();
        }

        let media =
            Arc::new(MediaStore::new(crate::workspace::temp_base("media-manager")).unwrap());

        let mut engine = AgentEngine::new(
            model,
            media.clone(),
            tool_router,
            system_prompt_manager,
            max_iterations,
            crate::config::budget::BudgetConfig::default(),
        );
        if let Some(tuning) = tuning {
            engine = engine
                .with_retries(tuning.retries)
                .with_retry_backoff(tuning.retry_backoff);
        }
        let engine = Arc::new(engine);

        let mut templates = HashMap::new();
        templates.insert(Channel::Webui, ChannelTemplates::uniform("telegram_direct"));
        templates.insert(
            Channel::Telegram,
            ChannelTemplates::uniform("telegram_direct"),
        );

        let resolver = SessionResolver::new(
            crate::workspace::temp_base("session"),
            templates,
            Arc::new(registry),
            permissions,
            access,
        );

        SessionManager::new(engine, resolver, "main", database, media, Clock::utc())
    }

    async fn enqueue(
        manager: &SessionManager,
        event: Event,
    ) -> (oneshot::Receiver<anyhow::Result<()>>, Arc<RecordingSink>) {
        let sink = Arc::new(RecordingSink::default());
        let (reply, reply_rx) = oneshot::channel();

        manager.ingest(event, sink.clone(), reply).await.unwrap();

        (reply_rx, sink)
    }

    fn request_json(model: &ScriptedModel, index: usize) -> String {
        serde_json::to_string(&model.requests()[index]).unwrap()
    }

    #[tokio::test]
    async fn turn_streams_content_to_the_sink() {
        let model = ScriptedModel::text_reply("hello back");
        let manager = session_manager(model.clone()).await;

        let (reply, sink) = enqueue(&manager, event("hello")).await;
        let outcome = reply.await.unwrap();

        assert!(outcome.is_ok(), "turn failed: {:?}", outcome.err());
        assert_eq!(sink.content(), "hello back");
        assert!(sink.finished());

        let (total, _) = manager
            .database
            .list_events(EventQuery {
                route: Some("direct".to_string()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(total, 1, "a legacy turn marks its event as direct");
    }

    #[tokio::test]
    async fn a_transient_failure_is_retried_inside_the_turn() {
        let model = ScriptedModel::scripted(vec![
            provider_failure(StatusCode::SERVICE_UNAVAILABLE),
            ScriptedReply::Events(text_events("hello back")),
        ]);
        let manager = session_manager_retrying(model.clone(), 3).await;

        let (reply, sink) = enqueue(&manager, event("hello")).await;
        let outcome = reply.await.unwrap();

        assert!(outcome.is_ok(), "turn failed: {:?}", outcome.err());
        assert_eq!(model.requests().len(), 2);
        assert_eq!(sink.content(), "hello back");
    }

    #[tokio::test]
    async fn a_rejected_request_is_not_retried() {
        let model = ScriptedModel::scripted(vec![provider_failure(StatusCode::BAD_REQUEST)]);
        let manager = session_manager_retrying(model.clone(), 3).await;

        let (reply, _sink) = enqueue(&manager, event("hello")).await;
        let error = reply.await.unwrap().unwrap_err();

        assert_eq!(
            error.to_string(),
            "model request failed: HTTP error.\nStatus: 400 Bad Request \nBody: provider said no"
        );
        assert_eq!(model.requests().len(), 1);
    }

    #[tokio::test]
    async fn retries_run_out_after_the_configured_attempts() {
        let model = ScriptedModel::scripted(vec![
            provider_failure(StatusCode::SERVICE_UNAVAILABLE),
            provider_failure(StatusCode::SERVICE_UNAVAILABLE),
            provider_failure(StatusCode::SERVICE_UNAVAILABLE),
            provider_failure(StatusCode::SERVICE_UNAVAILABLE),
        ]);
        let manager = session_manager_retrying(model.clone(), 3).await;

        let (reply, _sink) = enqueue(&manager, event("hello")).await;
        let error = reply.await.unwrap().unwrap_err();

        assert_eq!(
            error.to_string(),
            "model request failed: HTTP error.\nStatus: 503 Service Unavailable \nBody: provider said no"
        );
        assert_eq!(model.requests().len(), 4);
    }

    #[tokio::test]
    async fn zero_retries_fails_on_the_first_attempt() {
        let model =
            ScriptedModel::scripted(vec![provider_failure(StatusCode::SERVICE_UNAVAILABLE)]);
        let manager = session_manager_retrying(model.clone(), 0).await;

        let (reply, _sink) = enqueue(&manager, event("hello")).await;
        let error = reply.await.unwrap().unwrap_err();

        assert_eq!(
            error.to_string(),
            "model request failed: HTTP error.\nStatus: 503 Service Unavailable \nBody: provider said no"
        );
        assert_eq!(model.requests().len(), 1);
    }

    #[tokio::test]
    async fn a_stream_that_dies_mid_answer_is_retried() {
        let model = ScriptedModel::scripted(vec![
            ScriptedReply::Break(
                vec![ChatStreamEvent::Chunk(StreamChunk {
                    content: "partial".to_string(),
                })],
                genai::Error::HttpError {
                    status: StatusCode::BAD_GATEWAY,
                    canonical_reason: "Bad Gateway".to_string(),
                    body: String::new(),
                },
            ),
            ScriptedReply::Events(text_events("recovered")),
        ]);
        let manager = session_manager_retrying(model.clone(), 3).await;

        let (reply, sink) = enqueue(&manager, event("hello")).await;
        let outcome = reply.await.unwrap();

        assert!(outcome.is_ok(), "turn failed: {:?}", outcome.err());
        assert_eq!(model.requests().len(), 2);
        assert_eq!(sink.content(), "partialrecovered");
    }

    fn telegram_dm(target: &str, text: &str) -> Event {
        Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "default", target),
            ActorRef::new(LOCAL_SENDER),
            target.to_string(),
            text,
        )
    }

    fn telegram_group(target: &str, sender: &str, text: &str) -> Event {
        Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", target),
            ActorRef::new(LOCAL_SENDER),
            sender.to_string(),
            text,
        )
    }

    #[tokio::test]
    async fn an_owner_command_is_answered_directly_without_a_turn() {
        let model = ScriptedModel::text_reply("the model must not run");
        let sender = MockChannelSender::new();
        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::live());
        registry.register(Channel::Telegram, MockRuntime::outbound(sender.clone()));
        let database = Arc::new(Database::in_memory().await.unwrap());
        let manager = assembled(
            model.clone(),
            database.clone(),
            100,
            false,
            registry,
            Permissions {
                owner: vec!["telegram:42".to_string()],
            },
            AccessPolicy {
                dm_allow: vec!["telegram:42".to_string()],
                groups: Vec::new(),
                ..Default::default()
            },
        )
        .await;

        let (reply, reply_rx) = oneshot::channel();
        let outcome = manager
            .ingest(
                telegram_dm("42", "/status"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();

        assert!(
            matches!(outcome, IngestOutcome::Command { .. }),
            "a command must not open a turn: {outcome:?}"
        );
        // The driver does not wait on a command; the reply channel is dropped
        // with the ingest and the receiver sees the closed end.
        assert!(
            reply_rx.await.is_err(),
            "a command must not hold the turn's reply channel"
        );

        let sent = sender.sent();
        assert_eq!(sent.len(), 1, "one direct answer");
        let text = &sent[0].text;
        let lines = text.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 11, "reply: {text}");
        assert_eq!(lines[0], "session: agent:main:telegram:default:direct:42");
        assert_eq!(lines[1], "channel: telegram direct");
        assert_eq!(lines[2], "sender: (unknown)");
        assert_eq!(lines[3], "role: owner");
        assert!(lines[4].starts_with("scope: "), "reply: {text}");
        assert_eq!(lines[5], "workspace: (unbound)");
        assert_eq!(lines[6], "history: 0 turns · no activity yet");
        assert_eq!(lines[7], "usage: no calls yet");
        assert_eq!(lines[8], "total usage: no calls yet");
        assert_eq!(lines[9], "workers: none running");
        assert_eq!(lines[10], "tasks: none");

        assert!(
            model.requests().is_empty(),
            "a command must not call the model"
        );
        let (total, _) = database
            .list_events(EventQuery {
                route: Some("command".to_string()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(total, 1, "the command event keeps its own route");
    }

    #[tokio::test]
    async fn a_command_exchange_is_recorded_in_the_ticket_model() {
        let model = ScriptedModel::text_reply("the model must not run");
        let sender = MockChannelSender::new();
        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::live());
        registry.register(Channel::Telegram, MockRuntime::outbound(sender.clone()));
        let database = Arc::new(Database::in_memory().await.unwrap());
        let manager = assembled(
            model.clone(),
            database.clone(),
            100,
            false,
            registry,
            Permissions {
                owner: vec!["telegram:42".to_string()],
            },
            AccessPolicy {
                dm_allow: vec!["telegram:42".to_string()],
                groups: Vec::new(),
                ..Default::default()
            },
        )
        .await
        .with_ticket_mode(true);

        let (reply, _reply_rx) = oneshot::channel();
        let outcome = manager
            .ingest(
                telegram_dm("42", "/help"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();
        assert!(
            matches!(outcome, IngestOutcome::Command { .. }),
            "a command must not open a turn: {outcome:?}"
        );

        let conversation = database
            .load_conversation("conv:telegram:default:42")
            .await
            .unwrap()
            .expect("the command records its conversation");
        assert_eq!(conversation.scope, "chat:telegram:direct:default:42");
        let trigger = database
            .load_trigger("trig:1")
            .await
            .unwrap()
            .expect("the command records its trigger");
        assert_eq!(trigger.kind, TriggerKind::Observe);
        assert_eq!(trigger.conversation_id, conversation.id);
        let outbound = database
            .lookup_message_ref(&conversation.id, "msg_1")
            .await
            .unwrap()
            .expect("the command reply keeps a message ref");
        assert_eq!(outbound.direction, MessageDirection::Outbound);
        assert_eq!(outbound.thread_id, None);
        assert_eq!(outbound.ticket_id, None);
    }

    #[tokio::test]
    async fn a_group_reply_in_a_known_thread_passes_the_gate() {
        let model = ScriptedModel::text_reply("the model must not run");
        let sender = MockChannelSender::new();
        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::live());
        registry.register(Channel::Telegram, MockRuntime::outbound(sender.clone()));
        let database = Arc::new(Database::in_memory().await.unwrap());
        let manager = assembled(
            model.clone(),
            database.clone(),
            100,
            false,
            registry,
            Permissions {
                owner: vec!["telegram:42".to_string()],
            },
            AccessPolicy {
                dm_allow: Vec::new(),
                groups: vec![GroupAccess {
                    id: "telegram:-100".to_string(),
                    deny: Vec::new(),
                    unaddressed: Default::default(),
                }],
                ..Default::default()
            },
        )
        .await
        .with_ticket_mode(true);

        let conversation = Conversation::new(
            "conv:telegram:default:-100",
            "telegram",
            "default",
            "-100",
            ConversationKind::Group,
            "chat:telegram:group:default:-100",
            1,
        )
        .unwrap();
        database.save_conversation(&conversation).await.unwrap();
        let thread = Thread::reply_chain(
            "thread:reply:m-root",
            &conversation,
            "telegram",
            "m-root",
            2,
        )
        .unwrap();
        database.save_thread(&thread).await.unwrap();
        database
            .save_message_ref(
                &MessageRef::new(&conversation.id, "m10", MessageDirection::Inbound, 3)
                    .unwrap()
                    .in_thread(&thread.id),
            )
            .await
            .unwrap();

        let mut event = telegram_group("-100", "member_alice", "follow up");
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("expected a platform event");
        };
        platform.envelope.reply_to = Some(crate::event::ReplyRef {
            message_id: "m10".to_string(),
            sender: ActorRef::new("member_bob"),
            sender_name: "Bob".to_string(),
            sender_platform_id: "222".to_string(),
            snippet: None,
        });

        let (reply, _reply_rx) = oneshot::channel();
        let outcome = manager
            .ingest(event, Arc::new(RecordingSink::default()), reply)
            .await
            .unwrap();
        assert!(
            matches!(outcome, IngestOutcome::Dispatched { .. }),
            "a reply in a known Thread must not be denied: {outcome:?}"
        );
        let trigger = database
            .load_trigger("trig:1")
            .await
            .unwrap()
            .expect("the reply creates a Trigger");
        assert_eq!(trigger.kind, TriggerKind::Work);
        assert_eq!(trigger.thread_id.as_deref(), Some(thread.id.as_str()));
        assert!(
            model.requests().is_empty(),
            "the gate admits without a turn"
        );
    }

    #[tokio::test]
    async fn an_owner_command_from_a_member_is_ordinary_text() {
        let model = ScriptedModel::text_reply("hello back");
        let sender = MockChannelSender::new();
        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::live());
        registry.register(Channel::Telegram, MockRuntime::outbound(sender.clone()));
        let database = Arc::new(Database::in_memory().await.unwrap());
        let manager = assembled(
            model.clone(),
            database,
            100,
            false,
            registry,
            Permissions::default(),
            AccessPolicy {
                dm_allow: vec!["telegram:999".to_string()],
                groups: Vec::new(),
                ..Default::default()
            },
        )
        .await;

        let sink = Arc::new(RecordingSink::default());
        let (reply, reply_rx) = oneshot::channel();
        let outcome = manager
            .ingest(telegram_dm("999", "/status"), sink.clone(), reply)
            .await
            .unwrap();

        assert!(
            matches!(outcome, IngestOutcome::Turn { .. }),
            "an owner-only command from a member is ordinary text: {outcome:?}"
        );
        let result = reply_rx.await.unwrap();
        assert!(result.is_ok(), "turn failed: {:?}", result.err());
        assert_eq!(sink.content(), "hello back");
        // The channel's sender only carries the turn's own answer; the command
        // dispatcher did not reply.
        let sent = sender.sent();
        assert_eq!(sent.len(), 1, "the turn answers once");
        assert_eq!(sent[0].text, "hello back");
        assert_eq!(
            model.requests().len(),
            1,
            "the text reaches the model like any other message"
        );
    }

    #[tokio::test]
    async fn a_group_owner_is_answered_even_though_the_session_is_a_member_chat() {
        let model = ScriptedModel::text_reply("the model must not run");
        let sender = MockChannelSender::new();
        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::live());
        registry.register(Channel::Telegram, MockRuntime::outbound(sender.clone()));
        let database = Arc::new(Database::in_memory().await.unwrap());
        let manager = assembled(
            model.clone(),
            database,
            100,
            false,
            registry,
            Permissions {
                owner: vec!["telegram:42".to_string()],
            },
            AccessPolicy {
                dm_allow: Vec::new(),
                groups: vec![GroupAccess {
                    id: "telegram:-100".to_string(),
                    deny: Vec::new(),
                    unaddressed: Default::default(),
                }],
                ..Default::default()
            },
        )
        .await;

        let (reply, reply_rx) = oneshot::channel();
        let outcome = manager
            .ingest(
                telegram_group("-100", "42", "/help"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();

        assert!(
            matches!(outcome, IngestOutcome::Command { .. }),
            "the group is a member chat but this sender is an owner: {outcome:?}"
        );
        assert!(
            reply_rx.await.is_err(),
            "a command must not hold the turn's reply channel"
        );
        let sent = sender.sent();
        assert_eq!(sent.len(), 1, "one direct answer");
        assert_eq!(
            sent[0].text,
            "Commands:\n  /help    list the commands this chat can run\n  /status  session and gateway: identity, workspace, history, token usage and tasks (owner only)"
        );
        assert!(
            model.requests().is_empty(),
            "the command must not reach the model"
        );
    }

    #[tokio::test]
    async fn a_turn_persists_one_metric_row_per_call() {
        let model = ScriptedModel::text_reply("hello back");
        let manager = session_manager(model).await;

        let (reply, _sink) = enqueue(&manager, event("hello")).await;
        assert!(reply.await.unwrap().is_ok());

        let key = DeliveryTarget::direct(Channel::Webui, "default", "webui").to_session_key("main");
        // One text reply = one model call.
        assert_eq!(manager.database.call_metric_count(&key).await, 1);
    }

    #[tokio::test]
    async fn a_tool_loop_persists_one_row_per_call() {
        let model = ScriptedModel::new(vec![
            tool_call_events("call_1", "read", serde_json::json!({"path": "nope.txt"})),
            text_events("done"),
        ]);
        let manager = session_manager(model).await;

        let (reply, _sink) = enqueue(&manager, event("please read")).await;
        assert!(reply.await.unwrap().is_ok());

        let key = DeliveryTarget::direct(Channel::Webui, "default", "webui").to_session_key("main");
        // tool_call round + final reply = two model calls.
        assert_eq!(manager.database.call_metric_count(&key).await, 2);
    }

    #[tokio::test]
    async fn a_finished_job_notices_the_session_it_belongs_to() {
        let model = ScriptedModel::new(vec![
            tool_call_events(
                "call_1",
                "bash",
                serde_json::json!({
                    "description": "run",
                    "command": "sleep 0.3; printf hello",
                    "background": true
                }),
            ),
            text_events("job started"),
            text_events("notice handled"),
        ]);
        let manager = session_manager(model.clone()).await;

        let (reply, _sink) = enqueue(&manager, event("start a background job")).await;
        assert!(reply.await.unwrap().is_ok());

        // The completion notice is private to the session: it opens a second
        // turn without any new platform event, and the model sees the output.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while model.requests().len() < 3 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the job notice never opened a turn: {} requests",
                model.requests().len()
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        let last = request_json(&model, 2);
        assert!(last.contains("hello"), "{last}");
    }
    #[tokio::test]
    async fn the_sink_hears_a_turn_once_with_its_rolled_up_usage() {
        let model = ScriptedModel::new(vec![
            tool_call_events("call_1", "read", serde_json::json!({"path": "nope.txt"})),
            text_events("done"),
        ]);
        let manager = session_manager(model).await;

        let (reply, sink) = enqueue(&manager, event("please read")).await;
        assert!(reply.await.unwrap().is_ok());

        // Two model calls, but the sink is told once: usage is the Σ, not per call.
        assert_eq!(sink.usages(), vec![(Some(2), Some(2))]);
        assert_eq!(sink.stop_reasons(), 1);
        assert!(sink.finished());
    }

    #[tokio::test]
    async fn distinct_keys_keep_their_histories_separate() {
        let model = ScriptedModel::new(vec![text_events("REPLY_ALPHA"), text_events("REPLY_BETA")]);
        let manager = session_manager(model.clone()).await;

        let (alpha, _) = enqueue(&manager, event_to("alpha", "USER_ALPHA")).await;
        assert!(alpha.await.unwrap().is_ok());
        let (beta, _) = enqueue(&manager, event_to("beta", "USER_BETA")).await;
        assert!(beta.await.unwrap().is_ok());

        assert_eq!(model.requests().len(), 2);

        let second = request_json(&model, 1);
        assert!(second.contains("USER_BETA"));
        assert!(!second.contains("USER_ALPHA"));
        assert!(!second.contains("REPLY_ALPHA"));
    }

    #[tokio::test]
    async fn same_key_processes_turns_in_order_and_continues_the_history() {
        let model = ScriptedModel::new(vec![text_events("REPLY_ONE"), text_events("REPLY_TWO")]);
        let manager = session_manager(model.clone()).await;

        let (first, _) = enqueue(&manager, event("USER_ONE")).await;
        let (second, _) = enqueue(&manager, event("USER_TWO")).await;
        assert!(first.await.unwrap().is_ok());
        let second = second.await.unwrap();
        assert!(second.is_ok(), "{second:?}");

        assert_eq!(model.requests().len(), 2);

        let first_request = request_json(&model, 0);
        assert!(first_request.contains("USER_ONE"));
        assert!(!first_request.contains("USER_TWO"));

        let second_request = request_json(&model, 1);
        assert!(second_request.contains("USER_ONE"));
        assert!(second_request.contains("REPLY_ONE"));
        assert!(second_request.contains("USER_TWO"));
    }

    #[tokio::test]
    async fn the_runtime_context_carrier_is_turn_scoped() {
        let model = ScriptedModel::new(vec![text_events("ONE"), text_events("TWO")]);
        let manager = session_manager(model.clone()).await;

        let (first, _) = enqueue(&manager, event("USER_ONE")).await;
        assert!(first.await.unwrap().is_ok());
        let (second, _) = enqueue(&manager, event("USER_TWO")).await;
        assert!(second.await.unwrap().is_ok());

        // The carrier reaches the model on its own turn...
        assert!(request_json(&model, 0).contains("turn=\\\"t0\\\""));
        // ...and is stripped the next turn: it rides outside the persisted steps.
        let second = request_json(&model, 1);
        assert!(!second.contains("turn=\\\"t0\\\""), "{second}");
        assert!(second.contains("turn=\\\"t1\\\""), "{second}");
    }

    #[tokio::test]
    async fn a_replayed_event_is_dropped_and_starts_no_turn() {
        let model = ScriptedModel::new(vec![text_events("REPLY")]);
        let manager = session_manager(model.clone()).await;

        let (reply, _) = enqueue(&manager, replayed_event("hi", "42")).await;
        assert!(reply.await.unwrap().is_ok());

        let (replay_tx, _replay_rx) = oneshot::channel();
        let outcome = manager
            .ingest(
                replayed_event("hi", "42"),
                Arc::new(RecordingSink::default()),
                replay_tx,
            )
            .await
            .unwrap();

        assert_eq!(
            outcome,
            IngestOutcome::Duplicate {
                event_id: EventId(1)
            }
        );
        assert_eq!(model.requests().len(), 1);
    }

    #[tokio::test]
    async fn an_unlisted_dm_is_dropped_without_a_turn() {
        let model = ScriptedModel::new(vec![text_events("should not run")]);
        let manager = session_manager(model.clone()).await;

        let event = Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "default", "999"),
            ActorRef::new("member_stranger"),
            "999".to_string(),
            "hello",
        );
        let (reply, _reply_rx) = oneshot::channel();

        let outcome = manager
            .ingest(event, Arc::new(RecordingSink::default()), reply)
            .await
            .unwrap();

        assert!(matches!(outcome, IngestOutcome::Ignored { .. }));
        assert_eq!(model.requests().len(), 0);
    }

    #[tokio::test]
    async fn shutdown_drains_a_queued_turn_before_returning() {
        let model = ScriptedModel::text_reply("hello back");
        let manager = session_manager(model.clone()).await;

        let (reply, sink) = enqueue(&manager, event("hello")).await;

        manager.shutdown().await;

        assert!(reply.await.unwrap().is_ok());
        assert_eq!(sink.content(), "hello back");
    }

    #[tokio::test]
    async fn a_restarted_session_replays_its_transcript() {
        let database = Arc::new(Database::in_memory().await.unwrap());

        let first_model = ScriptedModel::new(vec![text_events("REPLY_ONE")]);
        let first = session_manager_with_database(first_model.clone(), database.clone()).await;
        let (first_reply, _) = enqueue(&first, event("USER_ONE")).await;
        assert!(first_reply.await.unwrap().is_ok());
        first.shutdown().await;

        let second_model = ScriptedModel::new(vec![text_events("REPLY_TWO")]);
        let second = session_manager_with_database(second_model.clone(), database.clone()).await;
        let (second_reply, _) = enqueue(&second, event("USER_TWO")).await;
        assert!(second_reply.await.unwrap().is_ok());

        let second_request = request_json(&second_model, 0);
        assert!(second_request.contains("USER_ONE"), "{second_request}");
        assert!(second_request.contains("REPLY_ONE"), "{second_request}");
        assert!(second_request.contains("USER_TWO"), "{second_request}");
    }

    #[tokio::test]
    async fn ingest_records_the_scope_the_event_was_seen_by() {
        let model = ScriptedModel::text_reply("ok");
        let manager = session_manager(model).await;
        let chat = ChatDescriptor::from_event(&event("hello")).unwrap();

        let (reply, _sink) = enqueue(&manager, event("hello")).await;
        assert!(reply.await.unwrap().is_ok());

        let (_, rows) = manager
            .database
            .list_events(EventQuery {
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(rows[0].scope, Some(format!("chat:{}", chat.id.as_str())));

        let recorded = manager
            .database
            .chat_scope(chat.id.as_str())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recorded.rule, "chat");
    }

    #[tokio::test]
    async fn ingest_records_the_sender_name() {
        let model = ScriptedModel::text_reply("hello back");
        let manager = session_manager(model.clone()).await;

        let mut event = event("hello");
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.envelope.sender_name = Some("Local User".to_string());

        let (reply, _sink) = enqueue(&manager, event).await;
        assert!(reply.await.unwrap().is_ok());

        let names = manager
            .database
            .current_names(&[ActorRef::new(LOCAL_SENDER)])
            .await
            .unwrap();

        assert_eq!(
            names,
            HashMap::from([(ActorRef::new(LOCAL_SENDER), "Local User".to_string())])
        );
    }

    #[tokio::test]
    async fn ingest_records_a_quote_handle_and_resolves_a_later_quote() {
        // Leave slack: a loaded runner may retry a model step, and the
        // second turn must still get a reply.
        let model = ScriptedModel::new(vec![
            text_events("ok"),
            text_events("ok"),
            text_events("ok"),
            text_events("ok"),
        ]);
        let manager = session_manager(model).await;

        let mut quoted = event("原文");
        let EventOrigin::Platform(platform) = &mut quoted.origin else {
            panic!("helper must build a platform event");
        };
        platform.platform_ref = Some("REFIDX_quoted==".to_string());
        let (reply, _sink) = enqueue(&manager, quoted).await;
        let outcome = reply.await.unwrap();
        assert!(outcome.is_ok(), "turn failed: {outcome:?}");

        let mut answering = event("回答");
        let EventOrigin::Platform(platform) = &mut answering.origin else {
            panic!("helper must build a platform event");
        };
        platform.quote_ref = Some("REFIDX_quoted==".to_string());
        let (reply, _sink) = enqueue(&manager, answering).await;
        let outcome = reply.await.unwrap();
        assert!(outcome.is_ok(), "turn failed: {outcome:?}");

        let (_, rows) = manager
            .database
            .list_events(EventQuery {
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        let EventOrigin::Platform(platform) = &rows[0].event.origin else {
            panic!("expected a platform event");
        };
        let reply = platform
            .envelope
            .reply_to
            .as_ref()
            .expect("a resolved reply");
        assert_eq!(reply.snippet.as_deref(), Some("原文"));
        assert_eq!(reply.sender, ActorRef::new(LOCAL_SENDER));
    }

    #[tokio::test]
    async fn ingest_tags_media_parts_with_a_media_uri() {
        let model = ScriptedModel::text_reply("ok");
        let manager = session_manager(model).await;

        let mut event = event("look");
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.parts = vec![Part::Photo {
            media: Media::new(
                MediaHandle("file".to_string()),
                MediaHandle("stable".to_string()),
                Some("image/jpeg".to_string()),
            ),
            caption: None,
        }];

        let (reply, _) = enqueue(&manager, event).await;
        assert!(reply.await.unwrap().is_ok());

        let stored = manager
            .database
            .get_event(EventId(1))
            .await
            .unwrap()
            .unwrap();
        let EventOrigin::Platform(platform) = &stored.event.origin else {
            panic!("expected a platform event");
        };
        let Part::Photo { media, .. } = &platform.parts[0] else {
            panic!("expected a photo part");
        };

        // The store key comes from the stable id, but the download handle is the
        // original `file_id`.
        let expected = MediaStore::uri(&MediaHandle("stable".to_string()), Some("image/jpeg"));
        assert_eq!(media.handle, MediaHandle("file".to_string()));
        assert_eq!(media.uri.as_deref(), Some(expected.as_str()));
    }

    #[tokio::test]
    async fn a_tiny_window_rejects_the_turn_before_any_call() {
        let model = ScriptedModel::with_context_window(vec![text_events("never")], 100);
        let manager = session_manager(model.clone()).await;

        let (reply, _sink) = enqueue(&manager, event("hello")).await;
        let error = reply.await.unwrap().unwrap_err();

        assert!(
            error.to_string().contains("fills the context window"),
            "{error}"
        );
        assert!(model.requests().is_empty());
    }

    #[tokio::test]
    async fn an_oversized_tool_result_is_pruned_before_the_next_call() {
        let model = ScriptedModel::with_context_window(
            vec![
                tool_call_events("call_1", "big", serde_json::json!({})),
                text_events("done"),
            ],
            20_000,
        );
        let database = Arc::new(Database::in_memory().await.unwrap());
        let manager = session_manager_full(model.clone(), database, 100, true).await;

        let (reply, _sink) = enqueue(&manager, event("please fetch")).await;
        assert!(reply.await.unwrap().is_ok());

        assert_eq!(model.requests().len(), 2);
        let second = request_json(&model, 1);
        assert!(
            second.contains("[... tool result middle pruned ...]"),
            "{second}"
        );
    }

    #[tokio::test]
    async fn an_exhausted_tool_loop_wraps_up_exactly_once() {
        let model = ScriptedModel::new(vec![
            tool_call_events("call_1", "read", serde_json::json!({"path": "nope.txt"})),
            text_events("final answer"),
        ]);
        let database = Arc::new(Database::in_memory().await.unwrap());
        let manager = session_manager_full(model.clone(), database, 2, false).await;

        let (reply, sink) = enqueue(&manager, event("go")).await;
        assert!(reply.await.unwrap().is_ok());

        assert_eq!(model.requests().len(), 2);
        assert!(!request_json(&model, 0).contains("上下文接近上限"));
        assert!(request_json(&model, 1).contains("上下文接近上限"));
        assert_eq!(sink.content(), "final answer");
    }

    #[tokio::test]
    async fn an_input_larger_than_the_window_fails_the_turn() {
        let model = ScriptedModel::with_context_window(vec![text_events("never")], 20_000);
        let manager = session_manager(model.clone()).await;

        let huge = "x".repeat(200_000);
        let (reply, _sink) = enqueue(&manager, event(&huge)).await;
        let error = reply.await.unwrap().unwrap_err();

        assert!(
            error.to_string().contains("context budget exhausted"),
            "{error}"
        );
        assert!(model.requests().is_empty());
    }

    #[tokio::test]
    async fn three_events_become_one_router_turn_and_one_message() {
        let sender = MockChannelSender::new();
        let sample = event("sample");
        let thread = crate::thread::thread_of(&sample).unwrap();

        let model = ScriptedModel::new(vec![
            tool_call_events(
                "call_1",
                "message",
                serde_json::json!({"action": "send", "text": "batch reply", "thread": thread.to_string()}),
            ),
            text_events("done"),
        ]);
        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = Arc::new(MediaStore::new(crate::workspace::temp_base("router-media")).unwrap());
        let prompts = SystemPromptManager::new(
            &SystemPromptConfig {
                character_path: PathBuf::from("./characters/default.md"),
            },
            ["router".to_string()],
        )
        .unwrap();
        let mut tool_router = ToolRouter::new();
        tool_router.register_builtin_tools().unwrap();
        let engine = Arc::new(AgentEngine::new(
            model.clone(),
            media.clone(),
            tool_router,
            prompts,
            100,
            crate::config::budget::BudgetConfig::default(),
        ));

        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::outbound(sender.clone()));
        let registry = Arc::new(registry);
        let mut templates = HashMap::new();
        templates.insert(Channel::Webui, ChannelTemplates::uniform("telegram_direct"));
        let resolver = SessionResolver::new(
            crate::workspace::temp_base("router-session"),
            templates,
            registry.clone(),
            Permissions::default(),
            AccessPolicy::default(),
        );
        let config = crate::config::super_agent::SuperAgentConfig {
            batch_window_ms: 50,
            ..Default::default()
        };
        let manager = SessionManager::new(
            engine.clone(),
            resolver,
            "main",
            database.clone(),
            media,
            Clock::utc(),
        )
        .with_router(crate::router::registry(
            engine,
            database.clone(),
            registry,
            &config,
            crate::workspace::temp_base("router-workspace"),
            Clock::utc(),
        ));

        let long = format!("HEAD{}ZZTAILZZ", "x".repeat(120));
        for text in ["one", "two", long.as_str()] {
            let (reply, reply_rx) = oneshot::channel();
            let outcome = manager
                .ingest(
                    event_to("webui", text),
                    Arc::new(RecordingSink::default()),
                    reply,
                )
                .await
                .unwrap();
            assert!(matches!(outcome, IngestOutcome::Dispatched { .. }));
            assert!(reply_rx.await.unwrap().is_ok());
        }

        for _ in 0..100 {
            if !sender.sent().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let (routed, _) = database
            .list_events(EventQuery {
                route: Some("router".to_string()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(routed, 3, "every dispatched event is marked as routed");

        let sent = sender.sent();
        assert_eq!(sent.len(), 1, "one outbound message for the batch");
        assert_eq!(sent[0].text, "batch reply");
        assert_eq!(model.requests().len(), 2, "one turn: tool call + wrap-up");
        let first = request_json(&model, 0);
        for text in ["one", "two"] {
            assert!(first.contains(text), "batch missed {text}: {first}");
        }
        assert!(first.contains("HEAD"), "batch lost the head: {first}");
        assert!(
            first.contains("read_trigger(m3, full=true)"),
            "the batch did not carry the spill pointer: {first}"
        );
        assert!(
            !first.contains("ZZTAILZZ"),
            "the batch inlined the whole message instead of spilling it: {first}"
        );
        assert!(
            first.contains("thread=\\\"webui:direct"),
            "the batch did not carry the thread id: {first}"
        );
    }

    #[tokio::test]
    async fn a_dispatched_worker_reports_and_the_router_relays() {
        let sender = MockChannelSender::new();
        let sample = event("sample");
        let thread = crate::thread::thread_of(&sample).unwrap();

        let router_model = ScriptedModel::new(vec![
            tool_call_events(
                "d1",
                "dispatch",
                serde_json::json!({"thread": thread.to_string(), "trigger": "m1", "note": "修复 CI", "name": "修 CI"}),
            ),
            text_events("已派单"),
            tool_call_events(
                "m1",
                "message",
                serde_json::json!({
                    "action": "send",
                    "thread": thread.to_string(),
                    "text": "CI 已修好"
                }),
            ),
            text_events("done"),
        ]);
        let worker_model = ScriptedModel::new(vec![
            tool_call_events(
                "r1",
                "report",
                serde_json::json!({"intent": "done", "digest": "CI is green", "refs": ["event:42"]}),
            ),
            text_events("reported"),
        ]);

        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = Arc::new(MediaStore::new(crate::workspace::temp_base("p2-media")).unwrap());
        let prompts = || {
            SystemPromptManager::new(
                &SystemPromptConfig {
                    character_path: PathBuf::from("./characters/default.md"),
                },
                ["router".to_string(), "worker_task".to_string()],
            )
            .unwrap()
        };
        let workers = crate::worker::WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("p2-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: std::time::Duration::from_secs(5),
                settle: std::time::Duration::from_millis(50),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        let mut tools = ToolRouter::new();
        tools.register_builtin_tools().unwrap();
        tools
            .register(crate::tools::dispatch::DispatchTool::new(
                workers.clone(),
                false,
            ))
            .unwrap();
        tools
            .register(crate::tools::attach::AttachTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::report::ReportTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::handback::HandbackTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::resume::ResumeTaskTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::close::CloseTaskTool::new(workers.clone()))
            .unwrap();

        let router_engine = Arc::new(AgentEngine::new(
            router_model.clone(),
            media.clone(),
            tools.clone(),
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        let worker_engine = Arc::new(AgentEngine::new(
            worker_model.clone(),
            media.clone(),
            tools,
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        workers.attach_engine(worker_engine).unwrap();

        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::outbound(sender.clone()));
        let registry = Arc::new(registry);
        let mut templates = HashMap::new();
        templates.insert(Channel::Webui, ChannelTemplates::uniform("telegram_direct"));
        let resolver = SessionResolver::new(
            crate::workspace::temp_base("p2-session"),
            templates,
            registry.clone(),
            Permissions::default(),
            AccessPolicy::default(),
        );
        let config = crate::config::super_agent::SuperAgentConfig {
            batch_window_ms: 50,
            ..Default::default()
        };
        let router = crate::router::registry(
            router_engine.clone(),
            database.clone(),
            registry,
            &config,
            crate::workspace::temp_base("p2-router"),
            Clock::utc(),
        );
        workers.attach_router(router.clone()).unwrap();

        let manager = SessionManager::new(
            router_engine,
            resolver,
            "main",
            database.clone(),
            media,
            Clock::utc(),
        )
        .with_router(router);

        let (reply, reply_rx) = oneshot::channel();
        let outcome = manager
            .ingest(
                event_to("webui", "@bot 修 CI"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();
        assert!(matches!(outcome, IngestOutcome::Dispatched { .. }));
        assert!(reply_rx.await.unwrap().is_ok());

        for _ in 0..250 {
            if !sender.sent().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let sent = sender.sent();
        assert_eq!(sent.len(), 1, "router sends exactly one message");
        assert_eq!(sent[0].text, "CI 已修好");

        let reports = database
            .reports_for_thread(&worker_thread(&database, "w1").await)
            .await
            .unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].intent, "done");
        assert_eq!(reports[0].digest, "CI is green");
        assert_eq!(reports[0].refs, vec!["event:42".to_string()]);

        assert_eq!(
            router_model.requests().len(),
            4,
            "dispatch, wrap-up, relay, wrap-up"
        );
        assert_eq!(worker_model.requests().len(), 2, "report, wrap-up");
        let first = request_json(&worker_model, 0);
        assert!(
            first.contains("## 来源"),
            "the worker did not receive the source block: {first}"
        );
        assert!(
            first.contains("@bot 修 CI"),
            "the worker did not receive the original message: {first}"
        );
        assert!(
            first.contains("## 路由注记") && first.contains("修复 CI"),
            "the worker did not receive the routing note: {first}"
        );
        assert!(
            request_json(&router_model, 2).contains("CI is green"),
            "the relay turn did not include the report"
        );
    }
    /// The thread a worker actually runs in: a task anchors its own thread on
    /// the message that rooted it, not on the chat it arrived in.
    async fn worker_thread(database: &Database, id: &str) -> crate::thread::ThreadId {
        let worker = database.worker(id).await.unwrap().expect("worker exists");
        crate::thread::ThreadId::from(worker.thread_id)
    }

    #[tokio::test]
    async fn a_live_worker_takes_the_thread_s_fast_path() {
        use crate::database::events::EventQuery;

        let sender = MockChannelSender::new();
        let sample = group_event("webui", "sample");
        let thread = crate::thread::thread_of(&sample).unwrap();

        let router_model = ScriptedModel::new(vec![
            tool_call_events(
                "d1",
                "dispatch",
                serde_json::json!({"thread": thread.to_string(), "trigger": "m1", "note": "修 CI", "name": "修 CI"}),
            ),
            text_events("已派单"),
            text_events("收到报告"),
        ]);
        let worker_model = ScriptedModel::new(vec![
            text_events("先看日志"),
            tool_call_events(
                "r1",
                "report",
                serde_json::json!({"intent": "done", "digest": "fixed", "refs": []}),
            ),
            text_events("reported"),
        ]);

        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = Arc::new(MediaStore::new(crate::workspace::temp_base("fast-media")).unwrap());
        let workers = crate::worker::WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("fast-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: std::time::Duration::from_secs(5),
                settle: std::time::Duration::from_millis(50),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        let mut tools = ToolRouter::new();
        tools.register_builtin_tools().unwrap();
        tools
            .register(crate::tools::dispatch::DispatchTool::new(
                workers.clone(),
                false,
            ))
            .unwrap();
        tools
            .register(crate::tools::attach::AttachTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::report::ReportTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::handback::HandbackTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::resume::ResumeTaskTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::close::CloseTaskTool::new(workers.clone()))
            .unwrap();
        let prompts = || {
            SystemPromptManager::new(
                &SystemPromptConfig {
                    character_path: PathBuf::from("./characters/default.md"),
                },
                ["router".to_string(), "worker_task".to_string()],
            )
            .unwrap()
        };
        let router_engine = Arc::new(AgentEngine::new(
            router_model.clone(),
            media.clone(),
            tools.clone(),
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        let worker_engine = Arc::new(AgentEngine::new(
            worker_model.clone(),
            media.clone(),
            tools,
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        workers.attach_engine(worker_engine).unwrap();

        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::outbound(sender.clone()));
        let registry = Arc::new(registry);
        let mut templates = HashMap::new();
        templates.insert(Channel::Webui, ChannelTemplates::uniform("telegram_direct"));
        let resolver = SessionResolver::new(
            crate::workspace::temp_base("fast-session"),
            templates,
            registry.clone(),
            Permissions::default(),
            AccessPolicy::default(),
        );
        let config = crate::config::super_agent::SuperAgentConfig {
            batch_window_ms: 50,
            ..Default::default()
        };
        let router = crate::router::registry(
            router_engine.clone(),
            database.clone(),
            registry,
            &config,
            crate::workspace::temp_base("fast-router"),
            Clock::utc(),
        );
        workers.attach_router(router.clone()).unwrap();

        let manager = SessionManager::new(
            router_engine,
            resolver,
            "main",
            database.clone(),
            media,
            Clock::utc(),
        )
        .with_router(router)
        .with_workers(workers.clone());

        // No live worker yet: the first event goes to the router.
        let (reply, reply_rx) = oneshot::channel();
        let first = manager
            .ingest(
                group_event("webui", "@bot 修 CI"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();
        assert!(matches!(first, IngestOutcome::Dispatched { .. }));
        assert!(reply_rx.await.unwrap().is_ok());

        let mut live = false;
        for _ in 0..250 {
            if !database
                .live_workers_in_chat(&thread.chat())
                .await
                .unwrap()
                .is_empty()
            {
                live = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(live, "the router never dispatched a live worker");

        // A second event in the same thread bypasses the router entirely.
        let (reply, reply_rx) = oneshot::channel();
        let second = manager
            .ingest(
                group_event("webui", "顺便看下别的"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();
        let second_id = match second {
            IngestOutcome::Dispatched { event_id } => event_id,
            other => panic!("expected Dispatched, got {other:?}"),
        };
        assert!(reply_rx.await.unwrap().is_ok());

        let (_, events) = database
            .list_events(EventQuery {
                route: None,
                thread: Some(thread.as_str().to_string()),
                channel: None,
                limit: 10,
                offset: 0,
            })
            .await
            .unwrap();
        let routed = events
            .iter()
            .find(|record| record.id == second_id)
            .expect("the second event is stored");
        assert_eq!(
            routed.route, "direct",
            "the fast path did not take the event"
        );

        let mut reported = false;
        for _ in 0..250 {
            if database.worker_status("w1").await.unwrap().is_some()
                && !database
                    .reports_for_thread(&worker_thread(&database, "w1").await)
                    .await
                    .unwrap()
                    .is_empty()
            {
                reported = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(reported, "the worker never reported");
        let reports = database
            .reports_for_thread(&worker_thread(&database, "w1").await)
            .await
            .unwrap();
        assert_eq!(reports[0].digest, "fixed");

        // The fast path skipped the router's tool call, but not its view of the
        // thread: the report batch must carry the direct message as context.
        let mut observed_prompt = None;
        for _ in 0..250 {
            if let Some(last) = router_model.requests().last() {
                let prompt = last
                    .messages
                    .iter()
                    .map(|message| message.content.texts().join(""))
                    .collect::<Vec<_>>()
                    .join("\n");
                if prompt.contains("[observed · 已交给你的分身]") {
                    observed_prompt = Some(prompt);
                    break;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let prompt = observed_prompt.expect("the report batch never carried the observation");
        assert!(
            prompt.contains("顺便看下别的"),
            "the observed message is not in the router batch: {prompt}"
        );

        let history = database
            .load_history(&SessionKey::from("agent:main:worker:w1"))
            .await
            .unwrap();
        assert!(
            format!("{:?}", history.to_chat_request()).contains("顺便看下别的"),
            "the worker did not receive the direct event"
        );
        assert_eq!(
            worker_model.requests().len(),
            3,
            "brief turn + report turn + wrap-up"
        );

        // A report ends the task, not the subscription: the worker stays in
        // the thread as an idle observer.
        let mut idle = false;
        for _ in 0..250 {
            if database.worker_status("w1").await.unwrap().as_deref() == Some("idle") {
                idle = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(idle, "the reporting worker did not stay subscribed as idle");
        assert!(
            database
                .subscribers(&worker_thread(&database, "w1").await)
                .await
                .unwrap()
                .iter()
                .any(|id| id == "w1"),
            "the subscription was dropped at report time"
        );
    }

    #[tokio::test]
    async fn a_worker_hands_the_thread_back_when_it_is_out_of_scope() {
        let sender = MockChannelSender::new();
        let sample = event("sample");
        let thread = crate::thread::thread_of(&sample).unwrap();

        let router_model = ScriptedModel::new(vec![
            tool_call_events(
                "d1",
                "dispatch",
                serde_json::json!({"thread": thread.to_string(), "trigger": "m1", "note": "修 CI", "name": "修 CI"}),
            ),
            text_events("已派单"),
            text_events("收到 handback"),
        ]);
        let worker_model = ScriptedModel::new(vec![
            tool_call_events(
                "h1",
                "handback",
                serde_json::json!({"reason": "这条消息在问别的事"}),
            ),
            text_events("handed back"),
        ]);

        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = Arc::new(MediaStore::new(crate::workspace::temp_base("hb-media")).unwrap());
        let prompts = || {
            SystemPromptManager::new(
                &SystemPromptConfig {
                    character_path: PathBuf::from("./characters/default.md"),
                },
                ["router".to_string(), "worker_task".to_string()],
            )
            .unwrap()
        };
        let workers = crate::worker::WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("hb-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: std::time::Duration::from_secs(5),
                settle: std::time::Duration::from_millis(50),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        let mut tools = ToolRouter::new();
        tools.register_builtin_tools().unwrap();
        tools
            .register(crate::tools::dispatch::DispatchTool::new(
                workers.clone(),
                false,
            ))
            .unwrap();
        tools
            .register(crate::tools::attach::AttachTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::report::ReportTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::handback::HandbackTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::resume::ResumeTaskTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::close::CloseTaskTool::new(workers.clone()))
            .unwrap();
        let router_engine = Arc::new(AgentEngine::new(
            router_model.clone(),
            media.clone(),
            tools.clone(),
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        let worker_engine = Arc::new(AgentEngine::new(
            worker_model.clone(),
            media,
            tools,
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        workers.attach_engine(worker_engine).unwrap();

        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::outbound(sender.clone()));
        let registry = Arc::new(registry);
        let mut templates = HashMap::new();
        templates.insert(Channel::Webui, ChannelTemplates::uniform("telegram_direct"));
        let resolver = SessionResolver::new(
            crate::workspace::temp_base("hb-session"),
            templates,
            registry.clone(),
            Permissions::default(),
            AccessPolicy::default(),
        );
        let config = crate::config::super_agent::SuperAgentConfig {
            batch_window_ms: 50,
            ..Default::default()
        };
        let router = crate::router::registry(
            router_engine.clone(),
            database.clone(),
            registry,
            &config,
            crate::workspace::temp_base("hb-router"),
            Clock::utc(),
        );
        workers.attach_router(router.clone()).unwrap();
        let manager = SessionManager::new(
            router_engine,
            resolver,
            "main",
            database.clone(),
            Arc::new(MediaStore::new(crate::workspace::temp_base("hb-media-2")).unwrap()),
            Clock::utc(),
        )
        .with_router(router)
        .with_workers(workers.clone());

        let (reply, reply_rx) = oneshot::channel();
        manager
            .ingest(
                event_to("webui", "@bot 修 CI"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();
        assert!(reply_rx.await.unwrap().is_ok());

        let mut handed_back = false;
        for _ in 0..250 {
            if database.worker_status("w1").await.unwrap().as_deref() == Some("handed_back") {
                handed_back = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(handed_back, "the worker never handed the thread back");
        assert!(
            database
                .subscribers(&worker_thread(&database, "w1").await)
                .await
                .unwrap()
                .is_empty(),
            "handback left the subscription behind"
        );
        let reports = database
            .reports_for_thread(&worker_thread(&database, "w1").await)
            .await
            .unwrap();
        assert_eq!(reports[0].intent, "handback");
        assert!(reports[0].digest.contains("别的事"));

        // The thread is the router's again.
        let (reply, reply_rx) = oneshot::channel();
        let third = manager
            .ingest(
                event_to("webui", "那换个问题：CI 咋样"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();
        let third_id = match third {
            IngestOutcome::Dispatched { event_id } => event_id,
            other => panic!("expected Dispatched, got {other:?}"),
        };
        assert!(reply_rx.await.unwrap().is_ok());
        let (_, events) = database
            .list_events(EventQuery {
                route: None,
                thread: Some(thread.as_str().to_string()),
                channel: None,
                limit: 10,
                offset: 0,
            })
            .await
            .unwrap();
        let routed = events
            .iter()
            .find(|record| record.id == third_id)
            .expect("the third event is stored");
        assert_ne!(
            routed.route, "direct",
            "a handed-back thread still took the fast path"
        );
    }

    #[tokio::test]
    async fn a_worker_that_only_talks_gets_its_words_to_the_router() {
        let sender = MockChannelSender::new();
        let sample = group_event("webui", "sample");
        let thread = crate::thread::thread_of(&sample).unwrap();

        let router_model = ScriptedModel::new(vec![
            tool_call_events(
                "d1",
                "dispatch",
                serde_json::json!({"thread": thread.to_string(), "trigger": "m1", "note": "陪聊", "name": "陪聊"}),
            ),
            text_events("已派单"),
            // The worker answered in prose without an exit: the router is told
            // about the event it owes and speaks for the worker.
            tool_call_events(
                "r1",
                "message",
                serde_json::json!({"action": "send", "text": "这个表情包好可爱，我记下了", "thread": thread.to_string()}),
            ),
            text_events("好了"),
        ]);
        let worker_model =
            ScriptedModel::new(vec![text_events("收到"), text_events("这个表情包好可爱")]);

        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = Arc::new(MediaStore::new(crate::workspace::temp_base("talk-media")).unwrap());
        let prompts = || {
            SystemPromptManager::new(
                &SystemPromptConfig {
                    character_path: PathBuf::from("./characters/default.md"),
                },
                ["router".to_string(), "worker_task".to_string()],
            )
            .unwrap()
        };
        let workers = crate::worker::WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("talk-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: std::time::Duration::from_secs(120),
                // The test hands the events back explicitly once the worker
                // has answered; a real wait point would otherwise race the
                // follow-up under load and settle the first message alone.
                settle: std::time::Duration::from_secs(30),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        let mut tools = ToolRouter::new();
        tools.register_builtin_tools().unwrap();
        tools
            .register(crate::tools::dispatch::DispatchTool::new(
                workers.clone(),
                false,
            ))
            .unwrap();
        tools
            .register(crate::tools::attach::AttachTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::report::ReportTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::decline::DeclineTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::handback::HandbackTool::new(workers.clone()))
            .unwrap();
        let router_engine = Arc::new(AgentEngine::new(
            router_model.clone(),
            media.clone(),
            tools.clone(),
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        let worker_engine = Arc::new(AgentEngine::new(
            worker_model.clone(),
            media,
            tools,
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        workers.attach_engine(worker_engine).unwrap();

        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::outbound(sender.clone()));
        let registry = Arc::new(registry);
        let mut templates = HashMap::new();
        templates.insert(Channel::Webui, ChannelTemplates::uniform("telegram_direct"));
        let resolver = SessionResolver::new(
            crate::workspace::temp_base("talk-session"),
            templates,
            registry.clone(),
            Permissions::default(),
            AccessPolicy::default(),
        );
        let config = crate::config::super_agent::SuperAgentConfig {
            // Outlast the worker's settle window, so the miss it reports is in
            // this batch rather than the next one.
            batch_window_ms: 1_000,
            ..Default::default()
        };
        let router = crate::router::registry(
            router_engine.clone(),
            database.clone(),
            registry,
            &config,
            crate::workspace::temp_base("talk-router"),
            Clock::utc(),
        );
        workers.attach_router(router.clone()).unwrap();
        let manager = SessionManager::new(
            router_engine,
            resolver,
            "main",
            database.clone(),
            Arc::new(MediaStore::new(crate::workspace::temp_base("talk-media-2")).unwrap()),
            Clock::utc(),
        )
        .with_router(router)
        .with_workers(workers.clone());

        let (reply, reply_rx) = oneshot::channel();
        manager
            .ingest(
                group_event("webui", "@bot 陪我聊会儿"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();
        assert!(reply_rx.await.unwrap().is_ok());

        let mut subscribed = false;
        for _ in 0..250 {
            if database.worker_status("w1").await.unwrap().is_some()
                && database
                    .subscribers(&worker_thread(&database, "w1").await)
                    .await
                    .unwrap()
                    .iter()
                    .any(|id| id == "w1")
            {
                subscribed = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(subscribed, "the dispatched worker never subscribed");

        // A follow-up on the subscribed thread takes the fast path; the worker
        // answers with plain text and never calls a tool.
        let (reply, reply_rx) = oneshot::channel();
        manager
            .ingest(
                group_event("webui", "给你看个表情包"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();
        assert!(reply_rx.await.unwrap().is_ok());

        // Let the worker finish its answer before handing the events back. The
        // settle window is long, so the wait point cannot race this test.
        let mut answered = false;
        for _ in 0..250 {
            let history = database
                .load_history(&SessionKey::from("agent:main:worker:w1"))
                .await
                .unwrap();
            let answered_already = history.turns.iter().any(|turn| {
                turn.steps().iter().any(|step| {
                    step.data().role.to_string() == "Assistant"
                        && step
                            .data()
                            .content
                            .texts()
                            .join("")
                            .contains("这个表情包好可爱")
                })
            });
            if answered_already {
                answered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(answered, "the worker never answered the follow-up");
        workers.settle_turn("w1", &thread).await;

        let mut said = Vec::new();
        for _ in 0..250 {
            said = sender.sent();
            if !said.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            said.iter().map(|m| m.text.as_str()).collect::<Vec<_>>(),
            vec!["这个表情包好可爱，我记下了"],
            "the router never took over the words the worker left unanswered"
        );

        // The router was told what it owes, and what the worker said about it.
        let batch = router_model
            .requests()
            .iter()
            .map(|request| {
                request
                    .messages
                    .iter()
                    .map(|message| message.content.texts().join(""))
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .find(|text| text.contains("[没被接住的事件"))
            .expect("the router never saw the unresolved event");
        assert!(
            batch.contains("这个表情包好可爱"),
            "the router should read the worker's last words: {batch}"
        );
    }

    #[tokio::test]
    async fn an_event_the_worker_never_answers_comes_back_to_the_router() {
        let sender = MockChannelSender::new();
        let sample = group_event("webui", "sample");
        let thread = crate::thread::thread_of(&sample).unwrap();

        let router_model = ScriptedModel::new(vec![
            tool_call_events(
                "d1",
                "dispatch",
                serde_json::json!({"thread": thread.to_string(), "trigger": "m1", "note": "查一下", "name": "查一下"}),
            ),
            text_events("已派单"),
            // The worker dropped the event; the router is told and answers.
            tool_call_events(
                "s1",
                "message",
                serde_json::json!({"action": "send", "text": "嗯，我在", "thread": thread.to_string()}),
            ),
            text_events("好了"),
        ]);
        let worker_model = ScriptedModel::new(vec![
            text_events("收到"),
            tool_call_events("b1", "bash", serde_json::json!({"command": "true"})),
            text_events(""),
        ]);

        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = Arc::new(MediaStore::new(crate::workspace::temp_base("miss-media")).unwrap());
        let prompts = || {
            SystemPromptManager::new(
                &SystemPromptConfig {
                    character_path: PathBuf::from("./characters/default.md"),
                },
                ["router".to_string(), "worker_task".to_string()],
            )
            .unwrap()
        };
        let workers = crate::worker::WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("miss-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: std::time::Duration::from_secs(120),
                settle: std::time::Duration::from_millis(50),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        let mut tools = ToolRouter::new();
        tools.register_builtin_tools().unwrap();
        tools
            .register(crate::tools::dispatch::DispatchTool::new(
                workers.clone(),
                false,
            ))
            .unwrap();
        tools
            .register(crate::tools::attach::AttachTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::report::ReportTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::decline::DeclineTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::ignore::IgnoreTool::new(database.clone()))
            .unwrap();
        let router_engine = Arc::new(AgentEngine::new(
            router_model.clone(),
            media.clone(),
            tools.clone(),
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        let worker_engine = Arc::new(AgentEngine::new(
            worker_model.clone(),
            media,
            tools,
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        workers.attach_engine(worker_engine).unwrap();

        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::outbound(sender.clone()));
        let registry = Arc::new(registry);
        let mut templates = HashMap::new();
        templates.insert(Channel::Webui, ChannelTemplates::uniform("telegram_direct"));
        let resolver = SessionResolver::new(
            crate::workspace::temp_base("miss-session"),
            templates,
            registry.clone(),
            Permissions::default(),
            AccessPolicy::default(),
        );
        let config = crate::config::super_agent::SuperAgentConfig {
            batch_window_ms: 50,
            ..Default::default()
        };
        let router = crate::router::registry(
            router_engine.clone(),
            database.clone(),
            registry,
            &config,
            crate::workspace::temp_base("miss-router"),
            Clock::utc(),
        );
        workers.attach_router(router.clone()).unwrap();
        let manager = SessionManager::new(
            router_engine,
            resolver,
            "main",
            database.clone(),
            Arc::new(MediaStore::new(crate::workspace::temp_base("miss-media-2")).unwrap()),
            Clock::utc(),
        )
        .with_router(router)
        .with_workers(workers.clone());

        let (reply, reply_rx) = oneshot::channel();
        manager
            .ingest(
                group_event("webui", "@bot 查一下那个 PR"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();
        assert!(reply_rx.await.unwrap().is_ok());

        let mut subscribed = false;
        for _ in 0..250 {
            if database.worker_status("w1").await.unwrap().is_some()
                && database
                    .subscribers(&worker_thread(&database, "w1").await)
                    .await
                    .unwrap()
                    .iter()
                    .any(|id| id == "w1")
            {
                subscribed = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(subscribed, "the dispatched worker never subscribed");

        let (reply, reply_rx) = oneshot::channel();
        manager
            .ingest(
                group_event("webui", "给你看个表情包"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();
        assert!(reply_rx.await.unwrap().is_ok());

        let mut said = Vec::new();
        for _ in 0..250 {
            said = sender.sent();
            if !said.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            said.iter().map(|m| m.text.as_str()).collect::<Vec<_>>(),
            vec!["嗯，我在"],
            "the router never answered the dropped event"
        );

        let prompts: Vec<String> = router_model
            .requests()
            .iter()
            .map(|request| {
                request
                    .messages
                    .iter()
                    .map(|message| message.content.texts().join(""))
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .collect();
        assert!(
            prompts
                .iter()
                .any(|prompt| prompt.contains("[没被接住的事件")),
            "the router was never told an event went unanswered: {prompts:?}"
        );
        assert!(
            prompts
                .iter()
                .any(|prompt| prompt.contains("给你看个表情包")),
            "the dropped event's text never reached the router: {prompts:?}"
        );
        assert!(workers_own_nothing(&database, "w1").await);
    }

    async fn workers_own_nothing(database: &Database, worker: &str) -> bool {
        database
            .owned_worker_events(worker)
            .await
            .unwrap()
            .is_empty()
    }

    #[tokio::test]
    async fn a_message_goes_only_to_the_topic_that_owns_it() {
        let sample = group_event("webui", "sample");
        let thread = crate::thread::thread_of(&sample).unwrap();
        let sender = MockChannelSender::new();

        let router_model = ScriptedModel::new(vec![
            tool_call_events(
                "d1",
                "dispatch",
                serde_json::json!({"thread": thread.to_string(), "trigger": "m1", "note": "修 CI", "name": "修 CI"}),
            ),
            text_events("已派单"),
            text_events("收到报告"),
        ]);
        let worker_model = ScriptedModel::new(vec![
            tool_call_events(
                "r1",
                "report",
                serde_json::json!({"digest": "w1 done", "intent": "done"}),
            ),
            text_events("w1 reported"),
            tool_call_events(
                "r2",
                "report",
                serde_json::json!({"digest": "w2 done", "intent": "done"}),
            ),
            text_events("w2 reported"),
            text_events("seen one"),
            text_events("seen two"),
        ]);

        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = Arc::new(MediaStore::new(crate::workspace::temp_base("bc-media")).unwrap());
        let prompts = || {
            SystemPromptManager::new(
                &SystemPromptConfig {
                    character_path: PathBuf::from("./characters/default.md"),
                },
                ["router".to_string(), "worker_task".to_string()],
            )
            .unwrap()
        };
        let workers = crate::worker::WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("bc-workers"),
            WorkerSettings {
            template: "worker_task".to_string(),
            max_workers: 4,
            max_workers_per_scope: 10,
            max_scheduled_workers: 12,
            max_scheduled_workers_per_scope: 6,
            idle_timeout: // Both workers must stay live until the broadcast; a short idle
            // timeout lets one of them exit while the test is still waiting.
            std::time::Duration::from_secs(120),
            settle: std::time::Duration::from_millis(50),
            max_threads_per_chat: 10,
            batch_window: std::time::Duration::ZERO, max_batch: 10, max_turns_per_min: 0, turn_window: std::time::Duration::from_secs(60),
        },
            Clock::utc(),
        );
        let mut tools = ToolRouter::new();
        tools.register_builtin_tools().unwrap();
        tools
            .register(crate::tools::dispatch::DispatchTool::new(
                workers.clone(),
                false,
            ))
            .unwrap();
        tools
            .register(crate::tools::attach::AttachTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::report::ReportTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::handback::HandbackTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::resume::ResumeTaskTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::close::CloseTaskTool::new(workers.clone()))
            .unwrap();
        let router_engine = Arc::new(AgentEngine::new(
            router_model.clone(),
            media.clone(),
            tools.clone(),
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        let worker_engine = Arc::new(AgentEngine::new(
            worker_model.clone(),
            media,
            tools,
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        workers.attach_engine(worker_engine).unwrap();

        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::outbound(sender.clone()));
        let registry = Arc::new(registry);
        let mut templates = HashMap::new();
        templates.insert(Channel::Webui, ChannelTemplates::uniform("telegram_direct"));
        let resolver = SessionResolver::new(
            crate::workspace::temp_base("bc-session"),
            templates,
            registry.clone(),
            Permissions::default(),
            AccessPolicy::default(),
        );
        let config = crate::config::super_agent::SuperAgentConfig {
            batch_window_ms: 50,
            ..Default::default()
        };
        let router = crate::router::registry(
            router_engine.clone(),
            database.clone(),
            registry,
            &config,
            crate::workspace::temp_base("bc-router"),
            Clock::utc(),
        );
        workers.attach_router(router.clone()).unwrap();
        let manager = SessionManager::new(
            router_engine,
            resolver,
            "main",
            database.clone(),
            Arc::new(MediaStore::new(crate::workspace::temp_base("bc-media-2")).unwrap()),
            Clock::utc(),
        )
        .with_router(router)
        .with_workers(workers.clone());

        let (reply, reply_rx) = oneshot::channel();
        manager
            .ingest(
                group_event("webui", "@bot 修 CI"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();
        assert!(reply_rx.await.unwrap().is_ok());

        let mut first_done = false;
        for _ in 0..250 {
            if database.worker_status("w1").await.unwrap().is_some()
                && !database
                    .reports_for_thread(&worker_thread(&database, "w1").await)
                    .await
                    .unwrap()
                    .is_empty()
            {
                first_done = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(first_done, "w1 never reported");

        database
            .create_worker(&crate::database::workers::WorkerRecord {
                id: "w2".to_string(),
                kind: "task".to_string(),
                thread_id: thread.as_str().to_string(),
                session_key: "agent:main:worker:w2".to_string(),
                role: "ops".to_string(),
                status: "running".to_string(),
                brief: "第二件事".to_string(),
                name: "第二件事".to_string(),
                trigger_event_id: Some(2),
                scope: String::new(),
                last_active_at: 0,
                closed_at: None,
                resume_count: 0,
                close_reason: String::new(),
                owner_sender: String::new(),
                origin: "interactive".to_owned(),
                created_at: crate::event::Timestamp::now().as_millis(),
                finished_at: None,
            })
            .await
            .unwrap();
        database.subscribe(&thread, "w2", "task").await.unwrap();
        // w2 is a second topic on the same chat. It is passive here: the test
        // only checks which topic the next message lands on.
        let mut probe = workers.probe_inbox("w2");
        let mut two_live = false;
        for _ in 0..250 {
            if database
                .live_workers_in_chat(&thread.chat())
                .await
                .unwrap()
                .len()
                == 2
            {
                two_live = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(two_live, "the second worker never subscribed");

        // A follow-up from the person who rooted w1 is w1's: the chat runs two
        // topics, and handing the text to both would answer it twice.
        let (reply, reply_rx) = oneshot::channel();
        let second = manager
            .ingest(
                group_event("webui", "补充：这条只该到 w1"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();
        let second_id = match second {
            IngestOutcome::Dispatched { event_id } => event_id,
            other => panic!("expected Dispatched, got {other:?}"),
        };
        assert!(reply_rx.await.unwrap().is_ok());

        let (_, events) = database
            .list_events(EventQuery {
                route: None,
                thread: Some(thread.as_str().to_string()),
                channel: None,
                limit: 10,
                offset: 0,
            })
            .await
            .unwrap();
        let routed = events.iter().find(|record| record.id == second_id).unwrap();
        assert_eq!(routed.route, "direct");

        assert!(
            tokio::time::timeout(Duration::from_millis(500), probe.recv())
                .await
                .is_err(),
            "w2 must not see a message w1 owns"
        );

        let mut rendered = String::new();
        for _ in 0..250 {
            let history = database
                .load_history(&SessionKey::from("agent:main:worker:w1"))
                .await
                .unwrap();
            rendered = format!("{:?}", history.to_chat_request());
            if rendered.contains("这条只该到 w1") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            rendered.contains("这条只该到 w1"),
            "w1 did not receive its own follow-up"
        );
        // A delivered event names its sender and time: a worker cannot judge
        // whether a message is its own from the text alone.
        assert!(
            rendered.contains("## 来源"),
            "the follow-up carries no source block: {rendered}"
        );
        assert!(
            rendered.contains("消息 #"),
            "the follow-up does not say which message it is: {rendered}"
        );
    }
    #[tokio::test]
    async fn the_judge_hands_an_addressed_message_to_its_topic() {
        let sample = event("sample");
        let thread = crate::thread::thread_of(&sample).unwrap();

        let router_model = ScriptedModel::new(vec![
            tool_call_events(
                "d1",
                "dispatch",
                serde_json::json!({"thread": thread.to_string(), "trigger": "m1", "note": "修 CI", "name": "修 CI"}),
            ),
            text_events("已派单"),
            // The topic judge answers on the router's model; its verdict names
            // the topic it believes this message belongs to.
            text_events(r#"{"target": "w1", "confidence": 0.9, "reason": "还是 CI 这件事"}"#),
            text_events("收到报告"),
        ]);
        let worker_model = ScriptedModel::new(vec![
            tool_call_events(
                "r1",
                "report",
                serde_json::json!({"digest": "日志在 artifacts 里", "intent": "done"}),
            ),
            text_events("w1 reported"),
        ]);

        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = Arc::new(MediaStore::new(crate::workspace::temp_base("judge-media")).unwrap());
        let prompts = || {
            SystemPromptManager::new(
                &SystemPromptConfig {
                    character_path: PathBuf::from("./characters/default.md"),
                },
                ["router".to_string(), "worker_task".to_string()],
            )
            .unwrap()
        };
        let workers = crate::worker::WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("judge-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: std::time::Duration::from_secs(120),
                settle: std::time::Duration::from_millis(50),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        let mut tools = ToolRouter::new();
        tools.register_builtin_tools().unwrap();
        tools
            .register(crate::tools::dispatch::DispatchTool::new(
                workers.clone(),
                false,
            ))
            .unwrap();
        tools
            .register(crate::tools::attach::AttachTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::report::ReportTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::handback::HandbackTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::resume::ResumeTaskTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::close::CloseTaskTool::new(workers.clone()))
            .unwrap();
        let router_engine = Arc::new(AgentEngine::new(
            router_model.clone(),
            media.clone(),
            tools.clone(),
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        let worker_engine = Arc::new(AgentEngine::new(
            worker_model.clone(),
            media,
            tools,
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        workers.attach_engine(worker_engine).unwrap();

        let sender = MockChannelSender::new();
        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::outbound(sender.clone()));
        let registry = Arc::new(registry);
        let mut templates = HashMap::new();
        templates.insert(Channel::Webui, ChannelTemplates::uniform("telegram_direct"));
        let resolver = SessionResolver::new(
            crate::workspace::temp_base("judge-session"),
            templates,
            registry.clone(),
            Permissions::default(),
            AccessPolicy::default(),
        );
        let config = crate::config::super_agent::SuperAgentConfig {
            batch_window_ms: 50,
            ..Default::default()
        };
        let router = crate::router::registry(
            router_engine.clone(),
            database.clone(),
            registry,
            &config,
            crate::workspace::temp_base("judge-router"),
            Clock::utc(),
        );
        workers.attach_router(router.clone()).unwrap();
        let manager = SessionManager::new(
            router_engine,
            resolver,
            "main",
            database.clone(),
            Arc::new(MediaStore::new(crate::workspace::temp_base("judge-media-2")).unwrap()),
            Clock::utc(),
        )
        .with_router(router)
        .with_workers(workers.clone())
        .with_thread_judge(crate::config::thread_judge::ThreadJudgeConfig::default());

        let (reply, reply_rx) = oneshot::channel();
        manager
            .ingest(
                event_to("webui", "@bot 修 CI"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();
        assert!(reply_rx.await.unwrap().is_ok());

        let mut rooted = false;
        for _ in 0..250 {
            if !database
                .live_workers_in_chat(&thread.chat())
                .await
                .unwrap()
                .is_empty()
            {
                rooted = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(rooted, "the dispatch never rooted a topic");

        // Someone else — not the person who rooted the topic — asks a follow-up
        // aimed at the bot. No reply chain points at w1, so only the judge can
        // tell that this belongs to the CI topic.
        let mut second = Event::platform_text(
            DeliveryTarget::direct(Channel::Webui, "default", "webui"),
            ActorRef::new("member_c"),
            "webui".to_string(),
            "@bot 帮我看看 CI 日志在哪",
        );
        let crate::event::EventOrigin::Platform(platform) = &mut second.origin else {
            panic!("helper must build a platform event");
        };
        platform.envelope.mentions.push(crate::event::Mention {
            actor: Some(ActorRef::new("member_bot")),
            platform_id: Some("bot".to_string()),
            username: Some("weftic_bot".to_string()),
            name: "weftic_bot".to_string(),
            is_bot: true,
            is_self: true,
        });

        let (reply, reply_rx) = oneshot::channel();
        let outcome = manager
            .ingest(second, Arc::new(RecordingSink::default()), reply)
            .await
            .unwrap();
        let second_id = match outcome {
            IngestOutcome::Dispatched { event_id } => event_id,
            other => panic!("expected Dispatched, got {other:?}"),
        };
        assert!(reply_rx.await.unwrap().is_ok());

        let (_, events) = database
            .list_events(EventQuery {
                route: None,
                thread: Some(thread.as_str().to_string()),
                channel: None,
                limit: 10,
                offset: 0,
            })
            .await
            .unwrap();
        let routed = events.iter().find(|record| record.id == second_id).unwrap();
        assert_eq!(
            routed.route, "direct",
            "the judge did not hand it to a topic"
        );

        let decisions = database
            .reply_decisions(Some(thread.as_str()), None, 10)
            .await
            .unwrap();
        assert_eq!(decisions.len(), 1, "one decision for the judged message");
        assert_eq!(decisions[0].cause, "topic");
        assert_eq!(decisions[0].outcome, "picked");
        assert_eq!(decisions[0].confidence, Some(0.9));

        let judge = request_json(&router_model, 2);
        assert!(
            judge.contains("[topics]") && judge.contains("w1"),
            "the judge saw no topic to pick: {judge}"
        );
        assert!(
            judge.contains("帮我看看 CI 日志在哪"),
            "the judge missed the text: {judge}"
        );

        let mut rendered = String::new();
        for _ in 0..250 {
            let history = database
                .load_history(&SessionKey::from("agent:main:worker:w1"))
                .await
                .unwrap();
            rendered = format!("{:?}", history.to_chat_request());
            if rendered.contains("帮我看看 CI 日志在哪") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            rendered.contains("帮我看看 CI 日志在哪"),
            "the judged message never reached w1: {rendered}"
        );
    }
    /// In a direct chat the person who rooted the thread is the only person in
    /// the room, so "they are talking to the thread" is a guess. The judge
    /// answers it instead: a message it cannot place goes to the router, even
    /// though the sender is the one who started the job.
    #[tokio::test]
    async fn a_direct_chat_asks_the_judge_instead_of_assuming_the_sender() {
        let sample = event("sample");
        let thread = crate::thread::thread_of(&sample).unwrap();

        let router_model = ScriptedModel::new(vec![
            tool_call_events(
                "d1",
                "dispatch",
                serde_json::json!({"thread": thread.to_string(), "trigger": "m1", "note": "修 CI", "name": "修 CI"}),
            ),
            text_events("已派单"),
            // The same person keeps talking, and the judge says this is not the
            // CI job any more.
            text_events(r#"{"target": "none", "confidence": 0.2, "reason": "他在问别的事"}"#),
            text_events("那件事先记着"),
        ]);
        let worker_model = ScriptedModel::new(vec![
            tool_call_events(
                "r1",
                "report",
                serde_json::json!({"digest": "日志在 artifacts 里", "intent": "done"}),
            ),
            text_events("w1 reported"),
        ]);

        let database = Arc::new(Database::in_memory().await.unwrap());
        let media =
            Arc::new(MediaStore::new(crate::workspace::temp_base("judge-dm-media")).unwrap());
        let prompts = || {
            SystemPromptManager::new(
                &SystemPromptConfig {
                    character_path: PathBuf::from("./characters/default.md"),
                },
                ["router".to_string(), "worker_task".to_string()],
            )
            .unwrap()
        };
        let workers = crate::worker::WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("judge-dm-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: std::time::Duration::from_secs(120),
                settle: std::time::Duration::from_millis(50),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        let mut tools = ToolRouter::new();
        tools.register_builtin_tools().unwrap();
        tools
            .register(crate::tools::dispatch::DispatchTool::new(
                workers.clone(),
                false,
            ))
            .unwrap();
        tools
            .register(crate::tools::attach::AttachTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::report::ReportTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::handback::HandbackTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::resume::ResumeTaskTool::new(workers.clone()))
            .unwrap();
        tools
            .register(crate::tools::close::CloseTaskTool::new(workers.clone()))
            .unwrap();
        let router_engine = Arc::new(AgentEngine::new(
            router_model.clone(),
            media.clone(),
            tools.clone(),
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        let worker_engine = Arc::new(AgentEngine::new(
            worker_model.clone(),
            media,
            tools,
            prompts(),
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        workers.attach_engine(worker_engine).unwrap();

        let sender = MockChannelSender::new();
        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::outbound(sender.clone()));
        let registry = Arc::new(registry);
        let mut templates = HashMap::new();
        templates.insert(Channel::Webui, ChannelTemplates::uniform("telegram_direct"));
        let resolver = SessionResolver::new(
            crate::workspace::temp_base("judge-dm-session"),
            templates,
            registry.clone(),
            Permissions::default(),
            AccessPolicy::default(),
        );
        let config = crate::config::super_agent::SuperAgentConfig {
            batch_window_ms: 50,
            ..Default::default()
        };
        let router = crate::router::registry(
            router_engine.clone(),
            database.clone(),
            registry,
            &config,
            crate::workspace::temp_base("judge-dm-router"),
            Clock::utc(),
        );
        workers.attach_router(router.clone()).unwrap();
        let manager = SessionManager::new(
            router_engine,
            resolver,
            "main",
            database.clone(),
            Arc::new(MediaStore::new(crate::workspace::temp_base("judge-dm-media-2")).unwrap()),
            Clock::utc(),
        )
        .with_router(router)
        .with_workers(workers.clone())
        .with_thread_judge(crate::config::thread_judge::ThreadJudgeConfig::default());

        let (reply, reply_rx) = oneshot::channel();
        manager
            .ingest(
                event_to("webui", "@bot 修 CI"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();
        assert!(reply_rx.await.unwrap().is_ok());

        let mut rooted = false;
        for _ in 0..250 {
            if !database
                .live_workers_in_chat(&thread.chat())
                .await
                .unwrap()
                .is_empty()
            {
                rooted = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(rooted, "the dispatch never rooted a topic");

        // The same person says something unrelated, without quoting anything.
        let (reply, reply_rx) = oneshot::channel();
        let outcome = manager
            .ingest(
                event_to("webui", "顺便问一句，今天星期几"),
                Arc::new(RecordingSink::default()),
                reply,
            )
            .await
            .unwrap();
        let second_id = match outcome {
            IngestOutcome::Dispatched { event_id } => event_id,
            other => panic!("expected the router to take it, got {other:?}"),
        };
        assert!(reply_rx.await.unwrap().is_ok());

        let (_, events) = database
            .list_events(EventQuery {
                route: None,
                thread: Some(thread.as_str().to_string()),
                channel: None,
                limit: 10,
                offset: 0,
            })
            .await
            .unwrap();
        let routed = events.iter().find(|record| record.id == second_id).unwrap();
        assert_eq!(
            routed.route, "router",
            "a direct chat's follow-up must be judged, not assumed to be the thread's"
        );

        let decisions = database
            .reply_decisions(Some(thread.as_str()), None, 10)
            .await
            .unwrap();
        assert_eq!(decisions.len(), 1, "the judge was not asked");
        assert_eq!(decisions[0].cause, "topic");
        assert_eq!(decisions[0].outcome, "no_topic");
    }

    #[tokio::test]
    async fn two_chats_in_two_scopes_start_two_routers() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let media =
            Arc::new(MediaStore::new(crate::workspace::temp_base("scope-router-media")).unwrap());
        // No scripted reply is needed: the window never closes inside the test.
        let model = ScriptedModel::new(Vec::new());
        let system_prompt_manager = SystemPromptManager::new(
            &SystemPromptConfig {
                character_path: PathBuf::from("./characters/default.md"),
            },
            ["telegram_direct".to_string()],
        )
        .unwrap();
        let mut tool_router = ToolRouter::new();
        tool_router.register_builtin_tools().unwrap();
        let engine = Arc::new(AgentEngine::new(
            model,
            media.clone(),
            tool_router,
            system_prompt_manager,
            100,
            crate::config::budget::BudgetConfig::default(),
        ));

        let mut registry = ChannelRegistry::new();
        registry.register(
            Channel::Telegram,
            MockRuntime::outbound(MockChannelSender::new()),
        );
        let registry = Arc::new(registry);
        let mut templates = HashMap::new();
        templates.insert(
            Channel::Telegram,
            ChannelTemplates::uniform("telegram_direct"),
        );
        let resolver = SessionResolver::new(
            crate::workspace::temp_base("scope-router-session"),
            templates,
            registry.clone(),
            Permissions::default(),
            AccessPolicy {
                dm_allow: vec!["telegram:1".to_string(), "telegram:2".to_string()],
                groups: Vec::new(),
                ..Default::default()
            },
        );
        let super_agent = crate::config::super_agent::SuperAgentConfig {
            batch_window_ms: 60_000,
            ..Default::default()
        };
        let routers = crate::router::registry(
            engine.clone(),
            database.clone(),
            registry,
            &super_agent,
            crate::workspace::temp_base("scope-router"),
            Clock::utc(),
        );
        let manager = SessionManager::new(
            engine,
            resolver,
            "main",
            database.clone(),
            media,
            Clock::utc(),
        )
        .with_router(routers.clone());

        for (target, member, id) in [("1", "member_a", "u1"), ("2", "member_b", "u2")] {
            let event = Event::platform_text(
                DeliveryTarget::direct(Channel::Telegram, "default", target),
                ActorRef::new(member),
                id.to_string(),
                "hi",
            );
            let (reply, _) = enqueue(&manager, event).await;
            reply.await.unwrap().unwrap();
        }

        let mut scopes = routers.scopes();
        scopes.sort();
        assert_eq!(
            scopes,
            vec![
                "chat:telegram:direct:default:1".to_string(),
                "chat:telegram:direct:default:2".to_string(),
            ]
        );
        for scope in &scopes {
            let key = crate::router::router_session_key(scope);
            assert_eq!(
                key.as_str(),
                format!("agent:main:router:{scope}"),
                "each scope owns its transcript"
            );
        }
    }

    #[tokio::test]
    async fn the_router_carrier_carries_the_folded_memory_of_its_scope() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let media =
            Arc::new(MediaStore::new(crate::workspace::temp_base("memory-router-media")).unwrap());
        let model = ScriptedModel::new(vec![text_events("在的")]);
        // The router renders its own template, so both have to exist.
        let system_prompt_manager = SystemPromptManager::new(
            &SystemPromptConfig {
                character_path: PathBuf::from("./characters/default.md"),
            },
            ["telegram_direct".to_string(), "router".to_string()],
        )
        .unwrap();
        let mut tool_router = ToolRouter::new();
        tool_router.register_builtin_tools().unwrap();
        let engine = Arc::new(AgentEngine::new(
            model.clone(),
            media.clone(),
            tool_router,
            system_prompt_manager,
            100,
            crate::config::budget::BudgetConfig::default(),
        ));

        let mut registry = ChannelRegistry::new();
        registry.register(
            Channel::Telegram,
            MockRuntime::outbound(MockChannelSender::new()),
        );
        let registry = Arc::new(registry);
        let mut templates = HashMap::new();
        templates.insert(
            Channel::Telegram,
            ChannelTemplates::uniform("telegram_direct"),
        );
        let resolver = SessionResolver::new(
            crate::workspace::temp_base("memory-router-session"),
            templates,
            registry.clone(),
            Permissions::default(),
            AccessPolicy {
                dm_allow: vec!["telegram:1".to_string()],
                groups: Vec::new(),
                ..Default::default()
            },
        );
        let super_agent = crate::config::super_agent::SuperAgentConfig {
            batch_window_ms: 100,
            ..Default::default()
        };
        let routers = crate::router::registry(
            engine.clone(),
            database.clone(),
            registry,
            &super_agent,
            crate::workspace::temp_base("memory-router"),
            Clock::utc(),
        );
        let manager = SessionManager::new(
            engine,
            resolver,
            "main",
            database.clone(),
            media,
            Clock::utc(),
        )
        .with_router(routers);
        let scope = "chat:telegram:direct:default:1";

        // An older conversation, already folded into a segment.
        let older = Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "default", "1"),
            ActorRef::new("member_a"),
            "older".to_string(),
            "周五上线定了吗",
        );
        let crate::database::events::AppendOutcome::Appended(id) =
            database.append_event(&older).await.unwrap()
        else {
            panic!("the fixture event should be new")
        };
        database.set_event_scope(id, scope).await.unwrap();
        database
            .record_segment(crate::database::memory::NewSegment {
                scope,
                event_lo: id.0 as i64,
                event_hi: id.0 as i64,
                digest: r#"{"summary":"部署窗口定了","open_loops":["回滚脚本待写"]}"#,
                model: "scripted",
                prompt_ver: crate::memory::PROMPT_VER,
                status: crate::database::memory::STATUS_OK,
                search: "部署窗口 回滚脚本",
            })
            .await
            .unwrap();
        // A profile written by an earlier close; the router must carry it.
        database
            .record_person_facts(
                id.0 as i64,
                &[("member_a".to_string(), "担心周五上线".to_string())],
            )
            .await
            .unwrap();

        let event = Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "default", "1"),
            ActorRef::new("member_a"),
            "fresh".to_string(),
            "那就周五吧",
        );
        let (reply, _sink) = enqueue(&manager, event).await;
        reply.await.unwrap().unwrap();

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while model.requests().is_empty() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the router never flushed its batch"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        let request = request_json(&model, 0);
        assert!(request.contains("[memory]"), "{request}");
        assert!(request.contains("部署窗口定了"), "{request}");
        assert!(request.contains("open: 回滚脚本待写"), "{request}");
        assert!(request.contains("[people]"), "{request}");
        assert!(request.contains("担心周五上线"), "{request}");
    }

    #[tokio::test]
    async fn a_group_name_goes_through_the_judge_before_the_router() {
        let sender = MockChannelSender::new();
        let sample = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_x"),
            "1".to_string(),
            "铃喵 在吗",
        );
        let thread = crate::thread::thread_of(&sample).unwrap();

        let model = ScriptedModel::new(vec![
            text_events("{\"notify\": true, \"reason\": \"asked the bot\", \"confidence\": 0.9}"),
            tool_call_events(
                "m1",
                "message",
                serde_json::json!({"action": "send", "text": "在的", "thread": thread.to_string()}),
            ),
            text_events("done"),
        ]);
        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = Arc::new(MediaStore::new(crate::workspace::temp_base("judge-media")).unwrap());
        let prompts = SystemPromptManager::new(
            &SystemPromptConfig {
                character_path: PathBuf::from("./characters/default.md"),
            },
            ["router".to_string()],
        )
        .unwrap();
        let mut tool_router = ToolRouter::new();
        tool_router.register_builtin_tools().unwrap();
        let engine = Arc::new(AgentEngine::new(
            model.clone(),
            media.clone(),
            tool_router,
            prompts,
            100,
            crate::config::budget::BudgetConfig::default(),
        ));

        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Telegram, MockRuntime::outbound(sender.clone()));
        let registry = Arc::new(registry);
        let mut templates = HashMap::new();
        templates.insert(
            Channel::Telegram,
            ChannelTemplates::uniform("telegram_direct"),
        );
        let resolver = SessionResolver::new(
            crate::workspace::temp_base("judge-session"),
            templates,
            registry.clone(),
            Permissions::default(),
            AccessPolicy {
                dm_allow: Vec::new(),
                groups: vec![GroupAccess {
                    id: "telegram:-100".to_string(),
                    deny: Vec::new(),
                    unaddressed: Default::default(),
                }],
                ..Default::default()
            },
        );
        let config = crate::config::super_agent::SuperAgentConfig {
            batch_window_ms: 50,
            ..Default::default()
        };
        let manager = SessionManager::new(
            engine.clone(),
            resolver,
            "main",
            database.clone(),
            media,
            Clock::utc(),
        )
        .with_router(crate::router::registry(
            engine,
            database,
            registry,
            &config,
            crate::workspace::temp_base("judge-router"),
            Clock::utc(),
        ))
        .with_reply_decision(ReplyDecisionConfig {
            enabled: true,
            names: vec!["铃喵".to_string()],
            ..Default::default()
        });

        let (reply, reply_rx) = oneshot::channel();
        let outcome = manager
            .ingest(sample, Arc::new(RecordingSink::default()), reply)
            .await
            .unwrap();
        assert!(matches!(outcome, IngestOutcome::Dispatched { .. }));
        assert!(reply_rx.await.unwrap().is_ok());

        for _ in 0..100 {
            if !sender.sent().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let sent = sender.sent();
        assert_eq!(
            sent.len(),
            1,
            "the judge-approved message reached the router"
        );
        assert_eq!(sent[0].text, "在的");

        assert_eq!(model.requests().len(), 3, "judge, message tool, wrap-up");
        let judge = request_json(&model, 0);
        assert!(
            judge.contains("铃喵 在吗"),
            "judge missed the text: {judge}"
        );
        assert!(
            judge.contains("[watch]"),
            "judge missed the watch slot: {judge}"
        );
        let router = request_json(&model, 1);
        assert!(
            router.contains("[reply decision]"),
            "router did not see the judge note: {router}"
        );
        assert!(
            router.contains("name: asked the bot"),
            "router did not see the reason: {router}"
        );

        let decisions = manager
            .database
            .reply_decisions(Some(thread.as_str()), None, 10)
            .await
            .unwrap();
        assert_eq!(decisions.len(), 1, "one decision for the reviewed message");
        assert_eq!(decisions[0].outcome, "granted");
        assert_eq!(decisions[0].cause, "name");
        assert!(decisions[0].notify);
        assert_eq!(decisions[0].confidence, Some(0.9));
    }
    #[tokio::test]
    async fn a_followup_after_the_router_spoke_is_reviewed() {
        let sender = MockChannelSender::new();
        let target = DeliveryTarget::group(Channel::Telegram, "default", "-100");
        let first = Event::platform_text(
            target.clone(),
            ActorRef::new("member_x"),
            "1".to_string(),
            "铃喵 在吗",
        );
        let thread = crate::thread::thread_of(&first).unwrap();
        let database = Arc::new(Database::in_memory().await.unwrap());
        let crate::database::events::AppendOutcome::Appended(first_id) =
            database.append_event(&first).await.unwrap()
        else {
            panic!("the first event should be new");
        };
        database.mark_event_route(first_id, "router").await.unwrap();

        let model = ScriptedModel::new(vec![
            text_events(r#"{"notify":true,"reason":"continuing the thread","confidence":0.9}"#),
            tool_call_events(
                "m1",
                "message",
                serde_json::json!({"action": "send", "text": "在的", "thread": thread.to_string()}),
            ),
            text_events("done"),
        ]);
        let media =
            Arc::new(MediaStore::new(crate::workspace::temp_base("followup-media")).unwrap());
        let prompts = SystemPromptManager::new(
            &SystemPromptConfig {
                character_path: PathBuf::from("./characters/default.md"),
            },
            ["router".to_string()],
        )
        .unwrap();
        let mut tool_router = ToolRouter::new();
        tool_router.register_builtin_tools().unwrap();
        let engine = Arc::new(AgentEngine::new(
            model.clone(),
            media.clone(),
            tool_router,
            prompts,
            100,
            crate::config::budget::BudgetConfig::default(),
        ));

        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Telegram, MockRuntime::outbound(sender.clone()));
        let registry = Arc::new(registry);
        let mut templates = HashMap::new();
        templates.insert(
            Channel::Telegram,
            ChannelTemplates::uniform("telegram_direct"),
        );
        let resolver = SessionResolver::new(
            crate::workspace::temp_base("followup-session"),
            templates,
            registry.clone(),
            Permissions::default(),
            AccessPolicy {
                dm_allow: Vec::new(),
                groups: vec![GroupAccess {
                    id: "telegram:-100".to_string(),
                    deny: Vec::new(),
                    unaddressed: Default::default(),
                }],
                ..Default::default()
            },
        );
        let super_agent = crate::config::super_agent::SuperAgentConfig {
            batch_window_ms: 50,
            ..Default::default()
        };
        let manager = SessionManager::new(
            engine.clone(),
            resolver,
            "main",
            database.clone(),
            media,
            Clock::utc(),
        )
        .with_router(crate::router::registry(
            engine,
            database.clone(),
            registry,
            &super_agent,
            crate::workspace::temp_base("followup-router"),
            Clock::utc(),
        ))
        .with_reply_decision(crate::config::reply_decision::ReplyDecisionConfig {
            enabled: true,
            names: vec!["铃喵".to_string()],
            followup_secs: 120,
            ..Default::default()
        });

        let event = Event::platform_text(
            target,
            ActorRef::new("member_x"),
            "2".to_string(),
            "你现在在干什么",
        );
        let (reply, reply_rx) = oneshot::channel();
        let outcome = manager
            .ingest(event, Arc::new(RecordingSink::default()), reply)
            .await
            .unwrap();
        assert!(matches!(outcome, IngestOutcome::Dispatched { .. }));
        assert!(reply_rx.await.unwrap().is_ok());

        for _ in 0..100 {
            if !sender.sent().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(sender.sent()[0].text, "在的");

        let requests = model.requests();
        assert_eq!(requests.len(), 3, "judge + message tool + wrap-up");
        let judge = request_json(&model, 0);
        assert!(judge.contains("你现在在干什么"), "{judge}");
        let router = request_json(&model, 1);
        assert!(router.contains("[reply decision]"), "{router}");
        assert!(
            router.contains("followup: continuing the thread"),
            "{router}"
        );
    }

    #[tokio::test]
    async fn a_question_without_a_name_is_reviewed() {
        let sender = MockChannelSender::new();
        let target = DeliveryTarget::group(Channel::Telegram, "default", "-100");
        let model = ScriptedModel::new(vec![
            text_events(r#"{"notify":true,"reason":"needed a hand","confidence":0.9}"#),
            tool_call_events(
                "m1",
                "message",
                serde_json::json!({"action": "send", "text": "我看看", "thread": "telegram:group:default:-100:group"}),
            ),
            text_events("done"),
        ]);
        let media =
            Arc::new(MediaStore::new(crate::workspace::temp_base("heuristic-media")).unwrap());
        let prompts = SystemPromptManager::new(
            &SystemPromptConfig {
                character_path: PathBuf::from("./characters/default.md"),
            },
            ["router".to_string()],
        )
        .unwrap();
        let mut tool_router = ToolRouter::new();
        tool_router.register_builtin_tools().unwrap();
        let engine = Arc::new(AgentEngine::new(
            model.clone(),
            media,
            tool_router,
            prompts,
            100,
            crate::config::budget::BudgetConfig::default(),
        ));
        let database = Arc::new(Database::in_memory().await.unwrap());
        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Telegram, MockRuntime::outbound(sender.clone()));
        let registry = Arc::new(registry);
        let mut templates = HashMap::new();
        templates.insert(
            Channel::Telegram,
            ChannelTemplates::uniform("telegram_direct"),
        );
        let resolver = SessionResolver::new(
            crate::workspace::temp_base("heuristic-session"),
            templates,
            registry.clone(),
            Permissions::default(),
            AccessPolicy {
                dm_allow: Vec::new(),
                groups: vec![GroupAccess {
                    id: "telegram:-100".to_string(),
                    deny: Vec::new(),
                    unaddressed: Default::default(),
                }],
                ..Default::default()
            },
        );
        let super_agent = crate::config::super_agent::SuperAgentConfig {
            batch_window_ms: 50,
            ..Default::default()
        };
        let manager = SessionManager::new(
            engine.clone(),
            resolver,
            "main",
            database.clone(),
            Arc::new(MediaStore::new(crate::workspace::temp_base("heuristic-media-2")).unwrap()),
            Clock::utc(),
        )
        .with_router(crate::router::registry(
            engine,
            database.clone(),
            registry,
            &super_agent,
            crate::workspace::temp_base("heuristic-router"),
            Clock::utc(),
        ))
        .with_reply_decision(crate::config::reply_decision::ReplyDecisionConfig {
            enabled: true,
            names: vec!["铃喵".to_string()],
            ..Default::default()
        });

        let event = Event::platform_text(
            target,
            ActorRef::new("member_x"),
            "2".to_string(),
            "你能帮我看看吗",
        );
        let (reply, reply_rx) = oneshot::channel();
        let outcome = manager
            .ingest(event, Arc::new(RecordingSink::default()), reply)
            .await
            .unwrap();
        assert!(matches!(outcome, IngestOutcome::Dispatched { .. }));
        assert!(reply_rx.await.unwrap().is_ok());

        for _ in 0..100 {
            if !sender.sent().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(sender.sent()[0].text, "我看看");

        let requests = model.requests();
        assert_eq!(requests.len(), 3, "judge + message tool + wrap-up");
        let judge = request_json(&model, 0);
        assert!(judge.contains("你能帮我看看吗"), "{judge}");
        let router = request_json(&model, 1);
        assert!(router.contains("[reply decision]"), "{router}");
        assert!(router.contains("heuristic: needed a hand"), "{router}");
    }

    struct DocFetcher;

    impl MediaFetcher for DocFetcher {
        fn fetch<'a>(
            &'a self,
            _handle: &MediaHandle,
            _class: MediaClass,
        ) -> BoxedFetchFuture<'a, anyhow::Result<Vec<u8>>> {
            Box::pin(async { Ok(b"%PDF-1.4 test".to_vec()) })
        }
    }

    async fn manager_with_media(
        model: Arc<ScriptedModel>,
        database: Arc<Database>,
    ) -> (SessionManager, Arc<MediaDownloads>, Arc<MediaStore>) {
        manager_with_media_in(Channel::Webui, AccessPolicy::default(), model, database).await
    }

    /// The same wiring for any channel and access policy: a test about a
    /// dropped group message needs a channel that has a media fetcher and a
    /// policy that lists the group.
    async fn manager_with_media_in(
        channel: Channel,
        access: AccessPolicy,
        model: Arc<ScriptedModel>,
        database: Arc<Database>,
    ) -> (SessionManager, Arc<MediaDownloads>, Arc<MediaStore>) {
        let config = SystemPromptConfig {
            character_path: PathBuf::from("./characters/default.md"),
        };
        let system_prompt_manager =
            SystemPromptManager::new(&config, ["telegram_direct".to_string()]).unwrap();

        let mut tool_router = ToolRouter::new();
        tool_router.register_builtin_tools().unwrap();

        let media = Arc::new(MediaStore::new(crate::workspace::temp_base("media-ledger")).unwrap());
        let downloads = MediaDownloads::new(media.clone(), database.clone(), 2);

        let engine = Arc::new(
            AgentEngine::new(
                model,
                media.clone(),
                tool_router,
                system_prompt_manager,
                10,
                crate::config::budget::BudgetConfig::default(),
            )
            .with_database(database.clone()),
        );

        let mut templates = HashMap::new();
        templates.insert(channel, ChannelTemplates::uniform("telegram_direct"));

        let mut registry = ChannelRegistry::new();
        registry.register(channel, MockRuntime::live_with_media(Arc::new(DocFetcher)));

        let resolver = SessionResolver::new(
            crate::workspace::temp_base("media-ledger-session"),
            templates,
            Arc::new(registry),
            Permissions::default(),
            access,
        );

        let manager = SessionManager::new(
            engine,
            resolver,
            "main",
            database,
            media.clone(),
            Clock::utc(),
        )
        .with_downloads(downloads.clone());

        (manager, downloads, media)
    }

    #[tokio::test]
    async fn ingest_queues_the_attachment_into_the_media_ledger() {
        let model = ScriptedModel::new(vec![text_events("收到")]);
        let database = Arc::new(Database::in_memory().await.unwrap());
        let (manager, downloads, media) = manager_with_media(model, database.clone()).await;

        let mut event = event_to("webui", "解压一下");
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.parts = vec![Part::Document {
            media: Media::new(
                MediaHandle("stable".to_string()),
                MediaHandle("stable".to_string()),
                Some("application/pdf".to_string()),
            ),
            file_name: Some("a.zip".to_string()),
            caption: None,
        }];

        let (_reply_rx, _sink) = enqueue(&manager, event).await;

        let id = MediaStore::id_for(&MediaHandle("stable".to_string()), Some("application/pdf"));
        let records = downloads
            .wait_ready(std::slice::from_ref(&id), Duration::from_secs(5))
            .await;
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].status, STATUS_READY);

        let path = records[0]
            .path
            .clone()
            .expect("a ready transfer records its path");
        assert_eq!(std::fs::read(&path).unwrap(), b"%PDF-1.4 test");
        assert!(media.contains(&id));
    }

    /// A picture posted to a listed group without @bot opens no turn, but its
    /// bytes still have to land: read_thread / read_trigger show the message to
    /// the model, and a `media://` handle with nothing behind it is exactly the
    /// "the gateway keeps no bytes for it" the QQ channel used to answer with.
    #[tokio::test]
    async fn a_message_dropped_for_want_of_a_trigger_still_fetches_its_attachment() {
        let model = ScriptedModel::new(vec![text_events("should not run")]);
        let database = Arc::new(Database::in_memory().await.unwrap());
        let access = AccessPolicy {
            dm_allow: Vec::new(),
            groups: vec![crate::access::GroupAccess {
                id: "telegram:-100".to_string(),
                deny: Vec::new(),
                unaddressed: Default::default(),
            }],
            ..Default::default()
        };
        let (manager, downloads, media) =
            manager_with_media_in(Channel::Telegram, access, model.clone(), database.clone()).await;

        let mut event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_x"),
            "0".to_string(),
            "",
        );
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.parts = vec![Part::Photo {
            media: Media::new(
                MediaHandle("group-photo".to_string()),
                MediaHandle("group-photo".to_string()),
                Some("image/jpeg".to_string()),
            ),
            caption: None,
        }];

        let (reply, _reply_rx) = oneshot::channel();
        let outcome = manager
            .ingest(event, Arc::new(RecordingSink::default()), reply)
            .await
            .unwrap();

        // No trigger, so no turn...
        assert!(matches!(outcome, IngestOutcome::Ignored { .. }));
        assert_eq!(model.requests().len(), 0);

        // ...but the chat is admitted, so the bytes are fetched anyway.
        let id = MediaStore::id_for(&MediaHandle("group-photo".to_string()), Some("image/jpeg"));
        let records = downloads
            .wait_ready(std::slice::from_ref(&id), Duration::from_secs(5))
            .await;
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].status, STATUS_READY);
        assert!(media.contains(&id));
    }
}
