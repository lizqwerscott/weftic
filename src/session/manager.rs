use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::llm::ChatMessage;
use anyhow::{Result, anyhow};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::warn;

use crate::access::{Admission, ReplyContext};
use crate::agent_engine::AgentEngine;
use crate::channel::{ChannelChatType, DeliveryTarget, SessionKey};
use crate::clock::Clock;
use crate::command;
use crate::context;
use crate::database::Database;
use crate::database::bursts::{BurstAppend, BurstSettings};
use crate::database::events::{AppendOutcome, StoredEvent};
use crate::event::{Event, EventId, EventOrigin, Timestamp};
use crate::identity::ObservedIdentity;
use crate::media::download::{self, DownloadRequest};
use crate::media::{self, ImageInliner, MediaFetcher, MediaStore};
use crate::output::OutputSink;
use crate::projection::{self, InlineMedia, Projected, Roster};
use crate::scope::ScopeChoice;
use crate::session::Session;
use crate::session::history::{SessionTurn, TurnStatus};
use crate::session::inbox::SharedInbox;
use crate::session::resolver::SessionResolver;
use crate::thread::{ChatDescriptor, ChatId};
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
    /// When set, admitted events are owned by the Ticket runtime: the Router
    /// consumes them from `router_pending` and Workers execute Assignments.
    /// The legacy worker/router branches below must not run as well.
    ticket_mode: bool,
    /// The inbound transfer queue behind the media ledger; without it the
    /// manager falls back to the pre-turn blocking fetch.
    downloads: Option<Arc<crate::media::download::MediaDownloads>>,
    /// Names that count as an address when they open a group message.
    bot_names: Vec<String>,
    /// When set, short runs of messages in one conversation/topic are grouped
    /// before routing. `None` keeps the old one-event-at-a-time path.
    burst: Option<BurstSettings>,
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
            ticket_mode: false,
            downloads: None,
            bot_names: Vec::new(),
            burst: None,
        }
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

    /// Group short runs of messages in one conversation/topic before ingest.
    /// The service that seals and flushes them is started separately by main.
    pub fn with_burst(mut self, settings: BurstSettings) -> Self {
        self.burst = Some(settings);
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

    /// Whether this message answers something the bot itself sent.
    ///
    /// QQ inlines a quoted message but never names its author, so
    /// `Envelope::replies_to` cannot see that the quote points at the bot. The
    /// outbound half of `message_refs` is the gateway's own record of what it
    /// sent, keyed by exactly the reference the quote carries.
    async fn quotes_the_bot(&self, event: &Event) -> bool {
        let EventOrigin::Platform(platform) = &event.origin else {
            return false;
        };
        let Some(parent) = platform
            .envelope
            .reply_to
            .as_ref()
            .map(|reply| reply.message_id.as_str())
            .filter(|id| !id.is_empty())
        else {
            return false;
        };
        let conversation_id = crate::ticket::ingest::conversation_id_for(platform);
        match self
            .database
            .lookup_message_ref(&conversation_id, parent)
            .await
        {
            Ok(reference) => reference.is_some_and(|reference| {
                reference.direction == crate::ticket::MessageDirection::Outbound
            }),
            Err(error) => {
                warn!(target: "access", "reading the quoted message failed: {error:#}");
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
        let reply_context = ReplyContext {
            in_thread: self.replies_in_known_thread(&event).await,
            quotes_the_bot: self.quotes_the_bot(&event).await,
        };
        let admission =
            self.resolver
                .admit_with_thread_names(&event, reply_context, &self.bot_names);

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
                    } else {
                        // The library holds stickers it can send, not handles:
                        // the event filed one on its way into the ledger, long
                        // before any bytes existed, and this chat keeps
                        // nothing. Left alone, the row would sit in the webui
                        // with a dead handle, reported as bytes someone
                        // cleaned.
                        self.forget_unbacked_stickers(&stored).await;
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
                let addressed = reply_context.quotes_the_bot
                    || self.resolver.addressed(&stored.event, &self.bot_names);
                if self.ticket_mode {
                    let mut buffered = false;
                    if let Some(settings) = &self.burst {
                        match self
                            .database
                            .append_to_burst(
                                &stored.event,
                                event_id,
                                &scope,
                                addressed,
                                settings,
                                Timestamp::now().as_millis(),
                            )
                            .await
                        {
                            Ok(BurstAppend::Buffered { burst_id }) => {
                                buffered = true;
                                tracing::debug!(target: "ticket_burst", "event {event_id:?} joined {burst_id}");
                            }
                            Ok(BurstAppend::NotBurstable) => {}
                            Err(error) => {
                                warn!(target: "ticket_burst", "burst grouping failed; ingesting event immediately: {error:#}");
                            }
                        }
                    }
                    if !buffered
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
                    if let Ok(source) = self.media.path(id) {
                        copy_into_inbox(&source, &dir.join(name));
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

    /// Fold back the sticker rows a dropped event filed.
    ///
    /// `append_event` files a sticker from the event alone, before anyone has
    /// bytes; a chat the gate does not admit never gets any, so the row would
    /// sit there with a `media://` handle and nothing behind it. A row that
    /// still has bytes stays: the same sticker may have reached an admitted
    /// chat first.
    async fn forget_unbacked_stickers(&self, stored: &StoredEvent) {
        for sticker in crate::database::stickers::stickers_in_event(&stored.event) {
            let filed = match self
                .database
                .sticker_by_key(&sticker.platform, &sticker.key)
                .await
            {
                Ok(filed) => filed,
                Err(error) => {
                    warn!(target: "stickers", "looking up a sticker from a dropped event failed: {error:#}");
                    continue;
                }
            };
            let Some(record) = filed else {
                continue;
            };
            if MediaStore::uri_id(&record.handle).is_ok_and(|id| self.media.contains(id)) {
                continue;
            }
            if let Err(error) = self.database.delete_sticker(record.id).await {
                warn!(target: "stickers", "forgetting a sticker from a dropped event failed: {error:#}");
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

/// Copy a stored attachment into the scope inbox without ever emptying the
/// source.
///
/// The inbox entry is normally a hard link to the very same bytes, so
/// `std::fs::copy` onto it writes the source inode while it reads it: the copy
/// truncates the destination, and the destination is the source. Copying under
/// a staging name and renaming it into place keeps the old bytes visible until
/// the new ones are whole.
fn copy_into_inbox(source: &Path, destination: &Path) {
    if same_file(source, destination) {
        return;
    }
    let Some(parent) = destination.parent() else {
        return;
    };
    if let Err(error) = std::fs::create_dir_all(parent) {
        warn!(target: "media", "creating the inbox failed: {error:#}");
        return;
    }

    let staging = destination.with_extension("inbox-copy");
    if let Err(error) = std::fs::copy(source, &staging) {
        warn!(target: "media", "copying {} into the inbox failed: {error:#}", source.display());
        return;
    }
    if let Err(error) = std::fs::rename(&staging, destination) {
        warn!(target: "media", "moving the inbox copy into place failed: {error:#}");
        let _ = std::fs::remove_file(&staging);
    }
}

/// Whether two paths are the same file, so a copy between them is a no-op.
fn same_file(left: &Path, right: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;

    let (Ok(left), Ok(right)) = (left.metadata(), right.metadata()) else {
        return false;
    };

    left.dev() == right.dev() && left.ino() == right.ino()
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
    let mut notices = crate::jobs::global().subscribe();
    let session_key = session.key().as_str().to_owned();
    let inbox = SharedInbox::new(database.clone(), session_key.clone());
    let mut subscribed = true;
    let mut rx_open = true;

    loop {
        if !rx_open && !subscribed {
            break;
        }
        // A follow-up or a steer may have been queued by another handle while
        // this loop waited for the mpsc channel; run it before blocking again.
        drain_inbox_turns(&engine, &mut session, &inbox, &database).await;
        let input = tokio::select! {
            _ = inbox.notified() => continue,
            maybe = rx.recv(), if rx_open => match maybe {
                Some(input) => input,
                None => {
                    rx_open = false;
                    continue;
                }
            },
            event = notices.recv(), if subscribed => match event {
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

                let turn_result = {
                    let turn = engine.run_turn_with_inbox(
                        &session,
                        message,
                        carrier,
                        Some(source_event_id),
                        &sink,
                        now,
                        Some(&inbox),
                    );
                    tokio::pin!(turn);
                    loop {
                        tokio::select! {
                            result = &mut turn => break result,
                            maybe = rx.recv(), if rx_open => match maybe {
                                Some(SessionInput::Turn {
                                    events,
                                    roster,
                                    reply,
                                    ..
                                }) => {
                                    if let Some((text, id)) =
                                        project_for_steer(&events, &roster, &clock)
                                        && let Err(error) =
                                            inbox.steer(text, Some(id)).await
                                    {
                                        tracing::warn!(
                                            target: "inbox",
                                            "steering into {} failed: {error:#}",
                                            session.key().as_str()
                                        );
                                    }
                                    let _ = reply.send(Ok(()));
                                }
                                Some(SessionInput::Notice { text }) => {
                                    if let Err(error) = inbox.inject(text, None).await {
                                        tracing::warn!(
                                            target: "inbox",
                                            "injecting into {} failed: {error:#}",
                                            session.key().as_str()
                                        );
                                    }
                                }
                                None => rx_open = false,
                            },
                            event = notices.recv(), if subscribed => match event {
                                Ok(event) if event.session_key == session_key => {
                                    if let Err(error) = inbox.inject(event.text, None).await {
                                        tracing::warn!(
                                            target: "inbox",
                                            "injecting a job notice into {} failed: {error:#}",
                                            session.key().as_str()
                                        );
                                    }
                                }
                                Ok(_) => {}
                                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                                    subscribed = false;
                                }
                            }
                        }
                    }
                };

                let outcome = match &turn_result {
                    Ok(turn) => match turn.status() {
                        TurnStatus::Failed(err) => Err(anyhow::Error::new(err.clone())),
                        _ => Ok(()),
                    },
                    Err(error) => Err(anyhow!("{error}")),
                };
                let failed_turn = outcome.is_err();
                match turn_result {
                    Ok(turn) => {
                        persist_turn(&database, &mut session, turn).await;
                        if failed_turn {
                            let _ = inbox.restore().await;
                        } else if let Err(error) = inbox.commit().await {
                            tracing::warn!(
                                target: "inbox",
                                "forgetting delivered messages for {} failed: {error:#}",
                                session.key().as_str()
                            );
                        }
                        let _ = reply.send(outcome);
                    }
                    Err(_) => {
                        let _ = inbox.restore().await;
                        let _ = reply.send(outcome);
                    }
                }
                if !failed_turn {
                    drain_inbox_turns(&engine, &mut session, &inbox, &database).await;
                }
            }
            SessionInput::Notice { text } => {
                let now = Timestamp::now();
                let sink: Arc<dyn OutputSink> = Arc::new(crate::output::NullSink);
                match engine
                    .run_turn_with_inbox(
                        &session,
                        ChatMessage::user(text),
                        None,
                        None,
                        &sink,
                        now,
                        Some(&inbox),
                    )
                    .await
                {
                    Ok(turn) => {
                        let failed = matches!(turn.status(), TurnStatus::Failed(_));
                        persist_turn(&database, &mut session, turn).await;
                        if failed {
                            let _ = inbox.restore().await;
                        } else {
                            if let Err(error) = inbox.commit().await {
                                tracing::warn!(
                                    target: "inbox",
                                    "forgetting delivered messages for {} failed: {error:#}",
                                    session.key().as_str()
                                );
                            }
                            drain_inbox_turns(&engine, &mut session, &inbox, &database).await;
                        }
                    }
                    Err(error) => {
                        let _ = inbox.restore().await;
                        tracing::warn!(
                            target: "jobs",
                            "notice turn for {} failed: {error:#}",
                            session.key().as_str()
                        );
                    }
                }
            }
        }
    }
}

/// Project one inbound batch for steering: no media wait and no preview sink.
/// The live turn is already running; the message joins its next step.
fn project_for_steer(
    events: &[StoredEvent],
    roster: &Roster,
    clock: &Clock,
) -> Option<(String, EventId)> {
    let Projected {
        message,
        source_event_id,
    } = projection::project_with(events, roster, None, clock);
    let source_event_id = source_event_id?;
    let mut text = message.content.texts().join("\n");
    if text.trim().is_empty() {
        // An image-only message has no projected text; keep the media handle so
        // the running turn (or its next step) can still read it.
        text = events
            .iter()
            .map(|stored| projection::event_text(&stored.event))
            .filter(|line| !line.trim().is_empty())
            .collect::<Vec<_>>()
            .join("\n");
    }
    if text.trim().is_empty() {
        return None;
    }
    Some((text, source_event_id))
}

/// Run queued follow-ups and steered messages after a turn. take_one only
/// claims rows that may wake the session, so an injected row stays parked.
async fn drain_inbox_turns(
    engine: &AgentEngine,
    session: &mut Session,
    inbox: &SharedInbox,
    database: &Database,
) {
    loop {
        let message = match inbox.take_one().await {
            Ok(Some(message)) => message,
            Ok(None) => break,
            Err(error) => {
                tracing::warn!(
                    target: "inbox",
                    "taking the next queued message for {} failed: {error:#}",
                    session.key().as_str()
                );
                break;
            }
        };
        let now = Timestamp::now();
        let sink: Arc<dyn OutputSink> = Arc::new(crate::output::NullSink);
        match engine
            .run_turn_with_inbox(session, message, None, None, &sink, now, Some(inbox))
            .await
        {
            Ok(turn) => {
                let failed = matches!(turn.status(), TurnStatus::Failed(_));
                persist_turn(database, session, turn).await;
                if failed {
                    let _ = inbox.restore().await;
                    tracing::warn!(
                        target: "inbox",
                        "a queued turn for {} failed; restoring its messages",
                        session.key().as_str()
                    );
                    break;
                }
                if let Err(error) = inbox.commit().await {
                    tracing::warn!(
                        target: "inbox",
                        "forgetting delivered messages for {} failed: {error:#}",
                        session.key().as_str()
                    );
                }
            }
            Err(error) => {
                let _ = inbox.restore().await;
                tracing::warn!(
                    target: "inbox",
                    "a queued turn for {} failed: {error:#}",
                    session.key().as_str()
                );
                break;
            }
        }
    }
}

/// Record a finished turn on the session, its transcript and its usage table.
async fn persist_turn(database: &Database, session: &mut Session, turn: SessionTurn) {
    let turn_idx = match database.append_turn(session.key(), &turn).await {
        Ok(turn_idx) => turn_idx,
        Err(error) => {
            tracing::error!(
                target: "transcript",
                "persisting a turn for `{}` failed: {error:#}",
                session.key().as_str()
            );
            session.append_turn(turn);
            return;
        }
    };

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

    use crate::llm::{ChatStreamEvent, StopReason, StreamChunk, Usage};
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
        ScriptedReply::Fail(crate::llm::Error::Api(crate::llm::ApiFailure {
            status: Some(status.as_u16()),
            code: None,
            message: "provider said no".to_string(),
        }))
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
        )
        // Traces are what a real deployment reads back, so the flow tests write
        // them too: what the model saw is worth asserting.
        .with_database(database.clone());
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
            "model request failed: api error 400: provider said no"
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
            "model request failed: api error 503: provider said no"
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
            "model request failed: api error 503: provider said no"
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
                crate::llm::Error::Api(crate::llm::ApiFailure {
                    status: Some(StatusCode::BAD_GATEWAY.as_u16()),
                    code: None,
                    message: "Bad Gateway".to_string(),
                }),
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
    async fn a_group_reply_to_the_bot_passes_the_gate_without_an_author() {
        // QQ never names the author of a quoted message and sends no bot ref,
        // so this reply looks like an unaddressed side message. It answered
        // something the bot sent, which is an address.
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
        database
            .save_message_ref(
                &MessageRef::new(
                    &conversation.id,
                    "REFIDX_bot",
                    MessageDirection::Outbound,
                    3,
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let mut event = telegram_group("-100", "member_alice", "这个换B站的 我去看看");
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("expected a platform event");
        };
        platform.envelope.reply_to = Some(crate::event::ReplyRef {
            message_id: "REFIDX_bot".to_string(),
            sender: ActorRef::new(""),
            sender_name: String::new(),
            sender_platform_id: String::new(),
            snippet: None,
        });

        let (reply, _reply_rx) = oneshot::channel();
        let outcome = manager
            .ingest(event, Arc::new(RecordingSink::default()), reply)
            .await
            .unwrap();
        assert!(
            matches!(outcome, IngestOutcome::Dispatched { .. }),
            "a reply to the bot must not be denied: {outcome:?}"
        );
        let trigger = database
            .load_trigger("trig:1")
            .await
            .unwrap()
            .expect("the reply creates a Trigger");
        assert_eq!(trigger.kind, TriggerKind::Work);
        assert!(
            trigger.addressed,
            "answering the bot is an address even when the author is hidden"
        );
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
            form: crate::event::MediaForm::Still,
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

    /// The request carries the picture itself; the trace keeps only its
    /// handle. A trace that copies the bytes is what grew the production
    /// database to gigabytes, so the picture must never be recorded.
    #[tokio::test]
    async fn a_photo_rides_the_request_as_bytes_while_the_trace_keeps_its_handle() {
        use base64::Engine as _;
        use base64::engine::general_purpose::STANDARD as BASE64;

        const JPEG: &[u8] = &[
            0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 0x4A, 0x46, 0x49, 0x46, 0x00, 0x01, 0xFF, 0xD9,
        ];
        let model = ScriptedModel::with_vision(vec![text_events("ok")], true);
        let manager = session_manager(model.clone()).await;

        let stable = MediaHandle("stable".to_string());
        let uri = MediaStore::uri(&stable, Some("image/jpeg"));
        let id = MediaStore::id_for(&stable, Some("image/jpeg"));
        manager.media.save(&id, JPEG).unwrap();

        let mut event = event("look");
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.parts = vec![Part::Photo {
            form: crate::event::MediaForm::Still,
            media: Media::new(
                MediaHandle("file".to_string()),
                stable,
                Some("image/jpeg".to_string()),
            ),
            caption: None,
        }];
        let key = session_key_for(&event, "main").unwrap();

        let (reply, _) = enqueue(&manager, event).await;
        assert!(reply.await.unwrap().is_ok());

        let requests = model.requests();
        let sent: Vec<_> = requests[0]
            .messages
            .iter()
            .flat_map(|message| message.content.parts())
            .filter_map(|part| part.as_binary())
            .collect();
        assert_eq!(
            sent.len(),
            1,
            "the model must receive exactly the one picture built from the handle"
        );
        assert_eq!(
            sent[0].clone().into_url(),
            format!("data:image/jpeg;base64,{}", BASE64.encode(JPEG)),
            "the request carries the bytes"
        );

        let trace = manager
            .database
            .turn_trace(&key, 0)
            .await
            .unwrap()
            .expect("the turn must leave a trace");
        let stored = serde_json::to_string(&trace.assembled).unwrap();
        assert!(
            !stored.contains(BASE64.encode(JPEG).as_str()),
            "the trace copied the picture bytes ({} chars of JSON)",
            stored.len()
        );
        let traced = trace
            .assembled
            .iter()
            .flat_map(|message| message.content.parts())
            .find_map(|part| part.as_binary())
            .expect("the trace keeps the picture as a handle");
        assert_eq!(traced.media_uri(), Some(uri.as_str()));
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
            form: crate::event::MediaForm::Still,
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

    /// A sticker from a chat the gate does not admit has no bytes and never
    /// will; filing it leaves a library row the webui reports as bytes someone
    /// cleaned.
    #[tokio::test]
    async fn a_sticker_from_an_unadmitted_chat_never_reaches_the_library() {
        let model = ScriptedModel::new(vec![text_events("should not run")]);
        let database = Arc::new(Database::in_memory().await.unwrap());
        let (manager, _downloads, _media) = manager_with_media_in(
            Channel::Telegram,
            AccessPolicy::default(),
            model,
            database.clone(),
        )
        .await;

        let mut event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-999"),
            ActorRef::new("member_x"),
            "0".to_string(),
            "",
        );
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.parts = vec![Part::Sticker {
            media: Media::new(
                MediaHandle("sticker-file".to_string()),
                MediaHandle("sticker-unique".to_string()),
                Some("application/x-tgsticker".to_string()),
            ),
            form: crate::event::MediaForm::Still,
            origin: crate::event::StickerOrigin::Set,
            label: None,
            emoji: Some("😅".to_string()),
        }];

        let (reply, _reply_rx) = oneshot::channel();
        let outcome = manager
            .ingest(event, Arc::new(RecordingSink::default()), reply)
            .await
            .unwrap();

        assert!(matches!(outcome, IngestOutcome::Ignored { .. }));
        assert_eq!(
            database
                .sticker_by_key("telegram", "sticker-unique")
                .await
                .unwrap(),
            None,
            "a sticker with no bytes behind its handle must not stay in the library"
        );
    }

    /// The inbox entry is normally a hard link to the store file, and
    /// `std::fs::copy` opens its destination for writing: a second copy of the
    /// same attachment used to truncate the picture to nothing on both sides.
    #[test]
    fn an_inbox_copy_never_empties_the_bytes_it_copies() {
        let root = crate::workspace::temp_base("inbox-copy");
        let inbox = root.join("inbox").join("38");
        std::fs::create_dir_all(&inbox).unwrap();

        let source = root.join("photo.jpg");
        std::fs::write(&source, b"picture bytes").unwrap();
        let destination = inbox.join("photo.jpg");
        std::fs::hard_link(&source, &destination).unwrap();

        copy_into_inbox(&source, &destination);

        assert_eq!(std::fs::read(&source).unwrap(), b"picture bytes");
        assert_eq!(std::fs::read(&destination).unwrap(), b"picture bytes");

        // A destination with bytes of its own is replaced whole, not truncated
        // in place either.
        std::fs::remove_file(&destination).unwrap();
        std::fs::write(&destination, b"stale").unwrap();

        copy_into_inbox(&source, &destination);

        assert_eq!(std::fs::read(&source).unwrap(), b"picture bytes");
        assert_eq!(std::fs::read(&destination).unwrap(), b"picture bytes");
        assert!(!inbox.join("photo.inbox-copy").exists());
    }
}
