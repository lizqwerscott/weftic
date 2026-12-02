//! Task workers: the router's hands, never its mouth.
//!
//! A task worker is dispatched for one job, runs with file/exec tools plus
//! `report`, and returns a report to the router. It has no message tool, no
//! character, and no access to the thread's history beyond its brief.

use std::{
    collections::{HashMap, VecDeque},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use crate::llm::ChatMessage;
use anyhow::{Result, anyhow, bail};
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::agent_engine::AgentEngine;
use crate::channel::SessionKey;
use crate::channel::capabilities::{ChannelCapabilities, ReplyMode, StreamMode};
use crate::clock::Clock;
use crate::database::Database;
use crate::database::workers::WorkerRecord;
use crate::event::{
    Delivery, Event, EventId, EventOrigin, InternalScope, PlatformEvent, RuntimeEvent, RuntimeKind,
    Timestamp,
};
use crate::output::{NullSink, OutputSink};
use crate::permissions::{Mode, Role, ToolGroup};
use crate::router::{RouterHandle, RouterRegistry, UnresolvedBatch};
#[cfg(test)]
use crate::session::history::SessionTurn;
use crate::session::{ChannelBinding, Session, SessionSpec};
use crate::thread::ThreadId;
use crate::workspace::{Room, WorkspaceResolver};

/// What a resumed task woke into: where it lives now and how much history it
/// already has.
pub struct ResumedTask {
    pub id: String,
    pub thread: String,
    pub turns: usize,
}

/// Spawns, runs, and collects task workers. One instance is shared by the
/// dispatch/report tools and the router.
pub struct WorkerManager {
    database: Arc<Database>,
    base: PathBuf,
    template: String,
    max_workers: usize,
    max_workers_per_scope: usize,
    max_scheduled_workers: usize,
    max_scheduled_workers_per_scope: usize,
    clock: Clock,
    seq: AtomicU64,
    engine: std::sync::OnceLock<Arc<AgentEngine>>,
    router: std::sync::OnceLock<Arc<RouterRegistry>>,
    /// Live worker inboxes: the fast path enqueues thread events here.
    inboxes: Mutex<HashMap<String, mpsc::Sender<WorkerInput>>>,
    /// The queue a running turn reads at each step boundary. A message that
    /// arrives mid-turn is steered here instead of waiting for the turn to end.
    /// Workers whose turn is running right now: that is what decides whether a
    /// delivery is steered into the running turn or starts the next one.
    busy: Mutex<std::collections::HashSet<String>>,
    /// How long a worker waits for a follow-up before it stops.
    idle_timeout: Duration,
    /// How long a thread has to stay quiet before the events a worker still
    /// owns count as unanswered.
    settle: Duration,
    /// How many threads one chat may run at once. Each thread is a worker of
    /// its own, so this is the per-chat share of the worker pool.
    max_threads_per_chat: usize,
    /// How long a worker keeps collecting messages before starting a turn. A
    /// burst of group messages becomes one turn instead of one turn each.
    batch_window: Duration,
    /// The most messages one turn may merge.
    max_batch: usize,
    /// Turns one worker may start per `turn_window`; 0 disables the limit.
    max_turns_per_min: usize,
    /// The window the turn limit is measured over.
    turn_window: Duration,
}

/// The result of one settle window: an event that arrived inside it, a snapshot
/// of what was owned when the window closed, or no ownership at all (so there
/// is nothing to settle).
enum QuietWait {
    Input(WorkerInput),
    Quiet(Vec<EventId>),
    NoOwned,
}

/// What a worker's session may do. A worker is the session that actually does
/// the looking-up, so it gets the web tools; the router keeps the decision and
/// never sees them.
pub(crate) const WORKER_TOOL_GROUPS: &[ToolGroup] = &[
    ToolGroup::File,
    ToolGroup::Exec,
    ToolGroup::Schedule,
    ToolGroup::Report,
    ToolGroup::Media,
    ToolGroup::Draw,
    ToolGroup::Skill,
    ToolGroup::Web,
    ToolGroup::Diagnostics,
];

/// How often one worker may tell the router it is still making progress.
/// Progress is a convenience, not a right: without a host-side cap a model that
/// likes narrating would wake the router every step.
pub(crate) const PROGRESS_INTERVAL_MS: i64 = 120_000;

/// Everything needed to start one thread worker: the thread it lives on, the
/// first message the model sees, who rooted the thread, and what to call it.
/// Which budget a task worker is counted against. Interactive workers answer
/// people; scheduled ones carry out cron jobs, and each pool has its own cap
/// so a noisy cron cannot starve somebody who is waiting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerOrigin {
    Interactive,
    Scheduled,
}

impl WorkerOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            WorkerOrigin::Interactive => "interactive",
            WorkerOrigin::Scheduled => "scheduled",
        }
    }

    pub fn from_label(raw: &str) -> WorkerOrigin {
        match raw {
            "scheduled" => WorkerOrigin::Scheduled,
            _ => WorkerOrigin::Interactive,
        }
    }
}

pub struct TaskStart {
    pub thread: ThreadId,
    /// Where the thread sends its words; a task thread is not derived from
    /// any event, so the target travels with the dispatch.
    pub target: crate::channel::DeliveryTarget,
    pub first_message: String,
    pub brief: String,
    pub name: String,
    pub trigger: EventId,
    pub owner_sender: String,
    pub workspace: Option<String>,
    pub origin: WorkerOrigin,
}

/// The knobs a worker pool is built with: where its prompt lives, how many
/// workers it may run, and the two timeouts that decide when a worker sleeps
/// and when the events it never answered go back to the router.
#[derive(Debug, Clone)]
pub struct WorkerSettings {
    pub template: String,
    pub max_workers: usize,
    pub max_workers_per_scope: usize,
    pub max_scheduled_workers: usize,
    pub max_scheduled_workers_per_scope: usize,
    pub idle_timeout: Duration,
    pub settle: Duration,
    pub max_threads_per_chat: usize,
    pub batch_window: Duration,
    pub max_batch: usize,
    pub max_turns_per_min: usize,
    pub turn_window: Duration,
}

impl From<&crate::config::worker::WorkerConfig> for WorkerSettings {
    fn from(config: &crate::config::worker::WorkerConfig) -> Self {
        Self {
            template: config.template.clone(),
            max_workers: config.max_task_workers,
            max_workers_per_scope: config.max_task_workers_per_scope,
            max_scheduled_workers: config.max_scheduled_workers,
            max_scheduled_workers_per_scope: config.max_scheduled_workers_per_scope,
            idle_timeout: Duration::from_secs(config.idle_timeout_secs),
            settle: Duration::from_millis(config.settle_ms),
            max_threads_per_chat: config.max_threads_per_chat,
            batch_window: Duration::from_millis(config.batch_window_ms),
            max_batch: config.max_batch,
            max_turns_per_min: config.max_turns_per_min,
            turn_window: Duration::from_secs(config.turn_window_secs),
        }
    }
}

impl WorkerManager {
    pub fn new(
        database: Arc<Database>,
        base: PathBuf,
        settings: WorkerSettings,
        clock: Clock,
    ) -> Arc<Self> {
        let WorkerSettings {
            template,
            max_workers,
            max_workers_per_scope,
            max_scheduled_workers,
            max_scheduled_workers_per_scope,
            idle_timeout,
            settle,
            max_threads_per_chat,
            batch_window,
            max_batch,
            max_turns_per_min,
            turn_window,
        } = settings;
        Arc::new(Self {
            database,
            base,
            template,
            max_workers,
            max_workers_per_scope,
            max_scheduled_workers,
            max_scheduled_workers_per_scope,
            clock,
            seq: AtomicU64::new(0),
            engine: std::sync::OnceLock::new(),
            router: std::sync::OnceLock::new(),
            inboxes: Mutex::new(HashMap::new()),
            busy: Mutex::new(std::collections::HashSet::new()),
            idle_timeout,
            settle,
            max_threads_per_chat,
            batch_window,
            max_batch,
            max_turns_per_min,
            turn_window,
        })
    }

    /// Wire the engine the workers run on. Called once, right after the engine
    /// is built (the engine itself owns the dispatch/report tools).
    pub fn attach_engine(&self, engine: Arc<AgentEngine>) -> Result<()> {
        self.engine
            .set(engine)
            .map_err(|_| anyhow!("worker engine is already attached"))
    }

    /// Wire the routers that reports wake up. Called once, after the registry
    /// is built; each report goes to the router of its own scope.
    pub fn attach_router(&self, router: Arc<RouterRegistry>) -> Result<()> {
        self.router
            .set(router)
            .map_err(|_| anyhow!("worker router is already attached"))
    }

    /// The live name of a thread's scope: the chat's recorded scope with the
    /// operator's merges folded in. A thread nobody observed yet falls back to
    /// the owner scope, exactly like a runtime event does.
    pub async fn scope_of(&self, thread: &ThreadId) -> Result<String> {
        let chat = crate::thread::ChatId::from_thread(thread);
        let Some(record) = self.database.chat_scope(chat.as_str()).await? else {
            return Ok(crate::scope::OWNER_SCOPE.to_string());
        };

        self.database.resolve_scope(&record.scope).await
    }

    /// The router that owns a thread's scope. A report is always about one
    /// thread, so it always wakes exactly one router.
    async fn router_for(&self, thread: &ThreadId) -> Option<RouterHandle> {
        let registry = self.router.get()?;
        match self.scope_of(thread).await {
            Ok(scope) => Some(registry.handle(&scope)),
            Err(error) => {
                warn!(target: "worker", "reading the scope of {thread} failed: {error:#}");
                Some(registry.handle(crate::scope::OWNER_SCOPE))
            }
        }
    }

    /// Subscribe a worker to a thread. A worker may follow several threads, but
    /// only ones inside its own scope: its history must never span two
    /// audiences.
    pub async fn subscribe(&self, worker_id: &str, thread: &ThreadId) -> Result<()> {
        let worker = self
            .database
            .worker(worker_id)
            .await?
            .ok_or_else(|| anyhow!("worker {worker_id} does not exist"))?;
        let home = ThreadId::from(worker.thread_id.clone());
        let home_scope = self.scope_of(&home).await?;
        let thread_scope = self.scope_of(thread).await?;
        if home_scope != thread_scope {
            bail!(
                "worker {worker_id} cannot follow {thread}: that thread is in scope {thread_scope}, not {home_scope}"
            );
        }

        self.database.subscribe(thread, worker_id, "task").await
    }

    /// Dispatch a task worker, reusing a live worker that already runs the
    /// same brief on this thread. Returns `(id, reused)`.
    pub async fn dispatch_task(
        self: &Arc<Self>,
        thread: ThreadId,
        trigger: EventId,
        note: String,
        name: String,
        workspace: Option<String>,
    ) -> Result<(String, bool)> {
        let note = note.trim().to_string();
        if let Some(workspace) = &workspace {
            let scope = self.scope_of(&thread).await?;
            WorkspaceResolver::new(self.base.clone(), self.database.clone())
                .for_workspace(&scope, workspace, Room::Worker("selection".to_owned()))
                .await?;
        }
        // One chat runs several threads at once (one worker each); what it may
        // not do is spend two workers on the same message, or run more threads
        // than its share of the pool.
        let chat = thread.chat();
        if let Some(existing) = self
            .database
            .live_worker_for_trigger_in_chat(&chat, trigger.0 as i64)
            .await?
        {
            return Ok((existing, true));
        }
        let live = self.database.live_workers_in_chat(&chat).await?;
        if live.len() >= self.max_threads_per_chat {
            let running = live
                .iter()
                .map(|worker| worker.id.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            bail!(
                "chat {chat} already runs {} threads ({running}) and worker.max_threads_per_chat is {}; close or hand back one of them before dispatching another",
                live.len(),
                self.max_threads_per_chat
            );
        }
        let stored = self
            .database
            .get_event(trigger)
            .await?
            .ok_or_else(|| anyhow!("no message #{} to dispatch", trigger.0))?;
        if crate::thread::thread_of(&stored.event).as_ref() != Some(&thread) {
            bail!("message #{} is not on thread {thread}", trigger.0);
        }
        let EventOrigin::Platform(platform) = &stored.event.origin else {
            bail!("message #{} is not a platform message", trigger.0);
        };
        // A task is its own thread: the message that rooted it is the anchor,
        // so everything the chat says under it belongs to this worker and not
        // to the neighbour task running in the same group.
        let task = ThreadId::for_root(&platform.target, trigger);
        let sender = platform.envelope.sender.clone();
        let names = self
            .database
            .current_names(std::slice::from_ref(&sender))
            .await?;
        let who = names
            .get(&sender)
            .map(String::as_str)
            .or(platform.envelope.sender_name.as_deref());
        // The same renderer the projection uses: a forwarded file keeps its
        // `media://` handle in the brief instead of collapsing to a file name.
        let source = source_block(
            trigger.0,
            platform,
            &crate::projection::event_body(&stored.event),
            who,
            &self.clock,
        );
        let first = if note.is_empty() {
            source
        } else {
            format!("{source}\n\n## 路由注记\n{note}")
        };
        let id = self
            .spawn_task(TaskStart {
                thread: task,
                target: platform.target.clone(),
                first_message: first,
                brief: note,
                name,
                trigger,
                owner_sender: sender.as_str().to_owned(),
                workspace,
                origin: WorkerOrigin::Interactive,
            })
            .await?;
        Ok((id, false))
    }

    /// The next free worker id. The counter is per process while the rows are
    /// persisted, so a restart seeds it from the database first: a fresh pool
    /// over a database that already holds `w1` hands out `w2`, not a second
    /// `w1` that would fail the unique `session_key`.
    async fn next_worker_id(&self) -> Result<String> {
        let floor = self.database.worker_seq_floor().await?;
        self.seq.fetch_max(floor, Ordering::Relaxed);
        let n = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        Ok(format!("w{n}"))
    }

    /// Both worker caps in one place: the scope's own budget first (the
    /// actionable one), then the global ceiling.
    async fn check_capacity(&self, scope: &str, origin: WorkerOrigin) -> Result<()> {
        let (per_scope, global, per_scope_key, global_key) = match origin {
            WorkerOrigin::Interactive => (
                self.max_workers_per_scope,
                self.max_workers,
                "worker.max_task_workers_per_scope",
                "worker.max_task_workers",
            ),
            WorkerOrigin::Scheduled => (
                self.max_scheduled_workers_per_scope,
                self.max_scheduled_workers,
                "worker.max_scheduled_workers_per_scope",
                "worker.max_scheduled_workers",
            ),
        };
        let in_scope = self
            .database
            .running_task_count_in_scope_for(scope, origin.as_str())
            .await?;
        if in_scope >= per_scope {
            bail!(
                "this scope already runs {in_scope} {} task workers ({per_scope_key} is {per_scope}); close or hand back one, or raise the cap",
                origin.as_str()
            );
        }
        let running = self
            .database
            .running_task_count_for(origin.as_str())
            .await?;
        if running >= global {
            bail!(
                "too many running {} task workers ({running} of {global}, {global_key})",
                origin.as_str()
            );
        }
        Ok(())
    }

    pub async fn spawn_task(self: &Arc<Self>, start: TaskStart) -> Result<String> {
        let TaskStart {
            thread,
            target,
            first_message,
            brief,
            name,
            trigger,
            owner_sender,
            workspace,
            origin,
        } = start;
        if first_message.trim().is_empty() {
            bail!("a task worker needs a message");
        }
        let scope = self.scope_of(&thread).await?;
        self.check_capacity(&scope, origin).await?;
        // A task thread is derived from its root message, so no event ever
        // recorded it: write the row the delivery path looks up.
        self.database.ensure_thread_for(&thread, &target).await?;
        let engine = self
            .engine
            .get()
            .cloned()
            .ok_or_else(|| anyhow!("worker engine is not attached"))?;

        let id = self.next_worker_id().await?;
        let session_key = format!("agent:main:worker:{id}");
        let now = Timestamp::from_millis(self.clock.now().unix_timestamp() * 1000);
        // Register the inbox before the row becomes visible: `deliver` looks the
        // worker up in the database, and a row without an inbox would silently
        // drop the event for that worker.
        let (tx, rx) = mpsc::channel::<WorkerInput>(32);
        self.inboxes.lock().unwrap().insert(id.clone(), tx);
        let queue =
            crate::session::inbox::SharedInbox::new(self.database.clone(), session_key.clone());
        if let Err(error) = self
            .database
            .create_worker(&WorkerRecord {
                finished_at: None,
                id: id.clone(),
                kind: "task".to_string(),
                thread_id: thread.as_str().to_string(),
                session_key: session_key.clone(),
                role: "ops".to_string(),
                status: "running".to_string(),
                brief: brief.clone(),
                name: short_name(&name, &brief),
                trigger_event_id: Some(trigger.0 as i64),
                scope: scope.clone(),
                last_active_at: now.as_millis(),
                closed_at: None,
                resume_count: 0,
                close_reason: String::new(),
                origin: origin.as_str().to_owned(),
                owner_sender,
                created_at: now.as_millis(),
            })
            .await
        {
            self.drop_inbox(&id);
            return Err(error);
        }
        if let Err(error) = self.subscribe(&id, &thread).await {
            self.drop_inbox(&id);
            return Err(error);
        }

        let me = Arc::clone(self);
        let worker_id = id.clone();
        tokio::spawn(async move {
            me.run_worker(
                engine,
                worker_id,
                thread,
                scope,
                workspace,
                first_message,
                rx,
                queue,
            )
            .await;
        });

        Ok(id)
    }

    /// A test inbox that records what the fast path broadcasts, without a
    /// worker turn or a second model script.
    #[cfg(test)]
    pub(crate) fn probe_inbox(&self, id: &str) -> mpsc::Receiver<WorkerInput> {
        let (tx, rx) = mpsc::channel(8);
        self.inboxes.lock().unwrap().insert(id.to_string(), tx);
        rx
    }

    fn now(&self) -> Timestamp {
        Timestamp::from_millis(self.clock.now().unix_timestamp() * 1000)
    }

    /// The fast path: deliver one event to the one worker that owns it.
    /// Returns false when nothing could be enqueued, so the caller falls back
    /// to the router queue.
    ///
    /// Delivery is addressed: a chat can run several topics, and a message
    /// belongs to exactly one of them (`crate::thread_owner::owner` decides). Handing
    /// the same text to every live worker would make two topics answer it.
    ///
    /// `classifiable` is true for a message a person typed: it enters the
    /// ownership ledger, so the event cannot be silently dropped even if the
    /// worker never answers it. Stickers, bot posts and service events are
    /// delivered for context but never become something a worker owes an exit.
    pub async fn deliver(
        &self,
        thread: &ThreadId,
        text: String,
        event_id: EventId,
        classifiable: bool,
    ) -> usize {
        let subscribers = match self.database.live_subscribers(thread).await {
            Ok(subscribers) => subscribers,
            Err(error) => {
                warn!(target: "worker", "reading the subscribers of {thread} failed: {error:#}");
                return 0;
            }
        };
        let mut delivered = 0;
        for worker_id in subscribers {
            if !self.push(&worker_id, &text).await {
                continue;
            }
            delivered += 1;
            self.mark_delivered(&worker_id, thread, event_id, classifiable)
                .await;
        }
        delivered
    }

    /// Deliver to one named worker, for callers that already know the owner
    /// (`attach` names the thread it belongs to).
    pub async fn deliver_to(
        &self,
        worker_id: &str,
        thread: &ThreadId,
        text: String,
        event_id: EventId,
        classifiable: bool,
    ) -> bool {
        if !self.push(worker_id, &text).await {
            return false;
        }
        self.mark_delivered(worker_id, thread, event_id, classifiable)
            .await;
        true
    }

    /// Hand one input to a worker: steered into the running turn when there is
    /// one, otherwise queued as that worker's next turn. False when the worker
    /// is gone (or its wake channel is full).
    async fn push(&self, worker_id: &str, text: &str) -> bool {
        if self.busy.lock().unwrap().contains(worker_id) {
            let Ok(Some(record)) = self.database.worker(worker_id).await else {
                return false;
            };
            let queue =
                crate::session::inbox::SharedInbox::new(self.database.clone(), record.session_key);
            return queue
                .steer(text.to_string(), None)
                .await
                .unwrap_or_else(|error| {
                    warn!(target: "worker", "steering into {worker_id} failed: {error:#}");
                    false
                });
        }
        let Some(inbox) = self.inboxes.lock().unwrap().get(worker_id).cloned() else {
            return false;
        };
        inbox
            .try_send(WorkerInput {
                text: text.to_string(),
            })
            .is_ok()
    }

    /// Drop every runtime handle for a worker that is going away: the wake
    /// channel and the busy flag. Its queued messages live in the database and
    /// are cleared by the turn loop that knows the session key.
    fn drop_inbox(&self, id: &str) {
        self.inboxes.lock().unwrap().remove(id);
        self.busy.lock().unwrap().remove(id);
    }

    /// The bookkeeping after a successful delivery: the event lands in this
    /// worker's ledger and the worker is running again.
    async fn mark_delivered(
        &self,
        worker_id: &str,
        thread: &ThreadId,
        event_id: EventId,
        classifiable: bool,
    ) {
        let now = self.now();
        if classifiable
            && let Err(error) = self
                .database
                .record_worker_event(worker_id, thread, event_id, now)
                .await
        {
            warn!(
                target: "worker",
                "recording event m{} for worker {worker_id} failed: {error:#}",
                event_id.0
            );
        }
        if let Err(error) = self.database.set_worker_status(worker_id, "running").await {
            warn!(target: "worker", "marking worker {worker_id} running failed: {error:#}");
        }
    }

    /// A worker rules that these events are not its own. The subscription
    /// stays; each event goes back to the router as a normal event, with the
    /// worker's reason attached, so the router can answer or dispatch it.
    pub async fn decline(
        &self,
        session_key: &SessionKey,
        event_ids: &[u64],
        reason: &str,
    ) -> Result<String> {
        let worker = self
            .database
            .worker_by_session(session_key)
            .await?
            .ok_or_else(|| anyhow!("session `{session_key}` is not a worker"))?;
        let reason = reason.trim();
        let ids = event_ids.iter().map(|id| EventId(*id)).collect::<Vec<_>>();
        let declined = self
            .database
            .settle_worker_events(&worker.id, &ids, "declined", Some(reason), self.now())
            .await?;
        if declined.is_empty() {
            bail!("none of those events are yours to decline");
        }
        let thread = ThreadId::from(worker.thread_id.clone());
        let router = self.router_for(&thread).await;
        let note = if reason.is_empty() {
            format!("分身 {} 说这些事件不属于它的任务", worker.id)
        } else {
            format!("分身 {} 说这些事件不属于它的任务：{reason}", worker.id)
        };
        let mut handed = Vec::new();
        for id in &declined {
            let holders = self
                .database
                .event_owners_elsewhere(*id, &worker.id)
                .await
                .unwrap_or_default();
            if !holders.is_empty() {
                // The event stays off the router's plate: another live worker
                // still owes the user an answer for it, and two answers to one
                // message is exactly what the ledger is here to stop.
                handed.push(format!(
                    "m{} (left to {}, which still owns it)",
                    id.0,
                    holders.join(", ")
                ));
                continue;
            }
            match self.database.get_event(*id).await {
                Ok(Some(stored)) => {
                    if let Some(router) = &router
                        && let Err(error) =
                            router.submit_with_note(stored, Some(note.clone())).await
                    {
                        warn!(target: "worker", "handing declined event m{} back failed: {error:#}", id.0);
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    warn!(target: "worker", "loading declined event m{} failed: {error:#}", id.0);
                }
            }
            handed.push(format!("m{}", id.0));
        }
        Ok(handed.join(", "))
    }

    /// The settle window: a worker's leftover ownership only becomes a miss
    /// once its thread stays quiet for \`settle\`. An event that arrives inside
    /// the window is the worker's next turn, so nothing is settled and that
    /// event is returned instead.
    async fn wait_for_quiet(
        &self,
        id: &str,
        rx: &mut mpsc::Receiver<WorkerInput>,
        jobs: &mut tokio::sync::broadcast::Receiver<crate::jobs::JobEvent>,
        worker_session: &str,
    ) -> QuietWait {
        let owned = match self.database.owned_worker_events(id).await {
            Ok(owned) => owned,
            Err(error) => {
                warn!(target: "worker", "reading what worker {id} owns failed: {error:#}");
                return QuietWait::NoOwned;
            }
        };
        if owned.is_empty() {
            return QuietWait::NoOwned;
        }

        let window = tokio::time::sleep(self.settle);
        tokio::pin!(window);
        loop {
            tokio::select! {
                maybe = rx.recv() => match maybe {
                    Some(input) => return QuietWait::Input(input),
                    None => return QuietWait::Quiet(owned),
                },
                event = jobs.recv() => match event {
                    Ok(event) if event.session_key == worker_session => {
                        return QuietWait::Input(WorkerInput { text: event.text });
                    }
                    Ok(_) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => return QuietWait::Quiet(owned),
                },
                _ = &mut window => return QuietWait::Quiet(owned),
            }
        }
    }

    /// Merge everything that arrives inside the batch window into one turn.
    /// The window is measured once, from the message that woke the worker: a
    /// group that sends five lines in a second gets one answer, not five turns
    /// that each re-read the same history.
    async fn coalesce(
        &self,
        first: WorkerInput,
        rx: &mut mpsc::Receiver<WorkerInput>,
        jobs: &mut tokio::sync::broadcast::Receiver<crate::jobs::JobEvent>,
        worker_session: &str,
    ) -> WorkerInput {
        let mut text = first.text;
        if self.batch_window.is_zero() {
            return WorkerInput { text };
        }
        let mut taken = 1;
        while taken < self.max_batch {
            let more = tokio::time::timeout(self.batch_window, async {
                loop {
                    tokio::select! {
                        maybe = rx.recv() => return maybe.map(|input| input.text),
                        event = jobs.recv() => match event {
                            Ok(event) if event.session_key == worker_session => {
                                return Some(event.text);
                            }
                            Ok(_) => continue,
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(_) => return None,
                        },
                    }
                }
            })
            .await;
            match more {
                Ok(Some(more)) => {
                    if !more.trim().is_empty() {
                        text.push_str("\n\n");
                        text.push_str(more.trim());
                        taken += 1;
                    }
                }
                Ok(None) | Err(_) => break,
            }
        }
        WorkerInput { text }
    }

    /// Keep one worker from starting turns faster than its share. The message
    /// that would exceed the limit waits for the oldest turn to age out, and
    /// everything that arrives meanwhile is merged into that later turn by
    /// `coalesce` — a limit on turns, never on messages.
    async fn pace(&self, spent: &mut VecDeque<Instant>) {
        if self.max_turns_per_min == 0 {
            return;
        }
        spent.retain(|at| at.elapsed() < self.turn_window);
        while spent.len() >= self.max_turns_per_min {
            let Some(oldest) = spent.front() else {
                break;
            };
            let wait = self.turn_window.saturating_sub(oldest.elapsed());
            if wait.is_zero() {
                break;
            }
            tokio::time::sleep(wait).await;
            spent.retain(|at| at.elapsed() < self.turn_window);
        }
        spent.push_back(Instant::now());
    }

    /// The wait-point sweep. Whatever the worker still owns after its turn is
    /// handed back to the router: a worker that read a message and said
    /// nothing can no longer swallow it. Its last words, read from the stored
    /// transcript, tell the router whether the silence was an answer or an
    /// oversight; deriving them here avoids a stale in-loop copy when another
    /// turn has advanced the same worker's history.
    pub(crate) async fn settle_turn(&self, id: &str, thread: &ThreadId) {
        let events = match self.database.owned_worker_events(id).await {
            Ok(events) => events,
            Err(error) => {
                warn!(target: "worker", "reading worker {id} owned events failed: {error:#}");
                return;
            }
        };
        self.settle_events(id, thread, &events).await;
    }

    /// Hand back exactly the events observed at the wait point. Events that
    /// arrive after that observation belong to the worker's next turn, not to
    /// this sweep, even if a settle races their delivery.
    async fn settle_events(&self, id: &str, thread: &ThreadId, events: &[EventId]) {
        if events.is_empty() {
            return;
        }
        let excerpt = self.last_words(id).await;
        let mut stored = Vec::new();
        for event in events {
            match self.database.get_event(*event).await {
                Ok(Some(stored_event)) => stored.push(stored_event),
                Ok(None) => {}
                Err(error) => {
                    warn!(target: "worker", "loading event m{} for settle failed: {error:#}", event.0);
                }
            }
        }
        let unresolved = UnresolvedBatch {
            worker_id: id.to_owned(),
            thread: thread.as_str().to_owned(),
            events: stored,
            excerpt: excerpt.trim().chars().take(400).collect(),
            retried: false,
        };
        let Some(router) = self.router_for(thread).await else {
            warn!(target: "worker", "worker {id} left events unsettled and no router is attached");
            return;
        };
        if let Err(error) = router.submit_unresolved(unresolved).await {
            warn!(target: "worker", "handing worker {id} events back failed: {error:#}");
            return;
        }
        // The ledger moves only after the router has the batch: settling first
        // would let a dying channel leave events looking handled while nobody
        // ever saw them. Left owned, the next wait point hands them over again.
        if let Err(error) = self
            .database
            .settle_worker_events(
                id,
                events,
                "missed",
                Some("turn ended without an exit"),
                self.now(),
            )
            .await
        {
            warn!(target: "worker", "settling worker {id} events failed: {error:#}");
        }
    }

    /// The worker's most recent assistant line, if the transcript has one.
    async fn last_words(&self, id: &str) -> String {
        let key = SessionKey::from(format!("agent:main:worker:{id}"));
        let history = match self.database.load_history(&key).await {
            Ok(history) => history,
            Err(error) => {
                warn!(target: "worker", "loading worker {id} history for settle failed: {error:#}");
                return String::new();
            }
        };
        history
            .turns
            .iter()
            .rev()
            .flat_map(|turn| turn.steps().iter().rev())
            .find(|step| step.data().role.to_string() == "Assistant")
            .map(|step| step.data().content.texts().join(""))
            .unwrap_or_default()
    }

    /// A worker decides a thread event is outside its scope: it stops
    /// listening, tells the router, and the thread falls back to the router.
    pub async fn handback(&self, session_key: &SessionKey, reason: &str) -> Result<String> {
        let worker = self
            .database
            .worker_by_session(session_key)
            .await?
            .ok_or_else(|| anyhow!("session `{session_key}` is not a worker"))?;
        let thread = ThreadId::from(worker.thread_id.clone());
        let reason = reason.trim();
        let digest = if reason.is_empty() {
            "handing the thread back to the router"
        } else {
            reason
        };
        let now = self.now();
        let report = self
            .database
            .append_worker_report(&worker.id, &thread, "handback", digest, &[], now)
            .await?;
        if let Some(router) = self.router_for(&thread).await {
            router.submit_report(report).await?;
        }
        // Handing the whole thread back releases every event this worker still
        // owned, so nothing stays stuck in its ledger; the release is recorded
        // only once the router has the report.
        self.database
            .settle_owned_worker_events(&worker.id, "declined", Some(digest), now)
            .await?;
        // A worker may follow several threads; hand back all of them.
        self.database.unsubscribe_all(&worker.id).await?;
        self.finish(&worker.id, "handed_back").await;
        self.drop_inbox(&worker.id);
        Ok(worker.id)
    }

    /// Record a worker's report and wake the router.
    pub async fn report(
        &self,
        session_key: &SessionKey,
        intent: &str,
        digest: &str,
        refs: &[String],
    ) -> Result<String> {
        let worker = self
            .database
            .worker_by_session(session_key)
            .await?
            .ok_or_else(|| anyhow!("session `{session_key}` is not a worker"))?;
        if digest.trim().is_empty() {
            bail!("a report needs a digest");
        }
        if !matches!(intent, "done" | "blocked" | "progress") {
            bail!("intent must be \"done\", \"blocked\" or \"progress\"");
        }

        let thread = ThreadId::from(worker.thread_id.clone());
        let now = self.now();
        let progress = intent == "progress";
        if progress
            && self
                .database
                .has_progress_report_since(&worker.id, now.as_millis() - PROGRESS_INTERVAL_MS)
                .await?
        {
            bail!(
                "a progress report was already sent within {}s; report again at the next milestone",
                PROGRESS_INTERVAL_MS / 1000
            );
        }
        let report = self
            .database
            .append_worker_report(&worker.id, &thread, intent, digest, refs, now)
            .await?;

        match self.router_for(&thread).await {
            Some(router) => router.submit_report(report).await?,
            None => warn!(target: "worker", "report persisted but no router is attached"),
        }
        // Progress settles nothing: the user's question is still owed an
        // answer, and only a result may clear the ledger. A worker that reports
        // progress and then goes quiet still hands its events back as missed.
        if progress {
            return Ok(worker.id);
        }
        // A report is the worker taking responsibility for what it read, and
        // the ledger says so only once the router has the report.
        self.database
            .settle_owned_worker_events(&worker.id, "reported", None, now)
            .await?;

        Ok(worker.id)
    }

    /// Put an idle worker to sleep: it stops following its threads and drops
    /// its inbox, but keeps its transcript, workspace and reports. Sleep is not
    /// an ending: resume_task wakes the same session later.
    async fn sleep(&self, id: &str, thread: &ThreadId) {
        let scope = match self.scope_of(thread).await {
            Ok(scope) => scope,
            Err(error) => {
                warn!(target: "worker", "reading the scope of {thread} failed: {error:#}");
                crate::scope::OWNER_SCOPE.to_string()
            }
        };
        let now = Timestamp::from_millis(self.clock.now().unix_timestamp() * 1000);
        match self.database.sleep_worker(id, &scope, now).await {
            Ok(true) => info!(target: "worker", "worker {id} is sleeping; resume_task can wake it"),
            Ok(false) => warn!(target: "worker", "worker {id} could not sleep: its status changed"),
            Err(error) => warn!(target: "worker", "sleeping worker {id} failed: {error:#}"),
        }
        self.drop_inbox(id);
        if let Err(error) = self.database.unsubscribe_all(id).await {
            warn!(target: "worker", "unsubscribing sleeping worker {id} failed: {error:#}");
        }
    }

    /// Wake a sleeping task into its old session. The first message tells it
    /// where it left off; the note is only what happened since.
    pub async fn resume_task(
        self: &Arc<Self>,
        id: &str,
        note: &str,
        scope: &str,
    ) -> Result<ResumedTask> {
        let note = note.trim();
        if note.is_empty() {
            bail!("resume_task needs a note about what follows");
        }
        let worker = self
            .database
            .worker(id)
            .await?
            .ok_or_else(|| anyhow!("worker {id} does not exist"))?;
        if worker.kind != "task" {
            bail!("worker {id} is a {} worker, not a task", worker.kind);
        }
        let thread = ThreadId::from(worker.thread_id.clone());
        let home_scope = self.scope_of(&thread).await?;
        if !scope.is_empty() && home_scope != scope {
            bail!("worker {id} belongs to scope {home_scope}, not {scope}");
        }
        let key = SessionKey::from(worker.session_key.clone());
        let (turns, chars) = self.database.history_size(&key).await?;

        // A live worker already watches this thread, so the note is just its next
        // turn. Waking a second copy instead would answer the same events twice.
        if matches!(worker.status.as_str(), "running" | "idle") {
            let sender = self
                .inboxes
                .lock()
                .unwrap()
                .get(id)
                .cloned()
                .ok_or_else(|| {
                    anyhow!(
                        "worker {id} is live but has no inbox; send the event to thread {thread} instead"
                    )
                })?;
            let text = format!("## 路由改派\n{note}");
            sender
                .send(WorkerInput { text })
                .await
                .map_err(|_| anyhow!("worker {id} stopped before the note could be queued"))?;

            return Ok(ResumedTask {
                id: id.to_string(),
                thread: thread.as_str().to_string(),
                turns,
            });
        }

        if worker.status != "dormant" {
            bail!("worker {id} is {}, not dormant", worker.status);
        }

        let engine = self
            .engine
            .get()
            .cloned()
            .ok_or_else(|| anyhow!("worker engine is not attached"))?;
        self.check_capacity(&home_scope, WorkerOrigin::from_label(&worker.origin))
            .await?;

        let latest = self
            .database
            .reports_by_worker(id, 1)
            .await?
            .into_iter()
            .next();
        let conclusion = latest
            .as_ref()
            .map(|report| report.digest.clone())
            .filter(|digest| !digest.trim().is_empty())
            .unwrap_or_else(|| "上次没有交回结论".to_string());
        let refs = latest
            .as_ref()
            .map(|report| report.refs.clone())
            .unwrap_or_default();
        let refs_line = if refs.is_empty() {
            String::new()
        } else {
            format!("\n产物：{}", refs.join("、"))
        };
        let first = format!(
            "## 接着上次\n上次结论：{conclusion}{refs_line}\n历史：{turns} 轮（约 {chars} 字）；超出上下文预算的最早几轮这次看不到，但记录都在。\n\n## 新消息\n{note}"
        );

        let (tx, rx) = mpsc::channel::<WorkerInput>(32);
        self.inboxes.lock().unwrap().insert(id.to_string(), tx);
        let queue = crate::session::inbox::SharedInbox::new(
            self.database.clone(),
            format!("agent:main:worker:{id}"),
        );
        let now = Timestamp::from_millis(self.clock.now().unix_timestamp() * 1000);
        if !self.database.wake_worker(id, &home_scope, now).await? {
            self.drop_inbox(id);
            bail!("worker {id} is no longer dormant");
        }
        if let Err(error) = self.subscribe(id, &thread).await {
            self.drop_inbox(id);
            let _ = self.database.sleep_worker(id, &home_scope, now).await;
            return Err(error);
        }

        let me = Arc::clone(self);
        let worker_id = id.to_string();
        let run_thread = thread.clone();
        tokio::spawn(async move {
            me.run_worker(
                engine, worker_id, run_thread, home_scope, None, first, rx, queue,
            )
            .await;
        });

        Ok(ResumedTask {
            id: id.to_string(),
            thread: thread.as_str().to_string(),
            turns,
        })
    }

    /// Put a second worker on a thread that is already running. Both workers
    /// subscribe to the same thread, so every message there is owed by both.
    pub async fn join_thread(
        self: &Arc<Self>,
        worker: &str,
        brief: String,
        name: String,
    ) -> Result<String> {
        let brief = brief.trim().to_string();
        let record = self
            .database
            .worker(worker)
            .await?
            .ok_or_else(|| anyhow!("worker {worker} does not exist"))?;
        if !matches!(record.status.as_str(), "running" | "idle") {
            bail!(
                "worker {worker} is {}; only a live thread takes a second worker",
                record.status
            );
        }
        let thread = ThreadId::from(record.thread_id.clone());
        let root = thread
            .root()
            .ok_or_else(|| anyhow!("thread {thread} was not rooted by a message"))?;
        let target = self
            .database
            .thread_target(&thread)
            .await?
            .ok_or_else(|| anyhow!("thread {thread} has no delivery target"))?;
        let first_message = format!(
            "## 你加入的 thread\n\n这个 thread 上已经有 {worker}（{name}）在做。你和它看同一条对话，各自独立作答；你只管下面这件事。\n\n## 你负责的\n{brief}\n",
            name = record.name
        );
        let id = self
            .spawn_task(TaskStart {
                thread: thread.clone(),
                target,
                first_message,
                brief,
                name,
                trigger: root,
                owner_sender: record.owner_sender.clone(),
                workspace: None,
                origin: WorkerOrigin::from_label(&record.origin),
            })
            .await?;
        Ok(format!(
            "{id} now works thread {} beside {worker}",
            thread.label()
        ))
    }

    /// Give messages to a thread that already exists. This is the router saying
    /// "these are not new work, they belong to `worker`" — so they enter that
    /// worker's ownership ledger and it owes an answer, unlike `resume_task`,
    /// which only hands it an instruction. No new worker and no new thread is
    /// created, and a sleeping thread is woken into its old session.
    pub async fn attach(
        self: &Arc<Self>,
        worker: &str,
        events: &[EventId],
        note: &str,
    ) -> Result<String> {
        if events.is_empty() {
            bail!("attach needs at least one message");
        }
        let record = self
            .database
            .worker(worker)
            .await?
            .ok_or_else(|| anyhow!("worker {worker} does not exist"))?;
        let thread = ThreadId::from(record.thread_id.clone());
        let live = matches!(record.status.as_str(), "running" | "idle");
        if !live && record.status != "dormant" {
            bail!(
                "worker {worker} is {}; dispatch a new task for this message instead",
                record.status
            );
        }

        let mut blocks = Vec::with_capacity(events.len());
        let mut attached = Vec::with_capacity(events.len());
        for event in events {
            let stored = self
                .database
                .get_event(*event)
                .await?
                .ok_or_else(|| anyhow!("no message #{}", event.0))?;
            let Some(own) = crate::thread::thread_of(&stored.event) else {
                bail!("message #{} is not a platform message", event.0);
            };
            if own.chat() != thread.chat() {
                bail!(
                    "message #{} is on another chat, not on {thread}; a thread only follows its own chat",
                    event.0
                );
            }
            let EventOrigin::Platform(platform) = &stored.event.origin else {
                bail!("message #{} is not a platform message", event.0);
            };
            let sender = platform.envelope.sender.clone();
            let names = self
                .database
                .current_names(std::slice::from_ref(&sender))
                .await?;
            let who = names
                .get(&sender)
                .map(String::as_str)
                .or(platform.envelope.sender_name.as_deref());
            blocks.push(source_block(
                event.0,
                platform,
                &crate::projection::event_body(&stored.event),
                who,
                &self.clock,
            ));
            attached.push(*event);
        }

        let note = note.trim();
        let mut text = blocks
            .iter()
            .map(|block| block.trim_end())
            .collect::<Vec<_>>()
            .join("\n\n");
        if !note.is_empty() {
            text.push_str(&format!("\n\n## 路由注记\n{note}"));
        }
        if live {
            let sender = self
                .inboxes
                .lock()
                .unwrap()
                .get(worker)
                .cloned()
                .ok_or_else(|| {
                    anyhow!(
                        "worker {worker} is live but has no inbox; send the message to thread {thread} instead"
                    )
                })?;
            sender.send(WorkerInput { text }).await.map_err(|_| {
                anyhow!("worker {worker} stopped before the message could be queued")
            })?;
        } else {
            self.resume_task(worker, &text, "").await?;
        }

        // Only now does the ledger say these are the worker's to answer: a
        // message that never reached it must not look delivered.
        let now = self.now();
        for event in &attached {
            if let Err(error) = self
                .database
                .record_worker_event(worker, &thread, *event, now)
                .await
            {
                warn!(target: "worker", "recording attached event m{} for {worker} failed: {error:#}", event.0);
            }
        }
        if let Err(error) = self.database.set_worker_status(worker, "running").await {
            warn!(target: "worker", "marking worker {worker} running failed: {error:#}");
        }
        let ids = attached
            .iter()
            .map(|event| format!("m{}", event.0))
            .collect::<Vec<_>>()
            .join(", ");
        Ok(format!("attached {ids} to {worker}"))
    }

    /// Close a task for good: status closed, inbox dropped, subscriptions gone,
    /// and its outcome written as an internal event so the memory ledger can
    /// keep what the task learned.
    pub async fn close_task(&self, id: &str, scope: &str, reason: &str) -> Result<String> {
        let worker = self
            .database
            .worker(id)
            .await?
            .ok_or_else(|| anyhow!("worker {id} does not exist"))?;
        let thread = ThreadId::from(worker.thread_id.clone());
        let home_scope = self.scope_of(&thread).await?;
        if !scope.is_empty() && home_scope != scope {
            bail!("worker {id} belongs to scope {home_scope}, not {scope}");
        }
        let reason = reason.trim();
        let reason = if reason.is_empty() {
            "任务结束"
        } else {
            reason
        };
        let now = Timestamp::from_millis(self.clock.now().unix_timestamp() * 1000);
        if !self.database.close_worker(id, reason, now).await? {
            bail!("worker {id} is already closed");
        }
        self.drop_inbox(id);
        if let Err(error) = self.database.unsubscribe_all(id).await {
            warn!(target: "worker", "unsubscribing closed worker {id} failed: {error:#}");
        }

        let latest = self
            .database
            .reports_by_worker(id, 1)
            .await?
            .into_iter()
            .next();
        let name = if worker.name.trim().is_empty() {
            worker.brief.clone()
        } else {
            worker.name.clone()
        };
        let mut body = format!("任务「{name}」结束（{reason}）。");
        if let Some(report) = &latest {
            if !report.digest.trim().is_empty() {
                body.push_str(&format!("\n结论：{}", report.digest.trim()));
            }
            if !report.refs.is_empty() {
                body.push_str(&format!("\n产物：{}", report.refs.join("、")));
            }
        }
        body.push_str(&format!("\n线程：{thread}"));

        let event = Event {
            delivery: Delivery::Durable,
            origin: EventOrigin::Runtime(RuntimeEvent {
                kind: RuntimeKind::WorkerOutcome,
                origin: InternalScope::WorkerTask {
                    worker: id.to_string(),
                },
                audience: None,
                correlation_id: None,
                body,
            }),
        };
        match self.database.append_event(&event).await? {
            crate::database::events::AppendOutcome::Appended(event_id) => {
                self.database.set_event_scope(event_id, &home_scope).await?;
            }
            crate::database::events::AppendOutcome::Duplicate(_) => {}
        }

        Ok(id.to_string())
    }

    /// Re-anchor sleeping workers recorded before the scope column existed (or
    /// under a scope that has since been merged) to their home thread's live
    /// scope. Runs once at startup; a handful of rows at most.
    pub async fn reconcile_scopes(&self) -> Result<usize> {
        let mut fixed = 0;
        for worker in self.database.dormant_workers(1000).await? {
            if !worker.scope.is_empty() {
                continue;
            }
            let thread = ThreadId::from(worker.thread_id.clone());
            match self.scope_of(&thread).await {
                Ok(scope) => {
                    self.database.set_worker_scope(&worker.id, &scope).await?;
                    fixed += 1;
                }
                Err(error) => {
                    warn!(target: "worker", "reconciling worker {} scope failed: {error:#}", worker.id);
                }
            }
        }
        if fixed > 0 {
            info!(target: "worker", "re-anchored {fixed} sleeping workers to their scopes");
        }
        Ok(fixed)
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_worker(
        &self,
        engine: Arc<AgentEngine>,
        id: String,
        thread: ThreadId,
        scope: String,
        workspace: Option<String>,
        first_message: String,
        mut rx: mpsc::Receiver<WorkerInput>,
        queue: Arc<crate::session::inbox::SharedInbox>,
    ) {
        let key = SessionKey::from(format!("agent:main:worker:{id}"));
        let workspaces = WorkspaceResolver::new(self.base.clone(), self.database.clone());
        let room = Room::Worker(id.clone());
        let resolved = match &workspace {
            Some(workspace) => workspaces.for_workspace(&scope, workspace, room).await,
            None => workspaces.for_scope(&scope, room).await,
        };
        let view = match resolved {
            Ok(view) => view,
            Err(error) => {
                warn!(target: "worker", "resolving the workspace of worker {id} failed: {error:#}");
                self.finish(&id, "failed").await;
                self.drop_inbox(&id);
                let _ = self.database.unsubscribe(&thread, &id).await;
                return;
            }
        };
        let spec = SessionSpec {
            key: key.clone(),
            workspace_policy: view.policy(),
            template: self.template.clone(),
            mode: Mode::Chat,
            role: Role::Owner,
            binding: ChannelBinding {
                capabilities: ChannelCapabilities::new(StreamMode::Off, ReplyMode::Automatic),
                sender: None,
            },
            groups: WORKER_TOOL_GROUPS.to_vec(),
            speaker: false,
            outbound: None,
            extra_tools: Vec::new(),
        };

        let history = match self.database.load_history(&key).await {
            Ok(history) => history,
            Err(error) => {
                warn!(target: "worker", "loading worker {id} history failed: {error:#}");
                Default::default()
            }
        };
        let mut session = match Session::new_with_history(spec, history) {
            Ok(session) => session,
            Err(error) => {
                warn!(target: "worker", "building worker {id} session failed: {error:#}");
                self.finish(&id, "failed").await;
                self.drop_inbox(&id);
                let _ = self.database.unsubscribe(&thread, &id).await;
                return;
            }
        };

        session.set_scope(&scope);

        let sink: Arc<dyn OutputSink> = Arc::new(NullSink);
        info!(target: "worker", "worker {id} started for thread {thread}");

        let mut next = Some(WorkerInput {
            text: first_message,
        });
        let mut jobs = crate::jobs::global().subscribe();
        let worker_session = key.as_str().to_owned();
        let mut status = "done";
        // When this worker last started a turn, for the turn limit.
        let mut spent: VecDeque<Instant> = VecDeque::new();
        loop {
            let input = match next.take() {
                Some(input) => input,
                None => {
                    // The settle window comes first: an event that arrives
                    // while the thread is still warm is this worker's next
                    // turn, not an event it dropped.
                    match self
                        .wait_for_quiet(&id, &mut rx, &mut jobs, &worker_session)
                        .await
                    {
                        QuietWait::Input(input) => {
                            next = Some(input);
                            continue;
                        }
                        QuietWait::NoOwned => {
                            // Nothing was owned when the window opened. An
                            // event that lands right after belongs to the next
                            // turn; do not sweep it before that turn starts.
                        }
                        QuietWait::Quiet(owned) => {
                            // The wait point: this worker is done for now, so
                            // the events observed at the window's close go back
                            // to the router. A worker with a live background
                            // job is not waiting yet and may still answer on
                            // its own turn.
                            if !crate::jobs::global().has_live(&worker_session) {
                                self.settle_events(&id, &thread, &owned).await;
                            }
                        }
                    };
                    let wait = async {
                        loop {
                            tokio::select! {
                                maybe = rx.recv() => return maybe,
                                event = jobs.recv() => match event {
                                    Ok(event) if event.session_key == worker_session => {
                                        return Some(WorkerInput { text: event.text });
                                    }
                                    Ok(_) => continue,
                                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                                    Err(_) => return None,
                                },
                            }
                        }
                    };
                    match tokio::time::timeout(self.idle_timeout, wait).await {
                        Ok(Some(input)) => input,
                        Ok(None) => break,
                        Err(_) => {
                            if crate::jobs::global().has_live(&worker_session) {
                                continue;
                            }
                            info!(target: "worker", "worker {id} idle for {:?}, sleeping", self.idle_timeout);
                            self.sleep(&id, &thread).await;
                            return;
                        }
                    }
                }
            };
            // The turn limit merges rather than drops: a message that would
            // exceed it waits for the window to roll, and everything that
            // arrives during the wait is collected below into this turn.
            self.pace(&mut spent).await;
            // A burst of messages is one turn: collect for the batch window
            // before starting, so five quick group messages do not become five
            // turns that each re-read the same history.
            let input = self
                .coalesce(input, &mut rx, &mut jobs, &worker_session)
                .await;
            if let Err(error) = self.database.set_worker_status(&id, "running").await {
                warn!(target: "worker", "marking worker {id} running failed: {error:#}");
            }
            let now = Timestamp::from_millis(self.clock.now().unix_timestamp() * 1000);
            // A delivery that lands while this turn runs is steered into the
            // queue, not queued behind the turn: the model sees it at its next
            // step. `busy` is what tells `push` which of the two to do.
            self.busy.lock().unwrap().insert(id.clone());
            let result = engine
                .run_turn_with_inbox(
                    &session,
                    ChatMessage::user(input.render()),
                    None,
                    None,
                    &sink,
                    now,
                    Some(&queue),
                )
                .await;
            self.busy.lock().unwrap().remove(&id);
            match result {
                Ok(turn) => {
                    let turn_idx = match self.database.append_turn(&key, &turn).await {
                        Ok(turn_idx) => turn_idx,
                        Err(error) => {
                            warn!(target: "worker", "persisting worker {id} turn failed: {error:#}");
                            session.turn_count()
                        }
                    };
                    if let Err(error) = self.database.append_turn_meta(&key, turn_idx, &turn).await
                    {
                        warn!(target: "worker", "persisting worker {id} trace failed: {error:#}");
                    }
                    if let Err(error) = self
                        .database
                        .append_call_metrics(&key, turn_idx, turn.call_metrics())
                        .await
                    {
                        warn!(target: "worker", "persisting worker {id} usage failed: {error:#}");
                    }
                    // The turn that claimed those messages is on disk now, so
                    // the queue can forget them. A crash before this line means
                    // they are delivered once more, not lost.
                    if let Err(error) = queue.commit().await {
                        warn!(target: "worker", "committing worker {id} inbox failed: {error:#}");
                    }
                    session.append_turn(turn);
                    if let Err(error) = self.database.touch_worker(&id, now).await {
                        warn!(target: "worker", "marking worker {id} active failed: {error:#}");
                    }
                }
                Err(error) => {
                    warn!(target: "worker", "worker {id} failed: {error}");
                    status = "failed";
                    break;
                }
            }
            match self.database.worker_status(&id).await {
                Ok(Some(current)) if current == "handed_back" => {
                    status = "handed_back";
                    break;
                }
                Ok(Some(current)) if current == "closed" => {
                    status = "closed";
                    break;
                }
                Ok(_) => {}
                Err(error) => {
                    warn!(target: "worker", "reading worker {id} status failed: {error:#}");
                }
            }
            if let Err(error) = self.database.set_worker_status(&id, "idle").await {
                warn!(target: "worker", "marking worker {id} idle failed: {error:#}");
            }
            // A message that landed after the last step claimed its queue is
            // this worker's next turn, not a lost one.
            match queue.take_one().await {
                Ok(Some(message)) => {
                    next = Some(WorkerInput {
                        text: message.content.texts().join("\n"),
                    });
                }
                Ok(None) => {}
                Err(error) => {
                    warn!(target: "worker", "reading worker {id} inbox failed: {error:#}");
                }
            }
        }

        // The last wait point: a worker that ends with events it never
        // answered hands them back rather than taking them to its grave.
        self.settle_turn(&id, &thread).await;

        // Flip the status before dropping the inbox: a delivery that races us
        // must see `done` and fall back to the router, not into a dead channel.
        // A closed task was already ended by `close_task`; do not overwrite it.
        if status != "closed" {
            self.finish(&id, status).await;
        }
        self.drop_inbox(&id);
        if let Err(error) = queue.clear().await {
            warn!(target: "worker", "clearing worker {id} inbox failed: {error:#}");
        }
        if let Err(error) = self.database.unsubscribe_all(&id).await {
            warn!(target: "worker", "unsubscribing worker {id} failed: {error:#}");
        }
    }
    async fn finish(&self, id: &str, status: &str) {
        if let Err(error) = self.database.finish_worker(id, status).await {
            warn!(target: "worker", "marking worker {id} {status} failed: {error:#}");
        }
    }
}
/// A worker's display name: the router's short label, or the head of the brief.
fn short_name(name: &str, brief: &str) -> String {
    let raw = if name.trim().is_empty() { brief } else { name };
    let one = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    one.chars().take(40).collect()
}
/// The words the worker ended its turn with, which are what it meant to say.
#[cfg(test)]
fn last_assistant_text(turn: &SessionTurn) -> String {
    turn.steps()
        .iter()
        .rev()
        .find(|step| step.data().role.to_string() == "Assistant")
        .map(|step| step.data().content.texts().join(""))
        .unwrap_or_default()
}

/// The worker's first message: the original trigger, not a rewritten brief.
pub(crate) fn source_block(
    id: u64,
    platform: &PlatformEvent,
    text: &str,
    sender: Option<&str>,
    clock: &Clock,
) -> String {
    let who = sender.unwrap_or("unknown");
    let when = clock.format_stamp(platform.envelope.date.as_millis());
    let mut block = format!("## 来源\n消息 #{id} · {who} · {when}\n\n{}\n", text.trim());

    // The batch only carries a one-line `↩` pointer; the worker gets the quoted
    // message itself. Without it a worker asked "what is this tool" about a
    // quoted repo post answered about its own name instead.
    if let Some(quote) = quoted_block(platform) {
        block.push_str(&format!("\n## 引用\n{quote}\n"));
    }

    block
}

/// How much of a quoted message the brief carries. Enough for a forwarded post
/// or a paragraph of context, short enough that the first turn stays small.
const QUOTED_BLOCK_MAX_CHARS: usize = 2000;

/// The message this event replies to, in full, with its author named.
fn quoted_block(platform: &PlatformEvent) -> Option<String> {
    let envelope = &platform.envelope;
    let reply = envelope.reply_to.as_ref()?;

    let who = if envelope
        .bot
        .as_ref()
        .is_some_and(|bot| bot.actor == reply.sender)
    {
        "你自己".to_string()
    } else if reply.sender_name.trim().is_empty() {
        reply.sender.as_str().to_string()
    } else {
        reply.sender_name.clone()
    };

    let head = if reply.is_anonymous() {
        format!("回复的是 #{}", reply.message_id)
    } else {
        format!("回复的是 #{} · {who}", reply.message_id)
    };

    let body = envelope
        .quote
        .as_ref()
        .map(|quote| quote.text.clone())
        .or_else(|| reply.snippet.clone())
        .map(|text| text.trim().to_string())
        .filter(|text| !text.is_empty())
        .unwrap_or_else(|| "（内容不可得）".to_string());

    Some(format!(
        "{head}\n\n{}",
        clip_to(body, QUOTED_BLOCK_MAX_CHARS)
    ))
}

fn clip_to(text: String, max: usize) -> String {
    if text.chars().count() <= max {
        return text;
    }

    let mut head: String = text.chars().take(max).collect();
    head.push('…');
    head
}

/// One unit of work for a live worker: the brief first, then direct events.
pub(crate) struct WorkerInput {
    pub(crate) text: String,
}

impl WorkerInput {
    /// A delivered event arrives already rendered as a `## 来源` block: the
    /// sender, the time and the quote are part of the text, because a worker
    /// deciding whether a message is its own has to know who is talking.
    fn render(&self) -> String {
        self.text.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_worker_sees_the_web_tools_but_not_the_router_ones() {
        use crate::channel::capabilities::ReplyMode;
        use crate::config::web::WebConfig;
        use crate::tools::ToolRouter;
        use crate::tools::web::{WebClient, WebFetchTool, WebSearchTool};

        let mut catalog = ToolRouter::new();
        catalog.register_builtin_tools().unwrap();
        let web = Arc::new(WebClient::new(&WebConfig::default()).unwrap());
        catalog.register(WebSearchTool::new(web.clone())).unwrap();
        catalog.register(WebFetchTool::new(web)).unwrap();

        let view = catalog.for_session(WORKER_TOOL_GROUPS, ReplyMode::Automatic, None, false, None);
        let names = view.names();

        assert!(names.contains(&"web_search"), "worker tools: {names:?}");
        assert!(names.contains(&"web_fetch"), "worker tools: {names:?}");
        assert!(names.contains(&"bash"), "worker tools: {names:?}");
        assert!(!names.contains(&"dispatch"), "worker tools: {names:?}");
        assert!(!names.contains(&"message"), "worker tools: {names:?}");
    }

    fn turn_with(calls: &[&str], said: Option<&str>) -> SessionTurn {
        use crate::llm::{ChatMessage, ChatRequest, MessageContent, ToolCall, ToolResponse};
        use crate::session::history::TurnStatus;

        let mut chat =
            ChatRequest::default().append_message(ChatMessage::user("[thread event #152] 没钱捏"));
        for (index, fn_name) in calls.iter().enumerate() {
            let call_id = format!("call_{index}");
            chat = chat
                .append_message(ChatMessage::assistant(MessageContent::from_tool_calls(
                    vec![ToolCall {
                        call_id: call_id.clone(),
                        fn_name: (*fn_name).to_string(),
                        fn_arguments: serde_json::json!({}),
                        thought_signatures: None,
                    }],
                )))
                .append_message(ChatMessage::from(
                    ToolResponse::new(call_id, "ok").with_fn_name(*fn_name),
                ));
        }
        if let Some(text) = said {
            chat = chat.append_message(ChatMessage::assistant(MessageContent::from_text(text)));
        }
        SessionTurn::new(
            &chat,
            Some(crate::event::EventId(152)),
            TurnStatus::Complete,
            Vec::new(),
        )
    }

    async fn settle_worker(name: &str, settle: Duration) -> Arc<WorkerManager> {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let thread = ThreadId::from("telegram:group:default:-100:group");
        database
            .create_worker(&WorkerRecord {
                id: "w1".to_string(),
                kind: "task".to_string(),
                thread_id: thread.to_string(),
                session_key: "agent:main:worker:w1".to_string(),
                role: "ops".to_string(),
                status: "running".to_string(),
                brief: "盯住这波行情".to_string(),
                name: "盯盘".to_string(),
                trigger_event_id: Some(149),
                scope: String::new(),
                last_active_at: 0,
                closed_at: None,
                resume_count: 0,
                close_reason: String::new(),
                owner_sender: String::new(),
                origin: "interactive".to_owned(),
                created_at: 0,
                finished_at: None,
            })
            .await
            .unwrap();
        database.subscribe(&thread, "w1", "task").await.unwrap();
        WorkerManager::new(
            database,
            crate::workspace::temp_base(name),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: Duration::from_secs(5),
                settle,
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        )
    }

    #[tokio::test]
    async fn an_event_inside_the_settle_window_joins_the_next_turn() {
        let workers = settle_worker("settle-window", Duration::from_millis(50)).await;
        let thread = ThreadId::from("telegram:group:default:-100:group");
        let mut rx = workers.probe_inbox("w1");
        let mut jobs = crate::jobs::global().subscribe();
        workers
            .database
            .record_worker_event("w1", &thread, EventId(152), Timestamp::from_millis(0))
            .await
            .unwrap();

        // A follow-up arrives while the last turn's event is still unsettled:
        // it is the worker's next turn, not proof that it dropped m152.
        assert_eq!(
            workers
                .deliver(&thread, "梭哈中国航天".to_string(), EventId(153), true)
                .await,
            1
        );
        let next = workers
            .wait_for_quiet("w1", &mut rx, &mut jobs, "agent:main:worker:w1")
            .await;
        assert!(matches!(
            next,
            QuietWait::Input(input) if input.text == "梭哈中国航天"
        ));
        assert_eq!(
            workers.database.owned_worker_events("w1").await.unwrap(),
            vec![EventId(152), EventId(153)],
            "nothing is settled while the thread is still talking"
        );

        // Now the thread is quiet: the window ends and both events stay owed.
        let quiet = workers
            .wait_for_quiet("w1", &mut rx, &mut jobs, "agent:main:worker:w1")
            .await;
        assert!(matches!(
            quiet,
            QuietWait::Quiet(owned) if owned == vec![EventId(152), EventId(153)]
        ));
        assert_eq!(
            workers.database.owned_worker_events("w1").await.unwrap(),
            vec![EventId(152), EventId(153)]
        );
    }

    #[tokio::test]
    async fn a_worker_that_owns_nothing_does_not_wait_out_the_window() {
        let workers = settle_worker("settle-empty", Duration::from_secs(30)).await;
        let mut rx = workers.probe_inbox("w1");
        let mut jobs = crate::jobs::global().subscribe();

        let started = std::time::Instant::now();
        let next = workers
            .wait_for_quiet("w1", &mut rx, &mut jobs, "agent:main:worker:w1")
            .await;
        assert!(matches!(next, QuietWait::NoOwned));
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "a worker with a clean ledger must not sit out the settle window: {:?}",
            started.elapsed()
        );
    }

    fn utc_clock() -> Clock {
        Clock::parse("UTC").unwrap()
    }

    fn platform_event(text: &str) -> PlatformEvent {
        let event = Event::platform_text(
            crate::channel::DeliveryTarget::group(
                crate::channel::Channel::Telegram,
                "default",
                "-100",
            ),
            crate::event::ActorRef::new("member_a"),
            "188".to_string(),
            text,
        );
        let EventOrigin::Platform(mut platform) = event.origin else {
            panic!("helper must build a platform event");
        };
        platform.envelope.date = Timestamp::from_millis(0);

        *platform
    }

    #[test]
    fn the_brief_carries_the_whole_quoted_message() {
        let mut platform = platform_event("@weftic_bot 这个工具是干什么用的");
        let bot = crate::event::BotRef {
            actor: crate::event::ActorRef::new("bot_1"),
            platform_id: "9".to_string(),
            username: Some("weftic_bot".to_string()),
        };
        platform.envelope.bot = Some(bot.clone());
        platform.envelope.reply_to = Some(crate::event::ReplyRef {
            message_id: "71".to_string(),
            sender: bot.actor.clone(),
            sender_name: "weftic_bot".to_string(),
            sender_platform_id: "9".to_string(),
            snippet: Some("CmdPalm · 用手机指挥服务器的工具".to_string()),
        });

        let block = source_block(
            188,
            &platform,
            "@weftic_bot 这个工具是干什么用的",
            Some("lizqwer scott"),
            &utc_clock(),
        );

        assert_eq!(
            block,
            "## 来源\n消息 #188 · lizqwer scott · 1970-01-01 00:00:00\n\n@weftic_bot 这个工具是干什么用的\n\n\
             ## 引用\n回复的是 #71 · 你自己\n\nCmdPalm · 用手机指挥服务器的工具\n"
        );
    }

    #[test]
    fn a_brief_without_a_reply_has_no_quoted_block() {
        let platform = platform_event("随便说说");

        let block = source_block(189, &platform, "随便说说", None, &utc_clock());

        assert_eq!(
            block,
            "## 来源\n消息 #189 · unknown · 1970-01-01 00:00:00\n\n随便说说\n"
        );
    }

    /// A platform message as the ingest layer would store it, with a dedup key
    /// so the row keeps its chat.
    async fn store_text(database: &Arc<Database>, text: &str) -> EventId {
        let mut event = Event::platform_text(
            crate::channel::DeliveryTarget::group(
                crate::channel::Channel::Telegram,
                "default",
                "-100",
            ),
            crate::event::ActorRef::new("member_a"),
            text.to_string(),
            text,
        );
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.envelope.sender_name = Some("群友".to_string());
        platform.envelope.date = Timestamp::from_millis(0);
        platform.dedup = Some(crate::event::DedupKey {
            platform: crate::channel::Channel::Telegram,
            platform_event_id: text.to_string(),
        });
        match database.append_event(&event).await.unwrap() {
            crate::database::events::AppendOutcome::Appended(id) => id,
            crate::database::events::AppendOutcome::Duplicate(_) => {
                panic!("test messages must be new")
            }
        }
    }

    #[tokio::test]
    async fn attach_hands_a_message_to_the_thread_and_makes_it_owed() {
        let workers = settle_worker("attach-workers", Duration::ZERO).await;
        let id = store_text(&workers.database, "我也想问一句").await;
        let (sender, mut inbox) = mpsc::channel::<WorkerInput>(4);
        workers
            .inboxes
            .lock()
            .unwrap()
            .insert("w1".to_string(), sender);

        let said = workers.attach("w1", &[id], "接着说").await.unwrap();

        assert_eq!(said, format!("attached m{} to w1", id.0));
        let queued = inbox.try_recv().expect("the message should be queued");
        assert_eq!(
            queued.render(),
            format!(
                "## 来源\n消息 #{} · 群友 · 1970-01-01 00:00:00\n\n我也想问一句\n\n## 路由注记\n接着说",
                id.0
            )
        );
        assert_eq!(
            workers.database.owned_worker_events("w1").await.unwrap(),
            vec![id]
        );
        assert_eq!(
            workers.database.worker("w1").await.unwrap().unwrap().status,
            "running"
        );
    }

    #[tokio::test]
    async fn attach_refuses_a_message_from_another_chat() {
        let workers = settle_worker("attach-other-chat", Duration::ZERO).await;
        let mut event = Event::platform_text(
            crate::channel::DeliveryTarget::group(
                crate::channel::Channel::Telegram,
                "default",
                "-200",
            ),
            crate::event::ActorRef::new("member_a"),
            "别处的消息".to_string(),
            "别处的消息",
        );
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.dedup = Some(crate::event::DedupKey {
            platform: crate::channel::Channel::Telegram,
            platform_event_id: "别处的消息".to_string(),
        });
        let crate::database::events::AppendOutcome::Appended(id) =
            workers.database.append_event(&event).await.unwrap()
        else {
            panic!("test messages must be new");
        };

        let error = workers
            .attach("w1", &[id], "")
            .await
            .unwrap_err()
            .to_string();

        assert_eq!(
            error,
            format!(
                "message #{} is on another chat, not on telegram:group:default:-100:group; a thread only follows its own chat",
                id.0
            )
        );
    }

    #[tokio::test]
    async fn attach_names_a_worker_that_is_not_there() {
        let workers = settle_worker("attach-missing", Duration::ZERO).await;

        let error = workers
            .attach("w9", &[EventId(152)], "")
            .await
            .unwrap_err()
            .to_string();

        assert_eq!(error, "worker w9 does not exist");
    }

    #[tokio::test]
    async fn a_burst_of_messages_becomes_one_turn() {
        let workers = WorkerManager::new(
            Arc::new(Database::in_memory().await.unwrap()),
            crate::workspace::temp_base("burst-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: Duration::from_secs(5),
                settle: Duration::ZERO,
                max_threads_per_chat: 10,
                batch_window: Duration::from_millis(80),
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: Duration::from_secs(60),
            },
            Clock::utc(),
        );
        let (sender, mut rx) = mpsc::channel::<WorkerInput>(8);
        let mut jobs = crate::jobs::global().subscribe();
        for text in ["第二条", "第三条"] {
            sender
                .send(WorkerInput {
                    text: text.to_string(),
                })
                .await
                .unwrap();
        }

        let merged = workers
            .coalesce(
                WorkerInput {
                    text: "开场".to_string(),
                },
                &mut rx,
                &mut jobs,
                "agent:main:worker:w1",
            )
            .await;

        assert_eq!(merged.text, "开场\n\n第二条\n\n第三条");
    }

    #[tokio::test]
    async fn a_paced_worker_delays_its_next_turn_instead_of_dropping_it() {
        let workers = WorkerManager::new(
            Arc::new(Database::in_memory().await.unwrap()),
            crate::workspace::temp_base("pace-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: Duration::from_secs(5),
                settle: Duration::ZERO,
                max_threads_per_chat: 10,
                batch_window: Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 2,
                turn_window: Duration::from_millis(150),
            },
            Clock::utc(),
        );
        let mut spent: VecDeque<Instant> = VecDeque::new();

        workers.pace(&mut spent).await;
        workers.pace(&mut spent).await;
        let started = Instant::now();
        workers.pace(&mut spent).await;

        assert!(
            started.elapsed() >= Duration::from_millis(100),
            "the third turn inside the window must wait, not run: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn a_live_worker_takes_a_correction_as_its_next_turn() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let workers = WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("redirect-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: Duration::from_secs(5),
                settle: Duration::from_millis(10),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        let thread = ThreadId::from("telegram:group:default:-100:topic:71");
        database
            .create_worker(&WorkerRecord {
                id: "w1".to_string(),
                kind: "task".to_string(),
                thread_id: thread.to_string(),
                session_key: "agent:main:worker:w1".to_string(),
                role: "ops".to_string(),
                status: "idle".to_string(),
                brief: "这个工具是干什么用的".to_string(),
                name: "看工具".to_string(),
                trigger_event_id: Some(188),
                scope: String::new(),
                last_active_at: 0,
                closed_at: None,
                resume_count: 0,
                close_reason: String::new(),
                owner_sender: String::new(),
                origin: "interactive".to_owned(),
                created_at: 0,
                finished_at: None,
            })
            .await
            .unwrap();
        let (sender, mut inbox) = mpsc::channel::<WorkerInput>(4);
        workers
            .inboxes
            .lock()
            .unwrap()
            .insert("w1".to_string(), sender);

        let resumed = workers
            .resume_task(
                "w1",
                "查错对象了：主人问的是引用的那个仓库",
                crate::scope::OWNER_SCOPE,
            )
            .await
            .unwrap();

        assert_eq!(resumed.thread, thread.as_str());
        assert_eq!(resumed.turns, 0);
        let queued = inbox
            .try_recv()
            .expect("the correction should be queued as the next turn");
        assert_eq!(
            queued.render(),
            "## 路由改派\n查错对象了：主人问的是引用的那个仓库"
        );
        assert_eq!(database.worker("w1").await.unwrap().unwrap().status, "idle");
    }

    #[tokio::test]
    async fn a_live_worker_without_an_inbox_says_where_the_event_belongs() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let workers = WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("no-inbox-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: Duration::from_secs(5),
                settle: Duration::from_millis(10),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        let thread = ThreadId::from("telegram:group:default:-100:topic:71");
        database
            .create_worker(&WorkerRecord {
                id: "w1".to_string(),
                kind: "task".to_string(),
                thread_id: thread.to_string(),
                session_key: "agent:main:worker:w1".to_string(),
                role: "ops".to_string(),
                status: "running".to_string(),
                brief: "这个工具是干什么用的".to_string(),
                name: "看工具".to_string(),
                trigger_event_id: Some(188),
                scope: String::new(),
                last_active_at: 0,
                closed_at: None,
                resume_count: 0,
                close_reason: String::new(),
                owner_sender: String::new(),
                origin: "interactive".to_owned(),
                created_at: 0,
                finished_at: None,
            })
            .await
            .unwrap();

        let error = match workers
            .resume_task("w1", "换个方向", crate::scope::OWNER_SCOPE)
            .await
        {
            Ok(_) => panic!("a live worker without an inbox must refuse the note"),
            Err(error) => error,
        };

        assert_eq!(
            error.to_string(),
            "worker w1 is live but has no inbox; send the event to thread \
             telegram:group:default:-100:topic:71 instead"
        );
    }
    #[test]
    fn a_turn_keeps_only_its_last_assistant_words() {
        assert_eq!(
            last_assistant_text(&turn_with(&["read"], Some("这个表情包好可爱"))),
            "这个表情包好可爱"
        );
        assert_eq!(last_assistant_text(&turn_with(&["read"], None)), "");
    }

    #[tokio::test]
    async fn a_second_dispatch_of_the_same_trigger_reuses_the_live_worker() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let workers = WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("dedupe-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: Duration::from_secs(5),
                settle: Duration::from_millis(10),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        let thread = ThreadId::from("telegram:direct:default:1:dm");
        database
            .create_worker(&WorkerRecord {
                id: "w1".to_string(),
                kind: "task".to_string(),
                thread_id: thread.to_string(),
                session_key: "agent:main:worker:w1".to_string(),
                role: "ops".to_string(),
                status: "running".to_string(),
                brief: "修复 CI".to_string(),
                name: "修 CI".to_string(),
                trigger_event_id: Some(7),
                scope: String::new(),
                last_active_at: 0,
                closed_at: None,
                resume_count: 0,
                close_reason: String::new(),
                owner_sender: String::new(),
                origin: "interactive".to_owned(),
                created_at: 0,
                finished_at: None,
            })
            .await
            .unwrap();

        let live = workers
            .database
            .live_worker_for_trigger(&thread, 7)
            .await
            .unwrap();
        assert_eq!(live.as_deref(), Some("w1"));

        let (id, reused) = workers
            .dispatch_task(
                thread,
                EventId(7),
                " 修复 CI ".to_string(),
                "修 CI".to_string(),
                None,
            )
            .await
            .unwrap();
        assert!(reused);
        assert_eq!(id, "w1");
    }

    #[tokio::test]
    async fn a_restarted_pool_allocates_above_the_persisted_worker_ids() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let thread = ThreadId::from("telegram:direct:default:1:dm");
        for id in ["w1", "w2"] {
            database
                .create_worker(&WorkerRecord {
                    finished_at: None,
                    id: id.to_string(),
                    kind: "task".to_string(),
                    thread_id: thread.to_string(),
                    session_key: format!("agent:main:worker:{id}"),
                    role: "ops".to_string(),
                    status: "done".to_string(),
                    brief: "修复 CI".to_string(),
                    name: "修 CI".to_string(),
                    trigger_event_id: Some(7),
                    scope: String::new(),
                    last_active_at: 0,
                    closed_at: None,
                    resume_count: 0,
                    close_reason: String::new(),
                    owner_sender: String::new(),
                    origin: "interactive".to_owned(),
                    created_at: 0,
                })
                .await
                .unwrap();
        }

        // A restart forgets the in-memory counter but keeps the rows.
        let workers = WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("restart-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: Duration::from_secs(5),
                settle: Duration::from_millis(10),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        assert_eq!(workers.next_worker_id().await.unwrap(), "w3");
        assert_eq!(workers.next_worker_id().await.unwrap(), "w4");
    }

    #[tokio::test]
    async fn a_worker_cannot_follow_a_thread_of_another_scope() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let workers = WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("scope-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: Duration::from_secs(5),
                settle: Duration::from_millis(10),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        let home = ThreadId::from("telegram:group:default:-100:group");
        let other = ThreadId::from("telegram:group:default:-200:group");
        database
            .record_chat_scope("telegram:group:default:-100", "chat:-100", "chat")
            .await
            .unwrap();
        database
            .record_chat_scope("telegram:group:default:-200", "chat:-200", "chat")
            .await
            .unwrap();
        database
            .create_worker(&WorkerRecord {
                id: "w1".to_string(),
                kind: "task".to_string(),
                thread_id: home.to_string(),
                session_key: "agent:main:worker:w1".to_string(),
                role: "ops".to_string(),
                status: "running".to_string(),
                brief: "修复 CI".to_string(),
                name: "修 CI".to_string(),
                trigger_event_id: Some(7),
                scope: String::new(),
                last_active_at: 0,
                closed_at: None,
                resume_count: 0,
                close_reason: String::new(),
                owner_sender: String::new(),
                origin: "interactive".to_owned(),
                created_at: 0,
                finished_at: None,
            })
            .await
            .unwrap();

        let error = workers.subscribe("w1", &other).await.unwrap_err();
        assert_eq!(
            format!("{error:#}"),
            "worker w1 cannot follow telegram:group:default:-200:group: that thread is in scope chat:-200, not chat:-100"
        );

        // Its own scope is fine, and subscribing twice is idempotent.
        workers.subscribe("w1", &home).await.unwrap();
        workers.subscribe("w1", &home).await.unwrap();
    }

    #[tokio::test]
    async fn resuming_a_sleeping_task_continues_its_own_session() {
        use crate::config::budget::BudgetConfig;
        use crate::config::model_provider::testing::{ScriptedModel, text_events};
        use crate::config::system_prompt::SystemPromptConfig;
        use crate::llm::{ChatMessage, ChatRequest, MessageContent};
        use crate::media::MediaStore;
        use crate::session::history::{SessionTurn, TurnStatus};
        use crate::system_prompt::SystemPromptManager;
        use crate::tools::ToolRouter;

        let model = ScriptedModel::new(vec![text_events("好了")]);
        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = Arc::new(MediaStore::new(crate::workspace::temp_base("resume-media")).unwrap());
        let prompts = SystemPromptManager::new(
            &SystemPromptConfig {
                character_path: std::path::PathBuf::from("./characters/default.md"),
            },
            ["worker_task".to_string()],
        )
        .unwrap();
        let mut tools = ToolRouter::new();
        tools.register_builtin_tools().unwrap();
        let engine = Arc::new(AgentEngine::new(
            model.clone(),
            media,
            tools,
            prompts,
            100,
            BudgetConfig::default(),
        ));
        let workers = WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("resume-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: Duration::from_secs(5),
                settle: Duration::from_millis(10),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        workers.attach_engine(engine).unwrap();

        let thread = ThreadId::from("telegram:direct:default:1:dm");
        database
            .create_worker(&WorkerRecord {
                id: "w1".to_string(),
                kind: "task".to_string(),
                thread_id: thread.to_string(),
                session_key: "agent:main:worker:w1".to_string(),
                role: "ops".to_string(),
                status: "dormant".to_string(),
                brief: "查黄仁勋".to_string(),
                name: "查黄仁勋".to_string(),
                trigger_event_id: Some(7),
                scope: crate::scope::OWNER_SCOPE.to_string(),
                last_active_at: 0,
                closed_at: None,
                resume_count: 0,
                close_reason: String::new(),
                owner_sender: String::new(),
                origin: "interactive".to_owned(),
                created_at: 0,
                finished_at: None,
            })
            .await
            .unwrap();
        let key = crate::channel::SessionKey::from("agent:main:worker:w1");
        let chat = ChatRequest::default()
            .append_message(ChatMessage::user("查黄仁勋回归英伟达了吗"))
            .append_message(ChatMessage::assistant(MessageContent::from_text("我去查")));
        let turn = SessionTurn::new(&chat, None, TurnStatus::Complete, Vec::new());
        database.append_turn(&key, &turn).await.unwrap();

        let resumed = workers
            .resume_task("w1", "群里又问董事会最新说法", crate::scope::OWNER_SCOPE)
            .await
            .unwrap();
        assert_eq!(resumed.turns, 1);
        assert_eq!(resumed.thread, thread.as_str());

        let mut status = String::new();
        for _ in 0..500 {
            status = database.worker("w1").await.unwrap().unwrap().status;
            if status == "idle" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            status, "idle",
            "the resumed worker should have taken its turn"
        );

        let record = database.worker("w1").await.unwrap().unwrap();
        assert_eq!(record.resume_count, 1);
        let prompt = model.requests()[0]
            .messages
            .iter()
            .map(|message| message.content.texts().join(""))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(prompt.contains("## 接着上次"), "prompt: {prompt}");
        assert!(
            prompt.contains("## 新消息\n群里又问董事会最新说法"),
            "prompt: {prompt}"
        );
        assert!(prompt.contains("历史：1 轮"), "prompt: {prompt}");
        assert!(
            prompt.contains("查黄仁勋回归英伟达了吗"),
            "the old transcript should be reloaded: {prompt}"
        );
    }

    #[tokio::test]
    async fn a_missed_event_stays_owned_when_the_router_is_gone() {
        let workers = settle_worker("miss-no-router", Duration::from_millis(10)).await;
        let thread = ThreadId::from("telegram:group:default:-100:group");
        workers
            .database
            .record_worker_event("w1", &thread, EventId(152), Timestamp::from_millis(0))
            .await
            .unwrap();

        workers.settle_turn("w1", &thread).await;
        assert_eq!(
            workers.database.owned_worker_events("w1").await.unwrap(),
            vec![EventId(152)],
            "an undelivered batch must leave the event owned so the next wait point retries"
        );
    }

    #[tokio::test]
    async fn progress_is_not_a_result() {
        let workers = settle_worker("progress-settles-nothing", Duration::from_millis(10)).await;
        let thread = ThreadId::from("telegram:group:default:-100:group");
        workers
            .database
            .record_worker_event("w1", &thread, EventId(152), Timestamp::from_millis(0))
            .await
            .unwrap();
        let key = crate::channel::SessionKey::from("agent:main:worker:w1");

        workers
            .report(&key, "progress", "仓库翻到了，还在找截图", &[])
            .await
            .unwrap();

        assert_eq!(
            workers.database.owned_worker_events("w1").await.unwrap(),
            vec![EventId(152)],
            "progress must leave the ledger untouched: the answer is still owed"
        );
    }

    #[tokio::test]
    async fn progress_is_capped_per_worker() {
        let workers = settle_worker("progress-pace", Duration::from_millis(10)).await;
        let key = crate::channel::SessionKey::from("agent:main:worker:w1");

        workers
            .report(&key, "progress", "先看仓库结构", &[])
            .await
            .unwrap();
        let error = workers
            .report(&key, "progress", "再看截图", &[])
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "a progress report was already sent within 120s; report again at the next milestone"
        );
    }

    #[tokio::test]
    async fn a_chat_runs_a_second_thread_beside_the_first() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let thread = ThreadId::from("telegram:group:default:-100:group");
        database
            .create_worker(&WorkerRecord {
                id: "w1".to_string(),
                kind: "task".to_string(),
                thread_id: thread.to_string(),
                session_key: "agent:main:worker:w1".to_string(),
                role: "owner".to_string(),
                status: "running".to_string(),
                brief: "盯住这波行情".to_string(),
                name: "盯盘".to_string(),
                trigger_event_id: Some(149),
                scope: String::new(),
                last_active_at: 0,
                closed_at: None,
                resume_count: 0,
                close_reason: String::new(),
                owner_sender: "member_a".to_string(),
                origin: "interactive".to_owned(),
                created_at: 0,
                finished_at: None,
            })
            .await
            .unwrap();
        let workers = WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("two-topics"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: Duration::from_secs(5),
                settle: Duration::from_millis(10),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        let event = crate::event::Event::platform_text(
            crate::channel::DeliveryTarget::group(
                crate::channel::Channel::Telegram,
                "default",
                "-100",
            ),
            crate::event::ActorRef::new("member_b"),
            "900".to_string(),
            "@bot 帮我看下发行版升级",
        );
        let crate::database::events::AppendOutcome::Appended(trigger) =
            database.append_event(&event).await.unwrap()
        else {
            panic!("the trigger event must be appended");
        };
        database.ensure_thread(&event).await.unwrap();

        {
            use crate::config::budget::BudgetConfig;
            use crate::config::model_provider::testing::{ScriptedModel, text_events};
            use crate::config::system_prompt::SystemPromptConfig;
            use crate::media::MediaStore;
            use crate::system_prompt::SystemPromptManager;
            use crate::tools::ToolRouter;

            let mut tools = ToolRouter::new();
            tools.register_builtin_tools().unwrap();
            let engine = Arc::new(AgentEngine::new(
                ScriptedModel::new(vec![text_events("好")]),
                Arc::new(MediaStore::new(crate::workspace::temp_base("two-topics-media")).unwrap()),
                tools,
                SystemPromptManager::new(
                    &SystemPromptConfig {
                        character_path: std::path::PathBuf::from("./characters/default.md"),
                    },
                    ["worker_task".to_string()],
                )
                .unwrap(),
                100,
                BudgetConfig::default(),
            ));
            workers.attach_engine(engine).unwrap();
        }

        let (id, reused) = workers
            .dispatch_task(
                thread.clone(),
                trigger,
                String::new(),
                "查发行版升级".to_string(),
                None,
            )
            .await
            .unwrap();
        assert!(!reused);
        assert_ne!(id, "w1");

        let live = database.live_workers_in_chat(&thread.chat()).await.unwrap();
        assert_eq!(live.len(), 2, "both threads stay live: {live:?}");
    }

    #[tokio::test]
    async fn a_chat_refuses_more_threads_than_its_cap() {
        let workers = settle_worker("topic-cap", Duration::from_millis(10)).await;
        let thread = ThreadId::from("telegram:group:default:-100:group");
        // The settle helper builds a pool capped at ten threads; this test only
        // needs to see the refusal, so it fills the chat with the one worker
        // it already has and lowers the cap through a second pool.
        let capped = WorkerManager::new(
            workers.database.clone(),
            crate::workspace::temp_base("topic-cap-2"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: Duration::from_secs(5),
                settle: Duration::from_millis(10),
                max_threads_per_chat: 1,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        let error = capped
            .dispatch_task(
                thread.clone(),
                EventId(150),
                String::new(),
                "再来一件".to_string(),
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "chat telegram:group:default:-100 already runs 1 threads (w1) and worker.max_threads_per_chat is 1; close or hand back one of them before dispatching another"
        );
    }

    #[tokio::test]
    async fn a_scope_refuses_more_workers_than_its_cap() {
        // One scope, one budget: a busy chat must not eat the whole process.
        let database = Arc::new(Database::in_memory().await.unwrap());
        database
            .create_worker(&WorkerRecord {
                id: "w1".to_string(),
                kind: "task".to_string(),
                thread_id: "telegram:group:default:-100:group".to_string(),
                session_key: "agent:main:worker:w1".to_string(),
                role: "ops".to_string(),
                status: "running".to_string(),
                brief: "盯住这波行情".to_string(),
                name: "盯盘".to_string(),
                trigger_event_id: Some(149),
                scope: crate::scope::OWNER_SCOPE.to_string(),
                last_active_at: 0,
                closed_at: None,
                resume_count: 0,
                close_reason: String::new(),
                owner_sender: String::new(),
                origin: "interactive".to_owned(),
                created_at: 0,
                finished_at: None,
            })
            .await
            .unwrap();
        let workers = WorkerManager::new(
            database,
            crate::workspace::temp_base("scope-cap"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 12,
                max_workers_per_scope: 1,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: Duration::from_secs(5),
                settle: Duration::from_millis(10),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            utc_clock(),
        );
        let error = workers
            .spawn_task(TaskStart {
                thread: ThreadId::from("telegram:group:default:-100:msg%3A150"),
                target: crate::channel::DeliveryTarget::group(
                    crate::channel::Channel::Telegram,
                    "default",
                    "-100",
                ),
                first_message: "## 来源\n消息 #150".to_string(),
                brief: "再看看另一个市场".to_string(),
                name: "看盘".to_string(),
                trigger: EventId(150),
                owner_sender: String::new(),
                workspace: None,
                origin: WorkerOrigin::Interactive,
            })
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "this scope already runs 1 interactive task workers (worker.max_task_workers_per_scope is 1); close or hand back one, or raise the cap"
        );
    }

    #[tokio::test]
    async fn a_declined_event_stays_with_the_other_worker_that_owns_it() {
        let workers = settle_worker("decline-shared", Duration::from_millis(10)).await;
        let thread = ThreadId::from("telegram:group:default:-100:group");
        workers
            .database
            .create_worker(&WorkerRecord {
                id: "w2".to_string(),
                kind: "task".to_string(),
                thread_id: thread.to_string(),
                session_key: "agent:main:worker:w2".to_string(),
                role: "ops".to_string(),
                status: "idle".to_string(),
                brief: "抄底".to_string(),
                name: "抄底".to_string(),
                trigger_event_id: Some(150),
                scope: String::new(),
                last_active_at: 0,
                closed_at: None,
                resume_count: 0,
                close_reason: String::new(),
                owner_sender: String::new(),
                origin: "interactive".to_owned(),
                created_at: 0,
                finished_at: None,
            })
            .await
            .unwrap();
        for worker in ["w1", "w2"] {
            workers
                .database
                .record_worker_event(worker, &thread, EventId(152), Timestamp::from_millis(0))
                .await
                .unwrap();
        }

        let key = crate::channel::SessionKey::from("agent:main:worker:w1");
        let left = workers.decline(&key, &[152], "这不是我的活").await.unwrap();
        assert_eq!(left, "m152 (left to w2, which still owns it)");
        assert_eq!(
            workers.database.owned_worker_events("w2").await.unwrap(),
            vec![EventId(152)],
            "the second worker still owes the user an answer"
        );
        assert_eq!(
            workers
                .database
                .worker_event_status("w1", EventId(152))
                .await
                .unwrap()
                .as_deref(),
            Some("declined")
        );
    }

    #[tokio::test]
    async fn every_worker_on_a_thread_owes_its_messages() {
        let workers = settle_worker("fanout", Duration::from_millis(10)).await;
        let thread = ThreadId::from("telegram:group:default:-100:group");
        workers
            .database
            .create_worker(&WorkerRecord {
                id: "w2".to_string(),
                kind: "task".to_string(),
                thread_id: thread.to_string(),
                session_key: "agent:main:worker:w2".to_string(),
                role: "ops".to_string(),
                status: "running".to_string(),
                brief: "一起盯这波行情".to_string(),
                name: "副手".to_string(),
                trigger_event_id: Some(149),
                scope: String::new(),
                last_active_at: 0,
                closed_at: None,
                resume_count: 0,
                close_reason: String::new(),
                owner_sender: String::new(),
                origin: "interactive".to_owned(),
                created_at: 0,
                finished_at: None,
            })
            .await
            .unwrap();
        workers
            .database
            .subscribe(&thread, "w2", "task")
            .await
            .unwrap();
        let (tx1, mut rx1) = mpsc::channel::<WorkerInput>(8);
        let (tx2, mut rx2) = mpsc::channel::<WorkerInput>(8);
        workers
            .inboxes
            .lock()
            .unwrap()
            .insert("w1".to_string(), tx1);
        workers
            .inboxes
            .lock()
            .unwrap()
            .insert("w2".to_string(), tx2);

        let delivered = workers
            .deliver(&thread, "梭哈中国航天".to_string(), EventId(152), true)
            .await;

        assert_eq!(delivered, 2, "both subscribers got the message");
        assert_eq!(rx1.recv().await.unwrap().text, "梭哈中国航天");
        assert_eq!(rx2.recv().await.unwrap().text, "梭哈中国航天");
        for worker in ["w1", "w2"] {
            assert_eq!(
                workers.database.owned_worker_events(worker).await.unwrap(),
                vec![EventId(152)],
                "{worker} owes the user an answer"
            );
        }
    }

    #[tokio::test]
    async fn joining_a_thread_needs_a_live_worker() {
        let workers = settle_worker("join", Duration::from_millis(10)).await;
        let error = workers
            .join_thread("w9", "看下日志".to_string(), "帮手".to_string())
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(error, "worker w9 does not exist");

        workers
            .database
            .set_worker_status("w1", "closed")
            .await
            .unwrap();
        let error = workers
            .join_thread("w1", "看下日志".to_string(), "帮手".to_string())
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(
            error,
            "worker w1 is closed; only a live thread takes a second worker"
        );
    }

    #[tokio::test]
    async fn a_message_that_arrives_mid_turn_is_seen_before_the_turn_ends() {
        use crate::config::budget::BudgetConfig;
        use crate::config::model_provider::testing::{
            ScriptedModel, text_events, tool_call_events,
        };
        use crate::config::system_prompt::SystemPromptConfig;
        use crate::media::MediaStore;
        use crate::permissions::ToolGroup;
        use crate::system_prompt::SystemPromptManager;
        use crate::tools::{BoxedFuture, Tool, ToolContext, ToolRouter};
        use serde_json::json;
        use tokio::sync::Semaphore;

        struct HoldTool {
            entered: mpsc::Sender<()>,
            release: Arc<Semaphore>,
        }

        impl Tool for HoldTool {
            type Args = serde_json::Value;
            const NAME: &'static str = "hold";
            const GROUP: ToolGroup = ToolGroup::Exec;

            fn description(&self) -> &str {
                "Hold the step open until the test lets go."
            }

            fn system_description(&self) -> &str {
                "Hold the step open until the test lets go."
            }

            fn call<'a>(
                &'a self,
                _args: Self::Args,
                _ctx: ToolContext,
            ) -> BoxedFuture<'a, anyhow::Result<String>> {
                Box::pin(async move {
                    let _ = self.entered.try_send(());
                    let _ = self.release.acquire().await;
                    Ok("held".to_string())
                })
            }
        }

        let model = ScriptedModel::new(vec![
            tool_call_events("c1", "hold", json!({})),
            text_events("收到了"),
        ]);
        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = Arc::new(MediaStore::new(crate::workspace::temp_base("duplex-media")).unwrap());
        let prompts = SystemPromptManager::new(
            &SystemPromptConfig {
                character_path: std::path::PathBuf::from("./characters/default.md"),
            },
            ["worker_task".to_string()],
        )
        .unwrap();
        let mut tools = ToolRouter::new();
        tools.register_builtin_tools().unwrap();
        let (entered_tx, mut entered_rx) = mpsc::channel(1);
        let release = Arc::new(Semaphore::new(0));
        tools
            .register(HoldTool {
                entered: entered_tx,
                release: release.clone(),
            })
            .unwrap();
        let engine = Arc::new(AgentEngine::new(
            model.clone(),
            media,
            tools,
            prompts,
            100,
            BudgetConfig::default(),
        ));
        let workers = WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("duplex-workers"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 4,
                max_workers_per_scope: 10,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 6,
                idle_timeout: Duration::from_secs(5),
                settle: Duration::from_millis(10),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            Clock::utc(),
        );
        workers.attach_engine(engine).unwrap();

        let thread = ThreadId::from("telegram:direct:default:1:dm");
        database
            .create_worker(&WorkerRecord {
                id: "w1".to_string(),
                kind: "task".to_string(),
                thread_id: thread.to_string(),
                session_key: "agent:main:worker:w1".to_string(),
                role: "ops".to_string(),
                status: "dormant".to_string(),
                brief: "看下日志".to_string(),
                name: "看日志".to_string(),
                trigger_event_id: Some(7),
                scope: crate::scope::OWNER_SCOPE.to_string(),
                last_active_at: 0,
                closed_at: None,
                resume_count: 0,
                close_reason: String::new(),
                owner_sender: String::new(),
                origin: "interactive".to_owned(),
                created_at: 0,
                finished_at: None,
            })
            .await
            .unwrap();

        workers
            .resume_task("w1", "先看一眼", crate::scope::OWNER_SCOPE)
            .await
            .unwrap();

        // Wait until the first step is parked inside the tool, then talk to the
        // worker while its turn is still running.
        entered_rx.recv().await.expect("the tool should run");
        let delivered = workers
            .deliver_to("w1", &thread, "插一句".to_string(), EventId(9), false)
            .await;
        assert!(delivered, "a busy worker takes the message into its queue");
        release.add_permits(1);

        let mut status = String::new();
        for _ in 0..500 {
            status = database.worker("w1").await.unwrap().unwrap().status;
            if status == "idle" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(status, "idle", "the turn should have finished");

        let requests = model.requests();
        let seen = requests
            .iter()
            .map(|request| {
                request
                    .messages
                    .iter()
                    .map(|message| message.content.texts().join(""))
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .collect::<Vec<_>>();
        assert!(
            seen[1].contains("插一句"),
            "the steered message belongs to the running turn: {:?}",
            seen
        );
        let key = crate::channel::SessionKey::from("agent:main:worker:w1");
        let turns = database.load_history(&key).await.unwrap().turns.len();
        assert_eq!(turns, 1, "one turn carried both messages");
    }

    #[tokio::test]
    async fn a_scheduled_worker_uses_its_own_pool() {
        // A cron that fires every few minutes must not eat the budget a person
        // waiting for an answer needs, so the two pools are counted apart.
        let database = Arc::new(Database::in_memory().await.unwrap());
        database
            .create_worker(&WorkerRecord {
                id: "w1".to_string(),
                kind: "task".to_string(),
                thread_id: "telegram:group:default:-100:msg%3A1".to_string(),
                session_key: "agent:main:worker:w1".to_string(),
                role: "ops".to_string(),
                status: "running".to_string(),
                brief: "每天看一眼部署".to_string(),
                name: "看部署".to_string(),
                trigger_event_id: Some(1),
                scope: crate::scope::OWNER_SCOPE.to_string(),
                last_active_at: 0,
                closed_at: None,
                resume_count: 0,
                close_reason: String::new(),
                owner_sender: String::new(),
                origin: "scheduled".to_owned(),
                created_at: 0,
                finished_at: None,
            })
            .await
            .unwrap();
        let workers = WorkerManager::new(
            database,
            crate::workspace::temp_base("scheduled-cap"),
            WorkerSettings {
                template: "worker_task".to_string(),
                max_workers: 12,
                max_workers_per_scope: 4,
                max_scheduled_workers: 12,
                max_scheduled_workers_per_scope: 1,
                idle_timeout: Duration::from_secs(5),
                settle: Duration::from_millis(10),
                max_threads_per_chat: 10,
                batch_window: std::time::Duration::ZERO,
                max_batch: 10,
                max_turns_per_min: 0,
                turn_window: std::time::Duration::from_secs(60),
            },
            utc_clock(),
        );

        let scheduled = workers
            .spawn_task(TaskStart {
                thread: ThreadId::from("telegram:group:default:-100:msg%3A2"),
                target: crate::channel::DeliveryTarget::group(
                    crate::channel::Channel::Telegram,
                    "default",
                    "-100",
                ),
                first_message: "## 来源\n消息 #2".to_string(),
                brief: "每天看一眼部署".to_string(),
                name: "看部署".to_string(),
                trigger: EventId(2),
                owner_sender: String::new(),
                workspace: None,
                origin: WorkerOrigin::Scheduled,
            })
            .await
            .unwrap_err();
        assert_eq!(
            scheduled.to_string(),
            "this scope already runs 1 scheduled task workers (worker.max_scheduled_workers_per_scope is 1); close or hand back one, or raise the cap"
        );

        // The interactive pool is untouched, so a person can still be served.
        assert_eq!(
            workers
                .database
                .running_task_count_in_scope_for(crate::scope::OWNER_SCOPE, "interactive")
                .await
                .unwrap(),
            0
        );
    }
}
