//! The router (v4): one session per scope, and the only voice on each.
//!
//! Inbound events are queued here instead of being turned into per-session
//! turns. A debounce window (batch_window_ms) and a cap (max_batch) merge
//! bursts into one turn, so a chatty group costs one model call per burst
//! rather than one per message. Only the router holds the message tool; every
//! outbound message goes through it.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use crate::llm::{ChatMessage, ContentPart};
use anyhow::{Result, anyhow};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tracing::{debug, info, warn};

use crate::agent_engine::AgentEngine;
use crate::channel::SessionKey;
use crate::channel::capabilities::{ChannelCapabilities, ReplyMode, StreamMode};
use crate::channel::registry::ChannelRegistry;
use crate::clock::Clock;
use crate::config::memory::MemoryConfig;
use crate::config::reply_decision::ReplyDecisionConfig;
use crate::config::super_agent::SuperAgentConfig;
use crate::context;
use crate::database::Database;
use crate::database::events::{EventQuery, StoredEvent};
use crate::database::traces::RouterBatchRow;
use crate::database::workers::WorkerReport;
use crate::event::{EventId, EventOrigin, Timestamp};
use crate::output::{NullSink, OutputSink};
use crate::permissions::{Mode, Role, ToolGroup};
use crate::projection::{self, Projected, Roster};
use crate::reply_eval::ReplyEvaluator;
use crate::session::history::SessionTurn;
use crate::session::inbox::SharedInbox;
use crate::session::{ChannelBinding, Session, SessionSpec};
use crate::tools::message::MessageTool;
use crate::tools::outbound::{ChannelOutbound, Outbound};
use crate::workspace::{Room, WorkspaceResolver};

/// What the router is woken for: a platform event, a worker report, or events
/// a worker left unanswered.
enum RouterInput {
    /// The event, plus an optional note from the reply-decision judge so the
    /// router sees why an un-mentioned message woke it.
    Event(StoredEvent, Option<String>),
    Report(WorkerReport),
    Unresolved(UnresolvedBatch),
}

/// Events a worker read and left without an exit (no report, decline or
/// handback). They are back with the router, which owes each one an answer or
/// an explicit ignore: silence on both layers is the bug this exists to stop.
#[derive(Clone)]
pub struct UnresolvedBatch {
    pub worker_id: String,
    pub thread: String,
    pub events: Vec<StoredEvent>,
    /// The worker's last words, so the router can tell an answer it forgot to
    /// hand over from an oversight.
    pub excerpt: String,
    /// True once this batch has already been re-enqueued; a second miss is
    /// logged rather than retried forever.
    pub retried: bool,
}

/// How many observations the router may carry between turns. Older ones are
/// dropped first; observations are context, not a durable log.
const MAX_OBSERVED: usize = 60;

/// The queue in front of the router task. Ingest only enqueues; it never waits
/// for the model.
#[derive(Clone)]
pub struct RouterHandle {
    tx: mpsc::Sender<RouterInput>,
    observed: Arc<Mutex<VecDeque<StoredEvent>>>,
    /// What the router reads while a turn is already running. Only progress
    /// reports go here: they never ask the router to act, so nothing is lost
    /// by handing them to the model mid-turn instead of waking a new batch.
    inbox: Arc<SharedInbox>,
    busy: Arc<AtomicBool>,
}

impl RouterHandle {
    /// Remember an event that went straight to a worker. The router does not
    /// run for it, but its next batch shows it as context — the fast path
    /// saves the tool call, not the observation (super-agent.md §3.2).
    pub fn observe(&self, event: StoredEvent) {
        let Ok(mut observed) = self.observed.lock() else {
            return;
        };
        observed.push_back(event);
        while observed.len() > MAX_OBSERVED {
            observed.pop_front();
        }
    }

    pub async fn submit(&self, event: StoredEvent) -> Result<()> {
        self.submit_with_note(event, None).await
    }

    /// Queue an event the soft-trigger judge admitted, with its reason.
    pub async fn submit_with_note(&self, event: StoredEvent, note: Option<String>) -> Result<()> {
        self.tx
            .send(RouterInput::Event(event, note))
            .await
            .map_err(|_| anyhow!("the router task has stopped"))
    }

    /// Wake the router after a worker reported. The report is already in the
    /// database; the queue only carries the wake-up.
    pub async fn submit_report(&self, report: WorkerReport) -> Result<()> {
        // A progress report is context, not a decision: if the router is
        // already thinking, it belongs in the step that comes next.
        if report.intent == "progress" && self.busy.load(Ordering::SeqCst) {
            let line = progress_line(&report);
            match self.inbox.inject(line, None).await {
                Ok(_) => return Ok(()),
                Err(error) => {
                    warn!(target: "router", "injecting a progress report failed: {error:#}");
                }
            }
        }
        self.tx
            .send(RouterInput::Report(report))
            .await
            .map_err(|_| anyhow!("the router task has stopped"))
    }

    /// Events a worker never answered come back here. Each one must be covered
    /// by a message or an ignore in the turn this batch triggers.
    pub async fn submit_unresolved(&self, batch: UnresolvedBatch) -> Result<()> {
        self.tx
            .send(RouterInput::Unresolved(batch))
            .await
            .map_err(|_| anyhow!("the router task has stopped"))
    }
}

/// The transcript key of a scope's router. Scopes are namespaced under the same
/// prefix so a router never collides with a chat session, and every scope gets
/// its own history (docs/memory.md: the log is partitioned by audience).
pub fn router_session_key(scope: &str) -> SessionKey {
    SessionKey::from(format!("{ROUTER_KEY_PREFIX}:{scope}"))
}

/// Every router session key starts here. The bare prefix is the key routers used
/// before scopes existed, and old transcripts still carry it.
pub const ROUTER_KEY_PREFIX: &str = "agent:main:router";

/// Whether a session key belongs to a router, scoped or not.
pub fn is_router_key(key: &str) -> bool {
    match key.strip_prefix(ROUTER_KEY_PREFIX) {
        Some(rest) => rest.is_empty() || rest.starts_with(':'),
        None => false,
    }
}

/// One router per scope, spawned the first time an event resolves to that
/// scope. Scopes are partitions of the audience, so this map is the only
/// long-lived registry of routers that exists.
pub struct RouterRegistry {
    engine: Arc<AgentEngine>,
    database: Arc<Database>,
    registry: Arc<ChannelRegistry>,
    config: SuperAgentConfig,
    base: PathBuf,
    clock: Clock,
    options: RouterOptions,
    routers: Mutex<HashMap<String, RouterHandle>>,
}

/// The knobs a router needs beside its channel-facing config. Bundled because
/// they travel together through the registry, the spawn call and the run loop.
#[derive(Debug, Clone, Default)]
pub struct RouterOptions {
    /// Self-evaluation of replies; `None` when the feature is off.
    pub reply_decision: Option<ReplyDecisionConfig>,
    pub memory: MemoryConfig,
}

impl RouterRegistry {
    /// Build the registry. Nothing is spawned until an event needs a scope, so
    /// a gateway that only ever sees one chat pays for one router.
    pub fn new(
        engine: Arc<AgentEngine>,
        database: Arc<Database>,
        registry: Arc<ChannelRegistry>,
        config: SuperAgentConfig,
        base: PathBuf,
        clock: Clock,
        options: RouterOptions,
    ) -> Self {
        Self {
            engine,
            database,
            registry,
            config,
            base,
            clock,
            options,
            routers: Mutex::new(HashMap::new()),
        }
    }

    /// The router for `scope`, spawning it on first use. The lock is held only
    /// for the map lookup / insert.
    pub fn handle(&self, scope: &str) -> RouterHandle {
        let mut routers = self.routers.lock().expect("router registry mutex poisoned");
        if let Some(handle) = routers.get(scope) {
            return handle.clone();
        }

        let handle = spawn(
            self.engine.clone(),
            self.database.clone(),
            self.registry.clone(),
            &self.config,
            self.base.clone(),
            self.clock,
            scope.to_owned(),
            self.options.clone(),
        );
        routers.insert(scope.to_owned(), handle.clone());
        handle
    }

    /// The scopes that have a live router, for status views and tests.
    pub fn scopes(&self) -> Vec<String> {
        let routers = self.routers.lock().expect("router registry mutex poisoned");
        let mut scopes: Vec<String> = routers.keys().cloned().collect();
        scopes.sort();
        scopes
    }
}

/// A registry without the reply-decision config, for callers that do not run
/// self-evaluation (tests, and a gateway with reply decision off).
pub fn registry(
    engine: Arc<AgentEngine>,
    database: Arc<Database>,
    registry: Arc<ChannelRegistry>,
    config: &SuperAgentConfig,
    base: PathBuf,
    clock: Clock,
) -> Arc<RouterRegistry> {
    Arc::new(RouterRegistry::new(
        engine,
        database,
        registry,
        config.clone(),
        base,
        clock,
        RouterOptions::default(),
    ))
}

/// Spawn one scope's router task. It owns one long-lived session keyed by the
/// scope, so two audiences never share a transcript.
#[allow(clippy::too_many_arguments)]
fn spawn(
    engine: Arc<AgentEngine>,
    database: Arc<Database>,
    registry: Arc<ChannelRegistry>,
    config: &SuperAgentConfig,
    base: PathBuf,
    clock: Clock,
    scope: String,
    options: RouterOptions,
) -> RouterHandle {
    let (tx, rx) = mpsc::channel(256);
    // The task keeps its own sender so a dropped unresolved batch can be
    // re-enqueued after the batch that was supposed to answer it.
    let task_tx = tx.clone();
    let observed = Arc::new(Mutex::new(VecDeque::new()));
    let inbox = SharedInbox::new(
        database.clone(),
        router_session_key(&scope).as_str().to_string(),
    );
    let busy = Arc::new(AtomicBool::new(false));
    let window = Duration::from_millis(config.batch_window_ms);
    let max_batch = config.max_batch;
    let template = config.template.clone();

    let task_observed = observed.clone();
    let task_inbox = inbox.clone();
    let task_busy = busy.clone();
    tokio::spawn(async move {
        run(
            engine,
            database,
            registry,
            base,
            clock,
            template,
            window,
            max_batch,
            scope,
            task_observed,
            task_tx,
            rx,
            options,
            task_inbox,
            task_busy,
        )
        .await;
    });

    RouterHandle {
        tx,
        observed,
        inbox,
        busy,
    }
}

#[allow(clippy::too_many_arguments)]
async fn run(
    engine: Arc<AgentEngine>,
    database: Arc<Database>,
    registry: Arc<ChannelRegistry>,
    base: PathBuf,
    clock: Clock,
    template: String,
    window: Duration,
    max_batch: usize,
    scope: String,
    observed: Arc<Mutex<VecDeque<StoredEvent>>>,
    tx: mpsc::Sender<RouterInput>,
    mut rx: mpsc::Receiver<RouterInput>,
    options: RouterOptions,
    inbox: Arc<SharedInbox>,
    busy: Arc<AtomicBool>,
) {
    let key = router_session_key(&scope);
    let history = match database.load_history(&key).await {
        Ok(history) => history,
        Err(error) => {
            warn!(target: "router", "loading the router transcript failed: {error:#}");
            Default::default()
        }
    };

    // The router sees the scope as one view: every chat workspace in the scope
    // is a root, so a worker's output stays reachable without copying it.
    let workspaces = WorkspaceResolver::new(base, database.clone());
    let view = match workspaces.for_scope(&scope, Room::Router).await {
        Ok(view) => view,
        Err(error) => {
            warn!(target: "router", "resolving the workspace of scope {scope} failed: {error:#}");
            return;
        }
    };
    // One outbound handle for the whole router: the message tool sends through
    // it, and so does the host when it has to relay a worker verbatim itself.
    let outbound: Arc<dyn Outbound> =
        Arc::new(ChannelOutbound::new(registry.clone(), database.clone()));
    let spec = SessionSpec {
        key: key.clone(),
        workspace_policy: view.policy(),
        template,
        mode: Mode::Chat,
        role: Role::Owner,
        binding: ChannelBinding {
            capabilities: ChannelCapabilities::new(StreamMode::Off, ReplyMode::Automatic),
            sender: None,
        },
        groups: vec![
            ToolGroup::Outbound,
            ToolGroup::Supervisor,
            // The router must be able to look at what the user sent, not only
            // route the handle to someone else.
            ToolGroup::Media,
        ],
        speaker: true,
        outbound: Some(outbound.clone()),
        extra_tools: Vec::new(),
    };

    let mut session = match Session::new_with_history(spec, history) {
        Ok(session) => session,
        Err(error) => {
            warn!(target: "router", "building the router session failed: {error:#}");
            return;
        }
    };

    // The session knows its scope, so every tool it calls (memory_recall) and
    // every carrier it builds answers for this audience only.
    session.set_scope(&scope);

    let sink: Arc<dyn OutputSink> = Arc::new(NullSink);
    info!(
        target: "router",
        "router for scope {scope} started (window {window:?}, max batch {max_batch})"
    );

    while let Some(first) = rx.recv().await {
        let mut batch = vec![first];
        while batch.len() < max_batch {
            match timeout(window, rx.recv()).await {
                Ok(Some(next)) => batch.push(next),
                Ok(None) => break,
                Err(_) => break,
            }
        }

        let mut events = Vec::new();
        let mut reports = Vec::new();
        let mut unresolved = Vec::new();
        let mut notes = Vec::new();
        for input in batch {
            match input {
                RouterInput::Event(event, note) => {
                    if let Some(note) = note {
                        notes.push((event.id, note));
                    }
                    events.push(event);
                }
                RouterInput::Report(report) => reports.push(report),
                RouterInput::Unresolved(batch) => unresolved.push(batch),
            }
        }

        let observed_events: Vec<StoredEvent> = observed
            .lock()
            .map(|mut queue| queue.drain(..).collect())
            .unwrap_or_default();

        // A merge can move the scope home while this router lives, so refresh
        // the view before every batch. A failure keeps the previous view.
        match workspaces.for_scope(&scope, Room::Router).await {
            Ok(view) => {
                if let Err(error) = session.set_workspace(&view.policy()) {
                    warn!(target: "router", "refreshing the workspace of scope {scope} failed: {error:#}");
                }
            }
            Err(error) => {
                warn!(target: "router", "re-resolving the workspace of scope {scope} failed: {error:#}");
            }
        }

        busy.store(true, Ordering::SeqCst);
        let affected: Vec<u64> = events.iter().map(|event| event.id.0).collect();
        if let Err(error) = flush(
            &engine,
            &database,
            &clock,
            &mut session,
            events,
            notes,
            observed_events,
            reports,
            unresolved,
            &sink,
            &tx,
            options.reply_decision.as_ref(),
            &options.memory,
            Some(&inbox),
        )
        .await
        {
            // The batch is gone with the turn, so name the events it carried:
            // otherwise a failed turn silently swallows what the user said.
            warn!(
                target: "router",
                "flushing a batch failed (events {affected:?}): {error:#}"
            );
        }
        busy.store(false, Ordering::SeqCst);
    }

    info!(target: "router", "router for scope {scope} stopped");
}

/// The newest segments of one scope, rendered for the carrier. Best effort:
/// a memory failure must never cost a turn.
async fn folded_memory(
    database: &Arc<Database>,
    scope: &str,
    memory: &MemoryConfig,
) -> Option<String> {
    if memory.carry_segments == 0 {
        return None;
    }

    match database.recent_segments(scope, memory.carry_segments).await {
        Ok(segments) => crate::memory::carry_block(&segments),
        Err(error) => {
            warn!(target: "router", "loading folded memory for {scope} failed: {error:#}");
            None
        }
    }
}

/// What is known about the people speaking in this batch. Profiles are global,
/// so this never depends on the scope — only on who is talking. Best effort:
/// a profile failure must never cost a turn.
async fn people_block(
    database: &Arc<Database>,
    events: &[StoredEvent],
    roster: &Roster,
    memory: &MemoryConfig,
) -> Option<String> {
    if memory.carry_facts == 0 || memory.carry_people == 0 {
        return None;
    }

    // Newest speaker first: a batch is oldest-first, and the people who just
    // talked are the ones a profile is about.
    let mut refs: Vec<String> = Vec::new();
    for actor in projection::sender_refs(events).into_iter().rev() {
        let reference = actor.as_str().to_string();
        if !refs.contains(&reference) {
            refs.push(reference);
        }
        if refs.len() >= memory.carry_people {
            break;
        }
    }
    if refs.is_empty() {
        return None;
    }

    let rows = match database.person_facts(&refs, memory.carry_facts).await {
        Ok(rows) => rows,
        Err(error) => {
            warn!(target: "router", "loading the profiles of a batch failed: {error:#}");
            return None;
        }
    };

    let names: std::collections::HashMap<String, String> = roster
        .entries()
        .map(|(actor, name)| (actor.as_str().to_string(), name.to_string()))
        .collect();

    crate::memory::people_block(&rows, &names)
}

/// The context block for events that went straight to a worker. The router
/// did not act on them, but it must not be blind to them either.
async fn observed_block(database: &Arc<Database>, observed: &[StoredEvent]) -> Option<String> {
    if observed.is_empty() {
        return None;
    }
    let refs = projection::sender_refs(observed);
    let roster = match database.roster_for(&refs).await {
        Ok(roster) => roster,
        Err(error) => {
            warn!(target: "router", "resolving the observed roster failed: {error:#}");
            Roster::default()
        }
    };

    let mut lines = vec!["[observed · 已交给你的分身]".to_string()];
    for stored in observed {
        let EventOrigin::Platform(platform) = &stored.event.origin else {
            continue;
        };
        let who = roster
            .name(&platform.envelope.sender)
            .unwrap_or_else(|| platform.envelope.sender.as_str());
        let mut text = stored.event.plain_text().replace('\n', " ");
        if text.chars().count() > 160 {
            text = text.chars().take(160).collect::<String>() + "…";
        }
        lines.push(format!("- m{} {}: {}", stored.id.0, who, text));
    }
    (lines.len() > 1).then(|| lines.join("\n"))
}

fn report_block(reports: &[WorkerReport]) -> Option<String> {
    let reports: Vec<&WorkerReport> = reports
        .iter()
        .filter(|report| report.intent != "progress")
        .collect();
    if reports.is_empty() {
        return None;
    }
    let mut lines = vec!["[你的分身交回的结果]".to_string()];
    for report in reports {
        let mut line = format!(
            "- {} (thread {}) intent={} digest={}",
            report.worker_id, report.thread_id, report.intent, report.digest
        );
        if !report.refs.is_empty() {
            line.push_str(&format!(" refs={}", report.refs.join(",")));
        }
        lines.push(line);
    }
    Some(lines.join("\n"))
}

/// A worker's mid-task word. Nothing is settled by it, so the events it talks
/// about are still owed an answer: the router may speak about the progress, but
/// it must not treat it as the result.
fn progress_block(reports: &[WorkerReport]) -> Option<String> {
    let reports: Vec<&WorkerReport> = reports
        .iter()
        .filter(|report| report.intent == "progress")
        .collect();
    if reports.is_empty() {
        return None;
    }
    let mut lines = vec![PROGRESS_HEADER.to_string()];
    for report in reports {
        lines.push(progress_entry(report));
    }
    Some(lines.join("\n"))
}

/// The block header both copies share: a batch block and a mid-turn injection
/// must read the same, or the router would treat one of them as a result.
const PROGRESS_HEADER: &str = "[分身的进度 · 还没结账]\n这些只是过程，不是结果：用户问了什么仍然由你来答，除非进度本身就是用户要的答案。";

fn progress_entry(report: &WorkerReport) -> String {
    format!(
        "- {} (thread {}) {}",
        report.worker_id, report.thread_id, report.digest
    )
}

/// One progress report rendered on its own, for the copy that arrives while the
/// router is already in a turn. Same wording as the batch block so the router
/// cannot tell the two apart.
fn progress_line(report: &WorkerReport) -> String {
    format!("{PROGRESS_HEADER}\n{}", progress_entry(report))
}

/// Events a worker read and never brought to an exit. The router owes each of
/// them an answer or an ignore this turn; the host checks that it does.
fn unresolved_block(batches: &[UnresolvedBatch]) -> Option<String> {
    if batches.is_empty() {
        return None;
    }
    let mut lines = vec!["[没被接住的事件 · 本轮必须处理]".to_string()];
    for batch in batches {
        let ids = batch
            .events
            .iter()
            .map(|event| format!("m{}", event.id.0))
            .collect::<Vec<_>>()
            .join(", ");
        if ids.is_empty() {
            continue;
        }
        let first = batch.events.first().map(|event| {
            let mut text = event.event.plain_text().replace('\n', " ");
            if text.chars().count() > 120 {
                text = text.chars().take(120).collect::<String>() + "…";
            }
            text
        });
        let tail = if batch.excerpt.trim().is_empty() {
            String::new()
        } else {
            let mut excerpt = batch.excerpt.trim().replace('\n', " ");
            if excerpt.chars().count() > 200 {
                excerpt = excerpt.chars().take(200).collect::<String>() + "…";
            }
            format!("；它最后说：{excerpt}")
        };
        lines.push(format!(
            "- 分身 {} 看完了 {ids}{}，没有回复也没有交回{tail}",
            batch.worker_id,
            first.map(|text| format!("「{text}」")).unwrap_or_default()
        ));
    }
    (lines.len() > 1).then(|| lines.join("\n"))
}

/// Up to three sleeping tasks in this scope that this batch might be
/// continuing: the ones on the batch's own threads first, then the most
/// recently active. The router decides whether to wake one, ask, or ignore.
async fn dormant_block(
    database: &Arc<Database>,
    scope: &str,
    threads: &[crate::thread::ThreadId],
    clock: &Clock,
    limit: usize,
) -> Option<String> {
    let mut workers = match database.dormant_workers_for_scope(scope, 20).await {
        Ok(workers) => workers,
        Err(error) => {
            warn!(target: "router", "listing sleeping tasks failed: {error:#}");
            return None;
        }
    };
    if workers.is_empty() {
        return None;
    }
    workers.sort_by_key(|worker| {
        let here = threads
            .iter()
            .any(|thread| thread.as_str() == worker.thread_id);
        (!here, std::cmp::Reverse(worker.last_active_at))
    });

    let now = clock.now().unix_timestamp();
    let mut lines = vec!["[这个 scope 里睡着的任务]".to_string()];
    for worker in workers.into_iter().take(limit) {
        let latest = database
            .reports_by_worker(&worker.id, 1)
            .await
            .ok()
            .and_then(|mut reports| reports.pop());
        let digest = latest
            .map(|report| preview(&report.digest.replace('\n', " "), 80))
            .filter(|digest| !digest.is_empty())
            .unwrap_or_else(|| "没交回结论".to_string());
        let name = if worker.name.trim().is_empty() {
            preview(&worker.brief, 20)
        } else {
            worker.name.clone()
        };
        let here = threads
            .iter()
            .any(|thread| thread.as_str() == worker.thread_id);
        let place = if here { "这里" } else { "另一个会话" };
        lines.push(format!(
            "- {}「{}」上次：{}（{}，{}）",
            worker.id,
            name,
            digest,
            ago_text(now - worker.last_active_at),
            place
        ));
    }
    Some(lines.join("\n"))
}

fn preview(text: &str, limit: usize) -> String {
    let text = text.trim();
    let mut out: String = text.chars().take(limit).collect();
    if text.chars().count() > limit {
        out.push('…');
    }
    out
}

/// Coarse relative time for the batch index; a task asleep for days is common
/// enough that exact minutes stop mattering.
pub(crate) fn ago_text(seconds: i64) -> String {
    match seconds {
        s if s < 60 => "刚刚".to_string(),
        s if s < 3_600 => format!("{} 分钟前", s / 60),
        s if s < 86_400 => format!("{} 小时前", s / 3_600),
        _ => format!("{} 天前", seconds / 86_400),
    }
}

#[allow(clippy::too_many_arguments)]
async fn flush(
    engine: &Arc<AgentEngine>,
    database: &Arc<Database>,
    clock: &Clock,
    session: &mut Session,
    events: Vec<StoredEvent>,
    notes: Vec<(EventId, String)>,
    observed: Vec<StoredEvent>,
    reports: Vec<WorkerReport>,
    unresolved: Vec<UnresolvedBatch>,
    sink: &Arc<dyn OutputSink>,
    tx: &mpsc::Sender<RouterInput>,
    reply_decision: Option<&ReplyDecisionConfig>,
    memory: &MemoryConfig,
    inbox: Option<&SharedInbox>,
) -> Result<()> {
    // Observations never wake the router on their own; they only ride along
    // with a batch that an event, a report or an unresolved batch already
    // triggered.
    if events.is_empty() && reports.is_empty() && unresolved.is_empty() {
        return Ok(());
    }

    let event_count = events.len();
    let report_count = reports.len();
    let reports_block = report_block(&reports);
    let progress = progress_block(&reports);
    let unresolved_block = unresolved_block(&unresolved);
    let observations = observed_block(database, &observed).await;
    let (message, carrier, source_event_id, now) = if events.is_empty() {
        let mut parts = Vec::new();
        if let Some(unresolved_block) = &unresolved_block {
            parts.push(unresolved_block.clone());
        }
        if let Some(reports) = &reports_block {
            parts.push(reports.clone());
        }
        if let Some(progress) = &progress {
            parts.push(progress.clone());
        }
        if let Some(observations) = &observations {
            parts.push(observations.clone());
        }
        let text = parts.join("\n\n");
        let now = Timestamp::from_millis(clock.now().unix_timestamp() * 1000);
        (ChatMessage::user(text), None, None, now)
    } else {
        let refs = projection::sender_refs(&events);
        let roster = match database.roster_for(&refs).await {
            Ok(roster) => roster,
            Err(error) => {
                warn!(target: "router", "resolving the roster failed: {error:#}");
                Roster::default()
            }
        };

        // The batch inlines only the head of each message; the id in that
        // head is the next hop. Resolve the worker handling each trigger now
        // so the header can carry it, exactly like read_trigger does.
        let mut workers: std::collections::HashMap<EventId, String> =
            std::collections::HashMap::new();
        let mut threads: Vec<crate::thread::ThreadId> = Vec::new();
        for stored in &events {
            if let Some(thread) = crate::thread::thread_of(&stored.event)
                && !threads.contains(&thread)
            {
                threads.push(thread);
            }
        }
        for thread in &threads {
            match database.live_workers_for(thread).await {
                Ok(live) => {
                    for worker in live {
                        if let Some(trigger) = worker.trigger_event_id {
                            workers
                                .entry(EventId(trigger as u64))
                                .or_insert_with(|| worker.id.clone());
                        }
                    }
                }
                Err(error) => {
                    warn!(target: "router", "resolving live workers on {thread} failed: {error:#}");
                }
            }
        }

        let Projected {
            message,
            source_event_id,
        } = projection::project_bounded(&events, &roster, None, &workers, clock);

        // Runtime events (a cron reminder, a job notice) carry their body and
        // no platform envelope, so the projection — which only knows how to
        // render messages a person sent — yields nothing for them. They are
        // still things the router has to see, so render their bodies here
        // rather than dropping the whole batch.
        let (message, source_event_id) = match source_event_id {
            Some(id) => (message, id),
            None => {
                let parts: Vec<String> = events
                    .iter()
                    .filter_map(|stored| match &stored.event.origin {
                        EventOrigin::Runtime(runtime) => Some(format!(
                            "[系统事件 · {:?}]\n{}",
                            runtime.kind,
                            runtime.body.trim()
                        )),
                        EventOrigin::Platform(_) => None,
                    })
                    .collect();
                let Some(first) = events.first() else {
                    debug!(target: "router", "batch had nothing model-facing; dropped");
                    return Ok(());
                };
                if parts.is_empty() {
                    debug!(target: "router", "batch had nothing model-facing; dropped");
                    return Ok(());
                }
                (ChatMessage::user(parts.join("\n\n")), first.id)
            }
        };

        // Folded memory rides in the carrier, never in the stable prefix: it
        // changes whenever a segment closes, and only the tail may carry that.
        let folded = folded_memory(database, &session.scope(), memory).await;
        let people = people_block(database, &events, &roster, memory).await;
        let carrier = context::carrier_with_memory(
            &events,
            &roster,
            session.turn_count(),
            clock,
            folded.as_deref(),
            people.as_deref(),
        );
        let now = events
            .iter()
            .find_map(|stored| match &stored.event.origin {
                EventOrigin::Platform(platform) => Some(platform.envelope.date),
                EventOrigin::Runtime(_) => None,
            })
            .unwrap_or_else(Timestamp::now);

        let mut text = message.content.texts().join("\n");
        if !notes.is_empty() {
            text.push_str("\n\n[reply decision]");
            for (id, note) in &notes {
                text.push_str(&format!("\n- m{}: {note}", id.0));
            }
        }
        if let Some(observations) = &observations {
            text.push_str("\n\n");
            text.push_str(observations);
        }
        if let Some(reports) = &reports_block {
            text.push_str("\n\n");
            text.push_str(reports);
        }
        if let Some(progress) = &progress {
            text.push_str("\n\n");
            text.push_str(progress);
        }
        if let Some(unresolved_block) = &unresolved_block {
            text.push_str("\n\n");
            text.push_str(unresolved_block);
        }
        if let Some(sleeping) = dormant_block(database, &session.scope(), &threads, clock, 3).await
        {
            text.push_str("\n\n");
            text.push_str(&sleeping);
        }
        (ChatMessage::user(text), carrier, Some(source_event_id), now)
    };

    let turn = engine
        .run_turn_with_inbox(session, message, carrier, source_event_id, sink, now, inbox)
        .await
        .map_err(|error| anyhow!("router turn failed: {error}"))?;

    // The host checks the turn rather than trusting it: no unresolved event is
    // allowed to fall through unanswered.
    enforce(&unresolved, &turn, database, tx).await;

    if let Some(config) = reply_decision
        && config.self_eval
        && !notes.is_empty()
    {
        self_evaluate(&turn, engine, database, config);
    }

    let turn_idx = match database.append_turn(session.key(), &turn).await {
        Ok(turn_idx) => turn_idx,
        Err(error) => {
            warn!(
                target: "transcript",
                "persisting router turn for `{}` failed: {error:#}",
                session.key().as_str()
            );
            session.turn_count()
        }
    };
    if let Err(error) = database
        .append_call_metrics(session.key(), turn_idx, turn.call_metrics())
        .await
    {
        warn!(target: "usage", "persisting router usage failed: {error:#}");
    }
    if let Some(inbox) = inbox
        && let Err(error) = inbox.commit().await
    {
        warn!(target: "router", "forgetting delivered messages failed: {error:#}");
    }
    let outbound = turn
        .steps()
        .iter()
        .rev()
        .find(|step| step.data().role.to_string() == "Assistant")
        .map(|step| step.data().content.texts().join(""))
        .unwrap_or_default();
    let model = turn
        .call_metrics()
        .first()
        .map(|metric| metric.model.clone())
        .unwrap_or_default();

    if let Err(error) = database
        .append_turn_meta(session.key(), turn_idx, &turn)
        .await
    {
        warn!(target: "transcript", "persisting router turn trace failed: {error:#}");
    }
    let batch = RouterBatchRow {
        id: 0,
        at: Timestamp::now().as_millis(),
        event_count,
        report_count,
        outbound,
        model,
    };
    if let Err(error) = database.append_router_batch(&batch).await {
        warn!(target: "router", "persisting router batch failed: {error:#}");
    }
    session.append_turn(turn);

    Ok(())
}

/// The host's own check on a router turn, so a mistake in the prompt cannot
/// swallow a message again. Every unresolved event is accounted for by a
/// message or an explicit ignore, and comes back once when it is not.
async fn enforce(
    unresolved: &[UnresolvedBatch],
    turn: &SessionTurn,
    database: &Arc<Database>,
    tx: &mpsc::Sender<RouterInput>,
) {
    let delivered = delivered_texts(turn);
    let ignored = ignored_events(turn);
    for batch in unresolved {
        if batch.events.is_empty() {
            continue;
        }
        let covered =
            !delivered.is_empty() || batch.events.iter().all(|event| ignored.contains(&event.id));
        if covered {
            continue;
        }
        if !batch.retried {
            let again = UnresolvedBatch {
                retried: true,
                ..batch.clone()
            };
            if tx.send(RouterInput::Unresolved(again)).await.is_err() {
                warn!(target: "router", "re-queueing unresolved events failed: the router stopped");
            }
            continue;
        }
        warn!(
            target: "router",
            "unresolved events from worker {} were dropped twice",
            batch.worker_id
        );
        for event in &batch.events {
            if let Err(error) = database
                .append_reply_decision(
                    event.id.0 as i64,
                    &batch.thread,
                    "worker_unresolved",
                    "unresolved_dropped",
                    false,
                    None,
                    "the router neither answered nor ignored this event",
                )
                .await
            {
                warn!(target: "reply", "recording a dropped event failed: {error:#}");
            }
        }
    }
}

/// The texts the router really delivered this turn: a message tool call whose
/// response carries the success prefix. Claiming to have sent is not sending.
fn delivered_texts(turn: &SessionTurn) -> Vec<String> {
    let sent: HashSet<&str> = turn
        .steps()
        .iter()
        .flat_map(|step| step.data().content.iter())
        .filter_map(|part| match part {
            ContentPart::ToolResponse(response)
                if response.content.starts_with(MessageTool::SENT_PREFIX) =>
            {
                Some(response.call_id.as_str())
            }
            _ => None,
        })
        .collect();

    let mut texts = Vec::new();
    for step in turn.steps() {
        for part in step.data().content.iter() {
            let ContentPart::ToolCall(call) = part else {
                continue;
            };
            if call.fn_name != "message" || !sent.contains(call.call_id.as_str()) {
                continue;
            }
            let Some(object) = call.fn_arguments.as_object() else {
                continue;
            };
            if object.get("action").and_then(|value| value.as_str()) != Some("send") {
                continue;
            }
            if let Some(text) = object.get("text").and_then(|value| value.as_str()) {
                texts.push(text.to_string());
            }
        }
    }
    texts
}

/// The events the router explicitly triaged with a successful `ignore`.
fn ignored_events(turn: &SessionTurn) -> HashSet<EventId> {
    let succeeded: HashSet<&str> = turn
        .steps()
        .iter()
        .flat_map(|step| step.data().content.iter())
        .filter_map(|part| match part {
            ContentPart::ToolResponse(response) if response.content.starts_with("ignored") => {
                Some(response.call_id.as_str())
            }
            _ => None,
        })
        .collect();

    let mut ignored = HashSet::new();
    for step in turn.steps() {
        for part in step.data().content.iter() {
            let ContentPart::ToolCall(call) = part else {
                continue;
            };
            if call.fn_name != "ignore" || !succeeded.contains(call.call_id.as_str()) {
                continue;
            }
            let Some(object) = call.fn_arguments.as_object() else {
                continue;
            };
            let Some(ids) = object.get("event_ids").and_then(|value| value.as_array()) else {
                continue;
            };
            for id in ids {
                if let Some(id) = id.as_u64() {
                    ignored.insert(EventId(id));
                }
            }
        }
    }
    ignored
}
/// Score each reply the router actually delivered on a judge-admitted turn.
/// Best effort: one detached task per thread, failures only logged.
fn self_evaluate(
    turn: &SessionTurn,
    engine: &Arc<AgentEngine>,
    database: &Arc<Database>,
    config: &ReplyDecisionConfig,
) {
    let mut delivered: HashMap<String, String> = HashMap::new();
    let sent: HashSet<&str> = turn
        .steps()
        .iter()
        .flat_map(|step| step.data().content.iter())
        .filter_map(|part| match part {
            ContentPart::ToolResponse(response)
                if response.content.starts_with(MessageTool::SENT_PREFIX) =>
            {
                Some(response.call_id.as_str())
            }
            _ => None,
        })
        .collect();

    for step in turn.steps() {
        for part in step.data().content.iter() {
            let ContentPart::ToolCall(call) = part else {
                continue;
            };
            if call.fn_name != "message" || !sent.contains(call.call_id.as_str()) {
                continue;
            }
            let Some(object) = call.fn_arguments.as_object() else {
                continue;
            };
            if object.get("action").and_then(|value| value.as_str()) != Some("send") {
                continue;
            }
            let text = object
                .get("text")
                .and_then(|value| value.as_str())
                .unwrap_or_default();
            let thread = object
                .get("thread")
                .and_then(|value| value.as_str())
                .unwrap_or_default();
            if text.is_empty() || thread.is_empty() {
                continue;
            }
            // A turn may send several messages to one thread; score the last.
            delivered.insert(thread.to_string(), text.to_string());
        }
    }

    if delivered.is_empty() {
        return;
    }

    let evaluator = ReplyEvaluator::new(engine.model(), config.clone());
    for (thread, reply) in delivered {
        let evaluator = evaluator.clone();
        let database = database.clone();
        tokio::spawn(async move {
            let rows = database
                .list_events(EventQuery {
                    thread: Some(thread.clone()),
                    limit: 4,
                    ..Default::default()
                })
                .await;
            let mut recent = match rows {
                Ok((_, recent)) => recent,
                Err(error) => {
                    debug!(target: "reply", "self-eval could not load {thread}: {error:#}");
                    return;
                }
            };
            recent.reverse();
            let Some(evaluation) = evaluator.evaluate(&thread, &recent, &reply).await else {
                return;
            };
            match database
                .append_reply_evaluation(&thread, &reply, evaluation.score, &evaluation.reason)
                .await
            {
                Ok(_) => info!(
                    target: "reply",
                    "self-eval {thread}: {:.2} — {}",
                    evaluation.score,
                    evaluation.reason
                ),
                Err(error) => {
                    warn!(target: "reply", "storing self-eval for {thread} failed: {error:#}")
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::workers::WorkerRecord;
    use crate::scope::OWNER_SCOPE;
    use crate::thread::ThreadId;

    #[test]
    fn each_scope_gets_its_own_router_key() {
        assert_eq!(
            router_session_key(OWNER_SCOPE).as_str(),
            "agent:main:router:owner"
        );
        assert_eq!(
            router_session_key("dm:person_a").as_str(),
            "agent:main:router:dm:person_a"
        );
        assert_ne!(
            router_session_key("dm:person_a"),
            router_session_key("dm:person_b")
        );
    }

    #[test]
    fn progress_gets_its_own_block_and_never_a_result_block() {
        let progress = WorkerReport {
            id: 1,
            worker_id: "w1".to_string(),
            thread_id: "t".to_string(),
            intent: "progress".to_string(),
            digest: "仓库翻到了，还在找截图".to_string(),
            refs: Vec::new(),
            created_at: 0,
        };
        let done = WorkerReport {
            intent: "done".to_string(),
            digest: "截图在 png，动效见 README".to_string(),
            ..progress.clone()
        };

        assert_eq!(
            report_block(std::slice::from_ref(&progress)),
            None,
            "a progress report must not read as a result"
        );
        let block = progress_block(std::slice::from_ref(&progress)).expect("progress block");
        assert_eq!(
            block,
            "[分身的进度 · 还没结账]\n这些只是过程，不是结果：用户问了什么仍然由你来答，除非进度本身就是用户要的答案。\n- w1 (thread t) 仓库翻到了，还在找截图"
        );
        assert_eq!(
            progress_block(std::slice::from_ref(&done)),
            None,
            "a result is not progress"
        );
        assert_eq!(
            report_block(&[done]).unwrap(),
            "[你的分身交回的结果]\n- w1 (thread t) intent=done digest=截图在 png，动效见 README"
        );
    }

    fn sleeping(id: &str, thread: &ThreadId, name: &str, seen: i64) -> WorkerRecord {
        WorkerRecord {
            id: id.to_string(),
            kind: "task".to_string(),
            thread_id: thread.to_string(),
            session_key: format!("agent:main:worker:{id}"),
            role: "ops".to_string(),
            status: "running".to_string(),
            brief: "查一下这件事".to_string(),
            name: name.to_string(),
            trigger_event_id: Some(1),
            created_at: seen,
            finished_at: None,
            scope: String::new(),
            last_active_at: 0,
            closed_at: None,
            resume_count: 0,
            close_reason: String::new(),
            owner_sender: String::new(),
            origin: "interactive".to_owned(),
        }
    }

    async fn put_to_sleep(db: &Database, worker: &WorkerRecord, scope: &str, seen: i64) {
        db.create_worker(worker).await.unwrap();
        db.sleep_worker(&worker.id, scope, Timestamp::from_millis(seen))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn sleeping_tasks_on_the_batch_thread_come_first() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let here = ThreadId::from("qq:group:default:g:group");
        let elsewhere = ThreadId::from("qq:group:default:other:group");
        put_to_sleep(&db, &sleeping("w1", &here, "旧任务", 1_000), "s", 1_000).await;
        put_to_sleep(
            &db,
            &sleeping("w2", &elsewhere, "别处的任务", 5_000),
            "s",
            5_000,
        )
        .await;
        put_to_sleep(&db, &sleeping("w3", &here, "新任务", 3_000), "s", 3_000).await;
        db.append_worker_report(
            "w1",
            &here,
            "done",
            "查到了：没有回归\n结论见文件",
            &[],
            Timestamp::from_millis(1_100),
        )
        .await
        .unwrap();

        let block = dormant_block(&db, "s", &[here], &Clock::utc(), 3)
            .await
            .expect("a block");

        assert!(block.starts_with("[这个 scope 里睡着的任务]"), "{block}");
        let lines: Vec<&str> = block.lines().collect();
        assert_eq!(lines.len(), 4, "{block}");
        assert!(lines[1].starts_with("- w3「新任务」"), "{block}");
        assert!(lines[2].starts_with("- w1「旧任务」"), "{block}");
        assert!(lines[3].starts_with("- w2「别处的任务」"), "{block}");
        assert!(lines[2].contains("查到了：没有回归 结论见文件"), "{block}");
        assert!(lines[2].contains("这里"), "{block}");
        assert!(lines[3].contains("另一个会话"), "{block}");
    }

    #[tokio::test]
    async fn sleeping_tasks_in_another_scope_are_not_indexed() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let thread = ThreadId::from("qq:group:default:g:group");
        put_to_sleep(
            &db,
            &sleeping("w1", &thread, "别人的任务", 1_000),
            "other",
            1_000,
        )
        .await;

        assert!(
            dormant_block(&db, "s", &[thread], &Clock::utc(), 3)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn the_index_stops_at_three_tasks() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let thread = ThreadId::from("qq:group:default:g:group");
        for (index, id) in ["w1", "w2", "w3", "w4"].into_iter().enumerate() {
            let seen = 1_000 + index as i64;
            put_to_sleep(&db, &sleeping(id, &thread, id, seen), "s", seen).await;
        }

        let block = dormant_block(&db, "s", &[thread], &Clock::utc(), 3)
            .await
            .expect("a block");
        assert_eq!(block.lines().count(), 4, "{block}");
        assert!(block.contains("- w4「w4」"), "{block}");
        assert!(!block.contains("- w1「w1」"), "{block}");
    }

    #[test]
    fn only_router_keys_look_like_routers() {
        assert!(is_router_key("agent:main:router:owner"));
        assert!(is_router_key(
            "agent:main:router:chat:telegram:group:main:-100"
        ));
        assert!(is_router_key("agent:main:router"));
        assert!(!is_router_key("agent:main:worker:w1"));
        assert!(!is_router_key("agent:main:routerx"));
        assert!(!is_router_key("agent:main:rout"));
    }
    fn a_report(intent: &str) -> WorkerReport {
        WorkerReport {
            id: 1,
            worker_id: "w1".to_string(),
            thread_id: "qq:group:default:1:msg%3A9".to_string(),
            intent: intent.to_string(),
            digest: "看完了，正在写总结".to_string(),
            refs: Vec::new(),
            created_at: 0,
        }
    }

    fn handle(database: Arc<Database>, busy: bool) -> (RouterHandle, mpsc::Receiver<RouterInput>) {
        let (tx, rx) = mpsc::channel(8);
        (
            RouterHandle {
                tx,
                observed: Arc::new(Mutex::new(VecDeque::new())),
                inbox: SharedInbox::new(database, "agent:main:router:owner"),
                busy: Arc::new(AtomicBool::new(busy)),
            },
            rx,
        )
    }

    #[tokio::test]
    async fn a_progress_report_reaches_a_busy_router_without_waking_it() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let (router, mut rx) = handle(database.clone(), true);
        router.submit_report(a_report("progress")).await.unwrap();
        assert!(
            rx.try_recv().is_err(),
            "a busy router is not woken for a progress report"
        );
        assert_eq!(
            database
                .pending_count("agent:main:router:owner", crate::database::inbox::STEP)
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn an_idle_router_is_woken_by_a_progress_report() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let (router, mut rx) = handle(database.clone(), false);
        router.submit_report(a_report("progress")).await.unwrap();
        assert!(
            matches!(rx.try_recv(), Ok(RouterInput::Report(_))),
            "an idle router takes the report as a batch"
        );
    }

    #[tokio::test]
    async fn a_result_report_always_wakes_the_router() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let (router, mut rx) = handle(database.clone(), true);
        router.submit_report(a_report("done")).await.unwrap();
        assert!(
            matches!(rx.try_recv(), Ok(RouterInput::Report(_))),
            "a result still needs a batch of its own"
        );
    }

    #[test]
    fn a_progress_line_matches_the_batch_block_wording() {
        let line = progress_line(&a_report("progress"));
        assert!(line.starts_with("[分身的进度 · 还没结账]"));
        assert!(line.ends_with("- w1 (thread qq:group:default:1:msg%3A9) 看完了，正在写总结"));
    }
}
