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
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Result, anyhow};
use genai::chat::{ChatMessage, ContentPart};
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
use crate::session::{ChannelBinding, Session, SessionSpec};
use crate::tools::message::MessageTool;
use crate::tools::outbound::ChannelOutbound;
use crate::workspace::WorkspacePolicy;

/// What the router is woken for: a platform event, or a worker report.
enum RouterInput {
    /// The event, plus an optional note from the reply-decision judge so the
    /// router sees why an un-mentioned message woke it.
    Event(StoredEvent, Option<String>),
    Report(WorkerReport),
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
        self.tx
            .send(RouterInput::Report(report))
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
    let observed = Arc::new(Mutex::new(VecDeque::new()));
    let window = Duration::from_millis(config.batch_window_ms);
    let max_batch = config.max_batch;
    let template = config.template.clone();

    let task_observed = observed.clone();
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
            rx,
            options,
        )
        .await;
    });

    RouterHandle { tx, observed }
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
    mut rx: mpsc::Receiver<RouterInput>,
    options: RouterOptions,
) {
    let key = router_session_key(&scope);
    let history = match database.load_history(&key).await {
        Ok(history) => history,
        Err(error) => {
            warn!(target: "router", "loading the router transcript failed: {error:#}");
            Default::default()
        }
    };

    let spec = SessionSpec {
        key: key.clone(),
        // The router and every worker share one root on purpose: a worker's
        // output must stay reachable for the router that delivers it, and the
        // layout below the root is the model's to manage.
        workspace_policy: WorkspacePolicy::new(base, Role::Owner),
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
        outbound: Some(Arc::new(ChannelOutbound::new(registry, database.clone()))),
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
            }
        }

        let observed_events: Vec<StoredEvent> = observed
            .lock()
            .map(|mut queue| queue.drain(..).collect())
            .unwrap_or_default();

        if let Err(error) = flush(
            &engine,
            &database,
            &clock,
            &mut session,
            events,
            notes,
            observed_events,
            reports,
            &sink,
            options.reply_decision.as_ref(),
            &options.memory,
        )
        .await
        {
            warn!(target: "router", "flushing a batch failed: {error:#}");
        }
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

    let mut lines = vec!["[observed · 未处理]".to_string()];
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
    if reports.is_empty() {
        return None;
    }
    let mut lines = vec!["[worker reports]".to_string()];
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
    sink: &Arc<dyn OutputSink>,
    reply_decision: Option<&ReplyDecisionConfig>,
    memory: &MemoryConfig,
) -> Result<()> {
    // Observations never wake the router on their own; they only ride along
    // with a batch that an event or a report already triggered.
    if events.is_empty() && reports.is_empty() {
        return Ok(());
    }

    let event_count = events.len();
    let report_count = reports.len();
    let reports_block = report_block(&reports);
    let observations = observed_block(database, &observed).await;
    let (message, carrier, source_event_id, now) = if events.is_empty() {
        let mut parts = Vec::new();
        if let Some(observations) = &observations {
            parts.push(observations.clone());
        }
        if let Some(reports) = &reports_block {
            parts.push(reports.clone());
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

        let Some(source_event_id) = source_event_id else {
            debug!(target: "router", "batch had nothing model-facing; dropped");
            return Ok(());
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
        (ChatMessage::user(text), carrier, Some(source_event_id), now)
    };

    let turn = engine
        .run_turn(session, message, carrier, source_event_id, sink, now)
        .await
        .map_err(|error| anyhow!("router turn failed: {error}"))?;

    if let Some(config) = reply_decision
        && config.self_eval
        && !notes.is_empty()
    {
        self_evaluate(&turn, engine, database, config);
    }

    let turn_idx = session.turn_count();
    if let Err(error) = database.append_turn(session.key(), turn_idx, &turn).await {
        warn!(target: "transcript", "persisting router turn {turn_idx} failed: {error:#}");
    }
    if let Err(error) = database
        .append_call_metrics(session.key(), turn_idx, turn.call_metrics())
        .await
    {
        warn!(target: "usage", "persisting router usage failed: {error:#}");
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
    use crate::scope::OWNER_SCOPE;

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
}
