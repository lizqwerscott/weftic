//! The router (v4): one global session that is the only voice.
//!
//! Inbound events are queued here instead of being turned into per-session
//! turns. A debounce window (batch_window_ms) and a cap (max_batch) merge
//! bursts into one turn, so a chatty group costs one model call per burst
//! rather than one per message. Only the router holds the message tool; every
//! outbound message goes through it.

use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Result, anyhow};
use genai::chat::ChatMessage;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tracing::{debug, info, warn};

use crate::agent_engine::AgentEngine;
use crate::channel::SessionKey;
use crate::channel::capabilities::{ChannelCapabilities, ReplyMode, StreamMode};
use crate::channel::registry::ChannelRegistry;
use crate::clock::Clock;
use crate::config::super_agent::SuperAgentConfig;
use crate::context;
use crate::database::Database;
use crate::database::events::StoredEvent;
use crate::database::traces::RouterBatchRow;
use crate::database::workers::WorkerReport;
use crate::event::{EventId, EventOrigin, Timestamp};
use crate::output::{NullSink, OutputSink};
use crate::permissions::{Mode, Role, ToolGroup};
use crate::projection::{self, Projected, Roster};
use crate::session::{ChannelBinding, Session, SessionSpec};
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

/// Spawn the router task. It owns one long-lived session; its transcript is
/// keyed by a synthetic key so it never collides with a chat session.
pub fn spawn(
    engine: Arc<AgentEngine>,
    database: Arc<Database>,
    registry: Arc<ChannelRegistry>,
    config: &SuperAgentConfig,
    base: PathBuf,
    clock: Clock,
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
            task_observed,
            rx,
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
    observed: Arc<Mutex<VecDeque<StoredEvent>>>,
    mut rx: mpsc::Receiver<RouterInput>,
) {
    let key = SessionKey::from("agent:main:router");
    let history = match database.load_history(&key).await {
        Ok(history) => history,
        Err(error) => {
            warn!(target: "router", "loading the router transcript failed: {error:#}");
            Default::default()
        }
    };

    let spec = SessionSpec {
        key: key.clone(),
        workspace_policy: WorkspacePolicy::new(base.join("router"), Role::Owner),
        template,
        mode: Mode::Chat,
        role: Role::Owner,
        binding: ChannelBinding {
            capabilities: ChannelCapabilities::new(StreamMode::Off, ReplyMode::Automatic),
            sender: None,
        },
        groups: vec![ToolGroup::Outbound, ToolGroup::Supervisor],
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

    let sink: Arc<dyn OutputSink> = Arc::new(NullSink);
    info!(target: "router", "router started (window {:?}, max batch {max_batch})", window);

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
        )
        .await
        {
            warn!(target: "router", "flushing a batch failed: {error:#}");
        }
    }

    info!(target: "router", "router stopped");
}

/// The context block for events that went straight to a worker. The router
/// did not act on them, but it must not be blind to them either.
async fn observed_block(database: &Arc<Database>, observed: &[StoredEvent]) -> Option<String> {
    if observed.is_empty() {
        return None;
    }
    let refs = projection::sender_refs(observed);
    let roster = match database.current_names(&refs).await {
        Ok(names) => Roster::from_names(names),
        Err(error) => {
            warn!(target: "router", "resolving observed sender names failed: {error:#}");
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
        let roster = match database.current_names(&refs).await {
            Ok(names) => Roster::from_names(names),
            Err(error) => {
                warn!(target: "router", "resolving sender names failed: {error:#}");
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

        let carrier = context::carrier(&events, &roster, session.turn_count(), clock);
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
