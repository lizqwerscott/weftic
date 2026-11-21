//! The router (v4): one global session that is the only voice.
//!
//! Inbound events are queued here instead of being turned into per-session
//! turns. A debounce window (batch_window_ms) and a cap (max_batch) merge
//! bursts into one turn, so a chatty group costs one model call per burst
//! rather than one per message. Only the router holds the message tool; every
//! outbound message goes through it.

use std::{path::PathBuf, sync::Arc, time::Duration};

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
use crate::event::{EventOrigin, Timestamp};
use crate::output::{NullSink, OutputSink};
use crate::permissions::{Mode, Role, ToolGroup};
use crate::projection::{self, Projected, Roster};
use crate::session::{ChannelBinding, Session, SessionSpec};
use crate::tools::outbound::ChannelOutbound;
use crate::workspace::WorkspacePolicy;

/// What the router is woken for: a platform event, or a worker report.
enum RouterInput {
    Event(StoredEvent),
    Report(WorkerReport),
}

/// The queue in front of the router task. Ingest only enqueues; it never waits
/// for the model.
#[derive(Clone)]
pub struct RouterHandle {
    tx: mpsc::Sender<RouterInput>,
}

impl RouterHandle {
    pub async fn submit(&self, event: StoredEvent) -> Result<()> {
        self.tx
            .send(RouterInput::Event(event))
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
    let window = Duration::from_millis(config.batch_window_ms);
    let max_batch = config.max_batch;
    let template = config.template.clone();

    tokio::spawn(async move {
        run(
            engine, database, registry, base, clock, template, window, max_batch, rx,
        )
        .await;
    });

    RouterHandle { tx }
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
        for input in batch {
            match input {
                RouterInput::Event(event) => events.push(event),
                RouterInput::Report(report) => reports.push(report),
            }
        }

        if let Err(error) = flush(
            &engine,
            &database,
            &clock,
            &mut session,
            events,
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
    reports: Vec<WorkerReport>,
    sink: &Arc<dyn OutputSink>,
) -> Result<()> {
    if events.is_empty() && reports.is_empty() {
        return Ok(());
    }

    let event_count = events.len();
    let report_count = reports.len();
    let block = report_block(&reports);
    let (message, carrier, source_event_id, now) = if events.is_empty() {
        let text = block.unwrap_or_default();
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

        let Projected {
            message,
            source_event_id,
        } = projection::project_with(&events, &roster, None, clock);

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

        let message = match block {
            Some(block) => {
                let text = format!("{}\n\n{block}", message.content.texts().join("\n"));
                ChatMessage::user(text)
            }
            None => message,
        };
        (message, carrier, Some(source_event_id), now)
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
