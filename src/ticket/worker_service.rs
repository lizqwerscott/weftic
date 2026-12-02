//! Runs Assignments for the Ticket model.
//!
//! The scheduler is deliberately small: it claims every Assignment that has
//! undelivered TicketInputs, runs one turn, records delivery, and ends the
//! Assignment when the Ticket ended. A running Assignment with no new input
//! stays alive so later `attach` work can use it; recovery ends orphaned
//! Assignments on startup.

use std::{
    collections::HashSet,
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::task::JoinHandle;

use crate::llm::ChatMessage;
use anyhow::{Context, Result, anyhow};
use tracing::{info, warn};

use crate::agent_engine::AgentEngine;
use crate::channel::SessionKey;
use crate::channel::capabilities::{ChannelCapabilities, ReplyMode, StreamMode};
use crate::database::Database;
use crate::event::Timestamp;
use crate::output::OutputSink;
use crate::permissions::{Mode, Role, ToolGroup};
use crate::session::history::TurnStatus;
use crate::session::inbox::SharedInbox;
use crate::session::{ChannelBinding, Session, SessionSpec};
use crate::ticket::{
    Assignment, Deliverable, Report, ReportState, Ticket, TicketInput, TicketInputKind, Worker,
    WorkerMode,
};
use crate::tools::DynTool;
use crate::tools::files::ReadTool;
use crate::tools::glob::GlobTool;
use crate::tools::grep::GrepTool;
use crate::tools::router_read::{ReadThreadTool, ReadTicketTool};
use crate::tools::worker_control::{AnswerTool, AskTool, HandbackTool, TriageTool};
use crate::workspace::{Room, WorkspaceResolver};

pub type WorkerTurnFuture<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

/// How long a claim is protected from other processes. A live turn renews it
/// every [`LEASE_HEARTBEAT_MS`]; a crashed process stops renewing and the
/// periodic sweep can take the Assignment back after this window.
const ASSIGNMENT_LEASE_MS: i64 = 120_000;
const LEASE_HEARTBEAT_MS: u64 = 30_000;

static WORKER_OWNER_SEQ: AtomicU64 = AtomicU64::new(0);

fn worker_owner() -> String {
    format!(
        "worker:{}:{}",
        std::process::id(),
        WORKER_OWNER_SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

/// Aborts the heartbeat when the turn finishes. The lease itself is cleared by
/// `mark_idle` / `end_assignment`; dropping this handle only stops renewal.
struct LeaseHeartbeat {
    handle: JoinHandle<()>,
}

impl Drop for LeaseHeartbeat {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

fn spawn_lease_heartbeat(
    database: Arc<Database>,
    assignment_id: String,
    owner: String,
) -> LeaseHeartbeat {
    let handle = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(LEASE_HEARTBEAT_MS));
        ticker.tick().await; // consume the immediate first tick
        loop {
            ticker.tick().await;
            let now = Timestamp::now().as_millis();
            match database
                .renew_assignment_lease(&assignment_id, &owner, now + ASSIGNMENT_LEASE_MS)
                .await
            {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    warn!(target: "ticket_worker", "renewing assignment {} lease failed: {error:#}", assignment_id);
                }
            }
        }
    });
    LeaseHeartbeat { handle }
}

/// Records the last time the model or a tool produced anything. The Worker
/// heartbeat copies this into `assignments.progress_at`; a lease alone only
/// proves the process is alive, not that the turn is moving.
struct ProgressSink {
    last: Arc<AtomicI64>,
}

impl ProgressSink {
    fn touch(&self) {
        self.last
            .store(Timestamp::now().as_millis(), Ordering::Relaxed);
    }
}

impl OutputSink for ProgressSink {
    fn on_content(&self, _chunk: &str) {
        self.touch();
    }

    fn on_reasoning(&self, _chunk: &str) {
        self.touch();
    }

    fn on_tool_calls(
        &self,
        _calls: &[crate::llm::ToolCall],
        _responses: &[crate::llm::ToolResponse],
    ) {
        self.touch();
    }

    fn on_usage(&self, _usage: &crate::llm::Usage) {
        self.touch();
    }
}

/// Aborts the progress heartbeat when the turn finishes.
struct ProgressHeartbeat {
    handle: JoinHandle<()>,
}

impl Drop for ProgressHeartbeat {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

fn spawn_progress_heartbeat(
    database: Arc<Database>,
    assignment_id: String,
    last: Arc<AtomicI64>,
) -> ProgressHeartbeat {
    let handle = tokio::spawn(async move {
        let mut written = 0;
        let mut ticker = tokio::time::interval(Duration::from_millis(LEASE_HEARTBEAT_MS));
        ticker.tick().await; // consume the immediate first tick
        loop {
            ticker.tick().await;
            let current = last.load(Ordering::Relaxed);
            if current > written {
                match database
                    .mark_assignment_progress(&assignment_id, current)
                    .await
                {
                    Ok(true) => written = current,
                    Ok(false) => break,
                    Err(error) => {
                        warn!(
                            target: "ticket_worker",
                            "recording progress for assignment {assignment_id} failed: {error:#}"
                        );
                    }
                }
            }
        }
    });
    ProgressHeartbeat { handle }
}

/// One Worker turn. Implementations own session/history; the scheduler owns
/// Assignment state and input delivery.
pub trait WorkerRunner: Send + Sync {
    fn run<'a>(
        &'a self,
        ticket: &'a Ticket,
        worker: &'a Worker,
        inputs: &'a [TicketInput],
    ) -> WorkerTurnFuture<'a>;
}

/// The production runner: a Worker session with file/exec/report tools, run
/// exactly like the legacy worker except that it is addressed by an Assignment
/// instead of a Thread.
pub struct AgentWorkerRunner {
    database: Arc<Database>,
    engine: Arc<AgentEngine>,
    base: PathBuf,
    template: String,
}

impl AgentWorkerRunner {
    pub fn new(
        database: Arc<Database>,
        engine: Arc<AgentEngine>,
        base: impl Into<PathBuf>,
        template: impl Into<String>,
    ) -> Self {
        Self {
            database,
            engine,
            base: base.into(),
            template: template.into(),
        }
    }
}

impl WorkerRunner for AgentWorkerRunner {
    fn run<'a>(
        &'a self,
        ticket: &'a Ticket,
        worker: &'a Worker,
        inputs: &'a [TicketInput],
    ) -> WorkerTurnFuture<'a> {
        Box::pin(async move {
            let key = SessionKey::from(worker.session_key.clone());
            let room = Room::Worker(worker.id.clone());
            let view = WorkspaceResolver::new(self.base.clone(), self.database.clone())
                .for_scope(&worker.scope, room)
                .await
                .with_context(|| format!("resolving workspace for worker {}", worker.id))?;
            let history = self
                .database
                .load_history(&key)
                .await
                .with_context(|| format!("loading history for worker {}", worker.id))?;
            let now = Timestamp::now();
            let assignment_id = worker
                .active_assignment()
                .map(|active| active.id.clone())
                .ok_or_else(|| anyhow!("worker {} has no active assignment", worker.id))?;
            let last_progress = Arc::new(AtomicI64::new(now.as_millis()));
            let sink: Arc<dyn OutputSink> = Arc::new(ProgressSink {
                last: last_progress.clone(),
            });
            let _progress_heartbeat = spawn_progress_heartbeat(
                self.database.clone(),
                assignment_id.clone(),
                last_progress,
            );

            // First decide whether this input is a question or work. The triage
            // session sees only the triage tool, so it cannot touch the ticket
            // or infer an answer from the workspace.
            let triage_gate = Arc::new(Mutex::new(None));
            let triage_tool: Arc<dyn DynTool> = Arc::new(TriageTool::new(triage_gate.clone()));
            let triage_spec = SessionSpec {
                key: key.clone(),
                workspace_policy: view.policy(),
                template: self.template.clone(),
                mode: Mode::Chat,
                role: Role::Owner,
                binding: ChannelBinding {
                    capabilities: ChannelCapabilities::new(StreamMode::Off, ReplyMode::Automatic),
                    sender: None,
                },
                groups: Vec::new(),
                speaker: false,
                outbound: None,
                extra_tools: vec![triage_tool],
            };
            let triage_session = Session::new(triage_spec)?;
            triage_session.set_scope(&worker.scope);
            let triage = self
                .engine
                .run_turn(
                    &triage_session,
                    ChatMessage::user(render_worker_triage(ticket, inputs)),
                    None,
                    None,
                    &sink,
                    now,
                )
                .await
                .map_err(|error| anyhow!("worker {} triage turn failed: {error}", worker.id))?;
            if let TurnStatus::Failed(error) = triage.status() {
                return Err(anyhow!("worker {} triage turn failed: {error}", worker.id));
            }
            let mode = triage_gate
                .lock()
                .map_err(|_| anyhow!("worker {} triage decision is poisoned", worker.id))?
                .ok_or_else(|| {
                    anyhow!("worker {} triage did not choose query or work", worker.id)
                })?;

            let expects = ticket
                .goal
                .as_ref()
                .map(|goal| goal.expects)
                .unwrap_or_default();
            let (groups, extra_tools) = worker_tool_view(mode, expects, &self.database);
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
                groups,
                speaker: false,
                outbound: None,
                extra_tools,
            };
            let mut session = Session::new_with_history(spec, history)?;
            session.set_scope(&worker.scope);

            let inbox = SharedInbox::new(self.database.clone(), key.as_str());
            let initial: HashSet<String> = inputs.iter().map(|input| input.id.clone()).collect();
            if let Err(error) = inbox.discard_sources(initial.iter().cloned()).await {
                warn!(target: "ticket_worker", "clearing stale steers for worker {} failed: {error:#}", worker.id);
            }
            let seen = Arc::new(Mutex::new(initial));
            let watcher = {
                let database = self.database.clone();
                let inbox = inbox.clone();
                let seen = seen.clone();
                let ticket_id = ticket.id.clone();
                let goal_source = ticket
                    .goal
                    .as_ref()
                    .and_then(|goal| goal.source_trigger_id.clone());
                tokio::spawn(async move {
                    loop {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        if let Err(error) = steer_new_inputs_once(
                            &database,
                            &inbox,
                            &ticket_id,
                            goal_source.as_deref(),
                            &seen,
                        )
                        .await
                        {
                            warn!(target: "ticket_worker", "polling inputs for {ticket_id} failed: {error:#}");
                        }
                    }
                })
            };
            let result = self
                .engine
                .run_turn_with_inbox(
                    &session,
                    ChatMessage::user(render_worker_inputs(ticket, inputs, mode)),
                    None,
                    None,
                    &sink,
                    Timestamp::now(),
                    Some(inbox.as_ref()),
                )
                .await;
            watcher.abort();
            let _ = watcher.await;
            let turn = match result {
                Ok(turn) => turn,
                Err(error) => {
                    if let Err(restore) = inbox.restore().await {
                        warn!(target: "ticket_worker", "restoring worker {} inbox failed: {restore:#}", worker.id);
                    }
                    return Err(anyhow!("worker {} turn failed: {error}", worker.id));
                }
            };
            // `run_turn` returns `Ok` even when the model call failed: the
            // failure is carried on the turn so the transcript can keep the
            // partial steps. The scheduler must still treat it as a failed
            // turn, or the input is marked delivered and the Ticket is
            // stranded without a report.
            let failure = match turn.status() {
                TurnStatus::Failed(error) => Some(error.to_string()),
                _ => None,
            };
            let turn_idx = if failure.is_some() {
                // A failed turn must not become replayable history; see
                // router_service. The trace is still kept for diagnosis.
                self.database.next_turn_idx(&key).await.unwrap_or(0)
            } else {
                match self.database.append_turn(&key, &turn).await {
                    Ok(turn_idx) => turn_idx,
                    Err(error) => {
                        warn!(target: "ticket_worker", "persisting worker {} turn failed: {error:#}", worker.id);
                        self.database.next_turn_idx(&key).await.unwrap_or(0)
                    }
                }
            };
            if let Err(error) = self.database.append_turn_meta(&key, turn_idx, &turn).await {
                warn!(target: "ticket_worker", "persisting worker {} trace failed: {error:#}", worker.id);
            }
            if let Err(error) = self
                .database
                .append_call_metrics(&key, turn_idx, turn.call_metrics())
                .await
            {
                warn!(target: "ticket_worker", "persisting worker {} usage failed: {error:#}", worker.id);
            }
            session.append_turn(turn);
            if let Some(error) = failure {
                if let Err(restore) = inbox.restore().await {
                    warn!(target: "ticket_worker", "restoring worker {} inbox failed: {restore:#}", worker.id);
                }
                return Err(anyhow!("worker {} turn failed: {error}", worker.id));
            }
            let claimed = inbox.claimed_keys();
            for input_id in claimed {
                let at = Timestamp::now().as_millis();
                if let Err(error) = self
                    .database
                    .mark_ticket_input_delivered(&input_id, &assignment_id, at)
                    .await
                {
                    warn!(target: "ticket_worker", "marking steered input {input_id} delivered failed: {error:#}");
                }
                if let Err(error) = self.database.mark_ticket_input_read(&input_id, at).await {
                    warn!(target: "ticket_worker", "marking steered input {input_id} read failed: {error:#}");
                }
            }
            if let Err(error) = inbox.commit().await {
                warn!(target: "ticket_worker", "committing worker {} inbox failed: {error:#}", worker.id);
            }
            Ok(())
        })
    }
}

/// Polls for runnable Assignments and runs one turn per Assignment per tick.
pub struct TicketWorkerService {
    database: Arc<Database>,
    runner: Arc<dyn WorkerRunner>,
    limit: usize,
    interval: Duration,
    turn_timeout: Duration,
    wake: Arc<crate::ticket::wake::TicketWake>,
    owner: String,
}

impl TicketWorkerService {
    pub fn new(
        database: Arc<Database>,
        runner: Arc<dyn WorkerRunner>,
        limit: usize,
        interval: Duration,
    ) -> Self {
        Self {
            database,
            runner,
            limit: limit.max(1),
            interval,
            turn_timeout: Duration::from_secs(1_800),
            wake: crate::ticket::wake::worker_wake(),
            owner: worker_owner(),
        }
    }

    /// Outer deadline for one delivery, including triage and the work turn.
    pub fn with_turn_timeout(mut self, timeout: Duration) -> Self {
        self.turn_timeout = timeout;
        self
    }

    /// Replace the process-wide wake, for a test or an embedded scheduler.
    pub fn with_wake(mut self, wake: Arc<crate::ticket::wake::TicketWake>) -> Self {
        self.wake = wake;
        self
    }

    pub async fn run_once(&self, now: i64) -> Result<usize> {
        // A crashed process stops renewing its lease. End those Assignments and
        // re-create work for their undelivered inputs before claiming new
        // candidates, so this process can take over without a restart.
        let recovered = self.database.recover_expired_assignments(now).await?;
        if recovered > 0 {
            warn!(target: "ticket_worker", "recovered {recovered} assignments with expired leases");
        }
        let assignments = self
            .database
            .claim_assignments(self.limit, &self.owner, now, now + ASSIGNMENT_LEASE_MS)
            .await?;
        let results = futures::future::join_all(
            assignments
                .iter()
                .map(|assignment| self.process_assignment(assignment, now)),
        )
        .await;
        let mut ran = 0;
        for (assignment, result) in assignments.iter().zip(results) {
            match result {
                Ok(true) => ran += 1,
                Ok(false) => {}
                Err(error) => {
                    warn!(target: "ticket_worker", "assignment {} failed: {error:#}", assignment.id);
                }
            }
        }
        Ok(ran)
    }

    async fn process_assignment(&self, assignment: &Assignment, now: i64) -> Result<bool> {
        let assignment = self.database.start_assignment(&assignment.id, now).await?;
        // Keep the lease alive for the whole processing path, including the
        // ticket / input reads before the model turn starts.
        let heartbeat = spawn_lease_heartbeat(
            self.database.clone(),
            assignment.id.clone(),
            self.owner.clone(),
        );
        let ticket = self
            .database
            .load_ticket(&assignment.ticket_id)
            .await?
            .ok_or_else(|| anyhow!("assignment {} names a missing ticket", assignment.id))?;
        if ticket.is_ended() {
            self.database
                .end_assignment(&assignment.id, "ticket_ended", now)
                .await?;
            return Ok(false);
        }
        let worker = self
            .database
            .load_worker(&assignment.worker_id)
            .await?
            .ok_or_else(|| anyhow!("assignment {} names a missing worker", assignment.id))?;
        let inputs = self.database.undelivered_inputs(&ticket.id).await?;
        if inputs.is_empty() {
            self.database
                .mark_assignment_idle(&assignment.id, now)
                .await?;
            return Ok(false);
        }
        self.database
            .mark_assignment_delivered(&assignment.id, now)
            .await?;
        let reports_before = self
            .database
            .report_count_for_assignment(&assignment.id)
            .await?;
        let run_result = match tokio::time::timeout(
            self.turn_timeout,
            self.runner.run(&ticket, &worker, &inputs),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(anyhow!(
                "worker turn timed out after {}s",
                self.turn_timeout.as_secs()
            )),
        };
        drop(heartbeat);
        if let Err(error) = run_result {
            self.record_failure(&assignment, &error.to_string(), now)
                .await;
            return Err(error);
        }
        // A successful turn that never called `report` has no Router-visible
        // outcome. Do not swallow its inputs silently: mark them delivered (the
        // model already saw them) and record one failed report so the user and
        // the audit trail know the turn ended without a result.
        let reports_after = self
            .database
            .report_count_for_assignment(&assignment.id)
            .await?;
        if reports_after == reports_before {
            for input in &inputs {
                self.database
                    .mark_ticket_input_delivered(&input.id, &assignment.id, now)
                    .await?;
                self.database.mark_ticket_input_read(&input.id, now).await?;
            }
            self.record_failure(&assignment, "worker turn ended without a report", now)
                .await;
            return Ok(false);
        }
        // Mark only after a successful turn: a crash between delivery and the
        // report leaves the input undelivered, so the next claim retries it
        // instead of losing it forever.
        for input in &inputs {
            self.database
                .mark_ticket_input_delivered(&input.id, &assignment.id, now)
                .await?;
            self.database.mark_ticket_input_read(&input.id, now).await?;
        }
        // A handback ends the Assignment inside the turn. It already recorded
        // its report and returned the event to the Router, so do not try to
        // mark the ended Assignment idle (that would fail and hide the result).
        let assignment_after = self
            .database
            .load_assignment(&assignment.id)
            .await?
            .ok_or_else(|| anyhow!("assignment {} disappeared after its turn", assignment.id))?;
        if !assignment_after.is_active() {
            return Ok(true);
        }
        let ticket = self
            .database
            .load_ticket(&assignment.ticket_id)
            .await?
            .ok_or_else(|| anyhow!("assignment {} names a missing ticket", assignment.id))?;
        if ticket.is_ended() {
            self.database
                .end_assignment(&assignment.id, "ticket_ended", now)
                .await?;
        } else {
            self.database
                .mark_assignment_idle(&assignment.id, now)
                .await?;
        }
        Ok(true)
    }

    async fn record_failure(&self, assignment: &Assignment, reason: &str, now: i64) {
        let report = Report::new(
            format!("report:{}:failed:{now}", assignment.id),
            assignment.ticket_id.clone(),
            assignment.id.clone(),
            ReportState::Failed,
            format!("worker turn failed: {reason}"),
            now,
        );
        if let Err(error) = self.database.submit_report(report, now).await {
            warn!(target: "ticket_worker", "recording failure for assignment {} failed: {error:#}", assignment.id);
        }
        if let Err(error) = self
            .database
            .end_assignment(&assignment.id, "turn_failed", now)
            .await
        {
            warn!(target: "ticket_worker", "ending failed assignment {} failed: {error:#}", assignment.id);
        }
    }

    pub async fn run(self: Arc<Self>) {
        loop {
            let now = Timestamp::now().as_millis();
            match self.run_once(now).await {
                Ok(0) => {}
                Ok(ran) => info!(target: "ticket_worker", "ran {ran} worker turn(s)"),
                Err(error) => {
                    warn!(target: "ticket_worker", "worker scheduler tick failed: {error:#}")
                }
            }
            tokio::select! {
                _ = self.wake.notified() => {}
                _ = tokio::time::sleep(self.interval) => {}
            }
        }
    }
}

async fn steer_new_inputs_once(
    database: &Database,
    inbox: &SharedInbox,
    ticket_id: &str,
    goal_source: Option<&str>,
    seen: &Mutex<HashSet<String>>,
) -> Result<usize> {
    let waiting = database.undelivered_inputs(ticket_id).await?;
    let mut steered = 0;
    for input in waiting {
        if seen.lock().unwrap().contains(&input.id) {
            continue;
        }
        let Some(body) = render_steered_input(&input, goal_source) else {
            seen.lock().unwrap().insert(input.id);
            continue;
        };
        match inbox.steer_keyed(body, input.id.clone()).await {
            Ok(_) => {
                seen.lock().unwrap().insert(input.id);
                steered += 1;
            }
            Err(error) => {
                warn!(target: "ticket_worker", "steering input {} into worker turn failed: {error:#}", input.id);
            }
        }
    }
    Ok(steered)
}

fn render_steered_input(input: &TicketInput, goal_source: Option<&str>) -> Option<String> {
    if matches!(input.kind, TicketInputKind::Note) {
        return None;
    }
    if goal_source.is_some_and(|source| input.trigger_id.as_deref() == Some(source)) {
        return None;
    }
    let heading = match input.kind {
        TicketInputKind::Trigger => "Follow-up trigger",
        TicketInputKind::Text => "Follow-up",
        TicketInputKind::Resumed => "Resumed",
        TicketInputKind::PolicyChanged => "Policy change",
        TicketInputKind::Answer => "Answer",
        TicketInputKind::Note => return None,
    };
    Some(format!(
        "\n### {} {} at {}\n{}\n",
        heading, input.id, input.at, input.body
    ))
}

fn worker_tool_view(
    mode: WorkerMode,
    expects: Deliverable,
    database: &Arc<Database>,
) -> (Vec<ToolGroup>, Vec<Arc<dyn DynTool>>) {
    match mode {
        WorkerMode::Query => {
            let extra: Vec<Arc<dyn DynTool>> = vec![
                Arc::new(ReadTool),
                Arc::new(GlobTool),
                Arc::new(GrepTool),
                Arc::new(ReadThreadTool),
                Arc::new(ReadTicketTool),
                Arc::new(AnswerTool::new(database.clone())),
                Arc::new(AskTool::new(database.clone())),
                Arc::new(HandbackTool::new(database.clone())),
            ];
            (vec![ToolGroup::Media], extra)
        }
        WorkerMode::Work => {
            // Least privilege by deliverable: shell access is only for code
            // tickets. Image/text tickets get file/media/web/skill tools but no
            // Exec, so a prompt injection cannot turn a drawing request into a
            // shell session. Scheduling is not shell access: every deliverable
            // may set `cron` reminders (the tool checks Exec before kind=shell
            // and the Worker assignment before kind=task).
            let groups = match expects {
                Deliverable::Code => vec![
                    ToolGroup::File,
                    ToolGroup::Exec,
                    ToolGroup::Schedule,
                    ToolGroup::Web,
                    ToolGroup::Skill,
                    ToolGroup::Report,
                    ToolGroup::Media,
                    ToolGroup::Diagnostics,
                ],
                Deliverable::Image => vec![
                    ToolGroup::File,
                    ToolGroup::Schedule,
                    ToolGroup::Media,
                    ToolGroup::Draw,
                    ToolGroup::Web,
                    ToolGroup::Skill,
                    ToolGroup::Report,
                    ToolGroup::Diagnostics,
                ],
                Deliverable::Text | Deliverable::None => vec![
                    ToolGroup::File,
                    ToolGroup::Schedule,
                    ToolGroup::Web,
                    ToolGroup::Skill,
                    ToolGroup::Report,
                    ToolGroup::Media,
                    ToolGroup::Diagnostics,
                ],
            };
            let extra: Vec<Arc<dyn DynTool>> = vec![
                Arc::new(AskTool::new(database.clone())),
                Arc::new(HandbackTool::new(database.clone())),
            ];
            (groups, extra)
        }
    }
}

fn render_worker_triage(ticket: &Ticket, inputs: &[TicketInput]) -> String {
    let mut prompt = format!(
        "Ticket {} — {}\nScope: {}\nKind: {}\n\nYou classify one Worker delivery before doing anything. Choose exactly one mode.\n",
        ticket.id,
        ticket.title,
        ticket.scope,
        ticket.kind.as_str(),
    );
    prompt.push_str(
        "\nquery: the person is asking about existing work — status, result, workflow, model, why something happened. A query is read-only and may answer from the Ticket and its inputs, ask for missing information, or hand the input back.\n",
    );
    prompt.push_str(
        "work: the person wants something produced, changed, run, or fixed. Work uses the normal worker tools and ends with report.\n",
    );
    prompt.push_str(
        "\nCall triage once with intent=\"query\" or intent=\"work\". Do not call any other tool.\n",
    );
    if let Some(goal) = &ticket.goal {
        prompt.push_str("\n## 工单目标\n");
        prompt.push_str(&goal.text);
        prompt.push('\n');
    }
    prompt.push_str("\n## 本次输入\n");
    for input in inputs {
        if matches!(input.kind, TicketInputKind::Note) {
            continue;
        }
        prompt.push_str(&format!(
            "\n### {} {} at {}\n{}\n",
            input.kind.as_str(),
            input.id,
            input.at,
            input.body
        ));
    }
    prompt
}

fn render_worker_inputs(ticket: &Ticket, inputs: &[TicketInput], mode: WorkerMode) -> String {
    let mut prompt = format!(
        "Ticket {} — {}\nScope: {}\nKind: {}\nMode: {}\n\nYou are the worker assigned to this Ticket.\n",
        ticket.id,
        ticket.title,
        ticket.scope,
        ticket.kind.as_str(),
        mode.as_str(),
    );
    match mode {
        WorkerMode::Query => {
            prompt.push_str(
                "This input is a question about existing work. Do not execute new work, write files, run commands, or draw. Answer from the Ticket, its inputs, and the read-only tools; if something is missing use ask, and if the input is not about this Ticket use handback. The Router rewrites your facts for the person, so answer with facts, not a finished script.\n",
            );
        }
        WorkerMode::Work => {
            prompt.push_str(
                "Do the work the goal and inputs ask for. You cannot message the user directly; when the work is done or blocked, call report with the outcome. If the input needs information only the person has, use ask. If it turns out not to belong to this Ticket, use handback.\n",
            );
        }
    }
    if let Some(goal) = &ticket.goal {
        prompt.push_str("\n## 工单目标（不可变）\n");
        prompt.push_str(&goal.text);
        prompt.push('\n');
        prompt.push_str(&format!("交付形态: {}\n", goal.expects.as_str()));
        if let Some(source) = goal.source_trigger_id.as_deref() {
            prompt.push_str(&format!("来源事件: {source}\n"));
        }
        prompt.push_str("这是本票的固定目标；下面的输入只补充它，不替换它。\n");
    } else {
        prompt.push_str("\n（这张票没有记录固定的工单目标；以本次输入和路由备注为准。）\n");
    }

    prompt.push_str("\n## 本次输入\n");
    let goal_source = ticket
        .goal
        .as_ref()
        .and_then(|goal| goal.source_trigger_id.as_deref());
    let mut wrote = false;
    for input in inputs {
        if matches!(input.kind, TicketInputKind::Note) {
            continue;
        }
        // The dispatch input repeats the goal verbatim; keeping it here would
        // make a fresh Worker read the same sentence twice.
        if goal_source.is_some_and(|source| input.trigger_id.as_deref() == Some(source)) {
            continue;
        }
        let heading = match input.kind {
            TicketInputKind::Trigger => "Follow-up trigger",
            TicketInputKind::Text => "Follow-up",
            TicketInputKind::Resumed => "Resumed",
            TicketInputKind::PolicyChanged => "Policy change",
            TicketInputKind::Answer => "Answer",
            TicketInputKind::Note => continue,
        };
        prompt.push_str(&format!(
            "\n### {} {} at {}\n{}\n",
            heading, input.id, input.at, input.body
        ));
        wrote = true;
    }
    if !wrote {
        prompt.push_str("（没有新增输入；工单目标就是全部需求。）\n");
    }

    let notes: Vec<&TicketInput> = inputs
        .iter()
        .filter(|input| matches!(input.kind, TicketInputKind::Note))
        .collect();
    if !notes.is_empty() {
        prompt.push_str("\n## 路由备注（背景与补充）\n");
        prompt.push_str(
            "这些备注来自 Router。工单目标或本次输入过于笼统时，用它们补全用户真正的要求。\n",
        );
        for note in notes {
            prompt.push_str(&format!(
                "\n### Route note {} at {}\n{}\n",
                note.id, note.at, note.body
            ));
        }
    }

    prompt.push_str(
        "\nWork only from the goal, the inputs, and the route notes above. Do not invent a subject from unrelated files in the workspace: old inbox media is not a reference unless the goal or an input names it.\n",
    );
    if mode == WorkerMode::Work {
        prompt.push_str(
            "\nWhen you report done, put every produced file in refs. If the goal says 交付形态: image, a done report with empty refs is rejected: produce the image, or report blocked with the concrete reason instead of claiming the link works.\n",
        );
    }
    prompt
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::ticket::{
        Deliverable, Mandate, MandateStrength, ReportState, TicketDraft, TicketGoal, TicketInput,
        TicketInputKind, TicketKind, TicketService, TicketTargetDraft, WorkerKind,
    };

    struct FakeRunner {
        database: Arc<Database>,
        calls: Mutex<Vec<(String, Vec<String>)>>,
        report: Option<ReportState>,
        fail: bool,
    }

    impl WorkerRunner for FakeRunner {
        fn run<'a>(
            &'a self,
            ticket: &'a Ticket,
            worker: &'a Worker,
            inputs: &'a [TicketInput],
        ) -> WorkerTurnFuture<'a> {
            Box::pin(async move {
                self.calls.lock().unwrap().push((
                    ticket.id.clone(),
                    inputs.iter().map(|input| input.id.clone()).collect(),
                ));
                if self.fail {
                    anyhow::bail!("model exploded");
                }
                if let Some(state) = self.report {
                    let assignment = worker
                        .active_assignment()
                        .cloned()
                        .expect("fake runner always has an active assignment");
                    let report = Report::new(
                        format!("report:{}:test", assignment.id),
                        ticket.id.clone(),
                        assignment.id,
                        state,
                        "finished",
                        50,
                    );
                    self.database.submit_report(report, 51).await?;
                }
                Ok(())
            })
        }
    }

    struct SlowRunner;

    impl WorkerRunner for SlowRunner {
        fn run<'a>(
            &'a self,
            _ticket: &'a Ticket,
            _worker: &'a Worker,
            _inputs: &'a [TicketInput],
        ) -> WorkerTurnFuture<'a> {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_secs(5)).await;
                Ok(())
            })
        }
    }

    async fn fixture() -> (Arc<Database>, Assignment, TicketWorkerService) {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let mut draft = TicketDraft::new("t1", "Fix", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some("th-1".to_string());
        let ticket = TicketService::create(
            draft,
            Mandate {
                id: "m1".to_string(),
                ticket_id: "t1".to_string(),
                actor: "owner".to_string(),
                source: "telegram".to_string(),
                basis_trigger_id: None,
                scope: "chat:1".to_string(),
                strength: MandateStrength::Explicit,
                policy_version: "v1".to_string(),
                created_at: 10,
                expires_at: None,
            },
            TicketTargetDraft {
                id: "tt1".to_string(),
                conversation_id: "c-1".to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();
        let mut worker = Worker::new(
            "w1",
            "chat:1",
            WorkerKind::Task,
            "worker",
            "Worker",
            "agent:worker:1",
            30,
        );
        let assignment = worker.claim("a1", "t1", 31).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();
        db.save_ticket_input(&TicketInput::trigger("in1", "t1", "tr1", "f1", "do it", 40).unwrap())
            .await
            .unwrap();
        let runner = Arc::new(FakeRunner {
            database: db.clone(),
            calls: Mutex::new(Vec::new()),
            report: Some(ReportState::Progress),
            fail: false,
        });
        let service =
            TicketWorkerService::new(db.clone(), runner.clone(), 10, Duration::from_secs(1));
        (db, assignment, service)
    }

    #[tokio::test]
    async fn a_worker_wake_runs_the_next_input_without_the_interval() {
        let (db, _, service) = fixture().await;
        let runner = service.runner.clone();
        let wake = crate::ticket::wake::TicketWake::new();
        let service = Arc::new(
            TicketWorkerService::new(db.clone(), runner, 10, Duration::from_secs(3_600))
                .with_wake(wake.clone()),
        );
        let running = tokio::spawn(service.run());

        for _ in 0..100 {
            if db
                .load_ticket_input("in1")
                .await
                .unwrap()
                .unwrap()
                .delivered_at
                .is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            db.load_ticket_input("in1")
                .await
                .unwrap()
                .unwrap()
                .delivered_at
                .is_some()
        );

        db.save_ticket_input(&TicketInput::trigger("in2", "t1", "tr2", "f2", "more", 50).unwrap())
            .await
            .unwrap();
        wake.wake();

        for _ in 0..100 {
            if db
                .load_ticket_input("in2")
                .await
                .unwrap()
                .unwrap()
                .delivered_at
                .is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            db.load_ticket_input("in2")
                .await
                .unwrap()
                .unwrap()
                .delivered_at
                .is_some(),
            "a wake must run the next input before the one-hour interval"
        );
        running.abort();
    }
    #[tokio::test]
    async fn a_slow_turn_is_abandoned_and_the_assignment_fails() {
        let (db, _, _) = fixture().await;
        let service =
            TicketWorkerService::new(db.clone(), Arc::new(SlowRunner), 10, Duration::from_secs(1))
                .with_turn_timeout(Duration::from_millis(10));
        assert_eq!(service.run_once(100).await.unwrap(), 0);

        let assignment = db.load_assignment("a1").await.unwrap().unwrap();
        assert_eq!(assignment.ended_reason.as_deref(), Some("turn_failed"));
        let reports = db.unrelayed_reports_in_scope("chat:1").await.unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].state, ReportState::Failed);
        assert!(
            reports[0]
                .summary
                .contains("worker turn timed out after 0s"),
            "{}",
            reports[0].summary
        );
    }

    #[tokio::test]
    async fn progress_is_not_recorded_after_the_assignment_ends() {
        let (db, _, _) = fixture().await;
        assert!(db.mark_assignment_progress("a1", 55).await.unwrap());
        assert_eq!(
            db.load_assignment("a1").await.unwrap().unwrap().progress_at,
            Some(55)
        );
        db.end_assignment("a1", "test", 60).await.unwrap();
        assert!(!db.mark_assignment_progress("a1", 70).await.unwrap());
        assert_eq!(
            db.load_assignment("a1").await.unwrap().unwrap().progress_at,
            Some(55)
        );
    }

    #[tokio::test]
    async fn a_pending_assignment_runs_one_turn_and_delivers_its_inputs() {
        let (db, _, service) = fixture().await;
        assert_eq!(service.run_once(100).await.unwrap(), 1);

        let assignment = db.load_assignment("a1").await.unwrap().unwrap();
        assert_eq!(assignment.state, crate::ticket::AssignmentState::Running);
        assert_eq!(assignment.delivered_at, Some(100));
        assert_eq!(assignment.idle_at, Some(100));
        let input = db.load_ticket_input("in1").await.unwrap().unwrap();
        assert_eq!(input.delivered_to.as_deref(), Some("a1"));
        assert_eq!(input.read_at, Some(100));
    }

    #[tokio::test]
    async fn a_ready_report_ends_the_ticket_and_the_assignment() {
        let (db, _, _) = fixture().await;
        let runner = Arc::new(FakeRunner {
            database: db.clone(),
            calls: Mutex::new(Vec::new()),
            report: Some(ReportState::Ready),
            fail: false,
        });
        let service = TicketWorkerService::new(db.clone(), runner, 10, Duration::from_secs(1));
        assert_eq!(service.run_once(100).await.unwrap(), 1);

        assert!(db.load_ticket("t1").await.unwrap().unwrap().is_ended());
        let assignment = db.load_assignment("a1").await.unwrap().unwrap();
        assert_eq!(assignment.ended_reason.as_deref(), Some("ticket_ended"));
    }

    #[tokio::test]
    async fn a_failing_turn_records_a_failed_report_and_ends_the_assignment() {
        let (db, _, _) = fixture().await;
        let runner = Arc::new(FakeRunner {
            database: db.clone(),
            calls: Mutex::new(Vec::new()),
            report: None,
            fail: true,
        });
        let service = TicketWorkerService::new(db.clone(), runner, 10, Duration::from_secs(1));
        assert_eq!(service.run_once(100).await.unwrap(), 0);

        let assignment = db.load_assignment("a1").await.unwrap().unwrap();
        assert_eq!(assignment.ended_reason.as_deref(), Some("turn_failed"));
        let reports = db.unrelayed_reports_in_scope("chat:1").await.unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].state, ReportState::Failed);
    }

    #[tokio::test]
    async fn a_successful_turn_without_a_report_is_not_silently_delivered() {
        let (db, _, _) = fixture().await;
        let runner = Arc::new(FakeRunner {
            database: db.clone(),
            calls: Mutex::new(Vec::new()),
            report: None,
            fail: false,
        });
        let service = TicketWorkerService::new(db.clone(), runner, 10, Duration::from_secs(1));
        assert_eq!(service.run_once(100).await.unwrap(), 0);

        let assignment = db.load_assignment("a1").await.unwrap().unwrap();
        assert_eq!(assignment.ended_reason.as_deref(), Some("turn_failed"));
        let input = db.load_ticket_input("in1").await.unwrap().unwrap();
        assert_eq!(input.delivered_to.as_deref(), Some("a1"));
        let reports = db.unrelayed_reports_in_scope("chat:1").await.unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].state, ReportState::Failed);
        assert!(
            reports[0]
                .summary
                .contains("worker turn ended without a report"),
            "{}",
            reports[0].summary
        );
    }

    #[tokio::test]
    async fn an_assignment_without_inputs_is_not_run() {
        let (db, _, service) = fixture().await;
        db.mark_ticket_input_delivered("in1", "a0", 50)
            .await
            .unwrap();
        assert_eq!(service.run_once(100).await.unwrap(), 0);
    }

    #[test]
    fn a_short_follow_up_is_read_after_the_immutable_goal() {
        let mut draft = TicketDraft::new("t1", "Draw", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some("th-1".to_string());
        draft.goal = Some(TicketGoal::new(
            "画一张机械动力娘",
            Some("tr1".to_string()),
            Deliverable::Image,
            10,
        ));
        let ticket = TicketService::create(
            draft,
            Mandate {
                id: "m1".to_string(),
                ticket_id: "t1".to_string(),
                actor: "owner".to_string(),
                source: "telegram".to_string(),
                basis_trigger_id: None,
                scope: "chat:1".to_string(),
                strength: MandateStrength::Explicit,
                policy_version: "v1".to_string(),
                created_at: 10,
                expires_at: None,
            },
            TicketTargetDraft {
                id: "tt1".to_string(),
                conversation_id: "c-1".to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap();
        let inputs = vec![
            TicketInput::trigger("in1", "t1", "tr1", "f1", "画一张机械动力娘", 20).unwrap(),
            TicketInput::new("in2", "t1", TicketInputKind::Text, "现在试一试", 30).unwrap(),
            TicketInput::new("note1", "t1", TicketInputKind::Note, "接着上一张", 31).unwrap(),
        ];

        let text = render_worker_inputs(&ticket, &inputs, WorkerMode::Work);
        let goal_at = text.find("## 工单目标（不可变）").unwrap();
        let inputs_at = text.find("## 本次输入").unwrap();
        let note_at = text.find("## 路由备注").unwrap();
        assert!(goal_at < inputs_at, "{text}");
        assert!(inputs_at < note_at, "{text}");
        assert!(text.contains("交付形态: image"), "{text}");
        // The dispatch input repeats the goal; it is not shown twice.
        assert_eq!(text.matches("画一张机械动力娘").count(), 1, "{text}");
        assert!(text.contains("现在试一试"), "{text}");
        assert!(text.contains("接着上一张"), "{text}");
    }

    #[test]
    fn a_ticket_without_a_goal_still_reads_the_route_note() {
        let mut draft = TicketDraft::new("t1", "Draw", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some("th-1".to_string());
        let ticket = TicketService::create(
            draft,
            Mandate {
                id: "m1".to_string(),
                ticket_id: "t1".to_string(),
                actor: "owner".to_string(),
                source: "telegram".to_string(),
                basis_trigger_id: None,
                scope: "chat:1".to_string(),
                strength: MandateStrength::Explicit,
                policy_version: "v1".to_string(),
                created_at: 10,
                expires_at: None,
            },
            TicketTargetDraft {
                id: "tt1".to_string(),
                conversation_id: "c-1".to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap();
        let inputs = vec![
            TicketInput::trigger("in1", "t1", "tr1", "f1", "画吧", 20).unwrap(),
            TicketInput::new(
                "note1",
                "t1",
                TicketInputKind::Note,
                "继续画机械动力娘（Create 模组拟人娘）",
                30,
            )
            .unwrap(),
        ];

        let text = render_worker_inputs(&ticket, &inputs, WorkerMode::Work);
        assert!(text.contains("这张票没有记录固定的工单目标"), "{text}");
        assert!(text.contains("继续画机械动力娘"), "{text}");
        assert!(text.contains("Do not invent a subject"), "{text}");
    }

    #[tokio::test]
    async fn a_query_view_is_read_only_and_a_work_view_keeps_exec() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let (groups, extra) = worker_tool_view(WorkerMode::Query, Deliverable::None, &db);
        assert_eq!(groups, vec![ToolGroup::Media]);
        assert!(!groups.contains(&ToolGroup::Schedule));
        let names: Vec<&str> = extra.iter().map(|tool| tool.name()).collect();
        assert!(names.contains(&"read"));
        assert!(names.contains(&"read_ticket"));
        assert!(names.contains(&"answer"));
        assert!(names.contains(&"ask"));
        assert!(names.contains(&"handback"));
        assert!(!names.contains(&"bash"));
        assert!(!names.contains(&"write"));
        assert!(!names.contains(&"report"));

        let (groups, extra) = worker_tool_view(WorkerMode::Work, Deliverable::Code, &db);
        assert!(groups.contains(&ToolGroup::Exec));
        assert!(groups.contains(&ToolGroup::Schedule));
        assert!(groups.contains(&ToolGroup::Report));
        let names: Vec<&str> = extra.iter().map(|tool| tool.name()).collect();
        assert!(names.contains(&"ask"));
        assert!(names.contains(&"handback"));
        assert!(!names.contains(&"answer"));

        let (groups, _) = worker_tool_view(WorkerMode::Work, Deliverable::Image, &db);
        assert!(!groups.contains(&ToolGroup::Exec));
        assert!(groups.contains(&ToolGroup::Schedule));
        assert!(groups.contains(&ToolGroup::Draw));
        assert!(groups.contains(&ToolGroup::Report));

        // A reminder is a conversation-level action, so even a text ticket whose
        // Worker has no shell access can schedule one; the tool refuses the
        // shell kind for it.
        let (groups, _) = worker_tool_view(WorkerMode::Work, Deliverable::None, &db);
        assert!(!groups.contains(&ToolGroup::Exec));
        assert!(groups.contains(&ToolGroup::Schedule));
    }

    #[tokio::test]
    async fn a_new_ticket_input_is_steered_once_into_the_running_turn() {
        let (db, _, _) = fixture().await;
        let inbox = SharedInbox::new(db.clone(), "agent:worker:1");
        db.save_ticket_input(&TicketInput::trigger("in2", "t1", "tr2", "f2", "more", 50).unwrap())
            .await
            .unwrap();
        let seen = Mutex::new(HashSet::from(["in1".to_string()]));

        assert_eq!(
            steer_new_inputs_once(&db, &inbox, "t1", None, &seen)
                .await
                .unwrap(),
            1,
        );
        let claimed = inbox.claim().await.unwrap();
        assert_eq!(claimed.len(), 1);
        assert!(claimed[0].content.texts().join("\n").contains("in2"));
        assert_eq!(inbox.claimed_keys(), vec!["in2".to_string()]);

        // The row is already claimed, but the watcher must also not queue it
        // again on its next tick.
        assert_eq!(
            steer_new_inputs_once(&db, &inbox, "t1", None, &seen)
                .await
                .unwrap(),
            0,
        );
    }
}
