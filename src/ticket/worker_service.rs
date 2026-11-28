//! Runs Assignments for the Ticket model.
//!
//! The scheduler is deliberately small: it claims every Assignment that has
//! undelivered TicketInputs, runs one turn, records delivery, and ends the
//! Assignment when the Ticket ended. A running Assignment with no new input
//! stays alive so later `attach` work can use it; recovery ends orphaned
//! Assignments on startup.

use std::{future::Future, path::PathBuf, pin::Pin, sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow};
use genai::chat::ChatMessage;
use tracing::{info, warn};

use crate::agent_engine::AgentEngine;
use crate::channel::SessionKey;
use crate::channel::capabilities::{ChannelCapabilities, ReplyMode, StreamMode};
use crate::database::Database;
use crate::event::Timestamp;
use crate::output::{NullSink, OutputSink};
use crate::permissions::{Mode, Role};
use crate::session::{ChannelBinding, Session, SessionSpec};
use crate::ticket::{Assignment, Report, ReportState, Ticket, TicketInput, Worker};
use crate::worker::WORKER_TOOL_GROUPS;
use crate::workspace::{Room, WorkspaceResolver};

pub type WorkerTurnFuture<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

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
            let history = self
                .database
                .load_history(&key)
                .await
                .with_context(|| format!("loading history for worker {}", worker.id))?;
            let mut session = Session::new_with_history(spec, history)?;
            session.set_scope(&worker.scope);

            let sink: Arc<dyn OutputSink> = Arc::new(NullSink);
            let turn = self
                .engine
                .run_turn(
                    &session,
                    ChatMessage::user(render_worker_inputs(ticket, inputs)),
                    None,
                    None,
                    &sink,
                    Timestamp::now(),
                )
                .await
                .map_err(|error| anyhow!("worker {} turn failed: {error}", worker.id))?;
            let turn_idx = session.turn_count();
            if let Err(error) = self.database.append_turn(&key, turn_idx, &turn).await {
                warn!(target: "ticket_worker", "persisting worker {} turn failed: {error:#}", worker.id);
            }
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
        }
    }

    pub async fn run_once(&self, now: i64) -> Result<usize> {
        let assignments = self.database.assignments_ready_for_turn(self.limit).await?;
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
        if let Err(error) = self.runner.run(&ticket, &worker, &inputs).await {
            self.record_failure(&assignment, &error.to_string(), now)
                .await;
            return Err(error);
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
            tokio::time::sleep(self.interval).await;
        }
    }
}

fn render_worker_inputs(ticket: &Ticket, inputs: &[TicketInput]) -> String {
    let mut prompt = format!(
        "Ticket {} — {}\nScope: {}\nKind: {}\n\nYou are the worker assigned to this Ticket. Do the work the inputs ask for. You cannot message the user directly; when the work is done or blocked, call report with the outcome.\n",
        ticket.id,
        ticket.title,
        ticket.scope,
        ticket.kind.as_str(),
    );
    for input in inputs {
        prompt.push_str(&format!(
            "\n## Input {} at {}\n{}\n",
            input.id, input.at, input.body
        ));
    }
    prompt
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::ticket::{
        Mandate, MandateStrength, ReportState, TicketDraft, TicketKind, TicketService,
        TicketTargetDraft, WorkerKind,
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
            report: None,
            fail: false,
        });
        let service =
            TicketWorkerService::new(db.clone(), runner.clone(), 10, Duration::from_secs(1));
        (db, assignment, service)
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
    async fn an_assignment_without_inputs_is_not_run() {
        let (db, _, service) = fixture().await;
        db.mark_ticket_input_delivered("in1", "a0", 50)
            .await
            .unwrap();
        assert_eq!(service.run_once(100).await.unwrap(), 0);
    }
}
