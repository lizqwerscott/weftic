//! The Ticket runtime's scheduler: due `cron_jobs` rows become Triggers, automation
//! Tickets, or shell runs. Every firing is a `cron_runs` row.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use serde_json::json;
use tokio::process::Command;
use tokio::sync::Semaphore;
use tracing::warn;

use crate::clock::Clock;
use crate::database::Database;
use crate::database::ticket_crons::CronClaim;
use crate::sandbox::Sandbox;
use crate::ticket::{
    Conversation, CronJobKind, CronNotify, CronRunStatus, Mandate, MandateStrength, TicketCronJob,
    TicketCronRun, TicketDraft, TicketInput, TicketInputKind, TicketKind, TicketService,
    TicketTargetDraft, Trigger, TriggerDraft, TriggerKind, Worker, WorkerKind,
};
use crate::workspace::{Room, Workspace, WorkspaceResolver};

/// Knobs from `[ticket.cron]`.
#[derive(Debug, Clone)]
pub struct CronSettings {
    pub tick: Duration,
    pub shell_timeout: Duration,
    pub output_limit: usize,
    pub max_failures: i64,
    pub max_concurrent_shells: usize,
}

impl Default for CronSettings {
    fn default() -> Self {
        Self {
            tick: Duration::from_secs(30),
            shell_timeout: Duration::from_secs(60),
            output_limit: 4096,
            max_failures: 3,
            max_concurrent_shells: 2,
        }
    }
}

impl From<&crate::config::ticket::TicketCronConfig> for CronSettings {
    fn from(config: &crate::config::ticket::TicketCronConfig) -> Self {
        Self {
            tick: Duration::from_secs(config.tick_secs),
            shell_timeout: Duration::from_secs(config.shell_timeout_secs),
            output_limit: config.output_limit,
            max_failures: config.max_failures,
            max_concurrent_shells: config.max_concurrent_shells.max(1),
        }
    }
}

pub struct TicketCronService {
    database: Arc<Database>,
    workspaces: WorkspaceResolver,
    clock: Clock,
    settings: CronSettings,
    shells: Arc<Semaphore>,
}

impl TicketCronService {
    pub fn new(
        database: impl Into<Arc<Database>>,
        base: PathBuf,
        clock: Clock,
        settings: CronSettings,
    ) -> Self {
        let database: Arc<Database> = database.into();
        Self {
            workspaces: WorkspaceResolver::new(base, database.clone()),
            shells: Arc::new(Semaphore::new(settings.max_concurrent_shells)),
            database,
            clock,
            settings,
        }
    }

    pub async fn run(self: Arc<Self>) {
        let tick = self.settings.tick.max(Duration::from_secs(1));
        loop {
            let now = crate::event::Timestamp::now().as_millis();
            if let Err(error) = self.run_once(now).await {
                warn!(target: "ticket_cron", "tick failed: {error:#}");
            }
            tokio::time::sleep(tick).await;
        }
    }

    /// Fire every due job and every pending run that now has a free slot.
    pub async fn run_once(&self, now: i64) -> Result<usize> {
        let mut fired = 0;

        for run in self.database.pending_ticket_cron_runs(32).await? {
            if !self
                .database
                .start_pending_ticket_cron_run(&run.id, now)
                .await?
            {
                continue;
            }
            let Some(job) = self.database.load_ticket_cron_job(&run.job_id).await? else {
                continue;
            };
            self.fire(&job, &run, now).await?;
            fired += 1;
        }

        let due = self.database.due_ticket_cron_jobs(now, 32).await?;
        for job in due {
            let scheduled = job.next_at;
            match self
                .database
                .claim_ticket_cron_run(&job.id, scheduled, now)
                .await?
            {
                CronClaim::Started(run) => {
                    self.fire(&job, &run, now).await?;
                    fired += 1;
                }
                CronClaim::Queued(_) => {
                    self.advance(&job, scheduled, now, None, 0, 0).await?;
                }
                CronClaim::Skipped(_) => {
                    self.advance(&job, scheduled, now, Some("overlap: skipped"), 0, 1)
                        .await?;
                }
            }
        }
        Ok(fired)
    }

    async fn fire(&self, job: &TicketCronJob, run: &TicketCronRun, now: i64) -> Result<()> {
        let scheduled = run.scheduled_at;
        let outcome = match job.kind {
            CronJobKind::Shell => self.run_shell(job).await,
            CronJobKind::Remind => Ok(FireResult {
                status: CronRunStatus::Succeeded,
                trigger_id: None,
                output: job.prompt.clone(),
                error: None,
                failed: false,
                changed: true,
                already_notified: false,
            }),
            CronJobKind::Task => self
                .fire_task(job, scheduled)
                .await
                .map(|trigger| FireResult {
                    status: CronRunStatus::Succeeded,
                    trigger_id: Some(trigger),
                    output: job.brief.clone(),
                    error: None,
                    failed: false,
                    changed: true,
                    already_notified: true,
                }),
        };

        match outcome {
            Ok(mut result) => {
                if !result.already_notified
                    && self.should_notify(job, result.failed, result.changed)
                {
                    let body = self.notify_body(job, &result);
                    match self.deliver(job, &body, scheduled).await {
                        Ok(trigger) => result.trigger_id = Some(trigger),
                        Err(error) => {
                            warn!(target: "ticket_cron", "notifying {} failed: {error:#}", job.id);
                        }
                    }
                }
                self.database
                    .finish_ticket_cron_run(
                        &run.id,
                        result.status,
                        result.trigger_id.as_deref(),
                        result.output.as_deref(),
                        result.error.as_deref(),
                        now,
                    )
                    .await?;
                self.advance(job, scheduled, now, result.output.as_deref(), 0, 1)
                    .await?;
            }
            Err(error) => {
                let reason = format!("{error:#}");
                self.database
                    .finish_ticket_cron_run(
                        &run.id,
                        CronRunStatus::Failed,
                        None,
                        None,
                        Some(&reason),
                        now,
                    )
                    .await?;
                self.advance(job, scheduled, now, Some(&reason), 1, 1)
                    .await?;
                if self.should_notify(job, true, false)
                    && let Err(error) = self
                        .deliver(
                            job,
                            &format!("定时任务 {} 出错了：{reason}", job.id),
                            scheduled,
                        )
                        .await
                {
                    warn!(target: "ticket_cron", "notifying {} failure failed: {error:#}", job.id);
                }
            }
        }
        Ok(())
    }

    async fn fire_task(&self, job: &TicketCronJob, scheduled: i64) -> Result<String> {
        let brief = job.brief.clone().unwrap_or_default();
        let conversation = self.conversation(job).await?;
        let trigger_id = format!("trig:cron:{}:{scheduled}", job.id);
        let trigger = Trigger::new(TriggerDraft {
            meta: json!({"cron_job": job.id, "run": scheduled}),
            ..TriggerDraft::new(
                trigger_id.clone(),
                conversation.id.clone(),
                job.scope.clone(),
                "cron",
                TriggerKind::Work,
                scheduled,
            )
        })?;
        let trigger = Trigger {
            human: false,
            addressed: false,
            text: Some(brief.clone()),
            ..trigger
        };
        let ticket_id = format!("ticket:cron:{}:{scheduled}", job.id);
        let mandate_id = format!("mandate:cron:{}:{scheduled}", job.id);
        let mut draft = TicketDraft::new(
            ticket_id.clone(),
            job.name
                .clone()
                .unwrap_or_else(|| format!("Scheduled {}", job.id)),
            TicketKind::Automation,
            job.scope.clone(),
        );
        draft.origin_trigger_id = Some(trigger.id.clone());
        let ticket = TicketService::create(
            draft,
            Mandate {
                id: mandate_id,
                ticket_id: ticket_id.clone(),
                actor: "cron".to_string(),
                source: "cron".to_string(),
                basis_trigger_id: Some(trigger.id.clone()),
                scope: job.scope.clone(),
                strength: MandateStrength::Explicit,
                policy_version: "v1".to_string(),
                created_at: scheduled,
                expires_at: None,
            },
            TicketTargetDraft {
                id: format!("target:{ticket_id}"),
                conversation_id: conversation.id.clone(),
                platform_thread_id: None,
            },
            scheduled,
        )?;
        let input = TicketInput::new(
            format!("input:cron:{}:{scheduled}", job.id),
            &ticket_id,
            TicketInputKind::Note,
            brief,
            scheduled,
        )?;
        let mut worker = Worker::new(
            format!("worker:{ticket_id}:{scheduled}"),
            job.scope.clone(),
            WorkerKind::Task,
            "worker",
            "Weft",
            format!("agent:main:worker:worker:{ticket_id}:{scheduled}"),
            scheduled,
        );
        let assignment = worker.claim(
            format!("assignment:{ticket_id}:{scheduled}"),
            &ticket_id,
            scheduled,
        )?;
        self.database
            .save_cron_task(
                &conversation,
                &trigger,
                &ticket,
                &input,
                &worker,
                &assignment,
            )
            .await?;
        Ok(trigger.id)
    }

    async fn deliver(&self, job: &TicketCronJob, body: &str, scheduled: i64) -> Result<String> {
        self.notify(job, body, scheduled).await
    }

    async fn notify(&self, job: &TicketCronJob, body: &str, scheduled: i64) -> Result<String> {
        let conversation = self.conversation(job).await?;
        let id = format!("trig:cron:{}:{scheduled}", job.id);
        let trigger = Trigger::new(TriggerDraft {
            meta: json!({"cron_job": job.id, "run": scheduled}),
            ..TriggerDraft::new(
                id.clone(),
                conversation.id.clone(),
                job.scope.clone(),
                "cron",
                TriggerKind::Notify,
                scheduled,
            )
        })?;
        let trigger = Trigger {
            human: false,
            addressed: true,
            text: Some(body.to_string()),
            ..trigger
        };
        self.database
            .save_ingested(&conversation, &trigger, None)
            .await?;
        self.database
            .enqueue_router_event(&job.scope, &trigger.id, scheduled)
            .await?;
        if let Err(error) =
            crate::ticket::delivery::deliver_event(self.database.as_ref(), &job.scope, &trigger)
                .await
        {
            warn!(
                target: "ticket_cron",
                "could not deliver the router card for cron event {}: {error:#}",
                trigger.id
            );
        }
        crate::ticket::wake::wake_router();
        Ok(id)
    }

    async fn conversation(&self, job: &TicketCronJob) -> Result<Conversation> {
        let conversation = self
            .database
            .load_conversation(&job.conversation_id)
            .await?
            .ok_or_else(|| {
                anyhow!(
                    "cron job {} names conversation {} which does not exist",
                    job.id,
                    job.conversation_id
                )
            })?;
        if conversation.scope != job.scope {
            anyhow::bail!(
                "cron job {} scope {} does not match conversation {} scope {}",
                job.id,
                job.scope,
                conversation.id,
                conversation.scope
            );
        }
        Ok(conversation)
    }

    async fn advance(
        &self,
        job: &TicketCronJob,
        scheduled: i64,
        now: i64,
        last_result: Option<&str>,
        failure_delta: i64,
        runs_delta: i64,
    ) -> Result<()> {
        let runs = job.runs + runs_delta;
        let fail_count = if failure_delta > 0 {
            job.fail_count + failure_delta
        } else {
            0
        };
        let too_many_failures = fail_count >= self.settings.max_failures;
        let enabled =
            job.enabled && job.max_runs.is_none_or(|max| runs < max) && !too_many_failures;
        let next = if enabled {
            let recurrence = job.recurrence()?;
            let candidate = recurrence.next_after(scheduled, &self.clock)?;
            match candidate {
                Some(at) if at > now => Some(at),
                _ => recurrence.next_after(now, &self.clock)?,
            }
        } else {
            None
        };
        self.database
            .reschedule_ticket_cron_job(
                &job.id,
                next.unwrap_or(scheduled),
                runs,
                last_result,
                fail_count,
                next.is_some(),
                now,
            )
            .await?;
        Ok(())
    }

    fn should_notify(&self, job: &TicketCronJob, failed: bool, changed: bool) -> bool {
        match job.notify {
            CronNotify::Always => true,
            CronNotify::OnFailure => failed,
            CronNotify::OnChange => changed,
            CronNotify::Never => false,
        }
    }

    fn notify_body(&self, job: &TicketCronJob, result: &FireResult) -> String {
        if job.kind == CronJobKind::Remind {
            return result.output.clone().unwrap_or_default();
        }
        let mut body = format!("定时任务 · {} · {}", job.id, job.rrule);
        if let Some(output) = &result.output {
            body.push('\n');
            body.push_str(output);
        }
        if let Some(error) = &result.error {
            body.push('\n');
            body.push_str(error);
        }
        body
    }

    async fn run_shell(&self, job: &TicketCronJob) -> Result<FireResult> {
        let _slot = self
            .shells
            .acquire()
            .await
            .context("cron stopped before a command slot opened")?;
        let view = self
            .workspaces
            .for_scope(&job.scope, Room::Worker(job.id.clone()))
            .await?;
        let workspace = Workspace::new(&view.policy())?;
        let sandbox = Sandbox::for_workspace(&workspace)?;
        let workdir = match job.workdir.as_deref() {
            Some(dir) => workspace.resolve(dir)?,
            None => workspace.cwd().to_path_buf(),
        };
        let line = match (&job.command, &job.script_path) {
            (Some(command), None) => command.clone(),
            (None, Some(script)) => {
                let path = workspace.resolve(script)?;
                let interpreter = job
                    .interpreter
                    .clone()
                    .filter(|value| !value.trim().is_empty())
                    .unwrap_or_else(|| "bash".to_string());
                format!("{interpreter} {}", path.display())
            }
            _ => anyhow::bail!("cron job {} has neither a command nor a script", job.id),
        };
        let mut command = Command::new(sandbox.program());
        command
            .args(sandbox.arguments(&workdir))
            .arg("bash")
            .arg("-c")
            .arg(&line)
            .current_dir(&workdir)
            .kill_on_drop(true)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        let child = command
            .spawn()
            .with_context(|| format!("starting the command of cron job {}", job.id))?;
        match tokio::time::timeout(self.settings.shell_timeout, child.wait_with_output()).await {
            Ok(Ok(output)) => {
                let stdout = clip(
                    &String::from_utf8_lossy(&output.stdout),
                    self.settings.output_limit,
                );
                let stderr = clip(
                    &String::from_utf8_lossy(&output.stderr),
                    self.settings.output_limit,
                );
                let failed = output.status.code() != Some(0);
                let changed = job.last_result.as_deref() != Some(stdout.as_str());
                Ok(FireResult {
                    status: if failed {
                        CronRunStatus::Failed
                    } else {
                        CronRunStatus::Succeeded
                    },
                    trigger_id: None,
                    output: Some(stdout),
                    error: (!stderr.is_empty()).then_some(stderr),
                    failed,
                    changed,
                    already_notified: false,
                })
            }
            Ok(Err(error)) => Err(error).context("waiting for a cron command"),
            Err(_) => Ok(FireResult {
                status: CronRunStatus::Failed,
                trigger_id: None,
                output: None,
                error: Some("命令超时，已经被停掉。".to_string()),
                failed: true,
                changed: true,
                already_notified: false,
            }),
        }
    }
}

struct FireResult {
    status: CronRunStatus,
    trigger_id: Option<String>,
    output: Option<String>,
    error: Option<String>,
    failed: bool,
    changed: bool,
    already_notified: bool,
}

fn clip(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        return text.to_string();
    }
    let mut clipped: String = text.chars().take(limit).collect();
    clipped.push('…');
    clipped
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{AssignmentState, ConversationKind, CronOverlap};

    fn base() -> PathBuf {
        std::env::temp_dir()
    }

    async fn db_with_conversation() -> Database {
        let db = Database::in_memory().await.unwrap();
        db.save_conversation(
            &Conversation::new(
                "conv:1",
                "telegram",
                "bot",
                "1",
                ConversationKind::Dm,
                "dm:owner",
                1,
            )
            .unwrap(),
        )
        .await
        .unwrap();
        db
    }

    fn job(kind: CronJobKind) -> TicketCronJob {
        let mut job = TicketCronJob::new(
            "c1",
            "conv:1",
            "dm:owner",
            kind,
            CronNotify::Always,
            "every 60s",
            100,
        );
        job.next_at = 100;
        job
    }

    #[tokio::test]
    async fn a_due_reminder_becomes_a_notify_trigger() {
        let db = db_with_conversation().await;
        let mut reminder = job(CronJobKind::Remind);
        reminder.prompt = Some("stand up".to_string());
        db.save_ticket_cron_job(&reminder).await.unwrap();
        let service =
            TicketCronService::new(db.clone(), base(), Clock::utc(), CronSettings::default());
        assert_eq!(service.run_once(100).await.unwrap(), 1);
        let batch = db.pending_router_batch("dm:owner", 10).await.unwrap();
        assert_eq!(batch.events.len(), 1);
        assert_eq!(batch.events[0].text.as_deref(), Some("stand up"));
        let loaded = db.load_ticket_cron_job("c1").await.unwrap().unwrap();
        assert_eq!(loaded.runs, 1);
        assert!(loaded.next_at > 100);
    }

    #[tokio::test]
    async fn a_task_makes_an_automation_ticket_and_assignment() {
        let db = db_with_conversation().await;
        let mut task = job(CronJobKind::Task);
        task.brief = Some("write the report".to_string());
        db.save_ticket_cron_job(&task).await.unwrap();
        let service =
            TicketCronService::new(db.clone(), base(), Clock::utc(), CronSettings::default());
        assert_eq!(service.run_once(100).await.unwrap(), 1);
        let ticket = db.load_ticket("ticket:cron:c1:100").await.unwrap().unwrap();
        assert_eq!(ticket.kind, TicketKind::Automation);
        let assignment = db
            .last_assignment_for_ticket(&ticket.id)
            .await
            .unwrap()
            .expect("a task Ticket gets an Assignment");
        assert!(matches!(assignment.state, AssignmentState::Pending));
        assert!(
            db.pending_router_batch("dm:owner", 10)
                .await
                .unwrap()
                .events
                .is_empty()
        );
    }

    #[tokio::test]
    async fn an_interrupted_run_is_not_repeated_after_restart() {
        let db = db_with_conversation().await;
        let mut reminder = job(CronJobKind::Remind);
        reminder.prompt = Some("stand up".to_string());
        db.save_ticket_cron_job(&reminder).await.unwrap();
        assert!(matches!(
            db.claim_ticket_cron_run("c1", 100, 100).await.unwrap(),
            CronClaim::Started(_)
        ));

        assert_eq!(
            db.recover_interrupted_ticket_cron_runs(150).await.unwrap(),
            1
        );
        assert_eq!(
            db.recover_interrupted_ticket_cron_runs(151).await.unwrap(),
            0
        );

        let service =
            TicketCronService::new(db.clone(), base(), Clock::utc(), CronSettings::default());
        assert_eq!(service.run_once(150).await.unwrap(), 0);
        assert!(
            db.pending_router_batch("dm:owner", 10)
                .await
                .unwrap()
                .events
                .is_empty()
        );
        let loaded = db.load_ticket_cron_job("c1").await.unwrap().unwrap();
        assert_eq!(loaded.runs, 1);
        assert!(loaded.next_at > 150);
    }

    #[tokio::test]
    async fn an_overlap_is_skipped_and_rescheduled() {
        let db = db_with_conversation().await;
        let mut job = job(CronJobKind::Remind);
        job.prompt = Some("ping".to_string());
        job.overlap_policy = CronOverlap::Skip;
        db.save_ticket_cron_job(&job).await.unwrap();
        let claim = db.claim_ticket_cron_run("c1", 100, 100).await.unwrap();
        assert!(matches!(claim, CronClaim::Started(_)));
        let claim = db.claim_ticket_cron_run("c1", 200, 200).await.unwrap();
        assert!(matches!(claim, CronClaim::Skipped(_)));
    }
}
