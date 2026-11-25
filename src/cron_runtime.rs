//! Fires the cron jobs the router stored.
//!
//! One process-wide ticker checks which jobs are due and carries them out: run
//! a command, hand the router a line to say, or start a worker. Every run is
//! recorded before it starts, so a crash between claim and completion is
//! reported instead of repeated.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use tokio::process::Command;
use tokio::sync::Notify;
use tracing::{debug, info, warn};

use crate::clock::Clock;
use crate::database::Database;
use crate::database::crons::{CronJob, CronOutcome};
use crate::event::{
    Delivery, Event, EventId, EventOrigin, InternalScope, RuntimeEvent, RuntimeKind,
};
use crate::router::RouterRegistry;
use crate::sandbox::Sandbox;
use crate::schedule::{MIN_EVERY_SECS, Recurrence, Schedule};
use crate::thread::ThreadId;
use crate::worker::{TaskStart, WorkerManager};
use crate::workspace::{Room, Workspace, WorkspaceResolver};

/// The longest the ticker sleeps. It normally wakes exactly when the next job
/// is due; this cap only covers a clock jump or a host that was suspended, so
/// a new job never waits longer than this to be noticed.
pub const TICK: Duration = Duration::from_secs(30);

/// How often a running job is looked at, so a wedged one is noticed.
pub const RECHECK: Duration = Duration::from_secs(60);

/// A run going longer than this is logged as stalled.
pub const STALLED_AFTER: Duration = Duration::from_secs(300);

/// Window over which jobs on the hour are spread, so a dozen "9:00" jobs do not
/// all start in the same second.
pub const TOP_OF_HOUR_STAGGER: Duration = Duration::from_secs(300);

/// After a restart, how many overdue jobs fire straight away.
pub const CATCHUP_LIMIT: usize = 5;

/// Gap between the catch-up firings.
pub const CATCHUP_STAGGER: Duration = Duration::from_secs(5);

/// Extra delay before a caught-up job that starts a worker: a worker costs far
/// more than a reminder.
pub const CATCHUP_AGENT_DELAY: Duration = Duration::from_secs(120);

/// Never fire the same job twice in less than this. A job whose next run is
/// already past would keep the ticker awake, so a short floor keeps an
/// in-flight run from turning into a spin.
pub const MIN_REFIRE_GAP: Duration = Duration::from_secs(2);

/// A scheduled command may not run forever; the router is waiting for the
/// result, and a wedged job would block the ticker.
pub const SHELL_TIMEOUT: Duration = Duration::from_secs(60);

/// How much of a command's output travels to the router.
pub const OUTPUT_LIMIT: usize = 4096;

/// Consecutive failures after which a job is disabled and the router told.
pub const MAX_FAILURES: i64 = 3;

/// How many scheduled commands may run at once; the rest wait for a slot.
pub const MAX_CONCURRENT_SHELLS: usize = 2;

#[derive(Debug, Clone)]
pub struct CronSettings {
    pub tick: Duration,
    pub shell_timeout: Duration,
    pub output_limit: usize,
    pub max_failures: i64,
    pub max_concurrent_shells: usize,
    /// How often to look at a running job, so a wedged one is noticed.
    pub recheck: Duration,
    /// How long a run may go before it is logged as stalled.
    pub stalled_after: Duration,
    /// Window over which jobs on the hour are spread.
    pub top_of_hour_stagger: Duration,
    /// After a restart, how many overdue jobs fire straight away.
    pub catchup_limit: usize,
    /// Gap between the catch-up firings.
    pub catchup_stagger: Duration,
    /// Extra delay before a caught-up job that starts a worker.
    pub catchup_agent_delay: Duration,
}

impl From<&crate::config::cron::CronConfig> for CronSettings {
    fn from(config: &crate::config::cron::CronConfig) -> Self {
        Self {
            tick: Duration::from_secs(config.tick_secs),
            shell_timeout: Duration::from_secs(config.shell_timeout_secs),
            output_limit: config.output_limit,
            max_failures: config.max_failures,
            max_concurrent_shells: config.max_concurrent_shells,
            recheck: Duration::from_secs(config.recheck_secs),
            stalled_after: Duration::from_secs(config.stalled_after_secs),
            top_of_hour_stagger: Duration::from_secs(config.top_of_hour_stagger_secs),
            catchup_limit: config.catchup_limit,
            catchup_stagger: Duration::from_millis(config.catchup_stagger_ms),
            catchup_agent_delay: Duration::from_secs(config.catchup_agent_delay_secs),
        }
    }
}

impl Default for CronSettings {
    fn default() -> Self {
        Self {
            tick: TICK,
            shell_timeout: SHELL_TIMEOUT,
            output_limit: OUTPUT_LIMIT,
            max_failures: MAX_FAILURES,
            max_concurrent_shells: MAX_CONCURRENT_SHELLS,
            recheck: RECHECK,
            stalled_after: STALLED_AFTER,
            top_of_hour_stagger: TOP_OF_HOUR_STAGGER,
            catchup_limit: CATCHUP_LIMIT,
            catchup_stagger: CATCHUP_STAGGER,
            catchup_agent_delay: CATCHUP_AGENT_DELAY,
        }
    }
}

/// What one firing managed to do.
struct FireReport {
    status: String,
    /// The text the router should see, when the notify policy asks for it.
    body: String,
    notify: bool,
    exit_code: Option<i64>,
    output: Option<String>,
    worker_id: Option<String>,
    thread_id: Option<String>,
    event_id: Option<i64>,
}

impl FireReport {
    fn outcome(&self) -> CronOutcome<'_> {
        CronOutcome {
            exit_code: self.exit_code,
            output: self.output.as_deref(),
            worker_id: self.worker_id.as_deref(),
            thread_id: self.thread_id.as_deref(),
            event_id: self.event_id,
        }
    }
}

pub struct CronRuntime {
    database: Arc<Database>,
    workers: Arc<WorkerManager>,
    /// The scope's router, when one is wired. Tests tick without a router and
    /// still record every run.
    routers: Option<Arc<RouterRegistry>>,
    workspaces: WorkspaceResolver,
    clock: Clock,
    settings: CronSettings,
    /// Bounds how many scheduled commands run at once; the rest wait here
    /// instead of starting a second copy or being skipped.
    shells: Arc<tokio::sync::Semaphore>,
    /// Wakes the ticker when a job is added or changed, so a job due in three
    /// seconds is not left waiting for the cap.
    wake: Arc<Notify>,
    /// Runs this process claimed but has not finished yet. The start-up sweep
    /// must not mistake them for runs an earlier process abandoned.
    inflight: Arc<Mutex<HashMap<(String, i64), InFlight>>>,
    /// Overdue jobs pushed back by the catch-up plan, keyed by job id.
    deferred: Arc<Mutex<HashMap<String, i64>>>,
}

/// One run this process is carrying out.
struct InFlight {
    started_at: i64,
    warned: bool,
}

/// FNV-1a: a small deterministic hash, so a job always staggers to the same
/// second no matter when the process restarts.
fn fnv1a(text: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

impl CronRuntime {
    pub fn new(
        database: Arc<Database>,
        workers: Arc<WorkerManager>,
        routers: Option<Arc<RouterRegistry>>,
        base: PathBuf,
        clock: Clock,
        settings: CronSettings,
    ) -> Self {
        Self::with_wake(
            database,
            workers,
            routers,
            base,
            clock,
            settings,
            Arc::new(Notify::new()),
        )
    }

    /// Same as [`Self::new`], sharing the wake handle with the tool that writes
    /// jobs, so a new job takes effect immediately instead of at the cap.
    pub fn with_wake(
        database: Arc<Database>,
        workers: Arc<WorkerManager>,
        routers: Option<Arc<RouterRegistry>>,
        base: PathBuf,
        clock: Clock,
        settings: CronSettings,
        wake: Arc<Notify>,
    ) -> Self {
        let workspaces = WorkspaceResolver::new(base, database.clone());
        let shells = Arc::new(tokio::sync::Semaphore::new(settings.max_concurrent_shells));
        Self {
            database,
            workers,
            routers,
            workspaces,
            clock,
            settings,
            shells,
            wake,
            inflight: Arc::new(Mutex::new(HashMap::new())),
            deferred: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// The handle that wakes the ticker; give it to whoever stores jobs.
    pub fn waker(&self) -> Arc<Notify> {
        self.wake.clone()
    }

    fn now(&self) -> i64 {
        (self.clock.now().unix_timestamp_nanos() / 1_000_000) as i64
    }

    /// Fire due jobs forever. It sleeps until the next job is due, never longer
    /// than the configured cap, and wakes early when a job is added.
    pub async fn run(self: Arc<Self>) {
        info!(
            "cron: sleeping until the next job, at most {}s; shell timeout {}s",
            self.settings.tick.as_secs(),
            self.settings.shell_timeout.as_secs()
        );
        let mut first_pass = true;
        loop {
            let now = self.now();
            if first_pass {
                // A long outage leaves many jobs due at once; spread the tail
                // out instead of firing everything the moment we start.
                if let Err(error) = self.plan_catch_up(now).await {
                    warn!(target: "cron", "planning the catch-up failed: {error:#}");
                }
                first_pass = false;
            }
            if let Err(error) = self.report_unfinished(now).await {
                warn!(target: "cron", "reading unfinished runs failed: {error:#}");
            }
            self.watch_stalled(now);
            match self.spawn_due(now).await {
                Ok(0) => debug!(target: "cron", "no job is due"),
                Ok(fired) => info!(target: "cron", "fired {fired} job(s)"),
                Err(error) => warn!(target: "cron", "the cron tick failed: {error:#}"),
            }
            self.sleep_until_next_due().await;
        }
    }

    /// After a restart, let the first few overdue jobs fire now and spread the
    /// rest over the next moments: a worker costs far more than a reminder, so
    /// those wait longer.
    async fn plan_catch_up(&self, now: i64) -> Result<()> {
        let due = self.due(now, 64).await?;
        let overflow = due.iter().skip(self.settings.catchup_limit);
        let mut rank = 0_i64;
        for job in overflow {
            rank += 1;
            let gap = self.settings.catchup_stagger.as_millis() as i64 * rank;
            let extra = if job.kind == "task" {
                self.settings.catchup_agent_delay.as_millis() as i64
            } else {
                0
            };
            self.deferred
                .lock()
                .expect("cron deferral lock")
                .insert(job.id.clone(), now + gap + extra);
        }
        if rank > 0 {
            info!(
                target: "cron",
                "catch-up: {rank} overdue job(s) spread over the next minutes"
            );
        }
        Ok(())
    }

    /// Claim every due job and let it run on its own task, so a slow command
    /// does not hold the ticker back from the next job.
    async fn spawn_due(self: &Arc<Self>, now: i64) -> Result<usize> {
        let due = self.due(now, 32).await?;
        let mut started = 0;
        for job in due {
            let scheduled = job.next_run_at;
            if !self
                .database
                .claim_cron_run(&job.id, scheduled, now)
                .await?
            {
                // Another tick already took this run; the row is the guard.
                continue;
            }
            self.deferred
                .lock()
                .expect("cron deferral lock")
                .remove(&job.id);
            self.mark_inflight(&job.id, scheduled, true, now);
            let this = self.clone();
            tokio::spawn(async move {
                if let Err(error) = this.fire_claimed(&job, scheduled, now).await {
                    warn!(target: "cron", "a scheduled job was not recorded: {error:#}");
                }
                this.mark_inflight(&job.id, scheduled, false, now);
            });
            started += 1;
        }
        Ok(started)
    }

    /// The jobs that are due right now, stagger and deferrals applied.
    async fn due(&self, now: i64, limit: usize) -> Result<Vec<CronJob>> {
        // Staggered jobs become due up to a window after their minute, so ask
        // for a little more than the plain query would return and filter here.
        let window = self.settings.top_of_hour_stagger.as_millis() as i64;
        let candidates = self
            .database
            .due_crons(now + window, limit.saturating_mul(2))
            .await?;
        let deferred = self.deferred.lock().expect("cron deferral lock").clone();
        Ok(candidates
            .into_iter()
            .filter(|job| {
                if let Some(until) = deferred.get(&job.id) {
                    return *until <= now;
                }
                job.next_run_at + self.stagger(job) <= now
            })
            .take(limit)
            .collect())
    }

    /// Jobs on the hour are spread over a fixed window, keyed by their id, so a
    /// dozen "9:00" jobs do not all start in the same second. Zero disables it.
    fn stagger(&self, job: &CronJob) -> i64 {
        let window = self.settings.top_of_hour_stagger.as_millis() as i64;
        if window == 0 {
            return 0;
        }
        let minute = job.schedule.split_whitespace().next().unwrap_or_default();
        if minute != "0" {
            return 0;
        }
        (fnv1a(&job.id) % window as u64) as i64
    }

    /// Log a run that has been going far too long. It is not killed here: the
    /// shell timeout handles commands, and a hung task is a process-level bug.
    fn watch_stalled(&self, now: i64) {
        let limit = self.settings.stalled_after.as_millis() as i64;
        let mut inflight = self.inflight.lock().expect("cron inflight lock");
        for ((job, scheduled), run) in inflight.iter_mut() {
            if run.warned || now - run.started_at < limit {
                continue;
            }
            run.warned = true;
            warn!(
                target: "cron",
                "job {job} has been running since {scheduled} ({}s); it is still going",
                (now - run.started_at) / 1000
            );
        }
    }

    async fn sleep_until_next_due(&self) {
        let now = self.now();
        let mut cap = self.settings.tick.max(MIN_REFIRE_GAP);
        // While something runs, wake at least every recheck so a wedged run is
        // noticed instead of silently blocking the schedule.
        if !self.inflight.lock().expect("cron inflight lock").is_empty() {
            cap = cap.min(self.settings.recheck.max(MIN_REFIRE_GAP));
        }
        let deferred = self.deferred.lock().expect("cron deferral lock").clone();
        let mut next: Option<i64> = None;
        let mut keep = |at: i64| next = Some(next.map_or(at, |early: i64| early.min(at)));
        for until in deferred.values() {
            keep(*until);
        }
        match self.database.upcoming_crons(64).await {
            Ok(jobs) => {
                for job in jobs {
                    // A deferred job waits for its slot, not for its schedule.
                    let at = match deferred.get(&job.id) {
                        Some(until) => *until,
                        None => job.next_run_at + self.stagger(&job),
                    };
                    keep(at);
                }
            }
            Err(error) => warn!(target: "cron", "reading the next job failed: {error:#}"),
        }
        let wait = match next {
            Some(at) => at - now,
            None => cap.as_millis() as i64,
        };
        let delay = if wait < MIN_REFIRE_GAP.as_millis() as i64 {
            MIN_REFIRE_GAP
        } else {
            Duration::from_millis(wait as u64)
        }
        .min(cap);
        tokio::select! {
            () = tokio::time::sleep(delay) => {}
            () = self.wake.notified() => {}
        }
    }

    fn mark_inflight(&self, job: &str, scheduled: i64, running: bool, now: i64) {
        let mut inflight = self.inflight.lock().expect("cron inflight lock");
        let key = (job.to_owned(), scheduled);
        if running {
            inflight.insert(
                key,
                InFlight {
                    started_at: now,
                    warned: false,
                },
            );
        } else {
            inflight.remove(&key);
        }
    }

    fn is_inflight(&self, job: &str, scheduled: i64) -> bool {
        self.inflight
            .lock()
            .expect("cron inflight lock")
            .contains_key(&(job.to_owned(), scheduled))
    }

    /// Report runs a previous process claimed but never finished, once each.
    async fn report_unfinished(&self, now: i64) -> Result<usize> {
        let runs = self.database.unfinished_cron_runs().await?;
        let mut reported = 0;
        for run in runs {
            if self.is_inflight(&run.job_id, run.scheduled_at) {
                // This process is running it right now, so it is not abandoned.
                continue;
            }
            // Only the start-up sweep sees these; marking the run unknown is
            // what keeps an abandoned run from being repeated.
            self.database
                .finish_cron_run(
                    &run.job_id,
                    run.scheduled_at,
                    "unknown",
                    CronOutcome::default(),
                    now,
                )
                .await?;
            reported += 1;
        }
        Ok(reported)
    }

    /// One pass over the due jobs, awaited. The ticker spawns each job on its
    /// own task; this path stays for tests and for a deliberate catch-up.
    pub async fn tick(&self, now: i64) -> Result<usize> {
        let due = self.database.due_crons(now, 32).await?;
        let mut fired = 0;
        for job in due {
            let scheduled = job.next_run_at;
            if !self
                .database
                .claim_cron_run(&job.id, scheduled, now)
                .await?
            {
                // Another tick already took this run; the row is the guard.
                continue;
            }
            self.mark_inflight(&job.id, scheduled, true, now);
            let outcome = self.fire_claimed(&job, scheduled, now).await;
            self.mark_inflight(&job.id, scheduled, false, now);
            match outcome {
                Ok(()) => fired += 1,
                Err(error) => warn!(target: "cron", "a scheduled job was not recorded: {error:#}"),
            }
        }
        Ok(fired)
    }

    /// Carry out a run that was already claimed, recording how it ended.
    async fn fire_claimed(&self, job: &CronJob, scheduled: i64, now: i64) -> Result<()> {
        match self.fire(job, scheduled).await {
            Ok(report) => {
                self.database
                    .finish_cron_run(&job.id, scheduled, &report.status, report.outcome(), now)
                    .await?;
                if report.notify
                    && let Err(error) = self.deliver(job, report.body.clone()).await
                {
                    warn!(target: "cron", "delivering {} failed: {error:#}", job.id);
                }
                self.database.reset_cron_failures(&job.id).await?;
                let next = self.next_run(job, scheduled)?;
                self.database
                    .reschedule_cron(&job.id, next, scheduled, &report.body)
                    .await?;
            }
            Err(error) => {
                let reason = format!("{error:#}");
                warn!(target: "cron", "job {} failed: {reason}", job.id);
                self.database
                    .finish_cron_run(
                        &job.id,
                        scheduled,
                        "failed",
                        CronOutcome {
                            output: Some(&reason),
                            ..CronOutcome::default()
                        },
                        now,
                    )
                    .await?;
                let failures = self
                    .database
                    .fail_cron(&job.id, self.settings.max_failures, &reason)
                    .await?;
                let next = self.next_run(job, scheduled)?;
                self.database
                    .reschedule_cron(&job.id, next, scheduled, &reason)
                    .await?;
                let mut body = format!("定时任务 {} 出错了：{reason}", job.id);
                if failures >= self.settings.max_failures {
                    body.push_str("\n连续失败太多次，这个任务已经自动停掉。");
                }
                if let Err(error) = self.deliver(job, body).await {
                    warn!(target: "cron", "reporting {} failed: {error:#}", job.id);
                }
            }
        }
        Ok(())
    }
    /// The recurrence a row describes.
    fn recurrence(&self, job: &CronJob) -> Result<Recurrence> {
        match job.recurrence.as_str() {
            "once" => {
                let at = job
                    .run_at
                    .ok_or_else(|| anyhow!("cron job {} is a one-off without a time", job.id))?;
                Ok(Recurrence::Once { at })
            }
            "every" => {
                let secs = job.every_secs.ok_or_else(|| {
                    anyhow!(
                        "cron job {} repeats at an interval without a length",
                        job.id
                    )
                })?;
                Ok(Recurrence::Every {
                    secs: secs.max(MIN_EVERY_SECS as i64) as u64,
                })
            }
            _ => Ok(Recurrence::Cron(Schedule::parse(&job.schedule)?)),
        }
    }

    /// When this job fires next, or `None` when it is done for good.
    fn next_run(&self, job: &CronJob, scheduled: i64) -> Result<Option<i64>> {
        if let (Some(max), runs) = (job.max_runs, job.runs)
            && runs + 1 >= max
        {
            // This run was the last one.
            return Ok(None);
        }
        let recurrence = self.recurrence(job)?;
        let next = recurrence.next_after(scheduled, &self.clock)?;
        match next {
            Some(next) if next > self.now() => Ok(Some(next)),
            // A long outage must not replay every missed occurrence: catch up
            // once, then jump to the first run that is still ahead.
            _ => recurrence.next_after(self.now(), &self.clock),
        }
    }

    async fn fire(&self, job: &CronJob, scheduled: i64) -> Result<FireReport> {
        match job.kind.as_str() {
            "remind" => {
                let text = job.prompt.clone().unwrap_or_default();
                let body = format!("定时提醒 · {} · {}\n{text}", job.id, job.schedule);
                let notify = self.should_notify(job, None, &body);
                Ok(FireReport {
                    status: "done".to_owned(),
                    body,
                    notify,
                    exit_code: None,
                    output: None,
                    worker_id: None,
                    thread_id: None,
                    event_id: None,
                })
            }
            "shell" => {
                let shell = self.run_shell(job).await?;
                let changed = job.last_result.as_deref() != Some(shell.output.as_str());
                let failed = shell.exit_code != Some(0);
                let notify = self.should_notify_shell(job, failed, changed);
                let body = format!(
                    "定时命令 · {} · {}\nexit={:?}\n{}",
                    job.id, job.schedule, shell.exit_code, shell.output
                );
                Ok(FireReport {
                    status: if shell.timed_out {
                        "failed".to_owned()
                    } else {
                        "done".to_owned()
                    },
                    body,
                    notify,
                    exit_code: shell.exit_code,
                    output: Some(shell.output),
                    worker_id: None,
                    thread_id: None,
                    event_id: None,
                })
            }
            "task" => self.start_task(job, scheduled).await,
            other => anyhow::bail!("cron job {} has an unknown kind {other:?}", job.id),
        }
    }

    /// Start a worker for this run. The scheduled event becomes the thread's
    /// root, so the worker has a message to answer and the chat has a place to
    /// reply.
    async fn start_task(&self, job: &CronJob, _scheduled: i64) -> Result<FireReport> {
        let brief = job.brief.clone().unwrap_or_default();
        let event_id = self
            .append_event(
                job,
                &format!("定时任务 · {} · {brief}", job.id),
                Delivery::Durable,
            )
            .await?;
        let target = self.target(job).await?;
        let Some(target) = target else {
            anyhow::bail!("the chat this job reports into is gone");
        };
        let thread = ThreadId::for_root(&target, event_id);
        let name = job
            .name
            .clone()
            .filter(|name| !name.trim().is_empty())
            .unwrap_or_else(|| "定时任务".to_owned());
        let start = TaskStart {
            thread: thread.clone(),
            target,
            first_message: format!("定时任务 · {} · {brief}", job.id),
            brief,
            name,
            trigger: event_id,
            owner_sender: String::new(),
            origin: crate::worker::WorkerOrigin::Scheduled,
            workspace: None,
        };
        match self.workers.spawn_task(start).await {
            Ok(worker_id) => {
                let body = format!(
                    "定时任务 {} 起了这个活（{worker_id}），结果会作为报告回到你这里。",
                    job.id
                );
                Ok(FireReport {
                    status: "done".to_owned(),
                    body,
                    notify: true,
                    exit_code: None,
                    output: None,
                    worker_id: Some(worker_id),
                    thread_id: Some(thread.as_str().to_owned()),
                    event_id: Some(event_id.0 as i64),
                })
            }
            Err(error) => {
                // No capacity is not a failure of the job: the router should
                // hear about it and decide, so keep the job enabled.
                let body = format!(
                    "定时任务 {} 到点了，但没能起 worker：{error:#}\n这条事件仍然留在这里，由你决定怎么处理。",
                    job.id
                );
                self.deliver(job, body.clone()).await?;
                Ok(FireReport {
                    status: "done".to_owned(),
                    body,
                    notify: false,
                    exit_code: None,
                    output: None,
                    worker_id: None,
                    thread_id: Some(thread.as_str().to_owned()),
                    event_id: Some(event_id.0 as i64),
                })
            }
        }
    }

    async fn run_shell(&self, job: &CronJob) -> Result<ShellRun> {
        // Wait for a slot rather than starting a third command: the other
        // jobs of this tick keep going while this one waits.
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
                    .unwrap_or_else(|| "bash".to_owned());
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
                let mut text = String::from_utf8_lossy(&output.stdout).to_string();
                let errors = String::from_utf8_lossy(&output.stderr);
                if !errors.trim().is_empty() {
                    if !text.is_empty() {
                        text.push('\n');
                    }
                    text.push_str(&errors);
                }
                Ok(ShellRun {
                    exit_code: output.status.code().map(i64::from),
                    output: clip(&text, self.settings.output_limit),
                    timed_out: false,
                })
            }
            Ok(Err(error)) => {
                Err(error).with_context(|| format!("waiting for cron job {}", job.id))
            }
            Err(_) => Ok(ShellRun {
                exit_code: None,
                output: clip("命令超时，已经被停掉。", self.settings.output_limit),
                timed_out: true,
            }),
        }
    }

    async fn target(&self, job: &CronJob) -> Result<Option<crate::channel::DeliveryTarget>> {
        let Some(thread) = job.origin_thread.as_deref() else {
            return Ok(None);
        };
        let thread = ThreadId::from(thread);
        self.database.thread_target(&thread).await
    }

    async fn append_event(&self, job: &CronJob, body: &str, delivery: Delivery) -> Result<EventId> {
        let event = Event {
            delivery,
            origin: EventOrigin::Runtime(RuntimeEvent {
                kind: RuntimeKind::Cron,
                origin: InternalScope::Cron {
                    job: job.id.clone(),
                    run: format!(
                        "{}",
                        (self.clock.now().unix_timestamp_nanos() / 1_000_000) as i64
                    ),
                },
                audience: Some(job.scope.clone()),
                correlation_id: None,
                body: body.to_owned(),
            }),
        };
        match self.database.append_event(&event).await? {
            crate::database::events::AppendOutcome::Appended(id) => Ok(id),
            crate::database::events::AppendOutcome::Duplicate(id) => Ok(id),
        }
    }

    /// Hand the firing to the scope's router, which decides whether the human
    /// hears about it. The event is stored first so the batch can read it.
    async fn deliver(&self, job: &CronJob, body: String) -> Result<()> {
        let id = self.append_event(job, &body, Delivery::Durable).await?;
        let Some(stored) = self.database.get_event(id).await? else {
            anyhow::bail!("event {} vanished after it was appended", id.0);
        };
        let Some(routers) = &self.routers else {
            return Ok(());
        };
        routers
            .handle(&job.scope)
            .submit_with_note(stored, Some(format!("定时任务 {} 到点了", job.id)))
            .await
    }

    fn should_notify(&self, job: &CronJob, _exit: Option<i64>, body: &str) -> bool {
        match job.notify.as_str() {
            "never" => false,
            "on_change" => job.last_result.as_deref() != Some(body),
            _ => true,
        }
    }

    fn should_notify_shell(&self, job: &CronJob, failed: bool, changed: bool) -> bool {
        match job.notify.as_str() {
            "always" => true,
            "never" => false,
            "on_failure" => failed,
            "on_change" => changed,
            _ => true,
        }
    }
}

struct ShellRun {
    exit_code: Option<i64>,
    output: String,
    timed_out: bool,
}

fn clip(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        return text.to_owned();
    }
    let tail: String = text.chars().skip(text.chars().count() - limit).collect();
    format!("…（只保留最后 {limit} 字）\n{tail}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::worker::WorkerConfig;
    use crate::database::crons::CronJob;
    use crate::worker::WorkerSettings;

    fn clock() -> Clock {
        Clock::parse("+08:00").unwrap()
    }

    fn now_ms() -> i64 {
        (clock().now().unix_timestamp_nanos() / 1_000_000) as i64
    }

    fn reminder(id: &str, due: i64) -> CronJob {
        CronJob {
            id: id.to_owned(),
            scope: "owner".to_owned(),
            kind: "remind".to_owned(),
            command: None,
            script_path: None,
            interpreter: None,
            workdir: None,
            prompt: Some("该喝水了".to_owned()),
            brief: None,
            name: None,
            origin_thread: None,
            created_by: "agent:main:router:owner".to_owned(),
            schedule: "* * * * *".to_owned(),
            timezone: "+08:00".to_owned(),
            notify: "always".to_owned(),
            next_run_at: due,
            last_run_at: None,
            last_result: None,
            fail_count: 0,
            enabled: true,
            created_at: due,
            recurrence: "cron".to_owned(),
            run_at: None,
            every_secs: None,
            max_runs: None,
            runs: 0,
        }
    }

    async fn runtime(database: Arc<Database>, base: PathBuf) -> CronRuntime {
        let workers = WorkerManager::new(
            database.clone(),
            base.clone(),
            WorkerSettings::from(&WorkerConfig::default()),
            clock(),
        );
        CronRuntime::new(
            database,
            workers,
            None,
            base,
            clock(),
            CronSettings::default(),
        )
    }

    fn base(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("weftic-cron-{name}-{}", now_ms()))
    }

    /// The bug this guards: a runtime event has no platform envelope, so the
    /// projection rendered nothing for it and the router silently dropped the
    /// whole batch — every cron reminder was appended and never seen.
    #[tokio::test]
    async fn a_due_reminder_reaches_the_router() {
        use crate::ChannelRegistry;
        use crate::channel::Channel;
        use crate::channel::registry::testing::MockRuntime;
        use crate::channel::sender::testing::MockChannelSender;
        use crate::config::model_provider::testing::ScriptedModel;
        use crate::config::system_prompt::SystemPromptConfig;
        use crate::system_prompt::SystemPromptManager;
        use crate::tools::ToolRouter;

        let database = Arc::new(Database::in_memory().await.unwrap());
        let due = (now_ms() / 60_000) * 60_000;
        database.create_cron(&reminder("c1", due)).await.unwrap();

        let model = ScriptedModel::text_reply("好（这次只是说一句）");
        let media = Arc::new(crate::media::MediaStore::new(base("remind-media")).unwrap());
        let prompts = SystemPromptManager::new(
            &SystemPromptConfig {
                character_path: std::path::PathBuf::from("./characters/default.md"),
            },
            ["router".to_string()],
        )
        .unwrap();
        let mut tools = ToolRouter::new();
        tools.register_builtin_tools().unwrap();
        let engine = Arc::new(crate::agent_engine::AgentEngine::new(
            model.clone(),
            media,
            tools,
            prompts,
            10,
            crate::config::budget::BudgetConfig::default(),
        ));

        let mut channels = ChannelRegistry::new();
        channels.register(
            Channel::Webui,
            MockRuntime::outbound(MockChannelSender::new()),
        );
        let routers = crate::router::registry(
            engine,
            database.clone(),
            Arc::new(channels),
            &crate::config::super_agent::SuperAgentConfig {
                batch_window_ms: 20,
                ..Default::default()
            },
            base("remind-router"),
            clock(),
        );

        let workers = WorkerManager::new(
            database.clone(),
            base("remind-workers"),
            WorkerSettings::from(&WorkerConfig::default()),
            clock(),
        );
        let runtime = Arc::new(CronRuntime::new(
            database.clone(),
            workers,
            Some(routers),
            base("remind-runtime"),
            clock(),
            CronSettings::default(),
        ));

        assert_eq!(runtime.tick(due).await.unwrap(), 1);

        // The router runs on its own task; give it the few hundred ms its
        // window plus one model call needs.
        for _ in 0..150 {
            if !model.requests().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let requests = model.requests();
        assert_eq!(requests.len(), 1, "the router must take the reminder");
        let text = requests[0]
            .messages
            .iter()
            .flat_map(|message| message.content.texts())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            text.contains("该喝水了"),
            "the reminder body must reach the model, got: {text}"
        );
    }

    #[tokio::test]
    async fn a_one_off_job_fires_once_and_stops() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let due = (now_ms() / 60_000) * 60_000;
        let mut job = reminder("c1", due);
        job.recurrence = "once".to_owned();
        job.run_at = Some(due);
        database.create_cron(&job).await.unwrap();
        let runtime = runtime(database.clone(), base("once")).await;

        assert_eq!(runtime.tick(due).await.unwrap(), 1);

        let stored = database.cron_job("c1").await.unwrap().unwrap();
        assert_eq!(stored.runs, 1);
        assert!(
            !stored.enabled,
            "a one-off must not come back tomorrow, next_run_at is {}",
            stored.next_run_at
        );
        // Nothing fires a second time.
        assert_eq!(runtime.tick(due + 60_000).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn a_job_stops_after_the_times_it_was_given() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let due = (now_ms() / 60_000) * 60_000;
        let mut job = reminder("c1", due);
        job.max_runs = Some(2);
        database.create_cron(&job).await.unwrap();
        let runtime = runtime(database.clone(), base("times")).await;

        assert_eq!(runtime.tick(due).await.unwrap(), 1);
        let stored = database.cron_job("c1").await.unwrap().unwrap();
        assert_eq!(stored.runs, 1);
        assert!(stored.enabled, "one of two runs is left");

        assert_eq!(runtime.tick(due + 60_000).await.unwrap(), 1);
        let stored = database.cron_job("c1").await.unwrap().unwrap();
        assert_eq!(stored.runs, 2);
        assert!(!stored.enabled, "the second run was the last one");
    }

    #[tokio::test]
    async fn a_fixed_interval_moves_by_its_step() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let due = (now_ms() / 60_000) * 60_000;
        let mut job = reminder("c1", due);
        job.recurrence = "every".to_owned();
        job.every_secs = Some(120);
        job.schedule = "every 120s".to_owned();
        database.create_cron(&job).await.unwrap();
        let runtime = runtime(database.clone(), base("every")).await;

        assert_eq!(runtime.tick(due).await.unwrap(), 1);
        let stored = database.cron_job("c1").await.unwrap().unwrap();
        assert_eq!(stored.next_run_at, due + 120_000);
        assert!(stored.enabled);
    }

    #[tokio::test]
    async fn a_due_reminder_is_recorded_and_rescheduled() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let due = (now_ms() / 60_000) * 60_000;
        database.create_cron(&reminder("c1", due)).await.unwrap();
        let runtime = runtime(database.clone(), base("remind")).await;

        assert_eq!(runtime.tick(due).await.unwrap(), 1);

        let runs = database.cron_runs("c1", 10).await.unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].status, "done");
        assert_eq!(runs[0].scheduled_at, due);

        let job = database.cron_job("c1").await.unwrap().unwrap();
        assert_eq!(job.last_run_at, Some(due));
        assert!(job.next_run_at > due, "next run must move forward");
        assert_eq!(job.fail_count, 0);

        let events = database.all_events().await.unwrap();
        assert_eq!(events.len(), 1);
        match &events[0].event.origin {
            EventOrigin::Runtime(runtime_event) => {
                assert!(
                    runtime_event.body.contains("该喝水了"),
                    "body: {}",
                    runtime_event.body
                );
                assert_eq!(runtime_event.audience.as_deref(), Some("owner"));
            }
            other => panic!("expected a runtime event, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_claimed_run_is_never_fired_twice() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let due = (now_ms() / 60_000) * 60_000;
        database.create_cron(&reminder("c1", due)).await.unwrap();
        assert!(database.claim_cron_run("c1", due, due).await.unwrap());
        let runtime = runtime(database.clone(), base("claim")).await;

        assert_eq!(runtime.tick(due).await.unwrap(), 0);
        assert!(database.all_events().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_next_wake_follows_the_earliest_job() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let early = (now_ms() / 60_000) * 60_000 + 60_000;
        let late = early + 3_600_000;
        database
            .create_cron(&reminder("early", early))
            .await
            .unwrap();
        database.create_cron(&reminder("late", late)).await.unwrap();

        assert_eq!(database.next_due_at().await.unwrap(), Some(early));

        database.set_cron_enabled("early", false).await.unwrap();
        assert_eq!(database.next_due_at().await.unwrap(), Some(late));

        database.set_cron_enabled("late", false).await.unwrap();
        assert_eq!(database.next_due_at().await.unwrap(), None);
    }

    /// A run this process is still carrying out must not be mistaken for one an
    /// earlier process abandoned: marking it unknown would invite a re-run.
    #[tokio::test]
    async fn a_run_in_flight_is_not_reported_as_abandoned() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let due = (now_ms() / 60_000) * 60_000;
        database.create_cron(&reminder("c1", due)).await.unwrap();
        assert!(database.claim_cron_run("c1", due, due).await.unwrap());
        let runtime = runtime(database.clone(), base("inflight")).await;

        runtime.mark_inflight("c1", due, true, due);
        assert_eq!(runtime.report_unfinished(due).await.unwrap(), 0);
        assert_eq!(database.unfinished_cron_runs().await.unwrap().len(), 1);

        runtime.mark_inflight("c1", due, false, due);
        assert_eq!(runtime.report_unfinished(due).await.unwrap(), 1);
        assert!(database.unfinished_cron_runs().await.unwrap().is_empty());
    }

    /// A job that missed several occurrences catches up once and then lands on
    /// the first future run, instead of replaying every missed one.
    #[tokio::test]
    async fn a_long_outage_catches_up_once_then_moves_on() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let runtime = runtime(database.clone(), base("outage")).await;
        let mut job = reminder("c1", 0);
        job.schedule = "0 9 * * *".to_owned();
        let missed = (now_ms() / 60_000) * 60_000 - 3 * 86_400_000;

        let next = runtime.next_run(&job, missed).unwrap().expect("still due");
        assert!(next > now_ms(), "next run {next} must be in the future");
        assert!(next - now_ms() <= 86_400_000, "and within one day");
    }

    /// Jobs on the hour are spread over the window, deterministically per job;
    /// a schedule that does not sit on the hour is not touched.
    #[tokio::test]
    async fn a_job_on_the_hour_is_spread_over_the_window() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let runtime = CronRuntime::new(
            database.clone(),
            WorkerManager::new(
                database.clone(),
                base("stagger"),
                WorkerSettings::from(&WorkerConfig::default()),
                clock(),
            ),
            None,
            base("stagger-base"),
            clock(),
            CronSettings {
                top_of_hour_stagger: Duration::from_secs(300),
                ..CronSettings::default()
            },
        );

        let mut hourly = reminder("c1", 0);
        hourly.schedule = "0 9 * * *".to_owned();
        let offset = runtime.stagger(&hourly);
        assert!(
            (0..300_000).contains(&offset),
            "offset {offset} must sit inside the window"
        );
        assert_eq!(offset, runtime.stagger(&hourly), "the offset is stable");

        let mut every_five = reminder("c2", 0);
        every_five.schedule = "*/5 * * * *".to_owned();
        assert_eq!(runtime.stagger(&every_five), 0);
    }

    /// A long outage leaves a pile of due jobs; only the first few start at
    /// once and the rest wait their turn.
    #[tokio::test]
    async fn an_overdue_stampede_is_spread_out() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let overdue = (now_ms() / 60_000) * 60_000 - 600_000;
        for index in 0..8 {
            database
                .create_cron(&reminder(&format!("c{index}"), overdue))
                .await
                .unwrap();
        }
        let runtime = CronRuntime::new(
            database.clone(),
            WorkerManager::new(
                database.clone(),
                base("stampede"),
                WorkerSettings::from(&WorkerConfig::default()),
                clock(),
            ),
            None,
            base("stampede-base"),
            clock(),
            CronSettings {
                catchup_limit: 2,
                catchup_stagger: Duration::from_secs(5),
                ..CronSettings::default()
            },
        );

        runtime.plan_catch_up(overdue + 600_000).await.unwrap();

        let now = overdue + 600_000;
        assert_eq!(runtime.due(now, 32).await.unwrap().len(), 2);
        let deferred = runtime.deferred.lock().unwrap().clone();
        assert_eq!(deferred.len(), 6);
        assert!(deferred.values().all(|until| *until > now));
    }

    /// A run that has been going far too long is flagged once, not every pass.
    #[tokio::test]
    async fn a_run_that_takes_too_long_is_flagged_once() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let runtime = runtime(database, base("stalled")).await;
        let started = now_ms() - 400_000;
        runtime.mark_inflight("c1", started, true, started);

        runtime.watch_stalled(started + 400_000);
        let warned = runtime
            .inflight
            .lock()
            .unwrap()
            .values()
            .all(|run| run.warned);
        assert!(warned, "a run over the limit must be flagged");
    }

    /// The loop fires a job that is already due straight away, without waiting
    /// for a fixed polling phase.
    #[tokio::test]
    async fn the_ticker_fires_a_due_job_right_away() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let due = (now_ms() / 60_000) * 60_000 - 60_000;
        database.create_cron(&reminder("c1", due)).await.unwrap();
        let runtime = Arc::new(runtime(database.clone(), base("ticker")).await);

        let handle = tokio::spawn(runtime.run());
        let mut fired = false;
        for _ in 0..40 {
            tokio::time::sleep(Duration::from_millis(25)).await;
            if !database.cron_runs("c1", 10).await.unwrap().is_empty() {
                fired = true;
                break;
            }
        }
        handle.abort();

        assert!(
            fired,
            "a job that is already due must fire on the first pass"
        );
        assert_eq!(
            database.cron_runs("c1", 10).await.unwrap()[0].status,
            "done"
        );
    }

    /// Storing a job wakes the ticker: it must not sit out the whole cap.
    #[tokio::test]
    async fn a_stored_job_wakes_the_ticker_early() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let far = (now_ms() / 60_000) * 60_000 + 3_600_000;
        database.create_cron(&reminder("c1", far)).await.unwrap();
        let wake = Arc::new(tokio::sync::Notify::new());
        let workers = WorkerManager::new(
            database.clone(),
            base("wake"),
            WorkerSettings::from(&WorkerConfig::default()),
            clock(),
        );
        let runtime = CronRuntime::with_wake(
            database,
            workers,
            None,
            base("wake-base"),
            clock(),
            CronSettings::default(),
            wake.clone(),
        );

        wake.notify_one();
        tokio::time::timeout(Duration::from_secs(1), runtime.sleep_until_next_due())
            .await
            .expect("the ticker should wake as soon as a job is stored");
    }

    fn shell_job(id: &str, due: i64, command: &str) -> CronJob {
        let mut job = reminder(id, due);
        job.kind = "shell".to_owned();
        job.command = Some(command.to_owned());
        job.prompt = None;
        job.notify = "on_failure".to_owned();
        job
    }

    /// A non-zero exit is a result, not a delivery failure: it is recorded, it
    /// is reported once (on_failure), and the job keeps running.
    #[tokio::test]
    async fn a_non_zero_exit_is_a_result_and_keeps_the_job_alive() {
        if !crate::sandbox::available() {
            return;
        }
        let database = Arc::new(Database::in_memory().await.unwrap());
        let due = (now_ms() / 60_000) * 60_000;
        database
            .create_cron(&shell_job("c1", due, "echo boom; exit 3"))
            .await
            .unwrap();
        let runtime = runtime(database.clone(), base("exit3")).await;

        assert_eq!(runtime.tick(due).await.unwrap(), 1);

        let runs = database.cron_runs("c1", 10).await.unwrap();
        assert_eq!(runs[0].status, "done");
        assert_eq!(runs[0].exit_code, Some(3));

        let events = database.all_events().await.unwrap();
        assert_eq!(events.len(), 1, "on_failure must report the exit code");
        match &events[0].event.origin {
            EventOrigin::Runtime(runtime_event) => {
                assert!(runtime_event.body.contains("exit=Some(3)"));
                assert!(runtime_event.body.contains("boom"));
            }
            other => panic!("expected a runtime event, got {other:?}"),
        }

        let row = database.cron_job("c1").await.unwrap().unwrap();
        assert!(row.enabled, "an exit code is not a failure");
        assert_eq!(row.fail_count, 0);
    }

    /// An error the host itself hits (here: a kind it cannot run) is not a
    /// result, and enough of them stop the job.
    #[tokio::test]
    async fn a_job_that_keeps_erroring_is_disabled() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let due = (now_ms() / 60_000) * 60_000;
        let mut job = shell_job("c1", due, "true");
        job.kind = "bogus".to_owned();
        database.create_cron(&job).await.unwrap();
        let runtime = runtime(database.clone(), base("erroring")).await;

        let mut when = due;
        for _ in 0..MAX_FAILURES {
            runtime.tick(when).await.unwrap();
            when = database.cron_job("c1").await.unwrap().unwrap().next_run_at;
        }

        let row = database.cron_job("c1").await.unwrap().unwrap();
        assert!(!row.enabled, "three errors must disable the job");
        assert!(
            row.fail_count >= MAX_FAILURES,
            "fail_count: {}",
            row.fail_count
        );
        let runs = database.cron_runs("c1", 10).await.unwrap();
        assert!(runs.iter().all(|run| run.status == "failed"));
    }

    /// Every knob of [cron] reaches the runtime as written.
    #[test]
    fn the_settings_follow_the_config() {
        let config = crate::config::cron::CronConfig {
            enabled: true,
            tick_secs: 5,
            shell_timeout_secs: 300,
            output_limit: 1024,
            max_failures: 7,
            max_concurrent_shells: 3,
            recheck_secs: 15,
            stalled_after_secs: 600,
            top_of_hour_stagger_secs: 0,
            catchup_limit: 2,
            catchup_stagger_ms: 1_000,
            catchup_agent_delay_secs: 30,
        };
        let settings = CronSettings::from(&config);
        assert_eq!(settings.tick, Duration::from_secs(5));
        assert_eq!(settings.shell_timeout, Duration::from_secs(300));
        assert_eq!(settings.output_limit, 1024);
        assert_eq!(settings.max_failures, 7);
        assert_eq!(settings.max_concurrent_shells, 3);
        assert_eq!(settings.recheck, Duration::from_secs(15));
        assert_eq!(settings.stalled_after, Duration::from_secs(600));
        assert_eq!(settings.top_of_hour_stagger, Duration::ZERO);
        assert_eq!(settings.catchup_limit, 2);
        assert_eq!(settings.catchup_stagger, Duration::from_millis(1_000));
        assert_eq!(settings.catchup_agent_delay, Duration::from_secs(30));
    }
}
