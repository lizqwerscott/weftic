//! cron: the router's own repeating jobs.
//!
//! A job is a decision the router already made once, stored so the host can
//! carry it out on time: run a command, say a line, or start a worker. The
//! tool only writes rows; the cron runtime does the firing.

use std::sync::Arc;

use anyhow::{Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::clock::Clock;
use crate::database::Database;
use crate::database::crons::CronJob;
use crate::permissions::ToolGroup;
use crate::schedule::Recurrence;
use crate::thread::ThreadId;
use crate::tools::{BoxedFuture, Tool, ToolContext};

/// How many jobs one scope may keep. A router that schedules more than this
/// is almost certainly looping on its own reminders.
const MAX_JOBS_PER_SCOPE: usize = 50;

pub struct CronTool {
    database: Arc<Database>,
    clock: Clock,
    /// Wakes the runtime after a write, so a job due in a few seconds does not
    /// wait for the ticker's cap.
    wake: Option<Arc<tokio::sync::Notify>>,
}

impl CronTool {
    pub fn new(database: Arc<Database>, clock: Clock) -> Self {
        Self {
            database,
            clock,
            wake: None,
        }
    }

    /// Same as [`Self::new`], waking the cron runtime whenever a job changes.
    pub fn with_wake(
        database: Arc<Database>,
        clock: Clock,
        wake: Arc<tokio::sync::Notify>,
    ) -> Self {
        Self {
            database,
            clock,
            wake: Some(wake),
        }
    }

    fn wake_ticker(&self) {
        if let Some(wake) = &self.wake {
            wake.notify_one();
        }
    }
}

#[derive(Deserialize)]
pub struct CronArgs {
    /// add, list, enable, disable or remove
    pub action: String,
    /// The job id, for enable / disable / remove.
    #[serde(default)]
    pub id: Option<String>,
    /// Five-field cron expression: minute hour day month weekday.
    #[serde(default)]
    pub schedule: Option<String>,
    /// A one-off time: `+2m`, `+1h`, or `2026-11-26 09:00`.
    #[serde(default)]
    pub at: Option<String>,
    /// A fixed interval cron cannot express: `90s`, `5m`, `2h`.
    #[serde(default)]
    pub every: Option<String>,
    /// Stop after this many firings.
    #[serde(default)]
    pub times: Option<i64>,
    /// shell, remind or task.
    #[serde(default)]
    pub kind: Option<String>,
    /// kind=shell: the command to run.
    #[serde(default)]
    pub command: Option<String>,
    /// kind=shell: a script inside the scope workspace instead of a command.
    #[serde(default)]
    pub script: Option<String>,
    /// kind=shell with script: the interpreter, bash by default.
    #[serde(default)]
    pub interpreter: Option<String>,
    /// Where the command runs, relative to the workspace; defaults to its root.
    #[serde(default)]
    pub workdir: Option<String>,
    /// kind=remind: the line the router should say.
    #[serde(default)]
    pub text: Option<String>,
    /// kind=task: what the worker is being started to do.
    #[serde(default)]
    pub brief: Option<String>,
    /// A short label for lists.
    #[serde(default)]
    pub name: Option<String>,
    /// When the router hears about a run: always, on_failure, on_change, never.
    #[serde(default)]
    pub notify: Option<String>,
    /// The chat thread this job reports into; its target is where results go.
    #[serde(default)]
    pub thread: Option<String>,
}

fn trimmed(raw: &Option<String>) -> Option<String> {
    raw.as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
}

fn notify_for(kind: &str, raw: Option<&str>) -> Result<String> {
    let notify = match raw.map(str::trim).filter(|raw| !raw.is_empty()) {
        Some(notify) => notify.to_owned(),
        // A shell job that prints the same thing every hour would otherwise
        // wake the router on every tick; a reminder has nothing to compare.
        None => match kind {
            "shell" => "on_failure".to_owned(),
            _ => "always".to_owned(),
        },
    };
    if !matches!(
        notify.as_str(),
        "always" | "on_failure" | "on_change" | "never"
    ) {
        bail!("notify must be always, on_failure, on_change or never, got {notify:?}");
    }
    Ok(notify)
}

/// Exactly one of `schedule`, `at` and `every` decides when the job fires.
fn recurrence_for(args: &CronArgs, now: i64, clock: &Clock) -> Result<Recurrence> {
    let schedule = trimmed(&args.schedule);
    let at = trimmed(&args.at);
    let every = trimmed(&args.every);
    let given = [schedule.is_some(), at.is_some(), every.is_some()]
        .iter()
        .filter(|given| **given)
        .count();
    match given {
        0 => bail!("cron add needs a schedule like 0 9 * * 1-5, or at=+2m, or every=5m"),
        1 => {}
        _ => bail!("cron add takes one of schedule, at, every - not several"),
    }
    if let Some(spec) = schedule {
        return Recurrence::cron(&spec);
    }
    if let Some(at) = at {
        return Recurrence::once(&at, now, clock);
    }
    let every = every.expect("one of the three was given");
    Recurrence::every(&every)
}

fn job_line(job: &CronJob) -> String {
    let state = if job.enabled { "on" } else { "off" };
    let notify = if job.notify.is_empty() {
        "-"
    } else {
        job.notify.as_str()
    };
    format!(
        "{} · {} · notify={} · {} · next {}",
        job.id,
        state,
        notify,
        job.describe(),
        job.next_run_at
    )
}

impl Tool for CronTool {
    type Args = CronArgs;
    const NAME: &'static str = "cron";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        "Schedule work for this scope: run a shell command, say a line, or start a worker, either on a cron expression, once at a given time, or at a fixed interval. Jobs are yours alone and survive restarts; every firing comes back to you as an event you can answer or ignore."
    }

    fn system_description(&self) -> &str {
        "cron stores a decision you already made so the host can repeat it: kind=shell runs a command in this scope's workspace and tells you its exit code and output, kind=remind hands you a line to say, and kind=task starts a worker with brief and gives it a new thread rooted at the scheduled event. When it fires is one of three: `schedule` is a standard five-field cron expression (minute hour day month weekday) in the configured time zone, 0 9 * * 1-5 is weekdays at 09:00; `at` is a single time — +2m, a clock time like 22:00 meaning the next time it comes around, or a date like 2026-11-26 09:00 — and the job disables itself after that one firing; `every` is a fixed interval cron cannot express, 90m or 45s, minimum one minute. `times=3` stops a job after three firings. notify decides when a run reaches you: every run, only failures, only when the output changed, or never (the run is still recorded). A job that fails three times in a row is disabled and you are told. Nothing fires while the process is down; on restart a missed schedule runs once, never the backlog."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["add", "list", "enable", "disable", "remove"], "description": "what to do"},
                "id": {"type": "string", "description": "job id, for enable / disable / remove"},
                "schedule": {"type": "string", "description": "repeating: five-field cron expression, like 0 9 * * 1-5"},
                "at": {"type": "string", "description": "one-off: +2m, +1h, 22:00 (the next time it comes around), or 2026-11-26 09:00"},
                "every": {"type": "string", "description": "fixed interval cron cannot express: 90s, 5m, 2h"},
                "times": {"type": "integer", "description": "stop after this many firings"},
                "kind": {"type": "string", "enum": ["shell", "remind", "task"], "description": "what to run when it fires"},
                "command": {"type": "string", "description": "kind=shell: the command"},
                "script": {"type": "string", "description": "kind=shell: a script path inside the workspace"},
                "interpreter": {"type": "string", "description": "kind=shell with script: bash by default"},
                "workdir": {"type": "string", "description": "where the command runs, relative to the workspace root"},
                "text": {"type": "string", "description": "kind=remind: the line to say"},
                "brief": {"type": "string", "description": "kind=task: what the worker should do"},
                "name": {"type": "string", "description": "short label for lists"},
                "notify": {"type": "string", "enum": ["always", "on_failure", "on_change", "never"], "description": "when a run reaches you"},
                "thread": {"type": "string", "description": "the chat thread this job reports into"}
            },
            "required": ["action"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let action = args.action.trim();
            match action {
                "list" => {
                    let jobs = self.database.crons_for_scope(&ctx.scope).await?;
                    if jobs.is_empty() {
                        return Ok("no cron jobs in this scope".to_owned());
                    }
                    let lines: Vec<String> = jobs.iter().map(job_line).collect();
                    return Ok(lines.join("\n"));
                }
                "enable" | "disable" | "remove" => {
                    let id = trimmed(&args.id)
                        .ok_or_else(|| anyhow::anyhow!("cron {action} needs an id"))?;
                    let Some(job) = self.database.cron_job(&id).await? else {
                        bail!("no cron job {id:?} in this scope");
                    };
                    if job.scope != ctx.scope {
                        bail!("cron job {id:?} belongs to another scope");
                    }
                    if action == "remove" {
                        self.database.remove_cron(&id).await?;
                        return Ok(format!("removed {id}"));
                    }
                    let enabled = action == "enable";
                    self.database.set_cron_enabled(&id, enabled).await?;
                    if enabled {
                        // It may be due already; do not make it wait for the cap.
                        self.wake_ticker();
                    }
                    return Ok(format!(
                        "{id} is now {}",
                        if enabled { "on" } else { "off" }
                    ));
                }
                "add" => {}
                other => {
                    bail!("cron action must be add, list, enable, disable or remove, got {other:?}")
                }
            }

            let now = (self.clock.now().unix_timestamp_nanos() / 1_000_000) as i64;
            let recurrence = recurrence_for(&args, now, &self.clock)?;
            let schedule_text = recurrence.spec();
            let kind = trimmed(&args.kind)
                .ok_or_else(|| anyhow::anyhow!("cron add needs a kind: shell, remind or task"))?;
            let thread_text = trimmed(&args.thread).ok_or_else(|| {
                anyhow::anyhow!("cron add needs a thread: the chat this job reports into")
            })?;
            let thread = ThreadId::from(thread_text.as_str());
            if self.database.thread_target(&thread).await?.is_none() {
                bail!(
                    "thread {thread_text:?} has no delivery target; schedule from a chat that exists"
                );
            }

            let (command, script, interpreter, prompt, brief) = match kind.as_str() {
                "shell" => {
                    let command = trimmed(&args.command);
                    let script = trimmed(&args.script);
                    if command.is_some() && script.is_some() {
                        bail!("cron shell takes a command or a script, not both");
                    }
                    if command.is_none() && script.is_none() {
                        bail!("cron kind shell needs a command or a script");
                    }
                    (command, script, trimmed(&args.interpreter), None, None)
                }
                "remind" => {
                    let text = trimmed(&args.text)
                        .ok_or_else(|| anyhow::anyhow!("cron kind remind needs text to say"))?;
                    (None, None, None, Some(text), None)
                }
                "task" => {
                    let brief = trimmed(&args.brief)
                        .ok_or_else(|| anyhow::anyhow!("cron kind task needs a brief"))?;
                    (None, None, None, None, Some(brief))
                }
                other => bail!("cron kind must be shell, remind or task, got {other:?}"),
            };

            let existing = self.database.crons_for_scope(&ctx.scope).await?;
            if existing.len() >= MAX_JOBS_PER_SCOPE {
                bail!("this scope already has {MAX_JOBS_PER_SCOPE} cron jobs; remove one first");
            }

            let max_runs = match args.times {
                Some(times) if times < 1 => bail!("cron times must be at least 1, got {times}"),
                times => times,
            };
            let next_run_at = recurrence
                .next_after(now, &self.clock)?
                .ok_or_else(|| anyhow::anyhow!("that schedule has no future firing"))?;
            let (run_at, every_secs) = match &recurrence {
                Recurrence::Once { at } => (Some(*at), None),
                Recurrence::Every { secs } => (None, Some(*secs as i64)),
                Recurrence::Cron(_) => (None, None),
            };
            let id = format!("c{now}");
            let notify = notify_for(&kind, args.notify.as_deref())?;
            let job = CronJob {
                id: id.clone(),
                scope: ctx.scope.clone(),
                kind,
                command,
                script_path: script,
                interpreter,
                workdir: trimmed(&args.workdir),
                prompt,
                brief,
                name: trimmed(&args.name),
                origin_thread: Some(thread_text.clone()),
                created_by: ctx.session_key.as_str().to_owned(),
                schedule: schedule_text.clone(),
                recurrence: match &recurrence {
                    Recurrence::Cron(_) => "cron".to_owned(),
                    Recurrence::Once { .. } => "once".to_owned(),
                    Recurrence::Every { .. } => "every".to_owned(),
                },
                run_at,
                every_secs,
                max_runs,
                runs: 0,
                timezone: self.clock.label().to_owned(),
                notify,
                next_run_at,
                last_run_at: None,
                last_result: None,
                fail_count: 0,
                enabled: true,
                created_at: now,
            };
            self.database.create_cron(&job).await?;
            // A job due in a few seconds must not wait for the ticker's cap.
            self.wake_ticker();

            Ok(json!({
                "id": id,
                "schedule": schedule_text,
                "next_run_at": next_run_at,
                "thread": thread_text,
            })
            .to_string())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clock() -> Clock {
        Clock::parse("+08:00").unwrap()
    }

    async fn tool() -> CronTool {
        let database = Arc::new(Database::in_memory().await.unwrap());
        CronTool::new(database, clock())
    }

    async fn call(tool: &CronTool, args: CronArgs) -> String {
        match tool.call(args, crate::tools::test_context()).await {
            Ok(answer) => answer,
            Err(error) => format!("{error:#}"),
        }
    }

    fn args(action: &str) -> CronArgs {
        CronArgs {
            action: action.to_owned(),
            id: None,
            schedule: None,
            at: None,
            every: None,
            times: None,
            kind: None,
            command: None,
            script: None,
            interpreter: None,
            workdir: None,
            text: None,
            brief: None,
            name: None,
            notify: None,
            thread: None,
        }
    }

    #[tokio::test]
    async fn an_empty_scope_lists_nothing() {
        let tool = tool().await;
        assert_eq!(
            call(&tool, args("list")).await,
            "no cron jobs in this scope"
        );
    }

    #[tokio::test]
    async fn add_names_what_is_missing() {
        let tool = tool().await;
        assert_eq!(
            call(&tool, args("add")).await,
            "cron add needs a schedule like 0 9 * * 1-5, or at=+2m, or every=5m"
        );

        let mut both = args("add");
        both.schedule = Some("0 9 * * 1-5".to_owned());
        both.at = Some("+2m".to_owned());
        assert_eq!(
            call(&tool, both).await,
            "cron add takes one of schedule, at, every - not several"
        );

        let mut once = args("add");
        once.at = Some("+2m".to_owned());
        assert_eq!(
            call(&tool, once).await,
            "cron add needs a kind: shell, remind or task"
        );

        let mut with_schedule = args("add");
        with_schedule.schedule = Some("0 9 * * 1-5".to_owned());
        assert_eq!(
            call(&tool, with_schedule).await,
            "cron add needs a kind: shell, remind or task"
        );
    }

    #[tokio::test]
    async fn an_unknown_action_is_named_back() {
        let tool = tool().await;
        assert_eq!(
            call(&tool, args("fire")).await,
            "cron action must be add, list, enable, disable or remove, got \"fire\""
        );
    }

    #[tokio::test]
    async fn a_missing_job_says_so() {
        let tool = tool().await;
        let mut remove = args("remove");
        remove.id = Some("c9".to_owned());
        assert_eq!(
            call(&tool, remove).await,
            "no cron job \"c9\" in this scope"
        );
    }

    #[test]
    fn notify_defaults_follow_the_kind() {
        assert_eq!(notify_for("shell", None).unwrap(), "on_failure");
        assert_eq!(notify_for("remind", None).unwrap(), "always");
        assert_eq!(notify_for("task", None).unwrap(), "always");
        assert_eq!(notify_for("shell", Some("never")).unwrap(), "never");
        assert_eq!(
            notify_for("task", Some("sometimes"))
                .unwrap_err()
                .to_string(),
            "notify must be always, on_failure, on_change or never, got \"sometimes\""
        );
    }
}
