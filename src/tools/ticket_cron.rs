//! cron for the Ticket runtime: a job belongs to one Conversation, so the
//! scheduler knows where its notifications go without a Thread.

use std::sync::Arc;

use anyhow::{Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::clock::Clock;
use crate::database::Database;
use crate::permissions::ToolGroup;
use crate::schedule::Recurrence;
use crate::ticket::{CronJobKind, CronNotify, CronOverlap, TicketCronJob};
use crate::tools::{BoxedFuture, Tool, ToolContext};

const MAX_JOBS_PER_SCOPE: usize = 50;

pub struct TicketCronTool {
    database: Arc<Database>,
    clock: Clock,
}

impl TicketCronTool {
    pub fn new(database: Arc<Database>, clock: Clock) -> Self {
        Self { database, clock }
    }

    async fn conversation_id(&self, args: &CronArgs, ctx: &ToolContext) -> Result<String> {
        if let Some(id) = trimmed(&args.conversation) {
            return Ok(id);
        }
        if let Some(worker) = self
            .database
            .ticket_worker_by_session(ctx.session_key.as_str())
            .await?
            && let Some(assignment) = worker.active_assignment()
            && let Some(ticket) = self.database.load_ticket(&assignment.ticket_id).await?
            && let Some(target) = ticket.targets.iter().find(|target| target.is_origin)
        {
            return Ok(target.conversation_id.clone());
        }
        let mut conversations = self.database.conversations_for_scope(&ctx.scope).await?;
        match conversations.len() {
            1 => Ok(conversations.remove(0).id),
            0 => bail!("this scope has no conversation to schedule into"),
            _ => {
                let ids: Vec<&str> = conversations.iter().map(|c| c.id.as_str()).collect();
                bail!(
                    "this scope has several conversations; pass conversation= (one of {})",
                    ids.join(", ")
                )
            }
        }
    }
}

#[derive(Clone, Deserialize)]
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
    /// kind=shell: a script inside the scope workspace.
    #[serde(default)]
    pub script: Option<String>,
    /// kind=shell with script: the interpreter, bash by default.
    #[serde(default)]
    pub interpreter: Option<String>,
    /// Where the command runs, relative to the workspace; defaults to its root.
    #[serde(default)]
    pub workdir: Option<String>,
    /// kind=remind: the line the Router should say.
    #[serde(default)]
    pub text: Option<String>,
    /// kind=task: what the Worker is being started to do.
    #[serde(default)]
    pub brief: Option<String>,
    /// A short label for lists.
    #[serde(default)]
    pub name: Option<String>,
    /// always, on_failure, on_change or never.
    #[serde(default)]
    pub notify: Option<String>,
    /// skip, queue, replace or parallel.
    #[serde(default)]
    pub overlap: Option<String>,
    /// The Conversation the job reports into. Optional when the scope has only
    /// one, or when a Worker's Ticket already names it.
    #[serde(default)]
    pub conversation: Option<String>,
}

fn trimmed(raw: &Option<String>) -> Option<String> {
    raw.as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
}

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
    Recurrence::every(&every.expect("one of the three was given"))
}

fn job_line(job: &TicketCronJob) -> String {
    format!(
        "{} · {} · {} · conversation {} · notify={} · next {}",
        job.id,
        if job.enabled { "on" } else { "off" },
        job.kind.as_str(),
        job.conversation_id,
        job.notify.as_str(),
        job.next_at
    )
}

impl Tool for TicketCronTool {
    type Args = CronArgs;
    const NAME: &'static str = "cron";
    // Scheduling is a conversation-level action, not a shell: the Router may
    // schedule a line to say without gaining Exec. The dangerous kinds are
    // gated inside `call`: kind=shell needs the Exec group, kind=task needs a
    // Ticket Worker assignment.
    const GROUP: ToolGroup = ToolGroup::Schedule;

    fn description(&self) -> &str {
        "Schedule work for a conversation: run a shell command, say a line, or start a Worker, either on a cron expression, once at a given time, or at a fixed interval. Jobs survive restarts; notifications come back through the Router."
    }

    fn system_description(&self) -> &str {
        "cron belongs to one Conversation, which is where notifications are sent; pass conversation= when the scope has more than one. kind=shell runs a command in the scope workspace and records stdout, stderr and exit code; kind=remind hands the Router a line to say; kind=task creates an automation Ticket and starts a Worker with brief. In the Router only kind=remind is available; shell and task need a Worker, and shell also needs shell access. `schedule` is a five-field cron expression, `at` is one time (+2m, 22:00, 2026-11-26 09:00) and disables the job after firing, `every` is a fixed interval of at least one minute. times=N stops after N firings. notify is always, on_failure, on_change or never (default: on_failure for shell, always otherwise). overlap is skip, queue, replace or parallel (default skip). Nothing fires while the process is down; a missed occurrence runs once on restart, never the backlog."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["add", "list", "enable", "disable", "remove"], "description": "what to do"},
                "id": {"type": "string", "description": "job id, for enable / disable / remove"},
                "schedule": {"type": "string", "description": "repeating: five-field cron expression, like 0 9 * * 1-5"},
                "at": {"type": "string", "description": "one-off: +2m, +1h, 22:00, or 2026-11-26 09:00"},
                "every": {"type": "string", "description": "fixed interval: 90s, 5m, 2h"},
                "times": {"type": "integer", "description": "stop after this many firings"},
                "kind": {"type": "string", "enum": ["shell", "remind", "task"], "description": "what to run when it fires"},
                "command": {"type": "string", "description": "kind=shell: the command"},
                "script": {"type": "string", "description": "kind=shell: a script path inside the workspace"},
                "interpreter": {"type": "string", "description": "kind=shell with script: bash by default"},
                "workdir": {"type": "string", "description": "where the command runs, relative to the workspace root"},
                "text": {"type": "string", "description": "kind=remind: the line to say"},
                "brief": {"type": "string", "description": "kind=task: what the Worker should do"},
                "name": {"type": "string", "description": "short label for lists"},
                "notify": {"type": "string", "enum": ["always", "on_failure", "on_change", "never"], "description": "when a run reaches the Router"},
                "overlap": {"type": "string", "enum": ["skip", "queue", "replace", "parallel"], "description": "what to do when the previous run is still active"},
                "conversation": {"type": "string", "description": "conversation id; defaults to the Worker's Ticket conversation or the scope's only conversation"}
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
                    let jobs = self.database.ticket_cron_jobs_for_scope(&ctx.scope).await?;
                    if jobs.is_empty() {
                        return Ok("no cron jobs in this scope".to_owned());
                    }
                    return Ok(jobs.iter().map(job_line).collect::<Vec<_>>().join("\n"));
                }
                "enable" | "disable" | "remove" => {
                    let id = trimmed(&args.id)
                        .ok_or_else(|| anyhow::anyhow!("cron {action} needs an id"))?;
                    let Some(job) = self.database.load_ticket_cron_job(&id).await? else {
                        bail!("no cron job {id:?} in this scope");
                    };
                    if job.scope != ctx.scope {
                        bail!("cron job {id:?} belongs to another scope");
                    }
                    if action == "remove" {
                        self.database.remove_ticket_cron_job(&id).await?;
                        return Ok(format!("removed {id}"));
                    }
                    let enabled = action == "enable";
                    self.database.set_ticket_cron_enabled(&id, enabled).await?;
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
            let conversation_id = self.conversation_id(&args, &ctx).await?;
            let conversation = self
                .database
                .load_conversation(&conversation_id)
                .await?
                .ok_or_else(|| {
                    anyhow::anyhow!("conversation {conversation_id:?} does not exist")
                })?;
            if conversation.scope != ctx.scope {
                bail!(
                    "conversation {} belongs to scope {}, not {}",
                    conversation.id,
                    conversation.scope,
                    ctx.scope
                );
            }

            let kind_text = trimmed(&args.kind)
                .ok_or_else(|| anyhow::anyhow!("cron add needs a kind: shell, remind or task"))?;
            let kind = CronJobKind::parse(&kind_text)?;
            // Scheduling is ordinary for every Ticket session; running a
            // command or opening a Ticket is not. Exec is the same gate bash
            // uses, and task would otherwise let the Router mint the automation
            // Tickets it is not allowed to create.
            match kind {
                CronJobKind::Shell if !ctx.groups.contains(&ToolGroup::Exec) => bail!(
                    "cron kind shell needs shell access, which this session does not have; only kind remind is available here"
                ),
                CronJobKind::Task
                    if self
                        .database
                        .ticket_worker_by_session(ctx.session_key.as_str())
                        .await?
                        .is_none() =>
                {
                    bail!(
                        "cron kind task starts an automation Ticket and only a Ticket Worker may create one; dispatch a Ticket instead"
                    )
                }
                _ => {}
            }
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|elapsed| elapsed.subsec_nanos())
                .unwrap_or(0);
            let mut job = TicketCronJob::from_recurrence(
                format!("c{now}-{nanos:09}"),
                conversation.id.clone(),
                ctx.scope.clone(),
                kind,
                CronNotify::OnFailure,
                recurrence.clone(),
                0,
            );
            job.timezone = self.clock.label().to_owned();
            job.overlap_policy = match trimmed(&args.overlap).as_deref() {
                Some(value) => CronOverlap::parse(value)?,
                None => CronOverlap::Skip,
            };
            job.notify = match trimmed(&args.notify).as_deref() {
                Some(value) => CronNotify::parse(value)?,
                None if kind == CronJobKind::Shell => CronNotify::OnFailure,
                None => CronNotify::Always,
            };
            job.name = trimmed(&args.name);
            job.max_runs = match args.times {
                Some(times) if times < 1 => bail!("cron times must be at least 1, got {times}"),
                times => times,
            };
            match kind {
                CronJobKind::Shell => {
                    job.command = trimmed(&args.command);
                    job.script_path = trimmed(&args.script);
                    if job.command.is_some() && job.script_path.is_some() {
                        bail!("cron shell takes a command or a script, not both");
                    }
                    if job.command.is_none() && job.script_path.is_none() {
                        bail!("cron kind shell needs a command or a script");
                    }
                    job.interpreter = trimmed(&args.interpreter);
                    job.workdir = trimmed(&args.workdir);
                }
                CronJobKind::Remind => {
                    job.prompt =
                        Some(trimmed(&args.text).ok_or_else(|| {
                            anyhow::anyhow!("cron kind remind needs text to say")
                        })?);
                }
                CronJobKind::Task => {
                    job.brief = Some(
                        trimmed(&args.brief)
                            .ok_or_else(|| anyhow::anyhow!("cron kind task needs a brief"))?,
                    );
                }
            }
            if self
                .database
                .ticket_cron_jobs_for_scope(&ctx.scope)
                .await?
                .len()
                >= MAX_JOBS_PER_SCOPE
            {
                bail!("this scope already has {MAX_JOBS_PER_SCOPE} cron jobs; remove one first");
            }
            job.next_at = recurrence
                .next_after(now, &self.clock)?
                .ok_or_else(|| anyhow::anyhow!("that schedule has no future firing"))?;
            job.validate()?;
            self.database.save_ticket_cron_job(&job).await?;
            Ok(json!({
                "id": job.id,
                "conversation": job.conversation_id,
                "schedule": job.rrule,
                "next_at": job.next_at,
            })
            .to_string())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{Conversation, ConversationKind};

    fn clock() -> Clock {
        Clock::parse("+08:00").unwrap()
    }

    #[test]
    fn a_ticket_worker_can_schedule_cron_jobs() {
        assert!(crate::worker::WORKER_TOOL_GROUPS.contains(&<TicketCronTool as Tool>::GROUP));
    }

    async fn tool() -> (TicketCronTool, Arc<Database>, crate::tools::ToolContext) {
        let database = Arc::new(Database::in_memory().await.unwrap());
        database
            .save_conversation(
                &Conversation::new(
                    "conv:1",
                    "telegram",
                    "bot",
                    "1",
                    ConversationKind::Dm,
                    crate::scope::OWNER_SCOPE,
                    1,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let mut ctx = crate::tools::test_context();
        ctx.db = Some(database.clone());
        ctx.session_key = crate::channel::SessionKey::from("agent:main:ticket_router:owner");
        let tool = TicketCronTool::new(database.clone(), clock());
        (tool, database, ctx)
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
            overlap: None,
            conversation: None,
        }
    }

    #[tokio::test]
    async fn a_reminder_is_stored_with_the_scopes_only_conversation() {
        let (tool, database, ctx) = tool().await;
        let mut add = args("add");
        add.every = Some("5m".to_string());
        add.kind = Some("remind".to_string());
        add.text = Some("stand up".to_string());
        let answer = tool.call(add, ctx).await.unwrap();
        assert!(answer.contains("conv:1"));
        let jobs = database
            .ticket_cron_jobs_for_scope(crate::scope::OWNER_SCOPE)
            .await
            .unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].conversation_id, "conv:1");
        assert_eq!(jobs[0].prompt.as_deref(), Some("stand up"));
    }

    #[tokio::test]
    async fn only_reminders_are_open_to_a_session_without_exec() {
        let (tool, database, mut ctx) = tool().await;
        ctx.groups = vec![ToolGroup::Schedule];
        let mut shell = args("add");
        shell.every = Some("5m".to_string());
        shell.kind = Some("shell".to_string());
        shell.command = Some("echo hi".to_string());
        assert_eq!(
            tool.call(shell.clone(), ctx.clone())
                .await
                .unwrap_err()
                .to_string(),
            "cron kind shell needs shell access, which this session does not have; only kind remind is available here"
        );
        let mut task = shell.clone();
        task.kind = Some("task".to_string());
        task.command = None;
        task.brief = Some("summarise the news".to_string());
        assert_eq!(
            tool.call(task, ctx.clone()).await.unwrap_err().to_string(),
            "cron kind task starts an automation Ticket and only a Ticket Worker may create one; dispatch a Ticket instead"
        );
        let mut remind = shell;
        remind.kind = Some("remind".to_string());
        remind.command = None;
        remind.text = Some("stand up".to_string());
        assert!(tool.call(remind, ctx).await.unwrap().contains("conv:1"));
        assert_eq!(
            database
                .ticket_cron_jobs_for_scope(crate::scope::OWNER_SCOPE)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn a_session_with_exec_may_schedule_shell_work() {
        let (tool, database, mut ctx) = tool().await;
        ctx.groups = vec![ToolGroup::Exec, ToolGroup::Schedule];
        let mut add = args("add");
        add.every = Some("1h".to_string());
        add.kind = Some("shell".to_string());
        add.command = Some("echo hi".to_string());
        assert!(tool.call(add, ctx).await.unwrap().contains("conv:1"));
        let jobs = database
            .ticket_cron_jobs_for_scope(crate::scope::OWNER_SCOPE)
            .await
            .unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].command.as_deref(), Some("echo hi"));
    }

    #[tokio::test]
    async fn a_job_can_only_be_touched_from_its_own_scope() {
        let (tool, database, mut ctx) = tool().await;
        let mut job = TicketCronJob::new(
            "c9",
            "conv:1",
            "chat:other",
            CronJobKind::Remind,
            CronNotify::Always,
            "every 60s",
            9999999999999,
        );
        job.prompt = Some("hello".to_string());
        database.save_ticket_cron_job(&job).await.unwrap();
        let mut remove = args("remove");
        remove.id = Some("c9".to_string());
        assert_eq!(
            tool.call(remove.clone(), ctx.clone())
                .await
                .unwrap_err()
                .to_string(),
            "cron job \"c9\" belongs to another scope"
        );
        ctx.scope = "chat:other".to_string();
        assert_eq!(tool.call(remove, ctx).await.unwrap(), "removed c9");
    }
}
