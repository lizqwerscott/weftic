use std::time::Duration;

use anyhow::{Result, anyhow};
use serde::Deserialize;
use serde_json::json;

use crate::{jobs, permissions::ToolGroup, tools::ToolContext};

use super::Tool;

const BASH_DEFAULT_WAIT_MS: u64 = 120_000;
const BASH_MAX_WAIT_MS: u64 = 600_000;
/// A foreground call that has produced nothing for this long hands the job
/// back to the model instead of holding the whole step open.
const BASH_QUIET_MS: u64 = 10_000;
const BASH_MIN_QUIET_MS: u64 = 1_000;
const BASH_MAX_QUIET_MS: u64 = 300_000;

#[derive(Deserialize)]
pub struct BashToolArgs {
    description: String,
    command: String,
    workdir: Option<String>,
    timeout_ms: Option<u64>,
    idle_ms: Option<u64>,
    #[serde(default)]
    background: bool,
}

pub struct BashTool;

impl Tool for BashTool {
    type Args = BashToolArgs;
    const NAME: &'static str = "bash";
    const GROUP: ToolGroup = ToolGroup::Exec;

    fn description(&self) -> &str {
        "Run a shell command in a fresh shell and return its output. The command runs inside bubblewrap: it can read the workspace roots and the system directories, cannot see the host home, has a private PID namespace and /tmp, and shares the network. If bubblewrap is not installed this tool refuses to run, so there is no unsandboxed fallback. Long output is kept on disk under .weftic/spill and only the tail is returned; the footer gives the file path for read and grep. Every call is a job: with background: true the call returns a job id immediately and the job keeps running after the turn; a foreground call returns as soon as the command settles, once it has produced no output for idle_ms (default 10000), or once timeout_ms elapses; in the last two cases the job is promoted to the background instead of being killed, and you get a notice when it finishes. Use job_output, job_list and job_kill to read and control jobs. Provide description before command. Before any delete or move, verify the resolved target path; guard variables in such paths so an unset variable fails instead of expanding to an empty string."
    }

    fn system_description(&self) -> &str {
        "Check the [exit code: N] marker on every bash result; investigate failures before moving on. A promoted job keeps running: read its later output with job_output."
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
          "type": "object",
          "properties": {
            "description": {
              "type": "string",
              "description": "Clear, concise description of what this command does in active voice, 5-10 words (shown in the UI). Examples: \"ls\" -> \"List files in current directory\"; \"git status\" -> \"Show working tree status\"."
            },
            "command": {
              "type": "string",
              "description": "The bash command to execute."
            },
            "timeout_ms": {
              "type": "number",
              "description": "Upper bound on how long a foreground call waits before the job is promoted to the background; default 120000, maximum 600000. It does not kill the command."
            },
            "idle_ms": {
              "type": "number",
              "description": "How long a foreground call tolerates no new output before the job is promoted to the background; default 10000, minimum 1000, maximum 300000. Never exceeds timeout_ms."
            },
            "background": {
              "type": "boolean",
              "description": "Start the job and return its id immediately. The job keeps running after the turn; its result arrives as a notice and can be read with job_output."
            },
            "workdir": {
              "type": "string",
              "description": "Working directory. Optional; defaults to the workspace cwd. Relative paths resolve against the workspace cwd and must stay inside the workspace roots."
            }
          },
          "required": ["description", "command"]
        })
    }

    fn call<'a>(
        &'a self,
        args: Self::Args,
        ctx: ToolContext,
    ) -> super::BoxedFuture<'a, anyhow::Result<String>> {
        Box::pin(async move { bash(args, ctx).await })
    }
}

async fn bash(args: BashToolArgs, ctx: ToolContext) -> Result<String> {
    if args.description.is_empty() {
        return Err(anyhow!("description is empty"));
    }
    if args.command.is_empty() {
        return Err(anyhow!("command is empty"));
    }
    let workdir = match &args.workdir {
        Some(raw) => ctx.workspace.resolve(raw)?,
        None => ctx.workspace.cwd().to_path_buf(),
    };
    if !workdir.exists() {
        return Err(anyhow!("{} does not exist", workdir.display()));
    }
    if !workdir.is_dir() {
        return Err(anyhow!(
            "workdir is a file, not a directory: {}",
            workdir.display()
        ));
    }

    let sandbox = crate::sandbox::Sandbox::for_workspace(&ctx.workspace)?;

    let owner = ctx.session_key.as_str().to_owned();
    let job_id = jobs::global()
        .start(
            &args.command,
            workdir,
            Some((*ctx.spill).clone()),
            owner.clone(),
            Some(sandbox),
        )
        .await?;

    if args.background {
        jobs::global().arm_notice(&job_id, &owner);
        return Ok(format!(
            "started {job_id} in the background. This turn can end now; when it finishes you will get a notice with its output, and job_output job_id={job_id} reads more."
        ));
    }

    let wait_ms = args
        .timeout_ms
        .unwrap_or(BASH_DEFAULT_WAIT_MS)
        .min(BASH_MAX_WAIT_MS);
    let quiet_ms = args
        .idle_ms
        .unwrap_or(BASH_QUIET_MS)
        .clamp(BASH_MIN_QUIET_MS, BASH_MAX_QUIET_MS)
        .min(wait_ms);
    let (view, quiet) = jobs::global()
        .wait_quiet(
            &job_id,
            &owner,
            Duration::from_millis(quiet_ms),
            Some(Duration::from_millis(wait_ms)),
        )
        .await
        .ok_or_else(|| anyhow!("job {job_id} vanished before it settled"))?;

    let (_, delta, lossy, _, spilled) = jobs::global()
        .read(&job_id, &owner, false, Duration::ZERO)
        .await
        .ok_or_else(|| anyhow!("job {job_id} vanished before it settled"))?;

    if view.status.settled() {
        jobs::global().remove(&job_id);
        return Ok(render_settled(&view, &delta, lossy, &spilled));
    }

    jobs::global().arm_notice(&job_id, &owner);
    let reason = if quiet {
        format!("no output for {quiet_ms}ms")
    } else {
        format!("waited {wait_ms}ms")
    };
    Ok(render_promoted(&view, &delta, lossy, &spilled, &reason))
}

#[allow(clippy::items_after_test_module)]
#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::SessionKey;
    use crate::tools::job::{JobKillArgs, JobKillTool};
    use crate::tools::test_context;
    use crate::workspace::{Workspace, WorkspacePolicy, temp_base};

    /// A context with a real, temporary workspace root: the shared test context
    /// is rooted at /, which the sandbox refuses to bind read-write.
    fn context() -> ToolContext {
        let mut context = test_context();
        let base = temp_base("bash-sandbox");
        context.workspace = std::sync::Arc::new(
            Workspace::new(&WorkspacePolicy::new(&base)).expect("temporary workspace"),
        );
        context
    }

    fn args(command: &str, timeout_ms: Option<u64>, background: bool) -> BashToolArgs {
        BashToolArgs {
            description: "run".to_owned(),
            command: command.to_owned(),
            workdir: None,
            timeout_ms,
            idle_ms: None,
            background,
        }
    }

    fn started_id(text: &str) -> String {
        text.split_whitespace()
            .nth(1)
            .expect("job id follows the verb")
            .to_owned()
    }

    #[tokio::test]
    async fn a_foreground_call_returns_output_and_exit_code() {
        let output = BashTool
            .call(args("printf hello", None, false), context())
            .await
            .unwrap();
        assert!(output.starts_with("hello"), "{output}");
        assert!(output.contains("[exit code: 0]"), "{output}");
    }

    #[tokio::test]
    async fn a_slow_foreground_call_is_promoted_instead_of_killed() {
        let output = BashTool
            .call(args("printf started; sleep 2", Some(100), false), context())
            .await
            .unwrap();
        assert!(
            output.contains("was promoted to the background"),
            "{output}"
        );
        assert!(output.contains("started"), "{output}");
        let id = output
            .trim_start_matches('[')
            .split_whitespace()
            .next()
            .expect("promoted text names the job")
            .to_owned();
        let view = jobs::global()
            .wait(&id, "agent:main:test", Some(Duration::from_secs(5)))
            .await
            .expect("the promoted job is still registered");
        assert_eq!(view.status, jobs::Status::Completed);
        jobs::global().remove(&id);
    }

    #[tokio::test]
    async fn a_silent_foreground_call_is_promoted_before_its_timeout() {
        let mut args = args("printf started; sleep 5", Some(60_000), false);
        args.idle_ms = Some(1_000);
        let started = std::time::Instant::now();
        let output = BashTool.call(args, context()).await.unwrap();
        assert!(
            output.contains("was promoted to the background (no output for 1000ms)"),
            "{output}"
        );
        assert!(output.contains("started"), "{output}");
        assert!(started.elapsed().as_secs() < 4, "returned too late");

        let id = output
            .trim_start_matches('[')
            .split_whitespace()
            .next()
            .expect("promoted text names the job")
            .to_owned();
        // Peek at the status without blocking: the job is still running, it
        // was only handed back to the session.
        let view = jobs::global()
            .wait(&id, "agent:main:test", Some(Duration::from_millis(50)))
            .await
            .expect("the promoted job is still registered");
        assert_eq!(view.status, jobs::Status::Running);
        JobKillTool
            .call(JobKillArgs { job_id: id.clone() }, context())
            .await
            .unwrap();
        jobs::global()
            .wait(&id, "agent:main:test", Some(Duration::from_secs(5)))
            .await;
        jobs::global().remove(&id);
    }

    #[tokio::test]
    async fn output_keeps_a_foreground_call_alive_past_its_idle_window() {
        let mut args = args(
            "for _ in 1 2 3 4 5 6; do printf x; sleep 0.2; done; printf done",
            Some(60_000),
            false,
        );
        args.idle_ms = Some(1_000);
        let output = BashTool.call(args, context()).await.unwrap();
        assert!(!output.contains("promoted"), "{output}");
        assert!(output.contains("[exit code: 0]"), "{output}");
    }

    #[tokio::test]
    async fn a_background_job_can_be_killed_by_its_owner() {
        let output = BashTool
            .call(args("sleep 30", None, true), context())
            .await
            .unwrap();
        let id = started_id(&output);
        let stopped = JobKillTool
            .call(JobKillArgs { job_id: id.clone() }, context())
            .await
            .unwrap();
        assert_eq!(stopped, format!("stopping {id}"));

        let view = jobs::global()
            .wait(&id, "agent:main:test", Some(Duration::from_secs(5)))
            .await
            .expect("the job is still registered");
        assert_eq!(view.status, jobs::Status::Killed);

        let mut other = context();
        other.session_key = SessionKey::from("agent:main:other");
        let denied = JobKillTool
            .call(JobKillArgs { job_id: id.clone() }, other)
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(denied, format!("{id} belongs to another session"));
        jobs::global().remove(&id);
    }
}

fn render_settled(
    view: &jobs::JobView,
    delta: &str,
    lossy: bool,
    spilled: &[std::path::PathBuf],
) -> String {
    let mut out = String::new();
    if lossy {
        out.push_str("[earlier output was evicted; showing the retained tail]\n");
    }
    out.push_str(delta.trim_end_matches('\n'));
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
    out.push_str(&format!(
        "[{}]",
        view.detail.as_deref().unwrap_or(view.status.as_str())
    ));
    if !spilled.is_empty() {
        let paths: Vec<String> = spilled
            .iter()
            .map(|path| path.display().to_string())
            .collect();
        out.push_str(&format!("\n[full output: {}]", paths.join(", ")));
    }
    out
}

fn render_promoted(
    view: &jobs::JobView,
    delta: &str,
    lossy: bool,
    spilled: &[std::path::PathBuf],
    reason: &str,
) -> String {
    let mut out = format!(
        "[{} was promoted to the background ({reason}); still running]\n",
        view.id
    );
    if lossy {
        out.push_str("[earlier output was evicted; showing the retained tail]\n");
    }
    let body = delta.trim_end_matches('\n');
    if !body.is_empty() {
        out.push_str(body);
        out.push('\n');
    }
    if !spilled.is_empty() {
        let paths: Vec<String> = spilled
            .iter()
            .map(|path| path.display().to_string())
            .collect();
        out.push_str(&format!("[full output: {}]\n", paths.join(", ")));
    }
    out.push_str(&format!(
        "Read later output with job_output job_id={}; stop it with job_kill job_id={}.",
        view.id, view.id
    ));
    out
}
