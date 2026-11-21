use std::{
    process::{ExitStatus, Stdio},
    time::Duration,
};

use serde::Deserialize;

use anyhow::{Result, anyhow};
use serde_json::json;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;

use crate::spill::{CollectedOutput, StreamTail};
use crate::{permissions::ToolGroup, tools::ToolContext};

use super::Tool;

const BASH_DEFAULT_TIMEOUT_MS: u64 = 120_000;
const BASH_MAX_TIMEOUT_MS: u64 = 600_000;
const BASH_MAX_OUTPUT_BYTES: usize = 64_000;

#[derive(Deserialize)]
pub struct BashToolArgs {
    description: String,
    command: String,
    workdir: Option<String>,
    timeout_ms: Option<u64>,
    #[serde(default)]
    background: Option<bool>,
}

pub struct BashTool;

pub struct BashStopTool;

#[derive(Deserialize)]
pub struct BashStopArgs {
    job_id: String,
}

impl Tool for BashTool {
    type Args = BashToolArgs;
    const NAME: &'static str = "bash";
    const GROUP: ToolGroup = ToolGroup::Exec;

    fn description(&self) -> &str {
        "Execute a bash command (`bash -c`) and return its stdout/stderr. Each call runs in a fresh shell; pass `workdir` instead of using `cd`. Long output is kept on disk under `.weftic/spill` and only its tail is returned; the footer gives the file path, which `read` and `grep` can open. Set background: true for a long command: it keeps running after this turn and its result arrives as a new message; bash_stop kills it. Provide `description` before `command` in the arguments. Before any delete or move, verify that the resolved absolute target path is the intended one; never run it against a computed path you have not checked. An unset variable expands to an empty string, so guard variables in such paths with `${VAR:?}`."
    }

    fn system_description(&self) -> &str {
        "Check the [exit code: N] marker on every bash result; investigate failures before moving on."
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
          "type": "object",
          "properties": {
            "description": {
              "type": "string",
              "description": "Clear, concise description of what this command does in active voice, 5-10 words (shown in the UI). Examples: \"ls\" → \"List files in current directory\"; \"git status\" → \"Show working tree status\"; \"npm install\" → \"Install package dependencies\"."
            },
            "command": {
              "type": "string",
              "description": "The bash command to execute."
            },
            "timeout_ms": {
              "type": "number",
              "description": "Timeout in milliseconds for this command; defaults to the tool's built-in limit. The command is killed on expiry."
            },
            "background": {
              "type": "boolean",
              "description": "Run the command in the background and return a job id immediately. The turn ends now; when the job finishes its output arrives as a new message. Use bash_stop to kill it."
            },
            "workdir": {
              "type": "string",
              "description": "Working directory for this command. Optional; defaults to the workspace root. Relative paths resolve against the workspace root."
            },
          },
          "required": [
            "description",
            "command"
          ]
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

impl Tool for BashStopTool {
    type Args = BashStopArgs;
    const NAME: &'static str = "bash_stop";
    const GROUP: ToolGroup = ToolGroup::Exec;

    fn description(&self) -> &str {
        "Stop a background job started by bash with background: true. Returns the job id when the kill signal was delivered, or explains that the job is not running."
    }

    fn system_description(&self) -> &str {
        "Only background jobs started by this session can be stopped; a finished job is no longer running."
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
          "type": "object",
          "properties": {
            "job_id": {
              "type": "string",
              "description": "The job id returned by a background bash call, for example job-3."
            }
          },
          "required": ["job_id"]
        })
    }

    fn call<'a>(
        &'a self,
        args: Self::Args,
        _ctx: ToolContext,
    ) -> super::BoxedFuture<'a, anyhow::Result<String>> {
        Box::pin(async move {
            crate::jobs::global()
                .stop(&args.job_id)
                .map_err(|error| anyhow!(error))
        })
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

    let timeout_ms = args
        .timeout_ms
        .unwrap_or(BASH_DEFAULT_TIMEOUT_MS)
        .min(BASH_MAX_TIMEOUT_MS);

    if args.background == Some(true) {
        let job_id = crate::jobs::global().spawn(
            &args.command,
            workdir.clone(),
            Some((*ctx.spill).clone()),
            ctx.session_key.as_str().to_owned(),
            timeout_ms,
        );
        return Ok(format!(
            "started {job_id} in the background. This turn can end now; the job's output will arrive as a new message when it finishes (call bash_stop with job_id={job_id} to kill it)."
        ));
    }

    let mut cmd = Command::new("bash");
    cmd.arg("-c")
        .arg(&args.command)
        .current_dir(&workdir)
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd.spawn()?;
    let mut child_stdout = child.stdout.take().expect("stdout is piped");
    let mut child_stderr = child.stderr.take().expect("stderr is piped");
    let mut stdout = StreamTail::new(Some((*ctx.spill).clone()), BASH_MAX_OUTPUT_BYTES, "stdout");
    let mut stderr = StreamTail::new(Some((*ctx.spill).clone()), BASH_MAX_OUTPUT_BYTES, "stderr");

    let pump = async {
        let (out, err) = tokio::join!(
            pump_stream(&mut child_stdout, &mut stdout),
            pump_stream(&mut child_stderr, &mut stderr),
        );
        out?;
        err?;
        Ok::<(), std::io::Error>(())
    };

    let timed_out = match tokio::time::timeout(Duration::from_millis(timeout_ms), pump).await {
        Ok(Ok(())) => false,
        Ok(Err(error)) => return Err(anyhow!("reading command output failed: {error}")),
        Err(_) => true,
    };
    let status = if timed_out {
        let _ = child.kill().await;
        child.wait().await.ok()
    } else {
        child.wait().await.ok()
    };

    let (stdout_tail, stdout_truncated, stdout_spill) = stdout.finish();
    let (stderr_tail, stderr_truncated, stderr_spill) = stderr.finish();
    Ok(render_collected(
        CollectedOutput {
            stdout_tail,
            stderr_tail,
            stdout_truncated,
            stderr_truncated,
            stdout_spill,
            stderr_spill,
        },
        status,
        timed_out.then_some(timeout_ms),
    ))
}

async fn pump_stream<R>(reader: &mut R, sink: &mut StreamTail) -> std::io::Result<()>
where
    R: AsyncRead + Unpin,
{
    let mut buffer = [0u8; 16 * 1024];
    loop {
        let read = reader.read(&mut buffer).await?;
        if read == 0 {
            return Ok(());
        }
        sink.push(&buffer[..read]);
    }
}

#[cfg(test)]
fn tail(bytes: &[u8], max: usize) -> (String, bool) {
    if bytes.len() <= max {
        (String::from_utf8_lossy(bytes).into_owned(), false)
    } else {
        (
            String::from_utf8_lossy(&bytes[bytes.len() - max..]).into_owned(),
            true,
        )
    }
}

#[cfg(test)]
fn render_output(
    stdout: &[u8],
    stderr: &[u8],
    status: Option<ExitStatus>,
    timeout_ms: Option<u64>,
) -> String {
    let (out_text, out_truncated) = tail(stdout, BASH_MAX_OUTPUT_BYTES);
    let (err_text, err_truncated) = tail(stderr, BASH_MAX_OUTPUT_BYTES);
    render_parts(
        out_text,
        out_truncated,
        err_text,
        err_truncated,
        status,
        timeout_ms,
        None,
    )
}

/// What the model sees for a spilled run: the same tail, but the footer names
/// the file that holds the rest instead of claiming it is gone.
fn render_collected(
    output: crate::spill::CollectedOutput,
    status: Option<ExitStatus>,
    timeout_ms: Option<u64>,
) -> String {
    let footer = truncation_footer(&output);
    render_parts(
        output.stdout_tail,
        output.stdout_truncated,
        output.stderr_tail,
        output.stderr_truncated,
        status,
        timeout_ms,
        footer,
    )
}

fn truncation_footer(output: &crate::spill::CollectedOutput) -> Option<String> {
    if !output.stdout_truncated && !output.stderr_truncated {
        return None;
    }
    let mut paths = Vec::new();
    if output.stdout_truncated
        && let Some(path) = &output.stdout_spill
    {
        paths.push(path.display().to_string());
    }
    if output.stderr_truncated
        && let Some(path) = &output.stderr_spill
    {
        paths.push(path.display().to_string());
    }
    if paths.is_empty() {
        Some("\n[output truncated; full output unavailable]".to_owned())
    } else {
        Some(format!(
            "\n[output truncated; full output: {}]",
            paths.join(", ")
        ))
    }
}

fn render_parts(
    out_text: String,
    out_truncated: bool,
    err_text: String,
    err_truncated: bool,
    status: Option<ExitStatus>,
    timeout_ms: Option<u64>,
    footer: Option<String>,
) -> String {
    let mut body = String::new();
    if !out_text.is_empty() {
        body.push_str(&out_text);
    }
    if !err_text.is_empty() {
        if !body.is_empty() && !body.ends_with('\n') {
            body.push('\n');
        }
        body.push_str("[stderr]\n");
        body.push_str(&err_text);
    }
    if body.is_empty() {
        body.push_str("(no output)");
    }

    if let Some(footer) = footer {
        body.push_str(&footer);
    } else if out_truncated || err_truncated {
        body.push_str("\n[output truncated; full output unavailable]");
    }

    if let Some(timeout_ms) = timeout_ms {
        body.push_str(&format!("\n[timed out after {timeout_ms}ms]"));
    } else if let Some(status) = status {
        match status.code() {
            Some(0) => {}
            Some(code) => body.push_str(&format!("\n[exit code: {code}]")),
            None => {
                use std::os::unix::process::ExitStatusExt;
                if let Some(signal) = status.signal() {
                    body.push_str(&format!("\n[killed by signal: {signal}]"));
                }
            }
        }
    }

    body
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt;

    #[test]
    fn tail_keeps_short_output_intact() {
        let (text, truncated) = tail(b"hello", 10);
        assert_eq!(text, "hello");
        assert!(!truncated);
    }

    #[test]
    fn tail_keeps_the_end_of_long_output() {
        let (text, truncated) = tail(b"0123456789", 4);
        assert_eq!(text, "6789");
        assert!(truncated);
    }

    #[test]
    fn empty_output_reports_no_output() {
        assert_eq!(render_output(b"", b"", None, None), "(no output)");
    }

    #[test]
    fn stderr_gets_its_own_section() {
        let out = render_output(b"hi\n", b"warn\n", None, None);
        assert_eq!(out, "hi\n[stderr]\nwarn\n");
    }

    #[test]
    fn stdout_without_trailing_newline_is_separated_from_stderr() {
        let out = render_output(b"hi", b"warn", None, None);
        assert_eq!(out, "hi\n[stderr]\nwarn");
    }

    #[test]
    fn clean_exit_has_no_marker() {
        let out = render_output(b"done\n", b"", Some(ExitStatus::from_raw(0)), None);
        assert_eq!(out, "done\n");
    }

    #[test]
    fn nonzero_exit_reports_the_code() {
        let out = render_output(b"", b"", Some(ExitStatus::from_raw(3 << 8)), None);
        assert_eq!(out, "(no output)\n[exit code: 3]");
    }

    #[test]
    fn signal_kill_is_reported() {
        let out = render_output(b"", b"", Some(ExitStatus::from_raw(9)), None);
        assert_eq!(out, "(no output)\n[killed by signal: 9]");
    }

    #[test]
    fn timeout_reports_the_limit() {
        let out = render_output(b"", b"", None, Some(1500));
        assert_eq!(out, "(no output)\n[timed out after 1500ms]");
    }

    #[tokio::test]
    async fn oversized_output_is_spilled_and_the_tail_points_at_it() {
        let args = BashToolArgs {
            description: "spill test".to_owned(),
            command: "printf 'x%.0s' $(seq 1 70000)".to_owned(),
            workdir: None,
            timeout_ms: None,
            background: None,
        };
        let out = bash(args, crate::tools::test_context())
            .await
            .expect("bash runs");
        let marker = "[output truncated; full output: ";
        let start = out.find(marker).expect("footer names the spill file") + marker.len();
        let path = out[start..].split(']').next().expect("path ends at ]");
        let bytes = std::fs::read(path).expect("spill file exists");
        assert_eq!(bytes.len(), 70_000);
        assert!(path.starts_with('/'));
    }

    #[tokio::test]
    async fn a_timed_out_command_keeps_what_it_already_wrote() {
        let args = BashToolArgs {
            description: "timeout keeps output".to_owned(),
            command: "printf 'partial-run\\n'; sleep 2".to_owned(),
            workdir: None,
            timeout_ms: Some(200),
            background: None,
        };
        let out = bash(args, crate::tools::test_context())
            .await
            .expect("bash runs");
        assert!(out.contains("partial-run"), "partial output is kept: {out}");
        assert!(out.ends_with("[timed out after 200ms]"), "{out}");
    }

    #[test]
    fn oversized_output_is_truncated_to_its_tail() {
        let stdout = vec![b'x'; BASH_MAX_OUTPUT_BYTES + 1];
        let out = render_output(&stdout, b"", None, None);
        assert_eq!(out.matches('x').count(), BASH_MAX_OUTPUT_BYTES);
        assert!(out.ends_with("[output truncated; full output unavailable]"));
    }
}

#[tokio::test]
async fn a_background_command_returns_a_job_and_reports_later() {
    let ctx = crate::tools::test_context();
    let mut events = crate::jobs::global().subscribe();
    let args = BashToolArgs {
        description: "background test".to_owned(),
        command: "sleep 0.05; echo bg-done".to_owned(),
        workdir: None,
        timeout_ms: None,
        background: Some(true),
    };
    let out = bash(args, ctx).await.expect("background bash starts");
    assert!(out.starts_with("started job-"), "{out}");
    let job_id = out.split_whitespace().nth(1).unwrap().to_owned();
    let event = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match events.recv().await {
                Ok(event) if event.job_id == job_id => return event,
                Ok(_) => continue,
                Err(_) => panic!("job channel closed"),
            }
        }
    })
    .await
    .expect("job event arrives");
    assert!(event.text.contains("exit 0"), "{}", event.text);
    assert!(event.text.contains("bg-done"), "{}", event.text);
}
