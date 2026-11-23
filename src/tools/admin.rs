use std::{path::PathBuf, time::Duration, time::Instant};

use anyhow::{Result, anyhow};
use serde::Deserialize;
use serde_json::json;

use crate::{permissions::ToolGroup, tools::ToolContext};

use super::Tool;

const ADMIN_DEFAULT_TIMEOUT_MS: u64 = 120_000;
const ADMIN_MAX_TIMEOUT_MS: u64 = 600_000;
const ADMIN_MAX_OUTPUT: usize = 20_000;

#[derive(Deserialize)]
pub struct AdminBashArgs {
    description: String,
    command: String,
    workdir: Option<String>,
    timeout_ms: Option<u64>,
}

/// The host-level escape hatch. Unlike bash it is not sandboxed: it can read
/// and write the whole host. It is only registered in owner sessions when
/// [admin].enabled is true, and every call is audited.
pub struct AdminBashTool;

impl Tool for AdminBashTool {
    type Args = AdminBashArgs;
    const NAME: &'static str = "admin_bash";
    const GROUP: ToolGroup = ToolGroup::Admin;

    fn description(&self) -> &str {
        "Run a shell command directly on the host, outside bubblewrap. This is the owner-only escape hatch: the process can read and write anything the gateway user can, not just the workspace. Every call is written to the admin_audit table. Use bash for ordinary work; reach for admin_bash only when you deliberately need host access (service management, system paths, installing packages). Commands are not sandboxed and are not backgrounded."
    }

    fn system_description(&self) -> &str {
        "admin_bash bypasses the workspace guard and the sandbox. Treat every command as a host change, verify paths before deleting or moving, and check the exit code."
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
          "type": "object",
          "properties": {
            "description": {
              "type": "string",
              "description": "Clear, concise description of what this command does in active voice, 5-10 words (shown in the UI)."
            },
            "command": {
              "type": "string",
              "description": "The bash command to execute on the host."
            },
            "workdir": {
              "type": "string",
              "description": "Working directory. Optional; defaults to the workspace cwd. Unlike bash, any host path is allowed."
            },
            "timeout_ms": {
              "type": "number",
              "description": "Hard timeout for the command; default 120000, maximum 600000. The process is killed when it elapses."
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
        Box::pin(async move { admin_bash(args, ctx).await })
    }
}

async fn admin_bash(args: AdminBashArgs, ctx: ToolContext) -> Result<String> {
    if args.description.is_empty() {
        return Err(anyhow!("description is empty"));
    }
    if args.command.is_empty() {
        return Err(anyhow!("command is empty"));
    }

    let cwd: PathBuf = match &args.workdir {
        Some(raw) => {
            let path = PathBuf::from(raw);
            if path.is_absolute() {
                path
            } else {
                ctx.workspace.cwd().join(path)
            }
        }
        None => ctx.workspace.cwd().to_path_buf(),
    };
    if !cwd.exists() {
        return Err(anyhow!("{} does not exist", cwd.display()));
    }
    if !cwd.is_dir() {
        return Err(anyhow!(
            "workdir is a file, not a directory: {}",
            cwd.display()
        ));
    }

    let timeout = Duration::from_millis(
        args.timeout_ms
            .unwrap_or(ADMIN_DEFAULT_TIMEOUT_MS)
            .min(ADMIN_MAX_TIMEOUT_MS),
    );
    let started = Instant::now();

    let mut command = tokio::process::Command::new("bash");
    command
        .arg("-c")
        .arg(&args.command)
        .current_dir(&cwd)
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());

    let outcome = tokio::time::timeout(timeout, command.output()).await;
    let duration_ms = started.elapsed().as_millis() as u64;

    let (rendered, exit_code) = match outcome {
        Ok(Ok(output)) => {
            let code = output.status.code();
            (render(&output.stdout, &output.stderr, code), code)
        }
        Ok(Err(error)) => {
            audit(&ctx, &args.command, &cwd, None, duration_ms).await;
            return Err(anyhow!("spawn failed: {error}"));
        }
        Err(_) => {
            audit(&ctx, &args.command, &cwd, None, duration_ms).await;
            return Err(anyhow!("command timed out after {}ms", timeout.as_millis()));
        }
    };

    audit(&ctx, &args.command, &cwd, exit_code, duration_ms).await;
    Ok(rendered)
}

async fn audit(
    ctx: &ToolContext,
    command: &str,
    cwd: &std::path::Path,
    exit_code: Option<i32>,
    duration_ms: u64,
) {
    let Some(db) = &ctx.db else {
        return;
    };
    if let Err(error) = db
        .record_admin_audit(
            ctx.session_key.as_str(),
            command,
            &cwd.to_string_lossy(),
            exit_code,
            duration_ms,
        )
        .await
    {
        tracing::warn!(target: "admin", "recording admin_bash failed: {error:#}");
    }
}

fn render(stdout: &[u8], stderr: &[u8], exit_code: Option<i32>) -> String {
    let mut out = String::new();
    let stdout = String::from_utf8_lossy(stdout);
    let stderr = String::from_utf8_lossy(stderr);
    if !stdout.trim_end().is_empty() {
        out.push_str(stdout.trim_end());
        out.push('\n');
    }
    if !stderr.trim_end().is_empty() {
        out.push_str("[stderr]\n");
        out.push_str(stderr.trim_end());
        out.push('\n');
    }

    let mut out = truncate(out, ADMIN_MAX_OUTPUT);
    out.push_str(&format!(
        "[exit code: {}]",
        exit_code
            .map(|code| code.to_string())
            .unwrap_or_else(|| "unknown".to_owned())
    ));
    out
}

fn truncate(mut text: String, limit: usize) -> String {
    if text.len() <= limit {
        return text;
    }
    let mut cut = limit;
    while cut > 0 && !text.is_char_boundary(cut) {
        cut -= 1;
    }
    text.truncate(cut);
    text.push_str("\n[output truncated]\n");
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::test_context;

    #[tokio::test]
    async fn admin_bash_runs_on_the_host_and_reports_the_exit_code() {
        let output = AdminBashTool
            .call(
                AdminBashArgs {
                    description: "print".to_owned(),
                    command: "printf admin".to_owned(),
                    workdir: None,
                    timeout_ms: Some(5_000),
                },
                test_context(),
            )
            .await
            .unwrap();

        assert!(output.starts_with("admin"), "{output}");
        assert!(output.contains("[exit code: 0]"), "{output}");
    }

    #[tokio::test]
    async fn a_failing_command_keeps_its_exit_code_and_stderr() {
        let output = AdminBashTool
            .call(
                AdminBashArgs {
                    description: "fail".to_owned(),
                    command: "echo bad >&2; exit 3".to_owned(),
                    workdir: None,
                    timeout_ms: Some(5_000),
                },
                test_context(),
            )
            .await
            .unwrap();

        assert!(output.contains("[stderr]"), "{output}");
        assert!(output.contains("bad"), "{output}");
        assert!(output.contains("[exit code: 3]"), "{output}");
    }
}
