use std::time::Duration;

use anyhow::anyhow;
use serde::Deserialize;
use serde_json::json;

use crate::jobs::{self, DEFAULT_WAIT_MS, MAX_WAIT_MS};
use crate::permissions::ToolGroup;
use crate::tools::ToolContext;

use super::Tool;

#[derive(Deserialize)]
pub struct JobOutputArgs {
    job_id: String,
    #[serde(default)]
    wait: bool,
    timeout_ms: Option<u64>,
}

pub struct JobOutputTool;

impl Tool for JobOutputTool {
    type Args = JobOutputArgs;
    const NAME: &'static str = "job_output";
    const GROUP: ToolGroup = ToolGroup::Exec;

    fn description(&self) -> &str {
        "Read the output a background job produced since the last read. With wait: true it blocks until new output arrives, the job settles, or timeout_ms passes. Returns the job status, the new output, and any full-output file on disk. Calling it withdraws the pending completion notice for that job."
    }

    fn system_description(&self) -> &str {
        "Reads are incremental: each call returns only output you have not seen. A finished job stays available (with the tail of its output) until retention prunes it."
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
          "type": "object",
          "properties": {
            "job_id": { "type": "string", "description": "Job id such as job-3." },
            "wait": { "type": "boolean", "description": "Block until new output or settlement (default false)." },
            "timeout_ms": { "type": "number", "description": "How long wait blocks; default 30000, maximum 600000." }
          },
          "required": ["job_id"]
        })
    }

    fn call<'a>(
        &'a self,
        args: Self::Args,
        ctx: ToolContext,
    ) -> super::BoxedFuture<'a, anyhow::Result<String>> {
        Box::pin(async move {
            let owner = ctx.session_key.as_str();
            let budget =
                Duration::from_millis(args.timeout_ms.unwrap_or(DEFAULT_WAIT_MS).min(MAX_WAIT_MS));
            let Some((view, delta, lossy, collected, spilled)) = jobs::global()
                .read(&args.job_id, owner, args.wait, budget)
                .await
            else {
                let Some((view, ring, spill)) =
                    jobs::global().read_persisted(&args.job_id, owner).await
                else {
                    return Err(anyhow!("no {} for this session", args.job_id));
                };
                let mut out = format!(
                    "[job {} · {} · {}]
(this job is from an earlier gateway run; output is the tail kept at settlement)",
                    view.id,
                    view.status.as_str(),
                    view.detail.as_deref().unwrap_or("no detail")
                );
                let body = ring.trim_end_matches('\n');
                if body.is_empty() {
                    out.push_str("\n(no retained output)");
                } else {
                    out.push('\n');
                    out.push_str(body);
                }
                if !spill.is_empty() {
                    let paths: Vec<String> = spill
                        .iter()
                        .map(|path| path.display().to_string())
                        .collect();
                    out.push_str(&format!(
                        "
[full output: {}]",
                        paths.join(", ")
                    ));
                }
                return Ok(out);
            };
            let mut out = format!(
                "[job {} · {} · {}]",
                view.id,
                view.status.as_str(),
                view.detail.as_deref().unwrap_or("no detail")
            );
            if lossy {
                out.push_str("\n[earlier output was evicted; showing the retained tail]");
            }
            let body = delta.trim_end_matches('\n');
            if body.is_empty() {
                out.push_str("\n(no new output)");
            } else {
                out.push('\n');
                out.push_str(body);
            }
            if !spilled.is_empty() && !collected {
                let paths: Vec<String> = spilled
                    .iter()
                    .map(|path| path.display().to_string())
                    .collect();
                out.push_str(&format!("\n[full output: {}]", paths.join(", ")));
            }
            Ok(out)
        })
    }
}

#[derive(Deserialize)]
pub struct JobListArgs {}

pub struct JobListTool;

impl Tool for JobListTool {
    type Args = JobListArgs;
    const NAME: &'static str = "job_list";
    const GROUP: ToolGroup = ToolGroup::Exec;

    fn description(&self) -> &str {
        "List the jobs started by this session, running or not, with their status and the first line of the command."
    }

    fn system_description(&self) -> &str {
        "Only this session's jobs are listed; a job that finished and was fully read no longer appears."
    }

    fn parameters(&self) -> serde_json::Value {
        json!({ "type": "object", "properties": {} })
    }

    fn call<'a>(
        &'a self,
        _args: Self::Args,
        ctx: ToolContext,
    ) -> super::BoxedFuture<'a, anyhow::Result<String>> {
        Box::pin(async move {
            let jobs = jobs::global()
                .list_with_persisted(ctx.session_key.as_str())
                .await;
            if jobs.is_empty() {
                return Ok("(no jobs)".to_owned());
            }
            let mut out = String::new();
            for view in jobs {
                let label = view.label.lines().next().unwrap_or("").trim();
                out.push_str(&format!(
                    "{}  {}  {}  {}\n",
                    view.id,
                    view.status.as_str(),
                    view.detail.as_deref().unwrap_or("-"),
                    label
                ));
            }
            Ok(out.trim_end().to_owned())
        })
    }
}

#[derive(Deserialize)]
pub struct JobKillArgs {
    pub job_id: String,
}

#[allow(clippy::items_after_test_module)]
#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::SessionKey;
    use crate::tools::test_context;
    use std::path::PathBuf;

    fn output_args(job_id: &str) -> JobOutputArgs {
        JobOutputArgs {
            job_id: job_id.to_owned(),
            wait: true,
            timeout_ms: Some(5_000),
        }
    }

    #[tokio::test]
    async fn job_output_reads_deltas_and_keeps_other_sessions_out() {
        let id = jobs::global()
            .start(
                "printf one; sleep 0.3; printf two",
                PathBuf::from("/tmp"),
                None,
                "agent:main:test".into(),
                None,
            )
            .await
            .unwrap();
        let first = JobOutputTool
            .call(output_args(&id), test_context())
            .await
            .unwrap();
        assert!(first.contains("one"), "{first}");
        let second = JobOutputTool
            .call(output_args(&id), test_context())
            .await
            .unwrap();
        assert!(second.contains("two"), "{second}");

        let mine = jobs::global()
            .start(
                "sleep 5",
                PathBuf::from("/tmp"),
                None,
                "agent:main:test".into(),
                None,
            )
            .await
            .unwrap();
        let mut other = test_context();
        other.session_key = SessionKey::from("agent:main:other");
        let denied = JobOutputTool
            .call(output_args(&mine), other)
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(denied, format!("no {mine} for this session"));
        let _ = jobs::global().stop(&mine, "agent:main:test", "test cleanup");
    }
}

pub struct JobKillTool;

impl Tool for JobKillTool {
    type Args = JobKillArgs;
    const NAME: &'static str = "job_kill";
    const GROUP: ToolGroup = ToolGroup::Exec;

    fn description(&self) -> &str {
        "Stop a job started by this session. Returns the job id when the kill signal was delivered, or explains that the job is not running or belongs to another session."
    }

    fn system_description(&self) -> &str {
        "Killing stops the process; any output already produced remains readable with job_output."
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
          "type": "object",
          "properties": {
            "job_id": { "type": "string", "description": "Job id such as job-3." }
          },
          "required": ["job_id"]
        })
    }

    fn call<'a>(
        &'a self,
        args: Self::Args,
        ctx: ToolContext,
    ) -> super::BoxedFuture<'a, anyhow::Result<String>> {
        Box::pin(async move {
            jobs::global()
                .stop(&args.job_id, ctx.session_key.as_str(), "killed by request")
                .map_err(|error| anyhow!(error))
        })
    }
}
