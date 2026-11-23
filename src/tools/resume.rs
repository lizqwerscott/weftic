//! `resume_task`: wake a sleeping task into its old session.

use std::sync::Arc;

use anyhow::Result;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::permissions::ToolGroup;
use crate::tools::{BoxedFuture, Tool, ToolContext};
use crate::worker::WorkerManager;

pub struct ResumeTaskTool {
    workers: Arc<WorkerManager>,
}

impl ResumeTaskTool {
    pub fn new(workers: Arc<WorkerManager>) -> Self {
        Self { workers }
    }
}

#[derive(Deserialize)]
pub struct ResumeTaskArgs {
    /// The sleeping task's id, exactly as the batch lists it (w7).
    pub id: String,
    /// What happened since it went to sleep. Not a restatement of the task.
    pub note: String,
}

const DESCRIPTION: &str = "Wake one of your own sleeping tasks: it resumes in the same session \
     and workspace, with everything it already did and read, so it remembers its own work. Use it \
     when the human clearly continues an old task instead of starting a new one. The note is only \
     what happened since it slept, not a restatement of the task.";

impl Tool for ResumeTaskTool {
    type Args = ResumeTaskArgs;
    const NAME: &'static str = "resume_task";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        DESCRIPTION
    }

    fn system_description(&self) -> &str {
        "resume_task wakes a task that went to sleep (see the sleeping-task list in the batch) \
         back into its original session: its transcript, workspace and reports are all there. The \
         note carries only the new message and what it is asking for now; do not rewrite the old \
         task. If you are not sure whether the human means the old task, ask first. When the task \
         is genuinely over, close_task retires it."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "id": {"type": "string", "description": "sleeping task id from the batch, e.g. w7"},
                "note": {"type": "string", "description": "what happened since it slept and what it should do now"}
            },
            "required": ["id", "note"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let resumed = self
                .workers
                .resume_task(&args.id, &args.note, &ctx.scope)
                .await?;
            Ok(format!(
                "resumed {} for thread {} ({} turns)",
                resumed.id, resumed.thread, resumed.turns
            ))
        })
    }
}
