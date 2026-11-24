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

const DESCRIPTION: &str = "Give one of your own tasks a new instruction in its own session. A \
     sleeping task wakes with everything it already did and read; a live one takes the note as its \
     next turn, which is how you correct a task that went the wrong way without dispatching a \
     second worker on the same thread. The note is only what is new, not a restatement of the task.";

impl Tool for ResumeTaskTool {
    type Args = ResumeTaskArgs;
    const NAME: &'static str = "resume_task";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        DESCRIPTION
    }

    fn system_description(&self) -> &str {
        "resume_task reaches a task you already own. A sleeping task (see the sleeping-task list in \
         the batch) wakes into its original session: its transcript, workspace and reports are all \
         there. A live task gets the note as its next turn — use that when its last report missed \
         the point; dispatching again would put two workers on one thread and they would answer the \
         same events twice. The note carries only what is new; do not rewrite the old task. If you \
         are not sure whether the human means the old task, ask first. When the task is genuinely \
         over, close_task retires it."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "id": {"type": "string", "description": "task id from the batch, e.g. w7"},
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
