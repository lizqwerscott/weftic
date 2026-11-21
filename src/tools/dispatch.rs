//! `dispatch`: the router's only way to start a task worker.

use std::sync::Arc;

use anyhow::{Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::permissions::ToolGroup;
use crate::thread::ThreadId;
use crate::tools::{BoxedFuture, Tool, ToolContext};
use crate::worker::WorkerManager;

pub struct DispatchTool {
    workers: Arc<WorkerManager>,
}

impl DispatchTool {
    pub fn new(workers: Arc<WorkerManager>) -> Self {
        Self { workers }
    }
}

#[derive(Deserialize)]
pub struct DispatchArgs {
    /// The thread the worker is working for, as shown in runtime context.
    pub thread: String,
    /// What the worker should do: one self-contained job.
    pub brief: String,
    /// Short human label (5-10 characters) for session lists; falls back to
    /// the head of the brief when missing.
    #[serde(default)]
    pub name: String,
}

impl Tool for DispatchTool {
    type Args = DispatchArgs;
    const NAME: &'static str = "dispatch";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        "Start a task worker for one job. The worker runs in an isolated \
         workspace with file/exec tools and reports back; it can never message \
         the thread itself."
    }

    fn system_description(&self) -> &str {
        "dispatch starts a worker for exactly one job: pass the thread it \
         belongs to and a brief that stands on its own (the worker cannot see \
         this conversation). The worker's report comes back to you later; you \
         decide whether and how to tell the human."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "thread": {"type": "string", "description": "thread id from runtime context"},
                "brief": {"type": "string", "description": "one self-contained job, with acceptance criteria"},
                "name": {"type": "string", "description": "5-10 character label for the session list, e.g. 查 CCPE mod"}
            },
            "required": ["thread", "brief"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, _ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            if args.brief.trim().is_empty() {
                bail!("dispatch needs a brief");
            }
            let thread = ThreadId::from(args.thread);
            let (id, reused) = self
                .workers
                .dispatch_task(thread.clone(), args.brief, args.name)
                .await?;
            if reused {
                Ok(format!(
                    "worker {id} is already handling this brief on thread {thread}; not spawning a duplicate"
                ))
            } else {
                Ok(format!("dispatched {id} for thread {thread}"))
            }
        })
    }
}
