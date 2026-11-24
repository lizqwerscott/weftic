//! `join_thread`: put a second worker on a thread that already runs.

use std::sync::Arc;

use anyhow::Result;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::permissions::ToolGroup;
use crate::tools::{BoxedFuture, Tool, ToolContext};
use crate::worker::WorkerManager;

pub struct JoinThreadTool {
    workers: Arc<WorkerManager>,
}

const DESCRIPTION: &str = "Add a second worker to a thread that is already running. \
     Both workers watch the same conversation and both owe every message there \
     an answer; use it when one job needs a second pair of hands on the same \
     thread, not for new work.";

impl JoinThreadTool {
    pub fn new(workers: Arc<WorkerManager>) -> Self {
        Self { workers }
    }
}

#[derive(Deserialize)]
pub struct JoinThreadArgs {
    /// The worker whose thread is joined: the id shown in the batch (`w1`).
    pub worker: String,
    /// What the new worker is responsible for: it shares the thread's messages,
    /// not its brief.
    pub brief: String,
    /// A short name for the new worker, shown in the batch and in `read_worker`.
    pub name: String,
}

impl Tool for JoinThreadTool {
    type Args = JoinThreadArgs;
    const NAME: &'static str = "join_thread";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        DESCRIPTION
    }

    fn system_description(&self) -> &str {
        "join_thread starts a second worker on an existing thread: pass the worker \
         whose thread it is (w1), what the new worker owns (brief) and its name. \
         From then on every message on that thread reaches both workers, and both \
         owe it an answer: each can report, decline or hand back on its own. Use it \
         when the work genuinely needs two pairs of hands on one conversation; \
         dispatch starts a new thread, attach hands messages to a thread that \
         already has its worker."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "worker": {"type": "string", "description": "the worker whose thread is joined, e.g. w1"},
                "brief": {"type": "string", "description": "what the new worker owns on this thread"},
                "name": {"type": "string", "description": "a short name for the new worker"}
            },
            "required": ["worker", "brief", "name"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, _ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let worker = args.worker.trim();
            if worker.is_empty() {
                anyhow::bail!("join_thread needs a worker");
            }
            if args.brief.trim().is_empty() {
                anyhow::bail!("join_thread needs a brief: what does the new worker own?");
            }
            self.workers
                .join_thread(worker, args.brief, args.name)
                .await
        })
    }
}
