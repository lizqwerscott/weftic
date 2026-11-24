//! `attach`: hand messages to a thread that already exists.

use std::sync::Arc;

use anyhow::{Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::event::EventId;
use crate::permissions::ToolGroup;
use crate::tools::dispatch::trigger_id;
use crate::tools::{BoxedFuture, Tool, ToolContext};
use crate::worker::WorkerManager;

pub struct AttachTool {
    workers: Arc<WorkerManager>,
}

const DESCRIPTION: &str = "Give one or more messages to a thread that already exists. Use it when \
     a message belongs to work a worker is already doing — not when it asks for new work. The \
     worker sees those messages with their sender and time, and it owes the thread an answer for \
     them; no new worker is started.";

impl AttachTool {
    pub fn new(workers: Arc<WorkerManager>) -> Self {
        Self { workers }
    }
}

#[derive(Deserialize)]
pub struct AttachArgs {
    /// The worker that owns the thread these messages belong to: the id shown
    /// in the batch (`w1`) or in `read_worker`.
    pub worker: String,
    /// The messages that belong to it, as shown in the batch: `m150` or
    /// `150`. Several ids may be given at once.
    pub events: Vec<String>,
    /// At most 30 characters saying why these belong to that thread.
    #[serde(default)]
    pub note: String,
}

impl Tool for AttachTool {
    type Args = AttachArgs;
    const NAME: &'static str = "attach";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        DESCRIPTION
    }

    fn system_description(&self) -> &str {
        "attach hands messages to an existing thread: pass the worker that owns \
         it (w1) and the message ids that belong to it (m150, m151). Use it when \
         the message continues work that thread already owns — a follow-up, a \
         correction, an answer to something the worker asked. The worker then \
         owes that message an answer, exactly as if the message had arrived on \
         its own thread; a sleeping thread wakes up. Do not use it for new work \
         (dispatch starts a thread) and do not use it to tell a worker what to do \
         (resume_task sends an instruction without making it answer anything)."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "worker": {"type": "string", "description": "the worker that owns the thread, e.g. w1"},
                "events": {"type": "array", "items": {"type": "string"}, "description": "the messages that belong to it, e.g. [\"m150\", \"m151\"]"},
                "note": {"type": "string", "maxLength": 30, "description": "at most 30 characters saying why they belong there"}
            },
            "required": ["worker", "events"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, _ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            if args.events.is_empty() {
                bail!("attach needs at least one message");
            }
            if args.note.chars().count() > 30 {
                bail!("attach note must be at most 30 characters");
            }
            let mut events: Vec<EventId> = Vec::with_capacity(args.events.len());
            for raw in &args.events {
                events.push(trigger_id(raw)?);
            }
            let worker = args.worker.trim();
            if worker.is_empty() {
                bail!("attach needs a worker");
            }
            self.workers.attach(worker, &events, &args.note).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_description_separates_attach_from_dispatch_and_resume() {
        assert!(DESCRIPTION.contains("already exists"));
        assert!(DESCRIPTION.contains("owes the thread an answer"));
        assert!(DESCRIPTION.contains("no new worker is started"));
    }
}
