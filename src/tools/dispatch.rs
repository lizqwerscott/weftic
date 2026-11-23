//! `dispatch`: the router's only way to start a task worker.

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::event::EventId;
use crate::permissions::ToolGroup;
use crate::thread::ThreadId;
use crate::tools::{BoxedFuture, Tool, ToolContext};
use crate::worker::WorkerManager;

pub struct DispatchTool {
    workers: Arc<WorkerManager>,
    /// Whether this deployment gave workers the web tools. The description says
    /// what a worker can actually do, so the router does not hand it work it
    /// cannot finish (or answer a question itself that a worker should).
    web: bool,
}

const DESCRIPTION: &str = "Start one of your own background workers for one message. It reads \
     that message itself and runs in this scope's workspace with file/exec tools; it is your second \
     pair of hands, so relay its result in the first person, as your own work. It reports back and \
     can never message the thread itself.";

const DESCRIPTION_WITH_WEB: &str = "Start one of your own background workers for one message. It \
     reads that message itself and runs in this scope's workspace with file, exec, media and web \
     tools (web_search searches, web_fetch reads one URL); it is your second pair of hands, so relay \
     its result in the first person, as your own work. It reports back and can never message the \
     thread itself.";

impl DispatchTool {
    pub fn new(workers: Arc<WorkerManager>, web: bool) -> Self {
        Self { workers, web }
    }
}

#[derive(Deserialize)]
pub struct DispatchArgs {
    /// The thread the worker is working for, as shown in runtime context.
    pub thread: String,
    /// The message that asked for this work, as shown in the batch: `m108`
    /// or `108`. The worker reads that message itself.
    pub trigger: String,
    /// At most 30 characters of routing context. Not the request, not a plan,
    /// not acceptance criteria.
    #[serde(default)]
    pub note: String,
    /// Short human label (5-10 characters) for session lists; falls back to
    /// the head of the note when missing.
    #[serde(default)]
    pub name: String,
    /// Which workspace the worker should see: `origin` (the whole scope,
    /// the default) or `workspace:<id>` to narrow it to one workspace of this
    /// scope.
    #[serde(default)]
    pub workspace: Option<String>,
}

fn workspace_selector(raw: Option<&str>) -> Result<Option<String>> {
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(None);
    };
    if raw == "origin" {
        return Ok(None);
    }
    let Some(id) = raw.strip_prefix("workspace:") else {
        bail!("workspace must be `origin` or `workspace:<id>`, got `{raw}`");
    };
    if id.is_empty() {
        bail!("workspace selector is missing its id");
    }
    Ok(Some(id.to_owned()))
}

/// Parse a batch message id (`m108`) into the stored event id.
pub(crate) fn trigger_id(raw: &str) -> Result<EventId> {
    let digits = raw.trim().trim_start_matches('m');
    let id: u64 = digits
        .parse()
        .with_context(|| format!("trigger must be a message id like m108, got `{raw}`"))?;
    Ok(EventId(id))
}

impl Tool for DispatchTool {
    type Args = DispatchArgs;
    const NAME: &'static str = "dispatch";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        if self.web {
            DESCRIPTION_WITH_WEB
        } else {
            DESCRIPTION
        }
    }

    fn system_description(&self) -> &str {
        "dispatch starts a worker for one message: pass the thread, the \
         trigger id of the message that asked for the work (m108), and \
         optionally a note of at most 30 characters of routing context. The \
         worker receives the original message, not a rewritten brief; do not \
         restate it. A worker can read files, run commands, handle attachments \
         and, when the gateway enables them, search the web and fetch pages — \
         so \"go find out what the web says about X\" is dispatchable work, not \
         something to answer from memory. Its report comes back to you later; \
         you decide whether and how to tell the human. The worker is your own \
         hands, not a colleague: relay its report in the first person, never as \
         a third party who \"looked it up\". If the task already exists and is only \
         sleeping, resume_task wakes it; dispatching again starts a fresh worker \
         that remembers nothing. By default the worker sees every workspace of your \
         scope; pass workspace=workspace:<id> to narrow it to one of them."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "thread": {"type": "string", "description": "thread id from runtime context"},
                "trigger": {"type": "string", "description": "the message that asked for the work, e.g. m108"},
                "note": {"type": "string", "maxLength": 30, "description": "at most 30 characters of routing context; never a plan or acceptance criteria"},
                "name": {"type": "string", "description": "5-10 character label for the session list, e.g. 查 CCPE mod"},
                "workspace": {"type": "string", "description": "which workspace the worker sees: `origin` (the whole scope, default) or `workspace:<id>` to narrow it to one workspace of this scope"}
            },
            "required": ["thread", "trigger"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, _ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let trigger = trigger_id(&args.trigger)?;
            if args.note.chars().count() > 30 {
                bail!("dispatch note must be at most 30 characters");
            }
            let thread = ThreadId::from(args.thread);
            let workspace = workspace_selector(args.workspace.as_deref())?;
            let (id, reused) = self
                .workers
                .dispatch_task(thread.clone(), trigger, args.note, args.name, workspace)
                .await?;
            if reused {
                Ok(format!(
                    "worker {id} is already handling message #{} on thread {thread}; not spawning a duplicate",
                    trigger.0
                ))
            } else {
                Ok(format!(
                    "dispatched {id} for message #{} on thread {thread}",
                    trigger.0
                ))
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_web_variant_tells_the_router_what_a_worker_can_do() {
        assert!(DESCRIPTION_WITH_WEB.contains("web_search"));
        assert!(DESCRIPTION_WITH_WEB.contains("web_fetch"));
        assert!(!DESCRIPTION.contains("web_search"));
    }

    #[test]
    fn workspace_selectors_name_the_origin_or_one_workspace() {
        assert_eq!(workspace_selector(None).unwrap(), None);
        assert_eq!(workspace_selector(Some("  ")).unwrap(), None);
        assert_eq!(workspace_selector(Some("origin")).unwrap(), None);
        assert_eq!(
            workspace_selector(Some("workspace:chat:qq:direct:default:2")).unwrap(),
            Some("chat:qq:direct:default:2".to_owned())
        );

        let error = workspace_selector(Some("everywhere"))
            .unwrap_err()
            .to_string();
        assert_eq!(
            error,
            "workspace must be `origin` or `workspace:<id>`, got `everywhere`"
        );
        let error = workspace_selector(Some("workspace:"))
            .unwrap_err()
            .to_string();
        assert_eq!(error, "workspace selector is missing its id");
    }

    #[test]
    fn parses_batch_message_ids() {
        assert_eq!(trigger_id("m108").unwrap().0, 108);
        assert_eq!(trigger_id(" 108 ").unwrap().0, 108);
        let error = trigger_id("call_1").unwrap_err().to_string();
        assert_eq!(
            error,
            "trigger must be a message id like m108, got `call_1`"
        );
    }
}
