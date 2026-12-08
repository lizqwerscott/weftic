//! `report`: a worker's only way to reach the human.

use std::sync::Arc;

use anyhow::{Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::database::Database;
use crate::event::Timestamp;
use crate::permissions::ToolGroup;
use crate::ticket::ReportState;
use crate::tools::{BoxedFuture, Tool, ToolContext};
use crate::worker::WorkerManager;

pub struct ReportTool {
    workers: Option<Arc<WorkerManager>>,
    tickets: Option<Arc<Database>>,
}

impl ReportTool {
    pub fn new(workers: Arc<WorkerManager>) -> Self {
        Self {
            workers: Some(workers),
            tickets: None,
        }
    }

    /// A report tool for the Ticket runtime: reports go through the caller's
    /// active Assignment, with no legacy worker manager in the process.
    pub fn for_tickets(database: Arc<Database>) -> Self {
        Self {
            workers: None,
            tickets: Some(database),
        }
    }

    /// Let Workers that live in the Ticket model report through their active
    /// Assignment. The legacy `WorkerManager` remains the fallback for tests
    /// and the old threads runtime.
    pub fn with_ticket_database(mut self, database: Arc<Database>) -> Self {
        self.tickets = Some(database);
        self
    }
}

#[derive(Deserialize)]
pub struct ReportArgs {
    /// done | blocked | progress | dropped
    #[serde(default = "default_intent")]
    pub intent: String,
    /// What happened, in one or two sentences. The router quotes this.
    pub digest: String,
    /// Stable ids the router can recall: events, files, artifacts.
    #[serde(default)]
    pub refs: Vec<String>,
    /// What you observed this turn: tool calls, service status, command
    /// output. Evidence is shown to the router; it is not a delivered file.
    #[serde(default)]
    pub evidence: Vec<String>,
}

fn default_intent() -> String {
    "done".to_string()
}

impl ReportArgs {
    fn validate(&self) -> Result<()> {
        if self.digest.trim().is_empty() {
            bail!("digest must not be empty");
        }
        Ok(())
    }

    fn state(&self) -> Result<ReportState> {
        let state = match self.intent.as_str() {
            "done" => ReportState::Ready,
            "blocked" => ReportState::Blocked,
            "progress" => ReportState::Progress,
            "dropped" => ReportState::Dropped,
            _ => bail!("intent must be \"done\", \"blocked\", \"progress\" or \"dropped\""),
        };
        Ok(state)
    }
}

impl Tool for ReportTool {
    type Args = ReportArgs;
    const NAME: &'static str = "report";
    const GROUP: ToolGroup = ToolGroup::Report;

    fn description(&self) -> &str {
        "Report work status to the router: done, blocked or dropped changes this \
         piece of work and releases the events you were given; progress says you \
         are still on it and releases nothing. The router relays progress at most \
         once every two minutes, so use it only for long work with no other \
         update. The router tells the user in its own words, and you keep \
         watching the thread. To answer a question about existing work use \
         answer; to ask for missing information use ask."
    }

    fn system_description(&self) -> &str {
        "report is your hand-off to the router, and the only way your work \
         reaches the user: the router writes the message from your digest, so \
         say what the person should hear, not what you did. Use intent done or \
         blocked once when the job finishes or gets stuck; use intent dropped when \
         the work is abandoned and the Ticket should close without a result; use intent progress \
         when the work is long and the person would otherwise believe nothing \
         is happening. The router relays progress at most once every two minutes, \
         and progress releases nothing: the person is still waiting for a result. \
         This tool does not ask or answer questions: \
         use ask when you need information and answer when the person asks about \
         existing work. Use refs for anything you produced so it can be recalled; \
         use evidence for what you observed, not for files you produced."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "intent": {"type": "string", "enum": ["done", "blocked", "progress", "dropped"], "default": "done"},
                "digest": {"type": "string", "description": "one or two sentences: the outcome for done/blocked, or what you are doing and what is left for progress"},
                "refs": {"type": "array", "items": {"type": "string"}, "description": "stable ids of produced artifacts"},
                "evidence": {"type": "array", "items": {"type": "string"}, "description": "tool results or observations that support the digest"}
            },
            "required": ["digest"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            args.validate()?;
            let state = args.state()?;
            if let Some(database) = &self.tickets
                && database
                    .ticket_worker_by_session(ctx.session_key.as_str())
                    .await?
                    .is_some()
            {
                let meta = json!({ "refs": args.refs, "evidence": args.evidence }).to_string();
                let id = database
                    .report_from_session(
                        ctx.session_key.as_str(),
                        state,
                        &args.digest,
                        None,
                        None,
                        &meta,
                        Timestamp::now().as_millis(),
                    )
                    .await?;
                return Ok(format!("report recorded for {id}"));
            }
            let workers = self
                .workers
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("report is not available in this session"))?;
            let id = workers
                .report(&ctx.session_key, &args.intent, &args.digest, &args.refs)
                .await?;
            Ok(format!("report recorded for {id}"))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(intent: &str) -> ReportArgs {
        ReportArgs {
            intent: intent.to_string(),
            digest: "digest".to_string(),
            refs: Vec::new(),
            evidence: Vec::new(),
        }
    }

    #[test]
    fn progress_is_a_valid_non_terminal_report() {
        let args = args("progress");
        assert_eq!(args.state().unwrap(), ReportState::Progress);
    }

    #[test]
    fn dropped_is_a_valid_terminal_report() {
        assert_eq!(args("dropped").state().unwrap(), ReportState::Dropped);
    }

    #[test]
    fn done_and_blocked_are_valid_reports() {
        assert_eq!(args("done").state().unwrap(), ReportState::Ready);
        assert_eq!(args("blocked").state().unwrap(), ReportState::Blocked);
    }

    #[test]
    fn unknown_intent_is_rejected() {
        let error = args("waiting").state().unwrap_err();
        assert_eq!(
            error.to_string(),
            "intent must be \"done\", \"blocked\", \"progress\" or \"dropped\""
        );
    }

    #[test]
    fn empty_digest_is_rejected() {
        let mut args = args("done");
        args.digest = "   ".to_string();
        let error = args.validate().unwrap_err();
        assert_eq!(error.to_string(), "digest must not be empty");
    }
}
