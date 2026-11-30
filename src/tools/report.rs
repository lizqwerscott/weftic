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
    /// done | blocked | progress | waiting | dropped
    #[serde(default = "default_intent")]
    pub intent: String,
    /// What happened, in one or two sentences. The router quotes this.
    pub digest: String,
    /// When waiting (or blocked), the one question the user must answer.
    /// The router relays it; a reply comes back as a new input.
    #[serde(default)]
    pub question: Option<String>,
    /// The answer to an earlier question. A progress report with answers is
    /// visible to the router even though plain progress is silent.
    #[serde(default)]
    pub answers: Option<String>,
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
    fn state(&self) -> Result<ReportState> {
        let state = match self.intent.as_str() {
            "done" => ReportState::Ready,
            "blocked" => ReportState::Blocked,
            "progress" => ReportState::Progress,
            "waiting" => ReportState::Waiting,
            "dropped" => ReportState::Dropped,
            _ => bail!(
                "intent must be \"done\", \"blocked\", \"progress\", \"waiting\" or \"dropped\""
            ),
        };
        if self.intent == "waiting" && self.question().is_none() {
            bail!("waiting report needs a non-empty question");
        }
        Ok(state)
    }

    fn question(&self) -> Option<&str> {
        self.question
            .as_deref()
            .map(str::trim)
            .filter(|question| !question.is_empty())
    }

    fn answers(&self) -> Option<&str> {
        self.answers
            .as_deref()
            .map(str::trim)
            .filter(|answer| !answer.is_empty())
    }
}

impl Tool for ReportTool {
    type Args = ReportArgs;
    const NAME: &'static str = "report";
    const GROUP: ToolGroup = ToolGroup::Report;

    fn description(&self) -> &str {
        "Report to the router: intent done, blocked or dropped ends this piece of \
         work and releases the events you were given; intent waiting asks the user \
         a question and releases nothing; intent progress says you are still on it \
         and releases nothing unless answers is set. Either way the router tells \
         the user in its own words, and you keep watching the thread."
    }

    fn system_description(&self) -> &str {
        "report is your hand-off to the router, and the only way your work \
         reaches the user: the router writes the message from your digest, so \
         say what the person should hear, not what you did. Use intent done or \
         blocked once when the job finishes or gets stuck; use intent dropped when \
         the work is abandoned and the Ticket should close without a result; use intent progress \
         when the work is long and the person would otherwise believe nothing \
         is happening, but remember progress releases nothing and the person is \
         still waiting for a result. When you cannot continue without an answer, \
         use intent waiting with question: the router asks the person, and their \
         reply arrives as a new input. When you are answering an earlier \
         question, use intent progress with answers, not a bare progress report. \
         Use refs for anything you produced so it can be recalled; a Ticket that \
         expects an image is rejected as done when refs is empty, so report \
         blocked instead of inventing success. Use evidence for what you \
         observed, not for files you produced."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "intent": {"type": "string", "enum": ["done", "blocked", "progress", "waiting", "dropped"], "default": "done"},
                "digest": {"type": "string", "description": "one or two sentences: the outcome for done/blocked, what you are doing and what is left for progress, or what you need for waiting"},
                "question": {"type": "string", "description": "for waiting (or blocked): the one question the user must answer; the router relays it"},
                "answers": {"type": "string", "description": "the answer to an earlier question; a progress report with answers is shown to the router"},
                "refs": {"type": "array", "items": {"type": "string"}, "description": "stable ids of produced artifacts"},
                "evidence": {"type": "array", "items": {"type": "string"}, "description": "tool results or observations that support the digest"}
            },
            "required": ["digest"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let state = args.state()?;
            let question = args.question();
            let answers = args.answers();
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
                        question,
                        answers,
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

    fn args(intent: &str, question: Option<&str>, answers: Option<&str>) -> ReportArgs {
        ReportArgs {
            intent: intent.to_string(),
            digest: "digest".to_string(),
            question: question.map(str::to_string),
            answers: answers.map(str::to_string),
            refs: Vec::new(),
            evidence: Vec::new(),
        }
    }

    #[test]
    fn waiting_requires_a_non_empty_question() {
        let error = args("waiting", None, None).state().unwrap_err();
        assert_eq!(
            error.to_string(),
            "waiting report needs a non-empty question"
        );
        let error = args("waiting", Some("   "), None).state().unwrap_err();
        assert_eq!(
            error.to_string(),
            "waiting report needs a non-empty question"
        );
    }

    #[test]
    fn waiting_keeps_its_question_and_answers() {
        let args = args("waiting", Some("  which model?  "), Some("  flux  "));
        assert_eq!(args.state().unwrap(), ReportState::Waiting);
        assert_eq!(args.question(), Some("which model?"));
        assert_eq!(args.answers(), Some("flux"));
    }

    #[test]
    fn progress_with_answers_is_a_valid_answer_report() {
        let args = args("progress", None, Some("  flux  "));
        assert_eq!(args.state().unwrap(), ReportState::Progress);
        assert_eq!(args.answers(), Some("flux"));
    }

    #[test]
    fn dropped_is_a_valid_terminal_report() {
        assert_eq!(
            args("dropped", None, None).state().unwrap(),
            ReportState::Dropped
        );
    }

    #[test]
    fn unknown_intent_is_rejected() {
        let error = args("later", None, None).state().unwrap_err();
        assert_eq!(
            error.to_string(),
            "intent must be \"done\", \"blocked\", \"progress\", \"waiting\" or \"dropped\""
        );
    }
}
