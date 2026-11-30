//! Report visibility and relay decisions from `docs/design/ticket-model.md` §8.8 / §9.4.
//!
//! A Report is an Assignment's output, not a TicketInput and not a Thread
//! message. The service layer persists it; this module owns the rule for when
//! the Router must see it.

/// What a Worker is saying after a piece of work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportState {
    /// Still working; normally internal.
    Progress,
    /// Waiting for a Trigger or more input.
    Waiting,
    /// There is a result that can be delivered.
    Ready,
    /// Blocked on a human decision or an external unlock.
    Blocked,
    /// Execution failed; a human may need to recover.
    Failed,
    /// There is nothing to do; the Ticket ends.
    Dropped,
}

impl ReportState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Progress => "progress",
            Self::Waiting => "waiting",
            Self::Ready => "ready",
            Self::Blocked => "blocked",
            Self::Failed => "failed",
            Self::Dropped => "dropped",
        }
    }
}

/// One report from an Assignment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub id: String,
    pub ticket_id: String,
    pub assignment_id: String,
    pub trigger_id: Option<String>,
    pub fanout_id: Option<String>,
    pub state: ReportState,
    pub summary: String,
    /// A question that needs a human answer; this creates attention.
    pub question: Option<String>,
    /// The answer to an earlier question.
    pub answers: Option<String>,
    pub at: i64,
    pub relayed_at: Option<i64>,
    pub user_message_id: Option<String>,
    pub meta: String,
}

impl Report {
    pub fn new(
        id: impl Into<String>,
        ticket_id: impl Into<String>,
        assignment_id: impl Into<String>,
        state: ReportState,
        summary: impl Into<String>,
        at: i64,
    ) -> Self {
        Self {
            id: id.into(),
            ticket_id: ticket_id.into(),
            assignment_id: assignment_id.into(),
            trigger_id: None,
            fanout_id: None,
            state,
            summary: summary.into(),
            question: None,
            answers: None,
            at,
            relayed_at: None,
            user_message_id: None,
            meta: "{}".to_string(),
        }
    }

    /// The files this report produced. They live in the report's `meta` JSON
    /// so the Router can attach them and the Ticket runtime can refuse a
    /// "done" report that promised an artifact but produced none.
    pub fn refs(&self) -> Vec<String> {
        self.meta_strings("refs")
    }

    /// What the Worker actually observed (tool results, service status,
    /// command output). It is evidence for the Router, not a delivered file.
    pub fn evidence(&self) -> Vec<String> {
        self.meta_strings("evidence")
    }

    /// Which worker-side action produced this report, when the report is a
    /// query reply rather than a work update. `answer` / `ask` / `handback`
    /// need different Router handling, so the value must reach the prompt.
    pub fn worker_reply(&self) -> Option<String> {
        serde_json::from_str::<serde_json::Value>(&self.meta)
            .ok()
            .and_then(|meta| {
                meta.get("worker_reply")
                    .and_then(|value| value.as_str())
                    .map(str::to_string)
            })
    }

    fn meta_strings(&self, key: &str) -> Vec<String> {
        serde_json::from_str::<serde_json::Value>(&self.meta)
            .ok()
            .and_then(|meta| {
                meta.get(key)
                    .and_then(|items| items.as_array())
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(|item| item.as_str().map(str::to_string))
                            .collect()
                    })
            })
            .unwrap_or_default()
    }

    /// Whether the Router must see this report. `progress` is silent unless
    /// it carries an answer; every other state is visible. `waiting` is
    /// included so a user asking for status gets an answer.
    pub fn should_relay(&self) -> bool {
        match self.state {
            ReportState::Progress => self
                .answers
                .as_deref()
                .is_some_and(|answer| !answer.trim().is_empty()),
            ReportState::Waiting
            | ReportState::Ready
            | ReportState::Blocked
            | ReportState::Failed
            | ReportState::Dropped => true,
        }
    }

    /// A relayed report also wakes the Router; there is no separate
    /// visibility/wakeup split in the MVP.
    pub fn wakes_router(&self) -> bool {
        self.should_relay()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(state: ReportState) -> Report {
        Report::new("r1", "t1", "a1", state, "summary", 10)
    }

    #[test]
    fn plain_progress_is_silent() {
        let report = report(ReportState::Progress);
        assert!(!report.should_relay());
        assert!(!report.wakes_router());
    }

    #[test]
    fn progress_with_an_answer_is_visible() {
        let mut report = report(ReportState::Progress);
        report.answers = Some("yes".to_string());
        assert!(report.should_relay());
        assert!(report.wakes_router());
    }

    #[test]
    fn empty_answers_do_not_make_progress_visible() {
        let mut report = report(ReportState::Progress);
        report.answers = Some("   ".to_string());
        assert!(!report.should_relay());
    }

    #[test]
    fn waiting_ready_blocked_failed_and_dropped_are_visible() {
        for state in [
            ReportState::Waiting,
            ReportState::Ready,
            ReportState::Blocked,
            ReportState::Failed,
            ReportState::Dropped,
        ] {
            let report = report(state);
            assert!(report.should_relay(), "{} should relay", state.as_str());
            assert!(report.wakes_router(), "{} should wake", state.as_str());
        }
    }
}
