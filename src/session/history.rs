use std::fmt;

use crate::llm::{ChatMessage, ChatRequest};

use crate::{
    event::EventId,
    session::{metric::CallMetric, trace::TurnTrace},
};

#[derive(Clone)]
pub struct SessionStep {
    data: ChatMessage,
    source_event_id: Option<EventId>,
}

impl SessionStep {
    pub fn new(data: ChatMessage, source_event_id: Option<EventId>) -> Self {
        Self {
            data,
            source_event_id,
        }
    }

    pub fn data(&self) -> &ChatMessage {
        &self.data
    }

    pub fn source_event_id(&self) -> Option<EventId> {
        self.source_event_id
    }
}

#[derive(Debug, Clone)]
pub enum TurnError {
    Request(String),
    Stream(String),
    EmptyResponse,
    MaxIterations { limit: usize },
    ContextExhausted { used: usize, limit: usize },
    Other(String),
}

impl fmt::Display for TurnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TurnError::Request(message) => write!(f, "model request failed: {message}"),
            TurnError::Stream(message) => write!(f, "model stream failed: {message}"),
            TurnError::EmptyResponse => {
                write!(f, "empty assistant response (no text, no tool calls)")
            }
            TurnError::MaxIterations { limit } => {
                write!(f, "agent did not finish within {limit} iterations")
            }
            TurnError::ContextExhausted { used, limit } => {
                write!(f, "context budget exhausted ({used} >= {limit} tokens)")
            }
            TurnError::Other(message) => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for TurnError {}

pub enum TurnStatus {
    InFlight,
    Complete,
    Failed(TurnError),
}

pub struct SessionTurn {
    steps: Vec<SessionStep>,
    status: TurnStatus,
    call_metrics: Vec<CallMetric>,
    trace: Option<TurnTrace>,
}

impl SessionTurn {
    pub fn new(
        chat_req: &ChatRequest,
        source_event_id: Option<EventId>,
        status: TurnStatus,
        call_metrics: Vec<CallMetric>,
    ) -> Self {
        let mut steps: Vec<SessionStep> = chat_req
            .messages
            .iter()
            .map(|msg| SessionStep {
                data: msg.clone(),
                source_event_id: None,
            })
            .collect();

        if let Some(first) = steps.first_mut() {
            first.source_event_id = source_event_id;
        }

        Self {
            steps,
            status,
            call_metrics,
            trace: None,
        }
    }

    /// Attach the prompt/call snapshot. Observability only: never read back by
    /// the runtime.
    pub fn with_trace(mut self, trace: Option<TurnTrace>) -> Self {
        self.trace = trace;
        self
    }

    pub fn trace(&self) -> Option<&TurnTrace> {
        self.trace.as_ref()
    }

    pub fn status(&self) -> &TurnStatus {
        &self.status
    }

    /// Rebuild a turn from already-stored steps (e.g. loaded from the
    /// transcript). Historical turns are always `Complete`: their runtime
    /// status / usage were only meaningful while the turn was in flight.
    pub fn from_steps(steps: Vec<SessionStep>) -> Self {
        Self::from_steps_with_metrics(steps, Vec::new())
    }

    /// Keep usage from the live turn while storing only the steps that should
    /// survive into the transcript (the Router keeps the prompt and the final
    /// decisions, not intermediate tool results).
    pub fn from_steps_with_metrics(steps: Vec<SessionStep>, call_metrics: Vec<CallMetric>) -> Self {
        Self {
            steps,
            status: TurnStatus::Complete,
            call_metrics,
            trace: None,
        }
    }

    pub fn steps(&self) -> &[SessionStep] {
        &self.steps
    }

    /// One entry per model call this turn, oldest first.
    pub fn call_metrics(&self) -> &[CallMetric] {
        &self.call_metrics
    }
}

#[derive(Default)]
pub struct SessionHistory {
    pub turns: Vec<SessionTurn>,
}

impl SessionHistory {
    pub fn to_chat_request(&self) -> ChatRequest {
        let mut chat_message: Vec<ChatMessage> = Vec::new();
        for turn in self.turns.iter() {
            let mut turn_chat_message: Vec<ChatMessage> =
                turn.steps.iter().map(|step| step.data.clone()).collect();

            chat_message.append(&mut turn_chat_message);
        }

        ChatRequest::from_messages(chat_message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_error_renders_its_message() {
        let error = TurnError::Request("connection reset by peer".to_string());
        assert_eq!(
            error.to_string(),
            "model request failed: connection reset by peer"
        );
    }

    #[test]
    fn stream_error_renders_its_message() {
        let error = TurnError::Stream("unexpected end of stream".to_string());
        assert_eq!(
            error.to_string(),
            "model stream failed: unexpected end of stream"
        );
    }

    #[test]
    fn empty_response_renders_without_a_payload() {
        assert_eq!(
            TurnError::EmptyResponse.to_string(),
            "empty assistant response (no text, no tool calls)"
        );
    }

    #[test]
    fn max_iterations_renders_the_limit() {
        assert_eq!(
            TurnError::MaxIterations { limit: 100 }.to_string(),
            "agent did not finish within 100 iterations"
        );
    }

    #[test]
    fn context_exhausted_renders_its_numbers() {
        assert_eq!(
            TurnError::ContextExhausted {
                used: 900,
                limit: 800
            }
            .to_string(),
            "context budget exhausted (900 >= 800 tokens)"
        );
    }

    #[test]
    fn other_renders_verbatim() {
        assert_eq!(TurnError::Other("boom".to_string()).to_string(), "boom");
    }

    #[test]
    fn a_turn_attaches_its_source_event_to_the_opening_step_only() {
        use crate::llm::MessageContent;

        let chat = ChatRequest::default()
            .append_message(ChatMessage::user("hi"))
            .append_message(ChatMessage::assistant(MessageContent::from_text("hello")));

        let turn = SessionTurn::new(&chat, Some(EventId(7)), TurnStatus::Complete, Vec::new());

        assert_eq!(turn.steps[0].source_event_id, Some(EventId(7)));
        assert_eq!(turn.steps[1].source_event_id, None);
    }
}
