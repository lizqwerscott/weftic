use genai::chat::{ChatMessage, ChatRequest};

use crate::session::metric::CallMetric;

/// One model call, with everything needed to replay it in the webui.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CallTrace {
    pub call_idx: u32,
    pub model: String,
    pub started_at: i64,
    pub duration_ms: u64,
    pub stop_reason: String,
    pub usage: CallMetric,
    pub request: ChatRequest,
    pub response: ChatMessage,
}

/// The prompt the turn was assembled from, plus every call it made.
///
/// Recorded for observability only: the runtime never reads it back, and a
/// failure to persist it must not fail the turn.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct TurnTrace {
    pub system: String,
    pub carrier: String,
    pub tools: Vec<serde_json::Value>,
    /// history + carrier + steps, as sent to the model on the first call.
    pub assembled: Vec<ChatMessage>,
    pub calls: Vec<CallTrace>,
}
