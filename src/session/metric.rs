#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopKind {
    Completed,
    MaxTokens,
    ToolCall,
    ContentFilter,
    StopSequence,
    Other,
    Unknown,
}

impl StopKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::MaxTokens => "max_tokens",
            Self::ToolCall => "tool_call",
            Self::ContentFilter => "content_filter",
            Self::StopSequence => "stop_sequence",
            Self::Other => "other",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CallMetric {
    pub call_idx: u32,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub cached_tokens: u64,
    pub reasoning_tokens: u64,
    pub model: String,
    pub stop_reason: StopKind,
}
