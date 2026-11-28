//! Recent conversation history supplied to the Router.
//!
//! A conversation without a Ticket is answered by the Router, not by a Worker.
//! The Router has a persistent transcript per scope, but that transcript only
//! contains batches the Router saw. Messages delivered on the Fast Path (or
//! handled inside a Ticket) never enter it, so the prompt also receives the
//! conversation's recent Trigger / applied `route_decisions` rows. This is a
//! supplement, not a replacement for the Router transcript.

/// One visible line in a conversation's recent history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextTurn {
    pub role: ContextRole,
    pub text: String,
    pub at: i64,
    /// The Thread this message belongs to, when it has one. It is a read
    /// handle for the Router's `read_thread` tool; the prompt only carries a
    /// summary, not the full body.
    pub thread_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContextRole {
    User,
    Service,
    Assistant,
}

impl ContextRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Service => "service",
            Self::Assistant => "assistant",
        }
    }
}

/// Recent turns for one Conversation in a batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConversationContext {
    pub conversation_id: String,
    pub turns: Vec<ContextTurn>,
}
