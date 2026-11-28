//! Recent conversation history supplied to the Router.
//!
//! A conversation without a Ticket is answered by the Router, not by a Worker.
//! The Router stays stateless per batch, so without an explicit transcript it
//! cannot resolve "这个", "刚才", or a follow-up question. The transcript is
//! read from the durable Trigger and `route_decisions` rows, never from a
//! resumable model session.

/// One visible line in a conversation's recent history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextTurn {
    pub role: ContextRole,
    pub text: String,
    pub at: i64,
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
