//! One Thread's messages, read on demand by the Router.
//!
//! The Router's prompt carries counts, never conversation history: each event
//! and report arrives as its own message, and everything else is read by path
//! (`read_resource(resource="thread/<id>")`, aliased `read_thread`). These
//! types are the page such a read returns.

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
