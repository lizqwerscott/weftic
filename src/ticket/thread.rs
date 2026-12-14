//! Threads: reply chains and source-defined event streams.

use anyhow::{Result, bail};
use serde_json::Value;

use crate::ticket::Conversation;
use crate::ticket::context::ContextRole;

/// How a Thread's identity is determined.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadKind {
    ReplyChain,
    SourceThread,
}

impl ThreadKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReplyChain => "reply_chain",
            Self::SourceThread => "source_thread",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "reply_chain" => Ok(Self::ReplyChain),
            "source_thread" => Ok(Self::SourceThread),
            other => bail!("unknown thread kind {other}"),
        }
    }
}

/// A message chain (Telegram/QQ/WebUI) or an external event stream (PR/mail).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Thread {
    pub id: String,
    pub conversation_id: String,
    pub source: String,
    pub kind: ThreadKind,
    pub root_trigger_id: Option<String>,
    pub external_id: Option<String>,
    pub title: Option<String>,
    pub created_at: i64,
    pub last_at: i64,
    pub meta: Value,
}

/// A Thread no Ticket watches: a line of group chatter the Router assigned
/// earlier. The Router sees these so it can put a new request on the line it
/// grew out of, and can read one on demand with `read_thread`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AmbientThread {
    pub id: String,
    pub conversation_id: String,
    pub messages: i64,
    pub last_at: i64,
    pub last_text: Option<String>,
}

/// One Thread in a scope, watched or not, for the Router's id listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeThread {
    pub id: String,
    pub conversation_id: String,
    pub messages: i64,
    pub last_at: Option<i64>,
    pub last_text: Option<String>,
    /// The Ticket that watches this line as a member, if any.
    pub ticket_id: Option<String>,
}

/// Whether a Thread's stored summary is usable. A failed attempt keeps the old
/// summary and asks for another pass; it does not hide the Thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadMemoryStatus {
    Ok,
    Failed,
}

impl ThreadMemoryStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Failed => "failed",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "ok" => Ok(Self::Ok),
            "failed" => Ok(Self::Failed),
            other => bail!("unknown thread memory status {other}"),
        }
    }
}

/// One Thread's mid-term memory: a summary of the conversation, not the
/// conversation itself. `source_at` is the last message folded into it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadMemory {
    pub thread_id: String,
    pub summary: String,
    pub open_loops: Vec<String>,
    pub keywords: Vec<String>,
    pub source_at: i64,
    pub source_ref: Option<String>,
    pub summary_at: i64,
    pub status: ThreadMemoryStatus,
    pub dirty: bool,
}

impl ThreadMemory {
    pub fn new(thread_id: impl Into<String>, summary: impl Into<String>) -> Self {
        Self {
            thread_id: thread_id.into(),
            summary: summary.into(),
            open_loops: Vec::new(),
            keywords: Vec::new(),
            source_at: 0,
            source_ref: None,
            summary_at: 0,
            status: ThreadMemoryStatus::Ok,
            dirty: false,
        }
    }
}

/// The window the scope's recent-participation line covers. Long enough to see
/// a burst, short enough that a lull reads as a lull.
pub const BREATH_WINDOW_MS: i64 = 10 * 60 * 1_000;

/// The window a Thread's participation ledger covers: long enough that one
/// unanswered streak cannot hide behind a quiet hour.
pub const PARTICIPATION_WINDOW_MS: i64 = 24 * 60 * 60 * 1_000;

/// How the bot's own talking in one Thread went over the participation window:
/// how many messages it sent there, how many of those got an explicit human
/// reply, and how many of its latest messages still have none. Derived from
/// the message stream at read time, so it can never disagree with the history.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ThreadParticipation {
    /// Bot messages in this Thread inside the window.
    pub talked: i64,
    /// Bot messages inside the window that a human explicitly answered (a
    /// platform reply/quote of it, or a direct address inside the Thread).
    pub answered: i64,
    /// Bot messages after the latest answered one, or all of them when none
    /// was answered.
    pub streak: i64,
    /// When the bot last spoke here; None when it has not.
    pub last_out_at: Option<i64>,
}

impl ThreadParticipation {
    /// True when the Thread has nothing to say about participation yet.
    pub fn is_empty(&self) -> bool {
        self.talked == 0 && self.answered == 0 && self.streak == 0
    }

    /// True when the Router should hold off here unless someone names it:
    /// either two of its messages in a row went unanswered, or it has said
    /// three or more things in the window and none of them was answered.
    pub fn hold_off(&self) -> bool {
        self.streak >= 2 || (self.talked >= 3 && self.answered == 0)
    }
}

/// One bot message as the participation ledger sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerOutbound {
    pub external_id: String,
    pub at: i64,
}

/// One human message as the participation ledger sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerHuman {
    pub at: i64,
    pub addressed: bool,
    pub reply_to: Option<String>,
    pub quote_of: Option<String>,
}

/// Fold one Thread's bot and human messages (each already limited to the
/// window and ordered by time) into its participation picture.
pub fn thread_participation(
    outbounds: &[LedgerOutbound],
    humans: &[LedgerHuman],
) -> ThreadParticipation {
    if outbounds.is_empty() {
        return ThreadParticipation::default();
    }
    let mut answered = vec![false; outbounds.len()];
    for human in humans {
        let mut referenced = false;
        for (index, outbound) in outbounds.iter().enumerate() {
            if human.reply_to.as_deref() == Some(outbound.external_id.as_str())
                || human.quote_of.as_deref() == Some(outbound.external_id.as_str())
            {
                answered[index] = true;
                referenced = true;
            }
        }
        if !referenced
            && human.addressed
            && let Some(index) = outbounds
                .iter()
                .rposition(|outbound| outbound.at <= human.at)
        {
            answered[index] = true;
        }
    }
    let answered_count = answered.iter().filter(|&&flag| flag).count() as i64;
    let streak = match answered.iter().rposition(|&flag| flag) {
        Some(index) => (outbounds.len() - 1 - index) as i64,
        None => outbounds.len() as i64,
    };
    ThreadParticipation {
        talked: outbounds.len() as i64,
        answered: answered_count,
        streak,
        last_out_at: outbounds.iter().map(|outbound| outbound.at).max(),
    }
}

/// The same participation picture over the whole scope, including messages that
/// never joined a Thread. Counted from route decisions and triggers, so it needs
/// no extra bookkeeping: every sent message is already a decision.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ScopeBreath {
    /// Messages the bot sent anywhere in this scope inside the window.
    pub you: i64,
    /// Human messages in this scope inside the window.
    pub humans: i64,
    /// When the bot last spoke in this scope; None when it has not.
    pub last_out_at: Option<i64>,
    /// Human messages after that last message.
    pub humans_since_last: Option<i64>,
}

impl ScopeBreath {
    /// True when the scope has nothing to say about participation yet.
    pub fn is_empty(&self) -> bool {
        self.you == 0 && self.humans == 0 && self.last_out_at.is_none()
    }
}

/// A recently active Thread plus its stored memory, if any. `last_at` and
/// `messages` are derived from the message stream, not from `threads.last_at`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HotThread {
    pub id: String,
    pub conversation_id: String,
    pub title: Option<String>,
    pub last_at: i64,
    pub messages: i64,
    /// Messages newer than the stored summary's `source_at`; all messages when
    /// no summary exists yet.
    pub new_messages: i64,
    pub last_text: Option<String>,
    pub ticket_id: Option<String>,
    pub ticket_state: Option<String>,
    pub memory: Option<ThreadMemory>,
    /// Participation over the last day; see [ThreadParticipation].
    pub participation: ThreadParticipation,
}

/// One Thread matching a `search_threads` query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadSearchHit {
    pub id: String,
    pub title: Option<String>,
    pub summary: String,
    pub open_loops: Vec<String>,
    pub last_at: i64,
    pub ticket_id: Option<String>,
}

/// One message folded into a Thread summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadMessage {
    pub id: String,
    pub role: ContextRole,
    pub text: String,
    pub at: i64,
}

impl Thread {
    /// A Thread rooted at one Trigger; identity is the root, not the message.
    pub fn reply_chain(
        id: impl Into<String>,
        conversation: &Conversation,
        source: impl Into<String>,
        root_trigger_id: impl Into<String>,
        created_at: i64,
    ) -> Result<Self> {
        let id = id.into();
        let source = source.into();
        let root_trigger_id = root_trigger_id.into();
        if id.is_empty() {
            bail!("thread id must not be empty");
        }
        if source.is_empty() {
            bail!("thread {id} must name a source");
        }
        if root_trigger_id.is_empty() {
            bail!("reply-chain thread {id} must name a root trigger");
        }
        Ok(Self {
            id,
            conversation_id: conversation.id.clone(),
            source,
            kind: ThreadKind::ReplyChain,
            root_trigger_id: Some(root_trigger_id),
            external_id: None,
            title: None,
            created_at,
            last_at: created_at,
            meta: Value::Object(Default::default()),
        })
    }

    /// A Thread defined by the source (GitHub PR/issue, mail conversation).
    pub fn source_thread(
        id: impl Into<String>,
        conversation: &Conversation,
        source: impl Into<String>,
        external_id: impl Into<String>,
        created_at: i64,
    ) -> Result<Self> {
        let id = id.into();
        let source = source.into();
        let external_id = external_id.into();
        if id.is_empty() {
            bail!("thread id must not be empty");
        }
        if source.is_empty() {
            bail!("thread {id} must name a source");
        }
        if external_id.is_empty() {
            bail!("source thread {id} must name an external id");
        }
        Ok(Self {
            id,
            conversation_id: conversation.id.clone(),
            source,
            kind: ThreadKind::SourceThread,
            root_trigger_id: None,
            external_id: Some(external_id),
            title: None,
            created_at,
            last_at: created_at,
            meta: Value::Object(Default::default()),
        })
    }

    /// Record activity; a Thread's last_at never moves backwards.
    pub fn touch(&mut self, at: i64) {
        if at > self.last_at {
            self.last_at = at;
        }
    }
}

/// Stable id for a reply chain rooted at a Trigger.
pub fn reply_chain_id(root_trigger_id: &str) -> String {
    format!("thread:reply:{root_trigger_id}")
}

/// Stable id for a source-defined Thread inside one Conversation.
pub fn source_thread_id(conversation_id: &str, external_id: &str) -> String {
    format!("thread:source:{conversation_id}:{external_id}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::ConversationKind;

    fn conversation() -> Conversation {
        Conversation::new(
            "c1",
            "telegram",
            "bot",
            "-100",
            ConversationKind::Group,
            "chat:-100",
            1,
        )
        .unwrap()
    }

    #[test]
    fn a_reply_chain_is_rooted_at_a_trigger() {
        let thread = Thread::reply_chain("t1", &conversation(), "telegram", "tr-1", 2).unwrap();
        assert_eq!(thread.kind, ThreadKind::ReplyChain);
        assert_eq!(thread.root_trigger_id.as_deref(), Some("tr-1"));
        assert_eq!(thread.external_id, None);
        assert_eq!(thread.id, "t1");
        assert_eq!(thread.conversation_id, "c1");
    }

    #[test]
    fn a_source_thread_is_defined_by_the_source() {
        let thread =
            Thread::source_thread("t1", &conversation(), "github", "owner/repo#12", 2).unwrap();
        assert_eq!(thread.kind, ThreadKind::SourceThread);
        assert_eq!(thread.root_trigger_id, None);
        assert_eq!(thread.external_id.as_deref(), Some("owner/repo#12"));
    }

    #[test]
    fn a_reply_chain_requires_a_root() {
        let error = Thread::reply_chain("t1", &conversation(), "telegram", "", 2)
            .unwrap_err()
            .to_string();
        assert_eq!(error, "reply-chain thread t1 must name a root trigger");
    }

    #[test]
    fn touch_does_not_move_backwards() {
        let mut thread =
            Thread::reply_chain("t1", &conversation(), "telegram", "tr-1", 10).unwrap();
        thread.touch(5);
        assert_eq!(thread.last_at, 10);
        thread.touch(20);
        assert_eq!(thread.last_at, 20);
    }

    #[test]
    fn thread_ids_are_deterministic() {
        assert_eq!(reply_chain_id("tr-1"), "thread:reply:tr-1");
        assert_eq!(
            source_thread_id("c1", "owner/repo#12"),
            "thread:source:c1:owner/repo#12"
        );
    }

    #[test]
    fn thread_participation_counts_answers_and_unanswered_streaks() {
        let outbounds = vec![
            LedgerOutbound {
                external_id: "out-1".to_string(),
                at: 100,
            },
            LedgerOutbound {
                external_id: "out-2".to_string(),
                at: 400,
            },
        ];
        let humans = vec![
            LedgerHuman {
                at: 200,
                addressed: false,
                reply_to: Some("out-1".to_string()),
                quote_of: None,
            },
            LedgerHuman {
                at: 600,
                addressed: true,
                reply_to: None,
                quote_of: None,
            },
        ];
        let ledger = thread_participation(&outbounds, &humans);
        assert_eq!(
            ledger,
            ThreadParticipation {
                talked: 2,
                answered: 2,
                streak: 0,
                last_out_at: Some(400),
            }
        );
        assert!(!ledger.hold_off());
    }

    #[test]
    fn thread_participation_holds_off_after_an_unanswered_streak() {
        let outbounds = vec![
            LedgerOutbound {
                external_id: "out-1".to_string(),
                at: 100,
            },
            LedgerOutbound {
                external_id: "out-2".to_string(),
                at: 200,
            },
            LedgerOutbound {
                external_id: "out-3".to_string(),
                at: 300,
            },
        ];
        let ledger = thread_participation(&outbounds, &[]);
        assert_eq!(
            ledger,
            ThreadParticipation {
                talked: 3,
                answered: 0,
                streak: 3,
                last_out_at: Some(300),
            }
        );
        assert!(ledger.hold_off());
        assert_eq!(
            thread_participation(&[], &[]),
            ThreadParticipation::default()
        );
    }
}
