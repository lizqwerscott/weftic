//! The inbox a running session claims between steps (full duplex).
//!
//! The queue lives in the database, not in memory: a turn that claims messages
//! and then crashes must not take them with it. Claiming marks rows so no other
//! claim sees them; `commit` forgets them once the turn is written, `restore`
//! puts them back when it is not. Restarting the process un-claims whatever was
//! in flight — at-least-once beats a silent loss.

use std::sync::{Arc, Mutex};

use anyhow::Result;
use genai::chat::ChatMessage;

use crate::database::Database;
use crate::database::inbox::{STEP, TURN};
use crate::event::EventId;

/// How many step messages one claim may take. A burst of forty messages in one
/// chat becomes four steps' worth, not forty messages in one prompt.
pub const MAX_STEP_QUEUE: usize = 32;

/// How many times one turn may be extended by a mid-turn message. Without this
/// a chatty group keeps a worker running forever.
pub const MAX_INJECTIONS_PER_TURN: usize = 10;

/// A session's queue, shared by the host that fills it and the turn that drains
/// it.
pub struct SharedInbox {
    database: Arc<Database>,
    session_key: String,
    /// Rows this turn has claimed but not committed yet.
    held: Mutex<Vec<i64>>,
}

impl SharedInbox {
    pub fn new(database: Arc<Database>, session_key: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            database,
            session_key: session_key.into(),
            held: Mutex::new(Vec::new()),
        })
    }

    pub fn session_key(&self) -> &str {
        &self.session_key
    }

    /// A message that belongs to the turn already running.
    pub async fn steer(&self, body: impl Into<String>, event_id: Option<EventId>) -> Result<bool> {
        self.queue(STEP, body.into(), event_id).await
    }

    /// An asynchronous result (a finished job, a timer) for the running turn.
    pub async fn inject(&self, body: impl Into<String>, event_id: Option<EventId>) -> Result<bool> {
        self.queue(STEP, body.into(), event_id).await
    }

    /// A message that starts the next turn.
    pub async fn followup(
        &self,
        body: impl Into<String>,
        event_id: Option<EventId>,
    ) -> Result<bool> {
        self.queue(TURN, body.into(), event_id).await
    }

    async fn queue(&self, target: &str, body: String, event_id: Option<EventId>) -> Result<bool> {
        let now = crate::database::inbox::now_ms();
        self.database
            .enqueue_message(&self.session_key, target, &body, "message", event_id, now)
            .await
    }

    /// Take the step messages for the next model request.
    pub async fn claim(&self) -> Result<Vec<ChatMessage>> {
        let now = crate::database::inbox::now_ms();
        let rows = self
            .database
            .claim_messages(&self.session_key, STEP, MAX_STEP_QUEUE, now)
            .await?;
        self.remember(&rows);
        Ok(rows
            .into_iter()
            .map(|row| ChatMessage::user(row.body))
            .collect())
    }

    /// Take one message for the next turn, preferring queued turns over a step
    /// message that was left over (a turn ended before it could be injected).
    pub async fn take_one(&self) -> Result<Option<ChatMessage>> {
        let now = crate::database::inbox::now_ms();
        for target in [TURN, STEP] {
            let rows = self
                .database
                .claim_messages(&self.session_key, target, 1, now)
                .await?;
            if let Some(row) = rows.into_iter().next() {
                self.remember(std::slice::from_ref(&row));
                return Ok(Some(ChatMessage::user(row.body)));
            }
        }
        Ok(None)
    }

    /// Whether the running turn still owes a step to a waiting message.
    pub async fn has_pending_step(&self) -> bool {
        match self.database.pending_count(&self.session_key, STEP).await {
            Ok(count) => count > 0,
            Err(error) => {
                tracing::warn!(target: "inbox", "counting pending messages failed: {error:#}");
                false
            }
        }
    }

    /// The turn is written: forget what it claimed.
    pub async fn commit(&self) -> Result<()> {
        let ids = std::mem::take(&mut *self.held.lock().unwrap());
        self.database.ack_messages(&ids).await
    }

    /// The turn did not finish: let the next one see the same messages.
    pub async fn restore(&self) -> Result<()> {
        let ids = std::mem::take(&mut *self.held.lock().unwrap());
        self.database.restore_messages(&ids).await.map(|_| ())
    }

    /// Drop everything queued for this session (its worker is gone).
    pub async fn clear(&self) -> Result<usize> {
        self.held.lock().unwrap().clear();
        self.database.clear_messages(&self.session_key).await
    }

    fn remember(&self, rows: &[crate::database::inbox::PendingMessage]) {
        let mut held = self.held.lock().unwrap();
        held.extend(rows.iter().map(|row| row.id));
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    async fn queue() -> Arc<SharedInbox> {
        let database = Arc::new(Database::in_memory().await.unwrap());
        SharedInbox::new(database, "agent:main:worker:w1")
    }

    #[tokio::test]
    async fn a_steered_message_joins_the_step_that_claims_it() {
        let inbox = queue().await;
        inbox.steer("插一句", Some(EventId(9))).await.unwrap();
        let claimed = inbox.claim().await.unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].content.texts(), vec!["插一句"]);
        assert!(
            !inbox.has_pending_step().await,
            "a claimed message is no longer waiting"
        );
    }

    #[tokio::test]
    async fn a_committed_message_is_gone_for_good() {
        let inbox = queue().await;
        inbox.steer("插一句", None).await.unwrap();
        inbox.claim().await.unwrap();
        inbox.commit().await.unwrap();
        assert!(inbox.claim().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_turn_message_waits_for_the_next_turn() {
        let inbox = queue().await;
        inbox.followup("下一件事", None).await.unwrap();
        assert!(inbox.claim().await.unwrap().is_empty());
        let next = inbox.take_one().await.unwrap().expect("the turn message");
        assert_eq!(next.content.texts(), vec!["下一件事"]);
    }

    #[tokio::test]
    async fn a_restart_delivers_claimed_messages_again() {
        let inbox = queue().await;
        inbox.steer("插一句", Some(EventId(9))).await.unwrap();
        assert_eq!(inbox.claim().await.unwrap().len(), 1);

        // The process died before the turn was written: on restart nothing may
        // stay claimed.
        let database = inbox.database.clone();
        assert_eq!(database.restore_all_messages(None).await.unwrap(), 1);
        let again = SharedInbox::new(database, "agent:main:worker:w1");
        assert_eq!(again.claim().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn the_same_event_queues_once() {
        let inbox = queue().await;
        assert!(inbox.steer("插一句", Some(EventId(9))).await.unwrap());
        assert!(!inbox.steer("插一句", Some(EventId(9))).await.unwrap());
        assert_eq!(inbox.claim().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn clearing_a_session_drops_what_was_queued() {
        let inbox = queue().await;
        inbox.steer("插一句", None).await.unwrap();
        inbox.followup("下一件事", None).await.unwrap();
        assert_eq!(inbox.clear().await.unwrap(), 2);
        assert!(inbox.claim().await.unwrap().is_empty());
    }
}
