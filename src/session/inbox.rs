//! The inbox a running session claims between steps (full duplex).
//!
//! The queue lives in the database, not in memory: a turn that claims messages
//! and then crashes must not take them with it. Claiming marks rows so no other
//! claim sees them; `commit` forgets them once the turn is written, `restore`
//! puts them back when it is not. Restarting the process un-claims whatever was
//! in flight — at-least-once beats a silent loss.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use tokio::sync::Notify;

use crate::llm::ChatMessage;
use anyhow::Result;

use crate::database::Database;
use crate::database::inbox::{STEP, TURN};
use crate::event::EventId;

/// How many step messages one claim may take. A burst of forty messages in one
/// chat becomes four steps' worth, not forty messages in one prompt.
pub const MAX_STEP_QUEUE: usize = 32;

/// How many times one turn may be extended by a mid-turn message. Without this
/// a chatty group keeps a worker running forever.
pub const MAX_INJECTIONS_PER_TURN: usize = 10;

/// One waker per session key, shared by every `SharedInbox` handle so a
/// follow-up written by another task can wake the session that owns the queue.
fn waker_for(session_key: &str) -> Arc<Notify> {
    static WAKERS: OnceLock<Mutex<HashMap<String, Weak<Notify>>>> = OnceLock::new();
    let mut wakers = WAKERS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .expect("inbox waker registry mutex poisoned");
    wakers.retain(|_, weak| weak.strong_count() > 0);
    if let Some(waker) = wakers.get(session_key).and_then(Weak::upgrade) {
        return waker;
    }
    let waker = Arc::new(Notify::new());
    wakers.insert(session_key.to_string(), Arc::downgrade(&waker));
    waker
}

/// A session's queue, shared by the host that fills it and the turn that drains
/// it.
pub struct SharedInbox {
    database: Arc<Database>,
    session_key: String,
    /// Wakes an idle `run_session` when a message may start a turn.
    waker: Arc<Notify>,
    /// Rows this turn has claimed but not committed yet.
    held: Mutex<Vec<i64>>,
    /// Durable source keys carried by the rows this turn claimed (for example,
    /// `TicketInput` ids) so the caller can mark exactly what it saw.
    held_keys: Mutex<Vec<String>>,
}

impl SharedInbox {
    pub fn new(database: Arc<Database>, session_key: impl Into<String>) -> Arc<Self> {
        let session_key = session_key.into();
        Arc::new(Self {
            database,
            waker: waker_for(&session_key),
            session_key,
            held: Mutex::new(Vec::new()),
            held_keys: Mutex::new(Vec::new()),
        })
    }

    pub fn session_key(&self) -> &str {
        &self.session_key
    }

    /// Resolves when a message that may start a turn is queued by any handle
    /// for this session. `inject` never fires it.
    pub async fn notified(&self) {
        self.waker.notified().await;
    }

    /// A message for the turn already running; when the session is idle it
    /// starts the next turn.
    pub async fn steer(&self, body: impl Into<String>, event_id: Option<EventId>) -> Result<bool> {
        self.queue(STEP, body.into(), event_id, None, true).await
    }

    /// A steered message that stands for a durable row. The queue deduplicates
    /// it by `key`, and the turn can later report exactly which keys it claimed.
    pub async fn steer_keyed(
        &self,
        body: impl Into<String>,
        key: impl Into<String>,
    ) -> Result<bool> {
        self.queue(STEP, body.into(), None, Some(key.into()), true)
            .await
    }

    /// Context for the running or next turn. It never wakes an idle session;
    /// the row stays parked until something else opens a turn.
    pub async fn inject(&self, body: impl Into<String>, event_id: Option<EventId>) -> Result<bool> {
        self.queue(STEP, body.into(), event_id, None, false).await
    }

    /// A message that starts the next turn; it never joins the turn already in
    /// flight.
    pub async fn followup(
        &self,
        body: impl Into<String>,
        event_id: Option<EventId>,
    ) -> Result<bool> {
        self.queue(TURN, body.into(), event_id, None, true).await
    }

    async fn queue(
        &self,
        target: &str,
        body: String,
        event_id: Option<EventId>,
        source_key: Option<String>,
        wake: bool,
    ) -> Result<bool> {
        queue_message(
            self.database.as_ref(),
            &self.session_key,
            target,
            body,
            event_id,
            source_key,
            wake,
        )
        .await
    }

    /// Take the step messages for the next model request.
    pub async fn claim(&self) -> Result<Vec<ChatMessage>> {
        let now = crate::database::inbox::now_ms();
        let rows = self
            .database
            .claim_messages(&self.session_key, STEP, MAX_STEP_QUEUE, now, false)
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
                .claim_messages(&self.session_key, target, 1, now, true)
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
        self.held_keys.lock().unwrap().clear();
        self.database.ack_messages(&ids).await
    }

    /// The turn did not finish: let the next one see the same messages.
    pub async fn restore(&self) -> Result<()> {
        let ids = std::mem::take(&mut *self.held.lock().unwrap());
        self.held_keys.lock().unwrap().clear();
        self.database.restore_messages(&ids).await.map(|_| ())
    }

    /// Drop everything queued for this session (its worker is gone).
    pub async fn clear(&self) -> Result<usize> {
        self.held.lock().unwrap().clear();
        self.held_keys.lock().unwrap().clear();
        self.database.clear_messages(&self.session_key).await
    }

    /// The durable source keys this turn actually claimed. Call before `commit`.
    pub fn claimed_keys(&self) -> Vec<String> {
        self.held_keys.lock().unwrap().clone()
    }

    /// Drop unclaimed queue rows that stand for inputs the caller is about to
    /// render itself. Without this, a failed turn leaves a steer row behind and
    /// the next turn sees the same input twice.
    pub async fn discard_sources(&self, keys: impl IntoIterator<Item = String>) -> Result<usize> {
        let keys: Vec<String> = keys.into_iter().collect();
        self.database
            .clear_messages_by_sources(&self.session_key, &keys)
            .await
    }

    fn remember(&self, rows: &[crate::database::inbox::PendingMessage]) {
        let mut held = self.held.lock().unwrap();
        held.extend(rows.iter().map(|row| row.id));
        let mut keys = self.held_keys.lock().unwrap();
        keys.extend(rows.iter().filter_map(|row| row.source_key.clone()));
    }
}

/// Queue one rendered message for a session whose owner holds no `SharedInbox`
/// handle: producers inside `Database` methods (ingest, reports, cron) have the
/// database, not the `Arc`. The waker is the same registry the owner waits on,
/// so the row still wakes an idle turn.
pub async fn queue_message(
    database: &Database,
    session_key: &str,
    target: &str,
    body: String,
    event_id: Option<EventId>,
    source_key: Option<String>,
    wake: bool,
) -> Result<bool> {
    let now = crate::database::inbox::now_ms();
    let inserted = database
        .enqueue_message(
            session_key,
            target,
            &body,
            "message",
            event_id,
            source_key.as_deref(),
            wake,
            now,
        )
        .await?;
    if inserted && wake {
        waker_for(session_key).notify_one();
    }
    Ok(inserted)
}

/// Queue a steered message that stands for a durable row (`event:<id>` or
/// `report:<id>`), deduplicated by that key. The Router's batch items arrive
/// this way, which is why the key names the row and not the text.
pub async fn enqueue_keyed(
    database: &Database,
    session_key: &str,
    body: impl Into<String>,
    key: impl Into<String>,
) -> Result<bool> {
    queue_message(
        database,
        session_key,
        STEP,
        body.into(),
        None,
        Some(key.into()),
        true,
    )
    .await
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
    async fn an_injected_message_does_not_wake_an_idle_session() {
        let inbox = queue().await;
        inbox.inject("日志", None).await.unwrap();
        assert!(
            inbox.take_one().await.unwrap().is_none(),
            "an injection is context, not a wake-up"
        );
        assert_eq!(inbox.claim().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_steered_message_wakes_an_idle_session() {
        let inbox = queue().await;
        inbox.steer("插一句", None).await.unwrap();
        let next = inbox.take_one().await.unwrap().expect("a steer wakes");
        assert_eq!(next.content.texts(), vec!["插一句"]);
    }

    #[tokio::test]
    async fn a_followup_from_another_handle_wakes_the_owner() {
        let first = queue().await;
        let second = SharedInbox::new(first.database.clone(), first.session_key().to_string());
        let waiter = first.notified();
        tokio::pin!(waiter);
        second.followup("下一件事", None).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut waiter)
            .await
            .expect("a follow-up from another handle must wake the owner");
    }

    #[tokio::test]
    async fn clearing_a_session_drops_what_was_queued() {
        let inbox = queue().await;
        inbox.steer("插一句", None).await.unwrap();
        inbox.followup("下一件事", None).await.unwrap();
        assert_eq!(inbox.clear().await.unwrap(), 2);
        assert!(inbox.claim().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_keyed_steer_reports_the_source_it_claimed() {
        let inbox = queue().await;
        assert!(inbox.steer_keyed("输入", "in1").await.unwrap());
        assert!(
            !inbox.steer_keyed("输入", "in1").await.unwrap(),
            "the same durable source must queue once",
        );
        assert_eq!(inbox.claim().await.unwrap().len(), 1);
        assert_eq!(inbox.claimed_keys(), vec!["in1".to_string()]);
        inbox.commit().await.unwrap();
        assert!(inbox.claimed_keys().is_empty());
    }

    #[tokio::test]
    async fn discarding_sources_removes_only_unclaimed_rows() {
        let inbox = queue().await;
        inbox.steer_keyed("输入", "in1").await.unwrap();
        assert_eq!(
            inbox
                .discard_sources(vec!["in1".to_string()])
                .await
                .unwrap(),
            1,
        );
        assert!(inbox.claim().await.unwrap().is_empty());
    }
}
