//! Inputs that arrive while a turn is already running.
//!
//! A turn claims these at step boundaries only, so a message that arrives
//! mid-turn is seen by the next model call instead of waiting for the whole
//! turn to finish (`docs/architecture.md` §12.7). The queues mirror the two
//! questions a caller can ask: "this turn should see it next" (`next_step`)
//! and "this is the next turn's work" (`next_turn`).

use std::collections::VecDeque;
use std::sync::Mutex;

use genai::chat::ChatMessage;

/// How many messages may pile up for the next step before they are pushed to
/// the next turn instead. A burst bigger than this is a backlog, not a
/// conversation, and the turn boundary is a safer place for it.
pub const MAX_STEP_QUEUE: usize = 32;

/// How many times one turn may extend itself past `max_iterations` because new
/// input arrived. Without a cap a chatty thread could keep one turn alive
/// forever, which is exactly what the fuse exists to prevent.
pub const MAX_INJECTIONS_PER_TURN: usize = 10;

#[derive(Default)]
pub struct Inbox {
    next_step: VecDeque<ChatMessage>,
    next_turn: VecDeque<ChatMessage>,
}

impl Inbox {
    pub fn new() -> Self {
        Self::default()
    }

    /// Something the running turn should see at its next step (a human
    /// follow-up, a correction). Overflows into the next turn.
    pub fn steer(&mut self, message: ChatMessage) {
        self.push_step(message);
    }

    /// An asynchronous result (a finished job, a timer). Same queue as
    /// [`Inbox::steer`]; it exists separately because it does not ask anyone
    /// to wake up.
    pub fn inject(&mut self, message: ChatMessage) {
        self.push_step(message);
    }

    /// Work for the next turn (a fresh batch of thread events).
    pub fn followup(&mut self, message: ChatMessage) {
        self.next_turn.push_back(message);
    }

    fn push_step(&mut self, message: ChatMessage) {
        if self.next_step.len() >= MAX_STEP_QUEUE {
            self.next_turn.push_back(message);
        } else {
            self.next_step.push_back(message);
        }
    }

    /// Everything the running turn should see at its next step. Turn messages
    /// stay queued: starting them is the loop's job (`take_one`), not a step's.
    pub fn claim(&mut self) -> Vec<ChatMessage> {
        self.next_step.drain(..).collect()
    }

    /// One message to start a turn with: queued turns first, then whatever is
    /// waiting for a step (a message that arrived while no turn was running).
    pub fn take_one(&mut self) -> Option<ChatMessage> {
        self.next_turn
            .pop_front()
            .or_else(|| self.next_step.pop_front())
    }

    pub fn has_pending_step(&self) -> bool {
        !self.next_step.is_empty()
    }

    pub fn is_empty(&self) -> bool {
        self.next_step.is_empty() && self.next_turn.is_empty()
    }

    pub fn step_len(&self) -> usize {
        self.next_step.len()
    }

    pub fn turn_len(&self) -> usize {
        self.next_turn.len()
    }
}

/// The queue shared between the session that runs turns and the callers that
/// deliver into it. Every operation is short and lock-scoped: a turn never
/// holds the lock across a model call.
#[derive(Default)]
pub struct SharedInbox {
    inner: Mutex<Inbox>,
}

impl SharedInbox {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn steer(&self, message: ChatMessage) {
        self.lock().steer(message);
    }

    pub fn inject(&self, message: ChatMessage) {
        self.lock().inject(message);
    }

    pub fn followup(&self, message: ChatMessage) {
        self.lock().followup(message);
    }

    pub fn claim(&self) -> Vec<ChatMessage> {
        self.lock().claim()
    }

    pub fn take_one(&self) -> Option<ChatMessage> {
        self.lock().take_one()
    }

    pub fn has_pending_step(&self) -> bool {
        self.lock().has_pending_step()
    }

    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    pub fn step_len(&self) -> usize {
        self.lock().step_len()
    }

    pub fn turn_len(&self) -> usize {
        self.lock().turn_len()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inbox> {
        self.inner.lock().unwrap_or_else(|error| error.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(text: &str) -> ChatMessage {
        ChatMessage::user(text)
    }

    fn texts(messages: &[ChatMessage]) -> Vec<String> {
        messages
            .iter()
            .map(|message| message.content.texts().join(""))
            .collect()
    }

    #[test]
    fn a_claim_takes_every_step_message_and_leaves_the_turns_alone() {
        let mut inbox = Inbox::new();
        inbox.followup(user("新的一批"));
        inbox.steer(user("插一句"));
        inbox.inject(user("job 跑完了"));

        assert_eq!(
            texts(&inbox.claim()),
            vec!["插一句".to_string(), "job 跑完了".to_string()]
        );
        assert_eq!(inbox.turn_len(), 1);
        assert!(!inbox.has_pending_step());
    }

    #[test]
    fn a_flood_waits_for_the_next_turn_instead_of_growing_without_bound() {
        let mut inbox = Inbox::new();
        for index in 0..MAX_STEP_QUEUE {
            inbox.steer(user(&format!("m{index}")));
        }
        inbox.steer(user("overflow"));

        assert_eq!(inbox.step_len(), MAX_STEP_QUEUE);
        assert_eq!(inbox.turn_len(), 1);
        let claimed = texts(&inbox.claim());
        assert_eq!(claimed.len(), MAX_STEP_QUEUE);
        assert_eq!(claimed.first().map(String::as_str), Some("m0"));
    }

    #[test]
    fn take_one_prefers_queued_turns_over_waiting_steps() {
        let mut inbox = Inbox::new();
        inbox.steer(user("先说了一句"));
        inbox.followup(user("派了活"));

        assert_eq!(
            texts(&[inbox.take_one().unwrap()]),
            vec!["派了活".to_string()]
        );
        assert_eq!(
            texts(&[inbox.take_one().unwrap()]),
            vec!["先说了一句".to_string()]
        );
        assert!(inbox.take_one().is_none());
    }

    #[test]
    fn a_shared_inbox_hands_the_same_messages_to_anybody_who_claims() {
        let inbox = SharedInbox::new();
        inbox.steer(user("插话"));
        assert!(inbox.has_pending_step());
        assert_eq!(texts(&inbox.claim()), vec!["插话".to_string()]);
        assert!(!inbox.has_pending_step());
        assert!(inbox.is_empty());
    }
}
