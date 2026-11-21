//! Passive-reply bookkeeping.
//!
//! QQ only accepts a reply while the inbound message's window is open (five
//! minutes for groups, thirty for direct chats), repeats at most four times per
//! message, and identifies the target by that message's id. The message tool
//! has no reply-to concept, so the sender looks the most recent inbound id up
//! here, per chat, and falls back to an active message once the budget is spent.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::channel::{ChannelChatType, DeliveryTarget};

pub const PASSIVE_WINDOW_GROUP: Duration = Duration::from_secs(300);
pub const PASSIVE_WINDOW_DIRECT: Duration = Duration::from_secs(1800);
/// QQ rejects the fifth passive reply to one message.
pub const MAX_PASSIVE_REPLIES: u32 = 4;
/// Ids are forgotten after this long whether or not the window is still open.
const ENTRY_TTL: Duration = Duration::from_secs(3600);
const MSG_SEQ_RANGE: u64 = 65_536;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PassiveReply {
    pub msg_id: String,
    pub msg_seq: u64,
}

struct Entry {
    msg_id: String,
    at: Instant,
    replies: u32,
}

/// The most recent inbound message per chat, plus how many replies it has
/// already carried.
#[derive(Default)]
pub struct MsgIdCache {
    entries: Mutex<HashMap<String, Entry>>,
    seq: AtomicU64,
}

impl MsgIdCache {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Record the newest inbound message for its chat, replacing any older one.
    pub async fn note(&self, target: &DeliveryTarget, msg_id: impl Into<String>) {
        self.note_at(target, msg_id.into(), Instant::now()).await;
    }

    async fn note_at(&self, target: &DeliveryTarget, msg_id: String, now: Instant) {
        let mut entries = self.entries.lock().await;
        entries.retain(|_, entry| now.duration_since(entry.at) < ENTRY_TTL);
        entries.insert(
            key(target),
            Entry {
                msg_id,
                at: now,
                replies: 0,
            },
        );
    }

    /// Claim one passive reply for `target`, if the window is still open
    /// and the four-reply budget is not spent.
    pub async fn take(&self, target: &DeliveryTarget) -> Option<PassiveReply> {
        self.take_at(target, Instant::now(), now_millis()).await
    }

    async fn take_at(
        &self,
        target: &DeliveryTarget,
        now: Instant,
        now_millis: u64,
    ) -> Option<PassiveReply> {
        let mut entries = self.entries.lock().await;
        let entry = entries.get_mut(&key(target))?;

        if window(target.chat_type()) <= now.duration_since(entry.at)
            || entry.replies >= MAX_PASSIVE_REPLIES
        {
            return None;
        }

        entry.replies += 1;
        let counter = self.seq.fetch_add(1, Ordering::Relaxed);

        Some(PassiveReply {
            msg_id: entry.msg_id.clone(),
            msg_seq: next_seq(now_millis, counter),
        })
    }
}

/// How long after an inbound message a passive reply is still accepted.
pub fn window(chat_type: ChannelChatType) -> Duration {
    match chat_type {
        ChannelChatType::Group => PASSIVE_WINDOW_GROUP,
        ChannelChatType::Direct => PASSIVE_WINDOW_DIRECT,
    }
}

/// QQ wants `msg_seq` below 65536 and distinct within one message; the
/// clock's low bits mixed with a counter is what both reference clients do.
fn next_seq(now_millis: u64, counter: u64) -> u64 {
    ((now_millis % 100_000_000) ^ (counter % MSG_SEQ_RANGE)) % MSG_SEQ_RANGE
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or_default()
}

fn key(target: &DeliveryTarget) -> String {
    format!(
        "{}:{}:{}",
        target.chat_type(),
        target.account_id(),
        target.target_id()
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::Channel;

    fn group() -> DeliveryTarget {
        DeliveryTarget::group(Channel::QQ, "default", "group-openid")
    }

    #[tokio::test]
    async fn a_noted_message_can_carry_a_passive_reply() {
        let cache = MsgIdCache::new();
        cache.note(&group(), "msg-1").await;

        let reply = cache.take(&group()).await.unwrap();

        assert_eq!(reply.msg_id, "msg-1");
        assert!(reply.msg_seq < MSG_SEQ_RANGE);
    }

    #[tokio::test]
    async fn the_fifth_passive_reply_falls_back_to_an_active_message() {
        let cache = MsgIdCache::new();
        cache.note(&group(), "msg-1").await;

        for _ in 0..MAX_PASSIVE_REPLIES {
            assert!(cache.take(&group()).await.is_some());
        }

        assert_eq!(cache.take(&group()).await, None);
    }

    #[tokio::test]
    async fn a_group_window_closes_after_five_minutes() {
        let cache = MsgIdCache::new();
        let start = Instant::now();
        cache.note_at(&group(), "msg-1".to_string(), start).await;

        let stale = cache
            .take_at(&group(), start + PASSIVE_WINDOW_GROUP, 0)
            .await;

        assert_eq!(stale, None);
    }

    #[tokio::test]
    async fn a_direct_window_outlives_the_group_one() {
        let cache = MsgIdCache::new();
        let direct = DeliveryTarget::direct(Channel::QQ, "default", "user-openid");
        let start = Instant::now();
        cache.note_at(&direct, "msg-1".to_string(), start).await;

        let still_open = cache
            .take_at(&direct, start + PASSIVE_WINDOW_GROUP, 0)
            .await;

        assert!(still_open.is_some());
    }

    #[tokio::test]
    async fn chats_do_not_share_the_last_message() {
        let cache = MsgIdCache::new();
        let direct = DeliveryTarget::direct(Channel::QQ, "default", "user-openid");
        cache.note(&group(), "msg-1").await;

        assert_eq!(cache.take(&direct).await, None);
    }

    #[test]
    fn sequences_stay_inside_the_accepted_range() {
        for counter in 0..1_000 {
            assert!(next_seq(1_700_000_000_123, counter) < MSG_SEQ_RANGE);
        }
    }

    #[test]
    fn a_newer_message_resets_the_reply_budget() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let cache = MsgIdCache::new();
            cache.note(&group(), "msg-1").await;
            for _ in 0..MAX_PASSIVE_REPLIES {
                cache.take(&group()).await.unwrap();
            }

            cache.note(&group(), "msg-2").await;

            assert_eq!(cache.take(&group()).await.unwrap().msg_id, "msg-2");
        });
    }
}
