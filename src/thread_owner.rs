//! Which live topic an incoming message belongs to.
//!
//! A chat can run several topics at once: the thread is only the storage and
//! delivery container, while a topic is the work a single worker was spawned
//! for. A message is delivered straight to a worker only when its owner is
//! unambiguous. Everything else belongs to the router, which can attach the
//! message to an existing topic, dispatch a new one, or answer by itself.

use anyhow::Result;

use crate::{
    database::{Database, events::StoredEvent, workers::WorkerRecord},
    event::{EventOrigin, PlatformEvent},
    thread::ThreadId,
};

/// How far up a reply chain the resolver walks before giving up. A chain
/// deeper than this is a conversation, not a reference.
const MAX_REPLY_HOPS: usize = 8;

/// Wall clock in unix milliseconds: what the resolver compares a topic's
/// last activity against.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or(0)
}

/// A topic only takes its owner's follow-ups while it is still warm. Past
/// this window the message goes to the router, which knows whether the topic
/// is still about the same thing.
const OWNER_FOLLOWUP_MS: i64 = 5 * 60 * 1000;

/// The live worker that should receive `stored`, if exactly one owns it.
///
/// `now_ms` is the ingest time: it is compared against the topic's last
/// activity for the sender rule.
pub async fn owner(
    db: &Database,
    stored: &StoredEvent,
    thread: &ThreadId,
    now_ms: i64,
) -> Result<Option<ThreadId>> {
    let live = db.live_workers_in_chat(&thread.chat()).await?;
    if live.is_empty() {
        return Ok(None);
    }
    let EventOrigin::Platform(platform) = &stored.event.origin else {
        return Ok(None);
    };
    // Only a group needs the "who rooted this" shortcut: several people talk at
    // once there, and the shortcut saves a judge call. A direct chat has one
    // person in it, so the judge can answer "is this still the same job?" for
    // every follow-up instead of the message being taken as the job's.
    let candidate = match by_reply_chain(db, platform.as_ref(), &live).await? {
        Some(id) => Some(id),
        None if platform.target.chat_type() == crate::channel::ChannelChatType::Group => {
            by_sender(platform.as_ref(), &live, now_ms)
        }
        None => None,
    };
    let Some(id) = candidate else {
        return Ok(None);
    };

    // A person whose last two messages this topic handed back is not the
    // topic's business any more: sending a third one straight there would only
    // produce a third decline. Let the router decide instead.
    if breaker_tripped(db, &id, platform).await? {
        return Ok(None);
    }

    // The owner's own thread is where the message goes: a task anchors its
    // thread on the message that rooted it, so the chat-level thread says
    // nothing about which conversation this is.
    Ok(live
        .iter()
        .find(|worker| worker.id == id)
        .map(|worker| ThreadId::from(worker.thread_id.clone())))
}

/// How many settled events the breaker looks at.
const BREAKER_WINDOW: usize = 2;

/// True when this topic's last `BREAKER_WINDOW` settled events are all
/// declines of messages from the same sender, i.e. the topic keeps rejecting
/// that person and a third direct delivery would just be declined again.
async fn breaker_tripped(db: &Database, topic: &str, platform: &PlatformEvent) -> Result<bool> {
    let recent = db
        .recent_settled_worker_events(topic, BREAKER_WINDOW)
        .await?;
    if recent.len() < BREAKER_WINDOW {
        return Ok(false);
    }
    if recent.iter().any(|(_, status)| status != "declined") {
        return Ok(false);
    }
    for (event_id, _) in recent {
        let Some(stored) = db.get_event(event_id).await? else {
            return Ok(false);
        };
        let sender = match &stored.event.origin {
            EventOrigin::Platform(platform) => platform.envelope.sender.clone(),
            _ => return Ok(false),
        };
        if sender != platform.envelope.sender {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Walk the quoted message back through the store. A message that answers a
/// message inside a topic is that topic's, whatever else it says.
async fn by_reply_chain(
    db: &Database,
    platform: &PlatformEvent,
    live: &[WorkerRecord],
) -> Result<Option<String>> {
    let channel = *platform.target.channel();
    let mut next = platform
        .envelope
        .reply_to
        .as_ref()
        .map(|reply| reply.message_id.clone());

    for _ in 0..MAX_REPLY_HOPS {
        let Some(message_id) = next.take() else {
            return Ok(None);
        };
        let Some(ancestor) = db
            .event_id_by_platform_message(channel, &message_id)
            .await?
        else {
            // The quoted message was never stored (a bot reply, for
            // instance): nothing to anchor on, let the router decide.
            return Ok(None);
        };
        if let Some(worker) = live
            .iter()
            .find(|worker| worker.trigger_event_id == Some(ancestor.0 as i64))
        {
            return Ok(Some(worker.id.clone()));
        }
        for candidate in db.workers_for_event(ancestor).await? {
            if live.iter().any(|worker| worker.id == candidate) {
                return Ok(Some(candidate));
            }
        }
        let Some(previous) = db.get_event(ancestor).await? else {
            return Ok(None);
        };
        let EventOrigin::Platform(previous) = &previous.event.origin else {
            return Ok(None);
        };
        next = previous
            .envelope
            .reply_to
            .as_ref()
            .map(|reply| reply.message_id.clone());
    }

    Ok(None)
}

/// A person who stands at the root of exactly one live topic here is talking
/// to that topic until they say otherwise.
///
/// Two live topics by the same person is not a tie to break: whichever one
/// they meant, guessing wrong answers the other thread with the wrong work.
fn by_sender(platform: &PlatformEvent, live: &[WorkerRecord], now_ms: i64) -> Option<String> {
    let sender = platform.envelope.sender.as_str();
    if sender.is_empty() {
        return None;
    }
    let mut owners = live.iter().filter(|worker| {
        worker.owner_sender == sender && now_ms - worker.last_active_at <= OWNER_FOLLOWUP_MS
    });
    let first = owners.next()?;
    if owners.next().is_some() {
        return None;
    }
    Some(first.id.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        channel::{Channel, DeliveryTarget},
        event::{ActorRef, Event, EventId, EventOrigin, PlatformEvent, Timestamp},
    };

    fn worker(id: &str, owner_sender: &str, last_active_at: i64) -> WorkerRecord {
        WorkerRecord {
            id: id.to_string(),
            kind: "task".to_string(),
            thread_id: "t".to_string(),
            session_key: format!("agent:main:worker:{id}"),
            role: "owner".to_string(),
            status: "running".to_string(),
            brief: String::new(),
            name: String::new(),
            trigger_event_id: None,
            created_at: 0,
            finished_at: None,
            scope: String::new(),
            last_active_at,
            closed_at: None,
            resume_count: 0,
            close_reason: String::new(),
            owner_sender: owner_sender.to_string(),
            origin: "interactive".to_owned(),
        }
    }

    fn platform(sender: &str) -> PlatformEvent {
        let event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new(sender),
            "7".to_string(),
            "补充一句",
        );
        let EventOrigin::Platform(mut platform) = event.origin else {
            panic!("helper must build a platform event");
        };
        platform.envelope.date = Timestamp::from_millis(0);
        *platform
    }

    async fn database() -> Database {
        Database::in_memory().await.unwrap()
    }

    /// The thread a task rooted at `root` runs in, the way dispatch builds it.
    fn task(root: EventId) -> ThreadId {
        ThreadId::from(format!("telegram:group:default:-100:msg%3A{}", root.0))
    }

    async fn running_thread(db: &Database, trigger: EventId) -> WorkerRecord {
        let mut record = worker("w1", "member_a", 0);
        record.thread_id = task(trigger).to_string();
        record.trigger_event_id = Some(trigger.0 as i64);
        db.create_worker(&record).await.unwrap();
        record
    }

    fn message(id: &str, sender: &str, reply_to: Option<&str>) -> Event {
        let mut event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new(sender),
            id.to_string(),
            "补充一句",
        );
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.envelope.date = Timestamp::from_millis(0);
        platform.dedup = Some(crate::event::DedupKey {
            platform: Channel::Telegram,
            platform_event_id: id.to_string(),
        });
        if let Some(replied) = reply_to {
            platform.envelope.reply_to = Some(crate::event::ReplyRef {
                message_id: replied.to_string(),
                sender: ActorRef::new("member_a"),
                sender_name: "member_a".to_string(),
                sender_platform_id: "member_a".to_string(),
                snippet: None,
            });
        }
        event
    }

    async fn store(db: &Database, event: &Event) -> StoredEvent {
        let crate::database::events::AppendOutcome::Appended(id) =
            db.append_event(event).await.unwrap()
        else {
            panic!("event was not stored");
        };
        db.get_event(id).await.unwrap().unwrap()
    }

    /// The thread every helper event lands on.
    fn thread() -> ThreadId {
        ThreadId::from("telegram:group:default:-100:group")
    }

    #[tokio::test]
    async fn a_reply_into_a_topic_is_that_topics() {
        let db = database().await;
        let root = store(&db, &message("100", "member_a", None)).await;
        running_thread(&db, root.id).await;

        // Somebody else answers inside the topic: it is still the topic's.
        let follow = store(&db, &message("101", "member_c", Some("100"))).await;
        assert_eq!(
            owner(&db, &follow, &thread(), 1_000).await.unwrap(),
            Some(task(root.id))
        );
    }

    #[tokio::test]
    async fn a_reply_chain_is_walked_back_to_the_topic_root() {
        let db = database().await;
        let root = store(&db, &message("100", "member_a", None)).await;
        running_thread(&db, root.id).await;
        store(&db, &message("101", "member_c", Some("100"))).await;
        let deep = store(&db, &message("102", "member_d", Some("101"))).await;

        assert_eq!(
            owner(&db, &deep, &thread(), 1_000).await.unwrap(),
            Some(task(root.id))
        );
    }

    #[tokio::test]
    async fn a_reply_to_an_unstored_message_falls_back_to_the_sender() {
        let db = database().await;
        let root = store(&db, &message("100", "member_a", None)).await;
        running_thread(&db, root.id).await;

        // The quoted message was a bot reply: nothing to anchor on, but the
        // person who rooted the topic is still talking to it.
        let follow = store(&db, &message("101", "member_a", Some("999"))).await;
        assert_eq!(
            owner(&db, &follow, &thread(), 1_000).await.unwrap(),
            Some(task(root.id))
        );
    }

    /// Record one event as declined by `topic`, the way a worker's decline
    /// tool would settle it.
    async fn decline(db: &Database, topic: &str, event: &StoredEvent, at: i64) {
        let at = Timestamp::from_millis(at);
        db.record_worker_event(topic, &thread(), event.id, at)
            .await
            .unwrap();
        db.settle_worker_events(topic, &[event.id], "declined", Some("不是我的"), at)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_topic_that_declined_twice_stops_taking_that_persons_messages() {
        let db = database().await;
        let root = store(&db, &message("100", "member_a", None)).await;
        running_thread(&db, root.id).await;

        decline(
            &db,
            "w1",
            &store(&db, &message("101", "member_a", None)).await,
            10,
        )
        .await;
        decline(
            &db,
            "w1",
            &store(&db, &message("102", "member_a", None)).await,
            20,
        )
        .await;

        let third = store(&db, &message("103", "member_a", None)).await;
        assert_eq!(
            owner(&db, &third, &thread(), 1_000).await.unwrap(),
            None,
            "two declines in a row send the next message to the router"
        );
    }

    #[tokio::test]
    async fn one_decline_does_not_trip_the_breaker() {
        let db = database().await;
        let root = store(&db, &message("100", "member_a", None)).await;
        running_thread(&db, root.id).await;

        decline(
            &db,
            "w1",
            &store(&db, &message("101", "member_a", None)).await,
            10,
        )
        .await;

        let second = store(&db, &message("102", "member_a", None)).await;
        assert_eq!(
            owner(&db, &second, &thread(), 1_000).await.unwrap(),
            Some(task(root.id)),
            "a single decline is not a pattern"
        );
    }

    #[tokio::test]
    async fn a_decline_of_someone_else_does_not_block_this_person() {
        let db = database().await;
        let root = store(&db, &message("100", "member_a", None)).await;
        running_thread(&db, root.id).await;

        decline(
            &db,
            "w1",
            &store(&db, &message("101", "member_c", None)).await,
            10,
        )
        .await;
        decline(
            &db,
            "w1",
            &store(&db, &message("102", "member_d", None)).await,
            20,
        )
        .await;

        let mine = store(&db, &message("103", "member_a", None)).await;
        assert_eq!(
            owner(&db, &mine, &thread(), 1_000).await.unwrap(),
            Some(task(root.id)),
            "the breaker is per person, not per topic"
        );
    }

    #[tokio::test]
    async fn a_stranger_quoting_nothing_stays_with_the_router() {
        let db = database().await;
        let root = store(&db, &message("100", "member_a", None)).await;
        running_thread(&db, root.id).await;
        let stray = store(&db, &message("101", "member_z", None)).await;

        assert_eq!(owner(&db, &stray, &thread(), 1_000).await.unwrap(), None);
    }

    /// A direct chat's event, which lands on the chat's own `dm` thread.
    fn direct_message(id: &str, sender: &str) -> Event {
        let mut event = Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "default", "999"),
            ActorRef::new(sender),
            id.to_string(),
            "接着问一句",
        );
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.envelope.date = Timestamp::from_millis(0);
        platform.dedup = Some(crate::event::DedupKey {
            platform: Channel::Telegram,
            platform_event_id: id.to_string(),
        });
        event
    }

    fn direct_thread() -> ThreadId {
        ThreadId::from("telegram:direct:default:999:dm")
    }

    async fn running_direct_thread(db: &Database, trigger: EventId) -> WorkerRecord {
        let mut record = worker("w1", "member_a", 0);
        record.thread_id = format!("telegram:direct:default:999:msg%3A{}", trigger.0);
        record.trigger_event_id = Some(trigger.0 as i64);
        db.create_worker(&record).await.unwrap();
        record
    }

    #[tokio::test]
    async fn a_direct_chat_leaves_follow_ups_to_the_judge() {
        let db = database().await;
        let root = store(&db, &direct_message("100", "member_a")).await;
        running_direct_thread(&db, root.id).await;

        // Same person, well inside the follow-up window: in a group this would
        // be delivered straight to the topic. A direct chat has one person in
        // it, so the judge decides whether this is still the same job.
        let follow = store(&db, &direct_message("101", "member_a")).await;
        assert_eq!(
            owner(&db, &follow, &direct_thread(), 1_000).await.unwrap(),
            None
        );
    }

    #[test]
    fn the_only_live_topic_of_this_person_takes_the_message() {
        let live = [worker("w1", "member_a", 1_000)];
        assert_eq!(
            by_sender(&platform("member_a"), &live, 1_000 + OWNER_FOLLOWUP_MS),
            Some("w1".to_string())
        );
    }

    #[test]
    fn two_live_topics_of_the_same_person_are_ambiguous() {
        let live = [
            worker("w1", "member_a", 1_000),
            worker("w2", "member_a", 1_000),
        ];
        assert_eq!(by_sender(&platform("member_a"), &live, 2_000), None);
    }

    #[test]
    fn another_persons_message_is_not_this_topics() {
        let live = [worker("w1", "member_a", 1_000)];
        assert_eq!(by_sender(&platform("member_b"), &live, 2_000), None);
    }

    #[test]
    fn a_cold_topic_does_not_take_its_owners_follow_up() {
        let live = [worker("w1", "member_a", 0)];
        assert_eq!(
            by_sender(&platform("member_a"), &live, OWNER_FOLLOWUP_MS + 1),
            None
        );
    }

    #[test]
    fn a_bot_message_has_no_owner_by_sender() {
        let live = [worker("w1", "", 1_000)];
        assert_eq!(by_sender(&platform(""), &live, 2_000), None);
    }
}
