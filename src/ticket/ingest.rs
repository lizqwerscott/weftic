//! Map a platform event into the new Conversation / Trigger / message-ref model.
//!
//! Ingest is the bridge between the event ledger and the Ticket architecture. It
//! is deliberately channel-agnostic: the mapping reads only `DeliveryTarget` and
//! `PlatformEvent`, never a specific adapter. Events are appended to the ledger
//! before this runs, so the write here is one transaction with the model rows.

use anyhow::{Result, bail};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde_json::json;

use crate::database::Database;
use crate::event::{Event, EventId, EventOrigin, PlatformEvent, PlatformKind};
use crate::ticket::{
    Conversation, ConversationKind, MessageDirection, MessageRef, RouteOutcome, RoutePath, Trigger,
    TriggerDraft, TriggerKind,
};

const CONVERSATION_FIELD_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

impl Database {
    /// Record one appended platform event in the Ticket model.
    ///
    /// The event id makes the Trigger id deterministic, so a retry after a
    /// crash cannot create a second Trigger for the same event. A human message
    /// enters the Fast Path when `route` is set (hard trigger or a soft-trigger
    /// candidate); `addressed` only distinguishes a hard mention from a review
    /// candidate. A context-only message is stored for reply resolution and
    /// left alone.
    pub async fn record_ingested_event(
        &self,
        event: &Event,
        event_id: EventId,
        scope: &str,
        addressed: bool,
        route: bool,
    ) -> Result<Option<RouteOutcome>> {
        let EventOrigin::Platform(platform) = &event.origin else {
            return Ok(None);
        };
        if scope.is_empty() {
            bail!("event {event_id:?} has no scope");
        }

        let conversation = conversation_for(platform, scope)?;
        let trigger = trigger_for(
            platform,
            event_id,
            &conversation.id,
            scope,
            addressed,
            route,
        )?;
        let reference = message_ref_for(platform, event_id, &conversation.id)?;

        self.save_ingested(&conversation, &trigger, reference.as_ref())
            .await?;

        if !matches!(trigger.kind, TriggerKind::Work | TriggerKind::Notify) {
            return Ok(None);
        }

        let outcome = self.route_trigger(&trigger.id, trigger.at).await?;
        // A resolved reply chain belongs to the Thread for future replies too.
        // The Trigger keeps its own thread id; the message ref is the lookup
        // table `resolve_thread` reads on the next message.
        if let (Some(reference), Some(thread_id)) =
            (reference.as_ref(), outcome.thread_id.as_deref())
        {
            let reference = reference.clone().in_thread(thread_id);
            self.save_message_ref(&reference).await?;
        }
        // Fast Path could not settle this trigger; make it durable for the
        // Router instead of relying on the in-memory call site to retry.
        if matches!(outcome.path, RoutePath::SlowPath(_)) {
            self.enqueue_router_event(scope, &trigger.id, trigger.at)
                .await?;
        }
        Ok(Some(outcome))
    }
}

fn conversation_for(platform: &PlatformEvent, scope: &str) -> Result<Conversation> {
    let target = &platform.target;
    let source = target.channel().to_string();
    let account = utf8_percent_encode(target.account_id(), CONVERSATION_FIELD_ENCODE_SET);
    let external_id = utf8_percent_encode(target.target_id(), CONVERSATION_FIELD_ENCODE_SET);
    let id = format!("conv:{source}:{account}:{external_id}");
    let kind = match target.chat_type() {
        crate::channel::ChannelChatType::Direct => ConversationKind::Dm,
        crate::channel::ChannelChatType::Group => ConversationKind::Group,
    };
    Conversation::new(
        id,
        source,
        target.account_id(),
        target.target_id(),
        kind,
        scope,
        platform.envelope.date.as_millis(),
    )
}

fn trigger_for(
    platform: &PlatformEvent,
    event_id: EventId,
    conversation_id: &str,
    scope: &str,
    addressed: bool,
    route: bool,
) -> Result<Trigger> {
    let human = platform.kind == PlatformKind::Message && platform.envelope.bot.as_ref().is_none();
    let addressed = addressed && human;
    // A soft-trigger candidate is not addressed, but it still needs a Router
    // decision: otherwise enabling the Ticket runtime would silently drop the
    // messages the legacy reply judge used to review.
    let work = route && human;
    let kind = if work {
        TriggerKind::Work
    } else {
        TriggerKind::Observe
    };
    let at = platform.envelope.date.as_millis();
    let mut draft = TriggerDraft::new(
        format!("trig:{}", event_id.0),
        conversation_id,
        scope,
        platform.target.channel().to_string(),
        kind,
        at,
    );
    let sender = platform.envelope.sender.as_str();
    draft.actor_id = Some(sender.to_string()).filter(|sender| !sender.is_empty());
    draft.human = human;
    draft.addressed = addressed;
    draft.reply_to = platform
        .envelope
        .reply_to
        .as_ref()
        .map(|reply| reply.message_id.clone());
    draft.quote_of = platform.quote_ref.clone();
    let text = platform_text(platform);
    draft.text = Some(text).filter(|text| !text.is_empty());
    draft.meta = json!({
        "event_id": event_id.0,
        "channel": platform.target.channel().to_string(),
        "message_id": platform.message_id,
        "platform_ref": platform.platform_ref,
        "chat_type": platform.target.chat_type().to_string(),
    });
    Trigger::new(draft)
}

fn message_ref_for(
    platform: &PlatformEvent,
    event_id: EventId,
    conversation_id: &str,
) -> Result<Option<MessageRef>> {
    let Some(external_id) = platform
        .message_id
        .as_deref()
        .or(platform.platform_ref.as_deref())
    else {
        return Ok(None);
    };
    if external_id.is_empty() {
        return Ok(None);
    }
    let at = platform.envelope.date.as_millis();
    MessageRef::new(conversation_id, external_id, MessageDirection::Inbound, at)
        .map(Some)
        .map_err(|error| {
            anyhow::anyhow!("event {event_id:?} could not be recorded as a message ref: {error}")
        })
}

/// The platform message id this Trigger came from, if the adapter gave one.
/// Used to move the inbound `message_ref` into the Thread a Router decision
/// chose, so replies to that message resolve on the next fast path.
pub(crate) fn message_ref_id(trigger: &Trigger) -> Option<String> {
    let meta_id = trigger
        .meta
        .get("message_id")
        .and_then(|value| value.as_str());
    let platform_ref = trigger
        .meta
        .get("platform_ref")
        .and_then(|value| value.as_str());
    meta_id
        .or(platform_ref)
        .filter(|id| !id.is_empty())
        .map(str::to_string)
}

fn platform_text(platform: &PlatformEvent) -> String {
    platform
        .parts
        .iter()
        .map(|part| match part {
            crate::event::Part::Text { text, .. } => text.clone(),
            crate::event::Part::Photo { caption, .. } => {
                caption.clone().unwrap_or_else(|| "[photo]".to_string())
            }
            crate::event::Part::Voice { caption, .. } => {
                caption.clone().unwrap_or_else(|| "[voice]".to_string())
            }
            crate::event::Part::Document {
                file_name, caption, ..
            } => caption
                .clone()
                .or_else(|| file_name.clone())
                .unwrap_or_else(|| "[document]".to_string()),
            crate::event::Part::Sticker { .. } => "[sticker]".to_string(),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::event::{ActorRef, EventOrigin, Part, Timestamp};

    fn target() -> DeliveryTarget {
        DeliveryTarget::group(Channel::Telegram, "bot", "-100")
    }

    fn platform_event(text: &str, message_id: &str) -> Event {
        Event {
            delivery: crate::event::Delivery::Durable,
            origin: EventOrigin::Platform(Box::new(PlatformEvent {
                kind: PlatformKind::Message,
                target: target(),
                envelope: crate::event::Envelope {
                    sender: ActorRef::new("member_1"),
                    sender_platform_id: "1".to_string(),
                    sender_name: Some("member".to_string()),
                    bot: None,
                    date: Timestamp::from_millis(10),
                    edit_date: None,
                    reply_to: None,
                    external_reply: None,
                    quote: None,
                    forward: None,
                    mentions: vec![],
                    reply_markup: None,
                },
                parts: vec![Part::Text {
                    text: text.to_string(),
                    entities: vec![],
                }],
                message_id: Some(message_id.to_string()),
                platform_ref: None,
                quote_ref: None,
                thread: None,
                dedup: None,
                raw: None,
            })),
        }
    }

    #[tokio::test]
    async fn a_platform_message_becomes_a_conversation_and_trigger() {
        let db = Database::in_memory().await.unwrap();
        let event = platform_event("hello", "42");

        let outcome = db
            .record_ingested_event(&event, EventId(7), "chat:-100", true, true)
            .await
            .unwrap()
            .unwrap();

        let conversation = db
            .find_conversation("telegram", "bot", "-100")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(conversation.kind, ConversationKind::Group);
        assert_eq!(conversation.scope, "chat:-100");

        let trigger = db.load_trigger("trig:7").await.unwrap().unwrap();
        assert_eq!(trigger.conversation_id, conversation.id);
        assert_eq!(trigger.kind, TriggerKind::Work);
        assert!(trigger.human);
        assert!(trigger.addressed);
        assert_eq!(trigger.text.as_deref(), Some("hello"));
        assert_eq!(
            trigger.meta["message_id"].as_str(),
            Some("42"),
            "the platform message id is kept in meta"
        );

        let reference = db
            .lookup_message_ref(&conversation.id, "42")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reference.direction, MessageDirection::Inbound);
        assert_eq!(reference.thread_id, None);
        assert!(outcome.needs_router());
        assert_eq!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .event_ids(),
            vec!["trig:7"]
        );
    }

    #[tokio::test]
    async fn an_unaddressed_message_is_context_only() {
        let db = Database::in_memory().await.unwrap();
        let event = platform_event("just talking", "43");

        let outcome = db
            .record_ingested_event(&event, EventId(8), "chat:-100", false, false)
            .await
            .unwrap();

        assert!(outcome.is_none());
        let trigger = db.load_trigger("trig:8").await.unwrap().unwrap();
        assert_eq!(trigger.kind, TriggerKind::Observe);
        assert!(!trigger.addressed);
        assert_eq!(trigger.thread_id, None);
    }

    #[tokio::test]
    async fn a_review_candidate_reaches_the_router_without_being_addressed() {
        let db = Database::in_memory().await.unwrap();
        let event = platform_event("铃喵 在吗", "45");

        let outcome = db
            .record_ingested_event(&event, EventId(11), "chat:-100", false, true)
            .await
            .unwrap()
            .unwrap();

        let trigger = db.load_trigger("trig:11").await.unwrap().unwrap();
        assert_eq!(trigger.kind, TriggerKind::Work);
        assert!(!trigger.addressed);
        assert!(outcome.needs_router());
        assert_eq!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .event_ids(),
            vec!["trig:11"]
        );
    }

    #[tokio::test]
    async fn a_reply_resolves_through_the_parent_message_ref() {
        let db = Database::in_memory().await.unwrap();
        let first = platform_event("root", "42");
        db.record_ingested_event(&first, EventId(9), "chat:-100", true, true)
            .await
            .unwrap();
        db.resolve_router_event("chat:-100", "trig:9")
            .await
            .unwrap();

        let conversation = db
            .find_conversation("telegram", "bot", "-100")
            .await
            .unwrap()
            .unwrap();
        let thread = crate::ticket::Thread::reply_chain(
            "thread:test",
            &conversation,
            "telegram",
            "trig:9",
            10,
        )
        .unwrap();
        db.save_thread(&thread).await.unwrap();
        let root = db
            .lookup_message_ref(&conversation.id, "42")
            .await
            .unwrap()
            .unwrap();
        db.save_message_ref(&root.in_thread(&thread.id))
            .await
            .unwrap();

        let mut reply = platform_event("follow up", "44");
        if let EventOrigin::Platform(platform) = &mut reply.origin {
            platform.envelope.reply_to = Some(crate::event::ReplyRef {
                message_id: "42".to_string(),
                sender: ActorRef::new("member_1"),
                sender_name: "member".to_string(),
                sender_platform_id: "1".to_string(),
                snippet: None,
            });
        }

        let outcome = db
            .record_ingested_event(&reply, EventId(10), "chat:-100", true, true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(outcome.thread_id.as_deref(), Some("thread:test"));

        let trigger = db.load_trigger("trig:10").await.unwrap().unwrap();
        assert_eq!(trigger.thread_id.as_deref(), Some("thread:test"));
        let reference = db
            .lookup_message_ref(&conversation.id, "44")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reference.thread_id.as_deref(), Some("thread:test"));
        assert_eq!(reference.direction, MessageDirection::Inbound);
        // The Thread resolved, but it has no member Subscription, so Fast Path
        // hands the trigger to the Router.
        assert_eq!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .event_ids(),
            vec!["trig:10"]
        );
    }
}
