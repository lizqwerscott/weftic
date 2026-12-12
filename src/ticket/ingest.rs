//! Map a platform event into the new Conversation / Trigger / message-ref model.
//!
//! Ingest is the bridge between the event ledger and the Ticket architecture. It
//! is deliberately channel-agnostic: the mapping reads only `DeliveryTarget` and
//! `PlatformEvent`, never a specific adapter. Events are appended to the ledger
//! before this runs, so the write here is one transaction with the model rows.

use anyhow::{Result, bail};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde_json::json;
use tracing::warn;

use crate::database::Database;
use crate::event::{Event, EventId, EventOrigin, PlatformEvent, PlatformKind};
use crate::ticket::{
    Conversation, ConversationKind, MessageDirection, MessageRef, RouteOutcome, RoutePath,
    ThreadResolution, Trigger, TriggerDraft, TriggerKind,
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
        let Some((at, outcome)) = self
            .stage_ingested_event(event, event_id, scope, addressed, route)
            .await?
        else {
            return Ok(None);
        };
        // Fast Path could not settle this trigger; make it durable for the
        // Router instead of relying on the in-memory call site to retry.
        if matches!(outcome.path, RoutePath::SlowPath(_)) {
            let id = trigger_id(event_id);
            self.enqueue_router_event(scope, &id, at).await?;
            // Best effort: a card that fails to queue is re-rendered when the
            // Router claims the item, so ingest never fails over a message.
            if let Err(error) = crate::ticket::delivery::deliver_event_id(self, scope, &id).await {
                warn!(
                    target: "ticket_ingest",
                    "could not deliver the router card for event {id}: {error:#}"
                );
            }
            crate::ticket::wake::wake_router();
        }
        Ok(Some(outcome))
    }

    /// Stage one event's model rows without handing it to the Router.
    ///
    /// Returns the Trigger time and the routing outcome when the event reached
    /// the Fast Path. Burst flush stages every member of the window first, then
    /// enqueues the whole window with [`Self::enqueue_router_events`] and wakes
    /// the Router once; single-event callers use [`Self::record_ingested_event`],
    /// which keeps the old enqueue-and-wake handoff.
    async fn stage_ingested_event(
        &self,
        event: &Event,
        event_id: EventId,
        scope: &str,
        addressed: bool,
        route: bool,
    ) -> Result<Option<(i64, RouteOutcome)>> {
        let EventOrigin::Platform(platform) = &event.origin else {
            return Ok(None);
        };
        if scope.is_empty() {
            bail!("event {event_id:?} has no scope");
        }

        let mut conversation = conversation_for(platform, scope)?;
        // A Conversation's scope is fixed when it is created. If admission now
        // derives a different scope, refuse the event instead of quietly
        // attaching it to the old scope: a Thread, Ticket or outbound target
        // must never be reused across an authorization boundary.
        if let Some(existing) = self
            .find_conversation(
                &conversation.source,
                &conversation.account,
                &conversation.external_id,
            )
            .await?
        {
            if existing.scope != scope {
                bail!(
                    "conversation {} is in scope {}, but the event derived {}; refusing to mix scopes",
                    existing.id,
                    existing.scope,
                    scope
                );
            }
            conversation = existing;
        }
        let mut trigger = trigger_for(
            platform,
            event_id,
            &conversation.id,
            &conversation.scope,
            addressed,
            route,
        )?;
        // The Trigger text is the durable body every later reader consumes:
        // Router event cards, TicketInput and the worker brief. Render it with
        // the projection's renderer so a media part keeps its media:// handle
        // instead of degrading to "[photo]" before anyone can call read_media.
        trigger.text = Some(crate::projection::event_text(event)).filter(|text| !text.is_empty());
        let mut reference = message_ref_for(platform, event_id, &conversation.id)?
            .map(|reference| reference.with_trigger(trigger.id.clone()));

        // A bot/service message is context by default. It becomes Work only
        // when it resolves to a Thread with an open member Ticket whose
        // Subscription explicitly accepts service input. Resolve first so the
        // message ref joins that Thread even when it stays context-only.
        if !trigger.human
            && platform.kind == PlatformKind::Message
            && let ThreadResolution::Known { thread_id } = self.resolve_thread(&trigger).await?
        {
            trigger.resolve_to(&thread_id)?;
            if self
                .thread_accepts_input(&thread_id, &conversation.scope, false)
                .await?
            {
                trigger.kind = TriggerKind::Work;
            }
        }

        if let Some(thread_id) = trigger.thread_id.as_deref()
            && let Some(current) = reference.as_mut()
        {
            *current = current.clone().in_thread(thread_id);
        }

        self.save_ingested(&conversation, &trigger, reference.as_ref())
            .await?;
        // A new inbound message reopens the channel's reply window, so a reply
        // the channel refused earlier can go out on the next Router tick
        // instead of waiting out its backoff.
        if let Err(error) = self.expedite_outbound(&conversation.id, trigger.at).await {
            warn!(
                target: "ticket_ingest",
                "could not expedite queued deliveries for {}: {error:#}",
                conversation.id
            );
        }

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
        Ok(Some((trigger.at, outcome)))
    }

    /// Flush one sealed burst.
    ///
    /// A burst is a timing window, not a message: every event it holds becomes
    /// its own Trigger with its own reply anchor. Routing per member keeps the
    /// Fast Path useful for a reply that belongs to a Thread while the rest of
    /// the window goes to the Router, and the Router sees the boundaries the
    /// chat had instead of one joined block. The window only decides when the
    /// group is handed over.
    pub async fn record_ingested_burst(&self, burst_id: &str, now: i64) -> Result<()> {
        let Some(burst) = self.load_burst(burst_id).await? else {
            return Ok(());
        };
        if burst.flushed_at.is_some() {
            return Ok(());
        }
        let events = self.burst_events(burst_id).await?;
        // Stage the whole window before anything becomes visible to a Router
        // sweep. Enqueueing per member and waking per member let the Router
        // claim the first member milliseconds after it was queued, so the rest
        // of the window arrived as a second batch and the Router answered one
        // message as if it were the entire burst.
        let mut slow = Vec::new();
        for row in &events {
            let Some(stored) = self.get_event(row.event_id).await? else {
                continue;
            };
            if !matches!(stored.event.origin, EventOrigin::Platform(_)) {
                continue;
            }
            let Some((at, outcome)) = self
                .stage_ingested_event(
                    &stored.event,
                    row.event_id,
                    &burst.scope,
                    row.addressed,
                    true,
                )
                .await?
            else {
                continue;
            };
            if matches!(outcome.path, RoutePath::SlowPath(_)) {
                slow.push((trigger_id(row.event_id), at));
            }
        }
        if !slow.is_empty() {
            self.enqueue_router_events(&burst.scope, &slow).await?;
            // Stage then deliver the whole window before waking, so the Router
            // still claims one batch and the cards are already waiting.
            let ids: Vec<String> = slow.iter().map(|(id, _)| id.clone()).collect();
            if let Err(error) =
                crate::ticket::delivery::deliver_event_ids(self, &burst.scope, &ids).await
            {
                warn!(
                    target: "ticket_ingest",
                    "could not deliver the router cards for burst {burst_id}: {error:#}"
                );
            }
            crate::ticket::wake::wake_router();
        }
        self.mark_burst_flushed(burst_id, now).await?;
        Ok(())
    }

    /// Record a command exchange: the inbound command is context (never routed)
    /// and the command handler's reply is a bot message ref, so a later reply to
    /// it can still resolve. Commands do not create Threads or Tickets.
    pub async fn record_command_exchange(
        &self,
        event: &Event,
        event_id: EventId,
        scope: &str,
        outbound_id: &str,
        at: i64,
    ) -> Result<()> {
        self.record_ingested_event(event, event_id, scope, false, false)
            .await?;
        let EventOrigin::Platform(platform) = &event.origin else {
            return Ok(());
        };
        let conversation_id = conversation_id_for(platform);
        let reference =
            MessageRef::new(conversation_id, outbound_id, MessageDirection::Outbound, at)?;
        self.save_message_ref(&reference).await?;
        Ok(())
    }
}

pub(crate) fn conversation_id_for(platform: &PlatformEvent) -> String {
    let target = &platform.target;
    let account = utf8_percent_encode(target.account_id(), CONVERSATION_FIELD_ENCODE_SET);
    let external_id = utf8_percent_encode(target.target_id(), CONVERSATION_FIELD_ENCODE_SET);
    format!("conv:{}:{account}:{external_id}", target.channel())
}

fn trigger_id(event_id: EventId) -> String {
    format!("trig:{}", event_id.0)
}

fn conversation_for(platform: &PlatformEvent, scope: &str) -> Result<Conversation> {
    let target = &platform.target;
    let source = target.channel().to_string();
    let id = conversation_id_for(platform);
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
    let human = platform.kind == PlatformKind::Message && !platform.envelope.sender_is_bot;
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
        trigger_id(event_id),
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
    draft.meta = json!({
        "event_id": event_id.0,
        "channel": platform.target.channel().to_string(),
        "message_id": platform.message_id,
        "platform_ref": platform.platform_ref,
        "chat_type": platform.target.chat_type().to_string(),
        "sender_name": platform.envelope.sender_name,
        "replies": crate::ticket::quote::capture_replies(platform),
    });
    Trigger::new(draft)
}

fn message_ref_for(
    platform: &PlatformEvent,
    event_id: EventId,
    conversation_id: &str,
) -> Result<Option<MessageRef>> {
    // QQ identifies a quoted message by `msg_idx` (`platform_ref`), not by
    // the passive-reply `d.id` in `message_id`. Prefer the quote handle so a
    // later reply can resolve the parent; Telegram has no platform_ref.
    let Some(external_id) = platform
        .platform_ref
        .as_deref()
        .or(platform.message_id.as_deref())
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

/// The platform message ids this Trigger came from, if the adapter gave any.
/// Used to move the inbound `message_refs` into the Thread a Router decision
/// chose, so replies to that message resolve on the next fast path.
///
/// A burst is a timing window, not a message: every event it holds becomes
/// its own Trigger, so for anything ingested today this is a one-element
/// list built from `message_id` / `platform_ref`. Rows written while a burst
/// was still stored as one Trigger can carry the `message_ids` /
/// `platform_refs` arrays, and those are read too: every message the burst
/// swallowed has to move, or a reply to any but the last one resolves to
/// nothing.
pub(crate) fn message_ref_ids(trigger: &Trigger) -> Vec<String> {
    fn array(trigger: &Trigger, key: &str) -> Vec<String> {
        trigger
            .meta
            .get(key)
            .and_then(|value| value.as_array())
            .map(|values| {
                values
                    .iter()
                    .filter_map(|value| value.as_str())
                    .filter(|id| !id.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default()
    }
    let platform_refs = array(trigger, "platform_refs");
    let message_ids = array(trigger, "message_ids");
    let mut ids: Vec<String> = Vec::new();
    for index in 0..platform_refs.len().max(message_ids.len()) {
        // Match `message_ref_for`: the quote handle is the row's external id
        // whenever the platform provided one.
        let id = platform_refs.get(index).or_else(|| message_ids.get(index));
        if let Some(id) = id
            && !ids.contains(id)
        {
            ids.push(id.clone());
        }
    }
    if ids.is_empty() {
        // A Trigger that never went through a burst carries the id as a plain
        // string.
        let single = trigger
            .meta
            .get("platform_ref")
            .and_then(|value| value.as_str())
            .filter(|id| !id.is_empty())
            .or_else(|| {
                trigger
                    .meta
                    .get("message_id")
                    .and_then(|value| value.as_str())
                    .filter(|id| !id.is_empty())
            });
        if let Some(id) = single {
            ids.push(id.to_string());
        }
    }
    ids
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::event::{ActorRef, BotRef, EventOrigin, Part, Timestamp};
    use crate::ticket::{
        InputPolicy, Mandate, MandateStrength, Ticket, TicketDraft, TicketKind, TicketService,
        TicketTargetDraft,
    };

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
                    sender_is_bot: false,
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

    fn bot_reply(text: &str, message_id: &str, parent: &str) -> Event {
        let mut event = platform_event(text, message_id);
        if let EventOrigin::Platform(platform) = &mut event.origin {
            platform.envelope.sender = ActorRef::new("service_bot");
            platform.envelope.sender_platform_id = "900".to_string();
            platform.envelope.sender_name = Some("deploybot".to_string());
            platform.envelope.sender_is_bot = true;
            platform.envelope.bot = Some(BotRef {
                actor: ActorRef::new("service_bot"),
                platform_id: "900".to_string(),
                username: Some("deploybot".to_string()),
            });
            platform.envelope.reply_to = Some(crate::event::ReplyRef {
                message_id: parent.to_string(),
                sender: ActorRef::new("member_1"),
                sender_name: "member".to_string(),
                sender_platform_id: "1".to_string(),
                snippet: None,
            });
        }
        event
    }

    async fn conversation_with_thread(db: &Database) -> crate::ticket::Conversation {
        let root = platform_event("root", "42");
        db.record_ingested_event(&root, EventId(1), "chat:-100", false, false)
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
            "trig:1",
            11,
        )
        .unwrap();
        db.save_thread(&thread).await.unwrap();
        let root_ref = db
            .lookup_message_ref(&conversation.id, "42")
            .await
            .unwrap()
            .unwrap();
        db.save_message_ref(&root_ref.in_thread("thread:test"))
            .await
            .unwrap();
        conversation
    }

    fn ticket_with_policy(
        conversation: &crate::ticket::Conversation,
        policy: InputPolicy,
    ) -> Ticket {
        let mut draft = TicketDraft::new("t1", "work", TicketKind::Conversation, "chat:-100");
        draft.initial_thread_id = Some("thread:test".to_string());
        let mut ticket = TicketService::create(
            draft,
            Mandate {
                id: "m1".to_string(),
                ticket_id: "t1".to_string(),
                actor: "owner".to_string(),
                source: "telegram".to_string(),
                basis_trigger_id: Some("trig:1".to_string()),
                scope: "chat:-100".to_string(),
                strength: MandateStrength::Explicit,
                policy_version: "v1".to_string(),
                created_at: 10,
                expires_at: None,
            },
            TicketTargetDraft {
                id: "tt1".to_string(),
                conversation_id: conversation.id.clone(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap();
        ticket.subscriptions[0].input_policy = policy;
        ticket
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
    async fn an_ingested_reply_keeps_its_preview_and_trigger_id() {
        let db = Database::in_memory().await.unwrap();
        let mut event = platform_event("what does this do?", "43");
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("expected a platform event");
        };
        platform.envelope.reply_to = Some(crate::event::ReplyRef {
            message_id: "42".to_string(),
            sender: ActorRef::new("member_1"),
            sender_name: "member".to_string(),
            sender_platform_id: "1".to_string(),
            snippet: Some("the button the user pointed at".to_string()),
        });

        db.record_ingested_event(&event, EventId(8), "chat:-100", true, true)
            .await
            .unwrap()
            .unwrap();

        let trigger = db.load_trigger("trig:8").await.unwrap().unwrap();
        let replies = trigger.replies();
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].reference, "42");
        assert_eq!(
            replies[0].preview.as_deref(),
            Some("the button the user pointed at")
        );
        assert_eq!(replies[0].text_source.as_deref(), Some("reply_snippet"));

        let conversation = db
            .find_conversation("telegram", "bot", "-100")
            .await
            .unwrap()
            .unwrap();
        let reference = db
            .lookup_message_ref(&conversation.id, "43")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reference.trigger_id.as_deref(), Some("trig:8"));
    }

    #[tokio::test]
    async fn a_photo_trigger_keeps_its_media_handle() {
        let db = Database::in_memory().await.unwrap();
        let mut event = platform_event("", "42");
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("expected a platform event");
        };
        platform.parts = vec![Part::Photo {
            form: crate::event::MediaForm::Still,
            media: crate::event::Media {
                handle: crate::event::MediaHandle("file-id".to_string()),
                unique_id: crate::event::MediaHandle("unique-id".to_string()),
                uri: Some("media://inbound/abc".to_string()),
                mime: Some("image/jpeg".to_string()),
            },
            caption: None,
        }];

        db.record_ingested_event(&event, EventId(12), "chat:-100", true, true)
            .await
            .unwrap();

        let trigger = db.load_trigger("trig:12").await.unwrap().unwrap();
        assert_eq!(
            trigger.text.as_deref(),
            Some("[media: media://inbound/abc (image/jpeg) photo]"),
            "the trigger body keeps the handle read_media needs"
        );
    }
    #[tokio::test]
    async fn a_qq_message_ref_uses_the_quote_handle() {
        let db = Database::in_memory().await.unwrap();
        let mut event = platform_event("hello", "robot-1");
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("expected a platform event");
        };
        platform.target = DeliveryTarget::group(Channel::QQ, "bot", "group-1");
        platform.platform_ref = Some("REFIDX_1".to_string());

        db.record_ingested_event(&event, EventId(7), "chat:qq:group:bot:group-1", true, true)
            .await
            .unwrap();

        let conversation = db
            .find_conversation("qq", "bot", "group-1")
            .await
            .unwrap()
            .unwrap();
        assert!(
            db.lookup_message_ref(&conversation.id, "REFIDX_1")
                .await
                .unwrap()
                .is_some(),
            "QQ quotes name the msg_idx handle"
        );
        assert!(
            db.lookup_message_ref(&conversation.id, "robot-1")
                .await
                .unwrap()
                .is_none(),
            "the passive-reply id is not a quote handle"
        );
        let trigger = db.load_trigger("trig:7").await.unwrap().unwrap();
        assert_eq!(message_ref_ids(&trigger), vec!["REFIDX_1".to_string()]);
    }

    #[test]
    fn a_row_from_the_merged_burst_era_lists_every_message_it_swallowed() {
        let mut draft = TriggerDraft::new("trig:1", "c-1", "chat:1", "qq", TriggerKind::Work, 5);
        draft.meta = json!({
            "message_ids": ["m-a", "m-b", "m-c"],
            "platform_refs": ["REF-A", "REF-B"],
        });
        let trigger = Trigger::new(draft).unwrap();

        assert_eq!(
            message_ref_ids(&trigger),
            vec!["REF-A".to_string(), "REF-B".to_string(), "m-c".to_string(),],
            "each message keeps its own handle, and the quote handle wins"
        );
    }

    #[test]
    fn a_row_from_the_merged_burst_era_names_a_repeated_handle_once() {
        let mut draft = TriggerDraft::new("trig:1", "c-1", "chat:1", "qq", TriggerKind::Work, 5);
        draft.meta = json!({ "message_ids": ["m-a", "m-a"] });
        let trigger = Trigger::new(draft).unwrap();

        assert_eq!(message_ref_ids(&trigger), vec!["m-a".to_string()]);
    }

    #[tokio::test]
    async fn an_existing_conversation_refuses_a_different_scope() {
        let db = Database::in_memory().await.unwrap();
        let first = platform_event("hello", "42");
        db.record_ingested_event(&first, EventId(1), "chat:-100", true, true)
            .await
            .unwrap();
        let conversation = db
            .find_conversation("telegram", "bot", "-100")
            .await
            .unwrap()
            .unwrap();

        let second = platform_event("again", "43");
        let error = db
            .record_ingested_event(&second, EventId(2), "owner", true, true)
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(
            error,
            format!(
                "conversation {} is in scope chat:-100, but the event derived owner; refusing to mix scopes",
                conversation.id
            )
        );

        assert_eq!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .event_ids(),
            vec!["trig:1".to_string()]
        );
        assert!(db.load_trigger("trig:2").await.unwrap().is_none());
        assert!(
            db.pending_router_batch("owner", 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_telegram_human_message_is_not_mistaken_for_the_receiving_bot() {
        let db = Database::in_memory().await.unwrap();
        let mut event = platform_event("hello", "50");
        if let EventOrigin::Platform(platform) = &mut event.origin {
            platform.envelope.bot = Some(BotRef {
                actor: ActorRef::new("member_900"),
                platform_id: "900".to_string(),
                username: Some("weftic_bot".to_string()),
            });
        }

        let outcome = db
            .record_ingested_event(&event, EventId(50), "owner", true, true)
            .await
            .unwrap()
            .unwrap();

        let trigger = db.load_trigger("trig:50").await.unwrap().unwrap();
        assert!(trigger.human);
        assert_eq!(trigger.kind, TriggerKind::Work);
        assert!(outcome.needs_router());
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
    #[tokio::test]
    async fn a_service_message_with_a_service_subscription_becomes_work() {
        let db = Database::in_memory().await.unwrap();
        let conversation = conversation_with_thread(&db).await;
        db.save_ticket(&ticket_with_policy(&conversation, InputPolicy::Service))
            .await
            .unwrap();

        let event = bot_reply("deploy finished", "43", "42");
        let outcome = db
            .record_ingested_event(&event, EventId(2), "chat:-100", false, false)
            .await
            .unwrap()
            .unwrap();

        let trigger = db.load_trigger("trig:2").await.unwrap().unwrap();
        assert_eq!(trigger.kind, TriggerKind::Work);
        assert!(!trigger.human);
        assert_eq!(trigger.thread_id.as_deref(), Some("thread:test"));
        assert_eq!(outcome.thread_id.as_deref(), Some("thread:test"));
        assert!(
            outcome.needs_router(),
            "no live assignment, so the Ticket needs re-arming"
        );
        assert_eq!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .event_ids(),
            vec!["trig:2"]
        );

        let reference = db
            .lookup_message_ref(&conversation.id, "43")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reference.thread_id.as_deref(), Some("thread:test"));
        assert_eq!(reference.direction, MessageDirection::Inbound);
    }

    #[tokio::test]
    async fn a_service_message_without_a_service_subscription_stays_context() {
        let db = Database::in_memory().await.unwrap();
        let conversation = conversation_with_thread(&db).await;
        db.save_ticket(&ticket_with_policy(&conversation, InputPolicy::Human))
            .await
            .unwrap();

        let event = bot_reply("deploy finished", "43", "42");
        let outcome = db
            .record_ingested_event(&event, EventId(2), "chat:-100", false, false)
            .await
            .unwrap();

        assert!(outcome.is_none());
        let trigger = db.load_trigger("trig:2").await.unwrap().unwrap();
        assert_eq!(trigger.kind, TriggerKind::Observe);
        assert_eq!(trigger.thread_id.as_deref(), Some("thread:test"));
        assert!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .event_ids()
                .is_empty()
        );

        let reference = db
            .lookup_message_ref(&conversation.id, "43")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reference.thread_id.as_deref(), Some("thread:test"));
    }

    #[tokio::test]
    async fn an_ended_service_ticket_does_not_promote_a_service_message() {
        let db = Database::in_memory().await.unwrap();
        let conversation = conversation_with_thread(&db).await;
        let mut ticket = ticket_with_policy(&conversation, InputPolicy::Service);
        TicketService::end(
            &mut ticket,
            crate::ticket::TicketOutcome::Completed,
            None,
            30,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();

        let event = bot_reply("deploy finished", "43", "42");
        let outcome = db
            .record_ingested_event(&event, EventId(2), "chat:-100", false, false)
            .await
            .unwrap();

        assert!(outcome.is_none());
        let trigger = db.load_trigger("trig:2").await.unwrap().unwrap();
        assert_eq!(trigger.kind, TriggerKind::Observe);
    }

    #[tokio::test]
    async fn a_burst_routes_every_message_on_its_own() {
        use crate::database::events::AppendOutcome;

        let db = Database::in_memory().await.unwrap();
        let _conversation = conversation_with_thread(&db).await;

        let mut reply = platform_event("which workflow?", "43");
        if let EventOrigin::Platform(platform) = &mut reply.origin {
            platform.envelope.reply_to = Some(crate::event::ReplyRef {
                message_id: "42".to_string(),
                sender: ActorRef::new("member_1"),
                sender_name: "member".to_string(),
                sender_platform_id: "1".to_string(),
                snippet: None,
            });
        }
        let plain = platform_event("also this", "44");
        let reply_id = match db.append_event(&reply).await.unwrap() {
            AppendOutcome::Appended(id) | AppendOutcome::Duplicate(id) => id,
        };
        let plain_id = match db.append_event(&plain).await.unwrap() {
            AppendOutcome::Appended(id) | AppendOutcome::Duplicate(id) => id,
        };
        let settings = crate::database::bursts::BurstSettings {
            text_settle_ms: 1,
            text_hard_cap_ms: 10,
            ..crate::database::bursts::BurstSettings::default()
        };
        let burst = match db
            .append_to_burst(&reply, reply_id, "chat:-100", true, &settings, 1_000)
            .await
            .unwrap()
        {
            crate::database::bursts::BurstAppend::Buffered { burst_id } => burst_id,
            crate::database::bursts::BurstAppend::NotBurstable => panic!("reply should burst"),
        };
        db.append_to_burst(&plain, plain_id, "chat:-100", false, &settings, 1_001)
            .await
            .unwrap();

        db.record_ingested_burst(&burst, 1_002).await.unwrap();

        let reply_trigger = db
            .load_trigger(&format!("trig:{}", reply_id.0))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply_trigger.text.as_deref(), Some("which workflow?"));
        assert_eq!(
            reply_trigger.thread_id.as_deref(),
            Some("thread:test"),
            "each message keeps the anchor it was written against"
        );
        assert_eq!(reply_trigger.reply_to.as_deref(), Some("42"));

        let plain_trigger = db
            .load_trigger(&format!("trig:{}", plain_id.0))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(plain_trigger.text.as_deref(), Some("also this"));
        assert!(plain_trigger.thread_id.is_none());
        assert!(plain_trigger.reply_to.is_none());
        assert!(
            plain_trigger.meta.get("burst_size").is_none(),
            "a window member is not a merged block"
        );

        let mut pending = db
            .pending_router_batch("chat:-100", 10)
            .await
            .unwrap()
            .event_ids();
        pending.sort();
        let mut expected = vec![
            format!("trig:{}", reply_id.0),
            format!("trig:{}", plain_id.0),
        ];
        expected.sort();
        assert_eq!(
            pending, expected,
            "one window still reaches the Router as one batch"
        );
    }

    #[tokio::test]
    async fn staging_a_window_member_keeps_it_off_the_router_queue() {
        let db = Database::in_memory().await.unwrap();

        let staged = db
            .stage_ingested_event(
                &platform_event("hello", "42"),
                EventId(5),
                "chat:-100",
                true,
                true,
            )
            .await
            .unwrap();
        assert!(
            staged.is_some(),
            "a routed message stages a Fast Path outcome"
        );
        assert_eq!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .event_ids(),
            Vec::<String>::new(),
            "staging must not expose half a window to a Router sweep"
        );

        db.record_ingested_event(
            &platform_event("second", "43"),
            EventId(6),
            "chat:-100",
            true,
            true,
        )
        .await
        .unwrap();
        assert_eq!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .event_ids(),
            vec!["trig:6".to_string()],
            "the single-event call still hands its trigger to the Router"
        );
    }
}
