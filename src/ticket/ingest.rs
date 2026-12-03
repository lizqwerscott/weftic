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
        let mut reference = message_ref_for(platform, event_id, &conversation.id)?;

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
        // Fast Path could not settle this trigger; make it durable for the
        // Router instead of relying on the in-memory call site to retry.
        if matches!(outcome.path, RoutePath::SlowPath(_)) {
            self.enqueue_router_event(&conversation.scope, &trigger.id, trigger.at)
                .await?;
            crate::ticket::wake::wake_router();
        }
        Ok(Some(outcome))
    }

    /// Flush one sealed burst into a single Trigger and route it once.
    ///
    /// The burst is a transport grouping: the Trigger it produces is the normal
    /// unit the rest of the runtime sees. All message refs are written in the
    /// same transaction so a later reply can resolve any member of the burst.
    pub async fn record_ingested_burst(&self, burst_id: &str, now: i64) -> Result<()> {
        let Some(burst) = self.load_burst(burst_id).await? else {
            return Ok(());
        };
        if burst.flushed_at.is_some() {
            return Ok(());
        }
        let events = self.burst_events(burst_id).await?;
        if events.is_empty() {
            self.mark_burst_flushed(burst_id, now).await?;
            return Ok(());
        }

        let mut loaded = Vec::new();
        for row in &events {
            if let Some(stored) = self.get_event(row.event_id).await? {
                loaded.push((stored.event, row.clone()));
            }
        }
        if loaded.is_empty() {
            self.mark_burst_flushed(burst_id, now).await?;
            return Ok(());
        }

        let (first_event, first_row) = &loaded[0];
        let EventOrigin::Platform(first_platform) = &first_event.origin else {
            self.mark_burst_flushed(burst_id, now).await?;
            return Ok(());
        };
        let mut conversation = conversation_for(first_platform, &burst.scope)?;
        if let Some(existing) = self
            .find_conversation(
                &conversation.source,
                &conversation.account,
                &conversation.external_id,
            )
            .await?
        {
            conversation = existing;
        }

        let mut resolved_threads = Vec::new();
        let mut references = Vec::new();
        let mut texts = Vec::new();
        let mut message_ids = Vec::new();
        let mut platform_refs = Vec::new();
        let mut event_ids = Vec::new();
        let mut any_addressed = false;
        let last_at = loaded
            .last()
            .map(|(_, row)| row.at)
            .unwrap_or(burst.last_at);

        for (event, row) in &loaded {
            let EventOrigin::Platform(platform) = &event.origin else {
                continue;
            };
            let temporary = trigger_for(
                platform,
                row.event_id,
                &conversation.id,
                &conversation.scope,
                row.addressed,
                true,
            )?;
            let resolution = self.resolve_thread(&temporary).await?;
            resolved_threads.push(resolution.thread_id().map(str::to_string));
            let reference =
                message_ref_for(platform, row.event_id, &conversation.id)?.map(|reference| {
                    match resolution.thread_id() {
                        Some(thread_id) => reference.in_thread(thread_id),
                        None => reference,
                    }
                });
            references.push(reference);
            texts.push(crate::projection::event_text(event));
            message_ids.push(platform.message_id.clone());
            platform_refs.push(platform.platform_ref.clone());
            event_ids.push(row.event_id.0);
            any_addressed |= row.addressed;
        }

        let common_thread = match resolved_threads.first() {
            Some(Some(thread))
                if resolved_threads
                    .iter()
                    .all(|item| item.as_deref() == Some(thread.as_str())) =>
            {
                Some(thread.clone())
            }
            _ => None,
        };

        let mut trigger = trigger_for(
            first_platform,
            first_row.event_id,
            &conversation.id,
            &conversation.scope,
            any_addressed,
            true,
        )?;
        trigger.at = last_at;
        trigger.text = Some(texts.join("\n")).filter(|text| !text.is_empty());
        trigger.meta = json!({
            "event_id": event_ids.first().copied(),
            "event_ids": event_ids,
            "burst_id": burst.id,
            "message_ids": message_ids,
            "platform_refs": platform_refs,
            "channel": first_platform.target.channel().to_string(),
            "chat_type": first_platform.target.chat_type().to_string(),
            "burst_span_ms": last_at.saturating_sub(first_row.at),
            "burst_size": loaded.len(),
        });
        if let Some(thread_id) = &common_thread {
            trigger.resolve_to(thread_id)?;
        } else {
            // A burst is Fast-Path eligible only when every member resolves to
            // the same Thread. Leaving the first event's reply/quote on the
            // aggregate would let route_trigger resolve the whole burst from
            // that one anchor, so drop them and let the Router decide.
            trigger.reply_to = None;
            trigger.quote_of = None;
            trigger.source_thread_id = None;
        }

        let refs: Vec<MessageRef> = references.into_iter().flatten().collect();
        self.save_ingested_with_refs(&conversation, &trigger, &refs)
            .await?;
        if let Err(error) = self.expedite_outbound(&conversation.id, trigger.at).await {
            warn!(
                target: "ticket_ingest",
                "could not expedite queued deliveries for {} after burst {}: {error:#}",
                conversation.id,
                burst.id
            );
        }

        let outcome = self.route_trigger(&trigger.id, trigger.at).await?;
        if let Some(thread_id) = outcome.thread_id.as_deref() {
            for reference in &refs {
                if reference.thread_id.is_none() {
                    let reference = reference.clone().in_thread(thread_id);
                    self.save_message_ref(&reference).await?;
                }
            }
        }
        if matches!(outcome.path, RoutePath::SlowPath(_)) {
            self.enqueue_router_event(&conversation.scope, &trigger.id, trigger.at)
                .await?;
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
/// A burst merges several platform messages into one Trigger, so this is a
/// list rather than an id: every message the burst swallowed has to move, or
/// quoting anything but the last one resolves to nothing and the reply falls
/// back to the Router.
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
    async fn a_photo_trigger_keeps_its_media_handle() {
        let db = Database::in_memory().await.unwrap();
        let mut event = platform_event("", "42");
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("expected a platform event");
        };
        platform.parts = vec![Part::Photo {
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
    fn a_burst_lists_every_message_it_swallowed() {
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
    fn a_burst_names_a_repeated_handle_once() {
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
    async fn a_burst_without_one_common_thread_goes_to_the_router() {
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

        let trigger = db
            .load_trigger(&format!("trig:{}", reply_id.0))
            .await
            .unwrap()
            .unwrap();
        assert!(trigger.thread_id.is_none());
        assert!(trigger.reply_to.is_none());
        assert!(trigger.quote_of.is_none());
        assert!(trigger.source_thread_id.is_none());
        assert_eq!(trigger.meta["burst_size"], 2);
        assert_eq!(
            trigger.meta["burst_span_ms"], 1,
            "the span is measured on the burst rows, not on the event time"
        );
        assert_eq!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .event_ids(),
            vec![format!("trig:{}", reply_id.0)]
        );
    }
}
