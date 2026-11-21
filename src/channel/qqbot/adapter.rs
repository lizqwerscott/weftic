//! Normalizing QQ dispatches into domain events.
//!
//! Only the two message dispatches this channel subscribes to are modeled:
//! `C2C_MESSAGE_CREATE` (a direct chat) and `GROUP_AT_MESSAGE_CREATE`
//! (a group message that mentions the bot). Everything else — interactions,
//! friend and group lifecycle — is ignored until a feature needs it.

use serde_json::Value;

use crate::channel::adapter::{AdapterError, ChannelAdapter, RawUpdate};
use crate::channel::{Channel, DeliveryTarget};
use crate::event::{
    DedupKey, Delivery, Envelope, Event, EventOrigin, Mention, Part, PlatformEvent, PlatformKind,
    Timestamp,
};
use crate::identity::member_ref;

const C2C_MESSAGE_CREATE: &str = "C2C_MESSAGE_CREATE";
const GROUP_AT_MESSAGE_CREATE: &str = "GROUP_AT_MESSAGE_CREATE";

pub struct QqbotAdapter {
    account_id: String,
}

impl QqbotAdapter {
    pub fn new(account_id: impl Into<String>) -> Self {
        Self {
            account_id: account_id.into(),
        }
    }
}

impl ChannelAdapter for QqbotAdapter {
    fn normalize(&self, raw: &RawUpdate) -> Result<Vec<Event>, AdapterError> {
        let kind = raw
            .payload
            .get("t")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::MissingField {
                field: "t".to_string(),
            })?;

        let data = raw
            .payload
            .get("d")
            .ok_or_else(|| AdapterError::MissingField {
                field: "d".to_string(),
            })?;

        let event = match kind {
            C2C_MESSAGE_CREATE => Some(self.direct(data)?),
            GROUP_AT_MESSAGE_CREATE => Some(self.group(data)?),
            _ => None,
        };

        Ok(event.into_iter().collect())
    }
}

impl QqbotAdapter {
    fn direct(&self, data: &Value) -> Result<Event, AdapterError> {
        let openid = field(data, "author.user_openid")?;
        let target = DeliveryTarget::direct(Channel::QQ, &self.account_id, openid);

        self.event(data, target, openid, Vec::new())
    }

    fn group(&self, data: &Value) -> Result<Event, AdapterError> {
        let group_openid = field(data, "group_openid")?;
        let member_openid = field(data, "author.member_openid")?;
        let target = DeliveryTarget::group(Channel::QQ, &self.account_id, group_openid);

        // The dispatch only exists because the bot was mentioned, and QQ does
        // not put the mention in the content: synthesize it so the access gate
        // and the prompt both see a real mention of the bot.
        let mention = Mention {
            actor: None,
            platform_id: None,
            username: None,
            name: "bot".to_string(),
            is_bot: true,
            is_self: true,
        };

        self.event(data, target, member_openid, vec![mention])
    }

    fn event(
        &self,
        data: &Value,
        target: DeliveryTarget,
        sender_platform_id: &str,
        mentions: Vec<Mention>,
    ) -> Result<Event, AdapterError> {
        let message_id = field(data, "id")?;
        let content = field(data, "content")?;
        let sender = member_ref(Channel::QQ, &self.account_id, sender_platform_id);

        Ok(Event {
            delivery: Delivery::Durable,
            origin: EventOrigin::Platform(Box::new(PlatformEvent {
                kind: PlatformKind::Message,
                target,
                envelope: Envelope {
                    sender,
                    sender_platform_id: sender_platform_id.to_string(),
                    sender_name: None,
                    bot: None,
                    date: timestamp(data),
                    edit_date: None,
                    reply_to: None,
                    external_reply: None,
                    quote: None,
                    forward: None,
                    mentions,
                    reply_markup: None,
                },
                parts: vec![Part::Text {
                    text: content.to_string(),
                    entities: Vec::new(),
                }],
                message_id: Some(message_id.to_string()),
                thread: None,
                dedup: Some(DedupKey {
                    platform: Channel::QQ,
                    platform_event_id: message_id.to_string(),
                }),
                raw: None,
            })),
        })
    }
}

/// Read a dotted path out of the dispatch body as a string.
fn field<'a>(data: &'a Value, path: &str) -> Result<&'a str, AdapterError> {
    data.pointer(&format!("/{}", path.replace('.', "/")))
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::MissingField {
            field: format!("d.{path}"),
        })
}

/// QQ sends an RFC 3339 string; fall back to the local clock rather than
/// dropping the message over a cosmetic field.
fn timestamp(data: &Value) -> Timestamp {
    data.get("timestamp")
        .and_then(Value::as_str)
        .and_then(|value| {
            time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).ok()
        })
        .map(|parsed| Timestamp::from_millis((parsed.unix_timestamp_nanos() / 1_000_000) as i64))
        .unwrap_or_else(Timestamp::now)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn raw(kind: &str, data: Value) -> RawUpdate {
        RawUpdate::new(Channel::QQ, json!({"op": 0, "t": kind, "d": data}))
    }

    fn adapter() -> QqbotAdapter {
        QqbotAdapter::new("default")
    }

    fn direct_payload() -> Value {
        json!({
            "id": "msg-1",
            "content": "hi",
            "timestamp": "2026-01-02T03:04:05Z",
            "author": {"user_openid": "user-1"},
        })
    }

    fn group_payload() -> Value {
        json!({
            "id": "msg-2",
            "content": "hi all",
            "timestamp": "2026-01-02T03:04:05Z",
            "group_openid": "group-1",
            "author": {"member_openid": "member-1"},
        })
    }

    #[test]
    fn a_c2c_message_becomes_a_direct_event() {
        let events = adapter()
            .normalize(&raw(C2C_MESSAGE_CREATE, direct_payload()))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            platform.target,
            DeliveryTarget::direct(Channel::QQ, "default", "user-1")
        );
        assert_eq!(platform.envelope.sender_platform_id, "user-1");
        assert_eq!(platform.message_id.as_deref(), Some("msg-1"));
        assert_eq!(
            platform.dedup,
            Some(DedupKey {
                platform: Channel::QQ,
                platform_event_id: "msg-1".to_string()
            })
        );
        assert_eq!(
            platform.parts,
            vec![Part::Text {
                text: "hi".to_string(),
                entities: vec![]
            }]
        );
        assert!(platform.envelope.mentions.is_empty());
        assert_eq!(
            platform.envelope.date,
            Timestamp::from_millis(1_767_323_045_000)
        );
    }

    #[test]
    fn a_group_message_targets_the_group_and_synthesizes_a_self_mention() {
        let events = adapter()
            .normalize(&raw(GROUP_AT_MESSAGE_CREATE, group_payload()))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert_eq!(
            platform.target,
            DeliveryTarget::group(Channel::QQ, "default", "group-1")
        );
        assert_eq!(platform.envelope.sender_platform_id, "member-1");
        assert_eq!(
            platform.envelope.sender,
            member_ref(Channel::QQ, "default", "member-1")
        );
        assert_eq!(platform.envelope.mentions.len(), 1);
        assert!(platform.envelope.mentions[0].is_self);
    }

    #[test]
    fn an_unrelated_dispatch_produces_no_events() {
        let events = adapter().normalize(&raw("FRIEND_ADD", json!({}))).unwrap();

        assert!(events.is_empty());
    }

    #[test]
    fn a_missing_type_is_reported() {
        let error = adapter()
            .normalize(&RawUpdate::new(Channel::QQ, json!({"d": {}})))
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "platform update is missing required field `t`"
        );
    }

    #[test]
    fn a_missing_openid_is_reported() {
        let error = adapter()
            .normalize(&raw(
                C2C_MESSAGE_CREATE,
                json!({"id": "msg-1", "content": "hi", "author": {}}),
            ))
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "platform update is missing required field `d.author.user_openid`"
        );
    }

    #[test]
    fn a_bad_timestamp_falls_back_to_now() {
        let soon = Timestamp::now().as_millis();
        let events = adapter()
            .normalize(&raw(
                C2C_MESSAGE_CREATE,
                json!({
                    "id": "msg-1",
                    "content": "hi",
                    "timestamp": "not a date",
                    "author": {"user_openid": "user-1"},
                }),
            ))
            .unwrap();
        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };

        assert!(platform.envelope.date.as_millis() >= soon);
    }
}
