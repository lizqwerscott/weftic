//! The quote ledger: which stored message a platform reference handle names.
//!
//! QQ inlines a quoted message's content only for a text quote; an image, a
//! file or an older message arrives as a bare `ref_msg_idx`. The ledger maps
//! `(channel, account, chat, ref)` back to the message that carried it, so the
//! projection can still show what is being answered — and so a message the bot
//! sent itself can be quoted once its handle is known.

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use crate::channel::DeliveryTarget;
use crate::database::Database;
use crate::event::{ActorRef, Event, EventId, EventOrigin, ReplyRef};

/// A reference older than this is not worth keeping: QQ's passive reply window
/// is minutes, and a week covers every realistic quote.
const QUOTE_TTL_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// How much of the quoted message the ledger remembers.
const QUOTE_TEXT_MAX_CHARS: usize = 200;

/// One row of the ledger, as the resolver needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredQuote {
    /// The stored event the handle names, when the message came through the
    /// gateway; `None` for a message this bot sent itself.
    pub event_id: Option<EventId>,
    pub sender: String,
    pub sender_platform_id: String,
    pub sender_name: String,
    pub text: String,
}

/// Who wrote the quoted message, as the ledger remembers it.
#[derive(Debug, Clone, Copy)]
struct QuoteAuthor<'a> {
    sender: &'a str,
    platform_id: &'a str,
    name: &'a str,
}

impl QuoteAuthor<'_> {
    /// A message this gateway sent itself.
    fn unknown() -> Self {
        Self {
            sender: "",
            platform_id: "",
            name: "",
        }
    }
}

/// The `(channel, account, chat_type, chat_id)` a handle is only meaningful
/// inside: QQ reuses the same `REFIDX_*` space per chat.
fn quote_key(target: &DeliveryTarget) -> (String, String, String, String) {
    (
        target.channel().to_string(),
        target.account_id().to_string(),
        target.chat_type().to_string(),
        target.target_id().to_string(),
    )
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or_default()
}

fn truncate_chars(text: &str, max: usize) -> String {
    let mut chars = text.chars();
    let head: String = chars.by_ref().take(max).collect();
    if chars.next().is_some() {
        format!("{head}…")
    } else {
        head
    }
}

impl Database {
    pub(crate) async fn init_quote_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS quotes (
                     channel            TEXT NOT NULL,
                     account            TEXT NOT NULL,
                     chat_type          TEXT NOT NULL,
                     chat_id            TEXT NOT NULL,
                     ref_key            TEXT NOT NULL,
                     event_id           INTEGER,
                     sender             TEXT NOT NULL,
                     sender_platform_id TEXT NOT NULL,
                     sender_name        TEXT NOT NULL,
                     text               TEXT NOT NULL,
                     created_at         INTEGER NOT NULL,
                     PRIMARY KEY (channel, account, chat_type, chat_id, ref_key)
                 );",
            )?;
            Ok(())
        })
        .await
    }

    /// Remember which message a platform reference handle names. Called for
    /// every inbound message that carries a handle, so a later quote of it can
    /// be resolved.
    pub async fn record_quote(&self, event_id: EventId, event: &Event) -> Result<()> {
        let EventOrigin::Platform(platform) = &event.origin else {
            return Ok(());
        };
        let Some(ref_key) = platform.platform_ref.as_deref() else {
            return Ok(());
        };

        let text = truncate_chars(&event.plain_text(), QUOTE_TEXT_MAX_CHARS);
        self.insert_quote(
            &platform.target,
            ref_key,
            Some(event_id),
            QuoteAuthor {
                sender: platform.envelope.sender.as_str(),
                platform_id: &platform.envelope.sender_platform_id,
                name: platform.envelope.sender_name.as_deref().unwrap_or_default(),
            },
            &text,
        )
        .await
    }

    /// Remember a message this gateway sent, so a reply to it can still be
    /// shown with its text once the platform names it by handle.
    pub async fn record_sent_quote(
        &self,
        target: &DeliveryTarget,
        ref_key: &str,
        text: &str,
    ) -> Result<()> {
        self.insert_quote(
            target,
            ref_key,
            None,
            QuoteAuthor::unknown(),
            &truncate_chars(text, QUOTE_TEXT_MAX_CHARS),
        )
        .await
    }

    /// Look one handle up inside its chat, or `None` when it was never seen.
    pub async fn quote_at(
        &self,
        target: &DeliveryTarget,
        ref_key: &str,
    ) -> Result<Option<StoredQuote>> {
        let (channel, account, chat_type, chat_id) = quote_key(target);
        let ref_key = ref_key.to_string();

        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT event_id, sender, sender_platform_id, sender_name, text
                   FROM quotes
                  WHERE channel = ?1 AND account = ?2 AND chat_type = ?3
                    AND chat_id = ?4 AND ref_key = ?5",
                    params![channel, account, chat_type, chat_id, ref_key],
                    |row| {
                        Ok(StoredQuote {
                            event_id: row.get::<_, Option<i64>>(0)?.map(|id| EventId(id as u64)),
                            sender: row.get(1)?,
                            sender_platform_id: row.get(2)?,
                            sender_name: row.get(3)?,
                            text: row.get(4)?,
                        })
                    },
                )
                .optional()?)
        })
        .await
    }

    /// Fill the reply of a message whose platform named a quote without
    /// inlining it (or inlined the content but not the author, which QQ does).
    /// A miss leaves the event as it arrived.
    pub async fn resolve_quote(&self, event: &mut Event) -> Result<()> {
        let EventOrigin::Platform(platform) = &mut event.origin else {
            return Ok(());
        };
        let Some(ref_key) = platform.quote_ref.clone() else {
            return Ok(());
        };
        let known_author = platform
            .envelope
            .reply_to
            .as_ref()
            .is_some_and(|reply| !reply.is_anonymous());
        if known_author {
            return Ok(());
        }

        let Some(quote) = self.quote_at(&platform.target, &ref_key).await? else {
            return Ok(());
        };

        // An inlined snippet wins over the ledger's copy: it is the platform's
        // own rendering, including its media placeholders.
        let snippet = platform
            .envelope
            .reply_to
            .as_ref()
            .and_then(|reply| reply.snippet.clone())
            .or_else(|| (!quote.text.is_empty()).then(|| quote.text.clone()));

        platform.envelope.reply_to = Some(ReplyRef {
            message_id: ref_key,
            sender: ActorRef::new(quote.sender),
            sender_name: quote.sender_name,
            sender_platform_id: quote.sender_platform_id,
            snippet,
        });
        Ok(())
    }

    async fn insert_quote(
        &self,
        target: &DeliveryTarget,
        ref_key: &str,
        event_id: Option<EventId>,
        author: QuoteAuthor<'_>,
        text: &str,
    ) -> Result<()> {
        let (channel, account, chat_type, chat_id) = quote_key(target);
        let ref_key = ref_key.to_string();
        let sender = author.sender.to_string();
        let sender_platform_id = author.platform_id.to_string();
        let sender_name = author.name.to_string();
        let text = text.to_string();
        let now = now_millis();

        self.write(move |conn| {
            // The ledger only serves recent quotes; pruning here keeps it from
            // growing without a scheduler.
            conn.execute(
                "DELETE FROM quotes WHERE created_at < ?1",
                params![now - QUOTE_TTL_MS],
            )?;
            conn.execute(
                "INSERT OR REPLACE INTO quotes
                     (channel, account, chat_type, chat_id, ref_key, event_id,
                      sender, sender_platform_id, sender_name, text, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                params![
                    channel,
                    account,
                    chat_type,
                    chat_id,
                    ref_key,
                    event_id.map(|id| id.0 as i64),
                    sender,
                    sender_platform_id,
                    sender_name,
                    text,
                    now
                ],
            )?;
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::Channel;
    use crate::database::events::AppendOutcome;
    use crate::event::{Delivery, Envelope, Part, PlatformEvent, PlatformKind, Timestamp};

    fn event(chat: &str, sender_id: &str, sender_name: Option<&str>, text: &str) -> Event {
        Event {
            delivery: Delivery::Durable,
            origin: EventOrigin::Platform(Box::new(PlatformEvent {
                kind: PlatformKind::Message,
                target: DeliveryTarget::direct(Channel::QQ, "default", chat),
                envelope: Envelope {
                    sender: crate::identity::member_ref(Channel::QQ, "default", sender_id),
                    sender_platform_id: sender_id.to_string(),
                    sender_name: sender_name.map(str::to_string),
                    sender_is_bot: false,
                    bot: None,
                    date: Timestamp::now(),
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
                message_id: Some(format!("msg-{sender_id}")),
                platform_ref: None,
                quote_ref: None,
                thread: None,
                dedup: None,
                raw: None,
            })),
        }
    }

    fn with_refs(mut event: Event, platform_ref: Option<&str>, quote_ref: Option<&str>) -> Event {
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("expected a platform event");
        };
        platform.platform_ref = platform_ref.map(str::to_string);
        platform.quote_ref = quote_ref.map(str::to_string);
        event
    }

    async fn stored(db: &Database, event: &Event) -> EventId {
        match db.append_event(event).await.unwrap() {
            AppendOutcome::Appended(id) => id,
            other => panic!("expected a fresh event, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_named_quote_is_filled_from_the_ledger() {
        let db = Database::in_memory().await.unwrap();
        let quoted = with_refs(
            event("chat-1", "member-1", Some("小明"), "原始内容"),
            Some("REFIDX_quoted=="),
            None,
        );
        let id = stored(&db, &quoted).await;
        db.record_quote(id, &quoted).await.unwrap();

        let mut answering = with_refs(
            event("chat-1", "member-2", Some("小红"), "回答"),
            None,
            Some("REFIDX_quoted=="),
        );
        db.resolve_quote(&mut answering).await.unwrap();

        let EventOrigin::Platform(platform) = &answering.origin else {
            panic!("expected a platform event");
        };
        let reply = platform.envelope.reply_to.as_ref().expect("a reply");
        assert_eq!(reply.snippet.as_deref(), Some("原始内容"));
        assert_eq!(reply.sender_platform_id, "member-1");
        assert_eq!(reply.sender_name, "小明");
        assert!(!reply.is_anonymous());
    }

    #[tokio::test]
    async fn an_inlined_quote_keeps_its_snippet_and_gains_the_author() {
        let db = Database::in_memory().await.unwrap();
        let quoted = with_refs(
            event("chat-1", "member-1", Some("小明"), "完整原文"),
            Some("REFIDX_quoted=="),
            None,
        );
        let id = stored(&db, &quoted).await;
        db.record_quote(id, &quoted).await.unwrap();

        let mut answering = with_refs(
            event("chat-1", "member-2", Some("小红"), "回答"),
            None,
            Some("REFIDX_quoted=="),
        );
        let EventOrigin::Platform(platform) = &mut answering.origin else {
            panic!("expected a platform event");
        };
        platform.envelope.reply_to = Some(ReplyRef {
            message_id: "REFIDX_quoted==".to_string(),
            sender: ActorRef::new(String::new()),
            sender_name: String::new(),
            sender_platform_id: String::new(),
            snippet: Some("内联的一段".to_string()),
        });

        db.resolve_quote(&mut answering).await.unwrap();

        let EventOrigin::Platform(platform) = &answering.origin else {
            panic!("expected a platform event");
        };
        let reply = platform.envelope.reply_to.as_ref().expect("a reply");
        assert_eq!(reply.snippet.as_deref(), Some("内联的一段"));
        assert_eq!(reply.sender_name, "小明");
        assert!(!reply.is_anonymous());
    }

    #[tokio::test]
    async fn an_unknown_handle_leaves_the_reply_alone() {
        let db = Database::in_memory().await.unwrap();
        let mut answering = with_refs(
            event("chat-1", "member-2", None, "回答"),
            None,
            Some("REFIDX_missing=="),
        );

        db.resolve_quote(&mut answering).await.unwrap();

        let EventOrigin::Platform(platform) = &answering.origin else {
            panic!("expected a platform event");
        };
        assert!(platform.envelope.reply_to.is_none());
    }

    #[tokio::test]
    async fn a_handle_from_another_chat_does_not_resolve() {
        let db = Database::in_memory().await.unwrap();
        let quoted = with_refs(
            event("chat-1", "member-1", None, "原始内容"),
            Some("REFIDX_quoted=="),
            None,
        );
        let id = stored(&db, &quoted).await;
        db.record_quote(id, &quoted).await.unwrap();

        let mut answering = with_refs(
            event("chat-2", "member-2", None, "回答"),
            None,
            Some("REFIDX_quoted=="),
        );
        db.resolve_quote(&mut answering).await.unwrap();

        let EventOrigin::Platform(platform) = &answering.origin else {
            panic!("expected a platform event");
        };
        assert!(platform.envelope.reply_to.is_none());
    }

    #[tokio::test]
    async fn the_ledger_prunes_entries_past_their_ttl() {
        let db = Database::in_memory().await.unwrap();
        db.write(|conn| {
            conn.execute(
                "INSERT INTO quotes
                     (channel, account, chat_type, chat_id, ref_key, event_id,
                      sender, sender_platform_id, sender_name, text, created_at)
                 VALUES ('qq', 'default', 'direct', 'chat-1', 'REFIDX_old==', NULL,
                         '', '', '', '旧内容', 0)",
                [],
            )?;
            Ok(())
        })
        .await
        .unwrap();

        let quoted = with_refs(
            event("chat-1", "member-1", None, "新内容"),
            Some("REFIDX_new=="),
            None,
        );
        let id = stored(&db, &quoted).await;
        db.record_quote(id, &quoted).await.unwrap();

        let target = DeliveryTarget::direct(Channel::QQ, "default", "chat-1");
        assert!(
            db.quote_at(&target, "REFIDX_old==")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            db.quote_at(&target, "REFIDX_new==")
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn a_sent_message_can_be_quoted_back() {
        let db = Database::in_memory().await.unwrap();
        let target = DeliveryTarget::direct(Channel::QQ, "default", "chat-1");

        db.record_sent_quote(&target, "REFIDX_sent==", "机器人说的话")
            .await
            .unwrap();

        let quote = db
            .quote_at(&target, "REFIDX_sent==")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(quote.text, "机器人说的话");
        assert_eq!(quote.event_id, None);
    }
}
