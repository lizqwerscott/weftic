//! The chat ledger: which chats the gateway has seen, and who spoke in them.
//!
//! A `chat` is the conversation container (a group, a DM, the webui), not a
//! thread: one group has one chat and many threads. Scope, admission and
//! membership are all chat-level facts, so they need a row that outlives any
//! single thread.

use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use crate::database::Database;
use crate::event::{ActorRef, Timestamp};
use crate::thread::{ChatDescriptor, ChatId};

/// One row of the chat list, with its member count and (later) its scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatRow {
    pub id: String,
    pub channel: String,
    pub chat_type: String,
    pub account_id: String,
    pub platform_id: String,
    pub title: Option<String>,
    pub first_seen: i64,
    pub last_seen: i64,
    pub members: i64,
}

/// One member of a chat, as last observed there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberRow {
    pub member_ref: String,
    pub alias: Option<String>,
    pub display_name: Option<String>,
    pub first_seen: i64,
    pub last_seen: i64,
    pub messages: i64,
}

impl Database {
    pub(crate) async fn init_chat_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS chats (
                     id          TEXT PRIMARY KEY,
                     channel     TEXT NOT NULL,
                     chat_type   TEXT NOT NULL,
                     account_id  TEXT NOT NULL,
                     platform_id TEXT NOT NULL,
                     title       TEXT,
                     first_seen  INTEGER NOT NULL,
                     last_seen   INTEGER NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS chats_last_seen ON chats(last_seen DESC);
                 CREATE TABLE IF NOT EXISTS memberships (
                     chat_id    TEXT NOT NULL,
                     member_ref TEXT NOT NULL,
                     alias      TEXT,
                     first_seen INTEGER NOT NULL,
                     last_seen  INTEGER NOT NULL,
                     messages   INTEGER NOT NULL DEFAULT 0,
                     PRIMARY KEY (chat_id, member_ref)
                 );
                 CREATE INDEX IF NOT EXISTS memberships_member ON memberships(member_ref);",
            )?;

            Ok(())
        })
        .await
    }

    /// Record that a message arrived in this chat: insert on first sight, then
    /// bump `last_seen`. Cheap enough to run on every appended event.
    pub async fn observe_chat(&self, chat: &ChatDescriptor) -> Result<()> {
        let id = chat.id.as_str().to_string();
        let channel = chat.channel.to_string();
        let chat_type = chat.chat_type.to_string();
        let account_id = chat.account_id.clone();
        let platform_id = chat.platform_id.clone();
        let now = Timestamp::now().as_millis();

        self.write(move |conn| {
            conn.execute(
                "INSERT INTO chats
                     (id, channel, chat_type, account_id, platform_id, first_seen, last_seen)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)
                 ON CONFLICT(id) DO UPDATE SET last_seen = excluded.last_seen",
                params![id, channel, chat_type, account_id, platform_id, now],
            )?;

            Ok(())
        })
        .await
    }

    /// Record that `member` spoke in `chat`, remembering the alias they used.
    pub async fn observe_membership(
        &self,
        chat: &ChatId,
        member: &ActorRef,
        alias: Option<&str>,
    ) -> Result<()> {
        let chat_id = chat.as_str().to_string();
        let member_ref = member.as_str().to_string();
        let alias = alias.map(str::to_string);
        let now = Timestamp::now().as_millis();

        self.write(move |conn| {
            conn.execute(
                "INSERT INTO memberships
                     (chat_id, member_ref, alias, first_seen, last_seen, messages)
                 VALUES (?1, ?2, ?3, ?4, ?4, 1)
                 ON CONFLICT(chat_id, member_ref) DO UPDATE SET
                     alias     = COALESCE(excluded.alias, memberships.alias),
                     last_seen = excluded.last_seen,
                     messages  = memberships.messages + 1",
                params![chat_id, member_ref, alias, now],
            )?;

            Ok(())
        })
        .await
    }

    /// Every chat, newest activity first, with its member count.
    pub async fn list_chats(&self, limit: usize) -> Result<Vec<ChatRow>> {
        let limit = limit as i64;

        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT c.id, c.channel, c.chat_type, c.account_id, c.platform_id,
                        c.title, c.first_seen, c.last_seen,
                        (SELECT COUNT(*) FROM memberships m WHERE m.chat_id = c.id)
                   FROM chats c
                  ORDER BY c.last_seen DESC, c.id
                  LIMIT ?1",
            )?;
            let rows = statement.query_map(params![limit], chat_row)?;

            let mut chats = Vec::new();
            for row in rows {
                chats.push(row?);
            }

            Ok(chats)
        })
        .await
    }

    pub async fn chat(&self, id: &str) -> Result<Option<ChatRow>> {
        let id = id.to_string();

        self.read(move |conn| {
            let chat = conn
                .query_row(
                    "SELECT c.id, c.channel, c.chat_type, c.account_id, c.platform_id,
                            c.title, c.first_seen, c.last_seen,
                            (SELECT COUNT(*) FROM memberships m WHERE m.chat_id = c.id)
                       FROM chats c WHERE c.id = ?1",
                    params![id],
                    chat_row,
                )
                .optional()?;

            Ok(chat)
        })
        .await
    }

    /// The members seen in a chat, most recent first, with their latest known
    /// display name from the identity layer.
    pub async fn chat_members(&self, id: &str) -> Result<Vec<MemberRow>> {
        let id = id.to_string();

        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT m.member_ref, m.alias, i.current_name, m.first_seen, m.last_seen, m.messages
                   FROM memberships m
                   LEFT JOIN channel_identities i ON i.ref = m.member_ref
                  WHERE m.chat_id = ?1
                  ORDER BY m.last_seen DESC, m.member_ref",
            )?;
            let rows = statement.query_map(params![id], |row| {
                Ok(MemberRow {
                    member_ref: row.get(0)?,
                    alias: row.get(1)?,
                    display_name: row.get(2)?,
                    first_seen: row.get(3)?,
                    last_seen: row.get(4)?,
                    messages: row.get(5)?,
                })
            })?;

            let mut members = Vec::new();
            for row in rows {
                members.push(row?);
            }

            Ok(members)
        })
        .await
    }
}

fn chat_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ChatRow> {
    Ok(ChatRow {
        id: row.get(0)?,
        channel: row.get(1)?,
        chat_type: row.get(2)?,
        account_id: row.get(3)?,
        platform_id: row.get(4)?,
        title: row.get(5)?,
        first_seen: row.get(6)?,
        last_seen: row.get(7)?,
        members: row.get(8)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::event::{Event, EventOrigin};

    async fn memory_database() -> Database {
        Database::in_memory().await.unwrap()
    }

    fn group_event() -> Event {
        Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_abc"),
            "42".to_string(),
            "hi",
        )
    }

    fn descriptor(event: &Event) -> ChatDescriptor {
        ChatDescriptor::from_event(event).expect("a platform event describes a chat")
    }

    #[tokio::test]
    async fn observing_a_chat_inserts_it_once_and_tracks_last_seen() {
        let database = memory_database().await;
        let chat = descriptor(&group_event());

        database.observe_chat(&chat).await.unwrap();
        let first = database.list_chats(10).await.unwrap();

        assert_eq!(first.len(), 1);
        assert_eq!(first[0].id, chat.id.as_str());
        assert_eq!(first[0].chat_type, "group");
        assert_eq!(first[0].members, 0);

        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        database.observe_chat(&chat).await.unwrap();
        let second = database.list_chats(10).await.unwrap();

        assert_eq!(second.len(), 1, "a chat is never duplicated");
        assert!(
            second[0].last_seen > first[0].last_seen,
            "last_seen advances on every message"
        );
    }

    #[tokio::test]
    async fn a_member_speaking_twice_is_one_membership_with_a_message_count() {
        let database = memory_database().await;
        let event = group_event();
        let chat = descriptor(&event);
        let member = ActorRef::new("member_abc");

        database.observe_chat(&chat).await.unwrap();
        database
            .observe_membership(&chat.id, &member, Some("Ali"))
            .await
            .unwrap();
        database
            .observe_membership(&chat.id, &member, Some("Alina"))
            .await
            .unwrap();

        let members = database.chat_members(chat.id.as_str()).await.unwrap();

        assert_eq!(members.len(), 1);
        assert_eq!(members[0].member_ref, "member_abc");
        assert_eq!(members[0].alias.as_deref(), Some("Alina"));
        assert_eq!(members[0].messages, 2);
    }

    #[tokio::test]
    async fn a_nameless_message_keeps_the_known_alias() {
        let database = memory_database().await;
        let event = group_event();
        let chat = descriptor(&event);
        let member = ActorRef::new("member_abc");

        database.observe_chat(&chat).await.unwrap();
        database
            .observe_membership(&chat.id, &member, Some("Ali"))
            .await
            .unwrap();
        database
            .observe_membership(&chat.id, &member, None)
            .await
            .unwrap();

        let members = database.chat_members(chat.id.as_str()).await.unwrap();

        assert_eq!(members[0].alias.as_deref(), Some("Ali"));
        assert_eq!(members[0].messages, 2);
    }

    #[tokio::test]
    async fn members_carry_the_latest_display_name() {
        let database = memory_database().await;
        let event = group_event();
        let chat = descriptor(&event);
        let member = ActorRef::new("member_abc");

        let EventOrigin::Platform(platform) = &event.origin else {
            panic!("the helper builds a platform event");
        };
        database
            .observe_identity(&crate::identity::ObservedIdentity {
                reference: platform.envelope.sender.clone(),
                channel: Channel::Telegram,
                account_id: "default".to_string(),
                platform_id: "42".to_string(),
                name: Some("Ali".to_string()),
                chat_scope: Some("-100".to_string()),
            })
            .await
            .unwrap();
        database.observe_chat(&chat).await.unwrap();
        database
            .observe_membership(&chat.id, &member, Some("Ali"))
            .await
            .unwrap();

        let members = database.chat_members(chat.id.as_str()).await.unwrap();

        assert_eq!(members[0].display_name.as_deref(), Some("Ali"));
    }

    #[tokio::test]
    async fn chats_are_listed_newest_first() {
        let database = memory_database().await;
        let old = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_abc"),
            "1".to_string(),
            "hi",
        );
        let new = Event::platform_text(
            DeliveryTarget::direct(Channel::QQ, "default", "7"),
            ActorRef::new("member_def"),
            "2".to_string(),
            "yo",
        );

        database.observe_chat(&descriptor(&old)).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        database.observe_chat(&descriptor(&new)).await.unwrap();

        let chats = database.list_chats(10).await.unwrap();

        assert_eq!(chats.len(), 2);
        assert_eq!(chats[0].platform_id, "7");
        assert_eq!(chats[0].channel, "qq");
        assert_eq!(chats[0].chat_type, "direct");
        assert_eq!(chats[1].platform_id, "-100");
    }

    #[tokio::test]
    async fn a_missing_chat_is_none() {
        let database = memory_database().await;

        assert_eq!(
            database.chat("telegram:group:default:-100").await.unwrap(),
            None
        );
    }
}
