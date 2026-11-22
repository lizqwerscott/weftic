//! Where each chat lives: the materialised chat → scope mapping, the operator's
//! explicit unions, and the scope snapshot every event carries.

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use crate::database::Database;
use crate::event::{ActorRef, EventId};
use crate::scope::{ScopeChoice, derive_scope};
use crate::thread::ChatDescriptor;

/// One chat and the scope it currently resolves to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatScope {
    pub chat_id: String,
    pub scope: String,
    pub rule: String,
    pub updated_at: i64,
}

/// A scope with its member chats and how many events it has seen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeSummary {
    pub scope: String,
    pub rule: String,
    pub chats: Vec<ScopeChat>,
    pub events: i64,
}

/// A chat as the scope list shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeChat {
    pub chat_id: String,
    pub channel: String,
    pub chat_type: String,
    pub title: Option<String>,
    pub last_seen: i64,
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or_default()
}

impl Database {
    pub(crate) async fn init_scope_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS chat_scopes (
                     chat_id    TEXT PRIMARY KEY,
                     scope      TEXT NOT NULL,
                     rule       TEXT NOT NULL,
                     updated_at INTEGER NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS chat_scopes_scope ON chat_scopes(scope);
                 CREATE TABLE IF NOT EXISTS scope_unions (
                     scope   TEXT NOT NULL,
                     chat_id TEXT NOT NULL,
                     PRIMARY KEY (scope, chat_id)
                 );
                 CREATE UNIQUE INDEX IF NOT EXISTS scope_unions_chat ON scope_unions(chat_id);",
            )?;

            Ok(())
        })
        .await
    }

    /// The operator's explicit union for a chat, if any.
    pub async fn union_scope(&self, chat_id: &str) -> Result<Option<String>> {
        let chat_id = chat_id.to_string();

        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT scope FROM scope_unions WHERE chat_id = ?1",
                    params![chat_id],
                    |row| row.get(0),
                )
                .optional()?)
        })
        .await
    }

    /// Put a chat in a named union; a chat belongs to at most one.
    pub async fn set_union(&self, scope: &str, chat_id: &str) -> Result<()> {
        if scope.trim().is_empty() {
            anyhow::bail!("a union needs a name");
        }
        let scope = scope.trim().to_string();
        let chat_id = chat_id.to_string();

        self.write(move |conn| {
            conn.execute(
                "INSERT INTO scope_unions (scope, chat_id) VALUES (?1, ?2)
                 ON CONFLICT(chat_id) DO UPDATE SET scope = excluded.scope",
                params![scope, chat_id],
            )?;

            Ok(())
        })
        .await
    }

    /// Take a chat out of its union; returns false when it had none.
    pub async fn clear_union(&self, chat_id: &str) -> Result<bool> {
        let chat_id = chat_id.to_string();

        self.write(move |conn| {
            Ok(conn.execute(
                "DELETE FROM scope_unions WHERE chat_id = ?1",
                params![chat_id],
            )? > 0)
        })
        .await
    }

    /// Every union as (scope, chat id), for the read-only scope view.
    pub async fn unions(&self) -> Result<Vec<(String, String)>> {
        self.read(|conn| {
            let mut statement =
                conn.prepare("SELECT scope, chat_id FROM scope_unions ORDER BY scope, chat_id")?;
            let rows = statement
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;

            Ok(rows)
        })
        .await
    }

    /// Resolve a chat's scope now: union first, then the person layer, then the
    /// chat itself. Recording is separate so callers can decide when to persist.
    pub async fn decide_scope(
        &self,
        chat: &ChatDescriptor,
        peer: Option<&ActorRef>,
    ) -> Result<ScopeChoice> {
        let union = self.union_scope(chat.id.as_str()).await?;
        let person = match peer {
            Some(reference) => self.person_for_ref(reference).await?,
            None => None,
        };
        let peer = person
            .as_ref()
            .map(|person| (person.id.as_str(), person.is_owner));

        Ok(derive_scope(chat, union.as_deref(), peer))
    }

    /// Persist a chat's scope, bumping `updated_at` only when it changed.
    pub async fn record_chat_scope(&self, chat_id: &str, scope: &str, rule: &str) -> Result<()> {
        let chat_id = chat_id.to_string();
        let scope = scope.to_string();
        let rule = rule.to_string();
        let at = now();

        self.write(move |conn| {
            conn.execute(
                "INSERT INTO chat_scopes (chat_id, scope, rule, updated_at)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(chat_id) DO UPDATE SET
                     scope = excluded.scope,
                     rule = excluded.rule,
                     updated_at = CASE
                         WHEN chat_scopes.scope = excluded.scope
                          AND chat_scopes.rule = excluded.rule
                         THEN chat_scopes.updated_at
                         ELSE excluded.updated_at
                     END",
                params![chat_id, scope, rule, at],
            )?;

            Ok(())
        })
        .await
    }

    /// The recorded scope of one chat.
    pub async fn chat_scope(&self, chat_id: &str) -> Result<Option<ChatScope>> {
        let chat_id = chat_id.to_string();

        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT chat_id, scope, rule, updated_at FROM chat_scopes WHERE chat_id = ?1",
                    params![chat_id],
                    |row| {
                        Ok(ChatScope {
                            chat_id: row.get(0)?,
                            scope: row.get(1)?,
                            rule: row.get(2)?,
                            updated_at: row.get(3)?,
                        })
                    },
                )
                .optional()?)
        })
        .await
    }

    /// The scope snapshot an event was ingested under.
    pub async fn set_event_scope(&self, id: EventId, scope: &str) -> Result<()> {
        let scope = scope.to_string();

        self.write(move |conn| {
            conn.execute(
                "UPDATE events SET scope = ?1 WHERE id = ?2",
                params![scope, id.0 as i64],
            )?;

            Ok(())
        })
        .await
    }

    /// Every scope with its chats and event count, newest activity first.
    pub async fn scope_summaries(&self) -> Result<Vec<ScopeSummary>> {
        self.read(|conn| {
            let mut scopes: Vec<ScopeSummary> = Vec::new();
            let mut statement = conn.prepare(
                "SELECT s.scope, s.rule, s.chat_id, c.channel, c.chat_type,
                        COALESCE(c.title, c.platform_id), COALESCE(c.last_seen, 0)
                   FROM chat_scopes s
                   LEFT JOIN chats c ON c.id = s.chat_id
                  ORDER BY s.scope, s.chat_id",
            )?;
            let rows = statement.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    ScopeChat {
                        chat_id: row.get(2)?,
                        channel: row.get::<_, Option<String>>(3)?.unwrap_or_default(),
                        chat_type: row.get::<_, Option<String>>(4)?.unwrap_or_default(),
                        title: row.get(5)?,
                        last_seen: row.get(6)?,
                    },
                ))
            })?;
            for row in rows {
                let (scope, rule, chat) = row?;
                match scopes.last_mut() {
                    Some(last) if last.scope == scope => {
                        last.chats.push(chat);
                    }
                    _ => scopes.push(ScopeSummary {
                        scope,
                        rule,
                        chats: vec![chat],
                        events: 0,
                    }),
                }
            }

            let mut counts = conn.prepare(
                "SELECT scope, COUNT(*) FROM events WHERE scope IS NOT NULL GROUP BY scope",
            )?;
            let counted = counts
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for (scope, count) in counted {
                if let Some(summary) = scopes.iter_mut().find(|entry| entry.scope == scope) {
                    summary.events = count;
                }
            }

            Ok(scopes)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::database::events::AppendOutcome;
    use crate::event::{ActorRef, Event};
    use crate::thread::{ChatDescriptor, thread_of};

    async fn memory_database() -> Database {
        Database::in_memory().await.unwrap()
    }

    fn direct_chat(target: &str) -> ChatDescriptor {
        ChatDescriptor::from_event(&Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "default", target),
            ActorRef::new("member_a"),
            "1".to_string(),
            "hi",
        ))
        .unwrap()
    }

    fn group_chat(target: &str) -> ChatDescriptor {
        ChatDescriptor::from_event(&Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", target),
            ActorRef::new("member_a"),
            "1".to_string(),
            "hi",
        ))
        .unwrap()
    }

    #[tokio::test]
    async fn a_group_starts_out_as_its_own_scope() {
        let database = memory_database().await;
        let chat = group_chat("-100");

        let choice = database.decide_scope(&chat, None).await.unwrap();

        assert_eq!(choice.scope, format!("chat:{}", chat.id.as_str()));
        assert_eq!(choice.rule.as_str(), "chat");
    }

    #[tokio::test]
    async fn a_claimed_person_gives_their_direct_chat_a_person_scope() {
        let database = memory_database().await;
        let person = database
            .claim(
                &[ActorRef::new("member_a")],
                Some("Alice".to_string()),
                false,
            )
            .await
            .unwrap();

        let choice = database
            .decide_scope(&direct_chat("42"), Some(&ActorRef::new("member_a")))
            .await
            .unwrap();

        assert_eq!(choice.scope, format!("dm:{person}"));
        assert_eq!(choice.rule.as_str(), "person");
    }

    #[tokio::test]
    async fn a_union_holds_even_when_the_person_is_claimed() {
        let database = memory_database().await;
        let chat = direct_chat("42");
        database
            .claim(&[ActorRef::new("member_a")], None, false)
            .await
            .unwrap();
        database.set_union("work", chat.id.as_str()).await.unwrap();

        let choice = database
            .decide_scope(&chat, Some(&ActorRef::new("member_a")))
            .await
            .unwrap();

        assert_eq!(choice.scope, "work");
        assert_eq!(choice.rule.as_str(), "union");
    }

    #[tokio::test]
    async fn a_union_needs_a_name() {
        let database = memory_database().await;

        let error = database.set_union("  ", "chat:1").await.unwrap_err();

        assert_eq!(error.to_string(), "a union needs a name");
    }

    #[tokio::test]
    async fn setting_a_union_twice_moves_the_chat_between_groups() {
        let database = memory_database().await;

        database.set_union("work", "chat:1").await.unwrap();
        database.set_union("home", "chat:1").await.unwrap();

        assert_eq!(
            database.union_scope("chat:1").await.unwrap(),
            Some("home".to_string())
        );
        assert_eq!(database.unions().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn clearing_an_union_reports_whether_it_existed() {
        let database = memory_database().await;
        database.set_union("work", "chat:1").await.unwrap();

        assert!(database.clear_union("chat:1").await.unwrap());
        assert!(!database.clear_union("chat:1").await.unwrap());
    }

    #[tokio::test]
    async fn a_recorded_scope_keeps_its_timestamp_until_it_changes() {
        let database = memory_database().await;

        database
            .record_chat_scope("chat:1", "work", "union")
            .await
            .unwrap();
        let first = database.chat_scope("chat:1").await.unwrap().unwrap();
        database
            .record_chat_scope("chat:1", "work", "union")
            .await
            .unwrap();
        let same = database.chat_scope("chat:1").await.unwrap().unwrap();
        database
            .record_chat_scope("chat:1", "home", "union")
            .await
            .unwrap();
        let moved = database.chat_scope("chat:1").await.unwrap().unwrap();

        assert_eq!(first.updated_at, same.updated_at);
        assert_eq!(moved.scope, "home");
        assert!(moved.updated_at >= first.updated_at);
    }

    #[tokio::test]
    async fn an_event_keeps_the_scope_it_was_ingested_under() {
        let database = memory_database().await;
        let event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_a"),
            "1".to_string(),
            "hi",
        );
        let AppendOutcome::Appended(id) = database.append_event(&event).await.unwrap() else {
            panic!("the event should be new");
        };

        database.set_event_scope(id, "work").await.unwrap();

        let (_, rows) = database
            .list_events(crate::database::events::EventQuery {
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(rows[0].scope.as_deref(), Some("work"));
        assert!(thread_of(&event).is_some());
    }

    #[tokio::test]
    async fn the_summary_groups_chats_by_scope_and_counts_events() {
        let database = memory_database().await;
        let chat = group_chat("-100");
        database.observe_chat(&chat).await.unwrap();
        database
            .record_chat_scope(chat.id.as_str(), "work", "union")
            .await
            .unwrap();
        let event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_a"),
            "1".to_string(),
            "hi",
        );
        let AppendOutcome::Appended(id) = database.append_event(&event).await.unwrap() else {
            panic!("the event should be new");
        };
        database.set_event_scope(id, "work").await.unwrap();

        let summaries = database.scope_summaries().await.unwrap();

        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].scope, "work");
        assert_eq!(summaries[0].rule, "union");
        assert_eq!(summaries[0].events, 1);
        assert_eq!(summaries[0].chats.len(), 1);
        assert_eq!(summaries[0].chats[0].chat_type, "group");
    }
}
