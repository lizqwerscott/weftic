//! The scope boundary for tools that name a chat, a thread, an event or a
//! worker. The workspace roots already stop file paths from leaving the scope;
//! this type stops a router from reading or addressing a thread of another
//! scope, which the workspace cannot express on its own.

use anyhow::{Result, anyhow};

use crate::database::Database;
use crate::database::media::MediaRecord;
use crate::event::EventId;
use crate::thread::{ChatId, ThreadId};

pub struct ScopeAccess<'a> {
    database: &'a Database,
    scope: &'a str,
}

impl<'a> ScopeAccess<'a> {
    pub fn new(database: &'a Database, scope: &'a str) -> Self {
        Self { database, scope }
    }

    /// The chat's live scope, merges folded in. An unobserved chat falls back
    /// to its own chat scope, never to the owner scope: falling back to owner
    /// would leak a chat into the wrong audience.
    pub async fn chat(&self, chat: &str) -> Result<String> {
        let recorded = self.database.chat_scope(chat).await?;
        let scope = match recorded {
            Some(record) => record.scope,
            None => format!("chat:{chat}"),
        };
        self.database.resolve_scope(&scope).await
    }

    pub async fn permits_chat(&self, chat: &str) -> Result<()> {
        let scope = self.chat(chat).await?;
        if scope == self.scope {
            Ok(())
        } else {
            Err(anyhow!("chat {chat} is outside scope {}", self.scope))
        }
    }

    pub async fn permits_thread(&self, thread: &ThreadId) -> Result<()> {
        let chat = ChatId::from_thread(thread);
        self.permits_chat(chat.as_str()).await
    }

    /// The scope snapshot on the event, as ingest recorded it. Runtime events
    /// carry the owner scope; merges relabel the column, so a direct compare
    /// is the current answer.
    pub async fn permits_event(&self, id: EventId) -> Result<()> {
        let Some(scope) = self.database.event_scope(id).await? else {
            return Err(anyhow!("no message m{}", id.0));
        };
        if scope == self.scope {
            Ok(())
        } else {
            Err(anyhow!("message m{} is outside scope {}", id.0, self.scope))
        }
    }

    /// A media ledger row names the event that brought it, or the thread it
    /// was sent to. Rows with neither (legacy store entries) predate scoping
    /// and stay readable; a row with a known event is checked against the
    /// scope recorded on that event.
    pub async fn permits_media(&self, record: &MediaRecord) -> Result<()> {
        if let Some(event_id) = record.event_id {
            let event_id = EventId(event_id);
            if self.database.event_scope(event_id).await?.is_some() {
                return self.permits_event(event_id).await;
            }
        }
        if let Some(thread_id) = record.thread_id.as_deref() {
            return self.permits_thread(&ThreadId::from(thread_id)).await;
        }
        Ok(())
    }

    pub async fn permits_worker(&self, id: &str) -> Result<()> {
        let record = self
            .database
            .worker(id)
            .await?
            .ok_or_else(|| anyhow!("no worker {id}"))?;
        let scope = self.database.resolve_scope(&record.scope).await?;
        if scope == self.scope {
            Ok(())
        } else {
            Err(anyhow!("worker {id} is outside scope {}", self.scope))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::database::Database;
    use crate::event::{ActorRef, Event};
    use crate::thread::{ChatDescriptor, ThreadId};

    async fn database_with_chat(scope: &str) -> (Database, ThreadId) {
        let database = Database::in_memory().await.unwrap();
        let event = Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "default", "alice"),
            ActorRef::new("alice"),
            "alice".to_owned(),
            "hi",
        );
        let thread = database.ensure_thread(&event).await.unwrap().unwrap();
        let chat = ChatDescriptor::from_event(&event).unwrap();
        database
            .record_chat_scope(chat.id.as_str(), scope, "direct")
            .await
            .unwrap();
        (database, thread)
    }

    #[tokio::test]
    async fn a_thread_of_the_same_scope_is_allowed() {
        let (database, thread) = database_with_chat("owner").await;
        ScopeAccess::new(&database, "owner")
            .permits_thread(&thread)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_media_row_of_another_scope_is_rejected() {
        let database = Database::in_memory().await.unwrap();
        let event = Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "default", "alice"),
            ActorRef::new("alice"),
            "alice".to_owned(),
            "hi",
        );
        let id = match database.append_event(&event).await.unwrap() {
            crate::database::events::AppendOutcome::Appended(id) => id,
            other => panic!("expected an appended event, got {other:?}"),
        };
        database.set_event_scope(id, "dm:p1").await.unwrap();
        database
            .insert_media_pending(crate::database::media::NewMedia {
                id: "in-1",
                event_id: Some(id.0),
                thread_id: None,
                channel: "telegram",
                file_name: Some("a.jpg"),
                mime: Some("image/jpeg"),
                kind: "photo",
            })
            .await
            .unwrap();
        let record = database.media_record("in-1").await.unwrap().unwrap();

        let error = ScopeAccess::new(&database, "owner")
            .permits_media(&record)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "message m1 is outside scope owner");
    }

    #[tokio::test]
    async fn a_thread_of_another_scope_is_rejected() {
        let (database, thread) = database_with_chat("dm:p1").await;
        let error = ScopeAccess::new(&database, "owner")
            .permits_thread(&thread)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            format!(
                "chat {} is outside scope owner",
                ChatId::from_thread(&thread)
            )
        );
    }
}
