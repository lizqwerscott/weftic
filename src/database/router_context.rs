//! Reading one Thread's messages for the Router's on-demand read tools.

use anyhow::Result;
use rusqlite::params;

use crate::database::Database;
use crate::ticket::{ContextRole, ContextTurn};

impl Database {
    /// Read one Thread's recent messages for the Router's on-demand
    /// `read_thread` tool. Returns the Conversation id with the messages,
    /// oldest first; `None` when the Thread is unknown or belongs to another
    /// scope. Inbound Triggers and recorded outbound messages share the page;
    /// applied Router decisions stay in the transcript.
    pub async fn router_thread_messages(
        &self,
        scope: &str,
        thread_id: &str,
        limit: usize,
    ) -> Result<Option<(String, Vec<ContextTurn>)>> {
        Ok(self
            .router_thread_page(scope, thread_id, 0, limit)
            .await?
            .map(|(conversation_id, turns, _)| (conversation_id, turns)))
    }

    /// One page of a Thread, newest page first. `offset` counts from the newest
    /// message; `has_more` means an older page exists. Used by the Router's
    /// on-demand `read` tool.
    pub async fn router_thread_page(
        &self,
        scope: &str,
        thread_id: &str,
        offset: usize,
        limit: usize,
    ) -> Result<Option<(String, Vec<ContextTurn>, bool)>> {
        if limit == 0 {
            return Ok(None);
        }
        let scope = scope.to_string();
        let thread_id = thread_id.to_string();
        self.read(move |conn| {
            let conversation_id: Option<String> = conn
                .query_row(
                    "SELECT th.conversation_id
                       FROM threads th
                       JOIN conversations c ON c.id = th.conversation_id
                      WHERE th.id = ?1 AND c.scope = ?2",
                    params![thread_id, scope],
                    |row| row.get(0),
                )
                .ok();
            let Some(conversation_id) = conversation_id else {
                return Ok(None);
            };

            let limit = i64::try_from(limit).unwrap_or(i64::MAX);
            let fetch = limit.saturating_add(1);
            let offset = i64::try_from(offset).unwrap_or(i64::MAX);
            let mut stmt = conn.prepare(
                "SELECT text, at, role, thread_id FROM (
                     SELECT text, at,
                            CASE WHEN human THEN 0 ELSE 1 END AS role,
                            thread_id, at AS sort_at, 0 AS source
                       FROM triggers
                      WHERE thread_id = ?1
                        AND scope = ?2
                        AND text IS NOT NULL
                        AND trim(text) <> ''
                     UNION ALL
                     SELECT text, at, 2 AS role, thread_id, at AS sort_at, 1 AS source
                       FROM thread_outbound
                      WHERE thread_id = ?1
                        AND text IS NOT NULL
                        AND trim(text) <> ''
                 )
                 ORDER BY at DESC, source ASC
                 LIMIT ?3 OFFSET ?4",
            )?;
            let rows = stmt.query_map(params![thread_id, scope, fetch, offset], |row| {
                let role = match row.get::<_, i64>(2)? {
                    0 => ContextRole::User,
                    1 => ContextRole::Service,
                    _ => ContextRole::Assistant,
                };
                Ok(ContextTurn {
                    role,
                    text: row.get(0)?,
                    at: row.get(1)?,
                    thread_id: row.get(3)?,
                })
            })?;
            let mut turns = rows.collect::<rusqlite::Result<Vec<_>>>()?;
            let has_more = turns.len() > usize::try_from(limit).unwrap_or(usize::MAX);
            if has_more {
                turns.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
            }
            turns.reverse();
            Ok(Some((conversation_id, turns, has_more)))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Conversation, ConversationKind, MessageDirection, MessageRef, Thread, Trigger,
        TriggerDraft, TriggerKind,
    };

    async fn trigger(db: &Database, id: &str, conversation_id: &str, text: &str, at: i64) {
        let mut draft = TriggerDraft::new(
            id,
            conversation_id,
            "dm:owner",
            "telegram",
            TriggerKind::Work,
            at,
        );
        draft.human = true;
        draft.addressed = true;
        draft.text = Some(text.to_string());
        db.save_trigger(&Trigger::new(draft).unwrap())
            .await
            .unwrap();
    }

    async fn outbound(db: &Database, id: &str, conversation_id: &str, text: &str, at: i64) {
        let reference = MessageRef::new(conversation_id, id, MessageDirection::Outbound, at)
            .unwrap()
            .in_thread("th-1");
        db.save_message_ref_and_thread_outbound(&reference, "message", text)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn reads_outbound_messages_with_inbound_in_order() {
        let db = Database::in_memory().await.unwrap();
        let conversation = Conversation::new(
            "conv:1",
            "telegram",
            "bot",
            "1",
            ConversationKind::Dm,
            "dm:owner",
            1,
        )
        .unwrap();
        db.save_conversation(&conversation).await.unwrap();
        let thread = Thread::reply_chain("th-1", &conversation, "telegram", "t1", 1).unwrap();
        db.save_thread(&thread).await.unwrap();
        trigger(&db, "t1", "conv:1", "部署日志拉出来了吗", 5).await;
        db.set_trigger_thread("t1", "th-1").await.unwrap();
        outbound(&db, "out:1", "conv:1", "已经让 w1 去拉了", 6).await;
        outbound(&db, "out:2", "conv:1", "[file] 日志", 7).await;

        let (_, turns) = db
            .router_thread_messages("dm:owner", "th-1", 10)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            turns
                .iter()
                .map(|turn| (turn.role, turn.text.as_str()))
                .collect::<Vec<_>>(),
            vec![
                (ContextRole::User, "部署日志拉出来了吗"),
                (ContextRole::Assistant, "已经让 w1 去拉了"),
                (ContextRole::Assistant, "[file] 日志"),
            ]
        );
    }

    #[tokio::test]
    async fn reads_one_thread_without_crossing_scopes() {
        let db = Database::in_memory().await.unwrap();
        let conversation = Conversation::new(
            "conv:1",
            "telegram",
            "bot",
            "1",
            ConversationKind::Dm,
            "dm:owner",
            1,
        )
        .unwrap();
        db.save_conversation(&conversation).await.unwrap();
        let thread = Thread::reply_chain("th-1", &conversation, "telegram", "t1", 1).unwrap();
        db.save_thread(&thread).await.unwrap();
        trigger(&db, "t1", "conv:1", "第一句", 5).await;
        trigger(&db, "t2", "conv:1", "第二句", 6).await;
        db.set_trigger_thread("t1", "th-1").await.unwrap();
        db.set_trigger_thread("t2", "th-1").await.unwrap();

        let (conversation_id, turns) = db
            .router_thread_messages("dm:owner", "th-1", 10)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(conversation_id, "conv:1");
        assert_eq!(
            turns
                .iter()
                .map(|turn| (turn.role, turn.text.as_str(), turn.thread_id.as_deref()))
                .collect::<Vec<_>>(),
            vec![
                (ContextRole::User, "第一句", Some("th-1")),
                (ContextRole::User, "第二句", Some("th-1")),
            ]
        );
        assert!(
            db.router_thread_messages("dm:other", "th-1", 10)
                .await
                .unwrap()
                .is_none()
        );
    }
}
