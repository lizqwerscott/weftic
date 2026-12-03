//! Reading recent conversation history for the Router prompt.

use anyhow::Result;
use rusqlite::params;

use crate::database::Database;
use crate::ticket::{ContextRole, ContextTurn, ConversationContext};

impl Database {
    /// Recent turns of each Conversation in a batch, oldest first.
    ///
    /// Inbound text comes from `triggers`; assistant text comes from applied
    /// `route_decisions.message` rows. `before` excludes the current batch's
    /// events from the transcript. `until` lets a reply that was written just
    /// after the previous event still appear before the next one.
    pub async fn router_context(
        &self,
        scope: &str,
        conversation_ids: Vec<String>,
        before: i64,
        until: i64,
        limit: usize,
    ) -> Result<Vec<ConversationContext>> {
        if limit == 0 || conversation_ids.is_empty() {
            return Ok(Vec::new());
        }
        let scope = scope.to_string();
        self.read(move |conn| {
            let limit = i64::try_from(limit).unwrap_or(i64::MAX);
            let mut contexts = Vec::new();
            for conversation_id in conversation_ids {
                let stored_scope: Option<String> = conn
                    .query_row(
                        "SELECT scope FROM conversations WHERE id = ?1",
                        params![conversation_id],
                        |row| row.get(0),
                    )
                    .ok();
                if stored_scope.as_deref() != Some(scope.as_str()) {
                    continue;
                }

                let mut turns = Vec::new();
                {
                    let mut stmt = conn.prepare(
                        "SELECT text, at, human, thread_id FROM triggers
                          WHERE conversation_id = ?1
                            AND text IS NOT NULL
                            AND trim(text) <> ''
                            AND at < ?2
                          ORDER BY at DESC, id DESC
                          LIMIT ?3",
                    )?;
                    let rows = stmt.query_map(params![conversation_id, before, limit], |row| {
                        let human: bool = row.get(2)?;
                        Ok(ContextTurn {
                            role: if human {
                                ContextRole::User
                            } else {
                                ContextRole::Service
                            },
                            text: crate::projection::decode_faces(&row.get::<_, String>(0)?),
                            at: row.get(1)?,
                            thread_id: row.get(3)?,
                        })
                    })?;
                    for row in rows {
                        turns.push(row?);
                    }
                }
                {
                    let mut stmt = conn.prepare(
                        "SELECT d.text, d.created_at
                          FROM route_decisions d
                          WHERE d.scope = ?1
                            AND d.action = 'message'
                            AND d.status = 'applied'
                            AND d.text IS NOT NULL
                            AND trim(d.text) <> ''
                            AND d.created_at <= ?4
                            AND (
                                EXISTS (
                                    SELECT 1
                                      FROM json_each(d.event_ids) AS j
                                      JOIN triggers t ON t.id = j.value
                                     WHERE t.conversation_id = ?2
                                )
                                OR EXISTS (
                                    SELECT 1
                                      FROM json_each(d.report_ids) AS j
                                      JOIN reports r ON r.id = j.value
                                      JOIN ticket_targets tt
                                        ON tt.ticket_id = r.ticket_id AND tt.is_origin = 1
                                     WHERE tt.conversation_id = ?2
                                )
                            )
                          ORDER BY d.created_at DESC, d.id DESC
                          LIMIT ?3",
                    )?;
                    let rows =
                        stmt.query_map(params![scope, conversation_id, limit, until], |row| {
                            Ok(ContextTurn {
                                role: ContextRole::Assistant,
                                text: row.get(0)?,
                                at: row.get(1)?,
                                thread_id: None,
                            })
                        })?;
                    for row in rows {
                        turns.push(row?);
                    }
                }
                turns.sort_by_key(|turn| (turn.at, role_rank(turn.role)));
                if turns.len() > usize::try_from(limit).unwrap_or(usize::MAX) {
                    turns.drain(..turns.len() - usize::try_from(limit).unwrap_or(usize::MAX));
                }
                contexts.push(ConversationContext {
                    conversation_id,
                    turns,
                });
            }
            Ok(contexts)
        })
        .await
    }
    /// Read one Thread's recent messages for the Router's on-demand
    /// `read_thread` tool. Returns the Conversation id with the messages,
    /// oldest first; `None` when the Thread is unknown or belongs to another
    /// scope. Only inbound Triggers have bodies here; the applied Router
    /// decisions stay in the transcript.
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
                "SELECT text, at, human, thread_id
                   FROM triggers
                  WHERE thread_id = ?1
                    AND scope = ?2
                    AND text IS NOT NULL
                    AND trim(text) <> ''
                  ORDER BY at DESC, id DESC
                  LIMIT ?3 OFFSET ?4",
            )?;
            let rows = stmt.query_map(params![thread_id, scope, fetch, offset], |row| {
                let human: bool = row.get(2)?;
                Ok(ContextTurn {
                    role: if human {
                        ContextRole::User
                    } else {
                        ContextRole::Service
                    },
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

fn role_rank(role: ContextRole) -> u8 {
    match role {
        ContextRole::User | ContextRole::Service => 0,
        ContextRole::Assistant => 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{Conversation, ConversationKind, Trigger, TriggerDraft, TriggerKind};

    async fn conversation(db: &Database, id: &str, external_id: &str) {
        let conversation = Conversation::new(
            id,
            "telegram",
            "bot",
            external_id,
            ConversationKind::Dm,
            "dm:owner",
            1,
        )
        .unwrap();
        db.save_conversation(&conversation).await.unwrap();
    }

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

    async fn assistant(db: &Database, id: i64, text: &str, event_id: &str, at: i64) {
        let text = text.to_string();
        let event_ids = format!("[\"{event_id}\"]");
        db.write(move |conn| {
            conn.execute(
                "INSERT INTO route_decisions
                    (id, batch_id, decision_index, scope, action, status, event_ids, text, created_at)
                 VALUES (?1, ?2, ?3, ?4, 'message', 'applied', ?5, ?6, ?7)",
                params![id, format!("batch:{id}"), 0, "dm:owner", event_ids, text, at],
            )?;
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn returns_prior_user_and_assistant_turns_for_one_conversation() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db, "conv:1", "1").await;
        conversation(&db, "conv:2", "2").await;
        trigger(&db, "t1", "conv:1", "你好", 5).await;
        trigger(&db, "t2", "conv:1", "刚才的问题", 15).await;
        trigger(&db, "t3", "conv:2", "别的会话", 5).await;
        assistant(&db, 1, "你好呀", "t1", 10).await;
        assistant(&db, 2, "别的回答", "t3", 10).await;

        let contexts = db
            .router_context("dm:owner", vec!["conv:1".to_string()], 15, 30, 10)
            .await
            .unwrap();
        assert_eq!(contexts.len(), 1);
        assert_eq!(contexts[0].conversation_id, "conv:1");
        assert_eq!(
            contexts[0]
                .turns
                .iter()
                .map(|turn| (turn.role, turn.text.as_str(), turn.at))
                .collect::<Vec<_>>(),
            vec![
                (ContextRole::User, "你好", 5),
                (ContextRole::Assistant, "你好呀", 10),
            ]
        );
    }

    #[tokio::test]
    async fn keeps_only_the_most_recent_turns_of_a_long_conversation() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db, "conv:1", "1").await;
        for i in 0..8 {
            let id = format!("t{i}");
            trigger(&db, &id, "conv:1", &format!("消息 {i}"), i).await;
        }
        let contexts = db
            .router_context("dm:owner", vec!["conv:1".to_string()], 100, 100, 3)
            .await
            .unwrap();
        let texts: Vec<&str> = contexts[0]
            .turns
            .iter()
            .map(|turn| turn.text.as_str())
            .collect();
        assert_eq!(texts, vec!["消息 5", "消息 6", "消息 7"]);
    }

    #[tokio::test]
    async fn reads_one_thread_without_crossing_scopes() {
        use crate::ticket::Thread;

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

    #[tokio::test]
    async fn refuses_to_mix_a_conversation_from_another_scope() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db, "conv:1", "1").await;
        trigger(&db, "t1", "conv:1", "你好", 5).await;
        let contexts = db
            .router_context("dm:other", vec!["conv:1".to_string()], 10, 10, 10)
            .await
            .unwrap();
        assert!(contexts.is_empty());
    }
}
