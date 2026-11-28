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
                        "SELECT text, at, human FROM triggers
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
                            text: row.get(0)?,
                            at: row.get(1)?,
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
