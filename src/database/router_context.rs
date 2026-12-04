//! Reading recent conversation history for the Router prompt.

use anyhow::Result;
use rusqlite::params;

use crate::database::Database;
use crate::ticket::{ContextRole, ContextTurn, ConversationContext};

/// How many of a Thread's last messages a batch anchors on when it replies
/// into that line.
const ANCHOR_TURNS: usize = 2;

impl Database {
    /// Recent turns of each Conversation in a batch, oldest first.
    ///
    /// The Router already keeps a transcript of the batches it decided. What it
    /// cannot see there is everything else: messages that arrived while it was
    /// not running, acknowledgements it sent without a message decision, and
    /// the earlier messages of a line the current batch answers into. Those are
    /// the three sources merged here, all of them bounded:
    ///
    /// - inbound Triggers newer than this scope's previous decision (newest
    ///   limit of them);
    /// - the last ANCHOR_TURNS messages of every Thread the batch replies
    ///   into, so a reply arrives with its parent;
    /// - applied route_decisions.message rows and sent router_acks rows from
    ///   the same window, so the Router sees what it already said.
    ///
    /// before excludes the current batch's events; until lets an answer
    /// written just after them still count.
    pub async fn router_context(
        &self,
        scope: &str,
        conversation_ids: Vec<String>,
        before: i64,
        until: i64,
        limit: usize,
        anchor_threads: &[String],
    ) -> Result<Vec<ConversationContext>> {
        if limit == 0 || conversation_ids.is_empty() {
            return Ok(Vec::new());
        }
        let scope = scope.to_string();
        let total = limit.saturating_add(anchor_threads.len().saturating_mul(ANCHOR_TURNS));
        let anchors = serde_json::to_string(anchor_threads).unwrap_or_else(|_| "[]".to_string());
        self.read(move |conn| {
            let limit = i64::try_from(limit).unwrap_or(i64::MAX);
            let total = i64::try_from(total).unwrap_or(i64::MAX);
            let anchor_turns = i64::try_from(ANCHOR_TURNS).unwrap_or(i64::MAX);
            // The previous batch is the boundary: anything after it happened
            // while the Router was not looking.
            let since: i64 = conn
                .query_row(
                    "SELECT COALESCE(MAX(created_at), 0)
                       FROM route_decisions
                      WHERE scope = ?1 AND created_at < ?2",
                    params![scope, before],
                    |row| row.get(0),
                )
                .unwrap_or(0);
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
                        "WITH recent AS (
                             SELECT id, text, at, human, thread_id
                               FROM triggers
                              WHERE conversation_id = ?1
                                AND text IS NOT NULL
                                AND trim(text) <> ''
                                AND at < ?2
                         ),
                         fresh AS (
                             SELECT id, text, at, human, thread_id
                               FROM recent
                              WHERE at > ?3
                              ORDER BY at DESC, id DESC
                              LIMIT ?4
                         ),
                         anchors AS (
                             SELECT DISTINCT r.id, r.text, r.at, r.human, r.thread_id
                               FROM recent r
                              WHERE r.thread_id IN (SELECT value FROM json_each(?5))
                                AND (
                                    SELECT COUNT(*)
                                      FROM recent r2
                                     WHERE r2.thread_id = r.thread_id
                                       AND (r2.at > r.at
                                            OR (r2.at = r.at AND r2.id > r.id))
                                ) < ?6
                         )
                         SELECT id, text, at, human, thread_id FROM fresh
                         UNION
                         SELECT id, text, at, human, thread_id FROM anchors",
                    )?;
                    let rows = stmt.query_map(
                        params![conversation_id, before, since, limit, anchors, anchor_turns],
                        |row| {
                            let human: bool = row.get(3)?;
                            Ok(ContextTurn {
                                role: if human {
                                    ContextRole::User
                                } else {
                                    ContextRole::Service
                                },
                                text: crate::projection::decode_faces(&row.get::<_, String>(1)?),
                                at: row.get(2)?,
                                thread_id: row.get(4)?,
                            })
                        },
                    )?;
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
                            AND d.created_at > ?5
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
                    let rows = stmt.query_map(
                        params![scope, conversation_id, limit, until, since],
                        |row| {
                            Ok(ContextTurn {
                                role: ContextRole::Assistant,
                                text: row.get(0)?,
                                at: row.get(1)?,
                                thread_id: None,
                            })
                        },
                    )?;
                    for row in rows {
                        turns.push(row?);
                    }
                }
                {
                    // An acknowledgement is never a message decision, so the
                    // transcript is the only other place it appears. The
                    // boundary is inclusive: the previous batch wrote its ack
                    // and its decision row in the same second, and the ack is
                    // the half that does not survive a transcript trim.
                    let mut stmt = conn.prepare(
                        "SELECT text, COALESCE(sent_at, created_at)
                           FROM router_acks
                          WHERE conversation_id = ?1
                            AND status = 'sent'
                            AND COALESCE(sent_at, created_at) <= ?2
                            AND COALESCE(sent_at, created_at) >= ?3
                          ORDER BY COALESCE(sent_at, created_at) DESC, id DESC
                          LIMIT ?4",
                    )?;
                    let rows =
                        stmt.query_map(params![conversation_id, until, since, limit], |row| {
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
                let total = usize::try_from(total).unwrap_or(usize::MAX);
                if turns.len() > total {
                    turns.drain(..turns.len() - total);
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
    async fn anchors_on_the_line_a_batch_replies_into() {
        use crate::ticket::Thread;

        let db = Database::in_memory().await.unwrap();
        conversation(&db, "conv:1", "1").await;
        let stored = Conversation::new(
            "conv:1",
            "telegram",
            "bot",
            "1",
            ConversationKind::Dm,
            "dm:owner",
            1,
        )
        .unwrap();
        db.save_thread(&Thread::reply_chain("th-1", &stored, "telegram", "t0", 1).unwrap())
            .await
            .unwrap();
        for (id, at) in [("t0", 5), ("t1", 6), ("t2", 7), ("t3", 8)] {
            trigger(&db, id, "conv:1", &format!("第 {id} 句"), at).await;
            db.set_trigger_thread(id, "th-1").await.unwrap();
        }
        assistant(&db, 1, "看过了", "t0", 10).await;

        let contexts = db
            .router_context(
                "dm:owner",
                vec!["conv:1".to_string()],
                20,
                20,
                10,
                &["th-1".to_string()],
            )
            .await
            .unwrap();
        // Nothing new arrived, but the batch replies into th-1: its last two
        // messages come along as the parent.
        assert_eq!(
            contexts[0]
                .turns
                .iter()
                .map(|turn| turn.text.as_str())
                .collect::<Vec<_>>(),
            vec!["第 t2 句", "第 t3 句"]
        );
    }

    #[tokio::test]
    async fn a_sent_acknowledgement_appears_as_something_the_router_said() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db, "conv:1", "1").await;
        trigger(&db, "t1", "conv:1", "总结一下这个", 5).await;
        assistant(&db, 1, "看过了", "t1", 10).await;
        db.enqueue_ack(crate::database::router_acks::AckDraft {
            trigger_id: "t1",
            ticket_id: "ticket:1",
            conversation_id: "conv:1",
            thread_id: None,
            text: "收到，我看下",
            now: 12,
        })
        .await
        .unwrap();
        let pending = db.pending_acks(10).await.unwrap();
        // The previous batch wrote its decision and its ack in the same
        // second; the ack is the half the transcript does not keep.
        db.mark_ack_sent(&pending[0].id, "msg:1", 10).await.unwrap();

        let contexts = db
            .router_context("dm:owner", vec!["conv:1".to_string()], 20, 20, 10, &[])
            .await
            .unwrap();
        assert_eq!(
            contexts[0]
                .turns
                .iter()
                .map(|turn| (turn.role, turn.text.as_str(), turn.at))
                .collect::<Vec<_>>(),
            vec![(ContextRole::Assistant, "收到，我看下", 10)]
        );
    }

    #[tokio::test]
    async fn shows_turns_from_the_window_since_the_previous_batch() {
        let db = Database::in_memory().await.unwrap();
        conversation(&db, "conv:1", "1").await;
        conversation(&db, "conv:2", "2").await;
        trigger(&db, "t1", "conv:1", "你好", 5).await;
        trigger(&db, "t2", "conv:1", "刚才的问题", 15).await;
        trigger(&db, "t3", "conv:2", "别的会话", 5).await;
        assistant(&db, 1, "你好呀", "t1", 10).await;
        assistant(&db, 2, "别的回答", "t3", 10).await;

        let contexts = db
            .router_context("dm:owner", vec!["conv:1".to_string()], 20, 30, 10, &[])
            .await
            .unwrap();
        assert_eq!(contexts.len(), 1);
        assert_eq!(contexts[0].conversation_id, "conv:1");
        // "你好" was answered at 10, so only what came after that is news.
        assert_eq!(
            contexts[0]
                .turns
                .iter()
                .map(|turn| (turn.role, turn.text.as_str(), turn.at))
                .collect::<Vec<_>>(),
            vec![(ContextRole::User, "刚才的问题", 15)]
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
            .router_context("dm:owner", vec!["conv:1".to_string()], 100, 100, 3, &[])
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
            .router_context("dm:other", vec!["conv:1".to_string()], 10, 10, 10, &[])
            .await
            .unwrap();
        assert!(contexts.is_empty());
    }
}
