//! The `messages` transcript: the model-side, append-only record of every
//! turn's steps.
//!
//! `events` is the source-side log (platform / runtime facts); `messages` is
//! the model-side log (the exact `ChatMessage`s sent to and received from the
//! provider). The two overlap only on the inbound user step, linked by
//! `source_event_id -> events.id`.

use anyhow::{Context, Result};
use rusqlite::{OptionalExtension, params};

use crate::llm::{ChatMessage, ChatRole};

use crate::channel::SessionKey;
use crate::database::Database;
use crate::event::{EventId, Timestamp};
use crate::session::history::{SessionHistory, SessionStep, SessionTurn};
use crate::tools::message::MessageTool;

const TRANSCRIPT_SCHEMA_VERSION: i64 = 2;

/// One row read back from the table, before it is deserialized.
struct TranscriptRow {
    turn_idx: i64,
    event_at: i64,
    content: String,
    source_event_id: Option<i64>,
}

/// A turn read back from the table, grouped and still carrying its event time.
///
/// `event_at` is the batch's event time, not the append time: retention
/// projects by when the input arrived, so a delayed Router turn does not look
/// newer than it is.
#[derive(Clone)]
pub struct StoredTurn {
    pub turn_idx: usize,
    pub event_at: i64,
    pub steps: Vec<SessionStep>,
}

/// A step prepared for insertion.
struct SerializedStep {
    role: String,
    content: String,
    source_event_id: Option<i64>,
    sent_message_id: Option<String>,
}

impl Database {
    pub(crate) async fn init_transcript_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS messages (
                     id               INTEGER PRIMARY KEY,
                     session_key      TEXT NOT NULL,
                     turn_idx         INTEGER NOT NULL,
                     step_idx         INTEGER NOT NULL,
                     role             TEXT NOT NULL,
                     content          TEXT NOT NULL,
                     source_event_id  INTEGER,
                     sent_message_id  TEXT,
                     event_at         INTEGER,
                     created_at       INTEGER NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS messages_session
                     ON messages(session_key, turn_idx, step_idx);",
            )?;

            let has_event_at: i64 = conn.query_row(
                "SELECT COUNT(*) FROM pragma_table_info('messages') WHERE name = 'event_at'",
                [],
                |row| row.get(0),
            )?;
            if has_event_at == 0 {
                conn.execute("ALTER TABLE messages ADD COLUMN event_at INTEGER", [])?;
            }

            let existing: Option<String> = conn
                .query_row(
                    "SELECT value FROM meta WHERE key = 'transcript_schema_version'",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            let found = existing
                .as_deref()
                .and_then(|value| value.parse::<i64>().ok())
                .unwrap_or(0);

            if found < TRANSCRIPT_SCHEMA_VERSION {
                // v2: one turn index is one append. The old allocator handed out
                // the replay window's length, so every retry after the window
                // filled re-wrote the same index; those rows interleave into
                // tool calls without their results. Drop the ambiguous turns
                // whole — they are re-run from the inbox — instead of keeping a
                // mixture of two attempts.
                let removed = repair_duplicate_turns(conn)?;
                if removed > 0 {
                    tracing::warn!(
                        target: "transcript",
                        "transcript upgrade: dropped {removed} rows from turns that were \
                         appended more than once"
                    );
                }
                conn.execute(
                    "INSERT OR REPLACE INTO meta (key, value) \
                     VALUES ('transcript_schema_version', ?1)",
                    params![TRANSCRIPT_SCHEMA_VERSION.to_string()],
                )?;
            } else if found > TRANSCRIPT_SCHEMA_VERSION {
                tracing::warn!(
                    "transcript schema_version {found} is newer than expected \
                     {TRANSCRIPT_SCHEMA_VERSION}; keeping the existing table"
                );
            }

            // append_turn already allocates indexes from the table; the unique
            // index makes a second writer (or a future refactor) fail loudly
            // instead of interleaving a session's replay order.
            conn.execute_batch(
                "CREATE UNIQUE INDEX IF NOT EXISTS messages_turn_step
                     ON messages(session_key, turn_idx, step_idx);",
            )?;

            Ok(())
        })
        .await
    }

    /// Persist one completed turn's steps in a single transaction, so a
    /// `tool_call` and its `tool_response` are never split across a crash.
    ///
    /// The turn index is allocated from the transcript inside the transaction.
    /// A session that replays only part of its history must never hand out an
    /// index that is already on disk — that is how retries used to overwrite a
    /// turn and interleave its steps. Returns the index the turn was stored
    /// under.
    pub async fn append_turn(&self, session_key: &SessionKey, turn: &SessionTurn) -> Result<usize> {
        self.append_turn_at(session_key, turn, Timestamp::now().as_millis())
            .await
    }

    /// Persist a turn with the event time that caused it.
    ///
    /// The Router passes its batch time; chat and Workers use `append_turn`,
    /// which stamps the append time. The two stay separate: `created_at` is
    /// still the write time (useful for repairs), while `event_at` is what
    /// retention projects.
    pub async fn append_turn_at(
        &self,
        session_key: &SessionKey,
        turn: &SessionTurn,
        event_at: i64,
    ) -> Result<usize> {
        let key = session_key.as_str().to_string();
        let steps = serialize_steps(turn)?;
        let created_at = Timestamp::now().as_millis();

        self.write(move |conn| {
            let tx = conn.transaction()?;
            let turn_idx: i64 = tx.query_row(
                "SELECT COALESCE(MAX(turn_idx), -1) + 1 FROM messages WHERE session_key = ?1",
                params![key],
                |row| row.get(0),
            )?;
            for (step_idx, step) in steps.into_iter().enumerate() {
                tx.execute(
                    "INSERT INTO messages
                         (session_key, turn_idx, step_idx, role, content,
                          source_event_id, sent_message_id, event_at, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                    params![
                        key,
                        turn_idx,
                        step_idx as i64,
                        step.role,
                        step.content,
                        step.source_event_id,
                        step.sent_message_id,
                        event_at,
                        created_at,
                    ],
                )?;
            }
            tx.commit()?;
            Ok(turn_idx as usize)
        })
        .await
    }

    /// The index `append_turn` would use next, without writing a row.
    ///
    /// Only for a turn that must leave a trace but must not become replayable
    /// history (a failed turn). The transcript stays the authority.
    pub async fn next_turn_idx(&self, session_key: &SessionKey) -> Result<usize> {
        let key = session_key.as_str().to_string();
        self.read(move |conn| {
            let next: i64 = conn.query_row(
                "SELECT COALESCE(MAX(turn_idx), -1) + 1 FROM messages WHERE session_key = ?1",
                params![key],
                |row| row.get(0),
            )?;
            Ok(next as usize)
        })
        .await
    }

    /// Rebuild a session's turn history from the transcript, oldest first.
    ///
    /// A step whose payload no longer deserializes (schema drift, a model
    /// client upgrade, …) degrades the whole session to an empty history instead of
    /// panicking: the turn boundary is the authority, and a half-loaded prefix
    /// would be worse than starting fresh.
    pub async fn load_history(&self, session_key: &SessionKey) -> Result<SessionHistory> {
        let key = session_key.as_str().to_string();
        let turns = match self.load_transcript_turns(session_key).await {
            Ok(turns) => turns,
            Err(error) => {
                tracing::warn!(
                    target: "transcript",
                    "dropping history for '{0}': a step no longer deserializes ({error:#})",
                    key
                );
                return Ok(SessionHistory::default());
            }
        };

        // Replay only turns that end on a finished assistant message. A turn
        // left mid-tool-loop (a crash, or the old double-append corruption)
        // would be sent back as an assistant tool call without its result,
        // which providers reject with "No tool output found for tool call".
        let loaded = turns.len();
        let mut turns: Vec<SessionTurn> = turns
            .into_iter()
            .map(|turn| SessionTurn::from_steps(turn.steps))
            .collect();
        turns.retain(turn_is_complete);
        if turns.len() != loaded {
            tracing::warn!(
                target: "transcript",
                "skipping {} incomplete turn(s) while loading '{key}'",
                loaded - turns.len()
            );
        }

        Ok(SessionHistory { turns })
    }

    /// Read the transcript grouped into turns with their event time.
    ///
    /// Unlike [Self::load_history], this keeps incomplete turns: the Router
    /// projector decides what is replayable after applying its time window.
    pub async fn load_transcript_turns(&self, session_key: &SessionKey) -> Result<Vec<StoredTurn>> {
        let key = session_key.as_str().to_string();
        let query_key = key.clone();
        let rows = self
            .read(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT turn_idx, event_at, created_at, content, source_event_id
                     FROM messages
                     WHERE session_key = ?1
                     ORDER BY turn_idx, step_idx, id",
                )?;
                let rows = stmt.query_map(params![query_key], |row| {
                    let event_at: Option<i64> = row.get(1)?;
                    let created_at: i64 = row.get(2)?;
                    Ok(TranscriptRow {
                        turn_idx: row.get(0)?,
                        event_at: event_at.unwrap_or(created_at),
                        content: row.get(3)?,
                        source_event_id: row.get(4)?,
                    })
                })?;

                rows.collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(anyhow::Error::from)
            })
            .await?;

        let mut turns: Vec<StoredTurn> = Vec::new();
        let mut current: Option<StoredTurn> = None;

        for row in rows {
            let message: ChatMessage = serde_json::from_str(&row.content)
                .with_context(|| format!("deserializing a transcript step for '{key}'"))?;

            let source_event_id = row
                .source_event_id
                .filter(|id| *id > 0)
                .map(|id| EventId(id as u64));
            let step = SessionStep::new(message, source_event_id);

            match &mut current {
                Some(turn) if turn.turn_idx == row.turn_idx as usize => turn.steps.push(step),
                _ => {
                    if let Some(turn) = current.take() {
                        turns.push(turn);
                    }
                    current = Some(StoredTurn {
                        turn_idx: row.turn_idx as usize,
                        event_at: row.event_at,
                        steps: vec![step],
                    });
                }
            }
        }

        if let Some(turn) = current.take() {
            turns.push(turn);
        }

        Ok(turns)
    }
}

/// A stored turn is replayable only when it ends on an assistant message with
/// no pending tool call: that is where a completed turn always stops.
pub(crate) fn turn_is_complete(turn: &SessionTurn) -> bool {
    turn.steps().last().is_some_and(|step| {
        step.data().role == ChatRole::Assistant && step.data().content.tool_calls().is_empty()
    })
}

/// Drop every row of a turn index that was appended more than once.
///
/// One append writes all its steps with the same `created_at`, so a turn with
/// several timestamps is several attempts at the same logical turn (the old
/// allocator repeated an index once the replay window filled). No single
/// attempt can be trusted to be the one that finished, so the whole turn is
/// removed; the inbox still holds the batch and the turn is re-run.
fn repair_duplicate_turns(conn: &rusqlite::Connection) -> Result<usize> {
    let redundant = conn.execute(
        "DELETE FROM messages
         WHERE EXISTS (
             SELECT 1 FROM messages AS other
             WHERE other.session_key = messages.session_key
               AND other.turn_idx = messages.turn_idx
               AND other.created_at <> messages.created_at
         )",
        [],
    )?;
    // Two appends inside the same millisecond would survive the pass above and
    // block the unique index; collapse exact step duplicates as a fallback.
    let repeated = conn.execute(
        "DELETE FROM messages
         WHERE id NOT IN (
             SELECT MIN(id) FROM messages
             GROUP BY session_key, turn_idx, step_idx
         )",
        [],
    )?;
    Ok(redundant + repeated)
}

fn serialize_steps(turn: &SessionTurn) -> Result<Vec<SerializedStep>> {
    turn.steps()
        .iter()
        .map(|step| {
            Ok(SerializedStep {
                role: step.data().role.to_string(),
                content: serde_json::to_string(step.data())
                    .context("serializing a transcript step")?,
                source_event_id: step.source_event_id().map(|id| id.0 as i64),
                sent_message_id: sent_message_id_of(step),
            })
        })
        .collect()
}

/// The platform id of the message this step delivered, if any. A step is a
/// delivery receipt exactly when it is the tool response of a `message(send)`;
/// the `message` tool owns the `"sent message {id}"` format (§8.3).
fn sent_message_id_of(step: &SessionStep) -> Option<String> {
    let responses = step.data().content.tool_responses();
    if responses.len() != 1 {
        return None;
    }

    MessageTool::sent_message_id_of(responses[0])
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::llm::{ToolCall, ToolResponse};

    use crate::channel::{Channel, DeliveryTarget};

    fn key(name: &str) -> SessionKey {
        DeliveryTarget::direct(Channel::Webui, "default", name).to_session_key("main")
    }

    async fn database() -> Database {
        Database::in_memory().await.unwrap()
    }

    /// A turn shaped like a real tool loop: user → assistant(tool_call) →
    /// tool(response) → assistant(final).
    fn turn_with_steps(source: Option<EventId>) -> SessionTurn {
        let mut steps = Vec::new();
        steps.push(SessionStep::new(ChatMessage::user("hi"), source));
        steps.push(SessionStep::new(
            ChatMessage::from(vec![ToolCall {
                call_id: "call_1".to_string(),
                fn_name: "message".to_string(),
                fn_arguments: serde_json::json!({"action": "send", "text": "yo"}),
                thought_signatures: None,
            }]),
            None,
        ));
        steps.push(SessionStep::new(
            ChatMessage::from(
                ToolResponse::new("call_1", "sent message msg_1").with_fn_name("message"),
            ),
            None,
        ));
        steps.push(SessionStep::new(ChatMessage::assistant("done"), None));

        SessionTurn::from_steps(steps)
    }

    #[tokio::test]
    async fn a_step_saved_before_the_transport_swap_still_loads() {
        // The genai-era build wrote capitalised roles and named tools as bare
        // strings. A step that does not decode drops the whole session's
        // history, so both shapes must keep working.
        let legacy = r#"{"role":"Assistant","content":[{"ToolCall":{"call_id":"call_1","fn_name":"read_media","fn_arguments":{}}}],"options":null}"#;
        let decoded: ChatMessage = serde_json::from_str(legacy).unwrap();
        assert_eq!(decoded.role, ChatRole::Assistant);
        assert_eq!(decoded.content.tool_calls()[0].fn_name, "read_media");

        let db = database().await;
        let k = key("legacy-step");
        let key = k.as_str().to_owned();
        let user = serde_json::to_string(&ChatMessage::user("hi")).unwrap();
        let assistant = serde_json::to_string(&ChatMessage::assistant("ok")).unwrap();

        db.write(move |conn| {
            for (step_idx, (role, content)) in
                [(0i64, ("User", user)), (1, ("Assistant", assistant))]
            {
                conn.execute(
                    "INSERT INTO messages
                         (session_key, turn_idx, step_idx, role, content,
                          source_event_id, sent_message_id, created_at)
                     VALUES (?1, 0, ?2, ?3, ?4, NULL, NULL, 1)",
                    params![key, step_idx, role, content],
                )?;
            }
            Ok(())
        })
        .await
        .unwrap();

        let history = db.load_history(&k).await.unwrap();
        assert_eq!(
            history.turns.len(),
            1,
            "one old step must not cost the session its history"
        );
        assert_eq!(history.turns[0].steps().len(), 2);
        assert_eq!(history.turns[0].steps()[0].data().role, ChatRole::User);
    }

    #[tokio::test]
    async fn a_turn_roundtrips_through_the_transcript() {
        let db = database().await;
        let k = key("roundtrip");

        db.append_turn(&k, &turn_with_steps(Some(EventId(7))))
            .await
            .unwrap();

        let history = db.load_history(&k).await.unwrap();
        assert_eq!(history.turns.len(), 1);

        let loaded = &history.turns[0];
        assert_eq!(loaded.steps().len(), 4);
        assert_eq!(loaded.steps()[0].data().role.to_string(), "User");
        assert_eq!(loaded.steps()[0].source_event_id(), Some(EventId(7)));
        assert_eq!(loaded.steps()[1].data().role.to_string(), "Assistant");
        assert_eq!(loaded.steps()[2].data().role.to_string(), "Tool");
        assert_eq!(loaded.steps()[3].data().role.to_string(), "Assistant");
    }

    #[tokio::test]
    async fn append_turn_at_keeps_the_event_time_separate_from_created_at() {
        let db = database().await;
        let k = key("event-at");

        db.append_turn_at(&k, &turn_with_steps(None), 1_234)
            .await
            .unwrap();

        let turns = db.load_transcript_turns(&k).await.unwrap();
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0].event_at, 1_234);
        assert_eq!(turns[0].steps.len(), 4);
    }

    #[tokio::test]
    async fn multiple_turns_load_in_order_and_keep_their_source_events() {
        let db = database().await;
        let k = key("ordered");

        db.append_turn(&k, &turn_with_steps(Some(EventId(1))))
            .await
            .unwrap();
        db.append_turn(&k, &turn_with_steps(Some(EventId(2))))
            .await
            .unwrap();

        let history = db.load_history(&k).await.unwrap();
        assert_eq!(history.turns.len(), 2);
        assert_eq!(
            history.turns[0].steps()[0].source_event_id(),
            Some(EventId(1))
        );
        assert_eq!(
            history.turns[1].steps()[0].source_event_id(),
            Some(EventId(2))
        );
    }

    #[tokio::test]
    async fn distinct_sessions_are_isolated() {
        let db = database().await;

        db.append_turn(&key("a"), &turn_with_steps(Some(EventId(1))))
            .await
            .unwrap();

        let history = db.load_history(&key("b")).await.unwrap();
        assert!(history.turns.is_empty());
    }

    #[tokio::test]
    async fn a_step_that_no_longer_deserializes_degrades_to_a_fresh_session() {
        let db = database().await;
        let k = key("drift");

        db.append_turn(&k, &turn_with_steps(Some(EventId(1))))
            .await
            .unwrap();

        let key = k.as_str().to_string();
        db.write(move |conn| {
            conn.execute(
                "UPDATE messages SET content = 'not json' WHERE session_key = ?1",
                params![key],
            )?;
            Ok(())
        })
        .await
        .unwrap();

        let history = db.load_history(&k).await.unwrap();
        assert!(history.turns.is_empty());
    }

    #[tokio::test]
    async fn a_message_send_backfills_its_sent_message_id_on_the_tool_row() {
        let db = database().await;
        let k = key("backfill");

        db.append_turn(&k, &turn_with_steps(Some(EventId(1))))
            .await
            .unwrap();

        let key = k.as_str().to_string();
        let ids = db
            .read(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT sent_message_id FROM messages
                     WHERE session_key = ?1 ORDER BY step_idx, id",
                )?;
                let rows = stmt.query_map(params![key], |row| row.get::<_, Option<String>>(0))?;
                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await
            .unwrap();

        // user → assistant(tool_call) → tool("sent message msg_1") → assistant
        assert_eq!(ids, vec![None, None, Some("msg_1".to_string()), None]);
    }

    #[tokio::test]
    async fn append_turn_allocates_the_next_index_from_the_transcript() {
        let db = database().await;
        let k = key("alloc");

        assert_eq!(db.append_turn(&k, &turn_with_steps(None)).await.unwrap(), 0);
        assert_eq!(db.append_turn(&k, &turn_with_steps(None)).await.unwrap(), 1);
        assert_eq!(db.next_turn_idx(&k).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn every_turn_loads_even_past_the_old_fifty_turn_window() {
        let db = database().await;
        let k = key("long");

        for turn in 0..60u64 {
            db.append_turn(&k, &turn_with_steps(Some(EventId(turn + 1))))
                .await
                .unwrap();
        }

        let history = db.load_history(&k).await.unwrap();
        assert_eq!(history.turns.len(), 60);
        assert_eq!(
            history.turns[59].steps()[0].source_event_id(),
            Some(EventId(60))
        );
    }

    #[tokio::test]
    async fn a_turn_that_stops_on_a_tool_call_is_not_replayed() {
        let db = database().await;
        let k = key("orphan");

        let steps = vec![
            SessionStep::new(ChatMessage::user("hi"), None),
            SessionStep::new(
                ChatMessage::from(vec![ToolCall {
                    call_id: "call_1".to_string(),
                    fn_name: "read".to_string(),
                    fn_arguments: serde_json::json!({}),
                    thought_signatures: None,
                }]),
                None,
            ),
        ];
        db.append_turn(&k, &SessionTurn::from_steps(steps))
            .await
            .unwrap();

        let history = db.load_history(&k).await.unwrap();
        assert!(
            history.turns.is_empty(),
            "a tool call without its result must not be replayed"
        );
    }

    #[tokio::test]
    async fn a_turn_appended_twice_is_dropped_on_upgrade() {
        let db = database().await;
        let k = key("repair");
        let turn = turn_with_steps(None);
        let first = db.append_turn(&k, &turn).await.unwrap();
        let steps = serialize_steps(&turn).unwrap();

        let key = k.as_str().to_owned();
        db.write(move |conn| {
            // Recreate the old allocator's output: the same turn index written
            // again by a later retry. The unique index is what v2 adds, so it
            // has to be absent for the fixture to look like a v1 table.
            conn.execute("DROP INDEX IF EXISTS messages_turn_step", [])?;
            for (step_idx, step) in steps.into_iter().enumerate() {
                conn.execute(
                    "INSERT INTO messages
                         (session_key, turn_idx, step_idx, role, content,
                          source_event_id, sent_message_id, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 2)",
                    params![
                        key,
                        first as i64,
                        step_idx as i64,
                        step.role,
                        step.content,
                        step.source_event_id,
                        step.sent_message_id,
                    ],
                )?;
            }
            conn.execute(
                "UPDATE meta SET value = '1' WHERE key = 'transcript_schema_version'",
                [],
            )?;
            Ok(())
        })
        .await
        .unwrap();

        db.init_transcript_schema().await.unwrap();

        let history = db.load_history(&k).await.unwrap();
        assert!(
            history.turns.is_empty(),
            "an ambiguous turn is dropped whole, never half-kept"
        );
        let key = k.as_str().to_owned();
        let rows: i64 = db
            .read(move |conn| {
                let rows = conn.query_row(
                    "SELECT COUNT(*) FROM messages WHERE session_key = ?1",
                    params![key],
                    |row| row.get(0),
                )?;
                Ok(rows)
            })
            .await
            .unwrap();
        assert_eq!(rows, 0);
    }
}
