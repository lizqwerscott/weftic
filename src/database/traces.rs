//! Turn traces: the prompt/call snapshots the trajectory view reads.
//!
//! The transcript stays the authority for conversation history. These tables are
//! observability: one row per turn with the assembled prompt and every model
//! call, plus one row per router batch and the single message it produced.

use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use crate::channel::SessionKey;
use crate::database::Database;
use crate::event::Timestamp;
use crate::session::history::{SessionTurn, TurnStatus};

/// One stored turn trace. JSON payloads stay as text; the webui decodes them.
#[derive(Debug, Clone)]
pub struct TurnMetaRow {
    pub session_key: String,
    pub turn_idx: i64,
    pub status: String,
    pub started_at: i64,
    pub duration_ms: i64,
    pub source_event_id: Option<i64>,
    pub input_preview: String,
    pub step_count: i64,
    pub system: Option<String>,
    pub carrier: Option<String>,
    pub tools_json: Option<String>,
    pub assembled_json: Option<String>,
    pub calls_json: Option<String>,
}

/// Aggregate counters for one session row.
#[derive(Debug, Clone, Copy)]
pub struct SessionStats {
    pub turn_count: usize,
    pub last_active: Option<i64>,
}

/// One router batch: what it consumed and the one message it sent.
#[derive(Debug, Clone)]
pub struct RouterBatchRow {
    pub id: i64,
    pub at: i64,
    pub event_count: usize,
    pub report_count: usize,
    pub outbound: String,
    pub model: String,
}

impl Database {
    pub(crate) async fn init_traces_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS turn_traces (
                     session_key     TEXT NOT NULL,
                     turn_idx        INTEGER NOT NULL,
                     status          TEXT NOT NULL,
                     started_at      INTEGER NOT NULL,
                     duration_ms     INTEGER NOT NULL,
                     source_event_id INTEGER,
                     input_preview   TEXT NOT NULL,
                     step_count      INTEGER NOT NULL,
                     system          TEXT,
                     carrier         TEXT,
                     tools           TEXT,
                     assembled       TEXT,
                     calls           TEXT,
                     PRIMARY KEY (session_key, turn_idx)
                 );
                 CREATE TABLE IF NOT EXISTS router_batches (
                     id           INTEGER PRIMARY KEY AUTOINCREMENT,
                     at           INTEGER NOT NULL,
                     event_count  INTEGER NOT NULL,
                     report_count INTEGER NOT NULL,
                     outbound     TEXT NOT NULL,
                     model        TEXT NOT NULL
                 );",
            )?;
            Ok(())
        })
        .await
    }

    /// Persist one turn's trace beside its transcript rows.
    pub async fn append_turn_meta(
        &self,
        session_key: &SessionKey,
        turn_idx: usize,
        turn: &SessionTurn,
    ) -> Result<()> {
        let trace = turn.trace();
        let calls = trace
            .map(|trace| trace.calls.as_slice())
            .unwrap_or_default();
        let started_at = calls
            .first()
            .map(|call| call.started_at)
            .unwrap_or_else(|| Timestamp::now().as_millis());
        let duration_ms = calls
            .iter()
            .map(|call| call.duration_ms as i64)
            .max()
            .unwrap_or(0);

        let status = match turn.status() {
            TurnStatus::Complete => "complete",
            TurnStatus::Failed(_) => "failed",
            TurnStatus::InFlight => "running",
        };

        let source_event_id = turn
            .steps()
            .first()
            .and_then(|step| step.source_event_id())
            .map(|id| id.0 as i64);

        let input_preview = turn
            .steps()
            .iter()
            .find(|step| step.data().role.to_string() == "User")
            .map(|step| step.data().content.texts().join(" "))
            .unwrap_or_default();

        let (system, carrier, tools, assembled, calls_json) = match trace {
            Some(trace) => (
                Some(trace.system.clone()),
                Some(trace.carrier.clone()),
                serde_json::to_string(&trace.tools).ok(),
                serde_json::to_string(&trace.assembled).ok(),
                serde_json::to_string(&trace.calls).ok(),
            ),
            None => (None, None, None, None, None),
        };

        let row = TurnMetaRow {
            session_key: session_key.as_str().to_owned(),
            turn_idx: turn_idx as i64,
            status: status.to_owned(),
            started_at,
            duration_ms,
            source_event_id,
            input_preview: truncate(&input_preview, 300),
            step_count: turn.steps().len() as i64,
            system,
            carrier,
            tools_json: tools,
            assembled_json: assembled,
            calls_json,
        };

        self.write(move |conn| {
            conn.execute(
                "INSERT OR REPLACE INTO turn_traces
                   (session_key, turn_idx, status, started_at, duration_ms, source_event_id,
                    input_preview, step_count, system, carrier, tools, assembled, calls)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                params![
                    row.session_key,
                    row.turn_idx,
                    row.status,
                    row.started_at,
                    row.duration_ms,
                    row.source_event_id,
                    row.input_preview,
                    row.step_count,
                    row.system,
                    row.carrier,
                    row.tools_json,
                    row.assembled_json,
                    row.calls_json,
                ],
            )?;
            Ok(())
        })
        .await
    }

    /// The next unused turn index for a session that has traces but no
    /// transcript (the stateless Ticket Router).
    pub async fn next_trace_turn(&self, session_key: &SessionKey) -> Result<usize> {
        let key = session_key.as_str().to_owned();
        self.read(move |conn| {
            let next: i64 = conn.query_row(
                "SELECT COALESCE(MAX(turn_idx) + 1, 0) FROM turn_traces WHERE session_key = ?1",
                params![key],
                |row| row.get(0),
            )?;
            Ok(usize::try_from(next).unwrap_or(0))
        })
        .await
    }

    /// A session's turns with their traces, oldest first.
    pub async fn list_turn_traces(&self, session_key: &SessionKey) -> Result<Vec<TurnMetaRow>> {
        let key = session_key.as_str().to_owned();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT session_key, turn_idx, status, started_at, duration_ms, source_event_id,
                        input_preview, step_count, system, carrier, tools, assembled, calls
                   FROM turn_traces WHERE session_key = ?1 ORDER BY turn_idx",
            )?;
            let rows = stmt.query_map(params![key], |row| {
                Ok(TurnMetaRow {
                    session_key: row.get(0)?,
                    turn_idx: row.get(1)?,
                    status: row.get(2)?,
                    started_at: row.get(3)?,
                    duration_ms: row.get(4)?,
                    source_event_id: row.get(5)?,
                    input_preview: row.get(6)?,
                    step_count: row.get(7)?,
                    system: row.get(8)?,
                    carrier: row.get(9)?,
                    tools_json: row.get(10)?,
                    assembled_json: row.get(11)?,
                    calls_json: row.get(12)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn turn_trace(
        &self,
        session_key: &SessionKey,
        turn_idx: i64,
    ) -> Result<Option<TurnMetaRow>> {
        let key = session_key.as_str().to_owned();
        self.read(move |conn| {
            conn.query_row(
                "SELECT session_key, turn_idx, status, started_at, duration_ms, source_event_id,
                        input_preview, step_count, system, carrier, tools, assembled, calls
                   FROM turn_traces WHERE session_key = ?1 AND turn_idx = ?2",
                params![key, turn_idx],
                |row| {
                    Ok(TurnMetaRow {
                        session_key: row.get(0)?,
                        turn_idx: row.get(1)?,
                        status: row.get(2)?,
                        started_at: row.get(3)?,
                        duration_ms: row.get(4)?,
                        source_event_id: row.get(5)?,
                        input_preview: row.get(6)?,
                        step_count: row.get(7)?,
                        system: row.get(8)?,
                        carrier: row.get(9)?,
                        tools_json: row.get(10)?,
                        assembled_json: row.get(11)?,
                        calls_json: row.get(12)?,
                    })
                },
            )
            .optional()
            .map_err(anyhow::Error::from)
        })
        .await
    }

    /// The keys that have any persisted history, newest activity first.
    pub async fn session_keys(&self) -> Result<Vec<String>> {
        self.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT session_key FROM messages
                 UNION SELECT session_key FROM turn_traces
                 UNION SELECT session_key FROM worker_state
                 UNION SELECT session_key FROM workers
                 UNION SELECT session_key FROM call_metrics",
            )?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Turn count and last activity for one session, across transcript,
    /// traces and call metrics.
    pub async fn session_stats(&self, session_key: &SessionKey) -> Result<SessionStats> {
        let key = session_key.as_str().to_owned();
        self.read(move |conn| {
            let message_turns: i64 = conn.query_row(
                "SELECT COALESCE(MAX(turn_idx) + 1, 0) FROM messages WHERE session_key = ?1",
                params![key],
                |row| row.get(0),
            )?;
            let trace_turns: i64 = conn.query_row(
                "SELECT COALESCE(MAX(turn_idx) + 1, 0) FROM turn_traces WHERE session_key = ?1",
                params![key],
                |row| row.get(0),
            )?;
            let last_active: Option<i64> = conn.query_row(
                "SELECT MAX(ts) FROM (
                     SELECT created_at AS ts FROM messages WHERE session_key = ?1
                     UNION ALL
                     SELECT created_at AS ts FROM call_metrics WHERE session_key = ?1
                     UNION ALL
                     SELECT started_at + duration_ms AS ts FROM turn_traces WHERE session_key = ?1
                 )",
                params![key],
                |row| row.get(0),
            )?;
            Ok(SessionStats {
                turn_count: message_turns.max(trace_turns) as usize,
                last_active,
            })
        })
        .await
    }

    pub async fn append_router_batch(&self, batch: &RouterBatchRow) -> Result<()> {
        let batch = batch.clone();
        self.write(move |conn| {
            conn.execute(
                "INSERT INTO router_batches (at, event_count, report_count, outbound, model)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    batch.at,
                    batch.event_count as i64,
                    batch.report_count as i64,
                    batch.outbound,
                    batch.model,
                ],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn recent_router_batches(&self, limit: usize) -> Result<Vec<RouterBatchRow>> {
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, at, event_count, report_count, outbound, model
                   FROM router_batches ORDER BY id DESC LIMIT ?1",
            )?;
            let rows = stmt.query_map(params![limit as i64], |row| {
                Ok(RouterBatchRow {
                    id: row.get(0)?,
                    at: row.get(1)?,
                    event_count: row.get::<_, i64>(2)? as usize,
                    report_count: row.get::<_, i64>(3)? as usize,
                    outbound: row.get(4)?,
                    model: row.get(5)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }
}

fn truncate(text: &str, max: usize) -> String {
    let text = text.trim();
    if text.chars().count() <= max {
        return text.to_owned();
    }
    text.chars().take(max).collect::<String>() + "…"
}

#[cfg(test)]
mod tests {
    use super::*;
    use genai::chat::ChatMessage;

    use crate::channel::{Channel, DeliveryTarget};
    use crate::event::EventId;

    fn key(name: &str) -> SessionKey {
        DeliveryTarget::direct(Channel::Webui, "default", name).to_session_key("main")
    }

    #[tokio::test]
    async fn a_turn_trace_roundtrips_with_its_calls() {
        let db = Database::in_memory().await.unwrap();
        let k = key("trace");
        let mut turn = SessionTurn::new(
            &genai::chat::ChatRequest::from_messages(vec![ChatMessage::user("fix CI")]),
            Some(EventId(3)),
            TurnStatus::Complete,
            Vec::new(),
        );
        turn = turn.with_trace(Some(crate::session::trace::TurnTrace {
            system: "you are the router".to_owned(),
            carrier: "[thread] x".to_owned(),
            tools: vec![serde_json::json!({"name": "message"})],
            assembled: vec![ChatMessage::user("fix CI")],
            calls: Vec::new(),
        }));

        db.append_turn_meta(&k, 0, &turn).await.unwrap();
        let rows = db.list_turn_traces(&k).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].status, "complete");
        assert_eq!(rows[0].source_event_id, Some(3));
        assert!(rows[0].system.as_deref().unwrap().contains("router"));
    }
}
