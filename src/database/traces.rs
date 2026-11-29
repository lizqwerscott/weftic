//! Turn traces: the prompt/call snapshots the trajectory view reads.
//!
//! The transcript stays the authority for conversation history. These tables are
//! observability: one row per turn with the assembled prompt and every model
//! call, plus one row per router batch and the single message it produced.
//!
//! Payloads are stored as message digests (see `trace_messages`), and every list
//! after the first names only the messages it appended: a turn that repeats the
//! session's history costs the length of what changed, not a copy of the whole
//! prompt per call.

use anyhow::{Result, anyhow};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::channel::SessionKey;
use crate::database::Database;
use crate::event::Timestamp;
use crate::llm::{ChatMessage, ChatRequest, Tool};
use crate::session::history::{SessionTurn, TurnStatus};
use crate::session::metric::CallMetric;
use crate::session::trace::CallTrace;

/// One stored row, still in its on-disk JSON shape.
struct TurnMetaRow {
    session_key: String,
    turn_idx: i64,
    status: String,
    started_at: i64,
    duration_ms: i64,
    source_event_id: Option<i64>,
    input_preview: String,
    step_count: i64,
    system: Option<String>,
    carrier: Option<String>,
    tools_json: Option<String>,
    assembled_json: Option<String>,
    calls_json: Option<String>,
}

/// What the turns list needs: no payloads, so the list stays cheap.
#[derive(Debug, Clone)]
pub struct TurnTraceMeta {
    pub session_key: String,
    pub turn_idx: i64,
    pub status: String,
    pub started_at: i64,
    pub duration_ms: i64,
    pub source_event_id: Option<i64>,
    pub input_preview: String,
    pub step_count: i64,
}

/// One turn's trace, decoded back into the prompt it was recorded from.
#[derive(Debug, Clone)]
pub struct TurnTraceDetail {
    pub meta: TurnTraceMeta,
    pub system: String,
    pub carrier: String,
    pub tools: Vec<serde_json::Value>,
    pub assembled: Vec<ChatMessage>,
    pub calls: Vec<CallTrace>,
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

/// A message list as stored: the first `base` entries are the previous list's,
/// the rest are this list's own digests.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct StoredList {
    base: usize,
    hashes: Vec<String>,
}

/// The request a call was made with, minus its messages (those are a list).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredRequest {
    system: Option<String>,
    tools: Option<Vec<Tool>>,
    previous_response_id: Option<String>,
    store: Option<bool>,
}

/// One call as stored.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredCall {
    call_idx: u32,
    model: String,
    started_at: i64,
    duration_ms: u64,
    stop_reason: String,
    usage: CallMetric,
    request: StoredRequest,
    messages: StoredList,
    response: ChatMessage,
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

        let (system, carrier, tools_json, assembled_json, calls_json) = match trace {
            Some(trace) => {
                let (assembled_json, calls_json) = self.store_prompt(trace).await?;
                (
                    Some(trace.system.clone()),
                    Some(trace.carrier.clone()),
                    serde_json::to_string(&trace.tools).ok(),
                    Some(assembled_json),
                    Some(calls_json),
                )
            }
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
            tools_json,
            assembled_json,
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

    /// Store the prompt and its calls as digests plus per-list suffixes.
    ///
    /// Returns the two JSON documents that go into the row.
    async fn store_prompt(
        &self,
        trace: &crate::session::trace::TurnTrace,
    ) -> Result<(String, String)> {
        let mut refs: Vec<&ChatMessage> = Vec::new();
        let mut call_ranges: Vec<std::ops::Range<usize>> = Vec::new();
        for call in &trace.calls {
            let start = refs.len();
            refs.extend(call.request.messages.iter());
            call_ranges.push(start..refs.len());
        }
        let assembled_start = refs.len();
        refs.extend(trace.assembled.iter());

        let digests = self.remember_trace_messages(&refs).await?;
        let assembled = StoredList {
            base: 0,
            hashes: digests[assembled_start..].to_vec(),
        };

        let mut previous = assembled.hashes.clone();
        let mut stored = Vec::with_capacity(trace.calls.len());
        for (call, range) in trace.calls.iter().zip(call_ranges) {
            let hashes = digests[range].to_vec();
            let base = shared_prefix(&previous, &hashes);
            stored.push(StoredCall {
                call_idx: call.call_idx,
                model: call.model.clone(),
                started_at: call.started_at,
                duration_ms: call.duration_ms,
                stop_reason: call.stop_reason.clone(),
                usage: call.usage.clone(),
                request: StoredRequest {
                    system: call.request.system.clone(),
                    tools: call.request.tools.clone(),
                    previous_response_id: call.request.previous_response_id.clone(),
                    store: call.request.store,
                },
                messages: StoredList {
                    base,
                    hashes: hashes[base..].to_vec(),
                },
                response: call.response.clone(),
            });
            previous = hashes;
        }

        Ok((
            serde_json::to_string(&assembled)?,
            serde_json::to_string(&stored)?,
        ))
    }

    /// Rewrite traces stored before messages became digests.
    ///
    /// Each rewritten row keeps its content but stops carrying a copy of the
    /// prompt per call. Returns how many rows were rewritten, so a caller can
    /// loop until it gets zero.
    pub async fn compact_legacy_traces(&self, batch: usize) -> Result<usize> {
        let limit = batch.clamp(1, 1000) as i64;
        let rows: Vec<(String, i64)> = self
            .read(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT session_key, turn_idx FROM turn_traces
                      WHERE substr(ltrim(assembled), 1, 1) = '['
                      ORDER BY session_key, turn_idx LIMIT ?1",
                )?;
                let rows = stmt.query_map(params![limit], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                })?;
                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await?;

        let mut rewritten = 0;
        for (key, turn_idx) in rows {
            let session_key = SessionKey::from(key.as_str());
            let Some(detail) = self.turn_trace(&session_key, turn_idx).await? else {
                continue;
            };
            let trace = crate::session::trace::TurnTrace {
                system: detail.system.clone(),
                carrier: detail.carrier.clone(),
                tools: detail.tools.clone(),
                assembled: detail.assembled.clone(),
                calls: detail.calls.clone(),
            };
            let (assembled, calls) = self.store_prompt(&trace).await?;
            self.write(move |conn| {
                conn.execute(
                    "UPDATE turn_traces SET assembled = ?1, calls = ?2
                      WHERE session_key = ?3 AND turn_idx = ?4",
                    params![assembled, calls, key, turn_idx],
                )?;
                Ok(())
            })
            .await?;
            rewritten += 1;
        }
        Ok(rewritten)
    }

    /// Reclaim the space that rewriting or deleting rows freed.
    pub async fn vacuum(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch("VACUUM")?;
            Ok(())
        })
        .await
    }

    /// A session's turns, oldest first. Payloads stay on disk.
    pub async fn list_turn_traces(&self, session_key: &SessionKey) -> Result<Vec<TurnTraceMeta>> {
        let key = session_key.as_str().to_owned();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT session_key, turn_idx, status, started_at, duration_ms, source_event_id,
                        input_preview, step_count
                   FROM turn_traces WHERE session_key = ?1 ORDER BY turn_idx",
            )?;
            let rows = stmt.query_map(params![key], |row| {
                Ok(TurnTraceMeta {
                    session_key: row.get(0)?,
                    turn_idx: row.get(1)?,
                    status: row.get(2)?,
                    started_at: row.get(3)?,
                    duration_ms: row.get(4)?,
                    source_event_id: row.get(5)?,
                    input_preview: row.get(6)?,
                    step_count: row.get(7)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// One turn's trace, decoded back into the prompt and calls it recorded.
    pub async fn turn_trace(
        &self,
        session_key: &SessionKey,
        turn_idx: i64,
    ) -> Result<Option<TurnTraceDetail>> {
        let key = session_key.as_str().to_owned();
        let row = self
            .read(move |conn| {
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
            .await?;

        match row {
            Some(row) => self.decode_trace(row).await.map(Some),
            None => Ok(None),
        }
    }

    async fn decode_trace(&self, row: TurnMetaRow) -> Result<TurnTraceDetail> {
        let meta = TurnTraceMeta {
            session_key: row.session_key,
            turn_idx: row.turn_idx,
            status: row.status,
            started_at: row.started_at,
            duration_ms: row.duration_ms,
            source_event_id: row.source_event_id,
            input_preview: row.input_preview,
            step_count: row.step_count,
        };
        let tools: Vec<serde_json::Value> = parse_json(row.tools_json.as_deref());
        let system = row.system.unwrap_or_default();
        let carrier = row.carrier.unwrap_or_default();

        // Rows written before prompts became digest lists still hold whole
        // messages; they decode as they always did.
        let legacy = row
            .assembled_json
            .as_deref()
            .is_some_and(|json| json.trim_start().starts_with('['));
        if legacy {
            let assembled: Vec<ChatMessage> =
                legacy_json(row.assembled_json.as_deref(), "assembled")?;
            let calls: Vec<CallTrace> = legacy_json(row.calls_json.as_deref(), "calls")?;
            return Ok(TurnTraceDetail {
                meta,
                system,
                carrier,
                tools,
                assembled,
                calls,
            });
        }

        let assembled: StoredList = parse_json(row.assembled_json.as_deref());
        let calls: Vec<StoredCall> = parse_json(row.calls_json.as_deref());

        let mut lists = Vec::with_capacity(calls.len() + 1);
        lists.push(assembled);
        lists.extend(calls.iter().map(|call| call.messages.clone()));
        let resolved = resolve_lists(&lists)?;

        let mut wanted: Vec<String> = resolved.iter().flatten().cloned().collect();
        wanted.sort();
        wanted.dedup();
        let bodies = self.trace_message_bodies(&wanted).await?;
        let bodies: std::collections::HashMap<&str, &str> = wanted
            .iter()
            .map(String::as_str)
            .zip(bodies.iter().map(String::as_str))
            .collect();

        let messages_of = |list: &[String]| -> Result<Vec<ChatMessage>> {
            list.iter()
                .map(|digest| {
                    let body = bodies
                        .get(digest.as_str())
                        .ok_or_else(|| anyhow!("trace message {digest} is missing"))?;
                    serde_json::from_str(body).map_err(anyhow::Error::from)
                })
                .collect()
        };

        let assembled = messages_of(&resolved[0])?;
        let mut decoded = Vec::with_capacity(calls.len());
        for (call, list) in calls.iter().zip(resolved.iter().skip(1)) {
            decoded.push(CallTrace {
                call_idx: call.call_idx,
                model: call.model.clone(),
                started_at: call.started_at,
                duration_ms: call.duration_ms,
                stop_reason: call.stop_reason.clone(),
                usage: call.usage.clone(),
                request: ChatRequest {
                    system: call.request.system.clone(),
                    messages: messages_of(list)?,
                    tools: call.request.tools.clone(),
                    previous_response_id: call.request.previous_response_id.clone(),
                    store: call.request.store,
                },
                response: call.response.clone(),
            });
        }

        Ok(TurnTraceDetail {
            meta,
            system,
            carrier,
            tools,
            assembled,
            calls: decoded,
        })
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

/// How many leading digests two lists share.
fn shared_prefix(previous: &[String], current: &[String]) -> usize {
    previous
        .iter()
        .zip(current)
        .take_while(|(a, b)| a == b)
        .count()
}

/// Turn stored lists back into whole digest lists.
fn resolve_lists(lists: &[StoredList]) -> Result<Vec<Vec<String>>> {
    let mut resolved: Vec<Vec<String>> = Vec::with_capacity(lists.len());
    let mut previous: Vec<String> = Vec::new();
    for list in lists {
        if list.base > previous.len() {
            return Err(anyhow!(
                "stored message list names {} inherited messages, but the list before it has {}",
                list.base,
                previous.len()
            ));
        }
        let mut current = previous[..list.base].to_vec();
        current.extend(list.hashes.iter().cloned());
        resolved.push(current.clone());
        previous = current;
    }
    Ok(resolved)
}

/// Decode a column written before digests. A row we cannot read is an error,
/// not an empty trace: silently dropping it would lose the only copy.
fn legacy_json<T: Default + serde::de::DeserializeOwned>(
    json: Option<&str>,
    column: &str,
) -> Result<T> {
    let Some(json) = json else {
        return Ok(T::default());
    };
    serde_json::from_str(json)
        .map_err(|error| anyhow!("legacy trace column {column} does not decode: {error}"))
}

fn parse_json<T: Default + serde::de::DeserializeOwned>(json: Option<&str>) -> T {
    json.and_then(|json| serde_json::from_str(json).ok())
        .unwrap_or_default()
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
    use crate::channel::{Channel, DeliveryTarget};
    use crate::event::EventId;
    use crate::llm::{ChatMessage, ChatRequest};
    use crate::session::history::SessionTurn;
    use crate::session::metric::StopKind;
    use crate::session::trace::{CallTrace, TurnTrace};

    fn key(name: &str) -> SessionKey {
        DeliveryTarget::direct(Channel::Webui, "default", name).to_session_key("main")
    }

    fn metric(call_idx: u32) -> CallMetric {
        CallMetric {
            call_idx,
            prompt_tokens: 10,
            completion_tokens: 2,
            cached_tokens: 0,
            reasoning_tokens: 0,
            model: "m".to_owned(),
            stop_reason: StopKind::Completed,
        }
    }

    fn call(idx: u32, messages: Vec<ChatMessage>) -> CallTrace {
        CallTrace {
            call_idx: idx,
            model: "m".to_owned(),
            started_at: 1_700_000_000_000 + idx as i64,
            duration_ms: 5,
            stop_reason: "completed".to_owned(),
            usage: metric(idx),
            request: ChatRequest {
                system: Some("you are the router".to_owned()),
                messages,
                tools: None,
                previous_response_id: Some(format!("resp_{idx}")),
                store: Some(false),
            },
            response: ChatMessage::assistant("done"),
        }
    }

    fn turn(assembled: Vec<ChatMessage>, calls: Vec<CallTrace>) -> SessionTurn {
        SessionTurn::new(
            &ChatRequest::from_messages(assembled.clone()),
            Some(EventId(3)),
            TurnStatus::Complete,
            Vec::new(),
        )
        .with_trace(Some(TurnTrace {
            system: "you are the router".to_owned(),
            carrier: "[thread] qq:group".to_owned(),
            tools: vec![serde_json::json!({ "name": "message" })],
            assembled,
            calls,
        }))
    }

    async fn stored(db: &Database, k: &SessionKey) -> (String, String) {
        let key = k.as_str().to_owned();
        db.read(move |conn| {
            let (assembled, calls) = conn.query_row(
                "SELECT assembled, calls FROM turn_traces WHERE session_key = ?1 AND turn_idx = 0",
                params![key],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )?;
            Ok((assembled, calls))
        })
        .await
        .unwrap()
    }

    async fn stored_message_count(db: &Database) -> i64 {
        db.read(|conn| {
            let count =
                conn.query_row("SELECT COUNT(*) FROM trace_messages", [], |row| row.get(0))?;
            Ok(count)
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_turn_trace_roundtrips_with_its_calls() {
        let db = Database::in_memory().await.unwrap();
        let k = key("trace");
        let assembled = vec![ChatMessage::user("fix CI"), ChatMessage::assistant("on it")];
        let calls = vec![call(0, assembled[..1].to_vec()), call(1, assembled.clone())];

        db.append_turn_meta(&k, 0, &turn(assembled.clone(), calls.clone()))
            .await
            .unwrap();

        let detail = db.turn_trace(&k, 0).await.unwrap().expect("trace stored");
        assert_eq!(detail.meta.status, "complete");
        assert_eq!(detail.meta.source_event_id, Some(3));
        assert_eq!(detail.system, "you are the router");
        assert_eq!(detail.carrier, "[thread] qq:group");
        assert_eq!(detail.tools, vec![serde_json::json!({ "name": "message" })]);
        assert_eq!(
            serde_json::to_string(&detail.assembled).unwrap(),
            serde_json::to_string(&assembled).unwrap(),
            "the assembled prompt must come back exactly as it went in"
        );
        assert_eq!(
            serde_json::to_string(&detail.calls).unwrap(),
            serde_json::to_string(&calls).unwrap(),
            "every call must come back with its own request"
        );

        let rows = db.list_turn_traces(&k).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].step_count, 2,
            "the turn's steps are the messages it was built from"
        );
        assert_eq!(rows[0].duration_ms, 5);
    }

    #[tokio::test]
    async fn a_repeated_prompt_is_stored_as_a_suffix() {
        let db = Database::in_memory().await.unwrap();
        let k = key("repeat");
        let long = "x".repeat(2000);
        let assembled = vec![ChatMessage::user(long.as_str())];
        let calls = vec![
            call(0, assembled.clone()),
            call(1, assembled.clone()),
            call(2, assembled.clone()),
        ];
        let full = serde_json::to_string(&calls).unwrap().len();

        db.append_turn_meta(&k, 0, &turn(assembled.clone(), calls.clone()))
            .await
            .unwrap();

        let (_, calls_json) = stored(&db, &k).await;
        assert!(
            calls_json.len() < full / 3,
            "three identical calls stored {} bytes against {full} bytes of JSON",
            calls_json.len()
        );
        assert_eq!(
            stored_message_count(&db).await,
            1,
            "the same message must be stored once, not once per call"
        );

        let detail = db.turn_trace(&k, 0).await.unwrap().unwrap();
        assert_eq!(
            serde_json::to_string(&detail.calls).unwrap(),
            serde_json::to_string(&calls).unwrap(),
            "the suffixes must rebuild each call's full request"
        );
    }

    #[tokio::test]
    async fn a_trace_written_before_digests_still_reads() {
        let db = Database::in_memory().await.unwrap();
        let k = key("legacy");
        let assembled = serde_json::to_string(&vec![ChatMessage::user("legacy prompt")]).unwrap();
        let calls = serde_json::to_string(&Vec::<CallTrace>::new()).unwrap();
        let key = k.as_str().to_owned();

        db.write(move |conn| {
            conn.execute(
                "INSERT INTO turn_traces
                   (session_key, turn_idx, status, started_at, duration_ms, source_event_id,
                    input_preview, step_count, system, carrier, tools, assembled, calls)
                 VALUES (?1, 0, 'complete', 1, 2, NULL, 'legacy prompt', 1, 'sys', 'car',
                         '[]', ?2, ?3)",
                params![key, assembled, calls],
            )?;
            Ok(())
        })
        .await
        .unwrap();

        let detail = db.turn_trace(&k, 0).await.unwrap().unwrap();
        assert_eq!(detail.system, "sys");
        assert_eq!(detail.assembled.len(), 1);
        assert_eq!(detail.assembled[0].content.texts(), vec!["legacy prompt"]);
        assert!(detail.calls.is_empty());
    }

    #[tokio::test]
    async fn a_trace_from_before_the_transport_swap_still_reads_and_compacts() {
        // Written by the genai-era build: capitalised roles and tool names as
        // bare strings. Both must keep decoding, or a deploy would silently
        // drop the history users can still see in the webui.
        let db = Database::in_memory().await.unwrap();
        let k = key("old-shapes");
        let assembled = r#"[{"role":"User","content":[{"Text":"legacy prompt"}],"options":null}]"#;
        let calls = r#"[{"call_idx":0,"model":"deepseek-flash","started_at":1,"duration_ms":2,"stop_reason":"tool_call","usage":{"call_idx":0,"prompt_tokens":1,"completion_tokens":1,"cached_tokens":0,"reasoning_tokens":0,"model":"deepseek-flash","stop_reason":"tool_call"},"request":{"system":null,"messages":[{"role":"User","content":[{"Text":"legacy prompt"}],"options":null}],"tools":[{"name":"read_media","description":"d","schema":{}}]},"response":{"role":"Assistant","content":[{"ToolCall":{"call_id":"c1","fn_name":"read_media","fn_arguments":{}}}],"options":null}}]"#;
        let key = k.as_str().to_owned();

        db.write(move |conn| {
            conn.execute(
                "INSERT INTO turn_traces
                   (session_key, turn_idx, status, started_at, duration_ms, source_event_id,
                    input_preview, step_count, system, carrier, tools, assembled, calls)
                 VALUES (?1, 0, 'complete', 1, 2, NULL, 'legacy prompt', 1, 'sys', 'car',
                         '[]', ?2, ?3)",
                params![key, assembled, calls],
            )?;
            Ok(())
        })
        .await
        .unwrap();

        let detail = db.turn_trace(&k, 0).await.unwrap().unwrap();
        assert_eq!(detail.assembled[0].role, crate::llm::ChatRole::User);
        assert_eq!(detail.calls.len(), 1);
        assert_eq!(
            detail.calls[0].request.messages[0].role,
            crate::llm::ChatRole::User
        );
        let tool = &detail.calls[0].request.tools.as_ref().unwrap()[0];
        assert_eq!(tool.name.as_str(), "read_media");

        assert_eq!(db.compact_legacy_traces(10).await.unwrap(), 1);
        let again = db.turn_trace(&k, 0).await.unwrap().unwrap();
        assert_eq!(
            serde_json::to_string(&again.calls).unwrap(),
            serde_json::to_string(&detail.calls).unwrap(),
            "compaction keeps the trace it read"
        );
    }

    #[tokio::test]
    async fn a_legacy_row_is_rewritten_in_place() {
        let db = Database::in_memory().await.unwrap();
        let k = key("compact");
        let long = "y".repeat(2000);
        let assembled = vec![ChatMessage::user(long.as_str())];
        let calls = vec![
            call(0, assembled.clone()),
            call(1, assembled.clone()),
            call(2, assembled.clone()),
        ];
        let full_calls = serde_json::to_string(&calls).unwrap();
        let legacy_assembled = serde_json::to_string(&assembled).unwrap();
        let key = k.as_str().to_owned();

        db.write(move |conn| {
            conn.execute(
                "INSERT INTO turn_traces
                   (session_key, turn_idx, status, started_at, duration_ms, source_event_id,
                    input_preview, step_count, system, carrier, tools, assembled, calls)
                 VALUES (?1, 0, 'complete', 1, 2, NULL, 'y', 1, 'sys', 'car',
                         '[]', ?2, ?3)",
                params![key, legacy_assembled, full_calls],
            )?;
            Ok(())
        })
        .await
        .unwrap();

        let (before_assembled, before_calls) = stored(&db, &k).await;
        assert!(before_assembled.starts_with('['), "the row starts legacy");

        assert_eq!(db.compact_legacy_traces(10).await.unwrap(), 1);
        let (after_assembled, after_calls) = stored(&db, &k).await;
        assert!(
            after_assembled.starts_with('{'),
            "the row now names its messages by digest: {after_assembled}"
        );
        assert!(
            after_calls.len() < before_calls.len() / 3,
            "three identical calls shrank from {} to {} bytes",
            before_calls.len(),
            after_calls.len()
        );

        let detail = db.turn_trace(&k, 0).await.unwrap().unwrap();
        assert_eq!(
            serde_json::to_string(&detail.calls).unwrap(),
            serde_json::to_string(&calls).unwrap(),
            "compaction must not change what the trace says"
        );

        assert_eq!(
            db.compact_legacy_traces(10).await.unwrap(),
            0,
            "a compacted row is not picked up again"
        );
    }

    #[test]
    fn a_list_may_not_inherit_more_than_the_one_before_it() {
        let lists = vec![
            StoredList {
                base: 0,
                hashes: vec!["a".to_owned()],
            },
            StoredList {
                base: 3,
                hashes: Vec::new(),
            },
        ];

        let error = resolve_lists(&lists).unwrap_err();
        assert_eq!(
            error.to_string(),
            "stored message list names 3 inherited messages, but the list before it has 1"
        );
    }
}
