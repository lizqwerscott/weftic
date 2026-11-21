//! The `call_metrics` table: append-only, one row per model call.
//!
//! Written for statistics only — the runtime budget reads its anchor from
//! memory, so nothing here is ever read back while a turn is running.

use anyhow::Result;
use rusqlite::params;

use crate::channel::SessionKey;
use crate::database::Database;
use crate::event::Timestamp;
use crate::session::metric::CallMetric;

/// Token totals over any set of calls; the webui sums these into cards.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct UsageTotals {
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub cached_tokens: u64,
    pub reasoning_tokens: u64,
    pub calls: u64,
}

/// One persisted model call, read back for the trajectory view.
#[derive(Debug, Clone)]
pub struct CallMetricRow {
    pub turn_idx: i64,
    pub call_idx: u32,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub cached_tokens: u64,
    pub reasoning_tokens: u64,
    pub model: String,
    pub stop_reason: String,
    pub created_at: i64,
}

impl Database {
    pub(crate) async fn init_call_metrics_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS call_metrics (
                     session_key       TEXT NOT NULL,
                     turn_idx          INTEGER NOT NULL,
                     call_idx          INTEGER NOT NULL,
                     prompt_tokens     INTEGER NOT NULL,
                     completion_tokens INTEGER NOT NULL,
                     cached_tokens     INTEGER NOT NULL,
                     reasoning_tokens  INTEGER NOT NULL,
                     model             TEXT NOT NULL,
                     stop_reason       TEXT NOT NULL,
                     created_at        INTEGER NOT NULL,
                     UNIQUE(session_key, turn_idx, call_idx)
                 );
                 CREATE INDEX IF NOT EXISTS call_metrics_session
                     ON call_metrics(session_key, turn_idx, call_idx);",
            )?;

            Ok(())
        })
        .await
    }

    /// Append one row per model call. Best-effort telemetry: the caller logs a
    /// warning and carries on if this fails, so a write error never fails a turn.
    pub async fn append_call_metrics(
        &self,
        session_key: &SessionKey,
        turn_idx: usize,
        calls: &[CallMetric],
    ) -> Result<()> {
        if calls.is_empty() {
            return Ok(());
        }

        let key = session_key.as_str().to_string();
        let turn_idx = turn_idx as i64;
        let rows = calls.to_vec();
        let now = Timestamp::now().as_millis();

        self.write(move |conn| {
            let tx = conn.transaction()?;
            for call in &rows {
                tx.execute(
                    "INSERT INTO call_metrics
                         (session_key, turn_idx, call_idx, prompt_tokens, completion_tokens,
                          cached_tokens, reasoning_tokens, model, stop_reason, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                    params![
                        key,
                        turn_idx,
                        call.call_idx as i64,
                        call.prompt_tokens as i64,
                        call.completion_tokens as i64,
                        call.cached_tokens as i64,
                        call.reasoning_tokens as i64,
                        call.model.as_str(),
                        call.stop_reason.as_str(),
                        now
                    ],
                )?;
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }
}

impl Database {
    /// Token totals across every recorded call.
    pub async fn total_usage(&self) -> Result<UsageTotals> {
        self.read(|conn| {
            let totals = conn.query_row(
                "SELECT COALESCE(SUM(prompt_tokens), 0), COALESCE(SUM(completion_tokens), 0),
                        COALESCE(SUM(cached_tokens), 0), COALESCE(SUM(reasoning_tokens), 0),
                        COUNT(*)
                   FROM call_metrics",
                [],
                |row| {
                    Ok(UsageTotals {
                        prompt_tokens: row.get::<_, i64>(0)? as u64,
                        completion_tokens: row.get::<_, i64>(1)? as u64,
                        cached_tokens: row.get::<_, i64>(2)? as u64,
                        reasoning_tokens: row.get::<_, i64>(3)? as u64,
                        calls: row.get::<_, i64>(4)? as u64,
                    })
                },
            )?;
            Ok(totals)
        })
        .await
    }

    /// Token totals for one session.
    pub async fn session_usage(&self, key: &SessionKey) -> Result<UsageTotals> {
        let key = key.as_str().to_owned();
        self.read(move |conn| {
            let totals = conn.query_row(
                "SELECT COALESCE(SUM(prompt_tokens), 0), COALESCE(SUM(completion_tokens), 0),
                        COALESCE(SUM(cached_tokens), 0), COALESCE(SUM(reasoning_tokens), 0),
                        COUNT(*)
                   FROM call_metrics WHERE session_key = ?1",
                params![key],
                |row| {
                    Ok(UsageTotals {
                        prompt_tokens: row.get::<_, i64>(0)? as u64,
                        completion_tokens: row.get::<_, i64>(1)? as u64,
                        cached_tokens: row.get::<_, i64>(2)? as u64,
                        reasoning_tokens: row.get::<_, i64>(3)? as u64,
                        calls: row.get::<_, i64>(4)? as u64,
                    })
                },
            )?;
            Ok(totals)
        })
        .await
    }

    /// One session's calls, oldest first.
    pub async fn session_calls(&self, key: &SessionKey) -> Result<Vec<CallMetricRow>> {
        let key = key.as_str().to_owned();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT turn_idx, call_idx, prompt_tokens, completion_tokens, cached_tokens,
                        reasoning_tokens, model, stop_reason, created_at
                   FROM call_metrics WHERE session_key = ?1
                  ORDER BY turn_idx, call_idx",
            )?;
            let rows = stmt.query_map(params![key], |row| {
                Ok(CallMetricRow {
                    turn_idx: row.get(0)?,
                    call_idx: row.get::<_, i64>(1)? as u32,
                    prompt_tokens: row.get::<_, i64>(2)? as u64,
                    completion_tokens: row.get::<_, i64>(3)? as u64,
                    cached_tokens: row.get::<_, i64>(4)? as u64,
                    reasoning_tokens: row.get::<_, i64>(5)? as u64,
                    model: row.get(6)?,
                    stop_reason: row.get(7)?,
                    created_at: row.get(8)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }
}

#[cfg(test)]
impl Database {
    /// Test-only read-back: how many `call_metrics` rows a session holds. The
    /// runtime never reads this table, so there is no production accessor.
    pub(crate) async fn call_metric_count(&self, key: &SessionKey) -> usize {
        let key = key.as_str().to_string();
        self.read(move |conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM call_metrics WHERE session_key = ?1",
                params![key],
                |row| row.get(0),
            )?;
            Ok(count as usize)
        })
        .await
        .unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::channel::{Channel, DeliveryTarget};
    use crate::session::metric::StopKind;

    fn key(name: &str) -> SessionKey {
        DeliveryTarget::direct(Channel::Webui, "default", name).to_session_key("main")
    }

    fn metric(call_idx: u32, prompt_tokens: u64, completion_tokens: u64) -> CallMetric {
        CallMetric {
            call_idx,
            prompt_tokens,
            completion_tokens,
            cached_tokens: 0,
            reasoning_tokens: 0,
            model: "m".to_string(),
            stop_reason: StopKind::Completed,
        }
    }

    /// `(turn_idx, call_idx, prompt_tokens, completion_tokens)`, oldest first.
    async fn stored(db: &Database, key: &SessionKey) -> Vec<(i64, i64, i64, i64)> {
        let key = key.as_str().to_string();
        db.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT turn_idx, call_idx, prompt_tokens, completion_tokens
                 FROM call_metrics
                 WHERE session_key = ?1
                 ORDER BY turn_idx, call_idx",
            )?;
            let rows = stmt.query_map(params![key], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
        .unwrap()
    }

    /// `(cached_tokens, reasoning_tokens, model, stop_reason)` of the first row.
    async fn detail(db: &Database, key: &SessionKey) -> (i64, i64, String, String) {
        let key = key.as_str().to_string();
        db.read(move |conn| {
            conn.query_row(
                "SELECT cached_tokens, reasoning_tokens, model, stop_reason
                 FROM call_metrics WHERE session_key = ?1
                 ORDER BY turn_idx, call_idx LIMIT 1",
                params![key],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .map_err(anyhow::Error::from)
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_turn_roundtrips_one_row_per_call() {
        let db = Database::in_memory().await.unwrap();
        let k = key("roundtrip");

        db.append_call_metrics(&k, 0, &[metric(0, 13100, 90), metric(1, 14090, 220)])
            .await
            .unwrap();

        assert_eq!(
            stored(&db, &k).await,
            vec![(0, 0, 13100, 90), (0, 1, 14090, 220)]
        );
    }

    #[tokio::test]
    async fn a_row_keeps_its_cache_model_and_stop_reason() {
        let db = Database::in_memory().await.unwrap();
        let k = key("detail");

        let heavy = CallMetric {
            call_idx: 0,
            prompt_tokens: 8000,
            completion_tokens: 4096,
            cached_tokens: 7500,
            reasoning_tokens: 1024,
            model: "deepseek-reasoner".to_string(),
            stop_reason: StopKind::MaxTokens,
        };
        db.append_call_metrics(&k, 0, &[heavy]).await.unwrap();

        assert_eq!(
            detail(&db, &k).await,
            (
                7500,
                1024,
                "deepseek-reasoner".to_string(),
                "max_tokens".to_string()
            )
        );
    }

    #[tokio::test]
    async fn turns_append_beside_each_other() {
        let db = Database::in_memory().await.unwrap();
        let k = key("ordered");

        db.append_call_metrics(&k, 0, &[metric(0, 100, 10)])
            .await
            .unwrap();
        db.append_call_metrics(&k, 1, &[metric(0, 200, 20)])
            .await
            .unwrap();

        assert_eq!(
            stored(&db, &k).await,
            vec![(0, 0, 100, 10), (1, 0, 200, 20)]
        );
    }

    #[tokio::test]
    async fn an_empty_batch_writes_nothing() {
        let db = Database::in_memory().await.unwrap();
        let k = key("empty");

        db.append_call_metrics(&k, 0, &[]).await.unwrap();

        assert!(stored(&db, &k).await.is_empty());
    }

    #[tokio::test]
    async fn distinct_sessions_are_isolated() {
        let db = Database::in_memory().await.unwrap();

        db.append_call_metrics(&key("a"), 0, &[metric(0, 100, 10)])
            .await
            .unwrap();

        assert!(stored(&db, &key("b")).await.is_empty());
    }
}
