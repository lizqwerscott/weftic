//! Memory segments: closed windows of a scope's log, distilled once and frozen.
//!
//! `events` stays the truth. A segment is a derived row over a contiguous event
//! id range plus a cursor that remembers the highest id already folded in, so a
//! restart resumes where distillation stopped instead of redoing the log.

use anyhow::{Context, Result};
use rusqlite::{OptionalExtension, params, params_from_iter};
use std::collections::{HashMap, HashSet};

use crate::database::Database;
use crate::database::events::StoredEvent;
use crate::event::{EventId, Timestamp};

/// A segment the model can read; the digest is the JSON it was distilled into.
pub const STATUS_OK: &str = "ok";
/// A distill attempt that failed. The cursor does not move, so the window is
/// retried; only the newest failure per window is kept.
pub const STATUS_FAILED: &str = "failed";

/// One frozen summary of `[event_lo, event_hi]` inside one scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    pub id: i64,
    pub scope: String,
    pub event_lo: i64,
    pub event_hi: i64,
    /// The distilled JSON: summary, decisions, open loops, people, cues.
    pub digest: String,
    pub model: String,
    pub prompt_ver: String,
    pub status: String,
    pub created_at: i64,
}

impl Segment {
    /// How the model refers to this segment, e.g. `s12`.
    pub fn handle(&self) -> String {
        format!("s{}", self.id)
    }
}

/// One row to write into `memory_segments`.
#[derive(Debug, Clone)]
pub struct NewSegment<'a> {
    pub scope: &'a str,
    pub event_lo: i64,
    pub event_hi: i64,
    /// The distilled JSON, or the error text of a failed attempt.
    pub digest: &'a str,
    pub model: &'a str,
    pub prompt_ver: &'a str,
    pub status: &'a str,
    /// What a word search should match: the digest flattened to plain text.
    /// Only a successful segment is indexed.
    pub search: &'a str,
}

/// One stable fact about one person. Rows are stored per platform ref, but a
/// claim makes the refs one person: reads expand `person_links`, merge the
/// rows and dedupe on `fact_key`, so claiming never shows a fact twice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonFactRecord {
    pub actor_ref: String,
    pub fact: String,
    /// The segment the fact was last confirmed in.
    pub segment_id: i64,
    pub updated_at: i64,
}

/// What the webui shows for one scope: cursor progress plus segment counts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeMemory {
    pub scope: String,
    pub last_event_id: i64,
    pub last_distilled_at: i64,
    /// Events after the cursor, which the next distill will fold in.
    pub pending: i64,
    pub segments: i64,
    pub ok: i64,
    pub failed: i64,
    pub last_segment_at: Option<i64>,
}

/// A scope with undistilled events, as the service sees it on one tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingScope {
    pub scope: String,
    /// How many events sit after the cursor.
    pub events: i64,
    /// The newest event's arrival time, for the quiet-scope trigger.
    pub last_event_at: i64,
}

impl Database {
    pub(crate) async fn init_memory_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS memory_segments (
                     id         INTEGER PRIMARY KEY AUTOINCREMENT,
                     scope      TEXT NOT NULL,
                     event_lo   INTEGER NOT NULL,
                     event_hi   INTEGER NOT NULL,
                     digest     TEXT NOT NULL,
                     model      TEXT NOT NULL,
                     prompt_ver TEXT NOT NULL,
                     status     TEXT NOT NULL,
                     created_at INTEGER NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS memory_segments_scope
                     ON memory_segments(scope, event_lo DESC);
                 CREATE TABLE IF NOT EXISTS memory_cursors (
                     scope             TEXT PRIMARY KEY,
                     last_event_id     INTEGER NOT NULL,
                     last_distilled_at INTEGER NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS person_facts (
                     actor_ref  TEXT NOT NULL,
                     fact_key   TEXT NOT NULL,
                     fact       TEXT NOT NULL,
                     segment_id INTEGER NOT NULL,
                     created_at INTEGER NOT NULL,
                     updated_at INTEGER NOT NULL,
                     PRIMARY KEY (actor_ref, fact_key)
                 );
                 CREATE INDEX IF NOT EXISTS person_facts_recent
                     ON person_facts(actor_ref, updated_at DESC);
                 CREATE VIRTUAL TABLE IF NOT EXISTS memory_fts
                     USING fts5(body, tokenize = 'unicode61');",
            )?;

            Ok(())
        })
        .await
    }

    /// Scopes with events after their cursor. A scope is due when it has at
    /// least `threshold` pending events, or when its newest event is older than
    /// `idle_before` — so a quiet chat still closes its last segment.
    pub async fn pending_scopes(
        &self,
        threshold: i64,
        idle_before: i64,
    ) -> Result<Vec<PendingScope>> {
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT e.scope, COUNT(*), MAX(e.created_at)
                   FROM events e
                   LEFT JOIN memory_cursors c ON c.scope = e.scope
                  WHERE e.scope IS NOT NULL
                    AND e.id > COALESCE(c.last_event_id, 0)
                  GROUP BY e.scope
                 HAVING COUNT(*) >= ?1 OR MAX(e.created_at) <= ?2
                  ORDER BY MAX(e.created_at) ASC",
            )?;
            let rows = statement.query_map(params![threshold, idle_before], |row| {
                Ok(PendingScope {
                    scope: row.get(0)?,
                    events: row.get(1)?,
                    last_event_at: row.get(2)?,
                })
            })?;

            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// The highest event id this scope has already folded into a segment.
    pub async fn memory_cursor(&self, scope: &str) -> Result<i64> {
        let scope = scope.to_owned();
        self.read(move |conn| {
            let last: Option<i64> = conn
                .query_row(
                    "SELECT last_event_id FROM memory_cursors WHERE scope = ?1",
                    params![scope],
                    |row| row.get(0),
                )
                .optional()?;

            Ok(last.unwrap_or(0))
        })
        .await
    }

    /// Events in `scope` after `after`, oldest first, capped at `limit`.
    pub async fn unsegmented_events(
        &self,
        scope: &str,
        after: i64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let scope = scope.to_owned();
        let limit = limit as i64;
        let rows = self
            .read(move |conn| {
                let mut statement = conn.prepare(
                    "SELECT id, data FROM events
                      WHERE scope = ?1 AND id > ?2
                      ORDER BY id ASC LIMIT ?3",
                )?;
                let rows = statement.query_map(params![scope, after, limit], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                })?;

                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await?;

        rows.into_iter()
            .map(|(id, data)| {
                let event = serde_json::from_str(&data)
                    .with_context(|| format!("deserializing stored event {id}"))?;
                Ok(StoredEvent {
                    id: EventId(id as u64),
                    event,
                })
            })
            .collect()
    }

    /// Events of `scope` inside an id range, oldest first.
    pub async fn events_in_scope(
        &self,
        scope: &str,
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let scope = scope.to_owned();
        let limit = limit as i64;
        let rows = self
            .read(move |conn| {
                let mut statement = conn.prepare(
                    "SELECT id, data FROM events
                      WHERE scope = ?1 AND id >= ?2 AND id <= ?3
                      ORDER BY id ASC LIMIT ?4",
                )?;
                let rows = statement.query_map(params![scope, lo, hi, limit], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                })?;

                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await?;

        rows.into_iter()
            .map(|(id, data)| {
                let event = serde_json::from_str(&data)
                    .with_context(|| format!("deserializing stored event {id}"))?;
                Ok(StoredEvent {
                    id: EventId(id as u64),
                    event,
                })
            })
            .collect()
    }

    /// Write a segment, and — for a successful one — advance the cursor in the
    /// same transaction. A failed window replaces its own earlier failure row,
    /// so a broken model does not pile up rows on every retry.
    pub async fn record_segment(&self, segment: NewSegment<'_>) -> Result<i64> {
        let NewSegment {
            scope,
            event_lo,
            event_hi,
            digest,
            model,
            prompt_ver,
            status,
            search,
        } = segment;
        let scope = scope.to_owned();
        let search = spaced(search);
        let digest = digest.to_owned();
        let model = model.to_owned();
        let prompt_ver = prompt_ver.to_owned();
        let status = status.to_owned();
        let now = Timestamp::now().as_millis();

        self.write(move |conn| {
            let tx = conn.transaction()?;
            if status == STATUS_FAILED {
                tx.execute(
                    "DELETE FROM memory_segments
                      WHERE scope = ?1 AND event_lo = ?2 AND event_hi = ?3 AND status = ?4",
                    params![scope, event_lo, event_hi, STATUS_FAILED],
                )?;
            }
            tx.execute(
                "INSERT INTO memory_segments
                     (scope, event_lo, event_hi, digest, model, prompt_ver, status, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    scope, event_lo, event_hi, digest, model, prompt_ver, status, now
                ],
            )?;
            let id = tx.last_insert_rowid();

            // The index is written with the segment, so a crash cannot leave a
            // folded segment that no search can find.
            if status == STATUS_OK && !search.is_empty() {
                tx.execute(
                    "INSERT INTO memory_fts (rowid, body) VALUES (?1, ?2)",
                    params![id, search],
                )?;
            }

            if status == STATUS_OK {
                tx.execute(
                    "INSERT INTO memory_cursors (scope, last_event_id, last_distilled_at)
                     VALUES (?1, ?2, ?3)
                     ON CONFLICT(scope) DO UPDATE SET
                         last_event_id = excluded.last_event_id,
                         last_distilled_at = excluded.last_distilled_at",
                    params![scope, event_hi, now],
                )?;
            }

            tx.commit()?;
            Ok(id)
        })
        .await
    }

    /// Folds a segment's people into the global fact table. Facts dedupe on a
    /// normalised key, so repeating one only refreshes it; `created_at` keeps
    /// the first sighting, `updated_at` the latest.
    pub async fn record_person_facts(
        &self,
        segment_id: i64,
        facts: &[(String, String)],
    ) -> Result<usize> {
        let rows: Vec<(String, String, String)> = facts
            .iter()
            .filter_map(|(actor, fact)| {
                let actor = actor.trim();
                let fact = fact.trim();
                let key = fact_key(fact);
                if actor.is_empty() || key.is_empty() {
                    return None;
                }
                Some((actor.to_owned(), key, fact.to_owned()))
            })
            .collect();
        if rows.is_empty() {
            return Ok(0);
        }

        let now = Timestamp::now().as_millis();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            for (actor, key, fact) in &rows {
                tx.execute(
                    "INSERT INTO person_facts
                         (actor_ref, fact_key, fact, segment_id, created_at, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?5)
                     ON CONFLICT(actor_ref, fact_key) DO UPDATE SET
                         fact = excluded.fact,
                         segment_id = excluded.segment_id,
                         updated_at = excluded.updated_at",
                    params![actor, key, fact, segment_id, now],
                )?;
            }
            tx.commit()?;
            Ok(rows.len())
        })
        .await
    }

    /// The newest facts of each of `refs`, at most `limit` per person.
    ///
    /// Claimed refs share one fact set: every ref is expanded through
    /// `person_links`, the rows are merged and deduped on `fact_key` with the
    /// newest text winning, so a claim neither hides facts nor shows them
    /// twice. Facts of one person are reported under the ref asked for, which
    /// keeps the carrier's per-speaker names intact.
    pub async fn person_facts(
        &self,
        refs: &[String],
        limit: usize,
    ) -> Result<Vec<PersonFactRecord>> {
        self.facts_of_refs(refs.to_vec(), limit).await
    }

    /// Every known fact of one ref, expanding it to the whole claimed person.
    pub async fn person_facts_of(
        &self,
        actor_ref: &str,
        limit: usize,
    ) -> Result<Vec<PersonFactRecord>> {
        self.facts_of_refs(vec![actor_ref.to_owned()], limit).await
    }

    /// Every known fact of a claimed person, newest first.
    pub async fn person_facts_for(
        &self,
        person_id: &str,
        limit: usize,
    ) -> Result<Vec<PersonFactRecord>> {
        let refs = self.person_refs(person_id).await?;
        self.facts_of_refs(refs, limit).await
    }

    async fn facts_of_refs(
        &self,
        refs: Vec<String>,
        limit: usize,
    ) -> Result<Vec<PersonFactRecord>> {
        if refs.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }

        let limit = limit as i64;
        let read = move |conn: &mut rusqlite::Connection| -> Result<Vec<PersonFactRecord>> {
            // The person each asked ref belongs to, then every ref of those
            // persons: a claim turns N refs into one readable fact set.
            let mut asked_person: HashMap<String, String> = HashMap::new();
            let mut person_refs: HashMap<String, Vec<String>> = HashMap::new();
            {
                let placeholders = placeholders(refs.len());
                let mut statement = conn.prepare(&format!(
                    "SELECT ref, person_id FROM person_links WHERE ref IN ({placeholders})"
                ))?;
                let rows = statement.query_map(params_from_iter(refs.iter()), |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?;
                for row in rows {
                    let (reference, person) = row?;
                    asked_person.insert(reference, person);
                }
            }
            {
                let mut ids: Vec<String> = asked_person.values().cloned().collect();
                ids.sort();
                ids.dedup();
                if !ids.is_empty() {
                    let placeholders = placeholders(ids.len());
                    let mut statement = conn.prepare(&format!(
                        "SELECT person_id, ref FROM person_links WHERE person_id IN ({placeholders})"
                    ))?;
                    let rows = statement.query_map(params_from_iter(ids.iter()), |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })?;
                    for row in rows {
                        let (person, reference) = row?;
                        person_refs.entry(person).or_default().push(reference);
                    }
                }
            }

            let mut groups: Vec<(String, Vec<String>)> = Vec::new();
            let mut seen = HashSet::new();
            for reference in &refs {
                let key = asked_person
                    .get(reference)
                    .cloned()
                    .unwrap_or_else(|| format!("ref:{reference}"));
                if !seen.insert(key.clone()) {
                    continue;
                }
                let members = person_refs
                    .get(&key)
                    .cloned()
                    .unwrap_or_else(|| vec![reference.clone()]);
                groups.push((reference.clone(), members));
            }

            let mut all_refs: Vec<String> = groups
                .iter()
                .flat_map(|(_, members)| members.iter().cloned())
                .collect();
            all_refs.sort();
            all_refs.dedup();
            if all_refs.is_empty() {
                return Ok(Vec::new());
            }

            let placeholders = placeholders(all_refs.len());
            let mut statement = conn.prepare(&format!(
                "SELECT actor_ref, fact_key, fact, segment_id, updated_at
                   FROM person_facts
                  WHERE actor_ref IN ({placeholders})
                  ORDER BY updated_at DESC, rowid DESC"
            ))?;
            let rows = statement.query_map(params_from_iter(all_refs.iter()), |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            })?;

            let rows = rows.collect::<rusqlite::Result<Vec<_>>>()?;
            let mut facts = Vec::new();
            for (actor_ref, members) in &groups {
                let members: HashSet<&str> = members.iter().map(String::as_str).collect();
                let mut seen_keys = HashSet::new();
                let mut kept = 0_i64;
                for (row_ref, key, fact, segment_id, updated_at) in &rows {
                    if !members.contains(row_ref.as_str()) || !seen_keys.insert(key.as_str()) {
                        continue;
                    }
                    if kept >= limit {
                        break;
                    }
                    facts.push(PersonFactRecord {
                        actor_ref: actor_ref.clone(),
                        fact: fact.clone(),
                        segment_id: *segment_id,
                        updated_at: *updated_at,
                    });
                    kept += 1;
                }
            }

            Ok(facts)
        };

        self.read(read).await
    }

    /// Every scope the memory layer knows about, with its cursor, how many
    /// events sit after it, and how many segments exist in each state.
    pub async fn memory_scopes(&self) -> Result<Vec<ScopeMemory>> {
        self.read(|conn| {
            let mut statement = conn.prepare(
                "WITH known(scope) AS (
                     SELECT scope FROM memory_cursors
                     UNION SELECT scope FROM memory_segments
                     UNION SELECT scope FROM events WHERE scope IS NOT NULL
                 )
                 SELECT k.scope,
                        COALESCE(c.last_event_id, 0),
                        COALESCE(c.last_distilled_at, 0),
                        (SELECT COUNT(*) FROM events e
                          WHERE e.scope = k.scope
                            AND e.id > COALESCE(c.last_event_id, 0)),
                        (SELECT COUNT(*) FROM memory_segments s WHERE s.scope = k.scope),
                        (SELECT COUNT(*) FROM memory_segments s
                          WHERE s.scope = k.scope AND s.status = 'ok'),
                        (SELECT COUNT(*) FROM memory_segments s
                          WHERE s.scope = k.scope AND s.status = 'failed'),
                        (SELECT MAX(s.created_at) FROM memory_segments s
                          WHERE s.scope = k.scope AND s.status = 'ok')
                   FROM known k
                   LEFT JOIN memory_cursors c ON c.scope = k.scope
                  ORDER BY COALESCE(c.last_distilled_at, 0) DESC, k.scope",
            )?;
            let rows = statement.query_map([], |row| {
                Ok(ScopeMemory {
                    scope: row.get(0)?,
                    last_event_id: row.get(1)?,
                    last_distilled_at: row.get(2)?,
                    pending: row.get(3)?,
                    segments: row.get(4)?,
                    ok: row.get(5)?,
                    failed: row.get(6)?,
                    last_segment_at: row.get(7)?,
                })
            })?;

            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// One page of a scope's segments in every state, newest window first.
    pub async fn segments_of_scope(
        &self,
        scope: &str,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<Segment>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let scope = scope.to_owned();
        let limit = limit as i64;
        let offset = offset as i64;
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT id, scope, event_lo, event_hi, digest, model, prompt_ver, status,
                        created_at
                   FROM memory_segments
                  WHERE scope = ?1
                  ORDER BY event_lo DESC, id DESC
                  LIMIT ?2 OFFSET ?3",
            )?;
            let rows = statement.query_map(params![scope, limit, offset], segment_row)?;

            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// How many segments a scope has, failed attempts included.
    pub async fn segment_count(&self, scope: &str) -> Result<i64> {
        let scope = scope.to_owned();
        self.read(move |conn| {
            let count = conn.query_row(
                "SELECT COUNT(*) FROM memory_segments WHERE scope = ?1",
                params![scope],
                |row| row.get(0),
            )?;

            Ok(count)
        })
        .await
    }

    /// The facts a single segment contributed.
    pub async fn facts_of_segment(&self, segment_id: i64) -> Result<Vec<PersonFactRecord>> {
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT actor_ref, fact, segment_id, updated_at
                   FROM person_facts
                  WHERE segment_id = ?1
                  ORDER BY updated_at DESC, rowid DESC",
            )?;
            let rows = statement.query_map(params![segment_id], person_fact_row)?;

            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// The newest successful segments of a scope, oldest first so a carrier
    /// reads like a timeline.
    pub async fn recent_segments(&self, scope: &str, limit: usize) -> Result<Vec<Segment>> {
        let scope = scope.to_owned();
        let limit = limit as i64;
        let mut segments = self
            .read(move |conn| {
                let mut statement = conn.prepare(
                    "SELECT id, scope, event_lo, event_hi, digest, model, prompt_ver, status,
                            created_at
                       FROM memory_segments
                      WHERE scope = ?1 AND status = 'ok'
                      ORDER BY event_lo DESC LIMIT ?2",
                )?;
                let rows = statement.query_map(params![scope, limit], segment_row)?;

                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await?;

        segments.reverse();
        Ok(segments)
    }

    /// One segment by its numeric id, whatever its status.
    pub async fn segment(&self, id: i64) -> Result<Option<Segment>> {
        self.read(move |conn| {
            let segment = conn
                .query_row(
                    "SELECT id, scope, event_lo, event_hi, digest, model, prompt_ver, status,
                            created_at
                       FROM memory_segments WHERE id = ?1",
                    params![id],
                    segment_row,
                )
                .optional()?;

            Ok(segment)
        })
        .await
    }

    /// When the last distill attempt for this window failed, in epoch millis.
    pub async fn failed_segment_at(
        &self,
        scope: &str,
        event_lo: i64,
        event_hi: i64,
    ) -> Result<Option<i64>> {
        let scope = scope.to_owned();
        self.read(move |conn| {
            let at: Option<i64> = conn
                .query_row(
                    "SELECT created_at FROM memory_segments
                      WHERE scope = ?1 AND event_lo = ?2 AND event_hi = ?3 AND status = 'failed'
                      ORDER BY created_at DESC LIMIT 1",
                    params![scope, event_lo, event_hi],
                    |row| row.get(0),
                )
                .optional()?;

            Ok(at)
        })
        .await
    }

    /// Segments of one scope whose indexed text matches every word of `query`,
    /// best first. Words are matched after `spaced` split, so a two-character
    /// Chinese word matches as a phrase and an English word matches its prefix.
    pub async fn search_segments(
        &self,
        scope: &str,
        query: &str,
        limit: usize,
    ) -> Result<Vec<Segment>> {
        let Some(match_query) = fts_query(query) else {
            return Ok(Vec::new());
        };
        let scope = scope.to_owned();
        let limit = limit as i64;
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT s.id, s.scope, s.event_lo, s.event_hi, s.digest, s.model, s.prompt_ver,
                        s.status, s.created_at
                   FROM memory_fts
                   JOIN memory_segments s ON s.id = memory_fts.rowid
                  WHERE memory_fts MATCH ?1 AND s.scope = ?2 AND s.status = 'ok'
                  ORDER BY bm25(memory_fts) LIMIT ?3",
            )?;
            let rows = statement.query_map(params![match_query, scope, limit], segment_row)?;

            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Successful segments that predate the index, so a search added later can
    /// still cover the history it was never shown.
    pub async fn unindexed_segments(&self, limit: usize) -> Result<Vec<(i64, String)>> {
        let limit = limit as i64;
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT s.id, s.digest
                   FROM memory_segments s
                   LEFT JOIN memory_fts ON memory_fts.rowid = s.id
                  WHERE s.status = 'ok' AND memory_fts.rowid IS NULL
                  ORDER BY s.id LIMIT ?1",
            )?;
            let rows = statement.query_map(params![limit], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?;

            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Adds or replaces one segment's search text. `false` means the text held
    /// no tokens, so there was nothing to index.
    pub async fn index_segment(&self, id: i64, search: &str) -> Result<bool> {
        let body = spaced(search);
        if body.is_empty() {
            return Ok(false);
        }

        self.write(move |conn| {
            conn.execute("DELETE FROM memory_fts WHERE rowid = ?1", params![id])?;
            conn.execute(
                "INSERT INTO memory_fts (rowid, body) VALUES (?1, ?2)",
                params![id, body],
            )?;

            Ok(true)
        })
        .await
    }
}

/// Splits CJK text into single-character tokens with spaces around them, so
/// FTS5's unicode61 tokenizer can match a two-character Chinese word as a
/// phrase. Everything else is kept as words and lowercased.
pub fn spaced(text: &str) -> String {
    let mut out = String::with_capacity(text.len() * 2);
    let mut pending_space = true;
    for ch in text.chars() {
        if is_cjk(ch) {
            if !pending_space && !out.is_empty() {
                out.push(' ');
            }
            out.push(ch);
            out.push(' ');
            pending_space = true;
        } else if ch.is_alphanumeric() || ch == '_' {
            out.push(ch.to_ascii_lowercase());
            pending_space = false;
        } else if !pending_space {
            out.push(' ');
            pending_space = true;
        }
    }

    out.trim_end().to_string()
}

/// Turns a user query into an FTS5 expression: every word must appear, CJK
/// words match as character phrases, and a plain ASCII word matches by prefix
/// so "deploy" still finds "deployment".
pub fn fts_query(raw: &str) -> Option<String> {
    let mut terms = Vec::new();
    for word in raw.split(|ch: char| !ch.is_alphanumeric() && !is_cjk(ch) && ch != '_') {
        let tokens = spaced(word);
        if tokens.is_empty() {
            continue;
        }
        let ascii = word
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_');
        if ascii && word.chars().count() >= 3 {
            terms.push(format!("\"{tokens}\"*"));
        } else {
            terms.push(format!("\"{tokens}\""));
        }
    }
    if terms.is_empty() {
        return None;
    }

    Some(terms.join(" AND "))
}

/// The scripts that need per-character tokens: Han, kana and Hangul.
fn is_cjk(ch: char) -> bool {
    matches!(
        ch as u32,
        0x3040..=0x30FF | 0x3400..=0x4DBF | 0x4E00..=0x9FFF | 0xAC00..=0xD7AF | 0xF900..=0xFAFF
    )
}

fn person_fact_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<PersonFactRecord> {
    Ok(PersonFactRecord {
        actor_ref: row.get(0)?,
        fact: row.get(1)?,
        segment_id: row.get(2)?,
        updated_at: row.get(3)?,
    })
}

fn placeholders(count: usize) -> String {
    (1..=count)
        .map(|index| format!("?{index}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Normalises a fact so the same statement seen twice lands on one row:
/// lowercase, whitespace collapsed, trailing punctuation dropped.
fn fact_key(fact: &str) -> String {
    let lowered = fact.trim().to_lowercase();
    let collapsed = lowered.split_whitespace().collect::<Vec<_>>().join(" ");
    let trimmed = collapsed.trim_end_matches(['.', '!', '?', '。', '！', '？', '，', ',']);

    trimmed.chars().take(120).collect()
}

fn segment_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Segment> {
    Ok(Segment {
        id: row.get(0)?,
        scope: row.get(1)?,
        event_lo: row.get(2)?,
        event_hi: row.get(3)?,
        digest: row.get(4)?,
        model: row.get(5)?,
        prompt_ver: row.get(6)?,
        status: row.get(7)?,
        created_at: row.get(8)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::database::events::AppendOutcome;
    use crate::event::{ActorRef, Event};

    async fn database() -> Database {
        Database::in_memory().await.expect("in-memory database")
    }

    async fn scoped_event(database: &Database, scope: &str, text: &str) -> i64 {
        let event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_a"),
            format!("{scope}-{text}"),
            text,
        );
        let AppendOutcome::Appended(id) = database.append_event(&event).await.unwrap() else {
            panic!("the fixture event should be new")
        };
        database.set_event_scope(id, scope).await.unwrap();
        id.0 as i64
    }

    #[tokio::test]
    async fn a_scope_is_due_once_it_has_enough_pending_events() {
        let database = database().await;
        scoped_event(&database, "chat:-100", "one").await;
        scoped_event(&database, "chat:-100", "two").await;
        scoped_event(&database, "chat:-100", "three").await;
        scoped_event(&database, "chat:-200", "alone").await;

        let due = database.pending_scopes(3, 0).await.unwrap();

        assert_eq!(due.len(), 1, "{due:?}");
        assert_eq!(due[0].scope, "chat:-100");
        assert_eq!(due[0].events, 3);
        assert!(due[0].last_event_at > 0);
    }

    #[tokio::test]
    async fn a_quiet_scope_is_due_on_idle() {
        let database = database().await;
        scoped_event(&database, "chat:-100", "one").await;

        assert!(database.pending_scopes(10, 0).await.unwrap().is_empty());

        let just_now = Timestamp::now().as_millis() + 1_000;
        let due = database.pending_scopes(10, just_now).await.unwrap();

        assert_eq!(due.len(), 1);
        assert_eq!(due[0].scope, "chat:-100");
        assert_eq!(due[0].events, 1);
    }

    #[tokio::test]
    async fn a_successful_segment_advances_the_cursor_and_hides_its_events() {
        let database = database().await;
        scoped_event(&database, "chat:-100", "one").await;
        let hi = scoped_event(&database, "chat:-100", "two").await;

        let id = database
            .record_segment(NewSegment {
                scope: "chat:-100",
                event_lo: 1,
                event_hi: hi,
                digest: "{\"summary\":\"x\"}",
                model: "scripted",
                prompt_ver: "seg-v1",
                status: STATUS_OK,
                search: "部署窗口",
            })
            .await
            .unwrap();

        assert_eq!(database.memory_cursor("chat:-100").await.unwrap(), hi);
        assert!(
            database
                .unsegmented_events("chat:-100", hi, 10)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(database.pending_scopes(1, 0).await.unwrap().is_empty());

        let segments = database.recent_segments("chat:-100", 5).await.unwrap();
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].id, id);
        assert_eq!(segments[0].event_hi, hi);
    }

    #[tokio::test]
    async fn a_failed_segment_keeps_the_cursor_and_replaces_itself() {
        let database = database().await;
        scoped_event(&database, "chat:-100", "one").await;

        let first = database
            .record_segment(NewSegment {
                scope: "chat:-100",
                event_lo: 1,
                event_hi: 1,
                digest: "model said no",
                model: "scripted",
                prompt_ver: "seg-v1",
                status: STATUS_FAILED,
                search: "",
            })
            .await
            .unwrap();
        let second = database
            .record_segment(NewSegment {
                scope: "chat:-100",
                event_lo: 1,
                event_hi: 1,
                digest: "model said no again",
                model: "scripted",
                prompt_ver: "seg-v1",
                status: STATUS_FAILED,
                search: "",
            })
            .await
            .unwrap();

        assert_eq!(database.memory_cursor("chat:-100").await.unwrap(), 0);
        assert!(database.segment(first).await.unwrap().is_none());
        let stored = database.segment(second).await.unwrap().expect("kept row");
        assert_eq!(stored.status, STATUS_FAILED);
        assert_eq!(stored.digest, "model said no again");
        assert!(
            database
                .recent_segments("chat:-100", 5)
                .await
                .unwrap()
                .is_empty(),
            "a failed segment is not recent memory"
        );
        assert!(
            database
                .failed_segment_at("chat:-100", 1, 1)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn repeating_a_fact_refreshes_it_instead_of_stacking() {
        let database = database().await;
        let facts = vec![("member_a".to_string(), "担心周五上线".to_string())];
        assert_eq!(database.record_person_facts(3, &facts).await.unwrap(), 1);

        let again = vec![("member_a".to_string(), "担心周五上线。".to_string())];
        assert_eq!(database.record_person_facts(4, &again).await.unwrap(), 1);

        let rows = database
            .person_facts(&["member_a".to_string()], 10)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].fact, "担心周五上线。");
        assert_eq!(rows[0].segment_id, 4, "the latest sighting wins");
    }

    #[tokio::test]
    async fn facts_are_capped_per_person_and_kept_apart() {
        let database = database().await;
        for (index, fact) in ["prefers nights", "ships on fridays", "writes rust"]
            .iter()
            .enumerate()
        {
            database
                .record_person_facts(
                    index as i64 + 1,
                    &[("member_a".to_string(), fact.to_string())],
                )
                .await
                .unwrap();
        }
        database
            .record_person_facts(
                9,
                &[("member_b".to_string(), "owns the deploy".to_string())],
            )
            .await
            .unwrap();

        let rows = database
            .person_facts(&["member_a".to_string(), "member_b".to_string()], 2)
            .await
            .unwrap();
        let of_a: Vec<&str> = rows
            .iter()
            .filter(|row| row.actor_ref == "member_a")
            .map(|row| row.fact.as_str())
            .collect();
        assert_eq!(of_a.len(), 2, "{rows:?}");
        assert!(of_a.contains(&"writes rust"));
        assert_eq!(
            rows.iter()
                .filter(|row| row.actor_ref == "member_b")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn claiming_two_refs_reads_their_facts_as_one_set() {
        let database = database().await;
        database
            .record_person_facts(1, &[("member_a".to_string(), "writes rust".to_string())])
            .await
            .unwrap();
        database
            .record_person_facts(2, &[("member_b".to_string(), "写 Rust".to_string())])
            .await
            .unwrap();

        database
            .claim(
                &[ActorRef::new("member_a"), ActorRef::new("member_b")],
                Some("Alice".to_string()),
                false,
            )
            .await
            .unwrap();

        let via_a = database
            .person_facts(&["member_a".to_string()], 10)
            .await
            .unwrap();
        assert_eq!(via_a.len(), 2, "{via_a:?}");
        assert!(
            via_a.iter().all(|row| row.actor_ref == "member_a"),
            "{via_a:?}"
        );

        let via_b = database.person_facts_of("member_b", 10).await.unwrap();
        assert_eq!(via_b.len(), 2, "{via_b:?}");

        database.unclaim(&ActorRef::new("member_b")).await.unwrap();
        let after = database.person_facts_of("member_b", 10).await.unwrap();
        assert_eq!(after.len(), 1, "{after:?}");
        assert_eq!(after[0].fact, "写 Rust");
    }

    #[tokio::test]
    async fn one_fact_seen_under_two_refs_keeps_the_newest_copy() {
        let database = database().await;
        database
            .record_person_facts(
                3,
                &[("member_a".to_string(), "ships on fridays".to_string())],
            )
            .await
            .unwrap();
        database
            .record_person_facts(
                4,
                &[("member_b".to_string(), "Ships on Fridays.".to_string())],
            )
            .await
            .unwrap();

        database
            .claim(
                &[ActorRef::new("member_a"), ActorRef::new("member_b")],
                Some("Alice".to_string()),
                false,
            )
            .await
            .unwrap();

        let rows = database.person_facts_of("member_a", 10).await.unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].fact, "Ships on Fridays.");
        assert_eq!(rows[0].segment_id, 4, "the newest copy wins");
    }

    #[tokio::test]
    async fn a_scope_lists_its_segments_and_the_facts_they_added() {
        let database = database().await;
        let segment = record(&database, "chat:-100", "shipped v4", "shipped v4").await;
        database
            .record_person_facts(
                segment,
                &[("member_a".to_string(), "writes rust".to_string())],
            )
            .await
            .unwrap();

        let scopes = database.memory_scopes().await.unwrap();
        let row = scopes
            .iter()
            .find(|row| row.scope == "chat:-100")
            .expect("scope row");
        assert_eq!(row.segments, 1, "{row:?}");
        assert_eq!(row.ok, 1, "{row:?}");
        assert_eq!(row.failed, 0, "{row:?}");
        assert_eq!(row.pending, 0, "{row:?}");
        assert_eq!(
            row.last_event_id, 1,
            "the cursor sits on the segment's last event"
        );
        assert!(row.last_segment_at.is_some(), "{row:?}");

        let segments = database
            .segments_of_scope("chat:-100", 10, 0)
            .await
            .unwrap();
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].id, segment);
        assert_eq!(database.segment_count("chat:-100").await.unwrap(), 1);

        let facts = database.facts_of_segment(segment).await.unwrap();
        assert_eq!(facts.len(), 1, "{facts:?}");
        assert_eq!(facts[0].fact, "writes rust");
    }

    #[tokio::test]
    async fn a_failed_attempt_does_not_move_the_last_closed_time() {
        let database = database().await;
        let closed = record(&database, "chat:-100", "shipped", "").await;
        let closed_at = database.segment(closed).await.unwrap().unwrap().created_at;
        database
            .record_segment(NewSegment {
                scope: "chat:-100",
                event_lo: 1,
                event_hi: 1,
                digest: "model said no",
                model: "scripted",
                prompt_ver: "seg-v1",
                status: STATUS_FAILED,
                search: "",
            })
            .await
            .unwrap();

        let scopes = database.memory_scopes().await.unwrap();
        let row = scopes
            .iter()
            .find(|row| row.scope == "chat:-100")
            .expect("scope row");
        assert_eq!(row.failed, 1, "{row:?}");
        assert_eq!(
            row.last_segment_at,
            Some(closed_at),
            "a retried failure is not a close"
        );
    }

    #[tokio::test]
    async fn a_failed_attempt_alone_leaves_the_scope_never_closed() {
        let database = database().await;
        scoped_event(&database, "chat:-100", "one").await;
        database
            .record_segment(NewSegment {
                scope: "chat:-100",
                event_lo: 1,
                event_hi: 1,
                digest: "model said no",
                model: "scripted",
                prompt_ver: "seg-v1",
                status: STATUS_FAILED,
                search: "",
            })
            .await
            .unwrap();

        let scopes = database.memory_scopes().await.unwrap();
        let row = scopes
            .iter()
            .find(|row| row.scope == "chat:-100")
            .expect("scope row");
        assert_eq!(row.segments, 1, "{row:?}");
        assert_eq!(row.failed, 1, "{row:?}");
        assert_eq!(row.last_segment_at, None, "{row:?}");
    }

    #[test]
    fn cjk_text_becomes_single_character_tokens() {
        assert_eq!(spaced("部署窗口 deploy!"), "部 署 窗 口 deploy");
        assert_eq!(spaced("  hello   world  "), "hello world");
        assert_eq!(spaced("，。"), "");
    }

    #[test]
    fn a_query_needs_every_word_and_prefixes_plain_words() {
        assert_eq!(fts_query("部署 窗口").unwrap(), "\"部 署\" AND \"窗 口\"");
        assert_eq!(fts_query("deploy").unwrap(), "\"deploy\"*");
        assert_eq!(fts_query("a b").unwrap(), "\"a\" AND \"b\"");
        assert_eq!(fts_query("   "), None);
    }

    async fn record(database: &Database, scope: &str, summary: &str, search: &str) -> i64 {
        let digest = format!("{{\"summary\":\"{summary}\"}}");
        database
            .record_segment(NewSegment {
                scope,
                event_lo: 1,
                event_hi: 1,
                digest: &digest,
                model: "scripted",
                prompt_ver: "seg-v1",
                status: STATUS_OK,
                search,
            })
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_word_search_stays_inside_its_scope() {
        let database = database().await;
        let mine = record(&database, "chat:-100", "部署窗口定了", "部署窗口定了 上线").await;
        let theirs = record(&database, "chat:-200", "部署窗口改期", "部署窗口改期").await;

        let hits = database
            .search_segments("chat:-100", "窗口", 5)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1, "{hits:?}");
        assert_eq!(hits[0].id, mine);

        let other = database
            .search_segments("chat:-200", "窗口", 5)
            .await
            .unwrap();
        assert_eq!(other.len(), 1, "{other:?}");
        assert_eq!(other[0].id, theirs);

        assert!(
            database
                .search_segments("chat:-100", "预算", 5)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_failed_segment_is_never_searchable() {
        let database = database().await;
        database
            .record_segment(NewSegment {
                scope: "chat:-100",
                event_lo: 1,
                event_hi: 1,
                digest: "{\"summary\":\"部署窗口\"}",
                model: "scripted",
                prompt_ver: "seg-v1",
                status: STATUS_FAILED,
                search: "部署窗口",
            })
            .await
            .unwrap();

        assert!(
            database
                .search_segments("chat:-100", "部署", 5)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_segment_written_before_the_index_is_still_found() {
        let database = database().await;
        let id = record(&database, "chat:-100", "部署窗口定了", "").await;
        assert!(
            database
                .search_segments("chat:-100", "部署", 5)
                .await
                .unwrap()
                .is_empty()
        );

        assert!(database.index_segment(id, "部署窗口定了").await.unwrap());
        assert!(!database.index_segment(id, "").await.unwrap());
        assert_eq!(
            database
                .search_segments("chat:-100", "部署", 5)
                .await
                .unwrap()
                .len(),
            1
        );
    }
}
