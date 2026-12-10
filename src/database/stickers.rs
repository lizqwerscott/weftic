//! The sticker library: which stickers exist, and the free tags that came with
//! them. Ingest records a row; nothing here calls a model.
//!
//! The bytes are not here — a row points at its `media://` handle and the media
//! store owns the file (§11.5). A row whose file has aged out is still listed;
//! the webui shows it as missing and the user decides what to do with it.

use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};

use std::collections::HashMap;

use crate::database::Database;
use crate::event::{Event, EventOrigin, MediaForm, Part, StickerOrigin, Timestamp};
use crate::media::MediaStore;
use crate::stickers::Taxonomy;

const CREATE_STICKERS: &str = include_str!("stickers.sql");

/// One sticker, as stored.
#[derive(Debug, Clone, PartialEq)]
pub struct StickerRecord {
    pub id: i64,
    pub platform: String,
    /// The `media://` reference; bytes live in the media store.
    pub handle: String,
    pub mime: Option<String>,
    pub form: String,
    pub origin: String,
    pub emoji: Option<String>,
    pub label: Option<String>,
    pub emotion: Option<String>,
    pub description: Option<String>,
    pub source: String,
    /// Why the last tagging attempt failed; cleared by a success.
    pub tag_error: Option<String>,
    /// How many times the tagger has looked at this sticker.
    pub tag_attempts: i64,
    /// When the user asked the webui to describe this sticker by hand.
    pub tag_requested_at: Option<i64>,
    pub sent_count: i64,
    pub last_sent_at: Option<i64>,
    pub created_at: i64,
}

/// A sticker about to be inserted, built from an event part.
#[derive(Debug, Clone, PartialEq)]
pub struct NewSticker {
    pub platform: String,
    pub key: String,
    pub handle: String,
    pub mime: Option<String>,
    pub form: &'static str,
    pub origin: &'static str,
    pub emoji: Option<String>,
    pub label: Option<String>,
    pub emotion: Option<String>,
    pub source: &'static str,
}

/// Which stickers a listing asks for.
#[derive(Debug, Clone, PartialEq)]
pub enum StickerFilter {
    All,
    /// Only stickers no bucket claims (the tagging queue).
    Untagged,
    Emotion(String),
}

/// Which stickers the tagger may claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TagQueue {
    /// Stickers an inbound message carried, plus anything the webui asked for.
    Received,
    /// Every sticker that still lacks a description.
    All,
    /// Only what the webui asked for. The automatic scan stays idle.
    Requested,
}

/// How many stickers each bucket holds. `None` counts the untagged ones.
#[derive(Debug, Clone, PartialEq)]
pub struct EmotionCount {
    pub emotion: Option<String>,
    pub count: i64,
}

/// One untagged sticker the tagger has claimed for a look. The bytes are not
/// here: the service resolves `handle` through the media store.
#[derive(Debug, Clone, PartialEq)]
pub struct TagTask {
    pub id: i64,
    pub platform: String,
    /// The `media://` reference to the bytes.
    pub handle: String,
    pub mime: Option<String>,
    pub form: String,
    pub origin: String,
    pub emoji: Option<String>,
    pub label: Option<String>,
}

/// One set the importer has touched. A set that is still only a label on some
/// sticker has no row; the importer's queue is exactly "labels without a row".
#[derive(Debug, Clone, PartialEq)]
pub struct StickerSetRecord {
    pub set_name: String,
    pub platform: String,
    pub title: Option<String>,
    pub count: i64,
    pub status: String,
    pub imported_at: Option<i64>,
    pub created_at: i64,
    pub error: Option<String>,
}

/// A set left in `importing` for longer than this was interrupted by a crash,
/// so the next tick picks it up again.
const STALE_IMPORT_MS: i64 = 10 * 60 * 1000;

/// How long a picture sits out after one Conversation has seen it.
pub const STICKER_COOLDOWN_MS: i64 = 10 * 60 * 1000;

impl Database {
    pub(crate) async fn init_sticker_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(CREATE_STICKERS)?;
            // `CREATE TABLE IF NOT EXISTS` leaves an older table alone, so a
            // library created before the tagger existed gets the columns here.
            for (column, ddl) in [
                (
                    "tag_attempts",
                    "ALTER TABLE stickers ADD COLUMN tag_attempts INTEGER NOT NULL DEFAULT 0",
                ),
                (
                    "tag_error",
                    "ALTER TABLE stickers ADD COLUMN tag_error TEXT",
                ),
                (
                    "tag_attempted_at",
                    "ALTER TABLE stickers ADD COLUMN tag_attempted_at INTEGER",
                ),
                (
                    "tag_requested_at",
                    "ALTER TABLE stickers ADD COLUMN tag_requested_at INTEGER",
                ),
            ] {
                let exists: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('stickers') WHERE name = ?1)",
                    params![column],
                    |row| row.get(0),
                )?;
                if !exists {
                    conn.execute(ddl, [])?;
                }
            }
            // The set ledger gained its error column after the first libraries
            // were created, so an old table needs the same guard.
            let has_error: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('sticker_sets') WHERE name = 'error')",
                [],
                |row| row.get(0),
            )?;
            if !has_error {
                conn.execute("ALTER TABLE sticker_sets ADD COLUMN error TEXT", [])?;
            }
            // Same for the send ledger: the row that left was added after the
            // first stickers had already gone out.
            let has_sticker_id: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('sticker_sends') WHERE name = 'sticker_id')",
                [],
                |row| row.get(0),
            )?;
            if !has_sticker_id {
                conn.execute(
                    "ALTER TABLE sticker_sends ADD COLUMN sticker_id INTEGER",
                    [],
                )?;
            }
            Ok(())
        })
        .await
    }

    pub async fn list_stickers(
        &self,
        filter: StickerFilter,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<StickerRecord>> {
        self.read(move |conn| list_stickers(conn, &filter, limit, offset))
            .await
    }

    pub async fn sticker_count(&self) -> Result<i64> {
        self.read(|conn| {
            let count = conn.query_row("SELECT COUNT(*) FROM stickers", [], |row| row.get(0))?;
            Ok(count)
        })
        .await
    }

    /// How many stored messages carry each sticker. Only a missing row needs
    /// this: it tells the user whether dropping the row forgets something that
    /// really appeared in a conversation or just an unused import. The message
    /// notes live in `events.data`, and a handle is a plain
    /// `media://inbound/<id>`, so a substring test is enough to see it.
    pub async fn sticker_reference_counts(
        &self,
        handles: Vec<String>,
    ) -> Result<HashMap<String, i64>> {
        if handles.is_empty() {
            return Ok(HashMap::new());
        }
        self.read(move |conn| {
            let mut statement =
                conn.prepare("SELECT data FROM events WHERE data LIKE '%\"Sticker\"%'")?;
            let payloads = statement
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut counts = handles
                .into_iter()
                .map(|handle| (handle, 0i64))
                .collect::<HashMap<_, _>>();
            for payload in payloads {
                for (handle, count) in counts.iter_mut() {
                    if payload.contains(handle.as_str()) {
                        *count += 1;
                    }
                }
            }
            Ok(counts)
        })
        .await
    }

    pub async fn sticker_emotion_counts(&self) -> Result<Vec<EmotionCount>> {
        self.read(|conn| {
            let mut statement = conn.prepare(
                "SELECT emotion, COUNT(*) FROM stickers GROUP BY emotion ORDER BY emotion",
            )?;
            let rows = statement.query_map([], |row| {
                Ok(EmotionCount {
                    emotion: row.get(0)?,
                    count: row.get(1)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Move a sticker to another bucket (`None` clears the tag). Returns
    /// `false` when there is no such sticker.
    pub async fn set_sticker_emotion(&self, id: i64, emotion: Option<String>) -> Result<bool> {
        self.write(move |conn| {
            let tagged = emotion.is_some();
            let changed = conn.execute(
                "UPDATE stickers SET emotion = ?2, tagged_at = CASE WHEN ?3 THEN ?4 ELSE NULL END
                 WHERE id = ?1",
                params![
                    id,
                    emotion,
                    tagged,
                    tagged.then(|| Timestamp::now().as_millis())
                ],
            )?;
            Ok(changed == 1)
        })
        .await
    }

    /// Claims up to `limit` stickers that still need a description. A claim
    /// spends one attempt and then waits out an exponential backoff (doubling
    /// per attempt), so a model that keeps failing costs one call a tick, not a
    /// loop.
    ///
    /// `queue` decides whose pictures are worth a model call: a sticker that
    /// came in with a message is the ones the bot may want to answer with, while
    /// an imported set can wait until someone asks in the webui.
    pub async fn claim_sticker_tags(
        &self,
        queue: TagQueue,
        limit: u32,
        max_attempts: u32,
        retry_after_ms: i64,
    ) -> Result<Vec<TagTask>> {
        let now = Timestamp::now().as_millis();
        let mode = match queue {
            TagQueue::Received => 0i64,
            TagQueue::All => 1,
            TagQueue::Requested => 2,
        };
        self.write(move |conn| {
            let mut statement = conn.prepare(
                "SELECT id, platform, handle, mime, form, origin, emoji, label
                 FROM stickers
                 WHERE description IS NULL
                   AND (mime LIKE 'image/%' OR mime LIKE 'video/%')
                   AND tag_attempts < ?1
                   AND (tag_attempted_at IS NULL
                        OR tag_attempted_at + ?2 * (1 << MIN(tag_attempts, 5)) <= ?3)
                   AND (?5 = 1
                        OR (?5 = 0 AND (source = 'inbound' OR tag_requested_at IS NOT NULL))
                        OR (?5 = 2 AND tag_requested_at IS NOT NULL))
                 ORDER BY (tag_requested_at IS NULL) ASC, id ASC
                 LIMIT ?4",
            )?;
            let tasks = statement
                .query_map(
                    params![max_attempts as i64, retry_after_ms, now, limit, mode],
                    |row| {
                        Ok(TagTask {
                            id: row.get(0)?,
                            platform: row.get(1)?,
                            handle: row.get(2)?,
                            mime: row.get(3)?,
                            form: row.get(4)?,
                            origin: row.get(5)?,
                            emoji: row.get(6)?,
                            label: row.get(7)?,
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(statement);
            for task in &tasks {
                conn.execute(
                    "UPDATE stickers
                     SET tag_attempts = tag_attempts + 1, tag_attempted_at = ?2
                     WHERE id = ?1",
                    params![task.id, now],
                )?;
            }
            Ok(tasks)
        })
        .await
    }

    /// Records what the tagger saw. An existing bucket always wins: a manual
    /// choice in the webui is not undone by a later look at the picture.
    pub async fn finish_sticker_tag(
        &self,
        id: i64,
        emotion: Option<&str>,
        description: Option<&str>,
    ) -> Result<()> {
        let now = Timestamp::now().as_millis();
        let emotion = emotion.map(str::to_string);
        let description = description.map(str::to_string);
        self.write(move |conn| {
            conn.execute(
                "UPDATE stickers SET
                     emotion     = COALESCE(emotion, ?2),
                     description = COALESCE(?3, description),
                     tagged_at   = CASE
                         WHEN COALESCE(emotion, ?2) IS NOT NULL THEN ?4
                         ELSE tagged_at
                     END,
                     tag_error   = NULL
                 WHERE id = ?1",
                params![id, emotion, description, now],
            )?;
            let text: Option<String> = conn
                .query_row(
                    "SELECT description FROM stickers WHERE id = ?1",
                    params![id],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            conn.execute("DELETE FROM stickers_fts WHERE rowid = ?1", params![id])?;
            if let Some(text) = text
                && !text.trim().is_empty()
            {
                conn.execute(
                    "INSERT INTO stickers_fts (rowid, description) VALUES (?1, ?2)",
                    params![id, text],
                )?;
            }
            Ok(())
        })
        .await
    }

    /// Records a failed attempt. The claim already stamped the time, so the row
    /// now waits out its backoff before another try.
    pub async fn fail_sticker_tag(&self, id: i64, error: &str) -> Result<()> {
        let error = error.to_string();
        self.write(move |conn| {
            conn.execute(
                "UPDATE stickers SET tag_error = ?2 WHERE id = ?1",
                params![id, error],
            )?;
            Ok(())
        })
        .await
    }

    /// The sets the importer should look at: labels the channel has shown us
    /// that the library has never imported, plus imports a crash interrupted.
    pub async fn pending_sticker_sets(&self, platform: &str, limit: u32) -> Result<Vec<String>> {
        let now = Timestamp::now().as_millis();
        let platform = platform.to_string();
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT set_name FROM (
                     SELECT s.label AS set_name, 0 AS prio
                       FROM stickers s
                      WHERE s.platform = ?1
                        AND s.origin = 'set'
                        AND s.label IS NOT NULL
                        AND s.label <> ''
                        AND NOT EXISTS (SELECT 1 FROM sticker_sets k WHERE k.set_name = s.label)
                     UNION ALL
                     SELECT k.set_name, 1
                       FROM sticker_sets k
                      WHERE k.platform = ?1
                        AND k.status = 'importing'
                        AND COALESCE(k.imported_at, k.created_at) + ?2 <= ?3
                 )
                 GROUP BY set_name
                 ORDER BY MAX(prio), set_name
                 LIMIT ?4",
            )?;
            let rows = statement
                .query_map(params![platform, STALE_IMPORT_MS, now, limit], |row| {
                    row.get(0)
                })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Marks a set as being imported. `imported_at` doubles as the timestamp
    /// that lets a later tick recognise an abandoned import.
    pub async fn begin_sticker_set(&self, platform: &str, set_name: &str) -> Result<()> {
        let now = Timestamp::now().as_millis();
        let platform = platform.to_string();
        let set_name = set_name.to_string();
        self.write(move |conn| {
            conn.execute(
                "INSERT INTO sticker_sets
                     (set_name, platform, title, count, status, imported_at, created_at, error)
                 VALUES (?1, ?2, NULL, 0, 'importing', ?3, ?3, NULL)
                 ON CONFLICT(set_name) DO UPDATE SET
                     status = 'importing',
                     imported_at = excluded.imported_at,
                     error = NULL",
                params![set_name, platform, now],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn finish_sticker_set(
        &self,
        set_name: &str,
        title: Option<&str>,
        count: i64,
    ) -> Result<()> {
        let now = Timestamp::now().as_millis();
        let set_name = set_name.to_string();
        let title = title.map(str::to_string);
        self.write(move |conn| {
            conn.execute(
                "UPDATE sticker_sets
                    SET title = COALESCE(?2, title),
                        count = ?3,
                        status = 'imported',
                        imported_at = ?4,
                        error = NULL
                  WHERE set_name = ?1",
                params![set_name, title, count, now],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn fail_sticker_set(&self, set_name: &str, error: &str) -> Result<()> {
        let set_name = set_name.to_string();
        let error = error.to_string();
        self.write(move |conn| {
            conn.execute(
                "UPDATE sticker_sets SET status = 'failed', error = ?2 WHERE set_name = ?1",
                params![set_name, error],
            )?;
            Ok(())
        })
        .await
    }

    /// Forgets a set so the importer picks it up again: a manual retry.
    pub async fn reset_sticker_set(&self, set_name: &str) -> Result<bool> {
        let set_name = set_name.to_string();
        self.write(move |conn| {
            let changed = conn.execute(
                "DELETE FROM sticker_sets WHERE set_name = ?1",
                params![set_name],
            )?;
            Ok(changed == 1)
        })
        .await
    }

    pub async fn list_sticker_sets(&self) -> Result<Vec<StickerSetRecord>> {
        self.read(|conn| {
            let mut statement = conn.prepare(
                "SELECT set_name, platform, title, count, status, imported_at, created_at, error
                 FROM sticker_sets
                 ORDER BY created_at DESC, set_name",
            )?;
            let rows = statement.query_map([], |row| {
                Ok(StickerSetRecord {
                    set_name: row.get(0)?,
                    platform: row.get(1)?,
                    title: row.get(2)?,
                    count: row.get(3)?,
                    status: row.get(4)?,
                    imported_at: row.get(5)?,
                    created_at: row.get(6)?,
                    error: row.get(7)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn sticker_exists(&self, platform: &str, key: &str) -> Result<bool> {
        let platform = platform.to_string();
        let key = key.to_string();
        self.read(move |conn| {
            let exists: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM stickers WHERE platform = ?1 AND key = ?2)",
                params![platform, key],
                |row| row.get(0),
            )?;
            Ok(exists)
        })
        .await
    }

    /// The row for a sticker the platform identifies by `key`, if it is filed.
    pub async fn sticker_by_key(&self, platform: &str, key: &str) -> Result<Option<StickerRecord>> {
        let platform = platform.to_string();
        let key = key.to_string();
        self.read(move |conn| {
            let row = conn
                .query_row(
                    "SELECT id, platform, handle, mime, form, origin, emoji, label, emotion,
                            description, source, sent_count, last_sent_at, created_at,
                            tag_error, tag_attempts, tag_requested_at
                     FROM stickers WHERE platform = ?1 AND key = ?2",
                    params![platform, key],
                    sticker_from_row,
                )
                .optional()?;
            Ok(row)
        })
        .await
    }

    /// How many stickers the library holds for one set. The importer reports
    /// this, not the number it happened to download, so a retry does not shrink
    /// the count and a set already in the library is counted in full.
    pub async fn sticker_set_count(&self, platform: &str, set_name: &str) -> Result<i64> {
        let platform = platform.to_string();
        let set_name = set_name.to_string();
        self.read(move |conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM stickers WHERE platform = ?1 AND label = ?2",
                params![platform, set_name],
                |row| row.get(0),
            )?;
            Ok(count)
        })
        .await
    }

    /// Inserts rows the importer fetched. Returns how many were offered; a key
    /// that already exists is refreshed, not duplicated.
    pub async fn record_stickers(&self, stickers: Vec<NewSticker>) -> Result<usize> {
        let count = stickers.len();
        self.write(move |conn| insert_stickers(conn, &stickers))
            .await?;
        Ok(count)
    }

    /// Fills the library from messages stored before it existed.
    ///
    /// Ingest files a sticker as the message arrives, so only history needs
    /// this: a message that predates the table has a `media://` part but no row,
    /// and its platform labels (a Telegram emoji, a QQ face name) are already in
    /// the payload. The flag in `sticker_meta` keeps the scan to the first start
    /// after the upgrade; the insert keeps any bucket the operator picked.
    pub async fn backfill_stickers(&self) -> Result<usize> {
        self.write(|conn| {
            let done: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sticker_meta WHERE key = 'backfilled')",
                [],
                |row| row.get(0),
            )?;
            if done {
                return Ok(0);
            }

            let payloads: Vec<String> = {
                let mut statement = conn.prepare(
                    "SELECT data FROM events WHERE data LIKE '%\"Sticker\"%' ORDER BY id",
                )?;
                statement
                    .query_map([], |row| row.get(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
            };

            let mut found = 0usize;
            for payload in payloads {
                let Ok(event) = serde_json::from_str::<Event>(&payload) else {
                    continue;
                };
                let stickers = stickers_in_event(&event);
                if stickers.is_empty() {
                    continue;
                }
                insert_stickers(conn, &stickers)?;
                found += stickers.len();
            }

            conn.execute(
                "INSERT INTO sticker_meta (key, value) VALUES ('backfilled', ?1)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![Timestamp::now().as_millis().to_string()],
            )?;

            Ok(found)
        })
        .await
    }

    /// Folds the free labels of every still-untagged row into a bucket again.
    ///
    /// The emoji table grows over time; rows filed before an emoji joined it
    /// stay `NULL` forever unless someone reruns the mapping. `tagged_at` is
    /// stamped as the free-label time, but the row is not queued for a model:
    /// the label was already enough, this only picks it up.
    pub async fn reclassify_free_stickers(&self) -> Result<usize> {
        self.write(|conn| {
            let rows: Vec<(i64, Option<String>, Option<String>)> = {
                let mut statement = conn.prepare(
                    "SELECT id, emoji, label FROM stickers WHERE emotion IS NULL ORDER BY id",
                )?;
                statement
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
            };

            let taxonomy = Taxonomy::embedded();
            let mut changed = 0usize;
            for (id, emoji, label) in rows {
                let Some(bucket) = taxonomy.classify(emoji.as_deref(), label.as_deref()) else {
                    continue;
                };
                let updated = conn.execute(
                    "UPDATE stickers SET emotion = ?2, tagged_at = ?3
                     WHERE id = ?1 AND emotion IS NULL",
                    params![id, bucket.id, Timestamp::now().as_millis()],
                )?;
                changed += updated;
            }
            Ok(changed)
        })
        .await
    }

    /// One row by id: the bytes endpoint and the editor both start here.
    pub async fn sticker(&self, id: i64) -> Result<Option<StickerRecord>> {
        self.read(move |conn| load_sticker(conn, id)).await
    }

    pub async fn delete_sticker(&self, id: i64) -> Result<Option<StickerRecord>> {
        self.write(move |conn| {
            let Some(record) = load_sticker(conn, id)? else {
                return Ok(None);
            };
            conn.execute("DELETE FROM stickers_fts WHERE rowid = ?1", params![id])?;
            conn.execute("DELETE FROM stickers WHERE id = ?1", params![id])?;
            Ok(Some(record))
        })
        .await
    }

    /// The stickers one bucket can offer a channel, best first: the one that has
    /// gone longest without being sent, with equals shuffled so a bucket does
    /// not always repeat the same picture. `native` keeps the forms only a
    /// sticker-capable channel can render; a channel that shows stickers as
    /// pictures gets the `image/*` ones only.
    pub async fn pick_stickers(
        &self,
        platform: &str,
        emotion: &str,
        native: bool,
        limit: u32,
    ) -> Result<Vec<StickerRecord>> {
        self.pick_stickers_in(platform, emotion, native, "", limit, 0, true)
            .await
    }

    /// The picks a reply may use. A Conversation does not see the same picture
    /// twice in a row, and a picture sits out `STICKER_COOLDOWN_MS` after it
    /// went there. An empty list is a real answer: the bucket is too small to
    /// honour the rule, so the reply falls back to the bucket's emoji.
    pub async fn pick_sticker_for_reply(
        &self,
        platform: &str,
        emotion: &str,
        native: bool,
        scope: &str,
        limit: u32,
        now: i64,
    ) -> Result<Vec<StickerRecord>> {
        self.pick_stickers_in(
            platform,
            emotion,
            native,
            scope,
            limit,
            now - STICKER_COOLDOWN_MS,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn pick_stickers_in(
        &self,
        platform: &str,
        emotion: &str,
        native: bool,
        scope: &str,
        limit: u32,
        cooldown_before: i64,
        relaxed: bool,
    ) -> Result<Vec<StickerRecord>> {
        let platform = platform.to_string();
        let emotion = emotion.to_string();
        let scope = scope.to_string();
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT id, platform, handle, mime, form, origin, emoji, label, emotion,
                        description, source, sent_count, last_sent_at, created_at, tag_error,
                        tag_attempts, tag_requested_at
                 FROM stickers
                 WHERE platform = ?1
                   AND emotion = ?2
                   AND handle <> ''
                   AND (?3 OR mime LIKE 'image/%')
                   AND (?4
                        OR (id NOT IN (
                              SELECT sticker_id FROM sticker_sends
                               WHERE scope = ?5 AND sticker_id IS NOT NULL
                               ORDER BY id DESC LIMIT 2)
                            AND (last_sent_at IS NULL OR last_sent_at <= ?6)))
                 ORDER BY COALESCE(last_sent_at, 0) ASC, RANDOM()
                 LIMIT ?7",
            )?;
            let rows = statement.query_map(
                params![
                    platform,
                    emotion,
                    native,
                    relaxed,
                    scope,
                    cooldown_before,
                    limit
                ],
                sticker_from_row,
            )?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Records a send: the cooldown the next pick reads.
    pub async fn mark_sticker_sent(&self, id: i64) -> Result<()> {
        let now = Timestamp::now().as_millis();
        self.write(move |conn| {
            conn.execute(
                "UPDATE stickers
                    SET sent_count = sent_count + 1, last_sent_at = ?2
                  WHERE id = ?1",
                params![id, now],
            )?;
            Ok(())
        })
        .await
    }

    /// Record a sticker that went out with a reply: what
    /// `pick_sticker_for_reply` reads next time.
    pub async fn record_sticker_send(
        &self,
        scope: &str,
        emotion: &str,
        message_id: Option<&str>,
        sticker_id: Option<i64>,
        now: i64,
    ) -> Result<()> {
        let scope = scope.to_string();
        let emotion = emotion.to_string();
        let message_id = message_id.map(str::to_string);
        self.write(move |conn| {
            conn.execute(
                "INSERT INTO sticker_sends (scope, emotion, message_id, sticker_id, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![scope, emotion, message_id, sticker_id, now],
            )?;
            Ok(())
        })
        .await
    }

    /// Asks the tagger to describe one sticker, even when it only reads the
    /// ones people sent. The attempts are reset, so a row that already used
    /// them up gets a fresh look.
    pub async fn request_sticker_tag(&self, id: i64) -> Result<bool> {
        let now = Timestamp::now().as_millis();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE stickers
                    SET tag_requested_at = ?2, tag_attempts = 0,
                        tag_attempted_at = NULL, tag_error = NULL
                  WHERE id = ?1",
                params![id, now],
            )?;
            Ok(changed == 1)
        })
        .await
    }

    /// The same request for every sticker of a set that has no description yet.
    pub async fn request_sticker_set_tags(&self, set_name: &str) -> Result<usize> {
        let now = Timestamp::now().as_millis();
        let set_name = set_name.to_string();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE stickers
                    SET tag_requested_at = ?2, tag_attempts = 0,
                        tag_attempted_at = NULL, tag_error = NULL
                  WHERE label = ?1 AND description IS NULL",
                params![set_name, now],
            )?;
            Ok(changed)
        })
        .await
    }

    /// The stickers still waiting for a description: the webui's queue.
    pub async fn undescribed_stickers(
        &self,
        source: Option<&str>,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<StickerRecord>> {
        let (mode, source) = match source {
            Some(source) => (1i64, source.to_string()),
            None => (0, String::new()),
        };
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT id, platform, handle, mime, form, origin, emoji, label, emotion,
                        description, source, sent_count, last_sent_at, created_at, tag_error,
                        tag_attempts, tag_requested_at
                 FROM stickers
                 WHERE description IS NULL
                   AND (?1 = 0 OR source = ?2)
                 ORDER BY id DESC
                 LIMIT ?3 OFFSET ?4",
            )?;
            let rows =
                statement.query_map(params![mode, source, limit, offset], sticker_from_row)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn undescribed_count(&self) -> Result<i64> {
        self.read(|conn| {
            let count = conn.query_row(
                "SELECT COUNT(*) FROM stickers WHERE description IS NULL",
                [],
                |row| row.get(0),
            )?;
            Ok(count)
        })
        .await
    }
}

/// The sticker parts of an inbound event, ready to insert. Only platform
/// events carry them; a runtime event has no sticker.
pub(crate) fn stickers_in_event(event: &Event) -> Vec<NewSticker> {
    let EventOrigin::Platform(platform) = &event.origin else {
        return Vec::new();
    };
    let taxonomy = Taxonomy::embedded();

    platform
        .parts
        .iter()
        .filter_map(|part| match part {
            Part::Sticker {
                media,
                form,
                origin,
                label,
                emoji,
            } => {
                let emotion = taxonomy
                    .classify(emoji.as_deref(), label.as_deref())
                    .map(|emotion| emotion.id.clone());
                Some(NewSticker {
                    platform: platform.target.channel().to_string(),
                    key: media.key().0.clone(),
                    handle: media.uri.clone().unwrap_or_default(),
                    mime: media.mime.clone(),
                    form: form_name(*form),
                    origin: origin_name(*origin),
                    emoji: emoji.clone(),
                    label: label.clone(),
                    emotion,
                    source: "inbound",
                })
            }
            _ => None,
        })
        .collect()
}

/// Insert the stickers an event carried. A sticker seen again refreshes the
/// handle (a Telegram `file_id` may change) and fills blanks, but never
/// overwrites a tag: a manual bucket in the webui wins over a free one.
pub(crate) fn insert_stickers(conn: &Connection, stickers: &[NewSticker]) -> Result<()> {
    let now = Timestamp::now().as_millis();
    for sticker in stickers {
        conn.execute(
            "INSERT INTO stickers
                 (platform, key, handle, mime, form, origin, emoji, label, emotion,
                  source, tagged_at, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
             ON CONFLICT(platform, key) DO UPDATE SET
                 handle = excluded.handle,
                 mime   = COALESCE(stickers.mime, excluded.mime),
                 emoji  = COALESCE(stickers.emoji, excluded.emoji),
                 label  = COALESCE(stickers.label, excluded.label),
                 emotion = COALESCE(stickers.emotion, excluded.emotion),
                 tagged_at = COALESCE(stickers.tagged_at, excluded.tagged_at),
                 source = CASE WHEN excluded.source = 'inbound'
                               THEN 'inbound' ELSE stickers.source END",
            params![
                sticker.platform,
                sticker.key,
                sticker.handle,
                sticker.mime,
                sticker.form,
                sticker.origin,
                sticker.emoji,
                sticker.label,
                sticker.emotion,
                sticker.source,
                sticker.emotion.as_ref().map(|_| now),
                now
            ],
        )?;
    }
    Ok(())
}

fn list_stickers(
    conn: &Connection,
    filter: &StickerFilter,
    limit: u32,
    offset: u32,
) -> Result<Vec<StickerRecord>> {
    let (mode, emotion) = match filter {
        StickerFilter::All => (0i64, String::new()),
        StickerFilter::Untagged => (1, String::new()),
        StickerFilter::Emotion(emotion) => (2, emotion.clone()),
    };
    let mut statement = conn.prepare(
        "SELECT id, platform, handle, mime, form, origin, emoji, label, emotion,
                description, source, sent_count, last_sent_at, created_at, tag_error,
                tag_attempts, tag_requested_at
         FROM stickers
         WHERE ?1 = 0
            OR (?1 = 1 AND emotion IS NULL)
            OR (?1 = 2 AND emotion = ?2)
         ORDER BY id DESC
         LIMIT ?3 OFFSET ?4",
    )?;
    let rows = statement.query_map(params![mode, emotion, limit, offset], sticker_from_row)?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

fn load_sticker(conn: &Connection, id: i64) -> Result<Option<StickerRecord>> {
    Ok(conn
        .query_row(
            "SELECT id, platform, handle, mime, form, origin, emoji, label, emotion,
                    description, source, sent_count, last_sent_at, created_at, tag_error,
                    tag_attempts, tag_requested_at
             FROM stickers WHERE id = ?1",
            params![id],
            sticker_from_row,
        )
        .optional()?)
}

fn sticker_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<StickerRecord> {
    Ok(StickerRecord {
        id: row.get(0)?,
        platform: row.get(1)?,
        handle: row.get(2)?,
        mime: row.get(3)?,
        form: row.get(4)?,
        origin: row.get(5)?,
        emoji: row.get(6)?,
        label: row.get(7)?,
        emotion: row.get(8)?,
        description: row.get(9)?,
        source: row.get(10)?,
        sent_count: row.get(11)?,
        last_sent_at: row.get(12)?,
        created_at: row.get(13)?,
        tag_error: row.get(14)?,
        tag_attempts: row.get(15)?,
        tag_requested_at: row.get(16)?,
    })
}

pub(crate) fn form_name(form: MediaForm) -> &'static str {
    match form {
        MediaForm::Still => "still",
        MediaForm::Animated => "animated",
        MediaForm::Motion => "motion",
    }
}

fn origin_name(origin: StickerOrigin) -> &'static str {
    match origin {
        StickerOrigin::Set => "set",
        StickerOrigin::Panel => "panel",
    }
}

/// Where the webui finds the bytes: the media endpoint keys by store id.
pub fn sticker_media_id(record: &StickerRecord) -> Option<String> {
    MediaStore::uri_id(&record.handle).ok().map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::event::{ActorRef, EventOrigin, Media, MediaHandle};

    fn sticker_event(emoji: Option<&str>, label: &str) -> Event {
        let mut event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member"),
            "1".to_string(),
            "",
        );
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("a platform event");
        };
        platform.parts.clear();
        platform.parts.push(Part::Sticker {
            media: Media::new(
                MediaHandle("file-id".to_string()),
                MediaHandle("unique-1".to_string()),
                Some("image/webp".to_string()),
            ),
            form: MediaForm::Animated,
            origin: StickerOrigin::Set,
            label: Some(label.to_string()),
            emoji: emoji.map(str::to_string),
        });
        crate::media::tag_event(&mut event);
        event
    }

    #[test]
    fn the_free_labels_fill_the_bucket_without_a_model() {
        let stickers = stickers_in_event(&sticker_event(Some("😅"), "Old memes"));
        assert_eq!(stickers.len(), 1);
        assert_eq!(stickers[0].emotion.as_deref(), Some("speechless"));
        assert_eq!(stickers[0].form, "animated");
        assert_eq!(stickers[0].origin, "set");
        assert_eq!(stickers[0].key, "unique-1");
        assert_eq!(
            stickers[0].handle,
            MediaStore::uri(&MediaHandle("unique-1".to_string()), Some("image/webp"))
        );
    }

    #[test]
    fn an_unknown_emoji_leaves_the_sticker_untagged() {
        let stickers = stickers_in_event(&sticker_event(Some("🍋"), "??"));
        assert_eq!(stickers[0].emotion, None);
    }

    #[tokio::test]
    async fn an_emoji_the_table_learned_later_fills_the_bucket_on_start() {
        let database = Database::in_memory().await.unwrap();
        // A row filed before its emoji joined the table: the free label is
        // there, the bucket is not, and only a re-read can find it.
        database
            .record_stickers(vec![NewSticker {
                platform: "telegram".to_string(),
                key: "unique-1".to_string(),
                handle: MediaStore::uri(&MediaHandle("unique-1".to_string()), Some("image/webp")),
                mime: Some("image/webp".to_string()),
                form: "still",
                origin: "set",
                emoji: Some("😣".to_string()),
                label: None,
                emotion: None,
                source: "import",
            }])
            .await
            .unwrap();

        assert_eq!(database.reclassify_free_stickers().await.unwrap(), 1);
        let row = &database
            .list_stickers(StickerFilter::All, 1, 0)
            .await
            .unwrap()[0];
        assert_eq!(row.emotion.as_deref(), Some("tired"));

        // The pass only fills empty buckets: a manual choice is never undone.
        database
            .set_sticker_emotion(row.id, Some("laugh".to_string()))
            .await
            .unwrap();
        assert_eq!(database.reclassify_free_stickers().await.unwrap(), 0);
        let row = &database
            .list_stickers(StickerFilter::All, 1, 0)
            .await
            .unwrap()[0];
        assert_eq!(row.emotion.as_deref(), Some("laugh"));
    }

    #[tokio::test]
    async fn appending_an_event_records_its_stickers() {
        let database = Database::in_memory().await.unwrap();
        database
            .append_event(&sticker_event(Some("😅"), "Old memes"))
            .await
            .unwrap();
        // The same sticker in a second message must not add a second row.
        database
            .append_event(&sticker_event(Some("😅"), "Old memes"))
            .await
            .unwrap();

        let stickers = database
            .list_stickers(StickerFilter::All, 50, 0)
            .await
            .unwrap();
        assert_eq!(stickers.len(), 1);
        assert_eq!(stickers[0].emotion.as_deref(), Some("speechless"));
        assert_eq!(database.sticker_count().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn a_sticker_counts_the_messages_that_carry_it() {
        let database = Database::in_memory().await.unwrap();
        database
            .append_event(&sticker_event(Some("😅"), "Old memes"))
            .await
            .unwrap();
        let sticker = &database
            .list_stickers(StickerFilter::All, 1, 0)
            .await
            .unwrap()[0];

        let counts = database
            .sticker_reference_counts(vec![
                sticker.handle.clone(),
                "media://inbound/never-seen.webp".to_string(),
            ])
            .await
            .unwrap();
        assert_eq!(counts.get(&sticker.handle), Some(&1));
        assert_eq!(
            counts.get("media://inbound/never-seen.webp"),
            Some(&0),
            "a handle no message carries counts zero"
        );
    }

    #[tokio::test]
    async fn a_manual_bucket_survives_the_next_free_tag() {
        let database = Database::in_memory().await.unwrap();
        database
            .append_event(&sticker_event(Some("😅"), "Old memes"))
            .await
            .unwrap();
        let id = database
            .list_stickers(StickerFilter::All, 1, 0)
            .await
            .unwrap()[0]
            .id;

        assert!(
            database
                .set_sticker_emotion(id, Some("laugh".to_string()))
                .await
                .unwrap()
        );
        database
            .append_event(&sticker_event(Some("😅"), "Old memes"))
            .await
            .unwrap();

        let sticker = &database
            .list_stickers(StickerFilter::All, 1, 0)
            .await
            .unwrap()[0];
        assert_eq!(sticker.emotion.as_deref(), Some("laugh"));
        assert!(sticker.last_sent_at.is_none());
    }

    #[tokio::test]
    async fn deleting_a_sticker_removes_its_row() {
        let database = Database::in_memory().await.unwrap();
        database
            .append_event(&sticker_event(Some("😅"), "Old memes"))
            .await
            .unwrap();
        let id = database
            .list_stickers(StickerFilter::All, 1, 0)
            .await
            .unwrap()[0]
            .id;

        let deleted = database.delete_sticker(id).await.unwrap().unwrap();
        assert_eq!(deleted.id, id);
        assert!(database.delete_sticker(id).await.unwrap().is_none());
        assert_eq!(database.sticker_count().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn backfill_files_the_stickers_of_messages_stored_before_the_library() {
        let database = Database::in_memory().await.unwrap();
        database
            .append_event(&sticker_event(Some("😅"), "Old memes"))
            .await
            .unwrap();
        // A library that predates the ingest hook: the message is stored, the
        // row is not, and the scan has not run yet.
        database
            .write(|conn| {
                conn.execute("DELETE FROM stickers", [])?;
                conn.execute("DELETE FROM sticker_meta", [])?;
                Ok(())
            })
            .await
            .unwrap();

        assert_eq!(database.backfill_stickers().await.unwrap(), 1);
        let stickers = database
            .list_stickers(StickerFilter::All, 50, 0)
            .await
            .unwrap();
        assert_eq!(stickers.len(), 1);
        assert_eq!(stickers[0].emotion.as_deref(), Some("speechless"));

        // The flag makes it a one-time pass rather than a scan on every start.
        database
            .write(|conn| {
                conn.execute("DELETE FROM stickers", [])?;
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(database.backfill_stickers().await.unwrap(), 0);
        assert_eq!(database.sticker_count().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn a_motion_sticker_is_queued_for_the_tagger_but_a_lottie_is_not() {
        let database = Database::in_memory().await.unwrap();
        database
            .write(|conn| {
                insert_stickers(
                    conn,
                    &[
                        NewSticker {
                            platform: "telegram".to_string(),
                            key: "video-1".to_string(),
                            handle: "media://inbound/video-1.webm".to_string(),
                            mime: Some("video/webm".to_string()),
                            form: "motion",
                            origin: "set",
                            emoji: Some("👋".to_string()),
                            label: None,
                            emotion: None,
                            source: "inbound",
                        },
                        NewSticker {
                            platform: "telegram".to_string(),
                            key: "lottie-1".to_string(),
                            handle: "media://inbound/lottie-1.tgs".to_string(),
                            mime: Some("application/x-tgsticker".to_string()),
                            form: "animated",
                            origin: "set",
                            emoji: Some("👋".to_string()),
                            label: None,
                            emotion: None,
                            source: "inbound",
                        },
                    ],
                )
            })
            .await
            .unwrap();

        // A webm is a loop of frames the tagger decodes itself; a lottie is
        // vector data no model reads, so it stays out of the queue.
        let tasks = database
            .claim_sticker_tags(TagQueue::Received, 10, 3, 60_000)
            .await
            .unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].mime.as_deref(), Some("video/webm"));
    }

    /// Three pictures in one bucket, none of them ever sent.
    async fn insert_bucket(database: &Database, bucket: &str, count: usize) {
        let stickers: Vec<NewSticker> = (0..count)
            .map(|index| NewSticker {
                platform: "telegram".to_string(),
                key: format!("{bucket}-{index}"),
                handle: format!("media://inbound/{bucket}-{index}.webp"),
                mime: Some("image/webp".to_string()),
                form: "still",
                origin: "set",
                emoji: Some("😂".to_string()),
                label: None,
                emotion: Some(bucket.to_string()),
                source: "import",
            })
            .collect();
        database
            .write(move |conn| insert_stickers(conn, &stickers))
            .await
            .unwrap();
    }

    async fn bucket_ids(database: &Database, bucket: &str) -> Vec<i64> {
        let bucket = bucket.to_string();
        database
            .read(move |conn| {
                let mut statement =
                    conn.prepare("SELECT id FROM stickers WHERE emotion = ?1 ORDER BY id")?;
                let rows = statement.query_map(params![bucket], |row| row.get(0))?;
                Ok(rows.collect::<rusqlite::Result<Vec<i64>>>()?)
            })
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_picture_sits_out_after_it_was_sent() {
        let database = Database::in_memory().await.unwrap();
        let now = 1_000_000_000_000i64;
        insert_bucket(&database, "laugh", 2).await;
        let ids = bucket_ids(&database, "laugh").await;

        // Nothing has gone out yet: both pictures are candidates.
        let picks = database
            .pick_sticker_for_reply("telegram", "laugh", false, "chat:-100", 8, now)
            .await
            .unwrap();
        assert_eq!(picks.len(), 2);

        let sent = ids[0];
        database
            .write(move |conn| {
                conn.execute(
                    "UPDATE stickers SET last_sent_at = ?2 WHERE id = ?1",
                    params![sent, now],
                )?;
                Ok(())
            })
            .await
            .unwrap();

        let picks = database
            .pick_sticker_for_reply("telegram", "laugh", false, "chat:-100", 8, now + 1000)
            .await
            .unwrap();
        assert_eq!(
            picks.iter().map(|sticker| sticker.id).collect::<Vec<_>>(),
            vec![ids[1]],
            "the picture that just went out waits out the cooldown"
        );

        let picks = database
            .pick_sticker_for_reply(
                "telegram",
                "laugh",
                false,
                "chat:-100",
                8,
                now + STICKER_COOLDOWN_MS + 1,
            )
            .await
            .unwrap();
        assert_eq!(picks.len(), 2, "the cooldown ends");
    }

    #[tokio::test]
    async fn the_last_two_pictures_sit_out() {
        let database = Database::in_memory().await.unwrap();
        let now = 1_000_000_000_000i64;
        insert_bucket(&database, "laugh", 3).await;
        let ids = bucket_ids(&database, "laugh").await;

        // Both went out an hour ago, so the clock alone would let them back in;
        // the "last two this Conversation saw" rule is what keeps them out.
        for (index, id) in ids.iter().take(2).enumerate() {
            database
                .record_sticker_send(
                    "chat:-100",
                    "laugh",
                    None,
                    Some(*id),
                    now - 3_600_000 + index as i64,
                )
                .await
                .unwrap();
        }

        let picks = database
            .pick_sticker_for_reply("telegram", "laugh", false, "chat:-100", 8, now)
            .await
            .unwrap();
        assert_eq!(
            picks.iter().map(|sticker| sticker.id).collect::<Vec<_>>(),
            vec![ids[2]],
            "the two the Conversation saw last cannot repeat yet"
        );

        let relaxed = database
            .pick_stickers("telegram", "laugh", false, 8)
            .await
            .unwrap();
        assert_eq!(
            relaxed.len(),
            3,
            "the fallback drops the cooldown when the bucket is too small"
        );
    }
}
