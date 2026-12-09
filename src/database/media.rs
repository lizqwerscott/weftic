//! The media ledger: one row per inbound attachment (and per outbound send).
//!
//! The store on disk holds bytes; this table holds the *state* of a transfer —
//! pending, downloading (with progress), ready, failed — so the model, the
//! webui and the pruner all read one authoritative record instead of guessing
//! from a file's presence.

use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use super::Database;

pub const STATUS_PENDING: &str = "pending";
pub const STATUS_DOWNLOADING: &str = "downloading";
pub const STATUS_READY: &str = "ready";
pub const STATUS_FAILED: &str = "failed";
pub const STATUS_SENT: &str = "sent";

pub const DIRECTION_INBOUND: &str = "inbound";
pub const DIRECTION_OUTBOUND: &str = "outbound";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaRecord {
    pub id: String,
    pub direction: String,
    pub event_id: Option<u64>,
    pub thread_id: Option<String>,
    pub channel: String,
    pub file_name: Option<String>,
    /// What the attachment *is*, as the bytes say — corrected by sniffing the
    /// stored file when the channel got it wrong (§11.5).
    pub mime: Option<String>,
    /// What the channel claimed before the bytes were sniffed. Kept so the
    /// ledger can show "declared file, actually image/jpeg"; empty when the
    /// channel declared nothing.
    pub declared_mime: Option<String>,
    pub kind: String,
    /// The coarse bucket this row browses under, computed by [`CLASS_SQL`] from
    /// what the bytes are rather than from what the channel called them.
    pub class: String,
    pub size: u64,
    pub bytes_done: u64,
    pub status: String,
    pub path: Option<String>,
    pub error: Option<String>,
    pub created_at: u64,
    pub ready_at: Option<u64>,
    pub last_used_at: Option<u64>,
    /// MD5 of the bytes, as lowercase hex; the content identity used to share
    /// one stored file between re-sent attachments (§11.5.1).
    pub digest: Option<String>,
}

impl MediaRecord {
    pub fn progress(&self) -> String {
        match self.status.as_str() {
            STATUS_DOWNLOADING => {
                let done = human_bytes(self.bytes_done);
                if let Some(percent) = self.bytes_done.saturating_mul(100).checked_div(self.size) {
                    format!(
                        "downloading {percent}% ({done} of {})",
                        human_bytes(self.size)
                    )
                } else {
                    format!("downloading {done}")
                }
            }
            STATUS_READY | STATUS_SENT => format!("ready ({})", human_bytes(self.size)),
            STATUS_FAILED => format!(
                "failed: {}",
                self.error.as_deref().unwrap_or("unknown reason")
            ),
            STATUS_PENDING => "queued".to_string(),
            other => other.to_string(),
        }
    }
}

pub fn human_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    let value = bytes as f64;

    if bytes < 1024 {
        return format!("{bytes} B");
    }
    if value < KIB * KIB {
        return format!("{:.1} KiB", value / KIB);
    }
    if value < KIB * KIB * KIB {
        return format!("{:.1} MiB", value / (KIB * KIB));
    }

    format!("{:.2} GiB", value / (KIB * KIB * KIB))
}

/// The `kind` an outbound send records, in the same words the inbound side
/// uses (`photo`, `voice`, `video`, `document`), derived from the mime the
/// channel puts on the wire.
pub fn kind_of(mime: Option<&str>) -> &'static str {
    match mime.unwrap_or_default().split('/').next() {
        Some("image") => "photo",
        Some("audio") => "voice",
        Some("video") => "video",
        _ => "document",
    }
}

#[derive(Debug, Clone)]
pub struct NewMedia<'a> {
    pub id: &'a str,
    pub event_id: Option<u64>,
    pub thread_id: Option<&'a str>,
    pub channel: &'a str,
    pub file_name: Option<&'a str>,
    pub mime: Option<&'a str>,
    pub kind: &'a str,
}

#[derive(Debug, Clone)]
pub struct SentMedia<'a> {
    pub id: &'a str,
    pub thread_id: Option<&'a str>,
    pub channel: &'a str,
    pub file_name: &'a str,
    pub mime: Option<&'a str>,
    pub size: u64,
    pub path: &'a str,
}

/// Whether a ledger status means the bytes are on disk.
pub fn is_available(status: &str) -> bool {
    matches!(status, STATUS_READY | STATUS_SENT)
}

/// How much one browse class holds. `files` and `bytes` count the rows whose
/// bytes are on disk; `pending` counts the ones still being fetched.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ClassUsage {
    pub files: u64,
    pub bytes: u64,
    pub pending: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MediaUsage {
    pub files: u64,
    pub bytes: u64,
    pub pending: u64,
    /// One entry per class that has rows, heaviest first.
    pub classes: Vec<(String, ClassUsage)>,
}

/// What to list: an optional direction and an optional browse class, both of
/// which the SQL treats as `NULL` = "every".
#[derive(Debug, Clone, Default)]
pub struct MediaFilter {
    pub direction: Option<String>,
    pub class: Option<String>,
}

const COLUMNS: &str = "id, direction, event_id, thread_id, channel, file_name, mime, declared_mime, kind, size, bytes_done, status, path, error, created_at, ready_at, last_used_at, digest";

/// The coarse bucket a row browses under: `image`, `sticker`, `audio`, `video`
/// or `file`.
///
/// `kind` alone is not enough to sort a ledger by. Two rows lie about what they
/// hold: an outbound send records `document` for everything it ships, and a
/// picture the user sent uncompressed arrives as a `document` whose mime says
/// `image/jpeg`. So the class looks at both, and at the *declared* mime too,
/// because a queued row has none of its own yet. A sticker still wins over
/// image: a store sticker is an `image/webp` but nobody wants it in the photo
/// grid.
pub const CLASS_SQL: &str = "CASE \
     WHEN kind = 'sticker' THEN 'sticker' \
     WHEN kind = 'photo' OR mime LIKE 'image/%' OR declared_mime LIKE 'image/%' THEN 'image' \
     WHEN kind = 'voice' OR mime LIKE 'audio/%' OR declared_mime LIKE 'audio/%' THEN 'audio' \
     WHEN mime LIKE 'video/%' OR declared_mime LIKE 'video/%' THEN 'video' \
     ELSE 'file' END";

/// The classes the ledger can report, in the order the page shows them.
pub const CLASSES: [&str; 5] = ["image", "sticker", "audio", "video", "file"];

fn row(row: &rusqlite::Row<'_>) -> rusqlite::Result<MediaRecord> {
    Ok(MediaRecord {
        id: row.get(0)?,
        direction: row.get(1)?,
        event_id: row.get::<_, Option<i64>>(2)?.map(|id| id as u64),
        thread_id: row.get(3)?,
        channel: row.get(4)?,
        file_name: row.get(5)?,
        mime: row.get(6)?,
        declared_mime: row.get(7)?,
        kind: row.get(8)?,
        size: row.get::<_, i64>(9)? as u64,
        bytes_done: row.get::<_, i64>(10)? as u64,
        status: row.get(11)?,
        path: row.get(12)?,
        error: row.get(13)?,
        created_at: row.get::<_, i64>(14)? as u64,
        ready_at: row.get::<_, Option<i64>>(15)?.map(|at| at as u64),
        last_used_at: row.get::<_, Option<i64>>(16)?.map(|at| at as u64),
        digest: row.get(17)?,
        class: row.get(18)?,
    })
}

fn now_ms() -> u64 {
    crate::event::Timestamp::now().as_millis() as u64
}

impl Database {
    pub async fn init_media_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS media (
                   id           TEXT PRIMARY KEY,
                   direction    TEXT NOT NULL,
                   event_id     INTEGER,
                   thread_id    TEXT,
                   channel      TEXT NOT NULL DEFAULT '',
                   file_name    TEXT,
                   mime         TEXT,
                   declared_mime TEXT,
                   kind         TEXT NOT NULL DEFAULT 'file',
                   size         INTEGER NOT NULL DEFAULT 0,
                   bytes_done   INTEGER NOT NULL DEFAULT 0,
                   status       TEXT NOT NULL,
                   path         TEXT,
                   error        TEXT,
                   created_at   INTEGER NOT NULL,
                   ready_at     INTEGER,
                   last_used_at INTEGER,
                   digest       TEXT
                 );
                 CREATE INDEX IF NOT EXISTS media_status ON media(status);
                 CREATE INDEX IF NOT EXISTS media_thread ON media(thread_id);
                 CREATE INDEX IF NOT EXISTS media_direction ON media(direction, created_at);",
            )?;

            // Rows written before content addressing carry no digest; the
            // downloader fills them in on startup.
            let digested: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM pragma_table_info('media') WHERE name = 'digest'",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            if digested.is_none() {
                conn.execute_batch("ALTER TABLE media ADD COLUMN digest TEXT;")?;
            }
            // Same for the mime the channel claimed: rows written before this
            // column exists keep `NULL` as "not looked at yet", which is what
            // the startup pass keys on; it never rewrites a row that has one.
            let declared: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM pragma_table_info('media') WHERE name = 'declared_mime'",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            if declared.is_none() {
                conn.execute_batch("ALTER TABLE media ADD COLUMN declared_mime TEXT;")?;
            }
            conn.execute_batch("CREATE INDEX IF NOT EXISTS media_digest ON media(digest);")?;

            Ok(())
        })
        .await
    }

    pub async fn insert_media_pending(&self, new: NewMedia<'_>) -> Result<bool> {
        let NewMedia {
            id,
            event_id,
            thread_id,
            channel,
            file_name,
            mime,
            kind,
        } = new;
        let at = now_ms() as i64;
        let (id, thread_id, channel, file_name, mime, kind) = (
            id.to_owned(),
            thread_id.map(str::to_owned),
            channel.to_owned(),
            file_name.map(str::to_owned),
            mime.map(str::to_owned),
            kind.to_owned(),
        );
        let event_id = event_id.map(|id| id as i64);

        self.write(move |conn| {
            let changed = conn.execute(
                "INSERT OR IGNORE INTO media
                   (id, direction, event_id, thread_id, channel, file_name, mime, declared_mime,
                    kind, size, bytes_done, status, path, error, created_at, ready_at, last_used_at)
                 VALUES (?1, 'inbound', ?2, ?3, ?4, ?5, ?6, COALESCE(?6, ''), ?7, 0, 0, 'pending',
                         NULL, NULL, ?8, NULL, ?8)",
                params![id, event_id, thread_id, channel, file_name, mime, kind, at],
            )?;

            Ok(changed > 0)
        })
        .await
    }

    pub async fn mark_media_downloading(&self, id: &str, size: Option<u64>) -> Result<()> {
        let id = id.to_owned();
        let size = size.map(|size| size as i64);
        self.write(move |conn| {
            conn.execute(
                "UPDATE media SET status = 'downloading', size = COALESCE(?2, size) WHERE id = ?1",
                params![id, size],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn update_media_progress(
        &self,
        id: &str,
        done: u64,
        size: Option<u64>,
    ) -> Result<()> {
        let id = id.to_owned();
        let done = done as i64;
        let size = size.map(|size| size as i64);
        self.write(move |conn| {
            conn.execute(
                "UPDATE media SET bytes_done = ?2, size = COALESCE(?3, size) WHERE id = ?1",
                params![id, done, size],
            )?;
            Ok(())
        })
        .await
    }

    /// Mark a transfer ready. `digest` is the MD5 of the bytes when the caller
    /// hashed them, `mime` what the bytes turned out to be when the caller
    /// sniffed them; `None` keeps whatever the row already carries.
    pub async fn mark_media_ready(
        &self,
        id: &str,
        size: u64,
        path: &str,
        digest: Option<&str>,
        mime: Option<&str>,
    ) -> Result<()> {
        let id = id.to_owned();
        let path = path.to_owned();
        let digest = digest.map(str::to_owned);
        let mime = mime.map(str::to_owned);
        let at = now_ms() as i64;
        self.write(move |conn| {
            conn.execute(
                "UPDATE media
                    SET   status = 'ready', size = ?2, bytes_done = ?2, path = ?3,
                          error = NULL, ready_at = ?4, last_used_at = ?4,
                          digest = COALESCE(?5, digest), mime = COALESCE(?6, mime)
                  WHERE  id = ?1",
                params![id, size as i64, path, at, digest, mime],
            )?;
            Ok(())
        })
        .await
    }

    /// Record what a channel claimed and what the bytes turned out to be, for a
    /// row stored before the ledger kept both. `declared` is the old claim
    /// (`""` when the channel made none); `mime` is the sniffed type, `None`
    /// keeping the old one when the header was not recognised.
    pub async fn set_media_mime(&self, id: &str, declared: &str, mime: Option<&str>) -> Result<()> {
        let id = id.to_owned();
        let declared = declared.to_owned();
        let mime = mime.map(str::to_owned);
        self.write(move |conn| {
            conn.execute(
                "UPDATE media SET declared_mime = ?2, mime = COALESCE(?3, mime) WHERE id = ?1",
                params![id, declared, mime],
            )?;
            Ok(())
        })
        .await
    }

    /// Record the content identity of a row that was stored earlier.
    pub async fn set_media_digest(&self, id: &str, digest: &str) -> Result<()> {
        let id = id.to_owned();
        let digest = digest.to_owned();
        self.write(move |conn| {
            conn.execute(
                "UPDATE media SET digest = ?2 WHERE id = ?1",
                params![id, digest],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn mark_media_failed(&self, id: &str, error: &str) -> Result<()> {
        let id = id.to_owned();
        let error = error.to_owned();
        self.write(move |conn| {
            conn.execute(
                "UPDATE media SET status = 'failed', error = ?2 WHERE id = ?1",
                params![id, error],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn record_media_sent(&self, sent: SentMedia<'_>) -> Result<()> {
        let SentMedia {
            id,
            thread_id,
            channel,
            file_name,
            mime,
            size,
            path,
        } = sent;
        // The ledger's `kind` is what the attachment *is*; a send used to record
        // `document` for a photo and a voice note alike, which made the ledger
        // unable to tell one outbound picture from another.
        let kind = kind_of(mime);
        let (id, thread_id, channel, file_name, mime, path) = (
            id.to_owned(),
            thread_id.map(str::to_owned),
            channel.to_owned(),
            file_name.to_owned(),
            mime.map(str::to_owned),
            path.to_owned(),
        );
        let at = now_ms() as i64;
        let size = size as i64;

        self.write(move |conn| {
            conn.execute(
                "INSERT OR REPLACE INTO media
                   (id, direction, event_id, thread_id, channel, file_name, mime, declared_mime,
                    kind, size, bytes_done, status, path, error, created_at, ready_at, last_used_at)
                 VALUES (?1, 'outbound', NULL, ?2, ?3, ?4, ?5, COALESCE(?5, ''), ?9,
                         ?6, ?6, 'sent', ?7, NULL, ?8, ?8, ?8)",
                params![
                    id, thread_id, channel, file_name, mime, size, path, at, kind
                ],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn media_record(&self, id: &str) -> Result<Option<MediaRecord>> {
        let id = id.to_owned();
        self.read(move |conn| {
            let sql = format!("SELECT {COLUMNS}, {CLASS_SQL} AS class FROM media WHERE id = ?1");
            Ok(conn.query_row(&sql, params![id], row).optional()?)
        })
        .await
    }

    /// The stored files whose bytes hash to `digest`, oldest first. The
    /// downloader links a re-sent attachment to one of these instead of keeping
    /// a second copy (§11.5.1).
    pub async fn media_paths_with_digest(&self, digest: &str) -> Result<Vec<String>> {
        let digest = digest.to_owned();
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT path FROM media
                  WHERE digest = ?1
                    AND path IS NOT NULL
                    AND status IN (?2, ?3)
                  ORDER BY created_at, id",
            )?;
            let rows = statement
                .query_map(params![digest, STATUS_READY, STATUS_SENT], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .await
    }

    pub async fn list_media(&self, filter: &MediaFilter, limit: u32) -> Result<Vec<MediaRecord>> {
        let MediaFilter { direction, class } = filter.clone();
        self.read(move |conn| {
            let sql = format!(
                "SELECT {COLUMNS}, {CLASS_SQL} AS class FROM media
                  WHERE (?1 IS NULL OR direction = ?1)
                    AND (?2 IS NULL OR {CLASS_SQL} = ?2)
                  ORDER BY created_at DESC, id DESC
                  LIMIT ?3"
            );
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt
                .query_map(params![direction, class, limit as i64], row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .await
    }

    /// Forget rows whose bytes are gone (the store's TTL prune, a manual `rm`,
    /// a wiped workspace). Returns the ids that were dropped.
    ///
    /// Rows still in flight are left alone: they have no bytes yet by design.
    pub async fn forget_missing_media(&self) -> Result<Vec<String>> {
        let rows = self.list_media(&MediaFilter::default(), 10_000).await?;
        let mut gone = Vec::new();

        for record in rows {
            if !is_available(&record.status) {
                continue;
            }

            let on_disk = record
                .path
                .as_deref()
                .is_some_and(|path| std::path::Path::new(path).is_file());
            if on_disk {
                continue;
            }

            self.delete_media(&record.id).await?;
            gone.push(record.id);
        }

        Ok(gone)
    }

    pub async fn media_usage(&self) -> Result<MediaUsage> {
        self.read(|conn| {
            let (files, bytes): (i64, i64) = conn.query_row(
                "SELECT COUNT(*), COALESCE(SUM(size), 0) FROM media WHERE status IN ('ready', 'sent')",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let pending: i64 = conn.query_row(
                "SELECT COUNT(*) FROM media WHERE status IN ('pending', 'downloading')",
                [],
                |row| row.get(0),
            )?;

            let sql = format!(
                "SELECT {CLASS_SQL} AS class,
                        COALESCE(SUM(CASE WHEN status IN ('ready', 'sent') THEN 1 ELSE 0 END), 0),
                        COALESCE(SUM(CASE WHEN status IN ('ready', 'sent') THEN size ELSE 0 END), 0),
                        COALESCE(SUM(CASE WHEN status IN ('pending', 'downloading') THEN 1 ELSE 0 END), 0)
                   FROM media
                  GROUP BY 1
                  ORDER BY 3 DESC, 1"
            );
            let mut stmt = conn.prepare(&sql)?;
            let classes = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        ClassUsage {
                            files: row.get::<_, i64>(1)? as u64,
                            bytes: row.get::<_, i64>(2)? as u64,
                            pending: row.get::<_, i64>(3)? as u64,
                        },
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;

            Ok(MediaUsage {
                files: files as u64,
                bytes: bytes as u64,
                pending: pending as u64,
                classes,
            })
        })
        .await
    }

    pub async fn touch_media(&self, id: &str) -> Result<()> {
        let id = id.to_owned();
        let at = now_ms() as i64;
        self.write(move |conn| {
            conn.execute(
                "UPDATE media SET last_used_at = ?2 WHERE id = ?1",
                params![id, at],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn delete_media(&self, id: &str) -> Result<Option<MediaRecord>> {
        let Some(record) = self.media_record(id).await? else {
            return Ok(None);
        };
        let id = id.to_owned();
        self.write(move |conn| {
            conn.execute("DELETE FROM media WHERE id = ?1", params![id])?;
            Ok(())
        })
        .await?;

        Ok(Some(record))
    }

    pub async fn stale_media(&self, cutoff: u64) -> Result<Vec<MediaRecord>> {
        self.read(move |conn| {
            let sql = format!(
                "SELECT {COLUMNS}, {CLASS_SQL} AS class FROM media
                  WHERE status IN ('ready', 'failed')
                    AND COALESCE(last_used_at, ready_at, created_at) < ?1
                    AND NOT EXISTS (
                        SELECT 1 FROM stickers s
                         WHERE s.handle = 'media://inbound/' || media.id
                    )"
            );
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt
                .query_map(params![cutoff as i64], row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Six rows, one per way an attachment can be labelled: a store sticker
    /// whose bytes are a plain image, a picture the channel filed as a
    /// document, a voice note, a video filed as a document, an archive, and an
    /// outbound audio send (which the ledger used to record as `document`).
    async fn seeded() -> Database {
        let db = Database::in_memory().await.expect("in-memory db");
        let inbound = |id: &'static str, mime: Option<&'static str>, kind: &'static str| NewMedia {
            id,
            event_id: None,
            thread_id: None,
            channel: "telegram",
            file_name: None,
            mime,
            kind,
        };

        db.insert_media_pending(inbound("s-1", Some("image/webp"), "sticker"))
            .await
            .expect("insert sticker");
        db.mark_media_ready("s-1", 12, "/tmp/s-1", None, None)
            .await
            .expect("sticker ready");

        db.insert_media_pending(inbound("p-1", None, "document"))
            .await
            .expect("insert picture");
        db.set_media_mime("p-1", "", Some("image/jpeg"))
            .await
            .expect("sniffed picture");
        db.mark_media_ready("p-1", 20, "/tmp/p-1", None, None)
            .await
            .expect("picture ready");

        db.insert_media_pending(inbound("v-1", Some("audio/silk"), "voice"))
            .await
            .expect("insert voice");
        db.mark_media_ready("v-1", 7, "/tmp/v-1", None, None)
            .await
            .expect("voice ready");

        db.insert_media_pending(inbound("m-1", Some("video/mp4"), "document"))
            .await
            .expect("insert video");
        db.mark_media_ready("m-1", 5, "/tmp/m-1", None, None)
            .await
            .expect("video ready");

        db.insert_media_pending(inbound("d-1", Some("application/zip"), "document"))
            .await
            .expect("insert archive");
        db.mark_media_ready("d-1", 3, "/tmp/d-1", None, None)
            .await
            .expect("archive ready");

        db.record_media_sent(SentMedia {
            id: "o-1",
            thread_id: None,
            channel: "qq",
            file_name: "song.mp3",
            mime: Some("audio/mpeg"),
            size: 30,
            path: "/tmp/o-1",
        })
        .await
        .expect("record the send");

        db
    }

    fn class_of(rows: &[MediaRecord], id: &str) -> String {
        rows.iter()
            .find(|row| row.id == id)
            .map(|row| row.class.clone())
            .unwrap_or_else(|| {
                panic!(
                    "no row `{id}` in {:?}",
                    rows.iter().map(|r| &r.id).collect::<Vec<_>>()
                )
            })
    }

    #[tokio::test]
    async fn a_row_browses_under_the_class_its_bytes_belong_to() {
        let db = seeded().await;
        let rows = db
            .list_media(&MediaFilter::default(), 50)
            .await
            .expect("list the ledger");

        assert_eq!(
            class_of(&rows, "s-1"),
            "sticker",
            "a store sticker stays out of the photo grid"
        );
        assert_eq!(
            class_of(&rows, "p-1"),
            "image",
            "a picture filed as a document is still an image"
        );
        assert_eq!(class_of(&rows, "v-1"), "audio");
        assert_eq!(
            class_of(&rows, "m-1"),
            "video",
            "a video filed as a document is still a video"
        );
        assert_eq!(class_of(&rows, "d-1"), "file");
        assert_eq!(
            class_of(&rows, "o-1"),
            "audio",
            "a sent song browses under audio"
        );
    }

    #[tokio::test]
    async fn a_class_filter_returns_only_that_class_in_either_direction() {
        let db = seeded().await;
        let audio = MediaFilter {
            direction: None,
            class: Some("audio".to_string()),
        };
        let rows = db.list_media(&audio, 50).await.expect("list by class");
        let mut ids: Vec<&str> = rows.iter().map(|row| row.id.as_str()).collect();
        ids.sort_unstable();
        assert_eq!(ids, ["o-1", "v-1"]);

        let inbound_audio = MediaFilter {
            direction: Some(DIRECTION_INBOUND.to_string()),
            class: Some("audio".to_string()),
        };
        let rows = db
            .list_media(&inbound_audio, 50)
            .await
            .expect("list inbound audio");
        let ids: Vec<&str> = rows.iter().map(|row| row.id.as_str()).collect();
        assert_eq!(
            ids,
            ["v-1"],
            "the direction and the class both narrow the list"
        );
    }

    #[tokio::test]
    async fn usage_splits_the_ledger_by_class() {
        let db = seeded().await;
        let usage = db.media_usage().await.expect("usage");

        let mut classes: Vec<(String, ClassUsage)> = usage.classes.clone();
        classes.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            classes,
            vec![
                (
                    "audio".to_string(),
                    ClassUsage {
                        files: 2,
                        bytes: 37,
                        pending: 0
                    }
                ),
                (
                    "file".to_string(),
                    ClassUsage {
                        files: 1,
                        bytes: 3,
                        pending: 0
                    }
                ),
                (
                    "image".to_string(),
                    ClassUsage {
                        files: 1,
                        bytes: 20,
                        pending: 0
                    }
                ),
                (
                    "sticker".to_string(),
                    ClassUsage {
                        files: 1,
                        bytes: 12,
                        pending: 0
                    }
                ),
                (
                    "video".to_string(),
                    ClassUsage {
                        files: 1,
                        bytes: 5,
                        pending: 0
                    }
                ),
            ]
        );
        assert_eq!(usage.files, 6);
        assert_eq!(usage.bytes, 77);
        assert_eq!(usage.pending, 0);
    }

    #[tokio::test]
    async fn a_row_still_arriving_counts_as_pending_in_its_class() {
        let db = Database::in_memory().await.expect("in-memory db");
        db.insert_media_pending(NewMedia {
            id: "q-1",
            event_id: None,
            thread_id: None,
            channel: "telegram",
            file_name: None,
            mime: Some("image/png"),
            kind: "photo",
        })
        .await
        .expect("insert");

        let usage = db.media_usage().await.expect("usage");
        assert_eq!(
            usage.classes,
            vec![(
                "image".to_string(),
                ClassUsage {
                    files: 0,
                    bytes: 0,
                    pending: 1
                }
            )],
            "a queued picture shows up under the class before its bytes land"
        );
        assert_eq!(usage.pending, 1);
    }

    #[tokio::test]
    async fn an_outbound_send_records_the_kind_its_mime_implies() {
        assert_eq!(kind_of(Some("audio/mpeg")), "voice");
        assert_eq!(kind_of(Some("image/png")), "photo");
        assert_eq!(kind_of(Some("video/mp4")), "video");
        assert_eq!(kind_of(Some("application/pdf")), "document");
        assert_eq!(kind_of(None), "document");

        let db = seeded().await;
        let record = db
            .media_record("o-1")
            .await
            .expect("read the send")
            .expect("the send is in the ledger");
        assert_eq!(
            record.kind, "voice",
            "a sent song is no longer recorded as a document"
        );
        assert_eq!(record.class, "audio");
    }

    /// The sticker library keeps its own rows, so the media sweep must not be
    /// what empties it: a picture the library still points at is the user's to
    /// delete from the sticker page, not the ledger's to forget.
    #[tokio::test]
    async fn a_sticker_the_library_kept_is_not_swept_as_stale_media() {
        let db = Database::in_memory().await.expect("in-memory db");
        let handle = crate::event::MediaHandle("unique-9".to_string());
        let id = crate::media::MediaStore::id_for(&handle, Some("image/webp"));
        db.insert_media_pending(NewMedia {
            id: &id,
            event_id: None,
            thread_id: None,
            channel: "telegram",
            file_name: None,
            mime: Some("image/webp"),
            kind: "sticker",
        })
        .await
        .expect("insert the sticker media");
        db.mark_media_ready(&id, 5, "/tmp/unique-9.webp", None, None)
            .await
            .expect("sticker ready");

        let uri = crate::media::MediaStore::uri(&handle, Some("image/webp"));
        db.write(move |conn| {
            crate::database::stickers::insert_stickers(
                conn,
                &[crate::database::stickers::NewSticker {
                    platform: "telegram".to_string(),
                    key: "unique-9".to_string(),
                    handle: uri,
                    mime: Some("image/webp".to_string()),
                    form: "still",
                    origin: "set",
                    emoji: None,
                    label: None,
                    emotion: None,
                    source: "import",
                }],
            )
        })
        .await
        .expect("record the sticker");

        let stale = db.stale_media(u64::MAX).await.expect("stale media");
        assert!(
            stale.iter().all(|row| row.id != id),
            "a sticker the library still points at must outlive the media ttl: {:?}",
            stale.iter().map(|row| &row.id).collect::<Vec<_>>()
        );
    }
}
