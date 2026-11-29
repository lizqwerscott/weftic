//! Provider-side file ids for media that already lives in the store.
//!
//! The bytes stay in the media store; what is cached here is the id the
//! provider handed back after the one upload, so a picture costs a few bytes of
//! JSON per request instead of its base64 payload, and one upload per lifetime
//! instead of one per turn.

use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use crate::database::Database;

/// One media handle as the provider's file store knows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaFile {
    /// The `media://` handle the store gave the bytes.
    pub media_id: String,
    /// The provider's file id (`file-api-...`).
    pub file_id: String,
    /// The size of the uploaded bytes, for accounting.
    pub bytes: i64,
    /// The purpose the file was uploaded with.
    pub purpose: String,
    /// When the upload happened, in milliseconds.
    pub uploaded_at: i64,
    /// When the provider forgets it, if it ever does.
    pub expires_at: Option<i64>,
}

impl Database {
    pub(crate) async fn init_media_files_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS media_files (
                     media_id    TEXT PRIMARY KEY,
                     file_id     TEXT NOT NULL,
                     bytes       INTEGER NOT NULL,
                     purpose     TEXT NOT NULL,
                     uploaded_at INTEGER NOT NULL,
                     expires_at  INTEGER
                 );",
            )?;
            Ok(())
        })
        .await
    }

    /// The live file id for a media handle, if one was already uploaded and has
    /// not expired.
    pub async fn media_file(&self, media_id: &str, now: i64) -> Result<Option<MediaFile>> {
        if media_id.is_empty() {
            return Ok(None);
        }
        let media_id = media_id.to_string();
        self.read(move |conn| {
            let file = conn
                .query_row(
                    "SELECT media_id, file_id, bytes, purpose, uploaded_at, expires_at
                       FROM media_files
                      WHERE media_id = ?1
                        AND (expires_at IS NULL OR expires_at > ?2)",
                    params![media_id, now],
                    |row| {
                        Ok(MediaFile {
                            media_id: row.get(0)?,
                            file_id: row.get(1)?,
                            bytes: row.get(2)?,
                            purpose: row.get(3)?,
                            uploaded_at: row.get(4)?,
                            expires_at: row.get(5)?,
                        })
                    },
                )
                .optional()?;
            Ok(file)
        })
        .await
    }

    /// Remember a fresh upload, replacing whatever the handle pointed at.
    pub async fn remember_media_file(&self, file: MediaFile) -> Result<()> {
        if file.media_id.is_empty() || file.file_id.is_empty() {
            anyhow::bail!("a media file needs both an upload id and a media handle");
        }
        self.write(move |conn| {
            conn.execute(
                "INSERT OR REPLACE INTO media_files
                     (media_id, file_id, bytes, purpose, uploaded_at, expires_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    file.media_id,
                    file.file_id,
                    file.bytes,
                    file.purpose,
                    file.uploaded_at,
                    file.expires_at
                ],
            )?;
            Ok(())
        })
        .await
    }

    /// Drop a mapping the provider no longer honours.
    pub async fn forget_media_file(&self, media_id: &str) -> Result<()> {
        if media_id.is_empty() {
            return Ok(());
        }
        let media_id = media_id.to_string();
        self.write(move |conn| {
            conn.execute(
                "DELETE FROM media_files WHERE media_id = ?1",
                params![media_id],
            )?;
            Ok(())
        })
        .await
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    fn uploaded(media_id: &str, uploaded_at: i64, expires_at: Option<i64>) -> MediaFile {
        MediaFile {
            media_id: media_id.to_string(),
            file_id: format!("file-api-{}", media_id.len()),
            bytes: 8,
            purpose: crate::llm::files::FILES_PURPOSE.to_string(),
            uploaded_at,
            expires_at,
        }
    }

    #[tokio::test]
    async fn an_upload_is_found_until_the_provider_forgets_it() {
        let database = Database::in_memory().await.unwrap();
        let media_id = "media://inbound/a.png";

        assert_eq!(database.media_file(media_id, 10).await.unwrap(), None);

        database
            .remember_media_file(uploaded(media_id, 10, Some(20)))
            .await
            .unwrap();

        assert_eq!(
            database
                .media_file(media_id, 10)
                .await
                .unwrap()
                .map(|file| file.file_id),
            Some("file-api-21".to_string()),
            "a live upload is reused instead of uploading again"
        );
        assert_eq!(
            database.media_file(media_id, 20).await.unwrap(),
            None,
            "an expired upload must not be named any more"
        );
    }

    #[tokio::test]
    async fn a_permanent_upload_never_expires() {
        let database = Database::in_memory().await.unwrap();
        let media_id = "media://inbound/permanent.png";
        database
            .remember_media_file(uploaded(media_id, 10, None))
            .await
            .unwrap();

        assert_eq!(
            database
                .media_file(media_id, i64::MAX)
                .await
                .unwrap()
                .map(|file| file.media_id),
            Some(media_id.to_string())
        );
    }

    #[tokio::test]
    async fn forgetting_a_handle_drops_its_upload_id() {
        let database = Database::in_memory().await.unwrap();
        let media_id = "media://inbound/b.png";
        database
            .remember_media_file(uploaded(media_id, 10, None))
            .await
            .unwrap();

        database.forget_media_file(media_id).await.unwrap();

        assert_eq!(database.media_file(media_id, 10).await.unwrap(), None);
    }

    #[tokio::test]
    async fn an_empty_id_is_never_a_hit() {
        let database = Database::in_memory().await.unwrap();
        assert_eq!(database.media_file("", 10).await.unwrap(), None);
        assert_eq!(
            database
                .remember_media_file(uploaded("", 10, None))
                .await
                .unwrap_err()
                .to_string(),
            "a media file needs both an upload id and a media handle"
        );
    }
}
