//! Importing a whole sticker set: the channel tells us a set exists (a sticker
//! carries its `set_name`), and this service fetches every sticker in it so the
//! library has choices beyond the handful of stickers someone happened to send.
//!
//! Only the tiny set description crosses the network here; the bytes go straight
//! into the media store, and the library row only points at them (§11.5).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tracing::{info, warn};

use crate::config::stickers::StickerConfig;
use crate::database::Database;
use crate::database::stickers::{NewSticker, form_name, sticker_media_id};
use crate::event::{MediaForm, MediaHandle};
use crate::media::MediaStore;
use crate::stickers::Taxonomy;

/// A future returned by [`StickerSource`]. The trait is object-safe, so the
/// importer can hold any channel behind one `Arc<dyn StickerSource>`.
pub type SourceFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// One sticker of a set, before its bytes are fetched.
#[derive(Debug, Clone, PartialEq)]
pub struct ImportedSticker {
    /// The platform handle that identifies the sticker across messages
    /// (Telegram: `file_unique_id`), used as the library key.
    pub key: String,
    /// The handle to download the bytes with (Telegram: `file_id`).
    pub file_id: String,
    pub emoji: Option<String>,
    pub mime: String,
    pub form: MediaForm,
}

/// A set as the channel describes it.
#[derive(Debug, Clone, PartialEq)]
pub struct ImportedSet {
    pub name: String,
    pub title: Option<String>,
    pub stickers: Vec<ImportedSticker>,
}

/// The channel side of an import: expand a set name, and fetch one sticker.
pub trait StickerSource: Send + Sync {
    fn platform(&self) -> &'static str;
    fn fetch_set<'a>(&'a self, set_name: &'a str) -> SourceFuture<'a, ImportedSet>;
    fn download<'a>(&'a self, file_id: &'a str) -> SourceFuture<'a, Vec<u8>>;
}

/// How long the importer waits between passes. A set shows up rarely, so there
/// is no reason to look more often.
const IMPORT_INTERVAL: Duration = Duration::from_secs(60);

/// How many sets one pass takes on. A single set may be a hundred files, so two
/// is already a lot of fetching.
const MAX_SETS_PER_TICK: u32 = 2;

/// The pause between two downloads. Telegram allows a moderate rate and a set
/// import is invisible to the user, so slow is fine.
const RATE_LIMIT: Duration = Duration::from_millis(300);

pub struct StickerImporter {
    database: Arc<Database>,
    media: Arc<MediaStore>,
    source: Arc<dyn StickerSource>,
    config: StickerConfig,
    taxonomy: &'static Taxonomy,
}

impl StickerImporter {
    pub fn new(
        database: Arc<Database>,
        media: Arc<MediaStore>,
        source: Arc<dyn StickerSource>,
        config: StickerConfig,
    ) -> Arc<Self> {
        Arc::new(Self {
            database,
            media,
            source,
            config,
            taxonomy: Taxonomy::embedded(),
        })
    }

    pub async fn run(self: Arc<Self>) {
        if !self.config.enabled {
            info!(target: "stickers", "sticker import is off");
            return;
        }

        let mut ticker = tokio::time::interval(IMPORT_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            ticker.tick().await;
            if let Err(error) = self.tick().await {
                warn!(target: "stickers", "import tick failed: {error:#}");
            }
        }
    }

    /// Imports the sets waiting in the queue, returning how many stickers were
    /// added. A set that fails is marked failed and never retried on its own:
    /// a wrong set name would otherwise burn a request every minute forever.
    pub async fn tick(&self) -> Result<usize> {
        if !self.config.enabled {
            return Ok(0);
        }

        let pending = self
            .database
            .pending_sticker_sets(self.source.platform(), MAX_SETS_PER_TICK)
            .await?;

        let mut imported = 0;
        for set_name in pending {
            match self.import(&set_name).await {
                Ok(count) => imported += count,
                Err(error) => {
                    let text = format!("{error:#}");
                    warn!(target: "stickers", "importing set `{set_name}` failed: {text}");
                    self.database.fail_sticker_set(&set_name, &text).await?;
                }
            }
        }

        Ok(imported)
    }

    /// Fetches one set and stores the stickers the library does not have yet.
    /// The library key is the sticker's platform handle, so a sticker that came
    /// in with a message already is skipped instead of downloaded twice — unless
    /// its bytes are gone, in which case this is the cheapest way to get them
    /// back without asking someone to send the sticker again.
    pub async fn import(&self, set_name: &str) -> Result<usize> {
        self.database
            .begin_sticker_set(self.source.platform(), set_name)
            .await?;

        let set = self.source.fetch_set(set_name).await?;
        let cap = self.config.max_import_per_set;
        if set.stickers.len() > cap {
            info!(
                target: "stickers",
                "set `{set_name}` has {} stickers; importing the first {cap}",
                set.stickers.len()
            );
        }

        let mut imported = 0;
        let mut repaired = 0;
        for sticker in set.stickers.iter().take(cap) {
            let known = if let Some(existing) = self
                .database
                .sticker_by_key(self.source.platform(), &sticker.key)
                .await?
            {
                let present = sticker_media_id(&existing)
                    .map(|id| self.media.contains(&id))
                    .unwrap_or(false);
                if present {
                    continue;
                }
                repaired += 1;
                true
            } else {
                false
            };

            let bytes = self.source.download(&sticker.file_id).await?;
            let key = MediaHandle(sticker.key.clone());
            let mime = sticker.mime.clone();
            let id = MediaStore::id_for(&key, Some(&mime));
            self.media.save(&id, &bytes)?;

            self.database
                .record_stickers(vec![NewSticker {
                    platform: self.source.platform().to_string(),
                    key: sticker.key.clone(),
                    handle: MediaStore::uri(&key, Some(&mime)),
                    mime: Some(mime),
                    form: form_name(sticker.form),
                    origin: "set",
                    emoji: sticker.emoji.clone(),
                    label: Some(set_name.to_string()),
                    emotion: self
                        .taxonomy
                        .classify(sticker.emoji.as_deref(), None)
                        .map(|emotion| emotion.id.clone()),
                    source: "import",
                }])
                .await?;
            if !known {
                imported += 1;
            }

            tokio::time::sleep(RATE_LIMIT).await;
        }

        self.database
            .finish_sticker_set(
                set_name,
                set.title.as_deref(),
                self.database
                    .sticker_set_count(self.source.platform(), set_name)
                    .await?,
            )
            .await?;
        info!(
            target: "stickers",
            "imported {imported} new stickers from set `{set_name}`"
        );
        if repaired > 0 {
            info!(
                target: "stickers",
                "re-downloaded {repaired} sticker(s) of set `{set_name}` whose bytes were gone"
            );
        }

        Ok(imported)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use anyhow::bail;

    use crate::database::stickers::{StickerFilter, StickerRecord};

    struct FakeSource {
        set: ImportedSet,
        failure: Option<String>,
        downloads: Mutex<Vec<String>>,
    }

    impl FakeSource {
        fn new(set: ImportedSet) -> Arc<Self> {
            Arc::new(Self {
                set,
                failure: None,
                downloads: Mutex::new(Vec::new()),
            })
        }

        fn failing(error: &str) -> Arc<Self> {
            Arc::new(Self {
                set: ImportedSet {
                    name: "Cats".to_string(),
                    title: None,
                    stickers: Vec::new(),
                },
                failure: Some(error.to_string()),
                downloads: Mutex::new(Vec::new()),
            })
        }

        fn downloads(&self) -> Vec<String> {
            self.downloads.lock().unwrap().clone()
        }
    }

    impl StickerSource for FakeSource {
        fn platform(&self) -> &'static str {
            "telegram"
        }

        fn fetch_set<'a>(&'a self, _set_name: &'a str) -> SourceFuture<'a, ImportedSet> {
            Box::pin(async move {
                if let Some(error) = &self.failure {
                    bail!("{error}");
                }
                Ok(self.set.clone())
            })
        }

        fn download<'a>(&'a self, file_id: &'a str) -> SourceFuture<'a, Vec<u8>> {
            Box::pin(async move {
                self.downloads.lock().unwrap().push(file_id.to_string());
                Ok(b"RIFF\x00\x00\x00\x00WEBP".to_vec())
            })
        }
    }

    fn media_store(name: &str) -> Arc<MediaStore> {
        Arc::new(MediaStore::new(crate::workspace::temp_base(name)).unwrap())
    }

    fn imported_set() -> ImportedSet {
        ImportedSet {
            name: "Cats".to_string(),
            title: Some("Cats".to_string()),
            stickers: vec![
                ImportedSticker {
                    key: "u1".to_string(),
                    file_id: "f1".to_string(),
                    emoji: Some("😅".to_string()),
                    mime: "image/webp".to_string(),
                    form: MediaForm::Still,
                },
                ImportedSticker {
                    key: "u2".to_string(),
                    file_id: "f2".to_string(),
                    emoji: Some("🎉".to_string()),
                    mime: "video/webm".to_string(),
                    form: MediaForm::Motion,
                },
            ],
        }
    }

    /// The label the channel put on a sticker, so the set becomes pending.
    fn a_sticker_of(set_name: &str, key: &str) -> NewSticker {
        NewSticker {
            platform: "telegram".to_string(),
            key: key.to_string(),
            handle: MediaStore::uri(&MediaHandle(key.to_string()), Some("image/webp")),
            mime: Some("image/webp".to_string()),
            form: "still",
            origin: "set",
            emoji: Some("🙈".to_string()),
            label: Some(set_name.to_string()),
            emotion: None,
            source: "inbound",
        }
    }

    fn sticker_by_key(rows: &[StickerRecord], key: &str) -> StickerRecord {
        let handle = MediaStore::uri(&MediaHandle(key.to_string()), Some("image/webp"));
        let webm = MediaStore::uri(&MediaHandle(key.to_string()), Some("video/webm"));
        rows.iter()
            .find(|row| row.handle == handle || row.handle == webm)
            .cloned()
            .unwrap_or_else(|| panic!("no sticker with key `{key}` in {rows:?}"))
    }

    #[tokio::test]
    async fn an_import_fills_the_library_from_a_set() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = media_store("sticker-import-fills");
        database
            .record_stickers(vec![a_sticker_of("Cats", "u9")])
            .await
            .unwrap();
        assert_eq!(
            database.pending_sticker_sets("telegram", 8).await.unwrap(),
            vec!["Cats".to_string()]
        );

        let source = FakeSource::new(imported_set());
        let importer = StickerImporter::new(
            database.clone(),
            media.clone(),
            source.clone(),
            StickerConfig::default(),
        );
        assert_eq!(importer.tick().await.unwrap(), 2);

        let rows = database
            .list_stickers(StickerFilter::All, 10, 0)
            .await
            .unwrap();
        assert_eq!(rows.len(), 3);
        let tagger = sticker_by_key(&rows, "u1");
        assert_eq!(tagger.emotion.as_deref(), Some("speechless"));
        assert_eq!(tagger.source, "import");
        assert_eq!(tagger.form, "still");
        assert_eq!(tagger.origin, "set");
        assert_eq!(tagger.label.as_deref(), Some("Cats"));
        assert!(
            media.contains(MediaStore::uri_id(&tagger.handle).unwrap()),
            "the bytes should be in the media store"
        );
        assert_eq!(sticker_by_key(&rows, "u2").form, "motion");

        let sets = database.list_sticker_sets().await.unwrap();
        assert_eq!(sets.len(), 1);
        assert_eq!(sets[0].set_name, "Cats");
        assert_eq!(sets[0].status, "imported");
        assert_eq!(
            sets[0].count, 3,
            "the set counts every sticker the library holds, including one that arrived in a message"
        );
        assert_eq!(sets[0].title.as_deref(), Some("Cats"));
        assert!(
            database
                .pending_sticker_sets("telegram", 8)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_retry_downloads_nothing_it_already_has() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = media_store("sticker-import-retry");
        database
            .record_stickers(vec![a_sticker_of("Cats", "u9")])
            .await
            .unwrap();

        let source = FakeSource::new(imported_set());
        let importer = StickerImporter::new(
            database.clone(),
            media,
            source.clone(),
            StickerConfig::default(),
        );
        importer.tick().await.unwrap();
        assert_eq!(source.downloads(), vec!["f1", "f2"]);

        database.reset_sticker_set("Cats").await.unwrap();
        assert_eq!(
            database.pending_sticker_sets("telegram", 8).await.unwrap(),
            vec!["Cats".to_string()]
        );
        assert_eq!(importer.tick().await.unwrap(), 0);
        assert_eq!(source.downloads(), vec!["f1", "f2"]);
        assert_eq!(
            database.sticker_count().await.unwrap(),
            3,
            "a retry must not add rows"
        );
    }

    #[tokio::test]
    async fn a_retry_fetches_back_the_bytes_that_are_gone() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = media_store("sticker-import-repair");
        database
            .record_stickers(vec![a_sticker_of("Cats", "u9")])
            .await
            .unwrap();

        let source = FakeSource::new(imported_set());
        let importer = StickerImporter::new(
            database.clone(),
            media.clone(),
            source.clone(),
            StickerConfig::default(),
        );
        importer.tick().await.unwrap();
        assert_eq!(source.downloads(), vec!["f1", "f2"]);

        // The media store lost one file; a retry must restore that one only.
        let handle = MediaStore::uri(&MediaHandle("u1".to_string()), Some("image/webp"));
        std::fs::remove_file(media.resolve(&handle).unwrap()).unwrap();
        database.reset_sticker_set("Cats").await.unwrap();

        assert_eq!(importer.tick().await.unwrap(), 0, "no new rows");
        assert_eq!(source.downloads(), vec!["f1", "f2", "f1"]);
        assert!(
            media.contains(MediaStore::uri_id(&handle).unwrap()),
            "the missing bytes were fetched again"
        );
        let rows = database
            .list_stickers(StickerFilter::All, 10, 0)
            .await
            .unwrap();
        assert_eq!(
            sticker_by_key(&rows, "u1").emotion.as_deref(),
            Some("speechless")
        );
        assert_eq!(rows.len(), 3, "repairing must not duplicate a row");
    }

    #[tokio::test]
    async fn a_failed_set_waits_for_a_human() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        database
            .record_stickers(vec![a_sticker_of("Cats", "u9")])
            .await
            .unwrap();

        let importer = StickerImporter::new(
            database.clone(),
            media_store("sticker-import-failed"),
            FakeSource::failing("telegram getStickerSet failed: Bad Request"),
            StickerConfig::default(),
        );
        assert_eq!(importer.tick().await.unwrap(), 0);

        let sets = database.list_sticker_sets().await.unwrap();
        assert_eq!(sets[0].status, "failed");
        assert_eq!(
            sets[0].error.as_deref(),
            Some("telegram getStickerSet failed: Bad Request")
        );
        assert!(
            database
                .pending_sticker_sets("telegram", 8)
                .await
                .unwrap()
                .is_empty(),
            "a failed set is not retried on its own"
        );
    }

    #[tokio::test]
    async fn an_import_stops_at_the_configured_cap() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        database
            .record_stickers(vec![a_sticker_of("Cats", "u9")])
            .await
            .unwrap();

        let source = FakeSource::new(imported_set());
        let config = StickerConfig {
            max_import_per_set: 1,
            ..Default::default()
        };
        let importer = StickerImporter::new(
            database.clone(),
            media_store("sticker-import-cap"),
            source.clone(),
            config,
        );
        assert_eq!(importer.tick().await.unwrap(), 1);
        assert_eq!(source.downloads(), vec!["f1"]);
        assert_eq!(
            database.list_sticker_sets().await.unwrap()[0].status,
            "imported"
        );
    }
}
