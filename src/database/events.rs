//! The `events` table: append-only platform / runtime event log with dedup.

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use rusqlite::{OptionalExtension, params};

use crate::database::Database;
use crate::event::{DedupKey, Event, EventId, EventOrigin};
use crate::thread::thread_of;

const SCHEMA_VERSION: i64 = 4;

#[derive(Debug, Clone, PartialEq)]
pub struct StoredEvent {
    pub id: EventId,
    pub event: Event,
}

/// One stored event plus the routing decision taken for it.
#[derive(Debug, Clone)]
pub struct EventRecord {
    pub id: EventId,
    pub event: Event,
    pub thread_id: Option<String>,
    pub route: String,
    /// The scope the event was ingested under; `None` for events predating it.
    pub scope: Option<String>,
}

/// Filters for the webui event list. `None` means "any".
#[derive(Debug, Clone, Default)]
pub struct EventQuery {
    pub route: Option<String>,
    pub thread: Option<String>,
    pub channel: Option<String>,
    pub limit: usize,
    /// Skip the newest `offset` matches; pages older history.
    pub offset: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppendOutcome {
    Appended(EventId),
    Duplicate(EventId),
}

impl Database {
    pub(crate) async fn init_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS events (
                     id                INTEGER PRIMARY KEY,
                     platform          TEXT,
                     platform_event_id TEXT,
                     thread_id         TEXT,
                     data              TEXT NOT NULL,
                     created_at        INTEGER NOT NULL
                 );
                 CREATE UNIQUE INDEX IF NOT EXISTS events_dedup
                     ON events(platform, platform_event_id)
                     WHERE platform_event_id IS NOT NULL;
                 CREATE TABLE IF NOT EXISTS meta (
                     key   TEXT PRIMARY KEY,
                     value TEXT NOT NULL
                 );",
            )?;

            // v1 databases predate threading: add the column in place.
            let threaded: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM pragma_table_info('events') WHERE name = 'thread_id'",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            if threaded.is_none() {
                conn.execute_batch("ALTER TABLE events ADD COLUMN thread_id TEXT;")?;
            }
            // v2 databases predate routing observability: `route` records what
            // the gateway did with the event, `channel` makes filtering cheap.
            let routed: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM pragma_table_info('events') WHERE name = 'route'",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            if routed.is_none() {
                conn.execute_batch(
                    "ALTER TABLE events ADD COLUMN route TEXT NOT NULL DEFAULT 'queued';
                     ALTER TABLE events ADD COLUMN channel TEXT;",
                )?;
            }
            // v3 databases predate scopes: the snapshot of which audience the
            // event was seen by, so a later merge never rewrites history.
            let scoped: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM pragma_table_info('events') WHERE name = 'scope'",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            if scoped.is_none() {
                conn.execute_batch("ALTER TABLE events ADD COLUMN scope TEXT;")?;
            }
            conn.execute_batch(
                "CREATE INDEX IF NOT EXISTS events_thread ON events(thread_id, id);
                 CREATE INDEX IF NOT EXISTS events_route ON events(route, id);
                 CREATE INDEX IF NOT EXISTS events_scope ON events(scope, id);",
            )?;

            let existing: Option<String> = conn
                .query_row(
                    "SELECT value FROM meta WHERE key = 'schema_version'",
                    [],
                    |row| row.get(0),
                )
                .optional()?;

            match existing {
                None => {
                    conn.execute(
                        "INSERT INTO meta (key, value) VALUES ('schema_version', ?1)",
                        params![SCHEMA_VERSION.to_string()],
                    )?;
                }
                Some(value) => {
                    let found: i64 = value.parse().unwrap_or(-1);
                    if found != SCHEMA_VERSION {
                        tracing::info!(
                            "migrating event schema_version {found} -> {SCHEMA_VERSION}"
                        );
                        conn.execute(
                            "UPDATE meta SET value = ?1 WHERE key = 'schema_version'",
                            params![SCHEMA_VERSION.to_string()],
                        )?;
                    }
                }
            }

            Ok(())
        })
        .await
    }

    pub async fn append_event(&self, event: &Event) -> Result<AppendOutcome> {
        let dedup = dedup_key(event);
        let data = serde_json::to_string(event).context("serializing event")?;
        let platform = dedup.as_ref().map(|key| key.platform.to_string());
        let platform_event_id = dedup.as_ref().map(|key| key.platform_event_id.clone());
        let thread_id = thread_of(event).map(|thread| thread.as_str().to_string());
        let channel = match &event.origin {
            EventOrigin::Platform(platform) => Some(platform.target.channel().to_string()),
            EventOrigin::Runtime(_) => None,
        };
        // A sticker carries free tags (Telegram's emoji, a platform name); the
        // library records them with the event, without touching a model.
        let stickers = crate::database::stickers::stickers_in_event(event);

        self.write(move |conn| {
            let changed = conn.execute(
                "INSERT OR IGNORE INTO events
                     (platform, platform_event_id, thread_id, channel, data, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    platform,
                    platform_event_id,
                    thread_id,
                    channel,
                    data,
                    now_millis()
                ],
            )?;

            if changed == 1 {
                // Read the id before touching another table: `insert_stickers`
                // inserts rows of its own, and `last_insert_rowid` would then
                // name the sticker, not this event. Ingest would go on to set
                // the scope, the burst and the downloads on an unrelated
                // message while this one stayed empty.
                let id = EventId(conn.last_insert_rowid() as u64);
                crate::database::stickers::insert_stickers(conn, &stickers)?;
                return Ok(AppendOutcome::Appended(id));
            }

            let (platform, platform_event_id) = match (platform, platform_event_id) {
                (Some(platform), Some(platform_event_id)) => (platform, platform_event_id),
                _ => bail!("insert was ignored without a dedup key"),
            };

            let id: Option<i64> = conn
                .query_row(
                    "SELECT id FROM events WHERE platform = ?1 AND platform_event_id = ?2",
                    params![platform, platform_event_id],
                    |row| row.get(0),
                )
                .optional()?;

            let id = id.ok_or_else(|| anyhow!("deduplicated event is missing from the store"))?;
            Ok(AppendOutcome::Duplicate(EventId(id as u64)))
        })
        .await
    }

    /// Every stored event in ingest order: the input a ledger rebuild folds.
    pub async fn all_events(&self) -> Result<Vec<EventRecord>> {
        self.read(|conn| {
            let mut statement =
                conn.prepare("SELECT id, data, thread_id, route, scope FROM events ORDER BY id")?;
            let rows = statement.query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<String>>(4)?,
                ))
            })?;

            let mut records = Vec::new();
            for row in rows {
                let (id, data, thread_id, route, scope) = row?;
                let event: Event = serde_json::from_str(&data)
                    .with_context(|| format!("deserializing stored event {id}"))?;
                records.push(EventRecord {
                    id: EventId(id as u64),
                    event,
                    thread_id,
                    route,
                    scope,
                });
            }

            Ok(records)
        })
        .await
    }

    /// The scope snapshot on one event.
    pub async fn event_scope(&self, id: EventId) -> Result<Option<String>> {
        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT scope FROM events WHERE id = ?1",
                    params![id.0 as i64],
                    |row| row.get(0),
                )
                .optional()?)
        })
        .await
    }

    pub async fn get_event(&self, id: EventId) -> Result<Option<StoredEvent>> {
        self.read(move |conn| {
            let data: Option<String> = conn
                .query_row(
                    "SELECT data FROM events WHERE id = ?1",
                    params![id.0 as i64],
                    |row| row.get(0),
                )
                .optional()?;

            let Some(data) = data else {
                return Ok(None);
            };

            let event = serde_json::from_str(&data)
                .with_context(|| format!("deserializing stored event {}", id.0))?;

            Ok(Some(StoredEvent { id, event }))
        })
        .await
    }

    /// The stored event a platform message id names, if it is still here.
    /// This is how a reply/quote chain is walked back to its ancestors.
    pub async fn event_id_by_platform_message(
        &self,
        channel: crate::channel::Channel,
        message_id: &str,
    ) -> Result<Option<EventId>> {
        let platform = channel.to_string();
        let message_id = message_id.to_owned();
        self.read(move |conn| {
            let id: Option<i64> = conn
                .query_row(
                    "SELECT id FROM events WHERE platform = ?1 AND platform_event_id = ?2",
                    params![platform, message_id],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(id.map(|id| EventId(id as u64)))
        })
        .await
    }

    /// The stored event a platform message handle names, however the platform
    /// spells it.
    ///
    /// A reply only carries a handle, and the handle is not the dedup id on
    /// every platform: Telegram names a parent by its `message_id`, QQ by
    /// `msg_idx` (stored as `platform_ref`), while the dedup column holds
    /// `update_id` on Telegram and the bot id on QQ. So all three are tried.
    pub async fn event_id_by_message_handle(
        &self,
        channel: crate::channel::Channel,
        handle: &str,
    ) -> Result<Option<EventId>> {
        let platform = channel.to_string();
        let handle = handle.to_owned();
        self.read(move |conn| {
            let id: Option<i64> = conn
                .query_row(
                    "SELECT id FROM events
                     WHERE platform = ?1
                       AND (platform_event_id = ?2
                            OR json_extract(data, '$.origin.Platform.message_id') = ?2
                            OR json_extract(data, '$.origin.Platform.platform_ref') = ?2)
                     ORDER BY id DESC
                     LIMIT 1",
                    params![platform, handle],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(id.map(|id| EventId(id as u64)))
        })
        .await
    }

    /// Record what the gateway did with an event: blocked, router, direct, queued.
    pub async fn mark_event_route(&self, id: EventId, route: &str) -> Result<()> {
        let route = route.to_owned();
        self.write(move |conn| {
            conn.execute(
                "UPDATE events SET route = ?1 WHERE id = ?2",
                params![route, id.0 as i64],
            )?;
            Ok(())
        })
        .await
    }

    /// The millisecond timestamp of the newest event on `thread` that was
    /// routed to the router. Used to keep an un-addressed follow-up in the
    /// conversation window instead of dropping it at the gate.
    pub async fn last_router_event_at(&self, thread: &str) -> Result<Option<i64>> {
        let thread = thread.to_owned();
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT created_at FROM events
                 WHERE thread_id = ?1 AND route = 'router'
                 ORDER BY id DESC LIMIT 1",
            )?;
            let mut rows = statement.query(params![thread])?;
            Ok(rows.next()?.map(|row| row.get::<_, i64>(0)).transpose()?)
        })
        .await
    }

    /// A filtered page of events, newest first, plus the total match count.
    /// The messages immediately before and after `id` on the same thread.
    /// Chain-of-recall gives the model these neighbour ids for free so it can
    /// walk the thread without loading all of it.
    pub async fn neighbours(
        &self,
        thread: &str,
        id: EventId,
    ) -> Result<(Option<StoredEvent>, Option<StoredEvent>)> {
        let thread = thread.to_string();
        let rows = self
            .read(move |conn| {
                let one = |sql: &str, bound: i64| {
                    conn.query_row(sql, params![thread, bound], |row| {
                        Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                    })
                    .optional()
                };
                let prev = one(
                    "SELECT id, data FROM events
                      WHERE thread_id = ?1 AND id < ?2 ORDER BY id DESC LIMIT 1",
                    id.0 as i64,
                )?;
                let next = one(
                    "SELECT id, data FROM events
                      WHERE thread_id = ?1 AND id > ?2 ORDER BY id ASC LIMIT 1",
                    id.0 as i64,
                )?;
                Ok((prev, next))
            })
            .await?;

        let decode = |row: Option<(i64, String)>| -> Result<Option<StoredEvent>> {
            let Some((id, data)) = row else {
                return Ok(None);
            };
            let event = serde_json::from_str(&data).context("decoding a neighbouring event")?;
            Ok(Some(StoredEvent {
                id: EventId(id as u64),
                event,
            }))
        };
        Ok((decode(rows.0)?, decode(rows.1)?))
    }

    pub async fn list_events(&self, query: EventQuery) -> Result<(usize, Vec<EventRecord>)> {
        let EventQuery {
            route,
            thread,
            channel,
            limit,
            offset,
        } = query;
        self.read(move |conn| {
            let total: i64 = conn.query_row(
                "SELECT COUNT(*) FROM events
                  WHERE (?1 IS NULL OR route = ?1)
                    AND (?2 IS NULL OR thread_id = ?2)
                    AND (?3 IS NULL OR channel = ?3)",
                params![route, thread, channel],
                |row| row.get(0),
            )?;

            let mut stmt = conn.prepare(
                "SELECT id, data, thread_id, route, scope FROM events
                  WHERE (?1 IS NULL OR route = ?1)
                    AND (?2 IS NULL OR thread_id = ?2)
                    AND (?3 IS NULL OR channel = ?3)
                  ORDER BY id DESC LIMIT ?4 OFFSET ?5",
            )?;
            let rows = stmt.query_map(
                params![route, thread, channel, limit as i64, offset as i64],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, Option<String>>(4)?,
                    ))
                },
            )?;

            let mut events = Vec::new();
            for row in rows {
                let (id, data, thread_id, route, scope) = row?;
                let event = serde_json::from_str(&data)
                    .with_context(|| format!("deserializing stored event {id}"))?;
                events.push(EventRecord {
                    id: EventId(id as u64),
                    event,
                    thread_id,
                    route,
                    scope,
                });
            }
            Ok((total as usize, events))
        })
        .await
    }

    /// Every event id on a thread, newest first. The chain-of-recall thread
    /// view uses these for `trigger_ids`; `list_events` only returns a page.
    pub async fn event_ids_for_thread(&self, thread: &str, limit: usize) -> Result<Vec<EventId>> {
        let thread = thread.to_owned();
        self.read(move |conn| {
            let mut stmt = conn
                .prepare("SELECT id FROM events WHERE thread_id = ?1 ORDER BY id DESC LIMIT ?2")?;
            let rows = stmt.query_map(params![thread, limit as i64], |row| row.get::<_, i64>(0))?;
            Ok(rows
                .map(|row| row.map(|id| EventId(id as u64)))
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Newest events, route included.
    pub async fn recent_events(&self, limit: usize) -> Result<Vec<EventRecord>> {
        Ok(self
            .list_events(EventQuery {
                limit,
                ..Default::default()
            })
            .await?
            .1)
    }

    /// Event totals per route, for the overview cards.
    pub async fn event_route_counts(&self) -> Result<Vec<(String, usize)>> {
        self.read(|conn| {
            let mut stmt = conn.prepare("SELECT route, COUNT(*) FROM events GROUP BY route")?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)? as usize))
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn event_count(&self) -> Result<usize> {
        self.read(|conn| {
            let count: i64 = conn.query_row("SELECT COUNT(*) FROM events", [], |row| row.get(0))?;
            Ok(count as usize)
        })
        .await
    }
}

fn dedup_key(event: &Event) -> Option<DedupKey> {
    match &event.origin {
        EventOrigin::Platform(platform) => platform.dedup.clone(),
        EventOrigin::Runtime(_) => None,
    }
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::event::{
        ActorRef, DedupKey, EventOrigin, Media, MediaForm, MediaHandle, Part, StickerOrigin,
    };

    #[tokio::test]
    async fn last_router_event_at_only_counts_routed_events() {
        let database = Database::in_memory().await.unwrap();
        let event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member"),
            "1".to_string(),
            "hi",
        );
        let thread = thread_of(&event).unwrap();

        let AppendOutcome::Appended(id) = database.append_event(&event).await.unwrap() else {
            panic!("the event should be new");
        };
        assert_eq!(
            database
                .last_router_event_at(thread.as_str())
                .await
                .unwrap(),
            None
        );

        database.mark_event_route(id, "router").await.unwrap();
        assert!(
            database
                .last_router_event_at(thread.as_str())
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn a_sticker_event_reports_its_own_id_not_the_sticker_row() {
        let database = Database::in_memory().await.unwrap();
        database
            .append_event(&Event::platform_text(
                DeliveryTarget::group(Channel::Telegram, "default", "-100"),
                ActorRef::new("member"),
                "1".to_string(),
                "first",
            ))
            .await
            .unwrap();

        let mut sticker = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member"),
            "2".to_string(),
            "",
        );
        let EventOrigin::Platform(platform) = &mut sticker.origin else {
            panic!("a platform event");
        };
        platform.parts.clear();
        platform.parts.push(Part::Sticker {
            media: Media::new(
                MediaHandle("file-id".to_string()),
                MediaHandle("unique-1".to_string()),
                Some("image/webp".to_string()),
            ),
            form: MediaForm::Still,
            origin: StickerOrigin::Set,
            label: None,
            emoji: Some("😅".to_string()),
        });
        crate::media::tag_event(&mut sticker);

        let AppendOutcome::Appended(id) = database.append_event(&sticker).await.unwrap() else {
            panic!("the event should be new");
        };
        let stored = database
            .get_event(id)
            .await
            .unwrap()
            .expect("the reported id names a stored event");
        let EventOrigin::Platform(platform) = &stored.event.origin else {
            panic!("a platform event");
        };
        assert!(
            matches!(platform.parts.last(), Some(Part::Sticker { .. })),
            "the append reported an event without the sticker; the id names another row"
        );
    }

    #[tokio::test]
    async fn a_message_handle_resolves_however_its_platform_spells_it() {
        let database = Database::in_memory().await.unwrap();

        // Telegram: the parent is named by its message id, the dedup key is the
        // update id.
        let mut telegram = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "bot", "-100"),
            ActorRef::new("telegram:42"),
            "42".to_string(),
            "parent",
        );
        let EventOrigin::Platform(platform) = &mut telegram.origin else {
            panic!("a platform event");
        };
        platform.message_id = Some("42".to_string());
        platform.dedup = Some(DedupKey {
            platform: Channel::Telegram,
            platform_event_id: "1000".to_string(),
        });
        let AppendOutcome::Appended(telegram_id) = database.append_event(&telegram).await.unwrap()
        else {
            panic!("the parent should be new");
        };

        // QQ: the parent is named by msg_idx (platform_ref), the dedup key is
        // the bot message id.
        let mut qq = Event::platform_text(
            DeliveryTarget::group(Channel::QQ, "bot", "group"),
            ActorRef::new("qq:7"),
            "7".to_string(),
            "parent",
        );
        let EventOrigin::Platform(platform) = &mut qq.origin else {
            panic!("a platform event");
        };
        platform.message_id = Some("ROBOT1.0_parent".to_string());
        platform.platform_ref = Some("REFIDX_parent".to_string());
        platform.dedup = Some(DedupKey {
            platform: Channel::QQ,
            platform_event_id: "ROBOT1.0_parent".to_string(),
        });
        let AppendOutcome::Appended(qq_id) = database.append_event(&qq).await.unwrap() else {
            panic!("the parent should be new");
        };

        assert_eq!(
            database
                .event_id_by_message_handle(Channel::Telegram, "42")
                .await
                .unwrap(),
            Some(telegram_id)
        );
        assert_eq!(
            database
                .event_id_by_message_handle(Channel::QQ, "REFIDX_parent")
                .await
                .unwrap(),
            Some(qq_id)
        );
        assert_eq!(
            database
                .event_id_by_message_handle(Channel::QQ, "ROBOT1.0_parent")
                .await
                .unwrap(),
            Some(qq_id)
        );
        assert_eq!(
            database
                .event_id_by_message_handle(Channel::QQ, "REFIDX_unknown")
                .await
                .unwrap(),
            None
        );
    }
}
