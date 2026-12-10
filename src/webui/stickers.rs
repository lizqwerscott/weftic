//! The sticker library over HTTP: what is collected, how it is bucketed, and
//! the manual edits the user makes instead of a TTL.
//!
//! A sticker row is metadata only; the bytes live in the media store and are
//! served by `GET /api/stickers/{id}/bytes` from the row's `media://` handle.
//! An imported sticker has no `media` ledger row, so `/media/{id}` would 404.
//! A row whose file is gone is reported as missing rather than hidden, so the
//! user can delete it here.

use std::collections::{HashMap, HashSet};

use axum::{
    Json,
    body::Body,
    extract::{Path, Query, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::database::media::{STATUS_DOWNLOADING, STATUS_PENDING};
use crate::database::stickers::{StickerFilter, StickerRecord, sticker_media_id};
use crate::stickers::Taxonomy;

use super::{ApiError, AppState};

const DEFAULT_LIMIT: u32 = 100;
const MAX_LIMIT: u32 = 500;
/// Sticker sets are a Telegram concept today; the importer only serves this one.
const PENDING_PLATFORM: &str = "telegram";

#[derive(Deserialize)]
pub struct ListQuery {
    /// A bucket id, `untagged`, or omitted for everything.
    emotion: Option<String>,
    limit: Option<u32>,
    offset: Option<u32>,
}

#[derive(Deserialize)]
pub struct EmotionBody {
    /// The bucket to move the sticker into; `null` clears the tag.
    emotion: Option<String>,
}

#[derive(Deserialize)]
pub struct QueueQuery {
    /// `inbound` or `import`; omitted for both.
    source: Option<String>,
    limit: Option<u32>,
    offset: Option<u32>,
}

/// `GET /api/stickers` — the buckets with their counts, then the rows.
pub async fn list(
    State(state): State<AppState>,
    Query(query): Query<ListQuery>,
) -> Result<Json<Value>, ApiError> {
    let taxonomy = Taxonomy::embedded();
    let filter = match query.emotion.as_deref() {
        None | Some("") => StickerFilter::All,
        Some("untagged") | Some("none") => StickerFilter::Untagged,
        Some(id) if taxonomy.get(id).is_some() => StickerFilter::Emotion(id.to_string()),
        Some(other) => {
            return Err(ApiError::bad_request(format!(
                "emotion must be a bucket id, `untagged`, or omitted; got `{other}`"
            )));
        }
    };
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT);
    let offset = query.offset.unwrap_or(0);

    let stickers = state
        .db
        .list_stickers(filter, limit, offset)
        .await
        .map_err(ApiError::internal)?;
    let counts = state
        .db
        .sticker_emotion_counts()
        .await
        .map_err(ApiError::internal)?;
    let total = state.db.sticker_count().await.map_err(ApiError::internal)?;
    let undescribed = state
        .db
        .undescribed_count()
        .await
        .map_err(ApiError::internal)?;

    let mut by_bucket: HashMap<Option<String>, i64> = HashMap::new();
    for entry in counts {
        by_bucket.insert(entry.emotion, entry.count);
    }

    let buckets = taxonomy
        .all()
        .iter()
        .map(|emotion| {
            json!({
                "id": emotion.id,
                "emoji": emotion.emoji,
                "name": emotion.name,
                "count": by_bucket.get(&Some(emotion.id.clone())).copied().unwrap_or(0),
            })
        })
        .collect::<Vec<_>>();

    let references = references_for(&state, &stickers).await?;
    let missing = missing_sticker_ids(&state).await?;
    let fetched = ledgered_handles(&state, &stickers).await?;

    Ok(Json(json!({
        "total": total,
        "untagged": by_bucket.get(&None).copied().unwrap_or(0),
        "undescribed": undescribed,
        "missing": missing.len(),
        "buckets": buckets,
        "stickers": stickers
            .iter()
            .map(|sticker| sticker_json(sticker, &state, &references, &fetched))
            .collect::<Vec<_>>(),
    })))
}

/// `POST /api/stickers/{id}` — move one sticker to a bucket, or clear it.
pub async fn set_emotion(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Json(body): Json<EmotionBody>,
) -> Result<Json<Value>, ApiError> {
    let emotion = match body.emotion.as_deref() {
        None | Some("") => None,
        Some(id) if Taxonomy::embedded().get(id).is_some() => Some(id.to_string()),
        Some(other) => {
            return Err(ApiError::bad_request(format!(
                "emotion must be a bucket id or null; got `{other}`"
            )));
        }
    };

    let changed = state
        .db
        .set_sticker_emotion(id, emotion.clone())
        .await
        .map_err(ApiError::internal)?;
    if !changed {
        return Err(ApiError::not_found(format!("no sticker {id}")));
    }

    Ok(Json(json!({ "ok": true, "id": id, "emotion": emotion })))
}

/// `DELETE /api/stickers/{id}` — drop the row. The bytes stay in the media
/// ledger, which has its own cleanup.
pub async fn delete(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<Value>, ApiError> {
    let deleted = state
        .db
        .delete_sticker(id)
        .await
        .map_err(ApiError::internal)?
        .ok_or_else(|| ApiError::not_found(format!("no sticker {id}")))?;

    Ok(Json(json!({ "ok": true, "id": deleted.id })))
}

/// `POST /api/stickers/prune-missing` — forget every row whose bytes are gone.
///
/// Such a row cannot send anything: the picker skips a handle it cannot
/// resolve, so the bucket falls back to its emoji. The bytes are lost already,
/// so deleting the row only drops the metadata (a chosen `emotion` included);
/// the messages that once carried the sticker keep rendering from their own
/// event. A download that is still queued or running has no bytes yet by
/// design, so its row stays.
pub async fn prune_missing(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let mut pruned = Vec::new();
    for sticker in all_stickers(&state).await? {
        if !is_missing(&state, &sticker) {
            continue;
        }
        if let Some(id) = sticker_media_id(&sticker)
            && let Some(record) = state
                .db
                .media_record(&id)
                .await
                .map_err(ApiError::internal)?
            && (record.status == STATUS_PENDING || record.status == STATUS_DOWNLOADING)
        {
            continue;
        }
        if state
            .db
            .delete_sticker(sticker.id)
            .await
            .map_err(ApiError::internal)?
            .is_some()
        {
            pruned.push(sticker.id);
        }
    }

    Ok(Json(
        json!({ "ok": true, "pruned": pruned.len(), "ids": pruned }),
    ))
}

/// `GET /api/stickers/queue` — the rows still waiting for a description. This
/// is the manual end of the tagger: with `describe = "none"` nothing leaves
/// this queue until the user asks for it.
pub async fn queue(
    State(state): State<AppState>,
    Query(query): Query<QueueQuery>,
) -> Result<Json<Value>, ApiError> {
    let source = match query.source.as_deref() {
        None | Some("") => None,
        Some("inbound") => Some("inbound".to_string()),
        Some("import") => Some("import".to_string()),
        Some(other) => {
            return Err(ApiError::bad_request(format!(
                "source must be `inbound`, `import`, or omitted; got `{other}`"
            )));
        }
    };
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT);
    let offset = query.offset.unwrap_or(0);

    let stickers = state
        .db
        .undescribed_stickers(source.as_deref(), limit, offset)
        .await
        .map_err(ApiError::internal)?;
    let total = state
        .db
        .undescribed_count()
        .await
        .map_err(ApiError::internal)?;

    let references = references_for(&state, &stickers).await?;
    let fetched = ledgered_handles(&state, &stickers).await?;

    Ok(Json(json!({
        "total": total,
        "stickers": stickers
            .iter()
            .map(|sticker| sticker_json(sticker, &state, &references, &fetched))
            .collect::<Vec<_>>(),
    })))
}

/// `POST /api/stickers/{id}/describe` — ask the tagger to look at one sticker
/// even when it normally reads only what people sent.
pub async fn describe(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<Value>, ApiError> {
    let queued = state
        .db
        .request_sticker_tag(id)
        .await
        .map_err(ApiError::internal)?;
    if !queued {
        return Err(ApiError::not_found(format!("no sticker {id}")));
    }

    Ok(Json(json!({ "ok": true, "id": id })))
}

/// `GET /api/stickers/{id}/bytes` — the picture itself. A sticker owns its
/// bytes, and an imported one has no `media` ledger row at all, so `/media/{id}`
/// cannot serve it; this endpoint reads the `media://` handle instead.
pub async fn bytes(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Response, ApiError> {
    let sticker = state
        .db
        .sticker(id)
        .await
        .map_err(ApiError::internal)?
        .ok_or_else(|| ApiError::not_found(format!("no sticker {id}")))?;

    let path = state
        .media
        .resolve(&sticker.handle)
        .map_err(|_| ApiError::not_found(format!("the bytes of sticker {id} are gone")))?;
    let bytes = tokio::fs::read(&path)
        .await
        .map_err(|_| ApiError::not_found(format!("the bytes of sticker {id} are gone")))?;

    // An empty file is what a copy that emptied its own source leaves behind;
    // answering 200 with no body shows a broken picture instead of a missing
    // one, which is the whole reason this endpoint exists.
    if bytes.is_empty() {
        return Err(ApiError::not_found(format!(
            "the bytes of sticker {id} are gone"
        )));
    }

    let mime = sticker
        .mime
        .clone()
        .unwrap_or_else(|| "application/octet-stream".to_string());
    Ok((
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, mime),
            (header::CONTENT_DISPOSITION, "inline".to_string()),
        ],
        Body::from(bytes),
    )
        .into_response())
}

/// `GET /api/stickers/sets` — the sets the importer has touched, and the ones
/// still waiting. A waiting set is only a label on some sticker, so it has no
/// row of its own yet.
pub async fn sets(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let sets = state
        .db
        .list_sticker_sets()
        .await
        .map_err(ApiError::internal)?;
    let pending = state
        .db
        .pending_sticker_sets(PENDING_PLATFORM, 100)
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({
        "pending": pending,
        "sets": sets
            .iter()
            .map(|set| json!({
                "set_name": set.set_name,
                "platform": set.platform,
                "title": set.title,
                "count": set.count,
                "status": set.status,
                "imported_at": set.imported_at,
                "created_at": set.created_at,
                "error": set.error,
            }))
            .collect::<Vec<_>>(),
    })))
}

/// `POST /api/stickers/sets/{set_name}/import` — put a set back in the queue.
/// Dropping the ledger row is the whole retry: the importer sees the label
/// again, and stickers it already has are skipped.
pub async fn retry_set(
    State(state): State<AppState>,
    Path(set_name): Path<String>,
) -> Result<Json<Value>, ApiError> {
    if set_name.trim().is_empty() {
        return Err(ApiError::bad_request("set_name must not be empty"));
    }

    state
        .db
        .reset_sticker_set(&set_name)
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(json!({ "ok": true, "set_name": set_name })))
}

/// `POST /api/stickers/sets/{set_name}/describe` — queue every sticker of a
/// set that still has no description, without importing anything.
pub async fn describe_set(
    State(state): State<AppState>,
    Path(set_name): Path<String>,
) -> Result<Json<Value>, ApiError> {
    if set_name.trim().is_empty() {
        return Err(ApiError::bad_request("set_name must not be empty"));
    }

    let queued = state
        .db
        .request_sticker_set_tags(&set_name)
        .await
        .map_err(ApiError::internal)?;

    Ok(Json(
        json!({ "ok": true, "set_name": set_name, "queued": queued }),
    ))
}

fn is_missing(state: &AppState, sticker: &StickerRecord) -> bool {
    match sticker_media_id(sticker) {
        Some(id) => !state.media.contains(&id),
        None => true,
    }
}

/// Whether the handle names a file the store still lists but holds no bytes in.
/// That is not a cleanup: nothing ever shrank a stored picture on purpose, so
/// the row has to say what happened rather than blame a prune.
fn is_empty(state: &AppState, sticker: &StickerRecord) -> bool {
    let Some(id) = sticker_media_id(sticker) else {
        return false;
    };
    let Ok(path) = state.media.path(&id) else {
        return false;
    };

    path.metadata()
        .is_ok_and(|meta| meta.is_file() && meta.len() == 0)
}

/// Every row, newest first. Counting the missing ones means walking the whole
/// library, so the blanket read goes through `list_stickers` in `MAX_LIMIT`
/// steps rather than asking the table for an unbounded page.
async fn all_stickers(state: &AppState) -> Result<Vec<StickerRecord>, ApiError> {
    let mut rows = Vec::new();
    let mut offset = 0;
    loop {
        let page = state
            .db
            .list_stickers(StickerFilter::All, MAX_LIMIT, offset)
            .await
            .map_err(ApiError::internal)?;
        let len = page.len();
        rows.extend(page);
        if len < MAX_LIMIT as usize {
            break;
        }
        offset += MAX_LIMIT;
    }
    Ok(rows)
}

async fn missing_sticker_ids(state: &AppState) -> Result<Vec<i64>, ApiError> {
    Ok(all_stickers(state)
        .await?
        .iter()
        .filter(|sticker| is_missing(state, sticker))
        .map(|sticker| sticker.id)
        .collect())
}

/// Handles of the missing rows whose bytes the ledger once had.
///
/// A row with no file reads the same whatever happened to it, but the two
/// cases are not the same story: the ledger had a row when the gateway fetched
/// the bytes, so a miss here means a cleanup took the file; no ledger row at
/// all means the gateway never fetched anything (an imported sticker keeps its
/// bytes outside the ledger by design, and a chat the gate turns away never
/// gets here in the first place). The page says which one it is rather than
/// blaming a cleanup that may never have run.
async fn ledgered_handles(
    state: &AppState,
    stickers: &[StickerRecord],
) -> Result<HashSet<String>, ApiError> {
    let mut ledgered = HashSet::new();
    for sticker in stickers {
        if !is_missing(state, sticker) {
            continue;
        }
        let Some(id) = sticker_media_id(sticker) else {
            continue;
        };
        if state
            .db
            .media_record(&id)
            .await
            .map_err(ApiError::internal)?
            .is_some()
        {
            ledgered.insert(sticker.handle.clone());
        }
    }
    Ok(ledgered)
}

/// How many stored messages carry each missing sticker. The scan is only worth
/// it when the page has something missing to explain.
async fn references_for(
    state: &AppState,
    stickers: &[StickerRecord],
) -> Result<HashMap<String, i64>, ApiError> {
    if !stickers.iter().any(|sticker| is_missing(state, sticker)) {
        return Ok(HashMap::new());
    }
    let handles = stickers
        .iter()
        .map(|sticker| sticker.handle.clone())
        .collect();
    state
        .db
        .sticker_reference_counts(handles)
        .await
        .map_err(ApiError::internal)
}

fn sticker_json(
    sticker: &StickerRecord,
    state: &AppState,
    references: &HashMap<String, i64>,
    ledgered: &HashSet<String>,
) -> Value {
    let media = sticker_media_id(sticker);
    let url = Some(format!("/api/stickers/{}/bytes", sticker.id));
    let missing = is_missing(state, sticker);
    json!({
        "id": sticker.id,
        "platform": sticker.platform,
        "mime": sticker.mime,
        "emoji": sticker.emoji,
        "label": sticker.label,
        "emotion": sticker.emotion,
        "description": sticker.description,
        "form": sticker.form,
        "origin": sticker.origin,
        "source": sticker.source,
        "sent_count": sticker.sent_count,
        "last_sent_at": sticker.last_sent_at,
        "created_at": sticker.created_at,
        "requested": sticker.tag_requested_at.is_some(),
        "media": media,
        "url": url,
        "missing": missing,
        "empty": missing && is_empty(state, sticker),
        "pruned": missing && ledgered.contains(&sticker.handle),
        "references": references.get(&sticker.handle).copied().unwrap_or(0),
    })
}
