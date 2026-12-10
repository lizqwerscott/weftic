//! The media ledger over HTTP: what arrived, what was sent, how much space it
//! holds, and manual cleanup.
//!
//! Files are small enough for the LAN (an outbound file is capped by the
//! channel, an inbound one by the gateway), so `file` reads and returns them
//! whole instead of streaming.

use std::path::PathBuf;

use axum::{
    Json,
    body::Body,
    extract::{Path, Query, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::database::media::{
    CLASSES, DIRECTION_INBOUND, DIRECTION_OUTBOUND, MediaFilter, MediaRecord, human_bytes,
    is_available,
};
use crate::event::Timestamp;
use crate::media::MEDIA_TTL;

use super::{ApiError, AppState};

/// Default page size for the ledger listing.
const DEFAULT_LIMIT: u32 = 50;
const MAX_LIMIT: u32 = 500;

#[derive(Deserialize)]
pub struct ListQuery {
    direction: Option<String>,
    class: Option<String>,
    limit: Option<u32>,
}

#[derive(Deserialize)]
pub struct PruneQuery {
    ttl_secs: Option<u64>,
}

/// `GET /api/media` — the ledger newest first, plus the space it occupies.
pub async fn list(
    State(state): State<AppState>,
    Query(query): Query<ListQuery>,
) -> Result<Json<Value>, ApiError> {
    let direction = match query.direction.as_deref() {
        None | Some("") => None,
        Some("inbound") => Some(DIRECTION_INBOUND),
        Some("outbound") => Some(DIRECTION_OUTBOUND),
        Some(other) => {
            return Err(ApiError::bad_request(format!(
                "direction must be `inbound` or `outbound`, got `{other}`"
            )));
        }
    };
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT);

    let class = match query.class.as_deref() {
        None | Some("") => None,
        Some(other) if CLASSES.contains(&other) => Some(other),
        Some(other) => {
            return Err(ApiError::bad_request(format!(
                "class must be one of {}, got `{other}`",
                CLASSES.join(", ")
            )));
        }
    };
    let filter = MediaFilter {
        direction: direction.map(str::to_owned),
        class: class.map(str::to_owned),
    };

    let records = state
        .db
        .list_media(&filter, limit)
        .await
        .map_err(ApiError::internal)?;
    let usage = state.db.media_usage().await.map_err(ApiError::internal)?;

    Ok(Json(json!({
        "usage": {
            "files": usage.files,
            "bytes": usage.bytes,
            "human": human_bytes(usage.bytes),
            "pending": usage.pending,
            "classes": usage
                .classes
                .iter()
                .map(|(class, usage)| json!({
                    "class": class,
                    "files": usage.files,
                    "bytes": usage.bytes,
                    "human": human_bytes(usage.bytes),
                    "pending": usage.pending,
                }))
                .collect::<Vec<_>>(),
        },
        "media": records
            .iter()
            .map(|record| record_json(&state, record))
            .collect::<Vec<_>>(),
    })))
}

/// `DELETE /api/media/{id}` — drop the row and, when it is still in the store,
/// the bytes.
pub async fn delete(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let record = state
        .db
        .delete_media(&id)
        .await
        .map_err(ApiError::internal)?
        .ok_or_else(|| ApiError::not_found(format!("no media entry `{id}`")))?;

    let removed = remove_file(&state, &record);

    Ok(Json(json!({
        "deleted": record.id,
        "bytes": record.size,
        "file_removed": removed,
    })))
}

/// `POST /api/media/prune` — forget entries unused for `ttl_secs` (defaults to
/// the store's TTL) and delete their bytes.
pub async fn prune(
    State(state): State<AppState>,
    Query(query): Query<PruneQuery>,
) -> Result<Json<Value>, ApiError> {
    let ttl_secs = query.ttl_secs.unwrap_or(MEDIA_TTL.as_secs()).max(1);
    let cutoff = (Timestamp::now().as_millis().max(0) as u64).saturating_sub(ttl_secs * 1000);

    let stale = state
        .db
        .stale_media(cutoff)
        .await
        .map_err(ApiError::internal)?;
    let mut bytes = 0u64;
    let mut removed = 0u64;

    for record in &stale {
        state
            .db
            .delete_media(&record.id)
            .await
            .map_err(ApiError::internal)?;
        if remove_file(&state, record) {
            removed += 1;
        }
        bytes += record.size;
    }

    Ok(Json(json!({
        "pruned": stale.len(),
        "files_removed": removed,
        "bytes": bytes,
        "human": human_bytes(bytes),
        "ttl_secs": ttl_secs,
    })))
}

/// `GET /media/{id}?token=...` — the bytes themselves, as an attachment.
pub async fn file(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let record = state
        .db
        .media_record(&id)
        .await
        .map_err(ApiError::internal)?
        .ok_or_else(|| ApiError::not_found(format!("no media entry `{id}`")))?;

    if !is_available(&record.status) {
        return Err(ApiError::not_found(format!(
            "{} is not available yet: {}",
            record.id,
            record.progress()
        )));
    }

    let path = record_path(&state, &record)
        .ok_or_else(|| ApiError::not_found(format!("the bytes of `{}` are gone", record.id)))?;
    let bytes = tokio::task::spawn_blocking(move || std::fs::read(&path))
        .await
        .map_err(|error| ApiError::internal(anyhow::Error::new(error)))?
        .map_err(|error| ApiError::internal(anyhow::Error::new(error)))?;

    // A file with a name and no bytes is not a payload; answering 200 with an
    // empty body draws a broken picture in every browser.
    if bytes.is_empty() {
        return Err(ApiError::not_found(format!(
            "the bytes of `{}` are gone",
            record.id
        )));
    }

    let mime = record
        .mime
        .unwrap_or_else(|| "application/octet-stream".to_string());
    let name = record
        .file_name
        .clone()
        .unwrap_or_else(|| record.id.clone());

    Ok((
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, mime),
            (header::CONTENT_DISPOSITION, attachment(&name)),
        ],
        Body::from(bytes),
    )
        .into_response())
}

fn record_json(state: &AppState, record: &MediaRecord) -> Value {
    json!({
        "id": record.id,
        "direction": record.direction,
        "status": record.status,
        "progress": record.progress(),
        "file_name": record.file_name,
        "mime": record.mime,
        "declared_mime": record.declared_mime,
        "kind": record.kind,
        "class": record.class,
        "size": record.size,
        "size_human": human_bytes(record.size),
        "bytes_done": record.bytes_done,
        "channel": record.channel,
        "event_id": record.event_id,
        "thread_id": record.thread_id,
        "path": record.path,
        "error": record.error,
        "created_at": record.created_at,
        "ready_at": record.ready_at,
        "last_used_at": record.last_used_at,
        // A settled row can still name bytes no longer on disk; the page says
        // so instead of asking the browser for a picture that is not there.
        "missing": !state.media.contains(&record.id),
        "url": format!("/media/{}", record.id),
    })
}

/// Where the bytes live: the path the ledger recorded, or the store's own slot
/// for that id.
fn record_path(state: &AppState, record: &MediaRecord) -> Option<PathBuf> {
    let from_ledger = record
        .path
        .as_ref()
        .map(PathBuf::from)
        .filter(|p| p.is_file());
    from_ledger.or_else(|| state.media.path(&record.id).ok().filter(|p| p.is_file()))
}

fn remove_file(state: &AppState, record: &MediaRecord) -> bool {
    let Some(path) = record_path(state, record) else {
        return false;
    };

    std::fs::remove_file(&path).is_ok()
}

/// Keep the header value to printable ASCII: the name is a hint, not a
/// round-trip: non-ASCII filenames fall back to the id.
fn attachment(name: &str) -> String {
    let ascii = !name.is_empty() && name.chars().all(|c| c.is_ascii_graphic() || c == ' ');
    let name = if ascii {
        name.to_string()
    } else {
        "download".to_string()
    };

    format!("attachment; filename=\"{name}\"")
}
