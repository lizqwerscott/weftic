use std::sync::Arc;

use anyhow::{Result, anyhow};
use serde::Deserialize;
use serde_json::json;

use crate::database::Database;
use crate::database::media::{
    DIRECTION_INBOUND, MediaFilter, MediaRecord, MediaUsage, human_bytes, is_available,
};
use crate::permissions::ToolGroup;
use crate::tools::scope_access::ScopeAccess;

use super::{Tool, ToolContext};

const DEFAULT_LIMIT: u32 = 20;
const MAX_LIMIT: u32 = 200;

#[derive(Deserialize)]
pub struct MediaToolArgs {
    /// One ledger entry, by id or `media://` handle.
    id: Option<String>,
    /// `inbound` or `outbound`; both when omitted.
    direction: Option<String>,
    limit: Option<u32>,
}

/// Report the media ledger: what was received, what was sent, and how far a
/// running transfer has got. Attachments are downloaded in the background, so
/// this is how the model checks whether a `media://` handle is readable yet.
pub struct MediaTool;

impl Tool for MediaTool {
    type Args = MediaToolArgs;
    const NAME: &'static str = "media";
    const GROUP: ToolGroup = ToolGroup::File;

    fn description(&self) -> &str {
        "List the media ledger: inbound attachments and sent files with their transfer state, size and local path. Pass id (or a media:// handle) to look one up; while a transfer is running the entry reports its progress."
    }

    fn system_description(&self) -> &str {
        "Inbound attachments download in the background, so a `media://inbound/<id>` handle can exist before its bytes do. The media tool shows the ledger — status, progress, size, path — without reading the file; read blocks the download for a short while and then reports the same state."
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
          "type": "object",
          "properties": {
            "id": {
              "type": "string",
              "description": "One entry to look up: a bare store id or a `media://inbound/<id>` handle."
            },
            "direction": {
              "type": "string",
              "enum": ["inbound", "outbound"],
              "description": "Restrict the listing to one direction. Defaults to both."
            },
            "limit": {
              "type": "number",
              "description": format!("How many recent entries to list. Defaults to {DEFAULT_LIMIT}; at most {MAX_LIMIT}.")
            }
          }
        })
    }

    fn call<'a>(
        &'a self,
        args: MediaToolArgs,
        ctx: ToolContext,
    ) -> super::BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let db = ctx.db.clone().ok_or_else(|| {
                anyhow!("the media ledger is not available in this session, so only existing files can be read")
            })?;

            let Some(id) = args.id.as_deref() else {
                return list(&db, &ctx.scope, args.direction.as_deref(), args.limit).await;
            };

            let id = id.strip_prefix("media://inbound/").unwrap_or(id);
            match db.media_record(id).await? {
                Some(record) => {
                    ScopeAccess::new(&db, &ctx.scope)
                        .permits_media(&record)
                        .await?;
                    Ok(describe(&record))
                }
                None => Ok(format!(
                    "no ledger entry for {id}: the file was not recorded (an event predating the ledger, or a path outside the media store)"
                )),
            }
        })
    }
}

async fn list(
    db: &Arc<Database>,
    scope: &str,
    direction: Option<&str>,
    limit: Option<u32>,
) -> Result<String> {
    let direction = match direction {
        None => None,
        Some("inbound") => Some(DIRECTION_INBOUND),
        Some("outbound") => Some(crate::database::media::DIRECTION_OUTBOUND),
        Some(other) => {
            return Err(anyhow!(
                "direction must be `inbound` or `outbound`, got `{other}`"
            ));
        }
    };
    let limit = limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT);

    let filter = MediaFilter {
        direction: direction.map(str::to_owned),
        class: None,
    };
    let records = db.list_media(&filter, limit).await?;
    let access = ScopeAccess::new(db, scope);
    let mut visible = Vec::with_capacity(records.len());
    for record in records {
        if access.permits_media(&record).await.is_ok() {
            visible.push(record);
        }
    }
    let records = visible;
    let usage = db.media_usage().await?;

    if records.is_empty() {
        return Ok(format!(
            "the media ledger is empty ({})",
            usage_line(&usage)
        ));
    }

    let mut out = format!("{}\n", usage_line(&usage));
    for record in &records {
        out.push_str(&describe(record));
        out.push('\n');
    }

    Ok(out)
}

fn usage_line(usage: &MediaUsage) -> String {
    let mut line = format!(
        "{} file(s), {} in the store",
        usage.files,
        human_bytes(usage.bytes)
    );
    if usage.pending > 0 {
        line.push_str(&format!(", {} transfer(s) in flight", usage.pending));
    }

    line
}

fn describe(record: &MediaRecord) -> String {
    let mut line = format!("{}  {}  {}", record.id, record.direction, record.progress());

    if let Some(name) = &record.file_name {
        line.push_str(&format!("\n  name: {name}"));
    }
    line.push_str(&format!("\n  kind: {}", record.kind));
    line.push_str(&format!("\n  channel: {}", record.channel));
    if let Some(event) = record.event_id {
        line.push_str(&format!("\n  event: #{event}"));
    }
    if let Some(thread) = &record.thread_id {
        line.push_str(&format!("\n  thread: {thread}"));
    }
    if let Some(path) = &record.path {
        line.push_str(&format!("\n  path: {path}"));
    }
    if !is_available(&record.status) {
        line.push_str(
            "\n  note: read waits a short while for this transfer, then reports its progress",
        );
    }

    line
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::media::{NewMedia, SentMedia};

    async fn context(db: Arc<Database>) -> ToolContext {
        let mut ctx = crate::tools::test_context();
        ctx.db = Some(db);
        ctx
    }

    #[tokio::test]
    async fn the_ledger_lists_a_pending_attachment_and_a_sent_file() {
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        db.record_chat_scope("telegram:group:default:-100", "owner", "chat")
            .await
            .expect("record the chat scope");
        db.insert_media_pending(NewMedia {
            id: "in-1",
            event_id: Some(7),
            thread_id: Some("telegram:group:default:-100:group"),
            channel: "telegram",
            file_name: Some("report.ctsu"),
            mime: None,
            kind: "document",
        })
        .await
        .expect("insert inbound");
        db.record_media_sent(SentMedia {
            id: "out-1",
            thread_id: None,
            channel: "qq",
            file_name: "song.mp3",
            mime: Some("audio/mpeg"),
            size: 1024,
            path: "/tmp/song.mp3",
        })
        .await
        .expect("record outbound");

        let text = MediaTool
            .call(
                MediaToolArgs {
                    id: None,
                    direction: None,
                    limit: None,
                },
                context(db).await,
            )
            .await
            .expect("ledger listing");

        assert!(text.contains("in-1"), "inbound entry missing: {text}");
        assert!(text.contains("queued"), "inbound state missing: {text}");
        assert!(text.contains("out-1"), "outbound entry missing: {text}");
        assert!(text.contains("song.mp3"), "file name missing: {text}");
        assert!(text.contains("1.0 KiB"), "usage missing: {text}");
    }

    #[tokio::test]
    async fn a_handle_resolves_to_its_ledger_entry() {
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        db.insert_media_pending(NewMedia {
            id: "in-2",
            event_id: None,
            thread_id: None,
            channel: "qq",
            file_name: Some("voice.silk"),
            mime: Some("audio/silk"),
            kind: "voice",
        })
        .await
        .expect("insert");

        let text = MediaTool
            .call(
                MediaToolArgs {
                    id: Some("media://inbound/in-2".to_string()),
                    direction: None,
                    limit: None,
                },
                context(db).await,
            )
            .await
            .expect("lookup");

        assert!(
            text.contains("in-2  inbound  queued"),
            "unexpected entry: {text}"
        );
    }

    #[tokio::test]
    async fn a_bad_direction_is_rejected_by_name() {
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let error = MediaTool
            .call(
                MediaToolArgs {
                    id: None,
                    direction: Some("sideways".to_string()),
                    limit: None,
                },
                context(db).await,
            )
            .await
            .expect_err("bad direction");

        assert_eq!(
            error.to_string(),
            "direction must be `inbound` or `outbound`, got `sideways`"
        );
    }
}
