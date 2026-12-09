//! `read_media`: hand an attachment to the model as a real image.
//!
//! The projection gives every media part a `media://` handle, but a handle is
//! text: a model that only sees `[media: media://inbound/..]` is reduced to
//! guessing. This tool asks the ledger for the bytes and queues a binary
//! content part; the engine folds those parts into a user message right after
//! the tool results, because a tool result itself can only carry text.

use crate::llm::ContentPart;
use anyhow::{Result, anyhow};
use serde::Deserialize;
use serde_json::json;

use crate::database::media::{MediaRecord, human_bytes, is_available};
use crate::event::MediaHandle;
use crate::media::MediaStore;
use crate::permissions::ToolGroup;
use crate::tools::scope_access::ScopeAccess;
use crate::tools::{BoxedFuture, Tool, ToolContext, ToolOutput};

/// How long a read waits for a download in flight before answering with the
/// transfer state instead of the picture.
const READ_MEDIA_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// A picture heavier than this never rides in a request: the request assembler
/// enforces the same per-image limit, so answering with the path here keeps the
/// tool and the wire telling the model the same thing.
const MAX_INLINE_BYTES: u64 = crate::media::REQUEST_IMAGE_MAX_BYTES as u64;

#[derive(Debug, Deserialize)]
pub struct ReadMediaArgs {
    /// A `media://inbound/<id>` handle, or the bare ledger id.
    pub media: String,
}

pub struct ReadMediaTool;

impl ReadMediaTool {
    /// Accept the handle a model actually copies (`media://inbound/<id>`) and
    /// the bare id it may type by hand.
    fn ledger_id(raw: &str) -> &str {
        raw.trim()
            .trim_start_matches("media://")
            .trim_start_matches("inbound/")
    }
}

fn label(record: &MediaRecord) -> String {
    record
        .file_name
        .clone()
        .unwrap_or_else(|| record.id.clone())
}

impl Tool for ReadMediaTool {
    type Args = ReadMediaArgs;

    const NAME: &'static str = "read_media";
    const GROUP: ToolGroup = ToolGroup::Media;

    fn description(&self) -> &str {
        "Show an attachment to the model as an image: pass the `media://inbound/<id>` handle from the conversation. The picture rides on this tool result, so the next step already sees it. A video or a motion sticker arrives as one still frame pulled half a second in. Waits up to 30 seconds for a download in flight. A non-image, a picture over 4 MiB, or a model without image input answers with an explanation and the local path."
    }

    fn system_description(&self) -> &str {
        "Use read_media when the decision depends on what an attachment shows and you hold only its `media://` handle. The image comes back with this tool result, so you can look at it in the same step; the text only names the file. A video or a motion sticker (a webm, an mp4) comes back as one still frame instead of being refused: that is enough to tell what happens in the clip, not to follow motion. Before saying an attachment cannot be read, call this tool: its answer separates a real capability limit (no image input, non-image file, over the 4 MiB per-image limit) from the content itself. A request carries at most four pictures and 8 MiB of them; older ones may arrive as a note naming the handle instead, and calling this tool again brings that one back first."
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
            "type": "object",
            "properties": {
                "media": {
                    "type": "string",
                    "description": "The `media://inbound/<id>` handle (or its bare ledger id) to attach."
                }
            },
            "required": ["media"]
        })
    }

    fn call(&self, args: ReadMediaArgs, ctx: ToolContext) -> BoxedFuture<'_, Result<String>> {
        Box::pin(async move {
            // Text-only callers (a chat-completions transport, tests) still get
            // the explanation; the pixels ride on `call_output`.
            self.call_output(args, ctx).await.map(|output| output.text)
        })
    }

    fn call_output(
        &self,
        args: ReadMediaArgs,
        ctx: ToolContext,
    ) -> BoxedFuture<'_, Result<ToolOutput>> {
        Box::pin(async move {
            let id = Self::ledger_id(&args.media);
            if id.is_empty() {
                return Err(anyhow!(
                    "media handle is empty: pass the `media://inbound/<id>` reference from the conversation"
                ));
            }

            let uri = format!("media://inbound/{id}");

            let Some(record) = ctx.settle_media(&uri, READ_MEDIA_WAIT).await else {
                return Ok(ToolOutput::text(format!(
                    "no ledger entry for {id}: the gateway keeps no bytes for it, so there is nothing to attach"
                )));
            };

            if let Some(db) = ctx.db.as_ref() {
                ScopeAccess::new(db, &ctx.scope)
                    .permits_media(&record)
                    .await?;
            }

            if !is_available(&record.status) {
                return Ok(ToolOutput::text(format!(
                    "{uri} is not available yet: {}\nthe gateway is still fetching it; call read_media again in a moment",
                    record.progress()
                )));
            }

            if let Some(db) = ctx.db.as_ref() {
                let _ = db.touch_media(&record.id).await;
            }

            let path = match record.path.as_deref() {
                Some(path) => std::path::PathBuf::from(path),
                None => ctx.media.resolve(&uri)?,
            };

            let name = label(&record);
            let mime = record
                .mime
                .clone()
                .unwrap_or_else(|| "application/octet-stream".to_string());

            // A video holds no frame a model can look at, so ffmpeg pulls one
            // out and it joins the media store: the transcript keeps a handle
            // and the request assembler reads the picture from disk once.
            if mime.starts_with("video/") {
                if !ctx.vision {
                    return Ok(ToolOutput::text(format!(
                        "the model for this session does not accept image input, so {name} is not attached; the file is at {}\nthat is a model capability limit, not a judgement about what the video shows",
                        path.display()
                    )));
                }

                let Some(frame) = crate::media::video_frame(&path).await else {
                    return Ok(ToolOutput::text(format!(
                        "could not pull a frame out of {name} ({mime}), so it is not attached; the file is at {}\nffmpeg is missing or the container is unreadable, so tell the user where the file is",
                        path.display()
                    )));
                };

                let frame_size = frame.len() as u64;
                if frame_size > MAX_INLINE_BYTES {
                    return Ok(ToolOutput::text(format!(
                        "{name} is {mime} and its frame is {}, over the {} inline cap, so it is not attached; the file is at {}",
                        human_bytes(frame_size),
                        human_bytes(MAX_INLINE_BYTES),
                        path.display()
                    )));
                }

                let handle = MediaHandle(format!("frame-{}", record.id));
                let frame_uri = MediaStore::uri(&handle, Some("image/png"));
                let frame_id = MediaStore::uri_id(&frame_uri)?.to_string();
                ctx.media.save(&frame_id, &frame)?;

                let part = ContentPart::from_binary_media(
                    "image/png".to_string(),
                    frame_uri.clone(),
                    Some(name.clone()),
                );

                return Ok(ToolOutput::text(format!(
                    "attached one frame of {name} ({mime}) as image/png ({}); the frame travels with this tool result",
                    human_bytes(frame_size)
                ))
                .with_attachments(vec![part]));
            }

            if !mime.starts_with("image/") {
                return Ok(ToolOutput::text(format!(
                    "{name} is not an image ({mime}), so it is not attached; it stays a file at {}\nuse read for text, or bash to process it",
                    path.display()
                )));
            }

            if !ctx.vision {
                return Ok(ToolOutput::text(format!(
                    "the model for this session does not accept image input, so {name} is not attached; the file is at {}\nthat is a model capability limit, not a judgement about what the image shows",
                    path.display()
                )));
            }

            if record.size > MAX_INLINE_BYTES {
                return Ok(ToolOutput::text(format!(
                    "{name} is {}, over the {} inline cap, so it is not attached; the file is at {}\ndownscale a copy first (ffmpeg, for example) and read that, or tell the user where the file is",
                    human_bytes(record.size),
                    human_bytes(MAX_INLINE_BYTES),
                    path.display()
                )));
            }

            // The handle, not the bytes: history keeps this reference and the
            // engine reads the file once per request, so a picture costs its
            // size on the wire and a few dozen bytes in the transcript.
            let part =
                ContentPart::from_binary_media(mime.clone(), uri.clone(), Some(name.clone()));

            Ok(ToolOutput::text(format!(
                "attached {name} ({mime}, {}); the image travels with this tool result",
                human_bytes(record.size)
            ))
            .with_attachments(vec![part]))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use crate::database::Database;
    use crate::database::media::NewMedia;

    const IMAGE_BYTES: &[u8] = b"fake-jpeg-bytes";

    async fn context(db: Arc<Database>) -> ToolContext {
        let mut ctx = crate::tools::test_context();
        ctx.db = Some(db);
        ctx
    }

    /// Insert a ledger row and write its bytes, so `read_media` sees a settled
    /// attachment. `size` is passed separately: an over-cap row does not need a
    /// real file of that size.
    async fn ready(db: &Database, ctx: &ToolContext, id: &str, mime: &str, size: u64) {
        db.insert_media_pending(NewMedia {
            id,
            event_id: Some(1),
            thread_id: None,
            channel: "qq",
            file_name: Some("w1.jpg"),
            mime: Some(mime),
            kind: "photo",
        })
        .await
        .expect("insert pending");

        let path = ctx.media.path(id).expect("store path");
        std::fs::write(&path, IMAGE_BYTES).expect("write bytes");
        db.mark_media_ready(id, size, &path.display().to_string(), None, None)
            .await
            .expect("mark ready");
    }

    fn handle(id: &str) -> String {
        format!("media://inbound/{id}")
    }

    #[tokio::test]
    async fn a_ready_image_is_attached_for_the_model() {
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let ctx = context(db.clone()).await;
        ready(
            &db,
            &ctx,
            "in-1.jpg",
            "image/jpeg",
            IMAGE_BYTES.len() as u64,
        )
        .await;

        let output = ReadMediaTool
            .call_output(
                ReadMediaArgs {
                    media: handle("in-1.jpg"),
                },
                ctx.clone(),
            )
            .await
            .expect("attach");

        assert_eq!(
            output.text,
            "attached w1.jpg (image/jpeg, 15 B); the image travels with this tool result"
        );

        assert_eq!(output.attachments.len(), 1, "one binary part expected");
        assert!(
            matches!(output.attachments[0], ContentPart::Binary(_)),
            "expected a binary part: {:?}",
            output.attachments
        );
        assert!(
            ctx.take_attachments().is_empty(),
            "the pixels belong to the result, not to the context"
        );
    }

    #[tokio::test]
    async fn a_model_without_image_input_refuses_instead_of_attaching() {
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let mut ctx = context(db.clone()).await;
        ctx.vision = false;
        ready(
            &db,
            &ctx,
            "in-2.jpg",
            "image/jpeg",
            IMAGE_BYTES.len() as u64,
        )
        .await;

        let path = ctx.media.path("in-2.jpg").expect("store path");
        let text = ReadMediaTool
            .call(
                ReadMediaArgs {
                    media: handle("in-2.jpg"),
                },
                ctx.clone(),
            )
            .await
            .expect("refuse");

        assert_eq!(
            text,
            format!(
                "the model for this session does not accept image input, so w1.jpg is not attached; the file is at {}\nthat is a model capability limit, not a judgement about what the image shows",
                path.display()
            )
        );
        assert!(
            ctx.take_attachments().is_empty(),
            "nothing may be attached without vision"
        );
    }

    #[tokio::test]
    async fn a_non_image_keeps_its_file_and_its_path() {
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let ctx = context(db.clone()).await;
        ready(
            &db,
            &ctx,
            "in-3.pdf",
            "application/pdf",
            IMAGE_BYTES.len() as u64,
        )
        .await;

        let path = ctx.media.path("in-3.pdf").expect("store path");
        let text = ReadMediaTool
            .call(
                ReadMediaArgs {
                    media: handle("in-3.pdf"),
                },
                ctx.clone(),
            )
            .await
            .expect("report");

        assert_eq!(
            text,
            format!(
                "w1.jpg is not an image (application/pdf), so it is not attached; it stays a file at {}\nuse read for text, or bash to process it",
                path.display()
            )
        );
        assert!(
            ctx.take_attachments().is_empty(),
            "a pdf must not be attached"
        );
    }

    #[tokio::test]
    async fn an_image_over_the_inline_cap_is_reported_with_its_path() {
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let ctx = context(db.clone()).await;
        ready(&db, &ctx, "in-4.jpg", "image/jpeg", 9_000_000).await;

        let path = ctx.media.path("in-4.jpg").expect("store path");
        let text = ReadMediaTool
            .call(
                ReadMediaArgs {
                    media: handle("in-4.jpg"),
                },
                ctx.clone(),
            )
            .await
            .expect("report");

        assert_eq!(
            text,
            format!(
                "w1.jpg is 8.6 MiB, over the 4.0 MiB inline cap, so it is not attached; the file is at {}\ndownscale a copy first (ffmpeg, for example) and read that, or tell the user where the file is",
                path.display()
            )
        );
        assert!(
            ctx.take_attachments().is_empty(),
            "an over-cap image must not be attached"
        );
    }

    /// A real webm on disk, or None when this machine cannot encode one.
    async fn webm(ctx: &ToolContext, id: &str) -> Option<std::path::PathBuf> {
        let path = ctx.media.path(id).expect("store path");
        let made = tokio::process::Command::new("ffmpeg")
            .args([
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "color=c=red:s=64x64:d=1",
                "-c:v",
                "libvpx",
            ])
            .arg("-y")
            .arg(&path)
            .status()
            .await
            .map(|status| status.success())
            .unwrap_or(false);
        made.then_some(path)
    }

    #[tokio::test]
    async fn a_motion_sticker_arrives_as_one_frame() {
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let ctx = context(db.clone()).await;
        db.insert_media_pending(NewMedia {
            id: "in-9.webm",
            event_id: Some(1),
            thread_id: None,
            channel: "telegram",
            file_name: Some("sticker.webm"),
            mime: Some("video/webm"),
            kind: "sticker",
        })
        .await
        .expect("insert pending");
        let Some(path) = webm(&ctx, "in-9.webm").await else {
            eprintln!("no libvpx on this machine; the frame branch is untested here");
            return;
        };
        let size = std::fs::metadata(&path).expect("written clip").len();
        db.mark_media_ready("in-9.webm", size, &path.display().to_string(), None, None)
            .await
            .expect("mark ready");

        let output = ReadMediaTool
            .call_output(
                ReadMediaArgs {
                    media: handle("in-9.webm"),
                },
                ctx.clone(),
            )
            .await
            .expect("attach a frame");

        assert!(
            output
                .text
                .starts_with("attached one frame of sticker.webm (video/webm) as image/png ("),
            "unexpected answer: {}",
            output.text
        );
        assert_eq!(output.attachments.len(), 1, "one frame expected");

        let frame_uri = MediaStore::uri(
            &MediaHandle("frame-in-9.webm".to_string()),
            Some("image/png"),
        );
        let frame_id = MediaStore::uri_id(&frame_uri).expect("frame id");
        assert!(
            ctx.media.contains(frame_id),
            "the frame must join the media store, so history keeps a handle: {}",
            frame_uri
        );
    }

    #[tokio::test]
    async fn an_unknown_handle_reports_that_there_is_no_entry() {
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let ctx = context(db.clone()).await;

        let text = ReadMediaTool
            .call(
                ReadMediaArgs {
                    media: handle("in-404"),
                },
                ctx.clone(),
            )
            .await
            .expect("report");

        assert_eq!(
            text,
            "no ledger entry for in-404: the gateway keeps no bytes for it, so there is nothing to attach"
        );
    }

    #[tokio::test]
    async fn a_failed_download_reports_its_reason() {
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let ctx = context(db.clone()).await;
        db.insert_media_pending(NewMedia {
            id: "in-5.jpg",
            event_id: None,
            thread_id: None,
            channel: "qq",
            file_name: Some("w1.jpg"),
            mime: Some("image/jpeg"),
            kind: "photo",
        })
        .await
        .expect("insert pending");
        db.mark_media_failed("in-5.jpg", "cdn went away")
            .await
            .expect("mark failed");

        let text = ReadMediaTool
            .call(
                ReadMediaArgs {
                    media: handle("in-5.jpg"),
                },
                ctx.clone(),
            )
            .await
            .expect("report");

        assert_eq!(
            text,
            "media://inbound/in-5.jpg is not available yet: failed: cdn went away\nthe gateway is still fetching it; call read_media again in a moment"
        );
    }
}
