use std::{path::Path, sync::Arc};

use anyhow::{Context, Result, anyhow};
use serde::Deserialize;
use serde_json::json;

use crate::channel::sender::{ChannelSender, OutboundFile, SendIntent};
use crate::permissions::ToolGroup;
use crate::thread::ThreadId;
use crate::tools::outbound::Outbound;

use super::{Tool, ToolContext};

#[derive(Deserialize)]
pub struct SendFileToolArgs {
    path: String,
    caption: Option<String>,
    /// How the file should arrive; `auto` lets the channel decide from the
    /// mime. A sticker is sent natively where the platform has stickers and
    /// as a picture where it does not.
    #[serde(rename = "as")]
    intent: Option<String>,
    /// Required when the router is the sender: one router speaks to many
    /// threads. Platform sessions have a bound chat and may omit it.
    thread: Option<String>,
}

enum Target {
    Fixed(Arc<dyn ChannelSender>),
    Threaded(Arc<dyn Outbound>),
}

/// Send one workspace file as an attachment. The channel sender decides how;
/// this tool only enforces the two things every channel needs: the file is
/// inside the workspace, and it fits the delivery channel's size cap.
pub struct SendFileTool {
    target: Target,
}

impl SendFileTool {
    pub fn new(sender: Arc<dyn ChannelSender>) -> Self {
        Self {
            target: Target::Fixed(sender),
        }
    }

    /// A router view: the destination is chosen per call by `thread`.
    pub fn threaded(outbound: Arc<dyn Outbound>) -> Self {
        Self {
            target: Target::Threaded(outbound),
        }
    }

    fn thread_arg(&self, thread: Option<String>) -> Result<ThreadId> {
        match &self.target {
            Target::Fixed(_) => Ok(ThreadId::from(thread.unwrap_or_default())),
            Target::Threaded(_) => thread
                .filter(|thread| !thread.is_empty())
                .map(ThreadId::from)
                .ok_or_else(|| {
                    anyhow!(
                        "thread is required: the router must name the thread it sends the file to"
                    )
                }),
        }
    }
}

impl Tool for SendFileTool {
    type Args = SendFileToolArgs;
    const NAME: &'static str = "send_file";
    const GROUP: ToolGroup = ToolGroup::Outbound;

    fn description(&self) -> &str {
        match self.target {
            Target::Fixed(_) => {
                "Send a file from the workspace as an attachment in the current conversation. path must resolve inside the workspace; caption is optional text sent alongside the file. The destination is fixed to the conversation this turn came from. Use the message tool for plain text."
            }
            Target::Threaded(_) => {
                "Send a file from the workspace as an attachment into a thread. path must resolve inside the workspace; caption is optional text sent alongside the file; every call must name its thread. A thread whose channel cannot send files rejects the call. Use the message tool for plain text."
            }
        }
    }

    fn system_description(&self) -> &str {
        match self.target {
            Target::Fixed(_) => {
                "Attach a file with the send_file tool: it takes a workspace path plus an optional caption. The channel caps each file; a file over the cap is rejected, and files outside the workspace cannot be sent."
            }
            Target::Threaded(_) => {
                "Attach a file with the send_file tool, naming the thread like the message tool does. The thread's channel caps each file; a file over the cap is rejected, and files outside the workspace cannot be sent. Workers cannot send files, so deliver what they produce instead of telling the user to move it."
            }
        }
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
          "type": "object",
          "properties": {
            "path": {
              "type": "string",
              "description": "Path of the file to send, relative to the workspace root or absolute inside the workspace."
            },
            "caption": {
              "type": "string",
              "description": "Optional message text sent with the file."
            },
            "as": {
              "type": "string",
              "enum": ["auto", "document", "animation", "sticker", "photo"],
              "description": "How the file should arrive. auto (the default) lets the channel choose from the mime: a GIF becomes an animation, a picture a photo, anything else a document. sticker sends a picture as a sticker where the channel has native stickers; document always sends an attachment."
            },
            "thread": {
              "type": "string",
              "description": "Thread id from the runtime context (for example telegram:group:default:-100:topic%3A42). Required when sending as the router."
            }
          },
          "required": ["path"]
        })
    }

    fn call<'a>(
        &'a self,
        args: Self::Args,
        ctx: ToolContext,
    ) -> super::BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let path = ctx.workspace.resolve(&args.path)?;
            let file_name = file_name_of(&path)?;
            let mime = mime_for(&file_name).map(str::to_string);
            let caption = args.caption.as_deref().filter(|text| !text.is_empty());
            let intent = parse_intent(args.intent.as_deref())?;

            let (sent, thread, len) = match &self.target {
                Target::Fixed(sender) => {
                    // A native sticker has its own, smaller cap; a channel
                    // without stickers carries the picture under the file cap.
                    let limit = match intent {
                        SendIntent::Sticker if sender.supports_stickers() => {
                            sender.max_sticker_bytes()
                        }
                        _ => sender.max_file_bytes(),
                    };
                    let len = attachment_len(&path, limit)?;
                    let file = OutboundFile::from_path(&path, len, &file_name)
                        .with_mime(mime.as_deref())
                        .with_caption(caption)
                        .with_intent(intent);
                    (sender.send_file(file).await?, None, len)
                }
                Target::Threaded(outbound) => {
                    let thread = self.thread_arg(args.thread)?;
                    if let Some(db) = ctx.db.as_deref() {
                        crate::tools::scope_access::ScopeAccess::new(db, &ctx.scope)
                            .permits_thread(&thread)
                            .await?;
                    }
                    let len = attachment_len(&path, outbound.file_limit(&thread).await?)?;
                    let file = OutboundFile::from_path(&path, len, &file_name)
                        .with_mime(mime.as_deref())
                        .with_caption(caption)
                        .with_intent(intent);
                    let sent = outbound.send_file(&thread, file).await?;
                    (sent, Some(thread), len)
                }
            };

            // Keep a ledger row for what left the gateway: the WebUI lists it,
            // and pruning must not forget it.
            if let Some(db) = ctx.db.as_ref() {
                let id = format!("out-{}", sent.id);
                let path_text = path.display().to_string();
                let record = crate::database::media::SentMedia {
                    id: &id,
                    thread_id: thread.as_ref().map(|thread| thread.as_str()),
                    channel: channel_of(ctx.session_key.as_str()),
                    file_name: &file_name,
                    mime: mime.as_deref(),
                    size: len,
                    path: &path_text,
                };

                if let Err(error) = db.record_media_sent(record).await {
                    tracing::warn!(target: "media", "recording sent file {file_name} failed: {error}");
                }
            }

            Ok(format!("sent {file_name} as message {}", sent.id))
        })
    }
}

/// `agent:{agent}:{channel}:...` - the ledger only needs the channel part.
fn channel_of(session_key: &str) -> &str {
    session_key.split(':').nth(2).unwrap_or("unknown")
}

/// The `as` argument, as the channel's send intent.
fn parse_intent(text: Option<&str>) -> Result<SendIntent> {
    match text.unwrap_or("auto").trim().to_ascii_lowercase().as_str() {
        "auto" | "" => Ok(SendIntent::Auto),
        "document" | "file" => Ok(SendIntent::Document),
        "animation" | "gif" => Ok(SendIntent::Animation),
        "sticker" => Ok(SendIntent::Sticker),
        "photo" | "image" => Ok(SendIntent::Photo),
        other => Err(anyhow!(
            "unknown as value `{other}`: use auto, document, animation, sticker, or photo"
        )),
    }
}

pub(crate) fn file_name_of(path: &Path) -> Result<String> {
    path.file_name()
        .and_then(|name| name.to_str())
        .map(str::to_string)
        .ok_or_else(|| anyhow!("cannot send a file without a name: {}", path.display()))
}

/// Check the size before anything is read, then hand the path to the sender
/// so a large file can be streamed instead of held in memory.
pub(crate) fn attachment_len(path: &Path, limit: usize) -> Result<u64> {
    let meta = std::fs::metadata(path)
        .with_context(|| format!("reading file metadata {}", path.display()))?;

    if meta.is_dir() {
        return Err(anyhow!("not a file: {}", path.display()));
    }

    if meta.len() > limit as u64 {
        return Err(anyhow!(
            "file is {} bytes; the channel limit is {limit} bytes",
            meta.len()
        ));
    }

    Ok(meta.len())
}

/// The mime is a hint: it is what picks the attachment class on channels that
/// distinguish images from documents.
pub fn mime_for(file_name: &str) -> Option<&'static str> {
    let extension = file_name
        .rsplit_once('.')
        .map(|(_, extension)| extension.to_ascii_lowercase())?;

    Some(match extension.as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "bmp" => "image/bmp",
        "mp4" => "video/mp4",
        "mov" => "video/quicktime",
        "silk" => "audio/silk",
        "wav" => "audio/wav",
        "mp3" => "audio/mpeg",
        "m4a" => "audio/mp4",
        "ogg" => "audio/ogg",
        "opus" => "audio/opus",
        "flac" => "audio/flac",
        "pdf" => "application/pdf",
        "json" => "application/json",
        "zip" => "application/zip",
        "txt" => "text/plain",
        "md" => "text/markdown",
        "csv" => "text/csv",
        "html" => "text/html",
        _ => return None,
    })
}
#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use crate::llm::ToolCall;
    use serde_json::json;

    use super::*;
    use crate::channel::sender::SentMessage;
    use crate::channel::sender::testing::MockChannelSender;
    use crate::tools::{BoxedFuture, ToolRouter};
    use crate::workspace::{Workspace, WorkspacePolicy};

    fn context(tag: &str) -> (ToolContext, std::path::PathBuf) {
        let policy = WorkspacePolicy::new(crate::workspace::temp_base(tag));
        let workspace = Arc::new(Workspace::new(&policy).expect("test workspace"));
        let root = workspace.cwd().to_path_buf();

        let ctx = ToolContext {
            workspace,
            media: Arc::new(
                crate::media::MediaStore::new(crate::workspace::temp_base("send-file-media"))
                    .expect("test media store"),
            ),
            spill: Arc::new(crate::spill::SpillStore::new(
                crate::workspace::temp_base("send-file-spill"),
                &crate::spill::SpillSettings::default(),
            )),
            session_key: crate::channel::SessionKey::from("agent:main:test"),
            db: None,
            attachments: Arc::new(std::sync::Mutex::new(Vec::new())),
            vision: true,
            scope: crate::scope::OWNER_SCOPE.to_string(),
            groups: Vec::new(),
        };

        (ctx, root)
    }

    async fn dispatch(
        ctx: &ToolContext,
        sender: Arc<MockChannelSender>,
        args: serde_json::Value,
    ) -> String {
        let mut router = ToolRouter::new();
        router.register(SendFileTool::new(sender)).unwrap();

        router
            .dispatch(
                ctx,
                &ToolCall {
                    call_id: "call_1".to_string(),
                    fn_name: SendFileTool::NAME.to_string(),
                    fn_arguments: args,
                    thought_signatures: None,
                },
            )
            .await
            .content
    }

    #[tokio::test]
    async fn a_workspace_file_is_sent_with_its_name_and_mime() {
        let (ctx, root) = context("send-file-basic");
        std::fs::write(root.join("notes.txt"), b"hello").unwrap();
        let sender = MockChannelSender::new();

        let content = dispatch(&ctx, sender.clone(), json!({"path": "notes.txt"})).await;

        assert_eq!(content, "sent notes.txt as message msg_1");

        let files = sender.files();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].file_name, "notes.txt");
        assert_eq!(files[0].mime.as_deref(), Some("text/plain"));
        assert_eq!(files[0].caption, None);
        assert_eq!(files[0].bytes, b"hello");
    }

    #[tokio::test]
    async fn a_caption_is_forwarded_and_an_empty_one_is_dropped() {
        let (ctx, root) = context("send-file-caption");
        std::fs::write(root.join("a.png"), b"\x89PNG").unwrap();

        let sender = MockChannelSender::new();
        dispatch(
            &ctx,
            sender.clone(),
            json!({"path": "a.png", "caption": "look"}),
        )
        .await;
        assert_eq!(sender.files()[0].caption.as_deref(), Some("look"));
        assert_eq!(sender.files()[0].mime.as_deref(), Some("image/png"));

        dispatch(
            &ctx,
            sender.clone(),
            json!({"path": "a.png", "caption": ""}),
        )
        .await;
        assert_eq!(sender.files()[1].caption, None);
    }

    #[tokio::test]
    async fn a_path_outside_the_workspace_is_rejected() {
        let (ctx, root) = context("send-file-escape");
        let outside = crate::workspace::temp_base("send-file-outside");
        std::fs::create_dir_all(&outside).unwrap();
        let file = outside.join("secret.txt");
        std::fs::write(&file, b"no").unwrap();
        let sender = MockChannelSender::new();

        let content = dispatch(
            &ctx,
            sender.clone(),
            json!({"path": file.to_string_lossy()}),
        )
        .await;

        assert_eq!(
            content,
            format!(
                "{{\"error\":\"execution failed: path escapes workspace: {}\",\"tool\":\"send_file\"}}",
                file.canonicalize().unwrap().display()
            )
        );
        assert!(sender.files().is_empty());
        assert!(root.exists());
    }

    #[tokio::test]
    async fn a_directory_is_rejected() {
        let (ctx, root) = context("send-file-dir");
        std::fs::create_dir_all(root.join("sub")).unwrap();
        let sender = MockChannelSender::new();

        let content = dispatch(&ctx, sender.clone(), json!({"path": "sub"})).await;

        assert_eq!(
            content,
            format!(
                "{{\"error\":\"execution failed: not a file: {}\",\"tool\":\"send_file\"}}",
                root.join("sub").display()
            )
        );
        assert!(sender.files().is_empty());
    }

    /// `(thread, file name, bytes, caption)` per delivered file.
    type SentFiles = Mutex<Vec<(String, String, Vec<u8>, Option<String>)>>;

    struct MockOutbound {
        files: SentFiles,
    }

    impl MockOutbound {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                files: Mutex::new(Vec::new()),
            })
        }
    }

    impl Outbound for MockOutbound {
        fn send<'a>(
            &'a self,
            _thread: &'a ThreadId,
            _text: &'a str,
            _reply: Option<&'a crate::channel::sender::ReplyAnchor>,
        ) -> BoxedFuture<'a, Result<SentMessage>> {
            Box::pin(async move { Err(anyhow!("this mock sends files only")) })
        }

        fn reply_key<'a>(
            &'a self,
            _thread: &'a ThreadId,
            _event: &'a crate::event::PlatformEvent,
        ) -> BoxedFuture<'a, Result<Option<String>>> {
            Box::pin(async move { Ok(None) })
        }

        fn edit<'a>(
            &'a self,
            _thread: &'a ThreadId,
            _message_id: &'a str,
            _text: &'a str,
        ) -> BoxedFuture<'a, Result<()>> {
            Box::pin(async move { Err(anyhow!("this mock sends files only")) })
        }

        fn send_file<'a>(
            &'a self,
            thread: &'a ThreadId,
            file: OutboundFile<'a>,
        ) -> BoxedFuture<'a, Result<SentMessage>> {
            Box::pin(async move {
                let bytes = file.read_all()?;
                self.files.lock().unwrap().push((
                    thread.to_string(),
                    file.file_name.to_string(),
                    bytes,
                    file.caption.map(str::to_string),
                ));
                Ok(SentMessage::new("file_1"))
            })
        }

        fn file_limit<'a>(&'a self, _thread: &'a ThreadId) -> BoxedFuture<'a, Result<usize>> {
            Box::pin(async move { Ok(2) })
        }
    }

    async fn dispatch_threaded(
        ctx: &ToolContext,
        outbound: Arc<MockOutbound>,
        args: serde_json::Value,
    ) -> String {
        let mut router = ToolRouter::new();
        router.register(SendFileTool::threaded(outbound)).unwrap();

        router
            .dispatch(
                ctx,
                &ToolCall {
                    call_id: "call_1".to_string(),
                    fn_name: SendFileTool::NAME.to_string(),
                    fn_arguments: args,
                    thought_signatures: None,
                },
            )
            .await
            .content
    }

    #[tokio::test]
    async fn a_threaded_send_file_uses_the_named_thread() {
        let (ctx, root) = context("send-file-threaded");
        std::fs::write(root.join("a.txt"), b"ok").unwrap();
        let outbound = MockOutbound::new();

        let content = dispatch_threaded(
            &ctx,
            outbound.clone(),
            json!({"path": "a.txt", "thread": "qq:direct:default:alice:dm", "caption": "there"}),
        )
        .await;

        assert_eq!(content, "sent a.txt as message file_1");
        let files = outbound.files.lock().unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].0, "qq:direct:default:alice:dm");
        assert_eq!(files[0].1, "a.txt");
        assert_eq!(files[0].2, b"ok");
        assert_eq!(files[0].3.as_deref(), Some("there"));
    }

    #[tokio::test]
    async fn a_threaded_send_file_requires_a_thread() {
        let (ctx, root) = context("send-file-no-thread");
        std::fs::write(root.join("a.txt"), b"ok").unwrap();
        let outbound = MockOutbound::new();

        let content = dispatch_threaded(&ctx, outbound.clone(), json!({"path": "a.txt"})).await;

        assert_eq!(
            content,
            "{\"error\":\"execution failed: thread is required: the router must name the thread it sends the file to\",\"tool\":\"send_file\"}"
        );
        assert!(outbound.files.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_file_over_the_channel_limit_is_rejected() {
        let (ctx, root) = context("send-file-limit");
        std::fs::write(root.join("big.bin"), b"12345").unwrap();
        let outbound = MockOutbound::new();

        let content = dispatch_threaded(
            &ctx,
            outbound.clone(),
            json!({"path": "big.bin", "thread": "qq:direct:default:alice:dm"}),
        )
        .await;

        assert_eq!(
            content,
            "{\"error\":\"execution failed: file is 5 bytes; the channel limit is 2 bytes\",\"tool\":\"send_file\"}"
        );
        assert!(outbound.files.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_explicit_as_reaches_the_channel_as_an_intent() {
        let (ctx, root) = context("send-file-intent");
        std::fs::write(root.join("a.gif"), b"GIF89a").unwrap();
        let sender = MockChannelSender::new();

        dispatch(
            &ctx,
            sender.clone(),
            json!({"path": "a.gif", "as": "animation"}),
        )
        .await;

        assert_eq!(sender.files()[0].intent, SendIntent::Animation);
    }

    #[tokio::test]
    async fn a_sticker_is_measured_against_the_sticker_limit() {
        let (ctx, root) = context("send-file-sticker-limit");
        std::fs::write(root.join("a.webp"), b"12345").unwrap();
        let sender = MockChannelSender::with_sticker_limit(2);

        let content = dispatch(
            &ctx,
            sender.clone(),
            json!({"path": "a.webp", "as": "sticker"}),
        )
        .await;

        assert_eq!(
            content,
            "{\"error\":\"execution failed: file is 5 bytes; the channel limit is 2 bytes\",\"tool\":\"send_file\"}"
        );
        assert!(sender.files().is_empty());
    }

    #[tokio::test]
    async fn a_sticker_intent_still_travels_where_stickers_are_not_native() {
        let (ctx, root) = context("send-file-sticker-degraded");
        std::fs::write(root.join("a.webp"), b"x").unwrap();
        let sender = MockChannelSender::new();

        dispatch(
            &ctx,
            sender.clone(),
            json!({"path": "a.webp", "as": "sticker"}),
        )
        .await;

        // The channel has no native stickers, so it carries the picture under
        // the file cap; the intent still says what the model asked for.
        assert_eq!(sender.files()[0].intent, SendIntent::Sticker);
    }

    #[test]
    fn as_values_map_to_intents_and_unknown_ones_are_rejected() {
        assert_eq!(parse_intent(None).unwrap(), SendIntent::Auto);
        assert_eq!(parse_intent(Some("auto")).unwrap(), SendIntent::Auto);
        assert_eq!(parse_intent(Some("")).unwrap(), SendIntent::Auto);
        assert_eq!(parse_intent(Some("file")).unwrap(), SendIntent::Document);
        assert_eq!(parse_intent(Some("GIF")).unwrap(), SendIntent::Animation);
        assert_eq!(parse_intent(Some("sticker")).unwrap(), SendIntent::Sticker);
        assert_eq!(parse_intent(Some("image")).unwrap(), SendIntent::Photo);

        assert_eq!(
            parse_intent(Some("video")).unwrap_err().to_string(),
            "unknown as value `video`: use auto, document, animation, sticker, or photo"
        );
    }

    #[test]
    fn known_extensions_map_to_a_mime() {
        assert_eq!(mime_for("a.png"), Some("image/png"));
        assert_eq!(mime_for("a.JPEG"), Some("image/jpeg"));
        assert_eq!(mime_for("a.m4a"), Some("audio/mp4"));
        assert_eq!(mime_for("a.ogg"), Some("audio/ogg"));
        assert_eq!(mime_for("a.tar"), None);
        assert_eq!(mime_for("no-extension"), None);
    }
}
