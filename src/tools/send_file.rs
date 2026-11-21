use std::{path::Path, sync::Arc};

use anyhow::{Context, Result, anyhow};
use serde::Deserialize;
use serde_json::json;

use crate::channel::sender::{ChannelSender, OutboundFile};
use crate::media::MEDIA_MAX_BYTES;
use crate::permissions::ToolGroup;

use super::{Tool, ToolContext};

#[derive(Deserialize)]
pub struct SendFileToolArgs {
    path: String,
    caption: Option<String>,
}

/// Send one workspace file as an attachment. The channel sender decides how;
/// this tool only enforces the two things every channel needs: the file is
/// inside the workspace, and it fits the media size cap.
pub struct SendFileTool {
    sender: Arc<dyn ChannelSender>,
}

impl SendFileTool {
    pub fn new(sender: Arc<dyn ChannelSender>) -> Self {
        Self { sender }
    }
}

impl Tool for SendFileTool {
    type Args = SendFileToolArgs;
    const NAME: &'static str = "send_file";
    const GROUP: ToolGroup = ToolGroup::Outbound;

    fn description(&self) -> &str {
        "Send a file from the workspace as an attachment in the current conversation. path must resolve inside the workspace; caption is optional text sent alongside the file. Use the message tool for plain text."
    }

    fn system_description(&self) -> &str {
        "Attach a file with the send_file tool: it takes a workspace path plus an optional caption. The channel caps each file at 20 MiB, and files outside the workspace cannot be sent."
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
            let file = read_attachment(&path)?;
            let file_name = file_name_of(&path)?;
            let mime = mime_for(&file_name).map(str::to_string);

            let sent = self
                .sender
                .send_file(OutboundFile {
                    bytes: &file,
                    file_name: &file_name,
                    mime: mime.as_deref(),
                    caption: args.caption.as_deref().filter(|text| !text.is_empty()),
                })
                .await?;

            Ok(format!("sent {file_name} as message {}", sent.id))
        })
    }
}

fn file_name_of(path: &Path) -> Result<String> {
    path.file_name()
        .and_then(|name| name.to_str())
        .map(str::to_string)
        .ok_or_else(|| anyhow!("cannot send a file without a name: {}", path.display()))
}

/// Read the file after checking its size, so a huge file is rejected before it
/// is pulled into memory.
fn read_attachment(path: &Path) -> Result<Vec<u8>> {
    let meta = std::fs::metadata(path)
        .with_context(|| format!("reading file metadata {}", path.display()))?;

    if meta.is_dir() {
        return Err(anyhow!("not a file: {}", path.display()));
    }

    if meta.len() > MEDIA_MAX_BYTES as u64 {
        return Err(anyhow!(
            "file is {} bytes; the channel limit is {MEDIA_MAX_BYTES} bytes",
            meta.len()
        ));
    }

    let bytes = std::fs::read(path).with_context(|| format!("reading file {}", path.display()))?;

    if bytes.len() > MEDIA_MAX_BYTES {
        return Err(anyhow!(
            "file is {} bytes; the channel limit is {MEDIA_MAX_BYTES} bytes",
            bytes.len()
        ));
    }

    Ok(bytes)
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
    use std::sync::Arc;

    use genai::chat::ToolCall;
    use serde_json::json;

    use super::*;
    use crate::channel::sender::testing::MockChannelSender;
    use crate::permissions::Role;
    use crate::tools::ToolRouter;
    use crate::workspace::{Workspace, WorkspacePolicy};

    fn context(tag: &str, role: Role) -> (ToolContext, std::path::PathBuf) {
        let policy = WorkspacePolicy::new(crate::workspace::temp_base(tag), role);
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
        let (ctx, root) = context("send-file-basic", Role::Member);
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
        let (ctx, root) = context("send-file-caption", Role::Member);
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
        let (ctx, root) = context("send-file-escape", Role::Member);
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
        let (ctx, root) = context("send-file-dir", Role::Member);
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

    #[test]
    fn known_extensions_map_to_a_mime() {
        assert_eq!(mime_for("a.png"), Some("image/png"));
        assert_eq!(mime_for("a.JPEG"), Some("image/jpeg"));
        assert_eq!(mime_for("a.tar"), None);
        assert_eq!(mime_for("no-extension"), None);
    }
}
