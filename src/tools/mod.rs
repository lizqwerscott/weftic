pub mod admin;
pub mod attach;
pub mod bash;
pub mod close;
pub mod cron;
pub mod decline;
pub mod dispatch;
pub mod draw;
pub mod files;
pub mod glob;
pub mod grep;
pub mod handback;
pub mod ignore;
pub mod job;
pub mod join_thread;
pub mod media;
pub mod memory;
pub mod message;
pub mod outbound;
pub mod react;
pub mod read;
pub mod read_media;
pub mod report;
pub mod resume;
pub mod router_read;
pub mod scope_access;
pub mod send_file;
pub mod send_sticker;
pub mod service_status;
pub mod skill;
pub mod ticket_cron;
pub mod watch;
pub mod web;
pub mod worker_control;

use std::{collections::HashMap, fmt, pin::Pin, sync::Arc};

use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::llm::{ContentPart, Tool as GenaiTool, ToolCall, ToolResponse};

use crate::channel::capabilities::ReplyMode;
use crate::channel::sender::ChannelSender;
use crate::media::MediaStore;
use crate::permissions::ToolGroup;
use crate::tools::{
    admin::AdminBashTool,
    bash::BashTool,
    files::{EditTool, ReadTool, WriteTool},
    glob::GlobTool,
    grep::GrepTool,
    job::{JobKillTool, JobListTool, JobOutputTool},
    media::MediaTool,
    message::MessageTool,
    react::ReactTool,
    read_media::ReadMediaTool,
    router_read::{ReadThreadTool, ReadTicketTool, ReadTool as RouterReadTool, SearchThreadsTool},
    send_file::SendFileTool,
    send_sticker::SendStickerTool,
};
use crate::workspace::Workspace;

pub type BoxedFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug)]
pub enum ToolError {
    UnknownTool { name: String },
    InvalidArgs { tool: String, message: String },
    Execution { tool: String, message: String },
}

impl ToolError {
    fn to_model_payload(&self) -> String {
        let (tool, message) = match self {
            Self::UnknownTool { name } => (name.as_str(), format!("unknown tool `{name}`")),
            Self::InvalidArgs { tool, message } => {
                (tool.as_str(), format!("invalid arguments: {message}"))
            }
            Self::Execution { tool, message } => {
                (tool.as_str(), format!("execution failed: {message}"))
            }
        };

        json!({"error": message, "tool": tool}).to_string()
    }
}

#[derive(Debug)]
pub enum ToolRegisterError {
    Duplicate { name: String },
}

impl fmt::Display for ToolRegisterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Duplicate { name } => write!(f, "A tool named '{name}' already exists."),
        }
    }
}

impl std::error::Error for ToolRegisterError {}

#[derive(Clone)]
pub struct ToolContext {
    pub workspace: Arc<Workspace>,
    pub media: Arc<MediaStore>,
    /// Where over-budget tool output is spilled; the locator is a plain path
    /// inside the workspace, so `read` / `grep` can read it back.
    pub spill: Arc<crate::spill::SpillStore>,
    /// The session the tool call belongs to; tools that act on behalf of a
    /// worker (report) or the router (message) resolve their identity here.
    pub session_key: crate::channel::SessionKey,
    /// The media ledger, when one is wired; `media` and `read` report transfer
    /// state from it instead of guessing from the file system.
    pub db: Option<Arc<crate::database::Database>>,
    /// Binaries a tool wants the model to see this turn, for tools that cannot
    /// put them on their own result. `read_media` returns its image on the
    /// `ToolOutput` instead; the engine only moves it here when the transport
    /// cannot carry images inside a tool result, and then delivers one user
    /// message after the tool results.
    pub attachments: Arc<std::sync::Mutex<Vec<crate::llm::ContentPart>>>,
    /// Whether the model running this turn accepts image input; `read_media`
    /// refuses instead of sending bytes the provider would reject.
    pub vision: bool,
    /// The memory scope the session belongs to. Tools that read folded memory
    /// answer only for this scope; a router passes its own, a worker the scope
    /// of the thread it was dispatched for.
    pub scope: String,
    /// The tool groups this session was admitted to, after the painter's
    /// availability is applied. Tools that are useful at several privilege
    /// levels (`cron`) check here before exposing the dangerous ones.
    pub groups: Vec<crate::permissions::ToolGroup>,
}

impl ToolContext {
    /// Queue a binary for the next model step.
    pub fn attach(&self, part: crate::llm::ContentPart) {
        if let Ok(mut pending) = self.attachments.lock() {
            pending.push(part);
        }
    }

    /// Take everything queued for the next step, leaving the queue empty.
    pub fn take_attachments(&self) -> Vec<crate::llm::ContentPart> {
        match self.attachments.lock() {
            Ok(mut pending) => std::mem::take(&mut *pending),
            Err(_) => Vec::new(),
        }
    }

    /// Wait for a `media://` handle to settle in the ledger, then return its
    /// row. `None` means the handle is not a ledger entry at all (a plain
    /// file, an event predating the ledger, or no database wired), so the
    /// caller should fall back to reading the path directly.
    pub async fn settle_media(
        &self,
        uri: &str,
        budget: std::time::Duration,
    ) -> Option<crate::database::media::MediaRecord> {
        let db = self.db.as_ref()?;
        let id = MediaStore::uri_id(uri).ok()?;
        let deadline = tokio::time::Instant::now() + budget;

        loop {
            let record = db.media_record(id).await.ok().flatten()?;
            let waiting = matches!(
                record.status.as_str(),
                crate::database::media::STATUS_PENDING | crate::database::media::STATUS_DOWNLOADING
            );

            if !waiting || tokio::time::Instant::now() >= deadline {
                return Some(record);
            }

            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }
}

/// A context rooted at `/` with `/` as its only root, for tests that operate
/// on absolute paths.
#[cfg(test)]
pub(crate) fn test_context() -> ToolContext {
    use std::path::PathBuf;

    use crate::workspace::WorkspacePolicy;

    let policy = WorkspacePolicy::new(PathBuf::from("/"));
    ToolContext {
        workspace: Arc::new(Workspace::new(&policy).expect("root `/` must exist")),
        media: Arc::new(
            MediaStore::new(crate::workspace::temp_base("media-context"))
                .expect("temp media store"),
        ),
        spill: Arc::new(crate::spill::SpillStore::new(
            crate::workspace::temp_base("spill-context"),
            &crate::spill::SpillSettings::default(),
        )),
        session_key: crate::channel::SessionKey::from("agent:main:test"),
        db: None,
        attachments: Arc::new(std::sync::Mutex::new(Vec::new())),
        vision: true,
        scope: crate::scope::OWNER_SCOPE.to_string(),
        groups: Vec::new(),
    }
}

pub trait Tool: Send + Sync + 'static {
    type Args: DeserializeOwned + Send;

    const NAME: &'static str;
    const GROUP: ToolGroup;

    fn description(&self) -> &str;

    fn system_description(&self) -> &str;

    fn parameters(&self) -> Value {
        json!({"type": "object", "properties": {}, "additionalProperties": false})
    }

    fn call<'a>(
        &'a self,
        args: Self::Args,
        ctx: ToolContext,
    ) -> BoxedFuture<'a, anyhow::Result<String>>;

    /// The full result of a call: the text the model reads, plus any pixels
    /// or files it should see. Tools that only speak text keep the default.
    fn call_output<'a>(
        &'a self,
        args: Self::Args,
        ctx: ToolContext,
    ) -> BoxedFuture<'a, anyhow::Result<ToolOutput>> {
        Box::pin(async move { self.call(args, ctx).await.map(ToolOutput::from) })
    }

    /// One streamed fragment of this tool's argument JSON, before the call is
    /// dispatched. A tool that shows the user its own progress while the model
    /// is still writing the arguments overrides this; everything else ignores
    /// it. `name` may still be a prefix while the stream reveals it, so the
    /// router only calls tools whose name is already complete.
    fn on_args_delta<'a>(&'a self, _index: usize, _delta: &'a str) -> BoxedFuture<'a, ()> {
        Box::pin(async {})
    }
}

/// What a tool call produced. `text` is what a text-only transport sends;
/// `attachments` travel inside the tool result when the API allows it.
#[derive(Debug, Clone, Default)]
pub struct ToolOutput {
    pub text: String,
    pub attachments: Vec<ContentPart>,
}

impl ToolOutput {
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            attachments: Vec::new(),
        }
    }

    pub fn with_attachments(mut self, attachments: Vec<ContentPart>) -> Self {
        self.attachments = attachments;
        self
    }
}

impl From<String> for ToolOutput {
    fn from(text: String) -> Self {
        Self::text(text)
    }
}

impl From<&str> for ToolOutput {
    fn from(text: &str) -> Self {
        Self::text(text)
    }
}

pub trait DynTool: Send + Sync {
    fn name(&self) -> &str;
    fn group(&self) -> ToolGroup;
    fn declaration(&self) -> GenaiTool;
    fn get_system_description(&self) -> &str;
    fn on_args_delta<'a>(&'a self, index: usize, delta: &'a str) -> BoxedFuture<'a, ()>;
    fn call_json<'a>(
        &'a self,
        args: Value,
        ctx: ToolContext,
    ) -> BoxedFuture<'a, Result<ToolOutput, ToolError>>;
}

impl<T: Tool> DynTool for T {
    fn name(&self) -> &str {
        T::NAME
    }

    fn group(&self) -> ToolGroup {
        T::GROUP
    }

    fn declaration(&self) -> GenaiTool {
        GenaiTool::new(T::NAME)
            .with_description(self.description())
            .with_schema(self.parameters())
    }

    fn get_system_description(&self) -> &str {
        self.system_description()
    }

    fn on_args_delta<'a>(&'a self, index: usize, delta: &'a str) -> BoxedFuture<'a, ()> {
        Tool::on_args_delta(self, index, delta)
    }

    fn call_json<'a>(
        &'a self,
        args: Value,
        ctx: ToolContext,
    ) -> BoxedFuture<'a, Result<ToolOutput, ToolError>> {
        Box::pin(async move {
            let type_args =
                serde_json::from_value::<T::Args>(args).map_err(|e| ToolError::InvalidArgs {
                    tool: T::NAME.to_string(),
                    message: e.to_string(),
                })?;
            match self.call_output(type_args, ctx).await {
                Ok(res) => Ok(res),
                Err(e) => Err(ToolError::Execution {
                    tool: T::NAME.to_string(),
                    message: e.to_string(),
                }),
            }
        })
    }
}

#[derive(Clone)]
pub struct ToolRouter {
    index: HashMap<String, usize>,
    tools: Vec<Arc<dyn DynTool>>,
}

impl Default for ToolRouter {
    fn default() -> Self {
        Self::new()
    }
}

impl ToolRouter {
    pub fn new() -> Self {
        Self {
            index: HashMap::new(),
            tools: Vec::new(),
        }
    }

    pub fn register_builtin_tools(&mut self) -> Result<(), ToolRegisterError> {
        self.register(ReadTool)?;
        self.register(WriteTool)?;
        self.register(EditTool)?;
        self.register(GlobTool)?;
        self.register(GrepTool)?;
        self.register(BashTool)?;
        self.register(AdminBashTool)?;
        self.register(JobOutputTool)?;
        self.register(JobListTool)?;
        self.register(JobKillTool)?;
        self.register(MediaTool)?;
        self.register(ReadMediaTool)?;
        self.register(ReadThreadTool)?;
        self.register(SearchThreadsTool)?;
        self.register(ReadTicketTool)?;
        self.register(RouterReadTool)?;

        Ok(())
    }

    pub fn register<T: Tool>(&mut self, tool: T) -> Result<&mut Self, ToolRegisterError> {
        let name = T::NAME.to_string();
        if self.index.contains_key(&name) {
            return Err(ToolRegisterError::Duplicate { name });
        }
        self.push_arc(Arc::new(tool));
        Ok(self)
    }

    /// The tools one session may see. `speaker` is the explicit \"may talk to
    /// humans\" switch: a worker's view never gets `message`, no matter what
    /// `reply` the channel advertises.
    pub fn for_session(
        &self,
        allowed: &[ToolGroup],
        reply: ReplyMode,
        sender: Option<Arc<dyn ChannelSender>>,
        speaker: bool,
        outbound: Option<Arc<dyn outbound::Outbound>>,
    ) -> ToolRouter {
        let mut view = ToolRouter::new();

        for tool in &self.tools {
            if allowed.contains(&tool.group()) {
                view.push_arc(tool.clone());
            }
        }

        if speaker && allowed.contains(&ToolGroup::Outbound) {
            if let Some(outbound) = outbound {
                let _ = view.register(MessageTool::threaded(outbound.clone()));
                // The router delivers what workers produce, so it needs the
                // file half of the same seam.
                let _ = view.register(ReactTool::threaded(outbound.clone()));
                let _ = view.register(SendStickerTool::threaded(outbound.clone()));
                let _ = view.register(SendFileTool::threaded(outbound));
            } else if reply == ReplyMode::MessageTool
                && let Some(sender) = sender
            {
                let files = sender.supports_files();
                let reactions = sender.supports_reactions();
                let _ = view.register(MessageTool::new(sender.clone()));

                if files {
                    let _ = view.register(SendFileTool::new(sender.clone()));
                    let _ = view.register(SendStickerTool::new(sender.clone()));
                }

                if reactions {
                    let _ = view.register(ReactTool::new(sender));
                }
            }
        }

        view
    }

    /// Add session-only tools after the group filter. They are not part of the
    /// global catalog, so they cannot leak into another session.
    pub fn extend(&mut self, tools: &[Arc<dyn DynTool>]) {
        for tool in tools {
            self.push_arc(tool.clone());
        }
    }

    fn push_arc(&mut self, tool: Arc<dyn DynTool>) {
        self.index.insert(tool.name().to_string(), self.tools.len());
        self.tools.push(tool);
    }

    pub fn names(&self) -> Vec<&str> {
        self.tools.iter().map(|tool| tool.name()).collect()
    }

    pub fn declarations(&self) -> Vec<GenaiTool> {
        self.tools.iter().map(|tool| tool.declaration()).collect()
    }

    pub fn get_tool_system_descriptions(&self) -> Vec<String> {
        self.tools
            .iter()
            .map(|tool| tool.get_system_description().to_string())
            .collect()
    }

    fn get(&self, name: &str) -> Option<&dyn DynTool> {
        self.index
            .get(name)
            .and_then(|&i| self.tools.get(i))
            .map(Arc::as_ref)
    }

    pub async fn dispatch(&self, ctx: &ToolContext, call: &ToolCall) -> ToolResponse {
        let output = match self.get(&call.fn_name) {
            Some(tool) => match tool.call_json(call.fn_arguments.clone(), ctx.clone()).await {
                Ok(res) => res,
                Err(e) => ToolOutput::text(e.to_model_payload()),
            },
            None => ToolOutput::text(
                ToolError::UnknownTool {
                    name: call.fn_name.clone(),
                }
                .to_model_payload(),
            ),
        };
        ToolResponse::from_tool_call(call, output.text).with_attachments(output.attachments)
    }

    pub async fn dispatch_all(&self, ctx: &ToolContext, calls: &[ToolCall]) -> Vec<ToolResponse> {
        futures::future::join_all(calls.iter().map(|call| self.dispatch(ctx, call))).await
    }

    /// Hand one streamed fragment of a tool call's arguments to the tool that
    /// will receive the call. A preview is best effort: an unknown or
    /// incomplete name is simply not a tool yet.
    pub async fn on_args_delta(&self, index: usize, name: &str, delta: &str) {
        if let Some(tool) = self.get(name) {
            tool.on_args_delta(index, delta).await;
        }
    }
}

const MAX_LINE_LENGTH: usize = 2000;

fn truncate_line(line: &str, max_chars: usize) -> String {
    match line.char_indices().nth(max_chars) {
        Some((idx, _)) => format!(
            "{} ... (line truncated to {} chars)",
            &line[..idx],
            max_chars
        ),
        None => line.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::sender::testing::MockChannelSender;

    fn catalog() -> ToolRouter {
        let mut router = ToolRouter::new();
        router.register_builtin_tools().unwrap();
        router
    }

    #[test]
    fn a_plain_channel_view_excludes_the_message_tool() {
        let view = catalog().for_session(
            &[ToolGroup::File, ToolGroup::Exec, ToolGroup::Outbound],
            ReplyMode::Automatic,
            None,
            true,
            None,
        );

        assert_eq!(
            view.names(),
            vec![
                "read",
                "write",
                "edit",
                "glob",
                "grep",
                "bash",
                "job_output",
                "job_list",
                "job_kill",
                "media"
            ]
        );
    }

    #[test]
    fn only_the_router_group_gets_the_observable_reads() {
        let plain = catalog().for_session(
            &[ToolGroup::File, ToolGroup::Exec, ToolGroup::Outbound],
            ReplyMode::Automatic,
            None,
            true,
            None,
        );
        assert!(!plain.names().contains(&"read_thread"));
        assert!(!plain.names().contains(&"read_ticket"));

        let router = catalog().for_session(
            &[ToolGroup::Router],
            ReplyMode::Automatic,
            None,
            false,
            None,
        );
        assert_eq!(
            router.names(),
            vec![
                "read_thread",
                "search_threads",
                "read_ticket",
                "read_resource"
            ]
        );
    }

    #[test]
    fn a_message_tool_channel_gets_the_bound_message_tool() {
        let view = catalog().for_session(
            &[ToolGroup::File, ToolGroup::Exec, ToolGroup::Outbound],
            ReplyMode::MessageTool,
            Some(MockChannelSender::new()),
            true,
            None,
        );

        assert_eq!(
            view.names(),
            vec![
                "read",
                "write",
                "edit",
                "glob",
                "grep",
                "bash",
                "job_output",
                "job_list",
                "job_kill",
                "media",
                "message",
                "send_file",
                "send_sticker"
            ]
        );
    }

    #[test]
    fn a_member_view_only_gets_the_outbound_tools() {
        let view = catalog().for_session(
            &[ToolGroup::Outbound],
            ReplyMode::MessageTool,
            Some(MockChannelSender::new()),
            true,
            None,
        );

        assert_eq!(view.names(), vec!["message", "send_file", "send_sticker"]);
    }

    #[test]
    fn a_text_only_channel_gets_no_send_file_tool() {
        let view = catalog().for_session(
            &[ToolGroup::Outbound],
            ReplyMode::MessageTool,
            Some(MockChannelSender::text_only()),
            true,
            None,
        );

        assert_eq!(view.names(), vec!["message"]);
    }

    #[test]
    fn the_worker_exits_ride_with_report_and_ignore_stays_with_the_router() {
        assert_eq!(crate::tools::report::ReportTool::GROUP, ToolGroup::Report);
        assert_eq!(crate::tools::decline::DeclineTool::GROUP, ToolGroup::Report);
        assert_eq!(
            crate::tools::ignore::IgnoreTool::GROUP,
            ToolGroup::Supervisor
        );
    }

    #[test]
    fn a_worker_never_gets_the_message_tool() {
        let view = catalog().for_session(
            &[ToolGroup::File, ToolGroup::Outbound],
            ReplyMode::MessageTool,
            Some(MockChannelSender::new()),
            false,
            None,
        );

        assert_eq!(
            view.names(),
            vec!["read", "write", "edit", "glob", "grep", "media"]
        );
    }

    #[test]
    fn an_automatic_outbound_only_view_is_empty() {
        let view = catalog().for_session(
            &[ToolGroup::Outbound],
            ReplyMode::Automatic,
            None,
            true,
            None,
        );

        assert!(view.names().is_empty());
    }
}
