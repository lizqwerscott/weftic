use std::fmt;
use std::sync::Arc;

use crate::channel::SessionKey;
use crate::channel::capabilities::ReplyMode;
use crate::permissions::{Mode, Role, ToolGroup};
use crate::session::ChannelBinding;
use crate::tools::DynTool;
use crate::tools::outbound::Outbound;
use crate::workspace::WorkspacePolicy;

/// What a session is allowed to do. The groups are the tool catalog filter;
/// `speaker` is the explicit "may talk to humans" switch, so a worker's view
/// never gets `message` even on a channel whose reply mode is `MessageTool`.
pub struct SessionSpec {
    pub key: SessionKey,
    pub workspace_policy: WorkspacePolicy,
    pub template: String,
    pub mode: Mode,
    pub role: Role,
    pub binding: ChannelBinding,
    pub groups: Vec<ToolGroup>,
    pub speaker: bool,
    pub outbound: Option<Arc<dyn Outbound>>,
    /// Tools that exist only for this session, added after the group filter.
    pub extra_tools: Vec<Arc<dyn DynTool>>,
}

impl fmt::Debug for SessionSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionSpec")
            .field("key", &self.key)
            .field("template", &self.template)
            .field("mode", &self.mode)
            .field("role", &self.role)
            .field("groups", &self.groups)
            .field("speaker", &self.speaker)
            .field("has_outbound", &self.outbound.is_some())
            .field("extra_tools", &self.extra_tools.len())
            .finish()
    }
}

/// The per-session tool view: groups plus the speaker switch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionView {
    pub reply: ReplyMode,
    pub speaker: bool,
}
