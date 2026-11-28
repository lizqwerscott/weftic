use std::fmt;
use std::sync::{Arc, Mutex};

use genai::chat::ChatRequest;

use crate::budget::UsageAnchor;
use crate::channel::SessionKey;
use crate::channel::capabilities::ChannelCapabilities;
use crate::channel::sender::ChannelSender;
use crate::event::Timestamp;
use crate::permissions::{Mode, Role, ToolGroup};
use crate::session::history::{SessionHistory, SessionTurn};
pub use crate::session::spec::SessionSpec;
use crate::session::window::turn_tokens as turn_token_count;
use crate::tools::outbound::Outbound;
use crate::workspace::Workspace;

pub mod history;
pub mod inbox;
pub mod manager;
pub mod metric;
pub mod resolver;
pub mod spec;
pub mod trace;
pub mod window;

pub struct ChannelBinding {
    pub capabilities: ChannelCapabilities,
    pub sender: Option<Arc<dyn ChannelSender>>,
}

impl fmt::Debug for ChannelBinding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChannelBinding")
            .field("capabilities", &self.capabilities)
            .field("has_sender", &self.sender.is_some())
            .finish()
    }
}

pub struct Session {
    key: SessionKey,
    history: SessionHistory,
    workspace: Arc<Workspace>,
    template: String,
    mode: Mode,
    role: Role,
    binding: ChannelBinding,
    groups: Vec<ToolGroup>,
    speaker: bool,
    outbound: Option<Arc<dyn Outbound>>,
    extra_tools: Vec<Arc<dyn crate::tools::DynTool>>,
    turn_tokens: Mutex<Vec<usize>>,
    anchor: Mutex<Option<UsageAnchor>>,
    last_event_at: Mutex<Option<Timestamp>>,
    scope: Mutex<String>,
}

impl Session {
    pub fn new(spec: SessionSpec) -> anyhow::Result<Self> {
        Self::new_with_history(spec, SessionHistory::default())
    }

    pub fn new_with_history(spec: SessionSpec, history: SessionHistory) -> anyhow::Result<Self> {
        let turn_tokens = history.turns.iter().map(turn_token_count).collect();

        Ok(Self {
            key: spec.key,
            history,
            workspace: Arc::new(Workspace::new(&spec.workspace_policy)?),
            template: spec.template,
            mode: spec.mode,
            role: spec.role,
            binding: spec.binding,
            groups: spec.groups,
            speaker: spec.speaker,
            outbound: spec.outbound,
            extra_tools: spec.extra_tools,
            turn_tokens: Mutex::new(turn_tokens),
            anchor: Mutex::default(),
            last_event_at: Mutex::default(),
            scope: Mutex::new(crate::scope::OWNER_SCOPE.to_string()),
        })
    }

    pub fn key(&self) -> &SessionKey {
        &self.key
    }

    pub fn workspace(&self) -> Arc<Workspace> {
        Arc::clone(&self.workspace)
    }

    /// Swap the view for the next turn. A long-lived router calls this after a
    /// merge or unmerge moved the scope's home; ordinary sessions keep the
    /// view they were built with.
    pub fn set_workspace(
        &mut self,
        policy: &crate::workspace::WorkspacePolicy,
    ) -> anyhow::Result<()> {
        self.workspace = Arc::new(Workspace::new(policy)?);
        Ok(())
    }

    pub fn append_turn(&mut self, turn: SessionTurn) {
        let tokens = turn_token_count(&turn);
        self.history.turns.push(turn);
        self.turn_tokens
            .lock()
            .expect("session turn-token mutex poisoned")
            .push(tokens);
    }

    pub fn get_template(&self) -> &str {
        &self.template
    }

    pub fn get_history(&self) -> ChatRequest {
        self.history.to_chat_request()
    }

    pub fn history(&self) -> &SessionHistory {
        &self.history
    }

    pub fn turn_tokens(&self) -> Vec<usize> {
        self.turn_tokens
            .lock()
            .expect("session turn-token mutex poisoned")
            .clone()
    }

    /// Which memory scope this session belongs to. Worker sessions never
    /// change it (they are not tied to a chat); a router is told its scope
    /// when it starts.
    pub fn scope(&self) -> String {
        self.scope
            .lock()
            .expect("session scope mutex poisoned")
            .clone()
    }

    pub fn set_scope(&self, scope: &str) {
        *self.scope.lock().expect("session scope mutex poisoned") = scope.to_string();
    }

    pub fn anchor(&self) -> Option<UsageAnchor> {
        *self.anchor.lock().expect("session anchor mutex poisoned")
    }

    pub fn set_anchor(&self, anchor: Option<UsageAnchor>) {
        *self.anchor.lock().expect("session anchor mutex poisoned") = anchor;
    }

    pub fn last_event_at(&self) -> Option<Timestamp> {
        *self
            .last_event_at
            .lock()
            .expect("session last-event mutex poisoned")
    }

    pub fn set_last_event_at(&self, at: Option<Timestamp>) {
        *self
            .last_event_at
            .lock()
            .expect("session last-event mutex poisoned") = at;
    }

    /// How many turns this session has completed; the runtime-context turn id.
    pub fn turn_count(&self) -> usize {
        self.history.turns.len()
    }

    pub fn mode(&self) -> Mode {
        self.mode
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn binding(&self) -> &ChannelBinding {
        &self.binding
    }

    pub fn groups(&self) -> &[ToolGroup] {
        &self.groups
    }

    /// Session-only tools (the Ticket Router's action tools).
    pub fn extra_tools(&self) -> &[Arc<dyn crate::tools::DynTool>] {
        &self.extra_tools
    }

    pub fn speaker(&self) -> bool {
        self.speaker
    }

    pub fn outbound(&self) -> Option<Arc<dyn Outbound>> {
        self.outbound.clone()
    }
}
