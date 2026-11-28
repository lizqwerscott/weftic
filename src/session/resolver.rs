use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use crate::access::{AccessPolicy, AccessStore, Admission, SoftTrigger};
use crate::channel::capabilities::{ChannelCapabilities, ReplyMode, StreamMode};
use crate::channel::registry::ChannelRegistry;
use crate::channel::sender::ChannelSender;
use crate::channel::{Channel, ChannelChatType, DeliveryTarget, SessionKey};
use crate::config::channel::ChannelTemplates;
use crate::event::Event;
use crate::media::MediaFetcher;
use crate::permissions::{Mode, Permissions, Role};
use crate::session::ChannelBinding;
use crate::session::spec::SessionSpec;
use crate::workspace::WorkspacePolicy;

pub struct SessionResolver {
    workspace_base: PathBuf,
    channel_templates: HashMap<Channel, ChannelTemplates>,
    registry: Arc<ChannelRegistry>,
    permissions: Permissions,
    access: Arc<AccessStore>,
    /// Whether owner sessions may see the host-level admin_bash tool.
    admin: bool,
}

#[derive(Debug, Clone)]
pub enum ResolveError {
    MalformedKey { key: SessionKey },
    UnconfiguredChannel { channel: Channel },
}

impl fmt::Display for ResolveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ResolveError::MalformedKey { key } => write!(f, "malformed session key `{key}`"),
            ResolveError::UnconfiguredChannel { channel } => {
                write!(f, "no template configured for channel `{channel}`")
            }
        }
    }
}

impl std::error::Error for ResolveError {}

impl SessionResolver {
    pub fn new(
        workspace_base: PathBuf,
        channel_templates: HashMap<Channel, ChannelTemplates>,
        registry: Arc<ChannelRegistry>,
        permissions: Permissions,
        access: AccessPolicy,
    ) -> Self {
        Self::with_access_store(
            workspace_base,
            channel_templates,
            registry,
            permissions,
            Arc::new(AccessStore::new(access)),
        )
    }

    /// Same, with a policy store the runtime already holds — the webui swaps
    /// the policy through this handle, so an edit lands without a restart.
    pub fn with_access_store(
        workspace_base: PathBuf,
        channel_templates: HashMap<Channel, ChannelTemplates>,
        registry: Arc<ChannelRegistry>,
        permissions: Permissions,
        access: Arc<AccessStore>,
    ) -> Self {
        Self {
            workspace_base,
            channel_templates,
            registry,
            permissions,
            access,
            admin: false,
        }
    }

    /// Enable admin_bash for owner sessions (`[admin].enabled`).
    pub fn with_admin(mut self, enabled: bool) -> Self {
        self.admin = enabled;
        self
    }

    /// The live policy handle, so the webui can publish an edit.
    pub fn access_store(&self) -> Arc<AccessStore> {
        self.access.clone()
    }

    /// The configured workspace base, used to build the scope resolver.
    pub fn workspace_base(&self) -> &std::path::Path {
        &self.workspace_base
    }

    /// The access gate: whether this inbound event may open a turn at all.
    /// Runs before a session is created (`SessionManager::ingest`).
    pub fn admit(&self, event: &Event) -> Admission {
        self.access.policy().decide(event)
    }

    /// Admission with the optional soft-trigger layer (names/watch).
    pub fn admit_with(&self, event: &Event, soft: Option<SoftTrigger<'_>>) -> Admission {
        self.admit_with_thread(event, soft, false)
    }

    /// Admission where `in_thread` says the event replies to a message in a
    /// known Thread. A group reply then passes without an @ or slash.
    pub fn admit_with_thread(
        &self,
        event: &Event,
        soft: Option<SoftTrigger<'_>>,
        in_thread: bool,
    ) -> Admission {
        self.access
            .policy()
            .decide_with_thread(event, soft, in_thread)
    }

    /// Admission with the configured bot names, so a group message that opens
    /// with one of them passes even when the platform event carries no bot
    /// username.
    pub fn admit_with_thread_names(
        &self,
        event: &Event,
        soft: Option<SoftTrigger<'_>>,
        in_thread: bool,
        names: &[String],
    ) -> Admission {
        self.access
            .policy()
            .decide_with_thread_names(event, soft, in_thread, names)
    }

    /// Whether the sender explicitly addressed the bot (DM, mention, reply
    /// to the bot, configured name prefix, or a slash command). This is the
    /// Router's `explicit` signal, not the admission result.
    pub fn addressed(&self, event: &Event, names: &[String]) -> bool {
        self.access.policy().addressed(event, names)
    }

    /// Whether the chat is admitted at all, trigger ignored. A dropped message
    /// still belongs to an admitted chat's record, so its attachments are worth
    /// fetching even though the message itself opens no turn.
    pub fn chat_admitted(&self, event: &Event) -> bool {
        self.access.policy().chat_admitted(event)
    }

    /// The media downloader for `channel`, if the channel has one.
    pub fn media_fetcher(&self, channel: Channel) -> Option<Arc<dyn MediaFetcher>> {
        self.registry.runtime(channel)?.media_fetcher()
    }

    pub fn spec_for(
        &self,
        key: &SessionKey,
        workspace_policy: WorkspacePolicy,
    ) -> Result<SessionSpec, ResolveError> {
        let target = key
            .parse()
            .ok_or_else(|| ResolveError::MalformedKey { key: key.clone() })?;

        let channel = *target.channel();
        let template = self
            .channel_templates
            .get(&channel)
            .ok_or(ResolveError::UnconfiguredChannel { channel })?
            .for_chat_type(target.chat_type())
            .to_string();

        let role = self.role_for(&target);
        let mode = match role {
            Role::Member => Mode::Chat,
            Role::Owner => Mode::Agent,
        };

        let binding = match self.registry.runtime(channel) {
            Some(runtime) => ChannelBinding {
                capabilities: runtime.capabilities(),
                sender: runtime.sender(&target),
            },
            None => ChannelBinding {
                capabilities: ChannelCapabilities::new(StreamMode::Off, ReplyMode::Automatic),
                sender: None,
            },
        };

        let mut groups = crate::permissions::allowed_groups(mode, role);
        if self.admin && role == Role::Owner && mode == Mode::Agent {
            groups.push(crate::permissions::ToolGroup::Admin);
        }

        Ok(SessionSpec {
            key: key.clone(),
            workspace_policy,
            template,
            mode,
            role,
            binding,
            groups,
            speaker: true,
            outbound: None,
            extra_tools: Vec::new(),
        })
    }

    /// Whether this target's *session* speaks as an owner or a member;
    /// sessions derive their mode from it. Command visibility is per sender
    /// instead: use [`Self::role_for_sender`].
    pub fn role_for(&self, target: &DeliveryTarget) -> Role {
        match target.channel() {
            Channel::Webui => Role::Owner,
            _ => match target.chat_type() {
                ChannelChatType::Group => Role::Member,
                ChannelChatType::Direct => {
                    if self
                        .permissions
                        .is_owner(target.channel(), target.target_id())
                    {
                        Role::Owner
                    } else {
                        Role::Member
                    }
                }
            },
        }
    }

    /// Whether `sender_platform_id` may run owner-only commands in `target`.
    ///
    /// A group's session speaks as [Role::Member] because one shared session
    /// has one mode, but command visibility is per sender: the bot owner may
    /// still inspect a group session they are in. A direct chat's target is
    /// the sender, so its session role already answers this.
    pub fn role_for_sender(&self, target: &DeliveryTarget, sender_platform_id: &str) -> Role {
        match target.channel() {
            Channel::Webui => Role::Owner,
            _ => {
                let owner = self
                    .permissions
                    .is_owner(target.channel(), target.target_id())
                    || self
                        .permissions
                        .is_owner(target.channel(), sender_platform_id);
                if owner { Role::Owner } else { Role::Member }
            }
        }
    }

    /// The sender of `target`'s channel, for answers that must not open a
    /// session (stateless commands).
    pub fn sender_for(&self, target: &DeliveryTarget) -> Option<Arc<dyn ChannelSender>> {
        self.registry.runtime(*target.channel())?.sender(target)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::AccessPolicy;
    use crate::channel::DeliveryTarget;
    use crate::channel::registry::testing::MockRuntime;
    use crate::channel::telegram::client::{BotMe, TelegramClient};
    use crate::channel::telegram::runtime::TelegramRuntime;

    fn resolver() -> SessionResolver {
        let mut channel_templates = HashMap::new();
        channel_templates.insert(Channel::Webui, ChannelTemplates::uniform("agent"));
        channel_templates.insert(Channel::Telegram, ChannelTemplates::uniform("telegram"));

        let mut registry = ChannelRegistry::new();
        registry.register(Channel::Webui, MockRuntime::live());
        registry.register(
            Channel::Telegram,
            Arc::new(TelegramRuntime::new(
                Arc::new(TelegramClient::new("token")),
                "default",
                BotMe {
                    id: 1,
                    username: None,
                    ..Default::default()
                },
                3,
            )),
        );

        let permissions = Permissions {
            owner: vec!["telegram:123456".to_string()],
        };

        SessionResolver::new(
            PathBuf::from("/work"),
            channel_templates,
            Arc::new(registry),
            permissions,
            AccessPolicy::default(),
        )
    }

    #[test]
    fn webui_spec_is_owner_agent_with_automatic_replies() {
        let key =
            DeliveryTarget::direct(Channel::Webui, "default", "lizqwer").to_session_key("main");

        let spec = resolver()
            .spec_for(&key, WorkspacePolicy::new("/work"))
            .unwrap();

        assert_eq!(spec.key, key);
        assert_eq!(spec.workspace_policy, WorkspacePolicy::new("/work"));
        assert_eq!(spec.template, "agent");
        assert_eq!(spec.role, Role::Owner);
        assert_eq!(spec.mode, Mode::Agent);
        assert_eq!(spec.binding.capabilities.reply, ReplyMode::Automatic);
        assert!(spec.binding.sender.is_none());
    }

    #[test]
    fn a_telegram_owner_direct_chat_is_owner_agent_via_the_message_tool() {
        let key =
            DeliveryTarget::direct(Channel::Telegram, "default", "123456").to_session_key("main");

        let spec = resolver()
            .spec_for(&key, WorkspacePolicy::new("/work"))
            .unwrap();

        assert_eq!(spec.role, Role::Owner);
        assert_eq!(spec.mode, Mode::Agent);
        assert_eq!(spec.binding.capabilities.reply, ReplyMode::MessageTool);
        assert!(spec.binding.sender.is_some());
    }

    #[test]
    fn a_telegram_stranger_direct_chat_is_member_chat() {
        let key =
            DeliveryTarget::direct(Channel::Telegram, "default", "999").to_session_key("main");

        let spec = resolver()
            .spec_for(&key, WorkspacePolicy::new("/work"))
            .unwrap();

        assert_eq!(spec.role, Role::Member);
        assert_eq!(spec.mode, Mode::Chat);
    }

    #[test]
    fn a_group_owner_is_recognised_per_sender_for_commands() {
        let resolver = resolver();
        let group = DeliveryTarget::group(Channel::Telegram, "default", "-100");

        assert_eq!(resolver.role_for_sender(&group, "123456"), Role::Owner);
        assert_eq!(resolver.role_for_sender(&group, "999"), Role::Member);
        // The group's own session stays a member chat; only commands lift the
        // owner above it.
        assert_eq!(resolver.role_for(&group), Role::Member);
    }

    #[test]
    fn a_direct_chat_owner_is_also_an_owner_for_commands() {
        let resolver = resolver();
        let direct = DeliveryTarget::direct(Channel::Telegram, "default", "123456");

        assert_eq!(resolver.role_for_sender(&direct, "123456"), Role::Owner);
    }

    #[test]
    fn a_telegram_group_is_member_chat() {
        let key =
            DeliveryTarget::group(Channel::Telegram, "default", "-100").to_session_key("main");

        let spec = resolver()
            .spec_for(&key, WorkspacePolicy::new("/work"))
            .unwrap();

        assert_eq!(spec.role, Role::Member);
        assert_eq!(spec.mode, Mode::Chat);
        assert_eq!(spec.workspace_policy, WorkspacePolicy::new("/work"));
    }

    #[test]
    fn unconfigured_channel_is_rejected() {
        let key = DeliveryTarget::direct(Channel::QQ, "default", "1").to_session_key("main");

        let error = resolver()
            .spec_for(&key, WorkspacePolicy::new("/work"))
            .unwrap_err();

        assert_eq!(error.to_string(), "no template configured for channel `qq`");
    }

    #[test]
    fn malformed_key_is_rejected() {
        let key = SessionKey::from("not-a-key");

        let error = resolver()
            .spec_for(&key, WorkspacePolicy::new("/work"))
            .unwrap_err();

        assert_eq!(error.to_string(), "malformed session key `not-a-key`");
    }
}
