use serde::Deserialize;

use crate::channel::ChannelChatType;

pub const DEFAULT_MAX_SEND_ATTEMPTS: u32 = 3;

#[derive(Debug, Deserialize)]
pub struct ChannelConfig {
    #[serde(default = "default_false")]
    pub enabled: bool,
    /// Prompt template for group chats (§15).
    pub template_group: String,
    /// Prompt template for direct chats (§15).
    pub template_direct: String,
    #[serde(default)]
    pub token: Option<String>,
    /// QQ app credentials (§14.3: the official API identifies the bot by app).
    #[serde(default)]
    pub app_id: Option<String>,
    #[serde(default)]
    pub app_secret: Option<String>,
    /// Override the QQ OpenAPI base (e.g. `https://sandbox.api.sgroup.qq.com`
    /// for a bot that is still in the sandbox). Defaults to production.
    #[serde(default)]
    pub api_base: Option<String>,
    /// Whether outgoing text is sent as markdown (§14.4). Off by default: the
    /// platform only renders it for bots that were granted markdown.
    #[serde(default)]
    pub markdown: bool,
    /// Whether a live draft offers a stop button (Telegram `can_stop`). Off by
    /// default: pressing it cancels one reply, not the turn, so it is only
    /// worth showing when that is what the reader expects.
    #[serde(default)]
    pub stop_button: bool,
    #[serde(default = "default_max_send_attempts")]
    pub max_send_attempts: u32,
}

impl ChannelConfig {
    pub fn templates(&self) -> ChannelTemplates {
        ChannelTemplates {
            group: self.template_group.clone(),
            direct: self.template_direct.clone(),
        }
    }
}

/// The prompt template names for one channel, per chat type (§15).
#[derive(Debug, Clone)]
pub struct ChannelTemplates {
    pub group: String,
    pub direct: String,
}

impl ChannelTemplates {
    /// Both chat types use the same template.
    pub fn uniform(name: impl Into<String>) -> Self {
        let name = name.into();
        Self {
            group: name.clone(),
            direct: name,
        }
    }

    pub fn for_chat_type(&self, chat_type: ChannelChatType) -> &str {
        match chat_type {
            ChannelChatType::Group => &self.group,
            ChannelChatType::Direct => &self.direct,
        }
    }

    pub fn names(&self) -> [&str; 2] {
        [self.group.as_str(), self.direct.as_str()]
    }
}

fn default_false() -> bool {
    false
}

fn default_max_send_attempts() -> u32 {
    DEFAULT_MAX_SEND_ATTEMPTS
}
