use std::{collections::HashMap, path::PathBuf};

use anyhow::{Result, anyhow};
use figment::{
    Figment,
    providers::{Format, Toml},
};

use crate::access::AccessPolicy;
use crate::clock::Clock;
use crate::config::{
    admin::AdminConfig,
    budget::BudgetConfig,
    channel::{ChannelConfig, ChannelTemplates},
    clock::ClockConfig,
    engine::EngineConfig,
    memory::MemoryConfig,
    model_provider::{ModelRegister, load_model_config},
    spill::SpillConfig,
    storage::StorageConfig,
    system_prompt::SystemPromptConfig,
    ticket::TicketConfig,
    web::WebConfig,
    webui::WebuiConfig,
};
use crate::permissions::Permissions;
use crate::{channel::Channel, config::workspace::WorkspaceConfig};

pub mod admin;
pub mod budget;
pub mod channel;
pub mod clock;
pub mod cron;
pub mod engine;
pub mod memory;
pub mod model_provider;
pub mod reply_decision;
pub mod spill;
pub mod storage;
pub mod super_agent;
pub mod system_prompt;
pub mod thread_judge;
pub mod ticket;
pub mod web;
pub mod webui;
pub mod worker;
pub mod workspace;

pub struct Config {
    pub model_register: ModelRegister,
    pub system_prompt: SystemPromptConfig,
    pub channels: HashMap<String, ChannelConfig>,
    pub engine: EngineConfig,
    pub budget: BudgetConfig,
    pub storage: StorageConfig,
    pub spill: SpillConfig,
    pub permissions: Permissions,
    pub access: AccessPolicy,
    pub workspace: WorkspaceConfig,
    pub clock: Clock,
    pub ticket: TicketConfig,
    pub memory: MemoryConfig,
    pub web: WebConfig,
    pub webui: WebuiConfig,
    pub admin: AdminConfig,
}

impl Config {
    pub fn load() -> Result<Self> {
        let config_path = PathBuf::from("./configs/config.toml");
        let models_path = PathBuf::from("./configs/models.toml");

        if !config_path.exists() {
            return Err(anyhow!("{} does not exist", config_path.display()));
        }

        if !models_path.exists() {
            return Err(anyhow!("{} does not exist", models_path.display()));
        }

        let model_register = load_model_config(models_path)?;

        let app_config = Figment::new().merge(Toml::file(config_path));

        // The legacy router/worker settings are gone; failing loudly beats a
        // silent fallback that ignores half of an old local config.
        for section in [
            "super_agent",
            "reply_decision",
            "thread_judge",
            "worker",
            "cron",
        ] {
            if app_config.contains(section) {
                return Err(anyhow!(
                    "[{section}] has been removed; the Ticket runtime is the only runtime (see configs/config.example.toml)"
                ));
            }
        }
        if app_config.contains("ticket.enabled") {
            return Err(anyhow!(
                "ticket.enabled has been removed; the Ticket runtime is always on"
            ));
        }

        let engine = if app_config.contains("engine") {
            app_config.extract_inner("engine")?
        } else {
            EngineConfig::default()
        };
        engine.validate()?;

        let budget = if app_config.contains("budget") {
            app_config.extract_inner("budget")?
        } else {
            BudgetConfig::default()
        };
        budget.validate()?;

        let ticket = if app_config.contains("ticket") {
            app_config.extract_inner("ticket")?
        } else {
            TicketConfig::default()
        };
        ticket.validate()?;

        let memory = if app_config.contains("memory") {
            app_config.extract_inner("memory")?
        } else {
            MemoryConfig::default()
        };
        memory.validate()?;

        let mut web = if app_config.contains("web") {
            app_config.extract_inner("web")?
        } else {
            WebConfig::default()
        };
        if web.enabled {
            // Only the providers that will actually be called need their key.
            if web.uses("tavily") {
                web.tavily.api_key = resolve_env(&web.tavily.api_key)
                    .map_err(|error| error.context("[web.tavily].api_key"))?;
            }
            if web.uses("deepseek") {
                web.deepseek.api_key = resolve_env(&web.deepseek.api_key)
                    .map_err(|error| error.context("[web.deepseek].api_key"))?;
            }
        }
        web.validate()?;

        let mut webui = if app_config.contains("webui") {
            app_config.extract_inner("webui")?
        } else {
            WebuiConfig::default()
        };
        if webui.enabled
            && let Some(token) = &webui.token
        {
            webui.token = Some(resolve_env(token)?);
        }
        webui.validate()?;

        let admin = if app_config.contains("admin") {
            app_config.extract_inner("admin")?
        } else {
            AdminConfig::default()
        };
        admin.validate()?;

        let storage = if app_config.contains("storage") {
            app_config.extract_inner("storage")?
        } else {
            StorageConfig::default()
        };

        let spill = if app_config.contains("spill") {
            app_config.extract_inner("spill")?
        } else {
            SpillConfig::default()
        };

        let permissions = if app_config.contains("permissions") {
            app_config.extract_inner("permissions")?
        } else {
            Permissions::default()
        };

        let access = if app_config.contains("access") {
            app_config.extract_inner("access")?
        } else {
            AccessPolicy::default()
        };

        let clock = if app_config.contains("clock") {
            let clock: ClockConfig = app_config.extract_inner("clock")?;
            clock.clock()?
        } else {
            Clock::utc()
        };

        Ok(Self {
            model_register,
            system_prompt: app_config.extract_inner("system_prompt")?,
            channels: app_config.extract_inner("channels")?,
            engine,
            budget,
            storage,
            spill,
            permissions,
            access,
            workspace: app_config.extract_inner("workspace")?,
            clock,
            ticket,
            memory,
            web,
            webui,
            admin,
        })
    }

    pub fn channel_templates(&self) -> Result<HashMap<Channel, ChannelTemplates>> {
        self.channels
            .iter()
            .map(|(name, config)| {
                let channel = Channel::parse(name)
                    .ok_or_else(|| anyhow!("unknown channel `{name}` in [channels]"))?;
                Ok((channel, config.templates()))
            })
            .collect()
    }

    pub fn is_channel_enabled(&self, name: &str) -> bool {
        let Some(channel) = self.channels.get(name) else {
            return false;
        };

        channel.enabled
    }

    pub fn channel_token(&self, name: &str) -> Result<Option<String>> {
        let Some(channel) = self.channels.get(name) else {
            return Ok(None);
        };

        match &channel.token {
            Some(token) => Ok(Some(resolve_env(token)?)),
            None => Ok(None),
        }
    }

    /// An app-id/app-secret pair, for channels that authenticate as an app
    /// rather than with a single bot token.
    pub fn channel_credentials(&self, name: &str) -> Result<Option<(String, String)>> {
        let Some(channel) = self.channels.get(name) else {
            return Ok(None);
        };

        match (&channel.app_id, &channel.app_secret) {
            (Some(app_id), Some(app_secret)) => {
                Ok(Some((resolve_env(app_id)?, resolve_env(app_secret)?)))
            }
            _ => Ok(None),
        }
    }
}

pub(crate) fn resolve_env(value: &str) -> Result<String> {
    match value
        .strip_prefix('<')
        .and_then(|rest| rest.strip_suffix('>'))
    {
        Some(name) => {
            std::env::var(name).map_err(|_| anyhow!("environment variable `{name}` is not set"))
        }
        None => Ok(value.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use figment::{Figment, providers::Serialized};

    #[test]
    fn nested_ticket_cron_is_not_the_removed_top_level_cron() {
        let figment = Figment::new().merge(Serialized::defaults(serde_json::json!({
            "ticket": {
                "cron": {
                    "enabled": true
                }
            }
        })));
        assert!(figment.contains("ticket.cron"));
        assert!(!figment.contains("cron"));
    }
}
