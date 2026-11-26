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
    cron::CronConfig,
    draw::DrawConfig,
    engine::EngineConfig,
    memory::MemoryConfig,
    model_provider::{ModelRegister, load_model_config},
    reply_decision::ReplyDecisionConfig,
    skills::SkillsConfig,
    spill::SpillConfig,
    storage::StorageConfig,
    super_agent::SuperAgentConfig,
    system_prompt::SystemPromptConfig,
    thread_judge::ThreadJudgeConfig,
    web::WebConfig,
    webui::WebuiConfig,
    worker::WorkerConfig,
};
use crate::permissions::Permissions;
use crate::{channel::Channel, config::workspace::WorkspaceConfig};

pub mod admin;
pub mod budget;
pub mod channel;
pub mod clock;
pub mod cron;
pub mod draw;
pub mod engine;
pub mod memory;
pub mod model_provider;
pub mod reply_decision;
pub mod skills;
pub mod spill;
pub mod storage;
pub mod super_agent;
pub mod system_prompt;
pub mod thread_judge;
pub mod web;
pub mod webui;
pub mod worker;
pub mod workspace;

pub struct Config {
    pub model_register: ModelRegister,
    pub system_prompt: SystemPromptConfig,
    pub channels: HashMap<String, ChannelConfig>,
    pub engine: EngineConfig,
    pub cron: CronConfig,
    pub budget: BudgetConfig,
    pub storage: StorageConfig,
    pub spill: SpillConfig,
    pub permissions: Permissions,
    pub access: AccessPolicy,
    pub workspace: WorkspaceConfig,
    pub clock: Clock,
    pub super_agent: SuperAgentConfig,
    pub reply_decision: ReplyDecisionConfig,
    pub thread_judge: ThreadJudgeConfig,
    pub memory: MemoryConfig,
    pub worker: WorkerConfig,
    pub skills: SkillsConfig,
    pub draw: DrawConfig,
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

        let engine = if app_config.contains("engine") {
            app_config.extract_inner("engine")?
        } else {
            EngineConfig::default()
        };
        engine.validate()?;

        let cron = if app_config.contains("cron") {
            app_config.extract_inner("cron")?
        } else {
            CronConfig::default()
        };
        cron.validate()?;

        let budget = if app_config.contains("budget") {
            app_config.extract_inner("budget")?
        } else {
            BudgetConfig::default()
        };
        budget.validate()?;

        let super_agent = if app_config.contains("super_agent") {
            app_config.extract_inner("super_agent")?
        } else {
            SuperAgentConfig::default()
        };
        super_agent.validate()?;

        let reply_decision = if app_config.contains("reply_decision") {
            app_config.extract_inner("reply_decision")?
        } else {
            ReplyDecisionConfig::default()
        };
        reply_decision.validate()?;
        if reply_decision.enabled && !super_agent.enabled {
            return Err(anyhow!(
                "reply_decision.enabled requires super_agent.enabled (the judge wakes the router)"
            ));
        }

        let thread_judge = if app_config.contains("thread_judge") {
            app_config.extract_inner("thread_judge")?
        } else {
            ThreadJudgeConfig::default()
        };
        thread_judge.validate()?;
        if thread_judge.enabled && !super_agent.enabled {
            return Err(anyhow!(
                "thread_judge.enabled requires super_agent.enabled (threads are workers)"
            ));
        }

        let memory = if app_config.contains("memory") {
            app_config.extract_inner("memory")?
        } else {
            MemoryConfig::default()
        };
        memory.validate()?;

        let worker = if app_config.contains("worker") {
            app_config.extract_inner("worker")?
        } else {
            WorkerConfig::default()
        };
        worker.validate()?;

        let draw = if app_config.contains("draw") {
            app_config.extract_inner("draw")?
        } else {
            DrawConfig::default()
        };
        draw.validate()?;

        let skills = if app_config.contains("skills") {
            app_config.extract_inner("skills")?
        } else {
            SkillsConfig::default()
        };
        skills.validate()?;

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
            cron,
            budget,
            storage,
            spill,
            permissions,
            access,
            workspace: app_config.extract_inner("workspace")?,
            clock,
            super_agent,
            reply_decision,
            thread_judge,
            memory,
            worker,
            skills,
            draw,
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
