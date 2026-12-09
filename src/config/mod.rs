use std::{collections::HashMap, path::PathBuf};

use anyhow::{Result, anyhow};
use figment::{
    Figment,
    providers::{Format, Toml},
};

use crate::access::{AccessPolicy, Waiver};
use crate::clock::Clock;
use crate::config::{
    admin::AdminConfig,
    budget::BudgetConfig,
    channel::{ChannelConfig, ChannelTemplates},
    clock::ClockConfig,
    draw::DrawConfig,
    engine::EngineConfig,
    memory::MemoryConfig,
    model_provider::{ModelRegister, load_model_config},
    skills::SkillsConfig,
    spill::SpillConfig,
    stickers::StickerConfig,
    storage::StorageConfig,
    system_prompt::SystemPromptConfig,
    ticket::TicketConfig,
    web::WebConfig,
    webui::WebuiConfig,
};
use crate::people::People;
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
pub mod stickers;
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
    /// Accounts grouped into named people; expanded into the identity lists
    /// while loading, so nothing downstream sees a person name.
    pub people: People,
    pub workspace: WorkspaceConfig,
    pub clock: Clock,
    pub ticket: TicketConfig,
    pub memory: MemoryConfig,
    pub skills: SkillsConfig,
    pub stickers: StickerConfig,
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

        let stickers = if app_config.contains("stickers") {
            app_config.extract_inner("stickers")?
        } else {
            StickerConfig::default()
        };
        stickers.validate()?;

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

        let people = if app_config.contains("people") {
            app_config.extract_inner("people")?
        } else {
            People::default()
        };
        people.validate()?;

        let mut permissions = if app_config.contains("permissions") {
            app_config.extract_inner("permissions")?
        } else {
            Permissions::default()
        };

        let mut access = if app_config.contains("access") {
            app_config.extract_inner("access")?
        } else {
            AccessPolicy::default()
        };

        resolve_people(&people, &mut permissions, &mut access)?;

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
            people,
            workspace: app_config.extract_inner("workspace")?,
            clock,
            ticket,
            memory,
            skills,
            stickers,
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

/// Expand person names in every identity list before the rest of the program
/// sees the config. The rule table, the gate and the WebUI all work with
/// concrete `channel:id` principals.
fn resolve_people(
    people: &People,
    permissions: &mut Permissions,
    access: &mut AccessPolicy,
) -> Result<()> {
    permissions.owner = people.resolve_list("permissions.owner", &permissions.owner)?;
    access.dm_allow = people.resolve_list("access.dm_allow", &access.dm_allow)?;
    for group in &mut access.groups {
        group.deny =
            people.resolve_list(&format!("access.groups[{}].deny", group.id), &group.deny)?;
        resolve_waiver(
            people,
            &format!("access.groups[{}].unaddressed", group.id),
            &mut group.unaddressed,
        )?;
    }
    resolve_waiver(
        people,
        "access.unlisted.addressed",
        &mut access.unlisted.addressed,
    )?;
    if access.unlisted.addressed == Waiver::Soft {
        return Err(anyhow!(
            "access.unlisted.addressed cannot be `soft`; use `ignore`, `allow`, or a list of principals"
        ));
    }
    resolve_waiver(
        people,
        "access.unlisted.unaddressed",
        &mut access.unlisted.unaddressed,
    )?;

    Ok(())
}

/// A cell that names people is expanded in place; `ignore` and `allow` hold no
/// identities and pass through untouched.
fn resolve_waiver(people: &People, field: &str, waiver: &mut Waiver) -> Result<()> {
    if let Waiver::Senders(senders) = waiver {
        *senders = people.resolve_list(field, senders)?;
    }

    Ok(())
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

    use crate::access::{GroupAccess, UnlistedAccess};

    use super::*;

    fn people(json: serde_json::Value) -> People {
        Figment::new()
            .merge(Serialized::defaults(json))
            .extract_inner("people")
            .unwrap()
    }

    #[test]
    fn person_names_expand_in_every_identity_list() {
        let people = people(serde_json::json!({
            "people": {"me": ["telegram:1", "qq:2"]}
        }));
        let mut permissions = Permissions {
            owner: vec!["me".to_string()],
        };
        let mut access = AccessPolicy {
            dm_allow: vec!["me".to_string(), "telegram:3".to_string()],
            groups: vec![GroupAccess {
                id: "telegram:-100".to_string(),
                deny: vec!["me".to_string()],
                unaddressed: Waiver::Senders(vec!["me".to_string()]),
            }],
            unlisted: UnlistedAccess {
                addressed: Waiver::Senders(vec!["me".to_string()]),
                unaddressed: Waiver::Nobody,
            },
        };

        resolve_people(&people, &mut permissions, &mut access).unwrap();

        assert_eq!(
            permissions.owner,
            vec!["telegram:1".to_string(), "qq:2".to_string()]
        );
        assert_eq!(
            access.dm_allow,
            vec![
                "telegram:1".to_string(),
                "qq:2".to_string(),
                "telegram:3".to_string()
            ]
        );
        assert_eq!(
            access.groups[0].deny,
            vec!["telegram:1".to_string(), "qq:2".to_string()]
        );
        assert_eq!(
            access.groups[0].unaddressed,
            Waiver::Senders(vec!["telegram:1".to_string(), "qq:2".to_string()])
        );
        assert_eq!(
            access.unlisted.addressed,
            Waiver::Senders(vec!["telegram:1".to_string(), "qq:2".to_string()])
        );
        assert_eq!(access.unlisted.unaddressed, Waiver::Nobody);
    }

    #[test]
    fn an_unknown_person_in_a_cell_names_the_cell() {
        let people = people(serde_json::json!({
            "people": {"me": ["telegram:1"]}
        }));
        let mut access = AccessPolicy {
            groups: vec![GroupAccess {
                id: "telegram:-100".to_string(),
                deny: Vec::new(),
                unaddressed: Waiver::Senders(vec!["bob".to_string()]),
            }],
            ..Default::default()
        };

        let error = resolve_people(&people, &mut Permissions::default(), &mut access).unwrap_err();

        assert_eq!(
            error.to_string(),
            "unknown person `bob` in access.groups[telegram:-100].unaddressed; known people: me"
        );
    }

    #[test]
    fn soft_is_only_an_unaddressed_cell() {
        let people = people(serde_json::json!({"people": {}}));
        let mut access = AccessPolicy {
            unlisted: UnlistedAccess {
                addressed: Waiver::Soft,
                unaddressed: Waiver::Nobody,
            },
            ..Default::default()
        };

        let error = resolve_people(&people, &mut Permissions::default(), &mut access).unwrap_err();

        assert_eq!(
            error.to_string(),
            "access.unlisted.addressed cannot be `soft`; use `ignore`, `allow`, or a list of principals"
        );
    }

    #[test]
    fn an_unknown_person_names_the_list_it_sits_in() {
        let people = people(serde_json::json!({
            "people": {"me": ["telegram:1"]}
        }));
        let mut permissions = Permissions {
            owner: vec!["bob".to_string()],
        };

        let error =
            resolve_people(&people, &mut permissions, &mut AccessPolicy::default()).unwrap_err();

        assert_eq!(
            error.to_string(),
            "unknown person `bob` in permissions.owner; known people: me"
        );
    }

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
