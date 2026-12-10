use std::{fs, path::Path};

use anyhow::{Context, Result, anyhow};
use minijinja::{Environment, context};

use crate::channel::capabilities::TextFormat;
use crate::character::Character;
use crate::config::system_prompt::SystemPromptConfig;

pub struct SystemPromptManager {
    env: Environment<'static>,
    character: Character,
    /// The skill catalog exactly as the prompt shows it; empty when no skill is
    /// installed. Static for the process: it is part of the cached prefix, so a
    /// per-turn reload would move tokens around for nothing.
    skills: String,
}

impl SystemPromptManager {
    pub fn new(
        config: &SystemPromptConfig,
        templates: impl IntoIterator<Item = String>,
    ) -> Result<Self> {
        let mut template_names: Vec<String> = templates.into_iter().collect();

        template_names.sort();
        template_names.dedup();

        let path = config.character_path.as_path();

        if !path.exists() {
            return Err(anyhow!(
                "character card path {} does not exist",
                path.display()
            ));
        }

        let character = Character::load(path)?;

        let prompt_dir_path = Path::new("./prompts");

        let mut env = Environment::new();
        env.set_trim_blocks(true);

        for template in template_names {
            if !is_valid_template_name(&template) {
                return Err(anyhow!(
                    "invalid prompt template name `{template}` (allowed: [A-Za-z0-9_-]+)"
                ));
            }

            let path = prompt_dir_path.join(Path::new(&format!("{}.j2", template)));

            let prompt = fs::read_to_string(&path)
                .with_context(|| format!("reading prompt template {}", path.display()))?;
            env.add_template_owned(template.clone(), prompt)
                .with_context(|| format!("compiling prompt template {}", path.display()))?;
        }

        // A shared, channel-agnostic protocol section env templates include.
        let base_path = prompt_dir_path.join("base.j2");
        if base_path.exists() {
            let base = fs::read_to_string(&base_path)
                .with_context(|| format!("reading prompt template {}", base_path.display()))?;
            env.add_template_owned("base.j2".to_string(), base)
                .with_context(|| format!("compiling prompt template {}", base_path.display()))?;
        }

        Ok(Self {
            env,
            character,
            skills: String::new(),
        })
    }

    /// Installs the skill catalog the prompt lists. Without it the `## 技能`
    /// section is skipped, which is what a namespace with no skill gets.
    pub fn with_skills(mut self, catalog: &crate::skills::SkillCatalog) -> Self {
        self.skills = catalog.catalog();
        self
    }

    /// Render one turn's prompt. The catalog and the chat history are the only
    /// inputs; a service's state is queried by the model through the
    /// `service_status` tool instead of being frozen into the prompt.
    pub fn render(&self, name: &str, tools: &[String], format: TextFormat) -> Result<String> {
        let prompt_template = self.env.get_template(name)?;

        let tool_description = tools.join("\n\n");
        let character_card = self.character.rendered();

        let prompt = prompt_template.render(context! {
            // `character_card` is the whole personality block; the addressable
            // fields below are the same card, projected for a template that
            // wants to place one part of it (for example the voice) separately.
            character_card => character_card,
            character => character_card,
            character_name => self.character.name(),
            character_self => self.character.self_description(),
            character_creator => self.character.creator(),
            character_owner => self.character.owner(),
            character_boundaries => self.character.boundaries(),
            character_policy => self.character.policy(),
            character_voice => self.character.voice(),
            character_examples => self.character.examples(),
            tool_description => tool_description,
            skills => self.skills.as_str(),
            // `markdown` gates the markers, `tables` the GFM tables: QQ renders
            // markdown but not tables, so one flag cannot describe both.
            markdown => format.markdown(),
            tables => format.tables(),
        })?;

        Ok(prompt)
    }
}

fn is_valid_template_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_template_names_are_accepted() {
        assert!(is_valid_template_name("agent"));
        assert!(is_valid_template_name("telegram-chat_v2"));
    }

    #[test]
    fn path_separators_are_rejected() {
        assert!(!is_valid_template_name("../x"));
        assert!(!is_valid_template_name("a/b"));
    }

    #[test]
    fn empty_names_are_rejected() {
        assert!(!is_valid_template_name(""));
    }

    #[test]
    fn the_ticket_router_template_compiles_and_keeps_the_tool_protocol() {
        let config = SystemPromptConfig {
            character_path: std::path::PathBuf::from("./characters/default.md"),
        };
        let manager = SystemPromptManager::new(&config, ["ticket_router".to_string()]).unwrap();
        let tools = vec!["read_ticket".to_string(), "service_status".to_string()];
        let prompt = manager
            .render("ticket_router", &tools, TextFormat::Plain)
            .unwrap();
        assert!(prompt.contains("finish_batch"), "{prompt}");
        assert!(prompt.contains("read_ticket"), "{prompt}");
        assert!(prompt.contains("service_status"), "{prompt}");
        assert!(prompt.contains("draw_image"), "{prompt}");
        assert!(!prompt.contains("\"decisions\""), "{prompt}");
    }

    #[test]
    fn the_ticket_router_asks_the_service_instead_of_assuming_it() {
        let config = SystemPromptConfig {
            character_path: std::path::PathBuf::from("./characters/default.md"),
        };
        let manager = SystemPromptManager::new(&config, ["ticket_router".to_string()]).unwrap();
        let prompt = manager
            .render("ticket_router", &[], TextFormat::Plain)
            .unwrap();
        assert!(prompt.contains("服务健康是**执行事实**"), "{prompt}");
        assert!(
            prompt.contains("不要因为历史对话或本轮查到 `down` / `disabled` 就拒绝 dispatch"),
            "{prompt}"
        );
        assert!(prompt.contains("一律 dispatch"), "{prompt}");
        assert!(prompt.contains("report blocked 并带证据"), "{prompt}");
        assert!(!prompt.contains("都**不要 dispatch**"), "{prompt}");
        assert!(
            !prompt.contains("画图服务（ComfyUI）现在没响应"),
            "{prompt}"
        );
    }

    #[test]
    fn the_shared_base_points_at_the_service_tool_instead_of_a_snapshot() {
        let config = SystemPromptConfig {
            character_path: std::path::PathBuf::from("./characters/default.md"),
        };
        let manager = SystemPromptManager::new(&config, ["telegram_direct".to_string()]).unwrap();
        let prompt = manager
            .render("telegram_direct", &[], TextFormat::Plain)
            .unwrap();
        assert!(prompt.contains("service_status"), "{prompt}");
        assert!(prompt.contains("不要凭历史对话"), "{prompt}");
        assert!(
            !prompt.contains("画图服务（ComfyUI）现在没有响应"),
            "{prompt}"
        );
    }

    #[test]
    fn group_and_direct_templates_include_the_shared_base() {
        let config = SystemPromptConfig {
            character_path: std::path::PathBuf::from("./characters/default.md"),
        };
        let manager = SystemPromptManager::new(
            &config,
            ["telegram_group".to_string(), "telegram_direct".to_string()],
        )
        .unwrap();

        let group = manager
            .render("telegram_group", &[], TextFormat::Plain)
            .unwrap();
        let direct = manager
            .render("telegram_direct", &[], TextFormat::Plain)
            .unwrap();

        assert!(group.contains("群聊"), "{group}");
        assert!(direct.contains("私聊"), "{direct}");
        // The shared `base.j2` reached both through the include.
        assert!(group.contains("media://inbound"), "{group}");
        assert!(direct.contains("media://inbound"), "{direct}");
        assert_ne!(group, direct);
    }

    #[test]
    fn the_skill_catalog_rides_in_the_prompt_only_when_installed() {
        let config = SystemPromptConfig {
            character_path: std::path::PathBuf::from("./characters/default.md"),
        };

        let without = SystemPromptManager::new(&config, ["telegram_direct".to_string()])
            .unwrap()
            .render("telegram_direct", &[], TextFormat::Plain)
            .unwrap();
        assert!(!without.contains("## 技能"), "{without}");

        let dir = crate::workspace::temp_base("skills-prompt");
        std::fs::create_dir_all(dir.join("drawing")).unwrap();
        std::fs::write(
            dir.join("drawing").join("SKILL.md"),
            "---\ndescription: 画图\n---\nbody\n",
        )
        .unwrap();
        let catalog = crate::skills::SkillCatalog::load(&dir, 4096).unwrap();

        let with = SystemPromptManager::new(&config, ["telegram_direct".to_string()])
            .unwrap()
            .with_skills(&catalog)
            .render("telegram_direct", &[], TextFormat::Plain)
            .unwrap();

        assert!(with.contains("## 技能"), "{with}");
        assert!(with.contains("- `drawing` -- 画图"), "{with}");
    }

    #[test]
    fn a_rich_channel_prompt_says_tables_render() {
        let config = SystemPromptConfig {
            character_path: std::path::PathBuf::from("./characters/default.md"),
        };
        let manager = SystemPromptManager::new(&config, ["telegram_direct".to_string()]).unwrap();

        let rich = manager
            .render("telegram_direct", &[], TextFormat::Rich)
            .unwrap();
        assert!(rich.contains("## 回复格式"), "{rich}");
        assert!(rich.contains("表格也能渲染"), "{rich}");

        let plain = manager
            .render("telegram_direct", &[], TextFormat::Plain)
            .unwrap();
        assert!(plain.contains("消息是**纯文本**"), "{plain}");
        assert!(!plain.contains("表格也能渲染"), "{plain}");
    }

    #[test]
    fn a_markdown_channel_prompt_forbids_tables() {
        let config = SystemPromptConfig {
            character_path: std::path::PathBuf::from("./characters/default.md"),
        };
        let manager = SystemPromptManager::new(&config, ["qq_group".to_string()]).unwrap();

        let markdown = manager
            .render("qq_group", &[], TextFormat::Markdown)
            .unwrap();

        assert!(
            markdown.contains("表格、HTML 标签、按钮都渲染不出来"),
            "{markdown}"
        );
        assert!(!markdown.contains("表格也能渲染"), "{markdown}");
    }
}
