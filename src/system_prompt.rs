use std::{fs, path::Path};

use anyhow::{Context, Result, anyhow};
use minijinja::{Environment, context};

use crate::config::system_prompt::SystemPromptConfig;
use crate::draw::health::DrawStatus;

pub struct SystemPromptManager {
    env: Environment<'static>,
    character: String,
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

        let character = fs::read_to_string(path)?;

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

    /// Render one turn's prompt. `draw` is what the host can promise about the
    /// painter right now: templates use it to stop advertising tools that are
    /// about to be filtered out of the catalog.
    pub fn render(
        &self,
        name: &str,
        tools: &[String],
        markdown: bool,
        draw: DrawStatus,
    ) -> Result<String> {
        let prompt_template = self.env.get_template(name)?;

        let tool_description = tools.join("\n\n");

        let prompt = prompt_template.render(context! {
            character_card => self.character,
            tool_description => tool_description,
            skills => self.skills.as_str(),
            markdown => markdown,
            draw => draw.key(),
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
        let prompt = manager
            .render("ticket_router", &[], false, DrawStatus::Up)
            .unwrap();
        assert!(prompt.contains("finish_batch"), "{prompt}");
        assert!(prompt.contains("read_ticket"), "{prompt}");
        // Drawing is a worker job: the router has no draw tool, so the prompt
        // must send image requests to a worker instead of answering in chat.
        assert!(prompt.contains("dispatch 给 Worker"), "{prompt}");
        assert!(prompt.contains("draw_image"), "{prompt}");
        assert!(!prompt.contains("\"decisions\""), "{prompt}");
    }

    #[test]
    fn a_dead_painter_stops_the_router_from_dispatching_a_drawing() {
        let config = SystemPromptConfig {
            character_path: std::path::PathBuf::from("./characters/default.md"),
        };
        let manager = SystemPromptManager::new(&config, ["ticket_router".to_string()]).unwrap();
        let prompt = manager
            .render("ticket_router", &[], false, DrawStatus::Down)
            .unwrap();
        // The dispatch instruction is replaced, not merely annotated: a router
        // that still dispatches sends the job into a hole.
        assert!(!prompt.contains("dispatch 给 Worker"), "{prompt}");
        assert!(prompt.contains("**不要 dispatch**"), "{prompt}");
        assert!(prompt.contains("服务没开"), "{prompt}");
    }

    #[test]
    fn the_shared_base_warns_about_a_dead_painter_only_when_it_is_down() {
        let config = SystemPromptConfig {
            character_path: std::path::PathBuf::from("./characters/default.md"),
        };
        let manager = SystemPromptManager::new(&config, ["telegram_direct".to_string()]).unwrap();

        let up = manager
            .render("telegram_direct", &[], false, DrawStatus::Up)
            .unwrap();
        assert!(!up.contains("画图服务"), "{up}");

        let down = manager
            .render("telegram_direct", &[], false, DrawStatus::Down)
            .unwrap();
        assert!(down.contains("画图服务（ComfyUI）现在没有响应"), "{down}");
        assert!(down.contains("draw_image"), "{down}");

        // `off` is the quiet state: no drawer in this process, or a role that
        // may not draw. Warning a member about a service they can never use
        // would answer the wrong question.
        let off = manager
            .render("telegram_direct", &[], false, DrawStatus::Off)
            .unwrap();
        assert!(!off.contains("画图服务"), "{off}");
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
            .render("telegram_group", &[], false, DrawStatus::Off)
            .unwrap();
        let direct = manager
            .render("telegram_direct", &[], false, DrawStatus::Off)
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
            .render("telegram_direct", &[], false, DrawStatus::Off)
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
            .render("telegram_direct", &[], false, DrawStatus::Off)
            .unwrap();

        assert!(with.contains("## 技能"), "{with}");
        assert!(with.contains("- `drawing` -- 画图"), "{with}");
    }
}
