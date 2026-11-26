//! `skill`: reads one skill's text.
//!
//! The prompt lists skills by name; this is how the model gets the body. The
//! tool set is fixed, so reading a skill never widens what the model can do --
//! it hands it the protocol for a job it could already start.

use std::sync::Arc;

use anyhow::anyhow;
use serde::Deserialize;
use serde_json::{Value, json};

use super::{BoxedFuture, Tool, ToolContext};
use crate::permissions::ToolGroup;
use crate::skills::SkillCatalog;

pub struct SkillTool {
    catalog: Arc<SkillCatalog>,
    description: String,
}

impl SkillTool {
    pub fn new(catalog: Arc<SkillCatalog>) -> Self {
        let description = format!(
            "Read a skill: the whole text of one, by the name the system prompt lists. Installed skills: {}.",
            catalog.names().join(", ")
        );

        Self {
            catalog,
            description,
        }
    }
}

#[derive(Deserialize)]
pub struct SkillArgs {
    name: String,
}

impl Tool for SkillTool {
    type Args = SkillArgs;

    const NAME: &'static str = "skill";
    const GROUP: ToolGroup = ToolGroup::Skill;

    fn description(&self) -> &str {
        &self.description
    }

    fn system_description(&self) -> &str {
        "Read one skill by name, e.g. skill(name=\"drawing\"). The prompt lists what each skill covers; read one before a task it covers and follow what it says over your own guesses about the tools. The answer may open with the tools the skill expects -- that is a reminder, not a grant: what you can actually call is your own tool list."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "name": {
                    "type": "string",
                    "description": "The skill name exactly as the prompt lists it."
                }
            },
            "required": ["name"]
        })
    }

    fn call<'a>(
        &'a self,
        args: Self::Args,
        _ctx: ToolContext,
    ) -> BoxedFuture<'a, anyhow::Result<String>> {
        Box::pin(async move {
            let Some(skill) = self.catalog.get(&args.name) else {
                let known = self.catalog.names();

                if known.is_empty() {
                    return Err(anyhow!(
                        "there is no skill `{}`; no skills are installed",
                        args.name
                    ));
                }

                return Err(anyhow!(
                    "there is no skill `{}`; the skills are: {}",
                    args.name,
                    known.join(", ")
                ));
            };

            let mut answer = format!("## skill: {}", skill.name);
            if !skill.tools.is_empty() {
                answer.push_str(&format!(
                    "\n\nTools this skill expects: {}",
                    skill.tools.join(", ")
                ));
            }
            answer.push_str(&format!("\n\n{}", skill.body));

            Ok(answer)
        })
    }
}
#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::tools::test_context;

    fn catalog(tag: &str) -> Arc<SkillCatalog> {
        catalog_with(tag, "---\ndescription: 画图\n---\n先挑 style。\n")
    }

    fn catalog_with(tag: &str, text: &str) -> Arc<SkillCatalog> {
        let dir = crate::workspace::temp_base(tag);
        if dir.exists() {
            fs::remove_dir_all(&dir).unwrap();
        }
        let folder = dir.join("drawing");
        fs::create_dir_all(&folder).unwrap();
        fs::write(folder.join("SKILL.md"), text).unwrap();

        Arc::new(SkillCatalog::load(&dir, 4096).unwrap())
    }

    #[tokio::test]
    async fn reads_the_body_by_name() {
        let tool = SkillTool::new(catalog("skill-tool-read"));
        let body = tool
            .call(
                SkillArgs {
                    name: "drawing".to_string(),
                },
                test_context(),
            )
            .await
            .unwrap();

        assert_eq!(body, "## skill: drawing\n\n先挑 style。");
    }

    #[tokio::test]
    async fn the_declared_tools_ride_above_the_body() {
        let tool = SkillTool::new(catalog_with(
            "skill-tool-tools",
            "---\ndescription: 画图\ntools: [draw_image, send_file]\n---\n先挑 style。\n",
        ));
        let body = tool
            .call(
                SkillArgs {
                    name: "drawing".to_string(),
                },
                test_context(),
            )
            .await
            .unwrap();

        assert_eq!(
            body,
            "## skill: drawing\n\nTools this skill expects: draw_image, send_file\n\n先挑 style。"
        );
    }

    #[tokio::test]
    async fn an_unknown_name_lists_the_known_ones() {
        let tool = SkillTool::new(catalog("skill-tool-unknown"));
        let error = tool
            .call(
                SkillArgs {
                    name: "nope".to_string(),
                },
                test_context(),
            )
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "there is no skill `nope`; the skills are: drawing"
        );
    }

    #[tokio::test]
    async fn an_empty_catalog_says_so() {
        let tool = SkillTool::new(Arc::new(SkillCatalog::empty()));
        let error = tool
            .call(
                SkillArgs {
                    name: "drawing".to_string(),
                },
                test_context(),
            )
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "there is no skill `drawing`; no skills are installed"
        );
    }

    #[test]
    fn the_description_names_the_installed_skills() {
        let tool = SkillTool::new(catalog("skill-tool-description"));

        assert_eq!(
            tool.description(),
            "Read a skill: the whole text of one, by the name the system prompt lists. Installed skills: drawing."
        );
    }
}
