//! A skill is a markdown document the model reads on demand.
//!
//! The prompt carries only the catalog -- one line per skill -- and the body is
//! one tool call away. The split is deliberate: the tool set is fixed at boot,
//! so reading a skill never changes the prompt or the tools array mid-turn,
//! which would drop the prefix cache on every turn of the conversation.
//!
//! On disk: `skills/<id>/SKILL.md`, a `---` front-matter block with `name`,
//! `description` and optionally the `tools` the skill expects, then the text
//! itself. That handful of keys does not justify a YAML dependency, so the
//! block is scanned line by line. `tools` is advisory: it rides back with the
//! body, never into the catalog and never into the session's tool set.

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};

/// One skill as it sits on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skill {
    /// What `skill(name)` takes: the directory name unless the front matter
    /// overrides it.
    pub name: String,
    /// The single line the catalog shows -- what this skill covers.
    pub description: String,
    /// The tools the body is written against, when the front matter names
    /// them. A reminder for the model, not a grant: `ToolGroup` still decides
    /// what a session may call, and the catalog line stays tool-free.
    pub tools: Vec<String>,
    /// Everything after the front matter: what the model gets back.
    pub body: String,
}

/// Every skill found at boot, indexed by name. Loaded once and shared, so an
/// edited SKILL.md needs a restart -- the same as an edited prompt template.
#[derive(Debug, Clone, Default)]
pub struct SkillCatalog {
    skills: BTreeMap<String, Skill>,
}

impl SkillCatalog {
    /// No skills, and the prompt gets no section.
    pub fn empty() -> Self {
        Self::default()
    }

    /// Reads every `*/SKILL.md` under `dir`.
    ///
    /// A missing directory is an empty catalog rather than an error: skills are
    /// optional, and a config pointing at a directory that is not there yet
    /// should not keep the gateway from starting.
    pub fn load(dir: &Path, max_bytes: usize) -> Result<Self> {
        let entries = match fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Self::empty()),
            Err(error) => {
                return Err(anyhow!(
                    "reading the skills directory {}: {error}",
                    dir.display()
                ));
            }
        };

        let mut paths: Vec<PathBuf> = Vec::new();
        for entry in entries {
            let entry =
                entry.with_context(|| format!("reading the skills directory {}", dir.display()))?;
            paths.push(entry.path());
        }
        // Sorted, so the catalog -- and therefore the prompt -- is the same on
        // every boot: a listing order that drifts would move tokens around.
        paths.sort();

        let mut skills = BTreeMap::new();
        let mut owners: BTreeMap<String, String> = BTreeMap::new();

        for path in paths {
            if !path.is_dir() {
                continue;
            }

            let file = path.join("SKILL.md");
            if !file.exists() {
                continue;
            }

            let id = path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default();
            let text =
                fs::read_to_string(&file).with_context(|| format!("reading {}", file.display()))?;
            let skill = parse(&id, &text, max_bytes)?;

            if let Some(other) = owners.get(&skill.name) {
                bail!(
                    "`{}` is used by both `{other}` and `{id}`; skill names must be unique",
                    skill.name
                );
            }

            owners.insert(skill.name.clone(), id);
            skills.insert(skill.name.clone(), skill);
        }

        Ok(Self { skills })
    }

    pub fn get(&self, name: &str) -> Option<&Skill> {
        self.skills.get(name)
    }

    pub fn is_empty(&self) -> bool {
        self.skills.is_empty()
    }

    pub fn len(&self) -> usize {
        self.skills.len()
    }

    /// Names in catalog order.
    pub fn names(&self) -> Vec<&str> {
        self.skills.keys().map(String::as_str).collect()
    }

    /// The block the prompt shows: one line per skill. Empty when nothing is
    /// installed, and the templates skip the section then.
    pub fn catalog(&self) -> String {
        self.skills
            .values()
            .map(|skill| format!("- `{}` -- {}", skill.name, skill.description))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// Front matter and body.
fn parse(id: &str, text: &str, max_bytes: usize) -> Result<Skill> {
    if text.len() > max_bytes {
        bail!(
            "skill `{id}` is {} bytes; the limit is {max_bytes}",
            text.len()
        );
    }

    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let mut lines = text.lines().map(str::trim_end);

    match lines.next() {
        Some(line) if line.trim() == "---" => {}
        _ => bail!("skill `{id}`: SKILL.md must start with a `---` front-matter block"),
    }

    let mut name: Option<String> = None;
    let mut description: Option<String> = None;
    let mut tools: Option<Vec<String>> = None;
    let mut body: Vec<&str> = Vec::new();
    let mut closed = false;

    for line in lines {
        if closed {
            body.push(line);
            continue;
        }

        if line.trim() == "---" {
            closed = true;
            continue;
        }

        if line.trim().is_empty() {
            continue;
        }

        let Some((key, value)) = line.split_once(':') else {
            bail!(
                "skill `{id}`: front-matter line `{}` is not a `key: value` pair",
                line.trim()
            );
        };

        let value = unquote(value.trim());

        match key.trim() {
            "name" => name = Some(value.to_string()),
            "description" => description = Some(value.to_string()),
            "tools" => tools = Some(parse_tools(id, value)?),
            other => bail!(
                "skill `{id}`: unknown front-matter key `{other}`; use `name`, `description` and `tools`"
            ),
        }
    }

    if !closed {
        bail!("skill `{id}`: the front matter is never closed with a `---` line");
    }

    let name = name.unwrap_or_else(|| id.to_string());
    if !is_valid_name(&name) {
        bail!("skill `{id}`: name `{name}` must match [a-z0-9_-]+");
    }

    let Some(description) = description.filter(|line| !line.is_empty()) else {
        bail!(
            "skill `{id}`: `description` is required in the front matter; it is the line the catalog shows"
        );
    };

    let body = body.join("\n").trim().to_string();
    if body.is_empty() {
        bail!("skill `{name}`: nothing follows the front matter");
    }

    Ok(Skill {
        name,
        description,
        tools: tools.unwrap_or_default(),
        body,
    })
}

/// The shape a skill name or a tool name must have in the front matter.
fn is_valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
}

/// `tools: [a, b]` or `tools: a, b`, each name optionally quoted.
fn parse_tools(id: &str, value: &str) -> Result<Vec<String>> {
    let inner = match value.strip_prefix('[') {
        Some(rest) => rest
            .strip_suffix(']')
            .ok_or_else(|| anyhow!("skill `{id}`: `tools` opens `[` but never closes it"))?,
        None => value,
    };

    if inner.trim().is_empty() {
        bail!("skill `{id}`: `tools` is empty; name at least one tool or drop the key");
    }

    let mut tools: Vec<String> = Vec::new();
    for item in inner.split(',') {
        let name = unquote(item.trim());
        if name.is_empty() {
            bail!("skill `{id}`: `tools` lists an empty name");
        }
        if !is_valid_name(name) {
            bail!("skill `{id}`: tool `{name}` must match [a-z0-9_-]+");
        }
        if tools.iter().any(|seen| seen == name) {
            bail!("skill `{id}`: `{name}` is listed twice in `tools`");
        }
        tools.push(name.to_string());
    }

    Ok(tools)
}

/// Strips one pair of double quotes, so `description: "..."` works as well as
/// the bare form.
fn unquote(value: &str) -> &str {
    let trimmed = value.trim();
    if let Some(inner) = trimmed
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
    {
        return inner;
    }
    trimmed
}
#[cfg(test)]
mod tests {
    use super::*;

    const DRAWING: &str = "---\nname: drawing\ndescription: 画图\n---\n\n先挑 style。\n";

    fn scratch(tag: &str) -> PathBuf {
        let dir = crate::workspace::temp_base(&format!("skills-{tag}"));
        if dir.exists() {
            fs::remove_dir_all(&dir).unwrap();
        }
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn install(dir: &Path, id: &str, text: &str) {
        let folder = dir.join(id);
        fs::create_dir_all(&folder).unwrap();
        fs::write(folder.join("SKILL.md"), text).unwrap();
    }

    fn load_error(dir: &Path, max_bytes: usize) -> String {
        SkillCatalog::load(dir, max_bytes).unwrap_err().to_string()
    }

    #[test]
    fn loads_the_front_matter_and_the_body() {
        let dir = scratch("happy");
        install(&dir, "drawing", DRAWING);

        let catalog = SkillCatalog::load(&dir, 4096).unwrap();
        let skill = catalog.get("drawing").expect("the skill is loaded");

        assert_eq!(skill.description, "画图");
        assert_eq!(skill.body, "先挑 style。");
        assert_eq!(catalog.catalog(), "- `drawing` -- 画图");
        assert_eq!(catalog.names(), vec!["drawing"]);
    }

    #[test]
    fn the_front_matter_names_the_tools_the_body_is_written_against() {
        let dir = scratch("tools");
        install(
            &dir,
            "drawing",
            "---\ndescription: 画图\ntools: [draw_image, edit_image, \"send_file\"]\n---\nbody\n",
        );

        let catalog = SkillCatalog::load(&dir, 4096).unwrap();
        let skill = catalog.get("drawing").expect("the skill is loaded");

        assert_eq!(skill.tools, vec!["draw_image", "edit_image", "send_file"]);
        // The catalog line stays tool-free: every session would pay for it.
        assert_eq!(catalog.catalog(), "- `drawing` -- 画图");
    }

    #[test]
    fn the_bare_comma_form_of_tools_works_too() {
        let dir = scratch("tools-bare");
        install(
            &dir,
            "drawing",
            "---\ndescription: 画图\ntools: draw_image, send_file\n---\nbody\n",
        );

        let catalog = SkillCatalog::load(&dir, 4096).unwrap();

        assert_eq!(
            catalog.get("drawing").expect("the skill is loaded").tools,
            vec!["draw_image", "send_file"]
        );
    }

    #[test]
    fn an_empty_tools_list_is_refused() {
        let dir = scratch("tools-empty");
        install(
            &dir,
            "drawing",
            "---\ndescription: 画图\ntools: []\n---\nbody\n",
        );

        assert_eq!(
            load_error(&dir, 4096),
            "skill `drawing`: `tools` is empty; name at least one tool or drop the key"
        );
    }

    #[test]
    fn an_unclosed_tools_bracket_is_refused() {
        let dir = scratch("tools-unclosed");
        install(
            &dir,
            "drawing",
            "---\ndescription: 画图\ntools: [draw_image\n---\nbody\n",
        );

        assert_eq!(
            load_error(&dir, 4096),
            "skill `drawing`: `tools` opens `[` but never closes it"
        );
    }

    #[test]
    fn a_tool_listed_twice_is_refused() {
        let dir = scratch("tools-twice");
        install(
            &dir,
            "drawing",
            "---\ndescription: 画图\ntools: [draw_image, draw_image]\n---\nbody\n",
        );

        assert_eq!(
            load_error(&dir, 4096),
            "skill `drawing`: `draw_image` is listed twice in `tools`"
        );
    }

    #[test]
    fn a_tool_name_with_a_space_is_refused() {
        let dir = scratch("tools-bad-name");
        install(
            &dir,
            "drawing",
            "---\ndescription: 画图\ntools: [draw image]\n---\nbody\n",
        );

        assert_eq!(
            load_error(&dir, 4096),
            "skill `drawing`: tool `draw image` must match [a-z0-9_-]+"
        );
    }

    #[test]
    fn a_missing_directory_is_an_empty_catalog() {
        let dir = scratch("absent").join("never-created");
        let catalog = SkillCatalog::load(&dir, 4096).unwrap();

        assert!(catalog.is_empty());
        assert_eq!(catalog.catalog(), "");
    }

    #[test]
    fn a_directory_without_a_skill_file_is_skipped() {
        let dir = scratch("skip");
        fs::create_dir_all(dir.join("notes")).unwrap();
        fs::write(dir.join("notes").join("README.md"), "hello").unwrap();
        install(&dir, "drawing", DRAWING);

        let catalog = SkillCatalog::load(&dir, 4096).unwrap();

        assert_eq!(catalog.names(), vec!["drawing"]);
    }

    #[test]
    fn the_name_falls_back_to_the_directory() {
        let dir = scratch("fallback");
        install(&dir, "drawing", "---\ndescription: 画图\n---\nbody\n");

        let catalog = SkillCatalog::load(&dir, 4096).unwrap();

        assert!(catalog.get("drawing").is_some());
    }

    #[test]
    fn a_missing_description_is_named() {
        let dir = scratch("no-desc");
        install(&dir, "drawing", "---\nname: drawing\n---\nbody\n");

        assert_eq!(
            load_error(&dir, 4096),
            "skill `drawing`: `description` is required in the front matter; it is the line the catalog shows"
        );
    }

    #[test]
    fn an_unknown_front_matter_key_is_refused() {
        let dir = scratch("unknown-key");
        install(
            &dir,
            "drawing",
            "---\nname: drawing\nwhen: 画画\ndescription: x\n---\nbody\n",
        );

        assert_eq!(
            load_error(&dir, 4096),
            "skill `drawing`: unknown front-matter key `when`; use `name`, `description` and `tools`"
        );
    }

    #[test]
    fn two_skills_cannot_share_a_name() {
        let dir = scratch("duplicate");
        install(
            &dir,
            "a",
            "---\nname: drawing\ndescription: one\n---\nbody\n",
        );
        install(
            &dir,
            "b",
            "---\nname: drawing\ndescription: two\n---\nbody\n",
        );

        assert_eq!(
            load_error(&dir, 4096),
            "`drawing` is used by both `a` and `b`; skill names must be unique"
        );
    }

    #[test]
    fn a_file_without_front_matter_is_refused() {
        let dir = scratch("no-front-matter");
        install(&dir, "drawing", "先挑 style。\n");

        assert_eq!(
            load_error(&dir, 4096),
            "skill `drawing`: SKILL.md must start with a `---` front-matter block"
        );
    }

    #[test]
    fn an_unclosed_front_matter_is_refused() {
        let dir = scratch("unclosed");
        install(&dir, "drawing", "---\nname: drawing\ndescription: 画图\n");

        assert_eq!(
            load_error(&dir, 4096),
            "skill `drawing`: the front matter is never closed with a `---` line"
        );
    }

    #[test]
    fn a_body_above_the_limit_is_refused() {
        let dir = scratch("too-big");
        install(&dir, "drawing", DRAWING);

        assert_eq!(
            load_error(&dir, 10),
            format!(
                "skill `drawing` is {} bytes; the limit is 10",
                DRAWING.len()
            )
        );
    }

    #[test]
    fn a_name_with_a_space_is_refused() {
        let dir = scratch("bad-name");
        install(
            &dir,
            "drawing",
            "---\nname: draw ing\ndescription: x\n---\nbody\n",
        );

        assert_eq!(
            load_error(&dir, 4096),
            "skill `drawing`: name `draw ing` must match [a-z0-9_-]+"
        );
    }

    #[test]
    fn an_empty_body_is_refused() {
        let dir = scratch("empty-body");
        install(
            &dir,
            "drawing",
            "---\nname: drawing\ndescription: 画图\n---\n\n  \n",
        );

        assert_eq!(
            load_error(&dir, 4096),
            "skill `drawing`: nothing follows the front matter"
        );
    }

    /// The skills this repository ships must parse: a broken front matter here
    /// would fail every boot, and the test names the file to fix.
    #[test]
    fn the_shipped_skills_parse() {
        let catalog = SkillCatalog::load(Path::new("skills"), 20_000).unwrap();

        assert!(!catalog.is_empty(), "no skills under ./skills");
        assert!(
            catalog.names().contains(&"drawing"),
            "{}",
            catalog.catalog()
        );

        let drawing = catalog.get("drawing").expect("the drawing skill is loaded");
        assert!(
            drawing.tools.iter().any(|tool| tool == "draw_image"),
            "the drawing skill must name the tools it is written against; it names {:?}",
            drawing.tools
        );
    }
}
