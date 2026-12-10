//! Character cards: a TOML front matter for facts, then exactly three
//! ordered sections for how the character thinks, talks, and sounds.
//!
//! A card without front matter is a legacy card: the whole file is used as
//! the personality block, so old cards keep working while new cards gain
//! addressable fields.

use std::{fs, path::Path};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

/// Exactly three, in this order: policy, voice, examples. The order is the
/// contract, not the heading text, so a card can name its sections freely.
const SECTION_COUNT: usize = 3;

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Meta {
    name: Option<String>,
    #[serde(default)]
    aliases: Vec<String>,
    #[serde(rename = "self")]
    self_description: Option<String>,
    creator: Option<String>,
    owner: Option<String>,
    #[serde(default)]
    boundaries: Vec<String>,
}

/// One parsed character card.
///
/// `rendered` is the block a prompt embeds: the structured card reassembled
/// with its facts, or the untouched file for a legacy card.
#[derive(Debug)]
pub struct Character {
    meta: Meta,
    /// `(heading, body)` in file order; empty for a legacy card.
    sections: Vec<(String, String)>,
    legacy: Option<String>,
    rendered: String,
}

impl Character {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("reading character card {}", path.display()))?;
        Self::parse(&raw, &path.display().to_string())
    }

    /// Parse card text. `source` names the card in error messages.
    pub fn parse(raw: &str, source: &str) -> Result<Self> {
        let mut lines = raw.lines().peekable();

        let opens_with_front_matter = loop {
            match lines.peek() {
                Some(line) if line.trim().is_empty() => {
                    lines.next();
                }
                Some(line) => break line.trim() == "+++",
                None => break false,
            }
        };

        if !opens_with_front_matter {
            let rendered = raw.trim().to_string();
            return Ok(Self {
                meta: Meta::default(),
                sections: Vec::new(),
                legacy: Some(rendered.clone()),
                rendered,
            });
        }

        lines.next(); // the opening `+++`

        let mut front = String::new();
        let mut closed = false;

        for line in lines.by_ref() {
            if line.trim() == "+++" {
                closed = true;
                break;
            }
            front.push_str(line);
            front.push('\n');
        }

        if !closed {
            bail!("character card {source}: front matter opened with `+++` but never closed");
        }

        let meta: Meta = toml::from_str(&front)
            .with_context(|| format!("character card {source}: parsing front matter"))?;

        let name = meta.name.as_deref().unwrap_or("").trim();
        if name.is_empty() {
            bail!("character card {source}: front matter needs a non-empty `name`");
        }

        let body: String = lines.collect::<Vec<_>>().join("\n");

        let mut sections: Vec<(String, String)> = Vec::new();
        let mut preamble = String::new();

        for line in body.lines() {
            if let Some(title) = line.strip_prefix("## ") {
                sections.push((title.trim().to_string(), String::new()));
                continue;
            }

            match sections.last_mut() {
                Some((_, content)) => {
                    content.push_str(line);
                    content.push('\n');
                }
                None if !line.trim().is_empty() => {
                    preamble.push_str(line);
                    preamble.push('\n');
                }
                None => {}
            }
        }

        if !preamble.trim().is_empty() {
            bail!(
                "character card {source}: text before the first `## ` section: {}",
                preamble.trim()
            );
        }

        if sections.len() != SECTION_COUNT {
            bail!(
                "character card {source}: expected exactly {SECTION_COUNT} sections (policy, voice, examples), found {}",
                sections.len()
            );
        }

        for (title, content) in &mut sections {
            *content = content.trim().to_string();
            if content.is_empty() {
                bail!("character card {source}: section `## {title}` is empty");
            }
        }

        let rendered = render(&meta, &sections);

        Ok(Self {
            meta,
            sections,
            legacy: None,
            rendered,
        })
    }

    pub fn is_structured(&self) -> bool {
        self.legacy.is_none()
    }

    pub fn rendered(&self) -> &str {
        &self.rendered
    }

    pub fn name(&self) -> &str {
        self.meta.name.as_deref().unwrap_or("")
    }

    pub fn aliases(&self) -> &[String] {
        &self.meta.aliases
    }

    pub fn self_description(&self) -> &str {
        self.meta.self_description.as_deref().unwrap_or("")
    }

    pub fn creator(&self) -> &str {
        self.meta.creator.as_deref().unwrap_or("")
    }

    pub fn owner(&self) -> &str {
        self.meta.owner.as_deref().unwrap_or("")
    }

    pub fn boundaries(&self) -> &[String] {
        &self.meta.boundaries
    }

    /// First section: how the character thinks and decides.
    pub fn policy(&self) -> &str {
        self.section(0)
    }

    /// Second section: how the character talks.
    pub fn voice(&self) -> &str {
        self.section(1)
    }

    /// Third section: few-shot lines.
    pub fn examples(&self) -> &str {
        self.section(2)
    }

    fn section(&self, index: usize) -> &str {
        self.sections
            .get(index)
            .map(|(_, body)| body.as_str())
            .unwrap_or("")
    }
}

fn render(meta: &Meta, sections: &[(String, String)]) -> String {
    let mut out = String::new();

    out.push_str(&format!(
        "你是{}。\n",
        meta.name.as_deref().unwrap_or("").trim()
    ));

    if let Some(description) = meta.self_description.as_deref().map(str::trim)
        && !description.is_empty()
    {
        out.push('\n');
        out.push_str(description);
        out.push('\n');
    }

    if !meta.boundaries.is_empty() {
        out.push_str("\n## 我的底线\n");
        for boundary in &meta.boundaries {
            out.push_str("- ");
            out.push_str(boundary.trim());
            out.push('\n');
        }
    }

    for (title, body) in sections {
        out.push_str(&format!("\n## {title}\n{body}\n"));
    }

    out.trim_end().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    const CARD: &str = r#"+++
name = "铃喵"
aliases = ["猫猫"]
self = "住在设备里的猫娘。"
owner = "me"
boundaries = ["不搞擦边", "不撒谎"]
+++

## 我怎么想
- 先看人，再看事。

## 我怎么说话
- 短，别客服腔。

## 语气参考
主人 在吗
我 在呢
"#;

    #[test]
    fn a_structured_card_splits_into_ordered_sections_and_facts() {
        let card = Character::parse(CARD, "test.md").unwrap();

        assert!(card.is_structured());
        assert_eq!(card.name(), "铃喵");
        assert_eq!(card.aliases(), ["猫猫"]);
        assert_eq!(card.self_description(), "住在设备里的猫娘。");
        assert_eq!(card.owner(), "me");
        assert_eq!(card.boundaries(), ["不搞擦边", "不撒谎"]);
        assert_eq!(card.policy(), "- 先看人，再看事。");
        assert_eq!(card.voice(), "- 短，别客服腔。");
        assert_eq!(card.examples(), "主人 在吗\n我 在呢");
    }

    #[test]
    fn rendering_reassembles_facts_and_sections_in_order() {
        let card = Character::parse(CARD, "test.md").unwrap();

        assert_eq!(
            card.rendered(),
            concat!(
                "你是铃喵。\n",
                "\n住在设备里的猫娘。\n",
                "\n## 我的底线\n- 不搞擦边\n- 不撒谎\n",
                "\n## 我怎么想\n- 先看人，再看事。\n",
                "\n## 我怎么说话\n- 短，别客服腔。\n",
                "\n## 语气参考\n主人 在吗\n我 在呢",
            )
        );
    }

    #[test]
    fn a_card_without_front_matter_is_kept_whole() {
        let card =
            Character::parse("你叫 weftic。\n\n## 说话风格\n- 直接。", "default.md").unwrap();

        assert!(!card.is_structured());
        assert_eq!(card.name(), "");
        assert_eq!(card.policy(), "");
        assert_eq!(card.rendered(), "你叫 weftic。\n\n## 说话风格\n- 直接。");
    }

    #[test]
    fn an_unclosed_front_matter_is_rejected() {
        let error = Character::parse("+++\nname = \"铃喵\"\n", "test.md").unwrap_err();

        assert_eq!(
            error.to_string(),
            "character card test.md: front matter opened with `+++` but never closed"
        );
    }

    #[test]
    fn an_unknown_front_matter_field_is_rejected() {
        let error = Character::parse(
            "+++\nname = \"铃喵\"\nnickname = \"猫\"\n+++\n\n## a\n- x\n\n## b\n- y\n\n## c\n- z\n",
            "test.md",
        )
        .unwrap_err();

        // Anyhow keeps the context and the TOML cause separate; `{:#}` walks the chain.
        let message = format!("{error:#}");
        assert!(
            message.starts_with("character card test.md: parsing front matter"),
            "{message}"
        );
        assert!(message.contains("unknown field `nickname`"), "{message}");
    }

    #[test]
    fn a_missing_name_is_rejected() {
        let error = Character::parse(
            "+++\nowner = \"me\"\n+++\n\n## a\n- x\n\n## b\n- y\n\n## c\n- z\n",
            "test.md",
        )
        .unwrap_err();

        assert_eq!(
            error.to_string(),
            "character card test.md: front matter needs a non-empty `name`"
        );
    }

    #[test]
    fn sections_are_taken_by_order_not_by_title() {
        let card = Character::parse(
            "+++\nname = \"铃喵\"\n+++\n\n## 一\n- a\n\n## 二\n- b\n\n## 三\n- c\n",
            "test.md",
        )
        .unwrap();

        assert_eq!(card.policy(), "- a");
        assert_eq!(card.voice(), "- b");
        assert_eq!(card.examples(), "- c");
    }

    #[test]
    fn the_wrong_number_of_sections_is_rejected() {
        let error = Character::parse(
            "+++\nname = \"铃喵\"\n+++\n\n## 一\n- a\n\n## 二\n- b\n",
            "test.md",
        )
        .unwrap_err();

        assert_eq!(
            error.to_string(),
            "character card test.md: expected exactly 3 sections (policy, voice, examples), found 2"
        );
    }

    #[test]
    fn text_before_the_first_section_is_rejected() {
        let error = Character::parse(
            "+++\nname = \"铃喵\"\n+++\n\n一段没标题的话\n\n## 一\n- a\n\n## 二\n- b\n\n## 三\n- c\n",
            "test.md",
        )
        .unwrap_err();

        assert_eq!(
            error.to_string(),
            "character card test.md: text before the first `## ` section: 一段没标题的话"
        );
    }

    #[test]
    fn an_empty_section_is_rejected() {
        let error = Character::parse(
            "+++\nname = \"铃喵\"\n+++\n\n## 一\n\n## 二\n- b\n\n## 三\n- c\n",
            "test.md",
        )
        .unwrap_err();

        assert_eq!(
            error.to_string(),
            "character card test.md: section `## 一` is empty"
        );
    }
}
