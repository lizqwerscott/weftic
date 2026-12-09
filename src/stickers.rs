//! The sticker taxonomy: a closed vocabulary of emotion buckets.
//!
//! A bucket is the only thing the model may pick when it sends a sticker; it
//! never names a file, so the prompt stays constant no matter how large the
//! library grows. `stickers/emotions.toml` ships with the repository because the
//! bucket list is part of the program, not a user setting.
//!
//! Tagging uses the same vocabulary in two cheaper stages before a model is
//! ever called: Telegram's `sticker.emoji` is an official label that maps
//! straight onto a bucket, and a platform name (QQ's face text, a manual tag)
//! can be matched against the aliases.

pub mod import;
pub mod tag;

use std::sync::OnceLock;

use anyhow::{Result, bail};
use serde::Deserialize;

const TAXONOMY: &str = include_str!("../stickers/emotions.toml");

/// One emotion bucket: the representative emoji the prompt shows, plus the
/// names that fold into it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Emotion {
    pub id: String,
    pub emoji: String,
    /// Further emoji the platform may label a sticker with. Telegram stamps
    /// every sticker with one; without this list a bucket would only catch its
    /// single representative and the rest would queue for a model call.
    #[serde(default)]
    pub emojis: Vec<String>,
    pub name: String,
    #[serde(default)]
    pub aliases: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct File {
    #[serde(default)]
    emotion: Vec<Emotion>,
}

/// The whole vocabulary, in the file's order (which is the prompt's order).
#[derive(Debug)]
pub struct Taxonomy {
    emotions: Vec<Emotion>,
}

impl Taxonomy {
    /// The taxonomy compiled into the binary.
    pub fn embedded() -> &'static Taxonomy {
        static TAXONOMY_ONCE: OnceLock<Taxonomy> = OnceLock::new();
        TAXONOMY_ONCE.get_or_init(|| {
            Taxonomy::parse(TAXONOMY).expect("stickers/emotions.toml must be a valid taxonomy")
        })
    }

    pub fn parse(text: &str) -> Result<Taxonomy> {
        let file: File = toml::from_str(text)?;
        if file.emotion.is_empty() {
            bail!("the taxonomy has no [[emotion]] entries");
        }

        let mut ids: Vec<&str> = Vec::new();
        let mut emojis: Vec<&str> = Vec::new();
        let mut seen: Vec<String> = Vec::new();
        for emotion in &file.emotion {
            if emotion.id.trim().is_empty() {
                bail!("an emotion has an empty id");
            }
            if !emotion
                .id
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
            {
                bail!(
                    "emotion id `{}` must be lowercase ascii, digits, `_` or `-`",
                    emotion.id
                );
            }
            if ids.contains(&emotion.id.as_str()) {
                bail!("duplicate emotion id `{}`", emotion.id);
            }
            ids.push(&emotion.id);

            if emotion.emoji.trim().is_empty() {
                bail!("emotion `{}` has no representative emoji", emotion.id);
            }
            let mut local_emojis: Vec<&str> = Vec::new();
            for emoji in std::iter::once(&emotion.emoji).chain(emotion.emojis.iter()) {
                let emoji = emoji.trim();
                if emoji.is_empty() {
                    bail!("emotion `{}` lists an empty emoji", emotion.id);
                }
                // A bucket may repeat its own representative in the list;
                // only a claim from *another* bucket is a bug.
                if local_emojis.contains(&emoji) {
                    continue;
                }
                local_emojis.push(emoji);
                if emojis.contains(&emoji) {
                    bail!(
                        "emoji `{emoji}` is claimed twice; every emoji must belong to one bucket"
                    );
                }
                emojis.push(emoji);
            }

            let mut names = vec![emotion.name.trim().to_lowercase()];
            names.extend(emotion.aliases.iter().map(|a| a.trim().to_lowercase()));
            let mut local: Vec<String> = Vec::new();
            for name in names {
                if name.is_empty() {
                    bail!("emotion `{}` has an empty alias", emotion.id);
                }
                // A bucket may list its own name again as an alias; that is
                // harmless. Only a claim from *another* bucket is a bug.
                if local.contains(&name) {
                    continue;
                }
                local.push(name.clone());
                if seen.contains(&name) {
                    bail!("alias `{name}` is claimed twice; every alias must belong to one bucket");
                }
                seen.push(name);
            }
        }

        Ok(Taxonomy {
            emotions: file.emotion,
        })
    }

    pub fn all(&self) -> &[Emotion] {
        &self.emotions
    }

    pub fn get(&self, id: &str) -> Option<&Emotion> {
        self.emotions.iter().find(|emotion| emotion.id == id)
    }

    /// The bucket a platform emoji stands for, e.g. Telegram's `😅`.
    pub fn by_emoji(&self, emoji: &str) -> Option<&Emotion> {
        let emoji = emoji.trim();
        if emoji.is_empty() {
            return None;
        }
        self.emotions.iter().find(|emotion| {
            emotion.emoji == emoji || emotion.emojis.iter().any(|known| known.trim() == emoji)
        })
    }

    /// The bucket a name stands for: **the bucket's own name or one of its
    /// aliases**, matched case-insensitively after trimming. The name is also
    /// looked up as a bucket id so a caller may pass either.
    pub fn by_alias(&self, text: &str) -> Option<&Emotion> {
        let text = text.trim().to_lowercase();
        if text.is_empty() {
            return None;
        }
        self.emotions.iter().find(|emotion| {
            emotion.id == text
                || emotion.name.trim().to_lowercase() == text
                || emotion
                    .aliases
                    .iter()
                    .any(|alias| alias.trim().to_lowercase() == text)
        })
    }

    /// The free tags of a sticker folded into one bucket, if either names one.
    pub fn classify(&self, emoji: Option<&str>, label: Option<&str>) -> Option<&Emotion> {
        emoji
            .and_then(|emoji| self.by_emoji(emoji))
            .or_else(|| label.and_then(|label| self.by_alias(label)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_embedded_taxonomy_is_valid() {
        let taxonomy = Taxonomy::embedded();
        assert_eq!(taxonomy.all().len(), 20);
        assert!(taxonomy.get("speechless").is_some());
        assert!(taxonomy.get("nope").is_none());
    }

    #[test]
    fn a_duplicate_alias_is_rejected() {
        let text = r#"
[[emotion]]
id = "a"
emoji = "😅"
name = "无语"
aliases = ["流汗"]

[[emotion]]
id = "b"
emoji = "😂"
name = "笑死"
aliases = ["流汗"]
"#;
        let error = Taxonomy::parse(text).unwrap_err().to_string();
        assert_eq!(
            error,
            "alias `流汗` is claimed twice; every alias must belong to one bucket"
        );
    }

    #[test]
    fn a_duplicate_emoji_is_rejected() {
        let text = r#"
[[emotion]]
id = "a"
emoji = "😅"
name = "无语"

[[emotion]]
id = "b"
emoji = "😅"
name = "笑死"
"#;
        let error = Taxonomy::parse(text).unwrap_err().to_string();
        assert_eq!(
            error,
            "emoji `😅` is claimed twice; every emoji must belong to one bucket"
        );
    }

    #[test]
    fn an_empty_taxonomy_is_rejected() {
        let error = Taxonomy::parse("").unwrap_err().to_string();
        assert_eq!(error, "the taxonomy has no [[emotion]] entries");
    }

    #[test]
    fn an_emoji_and_a_name_fold_into_their_bucket() {
        let taxonomy = Taxonomy::embedded();
        assert_eq!(
            taxonomy.by_emoji("😅").map(|e| e.id.as_str()),
            Some("speechless")
        );
        assert_eq!(
            taxonomy.by_alias("无奈").map(|e| e.id.as_str()),
            Some("speechless")
        );
        assert_eq!(
            taxonomy.by_alias("呲牙").map(|e| e.id.as_str()),
            Some("laugh")
        );
        assert_eq!(
            taxonomy.by_alias("无语").map(|e| e.id.as_str()),
            Some("speechless")
        );
        assert_eq!(
            taxonomy.by_alias("Speechless").map(|e| e.id.as_str()),
            Some("speechless")
        );
        assert_eq!(taxonomy.by_alias("").map(|e| e.id.as_str()), None);
        // A bucket catches the whole family the platform may stamp on a
        // sticker, not just its representative.
        assert_eq!(
            taxonomy.by_emoji("🤣").map(|e| e.id.as_str()),
            Some("laugh")
        );
        assert_eq!(taxonomy.by_emoji("🙈").map(|e| e.id.as_str()), Some("shy"));
        assert_eq!(taxonomy.by_emoji("🍋").map(|e| e.id.as_str()), None);
    }

    #[test]
    fn the_emoji_wins_over_the_label() {
        let taxonomy = Taxonomy::embedded();
        assert_eq!(
            taxonomy
                .classify(Some("😂"), Some("无奈"))
                .map(|e| e.id.as_str()),
            Some("laugh")
        );
        assert_eq!(
            taxonomy.classify(None, Some("无奈")).map(|e| e.id.as_str()),
            Some("speechless")
        );
        assert_eq!(
            taxonomy
                .classify(Some("🍋"), Some("没这个词"))
                .map(|e| e.id.as_str()),
            None
        );
    }
}
