//! The `[skills]` section: a directory of markdown documents the model reads
//! on demand. The prompt lists them; the `skill` tool returns one.

use std::path::PathBuf;

use anyhow::{Result, bail};
use serde::Deserialize;

/// Boilerplate a skill may carry before it is too big to be worth a tool call.
pub const DEFAULT_MAX_BYTES: usize = 20_000;

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct SkillsConfig {
    /// Off means neither the prompt section nor the `skill` tool exists.
    pub enabled: bool,
    /// Where `*/SKILL.md` live, relative to the working directory (the repo
    /// root). A missing directory is an empty catalog, not an error.
    pub dir: PathBuf,
    /// Per-skill cap on the file size, in bytes.
    pub max_bytes: usize,
}

impl Default for SkillsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            dir: PathBuf::from("./skills"),
            max_bytes: DEFAULT_MAX_BYTES,
        }
    }
}

impl SkillsConfig {
    pub fn validate(&self) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }

        if self.dir.as_os_str().is_empty() {
            bail!("skills.dir is empty; point it at the directory holding the skills");
        }

        if self.max_bytes == 0 {
            bail!("skills.max_bytes must be at least 1");
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> SkillsConfig {
        toml::from_str(text).unwrap()
    }

    #[test]
    fn the_defaults_look_in_the_repo_skills_directory() {
        let config = SkillsConfig::default();

        assert!(config.enabled);
        assert_eq!(config.dir, PathBuf::from("./skills"));
        assert_eq!(config.max_bytes, DEFAULT_MAX_BYTES);
    }

    #[test]
    fn an_empty_directory_is_refused() {
        let config = parse("enabled = true\ndir = \"\"\n");

        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "skills.dir is empty; point it at the directory holding the skills"
        );
    }

    #[test]
    fn a_zero_limit_is_refused() {
        let config = parse("max_bytes = 0\n");

        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "skills.max_bytes must be at least 1"
        );
    }

    #[test]
    fn turning_it_off_skips_the_checks() {
        let config = parse("enabled = false\ndir = \"\"\nmax_bytes = 0\n");

        assert!(config.validate().is_ok());
    }
}
