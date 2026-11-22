//! `[web]`: the model's web tools (`web_search` / `web_fetch`).
//!
//! Both are served on a side channel: the main turn declares ordinary function
//! tools, and a call turns into one extra request to DeepSeek (a Chat
//! Completions call that declares the server-side `deepseek_web_search` tool,
//! or the `/v1/tools/fetch` endpoint). Searching runs on DeepSeek's servers and
//! is billed as tokens only; fetching is billed per request.

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

/// Off by default, like every section that costs money or opens a socket.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct WebConfig {
    #[serde(default)]
    pub enabled: bool,
    /// The model that runs the searches; must be a deepseek model.
    #[serde(default = "default_model")]
    pub model: String,
    #[serde(default = "default_base_url")]
    pub base_url: String,
    /// A literal secret or `<ENV_NAME>`, resolved by `Config::load`.
    #[serde(default = "default_api_key")]
    pub api_key: String,
    /// Deadline for one search or fetch.
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
    /// How many sources ride in one `web_search` result.
    #[serde(default = "default_max_sources")]
    pub max_sources: usize,
    /// Whether to register `web_fetch` at all.
    #[serde(default = "default_fetch")]
    pub fetch: bool,
    /// Character cap for one fetched page's inline text; the rest spills to disk.
    #[serde(default = "default_max_chars")]
    pub max_chars: usize,
}

fn default_model() -> String {
    "deepseek-flash".to_owned()
}

fn default_base_url() -> String {
    "https://api.deepseek.com".to_owned()
}

fn default_api_key() -> String {
    "<DEEPSEEK_API_KEY>".to_owned()
}

fn default_timeout_secs() -> u64 {
    120
}

fn default_max_sources() -> usize {
    8
}

fn default_fetch() -> bool {
    true
}

fn default_max_chars() -> usize {
    20_000
}

impl Default for WebConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            model: default_model(),
            base_url: default_base_url(),
            api_key: default_api_key(),
            timeout_secs: default_timeout_secs(),
            max_sources: default_max_sources(),
            fetch: default_fetch(),
            max_chars: default_max_chars(),
        }
    }
}

impl WebConfig {
    pub fn validate(&self) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if !self.model.starts_with("deepseek") {
            bail!(
                "[web].model must be a deepseek model (got `{}`)",
                self.model
            );
        }
        if !(self.base_url.starts_with("http://") || self.base_url.starts_with("https://")) {
            bail!(
                "[web].base_url must be an http(s) URL (got `{}`)",
                self.base_url
            );
        }
        if self.api_key.trim().is_empty() {
            bail!("[web].api_key must not be empty");
        }
        if self.timeout_secs == 0 {
            bail!("[web].timeout_secs must be at least 1");
        }
        if !(1..=20).contains(&self.max_sources) {
            bail!(
                "[web].max_sources must be between 1 and 20 (got {})",
                self.max_sources
            );
        }
        if self.max_chars < 1000 {
            bail!(
                "[web].max_chars must be at least 1000 (got {})",
                self.max_chars
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enabled() -> WebConfig {
        WebConfig {
            enabled: true,
            ..WebConfig::default()
        }
    }

    #[test]
    fn defaults_are_off_with_the_deepseek_flash_model() {
        let config = WebConfig::default();

        assert!(!config.enabled);
        assert_eq!(config.model, "deepseek-flash");
        assert_eq!(config.base_url, "https://api.deepseek.com");
        assert!(config.validate().is_ok());
    }

    #[test]
    fn a_minimal_section_fills_in_the_defaults() {
        let config: WebConfig = serde_json::from_str(r#"{"enabled": true}"#).expect("parse");

        assert!(config.enabled);
        assert_eq!(config.model, "deepseek-flash");
        assert_eq!(config.api_key, "<DEEPSEEK_API_KEY>");
        assert_eq!(config.timeout_secs, 120);
        assert_eq!(config.max_sources, 8);
        assert!(config.fetch);
        assert_eq!(config.max_chars, 20_000);
    }

    #[test]
    fn a_non_deepseek_model_is_rejected() {
        let config = WebConfig {
            model: "gpt-4o".to_owned(),
            ..enabled()
        };

        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "[web].model must be a deepseek model (got `gpt-4o`)"
        );
    }

    #[test]
    fn source_and_size_bounds_are_enforced() {
        let sources = WebConfig {
            max_sources: 0,
            ..enabled()
        };
        assert_eq!(
            sources.validate().unwrap_err().to_string(),
            "[web].max_sources must be between 1 and 20 (got 0)"
        );

        let chars = WebConfig {
            max_chars: 999,
            ..enabled()
        };
        assert_eq!(
            chars.validate().unwrap_err().to_string(),
            "[web].max_chars must be at least 1000 (got 999)"
        );
    }

    #[test]
    fn a_disabled_section_skips_validation() {
        let config = WebConfig {
            max_chars: 0,
            ..WebConfig::default()
        };

        assert!(config.validate().is_ok());
    }
}
