//! `[web]`: the model's web tools (`web_search` / `web_fetch`).
//!
//! Both are served on a side channel: the main turn declares ordinary function
//! tools, and a call turns into one extra request to a provider. Which provider
//! answers is `[web].order`: the first one that is enabled and still has credits.
//!
//! - `tavily` has both search and fetch on one API with a monthly free credit
//!   budget, so it comes first by default.
//! - `deepseek` searches on DeepSeek's servers (billed as tokens only) and
//!   fetches through `/v1/tools/fetch` (billed per request).

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

/// The provider names `[web].order` may use.
pub const PROVIDERS: [&str; 2] = ["tavily", "deepseek"];

/// Off by default, like every section that costs money or opens a socket.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct WebConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Whether to register `web_search` at all.
    #[serde(default = "default_true")]
    pub search: bool,
    /// Whether to register `web_fetch` at all.
    #[serde(default = "default_true")]
    pub fetch: bool,
    /// The providers to try, in order.
    #[serde(default = "default_order")]
    pub order: Vec<String>,
    /// Deadline for one search or fetch.
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
    /// How many sources ride in one `web_search` result.
    #[serde(default = "default_max_sources")]
    pub max_sources: usize,
    /// Character cap for one fetched page's inline text; the rest spills to disk.
    #[serde(default = "default_max_chars")]
    pub max_chars: usize,
    /// How long a provider that ran out of credits is skipped for.
    #[serde(default = "default_cooldown_secs")]
    pub cooldown_secs: u64,
    #[serde(default)]
    pub tavily: TavilyConfig,
    #[serde(default)]
    pub deepseek: DeepseekConfig,
}

impl Default for WebConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            search: default_true(),
            fetch: default_true(),
            order: default_order(),
            timeout_secs: default_timeout_secs(),
            max_sources: default_max_sources(),
            max_chars: default_max_chars(),
            cooldown_secs: default_cooldown_secs(),
            tavily: TavilyConfig::default(),
            deepseek: DeepseekConfig::default(),
        }
    }
}

/// `[web.tavily]`: a monthly credit budget covering both search and fetch.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TavilyConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// A literal secret or `<ENV_NAME>`, resolved by `Config::load`.
    #[serde(default = "default_tavily_api_key")]
    pub api_key: String,
    #[serde(default = "default_tavily_base_url")]
    pub base_url: String,
    /// `basic` (one credit) or `advanced` (two credits, longer snippets).
    #[serde(default = "default_search_depth")]
    pub search_depth: String,
    /// `basic` (one credit per five URLs) or `advanced` (two).
    #[serde(default = "default_extract_depth")]
    pub extract_depth: String,
    /// Whether the search should also return a written answer: `off`, `basic`
    /// or `advanced`.
    #[serde(default = "default_answer")]
    pub answer: String,
}

impl Default for TavilyConfig {
    fn default() -> Self {
        Self {
            enabled: default_true(),
            api_key: default_tavily_api_key(),
            base_url: default_tavily_base_url(),
            search_depth: default_search_depth(),
            extract_depth: default_extract_depth(),
            answer: default_answer(),
        }
    }
}

/// `[web.deepseek]`: search runs on DeepSeek's servers, fetch is billed per call.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct DeepseekConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// The model that runs the searches; must be a deepseek model.
    #[serde(default = "default_model")]
    pub model: String,
    #[serde(default = "default_deepseek_base_url")]
    pub base_url: String,
    /// A literal secret or `<ENV_NAME>`, resolved by `Config::load`.
    #[serde(default = "default_deepseek_api_key")]
    pub api_key: String,
}

impl Default for DeepseekConfig {
    fn default() -> Self {
        Self {
            enabled: default_true(),
            model: default_model(),
            base_url: default_deepseek_base_url(),
            api_key: default_deepseek_api_key(),
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_order() -> Vec<String> {
    PROVIDERS.iter().map(|name| (*name).to_owned()).collect()
}

fn default_timeout_secs() -> u64 {
    120
}

fn default_max_sources() -> usize {
    8
}

fn default_max_chars() -> usize {
    20_000
}

fn default_cooldown_secs() -> u64 {
    3_600
}

fn default_tavily_api_key() -> String {
    "<TAVILY_API_KEY>".to_owned()
}

fn default_tavily_base_url() -> String {
    "https://api.tavily.com".to_owned()
}

fn default_search_depth() -> String {
    "basic".to_owned()
}

fn default_extract_depth() -> String {
    "basic".to_owned()
}

fn default_answer() -> String {
    "basic".to_owned()
}

fn default_model() -> String {
    "deepseek-flash".to_owned()
}

fn default_deepseek_base_url() -> String {
    "https://api.deepseek.com".to_owned()
}

fn default_deepseek_api_key() -> String {
    "<DEEPSEEK_API_KEY>".to_owned()
}

impl WebConfig {
    /// Whether `provider` will be tried: it is enabled and still in the order.
    pub fn uses(&self, provider: &str) -> bool {
        let enabled = match provider {
            "tavily" => self.tavily.enabled,
            "deepseek" => self.deepseek.enabled,
            _ => false,
        };
        enabled && self.order.iter().any(|name| name == provider)
    }

    pub fn validate(&self) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if !self.search && !self.fetch {
            bail!("[web] must enable at least one of search and fetch");
        }
        if self.order.is_empty() {
            bail!("[web].order must name at least one provider");
        }
        for (index, name) in self.order.iter().enumerate() {
            if !PROVIDERS.contains(&name.as_str()) {
                bail!("[web].order names an unknown provider `{name}`");
            }
            if self.order[..index].contains(name) {
                bail!("[web].order names `{name}` twice");
            }
        }
        let usable = PROVIDERS.iter().any(|name| self.uses(name));
        if !usable {
            bail!("[web] has no enabled provider in [web].order");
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

        if self.uses("tavily") {
            self.tavily.validate()?;
        }
        if self.uses("deepseek") {
            self.deepseek.validate()?;
        }
        Ok(())
    }
}

impl TavilyConfig {
    fn validate(&self) -> Result<()> {
        if self.api_key.trim().is_empty() {
            bail!("[web.tavily].api_key must not be empty");
        }
        if !is_http(&self.base_url) {
            bail!(
                "[web.tavily].base_url must be an http(s) URL (got `{}`)",
                self.base_url
            );
        }
        if !matches!(
            self.search_depth.as_str(),
            "basic" | "advanced" | "fast" | "ultra-fast"
        ) {
            bail!(
                "[web.tavily].search_depth must be one of basic, advanced, fast, ultra-fast \
                 (got `{}`)",
                self.search_depth
            );
        }
        if !matches!(self.extract_depth.as_str(), "basic" | "advanced") {
            bail!(
                "[web.tavily].extract_depth must be one of basic, advanced (got `{}`)",
                self.extract_depth
            );
        }
        if !matches!(self.answer.as_str(), "off" | "basic" | "advanced") {
            bail!(
                "[web.tavily].answer must be one of off, basic, advanced (got `{}`)",
                self.answer
            );
        }
        Ok(())
    }
}

impl DeepseekConfig {
    fn validate(&self) -> Result<()> {
        if !self.model.starts_with("deepseek") {
            bail!(
                "[web.deepseek].model must be a deepseek model (got `{}`)",
                self.model
            );
        }
        if !is_http(&self.base_url) {
            bail!(
                "[web.deepseek].base_url must be an http(s) URL (got `{}`)",
                self.base_url
            );
        }
        if self.api_key.trim().is_empty() {
            bail!("[web.deepseek].api_key must not be empty");
        }
        Ok(())
    }
}

fn is_http(url: &str) -> bool {
    url.starts_with("http://") || url.starts_with("https://")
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
    fn defaults_are_off_and_put_tavily_before_deepseek() {
        let config = WebConfig::default();

        assert!(!config.enabled);
        assert!(config.search);
        assert!(config.fetch);
        assert_eq!(config.order, vec!["tavily", "deepseek"]);
        assert_eq!(config.cooldown_secs, 3_600);
        assert!(config.tavily.enabled);
        assert_eq!(config.tavily.answer, "basic");
        assert!(config.deepseek.enabled);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn a_minimal_section_fills_in_the_defaults() {
        let config: WebConfig = serde_json::from_str(r#"{"enabled": true}"#).expect("parse");

        assert!(config.enabled);
        assert_eq!(config.order, vec!["tavily", "deepseek"]);
        assert_eq!(config.tavily.api_key, "<TAVILY_API_KEY>");
        assert_eq!(config.tavily.base_url, "https://api.tavily.com");
        assert_eq!(config.deepseek.model, "deepseek-flash");
        assert_eq!(config.deepseek.api_key, "<DEEPSEEK_API_KEY>");
        assert_eq!(config.timeout_secs, 120);
        assert_eq!(config.max_sources, 8);
        assert_eq!(config.max_chars, 20_000);
    }

    #[test]
    fn the_order_decides_which_providers_are_used() {
        let config: WebConfig = serde_json::from_str(
            r#"{"enabled": true, "order": ["deepseek"], "tavily": {"enabled": false}}"#,
        )
        .expect("parse");

        assert!(config.uses("deepseek"));
        // Disabled, and left out of the order: not used either way.
        assert!(!config.uses("tavily"));
        assert!(config.validate().is_ok());
    }

    #[test]
    fn an_unknown_or_repeated_provider_is_rejected() {
        let unknown = WebConfig {
            order: vec!["tavily".to_owned(), "bing".to_owned()],
            ..enabled()
        };
        assert_eq!(
            unknown.validate().unwrap_err().to_string(),
            "[web].order names an unknown provider `bing`"
        );

        let repeated = WebConfig {
            order: vec!["tavily".to_owned(), "tavily".to_owned()],
            ..enabled()
        };
        assert_eq!(
            repeated.validate().unwrap_err().to_string(),
            "[web].order names `tavily` twice"
        );

        let empty = WebConfig {
            order: Vec::new(),
            ..enabled()
        };
        assert_eq!(
            empty.validate().unwrap_err().to_string(),
            "[web].order must name at least one provider"
        );
    }

    #[test]
    fn an_order_without_an_enabled_provider_is_rejected() {
        let config = WebConfig {
            order: vec!["tavily".to_owned()],
            tavily: TavilyConfig {
                enabled: false,
                ..TavilyConfig::default()
            },
            ..enabled()
        };

        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "[web] has no enabled provider in [web].order"
        );
    }

    #[test]
    fn a_provider_left_out_of_the_order_is_not_validated() {
        // A broken key on a provider nobody will call must not stop the start-up.
        let config = WebConfig {
            order: vec!["deepseek".to_owned()],
            tavily: TavilyConfig {
                api_key: String::new(),
                ..TavilyConfig::default()
            },
            ..enabled()
        };

        assert!(config.validate().is_ok());
    }

    #[test]
    fn a_non_deepseek_model_is_rejected() {
        let config = WebConfig {
            deepseek: DeepseekConfig {
                model: "gpt-4o".to_owned(),
                ..DeepseekConfig::default()
            },
            ..enabled()
        };

        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "[web.deepseek].model must be a deepseek model (got `gpt-4o`)"
        );
    }

    #[test]
    fn tavily_depths_and_the_answer_mode_are_checked() {
        let depth = WebConfig {
            tavily: TavilyConfig {
                search_depth: "deep".to_owned(),
                ..TavilyConfig::default()
            },
            ..enabled()
        };
        assert_eq!(
            depth.validate().unwrap_err().to_string(),
            "[web.tavily].search_depth must be one of basic, advanced, fast, ultra-fast (got \
             `deep`)"
        );

        let extract = WebConfig {
            tavily: TavilyConfig {
                extract_depth: "full".to_owned(),
                ..TavilyConfig::default()
            },
            ..enabled()
        };
        assert_eq!(
            extract.validate().unwrap_err().to_string(),
            "[web.tavily].extract_depth must be one of basic, advanced (got `full`)"
        );

        let answer = WebConfig {
            tavily: TavilyConfig {
                answer: "long".to_owned(),
                ..TavilyConfig::default()
            },
            ..enabled()
        };
        assert_eq!(
            answer.validate().unwrap_err().to_string(),
            "[web.tavily].answer must be one of off, basic, advanced (got `long`)"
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

        let neither = WebConfig {
            search: false,
            fetch: false,
            ..enabled()
        };
        assert_eq!(
            neither.validate().unwrap_err().to_string(),
            "[web] must enable at least one of search and fetch"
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
