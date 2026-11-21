use std::path::PathBuf;

use anyhow::{Result, bail};
use serde::Deserialize;

/// The read-only observability HTTP API the webui consumes.
///
/// Off by default: the gateway never opens a listening socket unless asked.
/// When on, a token is mandatory — the API exposes every thread's history.
#[derive(Debug, Clone, Deserialize)]
pub struct WebuiConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_bind")]
    pub bind: String,
    /// A literal secret or `<ENV_NAME>`, resolved by `Config::load`.
    #[serde(default)]
    pub token: Option<String>,
    /// The built webui (a directory with `index.html` and `assets/`).
    /// When set, the same server answers the SPA and the API.
    #[serde(default)]
    pub assets: Option<PathBuf>,
}

fn default_bind() -> String {
    "127.0.0.1:8788".to_string()
}

impl Default for WebuiConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind: default_bind(),
            token: None,
            assets: None,
        }
    }
}

impl WebuiConfig {
    pub fn validate(&self) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if self
            .token
            .as_deref()
            .map(str::trim)
            .unwrap_or_default()
            .is_empty()
        {
            bail!("webui.enabled requires webui.token (a secret or <ENV_NAME>)");
        }
        if self.bind.trim().is_empty() {
            bail!("webui.bind must not be empty");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_needs_no_token() {
        let config = WebuiConfig::default();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn enabled_requires_a_token() {
        let config = WebuiConfig {
            enabled: true,
            ..WebuiConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "webui.enabled requires webui.token (a secret or <ENV_NAME>)"
        );
    }

    #[test]
    fn blank_token_counts_as_missing() {
        let config = WebuiConfig {
            enabled: true,
            token: Some("   ".to_string()),
            ..WebuiConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "webui.enabled requires webui.token (a secret or <ENV_NAME>)"
        );
    }
}
