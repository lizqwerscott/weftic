use anyhow::{Result, bail};
use serde::Deserialize;

/// The router layer (v4): one global router session that is the only voice.
/// Disabled by default; when off the gateway behaves exactly as before.
#[derive(Debug, Clone, Deserialize)]
pub struct SuperAgentConfig {
    #[serde(default)]
    pub enabled: bool,
    /// How long the router waits for more events before flushing a batch.
    #[serde(default = "default_batch_window_ms")]
    pub batch_window_ms: u64,
    /// Upper bound on one batch; a burst larger than this becomes several turns.
    #[serde(default = "default_max_batch")]
    pub max_batch: usize,
    /// Prompt template name under prompts/.
    #[serde(default = "default_template")]
    pub template: String,
}

fn default_batch_window_ms() -> u64 {
    800
}

fn default_max_batch() -> usize {
    20
}

fn default_template() -> String {
    "router".to_string()
}

impl Default for SuperAgentConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            batch_window_ms: default_batch_window_ms(),
            max_batch: default_max_batch(),
            template: default_template(),
        }
    }
}

impl SuperAgentConfig {
    pub fn validate(&self) -> Result<()> {
        if self.batch_window_ms == 0 {
            bail!("super_agent.batch_window_ms must be greater than zero");
        }
        if self.max_batch == 0 {
            bail!("super_agent.max_batch must be greater than zero");
        }
        Ok(())
    }
}
