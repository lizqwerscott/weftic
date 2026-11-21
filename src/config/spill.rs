//! `[spill]`: keep long tool output on disk (see docs/spill.md).

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SpillConfig {
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// Sub-directory for raw streams; empty means the same directory as text.
    #[serde(default = "default_stream_dir")]
    pub stream_dir: String,
    /// Delete spilled files older than this on startup-ish lazy prune; 0 disables.
    #[serde(default = "default_cleanup_days")]
    pub cleanup_days: u64,
}

fn default_enabled() -> bool {
    true
}

fn default_stream_dir() -> String {
    "stream".to_owned()
}

fn default_cleanup_days() -> u64 {
    7
}

impl Default for SpillConfig {
    fn default() -> Self {
        Self {
            enabled: default_enabled(),
            stream_dir: default_stream_dir(),
            cleanup_days: default_cleanup_days(),
        }
    }
}

impl SpillConfig {
    pub fn settings(&self) -> crate::spill::SpillSettings {
        crate::spill::SpillSettings {
            enabled: self.enabled,
            cleanup_days: self.cleanup_days,
            stream_dir: self.stream_dir.clone(),
        }
    }
}
