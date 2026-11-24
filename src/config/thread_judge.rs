//! The topic judge: one model call decides which live topic, if any, a
//! message no structural rule claimed belongs to.
//!
//! Structural answers (a reply chain into a topic, or the only live topic of
//! the person who is talking) never reach this layer — it is the fallback for
//! a message that names the bot while several topics are live.

use anyhow::{Result, bail};
use serde::Deserialize;

fn default_enabled() -> bool {
    true
}

fn default_timeout_ms() -> u64 {
    4_000
}

fn default_min_confidence() -> f64 {
    0.6
}

fn default_cooldown_secs() -> u64 {
    30
}

fn default_max_per_10min() -> usize {
    20
}

#[derive(Debug, Clone, Deserialize)]
pub struct ThreadJudgeConfig {
    /// Off means an unowned message always goes to the router.
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// Hard deadline for the judge call; a timeout means "no topic".
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// A choice below this confidence is discarded.
    #[serde(default = "default_min_confidence")]
    pub min_confidence: f64,
    /// One judge call per (chat, sender) in this window.
    #[serde(default = "default_cooldown_secs")]
    pub cooldown_secs: u64,
    /// Hard cap on judge calls per chat in any ten-minute window.
    #[serde(default = "default_max_per_10min")]
    pub max_per_10min: usize,
}

impl Default for ThreadJudgeConfig {
    fn default() -> Self {
        Self {
            enabled: default_enabled(),
            timeout_ms: default_timeout_ms(),
            min_confidence: default_min_confidence(),
            cooldown_secs: default_cooldown_secs(),
            max_per_10min: default_max_per_10min(),
        }
    }
}

impl ThreadJudgeConfig {
    pub fn validate(&self) -> Result<()> {
        if !(500..=30_000).contains(&self.timeout_ms) {
            bail!(
                "thread_judge.timeout_ms must be between 500 and 30000, got {}",
                self.timeout_ms
            );
        }
        if !(0.0..=1.0).contains(&self.min_confidence) {
            bail!(
                "thread_judge.min_confidence must be between 0 and 1, got {}",
                self.min_confidence
            );
        }
        if self.max_per_10min == 0 {
            bail!("thread_judge.max_per_10min must be at least 1");
        }
        if self.cooldown_secs > 3_600 {
            bail!(
                "thread_judge.cooldown_secs must be between 0 and 3600, got {}",
                self.cooldown_secs
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_validate() {
        assert!(ThreadJudgeConfig::default().validate().is_ok());
    }

    #[test]
    fn a_zero_budget_is_rejected() {
        let config = ThreadJudgeConfig {
            max_per_10min: 0,
            ..Default::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "thread_judge.max_per_10min must be at least 1"
        );
    }
}
