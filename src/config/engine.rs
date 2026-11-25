use anyhow::{Result, bail};
use serde::Deserialize;
use std::time::Duration;

const DEFAULT_MAX_ITERATIONS: usize = 100;
const DEFAULT_TURN_TIMEOUT_SECS: u64 = 600;

#[derive(Debug, Deserialize)]
pub struct EngineConfig {
    #[serde(default = "default_max_iterations")]
    pub max_iterations: usize,
    /// How long one turn may take before it is abandoned. A model that stops
    /// sending chunks never finishes a stream, so without this a single call
    /// can wedge a session forever.
    #[serde(default = "default_turn_timeout_secs")]
    pub turn_timeout_secs: u64,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            max_iterations: DEFAULT_MAX_ITERATIONS,
            turn_timeout_secs: DEFAULT_TURN_TIMEOUT_SECS,
        }
    }
}

impl EngineConfig {
    pub fn validate(&self) -> Result<()> {
        if self.max_iterations == 0 {
            bail!("engine.max_iterations must be at least 1");
        }

        if self.turn_timeout_secs == 0 {
            bail!("engine.turn_timeout_secs must be greater than zero");
        }

        Ok(())
    }

    pub fn turn_timeout(&self) -> Duration {
        Duration::from_secs(self.turn_timeout_secs)
    }
}

fn default_max_iterations() -> usize {
    DEFAULT_MAX_ITERATIONS
}

fn default_turn_timeout_secs() -> u64 {
    DEFAULT_TURN_TIMEOUT_SECS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_caps_a_turn_at_a_hundred_iterations() {
        assert_eq!(EngineConfig::default().max_iterations, 100);
    }

    #[test]
    fn default_abandons_a_turn_after_ten_minutes() {
        assert_eq!(
            EngineConfig::default().turn_timeout(),
            Duration::from_secs(600)
        );
    }

    #[test]
    fn zero_iterations_is_rejected() {
        let config = EngineConfig {
            max_iterations: 0,
            ..EngineConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "engine.max_iterations must be at least 1"
        );
    }

    #[test]
    fn a_zero_timeout_is_rejected() {
        let config = EngineConfig {
            turn_timeout_secs: 0,
            ..EngineConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "engine.turn_timeout_secs must be greater than zero"
        );
    }

    #[test]
    fn one_iteration_is_accepted() {
        assert!(
            EngineConfig {
                max_iterations: 1,
                ..EngineConfig::default()
            }
            .validate()
            .is_ok()
        );
    }
}
