use anyhow::{Result, bail};
use serde::Deserialize;
use std::time::Duration;

const DEFAULT_MAX_ITERATIONS: usize = 100;
const DEFAULT_TURN_TIMEOUT_SECS: u64 = 600;
const DEFAULT_STREAM_IDLE_SECS: u64 = 90;
const DEFAULT_MAX_RETRIES: usize = 3;
const DEFAULT_RETRY_BACKOFF_MS: u64 = 500;

#[derive(Debug, Deserialize)]
pub struct EngineConfig {
    #[serde(default = "default_max_iterations")]
    pub max_iterations: usize,
    /// How long one turn may take before it is abandoned. A model that stops
    /// sending chunks never finishes a stream, so without this a single call
    /// can wedge a session forever.
    #[serde(default = "default_turn_timeout_secs")]
    pub turn_timeout_secs: u64,
    /// How long a model stream may stay silent before that step is abandoned.
    /// The upstream occasionally accepts a request and then sends nothing more.
    #[serde(default = "default_stream_idle_secs")]
    pub stream_idle_secs: u64,
    /// How many times one model call is retried after a transient access
    /// failure (a dropped connection, a 5xx, a stream that dies mid-answer).
    /// Zero disables retries; a rejected request (4xx, auth) is never retried.
    #[serde(default = "default_max_retries")]
    pub max_retries: usize,
    /// The first retry delay; each further retry doubles it, up to 10s.
    /// Retries happen inside the same turn and count against its timeout.
    #[serde(default = "default_retry_backoff_ms")]
    pub retry_backoff_ms: u64,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            max_iterations: DEFAULT_MAX_ITERATIONS,
            turn_timeout_secs: DEFAULT_TURN_TIMEOUT_SECS,
            stream_idle_secs: DEFAULT_STREAM_IDLE_SECS,
            max_retries: DEFAULT_MAX_RETRIES,
            retry_backoff_ms: DEFAULT_RETRY_BACKOFF_MS,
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

        if self.stream_idle_secs == 0 {
            bail!("engine.stream_idle_secs must be greater than zero");
        }

        Ok(())
    }

    pub fn turn_timeout(&self) -> Duration {
        Duration::from_secs(self.turn_timeout_secs)
    }

    pub fn stream_idle(&self) -> Duration {
        Duration::from_secs(self.stream_idle_secs)
    }

    pub fn retry_backoff(&self) -> Duration {
        Duration::from_millis(self.retry_backoff_ms)
    }
}

fn default_max_iterations() -> usize {
    DEFAULT_MAX_ITERATIONS
}

fn default_turn_timeout_secs() -> u64 {
    DEFAULT_TURN_TIMEOUT_SECS
}

fn default_stream_idle_secs() -> u64 {
    DEFAULT_STREAM_IDLE_SECS
}

fn default_max_retries() -> usize {
    DEFAULT_MAX_RETRIES
}

fn default_retry_backoff_ms() -> u64 {
    DEFAULT_RETRY_BACKOFF_MS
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
    fn default_drops_a_quiet_stream_after_ninety_seconds() {
        assert_eq!(
            EngineConfig::default().stream_idle(),
            Duration::from_secs(90)
        );
    }

    #[test]
    fn a_zero_stream_idle_is_rejected() {
        let config = EngineConfig {
            stream_idle_secs: 0,
            ..EngineConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "engine.stream_idle_secs must be greater than zero"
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
    fn default_retries_a_failed_call_three_times() {
        assert_eq!(EngineConfig::default().max_retries, 3);
    }

    #[test]
    fn default_waits_half_a_second_before_the_first_retry() {
        assert_eq!(
            EngineConfig::default().retry_backoff(),
            Duration::from_millis(500)
        );
    }

    #[test]
    fn zero_retries_is_accepted() {
        assert!(
            EngineConfig {
                max_retries: 0,
                ..EngineConfig::default()
            }
            .validate()
            .is_ok()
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
