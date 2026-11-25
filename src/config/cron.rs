use anyhow::{Result, bail};
use serde::Deserialize;

/// The host ticker that fires scheduled jobs.
///
/// Off means no timer runs at all: jobs already stored stay stored and simply
/// never fire, so turning it back on resumes them where they left off.
#[derive(Debug, Clone, Deserialize)]
pub struct CronConfig {
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// How often the ticker looks for due jobs. Cron has minute resolution, so
    /// anything below fifteen seconds only burns queries.
    #[serde(default = "default_tick_secs")]
    pub tick_secs: u64,
    /// How long one scheduled command may run before it is killed. The router
    /// is waiting for the result, and a wedged command would hold a slot.
    #[serde(default = "default_shell_timeout_secs")]
    pub shell_timeout_secs: u64,
    /// How much of a command's output travels to the router, in characters.
    #[serde(default = "default_output_limit")]
    pub output_limit: usize,
    /// Consecutive host failures after which a job is disabled and the router
    /// told. A command that exits non-zero is a result, not a failure.
    #[serde(default = "default_max_failures")]
    pub max_failures: i64,
    /// How many scheduled commands may run at the same time. Further commands
    /// wait for a slot instead of being skipped.
    #[serde(default = "default_max_concurrent_shells")]
    pub max_concurrent_shells: usize,
}

fn default_enabled() -> bool {
    true
}

fn default_tick_secs() -> u64 {
    30
}

fn default_shell_timeout_secs() -> u64 {
    60
}

fn default_output_limit() -> usize {
    4096
}

fn default_max_failures() -> i64 {
    3
}

fn default_max_concurrent_shells() -> usize {
    2
}

impl Default for CronConfig {
    fn default() -> Self {
        Self {
            enabled: default_enabled(),
            tick_secs: default_tick_secs(),
            shell_timeout_secs: default_shell_timeout_secs(),
            output_limit: default_output_limit(),
            max_failures: default_max_failures(),
            max_concurrent_shells: default_max_concurrent_shells(),
        }
    }
}

impl CronConfig {
    pub fn validate(&self) -> Result<()> {
        if self.tick_secs == 0 {
            bail!("cron.tick_secs must be greater than zero");
        }
        if self.shell_timeout_secs == 0 {
            bail!("cron.shell_timeout_secs must be greater than zero");
        }
        if self.output_limit == 0 {
            bail!("cron.output_limit must be greater than zero");
        }
        if self.max_failures <= 0 {
            bail!("cron.max_failures must be greater than zero");
        }
        if self.max_concurrent_shells == 0 {
            bail!("cron.max_concurrent_shells must be greater than zero");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::CronConfig;

    #[test]
    fn the_defaults_are_the_documented_ones() {
        let config = CronConfig::default();
        assert!(config.enabled);
        assert_eq!(config.tick_secs, 30);
        assert_eq!(config.shell_timeout_secs, 60);
        assert_eq!(config.output_limit, 4096);
        assert_eq!(config.max_failures, 3);
        assert_eq!(config.max_concurrent_shells, 2);
    }

    #[test]
    fn a_zero_tick_is_refused() {
        let config = CronConfig {
            tick_secs: 0,
            ..CronConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "cron.tick_secs must be greater than zero"
        );
    }

    #[test]
    fn a_zero_shell_slot_is_refused() {
        let config = CronConfig {
            max_concurrent_shells: 0,
            ..CronConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "cron.max_concurrent_shells must be greater than zero"
        );
    }
}
