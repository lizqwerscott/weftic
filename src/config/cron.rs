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
    /// While a run is still going, the ticker wakes at least this often so a
    /// wedged run is noticed instead of waited on forever.
    #[serde(default = "default_recheck_secs")]
    pub recheck_secs: u64,
    /// A run that has been going this long is logged as stalled. It is not
    /// killed here: a stuck command is what `shell_timeout_secs` is for.
    #[serde(default = "default_stalled_after_secs")]
    pub stalled_after_secs: u64,
    /// Jobs scheduled on the hour ("0 * * * *", "0 9 * * *") are spread over
    /// this many seconds, deterministically per job, so several of them do not
    /// all start in the same second. Zero fires them exactly on time.
    #[serde(default = "default_top_of_hour_stagger_secs")]
    pub top_of_hour_stagger_secs: u64,
    /// After a restart, how many already-due jobs fire straight away. The rest
    /// are spread out below, so a long outage does not fire everything at once.
    #[serde(default = "default_catchup_limit")]
    pub catchup_limit: usize,
    /// Gap between the extra catch-up firings, in milliseconds.
    #[serde(default = "default_catchup_stagger_ms")]
    pub catchup_stagger_ms: u64,
    /// Extra delay before a missed `task` job (one that starts a worker) is
    /// caught up: a worker costs far more than a reminder.
    #[serde(default = "default_catchup_agent_delay_secs")]
    pub catchup_agent_delay_secs: u64,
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

fn default_recheck_secs() -> u64 {
    60
}

fn default_stalled_after_secs() -> u64 {
    300
}

fn default_top_of_hour_stagger_secs() -> u64 {
    300
}

fn default_catchup_limit() -> usize {
    5
}

fn default_catchup_stagger_ms() -> u64 {
    5_000
}

fn default_catchup_agent_delay_secs() -> u64 {
    120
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
            recheck_secs: default_recheck_secs(),
            stalled_after_secs: default_stalled_after_secs(),
            top_of_hour_stagger_secs: default_top_of_hour_stagger_secs(),
            catchup_limit: default_catchup_limit(),
            catchup_stagger_ms: default_catchup_stagger_ms(),
            catchup_agent_delay_secs: default_catchup_agent_delay_secs(),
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
        if self.recheck_secs == 0 {
            bail!("cron.recheck_secs must be greater than zero");
        }
        if self.stalled_after_secs == 0 {
            bail!("cron.stalled_after_secs must be greater than zero");
        }
        if self.catchup_stagger_ms == 0 {
            bail!("cron.catchup_stagger_ms must be greater than zero");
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
        assert_eq!(config.recheck_secs, 60);
        assert_eq!(config.stalled_after_secs, 300);
        assert_eq!(config.top_of_hour_stagger_secs, 300);
        assert_eq!(config.catchup_limit, 5);
        assert_eq!(config.catchup_stagger_ms, 5_000);
        assert_eq!(config.catchup_agent_delay_secs, 120);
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
