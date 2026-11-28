use anyhow::{Result, bail};
use serde::Deserialize;

/// The Ticket runtime: platform events become Conversations and Triggers, the
/// Router consumes slow-path batches, and Workers execute Assignments. This is
/// the only runtime; there is no legacy switch.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TicketConfig {
    /// How often the Router drains its pending queue.
    #[serde(default = "one_second")]
    pub router_interval_secs: u64,
    /// How often the Worker scheduler looks for deliverable Assignments.
    #[serde(default = "one_second")]
    pub worker_interval_secs: u64,
    /// Upper bound on one Router batch.
    #[serde(default = "default_batch_limit")]
    pub batch_limit: usize,
    /// Prompt template under prompts/ for task workers.
    #[serde(default = "default_worker_template")]
    pub worker_template: String,
    /// Names a group message may open with to address the bot. The platform
    /// bot username is always accepted; this list covers names the platform
    /// does not expose (for example a QQ bot or a Chinese character name).
    #[serde(default)]
    pub bot_names: Vec<String>,
    /// The Ticket runtime's own scheduler.
    #[serde(default)]
    pub cron: TicketCronConfig,
}

/// The host ticker that fires the jobs stored by the Router.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TicketCronConfig {
    /// Off means nothing fires; stored jobs stay stored and resume when on.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// How often the ticker looks for due jobs.
    #[serde(default = "default_tick_secs")]
    pub tick_secs: u64,
    /// How long one scheduled command may run before it is killed.
    #[serde(default = "default_shell_timeout_secs")]
    pub shell_timeout_secs: u64,
    /// How much of a command's output travels to the Router, in characters.
    #[serde(default = "default_output_limit")]
    pub output_limit: usize,
    /// Consecutive host failures after which a job is disabled.
    #[serde(default = "default_max_failures")]
    pub max_failures: i64,
    /// How many scheduled commands may run at the same time.
    #[serde(default = "default_max_concurrent_shells")]
    pub max_concurrent_shells: usize,
}

fn default_true() -> bool {
    true
}

fn one_second() -> u64 {
    1
}

fn default_batch_limit() -> usize {
    20
}

fn default_worker_template() -> String {
    "worker_task".to_string()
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

impl Default for TicketConfig {
    fn default() -> Self {
        Self {
            router_interval_secs: one_second(),
            worker_interval_secs: one_second(),
            batch_limit: default_batch_limit(),
            worker_template: default_worker_template(),
            bot_names: Vec::new(),
            cron: TicketCronConfig::default(),
        }
    }
}

impl Default for TicketCronConfig {
    fn default() -> Self {
        Self {
            enabled: default_true(),
            tick_secs: default_tick_secs(),
            shell_timeout_secs: default_shell_timeout_secs(),
            output_limit: default_output_limit(),
            max_failures: default_max_failures(),
            max_concurrent_shells: default_max_concurrent_shells(),
        }
    }
}

impl TicketConfig {
    pub fn validate(&self) -> Result<()> {
        if self.router_interval_secs == 0 {
            bail!("ticket.router_interval_secs must be greater than zero");
        }
        if self.worker_interval_secs == 0 {
            bail!("ticket.worker_interval_secs must be greater than zero");
        }
        if self.batch_limit == 0 {
            bail!("ticket.batch_limit must be greater than zero");
        }
        if self.worker_template.trim().is_empty() {
            bail!("ticket.worker_template must not be empty");
        }
        if self.bot_names.iter().any(|name| name.trim().is_empty()) {
            bail!("ticket.bot_names entries must not be empty");
        }
        self.cron.validate()
    }
}

impl TicketCronConfig {
    pub fn validate(&self) -> Result<()> {
        if self.tick_secs == 0 {
            bail!("ticket.cron.tick_secs must be greater than zero");
        }
        if self.shell_timeout_secs == 0 {
            bail!("ticket.cron.shell_timeout_secs must be greater than zero");
        }
        if self.output_limit == 0 {
            bail!("ticket.cron.output_limit must be greater than zero");
        }
        if self.max_failures <= 0 {
            bail!("ticket.cron.max_failures must be greater than zero");
        }
        if self.max_concurrent_shells == 0 {
            bail!("ticket.cron.max_concurrent_shells must be greater than zero");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{TicketConfig, TicketCronConfig};

    #[test]
    fn ticket_runtime_is_on_without_a_flag() {
        let config = TicketConfig::default();
        assert_eq!(config.router_interval_secs, 1);
        assert_eq!(config.worker_interval_secs, 1);
        assert_eq!(config.batch_limit, 20);
        assert_eq!(config.worker_template, "worker_task");
        assert!(config.bot_names.is_empty());
        assert!(config.cron.enabled);
        config.validate().unwrap();
    }

    #[test]
    fn an_empty_bot_name_is_refused() {
        let config = TicketConfig {
            bot_names: vec!["weftic_bot".to_string(), "  ".to_string()],
            ..TicketConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "ticket.bot_names entries must not be empty"
        );
    }

    #[test]
    fn an_empty_worker_template_is_refused() {
        let config = TicketConfig {
            worker_template: "  ".to_string(),
            ..TicketConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "ticket.worker_template must not be empty"
        );
    }

    #[test]
    fn a_zero_cron_tick_is_refused() {
        let config = TicketCronConfig {
            tick_secs: 0,
            ..TicketCronConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "ticket.cron.tick_secs must be greater than zero"
        );
    }
}
