use anyhow::{Result, bail};
use serde::Deserialize;

/// What one Router batch carries besides its events.
#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RouterContextMode {
    /// Push the scope's boards, memory and observable into every batch.
    Push,
    /// Push only the events and a count of what else exists; the Router reads
    /// the rest through its read tools when it needs them. This is the default:
    /// a batch stays around 1.5k characters instead of 3.1k.
    #[default]
    Pull,
}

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
    /// Outer deadline for one Worker delivery, including triage and the work
    /// turn. A stuck tool or model call is abandoned instead of holding the
    /// Assignment forever.
    #[serde(default = "default_worker_turn_timeout_secs")]
    pub worker_turn_timeout_secs: u64,
    /// Upper bound on one Router batch.
    #[serde(default = "default_batch_limit")]
    pub batch_limit: usize,
    /// push renders the scope's background into every Router batch; pull
    /// renders only the events and a few counts and leaves the rest to the
    /// Router's read tools. push is the default because it is what the live
    /// runtime has always sent.
    #[serde(default)]
    pub router_context_mode: RouterContextMode,
    /// Prompt template under prompts/ for task workers.
    #[serde(default = "default_worker_template")]
    pub worker_template: String,
    /// Names a group message may open with to address the bot. The platform
    /// bot username is always accepted; this list covers names the platform
    /// does not expose (for example a QQ bot or a Chinese character name).
    #[serde(default)]
    pub bot_names: Vec<String>,
    /// Transport-level burst grouping. On by default: a few seconds of
    /// messages from one sender become one routed input.
    #[serde(default)]
    pub burst: TicketBurstConfig,
    /// The Ticket runtime's own scheduler.
    #[serde(default)]
    pub cron: TicketCronConfig,
}

/// A short window of messages from one sender in one conversation/topic.
///
/// Burst is a transport grouping, not a routing decision: it never looks at
/// Threads or Tickets. It only decides when one input is complete.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TicketBurstConfig {
    /// Off means every event is ingested immediately, as before.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// How often sealed bursts are flushed.
    #[serde(default = "default_burst_tick_ms")]
    pub tick_ms: u64,
    /// How many due bursts one tick may flush.
    #[serde(default = "default_batch_limit")]
    pub batch_limit: usize,
    /// Idle time after the last text message before a burst seals.
    #[serde(default = "default_burst_text_settle_ms")]
    pub text_settle_ms: u64,
    /// Idle time after the last message that contains media.
    #[serde(default = "default_burst_media_settle_ms")]
    pub media_settle_ms: u64,
    /// Hard lifetime of a text-only burst, measured from its first event.
    #[serde(default = "default_burst_text_hard_cap_ms")]
    pub text_hard_cap_ms: u64,
    /// Hard lifetime of a burst that contains media.
    #[serde(default = "default_burst_media_hard_cap_ms")]
    pub media_hard_cap_ms: u64,
    /// A burst that reaches this many events seals and starts a new one.
    #[serde(default = "default_burst_max_events")]
    pub max_events: usize,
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

fn default_burst_tick_ms() -> u64 {
    250
}

fn default_burst_text_settle_ms() -> u64 {
    8_000
}

fn default_burst_media_settle_ms() -> u64 {
    15_000
}

fn default_burst_text_hard_cap_ms() -> u64 {
    30_000
}

fn default_burst_media_hard_cap_ms() -> u64 {
    60_000
}

fn default_burst_max_events() -> usize {
    50
}

fn one_second() -> u64 {
    1
}

fn default_batch_limit() -> usize {
    20
}

fn default_worker_turn_timeout_secs() -> u64 {
    1_800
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
            worker_turn_timeout_secs: default_worker_turn_timeout_secs(),
            batch_limit: default_batch_limit(),
            router_context_mode: RouterContextMode::default(),
            worker_template: default_worker_template(),
            bot_names: Vec::new(),
            burst: TicketBurstConfig::default(),
            cron: TicketCronConfig::default(),
        }
    }
}

impl Default for TicketBurstConfig {
    fn default() -> Self {
        Self {
            enabled: default_true(),
            tick_ms: default_burst_tick_ms(),
            batch_limit: default_batch_limit(),
            text_settle_ms: default_burst_text_settle_ms(),
            media_settle_ms: default_burst_media_settle_ms(),
            text_hard_cap_ms: default_burst_text_hard_cap_ms(),
            media_hard_cap_ms: default_burst_media_hard_cap_ms(),
            max_events: default_burst_max_events(),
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
    pub fn worker_turn_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.worker_turn_timeout_secs)
    }

    pub fn validate(&self) -> Result<()> {
        if self.router_interval_secs == 0 {
            bail!("ticket.router_interval_secs must be greater than zero");
        }
        if self.worker_interval_secs == 0 {
            bail!("ticket.worker_interval_secs must be greater than zero");
        }
        if self.worker_turn_timeout_secs == 0 {
            bail!("ticket.worker_turn_timeout_secs must be greater than zero");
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
        self.burst.validate()?;
        self.cron.validate()
    }
}

impl TicketBurstConfig {
    pub fn settings(&self) -> crate::database::bursts::BurstSettings {
        crate::database::bursts::BurstSettings {
            text_settle_ms: self.text_settle_ms as i64,
            media_settle_ms: self.media_settle_ms as i64,
            text_hard_cap_ms: self.text_hard_cap_ms as i64,
            media_hard_cap_ms: self.media_hard_cap_ms as i64,
            max_events: self.max_events,
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.tick_ms == 0 {
            bail!("ticket.burst.tick_ms must be greater than zero");
        }
        if self.batch_limit == 0 {
            bail!("ticket.burst.batch_limit must be greater than zero");
        }
        if self.text_settle_ms == 0 || self.media_settle_ms == 0 {
            bail!("ticket.burst settle windows must be greater than zero");
        }
        if self.text_hard_cap_ms < self.text_settle_ms {
            bail!("ticket.burst.text_hard_cap_ms must be at least text_settle_ms");
        }
        if self.media_hard_cap_ms < self.media_settle_ms {
            bail!("ticket.burst.media_hard_cap_ms must be at least media_settle_ms");
        }
        if self.max_events == 0 {
            bail!("ticket.burst.max_events must be greater than zero");
        }
        Ok(())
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
    use super::{RouterContextMode, TicketBurstConfig, TicketConfig, TicketCronConfig};

    #[test]
    fn ticket_runtime_is_on_without_a_flag() {
        let config = TicketConfig::default();
        assert_eq!(config.router_interval_secs, 1);
        assert_eq!(config.worker_interval_secs, 1);
        assert_eq!(config.batch_limit, 20);
        assert_eq!(config.worker_template, "worker_task");
        assert!(config.bot_names.is_empty());
        assert!(config.burst.enabled);
        assert_eq!(config.burst.text_settle_ms, 8_000);
        assert_eq!(config.burst.media_settle_ms, 15_000);
        assert!(config.cron.enabled);
        config.validate().unwrap();
    }

    #[test]
    fn the_router_context_mode_is_configured_by_name() {
        let config: TicketConfig = toml::from_str("router_context_mode = \"push\"").unwrap();
        assert_eq!(config.router_context_mode, RouterContextMode::Push);
        let config: TicketConfig = toml::from_str("").unwrap();
        assert_eq!(config.router_context_mode, RouterContextMode::Pull);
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
    fn burst_hard_cap_cannot_be_shorter_than_settle() {
        let config = TicketBurstConfig {
            text_settle_ms: 10_000,
            text_hard_cap_ms: 9_000,
            ..TicketBurstConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "ticket.burst.text_hard_cap_ms must be at least text_settle_ms"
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
