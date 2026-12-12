use anyhow::{Result, bail};
use serde::Deserialize;

use crate::ticket::router_history::RouterHistoryPolicy;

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
    /// Outer deadline for one Worker delivery turn. A stuck tool or model
    /// call is abandoned instead of holding the Assignment forever.
    #[serde(default = "default_worker_turn_timeout_secs")]
    pub worker_turn_timeout_secs: u64,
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
    /// Transport-level burst grouping. On by default: a few seconds of
    /// messages in one conversation/topic become one routed input.
    #[serde(default)]
    pub burst: TicketBurstConfig,
    /// The Ticket runtime's own scheduler.
    #[serde(default)]
    pub cron: TicketCronConfig,
    /// How the Router projects its own persistent transcript.
    #[serde(default)]
    pub router: TicketRouterConfig,
    /// Mid-term memory for Threads: one summary per recently active Thread.
    #[serde(default)]
    pub thread_memory: TicketThreadMemoryConfig,
}

/// The Router's own context window. The transcript is append-only; this only
/// decides how much of it the next batch sees.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TicketRouterConfig {
    /// Soft window, in seconds. Whole buckets before this point are dropped.
    #[serde(default = "default_router_short_ttl_secs")]
    pub short_ttl_secs: u64,
    /// Hard token ceiling for the projected history.
    #[serde(default = "default_router_short_tokens")]
    pub short_tokens: usize,
    /// Bucket width, in seconds. Retention moves only at bucket boundaries.
    #[serde(default = "default_router_short_bucket_secs")]
    pub short_bucket_secs: u64,
    /// How many newest turns may be pinned when the short window is empty.
    #[serde(default = "default_router_pinned_turns")]
    pub pinned_turns: usize,
    /// Token ceiling for those pinned turns.
    #[serde(default = "default_router_pinned_tokens")]
    pub pinned_tokens: usize,
    /// Tool results older than this become a one-line stub.
    #[serde(default = "default_router_tool_result_stub_secs")]
    pub tool_result_stub_secs: u64,
}

/// Summaries of recently active Threads. This is the Router's mid-term memory:
/// the prompt gets a bounded hot list, and anything older is searched on demand.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TicketThreadMemoryConfig {
    /// Off means no summaries are generated and the Router gets no [threads].
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// How often the summarizer looks for due Threads.
    #[serde(default = "default_thread_memory_tick_secs")]
    pub tick_secs: u64,
    /// How many recently active Threads one scope may carry in [threads].
    #[serde(default = "default_hot_threads")]
    pub hot_threads: usize,
    /// Summarize after this many messages arrived since the last summary.
    #[serde(default = "default_summarize_after_messages")]
    pub summarize_after_messages: i64,
    /// Summarize a Thread that has been quiet for this long, even with fewer
    /// than summarize_after_messages new messages.
    #[serde(default = "default_thread_memory_idle_secs")]
    pub idle_secs: u64,
    /// Upper bound on the generated summary text.
    #[serde(default = "default_thread_memory_max_summary_chars")]
    pub max_summary_chars: usize,
    /// Upper bound on the messages folded into one summary.
    #[serde(default = "default_thread_memory_max_messages")]
    pub max_messages: usize,
    /// Model call timeout for one summary.
    #[serde(default = "default_thread_memory_timeout_ms")]
    pub timeout_ms: u64,
    /// After a failed summary, wait this long before trying the same Thread.
    #[serde(default = "default_thread_memory_retry_secs")]
    pub retry_secs: u64,
}

/// A short window of messages in one conversation/topic. A change of speaker
/// only shortens the wait; it never splits the window.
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
    #[serde(default = "default_burst_batch_limit")]
    pub batch_limit: usize,
    /// Idle time after the last text message before a burst seals.
    #[serde(default = "default_burst_text_settle_ms")]
    pub text_settle_ms: u64,
    /// Idle time after the last message that contains media.
    #[serde(default = "default_burst_media_settle_ms")]
    pub media_settle_ms: u64,
    /// Idle cap counted from the first message in the window that addresses
    /// the bot (mention, reply, name prefix, quote). A direct question should
    /// not wait out the ordinary text window.
    #[serde(default = "default_burst_addressed_settle_ms")]
    pub addressed_settle_ms: u64,
    /// Idle time after a message from a different sender joins the window.
    /// A burst groups one conversation/topic, not one sender; a new speaker
    /// means the previous exchange is probably complete.
    #[serde(default = "default_burst_sender_switch_settle_ms")]
    pub sender_switch_settle_ms: u64,
    /// Idle time for a direct-message window. DMs are always addressed, so the
    /// addressed cap would otherwise cut every reply short; this lets a
    /// one-on-one chat still accumulate a few lines.
    #[serde(default = "default_burst_dm_settle_ms")]
    pub dm_settle_ms: u64,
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

fn default_burst_addressed_settle_ms() -> u64 {
    3_500
}

fn default_burst_sender_switch_settle_ms() -> u64 {
    1_000
}

fn default_burst_dm_settle_ms() -> u64 {
    6_000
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
    50
}

fn default_burst_batch_limit() -> usize {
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

fn default_router_short_ttl_secs() -> u64 {
    24 * 60 * 60
}

fn default_router_short_tokens() -> usize {
    1_000_000
}

fn default_router_short_bucket_secs() -> u64 {
    60 * 60
}

fn default_router_pinned_turns() -> usize {
    2
}

fn default_router_pinned_tokens() -> usize {
    4_096
}

fn default_router_tool_result_stub_secs() -> u64 {
    5 * 60
}

fn default_thread_memory_tick_secs() -> u64 {
    60
}

fn default_hot_threads() -> usize {
    8
}

fn default_summarize_after_messages() -> i64 {
    6
}

fn default_thread_memory_idle_secs() -> u64 {
    10 * 60
}

fn default_thread_memory_max_summary_chars() -> usize {
    1_200
}

fn default_thread_memory_max_messages() -> usize {
    80
}

fn default_thread_memory_timeout_ms() -> u64 {
    60_000
}

fn default_thread_memory_retry_secs() -> u64 {
    5 * 60
}

impl Default for TicketConfig {
    fn default() -> Self {
        Self {
            router_interval_secs: one_second(),
            worker_interval_secs: one_second(),
            worker_turn_timeout_secs: default_worker_turn_timeout_secs(),
            batch_limit: default_batch_limit(),
            worker_template: default_worker_template(),
            bot_names: Vec::new(),
            burst: TicketBurstConfig::default(),
            cron: TicketCronConfig::default(),
            router: TicketRouterConfig::default(),
            thread_memory: TicketThreadMemoryConfig::default(),
        }
    }
}

impl Default for TicketRouterConfig {
    fn default() -> Self {
        Self {
            short_ttl_secs: default_router_short_ttl_secs(),
            short_tokens: default_router_short_tokens(),
            short_bucket_secs: default_router_short_bucket_secs(),
            pinned_turns: default_router_pinned_turns(),
            pinned_tokens: default_router_pinned_tokens(),
            tool_result_stub_secs: default_router_tool_result_stub_secs(),
        }
    }
}

impl Default for TicketThreadMemoryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            tick_secs: default_thread_memory_tick_secs(),
            hot_threads: default_hot_threads(),
            summarize_after_messages: default_summarize_after_messages(),
            idle_secs: default_thread_memory_idle_secs(),
            max_summary_chars: default_thread_memory_max_summary_chars(),
            max_messages: default_thread_memory_max_messages(),
            timeout_ms: default_thread_memory_timeout_ms(),
            retry_secs: default_thread_memory_retry_secs(),
        }
    }
}

impl Default for TicketBurstConfig {
    fn default() -> Self {
        Self {
            enabled: default_true(),
            tick_ms: default_burst_tick_ms(),
            batch_limit: default_burst_batch_limit(),
            text_settle_ms: default_burst_text_settle_ms(),
            media_settle_ms: default_burst_media_settle_ms(),
            addressed_settle_ms: default_burst_addressed_settle_ms(),
            sender_switch_settle_ms: default_burst_sender_switch_settle_ms(),
            dm_settle_ms: default_burst_dm_settle_ms(),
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
        self.cron.validate()?;
        self.router.validate()?;
        self.thread_memory.validate()
    }
}

impl TicketRouterConfig {
    pub fn policy(&self) -> RouterHistoryPolicy {
        RouterHistoryPolicy {
            ttl_ms: secs_to_ms(self.short_ttl_secs),
            token_cap: self.short_tokens,
            bucket_ms: secs_to_ms(self.short_bucket_secs),
            pinned_turns: self.pinned_turns,
            pinned_tokens: self.pinned_tokens,
            tool_result_stub_ms: secs_to_ms(self.tool_result_stub_secs),
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.short_ttl_secs == 0 {
            bail!("ticket.router.short_ttl_secs must be greater than zero");
        }
        if self.short_tokens == 0 {
            bail!("ticket.router.short_tokens must be greater than zero");
        }
        if self.short_bucket_secs == 0 {
            bail!("ticket.router.short_bucket_secs must be greater than zero");
        }
        if self.pinned_turns > 0 && self.pinned_tokens == 0 {
            bail!("ticket.router.pinned_tokens must be greater than zero when pinned_turns is set");
        }
        if self.tool_result_stub_secs == 0 {
            bail!("ticket.router.tool_result_stub_secs must be greater than zero");
        }
        Ok(())
    }
}

impl TicketThreadMemoryConfig {
    pub fn timeout(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.timeout_ms)
    }

    pub fn validate(&self) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if self.tick_secs == 0 {
            bail!("ticket.thread_memory.tick_secs must be greater than zero");
        }
        if self.hot_threads == 0 {
            bail!("ticket.thread_memory.hot_threads must be greater than zero");
        }
        if self.summarize_after_messages <= 0 {
            bail!("ticket.thread_memory.summarize_after_messages must be greater than zero");
        }
        if self.max_summary_chars == 0 {
            bail!("ticket.thread_memory.max_summary_chars must be greater than zero");
        }
        if self.max_messages == 0 {
            bail!("ticket.thread_memory.max_messages must be greater than zero");
        }
        if self.timeout_ms == 0 {
            bail!("ticket.thread_memory.timeout_ms must be greater than zero");
        }
        if self.retry_secs == 0 {
            bail!("ticket.thread_memory.retry_secs must be greater than zero");
        }
        Ok(())
    }
}

fn secs_to_ms(secs: u64) -> i64 {
    i64::try_from(secs)
        .unwrap_or(i64::MAX)
        .saturating_mul(1_000)
}

impl TicketBurstConfig {
    pub fn settings(&self) -> crate::database::bursts::BurstSettings {
        crate::database::bursts::BurstSettings {
            text_settle_ms: self.text_settle_ms as i64,
            media_settle_ms: self.media_settle_ms as i64,
            addressed_settle_ms: self.addressed_settle_ms as i64,
            sender_switch_settle_ms: self.sender_switch_settle_ms as i64,
            dm_settle_ms: self.dm_settle_ms as i64,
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
        if self.addressed_settle_ms == 0 {
            bail!("ticket.burst.addressed_settle_ms must be greater than zero");
        }
        if self.addressed_settle_ms > self.text_settle_ms {
            bail!("ticket.burst.addressed_settle_ms must be at most text_settle_ms");
        }
        if self.sender_switch_settle_ms == 0 {
            bail!("ticket.burst.sender_switch_settle_ms must be greater than zero");
        }
        if self.dm_settle_ms == 0 {
            bail!("ticket.burst.dm_settle_ms must be greater than zero");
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
    use super::{TicketBurstConfig, TicketConfig, TicketCronConfig, TicketRouterConfig};

    #[test]
    fn ticket_runtime_is_on_without_a_flag() {
        let config = TicketConfig::default();
        assert_eq!(config.router_interval_secs, 1);
        assert_eq!(config.worker_interval_secs, 1);
        assert_eq!(config.batch_limit, 50);
        assert_eq!(config.worker_template, "worker_task");
        assert!(config.bot_names.is_empty());
        assert!(config.burst.enabled);
        assert_eq!(config.burst.text_settle_ms, 8_000);
        assert_eq!(config.burst.media_settle_ms, 15_000);
        assert_eq!(config.burst.addressed_settle_ms, 3_500);
        assert_eq!(config.burst.sender_switch_settle_ms, 1_000);
        assert_eq!(config.burst.dm_settle_ms, 6_000);
        assert_eq!(config.burst.batch_limit, 20);
        assert!(config.cron.enabled);
        assert_eq!(config.router.short_ttl_secs, 86_400);
        assert_eq!(config.router.short_tokens, 1_000_000);
        assert_eq!(config.router.short_bucket_secs, 3_600);
        assert_eq!(config.router.pinned_turns, 2);
        assert_eq!(config.router.pinned_tokens, 4_096);
        assert_eq!(config.router.tool_result_stub_secs, 300);
        config.validate().unwrap();
    }

    #[test]
    fn router_policy_converts_seconds_to_milliseconds() {
        let policy = TicketConfig::default().router.policy();
        assert_eq!(policy.ttl_ms, 86_400_000);
        assert_eq!(policy.bucket_ms, 3_600_000);
        assert_eq!(policy.tool_result_stub_ms, 300_000);
        assert_eq!(policy.token_cap, 1_000_000);
        assert_eq!(policy.pinned_turns, 2);
        assert_eq!(policy.pinned_tokens, 4_096);
    }

    #[test]
    fn a_zero_router_bucket_is_refused() {
        let config = TicketRouterConfig {
            short_bucket_secs: 0,
            ..TicketRouterConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "ticket.router.short_bucket_secs must be greater than zero"
        );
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
    fn addressed_settle_cannot_exceed_the_text_window() {
        let config = TicketBurstConfig {
            addressed_settle_ms: 9_000,
            ..TicketBurstConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "ticket.burst.addressed_settle_ms must be at most text_settle_ms"
        );
    }

    #[test]
    fn a_zero_addressed_settle_is_refused() {
        let config = TicketBurstConfig {
            addressed_settle_ms: 0,
            ..TicketBurstConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "ticket.burst.addressed_settle_ms must be greater than zero"
        );
    }

    #[test]
    fn a_zero_sender_switch_settle_is_refused() {
        let config = TicketBurstConfig {
            sender_switch_settle_ms: 0,
            ..TicketBurstConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "ticket.burst.sender_switch_settle_ms must be greater than zero"
        );
    }

    #[test]
    fn a_zero_dm_settle_is_refused() {
        let config = TicketBurstConfig {
            dm_settle_ms: 0,
            ..TicketBurstConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "ticket.burst.dm_settle_ms must be greater than zero"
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
