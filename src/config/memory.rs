use anyhow::{Result, bail};
use serde::Deserialize;

/// The memory layer: a scope's event log is folded into frozen segments, and
/// the newest one or two ride in the router's runtime context.
///
/// Disabled by default: distillation spends a model call, and a gateway that
/// never closes a segment never pays for one.
#[derive(Debug, Clone, Deserialize)]
pub struct MemoryConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Close a segment once this many events are pending in a scope.
    #[serde(default = "default_segment_events")]
    pub segment_events: u64,
    /// Close a segment once a scope with pending events has been quiet this
    /// long (seconds). This is what lets a chat that stopped talking still get
    /// its tail folded in.
    #[serde(default = "default_idle_secs")]
    pub idle_secs: u64,
    /// How often the service looks for a scope to close (seconds).
    #[serde(default = "default_tick_secs")]
    pub tick_secs: u64,
    /// Cap on events folded into one segment.
    #[serde(default = "default_max_events")]
    pub max_events: usize,
    /// Cap on characters of source text folded into one segment.
    #[serde(default = "default_max_chars")]
    pub max_chars: usize,
    /// How many recent segments the router carrier carries.
    #[serde(default = "default_carry_segments")]
    pub carry_segments: usize,
    /// How many people the carrier shows a profile for. Zero disables the
    /// `[people]` block.
    #[serde(default = "default_carry_people")]
    pub carry_people: usize,
    /// How many stable facts the carrier shows per person. Zero disables the
    /// `[people]` block.
    #[serde(default = "default_carry_facts")]
    pub carry_facts: usize,
    /// Deadline for one distill call (milliseconds).
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// Wait this long before retrying a window whose distill failed.
    #[serde(default = "default_retry_secs")]
    pub retry_secs: u64,
}

fn default_segment_events() -> u64 {
    40
}

fn default_idle_secs() -> u64 {
    24 * 60 * 60
}

fn default_tick_secs() -> u64 {
    60
}

fn default_max_events() -> usize {
    200
}

fn default_max_chars() -> usize {
    24_000
}

fn default_carry_segments() -> usize {
    2
}

fn default_carry_people() -> usize {
    4
}

fn default_carry_facts() -> usize {
    6
}

fn default_timeout_ms() -> u64 {
    60_000
}

fn default_retry_secs() -> u64 {
    300
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            segment_events: default_segment_events(),
            idle_secs: default_idle_secs(),
            tick_secs: default_tick_secs(),
            max_events: default_max_events(),
            max_chars: default_max_chars(),
            carry_segments: default_carry_segments(),
            carry_people: default_carry_people(),
            carry_facts: default_carry_facts(),
            timeout_ms: default_timeout_ms(),
            retry_secs: default_retry_secs(),
        }
    }
}

impl MemoryConfig {
    pub fn validate(&self) -> Result<()> {
        if self.segment_events == 0 {
            bail!("memory.segment_events must be greater than zero");
        }
        if self.max_events == 0 {
            bail!("memory.max_events must be greater than zero");
        }
        if self.max_chars == 0 {
            bail!("memory.max_chars must be greater than zero");
        }
        if self.tick_secs == 0 {
            bail!("memory.tick_secs must be greater than zero");
        }
        if self.timeout_ms == 0 {
            bail!("memory.timeout_ms must be greater than zero");
        }
        Ok(())
    }
}
