use anyhow::{Result, bail};
use serde::Deserialize;

/// The Ticket Router runtime: platform events become Conversations and
/// Triggers, the Router consumes slow-path batches, and Workers execute
/// Assignments. Disabled by default while the legacy runtime is still the
/// production path.
#[derive(Debug, Clone, Deserialize)]
pub struct TicketConfig {
    #[serde(default)]
    pub enabled: bool,
    /// How often the Router drains its pending queue.
    #[serde(default = "one_second")]
    pub router_interval_secs: u64,
    /// How often the Worker scheduler looks for deliverable Assignments.
    #[serde(default = "one_second")]
    pub worker_interval_secs: u64,
    /// Upper bound on one Router batch.
    #[serde(default = "default_batch_limit")]
    pub batch_limit: usize,
}

fn one_second() -> u64 {
    1
}

fn default_batch_limit() -> usize {
    20
}

impl Default for TicketConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            router_interval_secs: one_second(),
            worker_interval_secs: one_second(),
            batch_limit: default_batch_limit(),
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
        Ok(())
    }
}
