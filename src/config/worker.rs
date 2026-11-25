use anyhow::{Result, bail};
use serde::Deserialize;

/// Task workers: the router's hands. Disabled with [super_agent] enabled=false.
#[derive(Debug, Clone, Deserialize)]
pub struct WorkerConfig {
    /// Prompt template name under prompts/ for task workers.
    #[serde(default = "default_template")]
    pub template: String,
    /// Concurrent task workers across every scope: the global ceiling. A busy
    /// group cannot use more than this on its own either (see the per-scope
    /// cap below), and nothing may exceed it.
    #[serde(default = "default_max_task_workers")]
    pub max_task_workers: usize,
    /// Concurrent task workers inside one scope. Scopes are the fairness
    /// boundary: one busy group cannot starve the owner's direct chats, because
    /// each scope gets its own budget.
    #[serde(default = "default_max_task_workers_per_scope")]
    pub max_task_workers_per_scope: usize,
    /// Concurrent workers started by cron. Scheduled work gets its own pool so
    /// a job every ten minutes cannot starve the people waiting for an answer.
    #[serde(default = "default_max_scheduled_workers")]
    pub max_scheduled_workers: usize,
    /// Concurrent scheduled workers inside one scope.
    #[serde(default = "default_max_scheduled_workers_per_scope")]
    pub max_scheduled_workers_per_scope: usize,
    /// Live topics one chat may run at once. A topic is one worker plus the
    /// events it owns, so this is a per-chat cap on concurrent work.
    #[serde(default = "default_max_threads_per_chat")]
    pub max_threads_per_chat: usize,
    /// How long a live worker waits for a follow-up event before it stops.
    #[serde(default = "default_idle_timeout")]
    pub idle_timeout_secs: u64,
    /// How long a worker waits for its thread to go quiet after a turn before
    /// it treats the events it still owns as unanswered. An event that arrives
    /// inside this window is the worker's next turn, not a dropped one.
    #[serde(default = "default_settle_ms")]
    pub settle_ms: u64,
    /// How long a worker keeps collecting messages before it starts a turn, so
    /// a burst arrives as one turn instead of five. 0 turns the window off.
    #[serde(default = "default_batch_window_ms")]
    pub batch_window_ms: u64,
    /// The most messages one turn may merge.
    #[serde(default = "default_max_batch")]
    pub max_batch: usize,
    /// Turns one worker may start per turn_window_secs; further messages wait
    /// and merge into the next turn. 0 disables the limit.
    #[serde(default = "default_max_turns_per_min")]
    pub max_turns_per_min: usize,
    /// The window the turn limit is measured over, in seconds.
    #[serde(default = "default_turn_window_secs")]
    pub turn_window_secs: u64,
}

fn default_template() -> String {
    "worker_task".to_string()
}

fn default_max_task_workers() -> usize {
    12
}

fn default_max_scheduled_workers() -> usize {
    12
}

fn default_max_scheduled_workers_per_scope() -> usize {
    6
}

fn default_max_task_workers_per_scope() -> usize {
    4
}

fn default_max_threads_per_chat() -> usize {
    10
}

fn default_idle_timeout() -> u64 {
    900
}

fn default_settle_ms() -> u64 {
    1000
}

fn default_batch_window_ms() -> u64 {
    300
}

fn default_max_batch() -> usize {
    10
}

fn default_max_turns_per_min() -> usize {
    20
}

fn default_turn_window_secs() -> u64 {
    60
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            template: default_template(),
            max_task_workers: default_max_task_workers(),
            max_task_workers_per_scope: default_max_task_workers_per_scope(),
            max_scheduled_workers: default_max_scheduled_workers(),
            max_scheduled_workers_per_scope: default_max_scheduled_workers_per_scope(),
            max_threads_per_chat: default_max_threads_per_chat(),
            idle_timeout_secs: default_idle_timeout(),
            settle_ms: default_settle_ms(),
            batch_window_ms: default_batch_window_ms(),
            max_batch: default_max_batch(),
            max_turns_per_min: default_max_turns_per_min(),
            turn_window_secs: default_turn_window_secs(),
        }
    }
}

impl WorkerConfig {
    pub fn validate(&self) -> Result<()> {
        if self.template.trim().is_empty() {
            bail!("worker.template must not be empty");
        }
        if self.max_task_workers == 0 {
            bail!("worker.max_task_workers must be greater than zero");
        }
        if self.max_task_workers_per_scope == 0 {
            bail!("worker.max_task_workers_per_scope must be greater than zero");
        }
        if self.max_scheduled_workers == 0 {
            bail!("worker.max_scheduled_workers must be greater than zero");
        }
        if self.max_scheduled_workers_per_scope == 0 {
            bail!("worker.max_scheduled_workers_per_scope must be greater than zero");
        }
        if self.max_threads_per_chat == 0 {
            bail!("worker.max_threads_per_chat must be greater than zero");
        }
        if self.idle_timeout_secs == 0 {
            bail!("worker.idle_timeout_secs must be greater than zero");
        }
        if self.settle_ms == 0 {
            bail!("worker.settle_ms must be greater than zero");
        }
        if self.batch_window_ms > 5_000 {
            bail!("worker.batch_window_ms must be at most 5000");
        }
        if self.max_batch == 0 {
            bail!("worker.max_batch must be greater than zero");
        }
        if self.turn_window_secs == 0 {
            bail!("worker.turn_window_secs must be greater than zero");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::WorkerConfig;
    use figment::{
        Figment,
        providers::{Format, Toml},
    };

    /// A [worker] section written before the scheduled pools existed must keep
    /// loading: both keys fall back to their defaults instead of failing.
    #[test]
    fn a_section_without_the_scheduled_pools_still_loads() {
        let config: WorkerConfig = Figment::new()
            .merge(Toml::string("template = \"worker_task\""))
            .extract()
            .unwrap();
        assert_eq!(config.max_scheduled_workers, 12);
        assert_eq!(config.max_scheduled_workers_per_scope, 6);
    }
}
