use anyhow::{Result, bail};
use serde::Deserialize;

/// Task workers: the router's hands. Disabled with [super_agent] enabled=false.
#[derive(Debug, Clone, Deserialize)]
pub struct WorkerConfig {
    /// Prompt template name under prompts/ for task workers.
    #[serde(default = "default_template")]
    pub template: String,
    /// Concurrent task workers; dispatch fails beyond this.
    #[serde(default = "default_max_task_workers")]
    pub max_task_workers: usize,
}

fn default_template() -> String {
    "worker_task".to_string()
}

fn default_max_task_workers() -> usize {
    4
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            template: default_template(),
            max_task_workers: default_max_task_workers(),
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
        Ok(())
    }
}
