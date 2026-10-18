use std::time::Duration;

use anyhow::{Result, bail};
use serde::Deserialize;

use crate::budget::BudgetPolicy;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BudgetConfig {
    #[serde(default = "default_headroom")]
    pub headroom: usize,
    #[serde(default)]
    pub tool_result_cap_tokens: usize,
    #[serde(default = "default_prune_head")]
    pub prune_head: usize,
    #[serde(default = "default_prune_tail")]
    pub prune_tail: usize,
    #[serde(default = "default_idle_turns")]
    pub idle_turns: usize,
    #[serde(default = "default_idle_after_secs")]
    pub idle_after_secs: u64,
}

impl Default for BudgetConfig {
    fn default() -> Self {
        Self {
            headroom: default_headroom(),
            tool_result_cap_tokens: 0,
            prune_head: default_prune_head(),
            prune_tail: default_prune_tail(),
            idle_turns: default_idle_turns(),
            idle_after_secs: default_idle_after_secs(),
        }
    }
}

impl BudgetConfig {
    pub fn policy(&self) -> BudgetPolicy {
        BudgetPolicy {
            tool_result_cap_tokens: self.tool_result_cap_tokens,
            prune_head: self.prune_head,
            prune_tail: self.prune_tail,
        }
    }

    pub fn idle_after(&self) -> Duration {
        Duration::from_secs(self.idle_after_secs)
    }

    pub fn validate(&self) -> Result<()> {
        if self.prune_head == 0 || self.prune_tail == 0 {
            bail!(
                "budget.prune_head and budget.prune_tail must be at least 1, got [{}, {}]",
                self.prune_head,
                self.prune_tail
            );
        }

        if self.idle_turns == 0 {
            bail!("budget.idle_turns must be at least 1, got 0");
        }

        Ok(())
    }
}

fn default_headroom() -> usize {
    crate::budget::DEFAULT_HEADROOM
}

fn default_prune_head() -> usize {
    4096
}

fn default_prune_tail() -> usize {
    1024
}

fn default_idle_turns() -> usize {
    4
}

fn default_idle_after_secs() -> u64 {
    86_400
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_the_design() {
        let config = BudgetConfig::default();
        assert_eq!(config.headroom, 65_536);
        assert_eq!(config.prune_head, 4096);
        assert_eq!(config.prune_tail, 1024);
        assert_eq!(config.idle_turns, 4);
        assert_eq!(config.idle_after(), Duration::from_secs(86_400));
    }

    #[test]
    fn an_omitted_budget_section_deserializes_to_defaults() {
        let config: BudgetConfig = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(config.prune_head, 4096);
    }

    #[test]
    fn a_zero_prune_bound_is_rejected() {
        let config = BudgetConfig {
            prune_head: 0,
            ..BudgetConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "budget.prune_head and budget.prune_tail must be at least 1, got [0, 1024]"
        );
    }

    #[test]
    fn an_unknown_budget_key_is_rejected() {
        let error = serde_json::from_value::<BudgetConfig>(serde_json::json!({"bogus": 1}))
            .unwrap_err()
            .to_string();

        assert_eq!(
            error,
            "unknown field `bogus`, expected one of `headroom`, `tool_result_cap_tokens`, \
             `prune_head`, `prune_tail`, `idle_turns`, `idle_after_secs`"
        );
    }

    #[test]
    fn a_zero_idle_turns_is_rejected() {
        let config = BudgetConfig {
            idle_turns: 0,
            ..BudgetConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "budget.idle_turns must be at least 1, got 0"
        );
    }

    #[test]
    fn policy_carries_the_tunables() {
        let config = BudgetConfig {
            tool_result_cap_tokens: 1234,
            ..BudgetConfig::default()
        };
        let policy = config.policy();

        assert_eq!(policy.tool_result_cap_tokens, 1234);
    }
}
