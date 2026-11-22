//! Soft reply decision: when a group message names the bot, matches a
//! router-set watch, or lands shortly after a router turn on the same thread,
//! a cheap judge decides whether the router should see it.
//!
//! The hard triggers (`@bot`, reply to the bot, `/command`) never reach this
//! layer — they are admitted by [`crate::access::AccessPolicy`] directly.

use anyhow::{Result, bail};
use serde::Deserialize;

fn default_context_messages() -> usize {
    8
}

fn default_timeout_ms() -> u64 {
    4_000
}

fn default_cooldown_secs() -> u64 {
    30
}

fn default_max_judge_per_10min() -> usize {
    20
}

fn default_min_confidence() -> f64 {
    0.5
}

fn default_followup_secs() -> u64 {
    120
}

fn default_watch_ttl_secs() -> i64 {
    7_200
}

fn default_watch_note_max_chars() -> usize {
    200
}

fn default_heuristic_enabled() -> bool {
    true
}

fn default_heuristic_threshold() -> i32 {
    2
}

fn default_backoff_max_secs() -> u64 {
    600
}

fn default_self_eval() -> bool {
    true
}

/// Exponential delay after repeated declines on one thread: the base cooldown
/// doubles per decline, capped. `max == 0` disables the growth.
pub fn backoff_delay(base_secs: u64, declines: u32, max_secs: u64) -> u64 {
    if max_secs == 0 || declines <= 1 {
        return base_secs;
    }
    let shift = (declines - 1).min(6);
    let grown = base_secs.saturating_mul(1u64 << shift);
    grown.min(max_secs)
}

#[derive(Debug, Clone, Deserialize)]
pub struct ReplyDecisionConfig {
    /// Off by default: a judge call costs a model round-trip.
    #[serde(default)]
    pub enabled: bool,
    /// Group text containing one of these names (case-insensitive) is reviewed.
    #[serde(default)]
    pub names: Vec<String>,
    /// How many recent thread messages the judge sees (excluding the current one).
    #[serde(default = "default_context_messages")]
    pub context_messages: usize,
    /// Hard deadline for the judge call; timeout means "do not reply".
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// At most one judge call per thread in this window.
    #[serde(default = "default_cooldown_secs")]
    pub cooldown_secs: u64,
    /// Global cap on judge calls in any ten-minute window.
    #[serde(default = "default_max_judge_per_10min")]
    pub max_judge_per_10min: usize,
    /// Verdicts below this confidence are treated as "no".
    #[serde(default = "default_min_confidence")]
    pub min_confidence: f64,
    /// A message without the name/watch is still reviewed when this thread saw
    /// a router turn within this window (0 disables the follow-up path).
    #[serde(default = "default_followup_secs")]
    pub followup_secs: u64,
    /// Default lifetime for a router `watch`.
    #[serde(default = "default_watch_ttl_secs")]
    pub watch_ttl_secs: i64,
    /// Maximum length of a watch note.
    #[serde(default = "default_watch_note_max_chars")]
    pub watch_note_max_chars: usize,
    /// Score cheap lexical signals (direct requests, questions) before the
    /// judge, so an un-addressed question can still reach it.
    #[serde(default = "default_heuristic_enabled")]
    pub heuristic_enabled: bool,
    /// Minimum heuristic score for review (0 disables the threshold).
    #[serde(default = "default_heuristic_threshold")]
    pub heuristic_threshold: i32,
    /// Cap for the exponential per-thread decline backoff (0 disables it).
    #[serde(default = "default_backoff_max_secs")]
    pub backoff_max_secs: u64,
    /// After the router sent a reply on a judge-admitted turn, score that reply
    /// and record it in `reply_evaluations`.
    #[serde(default = "default_self_eval")]
    pub self_eval: bool,
}

impl Default for ReplyDecisionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            names: Vec::new(),
            context_messages: default_context_messages(),
            timeout_ms: default_timeout_ms(),
            cooldown_secs: default_cooldown_secs(),
            max_judge_per_10min: default_max_judge_per_10min(),
            min_confidence: default_min_confidence(),
            followup_secs: default_followup_secs(),
            watch_ttl_secs: default_watch_ttl_secs(),
            watch_note_max_chars: default_watch_note_max_chars(),
            heuristic_enabled: default_heuristic_enabled(),
            heuristic_threshold: default_heuristic_threshold(),
            backoff_max_secs: default_backoff_max_secs(),
            self_eval: default_self_eval(),
        }
    }
}

impl ReplyDecisionConfig {
    pub fn validate(&self) -> Result<()> {
        if self.names.iter().any(|name| name.trim().is_empty()) {
            bail!("reply_decision.names entries must not be empty");
        }
        if !(1..=50).contains(&self.context_messages) {
            bail!(
                "reply_decision.context_messages must be between 1 and 50, got {}",
                self.context_messages
            );
        }
        if !(500..=30_000).contains(&self.timeout_ms) {
            bail!(
                "reply_decision.timeout_ms must be between 500 and 30000, got {}",
                self.timeout_ms
            );
        }
        if self.followup_secs > 3_600 {
            bail!(
                "reply_decision.followup_secs must be between 0 and 3600, got {}",
                self.followup_secs
            );
        }
        if !(60..=86_400).contains(&self.watch_ttl_secs) {
            bail!(
                "reply_decision.watch_ttl_secs must be between 60 and 86400, got {}",
                self.watch_ttl_secs
            );
        }
        if !(1..=200).contains(&self.watch_note_max_chars) {
            bail!(
                "reply_decision.watch_note_max_chars must be between 1 and 200, got {}",
                self.watch_note_max_chars
            );
        }
        if !(0.0..=1.0).contains(&self.min_confidence) {
            bail!(
                "reply_decision.min_confidence must be between 0 and 1, got {}",
                self.min_confidence
            );
        }
        if self.max_judge_per_10min == 0 {
            bail!("reply_decision.max_judge_per_10min must be at least 1");
        }
        if !(0..=10).contains(&self.heuristic_threshold) {
            bail!(
                "reply_decision.heuristic_threshold must be between 0 and 10, got {}",
                self.heuristic_threshold
            );
        }
        if self.backoff_max_secs > 86_400 {
            bail!(
                "reply_decision.backoff_max_secs must be between 0 and 86400, got {}",
                self.backoff_max_secs
            );
        }
        if self.backoff_max_secs != 0 && self.backoff_max_secs < self.cooldown_secs {
            bail!(
                "reply_decision.backoff_max_secs ({}) must be zero or at least cooldown_secs ({})",
                self.backoff_max_secs,
                self.cooldown_secs
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_until_the_cap() {
        assert_eq!(backoff_delay(30, 0, 600), 30);
        assert_eq!(backoff_delay(30, 1, 600), 30);
        assert_eq!(backoff_delay(30, 2, 600), 60);
        assert_eq!(backoff_delay(30, 3, 600), 120);
        assert_eq!(backoff_delay(30, 4, 600), 240);
        assert_eq!(backoff_delay(30, 5, 600), 480);
        assert_eq!(backoff_delay(30, 6, 600), 600);
        assert_eq!(backoff_delay(30, 20, 600), 600);
    }

    #[test]
    fn a_zero_cap_disables_growth() {
        assert_eq!(backoff_delay(30, 9, 0), 30);
    }

    #[test]
    fn defaults_validate() {
        assert!(ReplyDecisionConfig::default().validate().is_ok());
    }
}
