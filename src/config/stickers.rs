//! The sticker library: how the background tagger runs, and how much of one
//! Telegram set an import may take.
//!
//! Tagging is never on the hot path. Ingest records the labels the platform
//! shipped (a Telegram sticker's emoji, a QQ face's name) and nothing else;
//! what a picture looks like is learned later, by this service, in the
//! background.

use anyhow::{Result, bail};
use serde::Deserialize;

fn default_enabled() -> bool {
    true
}

fn default_tag_model() -> String {
    "main".to_string()
}

fn default_tag_batch() -> usize {
    4
}

fn default_tick_secs() -> u64 {
    5
}

fn default_tag_timeout_secs() -> u64 {
    45
}

fn default_max_import_per_set() -> usize {
    120
}

fn default_describe() -> DescribeScope {
    DescribeScope::Received
}

/// Which stickers the background tagger may read.
///
/// A Telegram sticker arrives with an emoji, which already names a bucket for
/// free; the description that makes a single picture findable still costs a
/// model call. Reading only what people actually sent keeps that cost tied to
/// one's own chat, while an imported set waits for the webui to ask.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DescribeScope {
    /// Only stickers an inbound message carried.
    Received,
    /// Everything, imported sets included.
    All,
    /// Nothing on its own; a sticker is read when the webui queues it.
    None,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StickerConfig {
    /// Run the background work: reading pictures and importing whole Telegram
    /// sets. Off means ingest still records the labels the platforms shipped,
    /// but nothing is read or downloaded.
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// Which model reads a sticker: `main`, `off`, or `provider/model`.
    /// Tagging needs a model that accepts images, so a text-only one leaves
    /// the free labels as the only tags.
    #[serde(default = "default_tag_model")]
    pub tag_model: String,
    /// How many stickers one tick may claim. Calls run one at a time: two
    /// pictures in one request tempt a model to swap their labels.
    #[serde(default = "default_tag_batch")]
    pub tag_batch: usize,
    /// Seconds between two tagging ticks.
    #[serde(default = "default_tick_secs")]
    pub tick_secs: u64,
    /// Deadline for one tagging call, in seconds. A timeout costs one attempt
    /// of the three a sticker gets.
    #[serde(default = "default_tag_timeout_secs")]
    pub tag_timeout_secs: u64,
    /// Cap on how many stickers one Telegram set may contribute at import.
    #[serde(default = "default_max_import_per_set")]
    pub max_import_per_set: usize,
    /// Which stickers the tagger may describe: `received`, `all`, or `none`.
    /// An imported set always keeps the emoji its platform shipped; this only
    /// decides who pays for the picture to be read.
    #[serde(default = "default_describe")]
    pub describe: DescribeScope,
}

impl Default for StickerConfig {
    fn default() -> Self {
        Self {
            enabled: default_enabled(),
            tag_model: default_tag_model(),
            tag_batch: default_tag_batch(),
            tick_secs: default_tick_secs(),
            tag_timeout_secs: default_tag_timeout_secs(),
            max_import_per_set: default_max_import_per_set(),
            describe: default_describe(),
        }
    }
}

impl StickerConfig {
    pub fn validate(&self) -> Result<()> {
        let tag_model = self.tag_model.trim();
        if tag_model.is_empty() {
            bail!("stickers.tag_model must not be empty; use `main`, `off`, or `provider/model`");
        }
        if tag_model != "main" && tag_model != "off" {
            match tag_model.split_once('/') {
                Some((provider, model))
                    if !provider.trim().is_empty() && !model.trim().is_empty() => {}
                _ => bail!(
                    "stickers.tag_model must be `main`, `off`, or `provider/model`, got `{tag_model}`"
                ),
            }
        }
        if !(1..=32).contains(&self.tag_batch) {
            bail!(
                "stickers.tag_batch must be between 1 and 32, got {}",
                self.tag_batch
            );
        }
        if !(1..=600).contains(&self.tick_secs) {
            bail!(
                "stickers.tick_secs must be between 1 and 600, got {}",
                self.tick_secs
            );
        }
        if !(5..=600).contains(&self.tag_timeout_secs) {
            bail!(
                "stickers.tag_timeout_secs must be between 5 and 600, got {}",
                self.tag_timeout_secs
            );
        }
        if !(1..=1_000).contains(&self.max_import_per_set) {
            bail!(
                "stickers.max_import_per_set must be between 1 and 1000, got {}",
                self.max_import_per_set
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_validate() {
        assert!(StickerConfig::default().validate().is_ok());
    }

    #[test]
    fn a_tag_model_is_main_off_or_a_route() {
        let off = StickerConfig {
            tag_model: "off".to_string(),
            ..Default::default()
        };
        assert!(off.validate().is_ok());
        let route = StickerConfig {
            tag_model: "openai/gpt-4o-mini".to_string(),
            ..Default::default()
        };
        assert!(route.validate().is_ok());
    }

    #[test]
    fn a_malformed_tag_model_is_rejected() {
        let config = StickerConfig {
            tag_model: "gpt-4o-mini".to_string(),
            ..Default::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "stickers.tag_model must be `main`, `off`, or `provider/model`, got `gpt-4o-mini`"
        );
    }

    #[test]
    fn a_zero_batch_is_rejected() {
        let config = StickerConfig {
            tag_batch: 0,
            ..Default::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "stickers.tag_batch must be between 1 and 32, got 0"
        );
    }
}
