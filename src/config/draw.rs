//! `[draw]`: local ComfyUI image generation.
//!
//! Off by default: opening a GPU port is an explicit decision. Absent section
//! means closed, so `[draw]` with `enabled = true` is the only way in.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct DrawConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Where ComfyUI listens.
    pub base_url: String,
    /// The directory of `<style>/manifest.toml` pairs, relative to the CWD.
    pub workflows: PathBuf,
    /// The style used when the model names none.
    pub default_style: String,
    /// How many jobs may wait; a full queue answers `busy` at once.
    pub queue_limit: usize,
    /// How long `draw_image` waits for a result before answering with a job id.
    pub submit_wait_ms: u64,
    /// Execution deadline per run, counted from `execution_start`. Queueing is
    /// free: a prompt that sat ten minutes has used none of this.
    pub exec_timeout_s: u64,
    /// How long a submitted prompt may sit without ComfyUI saying it started
    /// before the scheduler asks `/queue` whether it still knows the prompt.
    pub stale_after_s: u64,
    /// Where images land, relative to the session workspace home.
    pub image_dir: PathBuf,
    /// How many images to keep; the oldest go first.
    pub keep_images: usize,
}

impl Default for DrawConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            base_url: "http://127.0.0.1:8188".to_string(),
            workflows: PathBuf::from("./draw"),
            default_style: String::new(),
            queue_limit: 8,
            submit_wait_ms: 25_000,
            exec_timeout_s: 300,
            stale_after_s: 120,
            image_dir: PathBuf::from("images"),
            keep_images: 200,
        }
    }
}

impl DrawConfig {
    pub fn submit_wait(&self) -> Duration {
        Duration::from_millis(self.submit_wait_ms)
    }

    pub fn exec_timeout(&self) -> Duration {
        Duration::from_secs(self.exec_timeout_s)
    }

    pub fn stale_after(&self) -> Duration {
        Duration::from_secs(self.stale_after_s)
    }

    pub fn validate(&self) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if !(self.base_url.starts_with("http://") || self.base_url.starts_with("https://")) {
            bail!(
                "draw.base_url must start with http:// or https://, got `{}`",
                self.base_url
            );
        }
        if self.default_style.trim().is_empty() {
            bail!("draw.default_style is empty; name one of the workflow styles");
        }
        if self.queue_limit == 0 {
            bail!("draw.queue_limit must be at least 1");
        }
        if self.submit_wait_ms == 0 {
            bail!("draw.submit_wait_ms must be at least 1");
        }
        if self.exec_timeout_s == 0 {
            bail!("draw.exec_timeout_s must be at least 1");
        }
        if self.stale_after_s == 0 {
            bail!("draw.stale_after_s must be at least 1");
        }
        if self.image_dir.is_absolute()
            || self
                .image_dir
                .components()
                .any(|component| component == std::path::Component::ParentDir)
        {
            bail!(
                "draw.image_dir must be a relative path inside the workspace, got `{}`",
                self.image_dir.display()
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_defaults_keep_comfy_closed() {
        let config = DrawConfig::default();
        assert!(!config.enabled);
        assert_eq!(config.queue_limit, 8);
        assert_eq!(config.exec_timeout(), Duration::from_secs(300));
        assert_eq!(config.submit_wait(), Duration::from_millis(25_000));
        assert_eq!(config.image_dir, PathBuf::from("images"));
        config
            .validate()
            .expect("a disabled section is always valid");
    }

    #[test]
    fn an_enabled_section_needs_a_style_and_a_url() {
        let mut config = DrawConfig {
            enabled: true,
            ..DrawConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "draw.default_style is empty; name one of the workflow styles"
        );

        config.default_style = "moss".to_string();
        config.base_url = "127.0.0.1:8188".to_string();
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "draw.base_url must start with http:// or https://, got `127.0.0.1:8188`"
        );
    }

    #[test]
    fn the_image_directory_stays_inside_the_workspace() {
        let mut config = DrawConfig {
            enabled: true,
            default_style: "moss".to_string(),
            ..DrawConfig::default()
        };
        config.image_dir = PathBuf::from("../outside");
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "draw.image_dir must be a relative path inside the workspace, got `../outside`"
        );

        config.image_dir = PathBuf::from("/tmp/images");
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "draw.image_dir must be a relative path inside the workspace, got `/tmp/images`"
        );
    }
}
