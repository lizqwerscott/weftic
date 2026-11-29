//! Whether the local painter answers at all.
//!
//! `[draw]` points at a ComfyUI that an operator starts and stops by hand, so
//! the drawer is not always there. Every turn's tool catalog is built from what
//! a session may use, which gives absence somewhere to live: a Router that
//! cannot see `draw_image` does not dispatch a drawing job, and a worker that
//! cannot see it says so instead of failing after a wait. This module answers
//! the one question that decision needs -- does `GET /system_stats` answer? --
//! and nothing else: a wedged GPU or a bad graph is the scheduler's business.
//!
//! The flag moves slowly on purpose. Every flip rewrites the system prompt, and
//! with it the cached prefix, so going down takes two misses in a row; coming
//! back takes one answer.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use reqwest::Client;
use tracing::{info, warn};

use crate::permissions::ToolGroup;

/// How often the endpoint is asked.
pub const PROBE_EVERY: Duration = Duration::from_secs(15);
/// One probe's deadline. ComfyUI answers `/system_stats` from its event loop, so
/// a busy render does not delay it; only a wedged process does.
pub const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
/// Misses in a row before the painter counts as down. One missed answer is
/// usually a reload, and flipping the catalog for it would churn the prompt.
pub const MISSES_BEFORE_DOWN: u8 = 2;

/// What the host can currently promise about drawing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrawStatus {
    /// The question does not apply: `[draw]` is closed, or this role may not
    /// draw. The catalog has no drawing tool and the prompt stays quiet.
    Off,
    /// The endpoint answered: the tools are part of the catalog.
    Up,
    /// `[draw]` is open but the endpoint does not answer: the tools are hidden.
    Down,
}

impl DrawStatus {
    /// The name the prompt templates compare against (`draw == "up"`).
    pub fn key(self) -> &'static str {
        match self {
            DrawStatus::Off => "off",
            DrawStatus::Up => "up",
            DrawStatus::Down => "down",
        }
    }

    pub fn is_up(self) -> bool {
        matches!(self, DrawStatus::Up)
    }
}

/// The shared answer, flipped by [`watch`] and read by the engine.
#[derive(Debug)]
pub struct DrawHealth {
    up: AtomicBool,
    misses: AtomicU8,
}

impl DrawHealth {
    /// Start from a known answer; the boot probe has just run.
    pub fn new(up: bool) -> Self {
        Self {
            up: AtomicBool::new(up),
            misses: AtomicU8::new(0),
        }
    }

    pub fn is_up(&self) -> bool {
        self.up.load(Ordering::Relaxed)
    }

    /// Record one probe. `Some(new)` means the answer changed, which is the
    /// only thing worth logging.
    pub fn observe(&self, reachable: bool) -> Option<bool> {
        if reachable {
            self.misses.store(0, Ordering::Relaxed);
            if self.up.swap(true, Ordering::Relaxed) {
                None
            } else {
                Some(true)
            }
        } else {
            let misses = self
                .misses
                .fetch_add(1, Ordering::Relaxed)
                .saturating_add(1);
            if misses < MISSES_BEFORE_DOWN {
                return None;
            }
            if self.up.swap(false, Ordering::Relaxed) {
                Some(false)
            } else {
                None
            }
        }
    }
}

/// The endpoint under watch, with a timeout short enough to be a probe.
#[derive(Debug)]
pub struct Prober {
    base: String,
    http: Client,
}

impl Prober {
    pub fn new(base: &str) -> Result<Self> {
        let base = base.trim_end_matches('/').to_string();
        if !(base.starts_with("http://") || base.starts_with("https://")) {
            bail!("comfy base url must start with http:// or https://, got `{base}`");
        }
        let http = Client::builder()
            .timeout(PROBE_TIMEOUT)
            .build()
            .context("building the draw probe client")?;
        Ok(Self { base, http })
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    /// One probe, without touching the flag: a boot answer should be acted on
    /// at once instead of after [`MISSES_BEFORE_DOWN`] intervals.
    pub async fn check(&self) -> bool {
        let url = format!("{}/system_stats", self.base);
        match self.http.get(&url).send().await {
            Ok(response) => response.status().is_success(),
            Err(_) => false,
        }
    }

    /// One probe, recorded. `Some(new)` when the answer changed.
    pub async fn probe(&self, health: &DrawHealth) -> Option<bool> {
        health.observe(self.check().await)
    }
}

/// Keep [`DrawHealth`] honest for the life of the process. Never returns.
pub async fn watch(prober: Prober, health: Arc<DrawHealth>) {
    let mut tick = tokio::time::interval(PROBE_EVERY);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first tick fires immediately; the boot probe already covered it.
    tick.tick().await;
    loop {
        tick.tick().await;
        match prober.probe(&health).await {
            Some(true) => info!("drawing: comfy at {} is answering again", prober.base()),
            Some(false) => warn!(
                "drawing: comfy at {} stopped answering; the draw tools stay out of every prompt until it is back",
                prober.base()
            ),
            None => {}
        }
    }
}

/// What one session may use, once the painter's absence is taken into account.
pub fn visible_groups(groups: &[ToolGroup], draw: DrawStatus) -> Vec<ToolGroup> {
    groups
        .iter()
        .copied()
        .filter(|group| draw.is_up() || *group != ToolGroup::Draw)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::permissions::{Mode, Role, allowed_groups};

    #[test]
    fn one_miss_keeps_the_tools() {
        let health = DrawHealth::new(true);
        assert_eq!(health.observe(false), None);
        assert!(health.is_up());
    }

    #[test]
    fn the_second_miss_in_a_row_hides_the_tools() {
        let health = DrawHealth::new(true);
        assert_eq!(health.observe(false), None);
        assert_eq!(health.observe(false), Some(false));
        assert!(!health.is_up());
        // Nothing left to report while it stays down.
        assert_eq!(health.observe(false), None);
    }

    #[test]
    fn a_hit_brings_the_tools_back_and_forgets_the_misses() {
        let health = DrawHealth::new(true);
        health.observe(false);
        health.observe(false);
        assert_eq!(health.observe(true), Some(true));
        assert!(health.is_up());
        assert_eq!(health.observe(false), None, "the misses were reset");
        assert!(health.is_up());
    }

    #[test]
    fn a_boot_answer_is_taken_at_once() {
        let health = DrawHealth::new(false);
        assert!(!health.is_up());
        assert_eq!(health.observe(true), Some(true));
    }

    #[test]
    fn only_the_draw_group_depends_on_the_painter() {
        let owner = allowed_groups(Mode::Agent, Role::Owner);

        let up = visible_groups(&owner, DrawStatus::Up);
        assert_eq!(up, owner);

        for status in [DrawStatus::Down, DrawStatus::Off] {
            let visible = visible_groups(&owner, status);
            assert!(!visible.contains(&ToolGroup::Draw), "{status:?}");
            assert_eq!(visible.len(), owner.len() - 1, "{status:?}");
            assert!(visible.contains(&ToolGroup::File), "{status:?}");
        }
    }

    #[tokio::test]
    async fn the_probe_asks_system_stats() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a free port");
        let address = listener.local_addr().expect("the bound address");
        tokio::spawn(async move {
            let router = axum::Router::new().route(
                "/system_stats",
                axum::routing::get(|| async { "{\"system\":{}}" }),
            );
            let _ = axum::serve(listener, router).await;
        });

        let prober = Prober::new(&format!("http://{address}")).expect("a prober");
        assert!(prober.check().await);

        let health = DrawHealth::new(true);
        assert_eq!(prober.probe(&health).await, None);
    }

    #[tokio::test]
    async fn a_port_nobody_listens_on_reads_as_down() {
        let prober = Prober::new("http://127.0.0.1:1").expect("a prober");
        assert!(!prober.check().await);
    }

    #[test]
    fn a_base_url_that_is_not_http_is_refused() {
        let error = Prober::new("127.0.0.1:8188").expect_err("no scheme");
        assert_eq!(
            error.to_string(),
            "comfy base url must start with http:// or https://, got `127.0.0.1:8188`"
        );
    }
}
