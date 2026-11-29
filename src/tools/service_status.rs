//! One read-only view of the local services the gateway depends on.
//!
//! The system prompt used to carry a snapshot of the painter's state. That
//! snapshot went stale between turns and, worse, the model sometimes kept
//! repeating an older snapshot it had read in its own history. A tool the
//! model can call on demand gives it the same answer the catalog uses, with
//! no prompt branch to fall out of date.

use std::sync::Arc;

use anyhow::{Result, anyhow};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::draw::health::DrawHealth;
use crate::permissions::ToolGroup;

use super::{Tool, ToolContext};

const SERVICES: [&str; 3] = ["draw", "sandbox", "database"];

#[derive(Deserialize)]
pub struct ServiceStatusArgs {
    /// One service to check; all three when omitted.
    service: Option<String>,
}

struct DrawProbe {
    health: Arc<DrawHealth>,
    base_url: String,
}

/// Read-only diagnostics for the dependencies this process actually owns.
pub struct ServiceStatusTool {
    draw: Option<DrawProbe>,
}

impl ServiceStatusTool {
    /// draw is None when [draw] is closed; the tool then reports the
    /// capability as disabled instead of inventing a stopped service.
    pub fn new(draw: Option<(Arc<DrawHealth>, String)>) -> Self {
        Self {
            draw: draw.map(|(health, base_url)| DrawProbe { health, base_url }),
        }
    }

    fn draw_entry(&self) -> Entry {
        let Some(probe) = &self.draw else {
            return Entry {
                name: "draw",
                status: "disabled",
                detail: "[draw] is not enabled on this gateway, so there is no painter to check."
                    .to_string(),
            };
        };

        let up = probe.health.is_up();
        let detail = if up {
            format!(
                "ComfyUI at {} is answering its health probe; drawing tools are available to sessions that may draw.",
                probe.base_url
            )
        } else {
            format!(
                "ComfyUI at {} is not answering /system_stats; drawing tools are hidden from every session.",
                probe.base_url
            )
        };

        Entry {
            name: "draw",
            status: if up { "up" } else { "down" },
            detail,
        }
    }

    fn sandbox_entry() -> Entry {
        match crate::sandbox::bwrap() {
            Some(path) => Entry {
                name: "sandbox",
                status: "up",
                detail: format!(
                    "bubblewrap found at {}; Exec tools will sandbox bash with it.",
                    path.display()
                ),
            },
            None => Entry {
                name: "sandbox",
                status: "down",
                detail: "bubblewrap (bwrap) was not found via WEFTIC_BWRAP or PATH; bash refuses to run on this host."
                    .to_string(),
            },
        }
    }

    async fn database_entry(ctx: &ToolContext) -> Entry {
        let Some(database) = &ctx.db else {
            return Entry {
                name: "database",
                status: "unavailable",
                detail: "no database is wired into this session.".to_string(),
            };
        };

        match database.ping().await {
            Ok(()) => Entry {
                name: "database",
                status: "up",
                detail: "SQLite answered SELECT 1.".to_string(),
            },
            Err(error) => Entry {
                name: "database",
                status: "down",
                detail: format!("SQLite did not answer: {error:#}"),
            },
        }
    }
}

impl Tool for ServiceStatusTool {
    type Args = ServiceStatusArgs;
    const NAME: &'static str = "service_status";
    const GROUP: ToolGroup = ToolGroup::Diagnostics;

    fn description(&self) -> &str {
        "Check the local services this gateway depends on: draw (ComfyUI), sandbox (bubblewrap, required by bash), and database (SQLite). Omit service to check all three. Read-only: it never starts, stops, or restarts anything, and it does not call arbitrary URLs. The draw answer is the same health probe that decides whether drawing tools are in the catalog, refreshed every 15 seconds; it is not a fresh render test. The sandbox answer only says whether the bwrap binary was found, not whether a trial sandbox starts."
    }

    fn system_description(&self) -> &str {
        "Use service_status before promising or refusing a service-dependent action, especially drawing. It reports only draw, sandbox, and database; model providers and chat channels are not probed. A draw status of disabled means [draw] is off on this gateway; down means it is configured but not answering. The sandbox check only means the bwrap binary is installed. Do not infer a service's state from earlier conversation or from whether a tool appears in your catalog."
    }

    fn parameters(&self) -> Value {
        json!({
          "type": "object",
          "properties": {
            "service": {
              "type": "string",
              "enum": ["draw", "sandbox", "database"],
              "description": "One service to check. Omit to check all three."
            }
          },
          "additionalProperties": false
        })
    }

    fn call<'a>(
        &'a self,
        args: Self::Args,
        ctx: ToolContext,
    ) -> super::BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let requested = requested_service(args.service.as_deref())?;
            let mut services = Vec::new();

            if requested.is_none_or(|name| name == "draw") {
                services.push(self.draw_entry());
            }
            if requested.is_none_or(|name| name == "sandbox") {
                services.push(Self::sandbox_entry());
            }
            if requested.is_none_or(|name| name == "database") {
                services.push(Self::database_entry(&ctx).await);
            }

            let services: Vec<Value> = services.iter().map(Entry::json).collect();
            Ok(json!({ "services": services }).to_string())
        })
    }
}

fn requested_service(raw: Option<&str>) -> Result<Option<&'static str>> {
    match raw {
        None => Ok(None),
        Some(name) => SERVICES
            .iter()
            .copied()
            .find(|candidate| *candidate == name)
            .map(Some)
            .ok_or_else(|| {
                anyhow!("unknown service '{name}'; expected draw, sandbox, or database")
            }),
    }
}

struct Entry {
    name: &'static str,
    status: &'static str,
    detail: String,
}

impl Entry {
    fn json(&self) -> Value {
        json!({ "name": self.name, "status": self.status, "detail": self.detail })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::Database;
    use crate::tools::test_context;

    async fn context() -> ToolContext {
        let mut ctx = test_context();
        ctx.db = Some(Arc::new(Database::in_memory().await.unwrap()));
        ctx
    }

    async fn report(tool: &ServiceStatusTool, service: Option<&str>, ctx: ToolContext) -> Value {
        let text = tool
            .call(
                ServiceStatusArgs {
                    service: service.map(str::to_string),
                },
                ctx,
            )
            .await
            .unwrap();
        serde_json::from_str(&text).unwrap()
    }

    #[tokio::test]
    async fn all_three_services_are_reported() {
        let value = report(&ServiceStatusTool::new(None), None, context().await).await;
        let services = value["services"].as_array().unwrap();

        assert_eq!(services.len(), 3);
        assert_eq!(services[0]["name"].as_str(), Some("draw"));
        assert_eq!(services[0]["status"].as_str(), Some("disabled"));
        assert_eq!(
            services[0]["detail"].as_str(),
            Some("[draw] is not enabled on this gateway, so there is no painter to check.")
        );
        assert_eq!(services[1]["name"].as_str(), Some("sandbox"));
        assert!(matches!(
            services[1]["status"].as_str(),
            Some("up" | "down")
        ));
        assert_eq!(services[2]["name"].as_str(), Some("database"));
        assert_eq!(services[2]["status"].as_str(), Some("up"));
        assert_eq!(
            services[2]["detail"].as_str(),
            Some("SQLite answered SELECT 1.")
        );
    }

    #[tokio::test]
    async fn a_named_service_filters_the_report() {
        let value = report(
            &ServiceStatusTool::new(None),
            Some("database"),
            context().await,
        )
        .await;
        let services = value["services"].as_array().unwrap();

        assert_eq!(services.len(), 1);
        assert_eq!(services[0]["name"].as_str(), Some("database"));
    }

    #[tokio::test]
    async fn an_unknown_service_is_rejected() {
        let error = ServiceStatusTool::new(None)
            .call(
                ServiceStatusArgs {
                    service: Some("redis".to_string()),
                },
                context().await,
            )
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "unknown service 'redis'; expected draw, sandbox, or database"
        );
    }

    #[tokio::test]
    async fn the_draw_status_comes_from_the_shared_health_probe() {
        let health = Arc::new(DrawHealth::new(true));
        let tool =
            ServiceStatusTool::new(Some((health.clone(), "http://127.0.0.1:8188".to_string())));

        let value = report(&tool, Some("draw"), context().await).await;
        assert_eq!(value["services"][0]["status"].as_str(), Some("up"));
        assert!(
            value["services"][0]["detail"]
                .as_str()
                .unwrap()
                .contains("answering its health probe")
        );

        health.observe(false);
        health.observe(false);
        let value = report(&tool, Some("draw"), context().await).await;
        assert_eq!(value["services"][0]["status"].as_str(), Some("down"));
        assert!(
            value["services"][0]["detail"]
                .as_str()
                .unwrap()
                .contains("not answering /system_stats")
        );
    }

    #[tokio::test]
    async fn a_session_without_a_database_says_so() {
        let mut ctx = test_context();
        ctx.db = None;
        let value = report(&ServiceStatusTool::new(None), Some("database"), ctx).await;
        let service = &value["services"][0];

        assert_eq!(service["name"].as_str(), Some("database"));
        assert_eq!(service["status"].as_str(), Some("unavailable"));
        assert_eq!(
            service["detail"].as_str(),
            Some("no database is wired into this session.")
        );
    }
}
