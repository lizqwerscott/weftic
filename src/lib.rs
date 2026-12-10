use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tracing::{info, warn};

use crate::{
    access::AccessPolicy,
    channel::{
        Channel,
        qqbot::{
            api::ApiClient,
            gateway::{DEFAULT_INTENTS, Gateway},
            runtime::QqbotRuntime,
            token::TokenManager,
        },
        registry::ChannelRegistry,
        telegram::{
            client::{BotMe, TelegramClient},
            runtime::TelegramRuntime,
        },
    },
    config::{Config, channel::DEFAULT_MAX_SEND_ATTEMPTS},
};

pub mod access;
pub mod agent_engine;
pub mod budget;
pub mod channel;
pub mod character;
pub mod clock;
pub mod command;
pub mod config;
pub mod context;
pub mod cron_runtime;
pub mod database;
pub mod draw;
pub mod event;
pub mod identity;
pub mod inbound;
pub mod jobs;
pub mod llm;
pub mod media;
pub mod memory;
pub mod migration;
pub mod output;
pub mod people;
pub mod permissions;
pub mod projection;
pub mod reply_eval;
pub mod reply_judge;
pub mod router;
pub mod sandbox;
pub mod schedule;
pub mod scope;
pub mod session;
pub mod skills;
pub mod spill;
pub mod stickers;
pub mod system_prompt;
pub mod thread;
pub mod thread_judge;
pub mod thread_owner;
pub mod ticket;
pub mod tools;
pub mod webui;
pub mod worker;
pub mod workspace;

/// How many times startup tries `getMe`, and the first backoff between
/// tries; later tries double it.
const BOT_DISCOVERY_ATTEMPTS: usize = 3;
const BOT_DISCOVERY_BACKOFF: Duration = Duration::from_secs(1);

/// Fetch the bot identity, riding out a short network or proxy hiccup.
///
/// Startup is the one place where a single failed request ends the process:
/// a proxy that is still coming up, or a DNS answer that has not settled,
/// should not keep the gateway from booting. Each retry logs the full cause,
/// and the last failure keeps it for the caller too.
async fn fetch_bot_me(
    client: &TelegramClient,
    attempts: usize,
    backoff: Duration,
) -> Result<BotMe> {
    let attempts = attempts.max(1);
    let mut delay = backoff;
    let mut attempt = 1;
    loop {
        match client.get_me().await {
            Ok(bot) => return Ok(bot),
            Err(error) if attempt < attempts => {
                warn!(
                    target: "telegram",
                    "getMe failed (attempt {attempt}/{attempts}); retrying in {delay:?}: {error:#}"
                );
                tokio::time::sleep(delay).await;
                delay *= 2;
                attempt += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

pub async fn registry_channels(config: &Config) -> Result<Arc<ChannelRegistry>> {
    let mut registry = ChannelRegistry::new();

    if config.is_channel_enabled("telegram") {
        if let Some(token) = config.channel_token("telegram")? {
            let (attempts, stop_button) = config
                .channels
                .get("telegram")
                .map(|channel| (channel.max_send_attempts, channel.stop_button))
                .unwrap_or((DEFAULT_MAX_SEND_ATTEMPTS, false));
            let client = Arc::new(TelegramClient::new(token));
            let bot = fetch_bot_me(&client, BOT_DISCOVERY_ATTEMPTS, BOT_DISCOVERY_BACKOFF)
                .await
                .context("fetching the telegram bot identity")?;

            let webhook_url = match client.get_webhook_info().await {
                Ok(info) if !info.url.is_empty() => Some(info.url),
                Ok(_) => None,
                Err(error) => {
                    warn!(target: "telegram", "webhook check failed: {error:#}");
                    None
                }
            };

            let report = bot_report(&bot, &config.access, webhook_url.as_deref());
            info!(target: "telegram", "{}", report.overview);
            for warning in &report.warnings {
                warn!(target: "telegram", "{}", warning);
            }

            registry.register(
                Channel::Telegram,
                Arc::new(
                    TelegramRuntime::new(client, "default", bot, attempts)
                        .with_stop_button(stop_button),
                ),
            );
            info!(target: "telegram", "channel registered (account `default`)");
        } else {
            warn!(target: "telegram", "channel enabled but no token configured; skipping");
        }
    }

    if config.is_channel_enabled("qq") {
        if let Some((app_id, app_secret)) = config.channel_credentials("qq")? {
            let (attempts, markdown, api_base) = config
                .channels
                .get("qq")
                .map(|channel| {
                    (
                        channel.max_send_attempts,
                        channel.markdown,
                        channel.api_base.clone(),
                    )
                })
                .unwrap_or((DEFAULT_MAX_SEND_ATTEMPTS, false, None));
            let api = ApiClient::with_base(TokenManager::new(app_id, app_secret), api_base);

            // One discovery call proves the credentials and the network path
            // before the channel is registered.
            api.gateway_url()
                .await
                .context("fetching the qq gateway url")?;

            let gateway = Gateway::new(api.clone(), DEFAULT_INTENTS);
            registry.register(
                Channel::QQ,
                QqbotRuntime::new(api, gateway, "default", attempts, markdown),
            );
            info!(target: "qq", "channel registered (account `default`)");
        } else {
            warn!(
                target: "qq",
                "channel enabled but app_id/app_secret are not configured; skipping"
            );
        }
    }

    Ok(Arc::new(registry))
}

/// The Tier-1 startup self-check: a one-line `getMe` overview plus
/// cross-warnings against the configured access policy and webhook state.
/// Diagnostics only.
struct BotReport {
    overview: String,
    warnings: Vec<String>,
}

fn bot_report(bot: &BotMe, access: &AccessPolicy, webhook_url: Option<&str>) -> BotReport {
    let overview = format!(
        "@{} ({}) — privacy={} · topics={} · can_join_groups={}",
        bot.username.as_deref().unwrap_or("?"),
        bot.id,
        if bot.can_read_all_group_messages {
            "off"
        } else {
            "on"
        },
        if bot.has_topics_enabled { "on" } else { "off" },
        bot.can_join_groups,
    );

    let mut warnings = Vec::new();

    if let Some(url) = webhook_url {
        warnings.push(format!(
            "a webhook is set ({url}): getUpdates long polling will not receive updates — run deleteWebhook"
        ));
    }

    if access.dm_allow.is_empty() && access.groups.is_empty() {
        warnings.push(
            "no entry point configured: `[access]` has neither `dm_allow` nor `[[access.groups]]`, so nobody can reach the bot".to_string(),
        );
    }

    if !access.groups.is_empty() && !bot.can_read_all_group_messages {
        warnings.push(
            "privacy mode is on: only group messages that @ the bot, reply to it, or are /commands are delivered — disable it with BotFather /setprivacy".to_string(),
        );
    }

    if !access.groups.is_empty() && !bot.can_join_groups {
        warnings.push(
            "the bot cannot join groups, so the configured [[access.groups]] entries are unreachable".to_string(),
        );
    }

    if bot.has_topics_enabled {
        warnings.push(
            "topics are enabled (threaded mode), but private-chat topic routing is not implemented yet: all topics share one session (§4.1)".to_string(),
        );
    }

    BotReport { overview, warnings }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::GroupAccess;

    fn bot() -> BotMe {
        BotMe {
            id: 42,
            username: Some("weftic_bot".to_string()),
            ..Default::default()
        }
    }

    fn access(dm_allow: &[&str], groups: &[&str]) -> AccessPolicy {
        AccessPolicy {
            dm_allow: dm_allow.iter().map(|s| s.to_string()).collect(),
            groups: groups
                .iter()
                .map(|id| GroupAccess {
                    id: id.to_string(),
                    deny: vec![],
                    unaddressed: Default::default(),
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn overview_reads_privacy_topics_and_group_flags() {
        let bot = BotMe {
            can_read_all_group_messages: true,
            has_topics_enabled: true,
            can_join_groups: true,
            ..bot()
        };

        assert_eq!(
            bot_report(&bot, &access(&["telegram:1"], &[]), None).overview,
            "@weftic_bot (42) — privacy=off · topics=on · can_join_groups=true"
        );
    }

    #[test]
    fn a_bot_without_a_username_falls_back_to_a_placeholder() {
        let bot = BotMe {
            username: None,
            ..bot()
        };

        assert_eq!(
            bot_report(&bot, &access(&["telegram:1"], &[]), None).overview,
            "@? (42) — privacy=on · topics=off · can_join_groups=false"
        );
    }

    #[test]
    fn a_set_webhook_warns_that_polling_will_not_work() {
        let warnings =
            bot_report(&bot(), &access(&["telegram:1"], &[]), Some("https://x/y")).warnings;

        assert_eq!(
            warnings,
            vec![
                "a webhook is set (https://x/y): getUpdates long polling will not receive updates — run deleteWebhook".to_string(),
            ]
        );
    }

    #[test]
    fn an_empty_access_policy_warns_that_nobody_can_reach_the_bot() {
        let warnings = bot_report(&bot(), &access(&[], &[]), None).warnings;

        assert_eq!(
            warnings,
            vec![
                "no entry point configured: `[access]` has neither `dm_allow` nor `[[access.groups]]`, so nobody can reach the bot".to_string(),
            ]
        );
    }

    #[test]
    fn group_warnings_fire_only_when_groups_are_configured() {
        let bot = bot();

        assert!(
            bot_report(&bot, &access(&["telegram:1"], &[]), None)
                .warnings
                .is_empty()
        );
        assert_eq!(
            bot_report(&bot, &access(&["telegram:1"], &["telegram:-100"]), None).warnings,
            vec![
                "privacy mode is on: only group messages that @ the bot, reply to it, or are /commands are delivered — disable it with BotFather /setprivacy".to_string(),
                "the bot cannot join groups, so the configured [[access.groups]] entries are unreachable".to_string(),
            ]
        );
    }

    #[test]
    fn enabled_topics_warn_about_the_missing_routing() {
        let bot = BotMe {
            has_topics_enabled: true,
            ..bot()
        };

        assert_eq!(
            bot_report(&bot, &access(&["telegram:1"], &[]), None).warnings,
            vec![
                "topics are enabled (threaded mode), but private-chat topic routing is not implemented yet: all topics share one session (§4.1)".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn startup_discovery_retries_get_me_then_succeeds() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let calls = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new().route(
            "/bottoken/getMe",
            axum::routing::get({
                let calls = calls.clone();
                move || {
                    let calls = calls.clone();
                    async move {
                        let attempt = calls.fetch_add(1, Ordering::SeqCst) + 1;
                        if attempt < 3 {
                            (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "boom")
                        } else {
                            (
                                axum::http::StatusCode::OK,
                                r#"{"ok":true,"result":{"id":42,"is_bot":true,"first_name":"x"}}"#,
                            )
                        }
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = TelegramClient::with_base("token", format!("http://{address}"));

        let bot = fetch_bot_me(&client, 3, Duration::from_millis(1))
            .await
            .expect("the third attempt answers");

        assert_eq!(bot.id, 42);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }
}
