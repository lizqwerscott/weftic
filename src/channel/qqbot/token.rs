//! QQ Open Platform app token: fetch it, cache it, and refresh it before the
//! deadline.
//!
//! The token endpoint takes the app id plus the client secret and hands back a
//! short-lived bearer token. Every gateway handshake and every REST call needs
//! one, and reconnects can be frequent, so the value is cached and replaced once
//! instead of per request.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio::time::Instant;

const TOKEN_URL: &str = "https://bots.qq.com/app/getAppAccessToken";
/// Refresh this long before the advertised expiry so an in-flight request never
/// races the deadline.
const REFRESH_MARGIN: Duration = Duration::from_secs(60);
/// The endpoint has been seen answering a TTL of zero; never trust anything
/// below this.
const MIN_TTL: Duration = Duration::from_secs(10);
const DEFAULT_TTL_SECS: u64 = 7200;

struct Cached {
    token: String,
    expires_at: Instant,
}

/// Serializes refreshes and caches the result, so a reconnect storm costs at
/// most one token request.
pub struct TokenManager {
    app_id: String,
    client_secret: String,
    http: reqwest::Client,
    cached: Mutex<Option<Cached>>,
}

impl TokenManager {
    pub fn new(app_id: impl Into<String>, client_secret: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            app_id: app_id.into(),
            client_secret: client_secret.into(),
            http: reqwest::Client::new(),
            cached: Mutex::new(None),
        })
    }

    /// A valid token, fetching a new one when the cache is empty or due.
    pub async fn access_token(&self) -> Result<String> {
        let mut cached = self.cached.lock().await;

        if let Some(entry) = cached.as_ref()
            && entry.expires_at > Instant::now()
        {
            return Ok(entry.token.clone());
        }

        let (token, ttl) = self.fetch().await?;
        *cached = Some(Cached {
            token: token.clone(),
            expires_at: Instant::now() + ttl,
        });

        Ok(token)
    }

    /// Forget the cached token: the gateway rejected it with close code 4004.
    pub async fn invalidate(&self) {
        *self.cached.lock().await = None;
    }

    async fn fetch(&self) -> Result<(String, Duration)> {
        let response = self
            .http
            .post(TOKEN_URL)
            .json(&json!({
                "appId": self.app_id,
                "clientSecret": self.client_secret,
            }))
            .send()
            .await
            .context("requesting a qq app token")?;

        let status = response.status();
        let body = response
            .text()
            .await
            .context("reading the qq app token response")?;

        if !status.is_success() {
            return Err(anyhow!("qq app token request returned {status}: {body}"));
        }

        let payload: Value =
            serde_json::from_str(&body).context("decoding the qq app token response")?;

        let token = payload
            .get("access_token")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("qq app token response has no `access_token`: {payload}"))?;

        let ttl = ttl_seconds(payload.get("expires_in"));

        Ok((token.to_string(), ttl))
    }
}

/// How long a freshly issued token is usable. `expires_in` arrives as a
/// number in some deployments and as a string in others; anything else is
/// treated as the default TTL.
fn ttl_seconds(value: Option<&Value>) -> Duration {
    let seconds = match value {
        Some(Value::Number(number)) => number.as_u64(),
        Some(Value::String(text)) => text.trim().parse::<u64>().ok(),
        _ => None,
    }
    .unwrap_or(DEFAULT_TTL_SECS);

    Duration::from_secs(seconds)
        .saturating_sub(REFRESH_MARGIN)
        .max(MIN_TTL)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_expiry_is_seconds() {
        assert_eq!(ttl_seconds(Some(&json!(7200))), Duration::from_secs(7140));
    }

    #[test]
    fn string_expiry_is_accepted() {
        assert_eq!(ttl_seconds(Some(&json!("600"))), Duration::from_secs(540));
    }

    #[test]
    fn a_missing_expiry_uses_the_default() {
        assert_eq!(ttl_seconds(None), Duration::from_secs(7140));
    }

    #[test]
    fn a_zero_expiry_never_caches_below_the_floor() {
        assert_eq!(ttl_seconds(Some(&json!(0))), MIN_TTL);
    }

    #[test]
    fn an_unparsable_expiry_uses_the_default() {
        assert_eq!(ttl_seconds(Some(&json!("soon"))), Duration::from_secs(7140));
    }
}
