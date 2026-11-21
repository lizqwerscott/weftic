//! The QQ REST API: the endpoints this channel needs, with failures classified
//! as retryable or not so the sender knows whether a repeat can help.

use std::fmt;
use std::sync::Arc;

use anyhow::anyhow;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

use crate::channel::qqbot::msgid::PassiveReply;
use crate::channel::qqbot::token::TokenManager;
use crate::channel::sender::SentMessage;
use crate::channel::{ChannelChatType, DeliveryTarget};

pub const API_BASE: &str = "https://api.sgroup.qq.com";

/// A failed API call. `retryable` marks transport failures and
/// server-side rejections: anything a repeat might survive.
pub struct ApiError {
    pub retryable: bool,
    pub source: anyhow::Error,
}

impl std::fmt::Debug for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiError")
            .field("retryable", &self.retryable)
            .field("source", &format!("{:#}", self.source))
            .finish()
    }
}

impl std::error::Error for ApiError {}

impl ApiError {
    fn transport(source: anyhow::Error) -> Self {
        Self {
            retryable: true,
            source,
        }
    }

    fn rejected(source: anyhow::Error) -> Self {
        Self {
            retryable: false,
            source,
        }
    }

    fn status(status: StatusCode, path: &str, body: &Value) -> Self {
        Self {
            retryable: status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS,
            source: anyhow!("qq api `{path}` returned {status}: {body}"),
        }
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:#}", self.source)
    }
}

pub struct ApiClient {
    http: reqwest::Client,
    token: Arc<TokenManager>,
}

impl ApiClient {
    pub fn new(token: Arc<TokenManager>) -> Arc<Self> {
        Arc::new(Self {
            http: reqwest::Client::new(),
            token,
        })
    }

    pub fn token(&self) -> &TokenManager {
        &self.token
    }

    pub async fn invalidate_token(&self) {
        self.token.invalidate().await;
    }

    /// The one-shot WebSocket URL. It is fetched again for every reconnect.
    pub async fn gateway_url(&self) -> Result<String, ApiError> {
        let value = self.request(Method::GET, "/gateway", None).await?;

        value
            .get("url")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| {
                ApiError::rejected(anyhow!("qq `/gateway` response has no `url`: {value}"))
            })
    }

    /// Post one message: passive when `body` carries a `msg_id`,
    /// active otherwise.
    pub async fn send_message(
        &self,
        target: &DeliveryTarget,
        body: &Value,
    ) -> Result<SentMessage, ApiError> {
        let path = match target.chat_type() {
            ChannelChatType::Group => format!("/v2/groups/{}/messages", target.target_id()),
            ChannelChatType::Direct => format!("/v2/users/{}/messages", target.target_id()),
        };

        let value = self.request(Method::POST, &path, Some(body)).await?;
        let id = value.get("id").and_then(Value::as_str).unwrap_or_default();

        Ok(SentMessage::new(id))
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, ApiError> {
        let token = self
            .token
            .access_token()
            .await
            .map_err(ApiError::transport)?;

        let mut request = self
            .http
            .request(method, format!("{API_BASE}{path}"))
            .header("Authorization", format!("QQBot {token}"));

        if let Some(body) = body {
            request = request.json(body);
        }

        let response = request
            .send()
            .await
            .map_err(|error| ApiError::transport(anyhow!("qq api `{path}`: {error}")))?;

        let status = response.status();
        let bytes = response.bytes().await.map_err(|error| {
            ApiError::transport(anyhow!("reading the qq api response for `{path}`: {error}"))
        })?;

        // Some endpoints answer with no body at all; anything else is JSON.
        let value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
        };

        if status == StatusCode::UNAUTHORIZED {
            self.token.invalidate().await;
        }

        if status.is_success() {
            Ok(value)
        } else {
            Err(ApiError::status(status, path, &value))
        }
    }
}

/// A text message body. With a `PassiveReply` it answers that inbound
/// message inside the window; without one it is a standalone (active) message.
pub fn message_body(content: &str, passive: Option<&PassiveReply>) -> Value {
    let mut body = json!({ "content": content, "msg_type": 0 });

    if let Some(passive) = passive {
        body["msg_id"] = json!(passive.msg_id);
        body["msg_seq"] = json!(passive.msg_seq);
    }

    body
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plain_message_carries_no_passive_fields() {
        assert_eq!(
            message_body("hi", None),
            json!({"content": "hi", "msg_type": 0})
        );
    }

    #[test]
    fn a_passive_message_names_its_inbound_message() {
        let passive = PassiveReply {
            msg_id: "msg-1".to_string(),
            msg_seq: 7,
        };

        assert_eq!(
            message_body("hi", Some(&passive)),
            json!({"content": "hi", "msg_type": 0, "msg_id": "msg-1", "msg_seq": 7})
        );
    }

    #[test]
    fn server_errors_are_retryable() {
        let error = ApiError::status(
            StatusCode::SERVICE_UNAVAILABLE,
            "/gateway",
            &json!({"message": "busy"}),
        );

        assert!(error.retryable);
        assert_eq!(
            error.to_string(),
            "qq api `/gateway` returned 503 Service Unavailable: {\"message\":\"busy\"}"
        );
    }

    #[test]
    fn rate_limits_are_retryable() {
        let error = ApiError::status(StatusCode::TOO_MANY_REQUESTS, "/gateway", &Value::Null);

        assert!(error.retryable);
    }

    #[test]
    fn client_errors_are_not_retryable() {
        let error = ApiError::status(StatusCode::BAD_REQUEST, "/gateway", &Value::Null);

        assert!(!error.retryable);
    }
}
