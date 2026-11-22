//! The QQ REST API: the endpoints this channel needs, with failures classified
//! as retryable or not so the sender knows whether a repeat can help.

use std::fmt;
use std::sync::Arc;

use anyhow::anyhow;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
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
    base: String,
}

impl ApiClient {
    pub fn new(token: Arc<TokenManager>) -> Arc<Self> {
        Self::with_base(token, None)
    }

    /// `base` overrides the production OpenAPI host; the sandbox uses a
    /// different host, and events only flow through the host they belong to.
    pub fn with_base(token: Arc<TokenManager>, base: Option<String>) -> Arc<Self> {
        Arc::new(Self {
            http: reqwest::Client::new(),
            token,
            base: base.unwrap_or_else(|| API_BASE.to_owned()),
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

    /// Upload bytes and return the `file_info` handle a media message carries.
    /// One-shot only: the platform caps this at 20 MiB.
    pub async fn upload_media(
        &self,
        target: &DeliveryTarget,
        file_type: MediaFileType,
        file_name: &str,
        bytes: &[u8],
    ) -> Result<String, ApiError> {
        let path = match target.chat_type() {
            ChannelChatType::Group => format!("/v2/groups/{}/files", target.target_id()),
            ChannelChatType::Direct => format!("/v2/users/{}/files", target.target_id()),
        };

        let file_data = BASE64.encode(bytes);
        let body = upload_body(file_type, &file_data, file_name);
        let value = self.request(Method::POST, &path, Some(&body)).await?;

        value
            .get("file_info")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| ApiError::rejected(anyhow!("qq `{path}` has no `file_info`: {value}")))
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
            .request(method, format!("{}{path}", self.base))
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

/// The upload classification QQ wants for a file: the `file_type` of the
/// one-shot upload endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaFileType {
    /// `1`: images.
    Image,
    /// `2`: videos.
    Video,
    /// `3`: voice; the platform only accepts silk here.
    Voice,
    /// `4`: everything else, including wav/mp3 audio.
    File,
}

impl MediaFileType {
    fn code(self) -> u8 {
        match self {
            Self::Image => 1,
            Self::Video => 2,
            Self::Voice => 3,
            Self::File => 4,
        }
    }
}

/// The one-shot upload body. QQ wants `file_name` for plain files only.
pub fn upload_body(file_type: MediaFileType, file_data: &str, file_name: &str) -> Value {
    let mut body = json!({
        "file_type": file_type.code(),
        "file_data": file_data,
        "srv_send_msg": false,
    });

    if file_type == MediaFileType::File {
        body["file_name"] = json!(file_name);
    }

    body
}

/// A media message: `msg_type: 7` carries the uploaded `file_info`, and the
/// caption becomes the message text.
pub fn media_message_body(
    file_info: &str,
    caption: Option<&str>,
    passive: Option<&PassiveReply>,
) -> Value {
    let mut body = json!({ "msg_type": 7, "media": { "file_info": file_info } });

    if let Some(caption) = caption {
        body["content"] = json!(caption);
    }

    if let Some(passive) = passive {
        body["msg_id"] = json!(passive.msg_id);
        body["msg_seq"] = json!(passive.msg_seq);
    }

    body
}
/// How one outgoing text message is encoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageFormat {
    /// `msg_type: 0` — plain text.
    Text,
    /// `msg_type: 2` — markdown. Only bots granted markdown may send it.
    Markdown,
}

/// A text message body. With a `PassiveReply` it answers that inbound
/// message inside the window; without one it is a standalone (active) message.
pub fn message_body(content: &str, passive: Option<&PassiveReply>, format: MessageFormat) -> Value {
    let mut body = match format {
        MessageFormat::Text => json!({ "content": content, "msg_type": 0 }),
        MessageFormat::Markdown => json!({ "markdown": { "content": content }, "msg_type": 2 }),
    };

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
            message_body("hi", None, MessageFormat::Text),
            json!({"content": "hi", "msg_type": 0})
        );
    }

    #[test]
    fn a_markdown_message_carries_markdown_instead_of_content() {
        assert_eq!(
            message_body("**hi**", None, MessageFormat::Markdown),
            json!({"markdown": {"content": "**hi**"}, "msg_type": 2})
        );
    }

    #[test]
    fn a_passive_message_names_its_inbound_message() {
        let passive = PassiveReply {
            msg_id: "msg-1".to_string(),
            msg_seq: 7,
        };

        assert_eq!(
            message_body("hi", Some(&passive), MessageFormat::Text),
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

    #[test]
    fn an_image_upload_carries_no_file_name() {
        assert_eq!(
            upload_body(MediaFileType::Image, "aGk=", "x.png"),
            json!({"file_type": 1, "file_data": "aGk=", "srv_send_msg": false})
        );
    }

    #[test]
    fn a_plain_file_upload_names_the_file() {
        assert_eq!(
            upload_body(MediaFileType::File, "aGk=", "a.pdf")["file_name"],
            json!("a.pdf")
        );
    }

    #[test]
    fn a_media_message_carries_the_caption_and_the_reply_window() {
        let passive = PassiveReply {
            msg_id: "msg-1".to_string(),
            msg_seq: 7,
        };

        assert_eq!(
            media_message_body("info-1", Some("look"), Some(&passive)),
            json!({
                "msg_type": 7,
                "media": {"file_info": "info-1"},
                "content": "look",
                "msg_id": "msg-1",
                "msg_seq": 7,
            })
        );
    }

    #[test]
    fn a_captionless_media_message_has_no_content() {
        assert_eq!(
            media_message_body("info-1", None, None),
            json!({"msg_type": 7, "media": {"file_info": "info-1"}})
        );
    }
}
