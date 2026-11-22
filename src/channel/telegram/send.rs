//! Telegram outbound: rich messages, with a plain-text fallback.

use std::sync::Arc;

use anyhow::{Result, anyhow};
use serde_json::Value;

use crate::channel::sender::{BoxedSendFuture, ChannelSender, ReplyAnchor, SentMessage};
use crate::channel::telegram::client::{Envelope, TelegramClient};

pub struct TelegramSender {
    client: Arc<TelegramClient>,
    chat_id: String,
    max_attempts: u32,
}

impl TelegramSender {
    pub fn new(client: Arc<TelegramClient>, chat_id: impl Into<String>, max_attempts: u32) -> Self {
        Self {
            client,
            chat_id: chat_id.into(),
            max_attempts: max_attempts.max(1),
        }
    }

    async fn send_once(
        &self,
        text: &str,
        reply: Option<&ReplyAnchor>,
    ) -> Result<SentMessage, AttemptError> {
        let rich = rich_body(&self.chat_id, text, reply).map_err(AttemptError::rejected)?;
        match self.client.post("sendRichMessage", &rich).await {
            Ok(response) => match parse_sent(&response) {
                Ok(sent) => {
                    tracing::info!(target: "telegram", "sent rich message {}", sent.id);
                    return Ok(sent);
                }
                Err(error) => {
                    tracing::warn!(target: "telegram", "rich send rejected, falling back: {error:#}");
                }
            },
            Err(error) => {
                tracing::warn!(target: "telegram", "rich send failed, falling back: {error:#}");
            }
        }

        // The plain fallback keeps the quote: `sendMessage` documents
        // `reply_parameters`, so a rich endpoint that rejects it must not cost
        // the quote too.
        let sent = match self.send_plain(text, reply).await {
            Ok(sent) => sent,
            Err(error) if reply.is_some_and(|anchor| anchor.quote.is_some()) => {
                // The quote is the suspect: a fragment that is not an exact
                // substring of the original fails the whole send. Keep the
                // anchor, drop the fragment.
                tracing::warn!(
                    target: "telegram",
                    "plain send with a quote failed, retrying with the anchor only: {:#}",
                    error.source
                );

                let stripped = reply.map(ReplyAnchor::without_quote);
                self.send_plain(text, stripped.as_ref()).await?
            }
            Err(error) => return Err(error),
        };

        tracing::info!(target: "telegram", "sent message {}", sent.id);
        Ok(sent)
    }

    async fn send_plain(
        &self,
        text: &str,
        reply: Option<&ReplyAnchor>,
    ) -> Result<SentMessage, AttemptError> {
        let body = plain_body(&self.chat_id, text, reply).map_err(AttemptError::rejected)?;
        let response = self
            .client
            .post("sendMessage", &body)
            .await
            .map_err(AttemptError::transport)?;
        parse_sent(&response).map_err(AttemptError::rejected)
    }

    async fn edit_once(&self, message_id: &str, text: &str) -> Result<(), AttemptError> {
        let rich = rich_edit_body(&self.chat_id, message_id, text);
        match self.client.post("editMessageText", &rich).await {
            Ok(response) => match parse_edited(&response) {
                Ok(()) => {
                    tracing::info!(target: "telegram", "edited rich message {message_id}");
                    return Ok(());
                }
                Err(error) => {
                    tracing::warn!(target: "telegram", "rich edit rejected, falling back: {error:#}");
                }
            },
            Err(error) => {
                tracing::warn!(target: "telegram", "rich edit failed, falling back: {error:#}");
            }
        }

        let plain = plain_edit_body(&self.chat_id, message_id, text);
        let response = self
            .client
            .post("editMessageText", &plain)
            .await
            .map_err(AttemptError::transport)?;
        parse_edited(&response).map_err(AttemptError::rejected)?;
        tracing::info!(target: "telegram", "edited message {message_id}");
        Ok(())
    }
}

impl ChannelSender for TelegramSender {
    fn send_message<'a>(
        &'a self,
        text: &'a str,
        reply: Option<&'a ReplyAnchor>,
    ) -> BoxedSendFuture<'a, Result<SentMessage>> {
        Box::pin(async move {
            let mut attempt = 0;

            loop {
                attempt += 1;
                match self.send_once(text, reply).await {
                    Ok(sent) => return Ok(sent),
                    Err(error) => {
                        tracing::warn!(
                            target: "telegram",
                            "send attempt {attempt}/{} failed: {error}",
                            self.max_attempts
                        );
                        if !error.retryable || attempt >= self.max_attempts {
                            return Err(error.source);
                        }
                    }
                }
            }
        })
    }

    fn edit_message<'a>(
        &'a self,
        message_id: &'a str,
        text: &'a str,
    ) -> BoxedSendFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut attempt = 0;

            loop {
                attempt += 1;
                match self.edit_once(message_id, text).await {
                    Ok(()) => return Ok(()),
                    Err(error) => {
                        tracing::warn!(
                            target: "telegram",
                            "edit attempt {attempt}/{} failed: {error}",
                            self.max_attempts
                        );
                        if !error.retryable || attempt >= self.max_attempts {
                            return Err(error.source);
                        }
                    }
                }
            }
        })
    }
}

/// A failed delivery attempt: `retryable` marks transport-level failures (the
/// request never got an answer), which are worth retrying.
struct AttemptError {
    retryable: bool,
    source: anyhow::Error,
}

impl AttemptError {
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
}

impl std::fmt::Display for AttemptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#}", self.source)
    }
}

fn rich_body(chat_id: &str, text: &str, reply: Option<&ReplyAnchor>) -> Result<serde_json::Value> {
    let mut body = serde_json::json!({ "chat_id": chat_id, "rich_message": { "markdown": text } });
    attach_reply(&mut body, reply)?;

    Ok(body)
}

fn plain_body(chat_id: &str, text: &str, reply: Option<&ReplyAnchor>) -> Result<serde_json::Value> {
    let mut body = serde_json::json!({ "chat_id": chat_id, "text": text });
    attach_reply(&mut body, reply)?;

    Ok(body)
}

/// Both send shapes carry `reply_parameters`; a rich body that dropped it
/// would lose the reply the plain fallback keeps.
fn attach_reply(body: &mut serde_json::Value, reply: Option<&ReplyAnchor>) -> Result<()> {
    let Some(reply) = reply else {
        return Ok(());
    };

    let message_id: i64 = reply
        .key
        .parse()
        .map_err(|_| anyhow!("telegram reply key `{}` is not a message id", reply.key))?;

    let mut parameters = serde_json::json!({
        "message_id": message_id,
        "allow_sending_without_reply": true,
    });

    if let Some(quote) = &reply.quote {
        parameters["quote"] = serde_json::Value::String(quote.clone());
    }

    body["reply_parameters"] = parameters;

    Ok(())
}

fn rich_edit_body(chat_id: &str, message_id: &str, text: &str) -> serde_json::Value {
    serde_json::json!({
        "chat_id": chat_id,
        "message_id": message_id,
        "rich_message": { "markdown": text },
    })
}

fn plain_edit_body(chat_id: &str, message_id: &str, text: &str) -> serde_json::Value {
    serde_json::json!({ "chat_id": chat_id, "message_id": message_id, "text": text })
}

fn parse_sent(body: &str) -> Result<SentMessage> {
    let result = Envelope::<Value>::decode("sendMessage", body)?
        .into_result("sendMessage")?
        .ok_or_else(|| anyhow!("telegram sendMessage returned no result"))?;

    let message_id = result
        .get("message_id")
        .and_then(Value::as_i64)
        .ok_or_else(|| anyhow!("telegram sendMessage response has no message_id"))?;

    Ok(SentMessage::new(message_id.to_string()))
}

fn parse_edited(body: &str) -> Result<()> {
    Envelope::<Value>::decode("editMessageText", body)?.into_result("editMessageText")?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_sent_reads_the_message_id() {
        let sent = parse_sent(r#"{"ok":true,"result":{"message_id":42}}"#).unwrap();

        assert_eq!(sent, SentMessage::new("42"));
    }

    #[test]
    fn parse_sent_rejects_an_error_response() {
        let error =
            parse_sent(r#"{"ok":false,"description":"Bad Request: chat not found"}"#).unwrap_err();

        assert_eq!(
            error.to_string(),
            "telegram sendMessage failed: Bad Request: chat not found"
        );
    }

    #[test]
    fn parse_sent_rejects_a_response_without_a_result() {
        let error = parse_sent(r#"{"ok":true}"#).unwrap_err();

        assert_eq!(error.to_string(), "telegram sendMessage returned no result");
    }

    #[test]
    fn parse_sent_reports_a_non_json_body() {
        let error = parse_sent("<html>502</html>").unwrap_err();

        assert_eq!(
            format!("{error:#}"),
            "decoding telegram sendMessage response: expected value at line 1 column 1"
        );
    }

    #[test]
    fn parse_edited_accepts_an_ok_response() {
        parse_edited(r#"{"ok":true,"result":true}"#).unwrap();
    }

    #[test]
    fn parse_edited_rejects_an_error_response() {
        let error =
            parse_edited(r#"{"ok":false,"description":"message to edit not found"}"#).unwrap_err();

        assert_eq!(
            error.to_string(),
            "telegram editMessageText failed: message to edit not found"
        );
    }

    #[test]
    fn rich_body_wraps_the_text_as_markdown() {
        assert_eq!(
            rich_body("123", "**hi**", None).unwrap(),
            serde_json::json!({"chat_id": "123", "rich_message": {"markdown": "**hi**"}})
        );
    }

    #[test]
    fn plain_body_sends_the_text_as_is() {
        assert_eq!(
            plain_body("123", "**hi**", None).unwrap(),
            serde_json::json!({"chat_id": "123", "text": "**hi**"})
        );
    }

    #[test]
    fn both_send_shapes_carry_the_reply_parameters() {
        let anchor = ReplyAnchor::new("42").with_quote(Some("a fragment".to_string()));

        for body in [
            rich_body("123", "hi", Some(&anchor)).unwrap(),
            plain_body("123", "hi", Some(&anchor)).unwrap(),
        ] {
            assert_eq!(
                body["reply_parameters"],
                serde_json::json!({
                    "message_id": 42,
                    "quote": "a fragment",
                    "allow_sending_without_reply": true,
                })
            );
        }
    }

    #[test]
    fn an_anchor_without_a_quote_leaves_the_quote_out() {
        let body = plain_body("123", "hi", Some(&ReplyAnchor::new("42"))).unwrap();

        assert_eq!(
            body["reply_parameters"],
            serde_json::json!({"message_id": 42, "allow_sending_without_reply": true})
        );
    }

    #[test]
    fn a_non_numeric_reply_key_is_rejected_with_its_text() {
        let error = plain_body("123", "hi", Some(&ReplyAnchor::new("REFIDX_1"))).unwrap_err();

        assert_eq!(
            error.to_string(),
            "telegram reply key `REFIDX_1` is not a message id"
        );
    }

    #[test]
    fn rich_edit_body_targets_a_message() {
        assert_eq!(
            rich_edit_body("123", "42", "**hi**"),
            serde_json::json!({
                "chat_id": "123",
                "message_id": "42",
                "rich_message": {"markdown": "**hi**"},
            })
        );
    }

    #[test]
    fn plain_edit_body_targets_a_message() {
        assert_eq!(
            plain_edit_body("123", "42", "**hi**"),
            serde_json::json!({"chat_id": "123", "message_id": "42", "text": "**hi**"})
        );
    }

    #[test]
    fn transport_failures_are_retryable() {
        let error = AttemptError::transport(anyhow::anyhow!("connection reset"));

        assert!(error.retryable);
        assert_eq!(error.to_string(), "connection reset");
    }

    #[test]
    fn api_rejections_are_not_retryable() {
        let error = AttemptError::rejected(anyhow::anyhow!(
            "telegram sendMessage failed: chat not found"
        ));

        assert!(!error.retryable);
        assert_eq!(
            error.to_string(),
            "telegram sendMessage failed: chat not found"
        );
    }
}
