//! Reply self-evaluation: after the router actually sent a message on a
//! judge-admitted turn, score that reply against the conversation.
//!
//! The result is calibration data (`reply_evaluations`), never a decision the
//! runtime waits on. Every failure is ignored.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use genai::chat::{ChatMessage, ChatRequest, ChatStreamEvent};
use serde::Deserialize;
use tracing::debug;

use crate::config::model_provider::ChatModel;
use crate::config::reply_decision::ReplyDecisionConfig;
use crate::database::events::EventRecord;

const SYSTEM_PROMPT: &str = "\
你是一个回复质量评估器。只评估已经发出的回复是否贴合当前对话，不重写回复。

评分标准（0 到 1）：
- 1.0：直接回答了当前消息，语气和上下文匹配
- 0.7：基本相关，但略啰嗦、略偏题或漏了关键点
- 0.4：答非所问，或答得太笼统
- 0.0：完全无关、冒犯、或者不该在这一轮说话

只输出严格 JSON，不要代码块，不要多余文字：
{\"score\": 0.8, \"reason\": \"一句话\"}";

#[derive(Debug, Clone, PartialEq)]
pub struct Evaluation {
    pub score: f64,
    pub reason: String,
}

#[derive(Clone)]
pub struct ReplyEvaluator {
    model: Arc<dyn ChatModel>,
    config: ReplyDecisionConfig,
}

impl ReplyEvaluator {
    pub fn new(model: Arc<dyn ChatModel>, config: ReplyDecisionConfig) -> Self {
        Self { model, config }
    }

    /// Score one delivered reply. `None` on any failure (the caller ignores it).
    pub async fn evaluate(
        &self,
        thread: &str,
        recent: &[EventRecord],
        reply: &str,
    ) -> Option<Evaluation> {
        let messages = vec![
            ChatMessage::system(SYSTEM_PROMPT),
            ChatMessage::user(self.prompt(thread, recent, reply)),
        ];
        let call = async {
            let mut stream = self
                .model
                .stream_chat(ChatRequest::from_messages(messages))
                .await?;
            let mut text = String::new();
            while let Some(result) = stream.next().await {
                match result? {
                    ChatStreamEvent::Chunk(chunk) => text.push_str(&chunk.content),
                    ChatStreamEvent::End(end) => {
                        if text.is_empty()
                            && let Some(content) = end.captured_content
                        {
                            text = content.texts().join("");
                        }
                    }
                    _ => {}
                }
            }
            Ok::<String, anyhow::Error>(text)
        };

        let text = match tokio::time::timeout(Duration::from_millis(self.config.timeout_ms), call)
            .await
        {
            Ok(Ok(text)) => text,
            Ok(Err(error)) => {
                debug!(target: "reply", "self-eval call failed: {error:#}");
                return None;
            }
            Err(_) => {
                debug!(target: "reply", "self-eval timed out after {}ms", self.config.timeout_ms);
                return None;
            }
        };

        let Some(evaluation) = parse_evaluation(&text) else {
            debug!(target: "reply", "self-eval returned unparseable text: {text:?}");
            return None;
        };
        Some(evaluation)
    }

    fn prompt(&self, thread: &str, recent: &[EventRecord], reply: &str) -> String {
        let mut out = String::new();
        out.push_str("[bot]\nnames: ");
        if self.config.names.is_empty() {
            out.push_str("(none configured)");
        } else {
            out.push_str(&self.config.names.join(", "));
        }
        out.push_str("\n[thread]\n");
        out.push_str(thread);
        out.push_str("\n[recent]\n");
        if recent.is_empty() {
            out.push_str("(no recent messages)");
        }
        for record in recent {
            let text = record.event.plain_text();
            let text = text.trim();
            let shown: String = text.chars().take(300).collect();
            out.push_str(&format!("m{}: {shown}\n", record.id.0));
        }
        out.push_str("[reply]\n");
        let shown: String = reply.trim().chars().take(1_000).collect();
        out.push_str(&shown);
        out
    }
}

#[derive(Deserialize)]
struct RawEvaluation {
    score: f64,
    #[serde(default)]
    reason: String,
}

fn parse_evaluation(text: &str) -> Option<Evaluation> {
    let start = text.find('{')?;
    let end = text.rfind('}')?;
    let raw: RawEvaluation = serde_json::from_str(&text[start..=end]).ok()?;
    Some(Evaluation {
        score: raw.score.clamp(0.0, 1.0),
        reason: raw.reason,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::model_provider::testing::{ScriptedModel, text_events};

    #[test]
    fn a_fenced_evaluation_is_parsed() {
        let evaluation = parse_evaluation(
            "```json\n{\"score\": 1.4, \"reason\": \"answered the question\"}\n```",
        )
        .unwrap();
        assert_eq!(evaluation.score, 1.0);
        assert_eq!(evaluation.reason, "answered the question");
    }

    #[test]
    fn a_missing_brace_is_rejected() {
        assert!(parse_evaluation("score: 0.8").is_none());
    }

    #[tokio::test]
    async fn the_prompt_carries_the_recent_messages_and_reply() {
        let model = ScriptedModel::text_reply(r#"{"score":0.8,"reason":"fits"}"#);
        let evaluator = ReplyEvaluator::new(
            model.clone(),
            ReplyDecisionConfig {
                names: vec!["铃喵".to_string()],
                ..Default::default()
            },
        );
        let thread = "telegram:-100:group";
        let evaluation = evaluator.evaluate(thread, &[], "在的").await.unwrap();
        assert_eq!(evaluation.score, 0.8);

        let prompt = model.requests()[0].messages[1].content.texts().join("");
        assert!(prompt.contains("铃喵"), "{prompt}");
        assert!(prompt.contains(thread), "{prompt}");
        assert!(prompt.contains("[reply]\n在的"), "{prompt}");
    }

    // Silence the unused helper warning when only the text reply is used.
    #[allow(dead_code)]
    fn _events(text: &str) -> Vec<genai::chat::ChatStreamEvent> {
        text_events(text)
    }
}
