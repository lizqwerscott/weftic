//! Retrying deliveries the channel refused.
//!
//! A Router `message` is applied once: the events and reports it answers are
//! covered. If the channel then says no — QQ only allows an active message in a
//! group when that group enabled it, and answers `40034105` otherwise — the
//! reply must not vanish. It is queued and retried by the Router service, which
//! is also where a later inbound message reopens the passive window.

use std::path::PathBuf;

use anyhow::{Result, anyhow};
use tracing::{error, info, warn};

use crate::database::Database;
use crate::database::outbound_outbox::{DeliveryDraft, DeliveryKind, QueuedDelivery};
use crate::ticket::{RouterOutbound, outbound_ref};

/// How many attempts a transient failure gets before it is parked as dead.
pub const MAX_ATTEMPTS: i64 = 6;

/// How long a refused delivery keeps waiting for the chat to allow it. A group
/// that never reopens its window would otherwise retry forever.
pub const NO_PERMISSION_TTL: i64 = 24 * 60 * 60 * 1000;

/// Why a send failed, which decides how soon to retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// The group has not enabled active messages (QQ `40034105`), or the
    /// passive reply handle is invalid (`40034024`). Waiting is what helps: the
    /// next inbound message opens a new window.
    NoPermission,
    /// Network, rate limit, server error: retry soon.
    Transient,
    /// Retrying cannot help (the conversation or the file is gone).
    Fatal,
}

impl FailureKind {
    /// First retry delay, and the cap for later attempts.
    pub(crate) fn backoff(self, attempts: i64) -> i64 {
        let attempt = attempts.clamp(1, 8) as u32;
        let seconds: i64 = match self {
            Self::NoPermission => 300,
            Self::Transient => 15 * i64::from(1u32 << (attempt - 1).min(5)),
            Self::Fatal => 0,
        };
        seconds.saturating_mul(1000)
    }
}

/// Classify a send failure by what the channel said.
pub fn failure_kind(error: &anyhow::Error) -> FailureKind {
    let text = format!("{error:#}");
    if text.contains("40034105") || text.contains("40034024") {
        FailureKind::NoPermission
    } else if text.contains("does not exist")
        || text.contains("unknown channel")
        || text.contains("has no outbound sender")
        || text.contains("is not a chat")
        || text.contains("cannot send files")
    {
        FailureKind::Fatal
    } else {
        FailureKind::Transient
    }
}

/// What a queued delivery carries.
pub enum Delivery {
    Text(String),
    File {
        path: PathBuf,
        caption: Option<String>,
    },
}

/// Queue a reply the channel refused, so the Router service retries it.
#[allow(clippy::too_many_arguments)]
pub async fn queue(
    database: &Database,
    conversation_id: &str,
    thread_id: Option<&str>,
    reply_key: Option<&str>,
    delivery: &Delivery,
    report_ids: &[String],
    question_ids: &[String],
    idempotency_key: Option<&str>,
    now: i64,
    error: &anyhow::Error,
) -> Result<()> {
    let kind = failure_kind(error);
    let (delivery_kind, text, path, caption) = match delivery {
        Delivery::Text(text) => (DeliveryKind::Text, Some(text.as_str()), None, None),
        Delivery::File { path, caption } => (
            DeliveryKind::File,
            None,
            Some(path.display().to_string()),
            caption.as_deref(),
        ),
    };
    let delay = kind.backoff(1);
    let last_error = format!("{error:#}");
    let path = path.as_deref();
    let queued = database
        .enqueue_outbound(DeliveryDraft {
            conversation_id,
            thread_id,
            reply_key,
            kind: delivery_kind,
            text,
            path,
            caption,
            report_ids,
            question_ids,
            idempotency_key,
            attempts: 0,
            next_attempt_at: now.saturating_add(delay),
            last_error: Some(&last_error),
            now,
        })
        .await?;
    match queued {
        Some(_) => warn!(
            target: "outbound",
            "conversation {conversation_id} refused the {} delivery ({kind:?}), retrying in {}s: {last_error}",
            delivery_kind.as_str(),
            delay / 1000
        ),
        None => info!(
            target: "outbound",
            "conversation {conversation_id} already has a queued reply for the same report"
        ),
    }
    Ok(())
}

/// Send every due delivery once. Returns how many were delivered.
pub async fn flush(
    database: &Database,
    outbound: &dyn RouterOutbound,
    limit: usize,
    now: i64,
) -> Result<usize> {
    let due = database.due_outbound(now, limit).await?;
    let mut delivered = 0;
    for row in due {
        match attempt(database, outbound, &row, now).await {
            Ok(()) => delivered += 1,
            Err(error) => {
                let kind = failure_kind(&error);
                let text = format!("{error:#}");
                // A refusal is not the delivery's fault: it waits for the window
                // to reopen, so it expires by age rather than by attempt count.
                let expired = match kind {
                    FailureKind::Fatal => true,
                    FailureKind::NoPermission => {
                        now.saturating_sub(row.created_at) >= NO_PERMISSION_TTL
                    }
                    FailureKind::Transient => row.attempts + 1 >= MAX_ATTEMPTS,
                };
                if expired {
                    database.mark_outbound_dead(row.id, &text, now).await?;
                    error!(
                        target: "outbound",
                        "parking queued {} delivery {} to {} as dead after {} attempt(s); reports [{}], questions [{}]: {text}",
                        row.kind.as_str(),
                        row.id,
                        row.conversation_id,
                        row.attempts + 1,
                        row.report_ids.join(", "),
                        row.question_ids.join(", ")
                    );
                } else {
                    let delay = kind.backoff(row.attempts + 1);
                    database
                        .mark_outbound_retry(row.id, &text, now.saturating_add(delay))
                        .await?;
                    warn!(
                        target: "outbound",
                        "the queued {} delivery to {} failed again ({kind:?}), retrying in {}s: {text}",
                        row.kind.as_str(),
                        row.conversation_id,
                        delay / 1000
                    );
                }
            }
        }
    }
    Ok(delivered)
}

fn file_message_text(caption: Option<&str>) -> String {
    match caption.map(str::trim).filter(|caption| !caption.is_empty()) {
        Some(caption) => format!("[file] {caption}"),
        None => "[file]".to_string(),
    }
}

async fn attempt(
    database: &Database,
    outbound: &dyn RouterOutbound,
    row: &QueuedDelivery,
    now: i64,
) -> Result<()> {
    let sent = match row.kind {
        DeliveryKind::Text => {
            let text = row
                .text
                .as_deref()
                .ok_or_else(|| anyhow!("queued text delivery {} has no text", row.id))?;
            outbound
                .send_reply(&row.conversation_id, text, row.reply_key.as_deref())
                .await?
        }
        DeliveryKind::File => {
            let path = row
                .path
                .as_deref()
                .ok_or_else(|| anyhow!("queued file delivery {} has no path", row.id))?;
            outbound
                .send_file(
                    &row.conversation_id,
                    std::path::Path::new(path),
                    row.caption.as_deref(),
                )
                .await?
        }
    };
    let reference_id = sent.ref_key.clone().unwrap_or_else(|| sent.id.clone());
    let reference = outbound_ref(
        &row.conversation_id,
        &reference_id,
        row.thread_id.as_deref(),
        now,
    )?;
    let (kind, text) = match row.kind {
        DeliveryKind::Text => (
            "message",
            row.text.as_deref().unwrap_or_default().to_string(),
        ),
        DeliveryKind::File => ("file", file_message_text(row.caption.as_deref())),
    };
    database
        .save_message_ref_and_thread_outbound(&reference, kind, &text)
        .await?;
    for report_id in &row.report_ids {
        database
            .mark_report_relayed(report_id, &sent.id, now)
            .await?;
    }
    for question_id in &row.question_ids {
        if !database
            .mark_question_asked(question_id, &reference_id)
            .await?
        {
            warn!(
                target: "outbound",
                "question {question_id} was no longer open when its message was retried"
            );
        }
    }
    database.mark_outbound_sent(row.id, now).await?;
    info!(
        target: "outbound",
        "queued {} delivery to {} delivered after {} retry(ies)",
        row.kind.as_str(),
        row.conversation_id,
        row.attempts
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use anyhow::anyhow;

    use super::*;
    use crate::channel::sender::SentMessage;
    use crate::ticket::outbound::OutboundFuture;
    use crate::ticket::{Conversation, ConversationKind, RouterOutbound};

    /// The outbox records a message ref, which needs the Conversation to exist.
    async fn database() -> Database {
        let database = Database::in_memory().await.unwrap();
        let conversation = Conversation::new(
            "conv:1",
            "telegram",
            "bot",
            "-100",
            ConversationKind::Group,
            "chat:-100",
            1,
        )
        .unwrap();
        database.save_conversation(&conversation).await.unwrap();
        database
    }

    /// Fails the first `failures` sends with `error`, then succeeds.
    struct FlakyOutbound {
        failures: AtomicUsize,
        error: String,
        sent: Mutex<Vec<String>>,
    }

    impl FlakyOutbound {
        fn new(failures: usize, error: &str) -> Self {
            Self {
                failures: AtomicUsize::new(failures),
                error: error.to_string(),
                sent: Mutex::new(Vec::new()),
            }
        }

        fn sent(&self) -> Vec<String> {
            self.sent.lock().unwrap().clone()
        }
    }

    impl RouterOutbound for FlakyOutbound {
        fn send<'a>(
            &'a self,
            _conversation_id: &'a str,
            text: &'a str,
        ) -> OutboundFuture<'a, Result<SentMessage>> {
            Box::pin(async move {
                if self.failures.load(Ordering::SeqCst) > 0 {
                    self.failures.fetch_sub(1, Ordering::SeqCst);
                    return Err(anyhow!("{}", self.error));
                }
                self.sent.lock().unwrap().push(text.to_string());
                Ok(SentMessage::new(format!("m-{text}")))
            })
        }
    }

    #[tokio::test]
    async fn a_refused_message_is_retried_and_then_delivered() {
        let database = database().await;
        let outbound = FlakyOutbound::new(0, "");
        let error = anyhow!(r#"qq api returned 400 Bad Request: {{"code":40034105}}"#);
        queue(
            &database,
            "conv:1",
            None,
            None,
            &Delivery::Text("画好了。".to_string()),
            &[],
            &[],
            None,
            1_000,
            &error,
        )
        .await
        .unwrap();
        assert_eq!(database.pending_outbound_count().await.unwrap(), 1);
        assert_eq!(flush(&database, &outbound, 10, 1_000).await.unwrap(), 0);
        assert_eq!(
            flush(&database, &outbound, 10, 1_000 + 300_000)
                .await
                .unwrap(),
            1
        );
        assert_eq!(outbound.sent(), vec!["画好了。".to_string()]);
        assert_eq!(database.pending_outbound_count().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn a_failed_retry_waits_for_its_next_window() {
        let database = database().await;
        let outbound = FlakyOutbound::new(1, "network unreachable");
        let error = anyhow!("network unreachable");
        queue(
            &database,
            "conv:1",
            None,
            None,
            &Delivery::Text("hi".to_string()),
            &[],
            &[],
            None,
            1_000,
            &error,
        )
        .await
        .unwrap();
        let due_at = 1_000 + 15_000;
        assert_eq!(flush(&database, &outbound, 10, due_at).await.unwrap(), 0);
        assert_eq!(database.pending_outbound_count().await.unwrap(), 1);
        assert_eq!(
            flush(&database, &outbound, 10, due_at + 30_000)
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn a_delivery_that_can_never_succeed_is_parked_as_dead() {
        let database = database().await;
        let outbound = FlakyOutbound::new(usize::MAX, "boom");
        let error = anyhow!("boom");
        queue(
            &database,
            "conv:1",
            None,
            None,
            &Delivery::Text("hi".to_string()),
            &[],
            &[],
            None,
            1_000,
            &error,
        )
        .await
        .unwrap();
        let mut at = 1_000 + 15_000;
        for _ in 0..MAX_ATTEMPTS {
            flush(&database, &outbound, 10, at).await.unwrap();
            at += 3_600_000;
        }
        assert_eq!(database.pending_outbound_count().await.unwrap(), 0);
        assert!(database.due_outbound(at, 10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_refused_delivery_waits_for_the_window_instead_of_dying() {
        let database = database().await;
        let outbound = FlakyOutbound::new(usize::MAX, r#"{"code":40034105}"#);
        let error = anyhow!(r#"qq api returned 400 Bad Request: {{"code":40034105}}"#);
        queue(
            &database,
            "conv:1",
            None,
            None,
            &Delivery::Text("画好了。".to_string()),
            &[],
            &[],
            None,
            1_000,
            &error,
        )
        .await
        .unwrap();
        // Well past MAX_ATTEMPTS: a refusal is not the delivery's fault.
        let mut at = 1_000;
        for _ in 0..MAX_ATTEMPTS * 2 {
            at += 300_000;
            assert_eq!(flush(&database, &outbound, 10, at).await.unwrap(), 0);
        }
        assert_eq!(database.pending_outbound_count().await.unwrap(), 1);
        // A day of refusals is enough.
        assert_eq!(
            flush(&database, &outbound, 10, 1_000 + NO_PERMISSION_TTL)
                .await
                .unwrap(),
            0
        );
        assert_eq!(database.pending_outbound_count().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn an_inbound_message_expedites_the_waiting_delivery() {
        let database = database().await;
        let outbound = FlakyOutbound::new(0, "");
        let error = anyhow!(r#"qq api returned 400 Bad Request: {{"code":40034105}}"#);
        queue(
            &database,
            "conv:1",
            None,
            None,
            &Delivery::Text("画好了。".to_string()),
            &[],
            &[],
            None,
            1_000,
            &error,
        )
        .await
        .unwrap();
        assert_eq!(flush(&database, &outbound, 10, 1_000).await.unwrap(), 0);
        // The user speaks again: the window is open now, not in five minutes.
        assert_eq!(
            database.expedite_outbound("conv:1", 2_000).await.unwrap(),
            1
        );
        assert_eq!(flush(&database, &outbound, 10, 2_000).await.unwrap(), 1);
        assert_eq!(outbound.sent(), vec!["画好了。".to_string()]);
    }

    #[test]
    fn a_missing_conversation_is_fatal_but_a_platform_refusal_is_not() {
        assert_eq!(
            failure_kind(&anyhow!("conversation conv:1 does not exist")),
            FailureKind::Fatal
        );
        assert_eq!(
            failure_kind(&anyhow!("qq api returned 40034105")),
            FailureKind::NoPermission
        );
        assert_eq!(
            failure_kind(&anyhow!("connection reset")),
            FailureKind::Transient
        );
    }
}
