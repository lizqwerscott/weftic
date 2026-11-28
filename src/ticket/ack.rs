//! Sending the Router's durable acknowledgements.
//!
//! The database row is written while applying attach/dispatch; the network
//! send happens here. A successful send records the same outbound message_ref
//! as any other bot message. A failed send leaves the row queued, so the
//! Router service retries it without replaying the action.

use anyhow::Result;
use tracing::warn;

use crate::database::Database;
use crate::ticket::RouterOutbound;
use crate::ticket::decision_runtime::send_and_record;

/// Send at most limit pending acknowledgements. A send failure is recorded on
/// the row and does not fail the whole sweep.
pub async fn flush_pending_acks(
    database: &Database,
    outbound: &dyn RouterOutbound,
    limit: usize,
    now: i64,
) -> Result<usize> {
    let acks = database.pending_acks(limit).await?;
    let mut sent = 0;
    for ack in acks {
        match send_and_record(
            database,
            outbound,
            &ack.conversation_id,
            &ack.text,
            ack.thread_id.as_deref(),
            now,
        )
        .await
        {
            Ok(message_id) => {
                database.mark_ack_sent(&ack.id, &message_id, now).await?;
                sent += 1;
            }
            Err(error) => {
                let message = format!("{error:#}");
                warn!(
                    target: "ticket_router",
                    "acknowledgement {} for trigger {} failed: {message}",
                    ack.id,
                    ack.trigger_id
                );
                database.mark_ack_failed(&ack.id, &message).await?;
            }
        }
    }
    Ok(sent)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use anyhow::bail;

    use super::*;
    use crate::channel::sender::SentMessage;
    use crate::database::router_acks::AckDraft;
    use crate::ticket::outbound::OutboundFuture;
    use crate::ticket::{Conversation, ConversationKind};

    struct FlakyOutbound {
        fail: AtomicBool,
    }

    impl RouterOutbound for FlakyOutbound {
        fn send<'a>(
            &'a self,
            _conversation_id: &'a str,
            _text: &'a str,
        ) -> OutboundFuture<'a, Result<SentMessage>> {
            Box::pin(async move {
                if self.fail.load(Ordering::SeqCst) {
                    bail!("channel is offline")
                }
                Ok(SentMessage::new("msg:ack"))
            })
        }
    }

    #[tokio::test]
    async fn a_failed_acknowledgement_is_retried_without_replaying_the_action() {
        let database = Database::in_memory().await.unwrap();
        database
            .save_conversation(
                &Conversation::new(
                    "conv:1",
                    "webui",
                    "local",
                    "1",
                    ConversationKind::Dm,
                    "dm:owner",
                    10,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        database
            .enqueue_ack(AckDraft {
                trigger_id: "trig:1",
                ticket_id: "ticket:1",
                conversation_id: "conv:1",
                thread_id: None,
                text: "On it.",
                now: 10,
            })
            .await
            .unwrap();

        let outbound = FlakyOutbound {
            fail: AtomicBool::new(true),
        };
        assert_eq!(
            flush_pending_acks(&database, &outbound, 20, 20)
                .await
                .unwrap(),
            0
        );
        let pending = database.pending_acks(20).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].attempts, 1);

        outbound.fail.store(false, Ordering::SeqCst);
        assert_eq!(
            flush_pending_acks(&database, &outbound, 20, 30)
                .await
                .unwrap(),
            1
        );
        assert!(database.pending_acks(20).await.unwrap().is_empty());
    }
}
