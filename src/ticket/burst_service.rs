//! The burst ticker.
//!
//! It is intentionally separate from Router and Worker: a burst is a transport
//! window, so its failure does not block routing or execution. A failed flush is
//! retried a bounded number of times; the events remain durable and the burst row
//! keeps the error. A window that can never flush (its events disagree with the
//! conversation's scope) is parked instead of retried every tick.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::time::sleep;
use tracing::{error, info, warn};

use crate::database::Database;
use crate::database::bursts::{BurstSettings, MAX_BURST_FLUSH_ATTEMPTS};
use crate::event::Timestamp;

pub struct BurstService {
    database: Arc<Database>,
    settings: BurstSettings,
    interval: Duration,
    batch_limit: usize,
}

impl BurstService {
    pub fn new(
        database: Arc<Database>,
        settings: BurstSettings,
        tick_ms: u64,
        batch_limit: usize,
    ) -> Self {
        Self {
            database,
            settings,
            interval: Duration::from_millis(tick_ms.max(1)),
            batch_limit: batch_limit.max(1),
        }
    }

    pub async fn run(self: Arc<Self>) {
        info!(
            target: "ticket_burst",
            "burst service started: text_settle={}ms media_settle={}ms max_events={}",
            self.settings.text_settle_ms,
            self.settings.media_settle_ms,
            self.settings.max_events
        );
        loop {
            let now = Timestamp::now().as_millis();
            if let Err(error) = self.run_once_at(now).await {
                warn!(target: "ticket_burst", "burst tick failed: {error:#}");
            }
            sleep(self.interval).await;
        }
    }

    pub async fn run_once_at(&self, now: i64) -> Result<usize> {
        let due = self.database.due_bursts(now, self.batch_limit).await?;
        let mut flushed = 0;
        for burst in due {
            match self.database.record_ingested_burst(&burst.id, now).await {
                Ok(()) => flushed += 1,
                Err(error) => {
                    let attempt = burst.attempts + 1;
                    warn!(
                        target: "ticket_burst",
                        "burst {} failed to flush ({attempt}/{MAX_BURST_FLUSH_ATTEMPTS}): {error:#}",
                        burst.id
                    );
                    if let Err(mark_error) = self
                        .database
                        .mark_burst_error(&burst.id, now, &error.to_string())
                        .await
                    {
                        warn!(
                            target: "ticket_burst",
                            "burst {} could not record its flush error: {mark_error:#}",
                            burst.id
                        );
                    } else if attempt >= MAX_BURST_FLUSH_ATTEMPTS {
                        error!(
                            target: "ticket_burst",
                            "burst {} gave up after {attempt} failed flushes: {error:#}; it stays in the burst console with this error",
                            burst.id
                        );
                    }
                }
            }
        }
        Ok(flushed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::database::events::AppendOutcome;
    use crate::event::{ActorRef, Event, EventId};

    fn event(text: &str) -> Event {
        Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "bot", "-100"),
            ActorRef::new("alice"),
            "1".to_string(),
            text,
        )
    }

    #[tokio::test]
    async fn one_sealed_burst_becomes_one_trigger_per_message() {
        let db = Database::in_memory().await.unwrap();
        let first = event("one");
        let second = event("two");
        let first_id = match db.append_event(&first).await.unwrap() {
            AppendOutcome::Appended(id) | AppendOutcome::Duplicate(id) => id,
        };
        let second_id = match db.append_event(&second).await.unwrap() {
            AppendOutcome::Appended(id) | AppendOutcome::Duplicate(id) => id,
        };
        let settings = BurstSettings {
            text_settle_ms: 1,
            text_hard_cap_ms: 10,
            ..BurstSettings::default()
        };
        let burst = match db
            .append_to_burst(&first, first_id, "chat:-100", true, &settings, 1_000)
            .await
            .unwrap()
        {
            crate::database::bursts::BurstAppend::Buffered { burst_id } => burst_id,
            crate::database::bursts::BurstAppend::NotBurstable => panic!("first"),
        };
        db.append_to_burst(&second, second_id, "chat:-100", false, &settings, 1_001)
            .await
            .unwrap();

        let service = BurstService::new(Arc::new(db.clone()), settings, 250, 20);
        assert_eq!(service.run_once_at(1_002).await.unwrap(), 1);

        let first_trigger = db
            .load_trigger(&format!("trig:{}", first_id.0))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first_trigger.text.as_deref(), Some("one"));
        assert!(first_trigger.addressed);
        assert!(
            first_trigger.meta.get("burst_size").is_none(),
            "a window member is a message of its own, not a merged block"
        );

        let second_trigger = db
            .load_trigger(&format!("trig:{}", second_id.0))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second_trigger.text.as_deref(), Some("two"));
        assert!(!second_trigger.addressed);

        assert_eq!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .event_ids(),
            vec![
                format!("trig:{}", first_id.0),
                format!("trig:{}", second_id.0)
            ],
            "the whole window reaches the Router as one batch"
        );

        let stored = db.load_burst(&burst).await.unwrap().unwrap();
        assert!(stored.flushed_at.is_some());
    }

    #[tokio::test]
    async fn a_missing_burst_is_a_noop() {
        let db = Database::in_memory().await.unwrap();
        let service = BurstService::new(Arc::new(db), BurstSettings::default(), 250, 20);
        assert_eq!(service.run_once_at(1).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn event_id_is_serialisable_in_meta() {
        let id = EventId(7);
        assert_eq!(serde_json::json!(id.0), serde_json::json!(7));
    }
}
