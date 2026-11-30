//! Wake signals shared by the Ticket runtime producers and consumers.
//!
//! The durable queues remain the source of truth (`router_pending` and
//! `ticket_inputs`). A wake only shortens the time until the next sweep sees a
//! committed row; losing a wake is harmless because the interval poll still
//! runs, and an early wake is harmless because the sweep re-reads the rows.

use std::sync::{Arc, OnceLock};

use tokio::sync::Notify;

/// One wake channel for the Router and one for the Worker scheduler.
pub struct TicketWake {
    notify: Notify,
}

impl TicketWake {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            notify: Notify::new(),
        })
    }

    /// Wake a waiting consumer. The permit is kept when nobody is waiting, so
    /// an event produced between two sweeps is not lost.
    pub fn wake(&self) {
        self.notify.notify_one();
    }

    /// Wait until [`Self::wake`] is called. The caller should still keep the
    /// interval timeout as a fallback.
    pub async fn notified(&self) {
        self.notify.notified().await;
    }
}

static ROUTER: OnceLock<Arc<TicketWake>> = OnceLock::new();
static WORKER: OnceLock<Arc<TicketWake>> = OnceLock::new();

/// The process-wide Router wake. Both the service and every producer use this
/// handle; there is one Router scheduler per gateway process.
pub fn router_wake() -> Arc<TicketWake> {
    ROUTER.get_or_init(TicketWake::new).clone()
}

/// Wake the Router scheduler after committing new `router_pending` work.
pub fn wake_router() {
    router_wake().wake();
}

/// The process-wide Worker wake. The Worker scheduler is also a single
/// process-wide task, so one signal is enough.
pub fn worker_wake() -> Arc<TicketWake> {
    WORKER.get_or_init(TicketWake::new).clone()
}

/// Wake the Worker scheduler after committing new `TicketInput` work or a new
/// Assignment.
pub fn wake_workers() {
    worker_wake().wake();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn a_wake_is_kept_until_a_consumer_arrives() {
        let wake = TicketWake::new();
        wake.wake();
        tokio::time::timeout(Duration::from_millis(50), wake.notified())
            .await
            .expect("a wake before the waiter must still be visible");
    }

    #[tokio::test]
    async fn a_wake_releases_a_waiting_consumer() {
        let wake = TicketWake::new();
        let waiting = wake.clone();
        let consumer = tokio::spawn(async move {
            waiting.notified().await;
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        wake.wake();
        tokio::time::timeout(Duration::from_millis(1000), consumer)
            .await
            .expect("the waiting consumer must be released")
            .expect("consumer task must finish");
    }
}
