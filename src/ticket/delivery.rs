//! How a batch item reaches the Router.
//!
//! In pull mode the Router's prompt is only a header: the scope, a count of the
//! background, and the paths that read it. Every event and every report of the
//! batch is enqueued into the Router session's inbox as its own message instead.
//! The model then reads them one at a time, and a decision may name a card that
//! was steered in while the turn was already running.
//!
//! Delivery is idempotent, not chronological: the inbox keeps one row per
//! `(session_key, source_key)`, so re-driving a batch after a crash never
//! repeats a card that is still queued.

use anyhow::Result;

use crate::database::Database;
use crate::session::inbox::enqueue_keyed;
use crate::ticket::assembler::OPEN_TICKET_LIMIT;
use crate::ticket::prompt::{render_event_card_with_replies, render_report_card};
use crate::ticket::quote::resolve_reply_blocks;
use crate::ticket::router_service::ticket_router_session_key;
use crate::ticket::{Report, RouterBatch, Trigger};

/// The inbox key of one delivered event. A second delivery of the same event is
/// a no-op, whether the first one is still queued or already consumed.
pub fn event_source(event_id: &str) -> String {
    format!("event:{event_id}")
}

/// The inbox key of one delivered report.
pub fn report_source(report_id: &str) -> String {
    format!("report:{report_id}")
}

/// Deliver events as their own messages, in batch order. Each message is the
/// same card the batch prompt used to print, so a decision reads the same fields
/// whichever way the item arrived. Returns how many were actually queued.
pub async fn deliver_events(database: &Database, scope: &str, events: &[Trigger]) -> Result<usize> {
    if events.is_empty() {
        return Ok(0);
    }
    let open = database
        .open_tickets_for_scope(scope, OPEN_TICKET_LIMIT)
        .await?;
    let cards = database.router_event_cards(events).await?;
    let session_key = ticket_router_session_key(scope);
    let now = crate::database::inbox::now_ms();
    let mut queued = 0;
    for event in events {
        let replies =
            resolve_reply_blocks(database, &event.conversation_id, &event.replies()).await?;
        let body = format!(
            "router: event in {scope}\n{}",
            render_event_card_with_replies(event, &open, &cards, &replies, now)
        );
        if enqueue_keyed(
            database,
            session_key.as_str(),
            body,
            event_source(&event.id),
        )
        .await?
        {
            queued += 1;
        }
    }
    Ok(queued)
}

/// Deliver one event as its own message.
pub async fn deliver_event(database: &Database, scope: &str, event: &Trigger) -> Result<bool> {
    Ok(deliver_events(database, scope, std::slice::from_ref(event)).await? > 0)
}

/// Deliver one event by id. A missing row is not an error: the Router will see
/// the scope's next batch, and a deleted event has no card to show.
pub async fn deliver_event_id(database: &Database, scope: &str, event_id: &str) -> Result<bool> {
    let Some(event) = database.load_trigger(event_id).await? else {
        return Ok(false);
    };
    deliver_event(database, scope, &event).await
}

/// Deliver several events by id, skipping the rows that no longer exist.
pub async fn deliver_event_ids(
    database: &Database,
    scope: &str,
    event_ids: &[String],
) -> Result<usize> {
    let mut queued = 0;
    for event_id in event_ids {
        if deliver_event_id(database, scope, event_id).await? {
            queued += 1;
        }
    }
    Ok(queued)
}

/// Deliver reports as their own messages.
pub async fn deliver_reports(
    database: &Database,
    scope: &str,
    reports: &[Report],
) -> Result<usize> {
    if reports.is_empty() {
        return Ok(0);
    }
    let session_key = ticket_router_session_key(scope);
    let now = crate::database::inbox::now_ms();
    let mut queued = 0;
    for report in reports {
        let body = format!(
            "router: report in {scope}\n{}",
            render_report_card(report, now)
        );
        if enqueue_keyed(
            database,
            session_key.as_str(),
            body,
            report_source(&report.id),
        )
        .await?
        {
            queued += 1;
        }
    }
    Ok(queued)
}

/// Deliver one report as its own message.
pub async fn deliver_report(database: &Database, scope: &str, report: &Report) -> Result<bool> {
    Ok(deliver_reports(database, scope, std::slice::from_ref(report)).await? > 0)
}

/// Deliver one report, resolving its scope from the Ticket it belongs to. A
/// Report row carries no scope of its own.
pub async fn deliver_report_of_ticket(database: &Database, report: &Report) -> Result<bool> {
    match database.load_ticket(&report.ticket_id).await? {
        Some(ticket) => deliver_report(database, &ticket.scope, report).await,
        None => Ok(false),
    }
}

/// Make sure every item of a claimed batch has its card in the queue. The
/// producers deliver when they enqueue, so this normally queues nothing; it is
/// the Router's own guarantee that a batch item cannot reach the turn without a
/// message that names it.
pub async fn ensure_batch_cards(
    database: &Database,
    scope: &str,
    batch: &RouterBatch,
) -> Result<usize> {
    if batch.is_empty() {
        return Ok(0);
    }
    let session_key = ticket_router_session_key(scope);
    let event_ids = batch.event_ids();
    let report_ids = batch.report_ids();
    let mut keys: Vec<String> = event_ids.iter().map(|id| event_source(id)).collect();
    keys.extend(report_ids.iter().map(|id| report_source(id)));
    let queued = database.queued_sources(session_key.as_str(), &keys).await?;
    let missing_events: Vec<Trigger> = batch
        .events
        .iter()
        .filter(|event| !queued.contains(&event_source(&event.id)))
        .cloned()
        .collect();
    let missing_reports: Vec<Report> = batch
        .reports
        .iter()
        .filter(|report| !queued.contains(&report_source(&report.id)))
        .cloned()
        .collect();
    Ok(deliver_events(database, scope, &missing_events).await?
        + deliver_reports(database, scope, &missing_reports).await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::inbox::STEP;
    use crate::ticket::{Conversation, ConversationKind, ReportState, TriggerDraft, TriggerKind};

    /// One conversation with one stored event, the shape a slow-path ingest
    /// leaves behind before it delivers the card.
    async fn database_with_one_event() -> Database {
        let database = Database::in_memory().await.unwrap();
        let conversation = Conversation::new(
            "conv:1",
            "telegram",
            "bot",
            "-100",
            ConversationKind::Group,
            "chat:1",
            1,
        )
        .unwrap();
        database.save_conversation(&conversation).await.unwrap();
        let mut draft =
            TriggerDraft::new("m1", "conv:1", "chat:1", "telegram", TriggerKind::Work, 10);
        draft.human = true;
        draft.addressed = true;
        draft.text = Some("hello".to_string());
        database
            .save_trigger(&Trigger::new(draft).unwrap())
            .await
            .unwrap();
        database
    }

    #[tokio::test]
    async fn one_event_reaches_the_queue_once() {
        let database = database_with_one_event().await;
        let event = database.load_trigger("m1").await.unwrap().unwrap();
        assert!(deliver_event(&database, "chat:1", &event).await.unwrap());
        assert!(!deliver_event(&database, "chat:1", &event).await.unwrap());
        let key = ticket_router_session_key("chat:1");
        assert_eq!(database.pending_count(key.as_str(), STEP).await.unwrap(), 1);
        let queued = database
            .claim_messages(key.as_str(), STEP, 10, 99, true)
            .await
            .unwrap();
        // The card stamps the wall clock the event was queued at; this test is
        // about the card's content, so the stamp itself is masked out. The at
        // sits at the end of the actor line, so the mask is a substring cut.
        let raw = queued[0].body.as_str();
        let at_start = raw.find("  at: ").expect("actor line carries the stamp");
        let at_end = at_start + raw[at_start..].find('\n').expect("stamped line ends");
        let body = format!("{}  at: <stamp>{}", &raw[..at_start], &raw[at_end..]);
        assert_eq!(
            body,
            "router: event in chat:1\n- conversation_id: conv:1  source: telegram\n  event_id: m1  kind: work  human: true  addressed: true  mode: explicit\n  actor: (unknown)  at: <stamp>\n  thread_id: (unresolved)\n  next_action: message or dispatch; attach if an open Ticket already owns this Thread\n  text: \"hello\"\n"
        );
        assert_eq!(queued[0].source_key.as_deref(), Some("event:m1"));
    }

    #[tokio::test]
    async fn a_claimed_batch_gets_only_the_cards_it_lacks() {
        let database = database_with_one_event().await;
        let event = database.load_trigger("m1").await.unwrap().unwrap();
        let report = Report::new("r1", "t1", "a1", ReportState::Ready, "done", 40);
        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![event],
            reports: vec![report],
        };
        assert_eq!(
            ensure_batch_cards(&database, "chat:1", &batch)
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            ensure_batch_cards(&database, "chat:1", &batch)
                .await
                .unwrap(),
            0
        );

        let key = ticket_router_session_key("chat:1");
        let queued = database
            .claim_messages(key.as_str(), STEP, 10, 99, true)
            .await
            .unwrap();
        let event_row = queued
            .iter()
            .find(|row| row.source_key.as_deref() == Some("event:m1"))
            .expect("the event card was queued");
        database.ack_messages(&[event_row.id]).await.unwrap();
        assert_eq!(
            ensure_batch_cards(&database, "chat:1", &batch)
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn a_report_card_names_the_report_and_its_files() {
        let database = Database::in_memory().await.unwrap();
        let mut report = Report::new("r1", "t1", "a1", ReportState::Ready, "画好了", 40);
        report.meta = r#"{"refs":["/workspace/out.png"]}"#.to_string();
        assert!(deliver_report(&database, "chat:1", &report).await.unwrap());
        assert!(!deliver_report(&database, "chat:1", &report).await.unwrap());
        let key = ticket_router_session_key("chat:1");
        let queued = database
            .claim_messages(key.as_str(), STEP, 10, 99, true)
            .await
            .unwrap();
        assert!(
            queued[0]
                .body
                .starts_with("router: report in chat:1\n- report_id: r1"),
            "{}",
            queued[0].body
        );
        assert!(
            queued[0].body.contains("  refs: /workspace/out.png\n"),
            "{}",
            queued[0].body
        );
    }
}
