use std::collections::HashMap;

use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};

use crate::database::Database;
use crate::ticket::{DeliveredTo, EventRelations, HandedBack, TicketBrief, Trigger};

impl Database {
    /// Build the compact relations for a Router batch in one connection read.
    /// The batch is bounded, so a small per-event query is preferable to a
    /// large join that has to be filtered back per event.
    pub async fn router_event_cards(
        &self,
        events: &[Trigger],
    ) -> Result<HashMap<String, EventRelations>> {
        let events = events.to_vec();
        self.read(move |conn| {
            let mut cards = HashMap::new();
            for event in &events {
                let related = related_tickets(conn, event)?;
                let referenced = referenced_tickets(conn, event)?;
                let handed_back = handed_back(related.iter().chain(referenced.iter()));
                let relations = EventRelations {
                    related,
                    referenced,
                    delivered_to: delivered_to(conn, &event.id, &event.scope)?,
                    handed_back,
                };
                if !relations.is_empty() {
                    cards.insert(event.id.clone(), relations);
                }
            }
            Ok(cards)
        })
        .await
    }
}

fn brief_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TicketBrief> {
    Ok(TicketBrief {
        id: row.get(0)?,
        title: row.get(1)?,
        state: row.get(2)?,
        assignment: row.get(3)?,
        last_report: row.get(4)?,
    })
}

const BRIEF_COLUMNS: &str = "t.id, t.title,
    CASE WHEN t.ended_at IS NULL THEN 'open' ELSE COALESCE(t.outcome, 'ended') END,
    (SELECT a.state FROM assignments a
      WHERE a.ticket_id = t.id AND a.state IN ('pending', 'running')
      ORDER BY a.started_at DESC, a.id DESC LIMIT 1),
    (SELECT r.state FROM reports r
      WHERE r.ticket_id = t.id
      ORDER BY r.at DESC, r.id DESC LIMIT 1)";

fn handed_back<'a>(briefs: impl Iterator<Item = &'a TicketBrief>) -> Vec<HandedBack> {
    let mut seen = Vec::new();
    let mut out = Vec::new();
    for brief in briefs {
        if !matches!(brief.last_report.as_deref(), Some("waiting" | "blocked")) {
            continue;
        }
        if seen.iter().any(|id| id == &brief.id) {
            continue;
        }
        seen.push(brief.id.clone());
        out.push(HandedBack {
            ticket_id: brief.id.clone(),
            title: brief.title.clone(),
            state: brief.last_report.clone().unwrap_or_default(),
        });
        if out.len() >= 3 {
            break;
        }
    }
    out
}

fn related_tickets(conn: &Connection, event: &Trigger) -> Result<Vec<TicketBrief>> {
    let sql = format!(
        "SELECT {BRIEF_COLUMNS}
           FROM tickets t
          WHERE t.scope = ?1
            AND (
                 (?2 IS NOT NULL AND t.origin_thread_id = ?2)
                 OR EXISTS (
                     SELECT 1 FROM ticket_targets tt
                      WHERE tt.ticket_id = t.id AND tt.conversation_id = ?3
                 )
            )
          ORDER BY (t.ended_at IS NULL) DESC, t.updated_at DESC, t.id
          LIMIT 5"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(
        params![event.scope, event.thread_id, event.conversation_id],
        brief_from_row,
    )?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

fn referenced_tickets(conn: &Connection, event: &Trigger) -> Result<Vec<TicketBrief>> {
    let mut seen = Vec::new();
    let mut briefs = Vec::new();
    for parent in [event.reply_to.as_deref(), event.quote_of.as_deref()]
        .into_iter()
        .flatten()
    {
        let reference: Option<(Option<String>, Option<String>)> = conn
            .query_row(
                "SELECT ticket_id, thread_id FROM message_refs
                  WHERE conversation_id = ?1 AND external_message_id = ?2",
                params![event.conversation_id, parent],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((ticket_id, thread_id)) = reference else {
            continue;
        };

        if let Some(ticket_id) = ticket_id {
            if seen.iter().any(|id| id == &ticket_id) {
                continue;
            }
            if let Some(brief) = brief(conn, &ticket_id, &event.scope)? {
                seen.push(ticket_id);
                briefs.push(brief);
            }
            continue;
        }

        let Some(thread_id) = thread_id else {
            continue;
        };
        let sql = format!(
            "SELECT {BRIEF_COLUMNS}
               FROM tickets t
               JOIN subscriptions s ON s.ticket_id = t.id
              WHERE s.thread_id = ?1 AND s.mode = 'member' AND t.ended_at IS NULL
                AND t.scope = ?2
              ORDER BY t.updated_at DESC, t.id
              LIMIT 3"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params![thread_id, event.scope], brief_from_row)?;
        for row in rows {
            let brief = row?;
            if seen.iter().any(|id| id == &brief.id) {
                continue;
            }
            seen.push(brief.id.clone());
            briefs.push(brief);
            if briefs.len() >= 3 {
                break;
            }
        }
    }
    Ok(briefs)
}

fn brief(conn: &Connection, ticket_id: &str, scope: &str) -> Result<Option<TicketBrief>> {
    let sql = format!("SELECT {BRIEF_COLUMNS} FROM tickets t WHERE t.id = ?1 AND t.scope = ?2");
    Ok(conn
        .query_row(&sql, params![ticket_id, scope], brief_from_row)
        .optional()?)
}

fn delivered_to(conn: &Connection, trigger_id: &str, scope: &str) -> Result<Vec<DeliveredTo>> {
    let mut stmt = conn.prepare(
        "SELECT ti.ticket_id, t.title, ti.delivered_at, ti.read_at
           FROM ticket_inputs ti
           JOIN tickets t ON t.id = ti.ticket_id
          WHERE ti.trigger_id = ?1 AND t.scope = ?2
          ORDER BY ti.at, ti.ticket_id
          LIMIT 5",
    )?;
    let rows = stmt.query_map(params![trigger_id, scope], |row| {
        Ok(DeliveredTo {
            ticket_id: row.get(0)?,
            title: row.get(1)?,
            delivered_at: row.get(2)?,
            read_at: row.get(3)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Conversation, ConversationKind, Mandate, MandateStrength, MessageDirection, MessageRef,
        Report, ReportState, Thread, TicketDraft, TicketInput, TicketKind, TicketService,
        TicketTargetDraft, TriggerDraft, TriggerKind, Worker, WorkerKind,
    };

    async fn setup() -> (Database, Trigger) {
        let db = Database::in_memory().await.unwrap();
        let conversation = Conversation::new(
            "c-1",
            "telegram",
            "acct",
            "-1",
            ConversationKind::Group,
            "chat:1",
            1,
        )
        .unwrap();
        db.save_conversation(&conversation).await.unwrap();
        db.save_thread(
            &Thread::reply_chain("th-1", &conversation, "telegram", "root-1", 1).unwrap(),
        )
        .await
        .unwrap();
        let ticket = TicketService::create(
            TicketDraft {
                id: "t1".to_string(),
                title: "Fix login".to_string(),
                kind: TicketKind::Conversation,
                scope: "chat:1".to_string(),
                origin_trigger_id: None,
                initial_thread_id: Some("th-1".to_string()),
                goal: None,
                meta: String::new(),
            },
            Mandate {
                id: "m1".to_string(),
                ticket_id: "t1".to_string(),
                actor: "owner".to_string(),
                source: "telegram".to_string(),
                basis_trigger_id: None,
                scope: "chat:1".to_string(),
                strength: MandateStrength::Explicit,
                policy_version: "v1".to_string(),
                created_at: 10,
                expires_at: None,
            },
            TicketTargetDraft {
                id: "tt1".to_string(),
                conversation_id: "c-1".to_string(),
                platform_thread_id: None,
            },
            10,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();
        let mut draft =
            TriggerDraft::new("evt-1", "c-1", "chat:1", "telegram", TriggerKind::Work, 20);
        draft.human = true;
        draft.addressed = true;
        draft.reply_to = Some("parent".to_string());
        let mut trigger = Trigger::new(draft).unwrap();
        trigger.resolve_to("th-1").unwrap();
        db.save_trigger(&trigger).await.unwrap();
        (db, trigger)
    }

    #[tokio::test]
    async fn a_card_names_related_referenced_and_delivered_tickets() {
        let (db, trigger) = setup().await;
        db.save_message_ref(
            &MessageRef::new("c-1", "parent", MessageDirection::Inbound, 19)
                .unwrap()
                .for_ticket("t1"),
        )
        .await
        .unwrap();
        let mut input =
            TicketInput::trigger("i1", "t1", "evt-1", "fanout:evt-1", "hello", 20).unwrap();
        input.deliver_to("a1", 21);
        db.save_ticket_input(&input).await.unwrap();

        let cards = db.router_event_cards(&[trigger]).await.unwrap();
        let relations = cards.get("evt-1").unwrap();
        assert_eq!(relations.related.len(), 1, "{relations:?}");
        assert_eq!(relations.related[0].id, "t1");
        assert_eq!(relations.referenced.len(), 1, "{relations:?}");
        assert_eq!(relations.referenced[0].id, "t1");
        assert_eq!(relations.delivered_to.len(), 1, "{relations:?}");
        assert_eq!(relations.delivered_to[0].ticket_id, "t1");
        assert_eq!(relations.delivered_to[0].delivered_at, Some(21));
    }

    #[tokio::test]
    async fn a_blocked_report_hands_the_ticket_back_to_the_router() {
        let (db, trigger) = setup().await;
        let mut worker = Worker::new(
            "w1",
            "chat:1",
            WorkerKind::Task,
            "worker",
            "Worker",
            "agent:main:worker:w1",
            10,
        );
        let assignment = worker.claim("a1", "t1", 20).unwrap();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();
        db.save_report(&Report::new(
            "r1",
            "t1",
            "a1",
            ReportState::Blocked,
            "waiting for approval",
            30,
        ))
        .await
        .unwrap();

        let cards = db.router_event_cards(&[trigger]).await.unwrap();
        let relations = cards.get("evt-1").unwrap();
        assert_eq!(relations.handed_back.len(), 1, "{relations:?}");
        assert_eq!(relations.handed_back[0].ticket_id, "t1");
        assert_eq!(relations.handed_back[0].state, "blocked");
    }

    #[tokio::test]
    async fn a_card_is_empty_when_nothing_relates() {
        let (db, _) = setup().await;
        db.save_conversation(
            &Conversation::new(
                "other-conv",
                "telegram",
                "acct",
                "-2",
                ConversationKind::Group,
                "chat:2",
                1,
            )
            .unwrap(),
        )
        .await
        .unwrap();
        let mut draft = TriggerDraft::new(
            "evt-2",
            "other-conv",
            "chat:2",
            "telegram",
            TriggerKind::Work,
            30,
        );
        draft.human = true;
        draft.addressed = true;
        let other = Trigger::new(draft).unwrap();
        db.save_trigger(&other).await.unwrap();

        let cards = db.router_event_cards(&[other]).await.unwrap();
        assert!(cards.is_empty(), "{cards:?}");
    }
}
