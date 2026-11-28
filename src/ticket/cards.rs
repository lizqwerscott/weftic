use serde::{Deserialize, Serialize};

/// A compact Ticket reference rendered on an Event card. It deliberately
/// carries only what the Router needs to choose attach vs dispatch without a
/// full `read_ticket`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TicketBrief {
    pub id: String,
    pub title: String,
    /// "open" or the Ticket's end outcome.
    pub state: String,
    pub assignment: Option<String>,
    pub last_report: Option<String>,
}

/// A Ticket that already received this Trigger through the Fast Path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveredTo {
    pub ticket_id: String,
    pub title: String,
    pub delivered_at: Option<i64>,
    pub read_at: Option<i64>,
}

/// Per-event relations the Router can use before reading full text.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventRelations {
    /// Open first, then recently ended, same Thread or Conversation.
    pub related: Vec<TicketBrief>,
    /// Tickets reached through reply_to / quote_of.
    pub referenced: Vec<TicketBrief>,
    /// Fast Path targets that already got this Trigger.
    pub delivered_to: Vec<DeliveredTo>,
}

impl EventRelations {
    pub fn is_empty(&self) -> bool {
        self.related.is_empty() && self.referenced.is_empty() && self.delivered_to.is_empty()
    }
}
