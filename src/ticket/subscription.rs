//! Thread subscriptions from `docs/design/ticket-model.md` §8.5.
//!
//! A Subscription is the only place that says a Ticket wants a Thread's
//! triggers. `member` means the trigger becomes a `TicketInput`; `context`
//! means the Thread is readable context and must not create work.

use anyhow::{Result, bail};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriptionMode {
    Member,
    Context,
}

impl SubscriptionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Member => "member",
            Self::Context => "context",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputPolicy {
    Human,
    Service,
    All,
}

impl InputPolicy {
    /// Whether this policy lets a Trigger through. `human` is the Trigger's
    /// human flag, not the Subscription's: a service event never wakes a
    /// `human` subscription, and a human message never wakes a `service` one.
    pub fn accepts(self, human: bool) -> bool {
        match self {
            Self::Human => human,
            Self::Service => !human,
            Self::All => true,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Human => "human",
            Self::Service => "service",
            Self::All => "all",
        }
    }
}

/// A Ticket's interest in one Thread. The pair `(ticket_id, thread_id)` is
/// unique; the database enforces it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscription {
    pub ticket_id: String,
    pub thread_id: String,
    pub mode: SubscriptionMode,
    pub input_policy: InputPolicy,
    pub created_at: i64,
}

impl Subscription {
    pub fn new(
        ticket_id: impl Into<String>,
        thread_id: impl Into<String>,
        mode: SubscriptionMode,
        input_policy: InputPolicy,
        created_at: i64,
    ) -> Result<Self> {
        let subscription = Self {
            ticket_id: ticket_id.into(),
            thread_id: thread_id.into(),
            mode,
            input_policy,
            created_at,
        };
        subscription.validate()?;
        Ok(subscription)
    }

    /// A new member Subscription uses the default `human` input policy.
    pub fn member(
        ticket_id: impl Into<String>,
        thread_id: impl Into<String>,
        created_at: i64,
    ) -> Result<Self> {
        Self::new(
            ticket_id,
            thread_id,
            SubscriptionMode::Member,
            InputPolicy::Human,
            created_at,
        )
    }

    pub fn context(
        ticket_id: impl Into<String>,
        thread_id: impl Into<String>,
        created_at: i64,
    ) -> Result<Self> {
        Self::new(
            ticket_id,
            thread_id,
            SubscriptionMode::Context,
            InputPolicy::Human,
            created_at,
        )
    }

    pub fn is_member(&self) -> bool {
        self.mode == SubscriptionMode::Member
    }

    fn validate(&self) -> Result<()> {
        if self.ticket_id.is_empty() {
            bail!("subscription ticket_id must not be empty");
        }
        if self.thread_id.is_empty() {
            bail!("subscription thread_id must not be empty");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_policy_only_lets_its_own_kind_through() {
        assert!(InputPolicy::Human.accepts(true));
        assert!(!InputPolicy::Human.accepts(false));
        assert!(!InputPolicy::Service.accepts(true));
        assert!(InputPolicy::Service.accepts(false));
        assert!(InputPolicy::All.accepts(true));
        assert!(InputPolicy::All.accepts(false));
    }

    #[test]
    fn member_defaults_to_human_policy() {
        let subscription = Subscription::member("t1", "th1", 10).unwrap();
        assert_eq!(subscription.mode, SubscriptionMode::Member);
        assert_eq!(subscription.input_policy, InputPolicy::Human);
        assert!(subscription.is_member());
    }

    #[test]
    fn empty_thread_is_rejected() {
        let error = Subscription::member("t1", "", 10).unwrap_err();
        assert_eq!(
            error.to_string(),
            "subscription thread_id must not be empty"
        );
    }
}
