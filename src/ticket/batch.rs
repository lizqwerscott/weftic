//! The exact set of events and reports handed to one Router turn.

use anyhow::Result;

use crate::ticket::{DecisionSet, Report, Trigger};

/// A batch never crosses scopes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouterBatch {
    pub scope: String,
    pub events: Vec<Trigger>,
    pub reports: Vec<Report>,
}

impl RouterBatch {
    pub fn is_empty(&self) -> bool {
        self.events.is_empty() && self.reports.is_empty()
    }

    pub fn event_ids(&self) -> Vec<String> {
        self.events.iter().map(|event| event.id.clone()).collect()
    }

    pub fn report_ids(&self) -> Vec<String> {
        self.reports
            .iter()
            .map(|report| report.id.clone())
            .collect()
    }

    /// Every event and report must be covered exactly once.
    pub fn validate_decisions(&self, decisions: &DecisionSet) -> Result<()> {
        decisions.validate_coverage(&self.event_ids(), &self.report_ids())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{DecisionSet, Trigger, TriggerDraft, TriggerKind};

    fn trigger(id: &str) -> Trigger {
        let mut draft =
            TriggerDraft::new(id, "conv:1", "chat:1", "telegram", TriggerKind::Work, 10);
        draft.human = true;
        draft.addressed = true;
        Trigger::new(draft).unwrap()
    }

    #[test]
    fn validates_the_exact_batch() {
        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![trigger("m1"), trigger("m2")],
            reports: vec![],
        };
        let decisions = DecisionSet::parse(
            r#"{"decisions":[{"action":"ignore","event_ids":["m1"]},{"action":"message","event_ids":["m2"],"text":"hi"}]}"#,
        )
        .unwrap();
        batch.validate_decisions(&decisions).unwrap();
    }

    #[test]
    fn reports_the_missing_event() {
        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![trigger("m1")],
            reports: vec![],
        };
        let decisions = DecisionSet::parse(r#"{"decisions":[{"action":"ignore"}]}"#).unwrap_err();
        assert_eq!(
            decisions.to_string(),
            "ignore decision must name event_ids or report_ids"
        );

        let decisions =
            DecisionSet::parse(r#"{"decisions":[{"action":"ignore","event_ids":["m2"]}]}"#)
                .unwrap();
        let error = batch.validate_decisions(&decisions).unwrap_err();
        assert_eq!(
            error.to_string(),
            "decision covers event m2 which is not in the batch"
        );
    }

    #[test]
    fn an_empty_batch_is_empty() {
        let batch = RouterBatch {
            scope: "chat:1".to_string(),
            events: vec![],
            reports: vec![],
        };
        assert!(batch.is_empty());
    }
}
