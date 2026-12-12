//! Time-bucketed projection of a Router's persistent transcript.
//!
//! The transcript stays append-only. This module only decides what the next
//! batch sees: a 24h bucket window, a token ceiling, the latest turn pinned
//! when the window is empty, and stubbed old tool results. It never writes.

use std::collections::BTreeMap;

use crate::database::transcript::{StoredTurn, turn_is_complete};
use crate::llm::ContentPart;
use crate::session::history::{SessionHistory, SessionStep, SessionTurn};
use crate::session::window::turn_tokens;

/// How the Router projects its own transcript before a batch.
#[derive(Debug, Clone, Copy)]
pub struct RouterHistoryPolicy {
    /// Soft time window; whole buckets are dropped only after they end.
    pub ttl_ms: i64,
    /// Hard ceiling for the projected history.
    pub token_cap: usize,
    /// Bucket width; retention moves only at a bucket boundary.
    pub bucket_ms: i64,
    /// How many of the newest turns may survive an empty short window.
    pub pinned_turns: usize,
    /// Ceiling for those pinned turns.
    pub pinned_tokens: usize,
    /// Tool results older than this become a one-line stub.
    pub tool_result_stub_ms: i64,
}

impl Default for RouterHistoryPolicy {
    fn default() -> Self {
        Self {
            ttl_ms: 24 * 60 * 60 * 1_000,
            token_cap: 1_000_000,
            bucket_ms: 60 * 60 * 1_000,
            pinned_turns: 2,
            pinned_tokens: 4_096,
            tool_result_stub_ms: 5 * 60 * 1_000,
        }
    }
}

/// The result of a projection, including what was kept for observability.
pub struct ProjectedRouterHistory {
    pub history: SessionHistory,
    pub short_turns: usize,
    pub pinned_turns: usize,
    pub dropped_turns: usize,
}

struct PreparedTurn {
    event_at: i64,
    token_count: usize,
    turn: SessionTurn,
}

/// Project complete transcript turns for the next Router batch.
///
/// Rules, in order: keep only complete turns; clamp future event times to
/// `batch_at`; keep whole buckets whose end is after `batch_at - ttl`; drop
/// oldest buckets until the token ceiling fits; trim the newest bucket only
/// when one bucket exceeds the ceiling by itself; then, if nothing survived,
/// pin the newest turns under `pinned_tokens`. Old tool results are stubbed
/// before token accounting, so a large stale result does not evict live turns.
pub fn project_router_history(
    turns: &[StoredTurn],
    batch_at: i64,
    policy: RouterHistoryPolicy,
) -> ProjectedRouterHistory {
    let batch_at = batch_at.max(0);
    let bucket_ms = policy.bucket_ms.max(1);
    let cutoff = batch_at.saturating_sub(policy.ttl_ms.max(0));

    let mut complete: Vec<&StoredTurn> = turns
        .iter()
        .filter(|turn| {
            let session = SessionTurn::from_steps(turn.steps.clone());
            turn_is_complete(&session)
        })
        .collect();
    complete.sort_by_key(|turn| turn.turn_idx);

    let latest_sources: Vec<StoredTurn> = complete
        .iter()
        .rev()
        .take(policy.pinned_turns)
        .map(|turn| (*turn).clone())
        .collect();

    let prepared: Vec<PreparedTurn> = complete
        .into_iter()
        .map(|turn| prepare(turn, batch_at, policy.tool_result_stub_ms))
        .collect();
    let complete_count = prepared.len();

    let mut buckets: BTreeMap<i64, Vec<PreparedTurn>> = BTreeMap::new();
    for turn in prepared {
        let start = (turn.event_at / bucket_ms) * bucket_ms;
        buckets.entry(start).or_default().push(turn);
    }

    let mut kept: Vec<(i64, Vec<PreparedTurn>, usize)> = buckets
        .into_iter()
        .filter(|(start, _)| start.saturating_add(bucket_ms) > cutoff)
        .map(|(start, turns)| {
            let tokens = turns.iter().map(|turn| turn.token_count).sum();
            (start, turns, tokens)
        })
        .collect();

    let mut total: usize = kept.iter().map(|(_, _, tokens)| tokens).sum();
    while kept.len() > 1 && total > policy.token_cap {
        let (_, _, dropped) = kept.remove(0);
        total = total.saturating_sub(dropped);
    }

    if total > policy.token_cap && !kept.is_empty() {
        let (start, bucket, _) = kept.pop().expect("kept is not empty");
        let mut selected = Vec::new();
        let mut used = 0usize;
        for turn in bucket.into_iter().rev() {
            if used.saturating_add(turn.token_count) > policy.token_cap {
                break;
            }
            used = used.saturating_add(turn.token_count);
            selected.push(turn);
        }
        selected.reverse();
        if !selected.is_empty() {
            kept.push((start, selected, used));
        }
    }

    let short_turns = kept.iter().map(|(_, turns, _)| turns.len()).sum();
    let mut history_turns: Vec<SessionTurn> = kept
        .into_iter()
        .flat_map(|(_, turns, _)| turns.into_iter().map(|turn| turn.turn))
        .collect();

    let mut pinned = 0usize;
    if history_turns.is_empty() && !latest_sources.is_empty() {
        let mut selected = Vec::new();
        let mut used = 0usize;
        for source in latest_sources {
            let prepared = prepare(&source, batch_at, policy.tool_result_stub_ms);
            if used.saturating_add(prepared.token_count) > policy.pinned_tokens {
                break;
            }
            used = used.saturating_add(prepared.token_count);
            selected.push(prepared.turn);
        }
        selected.reverse();
        pinned = selected.len();
        history_turns.extend(selected);
    }

    ProjectedRouterHistory {
        history: SessionHistory {
            turns: history_turns,
        },
        short_turns,
        pinned_turns: pinned,
        dropped_turns: complete_count.saturating_sub(short_turns + pinned),
    }
}

fn prepare(turn: &StoredTurn, batch_at: i64, stub_after_ms: i64) -> PreparedTurn {
    let event_at = turn.event_at.clamp(0, batch_at);
    let age_ms = batch_at.saturating_sub(event_at);
    let steps: Vec<SessionStep> = turn
        .steps
        .iter()
        .map(|step| {
            if age_ms > stub_after_ms {
                let mut data = step.data().clone();
                for part in data.content.parts_mut() {
                    if let ContentPart::ToolResponse(response) = part
                        && !response.content.starts_with("[tool result elided")
                    {
                        let tool = response.fn_name.as_deref().unwrap_or("unknown");
                        response.content = format!(
                            "[tool result elided after {}s; call_id={}; tool={}]",
                            age_ms / 1_000,
                            response.call_id.as_str(),
                            tool
                        );
                    }
                }
                SessionStep::new(data, step.source_event_id())
            } else {
                step.clone()
            }
        })
        .collect();

    let turn = SessionTurn::from_steps(steps);
    let token_count = turn_tokens(&turn);
    PreparedTurn {
        event_at,
        token_count,
        turn,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::{ChatMessage, ToolCall, ToolResponse};

    fn simple_turn(turn_idx: usize, event_at: i64, text: &str) -> StoredTurn {
        StoredTurn {
            turn_idx,
            event_at,
            steps: vec![
                SessionStep::new(ChatMessage::user(text), None),
                SessionStep::new(ChatMessage::assistant("ok"), None),
            ],
        }
    }

    fn tool_turn(turn_idx: usize, event_at: i64, result: &str) -> StoredTurn {
        StoredTurn {
            turn_idx,
            event_at,
            steps: vec![
                SessionStep::new(ChatMessage::user("read it"), None),
                SessionStep::new(
                    ChatMessage::from(vec![ToolCall {
                        call_id: "call_1".to_string(),
                        fn_name: "read".to_string(),
                        fn_arguments: serde_json::json!({}),
                        thought_signatures: None,
                    }]),
                    None,
                ),
                SessionStep::new(
                    ChatMessage::from(ToolResponse::new("call_1", result).with_fn_name("read")),
                    None,
                ),
                SessionStep::new(ChatMessage::assistant("done"), None),
            ],
        }
    }

    fn policy() -> RouterHistoryPolicy {
        RouterHistoryPolicy {
            ttl_ms: 100_000,
            token_cap: 10_000,
            bucket_ms: 1_000,
            pinned_turns: 0,
            pinned_tokens: 0,
            tool_result_stub_ms: 100_000,
        }
    }

    #[test]
    fn whole_buckets_before_the_cutoff_are_dropped() {
        let turns = vec![simple_turn(0, 7_500, "old"), simple_turn(1, 8_500, "new")];
        let projected = project_router_history(
            &turns,
            10_000,
            RouterHistoryPolicy {
                ttl_ms: 2_000,
                ..policy()
            },
        );
        assert_eq!(projected.short_turns, 1);
        assert_eq!(projected.pinned_turns, 0);
        assert_eq!(projected.history.turns.len(), 1);
        assert_eq!(
            projected.history.turns[0].steps()[0].data().content.texts()[0],
            "new"
        );
    }

    #[test]
    fn token_cap_drops_the_oldest_bucket_first() {
        let turns = vec![
            simple_turn(0, 1_000, &"x".repeat(40)),
            simple_turn(1, 2_000, &"y".repeat(40)),
        ];
        let projected = project_router_history(
            &turns,
            3_000,
            RouterHistoryPolicy {
                token_cap: 12,
                ..policy()
            },
        );
        assert_eq!(projected.short_turns, 1);
        assert_eq!(projected.dropped_turns, 1);
        assert_eq!(
            projected.history.turns[0].steps()[0].data().content.texts()[0],
            "y".repeat(40)
        );
    }

    #[test]
    fn the_latest_turn_is_pinned_when_the_window_is_empty() {
        let turns = vec![simple_turn(0, 100, "old but latest")];
        let projected = project_router_history(
            &turns,
            10_000,
            RouterHistoryPolicy {
                ttl_ms: 1_000,
                pinned_turns: 1,
                pinned_tokens: 1_000,
                ..policy()
            },
        );
        assert_eq!(projected.short_turns, 0);
        assert_eq!(projected.pinned_turns, 1);
        assert_eq!(projected.history.turns.len(), 1);
    }

    #[test]
    fn an_old_tool_result_becomes_a_stub() {
        let turns = vec![tool_turn(0, 0, &"result".repeat(100))];
        let projected = project_router_history(&turns, 10_000, STUB_POLICY);
        let tool = &projected.history.turns[0].steps()[2];
        let response = tool.data().content.tool_responses()[0].clone();
        assert!(response.content.starts_with("[tool result elided"));
        assert!(response.content.contains("call_id=call_1"));
    }

    #[test]
    fn a_recent_tool_result_is_untouched() {
        let result = "result".repeat(100);
        let turns = vec![tool_turn(0, 9_900, &result)];
        let projected = project_router_history(&turns, 10_000, STUB_POLICY);
        let tool = &projected.history.turns[0].steps()[2];
        assert_eq!(tool.data().content.tool_responses()[0].content, result);
    }

    const STUB_POLICY: RouterHistoryPolicy = RouterHistoryPolicy {
        ttl_ms: 100_000,
        token_cap: 10_000,
        bucket_ms: 1_000,
        pinned_turns: 0,
        pinned_tokens: 0,
        tool_result_stub_ms: 1_000,
    };
}
