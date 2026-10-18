use genai::chat::{ChatMessage, ContentPart};

use crate::budget::{
    self, Action, BudgetPolicy, Component, ComponentKind, CostClass, DISCARD_RATIO, ModelWindow,
    UsageAnchor, estimate_tokens, prune_text,
};
use crate::session::history::SessionTurn;

pub fn project_messages(
    history: &[SessionTurn],
    turn_tokens: &[usize],
    window: &ModelWindow,
    policy: &BudgetPolicy,
    fixed_tokens: usize,
    anchor: Option<&UsageAnchor>,
) -> Vec<ChatMessage> {
    debug_assert_eq!(history.len(), turn_tokens.len());
    let total: usize = turn_tokens.iter().sum();

    let components = [Component {
        kind: ComponentKind::History,
        tokens: total,
        cost: CostClass::Evict,
    }];

    let used = anchor.map_or(fixed_tokens.saturating_add(total), |anchor| {
        anchor.prompt_tokens as usize
    });
    let plan = budget::plan(&components, window, policy, used);

    let evict = plan.actions.iter().any(|(kind, action)| {
        *kind == ComponentKind::History && matches!(action, Action::Evict | Action::Fail)
    });

    if !evict {
        return flatten(history, false, policy);
    }

    let cut_target = window.line(DISCARD_RATIO).min(used / 2);

    let last = history.len().saturating_sub(1);
    let mut remaining = used;
    let mut first_kept = 0;
    while first_kept < last && remaining > cut_target {
        if turn_is_pending(&history[first_kept]) {
            break;
        }
        remaining = remaining.saturating_sub(turn_tokens[first_kept]);
        first_kept += 1;
    }

    if !history.is_empty() && first_kept == last && remaining >= window.w {
        first_kept = history.len();
    }

    flatten(&history[first_kept..], true, policy)
}

pub fn messages_tokens(messages: &[ChatMessage]) -> usize {
    messages.iter().map(message_tokens).sum()
}

pub fn prune_results(messages: &mut [ChatMessage], head: usize, tail: usize) {
    for message in messages {
        prune_message(message, head, tail);
    }
}

fn flatten(turns: &[SessionTurn], prune: bool, policy: &BudgetPolicy) -> Vec<ChatMessage> {
    let mut messages = Vec::new();

    for turn in turns {
        let prune = prune && !turn_is_pending(turn);
        for step in turn.steps() {
            let mut message = step.data().clone();
            if prune {
                prune_message(&mut message, policy.prune_head, policy.prune_tail);
            }
            messages.push(message);
        }
    }

    messages
}

pub fn turn_tokens(turn: &SessionTurn) -> usize {
    turn.steps()
        .iter()
        .map(|step| message_tokens(step.data()))
        .sum()
}

fn turn_is_pending(turn: &SessionTurn) -> bool {
    turn.steps()
        .last()
        .is_some_and(|step| step.data().content.contains_tool_response())
}

pub fn message_tokens(message: &ChatMessage) -> usize {
    message.content.parts().iter().map(part_tokens).sum()
}

fn part_tokens(part: &ContentPart) -> usize {
    match part {
        ContentPart::Text(text)
        | ContentPart::ThoughtSignature(text)
        | ContentPart::ReasoningContent(text) => estimate_tokens(text),
        ContentPart::ToolCall(call) => {
            estimate_tokens(&call.fn_name) + estimate_tokens(&call.fn_arguments.to_string())
        }
        ContentPart::ToolResponse(response) => estimate_tokens(&response.content),
        ContentPart::Binary(_) | ContentPart::Custom(_) => 0,
    }
}

fn prune_message(message: &mut ChatMessage, head: usize, tail: usize) {
    for part in message.content.iter_mut() {
        if let ContentPart::ToolResponse(response) = part
            && let Some(pruned) = prune_text(&response.content, head, tail)
        {
            response.content = pruned;
        }
    }
}

#[cfg(test)]
mod tests {
    use genai::chat::{ChatRequest, MessageContent, ToolCall, ToolResponse};

    use super::*;
    use crate::budget::PRUNE_MARKER;
    use crate::session::history::{SessionHistory, TurnStatus};

    fn window(w: usize) -> ModelWindow {
        ModelWindow {
            w,
            output: 0,
            headroom: 0,
        }
    }

    fn turn(tag: &str) -> SessionTurn {
        let user = format!("U{tag}{}", "a".repeat(396));
        let assistant = format!("A{tag}{}", "a".repeat(396));
        let chat = ChatRequest::default()
            .append_message(ChatMessage::user(user))
            .append_message(ChatMessage::assistant(MessageContent::from_text(assistant)));
        SessionTurn::new(&chat, None, TurnStatus::Complete, Vec::new())
    }

    fn big_turn(tag: &str) -> SessionTurn {
        let user = format!("U{tag}{}", "a".repeat(4_000));
        let assistant = format!("A{tag}{}", "a".repeat(396));
        let chat = ChatRequest::default()
            .append_message(ChatMessage::user(user))
            .append_message(ChatMessage::assistant(MessageContent::from_text(assistant)));
        SessionTurn::new(&chat, None, TurnStatus::Complete, Vec::new())
    }

    fn pending_turn(tag: &str, result: &str) -> SessionTurn {
        let chat = ChatRequest::default()
            .append_message(ChatMessage::user(format!("U{tag}")))
            .append_message(ChatMessage::assistant(MessageContent::from_tool_calls(
                vec![ToolCall {
                    call_id: "call_1".to_string(),
                    fn_name: "read".to_string(),
                    fn_arguments: serde_json::json!({"path": "x"}),
                    thought_signatures: None,
                }],
            )))
            .append_message(ChatMessage::from(
                ToolResponse::new("call_1", result).with_fn_name("read"),
            ));
        SessionTurn::new(&chat, None, TurnStatus::Complete, Vec::new())
    }

    fn tool_turn(tag: &str, result: &str) -> SessionTurn {
        let chat = ChatRequest::default()
            .append_message(ChatMessage::user(format!("U{tag}")))
            .append_message(ChatMessage::assistant(MessageContent::from_tool_calls(
                vec![ToolCall {
                    call_id: "call_1".to_string(),
                    fn_name: "read".to_string(),
                    fn_arguments: serde_json::json!({"path": "x"}),
                    thought_signatures: None,
                }],
            )))
            .append_message(ChatMessage::from(
                ToolResponse::new("call_1", result).with_fn_name("read"),
            ))
            .append_message(ChatMessage::assistant(MessageContent::from_text(format!(
                "A{tag}"
            ))));
        SessionTurn::new(&chat, None, TurnStatus::Complete, Vec::new())
    }

    fn json(messages: &[ChatMessage]) -> String {
        serde_json::to_string(messages).unwrap()
    }

    fn tokens(history: &[SessionTurn]) -> Vec<usize> {
        history.iter().map(turn_tokens).collect()
    }

    #[test]
    fn a_quiet_history_is_projected_byte_for_byte() {
        let history = vec![turn("0"), turn("1")];

        let messages = project_messages(
            &history,
            &tokens(&history),
            &window(10_000_000),
            &BudgetPolicy::default(),
            0,
            None,
        );

        let expected = SessionHistory {
            turns: vec![turn("0"), turn("1")],
        };
        assert_eq!(json(&messages), json(&expected.to_chat_request().messages));
    }

    #[test]
    fn an_overfull_history_drops_the_oldest_whole_turns() {
        let history = vec![turn("0"), turn("1"), turn("2"), turn("3"), turn("4")];
        let anchor = UsageAnchor { prompt_tokens: 900 };

        let messages = project_messages(
            &history,
            &tokens(&history),
            &window(1000),
            &BudgetPolicy::default(),
            0,
            Some(&anchor),
        );

        let text = json(&messages);
        assert_eq!(messages.len(), 4);
        assert!(text.contains("U3"), "{text}");
        assert!(text.contains("U4"), "{text}");
        assert!(!text.contains("U0"), "{text}");
        assert!(!text.contains("U2"), "{text}");
    }

    #[test]
    fn a_long_tool_result_is_pruned_deterministically() {
        let result = "x".repeat(2000);
        let history = vec![turn("0"), turn("1"), tool_turn("9", &result)];
        let anchor = UsageAnchor {
            prompt_tokens: 15_000,
        };
        let policy = BudgetPolicy {
            prune_head: 10,
            prune_tail: 5,
            ..BudgetPolicy::default()
        };

        let run = || {
            project_messages(
                &history,
                &tokens(&history),
                &window(16_000),
                &policy,
                0,
                Some(&anchor),
            )
        };

        let first = run();
        let second = run();
        assert_eq!(json(&first), json(&second));

        let mut pruned = String::new();
        for message in &first {
            for response in message.content.tool_responses() {
                pruned = response.content.clone();
            }
        }
        let expected = format!("{}\n\n{PRUNE_MARKER}\n\n{}", "x".repeat(10), "x".repeat(5));
        assert_eq!(pruned, expected);
    }

    #[test]
    fn a_pending_turn_is_never_evicted() {
        let history = vec![pending_turn("0", "short"), turn("1")];
        let anchor = UsageAnchor { prompt_tokens: 900 };

        let messages = project_messages(
            &history,
            &tokens(&history),
            &window(1000),
            &BudgetPolicy::default(),
            0,
            Some(&anchor),
        );

        let text = json(&messages);
        assert!(text.contains("U0"), "{text}");
        assert!(text.contains("U1"), "{text}");
    }

    #[test]
    fn an_anchor_smaller_than_a_turn_does_not_underflow() {
        let history = vec![big_turn("0"), turn("1")];
        let anchor = UsageAnchor { prompt_tokens: 900 };

        let messages = project_messages(
            &history,
            &tokens(&history),
            &window(1000),
            &BudgetPolicy::default(),
            0,
            Some(&anchor),
        );

        let text = json(&messages);
        assert_eq!(messages.len(), 2);
        assert!(text.contains("U1"), "{text}");
        assert!(!text.contains("U0"), "{text}");
    }

    #[test]
    fn an_oversized_latest_turn_is_dropped_instead_of_wedging() {
        let history = vec![big_turn("0")];
        let anchor = UsageAnchor {
            prompt_tokens: 5_000,
        };

        let messages = project_messages(
            &history,
            &tokens(&history),
            &window(1000),
            &BudgetPolicy::default(),
            0,
            Some(&anchor),
        );

        assert!(messages.is_empty());
    }
}
