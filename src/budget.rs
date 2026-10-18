pub fn estimate_tokens(text: &str) -> usize {
    let mut wide = 0usize;
    let mut narrow = 0usize;

    for ch in text.chars() {
        if ch as u32 >= 0x2E80 {
            wide += 1;
        } else {
            narrow += 1;
        }
    }

    wide + narrow.div_ceil(4)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CostClass {
    Discard,
    Prune,
    Evict,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ComponentKind {
    Steps,
    History,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct UsageAnchor {
    pub prompt_tokens: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModelWindow {
    pub w: usize,
    pub output: usize,
    pub headroom: usize,
}

pub const DEFAULT_HEADROOM: usize = 65_536;

pub const DISCARD_RATIO: f32 = 0.6;
pub const PRUNE_RATIO: f32 = 0.8;
pub const STOP_RATIO: f32 = 0.95;

impl ModelWindow {
    pub fn new(w: usize, output: usize, headroom: usize) -> Self {
        Self {
            w,
            output,
            headroom: headroom.min(w / 10),
        }
    }

    pub fn line(&self, ratio: f32) -> usize {
        let by_ratio = (self.w as f64 * ratio as f64).round() as usize;
        let by_room = self
            .w
            .saturating_sub(self.output)
            .saturating_sub(self.headroom);
        by_ratio.min(by_room)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BudgetPolicy {
    pub tool_result_cap_tokens: usize,
    pub prune_head: usize,
    pub prune_tail: usize,
}

impl Default for BudgetPolicy {
    fn default() -> Self {
        Self {
            tool_result_cap_tokens: 0,
            prune_head: 4096,
            prune_tail: 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Component {
    pub kind: ComponentKind,
    pub tokens: usize,
    pub cost: CostClass,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Prune { head: usize, tail: usize },
    Evict,
    Fail,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PrunePlan {
    pub fill_ratio: f32,
    pub actions: Vec<(ComponentKind, Action)>,
}

pub fn plan(
    components: &[Component],
    window: &ModelWindow,
    policy: &BudgetPolicy,
    used: usize,
) -> PrunePlan {
    let ceiling = window.line(STOP_RATIO);
    let fill_ratio = if ceiling == 0 {
        1.0
    } else {
        used as f32 / ceiling as f32
    };

    let mut actions = Vec::new();

    if used >= window.w {
        actions.push((ComponentKind::History, Action::Fail));
        return PrunePlan {
            fill_ratio,
            actions,
        };
    }

    if fill_ratio >= STOP_RATIO {
        for component in components.iter().filter(|c| c.cost == CostClass::Evict) {
            actions.push((component.kind, Action::Evict));
        }
        return PrunePlan {
            fill_ratio,
            actions,
        };
    }

    if fill_ratio >= PRUNE_RATIO {
        for component in components.iter().filter(|c| c.cost == CostClass::Discard) {
            actions.push((component.kind, Action::Evict));
        }
        for component in components.iter().filter(|c| c.cost == CostClass::Prune) {
            actions.push((
                component.kind,
                Action::Prune {
                    head: policy.prune_head,
                    tail: policy.prune_tail,
                },
            ));
        }
        for component in components.iter().filter(|c| c.cost == CostClass::Evict) {
            actions.push((component.kind, Action::Evict));
        }
        return PrunePlan {
            fill_ratio,
            actions,
        };
    }

    if fill_ratio >= DISCARD_RATIO {
        for component in components.iter().filter(|c| c.cost == CostClass::Discard) {
            actions.push((component.kind, Action::Evict));
        }
    }

    PrunePlan {
        fill_ratio,
        actions,
    }
}

pub const PRUNE_MARKER: &str = "[... tool result middle pruned ...]";

pub fn prune_text(text: &str, head: usize, tail: usize) -> Option<String> {
    let len = text.chars().count();
    if len <= head + tail {
        return None;
    }

    let front: String = text.chars().take(head).collect();
    let back: String = text.chars().skip(len - tail).collect();
    Some(format!("{front}\n\n{PRUNE_MARKER}\n\n{back}"))
}

pub fn cap_tool_result(text: &str, cap_tokens: usize) -> Option<String> {
    if cap_tokens == 0 || estimate_tokens(text) <= cap_tokens {
        return None;
    }

    let head = cap_tokens * 4 / 5;
    prune_text(text, head, cap_tokens - head)
}

pub fn tool_result_cap(window: &ModelWindow, policy: &BudgetPolicy) -> usize {
    if policy.tool_result_cap_tokens > 0 {
        policy.tool_result_cap_tokens
    } else {
        64_000.min(window.w / 4)
    }
}

pub fn overhead_fits(window: &ModelWindow, fixed_tokens: usize) -> bool {
    fixed_tokens
        .saturating_add(window.output)
        .saturating_add(window.headroom)
        < window.w
}

#[cfg(test)]
mod tests {
    use super::*;

    fn window(w: usize) -> ModelWindow {
        ModelWindow {
            w,
            output: 0,
            headroom: 0,
        }
    }

    fn component(kind: ComponentKind, tokens: usize, cost: CostClass) -> Component {
        Component { kind, tokens, cost }
    }

    #[test]
    fn estimate_tokens_counts_ascii_at_a_quarter() {
        assert_eq!(estimate_tokens(""), 0);
        assert_eq!(estimate_tokens("ab"), 1);
        assert_eq!(estimate_tokens("abcd"), 1);
        assert_eq!(estimate_tokens("abcde"), 2);
    }

    #[test]
    fn estimate_tokens_counts_wide_characters_one_each() {
        assert_eq!(estimate_tokens("你好世界"), 4);
        assert_eq!(estimate_tokens("こんにちは"), 5);
    }

    #[test]
    fn estimate_tokens_mixes_widths() {
        assert_eq!(estimate_tokens("你好abcd"), 3);
    }

    #[test]
    fn a_new_window_caps_headroom_at_a_tenth() {
        let wide = ModelWindow::new(1_000_000, 0, DEFAULT_HEADROOM);
        assert_eq!(wide.headroom, 65_536);

        let narrow = ModelWindow::new(100_000, 0, DEFAULT_HEADROOM);
        assert_eq!(narrow.headroom, 10_000);
    }

    #[test]
    fn a_trigger_line_takes_the_room_bounded_minimum() {
        let roomy = window(100_000);
        assert_eq!(roomy.line(0.95), 95_000);

        let tight = ModelWindow {
            w: 100_000,
            output: 30_000,
            headroom: 10_000,
        };
        assert_eq!(tight.line(0.6), 60_000);
        assert_eq!(tight.line(0.95), 60_000);
    }

    #[test]
    fn a_quiet_window_keeps_everything() {
        let components = [component(ComponentKind::History, 50_000, CostClass::Evict)];
        let plan = plan(
            &components,
            &window(100_000),
            &BudgetPolicy::default(),
            50_000,
        );

        assert_eq!(plan.actions, vec![]);
    }

    #[test]
    fn the_sixty_percent_tier_discards_zero_loss_components() {
        let components = [component(ComponentKind::Steps, 60_000, CostClass::Discard)];
        let plan = plan(
            &components,
            &window(100_000),
            &BudgetPolicy::default(),
            60_000,
        );

        assert_eq!(plan.actions, vec![(ComponentKind::Steps, Action::Evict)]);
    }

    #[test]
    fn the_sixty_percent_tier_is_a_no_op_without_discardable_components() {
        let components = [component(ComponentKind::History, 60_000, CostClass::Evict)];
        let plan = plan(
            &components,
            &window(100_000),
            &BudgetPolicy::default(),
            60_000,
        );

        assert_eq!(plan.actions, vec![]);
    }

    #[test]
    fn the_eighty_percent_tier_prunes_then_evicts_in_cost_order() {
        let components = [
            component(ComponentKind::History, 70_000, CostClass::Evict),
            component(ComponentKind::Steps, 10_000, CostClass::Prune),
        ];
        let plan = plan(
            &components,
            &window(100_000),
            &BudgetPolicy::default(),
            80_000,
        );

        assert_eq!(
            plan.actions,
            vec![
                (
                    ComponentKind::Steps,
                    Action::Prune {
                        head: 4096,
                        tail: 1024
                    }
                ),
                (ComponentKind::History, Action::Evict),
            ]
        );
    }

    #[test]
    fn the_ninety_five_percent_tier_evicts() {
        let components = [component(ComponentKind::History, 95_000, CostClass::Evict)];
        let plan = plan(
            &components,
            &window(100_000),
            &BudgetPolicy::default(),
            95_000,
        );

        assert_eq!(plan.actions, vec![(ComponentKind::History, Action::Evict)]);
    }

    #[test]
    fn filling_the_whole_window_fails() {
        let components = [component(ComponentKind::History, 100_000, CostClass::Evict)];
        let plan = plan(
            &components,
            &window(100_000),
            &BudgetPolicy::default(),
            100_000,
        );

        assert_eq!(plan.actions, vec![(ComponentKind::History, Action::Fail)]);
    }

    #[test]
    fn used_drives_the_fill_ratio() {
        let components = [component(ComponentKind::History, 1_000, CostClass::Evict)];
        let plan = plan(
            &components,
            &window(100_000),
            &BudgetPolicy::default(),
            80_000,
        );

        assert!((plan.fill_ratio - 80_000.0 / 95_000.0).abs() < 1e-6);
        assert_eq!(plan.actions, vec![(ComponentKind::History, Action::Evict)]);
    }

    #[test]
    fn prune_text_splits_head_marker_tail() {
        let text = "abcdefghij";
        assert_eq!(
            prune_text(text, 3, 2),
            Some(format!("abc\n\n{PRUNE_MARKER}\n\nij"))
        );
        assert_eq!(prune_text("abc", 3, 2), None);
    }

    #[test]
    fn cap_tool_result_is_none_under_the_cap() {
        assert_eq!(cap_tool_result("short", 100), None);
        assert_eq!(cap_tool_result("anything", 0), None);
    }

    #[test]
    fn cap_tool_result_truncates_over_the_cap() {
        let text = "x".repeat(10_000);
        let capped = cap_tool_result(&text, 100).expect("over the cap");

        assert!(capped.contains(PRUNE_MARKER));
        assert!(capped.chars().count() <= 100 + PRUNE_MARKER.len() + 4);
    }

    #[test]
    fn the_tool_result_cap_falls_back_to_a_quarter_window() {
        let policy = BudgetPolicy::default();
        assert_eq!(tool_result_cap(&window(100_000), &policy), 25_000);
        assert_eq!(tool_result_cap(&window(10_000_000), &policy), 64_000);

        let explicit = BudgetPolicy {
            tool_result_cap_tokens: 500,
            ..BudgetPolicy::default()
        };
        assert_eq!(tool_result_cap(&window(100_000), &explicit), 500);
    }

    #[test]
    fn overhead_fits_reserves_output_and_headroom() {
        let roomy = ModelWindow {
            w: 100_000,
            output: 10_000,
            headroom: 10_000,
        };
        assert!(overhead_fits(&roomy, 50_000));
        assert!(!overhead_fits(&roomy, 80_000));
    }
}
