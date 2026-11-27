//! Commands: a `/name` message answered without the model (§10).
//!
//! The command table is a classifier, not an executor: it parses the name,
//! decides whether this sender may run it, and formats the reply. A message
//! that names no runnable command stays ordinary text and takes the normal turn
//! path. `/help` and `/status` are stateless — their answer is built here and
//! sent by the caller, never entering the transcript. Session-control commands
//! (`/new`, `/reset`) would run inside the session task instead; none exist yet.

use std::path::PathBuf;

use crate::channel::{DeliveryTarget, SessionKey};
use crate::event::Timestamp;
use crate::permissions::Role;

/// Who may run a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Visibility {
    /// Everyone the access gate admits, group members included.
    Public,
    /// Only a target the permissions table calls an owner.
    Owner,
}

pub struct Command {
    pub name: &'static str,
    pub visibility: Visibility,
    /// One line for `/help`.
    pub summary: &'static str,
    /// Whether the answer reads [`StatusFacts`] from the database. Static
    /// answers must not cost a query for every inbound message, so only
    /// `/status` sets this and the caller reads facts just before running it.
    pub needs_facts: bool,
    /// Private so every answer goes through [`Command::answer`] with a request
    /// the caller built for this command.
    run: fn(&Request<'_>) -> String,
}

pub const COMMANDS: &[Command] = &[
    Command {
        name: "help",
        visibility: Visibility::Public,
        summary: "list the commands this chat can run",
        needs_facts: false,
        run: help,
    },
    Command {
        name: "status",
        visibility: Visibility::Owner,
        summary: "session and gateway: identity, workspace, history, token usage and tasks (owner only)",
        needs_facts: true,
        run: status,
    },
];

/// How much transcript the session carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct History {
    /// Turns recorded in the transcript.
    pub turns: usize,
    /// Last recorded activity.
    pub last_active: Option<Timestamp>,
}

/// Ticket-model work in this event's scope: open Tickets, running
/// Assignments, Workers still available for a claim, and visible Reports that
/// have not reached the user yet.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tasks {
    pub open_tickets: usize,
    pub running_assignments: usize,
    pub live_workers: usize,
    pub pending_reports: usize,
}

/// What the session's model calls have cost so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Usage {
    pub calls: u64,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub cached_tokens: u64,
    pub reasoning_tokens: u64,
}

/// Read-only facts `/status` reports, all best effort: a failed read drops its
/// line instead of failing the command.
#[derive(Debug, Clone, Default)]
pub struct StatusFacts {
    /// The chat's bound directory, when one has been materialised; commands
    /// never create it.
    pub workspace: Option<PathBuf>,
    /// The topic (thread) the event landed in, for group chats.
    pub thread: Option<String>,
    pub history: Option<History>,
    /// Usage of this session only.
    pub usage: Option<Usage>,
    /// Usage of every recorded model call.
    pub total_usage: Option<Usage>,
    /// Workers running in this event's scope (legacy `worker_state`).
    pub workers: Option<usize>,
    /// Ticket-model work in this event's scope.
    pub tasks: Option<Tasks>,
    /// "Now" for relative times; tests pin it.
    pub now: Option<Timestamp>,
}

/// Everything a stateless command may read.
pub struct Request<'a> {
    pub key: &'a SessionKey,
    pub target: &'a DeliveryTarget,
    pub role: Role,
    pub scope: &'a str,
    pub sender: Option<&'a str>,
    pub facts: StatusFacts,
}

impl Command {
    /// Whether `role` may run this command. Visibility is the command's own
    /// declaration, not something inferred from the channel.
    pub fn visible_to(&self, role: Role) -> bool {
        self.visibility == Visibility::Public || role == Role::Owner
    }

    /// The reply for this command. The caller has already matched `identify`,
    /// so this only formats.
    pub fn answer(&self, request: &Request<'_>) -> String {
        (self.run)(request)
    }
}

/// The command `text` names, if this role may run it. The caller asks this
/// first so it can skip the [`StatusFacts`] queries unless the answer needs
/// them.
pub fn identify(text: &str, role: Role) -> Option<&'static Command> {
    let name = name_of(text)?;
    let command = COMMANDS
        .iter()
        .find(|command| command.name.eq_ignore_ascii_case(name))?;
    // An unauthorized command is not an error to report; it is text that was
    // never a command, so the model sees it like any other message.
    command.visible_to(role).then_some(command)
}

/// The command name in `text`, if the line starts with one.
///
/// Only the first whitespace-delimited token counts, so `/help me` is `/help`
/// and a path such as `/tmp/x` is a command attempt named `tmp/x` (unknown, so
/// the caller treats it as ordinary text). `@botname` addresses one bot in a
/// group and is not part of the name.
fn name_of(text: &str) -> Option<&str> {
    let token = text.split_whitespace().next()?;
    let name = token.strip_prefix('/')?.split('@').next()?;
    (!name.is_empty()).then_some(name)
}

fn help(request: &Request<'_>) -> String {
    let visible = COMMANDS
        .iter()
        .filter(|command| command.visible_to(request.role))
        .collect::<Vec<_>>();
    let width = visible
        .iter()
        .map(|command| command.name.len() + 1)
        .max()
        .unwrap_or_default();

    let mut text = String::from("Commands:");
    for command in visible {
        text.push_str(&format!(
            "\n  {:<width$}  {}",
            format!("/{}", command.name),
            command.summary
        ));
    }
    text
}

fn status(request: &Request<'_>) -> String {
    let facts = &request.facts;
    let workspace = match &facts.workspace {
        Some(path) => path.display().to_string(),
        None => "(unbound)".to_string(),
    };
    let mut lines = vec![
        format!("session: {}", request.key),
        format!(
            "channel: {} {}",
            request.target.channel(),
            request.target.chat_type()
        ),
        format!("sender: {}", request.sender.unwrap_or("(unknown)")),
        format!("role: {}", role_name(request.role)),
        format!("scope: {}", request.scope),
        format!("workspace: {workspace}"),
    ];

    if let Some(thread) = &facts.thread {
        lines.push(format!("thread: {thread}"));
    }
    if let Some(history) = &facts.history {
        let last = match (history.last_active, facts.now) {
            (Some(at), Some(now)) => {
                format!("last active {}", relative(now.as_millis() - at.as_millis()))
            }
            _ => "no activity yet".to_string(),
        };
        lines.push(format!(
            "history: {} turn{} · {last}",
            history.turns,
            if history.turns == 1 { "" } else { "s" }
        ));
    }
    if let Some(usage) = &facts.usage {
        lines.push(usage_line("usage", usage));
    }
    if let Some(usage) = &facts.total_usage {
        lines.push(usage_line("total usage", usage));
    }
    if let Some(workers) = facts.workers {
        lines.push(if workers == 0 {
            "workers: none running".to_string()
        } else {
            format!("workers: {workers} running")
        });
    }
    if let Some(tasks) = &facts.tasks {
        lines.push(tasks_line(tasks));
    }

    lines.join("\n")
}

fn tasks_line(tasks: &Tasks) -> String {
    if tasks.open_tickets == 0
        && tasks.running_assignments == 0
        && tasks.live_workers == 0
        && tasks.pending_reports == 0
    {
        return "tasks: none".to_string();
    }
    format!(
        "tasks: {} · {} · {} · {}",
        count_label(tasks.open_tickets, "open ticket", "open tickets"),
        count_label(
            tasks.running_assignments,
            "running assignment",
            "running assignments"
        ),
        count_label(tasks.live_workers, "live worker", "live workers"),
        count_label(tasks.pending_reports, "pending report", "pending reports"),
    )
}

fn count_label(count: usize, one: &str, many: &str) -> String {
    format!("{count} {}", if count == 1 { one } else { many })
}

fn usage_line(label: &str, usage: &Usage) -> String {
    if usage.calls == 0 {
        return format!("{label}: no calls yet");
    }

    let mut line = format!(
        "{label}: {} calls · {} in / {} out",
        usage.calls,
        grouped(usage.prompt_tokens),
        grouped(usage.completion_tokens),
    );
    if usage.cached_tokens > 0 {
        line.push_str(&format!(" · {} cached", grouped(usage.cached_tokens)));
    }
    if usage.reasoning_tokens > 0 {
        line.push_str(&format!(" · {} reasoning", grouped(usage.reasoning_tokens)));
    }
    line
}

/// A past instant as an owner would say it: `just now`, `3m ago`, `2h ago`.
fn relative(millis: i64) -> String {
    let minutes = millis.max(0) / 60_000;
    if minutes < 1 {
        "just now".to_string()
    } else if minutes < 60 {
        format!("{minutes}m ago")
    } else if minutes < 60 * 24 {
        format!("{}h ago", minutes / 60)
    } else {
        format!("{}d ago", minutes / (60 * 24))
    }
}

/// Token counts with thousands separators, so a large bill stays readable.
fn grouped(value: u64) -> String {
    let digits = value.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index) % 3 == 0 {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

fn role_name(role: Role) -> &'static str {
    match role {
        Role::Owner => "owner",
        Role::Member => "member",
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::channel::{Channel, DeliveryTarget};

    const OWNER_HELP: &str = "Commands:\n  /help    list the commands this chat can run\n  /status  session and gateway: identity, workspace, history, token usage and tasks (owner only)";

    struct Fixture {
        target: DeliveryTarget,
        key: SessionKey,
    }

    impl Fixture {
        fn new() -> Self {
            let target = DeliveryTarget::group(Channel::Telegram, "default", "-100");
            let key = target.to_session_key("main");
            Self { target, key }
        }

        fn request(&self, role: Role, facts: StatusFacts) -> Request<'_> {
            Request {
                key: &self.key,
                target: &self.target,
                role,
                scope: "chat:telegram:group:default:-100",
                sender: Some("Alice"),
                facts,
            }
        }

        /// The answer `text` commands; fails the test by name if it does not.
        fn answer(&self, text: &str, role: Role, facts: StatusFacts) -> String {
            let command = identify(text, role)
                .unwrap_or_else(|| panic!("`{text}` is not a command for {role:?}"));
            command.answer(&self.request(role, facts))
        }
    }

    fn workspace() -> StatusFacts {
        StatusFacts {
            workspace: Some(PathBuf::from("/srv/weftic/work/group")),
            ..StatusFacts::default()
        }
    }

    #[test]
    fn help_is_public_and_lists_only_public_commands_for_a_member() {
        let fixture = Fixture::new();

        assert_eq!(
            fixture.answer("/help", Role::Member, StatusFacts::default()),
            "Commands:\n  /help  list the commands this chat can run"
        );
    }

    #[test]
    fn help_lists_owner_commands_to_an_owner() {
        let fixture = Fixture::new();

        assert_eq!(
            fixture.answer("/help", Role::Owner, StatusFacts::default()),
            OWNER_HELP
        );
    }

    #[test]
    fn a_group_addressed_command_is_still_that_command() {
        let fixture = Fixture::new();

        assert_eq!(
            fixture.answer(
                "  /HELP@weftic_bot please",
                Role::Owner,
                StatusFacts::default()
            ),
            OWNER_HELP
        );
    }

    #[test]
    fn status_reports_the_session_to_an_owner() {
        let fixture = Fixture::new();

        assert_eq!(
            fixture.answer("/status", Role::Owner, workspace()),
            "session: agent:main:telegram:default:group:-100\nchannel: telegram group\nsender: Alice\nrole: owner\nscope: chat:telegram:group:default:-100\nworkspace: /srv/weftic/work/group"
        );
    }

    #[test]
    fn status_says_unbound_when_the_chat_has_no_workspace() {
        let fixture = Fixture::new();

        assert_eq!(
            fixture.answer("/status", Role::Owner, StatusFacts::default()),
            "session: agent:main:telegram:default:group:-100\nchannel: telegram group\nsender: Alice\nrole: owner\nscope: chat:telegram:group:default:-100\nworkspace: (unbound)"
        );
    }

    #[test]
    fn status_reports_history_usage_and_workers() {
        let fixture = Fixture::new();
        let now = 1_700_000_000_000;
        let facts = StatusFacts {
            workspace: Some(PathBuf::from("/srv/weftic/work/group")),
            thread: Some("telegram:group:default:-100:topic%3A42".to_string()),
            history: Some(History {
                turns: 12,
                last_active: Some(Timestamp::from_millis(now - 3 * 60_000)),
            }),
            usage: Some(Usage {
                calls: 48,
                prompt_tokens: 1_203_411,
                completion_tokens: 34_522,
                cached_tokens: 900_000,
                reasoning_tokens: 2_000,
            }),
            total_usage: Some(Usage {
                calls: 50,
                prompt_tokens: 1_300_000,
                completion_tokens: 35_000,
                cached_tokens: 1_000_000,
                reasoning_tokens: 2_500,
            }),
            workers: Some(2),
            tasks: Some(Tasks {
                open_tickets: 3,
                running_assignments: 2,
                live_workers: 1,
                pending_reports: 4,
            }),
            now: Some(Timestamp::from_millis(now)),
        };

        assert_eq!(
            fixture.answer("/status", Role::Owner, facts),
            "session: agent:main:telegram:default:group:-100\nchannel: telegram group\nsender: Alice\nrole: owner\nscope: chat:telegram:group:default:-100\nworkspace: /srv/weftic/work/group\nthread: telegram:group:default:-100:topic%3A42\nhistory: 12 turns · last active 3m ago\nusage: 48 calls · 1,203,411 in / 34,522 out · 900,000 cached · 2,000 reasoning\ntotal usage: 50 calls · 1,300,000 in / 35,000 out · 1,000,000 cached · 2,500 reasoning\nworkers: 2 running\ntasks: 3 open tickets · 2 running assignments · 1 live worker · 4 pending reports"
        );
    }

    #[test]
    fn status_of_a_fresh_session_has_no_history_or_calls() {
        let fixture = Fixture::new();
        let facts = StatusFacts {
            history: Some(History {
                turns: 0,
                last_active: None,
            }),
            usage: Some(Usage {
                calls: 0,
                prompt_tokens: 0,
                completion_tokens: 0,
                cached_tokens: 0,
                reasoning_tokens: 0,
            }),
            workers: Some(0),
            tasks: Some(Tasks::default()),
            now: Some(Timestamp::from_millis(1_700_000_000_000)),
            ..StatusFacts::default()
        };

        assert_eq!(
            fixture.answer("/status", Role::Owner, facts),
            "session: agent:main:telegram:default:group:-100\nchannel: telegram group\nsender: Alice\nrole: owner\nscope: chat:telegram:group:default:-100\nworkspace: (unbound)\nhistory: 0 turns · no activity yet\nusage: no calls yet\nworkers: none running\ntasks: none"
        );
    }

    #[test]
    fn relative_times_and_token_groups_read_like_an_owner_says_them() {
        assert_eq!(relative(-5), "just now");
        assert_eq!(relative(0), "just now");
        assert_eq!(relative(59_000), "just now");
        assert_eq!(relative(90_000), "1m ago");
        assert_eq!(relative(3_600_000), "1h ago");
        assert_eq!(relative(2 * 86_400_000), "2d ago");
        assert_eq!(grouped(0), "0");
        assert_eq!(grouped(999), "999");
        assert_eq!(grouped(1_000), "1,000");
        assert_eq!(grouped(1_203_411), "1,203,411");
    }

    #[test]
    fn a_singular_turn_says_turn_not_turns() {
        let fixture = Fixture::new();
        let now = 1_700_000_000_000;
        let facts = StatusFacts {
            history: Some(History {
                turns: 1,
                last_active: Some(Timestamp::from_millis(now - 10_000)),
            }),
            now: Some(Timestamp::from_millis(now)),
            ..StatusFacts::default()
        };

        assert_eq!(
            fixture.answer("/status", Role::Owner, facts),
            "session: agent:main:telegram:default:group:-100\nchannel: telegram group\nsender: Alice\nrole: owner\nscope: chat:telegram:group:default:-100\nworkspace: (unbound)\nhistory: 1 turn · last active just now"
        );
    }

    #[test]
    fn an_owner_command_is_ordinary_text_for_a_member() {
        assert!(
            identify("/status", Role::Member).is_none(),
            "an owner-only command must be ordinary text for a member"
        );
    }

    #[test]
    fn an_unknown_or_path_like_slash_is_ordinary_text() {
        for text in ["/nope", "/", "/tmp/notes", "hello", ""] {
            assert!(
                identify(text, Role::Owner).is_none(),
                "`{text}` should be ordinary"
            );
        }
    }
}
