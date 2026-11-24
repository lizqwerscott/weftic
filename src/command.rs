//! Commands: a `/name` message answered without the model (§10).
//!
//! The dispatcher is a classifier, not an executor: it parses the command name,
//! decides whether this sender may run it, and returns either the reply text or
//! `Ordinary` so the message takes the normal turn path. `/help` and `/status`
//! are stateless — their answer is built here and sent by the caller, never
//! entering the transcript. Session-control commands (`/new`, `/reset`) would
//! run inside the session task instead; none exist yet.

use std::path::Path;

use crate::channel::{DeliveryTarget, SessionKey};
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
    /// Whether the answer reads [`Facts`] from the database. Static answers
    /// must not cost a query for every inbound message, so only `/status` sets
    /// this and the caller reads facts just before running it.
    pub needs_facts: bool,
    pub run: fn(&Request<'_>) -> String,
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
        summary: "this session: identity, workspace, history, usage and workers (owner only)",
        needs_facts: true,
        run: status,
    },
];

/// Read-only facts a command may report, all best effort: a failed read drops
/// its line instead of failing the command.
#[derive(Debug, Clone, Default)]
pub struct Facts {
    /// The topic (thread) the event landed in, for group chats.
    pub thread: Option<String>,
    /// Turns recorded in the transcript.
    pub turns: Option<usize>,
    /// Last recorded activity, epoch milliseconds.
    pub last_active: Option<i64>,
    /// Model calls and the tokens they spent on this session.
    pub calls: Option<u64>,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    /// Workers running in this event's scope.
    pub workers: Option<usize>,
    /// "Now" for relative times, epoch milliseconds; tests pin it.
    pub now: Option<i64>,
}

/// Everything a stateless command may read. `workspace` is the chat's bound
/// directory when one has been materialised; commands never create it.
pub struct Request<'a> {
    pub text: &'a str,
    pub key: &'a SessionKey,
    pub target: &'a DeliveryTarget,
    pub role: Role,
    pub scope: &'a str,
    pub workspace: Option<&'a Path>,
    pub sender: Option<&'a str>,
    pub facts: Facts,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Answer `text` directly; the event is not turned into a model turn.
    Reply(String),
    /// Not a command, or not one this sender may run: the message is ordinary.
    Ordinary,
}

/// The command `text` names, if this role may run it. The caller asks this
/// first so it can skip the [`Facts`] queries unless the answer needs them.
pub fn identify(text: &str, role: Role) -> Option<&'static Command> {
    let name = name_of(text)?;
    let command = COMMANDS
        .iter()
        .find(|command| command.name.eq_ignore_ascii_case(name))?;
    // An unauthorized command is not an error to report; it is text that was
    // never a command, so the model sees it like any other message.
    (command.visibility == Visibility::Public || role == Role::Owner).then_some(command)
}

pub fn dispatch(request: &Request<'_>) -> Action {
    match identify(request.text, request.role) {
        Some(command) => Action::Reply((command.run)(request)),
        None => Action::Ordinary,
    }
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
        .filter(|command| command.visibility == Visibility::Public || request.role == Role::Owner)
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
    let workspace = match request.workspace {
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

    let facts = &request.facts;
    if let Some(thread) = &facts.thread {
        lines.push(format!("thread: {thread}"));
    }
    if let Some(turns) = facts.turns {
        let last = match (facts.last_active, facts.now) {
            (Some(at), Some(now)) => format!("last active {}", relative(now - at)),
            _ => "no activity yet".to_string(),
        };
        lines.push(format!(
            "history: {turns} turn{} · {last}",
            if turns == 1 { "" } else { "s" }
        ));
    }
    if let Some(calls) = facts.calls {
        if calls == 0 {
            lines.push("usage: no calls yet".to_string());
        } else {
            lines.push(format!(
                "usage: {calls} calls · {} in / {} out",
                grouped(facts.prompt_tokens.unwrap_or(0)),
                grouped(facts.completion_tokens.unwrap_or(0)),
            ));
        }
    }
    if let Some(workers) = facts.workers {
        lines.push(if workers == 0 {
            "workers: none running".to_string()
        } else {
            format!("workers: {workers} running")
        });
    }

    lines.join("\n")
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
    use std::path::Path;

    use super::*;
    use crate::channel::{Channel, DeliveryTarget};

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

        fn request<'a>(
            &'a self,
            text: &'a str,
            role: Role,
            workspace: Option<&'a Path>,
        ) -> Request<'a> {
            Request {
                text,
                key: &self.key,
                target: &self.target,
                role,
                scope: "chat:telegram:group:default:-100",
                workspace,
                sender: Some("Alice"),
                facts: Facts::default(),
            }
        }
    }

    #[test]
    fn help_is_public_and_lists_only_public_commands_for_a_member() {
        let fixture = Fixture::new();
        let request = fixture.request("/help", Role::Member, None);

        assert_eq!(
            dispatch(&request),
            Action::Reply("Commands:\n  /help  list the commands this chat can run".to_string())
        );
    }

    #[test]
    fn help_lists_owner_commands_to_an_owner() {
        let fixture = Fixture::new();
        let request = fixture.request("/help", Role::Owner, None);

        assert_eq!(
            dispatch(&request),
            Action::Reply(
                "Commands:\n  /help    list the commands this chat can run\n  /status  this session: identity, workspace, history, usage and workers (owner only)"
                    .to_string()
            )
        );
    }

    #[test]
    fn a_group_addressed_command_is_still_that_command() {
        let fixture = Fixture::new();
        let request = fixture.request("  /HELP@weftic_bot please", Role::Owner, None);

        assert_eq!(
            dispatch(&request),
            Action::Reply(
                "Commands:\n  /help    list the commands this chat can run\n  /status  this session: identity, workspace, history, usage and workers (owner only)"
                    .to_string()
            )
        );
    }

    #[test]
    fn status_reports_the_session_to_an_owner() {
        let fixture = Fixture::new();
        let workspace = Path::new("/srv/weftic/work/group");
        let request = fixture.request("/status", Role::Owner, Some(workspace));

        assert_eq!(
            dispatch(&request),
            Action::Reply(
                "session: agent:main:telegram:default:group:-100\nchannel: telegram group\nsender: Alice\nrole: owner\nscope: chat:telegram:group:default:-100\nworkspace: /srv/weftic/work/group"
                    .to_string()
            )
        );
    }

    #[test]
    fn status_says_unbound_when_the_chat_has_no_workspace() {
        let fixture = Fixture::new();
        let request = fixture.request("/status", Role::Owner, None);

        assert_eq!(
            dispatch(&request),
            Action::Reply(
                "session: agent:main:telegram:default:group:-100\nchannel: telegram group\nsender: Alice\nrole: owner\nscope: chat:telegram:group:default:-100\nworkspace: (unbound)"
                    .to_string()
            )
        );
    }

    #[test]
    fn status_reports_history_usage_and_workers() {
        let fixture = Fixture::new();
        let workspace = Path::new("/srv/weftic/work/group");
        let now = 1_700_000_000_000;
        let mut request = fixture.request("/status", Role::Owner, Some(workspace));
        request.facts = Facts {
            thread: Some("telegram:group:default:-100:topic%3A42".to_string()),
            turns: Some(12),
            last_active: Some(now - 3 * 60_000),
            calls: Some(48),
            prompt_tokens: Some(1_203_411),
            completion_tokens: Some(34_522),
            workers: Some(2),
            now: Some(now),
        };

        assert_eq!(
            dispatch(&request),
            Action::Reply(
                "session: agent:main:telegram:default:group:-100\nchannel: telegram group\nsender: Alice\nrole: owner\nscope: chat:telegram:group:default:-100\nworkspace: /srv/weftic/work/group\nthread: telegram:group:default:-100:topic%3A42\nhistory: 12 turns · last active 3m ago\nusage: 48 calls · 1,203,411 in / 34,522 out\nworkers: 2 running"
                    .to_string()
            )
        );
    }

    #[test]
    fn status_of_a_fresh_session_has_no_history_or_calls() {
        let fixture = Fixture::new();
        let mut request = fixture.request("/status", Role::Owner, None);
        request.facts = Facts {
            turns: Some(0),
            calls: Some(0),
            prompt_tokens: Some(0),
            completion_tokens: Some(0),
            workers: Some(0),
            now: Some(1_700_000_000_000),
            ..Facts::default()
        };

        assert_eq!(
            dispatch(&request),
            Action::Reply(
                "session: agent:main:telegram:default:group:-100\nchannel: telegram group\nsender: Alice\nrole: owner\nscope: chat:telegram:group:default:-100\nworkspace: (unbound)\nhistory: 0 turns · no activity yet\nusage: no calls yet\nworkers: none running"
                    .to_string()
            )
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
        let mut request = fixture.request("/status", Role::Owner, None);
        request.facts = Facts {
            turns: Some(1),
            last_active: Some(now - 10_000),
            now: Some(now),
            ..Facts::default()
        };

        assert_eq!(
            dispatch(&request),
            Action::Reply(
                "session: agent:main:telegram:default:group:-100\nchannel: telegram group\nsender: Alice\nrole: owner\nscope: chat:telegram:group:default:-100\nworkspace: (unbound)\nhistory: 1 turn · last active just now"
                    .to_string()
            )
        );
    }

    #[test]
    fn an_owner_command_is_ordinary_text_for_a_member() {
        let fixture = Fixture::new();
        let request = fixture.request("/status", Role::Member, None);

        assert_eq!(dispatch(&request), Action::Ordinary);
    }

    #[test]
    fn an_unknown_or_path_like_slash_is_ordinary_text() {
        let fixture = Fixture::new();

        for text in ["/nope", "/", "/tmp/notes", "hello", ""] {
            let request = fixture.request(text, Role::Owner, None);
            assert_eq!(
                dispatch(&request),
                Action::Ordinary,
                "`{text}` should be ordinary"
            );
        }
    }
}
