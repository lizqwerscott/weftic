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
    pub run: fn(&Request<'_>) -> String,
}

pub const COMMANDS: &[Command] = &[
    Command {
        name: "help",
        visibility: Visibility::Public,
        summary: "list the commands this chat can run",
        run: help,
    },
    Command {
        name: "status",
        visibility: Visibility::Owner,
        summary: "this session's key, role, scope and workspace (owner only)",
        run: status,
    },
];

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
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Answer `text` directly; the event is not turned into a model turn.
    Reply(String),
    /// Not a command, or not one this sender may run: the message is ordinary.
    Ordinary,
}

pub fn dispatch(request: &Request<'_>) -> Action {
    let Some(name) = name_of(request.text) else {
        return Action::Ordinary;
    };
    let Some(command) = COMMANDS
        .iter()
        .find(|command| command.name.eq_ignore_ascii_case(name))
    else {
        return Action::Ordinary;
    };
    if command.visibility == Visibility::Owner && request.role != Role::Owner {
        // An unauthorized command is not an error to report; it is text that
        // was never a command, so the model sees it like any other message.
        return Action::Ordinary;
    }

    Action::Reply((command.run)(request))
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
    format!(
        "session: {}\nchannel: {} {}\nsender: {}\nrole: {}\nscope: {}\nworkspace: {workspace}",
        request.key,
        request.target.channel(),
        request.target.chat_type(),
        request.sender.unwrap_or("(unknown)"),
        role_name(request.role),
        request.scope,
    )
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
                "Commands:\n  /help    list the commands this chat can run\n  /status  this session's key, role, scope and workspace (owner only)"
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
                "Commands:\n  /help    list the commands this chat can run\n  /status  this session's key, role, scope and workspace (owner only)"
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
