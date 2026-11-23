//! One-shot migration from the pre-scope workspace layout.
//!
//! The old layout put a chat at base/<channel>/<chat_type>/<target> and let
//! the router and every worker share base itself. The scoped layout puts chats
//! under base/chats/ and scope homes under base/scopes/. This module moves the
//! old chat directories into the new spelling once, before any channel starts,
//! and archives everything it cannot attribute.
//!
//! It is idempotent: a second run finds no old chat directory and does nothing.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow};
use serde::Serialize;
use tracing::{info, warn};

use crate::database::Database;
use crate::database::chats::ChatRow;
use crate::workspace::chat_workspace_path;

/// One filesystem action taken by the migration, recorded for rollback.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct MigrationAction {
    pub action: String,
    pub from: String,
    pub to: String,
}

/// What a run changed. Empty means the layout was already current.
#[derive(Debug, Default, Clone)]
pub struct MigrationReport {
    pub actions: Vec<MigrationAction>,
    pub manifest: Option<PathBuf>,
}

/// Migrate base to the scoped layout. Runs before channels are registered, so
/// no session can observe a half-moved tree.
pub async fn migrate_workspaces(base: &Path, database: &Database) -> Result<MigrationReport> {
    fs::create_dir_all(base)
        .with_context(|| format!("creating workspace base {}", base.display()))?;

    let chats = database.list_chats(usize::MAX).await?;
    let mut by_old: BTreeMap<PathBuf, Vec<&ChatRow>> = BTreeMap::new();
    for chat in &chats {
        let old = base
            .join(&chat.channel)
            .join(&chat.chat_type)
            .join(&chat.platform_id);
        if old.is_dir() {
            by_old.entry(old).or_default().push(chat);
        }
    }

    let mut actions = Vec::new();
    for (old, rows) in by_old {
        if rows.len() == 1 {
            let new = chat_workspace_path(base, &rows[0].id);
            if new.exists() {
                merge_tree(&old, &new)
                    .with_context(|| format!("merging {} into {}", old.display(), new.display()))?;
                remove_tree(&old)?;
                actions.push(action("merged", &old, &new));
            } else {
                move_tree(&old, &new)?;
                actions.push(action("moved", &old, &new));
            }
        } else {
            // One old directory served several accounts. Copy it to each new
            // path and keep the original archived rather than guessing an owner.
            for row in rows {
                let new = chat_workspace_path(base, &row.id);
                merge_tree(&old, &new)
                    .with_context(|| format!("copying {} to {}", old.display(), new.display()))?;
                actions.push(action("copied", &old, &new));
            }
        }
    }

    let stamp = stamp();
    let legacy = base.join("_legacy").join(&stamp);
    let mut archived = false;
    for entry in fs::read_dir(base).with_context(|| format!("reading {}", base.display()))? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if matches!(name.as_ref(), "chats" | "scopes" | "_legacy") {
            continue;
        }
        let from = entry.path();
        let to = legacy.join(name.as_ref());
        if let Some(parent) = to.parent() {
            fs::create_dir_all(parent)?;
        }
        move_tree(&from, &to)
            .with_context(|| format!("archiving {} to {}", from.display(), to.display()))?;
        actions.push(action("archived", &from, &to));
        archived = true;
    }

    if actions.is_empty() {
        return Ok(MigrationReport::default());
    }

    fs::create_dir_all(&legacy)?;
    let manifest = legacy.join("manifest.json");
    let body = serde_json::to_vec_pretty(&actions)?;
    fs::write(&manifest, body).with_context(|| format!("writing {}", manifest.display()))?;

    if archived {
        warn!(
            target: "workspace",
            "archived unattributed workspace directories under {}",
            legacy.display()
        );
    }
    info!(
        target: "workspace",
        "migrated {} workspace path(s); manifest at {}",
        actions.len(),
        manifest.display()
    );

    Ok(MigrationReport {
        actions,
        manifest: Some(manifest),
    })
}

fn action(action: &str, from: &Path, to: &Path) -> MigrationAction {
    MigrationAction {
        action: action.to_string(),
        from: from.display().to_string(),
        to: to.display().to_string(),
    }
}

fn stamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or_default();
    format!("unix-{secs}")
}

/// Move a directory, copying when the source and target are on different
/// filesystems. The target must not exist.
fn move_tree(from: &Path, to: &Path) -> Result<()> {
    if let Some(parent) = to.parent() {
        fs::create_dir_all(parent)?;
    }
    match fs::rename(from, to) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::CrossesDevices => {
            copy_tree(from, to)?;
            remove_tree(from)
        }
        Err(error) => Err(anyhow!(
            "moving {} to {} failed: {error}",
            from.display(),
            to.display()
        )),
    }
}

fn remove_tree(path: &Path) -> Result<()> {
    if path.is_dir() {
        fs::remove_dir_all(path).with_context(|| format!("removing {}", path.display()))?;
    } else if path.exists() {
        fs::remove_file(path).with_context(|| format!("removing {}", path.display()))?;
    }
    Ok(())
}

/// Copy from into to, creating or merging directories and overwriting files.
fn merge_tree(from: &Path, to: &Path) -> Result<()> {
    if !from.is_dir() {
        return Err(anyhow!("{} is not a directory", from.display()));
    }
    fs::create_dir_all(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let source = entry.path();
        let target = to.join(entry.file_name());
        let kind = entry.file_type()?;
        if kind.is_dir() {
            merge_tree(&source, &target)?;
        } else if kind.is_symlink() {
            let link = fs::read_link(&source)?;
            if target.exists() {
                remove_tree(&target)?;
            }
            std::os::unix::fs::symlink(link, &target)?;
        } else {
            if target.is_dir() {
                remove_tree(&target)?;
            }
            fs::copy(&source, &target)
                .with_context(|| format!("copying {} to {}", source.display(), target.display()))?;
        }
    }
    Ok(())
}

fn copy_tree(from: &Path, to: &Path) -> Result<()> {
    merge_tree(from, to)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, ChannelChatType, DeliveryTarget};
    use crate::thread::{ChatDescriptor, ChatId};

    fn chat(target: &str, account: &str) -> ChatDescriptor {
        let target = DeliveryTarget::direct(Channel::Telegram, account, target);
        ChatDescriptor {
            id: ChatId::new(&target),
            channel: Channel::Telegram,
            chat_type: ChannelChatType::Direct,
            account_id: account.to_string(),
            platform_id: target.target_id().to_string(),
        }
    }

    async fn database_with(chats: &[ChatDescriptor]) -> Database {
        let database = Database::in_memory().await.unwrap();
        for chat in chats {
            database.observe_chat(chat).await.unwrap();
        }
        database
    }

    fn temp_base(tag: &str) -> PathBuf {
        crate::workspace::temp_base(tag)
    }

    #[tokio::test]
    async fn a_unique_old_chat_directory_moves_to_its_chat_workspace() {
        let base = temp_base("migrate-unique");
        let chat = chat("42", "default");
        let old = base.join("telegram").join("direct").join("42");
        fs::create_dir_all(&old).unwrap();
        fs::write(old.join("note.txt"), "hello").unwrap();
        let database = database_with(std::slice::from_ref(&chat)).await;

        let report = migrate_workspaces(&base, &database).await.unwrap();

        let new = chat_workspace_path(&base, chat.id.as_str());
        assert_eq!(fs::read_to_string(new.join("note.txt")).unwrap(), "hello");
        assert!(!old.exists());
        assert!(report.actions.iter().any(|action| action.action == "moved"));
    }

    #[tokio::test]
    async fn a_shared_old_directory_is_copied_to_every_account() {
        let base = temp_base("migrate-shared");
        let first = chat("42", "a");
        let second = chat("42", "b");
        let old = base.join("telegram").join("direct").join("42");
        fs::create_dir_all(&old).unwrap();
        fs::write(old.join("note.txt"), "hello").unwrap();
        let database = database_with(&[first.clone(), second.clone()]).await;

        let report = migrate_workspaces(&base, &database).await.unwrap();

        for chat in [&first, &second] {
            let new = chat_workspace_path(&base, chat.id.as_str());
            assert_eq!(fs::read_to_string(new.join("note.txt")).unwrap(), "hello");
        }
        assert!(
            report
                .actions
                .iter()
                .any(|action| action.action == "copied")
        );
        assert!(!old.exists(), "the shared source is archived");
    }

    #[tokio::test]
    async fn unattributed_directories_are_archived() {
        let base = temp_base("migrate-archive");
        let router = base.join("router");
        fs::create_dir_all(&router).unwrap();
        fs::write(router.join("stale.txt"), "x").unwrap();
        let database = database_with(&[]).await;

        let report = migrate_workspaces(&base, &database).await.unwrap();

        assert!(!router.exists());
        let manifest = report.manifest.expect("a manifest");
        let body = fs::read_to_string(&manifest).unwrap();
        assert!(body.contains("archived"));
    }

    #[tokio::test]
    async fn a_second_run_is_a_no_op() {
        let base = temp_base("migrate-idempotent");
        let chat = chat("42", "default");
        let old = base.join("telegram").join("direct").join("42");
        fs::create_dir_all(&old).unwrap();
        let database = database_with(&[chat]).await;

        migrate_workspaces(&base, &database).await.unwrap();
        let again = migrate_workspaces(&base, &database).await.unwrap();

        assert!(again.actions.is_empty(), "{:?}", again.actions);
        assert!(again.manifest.is_none());
    }
}
