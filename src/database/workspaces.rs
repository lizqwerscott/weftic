//! Workspace bindings: which directory a chat owns, and which directories a
//! scope can see. The path is stored beside the binding so a restart never has
//! to re-derive a directory from a display name.

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use crate::database::Database;

/// One durable directory. `kind` is `chat`, `scope`, or an operator-defined
/// kind such as `repo`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceRecord {
    pub id: String,
    pub path: PathBuf,
    pub kind: String,
    pub created_at: i64,
}

/// One workspace in a scope's view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeWorkspace {
    pub workspace_id: String,
    pub path: PathBuf,
    pub kind: String,
    pub is_home: bool,
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or_default()
}

impl Database {
    pub(crate) async fn init_workspace_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS workspaces (
                     id         TEXT PRIMARY KEY,
                     path       TEXT NOT NULL UNIQUE,
                     kind       TEXT NOT NULL,
                     created_at INTEGER NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS workspaces_kind ON workspaces(kind);
                 CREATE TABLE IF NOT EXISTS chat_workspaces (
                     chat_id      TEXT PRIMARY KEY,
                     workspace_id TEXT NOT NULL REFERENCES workspaces(id),
                     created_at   INTEGER NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS chat_workspaces_workspace
                     ON chat_workspaces(workspace_id);
                 CREATE TABLE IF NOT EXISTS scope_workspaces (
                     scope_id     TEXT NOT NULL,
                     workspace_id TEXT NOT NULL REFERENCES workspaces(id),
                     is_home      INTEGER NOT NULL DEFAULT 0,
                     created_at   INTEGER NOT NULL,
                     PRIMARY KEY (scope_id, workspace_id)
                 );
                 CREATE UNIQUE INDEX IF NOT EXISTS scope_workspaces_home
                     ON scope_workspaces(scope_id) WHERE is_home = 1;",
            )?;

            Ok(())
        })
        .await
    }

    /// Insert or refresh a durable workspace. The id is stable; the path is
    /// refreshed so a migration can move a directory without losing its
    /// bindings.
    pub async fn ensure_workspace(
        &self,
        id: &str,
        path: &Path,
        kind: &str,
    ) -> Result<WorkspaceRecord> {
        let id = id.to_string();
        let lookup = id.clone();
        let path = path.to_string_lossy().to_string();
        let kind = kind.to_string();
        let at = now();

        self.write(move |conn| {
            conn.execute(
                "INSERT INTO workspaces (id, path, kind, created_at)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(id) DO UPDATE SET path = excluded.path, kind = excluded.kind",
                params![id, path, kind, at],
            )?;
            Ok(())
        })
        .await?;

        let found = self.workspace(&lookup).await?;
        found.ok_or_else(|| anyhow::anyhow!("workspace {lookup} vanished after upsert"))
    }

    pub async fn workspace(&self, id: &str) -> Result<Option<WorkspaceRecord>> {
        let id = id.to_string();

        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT id, path, kind, created_at FROM workspaces WHERE id = ?1",
                    params![id],
                    |row| {
                        Ok(WorkspaceRecord {
                            id: row.get(0)?,
                            path: PathBuf::from(row.get::<_, String>(1)?),
                            kind: row.get(2)?,
                            created_at: row.get(3)?,
                        })
                    },
                )
                .optional()?)
        })
        .await
    }

    /// The workspace bound to a chat, if the binding has been materialised.
    pub async fn chat_workspace(&self, chat_id: &str) -> Result<Option<WorkspaceRecord>> {
        let chat_id = chat_id.to_string();

        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT w.id, w.path, w.kind, w.created_at
                       FROM chat_workspaces b
                       JOIN workspaces w ON w.id = b.workspace_id
                      WHERE b.chat_id = ?1",
                    params![chat_id],
                    |row| {
                        Ok(WorkspaceRecord {
                            id: row.get(0)?,
                            path: PathBuf::from(row.get::<_, String>(1)?),
                            kind: row.get(2)?,
                            created_at: row.get(3)?,
                        })
                    },
                )
                .optional()?)
        })
        .await
    }

    /// Bind a chat to its workspace. One chat has exactly one workspace; a
    /// workspace may be shared by several chats (a repo checkout, for example).
    pub async fn bind_chat_workspace(&self, chat_id: &str, workspace_id: &str) -> Result<()> {
        let chat_id = chat_id.to_string();
        let workspace_id = workspace_id.to_string();
        let at = now();

        self.write(move |conn| {
            conn.execute(
                "INSERT INTO chat_workspaces (chat_id, workspace_id, created_at)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(chat_id) DO UPDATE SET workspace_id = excluded.workspace_id",
                params![chat_id, workspace_id, at],
            )?;
            Ok(())
        })
        .await
    }

    /// Add a workspace to a scope's view without making it the home.
    pub async fn add_scope_workspace(&self, scope: &str, workspace_id: &str) -> Result<()> {
        let scope = scope.to_string();
        let workspace_id = workspace_id.to_string();
        let at = now();

        self.write(move |conn| {
            conn.execute(
                "INSERT INTO scope_workspaces (scope_id, workspace_id, is_home, created_at)
                 VALUES (?1, ?2, 0, ?3)
                 ON CONFLICT(scope_id, workspace_id) DO NOTHING",
                params![scope, workspace_id, at],
            )?;
            Ok(())
        })
        .await
    }

    /// Make one workspace the scope's home. The partial unique index keeps a
    /// scope from ever having two.
    pub async fn set_scope_home(&self, scope: &str, workspace_id: &str) -> Result<()> {
        let scope = scope.to_string();
        let workspace_id = workspace_id.to_string();
        let at = now();

        self.write(move |conn| {
            let tx = conn.transaction()?;
            tx.execute(
                "UPDATE scope_workspaces SET is_home = 0 WHERE scope_id = ?1",
                params![scope],
            )?;
            tx.execute(
                "INSERT INTO scope_workspaces (scope_id, workspace_id, is_home, created_at)
                 VALUES (?1, ?2, 1, ?3)
                 ON CONFLICT(scope_id, workspace_id) DO UPDATE SET is_home = 1",
                params![scope, workspace_id, at],
            )?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    /// Every workspace in a scope's view, home first.
    pub async fn scope_workspaces(&self, scope: &str) -> Result<Vec<ScopeWorkspace>> {
        let scope = scope.to_string();

        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT w.id, w.path, w.kind, s.is_home
                   FROM scope_workspaces s
                   JOIN workspaces w ON w.id = s.workspace_id
                  WHERE s.scope_id = ?1
                  ORDER BY s.is_home DESC, w.path",
            )?;
            let rows = statement.query_map(params![scope], |row| {
                Ok(ScopeWorkspace {
                    workspace_id: row.get(0)?,
                    path: PathBuf::from(row.get::<_, String>(1)?),
                    kind: row.get(2)?,
                    is_home: row.get::<_, i64>(3)? != 0,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Drop auto-managed chat workspaces that no longer belong to `scope`.
    /// Operator-added workspaces (kind != `chat`) stay.
    pub async fn prune_scope_chat_workspaces(&self, scope: &str, keep: &[String]) -> Result<()> {
        let scope = scope.to_string();
        let keep = keep.to_vec();

        self.write(move |conn| {
            let mut statement = conn.prepare(
                "SELECT s.workspace_id
                   FROM scope_workspaces s
                   JOIN workspaces w ON w.id = s.workspace_id
                  WHERE s.scope_id = ?1 AND w.kind = 'chat'",
            )?;
            let existing = statement
                .query_map(params![scope], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(statement);

            for workspace_id in existing {
                if !keep.iter().any(|id| id == &workspace_id) {
                    conn.execute(
                        "DELETE FROM scope_workspaces WHERE scope_id = ?1 AND workspace_id = ?2",
                        params![scope, workspace_id],
                    )?;
                }
            }
            Ok(())
        })
        .await
    }
}
