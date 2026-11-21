use std::path::PathBuf;

use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use super::Database;

#[derive(Debug, Clone)]
pub struct JobRecord {
    pub id: String,
    pub owner: String,
    pub label: String,
    pub status: String,
    pub detail: Option<String>,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub spill: Vec<PathBuf>,
    pub instance: String,
    pub ring: String,
}

const COLUMNS: &str =
    "id, owner, label, status, detail, started_at, finished_at, spill, instance, ring";

impl Database {
    pub async fn init_jobs_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS jobs (
                   id         TEXT PRIMARY KEY,
                   owner      TEXT NOT NULL,
                   label      TEXT NOT NULL,
                   status     TEXT NOT NULL,
                   detail     TEXT,
                   started_at INTEGER NOT NULL,
                   finished_at INTEGER,
                   spill      TEXT NOT NULL DEFAULT '',
                   instance   TEXT NOT NULL DEFAULT '',
                   ring       TEXT NOT NULL DEFAULT ''
                 );
                 CREATE INDEX IF NOT EXISTS jobs_owner ON jobs(owner);",
            )?;
            // The table predates persistence of the owning process and the ring
            // snapshot; add the columns to an existing database in place.
            ensure_column(conn, "instance", "TEXT NOT NULL DEFAULT ''")?;
            ensure_column(conn, "ring", "TEXT NOT NULL DEFAULT ''")?;
            Ok(())
        })
        .await
    }

    pub async fn record_job_started(
        &self,
        id: &str,
        owner: &str,
        label: &str,
        started_at: u64,
        instance: &str,
    ) -> Result<()> {
        let (id, owner, label, instance) = (
            id.to_owned(),
            owner.to_owned(),
            label.to_owned(),
            instance.to_owned(),
        );
        self.write(move |conn| {
            conn.execute(
                "INSERT OR REPLACE INTO jobs (id, owner, label, status, detail, started_at, finished_at, spill, instance, ring)
                 VALUES (?1, ?2, ?3, 'running', NULL, ?4, NULL, '', ?5, '')",
                params![id, owner, label, started_at as i64, instance],
            )?;
            Ok(())
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_job_settled(
        &self,
        id: &str,
        status: &str,
        detail: Option<&str>,
        finished_at: u64,
        spill: &[PathBuf],
        ring: &str,
    ) -> Result<()> {
        let spill = serde_json::to_string(
            &spill
                .iter()
                .map(|path| path.display().to_string())
                .collect::<Vec<_>>(),
        )?;
        let (id, status, detail, ring) = (
            id.to_owned(),
            status.to_owned(),
            detail.map(str::to_owned),
            ring.to_owned(),
        );
        self.write(move |conn| {
            conn.execute(
                "UPDATE jobs SET status = ?2, detail = ?3, finished_at = ?4, spill = ?5, ring = ?6 WHERE id = ?1",
                params![id, status, detail, finished_at as i64, spill, ring],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn persisted_jobs(&self, owner: &str) -> Result<Vec<JobRecord>> {
        let owner = owner.to_owned();
        self.read(move |conn| {
            let mut statement = conn.prepare(&format!(
                "SELECT {COLUMNS} FROM jobs WHERE owner = ?1 ORDER BY started_at"
            ))?;
            let rows = statement.query_map(params![owner], row_to_job)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
        })
        .await
    }

    pub async fn persisted_job(&self, id: &str, owner: &str) -> Result<Option<JobRecord>> {
        let (id, owner) = (id.to_owned(), owner.to_owned());
        self.read(move |conn| {
            conn.query_row(
                &format!("SELECT {COLUMNS} FROM jobs WHERE id = ?1 AND owner = ?2"),
                params![id, owner],
                row_to_job,
            )
            .optional()
            .map_err(Into::into)
        })
        .await
    }

    /// Read-only listing for the observability api, newest first.
    pub async fn all_jobs(&self, limit: usize) -> Result<Vec<JobRecord>> {
        let limit = limit.min(1000) as i64;
        self.read(move |conn| {
            let mut statement = conn.prepare(&format!(
                "SELECT {COLUMNS} FROM jobs ORDER BY started_at DESC LIMIT ?1"
            ))?;
            let rows = statement.query_map(params![limit], row_to_job)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
        })
        .await
    }

    pub async fn delete_job(&self, id: &str) -> Result<()> {
        let id = id.to_owned();
        self.write(move |conn| {
            conn.execute("DELETE FROM jobs WHERE id = ?1", params![id])?;
            Ok(())
        })
        .await
    }

    /// Mark jobs left behind by another process as interrupted. Rows owned by a
    /// live peer instance are left alone.
    pub async fn interrupt_running_jobs(&self, instance: &str, now: u64) -> Result<usize> {
        let instance = instance.to_owned();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE jobs SET status = 'failed', detail = 'interrupted by gateway restart', finished_at = ?1
                  WHERE status IN ('running', 'stopping') AND instance <> ?2",
                params![now as i64, instance],
            )?;
            Ok(changed)
        })
        .await
    }

    pub async fn prune_jobs(&self, before: u64) -> Result<usize> {
        self.write(move |conn| {
            let changed = conn.execute(
                "DELETE FROM jobs WHERE finished_at IS NOT NULL AND finished_at < ?1",
                params![before as i64],
            )?;
            Ok(changed)
        })
        .await
    }
}

fn ensure_column(conn: &rusqlite::Connection, name: &str, ddl: &str) -> rusqlite::Result<()> {
    let exists: Option<String> = conn
        .query_row(
            "SELECT name FROM pragma_table_info('jobs') WHERE name = ?1",
            params![name],
            |row| row.get(0),
        )
        .optional()?;
    if exists.is_none() {
        conn.execute(&format!("ALTER TABLE jobs ADD COLUMN {name} {ddl}"), [])?;
    }
    Ok(())
}

fn row_to_job(row: &rusqlite::Row<'_>) -> rusqlite::Result<JobRecord> {
    let spill: String = row.get(7)?;
    Ok(JobRecord {
        id: row.get(0)?,
        owner: row.get(1)?,
        label: row.get(2)?,
        status: row.get(3)?,
        detail: row.get(4)?,
        started_at: row.get::<_, i64>(5)? as u64,
        finished_at: row.get::<_, Option<i64>>(6)?.map(|value| value as u64),
        spill: serde_json::from_str::<Vec<String>>(&spill)
            .unwrap_or_default()
            .into_iter()
            .map(PathBuf::from)
            .collect(),
        instance: row.get(8)?,
        ring: row.get(9)?,
    })
}
