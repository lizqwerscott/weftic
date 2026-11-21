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
}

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
                   spill      TEXT NOT NULL DEFAULT ''
                 );
                 CREATE INDEX IF NOT EXISTS jobs_owner ON jobs(owner);",
            )?;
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
    ) -> Result<()> {
        let (id, owner, label) = (id.to_owned(), owner.to_owned(), label.to_owned());
        self.write(move |conn| {
            conn.execute(
                "INSERT OR REPLACE INTO jobs (id, owner, label, status, detail, started_at, finished_at, spill)
                 VALUES (?1, ?2, ?3, 'running', NULL, ?4, NULL, '')",
                params![id, owner, label, started_at as i64],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn record_job_settled(
        &self,
        id: &str,
        status: &str,
        detail: Option<&str>,
        finished_at: u64,
        spill: &[PathBuf],
    ) -> Result<()> {
        let spill = serde_json::to_string(
            &spill
                .iter()
                .map(|path| path.display().to_string())
                .collect::<Vec<_>>(),
        )?;
        let (id, status, detail) = (id.to_owned(), status.to_owned(), detail.map(str::to_owned));
        self.write(move |conn| {
            conn.execute(
                "UPDATE jobs SET status = ?2, detail = ?3, finished_at = ?4, spill = ?5 WHERE id = ?1",
                params![id, status, detail, finished_at as i64, spill],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn persisted_jobs(&self, owner: &str) -> Result<Vec<JobRecord>> {
        let owner = owner.to_owned();
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT id, owner, label, status, detail, started_at, finished_at, spill
                   FROM jobs WHERE owner = ?1 ORDER BY started_at",
            )?;
            let rows = statement.query_map(params![owner], row_to_job)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
        })
        .await
    }

    pub async fn persisted_job(&self, id: &str, owner: &str) -> Result<Option<JobRecord>> {
        let (id, owner) = (id.to_owned(), owner.to_owned());
        self.read(move |conn| {
            conn.query_row(
                "SELECT id, owner, label, status, detail, started_at, finished_at, spill
                   FROM jobs WHERE id = ?1 AND owner = ?2",
                params![id, owner],
                row_to_job,
            )
            .optional()
            .map_err(Into::into)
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

    pub async fn interrupt_running_jobs(&self, now: u64) -> Result<usize> {
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE jobs SET status = 'failed', detail = 'interrupted by gateway restart', finished_at = ?1
                  WHERE status IN ('running', 'stopping')",
                params![now as i64],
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
    })
}
