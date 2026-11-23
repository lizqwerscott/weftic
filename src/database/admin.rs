use anyhow::Result;

use crate::database::Database;

impl Database {
    pub async fn init_admin_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS admin_audit (
                   id          INTEGER PRIMARY KEY AUTOINCREMENT,
                   session_key TEXT NOT NULL,
                   command     TEXT NOT NULL,
                   cwd         TEXT NOT NULL,
                   exit_code   INTEGER,
                   duration_ms INTEGER NOT NULL,
                   created_at  INTEGER NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS admin_audit_created ON admin_audit(created_at);",
            )?;
            Ok(())
        })
        .await
    }

    pub async fn record_admin_audit(
        &self,
        session_key: &str,
        command: &str,
        cwd: &str,
        exit_code: Option<i32>,
        duration_ms: u64,
    ) -> Result<()> {
        let created_at = crate::event::Timestamp::now().as_millis();
        let session_key = session_key.to_owned();
        let command = command.to_owned();
        let cwd = cwd.to_owned();
        self.write(move |conn| {
            conn.execute(
                "INSERT INTO admin_audit
                   (session_key, command, cwd, exit_code, duration_ms, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                rusqlite::params![
                    session_key,
                    command,
                    cwd,
                    exit_code,
                    duration_ms as i64,
                    created_at
                ],
            )?;
            Ok(())
        })
        .await
    }
}
