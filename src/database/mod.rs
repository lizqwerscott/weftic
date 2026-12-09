use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Result, anyhow};
use deadpool_sqlite::{Config, Hook, HookError, Manager, Pool, Runtime};
use rusqlite::Connection;

pub mod access;
pub mod admin;
pub mod bursts;
pub mod call_metrics;
pub mod chats;
pub mod crons;
pub mod decisions;
pub mod events;
pub mod identities;
pub mod inbox;
pub mod jobs;
pub mod ledger;
pub mod media;
pub mod media_files;
pub mod memory;
pub mod outbound_outbox;
pub mod persons;
pub mod prune;
pub mod questions;
pub mod quotes;
pub mod replies;
pub mod route_decisions;
pub mod router_acks;
pub mod router_cards;
pub mod router_context;
pub mod router_pending;
pub mod scopes;
pub mod stickers;
pub mod threads;
pub mod ticket_console;
pub mod ticket_crons;
pub mod ticket_inputs;
pub mod ticket_threads;
pub mod ticket_workers;
pub mod tickets;
pub mod trace_messages;
pub mod traces;
pub mod transcript;
pub mod watches;
pub mod workers;
pub mod workspaces;

const PRAGMAS: &str = "
    PRAGMA journal_mode = WAL;
    PRAGMA synchronous = NORMAL;
    PRAGMA busy_timeout = 5000;
    PRAGMA foreign_keys = ON;
    ";

#[derive(Clone)]
pub struct Database {
    write_pool: Pool,
    read_pool: Pool,
}

impl Database {
    pub async fn new(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();

        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }

        Self::from_config(Config::new(path.to_path_buf()), false).await
    }

    /// A shared-cache in-memory database: unlike a plain `:memory:`, every
    /// connection sees the same database, so the reader and writer pools agree.
    pub async fn in_memory() -> Result<Self> {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let uri = format!(
            "file:weftic_mem_{}_{n}?mode=memory&cache=shared",
            std::process::id()
        );

        Self::from_config(Config::new(uri), true).await
    }

    /// Shared-cache in-memory databases return `SQLITE_LOCKED` (not `BUSY`)
    /// when a reader overlaps a writer, and `busy_timeout` does not cover it.
    /// Tests therefore share a single connection; file databases keep the
    /// writer/reader split.
    async fn from_config(cfg: Config, single_connection: bool) -> Result<Self> {
        let (write_pool, read_pool) = if single_connection {
            let pool = build_pool(&cfg, 1)?;
            (pool.clone(), pool)
        } else {
            (build_pool(&cfg, 1)?, build_pool(&cfg, 4)?)
        };
        let database = Self {
            write_pool,
            read_pool,
        };

        database.init_schema().await?;
        database.init_identity_schema().await?;
        database.init_chat_schema().await?;
        database.init_person_schema().await?;
        database.init_access_schema().await?;
        database.init_scope_schema().await?;
        database.init_memory_schema().await?;
        database.init_transcript_schema().await?;
        database.init_inbox_schema().await?;
        database.init_call_metrics_schema().await?;
        database.init_threads_schema().await?;
        database.init_ticket_schema().await?;
        database.init_ticket_thread_schema().await?;
        database.init_burst_schema().await?;
        database.init_ticket_input_schema().await?;
        database.init_question_schema().await?;
        database.init_ticket_worker_schema().await?;
        database.init_ticket_cron_schema().await?;
        database.init_route_decision_schema().await?;
        database.init_router_ack_schema().await?;
        database.init_outbound_outbox_schema().await?;
        let now = crate::event::Timestamp::now().as_millis();
        database.recover_interrupted_ticket_cron_runs(now).await?;
        database.recover_orphaned_assignments(now).await?;
        database.init_workers_schema().await?;
        database.init_traces_schema().await?;
        database.init_trace_messages_schema().await?;
        database.init_jobs_schema().await?;
        database.init_media_schema().await?;
        database.init_media_files_schema().await?;
        database.init_sticker_schema().await?;
        database.init_watch_schema().await?;
        database.init_reply_decision_schema().await?;
        database.init_reply_eval_schema().await?;
        database.init_quote_schema().await?;
        database.init_workspace_schema().await?;
        database.init_admin_schema().await?;
        database.init_crons_schema().await?;

        Ok(database)
    }

    pub fn close(&self) {
        self.write_pool.close();
        self.read_pool.close();
    }

    /// One round trip through the read pool, for diagnostics.
    pub async fn ping(&self) -> Result<()> {
        self.read(|conn| {
            conn.query_row("SELECT 1", [], |row| row.get::<_, i64>(0))?;
            Ok(())
        })
        .await
    }

    /// Run a closure on the single writer connection, returning its result.
    pub(crate) async fn write<F, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&mut Connection) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let conn = self.write_pool.get().await?;
        conn.interact(f)
            .await
            .map_err(|error| anyhow!("sqlite interact failed: {error}"))?
    }

    /// Run a closure on a pooled reader connection, returning its result.
    async fn read<F, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&mut Connection) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let conn = self.read_pool.get().await?;
        conn.interact(f)
            .await
            .map_err(|error| anyhow!("sqlite interact failed: {error}"))?
    }
}

fn build_pool(cfg: &Config, max_size: usize) -> Result<Pool> {
    let pool = Pool::builder(Manager::from_config(cfg, Runtime::Tokio1))
        .max_size(max_size)
        .post_create(Hook::sync_fn(|conn, _metrics| {
            let guard = conn
                .lock()
                .map_err(|_| HookError::Message("sqlite connection mutex poisoned".into()))?;
            guard.execute_batch(PRAGMAS).map_err(HookError::Backend)
        }))
        .build()?;

    Ok(pool)
}
