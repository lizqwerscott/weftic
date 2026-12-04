//! Render the exact Router prompt for one batch, using a real database.
//!
//! The Router service builds its prompt through `ticket::Assembler`; this
//! binary drives the same assembler with a batch picked on the command line, so
//! a chat situation can be inspected without waiting for the model to run.
//!
//! ```text
//! cargo run --bin router_demo -- --events trig:123
//! cargo run --bin router_demo -- --events trig:19 --db target/demo/weftic.db
//! cargo run --bin router_demo -- --events trig:19 --mode pull
//! ```
//!
//! The prompt goes to stdout; a one-line summary goes to stderr, so
//! `... > prompt.txt` keeps the file clean.

use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use weftic::config::memory::MemoryConfig;
use weftic::config::ticket::RouterContextMode;
use weftic::database::Database;
use weftic::event::Timestamp;
use weftic::ticket::{Assembler, RouterBatch};

const DEFAULT_DB: &str = "target/demo/weftic.db";

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse(std::env::args().skip(1))?;
    let database = Database::new(&args.db)
        .await
        .with_context(|| format!("opening {}", args.db.display()))?;

    let mut events = Vec::new();
    for id in &args.events {
        let trigger = database
            .load_trigger(id)
            .await?
            .with_context(|| format!("trigger {id} is not in the database"))?;
        events.push(trigger);
    }
    let mut reports = Vec::new();
    for id in &args.reports {
        let report = database
            .load_report(id)
            .await?
            .with_context(|| format!("report {id} is not in the database"))?;
        reports.push(report);
    }
    if events.is_empty() && reports.is_empty() {
        bail!("pick at least one --events or --reports id");
    }

    // A batch never crosses scopes: default to the batch's own scope. A
    // report carries no scope, so a report-only batch must name one.
    let scope = match args
        .scope
        .clone()
        .or_else(|| events.first().map(|e| e.scope.clone()))
    {
        Some(scope) => scope,
        None => bail!("a report-only batch needs --scope"),
    };
    let batch = RouterBatch {
        scope: scope.clone(),
        events,
        reports,
    };
    let now = args.now.unwrap_or_else(|| Timestamp::now().as_millis());
    let memory = MemoryConfig::default();

    let prompt = Assembler::new(&database, &memory)
        .with_mode(args.mode)
        .prompt(&scope, &batch, now)
        .await?;

    eprintln!(
        "scope {scope} | {} event(s), {} report(s) | now {now} | {} | {} chars",
        batch.events.len(),
        batch.reports.len(),
        match args.mode {
            RouterContextMode::Push => "push",
            RouterContextMode::Pull => "pull",
        },
        prompt.chars().count()
    );
    print!("{prompt}");
    Ok(())
}

struct Args {
    db: PathBuf,
    scope: Option<String>,
    events: Vec<String>,
    reports: Vec<String>,
    now: Option<i64>,
    mode: RouterContextMode,
}

impl Args {
    fn parse(args: impl Iterator<Item = String>) -> Result<Self> {
        let mut parsed = Self {
            db: PathBuf::from(DEFAULT_DB),
            scope: None,
            events: Vec::new(),
            reports: Vec::new(),
            now: None,
            mode: RouterContextMode::default(),
        };
        let mut args = args.peekable();
        while let Some(arg) = args.next() {
            let mut value = || args.next().with_context(|| format!("{arg} needs a value"));
            match arg.as_str() {
                "--db" => parsed.db = PathBuf::from(value()?),
                "--scope" => parsed.scope = Some(value()?),
                "--events" => parsed.events = split_ids(&value()?),
                "--reports" => parsed.reports = split_ids(&value()?),
                "--mode" => {
                    let raw = value()?;
                    parsed.mode = match raw.as_str() {
                        "push" => RouterContextMode::Push,
                        "pull" => RouterContextMode::Pull,
                        other => bail!("unknown --mode {other} (push or pull)"),
                    };
                }
                "--now" => {
                    let raw = value()?;
                    parsed.now = Some(raw.parse().with_context(|| format!("bad --now {raw}"))?);
                }
                other => bail!(
                    "unknown argument {other}\n\nusage: router_demo --events trig:1,trig:2 [--db path] [--scope scope] [--reports rep:1] [--now ms] [--mode push|pull]"
                ),
            }
        }
        Ok(parsed)
    }
}

fn split_ids(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_string)
        .collect()
}
