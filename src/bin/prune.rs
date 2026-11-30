//! Delete finished audit rows older than a retention window.
//!
//! Tickets, Threads, inputs, assignments, reports and Questions are state and
//! stay. This removes only `route_decisions`, `turn_traces`, transcript
//! `messages`, and dead `outbound_outbox` rows.
//!
//! Run it with the gateway stopped (the database is opened read-write):
//!
//!     prune --db data/weftic.db --days 30 [--vacuum]

use std::path::PathBuf;

use anyhow::{Result, anyhow};
use weftic::database::Database;
use weftic::database::prune::PrunePolicy;
use weftic::event::Timestamp;

const USAGE: &str = "usage: prune [--db <path>] [--days <n>] [--vacuum]

  --db <path>   database file (default: data/weftic.db)
  --days <n>    keep this many days of audit rows (default: 30)
  --vacuum      reclaim the file space after deleting
  --help        show this message";

#[tokio::main]
async fn main() -> Result<()> {
    let mut db_path: Option<PathBuf> = None;
    let mut days: u64 = 30;
    let mut vacuum = false;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--db" => {
                let path = args
                    .next()
                    .ok_or_else(|| anyhow!("--db needs a path\n\n{USAGE}"))?;
                db_path = Some(PathBuf::from(path));
            }
            "--days" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--days needs a number\n\n{USAGE}"))?;
                days = value
                    .parse()
                    .map_err(|_| anyhow!("--days must be a positive integer\n\n{USAGE}"))?;
                if days == 0 {
                    return Err(anyhow!("--days must be at least 1\n\n{USAGE}"));
                }
            }
            "--vacuum" => vacuum = true,
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            other => return Err(anyhow!("unknown argument {other}\n\n{USAGE}")),
        }
    }

    let path = db_path.unwrap_or_else(|| PathBuf::from("data/weftic.db"));
    if !path.is_file() {
        return Err(anyhow!("{} is not a database file", path.display()));
    }

    let database = Database::new(&path).await?;
    let now = Timestamp::now().as_millis();
    let policy = PrunePolicy::older_than(now, days);
    let report = database.prune_before(policy).await?;
    println!(
        "removed {} route_decisions, {} turn_traces, {} messages, {} dead outbox rows older than {} days from {}",
        report.route_decisions,
        report.turn_traces,
        report.messages,
        report.dead_outbox,
        days,
        path.display()
    );

    if vacuum {
        println!("vacuuming {}", path.display());
        database.vacuum().await?;
        println!("vacuum done");
    }

    database.close();
    Ok(())
}
