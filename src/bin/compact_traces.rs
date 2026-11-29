//! Rewrite turn traces that predate digest storage.
//!
//! A row written before the change carries the whole prompt once for the turn
//! and once more per model call; the same picture can add up to tens of
//! megabytes. This rewrites every such row into the digest form, which says the
//! same thing in a fraction of the space, and optionally vacuums the file.
//!
//! Run it with the gateway stopped (the database is only opened read-write):
//!
//!     compact_traces --db data/weftic.db [--vacuum]

use std::path::PathBuf;

use anyhow::{Result, anyhow};
use weftic::database::Database;

const USAGE: &str = "usage: compact_traces [--db <path>] [--vacuum]

  --db <path>   database file (default: data/weftic.db)
  --vacuum      reclaim the file space after rewriting
  --help        show this message";

const BATCH: usize = 25;

#[tokio::main]
async fn main() -> Result<()> {
    let mut db_path: Option<PathBuf> = None;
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
    let mut total = 0;
    loop {
        let rewritten = database.compact_legacy_traces(BATCH).await?;
        if rewritten == 0 {
            break;
        }
        total += rewritten;
        println!("rewrote {total} trace rows");
    }
    println!("rewrote {total} trace rows in {}", path.display());

    if vacuum {
        println!("vacuuming {}", path.display());
        database.vacuum().await?;
        println!("vacuum done");
    }

    database.close();
    Ok(())
}
