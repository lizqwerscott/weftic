//! Render one prompt for a character card and print it.
//!
//! `cargo run --example dump_prompt -- characters/meow-first-v2.md`
//! A second argument selects the template (default `ticket_router`).
//! A third argument is a file whose blank-line separated blocks stand in for
//! the tool descriptions the Router would get, so the output shows the real
//! `{{ tool_description }}` section without wiring a database.

use anyhow::Result;

use weftic::channel::capabilities::TextFormat;
use weftic::config::system_prompt::SystemPromptConfig;
use weftic::system_prompt::SystemPromptManager;

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let card = args
        .next()
        .unwrap_or_else(|| "./characters/default.md".to_string());
    let template = args.next().unwrap_or_else(|| "ticket_router".to_string());
    let tools: Vec<String> = match args.next() {
        Some(path) => std::fs::read_to_string(path)?
            .split("\n\n")
            .map(str::trim)
            .filter(|block| !block.is_empty())
            .map(str::to_string)
            .collect(),
        None => Vec::new(),
    };

    let config = SystemPromptConfig {
        character_path: card.into(),
    };
    let manager = SystemPromptManager::new(&config, [template.clone()])?;
    let prompt = manager.render(&template, &tools, TextFormat::Plain)?;

    print!("{prompt}");

    Ok(())
}
