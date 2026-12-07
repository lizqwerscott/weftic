//! Probe the Telegram draft preview on its own: no gateway, no database, no
//! model.
//!
//! ```text
//! cargo run --example telegram_draft_probe -- <token> <chat_id> [text...]
//! cargo run --example telegram_draft_probe -- <token> <chat_id> --stop-button [text...]
//! cargo run --example telegram_draft_probe -- <token> <chat_id> --hold=3000 [text...]
//! ```
//!
//! `chat_id` must be a private chat id (positive). The probe posts the empty
//! draft that shows "Thinking…", grows the text the way the `message` tool does,
//! then sends the final rich message so the draft disappears.
//!
//! `--stop-button` adds `can_stop` and waits for the press instead of sending
//! the final message, which is what `[channels.telegram] stop_button = true`
//! turns on. Waiting needs `getUpdates`, so stop the gateway first (409
//! otherwise).

use std::time::Duration;

use anyhow::{Result, bail};
use serde_json::{Value, json};

use weftic::channel::telegram::client::{Envelope, TelegramClient};
use weftic::channel::text::to_plain_text;

/// Same pace as the `message` tool: a fragment every step, no faster.
const STEP: Duration = Duration::from_millis(180);
const CHARS_PER_STEP: usize = 8;
/// How long `--stop-button` waits for the reader to press it.
const STOP_WAIT: Duration = Duration::from_secs(20);

/// How long the empty draft stays up before the words start, so "Thinking…"
/// is actually visible. The gateway replaces it the moment the first word
/// arrives, which is milliseconds.
const DEFAULT_HOLD: Duration = Duration::from_millis(1500);

const DEFAULT_TEXT: &str = "这是草稿预览：**粗体**、`行内代码` 和列表\n\n- 第一条\n- 第二条";

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let positional: Vec<&String> = args.iter().filter(|arg| !arg.starts_with("--")).collect();
    if positional.len() < 2 {
        bail!("usage: telegram_draft_probe <token> <chat_id> [--stop-button] [text...]");
    }

    let token = positional[0].clone();
    let chat_id = positional[1].clone();
    let stop_button = args.iter().any(|arg| arg == "--stop-button");
    let hold = args
        .iter()
        .find_map(|arg| arg.strip_prefix("--hold="))
        .map(|value| {
            value
                .parse::<u64>()
                .map(Duration::from_millis)
                .map_err(|_| anyhow::anyhow!("--hold needs a number of milliseconds, got {value}"))
        })
        .transpose()?
        .unwrap_or(DEFAULT_HOLD);

    let chat_number: i64 = chat_id
        .parse()
        .map_err(|_| anyhow::anyhow!("chat_id must be a private chat id, got {chat_id}"))?;
    if chat_number <= 0 {
        bail!("chat_id must be positive (a private chat), got {chat_id}");
    }

    let text = if positional.len() > 2 {
        positional[2..]
            .iter()
            .map(|part| part.as_str())
            .collect::<Vec<_>>()
            .join(" ")
    } else {
        DEFAULT_TEXT.to_string()
    };

    let client = TelegramClient::new(token);
    let me = client.get_me().await?;
    println!("bot: @{}", me.username.as_deref().unwrap_or("?"));
    println!("draft goes to chat {chat_id}; stop button: {stop_button}");

    // The empty draft is what shows "Thinking…" before the model has said
    // anything.
    post_draft(&client, &chat_id, 1, "", stop_button).await?;
    println!("placeholder shown; holding it for {hold:?}");
    tokio::time::sleep(hold).await;

    let chars: Vec<char> = text.chars().collect();
    let mut shown = 0;
    while shown < chars.len() {
        shown = (shown + CHARS_PER_STEP).min(chars.len());
        let prefix: String = chars[..shown].iter().collect();
        post_draft(&client, &chat_id, 1, &to_plain_text(&prefix), stop_button).await?;
        println!("draft {} chars", shown);
        tokio::time::sleep(STEP).await;
    }

    if stop_button {
        match wait_for_stop(&client, STOP_WAIT).await? {
            Some(id) => {
                println!("stop pressed on draft {id}: not sending the reply");
                return Ok(());
            }
            None => println!("nobody pressed stop within {STOP_WAIT:?}; sending the reply"),
        }
    }

    send_final(&client, &chat_id, &text).await
}

async fn post_draft(
    client: &TelegramClient,
    chat_id: &str,
    draft_id: u32,
    text: &str,
    stop_button: bool,
) -> Result<()> {
    let mut body = json!({ "chat_id": chat_id, "draft_id": draft_id, "text": text });
    if stop_button {
        body["can_stop"] = json!(true);
    }

    let response = client.post("sendMessageDraft", &body).await?;
    Envelope::<Value>::decode("sendMessageDraft", &response)?.into_result("sendMessageDraft")?;

    Ok(())
}

/// Poll `getUpdates` until a stop press shows up, or the wait runs out.
async fn wait_for_stop(client: &TelegramClient, wait: Duration) -> Result<Option<u64>> {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let response = client
            .get(
                "getUpdates",
                &[
                    ("timeout", "2".to_string()),
                    ("allowed_updates", "[]".to_string()),
                ],
            )
            .await?;
        let updates = Envelope::<Vec<Value>>::decode("getUpdates", &response)?
            .into_result("getUpdates")?
            .unwrap_or_default();

        for update in updates {
            if let Some(stopped) = update.get("message_generation_stopped") {
                return Ok(stopped.get("draft_id").and_then(Value::as_u64));
            }
        }

        if tokio::time::Instant::now() >= deadline {
            return Ok(None);
        }
    }
}

/// The final message is what persists; the draft vanishes when it lands.
async fn send_final(client: &TelegramClient, chat_id: &str, text: &str) -> Result<()> {
    let rich = json!({ "chat_id": chat_id, "rich_message": { "markdown": text } });
    let response = client.post("sendRichMessage", &rich).await?;
    match Envelope::<Value>::decode("sendRichMessage", &response)?.into_result("sendRichMessage") {
        Ok(_) => {
            println!("sent rich message; the draft is gone");
            return Ok(());
        }
        Err(error) => println!("rich send failed ({error:#}), falling back to plain text"),
    }

    let plain = json!({ "chat_id": chat_id, "text": text });
    let response = client.post("sendMessage", &plain).await?;
    Envelope::<Value>::decode("sendMessage", &response)?.into_result("sendMessage")?;
    println!("sent plain message; the draft is gone");

    Ok(())
}
