//! Probe the QQ channel on its own: no database, no sessions, no model.
//!
//! ```text
//! cargo run --example qq_probe -- replay frame.json
//! cargo run --example qq_probe -- decode "<fileid>"
//! cargo run --example qq_probe -- live
//! ```
//!
//! `replay` is the one to reach for when a rule needs testing: the adapter is
//! a pure function of a raw dispatch, so one captured frame is enough to see
//! exactly what the channel would produce (events, `media://` ids, and the
//! fields packed into a QQ `fileid`).
//!
//! `live` prints every dispatch as one JSON line, ready to paste back into
//! `replay`. It takes the bot's only gateway session: stop the gateway first.

use std::path::Path;

use anyhow::{Context, Result, bail};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::Value;

use weftic::channel::Channel;
use weftic::channel::adapter::{ChannelAdapter, RawUpdate};
use weftic::channel::qqbot::adapter::QqbotAdapter;
use weftic::channel::qqbot::api::ApiClient;
use weftic::channel::qqbot::gateway::{DEFAULT_INTENTS, Gateway};
use weftic::channel::qqbot::token::TokenManager;
use weftic::event::{Event, EventOrigin, Media, Part};
use weftic::media::MediaStore;

const ACCOUNT: &str = "probe";

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();

    match args.first().map(String::as_str) {
        Some("replay") => replay(&args[1..]),
        Some("decode") => decode(&args[1..]),
        Some("live") => live().await,
        Some(other) => bail!("unknown mode `{other}`: use replay, decode, or live"),
        None => bail!("usage: qq_probe <replay <frame>… | decode <fileid>… | live>"),
    }
}

/// Feed captured dispatch frames through the adapter, offline.
fn replay(frames: &[String]) -> Result<()> {
    if frames.is_empty() {
        bail!("replay needs at least one frame (a JSON file or an inline object)");
    }

    for (index, frame) in frames.iter().enumerate() {
        let payload = read_frame(frame)?;
        let adapter = QqbotAdapter::new(ACCOUNT);
        let raw = RawUpdate::new(Channel::QQ, payload);

        println!("== frame {} ({})", index + 1, frame);
        match adapter.normalize(&raw) {
            Ok(events) if events.is_empty() => println!("   (ignored: no event for this dispatch)"),
            Ok(events) => events.iter().for_each(report),
            Err(error) => println!("   adapter error: {error}"),
        }
    }

    Ok(())
}

/// Decode the fields packed into one or more QQ `fileid`s, side by side.
fn decode(samples: &[String]) -> Result<()> {
    if samples.is_empty() {
        bail!("decode needs at least one fileid (or an attachment url)");
    }

    let decoded: Vec<Vec<(u64, Field)>> = samples
        .iter()
        .map(|sample| {
            let fileid = fileid_of(sample).with_context(|| format!("no fileid in `{sample}`"))?;
            fields_of(&fileid).with_context(|| format!("`{fileid}` is not a protobuf frame"))
        })
        .collect::<Result<_>>()?;

    let mut index = 0;
    while decoded.iter().any(|fields| fields.len() > index) {
        let cells: Vec<String> = decoded
            .iter()
            .map(|fields| {
                fields
                    .get(index)
                    .map(|(_, field)| field.to_string())
                    .unwrap_or_default()
            })
            .collect();
        let differs = cells.iter().any(|cell| cell != &cells[0]);

        print!(
            "field {:>2}  {}",
            decoded[0]
                .get(index)
                .map(|(number, _)| *number)
                .unwrap_or(0),
            cells[0]
        );
        for cell in &cells[1..] {
            print!("   |   {cell}");
        }
        println!("{}", if differs { "   <-- differs" } else { "" });
        index += 1;
    }

    Ok(())
}

/// Connect the real gateway and print dispatches, for capturing frames.
async fn live() -> Result<()> {
    // Only `[channels.qq]` is read: going through `Config::load` would make an
    // unrelated section (a provider key this shell does not export) fail the
    // probe before it ever reaches the network.
    dotenvy::dotenv().ok();
    let channel = qq_channel()?;
    let app_id = resolve(required(&channel, "app_id")?)?;
    let app_secret = resolve(required(&channel, "app_secret")?)?;
    let api_base = channel
        .get("api_base")
        .and_then(toml::Value::as_str)
        .map(str::to_owned);
    let api = ApiClient::with_base(TokenManager::new(app_id, app_secret), api_base);

    api.gateway_url()
        .await
        .context("fetching the qq gateway url")?;
    let gateway = Gateway::new(api, DEFAULT_INTENTS);
    let (sender, mut dispatches) = tokio::sync::mpsc::channel(64);

    tokio::spawn(async move {
        if let Err(error) = gateway.run(sender).await {
            eprintln!("gateway stopped: {error:#}");
        }
    });

    println!("connected; send a message to the bot (Ctrl-C to stop)");
    while let Some(payload) = dispatches.recv().await {
        println!("{}", serde_json::to_string(&payload)?);

        let adapter = QqbotAdapter::new(ACCOUNT);
        match adapter.normalize(&RawUpdate::new(Channel::QQ, payload)) {
            Ok(events) => events.iter().for_each(report),
            Err(error) => println!("   adapter error: {error}"),
        }
    }

    Ok(())
}

/// The `[channels.qq]` table of `configs/config.toml`.
fn qq_channel() -> Result<toml::Value> {
    let text = std::fs::read_to_string("configs/config.toml")
        .context("reading configs/config.toml (run from the repository root)")?;
    let document: toml::Value = toml::from_str(&text).context("parsing configs/config.toml")?;

    document
        .get("channels")
        .and_then(|channels| channels.get("qq"))
        .cloned()
        .context("configs/config.toml has no [channels.qq] section")
}

fn required<'a>(channel: &'a toml::Value, key: &str) -> Result<&'a str> {
    channel
        .get(key)
        .and_then(toml::Value::as_str)
        .with_context(|| format!("[channels.qq] has no `{key}`"))
}

/// Resolve a `<ENV_NAME>` placeholder the way `Config` does.
fn resolve(value: &str) -> Result<String> {
    let Some(name) = value
        .strip_prefix('<')
        .and_then(|rest| rest.strip_suffix('>'))
    else {
        return Ok(value.to_owned());
    };

    std::env::var(name)
        .with_context(|| format!("environment variable `{name}` is not set (add it to .env)"))
}

fn read_frame(frame: &str) -> Result<Value> {
    let path = Path::new(frame);
    let text = if path.is_file() {
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?
    } else {
        frame.to_owned()
    };

    serde_json::from_str(&text).with_context(|| format!("parsing {frame}"))
}

fn report(event: &Event) {
    let EventOrigin::Platform(platform) = &event.origin else {
        println!("   runtime event: {}", event.plain_text());
        return;
    };

    let quoted = platform
        .envelope
        .reply_to
        .as_ref()
        .map(|reply| format!(" quote={}", reply.message_id));
    println!(
        "   {:?} {:?}{} message={:?}",
        platform.kind,
        platform.target,
        quoted.unwrap_or_default(),
        platform.message_id
    );

    for part in &platform.parts {
        match part {
            Part::Text { text, .. } => println!("     text   {text}"),
            Part::Photo { media, .. } => media_line("photo", media),
            Part::Voice { media, .. } => media_line("voice", media),
            Part::Document { media, .. } => media_line("file", media),
            Part::Sticker { media, .. } => media_line("sticker", media),
            Part::Animation { media, .. } => media_line("animation", media),
            Part::Video { media, .. } => media_line("video", media),
            Part::Audio { media, .. } => media_line("audio", media),
        }
    }
}

fn media_line(kind: &str, media: &Media) {
    let id = MediaStore::id_for(media.key(), media.mime.as_deref());
    println!("     {kind}   media://inbound/{id}");
    println!(
        "       mime       {}",
        media.mime.as_deref().unwrap_or("(none)")
    );
    println!("       unique_id  {}", media.unique_id.0);
    println!("       handle     {}", media.handle.0);

    if let Some(fileid) = fileid_of(&media.handle.0).or_else(|| fileid_of(&media.unique_id.0))
        && let Some(fields) = fields_of(&fileid)
    {
        for (number, field) in fields {
            println!("       fileid[{number}]  {field}");
        }
    }
}

/// The `fileid` query parameter of an attachment url, or the value itself.
fn fileid_of(value: &str) -> Option<String> {
    let rest = value
        .split_once("fileid=")
        .map(|(_, rest)| rest)
        .unwrap_or(value);
    let value = rest.split(['&', ' ']).next().unwrap_or(rest);

    (!value.is_empty()).then(|| value.to_owned())
}

/// A QQ `fileid` is a base64url protobuf frame; unpack its fields.
fn fields_of(fileid: &str) -> Option<Vec<(u64, Field)>> {
    let bytes = URL_SAFE_NO_PAD.decode(fileid.trim_end_matches('=')).ok()?;
    let mut rest = bytes.as_slice();
    let mut fields = Vec::new();

    while !rest.is_empty() {
        let (tag, used) = varint(rest)?;
        rest = &rest[used..];
        let number = tag >> 3;

        match tag & 7 {
            0 => {
                let (value, used) = varint(rest)?;
                rest = &rest[used..];
                fields.push((number, Field::Number(value)));
            }
            2 => {
                let (length, used) = varint(rest)?;
                let length = usize::try_from(length).ok()?;
                let payload = rest.get(used..)?.get(..length)?;
                fields.push((number, Field::Bytes(payload.to_vec())));
                rest = &rest[used + length..];
            }
            _ => return None,
        }
    }

    Some(fields)
}

fn varint(bytes: &[u8]) -> Option<(u64, usize)> {
    let mut value = 0u64;

    for (index, byte) in bytes.iter().enumerate().take(10) {
        value |= u64::from(byte & 0x7f) << (7 * index);
        if byte & 0x80 == 0 {
            return Some((value, index + 1));
        }
    }

    None
}

#[derive(Debug)]
enum Field {
    Number(u64),
    Bytes(Vec<u8>),
}

impl std::fmt::Display for Field {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Number(value) => write!(out, "{value}"),
            Self::Bytes(bytes) => {
                let printable = bytes
                    .iter()
                    .all(|byte| byte.is_ascii_graphic() || *byte == b' ');
                let text = String::from_utf8_lossy(bytes);
                let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();

                if printable && !bytes.is_empty() {
                    write!(out, "{text:?}")
                } else if bytes.len() <= 8 {
                    write!(out, "{hex} ({} bytes)", bytes.len())
                } else {
                    write!(out, "{}… ({} bytes)", &hex[..16], bytes.len())
                }
            }
        }
    }
}
