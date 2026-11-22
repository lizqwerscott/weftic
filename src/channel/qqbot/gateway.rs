//! The QQ gateway: one WebSocket session plus the reconnect loop around it.
//!
//! The protocol is the official one (see docs/qqbot-channel-research.md §3):
//! connect, wait for Hello (op 10) with the heartbeat interval, identify
//! (op 2) or resume (op 6), then consume dispatches (op 0) and answer
//! heartbeats (op 1). A session id lets a reconnect resume instead of
//! re-identifying and missing whatever arrived in between.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use tracing::{debug, info, warn};

use crate::channel::qqbot::api::ApiClient;

/// Group and C2C messages plus interactions: the only intents this channel
/// subscribes to (`GROUP_AND_C2C_EVENT` | `INTERACTION`).
pub const DEFAULT_INTENTS: u32 = (1 << 25) | (1 << 26);

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);
const RECONNECT_DELAYS: [Duration; 6] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(5),
    Duration::from_secs(10),
    Duration::from_secs(30),
    Duration::from_secs(60),
];
/// A connection that dies sooner than this counts as a flap.
const QUICK_DISCONNECT: Duration = Duration::from_secs(5);
const MAX_QUICK_DISCONNECTS: u32 = 3;
const QUICK_DISCONNECT_PENALTY: Duration = Duration::from_secs(60);
/// Heartbeats run slightly faster than advertised so a lost ACK shows up early.
const HEARTBEAT_RATIO: f64 = 0.8;
const MIN_HEARTBEAT: Duration = Duration::from_secs(1);
const DEFAULT_HEARTBEAT_MS: u64 = 30_000;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// The resumable part of the gateway state.
#[derive(Debug, Default)]
struct Session {
    id: Option<String>,
    seq: Option<u64>,
}

/// Why a connection ended, and what the loop should do about it.
enum Outcome {
    /// Retry with the next backoff step, keeping the session.
    Retry,
    /// Drop the session and identify from scratch.
    DropSession,
    /// Wait this long, then identify from scratch.
    Pause(Duration),
    /// The platform rejected us in a way a retry cannot fix.
    Fatal(anyhow::Error),
}

struct Closed {
    outcome: Outcome,
    /// Whether the gateway reached READY/RESUMED: only then is the backoff
    /// reset.
    ready: bool,
}

impl Closed {
    fn retry(error: anyhow::Error) -> Self {
        warn!(target: "qq", "gateway connection ended: {error:#}");
        Self {
            outcome: Outcome::Retry,
            ready: false,
        }
    }

    fn lost(ready: bool) -> Self {
        warn!(target: "qq", "gateway connection lost");
        Self {
            outcome: Outcome::Retry,
            ready,
        }
    }

    fn ended(outcome: Outcome, ready: bool) -> Self {
        Self { outcome, ready }
    }
}

pub struct Gateway {
    api: Arc<ApiClient>,
    intents: u32,
}

impl Gateway {
    pub fn new(api: Arc<ApiClient>, intents: u32) -> Arc<Self> {
        Arc::new(Self { api, intents })
    }

    /// Consume dispatches forever, reconnecting as the gateway asks. Returns
    /// only on a fatal close, or once `dispatches` is gone.
    pub async fn run(self: Arc<Self>, dispatches: mpsc::Sender<Value>) -> Result<()> {
        let mut session = Session::default();
        let mut attempt = 0;
        let mut quick = 0;

        loop {
            let started = Instant::now();
            let closed = self.connection(&mut session, &dispatches).await;
            let lived = started.elapsed();

            if closed.ready {
                attempt = 0;
            }
            quick = if lived < QUICK_DISCONNECT {
                quick + 1
            } else {
                0
            };

            match closed.outcome {
                Outcome::Fatal(error) => return Err(error),
                Outcome::DropSession => session = Session::default(),
                Outcome::Pause(duration) => {
                    session = Session::default();
                    info!(target: "qq", "gateway requested a pause of {}s", duration.as_secs());
                    sleep(duration).await;
                }
                Outcome::Retry => {}
            }

            if dispatches.is_closed() {
                return Ok(());
            }

            let mut delay = backoff(attempt);
            attempt = attempt.saturating_add(1);

            if quick >= MAX_QUICK_DISCONNECTS {
                quick = 0;
                delay += QUICK_DISCONNECT_PENALTY;
                info!(
                    target: "qq",
                    "the gateway keeps closing quickly; waiting {}s",
                    delay.as_secs()
                );
            }

            warn!(target: "qq", "reconnecting to the gateway in {}s", delay.as_secs());
            sleep(delay).await;
        }
    }

    async fn connection(&self, session: &mut Session, dispatches: &mpsc::Sender<Value>) -> Closed {
        let url = match self.api.gateway_url().await {
            Ok(url) => url,
            Err(error) => return Closed::retry(error.source),
        };

        let (mut socket, _) = match timeout(HANDSHAKE_TIMEOUT, connect_async(url.as_str())).await {
            Ok(Ok(pair)) => pair,
            Ok(Err(error)) => return Closed::retry(anyhow!("qq gateway connect failed: {error}")),
            Err(_) => return Closed::retry(anyhow!("qq gateway connect timed out")),
        };

        let heartbeat = match self.handshake(&mut socket).await {
            Ok(heartbeat) => heartbeat,
            Err(error) => return Closed::retry(error),
        };

        let token = match self.api.token().access_token().await {
            Ok(token) => token,
            Err(error) => return Closed::retry(error),
        };

        let frame = match (&session.id, session.seq) {
            (Some(session_id), seq) => {
                info!(target: "qq", "resuming the gateway session");
                json!({
                    "op": 6,
                    "d": {
                        "token": format!("QQBot {token}"),
                        "session_id": session_id,
                        "seq": seq.unwrap_or_default(),
                    },
                })
            }
            (None, _) => {
                info!(target: "qq", "identifying with intents {:#x}", self.intents);
                json!({
                    "op": 2,
                    "d": {
                        "token": format!("QQBot {token}"),
                        "intents": self.intents,
                        "shard": [0, 1],
                        "properties": {
                            "$os": "linux",
                            "$browser": "weftic",
                            "$device": "weftic",
                        },
                    },
                })
            }
        };

        if let Err(error) = send_json(&mut socket, &frame).await {
            return Closed::retry(error);
        }

        let period = heartbeat.mul_f64(HEARTBEAT_RATIO).max(MIN_HEARTBEAT);
        let mut ticker = interval(period);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // The first tick resolves immediately; the handshake just happened.
        ticker.tick().await;

        let mut ready = false;

        loop {
            tokio::select! {
                frame = socket.next() => {
                    let payload: Value = match frame {
                        None => return Closed::lost(ready),
                        Some(Ok(Message::Text(text))) => {
                            match serde_json::from_str(text.as_str()) {
                                Ok(payload) => payload,
                                Err(error) => {
                                    warn!(target: "qq", "ignoring a malformed gateway frame: {error}");
                                    continue;
                                }
                            }
                        }
                        Some(Ok(Message::Close(frame))) => {
                            return self.closed(frame.as_ref(), ready).await;
                        }
                        Some(Ok(_)) => continue,
                        Some(Err(error)) => {
                            warn!(target: "qq", "gateway read failed: {error}");
                            return Closed::lost(ready);
                        }
                    };

                    if let Some(seq) = payload.get("s").and_then(Value::as_u64) {
                        session.seq = Some(seq);
                    }

                    match opcode(&payload) {
                        Some(0) => {
                            let name = payload
                                .get("t")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .to_string();

                            match name.as_str() {
                                "READY" => {
                                    session.id = payload
                                        .pointer("/d/session_id")
                                        .and_then(Value::as_str)
                                        .map(str::to_owned);
                                    ready = true;
                                    info!(
                                        target: "qq",
                                        "gateway ready (session {})",
                                        session.id.as_deref().unwrap_or("-")
                                    );
                                }
                                "RESUMED" => {
                                    ready = true;
                                    info!(target: "qq", "gateway session resumed");
                                }
                                "" => {}
                                _ => {
                                    debug!(target: "qq", "dispatch `{name}`");
                                    if dispatches.send(payload).await.is_err() {
                                        return Closed::ended(Outcome::Retry, ready);
                                    }
                                }
                            }
                        }
                        Some(1) => {
                            let beat = json!({"op": 1, "d": session.seq});
                            if let Err(error) = send_json(&mut socket, &beat).await {
                                return Closed::retry(error);
                            }
                        }
                        Some(7) => {
                            info!(target: "qq", "the gateway asked for a reconnect");
                            return Closed::ended(Outcome::Retry, ready);
                        }
                        Some(9) => {
                            info!(target: "qq", "the gateway rejected the session");
                            return Closed::ended(Outcome::DropSession, ready);
                        }
                        Some(11) => debug!(target: "qq", "heartbeat acknowledged"),
                        _ => {}
                    }
                }
                _ = ticker.tick() => {
                    let beat = json!({"op": 1, "d": session.seq});
                    if let Err(error) = send_json(&mut socket, &beat).await {
                        return Closed::retry(error);
                    }
                }
            }
        }
    }

    /// Wait for Hello and hand back the advertised heartbeat interval.
    async fn handshake(&self, socket: &mut Socket) -> Result<Duration> {
        loop {
            let Some(payload) = read_payload(socket, HANDSHAKE_TIMEOUT).await? else {
                bail!("qq gateway closed during the handshake");
            };

            if opcode(&payload) == Some(10) {
                let millis = payload
                    .pointer("/d/heartbeat_interval")
                    .and_then(Value::as_u64)
                    .unwrap_or(DEFAULT_HEARTBEAT_MS);

                return Ok(Duration::from_millis(
                    millis.max(MIN_HEARTBEAT.as_millis() as u64),
                ));
            }
        }
    }

    /// Classify a close frame and, for 4004, throw the token away.
    async fn closed(&self, frame: Option<&CloseFrame<'_>>, ready: bool) -> Closed {
        let code = frame.map(|frame| u16::from(frame.code));
        let reason = frame.map(|frame| frame.reason.as_ref()).unwrap_or_default();

        if code == Some(4004) {
            self.api.invalidate_token().await;
            warn!(target: "qq", "the gateway rejected the token; a new one will be fetched");
        } else {
            warn!(
                target: "qq",
                "the gateway closed the connection (code {})",
                code.map(|code| code.to_string())
                    .unwrap_or_else(|| "-".to_string())
            );
        }

        Closed::ended(classify(code, reason), ready)
    }
}

fn classify(code: Option<u16>, reason: &str) -> Outcome {
    match code {
        // The platform is rate-limiting the client; it asks for a full minute.
        Some(4008) => Outcome::Pause(Duration::from_secs(60)),
        // 4900-4913 mean the session is gone; re-identify to keep receiving.
        Some(4006 | 4007 | 4009) | Some(4900..=4913) | Some(4004) => Outcome::DropSession,
        // 4914/4915 are reserved for terminated apps: retrying cannot help.
        Some(code @ (4914 | 4915)) => Outcome::Fatal(anyhow!(
            "qq gateway closed with the fatal code {code}: {reason}"
        )),
        _ => Outcome::Retry,
    }
}

fn backoff(attempt: usize) -> Duration {
    RECONNECT_DELAYS[attempt.min(RECONNECT_DELAYS.len() - 1)]
}

fn opcode(payload: &Value) -> Option<u64> {
    payload.get("op").and_then(Value::as_u64)
}

async fn read_payload(socket: &mut Socket, within: Duration) -> Result<Option<Value>> {
    match timeout(within, socket.next()).await {
        Err(_) => bail!("qq gateway timed out after {}s", within.as_secs()),
        Ok(None) => Ok(None),
        Ok(Some(Err(error))) => Err(anyhow!("qq gateway frame error: {error}")),
        Ok(Some(Ok(Message::Text(text)))) => serde_json::from_str(text.as_str())
            .map(Some)
            .map_err(|error| anyhow!("qq gateway sent malformed json: {error}")),
        Ok(Some(Ok(Message::Close(_)))) => Ok(None),
        Ok(Some(Ok(_))) => Ok(Some(Value::Null)),
    }
}

async fn send_json(socket: &mut Socket, payload: &Value) -> Result<()> {
    let text = serde_json::to_string(payload)?;

    socket
        .send(Message::Text(text))
        .await
        .map_err(|error| anyhow!("qq gateway send failed: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_configured_intents_cover_groups_c2c_and_interactions() {
        assert_eq!(DEFAULT_INTENTS, (1 << 25) | (1 << 26));
    }

    #[test]
    fn code_4008_pauses_for_a_minute() {
        match classify(Some(4008), "") {
            Outcome::Pause(duration) => assert_eq!(duration, Duration::from_secs(60)),
            _ => panic!("4008 must pause"),
        }
    }

    #[test]
    fn session_codes_drop_the_session() {
        for code in [4004, 4006, 4007, 4009, 4900, 4913] {
            match classify(Some(code), "") {
                Outcome::DropSession => {}
                _ => panic!("{code} must drop the session"),
            }
        }
    }

    #[test]
    fn code_4915_is_fatal() {
        match classify(Some(4915), "app terminated") {
            Outcome::Fatal(error) => assert_eq!(
                error.to_string(),
                "qq gateway closed with the fatal code 4915: app terminated"
            ),
            _ => panic!("4915 must be fatal"),
        }
    }

    #[test]
    fn an_unknown_close_keeps_the_session() {
        assert!(matches!(classify(Some(1006), ""), Outcome::Retry));
        assert!(matches!(classify(None, ""), Outcome::Retry));
    }

    #[test]
    fn backoff_grows_then_saturates() {
        assert_eq!(backoff(0), Duration::from_secs(1));
        assert_eq!(backoff(5), Duration::from_secs(60));
        assert_eq!(backoff(99), Duration::from_secs(60));
    }

    #[test]
    fn opcode_reads_the_operation_number() {
        assert_eq!(opcode(&json!({"op": 10, "d": {}})), Some(10));
        assert_eq!(opcode(&json!({"t": "READY"})), None);
    }
}
