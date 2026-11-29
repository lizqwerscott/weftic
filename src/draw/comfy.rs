//! The ComfyUI HTTP + WebSocket client.
//!
//! Two things this module refuses to hide:
//!
//! - the websocket is a **broadcast**: a prompt someone started from the
//!   ComfyUI UI arrives here too, so every event carries its `prompt_id` and
//!   the caller filters by it;
//! - a rejected graph is not "400 Bad Request", it is a map of node errors,
//!   and that map is the only part a model can act on.
//!
//! The client is deliberately dumb: it submits graphs, reads history, moves
//! bytes, and manages the queue. Deciding *when* is the scheduler job, and
//! `trait Comfy` is the seam that lets the scheduler be tested without a GPU.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, warn};

/// One HTTP call deadline. The websocket is long-lived and has none.
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// How soon a dropped websocket reconnects, and how far the backoff grows.
const WS_MIN_BACKOFF: Duration = Duration::from_secs(1);
const WS_MAX_BACKOFF: Duration = Duration::from_secs(30);
/// ComfyUI echoes this back; it only matters for UI-side routing.
const CLIENT_ID: &str = "weftic";

/// A boxed future, the shape every method on [`Comfy`] returns.
pub type Fut<'a, T, E = anyhow::Error> =
    Pin<Box<dyn Future<Output = std::result::Result<T, E>> + Send + 'a>>;

/// Where one produced image lives inside the ComfyUI output directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageRef {
    pub filename: String,
    #[serde(default)]
    pub subfolder: String,
    /// `output`, `temp`, or `input` — `/view` rejects a request without it.
    #[serde(rename = "type", default = "output_kind")]
    pub kind: String,
}

fn output_kind() -> String {
    "output".to_string()
}

/// What `POST /prompt` answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Submitted {
    pub prompt_id: String,
    /// The ComfyUI queue number; only used in diagnostics.
    pub number: u64,
}

/// `POST /upload/image` answered `{name, subfolder, type}`; a `LoadImage`
/// node wants `subfolder/name` (or just `name` when the subfolder is empty).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Uploaded {
    pub name: String,
    #[serde(default)]
    pub subfolder: String,
    #[serde(rename = "type", default = "input_kind")]
    pub kind: String,
}

fn input_kind() -> String {
    "input".to_string()
}

impl Uploaded {
    /// The string a `LoadImage` node `image` input expects.
    pub fn reference(&self) -> String {
        if self.subfolder.is_empty() {
            self.name.clone()
        } else {
            format!("{}/{}", self.subfolder, self.name)
        }
    }
}

/// Why `POST /prompt` did not take the graph.
#[derive(Debug, Clone)]
pub enum SubmitError {
    /// The graph is wrong in a way the model can fix: a node input is missing
    /// or has the wrong type. `node_errors` is passed through verbatim.
    Rejected { node_errors: Value },
    /// Everything else: ComfyUI is down, slow, or answered something that is
    /// not a graph problem. Retrying with different parameters will not help.
    Refused { detail: String },
}

impl SubmitError {
    /// Whether handing this back to the model with a chance to change its
    /// arguments is worth anything.
    pub fn is_the_models_fault(&self) -> bool {
        matches!(self, SubmitError::Rejected { .. })
    }
}

impl fmt::Display for SubmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SubmitError::Rejected { node_errors } => {
                write!(f, "the workflow was rejected: {node_errors}")
            }
            SubmitError::Refused { detail } => write!(f, "{detail}"),
        }
    }
}

impl std::error::Error for SubmitError {}

/// What one finished prompt produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct History {
    /// Every image the prompt produced, from every node.
    pub images: Vec<ImageRef>,
    /// The same images grouped by the node that produced them, so a manifest
    /// can name its `outputs` node and ignore stray preview nodes.
    pub nodes: BTreeMap<String, Vec<ImageRef>>,
    /// Raw `status.status_str`: `success`, `error`, or `unknown` when ComfyUI
    /// did not say (an interrupted prompt).
    pub status: String,
}

/// One entry in the ComfyUI queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Queued {
    pub prompt_id: String,
    pub number: u64,
}

/// The ComfyUI queue, as `/queue` reports it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Queue {
    pub running: Vec<Queued>,
    pub pending: Vec<Queued>,
}

impl Queue {
    pub fn position(&self, prompt_id: &str) -> Option<usize> {
        self.pending
            .iter()
            .position(|queued| queued.prompt_id == prompt_id)
            .map(|index| index + 1)
    }

    pub fn is_running(&self, prompt_id: &str) -> bool {
        self.running
            .iter()
            .any(|queued| queued.prompt_id == prompt_id)
    }
}

/// One message off the websocket, already filtered down to what matters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    Status {
        queue_remaining: u64,
    },
    Start {
        prompt_id: String,
    },
    Executing {
        prompt_id: String,
        node: Option<String>,
    },
    Progress {
        prompt_id: String,
        node: Option<String>,
        value: u64,
        max: u64,
    },
    Cached {
        prompt_id: String,
        nodes: Vec<String>,
    },
    Success {
        prompt_id: String,
    },
    Failed {
        prompt_id: String,
        node: Option<String>,
        message: String,
    },
    Interrupted {
        prompt_id: String,
    },
}

impl Event {
    /// Which prompt this event belongs to. `None` for queue-wide status.
    pub fn prompt_id(&self) -> Option<&str> {
        match self {
            Event::Status { .. } => None,
            Event::Start { prompt_id }
            | Event::Executing { prompt_id, .. }
            | Event::Progress { prompt_id, .. }
            | Event::Cached { prompt_id, .. }
            | Event::Success { prompt_id }
            | Event::Failed { prompt_id, .. }
            | Event::Interrupted { prompt_id } => Some(prompt_id),
        }
    }

    /// Whether this event ends the prompt (either way).
    pub fn settles(&self) -> bool {
        matches!(
            self,
            Event::Success { .. } | Event::Failed { .. } | Event::Interrupted { .. }
        )
    }
}

/// Parse one websocket frame.
///
/// Returns `None` for frames this client has no use for (`crystools.*`,
/// `b_preview`, `executed`, and friends). Note that `executing` with a null
/// node is *not* used as the end signal: it is the UI hint, and a prompt that
/// fails still emits it. `execution_success` / `execution_error` /
/// `execution_interrupted` are the authoritative pair.
pub fn parse_event(text: &str) -> Option<Event> {
    let message: Value = serde_json::from_str(text).ok()?;
    let kind = message.get("type")?.as_str()?;
    let data = message.get("data");

    let prompt_id = || {
        data.and_then(|data| data.get("prompt_id"))
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let node = || {
        data.and_then(|data| data.get("node"))
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let number = |key: &str| {
        data.and_then(|data| data.get(key))
            .and_then(Value::as_u64)
            .unwrap_or(0)
    };

    Some(match kind {
        "status" => Event::Status {
            queue_remaining: data
                .and_then(|data| data.get("status"))
                .and_then(|status| status.get("exec_info"))
                .and_then(|info| info.get("queue_remaining"))
                .and_then(Value::as_u64)
                .unwrap_or(0),
        },
        "execution_start" => Event::Start {
            prompt_id: prompt_id()?,
        },
        "executing" => Event::Executing {
            prompt_id: prompt_id()?,
            node: node(),
        },
        "progress" => Event::Progress {
            prompt_id: prompt_id()?,
            node: node(),
            value: number("value"),
            max: number("max"),
        },
        "execution_cached" => Event::Cached {
            prompt_id: prompt_id()?,
            nodes: data
                .and_then(|data| data.get("nodes"))
                .and_then(Value::as_array)
                .map(|nodes| {
                    nodes
                        .iter()
                        .filter_map(|node| node.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default(),
        },
        "execution_success" => Event::Success {
            prompt_id: prompt_id()?,
        },
        "execution_error" => Event::Failed {
            prompt_id: prompt_id()?,
            node: data
                .and_then(|data| data.get("node_id"))
                .and_then(Value::as_str)
                .map(str::to_string),
            message: data
                .and_then(|data| data.get("exception_message"))
                .and_then(Value::as_str)
                .unwrap_or("the workflow failed")
                .to_string(),
        },
        "execution_interrupted" => Event::Interrupted {
            prompt_id: prompt_id()?,
        },
        _ => return None,
    })
}

/// Everything the scheduler needs from ComfyUI, behind one seam.
///
/// The real adapter is [`ComfyClient`]; tests bind a fake one, so the
/// scheduler queue, timeout, and reconciliation logic never touches a socket.
pub trait Comfy: Send + Sync {
    fn submit<'a>(&'a self, graph: &'a Value) -> Fut<'a, Submitted, SubmitError>;
    fn upload<'a>(&'a self, name: &'a str, bytes: &'a [u8]) -> Fut<'a, Uploaded>;
    fn history<'a>(&'a self, prompt_id: &'a str) -> Fut<'a, Option<History>>;
    fn view<'a>(&'a self, image: &'a ImageRef) -> Fut<'a, Vec<u8>>;
    fn queue<'a>(&'a self) -> Fut<'a, Queue>;
    fn interrupt<'a>(&'a self) -> Fut<'a, ()>;
    /// Delete a prompt that is still waiting. Returns `false` when it is
    /// already running (or gone): only `/interrupt` can stop a running prompt.
    fn delete_queued<'a>(&'a self, prompt_id: &'a str) -> Fut<'a, bool>;
}

/// The real ComfyUI, over `reqwest`.
#[derive(Debug, Clone)]
pub struct ComfyClient {
    base: String,
    http: reqwest::Client,
}

#[derive(Serialize)]
struct ViewQuery<'a> {
    filename: &'a str,
    subfolder: &'a str,
    #[serde(rename = "type")]
    kind: &'a str,
}

impl ComfyClient {
    /// `base` is `http://127.0.0.1:8188`, with or without a trailing slash.
    pub fn new(base: &str) -> Result<Self> {
        let base = base.trim_end_matches('/').to_string();
        if !(base.starts_with("http://") || base.starts_with("https://")) {
            bail!("comfy base url must start with http:// or https://, got `{base}`");
        }
        let http = reqwest::Client::builder()
            .timeout(HTTP_TIMEOUT)
            .build()
            .context("building the comfy http client")?;
        Ok(Self { base, http })
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }
}

impl Comfy for ComfyClient {
    fn submit<'a>(&'a self, graph: &'a Value) -> Fut<'a, Submitted, SubmitError> {
        Box::pin(async move {
            let body = json!({ "prompt": graph, "client_id": CLIENT_ID });
            let response = self
                .http
                .post(self.url("/prompt"))
                .json(&body)
                .send()
                .await
                .map_err(|error| SubmitError::Refused {
                    detail: format!("POST /prompt failed: {error}"),
                })?;

            let status = response.status();
            let text = response
                .text()
                .await
                .map_err(|error| SubmitError::Refused {
                    detail: format!("reading the /prompt answer failed: {error}"),
                })?;
            let parsed: Value = serde_json::from_str(&text).unwrap_or(Value::Null);

            // ComfyUI answers 200 with node_errors for a partially bad graph,
            // and 400 with the same shape for a wholly bad one.
            let node_errors = parsed
                .get("node_errors")
                .filter(|errors| !is_empty_errors(errors))
                .cloned();
            if let Some(node_errors) = node_errors {
                return Err(SubmitError::Rejected { node_errors });
            }
            if !status.is_success() {
                return Err(SubmitError::Refused {
                    detail: format!("POST /prompt returned {status}: {text}"),
                });
            }

            let prompt_id = parsed
                .get("prompt_id")
                .and_then(Value::as_str)
                .ok_or_else(|| SubmitError::Refused {
                    detail: format!("POST /prompt returned no prompt_id: {text}"),
                })?;
            if prompt_id.is_empty() {
                return Err(SubmitError::Refused {
                    detail: format!("POST /prompt returned an empty prompt_id: {text}"),
                });
            }
            Ok(Submitted {
                prompt_id: prompt_id.to_string(),
                number: parsed.get("number").and_then(Value::as_u64).unwrap_or(0),
            })
        })
    }

    fn upload<'a>(&'a self, name: &'a str, bytes: &'a [u8]) -> Fut<'a, Uploaded> {
        Box::pin(async move {
            let part = reqwest::multipart::Part::bytes(bytes.to_vec())
                .file_name(name.to_string())
                .mime_str("application/octet-stream")
                .with_context(|| format!("building the upload part for `{name}`"))?;
            let form = reqwest::multipart::Form::new()
                .part("image", part)
                .text("overwrite", "true")
                .text("type", "input");

            let response = self
                .http
                .post(self.url("/upload/image"))
                .multipart(form)
                .send()
                .await
                .with_context(|| format!("uploading `{name}` to comfy"))?;
            let status = response.status();
            let text = response
                .text()
                .await
                .with_context(|| format!("reading the /upload/image answer for `{name}`"))?;
            if !status.is_success() {
                bail!("POST /upload/image for `{name}` returned {status}: {text}");
            }
            serde_json::from_str(&text)
                .with_context(|| format!("parsing the /upload/image answer for `{name}`: {text}"))
        })
    }

    fn history<'a>(&'a self, prompt_id: &'a str) -> Fut<'a, Option<History>> {
        Box::pin(async move {
            let url = self.url(&format!("/history/{prompt_id}"));
            let response = self
                .http
                .get(&url)
                .send()
                .await
                .with_context(|| format!("GET /history/{prompt_id}"))?;
            let status = response.status();
            let text = response
                .text()
                .await
                .with_context(|| format!("reading /history/{prompt_id}"))?;
            if !status.is_success() {
                bail!("GET /history/{prompt_id} returned {status}: {text}");
            }
            let entries: BTreeMap<String, Value> = serde_json::from_str(&text)
                .with_context(|| format!("parsing /history/{prompt_id}: {text}"))?;
            let Some(entry) = entries.get(prompt_id) else {
                return Ok(None);
            };

            let mut images = Vec::new();
            let mut nodes: BTreeMap<String, Vec<ImageRef>> = BTreeMap::new();
            if let Some(outputs) = entry.get("outputs").and_then(Value::as_object) {
                for (node_id, output) in outputs {
                    if let Some(found) = output.get("images").and_then(Value::as_array) {
                        let mut from_node = Vec::new();
                        for image in found {
                            if let Ok(image) = serde_json::from_value::<ImageRef>(image.clone()) {
                                from_node.push(image);
                            }
                        }
                        images.extend(from_node.iter().cloned());
                        if !from_node.is_empty() {
                            nodes.insert(node_id.clone(), from_node);
                        }
                    }
                }
            }
            let status = entry
                .get("status")
                .and_then(|status| status.get("status_str"))
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_string();

            Ok(Some(History {
                images,
                nodes,
                status,
            }))
        })
    }

    fn view<'a>(&'a self, image: &'a ImageRef) -> Fut<'a, Vec<u8>> {
        Box::pin(async move {
            let query = ViewQuery {
                filename: &image.filename,
                subfolder: &image.subfolder,
                kind: &image.kind,
            };
            let response = self
                .http
                .get(self.url("/view"))
                .query(&query)
                .send()
                .await
                .with_context(|| format!("GET /view for `{}`", image.filename))?;
            let status = response.status();
            if !status.is_success() {
                bail!("GET /view for `{}` returned {status}", image.filename);
            }
            let bytes = response
                .bytes()
                .await
                .with_context(|| format!("reading /view bytes for `{}`", image.filename))?;
            Ok(bytes.to_vec())
        })
    }

    fn queue<'a>(&'a self) -> Fut<'a, Queue> {
        Box::pin(async move {
            let response = self
                .http
                .get(self.url("/queue"))
                .send()
                .await
                .context("GET /queue")?;
            let status = response.status();
            let text = response.text().await.context("reading /queue")?;
            if !status.is_success() {
                bail!("GET /queue returned {status}: {text}");
            }
            let parsed: Value =
                serde_json::from_str(&text).with_context(|| format!("parsing /queue: {text}"))?;
            Ok(Queue {
                running: parse_queue(&parsed, "queue_running"),
                pending: parse_queue(&parsed, "queue_pending"),
            })
        })
    }

    fn interrupt<'a>(&'a self) -> Fut<'a, ()> {
        Box::pin(async move {
            let response = self
                .http
                .post(self.url("/interrupt"))
                .send()
                .await
                .context("POST /interrupt")?;
            let status = response.status();
            if !status.is_success() {
                let text = response.text().await.unwrap_or_default();
                bail!("POST /interrupt returned {status}: {text}");
            }
            Ok(())
        })
    }

    fn delete_queued<'a>(&'a self, prompt_id: &'a str) -> Fut<'a, bool> {
        Box::pin(async move {
            let queue = self.queue().await?;
            if queue.is_running(prompt_id) {
                return Ok(false);
            }
            if queue.position(prompt_id).is_none() {
                return Ok(false);
            }

            let response = self
                .http
                .post(self.url("/queue"))
                .json(&json!({ "delete": [prompt_id] }))
                .send()
                .await
                .context("POST /queue (delete)")?;
            let status = response.status();
            if !status.is_success() {
                let text = response.text().await.unwrap_or_default();
                bail!("POST /queue (delete) returned {status}: {text}");
            }
            Ok(true)
        })
    }
}

fn is_empty_errors(errors: &Value) -> bool {
    match errors {
        Value::Null => true,
        Value::Object(map) => map.is_empty(),
        _ => false,
    }
}

fn parse_queue(parsed: &Value, key: &str) -> Vec<Queued> {
    parsed
        .get(key)
        .and_then(Value::as_array)
        .map(|entries| {
            entries
                .iter()
                .filter_map(|entry| {
                    let entry = entry.as_array()?;
                    let number = entry.first()?.as_u64().unwrap_or(0);
                    let prompt_id = entry.get(1)?.as_str()?.to_string();
                    Some(Queued { prompt_id, number })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Follow the ComfyUI websocket until the receiver goes away, reconnecting
/// with backoff. Every frame is parsed; filtering by `prompt_id` is the
/// caller job because the socket is a broadcast.
pub async fn watch(base: &str, tx: mpsc::Sender<Event>) {
    let ws_base = match base.strip_prefix("https://") {
        Some(rest) => format!("wss://{rest}"),
        None => match base.strip_prefix("http://") {
            Some(rest) => format!("ws://{rest}"),
            None => base.to_string(),
        },
    };
    let url = format!("{ws_base}/ws?clientId={CLIENT_ID}");
    let mut backoff = WS_MIN_BACKOFF;

    loop {
        match tokio_tungstenite::connect_async(&url).await {
            Ok((mut socket, _)) => {
                backoff = WS_MIN_BACKOFF;
                debug!(target: "draw", "comfy websocket connected");
                while let Some(message) = socket.next().await {
                    match message {
                        Ok(Message::Text(text)) => {
                            if let Some(event) = parse_event(text.as_str())
                                && tx.send(event).await.is_err()
                            {
                                return;
                            }
                        }
                        Ok(Message::Close(_)) => break,
                        Ok(_) => {}
                        Err(error) => {
                            warn!(target: "draw", "comfy websocket failed: {error}");
                            break;
                        }
                    }
                }
                debug!(target: "draw", "comfy websocket closed");
            }
            Err(error) => warn!(target: "draw", "comfy websocket connect failed: {error}"),
        }

        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(WS_MAX_BACKOFF);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use axum::body::Bytes;
    use axum::extract::{Query, State};
    use axum::routing::{get, post};
    use axum::{Json, Router};

    use super::*;

    type SeenQuery = Arc<Mutex<Option<HashMap<String, String>>>>;

    async fn serve(router: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("binding a test listener");
        let addr = listener.local_addr().expect("a local address");
        tokio::spawn(async move {
            axum::serve(listener, router)
                .await
                .expect("serving the fake comfy");
        });
        format!("http://{addr}")
    }

    fn client(base: &str) -> ComfyClient {
        ComfyClient::new(base).expect("a valid base url")
    }

    fn image() -> ImageRef {
        ImageRef {
            filename: "weftic-1.png".to_string(),
            subfolder: String::new(),
            kind: "output".to_string(),
        }
    }

    #[test]
    fn parses_the_events_that_settle_a_prompt() {
        assert_eq!(
            parse_event(r#"{"type":"execution_success","data":{"prompt_id":"abc"}}"#),
            Some(Event::Success {
                prompt_id: "abc".to_string()
            })
        );
        assert_eq!(
            parse_event(r#"{"type":"execution_interrupted","data":{"prompt_id":"abc"}}"#),
            Some(Event::Interrupted {
                prompt_id: "abc".to_string()
            })
        );
        assert_eq!(
            parse_event(
                r#"{"type":"execution_error","data":{"prompt_id":"abc","node_id":"7","exception_message":"CUDA out of memory"}}"#
            ),
            Some(Event::Failed {
                prompt_id: "abc".to_string(),
                node: Some("7".to_string()),
                message: "CUDA out of memory".to_string(),
            })
        );
    }

    #[test]
    fn executes_with_a_null_node_is_not_a_settle_event() {
        let event = parse_event(r#"{"type":"executing","data":{"node":null,"prompt_id":"abc"}}"#);
        assert_eq!(
            event,
            Some(Event::Executing {
                prompt_id: "abc".to_string(),
                node: None,
            })
        );
        assert!(!event.expect("an executing event").settles());
    }

    #[test]
    fn ignores_frames_that_are_not_events() {
        assert_eq!(
            parse_event(r#"{"type":"crystools.monitor","data":{}}"#),
            None
        );
        assert_eq!(parse_event(r#"{"type":"b_preview","data":{}}"#), None);
        assert_eq!(parse_event("not json"), None);
    }

    #[tokio::test]
    async fn submit_returns_the_prompt_id() {
        let router = Router::new().route(
            "/prompt",
            post(|| async { Json(json!({ "prompt_id": "p1", "number": 4 })) }),
        );
        let base = serve(router).await;

        let submitted = client(&base)
            .submit(&json!({}))
            .await
            .expect("the graph is accepted");
        assert_eq!(
            submitted,
            Submitted {
                prompt_id: "p1".to_string(),
                number: 4,
            }
        );
    }

    #[tokio::test]
    async fn a_rejected_graph_keeps_the_node_errors() {
        let router = Router::new().route(
            "/prompt",
            post(|| async {
                Json(json!({
                    "error": { "type": "prompt_outputs_failed_validation" },
                    "node_errors": {
                        "3": { "errors": [{ "message": "Required input is missing" }] }
                    }
                }))
            }),
        );
        let base = serve(router).await;

        let error = client(&base)
            .submit(&json!({}))
            .await
            .expect_err("a rejected graph is an error");
        assert!(error.is_the_models_fault());
        match error {
            SubmitError::Rejected { node_errors } => assert_eq!(
                node_errors["3"]["errors"][0]["message"],
                json!("Required input is missing")
            ),
            other => panic!("expected a rejection, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn history_carries_the_images_and_the_status() {
        let router = Router::new().route(
            "/history/{prompt_id}",
            get(|axum::extract::Path(prompt_id): axum::extract::Path<String>| async move {
                if prompt_id != "p1" {
                    return Json(json!({}));
                }
                Json(json!({
                    "p1": {
                        "status": { "status_str": "success" },
                        "outputs": {
                            "9": {
                                "images": [{ "filename": "weftic-1.png", "subfolder": "", "type": "output" }]
                            }
                        }
                    }
                }))
            }),
        );
        let base = serve(router).await;

        let history = client(&base)
            .history("p1")
            .await
            .expect("reading the history")
            .expect("the prompt is in the history");
        assert_eq!(history.status, "success");
        assert_eq!(history.images, vec![image()]);

        let missing = client(&base)
            .history("gone")
            .await
            .expect("reading the history");
        assert_eq!(missing, None);
    }

    #[tokio::test]
    async fn view_sends_the_three_query_parameters() {
        let seen = Arc::new(Mutex::new(None));
        let router = Router::new()
            .route(
                "/view",
                get(
                    |State(seen): State<SeenQuery>,
                     Query(query): Query<HashMap<String, String>>| async move {
                        *seen.lock().unwrap() = Some(query);
                        "png bytes"
                    },
                ),
            )
            .with_state(seen.clone());
        let base = serve(router).await;

        let bytes = client(&base)
            .view(&image())
            .await
            .expect("reading the image");
        assert_eq!(bytes, b"png bytes".to_vec());
        let query = seen.lock().unwrap().clone().expect("the query was sent");
        assert_eq!(
            query.get("filename").map(String::as_str),
            Some("weftic-1.png")
        );
        assert_eq!(query.get("subfolder").map(String::as_str), Some(""));
        assert_eq!(query.get("type").map(String::as_str), Some("output"));
    }

    async fn queue_router(deleted: Arc<Mutex<Vec<String>>>) -> String {
        let router = Router::new()
            .route(
                "/queue",
                get(|| async {
                    Json(json!({
                        "queue_running": [[1, "run-1", {}, {}]],
                        "queue_pending": [[2, "wait-1", {}, {}], [3, "wait-2", {}, {}]]
                    }))
                })
                .post(
                    |State(deleted): State<Arc<Mutex<Vec<String>>>>, body: Bytes| async move {
                        *deleted.lock().unwrap() = vec![String::from_utf8_lossy(&body).to_string()];
                        ""
                    },
                ),
            )
            .with_state(deleted);
        serve(router).await
    }

    #[tokio::test]
    async fn queue_separates_running_from_pending() {
        let base = queue_router(Arc::new(Mutex::new(Vec::new()))).await;
        let queue = client(&base).queue().await.expect("reading the queue");

        assert!(queue.is_running("run-1"));
        assert!(!queue.is_running("wait-1"));
        assert_eq!(queue.position("wait-1"), Some(1));
        assert_eq!(queue.position("wait-2"), Some(2));
        assert_eq!(queue.position("run-1"), None);
    }

    #[tokio::test]
    async fn deleting_a_running_prompt_is_refused_without_a_post() {
        let deleted = Arc::new(Mutex::new(Vec::new()));
        let base = queue_router(deleted.clone()).await;

        let deleted_it = client(&base)
            .delete_queued("run-1")
            .await
            .expect("reading the queue");
        assert!(!deleted_it);
        assert_eq!(*deleted.lock().unwrap(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn deleting_a_pending_prompt_posts_its_id() {
        let deleted = Arc::new(Mutex::new(Vec::new()));
        let base = queue_router(deleted.clone()).await;

        let deleted_it = client(&base)
            .delete_queued("wait-2")
            .await
            .expect("deleting from the queue");
        assert!(deleted_it);
        let body = deleted.lock().unwrap()[0].clone();
        assert_eq!(body, r#"{"delete":["wait-2"]}"#);
    }

    #[tokio::test]
    async fn upload_returns_a_load_image_reference() {
        let seen = Arc::new(Mutex::new(Vec::<u8>::new()));
        let router = Router::new()
            .route(
                "/upload/image",
                post(
                    |State(seen): State<Arc<Mutex<Vec<u8>>>>, body: Bytes| async move {
                        *seen.lock().unwrap() = body.to_vec();
                        Json(json!({ "name": "ref.png", "subfolder": "", "type": "input" }))
                    },
                ),
            )
            .with_state(seen.clone());
        let base = serve(router).await;

        let uploaded = client(&base)
            .upload("ref.png", b"pixels")
            .await
            .expect("uploading the reference");
        assert_eq!(uploaded.reference(), "ref.png");

        let body = String::from_utf8(seen.lock().unwrap().clone()).expect("utf-8 multipart");
        assert!(
            body.contains("name=\"image\""),
            "the part is named image: {body}"
        );
        assert!(
            body.contains("filename=\"ref.png\""),
            "the filename is sent: {body}"
        );
        assert!(body.contains("pixels"), "the bytes are sent: {body}");
    }
}
