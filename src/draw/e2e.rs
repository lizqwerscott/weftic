//! The draw module against a stand-in ComfyUI.
//!
//! Everything here runs over real sockets: a real ComfyClient posts to a mock
//! server, a real watch reads frames off a real websocket, and a real
//! DrawHandle turns the answers into files under the workspace. The unit tests
//! stub the socket away, so a shape mismatch (a renamed field, a wrong path, a
//! missing query parameter) would slip past them and not past this.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{Path as UrlPath, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::SinkExt;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

use crate::channel::SessionKey;
use crate::config::draw::DrawConfig;
use crate::draw::comfy::{self, Comfy, ComfyClient, Event};
use crate::draw::scheduler::DrawHandle;
use crate::draw::workflow::Registry;
use crate::media::MediaStore;
use crate::spill::{SpillSettings, SpillStore};
use crate::tools::draw::DrawImageTool;
use crate::tools::{DynTool, ToolContext, ToolError};
use crate::workspace::{Workspace, WorkspacePolicy};

const GRAPH: &str = r#"{
    "5": { "class_type": "EmptyLatentImage", "inputs": { "width": 1024, "height": 1024, "batch_size": 1 } },
    "6": { "class_type": "CLIPTextEncode", "inputs": { "text": "" } },
    "7": { "class_type": "KSampler", "inputs": { "seed": 0 } },
    "9": { "class_type": "SaveImage", "inputs": { "images": ["8", 0] } }
}"#;

const MANIFEST: &str = r#"
id = "moss_image"
style = "moss"
when_to_use = "插画"
kind = "image"
family = "moss"
timeout_s = 60

[graph]
file = "graph.api.json"

[outputs.images]
node = "9"

[params.prompt]
node = "6"
input = "text"
type = "string"
required = true
max_len = 1000

[params.seed]
node = "7"
input = "seed"
type = "int"
required = true
"#;

const IMAGE_BYTES: &[u8] = b"stand-in png bytes";

/// What ComfyUI answers when a graph names a value it does not accept.
fn node_errors() -> Value {
    json!({
        "7": {
            "class_type": "KSampler",
            "errors": [{"type": "value_not_in_list", "message": "seed is not a valid int"}],
        }
    })
}

#[derive(Clone)]
struct Mock {
    inner: Arc<Inner>,
}

struct Inner {
    graphs: Mutex<Vec<Value>>,
    reject: bool,
}

impl Mock {
    fn new(reject: bool) -> Self {
        Self {
            inner: Arc::new(Inner {
                graphs: Mutex::new(Vec::new()),
                reject,
            }),
        }
    }

    fn graphs(&self) -> Vec<Value> {
        self.inner.graphs.lock().expect("the mock").clone()
    }
}

async fn prompt(State(mock): State<Mock>, Json(body): Json<Value>) -> Response {
    if mock.inner.reject {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": {"type": "prompt_outputs_failed_validation", "message": "Prompt outputs failed validation"},
                "node_errors": node_errors(),
            })),
        )
            .into_response();
    }
    let graph = body.get("prompt").cloned().unwrap_or(Value::Null);
    mock.inner.graphs.lock().expect("the mock").push(graph);
    Json(json!({"prompt_id": "p1", "number": 1, "node_errors": {}})).into_response()
}

async fn history(UrlPath(prompt_id): UrlPath<String>) -> Json<Value> {
    let entry = json!({
        "status": {"status_str": "success", "completed": true},
        "outputs": {"9": {"images": [
            {"filename": format!("{prompt_id}.png"), "subfolder": "", "type": "output"},
        ]}},
    });
    let mut entries = serde_json::Map::new();
    entries.insert(prompt_id, entry);
    Json(Value::Object(entries))
}

async fn view() -> Vec<u8> {
    IMAGE_BYTES.to_vec()
}

/// The client sends a multipart form; the filename is the part that matters,
/// because a LoadImage node takes the image by name.
async fn upload(body: Bytes) -> Json<Value> {
    let text = String::from_utf8_lossy(&body);
    let name = text
        .split("filename=")
        .nth(1)
        .and_then(|rest| rest.trim_start_matches('"').split('"').next())
        .unwrap_or("upload.png")
        .to_string();
    Json(json!({"name": name, "subfolder": "", "type": "input"}))
}

async fn empty_queue() -> Json<Value> {
    Json(json!({"queue_running": [], "queue_pending": []}))
}

async fn accepted() -> StatusCode {
    StatusCode::OK
}

fn router(mock: Mock) -> Router {
    Router::new()
        .route("/prompt", post(prompt))
        .route("/history/{prompt_id}", get(history))
        .route("/view", get(view))
        .route("/upload/image", post(upload))
        .route("/queue", get(empty_queue).post(accepted))
        .route("/interrupt", post(accepted))
        .with_state(mock)
}

/// Serve the mock on a port the OS hands out and return its base url.
async fn serve(mock: Mock) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a free port");
    let address = listener.local_addr().expect("the bound address");
    tokio::spawn(async move {
        let _ = axum::serve(listener, router(mock)).await;
    });
    format!("http://{address}")
}

fn scratch(name: &str) -> PathBuf {
    let home = std::env::temp_dir().join(format!("weftic-draw-e2e-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&home);
    let path = home.join("draw").join("moss_image");
    std::fs::create_dir_all(&path).expect("a workflow directory");
    std::fs::write(path.join("graph.api.json"), GRAPH).expect("a graph");
    std::fs::write(path.join("manifest.toml"), MANIFEST).expect("a manifest");
    home
}

/// No websocket: the scheduler reconciles through /queue and /history, so this
/// drives the same end state over HTTP alone.
fn draw_config(home: &Path) -> DrawConfig {
    DrawConfig {
        enabled: true,
        base_url: "http://127.0.0.1:9".to_string(),
        workflows: home.join("draw"),
        default_style: "moss".to_string(),
        queue_limit: 8,
        submit_wait_ms: 5_000,
        exec_timeout_s: 60,
        stale_after_s: 0,
        image_dir: PathBuf::from("images"),
        keep_images: 200,
    }
}

fn ctx(home: &Path) -> ToolContext {
    let policy = WorkspacePolicy::new(home.to_path_buf());
    ToolContext {
        workspace: Arc::new(Workspace::new(&policy).expect("the scratch home")),
        media: Arc::new(
            MediaStore::new(crate::workspace::temp_base("draw-e2e-media")).expect("a media store"),
        ),
        spill: Arc::new(SpillStore::new(
            crate::workspace::temp_base("draw-e2e-spill"),
            &SpillSettings::default(),
        )),
        session_key: SessionKey::from("agent:main:e2e"),
        db: None,
        attachments: Arc::new(Mutex::new(Vec::new())),
        vision: true,
        scope: crate::scope::OWNER_SCOPE.to_string(),
        groups: Vec::new(),
    }
}

#[tokio::test]
async fn a_turn_draws_through_a_stand_in_card() {
    let home = scratch("done");
    let mock = Mock::new(false);
    let base = serve(mock.clone()).await;

    let registry = Arc::new(Registry::load(&home.join("draw"), "moss").expect("the fixture loads"));
    let config = draw_config(&home);
    let client: Arc<dyn Comfy> = Arc::new(ComfyClient::new(&base).expect("a client"));
    let handle = DrawHandle::spawn(client, registry.clone(), config.clone(), None);

    let tool = DrawImageTool::new(handle, registry, config);
    let answer = tool
        .call_json(json!({"prompt": "a cat", "seed": 7}), ctx(&home))
        .await
        .expect("the draw answers");
    let answer: Value = serde_json::from_str(&answer.text).expect("the answer is JSON");

    assert_eq!(answer["state"], "done");
    assert_eq!(answer["seed"], 7);
    let images = answer["images"].as_array().expect("images");
    assert_eq!(images.len(), 1);
    let path = Path::new(images[0]["path"].as_str().expect("a path"));
    assert!(path.is_file(), "{} should exist", path.display());
    assert_eq!(std::fs::read(path).expect("the image"), IMAGE_BYTES);

    let graphs = mock.graphs();
    assert_eq!(graphs.len(), 1);
    assert_eq!(graphs[0]["6"]["inputs"]["text"], "a cat");
    assert_eq!(graphs[0]["7"]["inputs"]["seed"], 7);
}

#[tokio::test]
async fn a_rejected_graph_comes_back_as_the_models_mistake() {
    let home = scratch("rejected");
    let mock = Mock::new(true);
    let base = serve(mock).await;

    let registry = Arc::new(Registry::load(&home.join("draw"), "moss").expect("the fixture loads"));
    let config = draw_config(&home);
    let client: Arc<dyn Comfy> = Arc::new(ComfyClient::new(&base).expect("a client"));
    let handle = DrawHandle::spawn(client, registry.clone(), config.clone(), None);

    let tool = DrawImageTool::new(handle, registry, config);
    let error = tool
        .call_json(json!({"prompt": "a cat", "seed": 7}), ctx(&home))
        .await
        .expect_err("a rejected graph is an error");

    let ToolError::Execution { tool, message } = error else {
        panic!("a rejected graph is an execution error, not a bad argument");
    };
    assert_eq!(tool, "draw_image");
    assert_eq!(
        message,
        format!(
            "the draw failed: ComfyUI rejected the workflow: {}",
            node_errors()
        )
    );
}

#[tokio::test]
async fn watch_forwards_the_events_comfyui_broadcasts() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a free port");
    let address = listener.local_addr().expect("the bound address");
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("a connection");
        let mut socket = tokio_tungstenite::accept_async(stream)
            .await
            .expect("a handshake");
        // One frame the client has no use for, then a run that starts.
        for frame in [
            json!({"type": "crystools.monitor", "data": {"cpu": 4}}).to_string(),
            json!({"type": "execution_start", "data": {"prompt_id": "p1"}}).to_string(),
            json!({"type": "executing", "data": {"node": null, "prompt_id": "p1"}}).to_string(),
        ] {
            socket
                .send(Message::Text(frame))
                .await
                .expect("a frame reaches the client");
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    });

    let (events, mut received) = tokio::sync::mpsc::channel(8);
    let base = format!("http://{address}");
    tokio::spawn(async move { comfy::watch(&base, events).await });

    let first = tokio::time::timeout(Duration::from_secs(5), received.recv())
        .await
        .expect("watch connects")
        .expect("an event");
    assert_eq!(
        first,
        Event::Start {
            prompt_id: "p1".to_string()
        }
    );

    let second = tokio::time::timeout(Duration::from_secs(5), received.recv())
        .await
        .expect("a second event")
        .expect("an event");
    assert_eq!(
        second,
        Event::Executing {
            prompt_id: "p1".to_string(),
            node: None,
        }
    );
}
