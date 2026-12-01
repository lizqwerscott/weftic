//! The tools behind a drawing agent: draw, edit, and read the queue.
//!
//! The contract with the scheduler is one line long: no pixels in the
//! conversation. A tool answers with ids and paths; the bytes stay on disk, and
//! send_file is how a human sees them. A model that has never seen the picture
//! cannot describe it, which is why the tool result says so in as many words.
//!
//! Both drawing tools wait a bounded time before they answer. Waiting at all is
//! a deliberate bet: on an idle card most renders finish inside the submit wait,
//! and one call beats a poll loop. When the bet loses, the job id is the answer.
//! A turn that waited for a ten minute render would be killed by the engine
//! timeout while ComfyUI kept rendering, and the model would have nothing.
//!
//! A failed job comes back as an error, not as a JSON field, because there is
//! nothing left to poll: the message says whether the request was wrong (fix the
//! call) or the run died (ask again later).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, anyhow, bail};
use rand::Rng;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::config::draw::DrawConfig;
use crate::draw::comfy::Comfy;
use crate::draw::images;
use crate::draw::scheduler::{
    CancelOutcome, DrawHandle, DrawRequest, JobSnapshot, JobState, MAX_COUNT,
};
use crate::draw::workflow::{Registry, Workflow, WorkflowKind};
use crate::permissions::ToolGroup;
use crate::tools::{BoxedFuture, Tool, ToolContext};

/// ComfyUI -1 is a UI convention: the server runs with whatever number it is
/// handed. Sampling here is also what keeps the dedupe key honest, since two
/// identical prompts with no seed must not collapse onto one picture.
fn sample_seed() -> i64 {
    rand::thread_rng().gen_range(0..=u32::MAX as i64)
}

/// Where this session keeps its pictures: a directory inside the workspace, so
/// send_file, read, and the workspace guard all agree on where it is.
fn dest_of(config: &DrawConfig, ctx: &ToolContext) -> PathBuf {
    ctx.workspace.home().join(&config.image_dir)
}

/// Refuse to pass an argument the manifest does not declare: the graph would
/// ignore it and the model would never learn that its word did nothing.
fn ensure_takes(workflow: &Workflow, name: &str) -> anyhow::Result<()> {
    if workflow.takes(name) {
        return Ok(());
    }
    let names = workflow.param_names();
    let takes = if names.is_empty() {
        "it takes no parameters".to_string()
    } else {
        format!("it takes: {}", names.join(", "))
    };
    Err(anyhow!(
        "the {} style does not take a {name}; {takes}",
        workflow.style()
    ))
}

/// The one shape every answer has: the job, its state, and, when it is done,
/// the files. A failed job is an error instead.
fn answer(job_id: &str, snapshot: Option<&JobSnapshot>) -> anyhow::Result<String> {
    let Some(snapshot) = snapshot else {
        return Ok(json!({
            "job_id": job_id,
            "state": "unknown",
            "note": "the scheduler has no record of this job",
        })
        .to_string());
    };

    let mut out = json!({
        "job_id": snapshot.id.clone(),
        "style": snapshot.style.clone(),
        "seed": snapshot.base_seed,
        "seeds": (0..snapshot.count)
            .map(|offset| snapshot.base_seed + offset as i64)
            .collect::<Vec<i64>>(),
        "dedup": snapshot.dedup,
        "state": snapshot.state.name(),
        "elapsed_ms": snapshot.elapsed_ms() as u64,
    });

    match &snapshot.state {
        JobState::Queued => {
            out["position"] = json!(snapshot.position);
            out["note"] =
                json!("waiting for the card; call image_job with this id to read it or cancel it");
        }
        JobState::Submitted { .. } | JobState::Running { .. } => {
            out["note"] =
                json!("still rendering; call image_job with this id to read it or cancel it");
        }
        JobState::Done { .. } => {
            out["images"] = json!(
                snapshot
                    .images
                    .iter()
                    .map(|image| json!({
                        "image_id": image.id.clone(),
                        "path": image.path.display().to_string(),
                    }))
                    .collect::<Vec<Value>>()
            );
            out["note"] = json!(
                "the files are in this workspace; send one with send_file, and describe it by what you asked for, not by what you cannot see"
            );
        }
        JobState::Failed { error } => {
            return Err(anyhow!("the draw failed: {error}"));
        }
        JobState::Cancelled => {}
    }

    Ok(out.to_string())
}

#[derive(Deserialize)]
pub struct DrawImageArgs {
    prompt: String,
    style: Option<String>,
    size: Option<String>,
    seed: Option<u32>,
    count: Option<u64>,
    negative: Option<String>,
}

pub struct DrawImageTool {
    handle: DrawHandle,
    registry: Arc<Registry>,
    config: DrawConfig,
    description: String,
}

impl DrawImageTool {
    pub fn new(handle: DrawHandle, registry: Arc<Registry>, config: DrawConfig) -> Self {
        let description = format!(
            "Draws a picture with the local ComfyUI and writes the PNGs into this workspace under {}. \
The picture never enters the conversation: you get image ids and absolute paths, and send_file is how a human sees one. \
Omit the seed and one is sampled and reported, so the same prompt still gives new pictures; keep the seed to repeat one. \
The call waits about {}s; a render that is still busy after that answers with a job id for image_job.\n{}",
            config.image_dir.display(),
            config.submit_wait().as_secs(),
            registry.describe_kind(WorkflowKind::Image),
        );

        Self {
            handle,
            registry,
            config,
            description,
        }
    }
}

impl Tool for DrawImageTool {
    type Args = DrawImageArgs;
    const NAME: &'static str = "draw_image";
    const GROUP: ToolGroup = ToolGroup::Draw;

    fn description(&self) -> &str {
        "Draw a picture from a text prompt with the local ComfyUI. Returns the image ids and file paths when the render finishes, or a job id for image_job when the card is still busy."
    }

    fn system_description(&self) -> &str {
        &self.description
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "prompt": {
                    "type": "string",
                    "description": "What to draw, in words."
                },
                "style": {
                    "type": "string",
                    "description": "Which workflow draws it; the styles are listed in your tool description. Omit for the default."
                },
                "size": {
                    "type": "string",
                    "description": "One of the sizes the style lists, such as 1024x1024. Omit for the style default."
                },
                "seed": {
                    "type": "number",
                    "description": "Keep it to repeat an earlier picture. Omit and one is sampled and reported."
                },
                "count": {
                    "type": "number",
                    "description": "How many images with consecutive seeds, 1 to 4 (default 1). Each one is a separate run on the card."
                },
                "negative": {
                    "type": "string",
                    "description": "What to keep out of the picture, when the style declares it."
                }
            },
            "required": ["prompt"]
        })
    }

    fn call<'a>(
        &'a self,
        args: Self::Args,
        ctx: ToolContext,
    ) -> BoxedFuture<'a, anyhow::Result<String>> {
        Box::pin(async move {
            let workflow = self
                .registry
                .resolve(args.style.as_deref())
                .map_err(anyhow::Error::msg)?;
            if workflow.kind() != WorkflowKind::Image {
                bail!(
                    "the {} style edits an image; call edit_image with an image_id instead",
                    workflow.style()
                );
            }
            if args.size.is_some() {
                ensure_takes(workflow, "size")?;
            }
            if args.negative.is_some() {
                ensure_takes(workflow, "negative")?;
            }

            let seed = args.seed.map(i64::from).unwrap_or_else(sample_seed);
            let count = args.count.unwrap_or(1).clamp(1, MAX_COUNT);

            let mut params: BTreeMap<String, Value> = BTreeMap::new();
            params.insert("prompt".to_string(), Value::String(args.prompt));
            params.insert("seed".to_string(), Value::from(seed));
            params.insert("count".to_string(), Value::from(count));
            if let Some(size) = args.size {
                params.insert("size".to_string(), Value::String(size));
            }
            if let Some(negative) = args.negative {
                params.insert("negative".to_string(), Value::String(negative));
            }

            let owner = ctx.session_key.as_str().to_string();
            let request = DrawRequest {
                owner: owner.clone(),
                style: Some(workflow.style().to_string()),
                params,
                dest: dest_of(&self.config, &ctx),
            };

            let ticket = self
                .handle
                .enqueue(request)
                .await
                .map_err(|error| anyhow!("{error}"))?;
            let snapshot = self
                .handle
                .wait(&ticket.id, &owner, self.config.submit_wait())
                .await;

            answer(&ticket.id, snapshot.as_ref())
        })
    }
}

#[derive(Deserialize)]
pub struct EditImageArgs {
    image_id: String,
    instruction: String,
    style: Option<String>,
    strength: Option<f64>,
    seed: Option<u32>,
}

pub struct EditImageTool {
    handle: DrawHandle,
    registry: Arc<Registry>,
    config: DrawConfig,
    client: Arc<dyn Comfy>,
    description: String,
}

impl EditImageTool {
    pub fn new(
        handle: DrawHandle,
        registry: Arc<Registry>,
        config: DrawConfig,
        client: Arc<dyn Comfy>,
    ) -> Self {
        let description = format!(
            "Edits an image this workspace already holds, named by the image_id draw_image returned. \
The reference is uploaded to ComfyUI first, so the picture itself still never enters the conversation. \
strength is how far to move from the reference: 1.0 redraws it, the style default is gentler. \
The call waits about {}s and then answers a job id, exactly like draw_image.\n{}",
            config.submit_wait().as_secs(),
            registry.describe_kind(WorkflowKind::Edit),
        );

        Self {
            handle,
            registry,
            config,
            client,
            description,
        }
    }
}

impl Tool for EditImageTool {
    type Args = EditImageArgs;
    const NAME: &'static str = "edit_image";
    const GROUP: ToolGroup = ToolGroup::Draw;

    fn description(&self) -> &str {
        "Edit an image that lives in this workspace, by image_id, with a text instruction. Uploads the reference to ComfyUI and returns new image ids and paths, or a job id."
    }

    fn system_description(&self) -> &str {
        &self.description
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "image_id": {
                    "type": "string",
                    "description": "The id draw_image returned; the image must still be in this workspace."
                },
                "instruction": {
                    "type": "string",
                    "description": "What to change, in words."
                },
                "style": {
                    "type": "string",
                    "description": "Which edit workflow to use; omit when only one is configured."
                },
                "strength": {
                    "type": "number",
                    "description": "How far to move from the reference, 0 to 1. Omit for the workflow default."
                },
                "seed": {
                    "type": "number",
                    "description": "Keep it to repeat an earlier edit. Omit and one is sampled and reported."
                }
            },
            "required": ["image_id", "instruction"]
        })
    }

    fn call<'a>(
        &'a self,
        args: Self::Args,
        ctx: ToolContext,
    ) -> BoxedFuture<'a, anyhow::Result<String>> {
        Box::pin(async move {
            let workflow = match args.style.as_deref() {
                Some(style) => self
                    .registry
                    .resolve(Some(style))
                    .map_err(anyhow::Error::msg)?,
                None => {
                    let style = self.registry.edit_style().ok_or_else(|| {
                        anyhow!(
                            "no edit workflow is configured; the styles are: {}",
                            self.registry.styles().join(", ")
                        )
                    })?;
                    self.registry
                        .get(style)
                        .ok_or_else(|| anyhow!("the edit workflow {style} vanished"))?
                }
            };
            if workflow.kind() != WorkflowKind::Edit {
                bail!(
                    "the {} style draws from scratch; call draw_image instead",
                    workflow.style()
                );
            }
            if args.strength.is_some() {
                ensure_takes(workflow, "strength")?;
            }
            let reference = workflow.image_param().ok_or_else(|| {
                anyhow!(
                    "the {} style declares no reference image parameter",
                    workflow.style()
                )
            })?;

            let dir = dest_of(&self.config, &ctx);
            let Some(path) = images::path_of(&dir, &args.image_id) else {
                return Err(anyhow!(
                    "there is no image {} in this workspace; an image_id is what draw_image returned",
                    args.image_id
                ));
            };
            let bytes = tokio::fs::read(&path)
                .await
                .with_context(|| format!("reading {}", path.display()))?;
            let uploaded = self
                .client
                .upload(&format!("{}.{}", args.image_id, images::EXTENSION), &bytes)
                .await?;

            let seed = args.seed.map(i64::from).unwrap_or_else(sample_seed);
            let mut params: BTreeMap<String, Value> = BTreeMap::new();
            params.insert("prompt".to_string(), Value::String(args.instruction));
            params.insert("seed".to_string(), Value::from(seed));
            params.insert("count".to_string(), Value::from(1u64));
            params.insert(reference.to_string(), Value::String(uploaded.reference()));
            if let Some(strength) = args.strength {
                params.insert("strength".to_string(), Value::from(strength));
            }

            let owner = ctx.session_key.as_str().to_string();
            let request = DrawRequest {
                owner: owner.clone(),
                style: Some(workflow.style().to_string()),
                params,
                dest: dest_of(&self.config, &ctx),
            };

            let ticket = self
                .handle
                .enqueue(request)
                .await
                .map_err(|error| anyhow!("{error}"))?;
            let snapshot = self
                .handle
                .wait(&ticket.id, &owner, self.config.submit_wait())
                .await;

            answer(&ticket.id, snapshot.as_ref())
        })
    }
}

#[derive(Deserialize)]
pub struct ImageJobArgs {
    job_id: String,
    action: Option<String>,
}

pub struct ImageJobTool {
    handle: DrawHandle,
}

impl ImageJobTool {
    pub fn new(handle: DrawHandle) -> Self {
        Self { handle }
    }
}

impl Tool for ImageJobTool {
    type Args = ImageJobArgs;
    const NAME: &'static str = "image_job";
    const GROUP: ToolGroup = ToolGroup::Draw;

    fn description(&self) -> &str {
        "Read or cancel a draw job by id: the state, the images once it is done, its place in our queue, or the error it ended with."
    }

    fn system_description(&self) -> &str {
        "Jobs live in this process only: a restarted gateway forgets them, and an id from before the restart answers that there is no such job. Cancelling a job that already settled changes nothing and says which state it reached."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "job_id": {
                    "type": "string",
                    "description": "The id draw_image or edit_image returned."
                },
                "action": {
                    "type": "string",
                    "enum": ["get", "cancel"],
                    "description": "get reads the job (default); cancel drops it from the queue or interrupts the run."
                }
            },
            "required": ["job_id"]
        })
    }

    fn call<'a>(
        &'a self,
        args: Self::Args,
        ctx: ToolContext,
    ) -> BoxedFuture<'a, anyhow::Result<String>> {
        Box::pin(async move {
            let owner = ctx.session_key.as_str();
            match args.action.as_deref().unwrap_or("get") {
                "get" => {
                    let Some(snapshot) = self.handle.snapshot(&args.job_id) else {
                        return Err(anyhow!(
                            "there is no draw job {}; jobs do not survive a restart",
                            args.job_id
                        ));
                    };
                    if snapshot.owner != owner {
                        return Err(anyhow!("there is no draw job {}", args.job_id));
                    }
                    answer(&args.job_id, Some(&snapshot))
                }
                "cancel" => match self.handle.cancel(&args.job_id, owner).await {
                    CancelOutcome::Unknown => Err(anyhow!("there is no draw job {}", args.job_id)),
                    CancelOutcome::Cancelled => Ok(json!({
                        "job_id": args.job_id,
                        "state": "cancelled",
                        "note": "the job is dropped; its image will not appear",
                    })
                    .to_string()),
                    CancelOutcome::Settled => {
                        let state = self
                            .handle
                            .snapshot(&args.job_id)
                            .map(|snapshot| snapshot.state.name().to_string())
                            .unwrap_or_else(|| "unknown".to_string());
                        Ok(json!({
                            "job_id": args.job_id,
                            "state": state,
                            "note": "the job had already settled; nothing was cancelled",
                        })
                        .to_string())
                    }
                },
                other => Err(anyhow!("action is {other}; use get or cancel")),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::draw::comfy::{
        Fut, History, ImageRef, Queue, Queued, SubmitError, Submitted, Uploaded,
    };
    use crate::media::MediaStore;
    use crate::spill::{SpillSettings, SpillStore};
    use crate::workspace::{Workspace, WorkspacePolicy};

    const MOSS_GRAPH: &str = r#"{
        "5": { "class_type": "EmptyLatentImage", "inputs": { "width": 1024, "height": 1024, "batch_size": 1 } },
        "6": { "class_type": "CLIPTextEncode", "inputs": { "text": "" } },
        "7": { "class_type": "KSampler", "inputs": { "seed": 0 } },
        "9": { "class_type": "SaveImage", "inputs": { "images": ["8", 0] } }
    }"#;

    const MOSS_MANIFEST: &str = r#"
id = "moss_image"
style = "moss"
when_to_use = "插画"
kind = "image"
family = "moss"
timeout_s = 300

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

[params.size]
node = "5"
input = "width"
input_height = "height"
type = "enum"
enum = ["1024x1024", "512x512"]
"#;

    const EDIT_GRAPH: &str = r#"{
        "3": { "class_type": "LoadImage", "inputs": { "image": "" } },
        "4": { "class_type": "KSampler", "inputs": { "denoise": 0.6, "seed": 0 } },
        "6": { "class_type": "CLIPTextEncode", "inputs": { "text": "" } },
        "9": { "class_type": "SaveImage", "inputs": { "images": ["8", 0] } }
    }"#;

    const EDIT_MANIFEST: &str = r#"
id = "moss_edit"
style = "moss_edit"
when_to_use = "改图"
kind = "edit"

[graph]
file = "graph.api.json"

[outputs.images]
node = "9"

[params.prompt]
node = "6"
input = "text"
type = "string"
required = true

[params.seed]
node = "4"
input = "seed"
type = "int"
required = true

[params.reference]
node = "3"
input = "image"
type = "image"
required = true

[params.strength]
node = "4"
input = "denoise"
type = "float"
min = 0.0
max = 1.0
"#;

    /// A ComfyUI that answers at once and records what it was asked.
    #[derive(Clone, Default)]
    struct Fake {
        inner: Arc<FakeInner>,
    }

    #[derive(Default)]
    struct FakeInner {
        graphs: Mutex<Vec<Value>>,
        uploads: Mutex<Vec<(String, usize)>>,
        interrupts: AtomicUsize,
        counter: AtomicUsize,
    }

    impl Fake {
        fn graphs(&self) -> Vec<Value> {
            self.inner.graphs.lock().expect("the fake").clone()
        }

        fn uploads(&self) -> Vec<(String, usize)> {
            self.inner.uploads.lock().expect("the fake").clone()
        }
    }

    impl Comfy for Fake {
        fn submit<'a>(&'a self, graph: &'a Value) -> Fut<'a, Submitted, SubmitError> {
            Box::pin(async move {
                self.inner
                    .graphs
                    .lock()
                    .expect("the fake")
                    .push(graph.clone());
                let number = self.inner.counter.fetch_add(1, Ordering::SeqCst) as u64 + 1;
                Ok(Submitted {
                    prompt_id: format!("p{number}"),
                    number,
                })
            })
        }

        fn upload<'a>(&'a self, name: &'a str, bytes: &'a [u8]) -> Fut<'a, Uploaded> {
            Box::pin(async move {
                self.inner
                    .uploads
                    .lock()
                    .expect("the fake")
                    .push((name.to_string(), bytes.len()));
                Ok(Uploaded {
                    name: name.to_string(),
                    subfolder: String::new(),
                    kind: "input".to_string(),
                })
            })
        }

        fn history<'a>(&'a self, prompt_id: &'a str) -> Fut<'a, Option<History>> {
            Box::pin(async move {
                let image = ImageRef {
                    filename: format!("{prompt_id}.png"),
                    subfolder: String::new(),
                    kind: "output".to_string(),
                };
                Ok(Some(History {
                    images: vec![image.clone()],
                    nodes: BTreeMap::from([("9".to_string(), vec![image])]),
                    status: "success".to_string(),
                }))
            })
        }

        fn view<'a>(&'a self, image: &'a ImageRef) -> Fut<'a, Vec<u8>> {
            Box::pin(async move { Ok(image.filename.as_bytes().to_vec()) })
        }

        fn queue<'a>(&'a self) -> Fut<'a, Queue> {
            Box::pin(async move {
                Ok(Queue {
                    running: Vec::<Queued>::new(),
                    pending: Vec::<Queued>::new(),
                })
            })
        }

        fn interrupt<'a>(&'a self) -> Fut<'a, ()> {
            Box::pin(async move {
                self.inner.interrupts.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }

        fn delete_queued<'a>(&'a self, _prompt_id: &'a str) -> Fut<'a, bool> {
            Box::pin(async move { Ok(true) })
        }
    }

    struct Harness {
        home: PathBuf,
        handle: DrawHandle,
        registry: Arc<Registry>,
        config: DrawConfig,
        fake: Fake,
    }

    fn harness(name: &str) -> Harness {
        harness_with(name, 120, 8, 0)
    }

    fn harness_with(
        name: &str,
        stale_after_s: u64,
        queue_limit: usize,
        submit_wait_ms: u64,
    ) -> Harness {
        let home =
            std::env::temp_dir().join(format!("weftic-draw-tools-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(&home).expect("a scratch home");
        write_workflows(&home);

        let config = DrawConfig {
            enabled: true,
            base_url: "http://127.0.0.1:9".to_string(),
            workflows: home.join("draw"),
            default_style: "moss".to_string(),
            queue_limit,
            submit_wait_ms,
            exec_timeout_s: 300,
            stale_after_s,
            image_dir: PathBuf::from("images"),
            keep_images: 200,
        };
        let registry = Arc::new(
            Registry::load(&home.join("draw"), &config.default_style).expect("the fixture loads"),
        );
        let fake = Fake::default();
        // No websocket: the scheduler reconciles through /queue and /history.
        let handle = DrawHandle::spawn(
            Arc::new(fake.clone()),
            registry.clone(),
            config.clone(),
            None,
        );

        Harness {
            home,
            handle,
            registry,
            config,
            fake,
        }
    }

    fn write_workflows(home: &Path) {
        for (dir, graph, manifest) in [
            ("moss_image", MOSS_GRAPH, MOSS_MANIFEST),
            ("moss_edit", EDIT_GRAPH, EDIT_MANIFEST),
        ] {
            let path = home.join("draw").join(dir);
            std::fs::create_dir_all(&path).expect("a workflow directory");
            std::fs::write(path.join("graph.api.json"), graph).expect("a graph");
            std::fs::write(path.join("manifest.toml"), manifest).expect("a manifest");
        }
    }

    impl Harness {
        fn ctx(&self) -> ToolContext {
            self.ctx_for("agent:main:test")
        }

        fn ctx_for(&self, key: &str) -> ToolContext {
            let policy = WorkspacePolicy::new(self.home.clone());
            ToolContext {
                workspace: Arc::new(Workspace::new(&policy).expect("the scratch home")),
                media: Arc::new(
                    MediaStore::new(crate::workspace::temp_base("draw-tools-media"))
                        .expect("a media store"),
                ),
                spill: Arc::new(SpillStore::new(
                    crate::workspace::temp_base("draw-tools-spill"),
                    &SpillSettings::default(),
                )),
                session_key: crate::channel::SessionKey::from(key),
                db: None,
                attachments: Arc::new(Mutex::new(Vec::new())),
                vision: true,
                scope: crate::scope::OWNER_SCOPE.to_string(),
                groups: Vec::new(),
            }
        }

        async fn draw(&self, args: DrawImageArgs) -> anyhow::Result<String> {
            let tool = DrawImageTool::new(
                self.handle.clone(),
                self.registry.clone(),
                self.config.clone(),
            );
            tool.call(args, self.ctx()).await
        }

        async fn edit(&self, args: EditImageArgs) -> anyhow::Result<String> {
            let tool = EditImageTool::new(
                self.handle.clone(),
                self.registry.clone(),
                self.config.clone(),
                Arc::new(self.fake.clone()),
            );
            tool.call(args, self.ctx()).await
        }

        async fn job(&self, args: ImageJobArgs) -> anyhow::Result<String> {
            let tool = ImageJobTool::new(self.handle.clone());
            tool.call(args, self.ctx()).await
        }

        async fn job_for(&self, args: ImageJobArgs, key: &str) -> anyhow::Result<String> {
            let tool = ImageJobTool::new(self.handle.clone());
            tool.call(args, self.ctx_for(key)).await
        }
    }

    fn draft(prompt: &str) -> DrawImageArgs {
        DrawImageArgs {
            prompt: prompt.to_string(),
            style: None,
            size: None,
            seed: None,
            count: None,
            negative: None,
        }
    }

    fn edit_args(image_id: &str) -> EditImageArgs {
        EditImageArgs {
            image_id: image_id.to_string(),
            instruction: "make it dusk".to_string(),
            style: None,
            strength: None,
            seed: None,
        }
    }

    fn parse(text: &str) -> Value {
        serde_json::from_str(text).expect("the answer is JSON")
    }

    #[tokio::test]
    async fn a_finished_render_comes_back_with_a_path() {
        let harness = harness_with("done", 0, 8, 2_000);

        let answer = parse(
            &harness
                .draw(draft("a cat"))
                .await
                .expect("the draw answers"),
        );

        assert_eq!(answer["state"], "done");
        let images = answer["images"].as_array().expect("images").clone();
        assert_eq!(images.len(), 1);
        let id = images[0]["image_id"].as_str().expect("an id");
        assert_eq!(id.len(), 64);
        let path = images[0]["path"].as_str().expect("a path");
        assert!(Path::new(path).is_file(), "{path} should be a file on disk");
        assert!(Path::new(path).starts_with(harness.home.join("images")));
    }

    #[tokio::test]
    async fn a_busy_card_answers_with_a_job_id_and_a_fresh_seed() {
        let harness = harness("busy");

        let first = parse(
            &harness
                .draw(draft("a cat"))
                .await
                .expect("the first draw answers"),
        );
        let second = parse(
            &harness
                .draw(draft("a cat"))
                .await
                .expect("the second draw answers"),
        );

        assert_eq!(first["state"], "submitted");
        assert_ne!(first["job_id"], second["job_id"]);
        assert_ne!(first["seed"], second["seed"]);
    }

    #[tokio::test]
    async fn image_job_reads_a_job_back() {
        let harness = harness("read-back");
        let drawn = parse(
            &harness
                .draw(draft("a cat"))
                .await
                .expect("the draw answers"),
        );
        let id = drawn["job_id"].as_str().expect("a job id").to_string();

        let read = parse(
            &harness
                .job(ImageJobArgs {
                    job_id: id.clone(),
                    action: None,
                })
                .await
                .expect("the read answers"),
        );

        assert_eq!(read["job_id"], id);
        assert_eq!(read["style"], "moss");
        assert_eq!(read["state"], "submitted");
    }

    #[tokio::test]
    async fn an_unknown_style_lists_the_known_ones() {
        let harness = harness("unknown-style");
        let mut args = draft("a cat");
        args.style = Some("nope".to_string());

        let error = harness
            .draw(args)
            .await
            .expect_err("an unknown style is an error");

        let tick = '\u{60}';
        assert_eq!(
            error.to_string(),
            format!("there is no style {tick}nope{tick}; available styles: moss, moss_edit")
        );
    }

    #[tokio::test]
    async fn a_style_that_does_not_take_negative_says_so() {
        let harness = harness("no-negative");
        let mut args = draft("a cat");
        args.negative = Some("blurry".to_string());

        let error = harness
            .draw(args)
            .await
            .expect_err("the manifest refuses the argument");

        assert_eq!(
            error.to_string(),
            "the moss style does not take a negative; it takes: prompt, seed, size"
        );
    }

    #[tokio::test]
    async fn drawing_refuses_an_edit_style() {
        let harness = harness("wrong-kind");
        let mut args = draft("a cat");
        args.style = Some("moss_edit".to_string());

        let error = harness
            .draw(args)
            .await
            .expect_err("an edit style cannot draw");

        assert_eq!(
            error.to_string(),
            "the moss_edit style edits an image; call edit_image with an image_id instead"
        );
    }

    #[tokio::test]
    async fn the_tool_description_lists_the_styles_it_can_draw() {
        let harness = harness("description");
        let tool = DrawImageTool::new(
            harness.handle.clone(),
            harness.registry.clone(),
            harness.config.clone(),
        );

        let description = tool.system_description();

        assert!(description.contains("moss"), "{description}");
        assert!(description.contains("插画"), "{description}");
        assert!(!description.contains("moss_edit"), "{description}");
    }

    #[tokio::test]
    async fn count_is_capped_at_four_seeds() {
        let harness = harness("count");
        let mut args = draft("a cat");
        args.count = Some(9);

        let answer = parse(&harness.draw(args).await.expect("the draw answers"));

        assert_eq!(answer["seeds"].as_array().expect("seeds").len(), 4);
    }

    #[tokio::test]
    async fn edit_image_uploads_the_reference_and_binds_it() {
        let harness = harness("edit");
        let image_id = "ab".repeat(32);
        let dir = harness.home.join("images");
        std::fs::create_dir_all(&dir).expect("an image directory");
        std::fs::write(dir.join(format!("{image_id}.png")), b"reference")
            .expect("the reference image");

        let mut args = edit_args(&image_id);
        args.strength = Some(0.7);
        args.seed = Some(7);
        let answer = parse(&harness.edit(args).await.expect("the edit answers"));

        assert_eq!(answer["style"], "moss_edit");
        assert_eq!(harness.fake.uploads(), vec![(format!("{image_id}.png"), 9)]);
        let graphs = harness.fake.graphs();
        assert_eq!(graphs[0]["3"]["inputs"]["image"], format!("{image_id}.png"));
        assert_eq!(graphs[0]["6"]["inputs"]["text"], "make it dusk");
        assert_eq!(graphs[0]["4"]["inputs"]["denoise"], 0.7);
        assert_eq!(graphs[0]["4"]["inputs"]["seed"], 7);
    }

    #[tokio::test]
    async fn a_missing_reference_image_is_named() {
        let harness = harness("missing-reference");
        let image_id = "ab".repeat(32);

        let error = harness
            .edit(edit_args(&image_id))
            .await
            .expect_err("there is no such image");

        assert_eq!(
            error.to_string(),
            format!(
                "there is no image {image_id} in this workspace; an image_id is what draw_image returned"
            )
        );
    }

    #[tokio::test]
    async fn image_job_cancels_a_queued_job() {
        let harness = harness_with("cancel", 120, 1, 0);
        let running = parse(
            &harness
                .draw(draft("a cat"))
                .await
                .expect("the first draw answers"),
        );
        assert_eq!(running["state"], "submitted");
        let waiting = parse(
            &harness
                .draw(draft("a dog"))
                .await
                .expect("the second draw answers"),
        );
        assert_eq!(waiting["state"], "queued");
        assert_eq!(waiting["position"], 1);
        let id = waiting["job_id"].as_str().expect("a job id").to_string();

        let cancelled = parse(
            &harness
                .job(ImageJobArgs {
                    job_id: id.clone(),
                    action: Some("cancel".to_string()),
                })
                .await
                .expect("the cancel answers"),
        );

        assert_eq!(cancelled["state"], "cancelled");
    }

    #[tokio::test]
    async fn image_job_is_invisible_to_another_session() {
        let harness = harness("hidden");
        let drawn = parse(
            &harness
                .draw(draft("a cat"))
                .await
                .expect("the draw answers"),
        );
        let id = drawn["job_id"].as_str().expect("a job id").to_string();

        let error = harness
            .job_for(
                ImageJobArgs {
                    job_id: id.clone(),
                    action: None,
                },
                "agent:other:test",
            )
            .await
            .expect_err("another session sees nothing");

        assert_eq!(error.to_string(), format!("there is no draw job {id}"));
    }
}
