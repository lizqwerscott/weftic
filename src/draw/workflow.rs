//! Workflow manifests: one directory per workflow, two files each.
//!
//! `manifest.toml` says what the workflow is for and which graph inputs the
//! model is allowed to touch; `graph.api.json` is the graph ComfyUI exported.
//! Loading validates both, so a typo in a node id fails at startup with the
//! file and the node in the message instead of at midnight in a chat.
//!
//! Building a graph only ever patches inputs the manifest declares. It never
//! adds a node, never rewires an edge: a workflow that needs new wiring is a
//! new workflow.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::Value;

/// What a workflow produces. `Edit` workflows take a reference image.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowKind {
    Image,
    Edit,
}

/// The JSON type an input expects, from the manifest point of view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParamKind {
    String,
    Enum,
    Int,
    Float,
    Image,
}

/// One model-facing parameter and where it lands in the graph.
#[derive(Debug, Clone, Deserialize)]
pub struct ParamSpec {
    /// The node id inside `graph.api.json`.
    pub node: String,
    /// The key under that node `inputs`.
    pub input: String,
    /// `size` is one model-facing word for two inputs; this is the second.
    #[serde(default)]
    pub input_height: Option<String>,
    #[serde(rename = "type")]
    pub kind: ParamKind,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub max_len: Option<usize>,
    #[serde(default, rename = "enum")]
    pub choices: Vec<String>,
    #[serde(default)]
    pub default: Option<Value>,
    #[serde(default)]
    pub min: Option<f64>,
    #[serde(default)]
    pub max: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct GraphSpec {
    pub file: PathBuf,
}

#[derive(Debug, Clone, Deserialize)]
pub struct OutputSpec {
    pub node: String,
    #[serde(default = "images_field")]
    pub field: String,
}

fn images_field() -> String {
    "images".to_string()
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct Outputs {
    /// Which node to read produced images from. Absent means any node.
    #[serde(default)]
    pub images: Option<OutputSpec>,
}

/// One `manifest.toml`.
#[derive(Debug, Clone, Deserialize)]
pub struct Manifest {
    /// File name. Tools never see this.
    pub id: String,
    /// The word the model picks. Tools only ever see this.
    pub style: String,
    #[serde(default)]
    pub when_to_use: String,
    pub kind: WorkflowKind,
    /// Scheduler affinity: switching family usually reloads a checkpoint.
    #[serde(default)]
    pub family: Option<String>,
    #[serde(default)]
    pub timeout_s: Option<u64>,
    pub graph: GraphSpec,
    #[serde(default)]
    pub params: BTreeMap<String, ParamSpec>,
    #[serde(default)]
    pub outputs: Outputs,
}

/// A manifest plus the graph it points at.
#[derive(Debug, Clone)]
pub struct Workflow {
    pub manifest: Manifest,
    pub graph: Value,
    pub dir: PathBuf,
}

impl Workflow {
    pub fn style(&self) -> &str {
        &self.manifest.style
    }

    pub fn kind(&self) -> WorkflowKind {
        self.manifest.kind
    }

    pub fn family(&self) -> &str {
        self.manifest
            .family
            .as_deref()
            .unwrap_or(&self.manifest.style)
    }

    pub fn timeout_s(&self) -> Option<u64> {
        self.manifest.timeout_s
    }

    /// The choices a `style`-level `size` parameter offers, if it has one.
    pub fn sizes(&self) -> &[String] {
        match self.manifest.params.get("size") {
            Some(spec) => &spec.choices,
            None => &[],
        }
    }

    pub fn default_size(&self) -> Option<&str> {
        self.manifest
            .params
            .get("size")
            .and_then(|spec| spec.default.as_ref())
            .and_then(Value::as_str)
    }

    /// Whether the manifest declares this parameter. A graph that does not
    /// declare, say, `negative` ignores it silently, so the tool asks first
    /// and says so instead of dropping an argument on the floor.
    pub fn takes(&self, name: &str) -> bool {
        self.manifest.params.contains_key(name)
    }

    /// The parameters the manifest declares, in declaration order.
    pub fn param_names(&self) -> Vec<&str> {
        self.manifest.params.keys().map(String::as_str).collect()
    }

    /// The parameter that carries the reference image, for an edit workflow.
    pub fn image_param(&self) -> Option<&str> {
        self.manifest
            .params
            .iter()
            .find(|(_, spec)| spec.kind == ParamKind::Image)
            .map(|(name, _)| name.as_str())
    }

    /// The node the produced images must come from.
    pub fn output_node(&self) -> Option<&str> {
        self.manifest
            .outputs
            .images
            .as_ref()
            .map(|spec| spec.node.as_str())
    }

    /// Patch the declared inputs with the given logical values.
    ///
    /// Values for parameters the manifest does not declare are ignored, and
    /// named in `ignored` so the tool can tell the model they did nothing.
    pub fn build(&self, values: &BTreeMap<String, Value>) -> Result<Patch, BindError> {
        let mut graph = self.graph.clone();
        let mut ignored: Vec<String> = values
            .keys()
            .filter(|name| !self.manifest.params.contains_key(*name))
            .cloned()
            .collect();
        ignored.sort();

        for (name, spec) in &self.manifest.params {
            let Some(value) = values.get(name) else {
                if spec.required {
                    return Err(BindError::Missing {
                        param: name.clone(),
                    });
                }
                continue;
            };
            let inputs = graph
                .get_mut(&spec.node)
                .and_then(|node| node.get_mut("inputs"))
                .and_then(Value::as_object_mut)
                .ok_or_else(|| BindError::Broken {
                    style: self.manifest.style.clone(),
                    node: spec.node.clone(),
                })?;

            match spec.kind {
                ParamKind::String => {
                    let text = value.as_str().ok_or_else(|| BindError::WrongType {
                        param: name.clone(),
                        expected: "string",
                    })?;
                    if let Some(max_len) = spec.max_len
                        && text.chars().count() > max_len
                    {
                        return Err(BindError::TooLong {
                            param: name.clone(),
                            max: max_len,
                            got: text.chars().count(),
                        });
                    }
                    inputs.insert(spec.input.clone(), Value::String(text.to_string()));
                }
                ParamKind::Enum => {
                    let chosen = value.as_str().ok_or_else(|| BindError::WrongType {
                        param: name.clone(),
                        expected: "string",
                    })?;
                    if !spec.choices.iter().any(|choice| choice == chosen) {
                        return Err(BindError::UnknownChoice {
                            param: name.clone(),
                            value: chosen.to_string(),
                            choices: spec.choices.clone(),
                        });
                    }
                    if name == "size" {
                        let (width, height) =
                            parse_size(chosen).ok_or_else(|| BindError::BadSize {
                                value: chosen.to_string(),
                                choices: spec.choices.clone(),
                            })?;
                        inputs.insert(spec.input.clone(), Value::from(width));
                        let height_input =
                            spec.input_height.clone().ok_or_else(|| BindError::Broken {
                                style: self.manifest.style.clone(),
                                node: spec.node.clone(),
                            })?;
                        inputs.insert(height_input, Value::from(height));
                    } else {
                        inputs.insert(spec.input.clone(), Value::String(chosen.to_string()));
                    }
                }
                ParamKind::Int => {
                    let number = value.as_i64().ok_or_else(|| BindError::WrongType {
                        param: name.clone(),
                        expected: "integer",
                    })?;
                    Self::check_range(spec, name, number as f64)?;
                    inputs.insert(spec.input.clone(), Value::from(number));
                }
                ParamKind::Float => {
                    let number = value.as_f64().ok_or_else(|| BindError::WrongType {
                        param: name.clone(),
                        expected: "number",
                    })?;
                    Self::check_range(spec, name, number)?;
                    inputs.insert(spec.input.clone(), Value::from(number));
                }
                ParamKind::Image => {
                    let name_value = value.as_str().ok_or_else(|| BindError::WrongType {
                        param: name.clone(),
                        expected: "string",
                    })?;
                    inputs.insert(spec.input.clone(), Value::String(name_value.to_string()));
                }
            }
        }

        Ok(Patch { graph, ignored })
    }

    fn check_range(spec: &ParamSpec, name: &str, number: f64) -> Result<(), BindError> {
        let min = spec.min.unwrap_or(f64::NEG_INFINITY);
        let max = spec.max.unwrap_or(f64::INFINITY);
        if number < min || number > max {
            return Err(BindError::OutOfRange {
                param: name.to_string(),
                min,
                max,
                got: number,
            });
        }
        Ok(())
    }
}

/// A patched graph plus the parameters that did nothing.
#[derive(Debug, Clone)]
pub struct Patch {
    pub graph: Value,
    pub ignored: Vec<String>,
}

/// Why a graph could not be built from the model arguments.
#[derive(Debug, Clone, PartialEq)]
pub enum BindError {
    Missing {
        param: String,
    },
    WrongType {
        param: String,
        expected: &'static str,
    },
    UnknownChoice {
        param: String,
        value: String,
        choices: Vec<String>,
    },
    TooLong {
        param: String,
        max: usize,
        got: usize,
    },
    OutOfRange {
        param: String,
        min: f64,
        max: f64,
        got: f64,
    },
    BadSize {
        value: String,
        choices: Vec<String>,
    },
    /// The manifest and the graph disagree. Loading validates this, so it
    /// only shows up if the graph file changed under a running server.
    Broken {
        style: String,
        node: String,
    },
}

impl fmt::Display for BindError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BindError::Missing { param } => {
                write!(f, "`{param}` is required by this style")
            }
            BindError::WrongType { param, expected } => {
                write!(f, "`{param}` must be a {expected}")
            }
            BindError::UnknownChoice {
                param,
                value,
                choices,
            } => write!(
                f,
                "`{param}` does not accept `{value}`; choose one of: {}",
                choices.join(", ")
            ),
            BindError::TooLong { param, max, got } => {
                write!(f, "`{param}` is {got} characters; the limit is {max}")
            }
            BindError::OutOfRange {
                param,
                min,
                max,
                got,
            } => {
                write!(f, "`{param}` is {got}; it must be between {min} and {max}")
            }
            BindError::BadSize { value, choices } => {
                write!(f, "`size` is `{value}`; use one of: {}", choices.join(", "))
            }
            BindError::Broken { style, node } => write!(
                f,
                "workflow `{style}` no longer has node `{node}` in its graph"
            ),
        }
    }
}

impl std::error::Error for BindError {}

fn parse_size(text: &str) -> Option<(u64, u64)> {
    let (width, height) = text.split_once('x')?;
    Some((width.parse().ok()?, height.parse().ok()?))
}

/// Every workflow found on disk, keyed by the word the model picks.
#[derive(Debug, Clone)]
pub struct Registry {
    default_style: String,
    by_style: BTreeMap<String, Workflow>,
}

impl Registry {
    /// Read every `<dir>/<workflow>/manifest.toml` and its graph.
    pub fn load(dir: &Path, default_style: &str) -> Result<Self> {
        if !dir.is_dir() {
            bail!(
                "the draw workflow directory `{}` does not exist",
                dir.display()
            );
        }

        let mut by_style = BTreeMap::new();
        let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)
            .with_context(|| format!("reading the draw workflow directory `{}`", dir.display()))?
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|path| path.is_dir())
            .collect();
        entries.sort();

        for entry in entries {
            let manifest_path = entry.join("manifest.toml");
            if !manifest_path.is_file() {
                continue;
            }
            let workflow = load_workflow(&entry, &manifest_path)?;
            if let Some(previous) = by_style.insert(workflow.manifest.style.clone(), workflow) {
                bail!(
                    "`{}` and `{}` both use the style `{}`; styles must be unique",
                    previous.dir.display(),
                    entry.display(),
                    previous.manifest.style
                );
            }
        }

        if by_style.is_empty() {
            bail!("no workflow manifests under `{}`", dir.display());
        }
        if !default_style.is_empty() && !by_style.contains_key(default_style) {
            bail!(
                "the default style `{default_style}` is not one of: {}",
                by_style.keys().cloned().collect::<Vec<_>>().join(", ")
            );
        }

        Ok(Self {
            default_style: default_style.to_string(),
            by_style,
        })
    }

    pub fn default_style(&self) -> &str {
        &self.default_style
    }

    pub fn get(&self, style: &str) -> Option<&Workflow> {
        self.by_style.get(style)
    }

    /// Pick the workflow for a style, falling back to the default.
    pub fn resolve(&self, style: Option<&str>) -> Result<&Workflow, String> {
        let wanted = style.unwrap_or(&self.default_style);
        self.get(wanted).ok_or_else(|| {
            format!(
                "there is no style `{wanted}`; available styles: {}",
                self.styles().join(", ")
            )
        })
    }

    pub fn styles(&self) -> Vec<String> {
        self.by_style.keys().cloned().collect()
    }

    pub fn workflows(&self) -> impl Iterator<Item = &Workflow> {
        self.by_style.values()
    }

    /// The style of the first edit workflow: a caller that wants to edit an
    /// existing image does not have to name a style for that.
    pub fn edit_style(&self) -> Option<&str> {
        self.by_style
            .values()
            .find(|workflow| workflow.kind() == WorkflowKind::Edit)
            .map(Workflow::style)
    }

    /// The style list for a tool `system_description`: one line per style.
    pub fn describe(&self) -> String {
        describe_styles(self.by_style.values())
    }

    /// The style list for one kind of workflow: a drawing tool has no use for
    /// the styles that need a reference image, and the other way round.
    pub fn describe_kind(&self, kind: WorkflowKind) -> String {
        describe_styles(
            self.by_style
                .values()
                .filter(|workflow| workflow.kind() == kind),
        )
    }
}

fn describe_styles<'a>(workflows: impl Iterator<Item = &'a Workflow>) -> String {
    let mut lines = Vec::new();
    for workflow in workflows {
        let mut line = format!("- `{}`", workflow.manifest.style);
        if !workflow.manifest.when_to_use.is_empty() {
            line.push_str(&format!(": {}", workflow.manifest.when_to_use));
        }
        if workflow.kind() == WorkflowKind::Edit {
            line.push_str(" (takes a reference image)");
        }
        if !workflow.sizes().is_empty() {
            line.push_str(&format!("; sizes: {}", workflow.sizes().join(", ")));
        }
        lines.push(line);
    }
    if lines.is_empty() {
        return "no styles are configured".to_string();
    }
    format!("available styles:\n{}", lines.join("\n"))
}

fn load_workflow(dir: &Path, manifest_path: &Path) -> Result<Workflow> {
    let text = std::fs::read_to_string(manifest_path)
        .with_context(|| format!("reading `{}`", manifest_path.display()))?;
    let manifest: Manifest =
        toml::from_str(&text).with_context(|| format!("parsing `{}`", manifest_path.display()))?;

    let graph_path = dir.join(&manifest.graph.file);
    let graph_text = std::fs::read_to_string(&graph_path).with_context(|| {
        format!(
            "reading `{}` for style `{}`",
            graph_path.display(),
            manifest.style
        )
    })?;
    let graph: Value = serde_json::from_str(&graph_text).with_context(|| {
        format!(
            "parsing `{}` for style `{}`",
            graph_path.display(),
            manifest.style
        )
    })?;
    if !graph.is_object() {
        bail!(
            "`{}` must be an API-format graph (an object of nodes), not a UI workflow",
            graph_path.display()
        );
    }

    let workflow = Workflow {
        manifest,
        graph,
        dir: dir.to_path_buf(),
    };
    validate(&workflow)?;
    Ok(workflow)
}

fn validate(workflow: &Workflow) -> Result<()> {
    let style = &workflow.manifest.style;
    let where_ = workflow.dir.display();

    for (name, spec) in &workflow.manifest.params {
        let node = workflow
            .graph
            .get(&spec.node)
            .with_context(|| format!(
                "workflow `{style}` ({where_}): parameter `{name}` points at node `{}`, which the graph does not have",
                spec.node
            ))?;
        let inputs = node
            .get("inputs")
            .and_then(Value::as_object)
            .with_context(|| {
                format!(
                    "workflow `{style}` ({where_}): node `{}` has no `inputs` object",
                    spec.node
                )
            })?;
        if !inputs.contains_key(&spec.input) {
            bail!(
                "workflow `{style}` ({where_}): node `{}` has no input `{}` (parameter `{name}`)",
                spec.node,
                spec.input
            );
        }
        if let Some(height) = &spec.input_height
            && !inputs.contains_key(height)
        {
            bail!(
                "workflow `{style}` ({where_}): node `{}` has no input `{height}` (parameter `{name}`)",
                spec.node
            );
        }
        match spec.kind {
            ParamKind::Enum if spec.choices.is_empty() => {
                bail!("workflow `{style}` ({where_}): parameter `{name}` is an enum with no values",)
            }
            ParamKind::Image if spec.input_height.is_some() => bail!(
                "workflow `{style}` ({where_}): parameter `{name}` cannot be an image and have a second input",
            ),
            _ => {}
        }
    }

    if let Some(spec) = &workflow.manifest.outputs.images {
        let node = workflow.graph.get(&spec.node).with_context(|| {
            format!(
                "workflow `{style}` ({where_}): outputs point at node `{}`, which the graph does not have",
                spec.node
            )
        })?;
        if !node.is_object() {
            bail!(
                "workflow `{style}` ({where_}): output node `{}` is not an object",
                spec.node
            );
        }
    }

    let references: Vec<&String> = workflow
        .manifest
        .params
        .iter()
        .filter(|(_, spec)| spec.kind == ParamKind::Image)
        .map(|(name, _)| name)
        .collect();
    match (workflow.manifest.kind, references.len()) {
        (WorkflowKind::Edit, 1) => {}
        (WorkflowKind::Edit, 0) => bail!(
            "workflow `{style}` ({where_}) is an edit workflow but declares no image parameter"
        ),
        (WorkflowKind::Edit, _) => bail!(
            "workflow `{style}` ({where_}) declares {} image parameters; an edit workflow takes exactly one",
            references.len()
        ),
        (WorkflowKind::Image, 0) => {}
        (WorkflowKind::Image, _) => bail!(
            "workflow `{style}` ({where_}) declares an image parameter but its kind is `image`",
        ),
    }

    let load_images = workflow
        .graph
        .as_object()
        .map(|nodes| {
            nodes
                .values()
                .filter(|node| node.get("class_type").and_then(Value::as_str) == Some("LoadImage"))
                .count()
        })
        .unwrap_or(0);
    if workflow.kind() == WorkflowKind::Edit && load_images != 1 {
        bail!(
            "workflow `{style}` ({where_}) needs exactly one LoadImage node, found {load_images}"
        );
    }

    Ok(())
}

/// The set of styles and the words that describe them, for diagnostics.
pub fn style_summary(registry: &Registry) -> BTreeSet<String> {
    registry.styles().into_iter().collect()
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::*;

    const GRAPH: &str = r#"{
        "5": { "class_type": "EmptyLatentImage", "inputs": { "width": 1024, "height": 1024, "batch_size": 1 } },
        "6": { "class_type": "CLIPTextEncode", "inputs": { "text": "", "clip": ["4", 1] } },
        "9": { "class_type": "SaveImage", "inputs": { "images": ["8", 0] } }
    }"#;

    const MANIFEST: &str = r#"
id = "moss_image"
style = "moss"
when_to_use = "插画、封面"
kind = "image"
family = "moss"
timeout_s = 300

[graph]
file = "graph.api.json"

[params.prompt]
node = "6"
input = "text"
type = "string"
required = true
max_len = 20

[params.size]
node = "5"
input = "width"
input_height = "height"
type = "enum"
enum = ["1024x1024", "768x512"]
default = "1024x1024"

[outputs]
images = { node = "9", field = "images" }
"#;

    const EDIT_GRAPH: &str = r#"{
        "3": { "class_type": "LoadImage", "inputs": { "image": "" } },
        "4": { "class_type": "KSampler", "inputs": { "denoise": 0.6 } },
        "6": { "class_type": "CLIPTextEncode", "inputs": { "text": "" } },
        "7": { "class_type": "SaveImage", "inputs": { "images": ["8", 0] } }
    }"#;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("weftic-draw-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a scratch directory");
        dir
    }

    fn plant(root: &Path, id: &str, manifest: &str, graph: &str) {
        let dir = root.join(id);
        std::fs::create_dir_all(&dir).expect("a workflow directory");
        std::fs::write(dir.join("manifest.toml"), manifest).expect("a manifest");
        std::fs::write(dir.join("graph.api.json"), graph).expect("a graph");
    }

    fn load_one(name: &str) -> (PathBuf, Registry) {
        let root = scratch(name);
        plant(&root, "moss_image", MANIFEST, GRAPH);
        let registry = Registry::load(&root, "moss").expect("a loadable registry");
        (root, registry)
    }

    fn values(pairs: &[(&str, Value)]) -> BTreeMap<String, Value> {
        pairs
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect()
    }

    #[test]
    fn loads_a_manifest_and_its_graph() {
        let (root, registry) = load_one("loads");
        let workflow = registry.get("moss").expect("the moss style");

        assert_eq!(workflow.kind(), WorkflowKind::Image);
        assert_eq!(workflow.family(), "moss");
        assert_eq!(workflow.timeout_s(), Some(300));
        assert_eq!(workflow.output_node(), Some("9"));
        assert_eq!(workflow.sizes(), vec!["1024x1024", "768x512"]);
        assert_eq!(workflow.default_size(), Some("1024x1024"));
        assert_eq!(registry.default_style(), "moss");
        assert_eq!(
            registry.styles(),
            vec!["moss".to_string()],
            "the scratch registry at {}",
            root.display()
        );

        let described = registry.describe();
        assert!(described.starts_with("available styles:\n"));
        assert!(described.contains("`moss`: 插画、封面"));
        assert!(described.contains("sizes: 1024x1024, 768x512"));
    }

    #[test]
    fn building_patches_only_the_declared_inputs() {
        let (_root, registry) = load_one("builds");
        let workflow = registry.get("moss").expect("the moss style");

        let patch = workflow
            .build(&values(&[
                ("prompt", Value::from("a cat")),
                ("size", Value::from("768x512")),
                ("negative", Value::from("blurry")),
            ]))
            .expect("a valid set of arguments");

        assert_eq!(patch.graph["6"]["inputs"]["text"], Value::from("a cat"));
        assert_eq!(patch.graph["5"]["inputs"]["width"], Value::from(768));
        assert_eq!(patch.graph["5"]["inputs"]["height"], Value::from(512));
        assert_eq!(patch.graph["5"]["inputs"]["batch_size"], Value::from(1));
        assert_eq!(
            patch.graph["9"]["inputs"]["images"],
            serde_json::json!(["8", 0])
        );
        assert_eq!(patch.ignored, vec!["negative".to_string()]);
    }

    #[test]
    fn a_missing_required_parameter_is_named() {
        let (_root, registry) = load_one("requires");
        let workflow = registry.get("moss").expect("the moss style");

        let error = workflow
            .build(&values(&[("size", Value::from("768x512"))]))
            .expect_err("prompt is required");
        assert_eq!(error.to_string(), "`prompt` is required by this style");
    }

    #[test]
    fn an_unknown_choice_lists_the_choices() {
        let (_root, registry) = load_one("choices");
        let workflow = registry.get("moss").expect("the moss style");

        let error = workflow
            .build(&values(&[
                ("prompt", Value::from("a cat")),
                ("size", Value::from("999x999")),
            ]))
            .expect_err("999x999 is not offered");
        assert_eq!(
            error.to_string(),
            "`size` does not accept `999x999`; choose one of: 1024x1024, 768x512"
        );
    }

    #[test]
    fn a_too_long_prompt_is_refused_with_the_limit() {
        let (_root, registry) = load_one("too-long");
        let workflow = registry.get("moss").expect("the moss style");

        let long = "猫".repeat(21);
        let error = workflow
            .build(&values(&[("prompt", Value::from(long))]))
            .expect_err("21 characters is over the limit");
        assert_eq!(
            error.to_string(),
            "`prompt` is 21 characters; the limit is 20"
        );
    }

    #[test]
    fn a_manifest_pointing_at_a_missing_node_fails_to_load() {
        let root = scratch("missing-node");
        let manifest = MANIFEST.replace(
            "[params.prompt]\nnode = \"6\"",
            "[params.prompt]\nnode = \"99\"",
        );
        plant(&root, "moss_image", &manifest, GRAPH);

        let error = Registry::load(&root, "moss").expect_err("node 99 is not in the graph");
        let message = format!("{error:#}");
        assert_eq!(
            message,
            format!(
                "workflow `moss` ({}): parameter `prompt` points at node `99`, which the graph does not have",
                root.join("moss_image").display()
            )
        );
    }

    #[test]
    fn two_workflows_cannot_share_a_style() {
        let root = scratch("duplicate");
        plant(&root, "a", MANIFEST, GRAPH);
        plant(&root, "b", MANIFEST, GRAPH);

        let error = Registry::load(&root, "moss").expect_err("one style, one workflow");
        assert_eq!(
            format!("{error:#}"),
            format!(
                "`{}` and `{}` both use the style `moss`; styles must be unique",
                root.join("a").display(),
                root.join("b").display()
            )
        );
    }

    #[test]
    fn an_edit_workflow_needs_exactly_one_reference() {
        let root = scratch("edit-nothing");
        let manifest = MANIFEST.replace("kind = \"image\"", "kind = \"edit\"");
        plant(&root, "moss_image", &manifest, GRAPH);

        let error = Registry::load(&root, "moss").expect_err("edit needs a reference");
        assert_eq!(
            format!("{error:#}"),
            format!(
                "workflow `moss` ({}) is an edit workflow but declares no image parameter",
                root.join("moss_image").display()
            )
        );
    }

    #[test]
    fn an_edit_workflow_binds_the_reference_and_the_strength() {
        let root = scratch("edit");
        let manifest = r#"
id = "edit_reference"
style = "edit"
when_to_use = "改一张已有的图"
kind = "edit"

[graph]
file = "graph.api.json"

[params.prompt]
node = "6"
input = "text"
type = "string"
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
        plant(&root, "edit_reference", manifest, EDIT_GRAPH);
        let registry = Registry::load(&root, "edit").expect("a loadable registry");
        let workflow = registry.get("edit").expect("the edit style");

        let patch = workflow
            .build(&values(&[
                ("prompt", Value::from("make it snow")),
                ("reference", Value::from("ref.png")),
                ("strength", Value::from(0.65)),
            ]))
            .expect("a valid edit");
        assert_eq!(patch.graph["3"]["inputs"]["image"], Value::from("ref.png"));
        assert_eq!(patch.graph["4"]["inputs"]["denoise"], Value::from(0.65));
        assert!(patch.ignored.is_empty());

        let error = workflow
            .build(&values(&[
                ("prompt", Value::from("make it snow")),
                ("reference", Value::from("ref.png")),
                ("strength", Value::from(1.5)),
            ]))
            .expect_err("1.5 is out of range");
        assert_eq!(
            error.to_string(),
            "`strength` is 1.5; it must be between 0 and 1"
        );
    }

    #[test]
    fn the_default_style_must_exist() {
        let (root, _registry) = load_one("default-style");
        let error = Registry::load(&root, "nope").expect_err("nope is not a style");
        assert_eq!(
            format!("{error:#}"),
            "the default style `nope` is not one of: moss"
        );
    }

    /// The workflows this deployment actually ships live in `./draw`; a typo
    /// in either manifest should fail here instead of at boot. Cargo runs
    /// tests from the crate root, so the relative path is stable.
    #[test]
    fn the_shipped_workflows_load_and_bind() {
        let registry = Registry::load(Path::new("./draw"), "h3").expect("the shipped workflows");

        let image = registry.get("h3").expect("the h3 style");
        assert_eq!(image.kind(), WorkflowKind::Image);
        assert_eq!(image.output_node(), Some("9"));
        assert_eq!(image.sizes(), vec!["2048x2048", "2720x1536", "1536x2720"]);

        let patch = image
            .build(&values(&[
                ("prompt", Value::from("a cat")),
                ("size", Value::from("2720x1536")),
            ]))
            .expect("a valid image argument set");
        assert_eq!(
            patch.graph["23:24"]["inputs"]["value"],
            Value::from("a cat")
        );
        assert_eq!(patch.graph["23:5"]["inputs"]["width"], Value::from(2720));
        assert_eq!(patch.graph["23:5"]["inputs"]["height"], Value::from(1536));

        let edit = registry.get("h3-edit").expect("the h3-edit style");
        assert_eq!(edit.kind(), WorkflowKind::Edit);
        assert_eq!(edit.image_param(), Some("reference"));
        assert_eq!(edit.output_node(), Some("9"));

        let patch = edit
            .build(&values(&[
                ("prompt", Value::from("把背景换成海边")),
                ("reference", Value::from("upload.png")),
            ]))
            .expect("a valid edit argument set");
        assert_eq!(
            patch.graph["43"]["inputs"]["value"],
            Value::from("把背景换成海边")
        );
        assert_eq!(
            patch.graph["45"]["inputs"]["image"],
            Value::from("upload.png")
        );
        assert!(patch.ignored.is_empty(), "{:?}", patch.ignored);

        let registry = Registry::load(Path::new("./draw"), "moss").expect("moss is a style");

        let image = registry.get("moss").expect("the moss style");
        assert_eq!(image.kind(), WorkflowKind::Image);
        assert_eq!(image.output_node(), Some("9"));
        assert_eq!(
            image.sizes(),
            vec![
                "1024x1024",
                "1024x1280",
                "1280x1024",
                "1024x1536",
                "1536x1024",
                "1536x1536"
            ]
        );
        let patch = image
            .build(&values(&[
                ("prompt", Value::from("山野茶事")),
                ("size", Value::from("1024x1280")),
            ]))
            .expect("a valid image argument set");
        assert_eq!(patch.graph["4"]["inputs"]["text"], Value::from("山野茶事"));
        assert_eq!(patch.graph["6"]["inputs"]["width"], Value::from(1024));
        assert_eq!(patch.graph["6"]["inputs"]["height"], Value::from(1280));

        let edit = registry.get("moss-edit").expect("the moss-edit style");
        assert_eq!(edit.kind(), WorkflowKind::Edit);
        assert_eq!(edit.image_param(), Some("reference"));
        assert_eq!(edit.output_node(), Some("14"));
        let patch = edit
            .build(&values(&[
                (
                    "prompt",
                    Value::from("Change the background to a studio wall"),
                ),
                ("reference", Value::from("upload.png")),
            ]))
            .expect("a valid edit argument set");
        assert_eq!(
            patch.graph["9"]["inputs"]["prompt"],
            Value::from("Change the background to a studio wall")
        );
        assert_eq!(
            patch.graph["5"]["inputs"]["image"],
            Value::from("upload.png")
        );
        assert!(patch.ignored.is_empty(), "{:?}", patch.ignored);
    }

    #[test]
    fn a_missing_workflow_directory_is_an_error() {
        let root = scratch("missing-dir");
        let error = Registry::load(&root.join("nope"), "moss").expect_err("no directory");
        assert_eq!(
            format!("{error:#}"),
            format!(
                "the draw workflow directory `{}` does not exist",
                root.join("nope").display()
            )
        );
    }
}
