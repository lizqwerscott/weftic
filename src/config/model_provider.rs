use std::collections::{BTreeMap, HashMap};
use std::env;
use std::fmt;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::time::Duration;

use colored::Colorize;
use figment::{
    Figment,
    providers::{Format, Toml},
};
use reqwest::StatusCode;

use crate::llm::{Api, ChatOptions, ChatRequest, ReasoningEffort, Transport};
use serde::Deserialize;

use anyhow::{Context, Result};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Provider {
    Deepseek,
}

impl fmt::Display for Provider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Deepseek => write!(f, "Deepseek"),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct Model {
    pub name: String,
    model: String,
    temperature: Option<f64>,
    max_tokens: Option<u32>,
    reasoning_effort: Option<String>,
    /// Whether the model accepts image input. Absent falls back to the known
    /// native table, then the startup probe, then false (fail-closed).
    vision: Option<bool>,
    /// The model's context window in tokens. Required unless it is a known
    /// `native` model or the endpoint reports one — startup fails otherwise.
    #[serde(default)]
    context_window: Option<usize>,
}

/// Output tokens reserved when `max_tokens` is unset; clamped to `W / 4` so a
/// small window cannot be eaten by the output reservation.
const DEFAULT_OUTPUT_RESERVE: u32 = 32_768;

/// Facts about models behind a `native` adapter, matched by the provider-side
/// model id (exact, then prefix).
struct KnownModel {
    id: &'static str,
    context_window: usize,
    vision: bool,
}

const KNOWN_MODELS: &[KnownModel] = &[
    KnownModel {
        id: "deepseek-flash",
        context_window: 1_000_000,
        vision: true,
    },
    KnownModel {
        id: "deepseek-v4-pro",
        context_window: 1_000_000,
        vision: false,
    },
];

fn known_model(model_id: &str) -> Option<&'static KnownModel> {
    KNOWN_MODELS
        .iter()
        .find(|known| model_id == known.id || model_id.starts_with(known.id))
}

pub struct ResolvedModel {
    transport: Transport,
    model_id: String,
    options: ChatOptions,
    vision: bool,
    context_window: usize,
    output_reserve: u32,
}

pub type BoxedModelFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub use crate::llm::ChatEventStream;

pub trait ChatModel: Send + Sync {
    fn stream_chat<'a>(
        &'a self,
        request: ChatRequest,
    ) -> BoxedModelFuture<'a, crate::llm::Result<ChatEventStream<'a>>>;

    /// Whether this model accepts image input (§11.5). Fail-closed: default no.
    fn vision(&self) -> bool {
        false
    }

    /// The provider-side model id, recorded on each call's metrics.
    fn model_id(&self) -> &str;

    /// The model's context window in tokens; resolved at startup.
    fn context_window(&self) -> usize;

    /// Tokens reserved for the model's own output.
    fn output_reserve(&self) -> u32;

    /// Whether a tool result may carry pixels. The responses API takes them
    /// in `function_call_output`; chat completions can only carry text, so the
    /// engine detours them through a user message there.
    fn tool_images(&self) -> bool {
        false
    }

    /// The provider's file store, when it has one. A picture can then travel as
    /// an upload id instead of its bytes.
    fn files_client(&self) -> Option<crate::llm::files::FilesClient> {
        None
    }
}

impl ChatModel for ResolvedModel {
    fn vision(&self) -> bool {
        self.vision
    }

    fn model_id(&self) -> &str {
        &self.model_id
    }

    fn context_window(&self) -> usize {
        self.context_window
    }

    fn output_reserve(&self) -> u32 {
        self.output_reserve
    }

    fn tool_images(&self) -> bool {
        self.transport.api() == Api::Responses
    }

    fn files_client(&self) -> Option<crate::llm::files::FilesClient> {
        self.transport.files_client()
    }

    fn stream_chat<'a>(
        &'a self,
        request: ChatRequest,
    ) -> BoxedModelFuture<'a, crate::llm::Result<ChatEventStream<'a>>> {
        Box::pin(async move {
            let options = self
                .options
                .clone()
                .with_capture_tool_calls(true)
                .with_capture_usage(true)
                .with_capture_reasoning_content(true)
                .with_capture_content(true);

            let stream = self
                .transport
                .stream(self.model_id.as_str(), request, &options)
                .await?;

            Ok(stream)
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ProviderConfig {
    Native {
        name: String,
        provider: Provider,
        models: Vec<Model>,
    },
    Openai {
        name: String,
        base_url: String,
        api_key: Option<String>,
        /// Which OpenAI-shaped API to speak: `chat_completions` (default) or
        /// `responses`. The latter is what lets a tool result carry an image.
        #[serde(default)]
        api: Api,
        /// Optional probe URL for the startup health check; falls back to
        /// `{base_url}/models`. Point it at e.g. `/health` when the endpoint is
        /// not OpenAI-compatible, or at another host/port.
        #[serde(default)]
        health_url: Option<String>,
        models: Vec<Model>,
    },
}

fn inner(s: &str) -> Option<&str> {
    let rest = s.strip_prefix('<')?;
    rest.strip_suffix('>')
}

fn resolve_env(s: &str) -> Result<String> {
    if s.len() >= 2 && s.starts_with('<') && s.ends_with('>') {
        let env_name = inner(s).with_context(|| format!("not get {} inner", s))?;
        env::var(env_name).with_context(|| format!("Not find {} in ENV", env_name))
    } else {
        Ok(String::from(s))
    }
}

impl ProviderConfig {
    fn resolve_env(&mut self) -> Result<()> {
        match self {
            Self::Native { .. } => {}
            Self::Openai {
                base_url,
                api_key,
                health_url,
                ..
            } => {
                *base_url = resolve_env(base_url)?;

                *api_key = api_key.as_ref().map(|v| resolve_env(v)).transpose()?;

                *health_url = health_url.as_ref().map(|v| resolve_env(v)).transpose()?;
            }
        }
        Ok(())
    }

    fn find_model(&self, model_name: &str) -> Option<&Model> {
        let models = match self {
            Self::Native { models, .. } => models,
            Self::Openai { models, .. } => models,
        };

        models.iter().find(|model| model.name == model_name)
    }

    fn build_transport(&self) -> Result<Transport> {
        match self {
            Self::Native { provider, .. } => {
                let (base_url, api) = match provider {
                    Provider::Deepseek => ("https://api.deepseek.com", Api::Responses),
                };

                // A built-in provider keeps its key in the environment, the
                // same place the config's `<ENV_NAME>` placeholders read from.
                let api_key = env::var("DEEPSEEK_API_KEY").ok();

                Ok(Transport::new(base_url, api_key, api))
            }
            Self::Openai {
                base_url,
                api_key,
                api,
                ..
            } => Ok(Transport::new(
                endpoint_base_url(base_url),
                api_key.clone(),
                *api,
            )),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct ModelRoute {
    main: String,
}

/// How the startup probe went, so a missing fact can be explained.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum ProbeStatus {
    /// No probe was needed (a `native` adapter has no endpoint).
    #[default]
    NotAttempted,
    Succeeded,
    /// The endpoint stayed unreachable after the retries.
    Failed,
}

/// What the startup probe learned about the active provider's models.
#[derive(Debug, Default)]
pub struct ProbeReport {
    /// Provider-side model id → context window, when the endpoint reported one.
    contexts: HashMap<String, usize>,
    /// Provider-side model id → image-input support, when reported.
    visions: HashMap<String, bool>,
    status: ProbeStatus,
}

impl ProbeReport {
    fn context_window(&self, model_id: &str) -> Option<usize> {
        self.contexts.get(model_id).copied()
    }

    fn vision(&self, model_id: &str) -> Option<bool> {
        self.visions.get(model_id).copied()
    }
}

#[derive(Debug, Deserialize)]
pub struct ModelRegister {
    pub providers: BTreeMap<String, ProviderConfig>,
    route: ModelRoute,
}

impl ModelRegister {
    pub fn resolve(&self, probe: &ProbeReport) -> Result<ResolvedModel> {
        self.resolve_route(
            &self.route.main,
            "route.main",
            &format!("route.main `{}`", self.route.main),
            probe,
        )
    }

    /// Resolves a `provider/model` pair that is not the main route: the sticker
    /// tagger may name a cheaper model than the one that answers turns.
    pub fn resolve_spec(&self, spec: &str, probe: &ProbeReport) -> Result<ResolvedModel> {
        let named = format!("`{spec}`");
        self.resolve_route(spec, &named, &named, probe)
    }

    /// The one resolver both entry points share. `in_where` and `named` only
    /// shape the error messages, so a bad route says which setting named it.
    fn resolve_route(
        &self,
        spec: &str,
        in_where: &str,
        named: &str,
        probe: &ProbeReport,
    ) -> Result<ResolvedModel> {
        let (provider_name, model_name) = spec
            .split_once('/')
            .with_context(|| format!("malformed {named} (expected `provider/model`)"))?;

        let provider = self
            .providers
            .get(provider_name)
            .with_context(|| format!("unknown provider `{provider_name}` in {in_where}"))?;

        let model = provider.find_model(model_name).with_context(|| {
            format!("unknown model `{model_name}` in provider `{provider_name}`")
        })?;

        // The known table describes built-in adapters; a custom endpoint may
        // serve a different model under the same id.
        let known = if matches!(provider, ProviderConfig::Native { .. }) {
            known_model(&model.model)
        } else {
            None
        };

        // The context window is required: explicit config, then the known
        // `native` table, then whatever the endpoint reported. No window means
        // a misconfigured route, not a degraded mode.
        let missing_reason = if matches!(provider, ProviderConfig::Native { .. }) {
            format!(
                "`{provider_name}` is a native adapter and `{}` is not in the known table",
                model.model
            )
        } else if probe.status == ProbeStatus::Failed {
            format!("the `{provider_name}` endpoint could not be probed")
        } else {
            format!("the `{provider_name}` endpoint does not report one")
        };

        let context_window = model
            .context_window
            .or_else(|| known.map(|known| known.context_window))
            .or_else(|| probe.context_window(&model.model))
            .with_context(|| {
                format!(
                    "model `{}` has no context window: set `context_window` in models.toml \
                     ({missing_reason})",
                    model.model
                )
            })?;

        let vision = model
            .vision
            .or_else(|| known.map(|known| known.vision))
            .or_else(|| probe.vision(&model.model))
            .unwrap_or(false);

        let output_reserve = match model.max_tokens {
            Some(max_tokens) => max_tokens,
            None => {
                DEFAULT_OUTPUT_RESERVE.min(u32::try_from(context_window / 4).unwrap_or(u32::MAX))
            }
        };

        if output_reserve as usize >= context_window {
            tracing::warn!(
                "model `{}`: max_tokens ({output_reserve}) is not below the context window \
                 ({context_window}); no room is left for input",
                model.model
            );
        }

        let transport = provider.build_transport()?;

        let mut options = ChatOptions::default();

        if let Some(temperature) = model.temperature {
            options = options.with_temperature(temperature);
        }

        // Always cap the response so the budget's output reserve matches the
        // request instead of being a guess.
        options = options.with_max_tokens(output_reserve);

        if let Some(effort) = model.reasoning_effort.as_deref() {
            let effort = ReasoningEffort::from_keyword(effort)
                .with_context(|| format!("unknown reasoning_effort `{effort}`"))?;
            options = options.with_reasoning_effort(effort);
        }

        Ok(ResolvedModel {
            transport,
            model_id: model.model.clone(),
            options,
            vision,
            context_window,
            output_reserve,
        })
    }

    pub fn print_info(&self, probe: &ProbeReport) {
        let parts: Vec<&str> = self.route.main.split('/').collect();
        let activate_provider = parts.first().copied();
        let activate_model = parts.get(1).copied();

        println!();
        println!("{}", "Providers".bright_white().bold());

        // Native providers first, then custom endpoints; `BTreeMap` keeps each
        // group in key order.
        for (key, provider) in self
            .providers
            .iter()
            .filter(|(_, provider)| matches!(provider, ProviderConfig::Native { .. }))
        {
            print_provider(key, provider, activate_provider, activate_model, probe);
        }
        for (key, provider) in self
            .providers
            .iter()
            .filter(|(_, provider)| !matches!(provider, ProviderConfig::Native { .. }))
        {
            print_provider(key, provider, activate_provider, activate_model, probe);
        }

        println!();
    }

    /// The provider the active route points at, if it exists.
    fn active_provider(&self) -> Option<&ProviderConfig> {
        let (provider_name, _) = self.route.main.split_once('/')?;
        self.providers.get(provider_name)
    }

    /// The provider-side model id the active route resolves to, if any.
    fn active_model_id(&self) -> Option<&str> {
        let (provider_name, model_name) = self.route.main.split_once('/')?;
        let model = self.providers.get(provider_name)?.find_model(model_name)?;
        Some(model.model.as_str())
    }

    /// Probe the active provider's `GET /models` endpoint at startup.
    ///
    /// Providers built on a built-in adapter (`Native`) expose no custom
    /// endpoint, so there is nothing to probe. A definitive rejection (bad auth,
    /// bad request, unknown endpoint) aborts startup; transient failures
    /// (connection, timeout, 429, 5xx) are retried and, if they persist, only
    /// warn — the endpoint may recover once the gateway is running.
    pub async fn probe(&self) -> Result<ProbeReport> {
        let Some(ProviderConfig::Openai {
            base_url,
            api_key,
            health_url,
            ..
        }) = self.active_provider()
        else {
            return Ok(ProbeReport::default());
        };

        let url = health_endpoint(base_url, health_url.as_deref());
        let http = reqwest::Client::new();
        let mut attempt = 1;

        loop {
            match probe_models(&http, &url, api_key.as_deref()).await {
                Ok(body) => {
                    tracing::info!("model probe passed ({url})");
                    let parsed = parse_models(&body);
                    report_models(&parsed.ids, self.active_model_id());
                    return Ok(ProbeReport {
                        contexts: parsed.contexts,
                        visions: parsed.visions,
                        status: ProbeStatus::Succeeded,
                    });
                }
                Err(ProbeFailure::Definitive(error)) => return Err(error),
                Err(ProbeFailure::Transient(error)) => {
                    if attempt >= HEALTH_ATTEMPTS {
                        tracing::warn!(
                            "model probe still failing after {HEALTH_ATTEMPTS} attempts: {error:#}"
                        );
                        return Ok(ProbeReport {
                            status: ProbeStatus::Failed,
                            ..Default::default()
                        });
                    }
                    attempt += 1;
                    tokio::time::sleep(HEALTH_BACKOFF).await;
                }
            }
        }
    }
}

fn print_provider(
    key: &str,
    config: &ProviderConfig,
    activate_provider: Option<&str>,
    activate_model: Option<&str>,
    probe: &ProbeReport,
) {
    let active = activate_provider.is_some_and(|name| key == name);

    let bullet = if active {
        "▸".green().bold().to_string()
    } else {
        "•".bright_black().to_string()
    };

    match config {
        ProviderConfig::Native {
            name,
            provider,
            models,
        } => {
            println!(
                "  {} {}({}) from {} native",
                bullet,
                name.bright_white().bold(),
                key,
                provider.to_string().bright_white()
            );

            print_models(models, activate_model, probe, true);
        }
        ProviderConfig::Openai {
            name,
            base_url,
            models,
            ..
        } => {
            println!(
                "  {} {}({})",
                bullet,
                name.bright_white().bold(),
                key.bright_white()
            );

            println!("    {}: {}", "Base url".bright_black(), base_url.cyan());

            print_models(models, activate_model, probe, false);
        }
    }
}

fn print_models(models: &[Model], active: Option<&str>, probe: &ProbeReport, native: bool) {
    if models.is_empty() {
        println!(
            "    {}: {}",
            "models".bright_black(),
            "(none)".bright_black()
        );
        return;
    }

    println!("    {}:", "models".bright_black());

    let facts: Vec<ModelFacts> = models
        .iter()
        .map(|model| model_facts(model, probe, native))
        .collect();
    let name_width = models
        .iter()
        .map(|model| model.name.chars().count())
        .max()
        .unwrap_or(0);
    let context_width = facts
        .iter()
        .map(|facts| facts.context.chars().count())
        .max()
        .unwrap_or(0);
    let output_width = facts
        .iter()
        .map(|facts| facts.output.chars().count())
        .max()
        .unwrap_or(0);

    println!(
        "        {}",
        format!(
            "{:<name_width$}  {:<context_width$}  {:<output_width$}  caps",
            "name", "ctx", "out",
        )
        .bright_black()
    );

    for (model, facts) in models.iter().zip(facts.iter()) {
        let padded = format!("{:<name_width$}", model.name);
        let label = if active.is_some_and(|name| name == model.name.as_str()) {
            padded.green().to_string()
        } else {
            padded.yellow().to_string()
        };

        println!(
            "      • {}  {}  {}  {}",
            label,
            format!("{:<context_width$}", facts.context).bright_black(),
            format!("{:<output_width$}", facts.output).bright_black(),
            facts.caps.join(", ").bright_black(),
        );
    }
}

struct ModelFacts {
    context: String,
    output: String,
    caps: Vec<String>,
}

fn model_facts(model: &Model, probe: &ProbeReport, native: bool) -> ModelFacts {
    let known = if native {
        known_model(&model.model)
    } else {
        None
    };

    let (context_window, context_source) = if let Some(window) = model.context_window {
        (Some(window), "config")
    } else if let Some(known) = known {
        (Some(known.context_window), "known")
    } else if let Some(window) = probe.context_window(&model.model) {
        (Some(window), "probe")
    } else {
        (None, "")
    };

    let output = match model.max_tokens {
        Some(max_tokens) => max_tokens.to_string(),
        None => match context_window {
            Some(window) => {
                let fallback =
                    DEFAULT_OUTPUT_RESERVE.min(u32::try_from(window / 4).unwrap_or(u32::MAX));
                format!("{fallback} (auto)")
            }
            None => "?".to_string(),
        },
    };

    let context = match context_window {
        Some(window) => format!("{window} ({context_source})"),
        None => "?".to_string(),
    };

    let (vision, vision_source) = if let Some(vision) = model.vision {
        (vision, "config")
    } else if let Some(known) = known {
        (known.vision, "known")
    } else if let Some(vision) = probe.vision(&model.model) {
        (vision, "probe")
    } else {
        (false, "")
    };

    let mut caps = Vec::new();
    if vision {
        caps.push(format!("vision ({vision_source})"));
    }
    if model.name != model.model {
        caps.push(format!("model={}", model.model));
    }

    ModelFacts {
        context,
        output,
        caps,
    }
}

const HEALTH_ATTEMPTS: u32 = 3;
const HEALTH_BACKOFF: Duration = Duration::from_millis(750);
const HEALTH_TIMEOUT: Duration = Duration::from_secs(10);

/// A failed health probe, split by whether retrying could help.
enum ProbeFailure {
    /// The endpoint answered and refused us; retrying will not help.
    Definitive(anyhow::Error),
    /// The endpoint was unreachable or overloaded; worth retrying.
    Transient(anyhow::Error),
}

fn models_url(base_url: &str) -> String {
    format!("{}/models", base_url.trim_end_matches('/'))
}

/// The base URL handed to the OpenAI client.
///
/// The client builds each request URL by appending the path to the base, so a
/// trailing slash would produce `http://host/v1//responses`. Strip it.
fn endpoint_base_url(base_url: &str) -> String {
    base_url.trim_end_matches('/').to_string()
}

/// Where the startup probe points: an explicit `health_url` when configured,
/// otherwise the OpenAI-style `{base_url}/models`.
fn health_endpoint(base_url: &str, health_url: Option<&str>) -> String {
    match health_url {
        Some(url) => url.to_string(),
        None => models_url(base_url),
    }
}

async fn probe_models(
    http: &reqwest::Client,
    url: &str,
    api_key: Option<&str>,
) -> std::result::Result<String, ProbeFailure> {
    let mut request = http.get(url).timeout(HEALTH_TIMEOUT);
    if let Some(key) = api_key {
        request = request.bearer_auth(key);
    }

    let response = request.send().await.map_err(|error| {
        ProbeFailure::Transient(anyhow::anyhow!("calling {url}: {}", error.without_url()))
    })?;

    let status = response.status();
    let body = response.text().await.unwrap_or_default();

    if status.is_success() {
        return Ok(body);
    }

    let error = anyhow::anyhow!("{url} returned {status}: {body}");

    if retryable(status) {
        Err(ProbeFailure::Transient(error))
    } else {
        Err(ProbeFailure::Definitive(error))
    }
}

/// Rate limits and server errors are worth retrying; other 4xx are not.
fn retryable(status: StatusCode) -> bool {
    status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error()
}

#[derive(Default)]
struct ModelProbe {
    ids: Vec<String>,
    contexts: HashMap<String, usize>,
    visions: HashMap<String, bool>,
}

/// Parse an OpenAI-style `{ "data": [ { "id": …, … } ] }` body once: the model
/// ids, plus any context window and image-input fact the endpoint reports.
/// Field names differ between servers; anything unrecognized is simply absent.
fn parse_models(body: &str) -> ModelProbe {
    let mut probe = ModelProbe::default();

    let Some(models) = serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|value| value.get("data")?.as_array().cloned())
    else {
        return probe;
    };

    for model in models {
        let Some(id) = model.get("id").and_then(|id| id.as_str()) else {
            continue;
        };

        probe.ids.push(id.to_string());

        let window = ["context_length", "max_model_len", "context_window"]
            .iter()
            .find_map(|field| model.get(*field).and_then(|value| value.as_u64()));
        if let Some(window) = window {
            probe.contexts.insert(id.to_string(), window as usize);
        }

        let vision = model
            .get("modalities")
            .and_then(|modalities| modalities.get("vision"))
            .and_then(|value| value.as_bool())
            .or_else(|| {
                model
                    .get("architecture")
                    .and_then(|architecture| architecture.get("input_modalities"))
                    .and_then(|value| value.as_array())
                    .map(|modalities| modalities.iter().any(|kind| kind.as_str() == Some("image")))
            });
        if let Some(vision) = vision {
            probe.visions.insert(id.to_string(), vision);
        }
    }

    probe
}

/// Log the provider's model list (truncated) and warn when the active model is
/// not among them.
fn report_models(ids: &[String], active: Option<&str>) {
    if ids.is_empty() {
        return;
    }

    const MAX_SHOWN: usize = 20;
    let shown = ids
        .iter()
        .take(MAX_SHOWN)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    let more = ids.len().saturating_sub(MAX_SHOWN);

    if more == 0 {
        tracing::info!("provider exposes {} model(s): {}", ids.len(), shown);
    } else {
        tracing::info!(
            "provider exposes {} model(s): {}, … (+{more})",
            ids.len(),
            shown
        );
    }

    if let Some(active) = active
        && !ids.iter().any(|id| id == active)
    {
        tracing::warn!("the active model `{active}` is not in the provider's model list");
    }
}

pub fn load_model_config(config_path: impl AsRef<Path>) -> Result<ModelRegister> {
    let figment = Figment::new().merge(Toml::file(config_path));
    let mut config: ModelRegister = figment.extract()?;

    for (key, p) in config.providers.iter_mut() {
        p.resolve_env()
            .with_context(|| format!("provider `{}`", key))?;
    }

    Ok(config)
}

#[cfg(test)]
pub mod testing {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    use crate::llm::{
        ChatStreamEvent, MessageContent, StopReason, StreamChunk, StreamEnd, ToolCall, Usage,
    };

    use super::*;

    /// A context window wide enough for tests that do not exercise the budget.
    pub const TEST_CONTEXT_WINDOW: usize = 32768;

    /// One scripted reply: a whole stream, a failure before it opens, or a
    /// stream that dies after emitting some events.
    pub enum ScriptedReply {
        Events(Vec<ChatStreamEvent>),
        /// The request fails before a stream opens.
        Fail(crate::llm::Error),
        /// The stream emits these events, then fails.
        Break(Vec<ChatStreamEvent>, crate::llm::Error),
    }

    #[derive(Default)]
    pub struct ScriptedModel {
        replies: Mutex<VecDeque<ScriptedReply>>,
        requests: Mutex<Vec<ChatRequest>>,
        vision: bool,
        context_window: usize,
    }

    impl ScriptedModel {
        pub fn new(replies: Vec<Vec<ChatStreamEvent>>) -> Arc<Self> {
            Self::scripted(replies.into_iter().map(ScriptedReply::Events).collect())
        }

        /// A model scripted with explicit failures between replies.
        pub fn scripted(replies: Vec<ScriptedReply>) -> Arc<Self> {
            Self::build(replies, false, TEST_CONTEXT_WINDOW)
        }

        /// A model that reports the given image-input capability (§11.5).
        pub fn with_vision(replies: Vec<Vec<ChatStreamEvent>>, vision: bool) -> Arc<Self> {
            Self::build(
                replies.into_iter().map(ScriptedReply::Events).collect(),
                vision,
                TEST_CONTEXT_WINDOW,
            )
        }

        pub fn with_context_window(
            replies: Vec<Vec<ChatStreamEvent>>,
            context_window: usize,
        ) -> Arc<Self> {
            Self::build(
                replies.into_iter().map(ScriptedReply::Events).collect(),
                false,
                context_window,
            )
        }

        fn build(replies: Vec<ScriptedReply>, vision: bool, context_window: usize) -> Arc<Self> {
            Arc::new(Self {
                replies: Mutex::new(replies.into()),
                requests: Mutex::new(Vec::new()),
                vision,
                context_window,
            })
        }

        pub fn text_reply(text: &str) -> Arc<Self> {
            Self::new(vec![text_events(text)])
        }

        pub fn requests(&self) -> Vec<ChatRequest> {
            self.requests.lock().unwrap().clone()
        }
    }

    pub fn text_events(text: &str) -> Vec<ChatStreamEvent> {
        vec![
            ChatStreamEvent::Chunk(StreamChunk {
                content: text.to_string(),
            }),
            ChatStreamEvent::End(text_end(text)),
        ]
    }

    pub fn text_end(text: &str) -> StreamEnd {
        StreamEnd {
            captured_usage: Some(Usage {
                prompt_tokens: Some(1),
                completion_tokens: Some(1),
                total_tokens: Some(2),
                ..Default::default()
            }),
            captured_stop_reason: Some(StopReason::Completed("stop".to_string())),
            captured_content: Some(MessageContent::from_text(text)),
            captured_reasoning_content: None,
            captured_response_id: None,
            tool_calls: Vec::new(),
            thought_signatures: Vec::new(),
        }
    }

    pub fn tool_call_events(
        call_id: &str,
        name: &str,
        arguments: serde_json::Value,
    ) -> Vec<ChatStreamEvent> {
        vec![ChatStreamEvent::End(StreamEnd {
            captured_usage: Some(Usage {
                prompt_tokens: Some(1),
                completion_tokens: Some(1),
                total_tokens: Some(2),
                ..Default::default()
            }),
            captured_stop_reason: Some(StopReason::ToolCall("tool_use".to_string())),
            captured_content: None,
            captured_reasoning_content: None,
            captured_response_id: None,
            tool_calls: vec![ToolCall {
                call_id: call_id.to_string(),
                fn_name: name.to_string(),
                fn_arguments: arguments,
                thought_signatures: None,
            }],
            thought_signatures: Vec::new(),
        })]
    }

    impl ChatModel for ScriptedModel {
        fn vision(&self) -> bool {
            self.vision
        }

        fn model_id(&self) -> &str {
            "scripted"
        }

        fn context_window(&self) -> usize {
            self.context_window
        }

        fn output_reserve(&self) -> u32 {
            1024
        }

        fn stream_chat<'a>(
            &'a self,
            request: ChatRequest,
        ) -> BoxedModelFuture<'a, crate::llm::Result<ChatEventStream<'a>>> {
            Box::pin(async move {
                self.requests.lock().unwrap().push(request);

                let reply = self
                    .replies
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or(ScriptedReply::Events(Vec::new()));

                let events: Vec<crate::llm::Result<ChatStreamEvent>> = match reply {
                    ScriptedReply::Events(events) => events.into_iter().map(Ok).collect(),
                    ScriptedReply::Fail(error) => return Err(error),
                    ScriptedReply::Break(events, error) => {
                        let mut events: Vec<_> = events.into_iter().map(Ok).collect();
                        events.push(Err(error));
                        events
                    }
                };

                let stream: ChatEventStream<'a> = Box::pin(futures::stream::iter(events));

                Ok(stream)
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vision_is_optional_and_read_from_config() {
        let plain: Model =
            serde_json::from_value(serde_json::json!({"name": "m", "model": "x"})).unwrap();
        assert_eq!(plain.vision, None);

        let off: Model =
            serde_json::from_value(serde_json::json!({"name": "m", "model": "x", "vision": false}))
                .unwrap();
        assert_eq!(off.vision, Some(false));

        let on: Model =
            serde_json::from_value(serde_json::json!({"name": "m", "model": "x", "vision": true}))
                .unwrap();
        assert_eq!(on.vision, Some(true));
    }

    #[test]
    fn models_url_appends_the_models_path_once() {
        assert_eq!(models_url("http://host/v1"), "http://host/v1/models");
        assert_eq!(models_url("http://host/v1/"), "http://host/v1/models");
    }

    #[test]
    fn endpoint_base_url_has_no_trailing_slash() {
        assert_eq!(
            endpoint_base_url("http://127.0.0.1:18200/v1"),
            "http://127.0.0.1:18200/v1"
        );
        assert_eq!(
            endpoint_base_url("http://127.0.0.1:18200/v1/"),
            "http://127.0.0.1:18200/v1"
        );
    }

    #[test]
    fn health_endpoint_prefers_an_explicit_url() {
        assert_eq!(
            health_endpoint("http://host/v1", Some("http://host/health")),
            "http://host/health"
        );
        assert_eq!(
            health_endpoint("http://host/v1", None),
            "http://host/v1/models"
        );
    }

    #[test]
    fn parse_models_reads_ids_contexts_and_visions() {
        let body = r#"{"data":[
            {"id":"a","context_length":32000,"modalities":{"vision":true}},
            {"id":"b","max_model_len":8192,"architecture":{"input_modalities":["text","image"]}},
            {"id":"c","context_window":1024,"architecture":{"input_modalities":["text"]}},
            {"id":"d"}
        ]}"#;
        let parsed = parse_models(body);

        assert_eq!(parsed.ids, vec!["a", "b", "c", "d"]);
        assert_eq!(parsed.contexts.get("a"), Some(&32000));
        assert_eq!(parsed.contexts.get("b"), Some(&8192));
        assert_eq!(parsed.contexts.get("c"), Some(&1024));
        assert_eq!(parsed.contexts.get("d"), None);
        assert_eq!(parsed.visions.get("a"), Some(&true));
        assert_eq!(parsed.visions.get("b"), Some(&true));
        assert_eq!(parsed.visions.get("c"), Some(&false));
        assert_eq!(parsed.visions.get("d"), None);
    }

    #[test]
    fn parse_models_is_empty_for_an_unexpected_body() {
        assert!(parse_models("not json").ids.is_empty());
        assert!(parse_models(r#"{"data":[]}"#).ids.is_empty());
    }

    #[test]
    fn active_model_id_reads_the_resolved_model() {
        let register = ModelRegister {
            providers: BTreeMap::from([(
                "local".to_string(),
                ProviderConfig::Openai {
                    name: "Local".to_string(),
                    base_url: "http://host/v1".to_string(),
                    api_key: None,
                    health_url: None,
                    api: Api::ChatCompletions,
                    models: vec![Model {
                        name: "bonsai".to_string(),
                        model: "Bonsai-27B-PQ2_0".to_string(),
                        temperature: None,
                        max_tokens: None,
                        reasoning_effort: None,
                        vision: None,
                        context_window: None,
                    }],
                },
            )]),
            route: ModelRoute {
                main: "local/bonsai".to_string(),
            },
        };

        assert_eq!(register.active_model_id(), Some("Bonsai-27B-PQ2_0"));
    }

    #[test]
    fn rate_limits_and_server_errors_are_retryable() {
        assert!(retryable(StatusCode::TOO_MANY_REQUESTS));
        assert!(retryable(StatusCode::BAD_GATEWAY));
        assert!(retryable(StatusCode::SERVICE_UNAVAILABLE));
        assert!(!retryable(StatusCode::UNAUTHORIZED));
        assert!(!retryable(StatusCode::FORBIDDEN));
        assert!(!retryable(StatusCode::NOT_FOUND));
        assert!(!retryable(StatusCode::BAD_REQUEST));
    }

    #[tokio::test]
    async fn a_native_provider_has_nothing_to_probe() {
        let register = ModelRegister {
            providers: BTreeMap::from([(
                "deepseek".to_string(),
                ProviderConfig::Native {
                    name: "Deepseek".to_string(),
                    provider: Provider::Deepseek,
                    models: vec![],
                },
            )]),
            route: ModelRoute {
                main: "deepseek/deepseek-flash".to_string(),
            },
        };

        let report = register.probe().await.unwrap();
        assert_eq!(report.context_window("deepseek-flash"), None);
    }

    fn register(provider: ProviderConfig, route: &str) -> ModelRegister {
        ModelRegister {
            providers: BTreeMap::from([("p".to_string(), provider)]),
            route: ModelRoute {
                main: route.to_string(),
            },
        }
    }

    fn openai_model(context_window: Option<usize>, max_tokens: Option<u32>) -> ProviderConfig {
        ProviderConfig::Openai {
            name: "P".to_string(),
            base_url: "http://host/v1".to_string(),
            api_key: None,
            health_url: None,
            api: Api::ChatCompletions,
            models: vec![Model {
                name: "m".to_string(),
                model: "custom-1".to_string(),
                temperature: None,
                max_tokens,
                reasoning_effort: None,
                vision: None,
                context_window,
            }],
        }
    }

    #[test]
    fn context_window_defaults_to_none_from_config() {
        let plain: Model =
            serde_json::from_value(serde_json::json!({"name": "m", "model": "x"})).unwrap();
        assert_eq!(plain.context_window, None);

        let sized: Model = serde_json::from_value(
            serde_json::json!({"name": "m", "model": "x", "context_window": 128000}),
        )
        .unwrap();
        assert_eq!(sized.context_window, Some(128000));
    }

    #[test]
    fn the_known_table_matches_exact_or_prefix() {
        assert_eq!(
            known_model("deepseek-flash").map(|known| known.context_window),
            Some(1_000_000)
        );
        assert!(known_model("deepseek-flash-1017").is_some());
        assert!(known_model("deepseek-v4-pro").is_some());
        assert!(known_model("unknown-model").is_none());
    }

    #[test]
    fn resolve_takes_the_explicit_context_window() {
        let register = register(openai_model(Some(128_000), None), "p/m");
        let resolved = register.resolve(&ProbeReport::default()).unwrap();

        assert_eq!(resolved.context_window(), 128_000);
        // No `max_tokens`: the fallback is clamped to W / 4.
        assert_eq!(resolved.output_reserve(), 32_000);
    }

    #[test]
    fn a_small_window_clamps_the_default_output_reserve() {
        let register = register(openai_model(Some(16_000), None), "p/m");

        assert_eq!(
            register
                .resolve(&ProbeReport::default())
                .unwrap()
                .output_reserve(),
            4_000
        );
    }

    #[test]
    fn an_explicit_max_tokens_wins_over_the_default() {
        let register = register(openai_model(Some(128_000), Some(8_000)), "p/m");

        assert_eq!(
            register
                .resolve(&ProbeReport::default())
                .unwrap()
                .output_reserve(),
            8_000
        );
    }

    #[test]
    fn resolve_falls_back_to_the_probed_context_window() {
        let register = register(openai_model(None, None), "p/m");
        let mut probe = ProbeReport::default();
        probe.contexts.insert("custom-1".to_string(), 4096);

        assert_eq!(register.resolve(&probe).unwrap().context_window(), 4096);
    }

    fn model(
        id: &str,
        context_window: Option<usize>,
        max_tokens: Option<u32>,
        vision: Option<bool>,
    ) -> Model {
        Model {
            name: id.to_string(),
            model: id.to_string(),
            temperature: None,
            max_tokens,
            reasoning_effort: None,
            vision,
            context_window,
        }
    }

    #[test]
    fn model_facts_name_their_sources() {
        let mut probe = ProbeReport::default();
        probe.contexts.insert("probed".to_string(), 512);
        probe.visions.insert("probed".to_string(), true);

        let configured = model_facts(&model("a", Some(1000), Some(8000), None), &probe, false);
        assert_eq!(configured.context, "1000 (config)");
        assert_eq!(configured.output, "8000");
        assert!(configured.caps.is_empty());

        // The known table supplies both the window and vision for native models.
        let known = model_facts(&model("deepseek-flash", None, None, None), &probe, true);
        assert_eq!(known.context, "1000000 (known)");
        assert_eq!(known.output, "32768 (auto)");
        assert_eq!(known.caps, vec!["vision (known)".to_string()]);

        let probed = model_facts(&model("probed", None, None, None), &probe, false);
        assert_eq!(probed.context, "512 (probe)");
        assert_eq!(probed.output, "128 (auto)");
        assert_eq!(probed.caps, vec!["vision (probe)".to_string()]);

        let unknown = model_facts(&model("nothing", None, None, None), &probe, false);
        assert_eq!(unknown.context, "?");
        assert_eq!(unknown.output, "?");
        assert!(unknown.caps.is_empty());

        // An explicit `vision = false` overrides the known table.
        let overridden = model_facts(
            &model("deepseek-flash", None, None, Some(false)),
            &probe,
            true,
        );
        assert!(overridden.caps.is_empty());
    }

    #[test]
    fn model_facts_ignore_the_known_table_for_custom_providers() {
        let facts = model_facts(
            &model("deepseek-flash", None, None, None),
            &ProbeReport::default(),
            false,
        );

        assert_eq!(facts.context, "?");
        assert!(facts.caps.is_empty());
    }

    #[test]
    fn the_known_table_does_not_apply_to_openai_providers() {
        let provider = ProviderConfig::Openai {
            name: "P".to_string(),
            base_url: "http://host/v1".to_string(),
            api_key: None,
            health_url: None,
            api: Api::ChatCompletions,
            models: vec![model("deepseek-flash", None, None, None)],
        };

        assert!(
            register(provider, "p/deepseek-flash")
                .resolve(&ProbeReport::default())
                .is_err()
        );
    }

    #[test]
    fn resolve_falls_back_to_the_probed_vision() {
        let register = register(openai_model(Some(128_000), None), "p/m");
        let mut probe = ProbeReport::default();
        probe.visions.insert("custom-1".to_string(), true);

        assert!(register.resolve(&probe).unwrap().vision());
    }

    fn native_model(id: &str, vision: Option<bool>) -> ProviderConfig {
        ProviderConfig::Native {
            name: "Deepseek".to_string(),
            provider: Provider::Deepseek,
            models: vec![model(id, None, None, vision)],
        }
    }

    #[test]
    fn resolve_takes_vision_from_the_known_table() {
        let resolved = register(native_model("deepseek-flash", None), "p/deepseek-flash")
            .resolve(&ProbeReport::default())
            .unwrap();

        assert_eq!(resolved.context_window(), 1_000_000);
        assert!(resolved.vision());
    }

    #[test]
    fn an_explicit_vision_overrides_the_known_table() {
        let resolved = register(
            native_model("deepseek-flash", Some(false)),
            "p/deepseek-flash",
        )
        .resolve(&ProbeReport::default())
        .unwrap();

        assert!(!resolved.vision());
    }

    #[test]
    fn resolve_rejects_a_model_without_a_context_window() {
        let register = register(openai_model(None, None), "p/m");
        let error = match register.resolve(&ProbeReport::default()) {
            Ok(_) => panic!("expected a missing context window to be rejected"),
            Err(error) => error.to_string(),
        };

        assert_eq!(
            error,
            "model `custom-1` has no context window: set `context_window` in models.toml \
             (the `p` endpoint does not report one)"
        );
    }

    #[test]
    fn resolve_spec_names_the_setting_that_pointed_at_a_bad_route() {
        let register = register(openai_model(Some(128_000), None), "p/m");

        let error = match register.resolve_spec("nope", &ProbeReport::default()) {
            Ok(_) => panic!("expected a malformed route to be rejected"),
            Err(error) => error.to_string(),
        };
        assert_eq!(error, "malformed `nope` (expected `provider/model`)");

        let error = match register.resolve_spec("q/m", &ProbeReport::default()) {
            Ok(_) => panic!("expected an unknown provider to be rejected"),
            Err(error) => error.to_string(),
        };
        assert_eq!(error, "unknown provider `q` in `q/m`");
    }

    #[test]
    fn resolve_explains_a_native_model_missing_from_the_known_table() {
        let provider = ProviderConfig::Native {
            name: "P".to_string(),
            provider: Provider::Deepseek,
            models: vec![model("mystery-model", None, None, None)],
        };
        let register = register(provider, "p/mystery-model");
        let error = match register.resolve(&ProbeReport::default()) {
            Ok(_) => panic!("expected a missing context window to be rejected"),
            Err(error) => error.to_string(),
        };

        assert_eq!(
            error,
            "model `mystery-model` has no context window: set `context_window` in models.toml \
             (`p` is a native adapter and `mystery-model` is not in the known table)"
        );
    }

    #[test]
    fn resolve_explains_a_failed_probe() {
        let register = register(openai_model(None, None), "p/m");
        let probe = ProbeReport {
            status: ProbeStatus::Failed,
            ..Default::default()
        };
        let error = match register.resolve(&probe) {
            Ok(_) => panic!("expected a missing context window to be rejected"),
            Err(error) => error.to_string(),
        };

        assert_eq!(
            error,
            "model `custom-1` has no context window: set `context_window` in models.toml \
             (the `p` endpoint could not be probed)"
        );
    }
}
