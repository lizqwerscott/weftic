//! `web_search` / `web_fetch`: the model's web tools, reached over a side channel.
//!
//! The main turn keeps its ordinary function tools. A call to these tools turns
//! into one extra request to the first provider in `[web].order` that still has
//! credits:
//!
//! - `tavily` answers both tools from its own API (`POST /search`, `POST
//!   /extract`) out of a monthly credit budget, so it comes first by default.
//! - `deepseek` searches on DeepSeek's servers (one Chat Completions request
//!   declaring `deepseek_web_search`, billed as tokens only) and fetches through
//!   `POST /v1/tools/fetch`, which is billed per request.
//!
//! A provider that reports itself out of credits is skipped for
//! `[web].cooldown_secs` and the next one answers. Results come back as plain
//! text, so they ride into the main conversation as ordinary tool results and
//! the main turn's tool list is never touched.

pub mod deepseek;
pub mod tavily;

use std::{
    collections::HashMap,
    fmt,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow};
use serde_json::{Value, json};
use tracing::{debug, warn};

use crate::{config::web::WebConfig, permissions::ToolGroup};

use super::{BoxedFuture, Tool, ToolContext};

/// How much of one source's snippet survives into the tool result.
const SNIPPET_CHARS: usize = 240;

/// The providers `[web].order` may name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Provider {
    #[default]
    Tavily,
    Deepseek,
}

impl Provider {
    pub fn name(self) -> &'static str {
        match self {
            Self::Tavily => "tavily",
            Self::Deepseek => "deepseek",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "tavily" => Some(Self::Tavily),
            "deepseek" => Some(Self::Deepseek),
            _ => None,
        }
    }
}

/// What a search turned into: the answer, its sources, and the queries behind it.
#[derive(Debug)]
pub struct SearchReply {
    pub provider: Provider,
    pub answer: String,
    pub sources: Vec<Source>,
    pub queries: Vec<String>,
    pub searches: u64,
    pub finish_reason: Option<String>,
}

/// One source page, as a source list shows it.
#[derive(Debug, Clone, Default, serde::Deserialize)]
pub struct Source {
    pub url: String,
    pub title: String,
    pub snippet: String,
    pub site_name: String,
    pub published_at: Option<String>,
}

/// A fetched page: its main text, and a title when the provider knows one.
#[derive(Debug)]
pub struct FetchedPage {
    pub provider: Provider,
    pub title: Option<String>,
    pub content: String,
}

impl FetchedPage {
    pub(super) fn new(
        provider: Provider,
        title: Option<String>,
        content: String,
    ) -> Result<Self, ProviderError> {
        if content.trim().is_empty() {
            return Err(ProviderError::new(
                "the page came back empty (scripts, a login wall, or a non-HTML resource?)",
            ));
        }
        Ok(Self {
            provider,
            title,
            content,
        })
    }
}

/// A provider failure. `exhausted` means retrying this provider now would only
/// fail again: it is out of credits, or its key was rejected.
#[derive(Debug)]
pub struct ProviderError {
    pub message: String,
    pub exhausted: bool,
}

impl ProviderError {
    pub(super) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            exhausted: false,
        }
    }

    pub(super) fn exhausted(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            exhausted: true,
        }
    }
}

impl fmt::Display for ProviderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ProviderError {}

/// One web provider, in the order `[web].order` puts it.
trait Backend: Send + Sync {
    fn provider(&self) -> Provider;

    fn search<'a>(
        &'a self,
        query: &'a str,
        deep: bool,
    ) -> BoxedFuture<'a, Result<SearchReply, ProviderError>>;

    fn fetch<'a>(&'a self, url: &'a str) -> BoxedFuture<'a, Result<FetchedPage, ProviderError>>;
}

/// The web side channel: the configured providers in order, plus a short-term
/// memory of which ones are out of credits.
pub struct WebClient {
    backends: Vec<Arc<dyn Backend>>,
    skipped: Mutex<HashMap<Provider, Instant>>,
    cooldown: Duration,
    max_sources: usize,
    max_chars: usize,
}

impl WebClient {
    pub fn new(config: &WebConfig) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(config.timeout_secs))
            .build()
            .context("building the web HTTP client")?;

        let mut backends: Vec<Arc<dyn Backend>> = Vec::new();
        for name in &config.order {
            match Provider::parse(name) {
                Some(Provider::Tavily) if config.tavily.enabled => backends.push(Arc::new(
                    tavily::TavilyBackend::new(http.clone(), &config.tavily, config.max_sources),
                )),
                Some(Provider::Deepseek) if config.deepseek.enabled => backends.push(Arc::new(
                    deepseek::DeepseekBackend::new(http.clone(), &config.deepseek),
                )),
                Some(_) => {}
                None => {
                    return Err(anyhow!("[web].order names an unknown provider `{name}`"));
                }
            }
        }
        if backends.is_empty() {
            return Err(anyhow!("[web] has no usable provider"));
        }

        Ok(Self {
            backends,
            skipped: Mutex::new(HashMap::new()),
            cooldown: Duration::from_secs(config.cooldown_secs),
            max_sources: config.max_sources,
            max_chars: config.max_chars,
        })
    }

    #[cfg(test)]
    fn with_backends(backends: Vec<Arc<dyn Backend>>, cooldown: Duration) -> Self {
        Self {
            backends,
            skipped: Mutex::new(HashMap::new()),
            cooldown,
            max_sources: 8,
            max_chars: 20_000,
        }
    }

    pub fn max_sources(&self) -> usize {
        self.max_sources
    }

    pub fn max_chars(&self) -> usize {
        self.max_chars
    }

    /// Ask the providers in order; the first one that answers wins. A provider
    /// that is out of credits is skipped until its cooldown runs out.
    pub async fn search(&self, query: &str, deep: bool) -> Result<SearchReply> {
        let mut failures: Vec<String> = Vec::new();
        for backend in &self.backends {
            let provider = backend.provider();
            if let Some(remaining) = self.cooling(provider) {
                failures.push(format!(
                    "{}: out of credits for another {}s",
                    provider.name(),
                    remaining.as_secs()
                ));
                continue;
            }

            match backend.search(query, deep).await {
                Ok(reply) => {
                    debug!(
                        target: "web",
                        provider = provider.name(),
                        query,
                        deep,
                        sources = reply.sources.len(),
                        queries = ?reply.queries,
                        "web search done"
                    );
                    return Ok(reply);
                }
                Err(error) => {
                    self.note_failure(provider, &error);
                    failures.push(format!("{}: {}", provider.name(), error.message));
                }
            }
        }

        Err(anyhow!(
            "no web provider could answer — {}",
            failures.join("; ")
        ))
    }

    /// Fetch one page through the same fallback ladder.
    pub async fn fetch(&self, url: &str) -> Result<FetchedPage> {
        let mut failures: Vec<String> = Vec::new();
        for backend in &self.backends {
            let provider = backend.provider();
            if let Some(remaining) = self.cooling(provider) {
                failures.push(format!(
                    "{}: out of credits for another {}s",
                    provider.name(),
                    remaining.as_secs()
                ));
                continue;
            }

            match backend.fetch(url).await {
                Ok(page) => {
                    debug!(
                        target: "web",
                        provider = provider.name(),
                        url,
                        chars = page.content.chars().count(),
                        "web fetch done"
                    );
                    return Ok(page);
                }
                Err(error) => {
                    self.note_failure(provider, &error);
                    failures.push(format!("{}: {}", provider.name(), error.message));
                }
            }
        }

        Err(anyhow!(
            "no web provider could fetch `{url}` — {}",
            failures.join("; ")
        ))
    }

    fn note_failure(&self, provider: Provider, error: &ProviderError) {
        warn!(
            target: "web",
            provider = provider.name(),
            error = %error.message,
            exhausted = error.exhausted,
            "web provider failed"
        );
        if error.exhausted {
            self.cool(provider);
        }
    }

    /// How long a provider is still being skipped for, if it is.
    fn cooling(&self, provider: Provider) -> Option<Duration> {
        let mut skipped = self.skipped.lock().expect("the skip table is not poisoned");
        let until = *skipped.get(&provider)?;
        let now = Instant::now();
        if until <= now {
            skipped.remove(&provider);
            return None;
        }
        Some(until - now)
    }

    fn cool(&self, provider: Provider) {
        if self.cooldown.is_zero() {
            return;
        }
        self.skipped
            .lock()
            .expect("the skip table is not poisoned")
            .insert(provider, Instant::now() + self.cooldown);
    }
}

/// One JSON POST with a bearer token. A failure status that means "out of
/// credits or key rejected" comes back marked `exhausted`.
pub(super) async fn post_json(
    http: &reqwest::Client,
    url: &str,
    api_key: &str,
    body: &Value,
) -> Result<Value, ProviderError> {
    let response = http
        .post(url)
        .bearer_auth(api_key)
        .json(body)
        .send()
        .await
        .map_err(|error| ProviderError::new(format!("POST {url} failed: {error}")))?;
    let status = response.status();
    let text = response.text().await.map_err(|error| {
        ProviderError::new(format!("reading the {url} response failed: {error}"))
    })?;

    if !status.is_success() {
        let message = format!("{url} returned {status}: {}", describe_error(&text));
        return Err(if exhausted_status(status.as_u16()) {
            ProviderError::exhausted(message)
        } else {
            ProviderError::new(message)
        });
    }

    serde_json::from_str(&text).map_err(|error| {
        ProviderError::new(format!(
            "{url} returned ill-formed JSON ({error}): {}",
            truncate_chars(&text, 400)
        ))
    })
}

/// A rejected key or a spent plan: retrying cannot help until the budget resets.
/// 432 and 433 are Tavily's plan and pay-as-you-go limits.
fn exhausted_status(status: u16) -> bool {
    matches!(status, 401 | 402 | 403 | 432 | 433)
}

/// Render a search as the tool result: the answer, the sources, the provider.
fn render_search(reply: &SearchReply, max_sources: usize) -> String {
    let mut out = String::new();
    let answer = reply.answer.trim();
    if answer.is_empty() {
        out.push_str("(the search backend returned no answer text)");
    } else {
        out.push_str(answer);
    }

    if reply.sources.is_empty() {
        out.push_str(
            "\n\n(no web sources: the backend answered without searching, so treat the answer \
             as its own knowledge)",
        );
    } else {
        let shown = max_sources.min(reply.sources.len());
        out.push_str("\n\nSources:\n");
        for (index, source) in reply.sources.iter().take(shown).enumerate() {
            let title = if source.title.trim().is_empty() {
                source.url.as_str()
            } else {
                source.title.trim()
            };
            out.push_str(&format!("{}. {title}\n   {}\n", index + 1, source.url));

            let mut meta: Vec<String> = Vec::new();
            if !source.site_name.trim().is_empty() {
                meta.push(source.site_name.trim().to_owned());
            }
            if let Some(date) = source.published_at.as_deref().and_then(first_date) {
                meta.push(date);
            }
            if !meta.is_empty() {
                out.push_str(&format!("   {}\n", meta.join(" · ")));
            }

            let snippet = flatten(&source.snippet);
            if !snippet.is_empty() {
                out.push_str(&format!("   {}\n", truncate_chars(&snippet, SNIPPET_CHARS)));
            }
            out.push('\n');
        }

        if reply.sources.len() > shown {
            out.push_str(&format!(
                "(+{} more sources)\n",
                reply.sources.len() - shown
            ));
        }
    }

    if reply.searches == 0 {
        out.push_str("\n(no search request was made)");
    }
    if reply.finish_reason.as_deref() == Some("length") {
        out.push_str("\n(the answer hit the output limit and was cut short)");
    }

    while out.ends_with('\n') {
        out.pop();
    }
    out.push_str(&format!("\n\n(via {})", reply.provider.name()));
    out
}

/// Render a fetched page: title, text, a truncation footer, the provider.
fn render_page(page: &FetchedPage, max_chars: usize, spill: Option<&Path>) -> String {
    let mut out = String::new();
    if let Some(title) = page
        .title
        .as_deref()
        .map(str::trim)
        .filter(|title| !title.is_empty())
    {
        out.push_str(&format!("# {title}\n\n"));
    }

    let total = page.content.chars().count();
    if total > max_chars {
        let head: String = page.content.chars().take(max_chars).collect();
        out.push_str(head.trim_end());
        out.push_str(&format!("\n\n(Truncated at {max_chars} of {total} chars.)"));
        match spill {
            Some(path) => out.push_str(&format!(
                "\n(Full page stored at: {}. Use read or grep to search it.)",
                path.display()
            )),
            None => out.push_str("\n(Raise [web].max_chars to read more.)"),
        }
    } else {
        out.push_str(page.content.trim_end());
    }

    out.push_str(&format!("\n\n(via {})", page.provider.name()));
    out
}

/// Keep one entry per page (the same URL often shows up under several queries),
/// preferring the first non-empty snippet, title and date.
pub(super) fn push_source(sources: &mut Vec<Source>, source: Source) {
    let key = without_fragment(&source.url);
    match sources
        .iter_mut()
        .find(|existing| without_fragment(&existing.url) == key)
    {
        Some(existing) => {
            if existing.snippet.trim().is_empty() {
                existing.snippet = source.snippet;
            }
            if existing.title.trim().is_empty() {
                existing.title = source.title;
            }
            if existing.published_at.is_none() {
                existing.published_at = source.published_at;
            }
            if existing.site_name.trim().is_empty() {
                existing.site_name = source.site_name;
            }
        }
        None => sources.push(source),
    }
}

fn without_fragment(url: &str) -> &str {
    url.split('#').next().unwrap_or(url)
}

/// The bare host of a URL, for a source line: `blog.rust-lang.org`.
pub(super) fn host_of(url: &str) -> String {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let host = rest.split(['/', '?', '#']).next().unwrap_or(rest);
    host.trim_start_matches("www.").to_owned()
}

/// The date part of a timestamp, in `YYYY-MM-DD` when one can be recognized:
/// ISO 8601 (`2025-02-20T...`) or RFC 1123 (`Tue, 11 Mar 2025 ...`).
fn first_date(stamp: &str) -> Option<String> {
    let stamp = stamp.trim();
    if stamp.is_empty() {
        return None;
    }

    let head: String = stamp.chars().take(10).collect();
    if is_iso_date(&head) {
        return Some(head);
    }
    if let Some((year, month, day)) = rfc_date(stamp) {
        return Some(format!("{year}-{month}-{day}"));
    }
    Some(stamp.to_owned())
}

fn is_iso_date(head: &str) -> bool {
    let bytes = head.as_bytes();
    bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[..4].iter().all(u8::is_ascii_digit)
        && bytes[5..7].iter().all(u8::is_ascii_digit)
        && bytes[8..10].iter().all(u8::is_ascii_digit)
}

/// `Tue, 11 Mar 2025 17:00:00 GMT` -> `("2025", "03", "11")`.
fn rfc_date(stamp: &str) -> Option<(String, String, String)> {
    let rest = stamp.split_once(", ").map_or(stamp, |(_, rest)| rest);
    let mut parts = rest.split_whitespace();
    let day = parts.next()?;
    let month = parts.next()?;
    let year = parts.next()?;
    if day.len() > 2 || year.len() != 4 || !year.chars().all(|ch| ch.is_ascii_digit()) {
        return None;
    }
    let month = match month {
        "Jan" => "01",
        "Feb" => "02",
        "Mar" => "03",
        "Apr" => "04",
        "May" => "05",
        "Jun" => "06",
        "Jul" => "07",
        "Aug" => "08",
        "Sep" => "09",
        "Oct" => "10",
        "Nov" => "11",
        "Dec" => "12",
        _ => return None,
    };
    Some((year.to_owned(), month.to_owned(), day.to_owned()))
}

fn flatten(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut pending_space = false;
    for ch in text.chars() {
        if ch.is_whitespace() {
            pending_space = true;
            continue;
        }
        if pending_space && !out.is_empty() {
            out.push(' ');
        }
        pending_space = false;
        out.push(ch);
    }
    out
}

fn truncate_chars(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_owned();
    }
    let mut out: String = text.chars().take(max).collect();
    out.push('…');
    out
}

/// Pull a provider's error message out of a failure body, without leaking the
/// body itself.
fn describe_error(text: &str) -> String {
    if let Ok(value) = serde_json::from_str::<Value>(text) {
        // DeepSeek: {"error":{"message":...}}. Tavily: {"detail":{"error":...}}
        // or {"detail":[{"msg":...}]} for validation failures.
        for pointer in [
            "/error/message",
            "/detail/error",
            "/detail/0/msg",
            "/error",
            "/message",
        ] {
            if let Some(message) = value.pointer(pointer).and_then(Value::as_str) {
                return message.to_owned();
            }
        }
    }
    truncate_chars(text.trim(), 300)
}

pub struct WebSearchTool {
    web: Arc<WebClient>,
}

impl WebSearchTool {
    pub fn new(web: Arc<WebClient>) -> Self {
        Self { web }
    }
}

#[derive(Debug, serde::Deserialize)]
pub struct WebSearchArgs {
    query: String,
    #[serde(default)]
    deep: bool,
}

impl Tool for WebSearchTool {
    type Args = WebSearchArgs;
    const NAME: &'static str = "web_search";
    const GROUP: ToolGroup = ToolGroup::Web;

    fn description(&self) -> &str {
        "Search the web. Returns a written answer plus the sources behind it: title, URL, site, \
         date, snippet. Each call spends one search on a web-search provider (a free quota \
         first, then a paid backup), so prefer one good query over several. `deep` lets the \
         backend research: it thinks and runs several searches before answering, which is \
         slower and costlier but better for questions that need several sources pieced \
         together."
    }

    fn system_description(&self) -> &str {
        "Use web_search for facts that may have changed since your training: news, prices, \
         releases, versions, anything with a date. It returns a search backend's written answer \
         and the sources behind it; the answer can be incomplete or wrong, so check the \
         sources. Snippets are excerpts, not whole pages: call web_fetch on a source URL when \
         details matter. A deep search can take a minute; a plain one is a second or two."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "What to look up, in plain words."
                },
                "deep": {
                    "type": "boolean",
                    "description": "Think first and run several searches; slower and costlier, for questions that need several sources."
                }
            },
            "required": ["query"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, _ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let query = args.query.trim();
            if query.is_empty() {
                return Err(anyhow!("query is empty"));
            }

            let reply = self.web.search(query, args.deep).await?;
            Ok(render_search(&reply, self.web.max_sources()))
        })
    }
}

pub struct WebFetchTool {
    web: Arc<WebClient>,
}

impl WebFetchTool {
    pub fn new(web: Arc<WebClient>) -> Self {
        Self { web }
    }
}

#[derive(Debug, serde::Deserialize)]
pub struct WebFetchArgs {
    url: String,
}

impl Tool for WebFetchTool {
    type Args = WebFetchArgs;
    const NAME: &'static str = "web_fetch";
    const GROUP: ToolGroup = ToolGroup::Web;

    fn description(&self) -> &str {
        "Fetch one web page and return its main text as Markdown, under its title. Only http and \
         https URLs; scripts and login walls are not rendered. The text is capped per page and \
         the remainder is written under .weftic/spill, whose path the footer names; read or \
         grep that file for the rest."
    }

    fn system_description(&self) -> &str {
        "Use web_fetch when you need a specific page's text: a URL web_search gave you, or a \
         link the user handed you. Only http(s) URLs work; PDFs, images and JavaScript-only apps \
         come back empty or as raw text. Long pages are cut at [web].max_chars, and the complete \
         text is stored under .weftic/spill for read or grep."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "url": {
                    "type": "string",
                    "description": "Absolute http(s) URL of the page to read."
                }
            },
            "required": ["url"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let url = args.url.trim();
            if !(url.starts_with("http://") || url.starts_with("https://")) {
                return Err(anyhow!(
                    "only http and https URLs can be fetched (got `{url}`)"
                ));
            }

            let page = self.web.fetch(url).await?;
            let max_chars = self.web.max_chars();
            // Only a page that does not fit is written to disk; a short one is
            // returned whole and leaves no spill file behind.
            let spill = if page.content.chars().count() > max_chars {
                ctx.spill
                    .save_text("text", "web-fetch", page.content.as_bytes())
                    .ok()
                    .map(|spill| spill.locator)
            } else {
                None
            };
            Ok(render_page(&page, max_chars, spill.as_deref()))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    // ---- dispatch ----

    #[derive(Clone, Copy)]
    enum Outcome {
        Answer,
        Fail(&'static str),
        Exhausted(&'static str),
    }

    struct Fake {
        provider: Provider,
        outcome: Outcome,
        calls: AtomicUsize,
    }

    impl Fake {
        fn new(provider: Provider, outcome: Outcome) -> Arc<Self> {
            Arc::new(Self {
                provider,
                outcome,
                calls: AtomicUsize::new(0),
            })
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    impl Backend for Fake {
        fn provider(&self) -> Provider {
            self.provider
        }

        fn search<'a>(
            &'a self,
            _query: &'a str,
            _deep: bool,
        ) -> BoxedFuture<'a, Result<SearchReply, ProviderError>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                match self.outcome {
                    Outcome::Answer => Ok(SearchReply {
                        provider: self.provider,
                        answer: format!("{} answered", self.provider.name()),
                        sources: Vec::new(),
                        queries: Vec::new(),
                        searches: 1,
                        finish_reason: None,
                    }),
                    Outcome::Fail(message) => Err(ProviderError::new(message)),
                    Outcome::Exhausted(message) => Err(ProviderError::exhausted(message)),
                }
            })
        }

        fn fetch<'a>(
            &'a self,
            _url: &'a str,
        ) -> BoxedFuture<'a, Result<FetchedPage, ProviderError>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                match self.outcome {
                    Outcome::Answer => Ok(FetchedPage {
                        provider: self.provider,
                        title: None,
                        content: format!("{} page", self.provider.name()),
                    }),
                    Outcome::Fail(message) => Err(ProviderError::new(message)),
                    Outcome::Exhausted(message) => Err(ProviderError::exhausted(message)),
                }
            })
        }
    }

    fn client(backends: &[Arc<Fake>], cooldown_secs: u64) -> WebClient {
        let backends: Vec<Arc<dyn Backend>> = backends
            .iter()
            .map(|fake| fake.clone() as Arc<dyn Backend>)
            .collect();
        WebClient::with_backends(backends, Duration::from_secs(cooldown_secs))
    }

    #[tokio::test]
    async fn the_first_provider_that_answers_wins() {
        let first = Fake::new(Provider::Tavily, Outcome::Answer);
        let second = Fake::new(Provider::Deepseek, Outcome::Answer);
        let web = client(&[first.clone(), second.clone()], 3_600);

        let reply = web.search("rust", false).await.expect("a provider answers");

        assert_eq!(reply.provider.name(), "tavily");
        assert_eq!(reply.answer, "tavily answered");
        assert_eq!(first.calls(), 1);
        assert_eq!(second.calls(), 0);
    }

    #[tokio::test]
    async fn an_exhausted_provider_is_skipped_until_its_cooldown_ends() {
        let first = Fake::new(Provider::Tavily, Outcome::Exhausted("out of credits"));
        let second = Fake::new(Provider::Deepseek, Outcome::Answer);
        let web = client(&[first.clone(), second.clone()], 3_600);

        let first_reply = web.search("rust", false).await.expect("the backup answers");
        let second_reply = web
            .search("rust", false)
            .await
            .expect("the backup answers again");

        assert_eq!(first_reply.provider.name(), "deepseek");
        assert_eq!(second_reply.provider.name(), "deepseek");
        assert_eq!(first.calls(), 1, "the cooled provider must not be retried");
        assert!(web.cooling(Provider::Tavily).is_some());
    }

    #[tokio::test]
    async fn an_ordinary_failure_falls_back_without_cooling_the_provider() {
        let first = Fake::new(Provider::Tavily, Outcome::Fail("502 Bad Gateway"));
        let second = Fake::new(Provider::Deepseek, Outcome::Answer);
        let web = client(&[first.clone(), second.clone()], 3_600);

        web.search("rust", false).await.expect("the backup answers");
        web.search("rust", false)
            .await
            .expect("the backup answers again");

        assert_eq!(first.calls(), 2, "a failure that may pass must be retried");
        assert!(web.cooling(Provider::Tavily).is_none());
    }

    #[tokio::test]
    async fn a_zero_cooldown_keeps_a_spent_provider_in_the_rotation() {
        let first = Fake::new(Provider::Tavily, Outcome::Exhausted("out of credits"));
        let web = client(std::slice::from_ref(&first), 0);

        web.search("rust", false)
            .await
            .expect_err("there is no backup");
        web.search("rust", false)
            .await
            .expect_err("there is no backup");

        assert_eq!(first.calls(), 2);
    }

    #[tokio::test]
    async fn every_provider_failing_names_them_all() {
        let first = Fake::new(Provider::Tavily, Outcome::Fail("tavily down"));
        let second = Fake::new(Provider::Deepseek, Outcome::Exhausted("no credits"));
        let web = client(&[first, second], 3_600);

        let error = web.search("rust", false).await.unwrap_err().to_string();

        assert_eq!(
            error,
            "no web provider could answer — tavily: tavily down; deepseek: no credits"
        );
    }

    #[tokio::test]
    async fn a_fetch_falls_back_the_same_way() {
        let first = Fake::new(Provider::Tavily, Outcome::Exhausted("out of credits"));
        let second = Fake::new(Provider::Deepseek, Outcome::Answer);
        let web = client(&[first.clone(), second], 3_600);

        let page = web
            .fetch("https://example.com")
            .await
            .expect("the backup fetches");
        let second_page = web
            .fetch("https://example.com/other")
            .await
            .expect("the backup still fetches");

        assert_eq!(page.content, "deepseek page");
        // The cooled provider is skipped, so the backup answers again.
        assert_eq!(second_page.provider.name(), "deepseek");
        assert_eq!(first.calls(), 1);
    }

    // ---- rendering ----

    fn source(url: &str, title: &str, snippet: &str) -> Source {
        Source {
            url: url.to_owned(),
            title: title.to_owned(),
            snippet: snippet.to_owned(),
            site_name: String::new(),
            published_at: None,
        }
    }

    fn answer(sources: Vec<Source>, searches: u64) -> SearchReply {
        SearchReply {
            provider: Provider::Deepseek,
            answer: "Answer.".to_owned(),
            sources,
            queries: Vec::new(),
            searches,
            finish_reason: None,
        }
    }

    #[test]
    fn a_search_renders_its_answer_sources_and_provider() {
        let mut first = source(
            "https://blog.rust-lang.org/2025/02/20/Rust-1.85.0/",
            "Announcing Rust 1.85.0",
            "The Rust team is happy to announce a new version.\n\nThis release stabilizes \
             edition 2024.",
        );
        first.site_name = "blog.rust-lang.org".to_owned();
        first.published_at = Some("2025-02-20T00:00:00+00:00".to_owned());
        let rendered = render_search(&answer(vec![first], 2), 8);

        assert_eq!(
            rendered,
            [
                "Answer.",
                "",
                "Sources:",
                "1. Announcing Rust 1.85.0",
                "   https://blog.rust-lang.org/2025/02/20/Rust-1.85.0/",
                "   blog.rust-lang.org · 2025-02-20",
                "   The Rust team is happy to announce a new version. This release stabilizes \
                 edition 2024.",
                "",
                "(via deepseek)",
            ]
            .join("\n")
        );
    }

    #[test]
    fn a_source_list_is_cut_at_max_sources() {
        let sources = vec![
            source("https://a.example/1", "One", ""),
            source("https://b.example/2", "Two", ""),
            source("https://c.example/3", "Three", ""),
        ];
        let rendered = render_search(&answer(sources, 1), 2);

        assert!(rendered.contains("1. One"), "{rendered}");
        assert!(rendered.contains("2. Two"), "{rendered}");
        assert!(!rendered.contains("Three"), "{rendered}");
        assert!(
            rendered.ends_with("(+1 more sources)\n\n(via deepseek)"),
            "{rendered}"
        );
    }

    #[test]
    fn a_search_without_sources_says_so() {
        let rendered = render_search(&answer(Vec::new(), 0), 8);

        assert_eq!(
            rendered,
            [
                "Answer.",
                "",
                "(no web sources: the backend answered without searching, so treat the answer as \
                 its own knowledge)",
                "(no search request was made)",
                "",
                "(via deepseek)",
            ]
            .join("\n")
        );
    }

    #[test]
    fn a_cut_short_answer_is_flagged() {
        let mut reply = answer(vec![source("https://a.example/1", "One", "")], 1);
        reply.finish_reason = Some("length".to_owned());

        let rendered = render_search(&reply, 8);

        assert!(
            rendered.contains("(the answer hit the output limit and was cut short)"),
            "{rendered}"
        );
    }

    #[test]
    fn a_page_renders_under_its_title_with_a_provider_footer() {
        let page = FetchedPage {
            provider: Provider::Tavily,
            title: Some("Example".to_owned()),
            content: "# Body\n\nText.\n".to_owned(),
        };

        assert_eq!(
            render_page(&page, 20_000, None),
            "# Example\n\n# Body\n\nText.\n\n(via tavily)"
        );
    }

    #[test]
    fn a_long_page_is_cut_and_points_at_the_spill_file() {
        let page = FetchedPage {
            provider: Provider::Deepseek,
            title: None,
            content: "x".repeat(30),
        };
        let spill = Path::new(".weftic/spill/web-fetch-1.txt");

        let rendered = render_page(&page, 10, Some(spill));

        assert_eq!(
            rendered,
            [
                "xxxxxxxxxx",
                "",
                "(Truncated at 10 of 30 chars.)",
                "(Full page stored at: .weftic/spill/web-fetch-1.txt. Use read or grep to search it.)",
                "",
                "(via deepseek)",
            ]
            .join("\n")
        );
    }

    #[test]
    fn a_long_page_without_a_spill_file_says_how_to_raise_the_cap() {
        let page = FetchedPage {
            provider: Provider::Deepseek,
            title: None,
            content: "x".repeat(30),
        };

        let rendered = render_page(&page, 10, None);

        assert!(
            rendered.contains("(Raise [web].max_chars to read more.)"),
            "{rendered}"
        );
    }

    // ---- helpers ----

    #[test]
    fn the_same_page_under_two_fragments_is_one_source() {
        let mut sources = Vec::new();
        push_source(
            &mut sources,
            source("https://example.com/a", "", "first text"),
        );
        let mut duplicate = source("https://example.com/a#top", "Title", "second text");
        duplicate.published_at = Some("2025-01-01".to_owned());
        push_source(&mut sources, duplicate);

        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].title, "Title");
        assert_eq!(sources[0].snippet, "first text");
        assert_eq!(sources[0].published_at.as_deref(), Some("2025-01-01"));
    }

    #[test]
    fn a_host_drops_the_scheme_the_www_and_the_path() {
        assert_eq!(host_of("https://www.example.com/a/b?q=1"), "example.com");
        assert_eq!(host_of("http://blog.rust-lang.org"), "blog.rust-lang.org");
        assert_eq!(host_of("example.com/x"), "example.com");
    }

    #[test]
    fn a_date_is_read_from_iso_or_rfc_stamps() {
        assert_eq!(
            first_date("2025-02-20T00:00:00+00:00").as_deref(),
            Some("2025-02-20")
        );
        assert_eq!(
            first_date("Thu, 20 Feb 2025 00:00:00 GMT").as_deref(),
            Some("2025-02-20")
        );
        assert_eq!(
            first_date("sometime in 2025").as_deref(),
            Some("sometime in 2025")
        );
        assert_eq!(first_date("   "), None);
    }

    #[test]
    fn error_bodies_are_read_in_both_provider_shapes() {
        assert_eq!(
            describe_error(r#"{"error":{"message":"bad key"}}"#),
            "bad key"
        );
        assert_eq!(
            describe_error(r#"{"detail":{"error":"no credits"}}"#),
            "no credits"
        );
        assert_eq!(
            describe_error(r#"{"detail":[{"msg":"url is required"}]}"#),
            "url is required"
        );
        assert_eq!(describe_error("<html>502</html>"), "<html>502</html>");
    }

    #[test]
    fn a_snippet_is_flattened_and_cut() {
        assert_eq!(flatten("a\n\n b\t c "), "a b c");
        assert_eq!(truncate_chars("abcdef", 3), "abc…");
        assert_eq!(truncate_chars("abc", 3), "abc");
    }
}
