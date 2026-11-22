//! `web_search` / `web_fetch`: the model's web tools, reached over a side channel.
//!
//! The main turn keeps its ordinary function tools. A call to these tools turns
//! into one extra, non-streaming request to DeepSeek:
//!
//! - `web_search` declares the server-side `deepseek_web_search` tool and reads
//!   the answer, the sources and the query trail back out of `server_tool_calls`.
//!   Search runs on DeepSeek's servers, so it is billed as tokens only.
//! - `web_fetch` calls `POST /v1/tools/fetch`, which returns the page's main text
//!   as Markdown. That endpoint is billed per request.
//!
//! Both results come back as plain text, so they ride into the main conversation
//! as ordinary tool results and the main turn's tool list is never touched.

use std::{path::Path, sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow};
use serde::Deserialize;
use serde_json::{Value, json};
use tracing::debug;

use crate::{config::web::WebConfig, permissions::ToolGroup};

use super::{BoxedFuture, Tool, ToolContext};

/// The server-side tool that makes DeepSeek search on its own servers.
const SEARCH_TOOL: &str = "deepseek_web_search";
/// How much of one source's snippet survives into the tool result.
const SNIPPET_CHARS: usize = 240;

const SEARCH_SYSTEM: &str = "You are the web search backend of an autonomous agent. \
Search the web for the question, then answer it. Be factual and specific: the caller sees only \
your answer and the source list, not the pages. Keep the answer under 400 words. Answer in the \
language of the question.";

/// The HTTP side of both tools: one client, one base URL, one key.
#[derive(Clone)]
pub struct WebClient {
    http: reqwest::Client,
    base_url: String,
    api_key: String,
    model: String,
    max_sources: usize,
    max_chars: usize,
    fetch: bool,
}

impl WebClient {
    pub fn new(config: &WebConfig) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(config.timeout_secs))
            .build()
            .context("building the web HTTP client")?;

        Ok(Self {
            http,
            base_url: config.base_url.trim_end_matches('/').to_owned(),
            api_key: config.api_key.clone(),
            model: config.model.clone(),
            max_sources: config.max_sources,
            max_chars: config.max_chars,
            fetch: config.fetch,
        })
    }

    pub fn max_chars(&self) -> usize {
        self.max_chars
    }

    async fn post_json(&self, path: &str, body: &Value) -> Result<Value> {
        let url = format!("{}{path}", self.base_url);
        let response = self
            .http
            .post(&url)
            .bearer_auth(&self.api_key)
            .json(body)
            .send()
            .await
            .with_context(|| format!("POST {url} failed"))?;
        let status = response.status();
        let text = response
            .text()
            .await
            .with_context(|| format!("reading the {url} response failed"))?;

        if !status.is_success() {
            return Err(anyhow!(
                "{url} returned {status}: {}",
                describe_error(&text)
            ));
        }

        serde_json::from_str(&text).with_context(|| {
            format!(
                "{url} returned ill-formed JSON: {}",
                truncate_chars(&text, 400)
            )
        })
    }

    async fn search(&self, query: &str, deep: bool) -> Result<SearchReply> {
        let body = json!({
            "model": self.model,
            "messages": [
                {"role": "system", "content": SEARCH_SYSTEM},
                {"role": "user", "content": query},
            ],
            "tools": [{"type": SEARCH_TOOL}],
            // Omitting `thinking` means it is on, i.e. deep search: several
            // queries instead of one, much slower and costlier.
            "thinking": {"type": if deep { "enabled" } else { "disabled" }},
            "stream": false,
        });

        let reply = parse_search(&self.post_json("/chat/completions", &body).await?)?;
        debug!(
            target: "web",
            query,
            deep,
            sources = reply.sources.len(),
            searches = reply.searches,
            queries = ?reply.queries,
            "web search done"
        );
        Ok(reply)
    }

    async fn fetch(&self, url: &str) -> Result<FetchedPage> {
        if !self.fetch {
            return Err(anyhow!("web_fetch is turned off by [web].fetch = false"));
        }

        let page = FetchedPage::parse(
            &self
                .post_json("/v1/tools/fetch", &json!({"url": url}))
                .await?,
        )?;
        debug!(target: "web", url, chars = page.content.chars().count(), "web fetch done");
        Ok(page)
    }
}

/// One step of the backend's tool loop.
#[derive(Debug, Default, Deserialize)]
struct SearchStep {
    #[serde(default)]
    calls: Vec<SearchCall>,
}

/// One server-side call: a query, an opened page, or a failed attempt.
#[derive(Debug, Default, Deserialize)]
struct SearchCall {
    #[serde(default)]
    action: SearchAction,
    #[serde(default)]
    sources: Vec<Source>,
    #[serde(default)]
    page: Option<Page>,
}

#[derive(Debug, Default, Deserialize)]
struct SearchAction {
    #[serde(default)]
    queries: Vec<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct Source {
    #[serde(default)]
    url: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    snippet: String,
    #[serde(default)]
    site_name: String,
    #[serde(default)]
    published_at: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Page {
    url: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    published_at: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct Message {
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    server_tool_calls: Vec<SearchStep>,
}

#[derive(Debug, Default, Deserialize)]
struct Choice {
    #[serde(default)]
    message: Message,
    #[serde(default)]
    finish_reason: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct Usage {
    #[serde(default)]
    server_tool_use: ServerToolUse,
}

#[derive(Debug, Default, Deserialize)]
struct ServerToolUse {
    #[serde(default)]
    tool_search: u64,
}

#[derive(Debug, Default, Deserialize)]
struct ChatReply {
    #[serde(default)]
    choices: Vec<Choice>,
    #[serde(default)]
    usage: Usage,
}

/// What a search turned into: the answer, its sources, and the queries behind it.
#[derive(Debug, Default)]
struct SearchReply {
    answer: String,
    sources: Vec<Source>,
    queries: Vec<String>,
    searches: u64,
    finish_reason: Option<String>,
}

/// A fetched page: main text as Markdown, title when the endpoint provides one.
#[derive(Debug, Default, Deserialize)]
struct FetchedPage {
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    content: String,
}

impl FetchedPage {
    fn parse(value: &Value) -> Result<Self> {
        let page: Self =
            serde_json::from_value(value.clone()).context("reading the fetch response")?;
        if page.content.trim().is_empty() {
            return Err(anyhow!(
                "the page came back empty (scripts, a login wall, or a non-HTML resource?)"
            ));
        }
        Ok(page)
    }
}

fn parse_search(value: &Value) -> Result<SearchReply> {
    let reply: ChatReply =
        serde_json::from_value(value.clone()).context("reading the search response")?;
    let choice = reply
        .choices
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("the search returned no choice"))?;

    let mut sources: Vec<Source> = Vec::new();
    let mut queries: Vec<String> = Vec::new();
    for step in choice.message.server_tool_calls {
        for call in step.calls {
            for query in call.action.queries {
                if !queries.contains(&query) {
                    queries.push(query);
                }
            }
            for source in call.sources {
                push_source(&mut sources, source);
            }
            if let Some(page) = call.page {
                push_source(
                    &mut sources,
                    Source {
                        url: page.url,
                        title: page.title,
                        snippet: String::new(),
                        site_name: String::new(),
                        published_at: page.published_at,
                    },
                );
            }
        }
    }

    Ok(SearchReply {
        answer: choice.message.content.unwrap_or_default(),
        sources,
        queries,
        searches: reply.usage.server_tool_use.tool_search,
        finish_reason: choice.finish_reason,
    })
}

/// Keep one entry per page (the same URL often shows up under several queries),
/// preferring the first non-empty snippet, title and date.
fn push_source(sources: &mut Vec<Source>, source: Source) {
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

/// Render a search as the tool result: the answer, then the sources.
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
        return out;
    }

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

    if reply.searches == 0 {
        out.push_str("\n(no search request was made)");
    }
    if reply.finish_reason.as_deref() == Some("length") {
        out.push_str("\n(the answer hit the output limit and was cut short)");
    }

    out.trim_end().to_owned()
}

/// Render a fetched page: title, text, then a truncation footer with the spill path.
fn render_page(page: &FetchedPage, max_chars: usize, spill: Option<&Path>) -> String {
    let mut out = String::new();
    if let Some(title) = page
        .title
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
    {
        out.push_str(&format!("# {title}\n\n"));
    }

    let total = page.content.chars().count();
    if total <= max_chars {
        out.push_str(page.content.trim_end());
        out.push('\n');
        return out;
    }

    let head: String = page.content.chars().take(max_chars).collect();
    out.push_str(head.trim_end());
    out.push_str(&format!("\n\n(Truncated at {max_chars} of {total} chars.)"));
    match spill {
        Some(path) => out.push_str(&format!(
            "(Full page stored at: {}. Use read or grep to search it.)",
            path.display()
        )),
        None => out.push_str("(Raise [web].max_chars to read more.)"),
    }
    out
}

/// The first ten characters of a date, which is all a source list needs.
fn first_date(stamp: &str) -> Option<String> {
    let stamp = stamp.trim();
    if stamp.is_empty() {
        return None;
    }
    let head: String = stamp.chars().take(10).collect();
    // A full timestamp keeps only its date part; anything shorter (a year,
    // a label) is kept whole.
    Some(if stamp.chars().count() > 10 {
        head
    } else {
        stamp.to_owned()
    })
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

/// Pull the API's error message out of a failure body, without leaking the body.
fn describe_error(text: &str) -> String {
    if let Ok(value) = serde_json::from_str::<Value>(text) {
        if let Some(message) = value
            .get("error")
            .and_then(|error| error.get("message"))
            .and_then(Value::as_str)
        {
            return message.to_owned();
        }
        if let Some(message) = value.get("error").and_then(Value::as_str) {
            return message.to_owned();
        }
        if let Some(message) = value.get("message").and_then(Value::as_str) {
            return message.to_owned();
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

#[derive(Debug, Deserialize)]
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
        "Search the web through DeepSeek's server-side search. Returns a written answer plus the \
         sources it used: title, URL, site, date, snippet. The search itself runs on DeepSeek's \
         servers and costs only tokens. Use it for anything current or after your knowledge \
         cutoff. `deep` lets the backend think and run several searches before answering, which \
         is slower and costlier but better for questions that need several sources pieced \
         together."
    }

    fn system_description(&self) -> &str {
        "Use web_search for facts that may have changed since your training: news, prices, \
         releases, versions, anything with a date. It returns the search backend's written answer \
         and the sources behind it; the answer can be incomplete or wrong, so check the sources. \
         Snippets are excerpts, not whole pages: call web_fetch on a source URL when details \
         matter. A deep search can take a minute; a plain one is a second or two."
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
            Ok(render_search(&reply, self.web.max_sources))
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

#[derive(Debug, Deserialize)]
pub struct WebFetchArgs {
    url: String,
}

impl Tool for WebFetchTool {
    type Args = WebFetchArgs;
    const NAME: &'static str = "web_fetch";
    const GROUP: ToolGroup = ToolGroup::Web;

    fn description(&self) -> &str {
        "Fetch one web page and return its main text as Markdown, under its title. Only http and \
         https URLs; scripts and login walls are not rendered. The text is capped per page and the \
         remainder is written under .weftic/spill, whose path the footer names; read or grep that \
         file for the rest."
    }

    fn system_description(&self) -> &str {
        "Use web_fetch when you need a specific page's text: a URL web_search gave you, or a link \
         the user handed you. Only http(s) URLs work; PDFs, images and JavaScript-only apps come \
         back empty or as raw text. Long pages are cut at [web].max_chars, and the complete text is \
         stored under .weftic/spill for read or grep."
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
    use super::*;

    fn search_body() -> Value {
        json!({
            "choices": [{
                "finish_reason": "stop",
                "message": {
                    "content": "Rust 2024 ships in 1.85.",
                    "server_tool_calls": [{
                        "index": 0,
                        "calls": [
                            {
                                "index": 0,
                                "kind": "search",
                                "action": {"type": "search", "queries": ["rust 2024 edition"]},
                                "sources": [
                                    {
                                        "url": "https://blog.rust-lang.org/2025/02/20/Rust-1.85.0/",
                                        "title": "Announcing Rust 1.85.0",
                                        "snippet": "The Rust team is happy to announce a new version.\n\nThis release stabilizes edition 2024.",
                                        "site_name": "blog.rust-lang.org",
                                        "published_at": "2025-02-20T00:00:00+00:00"
                                    },
                                    {
                                        "url": "https://doc.rust-lang.org/edition-guide/rust-2024/",
                                        "title": "Rust 2024 edition guide",
                                        "snippet": "",
                                        "site_name": "doc.rust-lang.org"
                                    }
                                ]
                            },
                            {
                                "index": 1,
                                "kind": "read_link",
                                "action": {"type": "read_link", "url": "https://blog.rust-lang.org/2025/02/20/Rust-1.85.0/#notes"},
                                "sources": [{
                                    "url": "https://blog.rust-lang.org/2025/02/20/Rust-1.85.0/#notes",
                                    "title": "",
                                    "snippet": "Edition 2024 is now stable.",
                                    "site_name": "",
                                    "published_at": null
                                }]
                            }
                        ]
                    }]
                }
            }],
            "usage": {"server_tool_use": {"tool_search": 2, "tool_fetch": 0}}
        })
    }

    #[test]
    fn a_search_keeps_one_entry_per_page_and_its_queries() {
        let reply = parse_search(&search_body()).expect("the fixture must parse");

        assert_eq!(reply.answer, "Rust 2024 ships in 1.85.");
        assert_eq!(reply.searches, 2);
        assert_eq!(reply.queries, vec!["rust 2024 edition"]);
        assert_eq!(reply.sources.len(), 2);
        assert_eq!(
            reply.sources[0].url,
            "https://blog.rust-lang.org/2025/02/20/Rust-1.85.0/"
        );
        // The fragment-only duplicate folded in, keeping its snippet.
        assert_eq!(
            reply.sources[0].snippet,
            "The Rust team is happy to announce a new version.\n\nThis release stabilizes edition 2024."
        );
    }

    #[test]
    fn rendered_sources_carry_title_url_date_and_a_flat_snippet() {
        let reply = parse_search(&search_body()).expect("the fixture must parse");
        let rendered = render_search(&reply, 8);

        assert!(rendered.starts_with("Rust 2024 ships in 1.85.\n\nSources:\n"));
        assert!(rendered.contains(
            "1. Announcing Rust 1.85.0\n   https://blog.rust-lang.org/2025/02/20/Rust-1.85.0/\n   blog.rust-lang.org · 2025-02-20\n   The Rust team is happy to announce a new version. This release stabilizes edition 2024."
        ));
    }

    #[test]
    fn past_the_source_cap_the_rest_are_counted() {
        let reply = parse_search(&search_body()).expect("the fixture must parse");
        let rendered = render_search(&reply, 1);

        assert!(rendered.contains("1. Announcing Rust 1.85.0"));
        assert!(!rendered.contains("2. "));
        assert!(rendered.ends_with("(+1 more sources)"));
    }

    #[test]
    fn a_search_without_sources_says_so() {
        let reply = SearchReply {
            answer: "I answered from memory.".to_owned(),
            ..SearchReply::default()
        };
        let rendered = render_search(&reply, 8);

        assert_eq!(
            rendered,
            "I answered from memory.\n\n(no web sources: the backend answered without searching, so treat the answer as its own knowledge)"
        );
    }

    #[test]
    fn a_page_shorter_than_the_cap_is_returned_whole() {
        let page = FetchedPage {
            title: Some("Notes".to_owned()),
            content: "# Heading\n\nBody text.\n".to_owned(),
        };

        assert_eq!(
            render_page(&page, 1000, None),
            "# Notes\n\n# Heading\n\nBody text.\n"
        );
    }

    #[test]
    fn a_long_page_is_cut_and_points_at_its_spill_file() {
        let page = FetchedPage {
            title: None,
            content: "abcdefghij".repeat(10),
        };
        let spill = std::path::PathBuf::from("/tmp/weftic/spill/text-1-web-fetch");
        let rendered = render_page(&page, 50, Some(&spill));

        assert!(rendered.starts_with(&"abcdefghij".repeat(5)));
        assert!(rendered.contains("(Truncated at 50 of 100 chars.)"));
        assert!(rendered.ends_with(
            "(Full page stored at: /tmp/weftic/spill/text-1-web-fetch. Use read or grep to search it.)"
        ));
    }

    #[test]
    fn without_spill_the_truncation_footer_suggests_a_bigger_cap() {
        let page = FetchedPage {
            title: None,
            content: "x".repeat(1200),
        };

        assert!(render_page(&page, 1000, None).ends_with("(Raise [web].max_chars to read more.)"));
    }

    #[test]
    fn api_errors_surface_their_message() {
        assert_eq!(
            describe_error(r#"{"error":{"message":"Invalid API key"}}"#),
            "Invalid API key"
        );
        assert_eq!(describe_error("plain text"), "plain text");
    }
}
