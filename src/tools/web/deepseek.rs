//! The DeepSeek side of the web tools.
//!
//! Search declares the server-side `deepseek_web_search` tool on an extra,
//! non-streaming Chat Completions request: the answer comes back in
//! `message.content`, and the sources plus the query trail in
//! `message.server_tool_calls`. That runs on DeepSeek's servers, so it is billed
//! as tokens only. Fetch calls `POST /v1/tools/fetch`, which returns the page's
//! main text as Markdown and is billed per request.

use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::config::web::DeepseekConfig;

use crate::tools::BoxedFuture;

use super::{Backend, FetchedPage, Provider, ProviderError, SearchReply, Source, push_source};

type Result<T> = std::result::Result<T, ProviderError>;

/// The server-side tool that makes DeepSeek search on its own servers.
const SEARCH_TOOL: &str = "deepseek_web_search";

const SEARCH_SYSTEM: &str = "You are the web search backend of an autonomous agent. \
 Search the web for the question, then answer it. Be factual and specific: the caller sees only \
 your answer and the source list, not the pages. Keep the answer under 400 words. Answer in the \
 language of the question.";

pub struct DeepseekBackend {
    http: Client,
    base_url: String,
    api_key: String,
    model: String,
}

impl DeepseekBackend {
    pub fn new(http: Client, config: &DeepseekConfig) -> Self {
        Self {
            http,
            base_url: config.base_url.trim_end_matches('/').to_owned(),
            api_key: config.api_key.clone(),
            model: config.model.clone(),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base_url)
    }
}

impl Backend for DeepseekBackend {
    fn provider(&self) -> Provider {
        Provider::Deepseek
    }

    fn search<'a>(&'a self, query: &'a str, deep: bool) -> BoxedFuture<'a, Result<SearchReply>> {
        Box::pin(async move {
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

            let value = super::post_json(
                &self.http,
                &self.url("/chat/completions"),
                &self.api_key,
                &body,
            )
            .await?;
            parse_search(&value)
        })
    }

    fn fetch<'a>(&'a self, url: &'a str) -> BoxedFuture<'a, Result<FetchedPage>> {
        Box::pin(async move {
            let value = super::post_json(
                &self.http,
                &self.url("/v1/tools/fetch"),
                &self.api_key,
                &json!({"url": url}),
            )
            .await?;
            let body: PageBody = serde_json::from_value(value).map_err(|error| {
                ProviderError::new(format!("reading the fetch response failed: {error}"))
            })?;
            FetchedPage::new(Provider::Deepseek, body.title, body.content)
        })
    }
}

/// What `/v1/tools/fetch` answers with: the page's text and, sometimes, a title.
#[derive(Debug, Default, Deserialize)]
struct PageBody {
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    content: String,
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

/// Read the answer, the sources and the query trail out of a Chat Completions reply.
fn parse_search(value: &Value) -> Result<SearchReply> {
    let reply: ChatReply = serde_json::from_value(value.clone()).map_err(|error| {
        ProviderError::new(format!("reading the search response failed: {error}"))
    })?;
    let choice = reply
        .choices
        .into_iter()
        .next()
        .ok_or_else(|| ProviderError::new("the search returned no choice"))?;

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
        provider: Provider::Deepseek,
        answer: choice.message.content.unwrap_or_default(),
        sources,
        queries,
        searches: reply.usage.server_tool_use.tool_search,
        finish_reason: choice.finish_reason,
    })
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

        assert_eq!(reply.provider.name(), "deepseek");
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
    fn a_reply_without_choices_is_an_error() {
        let error = parse_search(&json!({"choices": []})).unwrap_err();

        assert_eq!(error.message, "the search returned no choice");
    }

    #[test]
    fn an_empty_fetched_page_is_an_error() {
        let error = FetchedPage::new(Provider::Deepseek, None, "  \n ".to_owned()).unwrap_err();

        assert_eq!(
            error.message,
            "the page came back empty (scripts, a login wall, or a non-HTML resource?)"
        );
    }
}
