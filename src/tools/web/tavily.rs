//! The Tavily side of the web tools.
//!
//! `POST /search` returns ranked results plus an optional LLM answer, and
//! `POST /extract` returns one page's main text as Markdown. Both spend API
//! credits (one per basic search, one per five basic extractions) out of the
//! 1,000 a month the free plan carries, which is why `[web].order` puts Tavily
//! first by default.

use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::config::web::TavilyConfig;

use crate::tools::BoxedFuture;

use super::{
    Backend, FetchedPage, Provider, ProviderError, SearchReply, Source, host_of, push_source,
};

type Result<T> = std::result::Result<T, ProviderError>;

pub struct TavilyBackend {
    http: Client,
    base_url: String,
    api_key: String,
    search_depth: String,
    extract_depth: String,
    answer: Answer,
    max_results: usize,
}

impl TavilyBackend {
    pub fn new(http: Client, config: &TavilyConfig, max_results: usize) -> Self {
        Self {
            http,
            base_url: config.base_url.trim_end_matches('/').to_owned(),
            api_key: config.api_key.clone(),
            search_depth: config.search_depth.clone(),
            extract_depth: config.extract_depth.clone(),
            answer: Answer::parse(&config.answer).unwrap_or_default(),
            max_results,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base_url)
    }
}

/// How much of an answer the search asks Tavily to write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Answer {
    Off,
    #[default]
    Basic,
    Advanced,
}

impl Answer {
    fn parse(name: &str) -> Option<Self> {
        match name {
            "off" => Some(Self::Off),
            "basic" => Some(Self::Basic),
            "advanced" => Some(Self::Advanced),
            _ => None,
        }
    }

    fn value(self) -> Value {
        match self {
            Self::Off => json!(false),
            Self::Basic => json!("basic"),
            Self::Advanced => json!("advanced"),
        }
    }
}

impl Backend for TavilyBackend {
    fn provider(&self) -> Provider {
        Provider::Tavily
    }

    fn search<'a>(&'a self, query: &'a str, deep: bool) -> BoxedFuture<'a, Result<SearchReply>> {
        Box::pin(async move {
            let body = json!({
                "query": query,
                // `advanced` costs two credits and returns longer snippets than
                // `basic`; a deep search asks for it regardless of the config.
                "search_depth": if deep { "advanced" } else { self.search_depth.as_str() },
                "max_results": self.max_results,
                "include_answer": self.answer.value(),
                "include_published_date": true,
            });

            let value =
                super::post_json(&self.http, &self.url("/search"), &self.api_key, &body).await?;
            parse_search(&value, query)
        })
    }

    fn fetch<'a>(&'a self, url: &'a str) -> BoxedFuture<'a, Result<FetchedPage>> {
        Box::pin(async move {
            let body = json!({
                "urls": [url],
                "extract_depth": self.extract_depth,
                "format": "markdown",
            });

            let value =
                super::post_json(&self.http, &self.url("/extract"), &self.api_key, &body).await?;
            parse_extract(&value)
        })
    }
}

#[derive(Debug, Default, Deserialize)]
struct SearchResponse {
    #[serde(default)]
    answer: Option<String>,
    #[serde(default)]
    results: Vec<SearchResult>,
}

#[derive(Debug, Default, Deserialize)]
struct SearchResult {
    #[serde(default)]
    url: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    content: String,
    #[serde(default)]
    published_date: Option<String>,
}

fn parse_search(value: &Value, query: &str) -> Result<SearchReply> {
    let response: SearchResponse = serde_json::from_value(value.clone()).map_err(|error| {
        ProviderError::new(format!("reading the search response failed: {error}"))
    })?;

    let mut sources: Vec<Source> = Vec::new();
    for result in response.results {
        if result.url.trim().is_empty() {
            continue;
        }
        let site_name = host_of(&result.url);
        push_source(
            &mut sources,
            Source {
                url: result.url,
                title: result.title,
                snippet: result.content,
                site_name,
                published_at: result.published_date,
            },
        );
    }

    Ok(SearchReply {
        provider: Provider::Tavily,
        answer: response.answer.unwrap_or_default(),
        sources,
        queries: vec![query.to_owned()],
        // Tavily only answers after searching, so there is always one search.
        searches: 1,
        finish_reason: None,
    })
}

#[derive(Debug, Default, Deserialize)]
struct ExtractResponse {
    #[serde(default)]
    results: Vec<Extracted>,
    #[serde(default)]
    failed_results: Vec<ExtractFailure>,
}

#[derive(Debug, Default, Deserialize)]
struct Extracted {
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    raw_content: String,
}

#[derive(Debug, Default, Deserialize)]
struct ExtractFailure {
    #[serde(default)]
    error: String,
}

fn parse_extract(value: &Value) -> Result<FetchedPage> {
    let response: ExtractResponse = serde_json::from_value(value.clone()).map_err(|error| {
        ProviderError::new(format!("reading the extract response failed: {error}"))
    })?;

    // HTTP 200 does not mean success: an unreadable page lands in
    // `failed_results` and `results` comes back empty.
    let ExtractResponse {
        results,
        failed_results,
    } = response;
    let page = results
        .into_iter()
        .find(|page| !page.raw_content.trim().is_empty())
        .ok_or_else(|| {
            let reason = failed_results
                .first()
                .map(|failure| failure.error.clone())
                .filter(|error| !error.trim().is_empty())
                .unwrap_or_else(|| "no content was extracted".to_owned());
            ProviderError::new(format!("tavily could not extract the page: {reason}"))
        })?;

    FetchedPage::new(Provider::Tavily, page.title, page.raw_content)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn search_body() -> Value {
        json!({
            "query": "rust 1.85",
            "answer": "Rust 1.85 shipped the 2024 edition.",
            "results": [
                {
                    "title": "Announcing Rust 1.85.0",
                    "url": "https://blog.rust-lang.org/2025/02/20/Rust-1.85.0/",
                    "content": "The Rust team is happy to announce a new version.\n\nThis release stabilizes edition 2024.",
                    "score": 0.97,
                    "published_date": "Thu, 20 Feb 2025 00:00:00 GMT"
                },
                {
                    "title": "",
                    "url": "https://blog.rust-lang.org/2025/02/20/Rust-1.85.0/#notes",
                    "content": "Edition 2024 is now stable.",
                    "score": 0.81,
                    "published_date": null
                },
                {
                    "title": "Rust 2024 edition guide",
                    "url": "https://doc.rust-lang.org/edition-guide/rust-2024/",
                    "content": "",
                    "score": 0.7
                }
            ]
        })
    }

    #[test]
    fn a_search_maps_results_onto_the_shared_source_list() {
        let reply = parse_search(&search_body(), "rust 1.85").expect("the fixture must parse");

        assert_eq!(reply.provider.name(), "tavily");
        assert_eq!(reply.answer, "Rust 1.85 shipped the 2024 edition.");
        assert_eq!(reply.queries, vec!["rust 1.85"]);
        assert_eq!(reply.searches, 1);
        // The fragment-only duplicate folded into the first page.
        assert_eq!(reply.sources.len(), 2);
        assert_eq!(reply.sources[0].site_name, "blog.rust-lang.org");
        assert_eq!(
            reply.sources[0].published_at.as_deref(),
            Some("Thu, 20 Feb 2025 00:00:00 GMT")
        );
        assert_eq!(reply.sources[1].site_name, "doc.rust-lang.org");
    }

    #[test]
    fn an_extract_returns_the_page_text_and_survives_a_missing_title() {
        let page = parse_extract(&json!({
            "results": [{"url": "https://example.com/a", "raw_content": "# Body\n\nText."}],
            "failed_results": []
        }))
        .expect("the fixture must parse");

        assert_eq!(page.title, None);
        assert_eq!(page.content, "# Body\n\nText.");
        assert_eq!(page.provider.name(), "tavily");
    }

    #[test]
    fn a_failed_extraction_reports_why() {
        let error = parse_extract(&json!({
            "results": [],
            "failed_results": [{"url": "https://example.com/a", "error": "404 Not Found"}]
        }))
        .unwrap_err();

        assert_eq!(
            error.message,
            "tavily could not extract the page: 404 Not Found"
        );
        assert!(!error.exhausted);
    }

    #[test]
    fn the_answer_mode_maps_onto_the_wire_format() {
        assert_eq!(Answer::parse("off").expect("off").value(), json!(false));
        assert_eq!(
            Answer::parse("basic").expect("basic").value(),
            json!("basic")
        );
        assert_eq!(
            Answer::parse("advanced").expect("advanced").value(),
            json!("advanced")
        );
        assert_eq!(Answer::parse("deep"), None);
    }
}
