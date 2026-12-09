//! Shared Telegram Bot API client: base URL, token, and the response envelope.
//!
//! Both the inbound poller and the outbound sender talk through this, so the
//! token and the HTTP connection pool live in exactly one place.

use anyhow::{Context, Result, anyhow};
use reqwest::multipart::Form;
use serde::Deserialize;
use serde_json::Value;

const API_BASE: &str = "https://api.telegram.org";

pub struct TelegramClient {
    http: reqwest::Client,
    token: String,
    base: String,
}

impl TelegramClient {
    pub fn new(token: impl Into<String>) -> Self {
        Self::with_base(token, API_BASE)
    }

    /// Build a client against another Bot API origin. Tests point this at a
    /// local mock so no request leaves the machine.
    pub fn with_base(token: impl Into<String>, base: impl Into<String>) -> Self {
        Self {
            http: reqwest::Client::new(),
            token: token.into(),
            base: base.into(),
        }
    }

    fn url(&self, method: &str) -> String {
        format!("{}/bot{}/{}", self.base, self.token, method)
    }

    /// POST a method and return the raw body; only transport failures error.
    pub async fn post(&self, method: &str, body: &Value) -> Result<String> {
        self.http
            .post(self.url(method))
            .json(body)
            .send()
            .await
            .map_err(|error| {
                anyhow::Error::new(error.without_url())
                    .context(format!("calling telegram {method}"))
            })?
            .text()
            .await
            .map_err(|error| {
                anyhow::Error::new(error.without_url())
                    .context(format!("reading telegram {method} response"))
            })
    }

    /// POST a multipart method and return the raw body; only transport
    /// failures error.
    pub async fn post_file(&self, method: &str, form: Form) -> Result<String> {
        self.http
            .post(self.url(method))
            .multipart(form)
            .send()
            .await
            .map_err(|error| {
                anyhow::Error::new(error.without_url())
                    .context(format!("calling telegram {method}"))
            })?
            .text()
            .await
            .map_err(|error| {
                anyhow::Error::new(error.without_url())
                    .context(format!("reading telegram {method} response"))
            })
    }

    /// The bot's own account, as reported by `getMe`.
    pub async fn get_me(&self) -> Result<BotMe> {
        let body = self.get("getMe", &[]).await?;

        Envelope::<BotMe>::decode("getMe", &body)?
            .into_result("getMe")?
            .ok_or_else(|| anyhow!("telegram getMe returned no result"))
    }

    /// The bot's webhook status, as reported by `getWebhookInfo`.
    pub async fn get_webhook_info(&self) -> Result<WebhookInfo> {
        let body = self.get("getWebhookInfo", &[]).await?;

        Envelope::<WebhookInfo>::decode("getWebhookInfo", &body)?
            .into_result("getWebhookInfo")?
            .ok_or_else(|| anyhow!("telegram getWebhookInfo returned no result"))
    }

    /// Resolve a `file_id` to its server-side `file_path` (`getFile`).
    pub async fn get_file(&self, file_id: &str) -> Result<String> {
        let body = self
            .get("getFile", &[("file_id", file_id.to_string())])
            .await?;

        let result = Envelope::<FileResult>::decode("getFile", &body)?
            .into_result("getFile")?
            .ok_or_else(|| anyhow!("telegram getFile returned no result"))?;

        result
            .file_path
            .ok_or_else(|| anyhow!("telegram getFile returned no file_path"))
    }

    /// Expand a sticker set by its `set_name` (`getStickerSet`).
    pub async fn get_sticker_set(&self, name: &str) -> Result<StickerSet> {
        let body = self
            .get("getStickerSet", &[("name", name.to_string())])
            .await?;

        Envelope::<StickerSet>::decode("getStickerSet", &body)?
            .into_result("getStickerSet")?
            .ok_or_else(|| anyhow!("telegram getStickerSet returned no result"))
    }

    /// Download a file's bytes from the `/file/bot<token>/<file_path>` route.
    pub async fn download_file(&self, file_path: &str) -> Result<Vec<u8>> {
        let url = format!("{}/file/bot{}/{file_path}", self.base, self.token);

        let response = self.http.get(&url).send().await.map_err(|error| {
            anyhow::Error::new(error.without_url()).context("downloading telegram file")
        })?;

        let status = response.status();
        if !status.is_success() {
            return Err(anyhow!("downloading telegram file: {status}"));
        }

        response
            .bytes()
            .await
            .map(|bytes| bytes.to_vec())
            .map_err(|error| {
                anyhow::Error::new(error.without_url()).context("reading telegram file")
            })
    }

    /// GET a method with query parameters and return the raw body.
    pub async fn get(&self, method: &str, query: &[(&str, String)]) -> Result<String> {
        self.http
            .get(self.url(method))
            .query(query)
            .send()
            .await
            .map_err(|error| {
                anyhow::Error::new(error.without_url())
                    .context(format!("calling telegram {method}"))
            })?
            .text()
            .await
            .map_err(|error| {
                anyhow::Error::new(error.without_url())
                    .context(format!("reading telegram {method} response"))
            })
    }
}

/// The bot's own account and global settings, as reported by `getMe`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct BotMe {
    pub id: i64,
    pub username: Option<String>,
    /// Whether the bot may be added to groups.
    #[serde(default)]
    pub can_join_groups: bool,
    /// `true` when privacy mode is disabled, i.e. the bot reads all group
    /// messages (not just mentions / replies / commands).
    #[serde(default)]
    pub can_read_all_group_messages: bool,
    /// Whether forum-topic mode (threaded conversations) is enabled.
    #[serde(default)]
    pub has_topics_enabled: bool,
    /// Whether users may create and delete topics in private chats.
    #[serde(default)]
    pub allows_users_to_create_topics: bool,
}

/// The bot's webhook status, as reported by `getWebhookInfo`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct WebhookInfo {
    /// The webhook URL, empty when no webhook is set up.
    #[serde(default)]
    pub url: String,
}

/// A sticker set, as `getStickerSet` describes it.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct StickerSet {
    pub name: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub stickers: Vec<SetSticker>,
}

/// One sticker of a set. Only the fields the library needs are read: the file
/// handles, the author's emoji, and the kind (static webp, animated tgs, video
/// webm).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct SetSticker {
    pub file_id: String,
    pub file_unique_id: String,
    #[serde(default)]
    pub emoji: Option<String>,
    #[serde(default)]
    pub is_animated: bool,
    #[serde(default)]
    pub is_video: bool,
}

/// The `getFile` result: a server-side path to download from.
#[derive(Debug, Deserialize)]
struct FileResult {
    file_path: Option<String>,
}

/// The `{ ok, description, result }` envelope every Bot API method returns.
#[derive(Debug, Deserialize)]
pub struct Envelope<T> {
    pub ok: bool,
    pub description: Option<String>,
    pub result: Option<T>,
}

impl<T: for<'de> Deserialize<'de>> Envelope<T> {
    pub fn decode(method: &str, body: &str) -> Result<Self> {
        serde_json::from_str(body).with_context(|| format!("decoding telegram {method} response"))
    }

    /// Reject an `ok: false` response; the payload (if any) is the caller's.
    pub fn into_result(self, method: &str) -> Result<Option<T>> {
        if !self.ok {
            return Err(anyhow!(
                "telegram {method} failed: {}",
                self.description
                    .unwrap_or_else(|| "unknown error".to_string())
            ));
        }

        Ok(self.result)
    }
}
