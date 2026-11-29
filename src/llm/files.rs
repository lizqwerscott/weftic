//! The provider's file store (DeepSeek Files API).
//!
//! An image can ride in a Responses request as `file_id` instead of a base64
//! payload: the upload happens once, and every later request names it in a few
//! bytes. `async-openai`'s `files()` only speaks OpenAI's purposes
//! (`fine-tune`, `assistants`, `vision`, `batch`), while this API requires
//! `user_data` for a picture, so the multipart call is made here directly.

use reqwest::multipart::{Form, Part};
use serde::Deserialize;

use super::error::{Error, Result};

/// Pictures are user data, not something to be recognised or laid out.
pub const FILES_PURPOSE: &str = "user_data";

/// A handle on the provider's file endpoints.
#[derive(Debug, Clone)]
pub struct FilesClient {
    http: reqwest::Client,
    base_url: String,
    api_key: Option<String>,
}

/// What an upload answered with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadedFile {
    pub id: String,
    pub bytes: i64,
    pub expires_at: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct FileObject {
    id: String,
    #[serde(default)]
    bytes: i64,
    #[serde(default)]
    expires_at: Option<i64>,
}

impl FilesClient {
    pub fn new(base_url: impl Into<String>, api_key: Option<String>) -> Self {
        let base_url = base_url.into();
        Self {
            http: reqwest::Client::new(),
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key,
        }
    }

    /// Upload one picture. The API reads `purpose` before the bytes, so the
    /// field has to come first in the multipart body; no `expires_after` is
    /// sent, which is what makes the upload permanent.
    pub async fn upload(&self, name: &str, mime: &str, bytes: &[u8]) -> Result<UploadedFile> {
        let part = Part::bytes(bytes.to_vec())
            .file_name(name.to_string())
            .mime_str(mime)
            .map_err(|error| Error::invalid(format!("{mime} is not a valid file mime: {error}")))?;
        let form = Form::new()
            .text("purpose", FILES_PURPOSE)
            .part("file", part);
        let response = self
            .request(reqwest::Method::POST, "/files")?
            .multipart(form)
            .send()
            .await
            .map_err(transport)?;
        let status = response.status();
        let body = response.text().await.map_err(transport)?;
        if !status.is_success() {
            return Err(api_error(status, &body));
        }
        let file: FileObject = serde_json::from_str(&body).map_err(|error| {
            Error::decode(format!(
                "unexpected file upload response: {error}; body: {}",
                head(&body, 400)
            ))
        })?;
        Ok(UploadedFile {
            id: file.id,
            bytes: file.bytes,
            expires_at: file.expires_at,
        })
    }

    /// Forget an upload. A missing file is not an error: the goal is that the
    /// provider no longer holds it.
    pub async fn delete(&self, file_id: &str) -> Result<()> {
        let response = self
            .request(reqwest::Method::DELETE, &format!("/files/{file_id}"))?
            .send()
            .await
            .map_err(transport)?;
        let status = response.status();
        let body = response.text().await.map_err(transport)?;
        if status.is_success() || status == reqwest::StatusCode::NOT_FOUND {
            return Ok(());
        }
        Err(api_error(status, &body))
    }

    fn request(&self, method: reqwest::Method, path: &str) -> Result<reqwest::RequestBuilder> {
        let url = format!("{}{path}", self.base_url);
        let mut request = self.http.request(method, &url);
        if let Some(api_key) = &self.api_key {
            request = request.bearer_auth(api_key);
        }
        Ok(request)
    }
}

fn transport(error: reqwest::Error) -> Error {
    if error.is_timeout() || error.is_connect() || error.is_request() {
        Error::Transport(error.to_string())
    } else {
        Error::Stream(error.to_string())
    }
}

/// The provider's rejection. `code` is either a number or a string depending on
/// the endpoint, so it is read as a value and rendered.
fn api_error(status: reqwest::StatusCode, body: &str) -> Error {
    #[derive(Deserialize)]
    struct Envelope {
        error: Option<Failure>,
    }

    #[derive(Deserialize)]
    struct Failure {
        message: Option<String>,
        code: Option<serde_json::Value>,
    }

    match serde_json::from_str::<Envelope>(body) {
        Ok(Envelope {
            error: Some(failure),
        }) => Error::api(
            Some(status.as_u16()),
            failure.code.map(|code| match code {
                serde_json::Value::String(text) => text,
                other => other.to_string(),
            }),
            failure
                .message
                .unwrap_or_else(|| format!("file request failed with {status}")),
        ),
        _ => Error::api(
            Some(status.as_u16()),
            None,
            format!("file request failed with {status}: {}", head(body, 400)),
        ),
    }
}

fn head(text: &str, limit: usize) -> &str {
    match text.char_indices().nth(limit) {
        Some((index, _)) => &text[..index],
        None => text,
    }
}
