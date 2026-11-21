//! Fetching inbound QQ attachments.
//!
//! QQ describes an attachment by a short-lived CDN URL rather than a stable
//! file id, so the URL is the handle. That makes it attacker-supplied input:
//! every URL is checked against the platform CDN hosts before the request
//! goes out, and each redirect is re-checked.

use anyhow::{Context, Result, anyhow, bail};
use reqwest::Url;

use crate::event::MediaHandle;
use crate::media::{BoxedFetchFuture, MEDIA_MAX_BYTES, MediaFetcher};

/// The hosts QQ serves attachments from. Suffix-matched on a dot boundary, so
/// `multimedia.nt.qq.com.cn` and `gchat.qpic.cn` both pass while `evilqq.com`
/// does not.
const ALLOWED_HOSTS: [&str; 4] = ["qq.com", "qq.com.cn", "qpic.cn", "gtimg.com"];

/// How many CDN redirects one download may take.
const MAX_REDIRECTS: usize = 3;

pub struct QqbotMediaFetcher {
    http: reqwest::Client,
}

impl QqbotMediaFetcher {
    pub fn new() -> Self {
        Self { http: client() }
    }
}

impl Default for QqbotMediaFetcher {
    fn default() -> Self {
        Self::new()
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::custom(|attempt| {
            if attempt.previous().len() >= MAX_REDIRECTS {
                attempt.stop()
            } else if checked_url(attempt.url().as_str()).is_ok() {
                attempt.follow()
            } else {
                attempt.stop()
            }
        }))
        .build()
        .expect("building the qq media http client")
}

impl MediaFetcher for QqbotMediaFetcher {
    fn fetch<'a>(&'a self, handle: &MediaHandle) -> BoxedFetchFuture<'a, Result<Vec<u8>>> {
        let raw = handle.0.clone();

        Box::pin(async move {
            let url = checked_url(&raw)?;
            let host = url.host_str().unwrap_or_default().to_string();

            let response = self
                .http
                .get(url)
                .send()
                .await
                .with_context(|| format!("fetching qq media from `{host}`"))?;

            let status = response.status();

            if !status.is_success() {
                bail!("qq media from `{host}` returned {status}");
            }

            if let Some(length) = response.content_length()
                && length > MEDIA_MAX_BYTES as u64
            {
                bail!("qq media from `{host}` is {length} bytes (cap {MEDIA_MAX_BYTES})");
            }

            let bytes = response
                .bytes()
                .await
                .with_context(|| format!("reading qq media from `{host}`"))?;

            if bytes.len() > MEDIA_MAX_BYTES {
                bail!(
                    "qq media from `{host}` is {} bytes (cap {MEDIA_MAX_BYTES})",
                    bytes.len()
                );
            }

            Ok(bytes.to_vec())
        })
    }
}

/// Accept only https URLs on a QQ CDN host.
fn checked_url(raw: &str) -> Result<Url> {
    let url = Url::parse(raw).map_err(|error| anyhow!("invalid qq media url: {error}"))?;

    if url.scheme() != "https" {
        bail!("qq media url is not https: {url}");
    }

    let host = url
        .host_str()
        .ok_or_else(|| anyhow!("qq media url has no host: {url}"))?;

    if !allows(host) {
        bail!("qq media host `{host}` is not a QQ CDN");
    }

    Ok(url)
}

fn allows(host: &str) -> bool {
    let host = host.to_ascii_lowercase();

    ALLOWED_HOSTS
        .iter()
        .any(|allowed| host == *allowed || host.ends_with(&format!(".{allowed}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cdn_url_is_accepted() {
        assert!(checked_url("https://multimedia.nt.qq.com.cn/download?fileid=1").is_ok());
        assert!(checked_url("https://gchat.qpic.cn/gchatpic_new/1/2").is_ok());
    }

    #[test]
    fn plain_http_is_rejected() {
        let error = checked_url("http://gchat.qpic.cn/x.png").unwrap_err();

        assert_eq!(
            error.to_string(),
            "qq media url is not https: http://gchat.qpic.cn/x.png",
        );
    }

    #[test]
    fn a_lookalike_host_is_rejected() {
        let error = checked_url("https://evilqq.com/x.png").unwrap_err();

        assert_eq!(
            error.to_string(),
            "qq media host `evilqq.com` is not a QQ CDN"
        );
    }

    #[test]
    fn an_ip_host_is_rejected() {
        let error = checked_url("https://127.0.0.1/x.png").unwrap_err();

        assert_eq!(
            error.to_string(),
            "qq media host `127.0.0.1` is not a QQ CDN"
        );
    }
}
