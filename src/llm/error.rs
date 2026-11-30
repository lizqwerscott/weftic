//! One error type for the model layer.

use std::fmt;

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// A failed model call, kept flat so callers can classify it without
/// downcasting: retry a 429, park a 401, surface a 400 to the user.
#[derive(Debug)]
pub enum Error {
    /// A local file could not be read.
    Io(String),
    /// Configuration is missing or invalid.
    Config(String),
    /// A request we built ourselves is not acceptable.
    Invalid(String),
    /// A response we could not parse.
    Decode(String),
    /// The connection failed; worth retrying.
    Transport(String),
    /// The stream broke after it started; worth retrying.
    Stream(String),
    /// The provider answered with an error.
    Api(ApiFailure),
}

/// The provider's rejection, with the fields we need to classify it.
#[derive(Debug, Clone)]
pub struct ApiFailure {
    pub status: Option<u16>,
    pub code: Option<String>,
    pub message: String,
}

impl Error {
    pub fn api(status: Option<u16>, code: Option<String>, message: impl Into<String>) -> Self {
        Error::Api(ApiFailure {
            status,
            code,
            message: message.into(),
        })
    }

    pub fn config(message: impl Into<String>) -> Self {
        Error::Config(message.into())
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Error::Invalid(message.into())
    }

    pub fn decode(message: impl Into<String>) -> Self {
        Error::Decode(message.into())
    }

    pub fn stream(message: impl Into<String>) -> Self {
        Error::Stream(message.into())
    }

    /// Whether repeating the same request may succeed.
    pub fn is_retryable(&self) -> bool {
        match self {
            Error::Transport(_) | Error::Stream(_) => true,
            Error::Api(failure) => match failure.status {
                // The HTTP layer below already retried a 429 — honouring the
                // provider's `Retry-After` — before handing this error over.
                // Retrying here would ignore that wait and multiply the requests.
                Some(429) => false,
                Some(status) => status == 408 || status >= 500,
                // No status means the provider failed the response mid-stream
                // and named a reason. Only its transient classes are worth
                // repeating; a bad prompt or image fails the same way again.
                None => failure.code.as_deref().is_none_or(transient_code),
            },
            Error::Io(_) | Error::Config(_) | Error::Invalid(_) | Error::Decode(_) => false,
        }
    }

    /// Shorthand used by the retry loop.
    pub fn retryable(&self) -> bool {
        self.is_retryable()
    }

    pub fn status(&self) -> Option<u16> {
        match self {
            Error::Api(failure) => failure.status,
            _ => None,
        }
    }

    /// Credentials were rejected; retrying cannot help.
    pub fn is_auth(&self) -> bool {
        matches!(self.status(), Some(401) | Some(403))
    }

    /// The provider's raw message, when it gave one.
    pub fn provider_message(&self) -> Option<&str> {
        match self {
            Error::Api(failure) => Some(&failure.message),
            _ => None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(message) => write!(f, "io error: {message}"),
            Error::Config(message) => write!(f, "config error: {message}"),
            Error::Invalid(message) => write!(f, "invalid request: {message}"),
            Error::Decode(message) => write!(f, "decode error: {message}"),
            Error::Transport(message) => write!(f, "transport error: {message}"),
            Error::Stream(message) => write!(f, "stream error: {message}"),
            Error::Api(failure) => match (failure.status, failure.code.as_deref()) {
                (Some(status), Some(code)) => {
                    write!(f, "api error {status} (code {code}): {}", failure.message)
                }
                (Some(status), None) => {
                    write!(f, "api error {status}: {}", failure.message)
                }
                (None, Some(code)) => write!(f, "api error (code {code}): {}", failure.message),
                (None, None) => write!(f, "api error: {}", failure.message),
            },
        }
    }
}

impl std::error::Error for Error {}

/// Provider error codes that name a transient condition: the service itself
/// failed or asked us to slow down, rather than a defect in the request.
fn transient_code(code: &str) -> bool {
    matches!(
        code,
        "server_error" | "rate_limit_exceeded" | "vector_store_timeout"
    )
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Error::decode(error.to_string())
    }
}

fn truncate(text: &str, limit: usize) -> &str {
    match text.char_indices().nth(limit) {
        Some((index, _)) => &text[..index],
        None => text,
    }
}

impl From<async_openai::error::OpenAIError> for Error {
    fn from(error: async_openai::error::OpenAIError) -> Self {
        use async_openai::error::OpenAIError;

        match error {
            OpenAIError::ApiError(response) => Error::api(
                Some(response.status_code.as_u16()),
                // `code` is the machine-readable id; some providers put it in
                // `type` instead, and losing it would erase the retry class.
                response
                    .api_error
                    .code
                    .clone()
                    .or_else(|| response.api_error.r#type.clone()),
                response.api_error.message,
            ),
            OpenAIError::Reqwest(error) => {
                if error.is_timeout() || error.is_connect() || error.is_request() {
                    Error::Transport(error.to_string())
                } else {
                    Error::Stream(error.to_string())
                }
            }
            OpenAIError::StreamError(error) => Error::Stream(error.to_string()),
            OpenAIError::JSONDeserialize(error, body) => {
                Error::decode(format!("{error}; body: {}", truncate(&body, 400)))
            }
            OpenAIError::FileSaveError(message)
            | OpenAIError::FileReadError(message)
            | OpenAIError::InvalidArgument(message) => Error::Invalid(message),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn api(status: Option<u16>, code: Option<&str>) -> Error {
        Error::api(status, code.map(str::to_string), "provider said no")
    }

    #[test]
    fn a_rate_limited_request_is_left_to_the_http_layer() {
        // The HTTP layer below already retried it, honouring `Retry-After`.
        assert!(!api(Some(429), Some("insufficient_quota")).is_retryable());
        assert!(!api(Some(429), None).is_retryable());
    }

    #[test]
    fn a_failed_response_is_retried_only_for_transient_codes() {
        assert!(api(None, Some("server_error")).is_retryable());
        assert!(api(None, Some("rate_limit_exceeded")).is_retryable());
        assert!(!api(None, Some("invalid_prompt")).is_retryable());
        assert!(!api(None, Some("invalid_image")).is_retryable());
        assert!(!api(None, Some("something_new")).is_retryable());
        assert!(
            api(None, None).is_retryable(),
            "an unexplained failure may be a fluke"
        );
    }

    #[test]
    fn server_errors_and_timeouts_are_retried_but_rejections_are_not() {
        assert!(api(Some(503), None).is_retryable());
        assert!(api(Some(408), None).is_retryable());
        assert!(!api(Some(400), None).is_retryable());
        assert!(!api(Some(401), None).is_retryable());
    }
}
