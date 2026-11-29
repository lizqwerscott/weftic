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
                Some(status) => status == 408 || status == 429 || status >= 500,
                None => true,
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

impl From<async_openai::error::OpenAIError> for Error {
    fn from(error: async_openai::error::OpenAIError) -> Self {
        use async_openai::error::OpenAIError;

        match error {
            OpenAIError::ApiError(response) => Error::api(
                Some(response.status_code.as_u16()),
                response.api_error.code.clone(),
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
