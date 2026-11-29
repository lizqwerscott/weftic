//! The model layer: chat types, one error type and the wire transports.
//!
//! Everything above this module (engine, session, ticket) speaks
//! [`ChatRequest`] / [`ChatStreamEvent`]; only [`transport`] knows about
//! OpenAI-shaped JSON.

pub mod error;
pub mod files;
pub mod transport;
pub mod types;

pub use error::{ApiFailure, Error, Result};
pub use transport::{Api, Transport};
pub use types::*;

use std::pin::Pin;

use futures::Stream;

/// A streamed completion: chunks until the provider stops.
pub type ChatEventStream<'a> = Pin<Box<dyn Stream<Item = Result<ChatStreamEvent>> + Send + 'a>>;
