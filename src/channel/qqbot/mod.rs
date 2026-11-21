//! The QQ official-bot channel: gateway, REST, and the channel plumbing.
//!
//! The wire protocol is the official one; docs/qqbot-channel-research.md
//! records where each behavior comes from and what it deliberately leaves out.
//!
//! - `token`: app access token with an early refresh.
//! - `api`: the REST endpoints this channel uses.
//! - `gateway`: the WebSocket session and its reconnect loop.
//! - `msgid`: the passive-reply window, per inbound message.
//! - `media`: downloading inbound attachments (URL handles, CDN-checked).
//! - `adapter` / `send` / `inbound` / `runtime`: the
//!   channel ports.

pub mod adapter;
pub mod api;
pub mod gateway;
pub mod inbound;
pub mod media;
pub mod msgid;
pub mod runtime;
pub mod send;
pub mod token;
