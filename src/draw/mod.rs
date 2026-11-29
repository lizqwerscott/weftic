//! Drawing: ComfyUI in, images on disk out.
//!
//! The plan this follows is `docs/draw-implementation.md`; the pieces land in
//! this order: client (here), workflow registry, scheduler, tools.

pub mod comfy;
pub mod health;
pub mod images;
pub mod scheduler;
pub mod workflow;

#[cfg(test)]
mod e2e;
