//! Bookkeeping for streamed message drafts the reader can stop.
//!
//! A draft is ephemeral: the channel shows it while the model writes, and the
//! `message` tool replaces it with the real message. When the channel offers a
//! stop button, the inbound side learns the reader pressed it. The registry is
//! where the two ends meet, keyed by a draft id this process hands out.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

/// One streamed draft: its id, and whether the reader asked for it to stop.
#[derive(Debug)]
pub struct DraftHandle {
    id: u32,
    stopped: AtomicBool,
}

impl DraftHandle {
    /// The id to send with the draft. Never zero, as the Bot API requires.
    pub fn id(&self) -> u32 {
        self.id
    }

    /// The reader pressed stop: no more previews, and the reply is not sent.
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Relaxed)
    }
}

/// The drafts in flight for one channel, and the ids they were given.
#[derive(Debug, Default)]
pub struct DraftRegistry {
    next: AtomicU32,
    live: Mutex<HashMap<u32, Arc<DraftHandle>>>,
}

impl DraftRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Hand out an id for a new draft. Ids are unique for the whole process,
    /// so a stop update names exactly one draft no matter which chat it came
    /// from.
    pub fn start(&self) -> Arc<DraftHandle> {
        let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
        let handle = Arc::new(DraftHandle {
            id,
            stopped: AtomicBool::new(false),
        });

        if let Ok(mut live) = self.live.lock() {
            live.insert(id, handle.clone());
        }

        handle
    }

    /// The reader pressed stop. `false` means the id was not a draft we are
    /// still showing (already sent, already stopped, or from another bot).
    pub fn stop(&self, id: u32) -> bool {
        let handle = self.live.lock().ok().and_then(|mut live| live.remove(&id));

        match handle {
            Some(handle) => {
                handle.stopped.store(true, Ordering::Relaxed);
                true
            }
            None => false,
        }
    }

    /// The draft is over: the real message went out, or the call failed.
    pub fn finish(&self, id: u32) {
        if let Ok(mut live) = self.live.lock() {
            live.remove(&id);
        }
    }

    /// How many drafts are still tracked; a leak here would grow without end.
    pub fn live_count(&self) -> usize {
        self.live.lock().map(|live| live.len()).unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_start_at_one_and_never_repeat() {
        let registry = DraftRegistry::new();

        assert_eq!(registry.start().id(), 1);
        assert_eq!(registry.start().id(), 2);
    }

    #[test]
    fn a_stopped_draft_says_so_and_leaves_the_registry() {
        let registry = DraftRegistry::new();
        let handle = registry.start();

        assert!(registry.stop(handle.id()));
        assert!(handle.is_stopped());
        assert_eq!(registry.live_count(), 0);
    }

    #[test]
    fn stopping_an_unknown_id_is_not_an_error() {
        let registry = DraftRegistry::new();

        assert!(!registry.stop(7));
    }

    #[test]
    fn finishing_a_draft_forgets_it() {
        let registry = DraftRegistry::new();
        let handle = registry.start();

        registry.finish(handle.id());

        assert_eq!(registry.live_count(), 0);
        assert!(!handle.is_stopped());
        assert!(!registry.stop(handle.id()), "the id is gone");
    }
}
