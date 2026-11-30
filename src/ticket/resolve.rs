//! Deterministic Thread resolution for an inbound Trigger.
//!
//! The resolver only creates a Thread for source-defined streams (GitHub, mail).
//! Reply chains without a known parent stay unresolved and go to the Router.

use anyhow::{Result, bail};

use crate::database::Database;
use crate::ticket::{Thread, Trigger, source_thread_id};

/// The result of resolving one Trigger against stored message refs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ThreadResolution {
    Known { thread_id: String },
    Unresolved { reason: UnresolvedReason },
}

impl ThreadResolution {
    pub fn thread_id(&self) -> Option<&str> {
        match self {
            Self::Known { thread_id } => Some(thread_id),
            Self::Unresolved { .. } => None,
        }
    }

    pub fn is_known(&self) -> bool {
        self.thread_id().is_some()
    }
}

/// Why a reply chain could not be attached to a Thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnresolvedReason {
    /// The Trigger neither replies to nor quotes anything.
    NoParent,
    /// A parent message id was given, but no message ref stored it.
    ParentMissing { parent: String },
    /// The parent is known, but it is itself unresolved.
    ParentUnresolved { parent: String },
}

impl UnresolvedReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::NoParent => "no_parent",
            Self::ParentMissing { .. } => "parent_missing",
            Self::ParentUnresolved { .. } => "parent_unresolved",
        }
    }
}

impl Database {
    /// Resolve a Trigger to a Thread, creating a source-defined Thread when needed.
    ///
    /// A reply-chain Thread is never created here: an unknown parent leaves the
    /// Trigger unresolved for the Router to attach or dispatch.
    pub async fn resolve_thread(&self, trigger: &Trigger) -> Result<ThreadResolution> {
        if matches!(trigger.source.as_str(), "github" | "email")
            && let Some(external_id) = trigger.source_thread_id.as_deref()
        {
            return self.ensure_source_thread(trigger, external_id).await;
        }

        let mut saw_parent = false;
        let mut missing = None;
        for parent in [&trigger.reply_to, &trigger.quote_of].into_iter().flatten() {
            saw_parent = true;
            let Some(reference) = self
                .lookup_message_ref(&trigger.conversation_id, parent)
                .await?
            else {
                missing.get_or_insert_with(|| parent.clone());
                continue;
            };
            return match reference.thread_id {
                Some(thread_id) => Ok(ThreadResolution::Known { thread_id }),
                None => Ok(ThreadResolution::Unresolved {
                    reason: UnresolvedReason::ParentUnresolved {
                        parent: parent.clone(),
                    },
                }),
            };
        }

        let reason = if !saw_parent {
            UnresolvedReason::NoParent
        } else {
            UnresolvedReason::ParentMissing {
                parent: missing.unwrap_or_default(),
            }
        };
        Ok(ThreadResolution::Unresolved { reason })
    }

    /// The Thread a reply (or quote) points at, when the parent already belongs
    /// to one. This is the gate's cheap question: it never creates a Thread and
    /// never cares why a parent is unresolved.
    pub async fn reply_thread(
        &self,
        conversation_id: &str,
        reply_to: Option<&str>,
        quote_of: Option<&str>,
    ) -> Result<Option<String>> {
        for parent in [reply_to, quote_of].into_iter().flatten() {
            if let Some(reference) = self.lookup_message_ref(conversation_id, parent).await? {
                // Match resolve_thread: the first parent that exists decides,
                // even when it has no thread yet. Falling through to quote_of
                // here made the gate admit a message the Router later saw as
                // unresolved.
                return Ok(reference.thread_id);
            }
        }
        Ok(None)
    }

    async fn ensure_source_thread(
        &self,
        trigger: &Trigger,
        external_id: &str,
    ) -> Result<ThreadResolution> {
        if let Some(thread) = self
            .thread_by_source(&trigger.conversation_id, &trigger.source, external_id)
            .await?
        {
            return Ok(ThreadResolution::Known {
                thread_id: thread.id,
            });
        }

        let Some(conversation) = self.load_conversation(&trigger.conversation_id).await? else {
            bail!(
                "trigger {} names conversation {} which does not exist",
                trigger.id,
                trigger.conversation_id
            );
        };
        let id = source_thread_id(&trigger.conversation_id, external_id);
        let thread = Thread::source_thread(
            id.clone(),
            &conversation,
            trigger.source.clone(),
            external_id,
            trigger.at,
        )?;
        self.save_thread(&thread).await?;
        Ok(ThreadResolution::Known { thread_id: id })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Conversation, ConversationKind, MessageDirection, MessageRef, Thread, TriggerDraft,
        TriggerKind,
    };

    async fn setup() -> Database {
        let db = Database::in_memory().await.unwrap();
        let conversation = Conversation::new(
            "c1",
            "telegram",
            "bot",
            "-100",
            ConversationKind::Group,
            "chat:-100",
            1,
        )
        .unwrap();
        db.save_conversation(&conversation).await.unwrap();
        let thread = Thread::reply_chain("t1", &conversation, "telegram", "root", 2).unwrap();
        db.save_thread(&thread).await.unwrap();
        db.save_message_ref(
            &MessageRef::new("c1", "10", MessageDirection::Inbound, 2)
                .unwrap()
                .in_thread("t1"),
        )
        .await
        .unwrap();
        db.save_message_ref(&MessageRef::new("c1", "11", MessageDirection::Inbound, 3).unwrap())
            .await
            .unwrap();
        db
    }

    fn trigger() -> Trigger {
        Trigger::new(TriggerDraft::new(
            "tr-1",
            "c1",
            "chat:-100",
            "telegram",
            TriggerKind::Observe,
            10,
        ))
        .unwrap()
    }

    #[tokio::test]
    async fn a_reply_to_a_known_message_returns_its_thread() {
        let db = setup().await;
        let mut trigger = trigger();
        trigger.reply_to = Some("10".to_string());
        assert_eq!(
            db.resolve_thread(&trigger).await.unwrap(),
            ThreadResolution::Known {
                thread_id: "t1".to_string()
            }
        );
    }

    #[tokio::test]
    async fn a_reply_reports_the_parent_thread_without_creating_one() {
        let db = setup().await;

        assert_eq!(
            db.reply_thread("c1", Some("10"), None).await.unwrap(),
            Some("t1".to_string())
        );
        assert_eq!(db.reply_thread("c1", Some("11"), None).await.unwrap(), None);
        assert_eq!(
            db.reply_thread("c1", Some("11"), Some("10")).await.unwrap(),
            None
        );
        assert_eq!(
            db.reply_thread("c1", Some("missing"), None).await.unwrap(),
            None
        );
        assert_eq!(
            db.reply_thread("c1", None, Some("10")).await.unwrap(),
            Some("t1".to_string())
        );
    }

    #[tokio::test]
    async fn a_missing_reply_falls_through_to_a_known_quote() {
        let db = setup().await;
        let mut trigger = trigger();
        trigger.reply_to = Some("missing".to_string());
        trigger.quote_of = Some("10".to_string());
        assert_eq!(
            db.resolve_thread(&trigger).await.unwrap(),
            ThreadResolution::Known {
                thread_id: "t1".to_string()
            }
        );
    }

    #[tokio::test]
    async fn a_parent_without_a_thread_keeps_the_child_unresolved() {
        let db = setup().await;
        let mut trigger = trigger();
        trigger.reply_to = Some("11".to_string());
        trigger.quote_of = Some("10".to_string());
        assert_eq!(
            db.resolve_thread(&trigger).await.unwrap(),
            ThreadResolution::Unresolved {
                reason: UnresolvedReason::ParentUnresolved {
                    parent: "11".to_string()
                }
            }
        );
    }

    #[tokio::test]
    async fn no_parent_is_unresolved_without_creating_a_thread() {
        let db = setup().await;
        let trigger = trigger();
        assert_eq!(
            db.resolve_thread(&trigger).await.unwrap(),
            ThreadResolution::Unresolved {
                reason: UnresolvedReason::NoParent
            }
        );
    }

    #[tokio::test]
    async fn missing_parents_are_reported_as_missing() {
        let db = setup().await;
        let mut trigger = trigger();
        trigger.reply_to = Some("missing-a".to_string());
        trigger.quote_of = Some("missing-b".to_string());
        assert_eq!(
            db.resolve_thread(&trigger).await.unwrap(),
            ThreadResolution::Unresolved {
                reason: UnresolvedReason::ParentMissing {
                    parent: "missing-a".to_string()
                }
            }
        );
    }

    #[tokio::test]
    async fn a_github_source_thread_is_created_and_reused() {
        let db = setup().await;
        let conversation = db.load_conversation("c1").await.unwrap().unwrap();
        db.save_conversation(&Conversation {
            source: "github".to_string(),
            account: "bot".to_string(),
            external_id: "owner/repo".to_string(),
            ..conversation
        })
        .await
        .unwrap();

        let mut trigger = trigger();
        trigger.source = "github".to_string();
        trigger.source_thread_id = Some("owner/repo#12".to_string());
        let expected = ThreadResolution::Known {
            thread_id: "thread:source:c1:owner/repo#12".to_string(),
        };
        assert_eq!(db.resolve_thread(&trigger).await.unwrap(), expected);
        assert!(
            db.load_thread("thread:source:c1:owner/repo#12")
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(db.resolve_thread(&trigger).await.unwrap(), expected);
    }
}
