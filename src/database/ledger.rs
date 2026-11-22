//! Rebuilding the chat ledger from the event log.
//!
//! The ledger (chats, memberships, the scope each chat resolves to) is written
//! as a side effect of ingest. All of it is derivable from the events table, so
//! a database that predates the ledger can be repaired without replaying
//! traffic: fold the log in memory, then upsert. The fold counts events instead
//! of incrementing, so running it twice lands on the same numbers.

use std::collections::{BTreeMap, HashMap};

use anyhow::Result;
use rusqlite::params;

use crate::database::Database;
use crate::event::{ActorRef, EventId, EventOrigin, Timestamp};
use crate::identity::ObservedIdentity;
use crate::thread::ChatDescriptor;

/// What a rebuild touched.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RebuiltLedger {
    /// Platform events read from the log.
    pub events: usize,
    /// Chats upserted.
    pub chats: usize,
    /// (chat, member) pairs upserted.
    pub memberships: usize,
    /// Events that had no scope and were given one.
    pub scoped: usize,
}

struct ChatFold {
    descriptor: ChatDescriptor,
    first: i64,
    last: i64,
    senders: Vec<ActorRef>,
}

struct MemberFold {
    alias: Option<String>,
    first: i64,
    last: i64,
    messages: i64,
}

impl Database {
    /// Re-derive the chat ledger from every stored event.
    pub async fn rebuild_ledger(&self) -> Result<RebuiltLedger> {
        let records = self.all_events().await?;

        let mut chats: BTreeMap<String, ChatFold> = BTreeMap::new();
        let mut members: BTreeMap<(String, String), MemberFold> = BTreeMap::new();
        let mut unscoped: Vec<(EventId, String)> = Vec::new();

        for record in &records {
            let EventOrigin::Platform(platform) = &record.event.origin else {
                continue;
            };
            let (Some(chat), Some(observed)) = (
                ChatDescriptor::from_event(&record.event),
                ObservedIdentity::from_event(&record.event),
            ) else {
                continue;
            };

            let at = platform.envelope.date.as_millis();
            let chat_id = chat.id.as_str().to_string();
            let sender = observed.reference.clone();

            let fold = chats.entry(chat_id.clone()).or_insert_with(|| ChatFold {
                descriptor: chat,
                first: at,
                last: at,
                senders: Vec::new(),
            });
            fold.first = fold.first.min(at);
            fold.last = fold.last.max(at);
            if !fold.senders.contains(&sender) {
                fold.senders.push(sender.clone());
            }

            let member = members
                .entry((chat_id.clone(), sender.as_str().to_string()))
                .or_insert(MemberFold {
                    alias: None,
                    first: at,
                    last: at,
                    messages: 0,
                });
            member.first = member.first.min(at);
            member.last = member.last.max(at);
            member.messages += 1;
            if observed.name.is_some() {
                member.alias = observed.name;
            }

            if record.scope.is_none() {
                unscoped.push((record.id, chat_id));
            }
        }

        let refs: Vec<ActorRef> = chats
            .values()
            .flat_map(|fold| fold.senders.iter().cloned())
            .collect();
        let tags = self.person_tags(&refs).await.unwrap_or_default();

        let mut scopes: HashMap<String, (String, String)> = HashMap::new();
        for (chat_id, fold) in &chats {
            // A direct chat's audience is the other party; the owner is the
            // one case where "the other party" is the owner themselves.
            let peer = fold
                .senders
                .iter()
                .rev()
                .find(|reference| {
                    !tags
                        .get(*reference)
                        .map(|tag| tag.is_owner)
                        .unwrap_or(false)
                })
                .or_else(|| fold.senders.last());
            let choice = self.decide_scope(&fold.descriptor, peer).await?;
            let scope = self
                .resolve_scope(&choice.scope)
                .await
                .unwrap_or_else(|_| choice.scope.clone());
            scopes.insert(chat_id.clone(), (scope, choice.rule.as_str().to_string()));
        }

        let chat_rows: Vec<_> = chats
            .into_iter()
            .map(|(id, fold)| {
                (
                    id,
                    fold.descriptor.channel.to_string(),
                    fold.descriptor.chat_type.to_string(),
                    fold.descriptor.account_id,
                    fold.descriptor.platform_id,
                    fold.first,
                    fold.last,
                )
            })
            .collect();
        let member_rows: Vec<_> = members
            .into_iter()
            .map(|((chat_id, member_ref), fold)| {
                (
                    chat_id,
                    member_ref,
                    fold.alias,
                    fold.first,
                    fold.last,
                    fold.messages,
                )
            })
            .collect();
        let scope_rows: Vec<(String, String, String)> = scopes
            .iter()
            .map(|(chat_id, (scope, rule))| (chat_id.clone(), scope.clone(), rule.clone()))
            .collect();
        let unscoped: Vec<(i64, String)> = unscoped
            .into_iter()
            .map(|(id, chat_id)| (id.0 as i64, chat_id))
            .collect();
        let scopes_for_events = scopes;
        let events = records.len();

        self.write(move |conn| {
            let mut rebuilt = RebuiltLedger {
                events,
                ..RebuiltLedger::default()
            };
            let now = Timestamp::now().as_millis();
            let tx = conn.transaction()?;

            for (id, channel, chat_type, account_id, platform_id, first, last) in chat_rows {
                tx.execute(
                    "INSERT INTO chats
                         (id, channel, chat_type, account_id, platform_id, first_seen, last_seen)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                     ON CONFLICT(id) DO UPDATE SET
                         first_seen = MIN(chats.first_seen, excluded.first_seen),
                         last_seen  = MAX(chats.last_seen, excluded.last_seen)",
                    params![id, channel, chat_type, account_id, platform_id, first, last],
                )?;
                rebuilt.chats += 1;
            }

            for (chat_id, member_ref, alias, first, last, messages) in member_rows {
                // The counter is a running count during ingest; here it is the
                // number of events in the log, so MAX keeps the two from adding
                // up when the rebuild runs twice.
                tx.execute(
                    "INSERT INTO memberships
                         (chat_id, member_ref, alias, first_seen, last_seen, messages)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                     ON CONFLICT(chat_id, member_ref) DO UPDATE SET
                         alias      = COALESCE(memberships.alias, excluded.alias),
                         first_seen = MIN(memberships.first_seen, excluded.first_seen),
                         last_seen  = MAX(memberships.last_seen, excluded.last_seen),
                         messages   = MAX(memberships.messages, excluded.messages)",
                    params![chat_id, member_ref, alias, first, last, messages],
                )?;
                rebuilt.memberships += 1;
            }

            for (chat_id, scope, rule) in scope_rows {
                tx.execute(
                    "INSERT INTO chat_scopes (chat_id, scope, rule, updated_at)
                     VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT(chat_id) DO UPDATE SET
                         scope      = excluded.scope,
                         rule       = excluded.rule,
                         updated_at = CASE
                             WHEN chat_scopes.scope = excluded.scope
                              AND chat_scopes.rule = excluded.rule
                             THEN chat_scopes.updated_at
                             ELSE excluded.updated_at
                         END",
                    params![chat_id, scope, rule, now],
                )?;
            }

            // Only the events that never got a scope are labelled: an existing
            // label may already point at the merged name, and a rebuild must
            // not quietly undo a merge.
            for (id, chat_id) in unscoped {
                let Some((scope, _)) = scopes_for_events.get(&chat_id) else {
                    continue;
                };
                rebuilt.scoped += tx.execute(
                    "UPDATE events SET scope = ?1 WHERE id = ?2 AND scope IS NULL",
                    params![scope, id],
                )?;
            }

            tx.commit()?;

            Ok(rebuilt)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::database::events::AppendOutcome;

    fn group_event(sender: &str, sender_id: &str, text: &str) -> crate::event::Event {
        crate::event::Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "dev"),
            ActorRef::new(sender),
            sender_id.to_string(),
            text,
        )
    }

    fn direct_event(
        sender: &str,
        sender_id: &str,
        target: &str,
        text: &str,
    ) -> crate::event::Event {
        crate::event::Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "default", target),
            ActorRef::new(sender),
            sender_id.to_string(),
            text,
        )
    }

    async fn forget_the_ledger(database: &Database) {
        database
            .write(|conn| {
                conn.execute_batch(
                    "DELETE FROM chats;
                     DELETE FROM memberships;
                     DELETE FROM chat_scopes;
                     UPDATE events SET scope = NULL;",
                )?;
                Ok(())
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_rebuild_records_the_chats_and_members_the_log_holds() {
        let database = Database::in_memory().await.unwrap();
        for event in [
            group_event("member_a", "1", "hi"),
            group_event("member_b", "2", "hello"),
            direct_event("member_a", "1", "42", "dm"),
        ] {
            let AppendOutcome::Appended(_) = database.append_event(&event).await.unwrap() else {
                panic!("the fixture event was a duplicate");
            };
        }
        forget_the_ledger(&database).await;

        let rebuilt = database.rebuild_ledger().await.unwrap();

        assert_eq!(
            rebuilt,
            RebuiltLedger {
                events: 3,
                chats: 2,
                memberships: 3,
                scoped: 3
            }
        );
        let chats = database.list_chats(10).await.unwrap();
        assert_eq!(chats.len(), 2, "the group and the direct chat");
        let group = chats
            .iter()
            .find(|chat| chat.id == "telegram:group:default:dev")
            .unwrap();
        assert_eq!(group.members, 2);
        let members = database
            .chat_members("telegram:group:default:dev")
            .await
            .unwrap();
        let mut seen = members
            .iter()
            .map(|member| (member.member_ref.as_str(), member.messages))
            .collect::<Vec<_>>();
        seen.sort_unstable();
        assert_eq!(seen, vec![("member_a", 1), ("member_b", 1)]);
    }

    #[tokio::test]
    async fn a_second_rebuild_does_not_add_the_counts_again() {
        let database = Database::in_memory().await.unwrap();
        database
            .append_event(&group_event("member_a", "1", "hi"))
            .await
            .unwrap();

        database.rebuild_ledger().await.unwrap();
        let rebuilt = database.rebuild_ledger().await.unwrap();

        assert_eq!(rebuilt.memberships, 1);
        let members = database
            .chat_members("telegram:group:default:dev")
            .await
            .unwrap();
        assert_eq!(members[0].messages, 1);
    }

    #[tokio::test]
    async fn a_rebuild_labels_only_the_events_that_have_no_scope() {
        let database = Database::in_memory().await.unwrap();
        let AppendOutcome::Appended(first) = database
            .append_event(&group_event("member_a", "1", "hi"))
            .await
            .unwrap()
        else {
            panic!("the fixture event was a duplicate");
        };
        let AppendOutcome::Appended(second) = database
            .append_event(&group_event("member_a", "1", "again"))
            .await
            .unwrap()
        else {
            panic!("the fixture event was a duplicate");
        };
        database.set_event_scope(second, "owner").await.unwrap();

        let rebuilt = database.rebuild_ledger().await.unwrap();

        assert_eq!(rebuilt.scoped, 1);
        assert_eq!(
            database.event_scope(first).await.unwrap().as_deref(),
            Some("chat:telegram:group:default:dev")
        );
        assert_eq!(
            database.event_scope(second).await.unwrap().as_deref(),
            Some("owner"),
            "a merged label survives the rebuild"
        );
    }
}
