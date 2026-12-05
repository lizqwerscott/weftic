//! Where each chat lives: the materialised chat → scope mapping, the operator's
//! explicit unions, and the scope snapshot every event carries.

use std::collections::{BTreeMap, HashMap};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use rusqlite::{OptionalExtension, params, params_from_iter};

use crate::channel::{Channel, ChannelChatType};
use crate::database::Database;
use crate::event::{ActorRef, EventId};
use crate::scope::{ScopeChoice, ScopeRule, derive_scope};
use crate::thread::{ChatDescriptor, ChatId};

/// One chat and the scope it currently resolves to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatScope {
    pub chat_id: String,
    pub scope: String,
    pub rule: String,
    pub updated_at: i64,
}

/// A scope with its member chats and how many events it has seen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeSummary {
    pub scope: String,
    pub rule: String,
    pub chats: Vec<ScopeChat>,
    pub events: i64,
}

/// A chat as the scope list shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeChat {
    pub chat_id: String,
    pub channel: String,
    pub chat_type: String,
    pub title: Option<String>,
    pub last_seen: i64,
}

/// What a merge re-labelled, so the caller can show it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Relabelled {
    pub events: usize,
    pub segments: usize,
    pub conversations: usize,
    pub triggers: usize,
    pub tickets: usize,
    pub workers: usize,
}

/// What re-deriving the scope of a person's private chats moved.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MergedChats {
    pub chats: usize,
    pub events: usize,
    pub segments: usize,
}

/// Move the rows recorded under `from` onto `into`: the events it collected,
/// the segments folded from them, and the fold cursor, so the merged scope
/// neither loses memory nor re-folds what was already folded.
fn relabel(tx: &rusqlite::Transaction<'_>, from: &str, into: &str) -> Result<Relabelled> {
    let events = tx.execute(
        "UPDATE events SET scope = ?1 WHERE scope = ?2",
        params![into, from],
    )?;
    let segments = tx.execute(
        "UPDATE memory_segments SET scope = ?1 WHERE scope = ?2",
        params![into, from],
    )?;
    // A worker's home scope moves with the chats that were merged, so the
    // router's sleeping-task index keeps finding it.
    tx.execute(
        "UPDATE worker_state SET scope = ?1 WHERE scope = ?2",
        params![into, from],
    )?;

    // The Ticket model keeps its own scope on every row. A scope merge is not
    // just an alias for new events: the old audience's conversations, triggers,
    // Tickets, Workers and cron jobs have to answer to the merged scope too.
    // Otherwise the next trigger resolves under the new name while its
    // conversation and Tickets stay behind, and the Router cannot see the work
    // it is supposed to continue.
    let conversations = tx.execute(
        "UPDATE conversations SET scope = ?1 WHERE scope = ?2",
        params![into, from],
    )?;
    let triggers = tx.execute(
        "UPDATE triggers SET scope = ?1 WHERE scope = ?2",
        params![into, from],
    )?;
    let tickets = tx.execute(
        "UPDATE tickets SET scope = ?1 WHERE scope = ?2",
        params![into, from],
    )?;
    tx.execute(
        "UPDATE mandates SET scope = ?1 WHERE scope = ?2",
        params![into, from],
    )?;
    let workers = tx.execute(
        "UPDATE workers SET scope = ?1 WHERE scope = ?2",
        params![into, from],
    )?;
    tx.execute(
        "UPDATE cron_jobs SET scope = ?1 WHERE scope = ?2",
        params![into, from],
    )?;

    // Pending Router work is keyed by (scope, kind, item_id). The same item may
    // already be queued in the target scope, so move what can be moved and drop
    // the now-duplicate old row rather than failing the whole merge on the
    // primary key.
    tx.execute(
        "INSERT OR IGNORE INTO router_pending (scope, kind, item_id, enqueued_at)
         SELECT ?1, kind, item_id, enqueued_at
           FROM router_pending WHERE scope = ?2",
        params![into, from],
    )?;
    tx.execute("DELETE FROM router_pending WHERE scope = ?1", params![from])?;
    tx.execute(
        "UPDATE route_decisions SET scope = ?1 WHERE scope = ?2",
        params![into, from],
    )?;

    // The old scope's directories follow the chats: its home becomes an extra
    // root of the merged scope, where the resolver will keep it alongside the
    // directories it re-derives from the chats. Dropping the home flag leaves
    // the next resolve free to pick one for the merged audience.
    tx.execute(
        "INSERT OR IGNORE INTO scope_workspaces (scope_id, workspace_id, is_home, created_at)
         SELECT ?1, workspace_id, 0, created_at
           FROM scope_workspaces WHERE scope_id = ?2",
        params![into, from],
    )?;
    tx.execute(
        "DELETE FROM scope_workspaces WHERE scope_id = ?1",
        params![from],
    )?;

    // Two cursors become one that covers both: the merged scope must not re-fold
    // events either side had already folded.
    let cursor = tx
        .query_row(
            "SELECT last_event_id, last_distilled_at
               FROM memory_cursors WHERE scope = ?1",
            params![from],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .optional()?;
    if let Some((last_event_id, last_distilled_at)) = cursor {
        tx.execute(
            "INSERT INTO memory_cursors (scope, last_event_id, last_distilled_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(scope) DO UPDATE SET
                 last_event_id = MAX(last_event_id, excluded.last_event_id),
                 last_distilled_at = MAX(last_distilled_at, excluded.last_distilled_at)",
            params![into, last_event_id, last_distilled_at],
        )?;
        tx.execute("DELETE FROM memory_cursors WHERE scope = ?1", params![from])?;
    }

    Ok(Relabelled {
        events,
        segments,
        conversations,
        triggers,
        tickets,
        workers,
    })
}

/// How many alias hops a scope may take before the chain is treated as broken.
const MAX_ALIAS_HOPS: i64 = 32;

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or_default()
}

/// Follow an alias map to the live name. The map is flat enough that a plain
/// loop beats another query per hop.
fn fold_alias(aliases: &HashMap<String, String>, scope: &str) -> String {
    let mut current = scope;
    for _ in 0..MAX_ALIAS_HOPS {
        match aliases.get(current) {
            Some(next) => current = next,
            None => break,
        }
    }
    current.to_string()
}

impl Database {
    pub(crate) async fn init_scope_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS chat_scopes (
                     chat_id    TEXT PRIMARY KEY,
                     scope      TEXT NOT NULL,
                     rule       TEXT NOT NULL,
                     updated_at INTEGER NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS chat_scopes_scope ON chat_scopes(scope);
                 CREATE TABLE IF NOT EXISTS scope_unions (
                     scope   TEXT NOT NULL,
                     chat_id TEXT NOT NULL,
                     PRIMARY KEY (scope, chat_id)
                 );
                 CREATE UNIQUE INDEX IF NOT EXISTS scope_unions_chat ON scope_unions(chat_id);
                 CREATE TABLE IF NOT EXISTS scope_aliases (
                     old_scope  TEXT PRIMARY KEY,
                     new_scope  TEXT NOT NULL,
                     created_at INTEGER NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS scope_aliases_new ON scope_aliases(new_scope);",
            )?;

            Ok(())
        })
        .await
    }

    /// The operator's explicit union for a chat, if any.
    pub async fn union_scope(&self, chat_id: &str) -> Result<Option<String>> {
        let chat_id = chat_id.to_string();

        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT scope FROM scope_unions WHERE chat_id = ?1",
                    params![chat_id],
                    |row| row.get(0),
                )
                .optional()?)
        })
        .await
    }

    /// Put a chat in a named union; a chat belongs to at most one.
    pub async fn set_union(&self, scope: &str, chat_id: &str) -> Result<()> {
        if scope.trim().is_empty() {
            anyhow::bail!("a union needs a name");
        }
        let scope = scope.trim().to_string();
        let chat_id = chat_id.to_string();

        self.write(move |conn| {
            conn.execute(
                "INSERT INTO scope_unions (scope, chat_id) VALUES (?1, ?2)
                 ON CONFLICT(chat_id) DO UPDATE SET scope = excluded.scope",
                params![scope, chat_id],
            )?;

            Ok(())
        })
        .await
    }

    /// Take a chat out of its union; returns false when it had none.
    pub async fn clear_union(&self, chat_id: &str) -> Result<bool> {
        let chat_id = chat_id.to_string();

        self.write(move |conn| {
            Ok(conn.execute(
                "DELETE FROM scope_unions WHERE chat_id = ?1",
                params![chat_id],
            )? > 0)
        })
        .await
    }

    /// Every union as (scope, chat id), for the read-only scope view.
    pub async fn unions(&self) -> Result<Vec<(String, String)>> {
        self.read(|conn| {
            let mut statement =
                conn.prepare("SELECT scope, chat_id FROM scope_unions ORDER BY scope, chat_id")?;
            let rows = statement
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;

            Ok(rows)
        })
        .await
    }

    /// The live name of a scope: follow the operator's merges to the end.
    pub async fn resolve_scope(&self, scope: &str) -> Result<String> {
        let scope = scope.to_string();

        self.read(move |conn| {
            Ok(conn.query_row(
                "WITH RECURSIVE chain(scope, depth) AS (
                     SELECT ?1, 0
                     UNION ALL
                     SELECT a.new_scope, chain.depth + 1
                       FROM scope_aliases a
                       JOIN chain ON a.old_scope = chain.scope
                      WHERE chain.depth < ?2
                 )
                 SELECT scope FROM chain ORDER BY depth DESC LIMIT 1",
                params![scope, MAX_ALIAS_HOPS],
                |row| row.get(0),
            )?)
        })
        .await
    }

    /// Merge one scope into another: the alias makes every later read converge,
    /// and the rows already recorded under the old name are re-labelled in the
    /// same transaction.
    ///
    /// `events.scope` is bookkeeping — the platform payload still holds the real
    /// chat id — so moving it keeps the log auditable while letting a merged
    /// scope behave like one audience. Segments and the fold cursor move too:
    /// otherwise merging would hide the memory the merge was meant to join. The
    /// Ticket model moves with them: the old audience's Conversations,
    /// Triggers, Tickets, Workers, cron jobs and Router queues cannot stay
    /// behind under a name the Router no longer reads. Undo only removes the
    /// alias; history stays where the merge put it.
    pub async fn merge_scope(&self, from: &str, into: &str) -> Result<Relabelled> {
        let from = from.trim();
        let into = into.trim();
        if from.is_empty() || into.is_empty() {
            anyhow::bail!("a scope needs a name");
        }
        let from = self.resolve_scope(from).await?;
        let into = self.resolve_scope(into).await?;
        if from == into {
            anyhow::bail!("`{from}` already resolves to `{into}`");
        }
        let at = now();

        self.write(move |conn| {
            let tx = conn.transaction()?;

            tx.execute(
                "INSERT INTO scope_aliases (old_scope, new_scope, created_at)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(old_scope) DO UPDATE SET
                     new_scope = excluded.new_scope,
                     created_at = excluded.created_at",
                params![from, into, at],
            )?;

            // Re-label what the old name had already collected, in the same
            // transaction: an alias that outlives its rows would leave a scope
            // whose events and segments live under a name nothing reads.
            let moved = relabel(&tx, &from, &into)?;

            tx.commit()?;
            Ok(moved)
        })
        .await
    }

    /// Move what a scope name had already collected onto another name, without
    /// writing an alias. Used when the *reason* a chat's scope changes is not an
    /// operator merge but the person layer (a claim or an unlink): deriving the
    /// scope again already names the new scope, so only the rows have to follow.
    pub async fn relabel_scope(&self, from: &str, into: &str) -> Result<Relabelled> {
        let from = self.resolve_scope(from).await?;
        let into = self.resolve_scope(into).await?;
        if from == into {
            return Ok(Relabelled::default());
        }

        self.write(move |conn| {
            let tx = conn.transaction()?;
            let moved = relabel(&tx, &from, &into)?;
            tx.commit()?;
            Ok(moved)
        })
        .await
    }

    /// Re-derive the scope of every direct chat one of `refs` takes part in and
    /// move what those chats had collected to the scope they now derive to.
    ///
    /// A claim changes who the peer *is*, so the scope of their private chats
    /// changes with it; without this pass the merge would only happen the next
    /// time each chat received a message, which looks like the claim did
    /// nothing.
    pub async fn resync_chats_of(&self, refs: &[ActorRef]) -> Result<MergedChats> {
        let mut merged = MergedChats::default();
        if refs.is_empty() {
            return Ok(merged);
        }

        let names: Vec<String> = refs
            .iter()
            .map(|reference| reference.as_str().to_string())
            .collect();

        for (chat, reference) in self.direct_chats_of(&names).await? {
            let peer = ActorRef::new(reference);
            let choice = self.decide_scope(&chat, Some(&peer)).await?;
            let current = self.chat_scope(chat.id.as_str()).await?;

            // Only ever move rows *into* a shared scope. Going the other way
            // (an unlink falling back to the chat itself) cannot be done by
            // re-labelling: the shared scope now holds rows from both chats,
            // and moving all of them to one chat would hand that chat the
            // other's history. So an unlink changes routing only, like undo of
            // an explicit merge.
            let into_a_shared_scope = !matches!(choice.rule, ScopeRule::Chat);
            if let Some(current) = current
                && into_a_shared_scope
                && self.resolve_scope(&current.scope).await? != choice.scope
            {
                let moved = self.relabel_scope(&current.scope, &choice.scope).await?;
                merged.chats += 1;
                merged.events += moved.events;
                merged.segments += moved.segments;
            }

            self.record_chat_scope(chat.id.as_str(), &choice.scope, choice.rule.as_str())
                .await?;
        }

        Ok(merged)
    }

    /// The direct chats `names` appear in, each paired with the ref that put it
    /// there (the peer of the private conversation).
    async fn direct_chats_of(&self, names: &[String]) -> Result<Vec<(ChatDescriptor, String)>> {
        let names = names.to_vec();

        self.read(move |conn| {
            let placeholders = vec!["?"; names.len()].join(", ");
            let sql = format!(
                "SELECT DISTINCT c.id, c.channel, c.chat_type, c.account_id, c.platform_id,
                        m.member_ref
                   FROM memberships m
                   JOIN chats c ON c.id = m.chat_id
                   LEFT JOIN channel_identities i ON i.ref = m.member_ref
                  WHERE c.chat_type = 'direct'
                    AND (
                        m.member_ref IN ({placeholders})
                        OR (i.channel || ':' || i.platform_id) IN ({placeholders})
                    )
                  ORDER BY c.id, m.member_ref"
            );

            let mut statement = conn.prepare(&sql)?;
            let params = params_from_iter(names.iter().chain(names.iter()));
            let rows = statement.query_map(params, |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                ))
            })?;

            let mut chats = Vec::new();
            for row in rows {
                let (id, channel, chat_type, account_id, platform_id, reference) = row?;
                let (Some(channel), Some(chat_type)) =
                    (Channel::parse(&channel), ChannelChatType::parse(&chat_type))
                else {
                    continue;
                };

                chats.push((
                    ChatDescriptor {
                        id: ChatId::from(id),
                        channel,
                        chat_type,
                        account_id,
                        platform_id,
                    },
                    reference,
                ));
            }

            Ok(chats)
        })
        .await
    }

    /// Undo a merge; returns false when there was no alias to remove.
    ///
    /// This restores where *new* events go, not where old ones went: a merge
    /// re-labelled rows without remembering their previous name, so the history
    /// it joined stays joined. The workspace bindings are the same: the merge
    /// moved them onto the target scope, so the split-off scope starts with a
    /// fresh view rather than inheriting the canonical scope's home. Splitting a
    /// scope back apart would need a re-derive pass over the payload, which is
    /// not something undo should do silently.
    pub async fn unmerge_scope(&self, from: &str) -> Result<bool> {
        let from = from.to_string();

        self.write(move |conn| {
            Ok(conn.execute(
                "DELETE FROM scope_aliases WHERE old_scope = ?1",
                params![from],
            )? > 0)
        })
        .await
    }

    /// Every merge as (old scope, new scope), for the scope view.
    pub async fn scope_aliases(&self) -> Result<Vec<(String, String)>> {
        self.read(|conn| {
            let mut statement =
                conn.prepare("SELECT old_scope, new_scope FROM scope_aliases ORDER BY old_scope")?;
            let rows = statement
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;

            Ok(rows)
        })
        .await
    }

    /// Resolve a chat's scope now: union first, then the person layer, then the
    /// chat itself. Recording is separate so callers can decide when to persist.
    pub async fn decide_scope(
        &self,
        chat: &ChatDescriptor,
        peer: Option<&ActorRef>,
    ) -> Result<ScopeChoice> {
        let union = self.union_scope(chat.id.as_str()).await?;
        let person = match peer {
            Some(reference) => self.person_for_ref(reference).await?,
            None => None,
        };
        let peer = person
            .as_ref()
            .map(|person| (person.id.as_str(), person.is_owner));

        Ok(derive_scope(chat, union.as_deref(), peer))
    }

    /// Persist a chat's scope, bumping `updated_at` only when it changed.
    pub async fn record_chat_scope(&self, chat_id: &str, scope: &str, rule: &str) -> Result<()> {
        let chat_id = chat_id.to_string();
        let scope = scope.to_string();
        let rule = rule.to_string();
        let at = now();

        self.write(move |conn| {
            conn.execute(
                "INSERT INTO chat_scopes (chat_id, scope, rule, updated_at)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(chat_id) DO UPDATE SET
                     scope = excluded.scope,
                     rule = excluded.rule,
                     updated_at = CASE
                         WHEN chat_scopes.scope = excluded.scope
                          AND chat_scopes.rule = excluded.rule
                         THEN chat_scopes.updated_at
                         ELSE excluded.updated_at
                     END",
                params![chat_id, scope, rule, at],
            )?;

            Ok(())
        })
        .await
    }

    /// The recorded scope of one chat.
    pub async fn chat_scope(&self, chat_id: &str) -> Result<Option<ChatScope>> {
        let chat_id = chat_id.to_string();

        self.read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT chat_id, scope, rule, updated_at FROM chat_scopes WHERE chat_id = ?1",
                    params![chat_id],
                    |row| {
                        Ok(ChatScope {
                            chat_id: row.get(0)?,
                            scope: row.get(1)?,
                            rule: row.get(2)?,
                            updated_at: row.get(3)?,
                        })
                    },
                )
                .optional()?)
        })
        .await
    }

    /// The scope snapshot an event was ingested under.
    pub async fn set_event_scope(&self, id: EventId, scope: &str) -> Result<()> {
        let scope = scope.to_string();

        self.write(move |conn| {
            conn.execute(
                "UPDATE events SET scope = ?1 WHERE id = ?2",
                params![scope, id.0 as i64],
            )?;

            Ok(())
        })
        .await
    }

    /// Every scope with its chats and event count, keyed by the live name:
    /// a merged scope shows up as its target, not as a section of its own.
    pub async fn scope_summaries(&self) -> Result<Vec<ScopeSummary>> {
        self.read(|conn| {
            let aliases = {
                let mut statement =
                    conn.prepare("SELECT old_scope, new_scope FROM scope_aliases")?;
                let rows = statement.query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?;
                rows.collect::<rusqlite::Result<HashMap<String, String>>>()?
            };

            // A union the operator just wrote must show up before the chat's
            // next event materialises it, so unions win over the stored row.
            let mut unions: HashMap<String, String> = HashMap::new();
            {
                let mut statement = conn.prepare("SELECT chat_id, scope FROM scope_unions")?;
                let rows = statement.query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?;
                for row in rows {
                    let (chat_id, scope) = row?;
                    unions.insert(chat_id, fold_alias(&aliases, &scope));
                }
            }

            let mut scopes: BTreeMap<String, ScopeSummary> = BTreeMap::new();
            let mut statement = conn.prepare(
                "SELECT s.scope, s.rule, s.chat_id, c.channel, c.chat_type,
                        COALESCE(c.title, c.platform_id), COALESCE(c.last_seen, 0)
                   FROM chat_scopes s
                   LEFT JOIN chats c ON c.id = s.chat_id
                  ORDER BY s.scope, s.chat_id",
            )?;
            let rows = statement.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    ScopeChat {
                        chat_id: row.get(2)?,
                        channel: row.get::<_, Option<String>>(3)?.unwrap_or_default(),
                        chat_type: row.get::<_, Option<String>>(4)?.unwrap_or_default(),
                        title: row.get(5)?,
                        last_seen: row.get(6)?,
                    },
                ))
            })?;
            for row in rows {
                let (stored, rule, chat) = row?;
                let scope = match unions.get(&chat.chat_id) {
                    Some(union) => union.clone(),
                    None => fold_alias(&aliases, &stored),
                };
                scopes
                    .entry(scope.clone())
                    .or_insert_with(|| ScopeSummary {
                        scope,
                        rule,
                        chats: Vec::new(),
                        events: 0,
                    })
                    .chats
                    .push(chat);
            }

            // A chat may be in a union before it ever spoke; still list it.
            let mut pending = conn.prepare(
                "SELECT u.scope, c.id, c.channel, c.chat_type,
                        COALESCE(c.title, c.platform_id), COALESCE(c.last_seen, 0)
                   FROM scope_unions u
                   JOIN chats c ON c.id = u.chat_id
                  ORDER BY u.scope, c.id",
            )?;
            let pending = pending
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        ScopeChat {
                            chat_id: row.get(1)?,
                            channel: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
                            chat_type: row.get::<_, Option<String>>(3)?.unwrap_or_default(),
                            title: row.get(4)?,
                            last_seen: row.get(5)?,
                        },
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for (stored, chat) in pending {
                let scope = fold_alias(&aliases, &stored);
                let summary = scopes.entry(scope.clone()).or_insert_with(|| ScopeSummary {
                    scope,
                    rule: crate::scope::ScopeRule::Union.as_str().to_string(),
                    chats: Vec::new(),
                    events: 0,
                });
                if !summary
                    .chats
                    .iter()
                    .any(|known| known.chat_id == chat.chat_id)
                {
                    summary.chats.push(chat);
                }
            }

            let mut counts = conn.prepare(
                "SELECT scope, COUNT(*) FROM events WHERE scope IS NOT NULL GROUP BY scope",
            )?;
            let counted = counts
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for (stored, count) in counted {
                let scope = fold_alias(&aliases, &stored);
                if let Some(summary) = scopes.get_mut(&scope) {
                    summary.events += count;
                }
            }

            Ok(scopes.into_values().collect())
        })
        .await
    }

    /// The chats that live in a scope, aliases already folded in. Feeds the
    /// audience preview the webui shows before a merge is confirmed.
    pub async fn chats_in_scope(&self, scope: &str) -> Result<Vec<ScopeChat>> {
        let summaries = self.scope_summaries().await?;

        Ok(summaries
            .into_iter()
            .find(|entry| entry.scope == scope)
            .map(|entry| entry.chats)
            .unwrap_or_default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::database::events::AppendOutcome;
    use crate::database::memory::{NewSegment, STATUS_OK};
    use crate::event::{ActorRef, Event};
    use crate::thread::{ChatDescriptor, thread_of};
    use crate::ticket::{
        Conversation, ConversationKind, CronJobKind, CronNotify, Mandate, MandateStrength,
        TicketCronJob, TicketDraft, TicketKind, TicketService, TicketTargetDraft, Trigger,
        TriggerDraft, TriggerKind, Worker, WorkerKind,
    };

    async fn memory_database() -> Database {
        Database::in_memory().await.unwrap()
    }

    fn direct_chat(target: &str) -> ChatDescriptor {
        ChatDescriptor::from_event(&Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "default", target),
            ActorRef::new("member_a"),
            "1".to_string(),
            "hi",
        ))
        .unwrap()
    }

    fn group_chat(target: &str) -> ChatDescriptor {
        ChatDescriptor::from_event(&Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", target),
            ActorRef::new("member_a"),
            "1".to_string(),
            "hi",
        ))
        .unwrap()
    }

    #[tokio::test]
    async fn a_group_starts_out_as_its_own_scope() {
        let database = memory_database().await;
        let chat = group_chat("-100");

        let choice = database.decide_scope(&chat, None).await.unwrap();

        assert_eq!(choice.scope, format!("chat:{}", chat.id.as_str()));
        assert_eq!(choice.rule.as_str(), "chat");
    }

    #[tokio::test]
    async fn a_claimed_person_gives_their_direct_chat_a_person_scope() {
        let database = memory_database().await;
        let person = database
            .claim(
                &[ActorRef::new("member_a")],
                Some("Alice".to_string()),
                false,
            )
            .await
            .unwrap();

        let choice = database
            .decide_scope(&direct_chat("42"), Some(&ActorRef::new("member_a")))
            .await
            .unwrap();

        assert_eq!(choice.scope, format!("dm:{person}"));
        assert_eq!(choice.rule.as_str(), "person");
    }

    #[tokio::test]
    async fn a_config_person_account_matches_the_observed_ref() {
        let database = memory_database().await;
        let chat = direct_chat("42");
        let reference = crate::identity::member_ref(Channel::Telegram, "default", "42");
        database
            .observe_identity(&crate::identity::ObservedIdentity {
                reference: reference.clone(),
                channel: Channel::Telegram,
                account_id: "default".to_string(),
                platform_id: "42".to_string(),
                name: None,
                chat_scope: None,
            })
            .await
            .unwrap();
        database
            .sync_config_people(vec![crate::people::ConfigPerson {
                key: "me".to_string(),
                display_name: None,
                accounts: vec!["telegram:42".to_string()],
                is_owner: true,
            }])
            .await
            .unwrap();

        let choice = database
            .decide_scope(&chat, Some(&reference))
            .await
            .unwrap();

        assert_eq!(choice.scope, crate::scope::OWNER_SCOPE);
        assert_eq!(choice.rule, crate::scope::ScopeRule::Owner);
    }

    #[tokio::test]
    async fn a_configured_person_moves_their_existing_private_chats() {
        let database = memory_database().await;
        let chat = direct_chat("42");
        let own = chat.id.as_str().to_string();
        let reference = crate::identity::member_ref(Channel::Telegram, "default", "42");
        database
            .observe_identity(&crate::identity::ObservedIdentity {
                reference: reference.clone(),
                channel: Channel::Telegram,
                account_id: "default".to_string(),
                platform_id: "42".to_string(),
                name: None,
                chat_scope: None,
            })
            .await
            .unwrap();
        database.observe_chat(&chat).await.unwrap();
        database
            .observe_membership(&chat.id, &reference, None)
            .await
            .unwrap();
        let before = format!("chat:{own}");
        database
            .record_chat_scope(&own, &before, "chat")
            .await
            .unwrap();

        // The operator declares the account only after the chat has already
        // seen traffic under its own scope.
        database
            .sync_config_people(vec![crate::people::ConfigPerson {
                key: "me".to_string(),
                display_name: None,
                accounts: vec!["telegram:42".to_string()],
                is_owner: true,
            }])
            .await
            .unwrap();
        let merged = database
            .resync_chats_of(&[ActorRef::new("telegram:42")])
            .await
            .unwrap();

        assert_eq!(merged.chats, 1);
        assert_eq!(
            database.chat_scope(&own).await.unwrap().unwrap().scope,
            crate::scope::OWNER_SCOPE
        );
    }

    #[tokio::test]
    async fn one_person_on_two_channels_lands_in_one_scope() {
        let database = memory_database().await;
        let telegram = direct_chat("42");
        let qq = ChatDescriptor::from_event(&Event::platform_text(
            DeliveryTarget::direct(Channel::QQ, "default", "77"),
            ActorRef::new("member_b"),
            "2".to_string(),
            "hi",
        ))
        .unwrap();
        let telegram_ref = crate::identity::member_ref(Channel::Telegram, "default", "42");
        let qq_ref = crate::identity::member_ref(Channel::QQ, "default", "77");

        let chats = [
            (
                telegram.clone(),
                telegram_ref.clone(),
                "42",
                Channel::Telegram,
            ),
            (qq.clone(), qq_ref.clone(), "77", Channel::QQ),
        ];
        for (chat, reference, platform_id, channel) in chats {
            database
                .observe_identity(&crate::identity::ObservedIdentity {
                    reference: reference.clone(),
                    channel,
                    account_id: "default".to_string(),
                    platform_id: platform_id.to_string(),
                    name: None,
                    chat_scope: None,
                })
                .await
                .unwrap();
            database.observe_chat(&chat).await.unwrap();
            database
                .observe_membership(&chat.id, &reference, None)
                .await
                .unwrap();
            let own = chat.id.as_str().to_string();
            database
                .record_chat_scope(&own, &format!("chat:{own}"), "chat")
                .await
                .unwrap();
        }

        // One person, declared once, with one account on each channel.
        database
            .sync_config_people(vec![crate::people::ConfigPerson {
                key: "me".to_string(),
                display_name: None,
                accounts: vec!["telegram:42".to_string(), "qq:77".to_string()],
                is_owner: true,
            }])
            .await
            .unwrap();
        let merged = database
            .resync_chats_of(&[ActorRef::new("telegram:42"), ActorRef::new("qq:77")])
            .await
            .unwrap();

        assert_eq!(merged.chats, 2);
        for chat in [&telegram, &qq] {
            assert_eq!(
                database
                    .chat_scope(chat.id.as_str())
                    .await
                    .unwrap()
                    .unwrap()
                    .scope,
                crate::scope::OWNER_SCOPE
            );
        }
    }

    #[tokio::test]
    async fn a_union_holds_even_when_the_person_is_claimed() {
        let database = memory_database().await;
        let chat = direct_chat("42");
        database
            .claim(&[ActorRef::new("member_a")], None, false)
            .await
            .unwrap();
        database.set_union("work", chat.id.as_str()).await.unwrap();

        let choice = database
            .decide_scope(&chat, Some(&ActorRef::new("member_a")))
            .await
            .unwrap();

        assert_eq!(choice.scope, "work");
        assert_eq!(choice.rule.as_str(), "union");
    }

    #[tokio::test]
    async fn a_union_needs_a_name() {
        let database = memory_database().await;

        let error = database.set_union("  ", "chat:1").await.unwrap_err();

        assert_eq!(error.to_string(), "a union needs a name");
    }

    #[tokio::test]
    async fn setting_a_union_twice_moves_the_chat_between_groups() {
        let database = memory_database().await;

        database.set_union("work", "chat:1").await.unwrap();
        database.set_union("home", "chat:1").await.unwrap();

        assert_eq!(
            database.union_scope("chat:1").await.unwrap(),
            Some("home".to_string())
        );
        assert_eq!(database.unions().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn clearing_an_union_reports_whether_it_existed() {
        let database = memory_database().await;
        database.set_union("work", "chat:1").await.unwrap();

        assert!(database.clear_union("chat:1").await.unwrap());
        assert!(!database.clear_union("chat:1").await.unwrap());
    }

    #[tokio::test]
    async fn a_recorded_scope_keeps_its_timestamp_until_it_changes() {
        let database = memory_database().await;

        database
            .record_chat_scope("chat:1", "work", "union")
            .await
            .unwrap();
        let first = database.chat_scope("chat:1").await.unwrap().unwrap();
        database
            .record_chat_scope("chat:1", "work", "union")
            .await
            .unwrap();
        let same = database.chat_scope("chat:1").await.unwrap().unwrap();
        database
            .record_chat_scope("chat:1", "home", "union")
            .await
            .unwrap();
        let moved = database.chat_scope("chat:1").await.unwrap().unwrap();

        assert_eq!(first.updated_at, same.updated_at);
        assert_eq!(moved.scope, "home");
        assert!(moved.updated_at >= first.updated_at);
    }

    #[tokio::test]
    async fn an_event_keeps_the_scope_it_was_ingested_under() {
        let database = memory_database().await;
        let event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_a"),
            "1".to_string(),
            "hi",
        );
        let AppendOutcome::Appended(id) = database.append_event(&event).await.unwrap() else {
            panic!("the event should be new");
        };

        database.set_event_scope(id, "work").await.unwrap();

        let (_, rows) = database
            .list_events(crate::database::events::EventQuery {
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(rows[0].scope.as_deref(), Some("work"));
        assert!(thread_of(&event).is_some());
    }

    #[tokio::test]
    async fn a_merge_folds_the_old_scope_into_its_target() {
        let database = memory_database().await;
        database
            .record_chat_scope("chat:1", "dm:person_a", "person")
            .await
            .unwrap();
        database
            .record_chat_scope("chat:2", "owner", "owner")
            .await
            .unwrap();

        database.merge_scope("dm:person_a", "owner").await.unwrap();

        assert_eq!(
            database.resolve_scope("dm:person_a").await.unwrap(),
            "owner"
        );
        let summaries = database.scope_summaries().await.unwrap();
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].scope, "owner");
        assert_eq!(summaries[0].chats.len(), 2);
    }

    #[tokio::test]
    async fn a_claim_moves_the_private_chats_to_the_person_scope() {
        let database = memory_database().await;
        let event = Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "default", "42"),
            ActorRef::new("member_a"),
            "1".to_string(),
            "hi",
        );
        let chat = ChatDescriptor::from_event(&event).expect("a platform event names its chat");
        let own = chat.id.as_str().to_string();
        let before = format!("chat:{own}");
        database.observe_chat(&chat).await.unwrap();
        database
            .observe_membership(&chat.id, &ActorRef::new("member_a"), Some("Ali"))
            .await
            .unwrap();
        let AppendOutcome::Appended(id) = database.append_event(&event).await.unwrap() else {
            panic!("the event should be new");
        };
        database.set_event_scope(id, &before).await.unwrap();
        database
            .record_chat_scope(&own, &before, "chat")
            .await
            .unwrap();

        let person = database
            .claim(&[ActorRef::new("member_a")], Some("Ali".to_string()), false)
            .await
            .unwrap();
        let merged = database
            .resync_chats_of(&[ActorRef::new("member_a")])
            .await
            .unwrap();

        let person_scope = format!("dm:{person}");
        assert_eq!(
            merged,
            MergedChats {
                chats: 1,
                events: 1,
                segments: 0
            }
        );
        assert_eq!(
            database.chat_scope(&own).await.unwrap().unwrap().scope,
            person_scope
        );
        assert_eq!(
            database
                .events_in_scope(&person_scope, 1, 10, 10)
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(
            database
                .events_in_scope(&before, 1, 10, 10)
                .await
                .unwrap()
                .is_empty()
        );

        // Undoing the claim restores where new events go; the rows the claim
        // re-labelled stay where it put them, exactly like a removed alias.
        database.unclaim(&ActorRef::new("member_a")).await.unwrap();
        let split = database
            .resync_chats_of(&[ActorRef::new("member_a")])
            .await
            .unwrap();
        assert_eq!(split.chats, 0);
        assert_eq!(
            database.chat_scope(&own).await.unwrap().unwrap().scope,
            before
        );
        assert_eq!(
            database
                .events_in_scope(&person_scope, 1, 10, 10)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn claiming_the_owner_puts_their_private_chat_in_the_owner_scope() {
        let database = memory_database().await;
        let event = Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "default", "42"),
            ActorRef::new("member_owner"),
            "1".to_string(),
            "hi",
        );
        let chat = ChatDescriptor::from_event(&event).expect("a platform event names its chat");
        let own = chat.id.as_str().to_string();
        database.observe_chat(&chat).await.unwrap();
        database
            .observe_membership(&chat.id, &ActorRef::new("member_owner"), None)
            .await
            .unwrap();
        database
            .record_chat_scope(&own, &own, "chat")
            .await
            .unwrap();

        database
            .claim(&[ActorRef::new("member_owner")], None, true)
            .await
            .unwrap();
        database
            .resync_chats_of(&[ActorRef::new("member_owner")])
            .await
            .unwrap();

        assert_eq!(
            database.chat_scope(&own).await.unwrap().unwrap().scope,
            crate::scope::OWNER_SCOPE
        );
    }
    #[tokio::test]
    async fn a_merge_moves_the_events_the_old_scope_had_collected() {
        let database = memory_database().await;
        let event = Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "default", "42"),
            ActorRef::new("member_a"),
            "1".to_string(),
            "hi",
        );
        let AppendOutcome::Appended(id) = database.append_event(&event).await.unwrap() else {
            panic!("the event should be new");
        };
        database.set_event_scope(id, "dm:person_a").await.unwrap();

        let relabelled = database.merge_scope("dm:person_a", "owner").await.unwrap();
        assert_eq!(relabelled.events, 1);
        assert_eq!(relabelled.segments, 0);

        let moved = database.events_in_scope("owner", 1, 10, 10).await.unwrap();
        assert_eq!(moved.len(), 1);
        assert_eq!(moved[0].id, id);
        assert!(
            database
                .events_in_scope("dm:person_a", 1, 10, 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_merge_moves_the_ticket_model_and_pending_router_work() {
        let database = memory_database().await;
        let scope = "dm:person_a";
        let conversation = Conversation::new(
            "conv:1",
            "telegram",
            "default",
            "42",
            ConversationKind::Dm,
            scope,
            1,
        )
        .unwrap();
        database.save_conversation(&conversation).await.unwrap();
        let trigger = Trigger::new(TriggerDraft::new(
            "trig:1",
            "conv:1",
            scope,
            "telegram",
            TriggerKind::Work,
            1,
        ))
        .unwrap();
        database.save_trigger(&trigger).await.unwrap();
        let ticket = TicketService::create(
            TicketDraft::new("ticket:1", "Fix the bug", TicketKind::Automation, scope),
            Mandate {
                id: "mandate:1".to_string(),
                ticket_id: "ticket:1".to_string(),
                actor: "owner".to_string(),
                source: "telegram".to_string(),
                basis_trigger_id: Some("trig:1".to_string()),
                scope: scope.to_string(),
                strength: MandateStrength::Explicit,
                policy_version: "v1".to_string(),
                created_at: 1,
                expires_at: None,
            },
            TicketTargetDraft {
                id: "target:1".to_string(),
                conversation_id: "conv:1".to_string(),
                platform_thread_id: None,
            },
            1,
        )
        .unwrap();
        database.save_ticket(&ticket).await.unwrap();
        let worker = Worker::new(
            "worker:1",
            scope,
            WorkerKind::Task,
            "worker",
            "Worker",
            "agent:worker:1",
            1,
        );
        database.save_worker(&worker).await.unwrap();
        let mut job = TicketCronJob::new(
            "cron:1",
            "conv:1",
            scope,
            CronJobKind::Remind,
            CronNotify::Always,
            "0 9 * * *",
            100,
        );
        job.prompt = Some("stand up".to_string());
        database.save_ticket_cron_job(&job).await.unwrap();
        database
            .enqueue_router_event(scope, "trig:1", 1)
            .await
            .unwrap();
        database
            .enqueue_router_event("owner", "trig:1", 2)
            .await
            .unwrap();

        let moved = database.merge_scope(scope, "owner").await.unwrap();
        assert_eq!(moved.conversations, 1);
        assert_eq!(moved.triggers, 1);
        assert_eq!(moved.tickets, 1);
        assert_eq!(moved.workers, 1);

        assert_eq!(
            database
                .load_conversation("conv:1")
                .await
                .unwrap()
                .unwrap()
                .scope,
            "owner"
        );
        assert_eq!(
            database
                .load_trigger("trig:1")
                .await
                .unwrap()
                .unwrap()
                .scope,
            "owner"
        );
        let stored = database.load_ticket("ticket:1").await.unwrap().unwrap();
        assert_eq!(stored.scope, "owner");
        assert_eq!(stored.mandate.scope, "owner");
        assert_eq!(
            database
                .load_worker("worker:1")
                .await
                .unwrap()
                .unwrap()
                .scope,
            "owner"
        );
        assert_eq!(
            database
                .load_ticket_cron_job("cron:1")
                .await
                .unwrap()
                .unwrap()
                .scope,
            "owner"
        );

        let batch = database.pending_router_batch("owner", 10).await.unwrap();
        assert_eq!(batch.event_ids(), vec!["trig:1".to_string()]);
        assert!(
            database
                .pending_router_batch(scope, 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_merge_carries_the_segments_and_the_fold_cursor() {
        let database = memory_database().await;
        let event = Event::platform_text(
            DeliveryTarget::direct(Channel::Telegram, "default", "42"),
            ActorRef::new("member_a"),
            "1".to_string(),
            "hi",
        );
        let AppendOutcome::Appended(id) = database.append_event(&event).await.unwrap() else {
            panic!("the event should be new");
        };
        database.set_event_scope(id, "dm:person_a").await.unwrap();
        database
            .record_segment(NewSegment {
                scope: "dm:person_a",
                event_lo: 1,
                event_hi: 1,
                digest: r#"{"summary":"部署窗口挪到周四"}"#,
                model: "deepseek-flash",
                prompt_ver: "seg-v1",
                status: STATUS_OK,
                search: "部署窗口挪到周四",
            })
            .await
            .unwrap();

        database.merge_scope("dm:person_a", "owner").await.unwrap();

        let segments = database.recent_segments("owner", 5).await.unwrap();
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].scope, "owner");

        let hits = database.search_segments("owner", "部署", 5).await.unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].event_lo, 1);

        // The moved cursor still covers the window, so the merged scope does not
        // fold the same events a second time.
        assert_eq!(database.pending_scopes(1, i64::MAX).await.unwrap().len(), 0);
    }

    #[tokio::test]
    async fn undoing_a_merge_brings_the_scope_back() {
        let database = memory_database().await;
        database
            .record_chat_scope("chat:1", "dm:person_a", "person")
            .await
            .unwrap();
        database.merge_scope("dm:person_a", "owner").await.unwrap();

        assert!(database.unmerge_scope("dm:person_a").await.unwrap());
        assert!(!database.unmerge_scope("dm:person_a").await.unwrap());

        assert_eq!(
            database.resolve_scope("dm:person_a").await.unwrap(),
            "dm:person_a"
        );
        assert_eq!(
            database.scope_summaries().await.unwrap()[0].scope,
            "dm:person_a"
        );
    }

    #[tokio::test]
    async fn a_scope_cannot_merge_into_itself() {
        let database = memory_database().await;

        let error = database.merge_scope("owner", "owner").await.unwrap_err();
        assert_eq!(error.to_string(), "`owner` already resolves to `owner`");

        database.merge_scope("owner", "dm:person_a").await.unwrap();
        let error = database
            .merge_scope("owner", "dm:person_a")
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "`dm:person_a` already resolves to `dm:person_a`"
        );
    }

    #[tokio::test]
    async fn an_alias_chain_resolves_to_its_end() {
        let database = memory_database().await;
        database.merge_scope("chat:1", "chat:2").await.unwrap();
        database.merge_scope("chat:2", "chat:3").await.unwrap();

        assert_eq!(database.resolve_scope("chat:1").await.unwrap(), "chat:3");
        assert_eq!(database.resolve_scope("chat:3").await.unwrap(), "chat:3");
        assert_eq!(
            database.scope_aliases().await.unwrap(),
            vec![
                ("chat:1".to_string(), "chat:2".to_string()),
                ("chat:2".to_string(), "chat:3".to_string())
            ]
        );
    }

    #[tokio::test]
    async fn the_summary_groups_chats_by_scope_and_counts_events() {
        let database = memory_database().await;
        let chat = group_chat("-100");
        database.observe_chat(&chat).await.unwrap();
        database
            .record_chat_scope(chat.id.as_str(), "work", "union")
            .await
            .unwrap();
        let event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_a"),
            "1".to_string(),
            "hi",
        );
        let AppendOutcome::Appended(id) = database.append_event(&event).await.unwrap() else {
            panic!("the event should be new");
        };
        database.set_event_scope(id, "work").await.unwrap();

        let summaries = database.scope_summaries().await.unwrap();

        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].scope, "work");
        assert_eq!(summaries[0].rule, "union");
        assert_eq!(summaries[0].events, 1);
        assert_eq!(summaries[0].chats.len(), 1);
        assert_eq!(summaries[0].chats[0].chat_type, "group");
    }
}
