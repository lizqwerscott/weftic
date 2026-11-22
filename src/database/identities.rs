//! The identity name layer: a ref's current display name plus its rename
//! history.
//!
//! `channel_identities` holds one row per ref (the latest name); `aliases`
//! keeps every name ever observed, scoped to `channel` / `chat`, so a rename
//! accumulates history instead of changing the ref.

use std::collections::HashMap;

use anyhow::Result;
use rusqlite::{params, params_from_iter};

use crate::database::Database;
use crate::event::{ActorRef, Timestamp};
use crate::identity::ObservedIdentity;

/// One name a ref was seen under, with the first and the most recent
/// sighting of exactly that name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NameRecord {
    pub name: String,
    pub first_seen: i64,
    pub last_seen: i64,
}

impl Database {
    pub(crate) async fn init_identity_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS channel_identities (
                     ref          TEXT PRIMARY KEY,
                     channel      TEXT NOT NULL,
                     account_id   TEXT NOT NULL,
                     platform_id  TEXT NOT NULL,
                     current_name TEXT,
                     updated_at   INTEGER NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS aliases (
                     ref       TEXT NOT NULL,
                     scope     TEXT NOT NULL,
                     scope_id  TEXT NOT NULL,
                     name      TEXT NOT NULL,
                     seen_at   INTEGER NOT NULL,
                     last_seen INTEGER NOT NULL DEFAULT 0,
                     PRIMARY KEY (ref, scope, scope_id, name)
                 );",
            )?;

            // A database written before the history kept only the first
            // sighting; its last sighting is that same moment.
            let has_last_seen: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('aliases') WHERE name = 'last_seen')",
                [],
                |row| row.get(0),
            )?;
            if !has_last_seen {
                conn.execute_batch(
                    "ALTER TABLE aliases ADD COLUMN last_seen INTEGER NOT NULL DEFAULT 0;
                     UPDATE aliases SET last_seen = seen_at WHERE last_seen = 0;",
                )?;
            }

            Ok(())
        })
        .await
    }

    /// Record the name seen for a ref: upsert the current name and keep every
    /// observed name as an alias, so a rename never changes the ref.
    pub async fn observe_identity(&self, observed: &ObservedIdentity) -> Result<()> {
        let reference = observed.reference.as_str().to_string();
        let channel = observed.channel.to_string();
        let account_id = observed.account_id.clone();
        let platform_id = observed.platform_id.clone();
        let name = observed.name.clone();
        let chat_scope = observed.chat_scope.clone();
        let now = Timestamp::now().as_millis();

        self.write(move |conn| {
            conn.execute(
                "INSERT INTO channel_identities
                     (ref, channel, account_id, platform_id, current_name, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(ref) DO UPDATE SET
                     platform_id  = excluded.platform_id,
                     current_name = COALESCE(excluded.current_name, channel_identities.current_name),
                     updated_at   = excluded.updated_at",
                params![reference, channel, account_id, platform_id, name, now],
            )?;

            let Some(name) = name else {
                return Ok(());
            };

            conn.execute(
                "INSERT INTO aliases (ref, scope, scope_id, name, seen_at, last_seen)
                 VALUES (?1, 'channel', ?2, ?3, ?4, ?4)
                 ON CONFLICT(ref, scope, scope_id, name) DO UPDATE SET
                     last_seen = excluded.last_seen",
                params![reference, account_id, name, now],
            )?;

            if let Some(chat_scope) = chat_scope {
                conn.execute(
                    "INSERT INTO aliases (ref, scope, scope_id, name, seen_at, last_seen)
                     VALUES (?1, 'chat', ?2, ?3, ?4, ?4)
                     ON CONFLICT(ref, scope, scope_id, name) DO UPDATE SET
                         last_seen = excluded.last_seen",
                    params![reference, chat_scope, name, now],
                )?;
            }

            Ok(())
        })
        .await
    }

    /// The current display name for each of `refs` that has one; a ref with no
    /// recorded name is simply absent.
    pub async fn current_names(&self, refs: &[ActorRef]) -> Result<HashMap<ActorRef, String>> {
        let refs: Vec<String> = refs
            .iter()
            .map(|reference| reference.as_str().to_string())
            .collect();

        self.read(move |conn| {
            let mut names = HashMap::new();
            if refs.is_empty() {
                return Ok(names);
            }

            let placeholders = vec!["?"; refs.len()].join(", ");
            let sql = format!(
                "SELECT ref, current_name FROM channel_identities
                 WHERE current_name IS NOT NULL AND ref IN ({placeholders})"
            );

            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(params_from_iter(refs.iter()), |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;

            for row in rows {
                let (reference, name) = row?;
                names.insert(ActorRef::new(reference), name);
            }

            Ok(names)
        })
        .await
    }

    /// Every name ever recorded for a ref, oldest first (its rename history).
    pub async fn aliases(&self, reference: &ActorRef) -> Result<Vec<String>> {
        let reference = reference.as_str().to_string();

        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT name FROM aliases WHERE ref = ?1 GROUP BY name ORDER BY MIN(rowid)",
            )?;
            let rows = stmt.query_map(params![reference], |row| row.get::<_, String>(0))?;

            let mut names = Vec::new();
            for row in rows {
                names.push(row?);
            }

            Ok(names)
        })
        .await
    }

    /// The rename history of a ref: every distinct name with the first and the
    /// most recent sighting, newest sighting first. A name can come back after
    /// a rename, so the dates are tracked per name instead of per ref.
    pub async fn name_history(
        &self,
        reference: &ActorRef,
        limit: usize,
    ) -> Result<Vec<NameRecord>> {
        let reference = reference.as_str().to_string();

        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT name, MIN(seen_at), MAX(last_seen) FROM aliases
                 WHERE ref = ?1 GROUP BY name
                 ORDER BY MAX(last_seen) DESC, MIN(seen_at) DESC, MAX(rowid) DESC
                 LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![reference, limit as i64], |row| {
                Ok(NameRecord {
                    name: row.get(0)?,
                    first_seen: row.get(1)?,
                    last_seen: row.get(2)?,
                })
            })?;

            let mut history = Vec::new();
            for row in rows {
                history.push(row?);
            }

            Ok(history)
        })
        .await
    }

    /// `name_history` for many refs at once; a ref with no name is absent.
    pub async fn name_histories(
        &self,
        refs: &[ActorRef],
        limit: usize,
    ) -> Result<HashMap<ActorRef, Vec<NameRecord>>> {
        let mut histories = HashMap::new();

        for reference in refs {
            let history = self.name_history(reference, limit).await?;
            if !history.is_empty() {
                histories.insert(reference.clone(), history);
            }
        }

        Ok(histories)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::Channel;

    fn observation(reference: &str, name: Option<&str>) -> ObservedIdentity {
        ObservedIdentity {
            reference: ActorRef::new(reference),
            channel: Channel::Telegram,
            account_id: "default".to_string(),
            platform_id: "123456".to_string(),
            name: name.map(str::to_string),
            chat_scope: None,
        }
    }

    async fn memory_database() -> Database {
        Database::in_memory().await.unwrap()
    }

    #[tokio::test]
    async fn observing_records_the_current_name() {
        let database = memory_database().await;

        database
            .observe_identity(&observation("member_1", Some("Ali")))
            .await
            .unwrap();

        assert_eq!(
            database
                .current_names(&[ActorRef::new("member_1")])
                .await
                .unwrap(),
            HashMap::from([(ActorRef::new("member_1"), "Ali".to_string())])
        );
    }

    #[tokio::test]
    async fn renaming_updates_the_current_name_and_keeps_the_old_one() {
        let database = memory_database().await;

        database
            .observe_identity(&observation("member_1", Some("Ali")))
            .await
            .unwrap();
        database
            .observe_identity(&observation("member_1", Some("Alina")))
            .await
            .unwrap();

        assert_eq!(
            database
                .current_names(&[ActorRef::new("member_1")])
                .await
                .unwrap(),
            HashMap::from([(ActorRef::new("member_1"), "Alina".to_string())])
        );
        assert_eq!(
            database.aliases(&ActorRef::new("member_1")).await.unwrap(),
            vec!["Ali".to_string(), "Alina".to_string()]
        );
    }

    #[tokio::test]
    async fn the_history_keeps_both_names_and_when_each_was_seen() {
        let database = memory_database().await;

        database
            .observe_identity(&observation("member_1", Some("Ali")))
            .await
            .unwrap();
        database
            .observe_identity(&observation("member_1", Some("Alina")))
            .await
            .unwrap();

        let history = database
            .name_history(&ActorRef::new("member_1"), 10)
            .await
            .unwrap();

        assert_eq!(
            history
                .iter()
                .map(|record| record.name.as_str())
                .collect::<Vec<_>>(),
            vec!["Alina", "Ali"]
        );
        assert!(history[0].last_seen >= history[0].first_seen);
        assert!(history[1].first_seen <= history[0].first_seen);
    }

    #[tokio::test]
    async fn seeing_the_same_name_again_moves_only_its_last_sighting() {
        let database = memory_database().await;

        database
            .observe_identity(&observation("member_1", Some("Ali")))
            .await
            .unwrap();
        let first = database
            .name_history(&ActorRef::new("member_1"), 10)
            .await
            .unwrap();
        // Force a different clock reading for the second sighting.
        tokio::time::sleep(std::time::Duration::from_millis(3)).await;
        database
            .observe_identity(&observation("member_1", Some("Ali")))
            .await
            .unwrap();
        let second = database
            .name_history(&ActorRef::new("member_1"), 10)
            .await
            .unwrap();

        assert_eq!(second.len(), 1);
        assert_eq!(second[0].first_seen, first[0].first_seen);
        assert!(second[0].last_seen > first[0].last_seen);
    }

    #[tokio::test]
    async fn a_ref_without_a_name_is_absent_from_current_names() {
        let database = memory_database().await;

        database
            .observe_identity(&observation("member_x", None))
            .await
            .unwrap();

        assert!(
            database
                .current_names(&[ActorRef::new("member_x")])
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            database
                .aliases(&ActorRef::new("member_x"))
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_nameless_observation_does_not_erase_a_known_name() {
        let database = memory_database().await;

        database
            .observe_identity(&observation("member_1", Some("Ali")))
            .await
            .unwrap();
        database
            .observe_identity(&observation("member_1", None))
            .await
            .unwrap();

        assert_eq!(
            database
                .current_names(&[ActorRef::new("member_1")])
                .await
                .unwrap(),
            HashMap::from([(ActorRef::new("member_1"), "Ali".to_string())])
        );
    }

    #[tokio::test]
    async fn current_names_only_returns_the_requested_refs() {
        let database = memory_database().await;

        database
            .observe_identity(&observation("member_1", Some("Ali")))
            .await
            .unwrap();
        database
            .observe_identity(&observation("member_2", Some("Bo")))
            .await
            .unwrap();

        let names = database
            .current_names(&[ActorRef::new("member_2"), ActorRef::new("member_3")])
            .await
            .unwrap();

        assert_eq!(
            names,
            HashMap::from([(ActorRef::new("member_2"), "Bo".to_string())])
        );
    }

    #[tokio::test]
    async fn an_empty_ref_list_yields_no_names() {
        let database = memory_database().await;

        assert!(database.current_names(&[]).await.unwrap().is_empty());
    }
}
