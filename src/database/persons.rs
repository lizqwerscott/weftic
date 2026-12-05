//! The person layer: which channel refs are the same human.
//!
//! `channel_identities` records what a platform told us (a ref and its names).
//! `persons` is the interpretation on top: one row per human, with every ref
//! they own linked to it. Linking is the only way two chats become one
//! audience, so every merge is logged in `person_merges` and can be undone by
//! unlinking a ref.

use std::collections::{BTreeSet, HashMap};

use anyhow::{Result, bail};
use rusqlite::{OptionalExtension, params, params_from_iter};
use tracing::warn;

use crate::database::Database;
use crate::database::ticket_workers::ensure_column;
use crate::event::{ActorRef, Timestamp};
use crate::identity::fnv1a;
use crate::people::ConfigPerson;
use crate::projection::{PersonTag, Roster};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Person {
    pub id: String,
    pub display_name: Option<String>,
    pub is_owner: bool,
    pub is_bot: bool,
    pub created_at: i64,
    pub updated_at: i64,
}

/// A person plus every ref linked to them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonRow {
    pub person: Person,
    pub refs: Vec<String>,
}

/// A chat a person has spoken in, with the name they used there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonChat {
    pub chat_id: String,
    pub channel: String,
    pub chat_type: String,
    pub platform_id: String,
    pub alias: Option<String>,
    pub last_seen: i64,
}

/// A ref nobody has claimed yet, with the chats it appears in — the evidence
/// the webui shows before asking "is this you?".
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnclaimedRef {
    pub reference: String,
    pub name: Option<String>,
    pub chats: Vec<String>,
    pub last_seen: i64,
}

/// What one config-to-person sync changed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConfigPeopleSync {
    pub created: usize,
    pub linked: usize,
    pub removed: usize,
    pub conflicts: usize,
}

/// Separator for the ref list packed into one column.
const REF_SEPARATOR: char = '\u{1f}';

impl Database {
    pub(crate) async fn init_person_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS persons (
                     id           TEXT PRIMARY KEY,
                     display_name TEXT,
                     is_owner     INTEGER NOT NULL DEFAULT 0,
                     is_bot       INTEGER NOT NULL DEFAULT 0,
                     created_at   INTEGER NOT NULL,
                     updated_at   INTEGER NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS person_links (
                     ref        TEXT PRIMARY KEY,
                     person_id  TEXT NOT NULL REFERENCES persons(id) ON DELETE CASCADE,
                     source     TEXT NOT NULL,
                     confidence REAL NOT NULL DEFAULT 1.0,
                     created_at INTEGER NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS person_links_person ON person_links(person_id);
                 CREATE TABLE IF NOT EXISTS person_merges (
                     id          INTEGER PRIMARY KEY,
                     from_person TEXT NOT NULL,
                     into_person TEXT NOT NULL,
                     at          INTEGER NOT NULL
                 );",
            )?;

            ensure_column(conn, "persons", "config_key", "TEXT")?;
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS persons_config_key
                     ON persons(config_key) WHERE config_key IS NOT NULL",
                [],
            )?;

            Ok(())
        })
        .await
    }

    /// The person a ref belongs to, if anyone has claimed them.
    ///
    /// A `[people]` link is stored under its config principal
    /// (`telegram:42`), while an event carries the observed `member_<hex>`
    /// ref. `channel_identities` is the map between the two, so both spellings
    /// find the same person. A direct link wins when both exist.
    pub async fn person_for_ref(&self, reference: &ActorRef) -> Result<Option<Person>> {
        let reference = reference.as_str().to_string();

        self.read(move |conn| {
            let person = conn
                .query_row(
                    "SELECT p.id, p.display_name, p.is_owner, p.is_bot, p.created_at, p.updated_at
                       FROM persons p
                       JOIN person_links l ON l.person_id = p.id
                      WHERE l.ref = ?1
                         OR l.ref IN (
                             SELECT i.channel || ':' || i.platform_id
                               FROM channel_identities i
                              WHERE i.ref = ?1
                         )
                      ORDER BY CASE WHEN l.ref = ?1 THEN 0 ELSE 1 END
                      LIMIT 1",
                    params![reference],
                    person_row,
                )
                .optional()?;

            Ok(person)
        })
        .await
    }

    /// What the person layer knows about these refs, for the runtime context.
    pub async fn person_tags(&self, refs: &[ActorRef]) -> Result<HashMap<ActorRef, PersonTag>> {
        let refs: Vec<String> = refs
            .iter()
            .map(|reference| reference.as_str().to_string())
            .collect();

        self.read(move |conn| {
            let mut tags = HashMap::new();
            if refs.is_empty() {
                return Ok(tags);
            }

            let placeholders = vec!["?"; refs.len()].join(", ");
            let sql = format!(
                "SELECT l.ref, p.display_name, p.is_owner
                   FROM person_links l
                   JOIN persons p ON p.id = l.person_id
                  WHERE l.ref IN ({placeholders})"
            );
            let mut statement = conn.prepare(&sql)?;
            let mut rows = statement.query(params_from_iter(refs.iter()))?;
            while let Some(row) = rows.next()? {
                let reference: String = row.get(0)?;
                let name: Option<String> = row.get(1)?;
                let is_owner: bool = row.get(2)?;
                tags.insert(ActorRef::new(reference), PersonTag { name, is_owner });
            }

            // Config `[people]` links name the account by its principal; the
            // refs a batch carries are the observed ones. Tag through that
            // mapping without overriding a direct claim.
            let mut statement = conn.prepare(&format!(
                "SELECT i.ref, p.display_name, p.is_owner
                   FROM channel_identities i
                   JOIN person_links l ON l.ref = i.channel || ':' || i.platform_id
                   JOIN persons p ON p.id = l.person_id
                  WHERE i.ref IN ({placeholders})"
            ))?;
            let mut rows = statement.query(params_from_iter(refs.iter()))?;
            while let Some(row) = rows.next()? {
                let reference: String = row.get(0)?;
                let name: Option<String> = row.get(1)?;
                let is_owner: bool = row.get(2)?;
                tags.entry(ActorRef::new(reference))
                    .or_insert(PersonTag { name, is_owner });
            }

            Ok(tags)
        })
        .await
    }

    /// The projection roster for a batch: observed names plus the person layer.
    /// A missing person link simply leaves the ref untagged.
    pub async fn roster_for(&self, refs: &[ActorRef]) -> Result<Roster> {
        let names = self.current_names(refs).await?;
        let people = self.person_tags(refs).await?;

        Ok(Roster::from_names(names).with_people(people))
    }

    /// Every ref linked to a person.
    pub async fn person_refs(&self, id: &str) -> Result<Vec<String>> {
        let id = id.to_string();

        self.read(move |conn| {
            let mut statement =
                conn.prepare("SELECT ref FROM person_links WHERE person_id = ?1 ORDER BY ref")?;
            let refs = statement
                .query_map(params![id], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;

            Ok(refs)
        })
        .await
    }

    /// Claim `refs` as one person, merging any persons they already belonged to.
    ///
    /// The whole read-then-write runs on the single writer connection, so two
    /// concurrent claims cannot produce two persons for one ref.
    pub async fn claim(
        &self,
        refs: &[ActorRef],
        display_name: Option<String>,
        is_owner: bool,
    ) -> Result<String> {
        if refs.is_empty() {
            bail!("a claim needs at least one ref");
        }

        let refs: Vec<String> = refs
            .iter()
            .map(|reference| reference.as_str().to_string())
            .collect();
        let display_name = display_name
            .map(|name| name.trim().to_string())
            .filter(|name| !name.is_empty());
        let now = Timestamp::now().as_millis();

        self.write(move |conn| {
            let mut existing = Vec::new();
            {
                let placeholders = vec!["?"; refs.len()].join(", ");
                let sql = format!(
                    "SELECT p.id, p.created_at, p.rowid
                       FROM persons p
                       JOIN person_links l ON l.person_id = p.id
                      WHERE l.ref IN ({placeholders})
                      GROUP BY p.id"
                );
                let mut statement = conn.prepare(&sql)?;
                let rows = statement.query_map(params_from_iter(refs.iter()), |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                })?;
                for row in rows {
                    existing.push(row?);
                }
            }
            // Oldest wins the merge; the rowid breaks ties inside one
            // millisecond, so the earlier claim always survives.
            existing.sort_by_key(|(_, created_at, rowid)| (*created_at, *rowid));

            let target = existing
                .first()
                .map(|(id, _, _)| id.clone())
                .unwrap_or_else(|| person_id(&refs, now));

            conn.execute(
                "INSERT OR IGNORE INTO persons
                     (id, display_name, is_owner, is_bot, created_at, updated_at)
                 VALUES (?1, ?2, ?3, 0, ?4, ?4)",
                params![target, display_name, is_owner as i64, now],
            )?;

            for (other, _, _) in existing.iter().skip(1) {
                conn.execute(
                    "UPDATE person_links SET person_id = ?1 WHERE person_id = ?2",
                    params![target, other],
                )?;
                conn.execute(
                    "INSERT INTO person_merges (from_person, into_person, at) VALUES (?1, ?2, ?3)",
                    params![other, target, now],
                )?;
                conn.execute("DELETE FROM persons WHERE id = ?1", params![other])?;
            }

            for reference in &refs {
                conn.execute(
                    "INSERT INTO person_links (ref, person_id, source, confidence, created_at)
                     VALUES (?1, ?2, 'manual', 1.0, ?3)
                     ON CONFLICT(ref) DO UPDATE SET
                         person_id  = excluded.person_id,
                         source     = excluded.source,
                         confidence = excluded.confidence,
                         created_at = excluded.created_at",
                    params![reference, target, now],
                )?;
            }

            if is_owner {
                conn.execute(
                    "UPDATE persons SET is_owner = 0 WHERE id != ?1",
                    params![target],
                )?;
            }

            conn.execute(
                "UPDATE persons
                    SET display_name = COALESCE(?1, display_name),
                        is_owner     = MAX(is_owner, ?2),
                        updated_at   = ?3
                  WHERE id = ?4",
                params![display_name, is_owner as i64, now, target],
            )?;

            Ok(target)
        })
        .await
    }

    /// Apply the `[people]` table to `persons`/`person_links`.
    ///
    /// Config links never overwrite a manual claim. If one config person spans
    /// two manually claimed people, it is reported as a conflict and skipped.
    pub async fn sync_config_people(&self, people: Vec<ConfigPerson>) -> Result<ConfigPeopleSync> {
        let mut seen = BTreeSet::new();
        for person in &people {
            if person.key.is_empty() {
                bail!("config person key must not be empty");
            }
            if person.accounts.is_empty() {
                bail!("person `{}` has no accounts", person.key);
            }
            for account in &person.accounts {
                if !seen.insert(account.clone()) {
                    bail!("account `{account}` is declared by more than one config person");
                }
            }
        }

        let now = Timestamp::now().as_millis();
        let keys: Vec<String> = people.iter().map(|person| person.key.clone()).collect();

        self.write(move |conn| {
            let mut sync = ConfigPeopleSync::default();
            let mut owners = BTreeSet::new();

            for person in &people {
                let manual = manual_targets(conn, &person.accounts)?;
                if manual.len() > 1 {
                    sync.conflicts += 1;
                    warn!(
                        target: "people",
                        person = %person.key,
                        "config person spans {} manually claimed people; skipping",
                        manual.len()
                    );
                    continue;
                }

                let target = if let Some(target) = manual.into_iter().next() {
                    target
                } else if let Some(target) = config_target(conn, &person.key)? {
                    target
                } else {
                    let linked = config_targets(conn, &person.accounts)?;
                    if linked.len() > 1 {
                        sync.conflicts += 1;
                        warn!(
                            target: "people",
                            person = %person.key,
                            "config person spans {} config linked people; skipping",
                            linked.len()
                        );
                        continue;
                    }
                    if let Some(target) = linked.into_iter().next() {
                        conn.execute(
                            "UPDATE persons SET config_key = ?1 WHERE id = ?2 AND config_key IS NULL",
                            params![&person.key, &target],
                        )?;
                        target
                    } else {
                        let target = person_id(&person.accounts, now);
                        let display = person.display_name.as_deref().unwrap_or(&person.key);
                        conn.execute(
                            "INSERT INTO persons
                                 (id, display_name, is_owner, is_bot, created_at, updated_at, config_key)
                             VALUES (?1, ?2, 0, 0, ?3, ?3, ?4)",
                            params![&target, display, now, &person.key],
                        )?;
                        sync.created += 1;
                        target
                    }
                };

                let placeholders = vec!["?"; person.accounts.len()].join(", ");
                let sql = format!(
                    "DELETE FROM person_links
                      WHERE source = 'config' AND person_id != ?1 AND ref IN ({placeholders})"
                );
                let mut values: Vec<&dyn rusqlite::ToSql> =
                    Vec::with_capacity(person.accounts.len() + 1);
                values.push(&target);
                for account in &person.accounts {
                    values.push(account);
                }
                conn.execute(&sql, params_from_iter(values))?;

                for account in &person.accounts {
                    let inserted = conn.execute(
                        "INSERT INTO person_links (ref, person_id, source, confidence, created_at)
                         VALUES (?1, ?2, 'config', 1.0, ?3)
                         ON CONFLICT(ref) DO NOTHING",
                        params![account, &target, now],
                    )?;
                    sync.linked += inserted;
                }

                let has_manual: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM person_links WHERE person_id = ?1 AND source = 'manual')",
                    params![&target],
                    |row| row.get(0),
                )?;
                let display = person.display_name.as_deref().unwrap_or(&person.key);
                if has_manual {
                    conn.execute(
                        "UPDATE persons
                            SET display_name = COALESCE(NULLIF(TRIM(display_name), ''), ?1),
                                updated_at = ?2
                          WHERE id = ?3",
                        params![display, now, &target],
                    )?;
                } else {
                    conn.execute(
                        "UPDATE persons
                            SET display_name = ?1, updated_at = ?2, config_key = ?3
                          WHERE id = ?4",
                        params![display, now, &person.key, &target],
                    )?;
                }

                if person.is_owner {
                    owners.insert(target);
                }
            }

            if keys.is_empty() {
                conn.execute(
                    "DELETE FROM person_links
                      WHERE source = 'config'
                        AND person_id IN (SELECT id FROM persons WHERE config_key IS NOT NULL)",
                    [],
                )?;
            } else {
                let placeholders = vec!["?"; keys.len()].join(", ");
                let sql = format!(
                    "DELETE FROM person_links
                      WHERE source = 'config'
                        AND person_id IN (
                            SELECT id FROM persons
                             WHERE config_key IS NOT NULL AND config_key NOT IN ({placeholders})
                        )"
                );
                conn.execute(&sql, params_from_iter(keys.iter()))?;
            }

            sync.removed += conn.execute(
                "DELETE FROM persons
                  WHERE config_key IS NOT NULL
                    AND NOT EXISTS (SELECT 1 FROM person_links WHERE person_id = persons.id)",
                [],
            )?;

            if !owners.is_empty() {
                conn.execute("UPDATE persons SET is_owner = 0", [])?;
                for target in &owners {
                    conn.execute(
                        "UPDATE persons SET is_owner = 1, updated_at = ?1 WHERE id = ?2",
                        params![now, target],
                    )?;
                }
            }

            Ok(sync)
        })
        .await
    }

    /// Detach a ref from its person. The person row goes away with its last
    /// ref, so an abandoned claim leaves nothing behind.
    pub async fn unclaim(&self, reference: &ActorRef) -> Result<bool> {
        let reference = reference.as_str().to_string();

        self.write(move |conn| {
            let person: Option<String> = conn
                .query_row(
                    "SELECT person_id FROM person_links WHERE ref = ?1",
                    params![reference],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(person) = person else {
                return Ok(false);
            };

            conn.execute(
                "DELETE FROM person_links WHERE ref = ?1",
                params![reference],
            )?;

            let left: i64 = conn.query_row(
                "SELECT COUNT(*) FROM person_links WHERE person_id = ?1",
                params![person],
                |row| row.get(0),
            )?;
            if left == 0 {
                conn.execute("DELETE FROM persons WHERE id = ?1", params![person])?;
            }

            Ok(true)
        })
        .await
    }

    /// Every person, owner first, each with the refs linked to them.
    pub async fn list_persons(&self) -> Result<Vec<PersonRow>> {
        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT p.id, p.display_name, p.is_owner, p.is_bot, p.created_at, p.updated_at,
                        (SELECT GROUP_CONCAT(ref, char(31))
                           FROM person_links l WHERE l.person_id = p.id)
                   FROM persons p
                  ORDER BY p.is_owner DESC, p.updated_at DESC, p.id",
            )?;
            let rows = statement.query_map([], |row| {
                let refs: Option<String> = row.get(6)?;
                Ok(PersonRow {
                    person: person_row(row)?,
                    refs: refs
                        .map(|refs| {
                            refs.split(REF_SEPARATOR)
                                .map(str::to_string)
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default(),
                })
            })?;

            let mut persons = Vec::new();
            for row in rows {
                persons.push(row?);
            }

            Ok(persons)
        })
        .await
    }

    pub async fn person(&self, id: &str) -> Result<Option<Person>> {
        let id = id.to_string();

        self.read(move |conn| {
            let person = conn
                .query_row(
                    "SELECT id, display_name, is_owner, is_bot, created_at, updated_at
                       FROM persons WHERE id = ?1",
                    params![id],
                    person_row,
                )
                .optional()?;

            Ok(person)
        })
        .await
    }

    /// The chats a person has spoken in, most recent first.
    pub async fn person_chats(&self, id: &str) -> Result<Vec<PersonChat>> {
        let id = id.to_string();

        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT c.id, c.channel, c.chat_type, c.platform_id, i.current_name, m.last_seen
                   FROM person_links l
                   JOIN memberships m ON m.member_ref = l.ref
                   JOIN chats c       ON c.id = m.chat_id
                   LEFT JOIN channel_identities i ON i.ref = l.ref
                  WHERE l.person_id = ?1
                  ORDER BY m.last_seen DESC, c.id",
            )?;
            let rows = statement.query_map(params![id], |row| {
                Ok(PersonChat {
                    chat_id: row.get(0)?,
                    channel: row.get(1)?,
                    chat_type: row.get(2)?,
                    platform_id: row.get(3)?,
                    alias: row.get(4)?,
                    last_seen: row.get(5)?,
                })
            })?;

            let mut chats = Vec::new();
            for row in rows {
                chats.push(row?);
            }

            Ok(chats)
        })
        .await
    }

    /// Refs seen in a chat but not linked to any person yet — the claim inbox.
    ///
    /// A ref counts as claimed when either the observed ref itself or the
    /// config principal it resolves to (`telegram:42`) has a person_links row:
    /// a `[people]` entry must not keep offering accounts it already owns.
    pub async fn unclaimed_refs(&self, limit: usize) -> Result<Vec<UnclaimedRef>> {
        let limit = limit as i64;

        self.read(move |conn| {
            let mut statement = conn.prepare(
                "SELECT i.ref, i.current_name, i.updated_at
                   FROM channel_identities i
                  WHERE NOT EXISTS (
                      SELECT 1 FROM person_links l
                       WHERE l.ref = i.ref
                          OR l.ref = i.channel || ':' || i.platform_id
                  )
                  ORDER BY i.updated_at DESC, i.ref
                  LIMIT ?1",
            )?;
            let rows = statement.query_map(params![limit], |row| {
                Ok(UnclaimedRef {
                    reference: row.get(0)?,
                    name: row.get(1)?,
                    chats: Vec::new(),
                    last_seen: row.get(2)?,
                })
            })?;

            let mut refs = Vec::new();
            for row in rows {
                refs.push(row?);
            }

            if refs.is_empty() {
                return Ok(refs);
            }

            let names: Vec<String> = refs
                .iter()
                .map(|unclaimed| unclaimed.reference.clone())
                .collect();
            let placeholders = vec!["?"; names.len()].join(", ");
            let sql = format!(
                "SELECT m.member_ref, c.id
                   FROM memberships m
                   JOIN chats c ON c.id = m.chat_id
                  WHERE m.member_ref IN ({placeholders})
                  ORDER BY m.last_seen DESC"
            );
            let mut statement = conn.prepare(&sql)?;
            let rows = statement.query_map(params_from_iter(names.iter()), |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            let mut chats: std::collections::HashMap<String, Vec<String>> =
                std::collections::HashMap::new();
            for row in rows {
                let (reference, chat) = row?;
                chats.entry(reference).or_default().push(chat);
            }

            for unclaimed in &mut refs {
                if let Some(found) = chats.remove(&unclaimed.reference) {
                    unclaimed.chats = found;
                }
            }

            Ok(refs)
        })
        .await
    }
}

fn manual_targets(
    conn: &rusqlite::Connection,
    accounts: &[String],
) -> rusqlite::Result<BTreeSet<String>> {
    if accounts.is_empty() {
        return Ok(BTreeSet::new());
    }
    let placeholders = vec!["?"; accounts.len()].join(", ");
    let sql = format!(
        "SELECT DISTINCT person_id FROM person_links
          WHERE source = 'manual' AND ref IN ({placeholders})"
    );
    let mut statement = conn.prepare(&sql)?;
    let rows = statement.query_map(params_from_iter(accounts.iter()), |row| row.get(0))?;
    let mut targets = BTreeSet::new();
    for row in rows {
        targets.insert(row?);
    }
    Ok(targets)
}

fn config_target(conn: &rusqlite::Connection, key: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT id FROM persons WHERE config_key = ?1",
        params![key],
        |row| row.get(0),
    )
    .optional()
}

fn config_targets(
    conn: &rusqlite::Connection,
    accounts: &[String],
) -> rusqlite::Result<BTreeSet<String>> {
    if accounts.is_empty() {
        return Ok(BTreeSet::new());
    }
    let placeholders = vec!["?"; accounts.len()].join(", ");
    let sql = format!(
        "SELECT DISTINCT person_id FROM person_links
          WHERE source = 'config' AND ref IN ({placeholders})"
    );
    let mut statement = conn.prepare(&sql)?;
    let rows = statement.query_map(params_from_iter(accounts.iter()), |row| row.get(0))?;
    let mut targets = BTreeSet::new();
    for row in rows {
        targets.insert(row?);
    }
    Ok(targets)
}

fn person_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Person> {
    Ok(Person {
        id: row.get(0)?,
        display_name: row.get(1)?,
        is_owner: row.get::<_, i64>(2)? != 0,
        is_bot: row.get::<_, i64>(3)? != 0,
        created_at: row.get(4)?,
        updated_at: row.get(5)?,
    })
}

/// A stable-looking opaque id; collisions are handled by the primary key.
fn person_id(refs: &[String], now: i64) -> String {
    let key = format!("{}\u{1f}{now}", refs.join(","));
    format!("person_{:016x}", fnv1a(key.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn memory_database() -> Database {
        Database::in_memory().await.unwrap()
    }

    fn reference(value: &str) -> ActorRef {
        ActorRef::new(value)
    }

    #[tokio::test]
    async fn claiming_a_new_ref_creates_a_person() {
        let database = memory_database().await;

        let person = database
            .claim(&[reference("member_a")], Some("Ali".to_string()), false)
            .await
            .unwrap();

        let found = database
            .person_for_ref(&reference("member_a"))
            .await
            .unwrap();

        assert_eq!(found.map(|person| person.id), Some(person));
    }

    #[tokio::test]
    async fn claiming_the_same_ref_twice_keeps_one_person() {
        let database = memory_database().await;

        let first = database
            .claim(&[reference("member_a")], None, false)
            .await
            .unwrap();
        let second = database
            .claim(&[reference("member_a")], None, false)
            .await
            .unwrap();

        assert_eq!(first, second);
        assert_eq!(database.list_persons().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn claiming_two_claimed_refs_merges_their_persons() {
        let database = memory_database().await;

        let telegram = database
            .claim(&[reference("member_a")], Some("Ali".to_string()), false)
            .await
            .unwrap();
        let qq = database
            .claim(&[reference("member_b")], Some("Ali".to_string()), false)
            .await
            .unwrap();
        assert_ne!(telegram, qq);

        let merged = database
            .claim(
                &[reference("member_a"), reference("member_b")],
                Some("Ali".to_string()),
                false,
            )
            .await
            .unwrap();

        let persons = database.list_persons().await.unwrap();

        assert_eq!(persons.len(), 1);
        assert_eq!(persons[0].person.id, merged);
        assert_eq!(merged, telegram, "the oldest person survives a merge");
        assert_eq!(persons[0].refs.len(), 2);
        assert_eq!(
            database
                .person_for_ref(&reference("member_b"))
                .await
                .unwrap()
                .map(|person| person.id),
            Some(merged)
        );
    }

    #[tokio::test]
    async fn the_newest_claim_sets_the_display_name() {
        let database = memory_database().await;

        database
            .claim(&[reference("member_a")], Some("Ali".to_string()), false)
            .await
            .unwrap();
        database
            .claim(&[reference("member_a")], Some("Alina".to_string()), false)
            .await
            .unwrap();

        assert_eq!(
            database.list_persons().await.unwrap()[0]
                .person
                .display_name
                .as_deref(),
            Some("Alina")
        );
    }

    #[tokio::test]
    async fn only_one_person_can_be_the_owner() {
        let database = memory_database().await;

        database
            .claim(&[reference("member_a")], None, true)
            .await
            .unwrap();
        let owner = database
            .claim(&[reference("member_b")], None, true)
            .await
            .unwrap();

        let persons = database.list_persons().await.unwrap();

        assert_eq!(persons.len(), 2);
        assert_eq!(persons[0].person.id, owner, "the owner sorts first");
        assert_eq!(
            persons.iter().filter(|row| row.person.is_owner).count(),
            1,
            "claiming a second owner demotes the first"
        );
    }

    #[tokio::test]
    async fn unclaiming_the_last_ref_removes_the_person() {
        let database = memory_database().await;

        database
            .claim(&[reference("member_a")], None, false)
            .await
            .unwrap();

        assert!(database.unclaim(&reference("member_a")).await.unwrap());
        assert!(database.list_persons().await.unwrap().is_empty());
        assert!(
            database
                .person_for_ref(&reference("member_a"))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn unclaiming_one_ref_keeps_the_rest_of_the_person() {
        let database = memory_database().await;

        let person = database
            .claim(&[reference("member_a"), reference("member_b")], None, false)
            .await
            .unwrap();

        assert!(database.unclaim(&reference("member_a")).await.unwrap());

        let persons = database.list_persons().await.unwrap();

        assert_eq!(persons.len(), 1);
        assert_eq!(persons[0].person.id, person);
        assert_eq!(persons[0].refs, vec!["member_b".to_string()]);
    }

    #[tokio::test]
    async fn unclaiming_an_unknown_ref_reports_nothing_removed() {
        let database = memory_database().await;

        assert!(!database.unclaim(&reference("member_zz")).await.unwrap());
    }

    #[tokio::test]
    async fn a_claim_without_refs_is_rejected() {
        let database = memory_database().await;

        let error = database.claim(&[], None, false).await.unwrap_err();

        assert_eq!(error.to_string(), "a claim needs at least one ref");
    }

    #[tokio::test]
    async fn an_empty_display_name_is_ignored() {
        let database = memory_database().await;

        database
            .claim(&[reference("member_a")], Some("   ".to_string()), false)
            .await
            .unwrap();

        assert_eq!(
            database.list_persons().await.unwrap()[0]
                .person
                .display_name,
            None
        );
    }

    fn config_person(key: &str, display_name: Option<&str>, accounts: &[&str]) -> ConfigPerson {
        ConfigPerson {
            key: key.to_string(),
            display_name: display_name.map(str::to_string),
            accounts: accounts.iter().map(|account| account.to_string()).collect(),
            is_owner: false,
        }
    }

    #[tokio::test]
    async fn config_people_are_synced_once_and_keep_display_names() {
        let database = memory_database().await;
        let people = vec![ConfigPerson {
            is_owner: true,
            ..config_person("me", Some("小明"), &["telegram:1", "qq:2"])
        }];

        let first = database.sync_config_people(people.clone()).await.unwrap();

        assert_eq!(first.created, 1);
        assert_eq!(first.linked, 2);
        assert_eq!(first.removed, 0);
        assert_eq!(first.conflicts, 0);

        let persons = database.list_persons().await.unwrap();
        assert_eq!(persons.len(), 1);
        assert_eq!(persons[0].person.display_name.as_deref(), Some("小明"));
        assert!(persons[0].person.is_owner);
        let mut refs = persons[0].refs.clone();
        refs.sort();
        assert_eq!(refs, vec!["qq:2".to_string(), "telegram:1".to_string()]);

        let second = database.sync_config_people(people).await.unwrap();

        assert_eq!(second.created, 0);
        assert_eq!(second.linked, 0);
        assert_eq!(second.removed, 0);
        assert_eq!(database.list_persons().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_manual_claim_survives_the_config_sync() {
        let database = memory_database().await;
        database
            .claim(&[reference("telegram:1")], Some("Ali".to_string()), false)
            .await
            .unwrap();

        let sync = database
            .sync_config_people(vec![config_person(
                "me",
                Some("小明"),
                &["telegram:1", "qq:2"],
            )])
            .await
            .unwrap();

        assert_eq!(sync.created, 0);
        assert_eq!(sync.conflicts, 0);
        let persons = database.list_persons().await.unwrap();
        assert_eq!(persons.len(), 1);
        assert_eq!(persons[0].person.display_name.as_deref(), Some("Ali"));
        let mut refs = persons[0].refs.clone();
        refs.sort();
        assert_eq!(refs, vec!["qq:2".to_string(), "telegram:1".to_string()]);
    }

    #[tokio::test]
    async fn a_config_entry_that_spans_two_manual_people_is_a_conflict() {
        let database = memory_database().await;
        database
            .claim(&[reference("member_a")], Some("Ali".to_string()), false)
            .await
            .unwrap();
        database
            .claim(&[reference("member_b")], Some("Bob".to_string()), false)
            .await
            .unwrap();

        let sync = database
            .sync_config_people(vec![config_person(
                "me",
                Some("小明"),
                &["member_a", "member_b"],
            )])
            .await
            .unwrap();

        assert_eq!(sync.conflicts, 1);
        assert_eq!(sync.created, 0);
        let persons = database.list_persons().await.unwrap();
        assert_eq!(persons.len(), 2);
        assert!(
            persons
                .iter()
                .all(|row| row.person.display_name.as_deref() != Some("小明"))
        );
    }

    #[tokio::test]
    async fn a_config_rename_updates_a_config_only_person() {
        let database = memory_database().await;
        database
            .sync_config_people(vec![config_person("me", Some("小明"), &["member_a"])])
            .await
            .unwrap();
        database
            .sync_config_people(vec![config_person("me", Some("小明同学"), &["member_a"])])
            .await
            .unwrap();

        assert_eq!(
            database.list_persons().await.unwrap()[0]
                .person
                .display_name
                .as_deref(),
            Some("小明同学")
        );
    }

    #[tokio::test]
    async fn removing_a_config_person_removes_its_config_links() {
        let database = memory_database().await;
        database
            .sync_config_people(vec![config_person(
                "me",
                Some("小明"),
                &["member_a", "member_b"],
            )])
            .await
            .unwrap();

        let sync = database.sync_config_people(Vec::new()).await.unwrap();

        assert_eq!(sync.removed, 1);
        assert!(database.list_persons().await.unwrap().is_empty());
        assert!(
            database
                .person_for_ref(&reference("member_a"))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn a_config_entry_can_add_an_unclaimed_account_to_a_manual_person() {
        let database = memory_database().await;
        let person = database
            .claim(&[reference("member_a")], Some("Ali".to_string()), false)
            .await
            .unwrap();

        let sync = database
            .sync_config_people(vec![config_person(
                "me",
                Some("小明"),
                &["member_a", "member_b"],
            )])
            .await
            .unwrap();

        assert_eq!(sync.conflicts, 0);
        assert_eq!(sync.created, 0);
        let persons = database.list_persons().await.unwrap();
        assert_eq!(persons.len(), 1);
        assert_eq!(persons[0].person.id, person);
        assert_eq!(persons[0].person.display_name.as_deref(), Some("Ali"));
        assert_eq!(persons[0].refs.len(), 2);
    }

    #[tokio::test]
    async fn a_config_principal_resolves_through_the_observed_ref() {
        let database = memory_database().await;
        let reference =
            crate::identity::member_ref(crate::channel::Channel::Telegram, "default", "42");
        database
            .sync_config_people(vec![ConfigPerson {
                is_owner: true,
                ..config_person("me", Some("小明"), &["telegram:42"])
            }])
            .await
            .unwrap();

        // The first event names the account the config pointed at.
        database
            .observe_identity(&crate::identity::ObservedIdentity {
                reference: reference.clone(),
                channel: crate::channel::Channel::Telegram,
                account_id: "default".to_string(),
                platform_id: "42".to_string(),
                name: None,
                chat_scope: None,
            })
            .await
            .unwrap();

        let person = database
            .person_for_ref(&reference)
            .await
            .unwrap()
            .expect("the config account should resolve to its person");
        assert_eq!(person.display_name.as_deref(), Some("小明"));
        assert!(person.is_owner);

        let tags = database
            .person_tags(std::slice::from_ref(&reference))
            .await
            .unwrap();
        assert_eq!(
            tags.get(&reference),
            Some(&PersonTag {
                name: Some("小明".to_string()),
                is_owner: true,
            })
        );
    }

    #[tokio::test]
    async fn a_direct_claim_wins_over_the_config_principal() {
        let database = memory_database().await;
        let reference =
            crate::identity::member_ref(crate::channel::Channel::Telegram, "default", "42");
        database
            .sync_config_people(vec![config_person("me", Some("小明"), &["telegram:42"])])
            .await
            .unwrap();
        database
            .observe_identity(&crate::identity::ObservedIdentity {
                reference: reference.clone(),
                channel: crate::channel::Channel::Telegram,
                account_id: "default".to_string(),
                platform_id: "42".to_string(),
                name: None,
                chat_scope: None,
            })
            .await
            .unwrap();
        let claimed = database
            .claim(
                std::slice::from_ref(&reference),
                Some("Ali".to_string()),
                false,
            )
            .await
            .unwrap();

        let person = database
            .person_for_ref(&reference)
            .await
            .unwrap()
            .expect("the manual claim should win");

        assert_eq!(person.id, claimed);
        assert_eq!(person.display_name.as_deref(), Some("Ali"));
    }

    #[tokio::test]
    async fn a_config_principal_hides_its_observed_ref_from_the_claim_inbox() {
        let database = memory_database().await;
        let configured =
            crate::identity::member_ref(crate::channel::Channel::Telegram, "default", "42");
        let stranger =
            crate::identity::member_ref(crate::channel::Channel::Telegram, "default", "99");
        database
            .sync_config_people(vec![config_person("me", Some("小明"), &["telegram:42"])])
            .await
            .unwrap();
        for (reference, platform_id) in [(&configured, "42"), (&stranger, "99")] {
            database
                .observe_identity(&crate::identity::ObservedIdentity {
                    reference: (*reference).clone(),
                    channel: crate::channel::Channel::Telegram,
                    account_id: "default".to_string(),
                    platform_id: platform_id.to_string(),
                    name: None,
                    chat_scope: None,
                })
                .await
                .unwrap();
        }

        let unclaimed = database.unclaimed_refs(10).await.unwrap();
        let refs: Vec<&str> = unclaimed.iter().map(|row| row.reference.as_str()).collect();
        assert_eq!(refs, vec![stranger.as_str()]);
    }
}
