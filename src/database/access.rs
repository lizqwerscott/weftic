//! The admission rules: who may open a turn, stored as data instead of TOML.
//!
//! `[access]` in the config file is a **declaration**: every start reconciles it
//! into this table (its rows are tagged `source = 'config'`), and the table is
//! what the gate reads. A `config` row the file no longer declares is deleted, so
//! the file can withdraw a rule; a `ui` row belongs to the operator and the
//! reconcile never touches it. That makes the table the single runtime source:
//! the webui reads it and edits its own rows while the gateway runs.

use anyhow::{Result, bail};
use rusqlite::{OptionalExtension, params};

use crate::access::{AccessPolicy, GroupAccess, Waiver};
use crate::database::Database;
use crate::event::Timestamp;

/// One stored rule. `kind` decides what `subject` and `actor` mean:
/// `dm` allows a DM principal, `group` admits a group, `deny` ignores one member
/// inside a group, and the two `waive_*` kinds are admission cells.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessRule {
    pub id: i64,
    pub kind: String,
    pub subject: String,
    pub actor: Option<String>,
    /// `config` (declared by `[access]`, replaced on every start) or `ui`.
    pub source: String,
    pub created_at: i64,
}

impl AccessRule {
    pub const DM: &str = "dm";
    pub const GROUP: &str = "group";
    pub const DENY: &str = "deny";
    /// Cell for chats that are not listed: who may open a turn by addressing the
    /// bot. Its subject is always `*`.
    pub const WAIVE_ADDRESSED: &str = "waive_addressed";
    /// Cell for a listed group (subject = group id) or an unlisted chat
    /// (subject = `*`): who may open a turn without addressing the bot.
    pub const WAIVE_UNADDRESSED: &str = "waive_unaddressed";
    /// The `soft` variant of [`Self::WAIVE_UNADDRESSED`]: the lexical filter
    /// decides per message. Actor is always `*`.
    pub const WAIVE_UNADDRESSED_SOFT: &str = "waive_unaddressed_soft";
    /// The config file declared this row; it is reconciled on every start and
    /// cannot be deleted from the webui.
    pub const SOURCE_CONFIG: &str = "config";
    /// The operator created this row; the reconcile leaves it alone.
    pub const SOURCE_UI: &str = "ui";
    /// Actor wildcard: the cell allows everyone, or the subject wildcard: the
    /// cells of chats that are not listed. No principal contains `:`, so `*`
    /// cannot collide with a real account.
    pub const EVERYONE: &str = "*";

    pub fn is_known_kind(kind: &str) -> bool {
        matches!(
            kind,
            Self::DM
                | Self::GROUP
                | Self::DENY
                | Self::WAIVE_ADDRESSED
                | Self::WAIVE_UNADDRESSED
                | Self::WAIVE_UNADDRESSED_SOFT
        )
    }

    /// Whether the kind is an admission cell rather than a whole-chat rule.
    pub fn is_waiver(kind: &str) -> bool {
        matches!(
            kind,
            Self::WAIVE_ADDRESSED | Self::WAIVE_UNADDRESSED | Self::WAIVE_UNADDRESSED_SOFT
        )
    }
}

/// What one reconcile did, for the startup log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reconcile {
    pub inserted: usize,
    pub removed: usize,
}

/// Why a delete did not remove a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoveOutcome {
    Removed,
    NotFound,
    /// The row comes from `[access]`; editing the file (and restarting) is the
    /// only way to withdraw it.
    Locked,
}

impl Database {
    pub(crate) async fn init_access_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS access_rules (
                     id         INTEGER PRIMARY KEY AUTOINCREMENT,
                     kind       TEXT NOT NULL,
                     subject    TEXT NOT NULL,
                     actor      TEXT,
                     source     TEXT NOT NULL DEFAULT 'ui',
                     created_at INTEGER NOT NULL
                 );
                 CREATE UNIQUE INDEX IF NOT EXISTS access_rules_unique
                     ON access_rules (kind, subject, COALESCE(actor, ''));",
            )?;
            // A table written before the reconcile existed has no `source`
            // column; its rows are the operator's own, so they default to `ui`
            // and the first reconcile will not delete them.
            if !column_exists(conn, "access_rules", "source")? {
                conn.execute(
                    "ALTER TABLE access_rules ADD COLUMN source TEXT NOT NULL DEFAULT 'ui'",
                    [],
                )?;
            }
            Ok(())
        })
        .await
    }

    /// Every rule, oldest first, for the webui table.
    pub async fn access_rules(&self) -> Result<Vec<AccessRule>> {
        self.read(|conn| {
            let mut statement = conn.prepare(
                "SELECT id, kind, subject, actor, source, created_at
                   FROM access_rules
                  ORDER BY id",
            )?;
            let rules = statement
                .query_map([], |row| {
                    Ok(AccessRule {
                        id: row.get(0)?,
                        kind: row.get(1)?,
                        subject: row.get(2)?,
                        actor: row.get(3)?,
                        source: row.get(4)?,
                        created_at: row.get(5)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;

            Ok(rules)
        })
        .await
    }

    /// The rules as the online gate wants them.
    pub async fn access_policy(&self) -> Result<AccessPolicy> {
        Ok(policy_from(&self.access_rules().await?))
    }

    /// Add one rule the operator owns (`source = 'ui'`).
    pub async fn add_access_rule(
        &self,
        kind: &str,
        subject: &str,
        actor: Option<&str>,
    ) -> Result<i64> {
        if !AccessRule::is_known_kind(kind) {
            bail!("unknown access rule kind `{kind}`");
        }
        let subject = subject.trim();
        if subject.is_empty() {
            bail!("an access rule needs a subject");
        }
        let actor = actor.map(str::trim).filter(|value| !value.is_empty());

        if AccessRule::is_waiver(kind) {
            if kind == AccessRule::WAIVE_ADDRESSED && subject != AccessRule::EVERYONE {
                bail!("a `{kind}` rule only applies to unlisted chats; use `*` as the subject");
            }
            if subject != AccessRule::EVERYONE && !subject.contains(':') {
                bail!(
                    "access rule subject `{subject}` must be `*` or a `channel:id` principal; \
                     group accounts with `[people]` in the config file and list the accounts here"
                );
            }
            let Some(actor) = actor else {
                bail!(
                    "a `{kind}` rule needs an actor: `*` for everyone, or a `channel:id` principal"
                );
            };
            if actor != AccessRule::EVERYONE && !actor.contains(':') {
                bail!(
                    "access rule actor `{actor}` must be `*` or a `channel:id` principal; \
                     group accounts with `[people]` in the config file and list the accounts here"
                );
            }
            if kind == AccessRule::WAIVE_UNADDRESSED_SOFT && actor != AccessRule::EVERYONE {
                bail!("a `{kind}` rule takes only `*` as its actor");
            }
        } else {
            if !subject.contains(':') {
                bail!(
                    "access rule subject `{subject}` must be a `channel:id` principal; \
                     group accounts with `[people]` in the config file and list the accounts here"
                );
            }
            if kind == AccessRule::DENY && actor.is_none() {
                bail!("a deny rule needs an actor");
            }
            if let Some(actor) = actor
                && !actor.contains(':')
            {
                bail!(
                    "access rule actor `{actor}` must be a `channel:id` principal; \
                     group accounts with `[people]` in the config file and list the accounts here"
                );
            }
            if kind != AccessRule::DENY && actor.is_some() {
                bail!("only a deny or waive rule takes an actor");
            }
        }

        let kind = kind.to_string();
        let subject = subject.to_string();
        let actor = actor.map(str::to_string);
        let now = Timestamp::now().as_millis();

        self.write(move |conn| {
            // A cell for one group needs that group to be admitted; a dangling
            // cell would only be ignored by the gate.
            if matches!(
                kind.as_str(),
                AccessRule::WAIVE_UNADDRESSED | AccessRule::WAIVE_UNADDRESSED_SOFT
            ) && subject != AccessRule::EVERYONE
            {
                let listed: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM access_rules WHERE kind = ?1 AND subject = ?2",
                    params![AccessRule::GROUP, subject],
                    |row| row.get(0),
                )?;
                if listed == 0 {
                    bail!("no `group` rule for `{subject}`; add the group first");
                }
            }
            conn.execute(
                "INSERT OR IGNORE INTO access_rules (kind, subject, actor, source, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![kind, subject, actor, AccessRule::SOURCE_UI, now],
            )?;
            let id = conn.query_row(
                "SELECT id FROM access_rules
                  WHERE kind = ?1 AND subject = ?2 AND COALESCE(actor, '') = COALESCE(?3, '')",
                params![kind, subject, actor],
                |row| row.get::<_, i64>(0),
            )?;

            Ok(id)
        })
        .await
    }

    /// Delete one operator rule. A `config` row is locked; removing a group row
    /// also removes the cells of that group, which would otherwise come back
    /// when the group is re-added.
    pub async fn remove_access_rule(&self, id: i64) -> Result<RemoveOutcome> {
        self.write(move |conn| {
            let transaction = conn.transaction()?;
            let found = transaction
                .query_row(
                    "SELECT kind, subject, source FROM access_rules WHERE id = ?1",
                    params![id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                        ))
                    },
                )
                .optional()?;
            let Some((kind, subject, source)) = found else {
                return Ok(RemoveOutcome::NotFound);
            };
            if source == AccessRule::SOURCE_CONFIG {
                return Ok(RemoveOutcome::Locked);
            }
            if kind == AccessRule::GROUP {
                transaction.execute(
                    "DELETE FROM access_rules
                      WHERE kind IN (?1, ?2) AND subject = ?3 AND source = ?4",
                    params![
                        AccessRule::WAIVE_UNADDRESSED,
                        AccessRule::WAIVE_UNADDRESSED_SOFT,
                        subject,
                        AccessRule::SOURCE_UI
                    ],
                )?;
            }
            transaction.execute("DELETE FROM access_rules WHERE id = ?1", params![id])?;
            transaction.commit()?;

            Ok(RemoveOutcome::Removed)
        })
        .await
    }

    /// One rule by id, for the 404 message after a delete.
    pub async fn access_rule(&self, id: i64) -> Result<Option<AccessRule>> {
        self.read(move |conn| {
            let rule = conn
                .query_row(
                    "SELECT id, kind, subject, actor, source, created_at FROM access_rules WHERE id = ?1",
                    params![id],
                    |row| {
                        Ok(AccessRule {
                            id: row.get(0)?,
                            kind: row.get(1)?,
                            subject: row.get(2)?,
                            actor: row.get(3)?,
                            source: row.get(4)?,
                            created_at: row.get(5)?,
                        })
                    },
                )
                .optional()?;

            Ok(rule)
        })
        .await
    }

    /// Make the `config` rows match `[access]`: insert what the file declares,
    /// delete what it no longer declares, and leave `ui` rows alone — except a
    /// `ui` row that the file now declares, which is adopted into `config`. That
    /// also upgrades a table created before the `source` column.
    ///
    /// This runs on every start, so the file is a declaration rather than a
    /// one-shot seed: removing a line from `[access]` and restarting withdraws
    /// the rule. The webui cannot delete a `config` row for the same reason.
    pub async fn reconcile_access_rules(&self, policy: &AccessPolicy) -> Result<Reconcile> {
        let declared = declared_rules(policy);
        let now = Timestamp::now().as_millis();

        self.write(move |conn| {
            let transaction = conn.transaction()?;

            // A table from before the `source` column keeps its rows as `ui`,
            // and `INSERT OR IGNORE` cannot claim them: the unique index sees a
            // row with the same key and skips. Adopt the rows the file declares
            // so an upgraded install treats its own rules as declarations
            // (locked in the webui) instead of operator rules it may delete.
            for rule in &declared {
                transaction.execute(
                    "UPDATE access_rules SET source = ?1
                      WHERE kind = ?2 AND subject = ?3
                        AND COALESCE(actor, '') = COALESCE(?4, '')
                        AND source = ?5",
                    params![
                        AccessRule::SOURCE_CONFIG,
                        rule.kind,
                        rule.subject,
                        rule.actor,
                        AccessRule::SOURCE_UI
                    ],
                )?;
            }

            let mut removed = 0usize;
            {
                let mut statement = transaction.prepare(
                    "SELECT id, kind, subject, actor FROM access_rules WHERE source = ?1",
                )?;
                let stale = statement
                    .query_map([AccessRule::SOURCE_CONFIG], |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, Option<String>>(3)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?
                    .into_iter()
                    .filter(|(_, kind, subject, actor)| {
                        !declared.iter().any(|rule| {
                            rule.kind == kind && rule.subject == *subject && rule.actor == *actor
                        })
                    })
                    .map(|(id, ..)| id)
                    .collect::<Vec<_>>();
                for id in stale {
                    removed += transaction
                        .execute("DELETE FROM access_rules WHERE id = ?1", params![id])?;
                }
            }

            let mut inserted = 0usize;
            for rule in &declared {
                inserted += transaction.execute(
                    "INSERT OR IGNORE INTO access_rules (kind, subject, actor, source, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![
                        rule.kind,
                        rule.subject,
                        rule.actor,
                        AccessRule::SOURCE_CONFIG,
                        now
                    ],
                )?;
            }
            transaction.commit()?;

            Ok(Reconcile { inserted, removed })
        })
        .await
    }
}

/// One row `[access]` declares.
struct DeclaredRule {
    kind: &'static str,
    subject: String,
    actor: Option<String>,
}

impl DeclaredRule {
    fn new(kind: &'static str, subject: &str, actor: Option<&str>) -> Self {
        Self {
            kind,
            subject: subject.to_string(),
            actor: actor.map(str::to_string),
        }
    }
}

fn declared_rules(policy: &AccessPolicy) -> Vec<DeclaredRule> {
    let mut declared = Vec::new();
    for principal in &policy.dm_allow {
        declared.push(DeclaredRule::new(AccessRule::DM, principal, None));
    }
    for group in &policy.groups {
        declared.push(DeclaredRule::new(AccessRule::GROUP, &group.id, None));
        for member in &group.deny {
            declared.push(DeclaredRule::new(AccessRule::DENY, &group.id, Some(member)));
        }
        push_waiver(
            &mut declared,
            AccessRule::WAIVE_UNADDRESSED,
            &group.id,
            &group.unaddressed,
        );
    }
    push_waiver(
        &mut declared,
        AccessRule::WAIVE_ADDRESSED,
        AccessRule::EVERYONE,
        &policy.unlisted.addressed,
    );
    push_waiver(
        &mut declared,
        AccessRule::WAIVE_UNADDRESSED,
        AccessRule::EVERYONE,
        &policy.unlisted.unaddressed,
    );

    declared
}

/// `ignore` declares nothing (the cell is open only through the trigger),
/// `allow` is one `*` row, and a sender list is one row per sender.
fn push_waiver(
    declared: &mut Vec<DeclaredRule>,
    kind: &'static str,
    subject: &str,
    waiver: &Waiver,
) {
    match waiver {
        Waiver::Nobody => {}
        Waiver::Soft => declared.push(DeclaredRule::new(
            AccessRule::WAIVE_UNADDRESSED_SOFT,
            subject,
            Some(AccessRule::EVERYONE),
        )),
        Waiver::Everyone => {
            declared.push(DeclaredRule::new(kind, subject, Some(AccessRule::EVERYONE)))
        }
        Waiver::Senders(senders) => {
            for sender in senders {
                declared.push(DeclaredRule::new(kind, subject, Some(sender)));
            }
        }
    }
}

fn column_exists(conn: &rusqlite::Connection, table: &str, column: &str) -> Result<bool> {
    let mut statement = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        if row.get::<_, String>(1)? == column {
            return Ok(true);
        }
    }

    Ok(false)
}
/// Fold the rows into the shape the gate reads.
///
/// Two passes: whole-chat rules first, then cells, so a `waive_*` row that
/// arrived before its group row still attaches to it. A cell whose group has no
/// row is ignored; deleting a group deletes its cells, so it cannot come back.
fn policy_from(rules: &[AccessRule]) -> AccessPolicy {
    let mut policy = AccessPolicy::default();

    for rule in rules {
        match rule.kind.as_str() {
            AccessRule::DM => push_unique(&mut policy.dm_allow, rule.subject.clone()),
            AccessRule::GROUP => {
                if !policy.groups.iter().any(|group| group.id == rule.subject) {
                    policy.groups.push(GroupAccess {
                        id: rule.subject.clone(),
                        deny: Vec::new(),
                        unaddressed: Waiver::Nobody,
                    });
                }
            }
            AccessRule::DENY => {
                let Some(actor) = &rule.actor else {
                    continue;
                };
                match policy
                    .groups
                    .iter_mut()
                    .find(|group| group.id == rule.subject)
                {
                    Some(group) => push_unique(&mut group.deny, actor.clone()),
                    None => policy.groups.push(GroupAccess {
                        id: rule.subject.clone(),
                        deny: vec![actor.clone()],
                        unaddressed: Waiver::Nobody,
                    }),
                }
            }
            _ => {}
        }
    }

    for rule in rules {
        let Some(actor) = &rule.actor else {
            continue;
        };
        match rule.kind.as_str() {
            AccessRule::WAIVE_ADDRESSED if rule.subject == AccessRule::EVERYONE => {
                merge_waiver(&mut policy.unlisted.addressed, actor);
            }
            AccessRule::WAIVE_UNADDRESSED if rule.subject == AccessRule::EVERYONE => {
                merge_waiver(&mut policy.unlisted.unaddressed, actor);
            }
            AccessRule::WAIVE_UNADDRESSED => {
                if let Some(group) = policy
                    .groups
                    .iter_mut()
                    .find(|group| group.id == rule.subject)
                {
                    merge_waiver(&mut group.unaddressed, actor);
                }
            }
            AccessRule::WAIVE_UNADDRESSED_SOFT if rule.subject == AccessRule::EVERYONE => {
                merge_soft(&mut policy.unlisted.unaddressed);
            }
            AccessRule::WAIVE_UNADDRESSED_SOFT => {
                if let Some(group) = policy
                    .groups
                    .iter_mut()
                    .find(|group| group.id == rule.subject)
                {
                    merge_soft(&mut group.unaddressed);
                }
            }
            _ => {}
        }
    }

    policy
}

/// Merge one cell row. `*` opens the cell to everyone and wins over any named
/// sender, so the operator can widen a cell without deleting every row.
fn merge_waiver(waiver: &mut Waiver, actor: &str) {
    if actor == AccessRule::EVERYONE {
        *waiver = Waiver::Everyone;
        return;
    }
    match waiver {
        Waiver::Everyone => {}
        Waiver::Nobody | Waiver::Soft => *waiver = Waiver::Senders(vec![actor.to_string()]),
        Waiver::Senders(senders) => push_unique(senders, actor.to_string()),
    }
}

/// Merge the `soft` row. A named sender or `*` cell already in place is
/// stronger, so it wins regardless of row order.
fn merge_soft(waiver: &mut Waiver) {
    if matches!(waiver, Waiver::Nobody) {
        *waiver = Waiver::Soft;
    }
}

fn push_unique(list: &mut Vec<String>, value: String) {
    if !list.iter().any(|entry| entry == &value) {
        list.push(value);
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    async fn memory_database() -> Database {
        Database::in_memory().await.unwrap()
    }

    fn seeded_policy() -> AccessPolicy {
        AccessPolicy {
            dm_allow: vec!["telegram:123456".to_string()],
            groups: vec![GroupAccess {
                id: "telegram:-100".to_string(),
                deny: vec!["telegram:999".to_string()],
                unaddressed: Waiver::Senders(vec!["telegram:555".to_string()]),
            }],
            ..Default::default()
        }
    }

    fn dm_allow(mut policy: AccessPolicy) -> Vec<String> {
        policy.dm_allow.sort();
        policy.dm_allow
    }

    #[tokio::test]
    async fn reconciling_imports_the_config_and_mirrors_its_changes() {
        let database = memory_database().await;

        let first = database
            .reconcile_access_rules(&seeded_policy())
            .await
            .unwrap();
        assert_eq!(
            first,
            Reconcile {
                inserted: 4,
                removed: 0
            }
        );
        assert_eq!(database.access_policy().await.unwrap(), seeded_policy());

        let again = database
            .reconcile_access_rules(&seeded_policy())
            .await
            .unwrap();
        assert_eq!(
            again,
            Reconcile {
                inserted: 0,
                removed: 0
            }
        );

        // Withdrawing the declaration withdraws the rows on the next start.
        let withdrawn = database
            .reconcile_access_rules(&AccessPolicy::default())
            .await
            .unwrap();
        assert_eq!(
            withdrawn,
            Reconcile {
                inserted: 0,
                removed: 4
            }
        );
        assert_eq!(
            database.access_policy().await.unwrap(),
            AccessPolicy::default()
        );
    }

    #[tokio::test]
    async fn a_rule_added_in_the_webui_survives_a_reconcile() {
        let database = memory_database().await;
        let id = database
            .add_access_rule(AccessRule::DM, "telegram:555", None)
            .await
            .unwrap();

        let stats = database
            .reconcile_access_rules(&seeded_policy())
            .await
            .unwrap();
        assert_eq!(
            stats,
            Reconcile {
                inserted: 4,
                removed: 0
            }
        );

        let rules = database.access_rules().await.unwrap();
        assert!(
            rules
                .iter()
                .any(|rule| rule.id == id && rule.source == AccessRule::SOURCE_UI),
            "{rules:?}"
        );
        assert_eq!(
            dm_allow(database.access_policy().await.unwrap()),
            vec!["telegram:123456".to_string(), "telegram:555".to_string()]
        );
    }

    #[tokio::test]
    async fn a_config_row_cannot_be_deleted_but_a_webui_row_can() {
        let database = memory_database().await;
        database
            .reconcile_access_rules(&seeded_policy())
            .await
            .unwrap();
        let config_id = database.access_rules().await.unwrap()[0].id;

        assert_eq!(
            database.remove_access_rule(config_id).await.unwrap(),
            RemoveOutcome::Locked
        );
        assert_eq!(database.access_rules().await.unwrap().len(), 4);

        let ui_id = database
            .add_access_rule(AccessRule::DM, "telegram:555", None)
            .await
            .unwrap();
        assert_eq!(
            database.remove_access_rule(ui_id).await.unwrap(),
            RemoveOutcome::Removed
        );
        assert_eq!(
            database.remove_access_rule(ui_id).await.unwrap(),
            RemoveOutcome::NotFound
        );
    }

    #[tokio::test]
    async fn deleting_a_group_rule_takes_its_cells_with_it() {
        let database = memory_database().await;
        let group = database
            .add_access_rule(AccessRule::GROUP, "telegram:-100", None)
            .await
            .unwrap();
        database
            .add_access_rule(
                AccessRule::WAIVE_UNADDRESSED,
                "telegram:-100",
                Some("telegram:555"),
            )
            .await
            .unwrap();
        assert_eq!(
            database.access_policy().await.unwrap().groups[0].unaddressed,
            Waiver::Senders(vec!["telegram:555".to_string()])
        );

        assert_eq!(
            database.remove_access_rule(group).await.unwrap(),
            RemoveOutcome::Removed
        );
        assert!(database.access_policy().await.unwrap().groups.is_empty());
        assert_eq!(database.access_rules().await.unwrap().len(), 0);
    }

    #[tokio::test]
    async fn an_everyone_cell_beats_a_named_cell() {
        let database = memory_database().await;
        database
            .add_access_rule(AccessRule::GROUP, "telegram:-100", None)
            .await
            .unwrap();
        database
            .add_access_rule(
                AccessRule::WAIVE_UNADDRESSED,
                "telegram:-100",
                Some("telegram:555"),
            )
            .await
            .unwrap();
        database
            .add_access_rule(
                AccessRule::WAIVE_UNADDRESSED,
                "telegram:-100",
                Some(AccessRule::EVERYONE),
            )
            .await
            .unwrap();

        assert_eq!(
            database.access_policy().await.unwrap().groups[0].unaddressed,
            Waiver::Everyone
        );
    }

    #[tokio::test]
    async fn an_unlisted_cell_round_trips_through_the_table() {
        let database = memory_database().await;
        database
            .add_access_rule(
                AccessRule::WAIVE_ADDRESSED,
                AccessRule::EVERYONE,
                Some("telegram:555"),
            )
            .await
            .unwrap();
        database
            .add_access_rule(
                AccessRule::WAIVE_UNADDRESSED,
                AccessRule::EVERYONE,
                Some("telegram:666"),
            )
            .await
            .unwrap();

        let policy = database.access_policy().await.unwrap();
        assert_eq!(
            policy.unlisted.addressed,
            Waiver::Senders(vec!["telegram:555".to_string()])
        );
        assert_eq!(
            policy.unlisted.unaddressed,
            Waiver::Senders(vec!["telegram:666".to_string()])
        );
        assert!(
            policy.groups.is_empty(),
            "an unlisted cell must not create a group row"
        );
    }

    #[tokio::test]
    async fn a_soft_cell_round_trips_through_the_table() {
        let database = memory_database().await;
        database
            .add_access_rule(AccessRule::GROUP, "telegram:-100", None)
            .await
            .unwrap();
        database
            .add_access_rule(
                AccessRule::WAIVE_UNADDRESSED_SOFT,
                "telegram:-100",
                Some(AccessRule::EVERYONE),
            )
            .await
            .unwrap();

        assert_eq!(
            database.access_policy().await.unwrap().groups[0].unaddressed,
            Waiver::Soft
        );
    }

    #[tokio::test]
    async fn reconciling_a_soft_cell_declares_and_withdraws_it() {
        let database = memory_database().await;
        let policy = AccessPolicy {
            groups: vec![GroupAccess {
                id: "telegram:-100".to_string(),
                deny: Vec::new(),
                unaddressed: Waiver::Soft,
            }],
            ..Default::default()
        };

        assert_eq!(
            database.reconcile_access_rules(&policy).await.unwrap(),
            Reconcile {
                inserted: 2,
                removed: 0
            }
        );
        assert_eq!(database.access_policy().await.unwrap(), policy);

        assert_eq!(
            database
                .reconcile_access_rules(&AccessPolicy::default())
                .await
                .unwrap(),
            Reconcile {
                inserted: 0,
                removed: 2
            }
        );
    }

    #[tokio::test]
    async fn a_soft_rule_takes_only_the_everyone_actor() {
        let database = memory_database().await;
        database
            .add_access_rule(AccessRule::GROUP, "telegram:-100", None)
            .await
            .unwrap();

        let error = database
            .add_access_rule(
                AccessRule::WAIVE_UNADDRESSED_SOFT,
                "telegram:-100",
                Some("telegram:555"),
            )
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "a `waive_unaddressed_soft` rule takes only `*` as its actor"
        );
    }

    #[tokio::test]
    async fn deleting_a_group_rule_takes_a_soft_cell_with_it() {
        let database = memory_database().await;
        let group = database
            .add_access_rule(AccessRule::GROUP, "telegram:-100", None)
            .await
            .unwrap();
        database
            .add_access_rule(
                AccessRule::WAIVE_UNADDRESSED_SOFT,
                "telegram:-100",
                Some(AccessRule::EVERYONE),
            )
            .await
            .unwrap();

        assert_eq!(
            database.remove_access_rule(group).await.unwrap(),
            RemoveOutcome::Removed
        );
        assert!(database.access_rules().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_waive_rule_needs_an_actor() {
        let database = memory_database().await;

        let error = database
            .add_access_rule(AccessRule::WAIVE_ADDRESSED, AccessRule::EVERYONE, None)
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "a `waive_addressed` rule needs an actor: `*` for everyone, or a `channel:id` principal"
        );
    }

    #[tokio::test]
    async fn a_waive_addressed_rule_only_applies_to_unlisted_chats() {
        let database = memory_database().await;

        let error = database
            .add_access_rule(
                AccessRule::WAIVE_ADDRESSED,
                "telegram:-100",
                Some(AccessRule::EVERYONE),
            )
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "a `waive_addressed` rule only applies to unlisted chats; use `*` as the subject"
        );
    }

    #[tokio::test]
    async fn a_waive_rule_needs_a_listed_group() {
        let database = memory_database().await;

        let error = database
            .add_access_rule(
                AccessRule::WAIVE_UNADDRESSED,
                "telegram:-100",
                Some("telegram:555"),
            )
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "no `group` rule for `telegram:-100`; add the group first"
        );
    }

    #[tokio::test]
    async fn a_waive_actor_must_be_everyone_or_a_principal() {
        let database = memory_database().await;

        let error = database
            .add_access_rule(
                AccessRule::WAIVE_ADDRESSED,
                AccessRule::EVERYONE,
                Some("me"),
            )
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "access rule actor `me` must be `*` or a `channel:id` principal; group accounts with `[people]` in the config file and list the accounts here"
        );
    }

    #[tokio::test]
    async fn a_waive_subject_must_be_a_principal_or_star() {
        let database = memory_database().await;

        let error = database
            .add_access_rule(
                AccessRule::WAIVE_UNADDRESSED,
                "me",
                Some(AccessRule::EVERYONE),
            )
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "access rule subject `me` must be `*` or a `channel:id` principal; group accounts with `[people]` in the config file and list the accounts here"
        );
    }

    #[tokio::test]
    async fn adding_the_same_rule_twice_keeps_one_row() {
        let database = memory_database().await;

        let first = database
            .add_access_rule(AccessRule::GROUP, "telegram:-100", None)
            .await
            .unwrap();
        let second = database
            .add_access_rule(AccessRule::GROUP, "telegram:-100", None)
            .await
            .unwrap();

        assert_eq!(first, second);
        assert_eq!(database.access_rules().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn an_unknown_kind_is_rejected() {
        let database = memory_database().await;

        let error = database
            .add_access_rule("nope", "telegram:1", None)
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "unknown access rule kind `nope`");
    }

    #[tokio::test]
    async fn a_deny_rule_needs_an_actor() {
        let database = memory_database().await;

        let error = database
            .add_access_rule(AccessRule::DENY, "telegram:-100", None)
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "a deny rule needs an actor");
    }

    #[tokio::test]
    async fn only_a_deny_or_waive_rule_takes_an_actor() {
        let database = memory_database().await;

        let error = database
            .add_access_rule(AccessRule::GROUP, "telegram:-100", Some("telegram:1"))
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "only a deny or waive rule takes an actor"
        );
    }

    #[tokio::test]
    async fn an_empty_subject_is_rejected() {
        let database = memory_database().await;

        let error = database
            .add_access_rule(AccessRule::DM, "  ", None)
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "an access rule needs a subject");
    }

    #[tokio::test]
    async fn a_bare_person_name_is_not_a_subject() {
        let database = memory_database().await;

        let error = database
            .add_access_rule(AccessRule::DM, "me", None)
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "access rule subject `me` must be a `channel:id` principal; group accounts with `[people]` in the config file and list the accounts here"
        );
    }

    #[tokio::test]
    async fn a_bare_person_name_is_not_an_actor() {
        let database = memory_database().await;

        let error = database
            .add_access_rule(AccessRule::DENY, "telegram:-100", Some("me"))
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "access rule actor `me` must be a `channel:id` principal; group accounts with `[people]` in the config file and list the accounts here"
        );
    }

    #[tokio::test]
    async fn a_deny_rule_creates_its_group_when_missing() {
        let database = memory_database().await;

        database
            .add_access_rule(AccessRule::DENY, "telegram:-100", Some("telegram:9"))
            .await
            .unwrap();
        database
            .add_access_rule(AccessRule::GROUP, "telegram:-100", None)
            .await
            .unwrap();

        let policy = database.access_policy().await.unwrap();
        assert_eq!(policy.groups.len(), 1, "{policy:?}");
        assert_eq!(policy.groups[0].deny, vec!["telegram:9".to_string()]);
    }

    #[tokio::test]
    async fn removing_an_unknown_rule_reports_nothing_removed() {
        let database = memory_database().await;

        assert_eq!(
            database.remove_access_rule(42).await.unwrap(),
            RemoveOutcome::NotFound
        );
    }

    #[tokio::test]
    async fn an_older_table_gains_the_source_column() {
        let dir = crate::workspace::temp_base("access-migration");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("weftic.db");
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE access_rules (
                     id         INTEGER PRIMARY KEY AUTOINCREMENT,
                     kind       TEXT NOT NULL,
                     subject    TEXT NOT NULL,
                     actor      TEXT,
                     created_at INTEGER NOT NULL
                 );
                 CREATE UNIQUE INDEX access_rules_unique
                     ON access_rules (kind, subject, COALESCE(actor, ''));
                 INSERT INTO access_rules (kind, subject, actor, created_at)
                     VALUES ('dm', 'telegram:7', NULL, 1);",
            )
            .unwrap();
        }

        let database = Database::new(&path).await.unwrap();
        let rules = database.access_rules().await.unwrap();
        assert_eq!(rules.len(), 1, "{rules:?}");
        assert_eq!(rules[0].source, AccessRule::SOURCE_UI);

        // The operator's old row is not a declaration, so a reconcile keeps it.
        let stats = database
            .reconcile_access_rules(&AccessPolicy::default())
            .await
            .unwrap();
        assert_eq!(
            stats,
            Reconcile {
                inserted: 0,
                removed: 0
            }
        );
        assert_eq!(database.access_rules().await.unwrap().len(), 1);

        // Once the file declares that same rule, the legacy row becomes a
        // declaration: it is adopted instead of lingering as an operator row.
        let policy = AccessPolicy {
            dm_allow: vec!["telegram:7".to_string()],
            ..AccessPolicy::default()
        };
        let stats = database.reconcile_access_rules(&policy).await.unwrap();
        assert_eq!(
            stats,
            Reconcile {
                inserted: 0,
                removed: 0
            }
        );
        let rules = database.access_rules().await.unwrap();
        assert_eq!(rules.len(), 1, "{rules:?}");
        assert_eq!(rules[0].source, AccessRule::SOURCE_CONFIG);
        assert_eq!(
            database.remove_access_rule(rules[0].id).await.unwrap(),
            RemoveOutcome::Locked
        );

        drop(database);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
