//! The admission rules: who may open a turn, stored as data instead of TOML.
//!
//! `[access]` in the config file only *seeds* this table on first boot. After
//! that the table is authoritative, so the operator can change the gate while
//! the gateway runs: the webui writes a row and swaps the live snapshot.

use anyhow::{Result, bail};
use rusqlite::{OptionalExtension, params};

use crate::access::{AccessPolicy, GroupAccess};
use crate::database::Database;
use crate::event::Timestamp;

/// One stored rule. `kind` decides what `subject` and `actor` mean:
/// `dm` allows a DM principal, `group` admits a group, `deny` ignores one
/// member inside a group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessRule {
    pub id: i64,
    pub kind: String,
    pub subject: String,
    pub actor: Option<String>,
    pub created_at: i64,
}

impl AccessRule {
    pub const DM: &str = "dm";
    pub const GROUP: &str = "group";
    pub const DENY: &str = "deny";

    pub fn is_known_kind(kind: &str) -> bool {
        matches!(kind, Self::DM | Self::GROUP | Self::DENY)
    }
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
                     created_at INTEGER NOT NULL
                 );
                 CREATE UNIQUE INDEX IF NOT EXISTS access_rules_unique
                     ON access_rules (kind, subject, COALESCE(actor, ''));",
            )?;
            Ok(())
        })
        .await
    }

    /// Every rule, oldest first, for the webui table.
    pub async fn access_rules(&self) -> Result<Vec<AccessRule>> {
        self.read(|conn| {
            let mut statement = conn.prepare(
                "SELECT id, kind, subject, actor, created_at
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
                        created_at: row.get(4)?,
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
        if kind == AccessRule::DENY && actor.is_none() {
            bail!("a deny rule needs an actor");
        }
        if kind != AccessRule::DENY && actor.is_some() {
            bail!("only a deny rule takes an actor");
        }

        let kind = kind.to_string();
        let subject = subject.to_string();
        let actor = actor.map(str::to_string);
        let now = Timestamp::now().as_millis();

        self.write(move |conn| {
            conn.execute(
                "INSERT OR IGNORE INTO access_rules (kind, subject, actor, created_at)
                 VALUES (?1, ?2, ?3, ?4)",
                params![kind, subject, actor, now],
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

    pub async fn remove_access_rule(&self, id: i64) -> Result<bool> {
        self.write(move |conn| {
            let removed = conn.execute("DELETE FROM access_rules WHERE id = ?1", params![id])?;

            Ok(removed > 0)
        })
        .await
    }

    /// Import `[access]` from the config file, but only into an empty table:
    /// once the operator has edited rules, the file must not fight the table.
    pub async fn seed_access_rules(&self, policy: &AccessPolicy) -> Result<bool> {
        let policy = policy.clone();

        self.write(move |conn| {
            let existing: i64 =
                conn.query_row("SELECT COUNT(*) FROM access_rules", [], |row| row.get(0))?;
            if existing > 0 {
                return Ok(false);
            }

            let now = Timestamp::now().as_millis();
            for principal in &policy.dm_allow {
                conn.execute(
                    "INSERT OR IGNORE INTO access_rules (kind, subject, actor, created_at)
                     VALUES (?1, ?2, NULL, ?3)",
                    params![AccessRule::DM, principal, now],
                )?;
            }
            for group in &policy.groups {
                conn.execute(
                    "INSERT OR IGNORE INTO access_rules (kind, subject, actor, created_at)
                     VALUES (?1, ?2, NULL, ?3)",
                    params![AccessRule::GROUP, group.id, now],
                )?;
                for member in &group.deny {
                    conn.execute(
                        "INSERT OR IGNORE INTO access_rules (kind, subject, actor, created_at)
                         VALUES (?1, ?2, ?3, ?4)",
                        params![AccessRule::DENY, group.id, member, now],
                    )?;
                }
            }

            Ok(true)
        })
        .await
    }

    /// One rule by id, for the 404 message after a delete.
    pub async fn access_rule(&self, id: i64) -> Result<Option<AccessRule>> {
        self.read(move |conn| {
            let rule = conn
                .query_row(
                    "SELECT id, kind, subject, actor, created_at FROM access_rules WHERE id = ?1",
                    params![id],
                    |row| {
                        Ok(AccessRule {
                            id: row.get(0)?,
                            kind: row.get(1)?,
                            subject: row.get(2)?,
                            actor: row.get(3)?,
                            created_at: row.get(4)?,
                        })
                    },
                )
                .optional()?;

            Ok(rule)
        })
        .await
    }
}

/// Fold the rows into the shape the gate reads.
fn policy_from(rules: &[AccessRule]) -> AccessPolicy {
    let mut policy = AccessPolicy::default();

    for rule in rules {
        match rule.kind.as_str() {
            AccessRule::DM => policy.dm_allow.push(rule.subject.clone()),
            AccessRule::GROUP => {
                if !policy.groups.iter().any(|group| group.id == rule.subject) {
                    policy.groups.push(GroupAccess {
                        id: rule.subject.clone(),
                        deny: Vec::new(),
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
                    Some(group) => group.deny.push(actor.clone()),
                    None => policy.groups.push(GroupAccess {
                        id: rule.subject.clone(),
                        deny: vec![actor.clone()],
                    }),
                }
            }
            _ => {}
        }
    }

    policy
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
            }],
        }
    }

    #[tokio::test]
    async fn seeding_turns_the_config_into_rules_once() {
        let database = memory_database().await;

        assert!(database.seed_access_rules(&seeded_policy()).await.unwrap());
        assert!(!database.seed_access_rules(&seeded_policy()).await.unwrap());

        let rules = database.access_rules().await.unwrap();
        assert_eq!(rules.len(), 3, "{rules:?}");
        assert_eq!(database.access_policy().await.unwrap(), seeded_policy());
    }

    #[tokio::test]
    async fn a_rule_edit_after_seeding_is_not_overwritten() {
        let database = memory_database().await;
        database.seed_access_rules(&seeded_policy()).await.unwrap();
        database
            .add_access_rule(AccessRule::DM, "telegram:555", None)
            .await
            .unwrap();

        assert!(!database.seed_access_rules(&seeded_policy()).await.unwrap());
        assert!(
            database
                .access_policy()
                .await
                .unwrap()
                .dm_allow
                .iter()
                .any(|entry| entry == "telegram:555")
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
    async fn only_a_deny_rule_takes_an_actor() {
        let database = memory_database().await;

        let error = database
            .add_access_rule(AccessRule::GROUP, "telegram:-100", Some("telegram:1"))
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "only a deny rule takes an actor");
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

        assert!(!database.remove_access_rule(42).await.unwrap());
    }
}
