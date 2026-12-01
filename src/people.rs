//! Named people: one human behind several channel accounts.
//!
//! The config file groups the accounts that belong to the same person:
//!
//! ```toml
//! [people]
//! me = ["telegram:1060310332", "qq:123456789"]
//! # or, with a name the WebUI can show:
//! me = { name = "小明", accounts = ["telegram:1060310332", "qq:123456789"] }
//! ```
//!
//! A bare name (one without `:`) in `permissions.owner`, `access.dm_allow` or
//! a `access.groups[].deny` list expands to that person's accounts while the
//! config loads. The table is also reconciled into `persons` on start: config
//! links never overwrite a claim made in the WebUI.

use std::collections::BTreeMap;

use anyhow::{Result, bail};
use serde::Deserialize;

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct People {
    people: BTreeMap<String, PersonConfig>,
}

/// One configured person. The array form is the old shape; the table form adds
/// an optional display name for the WebUI.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
enum PersonConfig {
    Accounts(Vec<String>),
    Named(NamedPerson),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct NamedPerson {
    #[serde(default, alias = "display_name")]
    name: Option<String>,
    accounts: Vec<String>,
}

impl PersonConfig {
    fn accounts(&self) -> &[String] {
        match self {
            PersonConfig::Accounts(accounts) => accounts,
            PersonConfig::Named(person) => &person.accounts,
        }
    }

    fn display_name(&self) -> Option<&str> {
        match self {
            PersonConfig::Accounts(_) => None,
            PersonConfig::Named(person) => person.name.as_deref(),
        }
    }
}

/// One row handed to the database sync. `is_owner` is precomputed from the
/// expanded `permissions.owner` list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigPerson {
    pub key: String,
    pub display_name: Option<String>,
    pub accounts: Vec<String>,
    pub is_owner: bool,
}

impl People {
    pub fn is_empty(&self) -> bool {
        self.people.is_empty()
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.people.keys().map(String::as_str)
    }

    pub fn accounts(&self, name: &str) -> Option<&[String]> {
        self.people.get(name).map(PersonConfig::accounts)
    }

    /// The optional display name from the config entry.
    pub fn display_name(&self, name: &str) -> Option<&str> {
        self.people.get(name).and_then(PersonConfig::display_name)
    }

    /// Every configured person as (key, display name, accounts).
    pub fn entries(&self) -> impl Iterator<Item = (&str, Option<&str>, &[String])> + '_ {
        self.people
            .iter()
            .map(|(name, person)| (name.as_str(), person.display_name(), person.accounts()))
    }

    /// Build the rows the database sync consumes.
    pub fn config_people(&self, owner_accounts: &[String]) -> Vec<ConfigPerson> {
        self.entries()
            .map(|(key, display_name, accounts)| ConfigPerson {
                key: key.to_string(),
                display_name: display_name.map(str::to_string),
                accounts: accounts.to_vec(),
                is_owner: accounts
                    .iter()
                    .any(|account| owner_accounts.iter().any(|owner| owner == account)),
            })
            .collect()
    }

    /// The person a `channel:id` principal belongs to, if the config groups it.
    pub fn person_of(&self, principal: &str) -> Option<&str> {
        self.people
            .iter()
            .find(|(_, person)| person.accounts().iter().any(|account| account == principal))
            .map(|(name, _)| name.as_str())
    }

    /// Expand one identity list: principals pass through, bare names become
    /// that person's accounts. Order is kept, duplicates are dropped.
    ///
    /// `field` names the config location in error messages, e.g.
    /// `access.groups[telegram:-100].deny`.
    pub fn resolve_list(&self, field: &str, entries: &[String]) -> Result<Vec<String>> {
        let mut resolved = Vec::with_capacity(entries.len());

        for entry in entries {
            let entry = entry.trim();
            if entry.is_empty() {
                bail!("{field} has an empty entry");
            }
            if entry.contains(':') {
                push_unique(&mut resolved, entry);
                continue;
            }
            let Some(accounts) = self.accounts(entry) else {
                bail!("{}", self.unknown_person(field, entry));
            };
            for account in accounts {
                push_unique(&mut resolved, account);
            }
        }

        Ok(resolved)
    }

    fn unknown_person(&self, field: &str, name: &str) -> String {
        if self.people.is_empty() {
            format!("unknown person `{name}` in {field}; [people] is not configured")
        } else {
            let known = self.people.keys().cloned().collect::<Vec<_>>().join(", ");
            format!("unknown person `{name}` in {field}; known people: {known}")
        }
    }

    /// Reject shapes the expansion cannot handle, before any list uses them.
    pub fn validate(&self) -> Result<()> {
        let mut owners: BTreeMap<&str, &str> = BTreeMap::new();

        for (name, person) in &self.people {
            if name.is_empty() || name.trim() != name {
                bail!(
                    "person names must be non-empty and have no surrounding whitespace, got `{name}`"
                );
            }
            if name.contains(':') {
                bail!(
                    "person name `{name}` must not contain `:`; `channel:id` is an account, not a person"
                );
            }
            if let Some(display) = person.display_name()
                && (display.is_empty() || display.trim() != display)
            {
                bail!(
                    "person `{name}` has a display name that must be non-empty and have no surrounding whitespace, got `{display}`"
                );
            }
            let accounts = person.accounts();
            if accounts.is_empty() {
                bail!("person `{name}` has no accounts");
            }
            for account in accounts {
                if !is_principal(account) {
                    bail!("account `{account}` in person `{name}` must look like `channel:id`");
                }
                if let Some(owner) = owners.insert(account, name) {
                    bail!(
                        "account `{account}` belongs to both person `{owner}` and person `{name}`"
                    );
                }
            }
        }

        Ok(())
    }
}

fn push_unique(list: &mut Vec<String>, value: &str) {
    if !list.iter().any(|seen| seen == value) {
        list.push(value.to_string());
    }
}

fn is_principal(value: &str) -> bool {
    match value.split_once(':') {
        Some((channel, id)) => {
            !channel.is_empty() && !id.is_empty() && !value.chars().any(char::is_whitespace)
        }
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use figment::{Figment, providers::Serialized};

    fn parse(json: serde_json::Value) -> People {
        Figment::new()
            .merge(Serialized::defaults(json))
            .extract_inner("people")
            .unwrap()
    }

    fn two_people() -> People {
        parse(serde_json::json!({
            "people": {
                "me": ["telegram:1", "qq:2"],
                "wife": ["telegram:9"]
            }
        }))
    }

    #[test]
    fn the_table_is_a_plain_name_to_accounts_map() {
        let people = parse(serde_json::json!({
            "people": {"me": ["telegram:1", "qq:2"]}
        }));

        assert_eq!(
            people.accounts("me").unwrap(),
            vec!["telegram:1".to_string(), "qq:2".to_string()]
        );
        assert!(people.accounts("nobody").is_none());
    }

    #[test]
    fn a_principal_maps_back_to_its_person() {
        let people = two_people();

        assert_eq!(people.person_of("qq:2"), Some("me"));
        assert_eq!(people.person_of("telegram:9"), Some("wife"));
        assert_eq!(people.person_of("telegram:999"), None);
    }

    #[test]
    fn names_expand_and_principals_pass_through() {
        let people = two_people();
        let entries = vec![
            "wife".to_string(),
            "telegram:3".to_string(),
            "me".to_string(),
            "telegram:3".to_string(),
        ];

        assert_eq!(
            people.resolve_list("access.dm_allow", &entries).unwrap(),
            vec![
                "telegram:9".to_string(),
                "telegram:3".to_string(),
                "telegram:1".to_string(),
                "qq:2".to_string(),
            ]
        );
    }

    #[test]
    fn an_unknown_person_lists_the_known_ones() {
        let people = two_people();

        let error = people
            .resolve_list("access.dm_allow", &["bob".to_string()])
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "unknown person `bob` in access.dm_allow; known people: me, wife"
        );
    }

    #[test]
    fn an_unknown_person_without_a_people_table_says_so() {
        let people = People::default();

        let error = people
            .resolve_list("permissions.owner", &["me".to_string()])
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "unknown person `me` in permissions.owner; [people] is not configured"
        );
    }

    #[test]
    fn an_empty_entry_is_rejected() {
        let people = two_people();

        let error = people
            .resolve_list("access.dm_allow", &["  ".to_string()])
            .unwrap_err();

        assert_eq!(error.to_string(), "access.dm_allow has an empty entry");
    }

    #[test]
    fn a_valid_table_passes_validation() {
        two_people().validate().unwrap();
    }

    #[test]
    fn a_person_name_cannot_look_like_a_principal() {
        let people = parse(serde_json::json!({
            "people": {"telegram:1": ["qq:2"]}
        }));

        let error = people.validate().unwrap_err();

        assert_eq!(
            error.to_string(),
            "person name `telegram:1` must not contain `:`; `channel:id` is an account, not a person"
        );
    }

    #[test]
    fn a_person_needs_at_least_one_account() {
        let people = parse(serde_json::json!({
            "people": {"lonely": []}
        }));

        let error = people.validate().unwrap_err();

        assert_eq!(error.to_string(), "person `lonely` has no accounts");
    }

    #[test]
    fn accounts_must_be_principals() {
        let people = parse(serde_json::json!({
            "people": {"me": ["nope"]}
        }));

        let error = people.validate().unwrap_err();

        assert_eq!(
            error.to_string(),
            "account `nope` in person `me` must look like `channel:id`"
        );
    }

    #[test]
    fn one_account_cannot_belong_to_two_people() {
        let people = parse(serde_json::json!({
            "people": {"me": ["telegram:1"], "wife": ["telegram:1"]}
        }));

        let error = people.validate().unwrap_err();

        assert_eq!(
            error.to_string(),
            "account `telegram:1` belongs to both person `me` and person `wife`"
        );
    }

    #[test]
    fn a_named_entry_carries_a_display_name() {
        let people = parse(serde_json::json!({
            "people": {
                "me": {"name": "小明", "accounts": ["telegram:1", "qq:2"]}
            }
        }));

        assert_eq!(people.display_name("me"), Some("小明"));
        assert_eq!(
            people.accounts("me").unwrap(),
            vec!["telegram:1".to_string(), "qq:2".to_string()]
        );
        assert_eq!(people.display_name("nobody"), None);
    }

    #[test]
    fn a_toml_named_entry_parses() {
        let people: People =
            toml::from_str("me = { name = \"小明\", accounts = [\"telegram:1\", \"qq:2\"] }")
                .unwrap();

        assert_eq!(people.display_name("me"), Some("小明"));
        assert_eq!(people.accounts("me").unwrap().len(), 2);
    }

    #[test]
    fn display_name_is_an_alias_for_name() {
        let people = parse(serde_json::json!({
            "people": {
                "me": {"display_name": "小明", "accounts": ["telegram:1"]}
            }
        }));

        assert_eq!(people.display_name("me"), Some("小明"));
    }

    #[test]
    fn a_display_name_cannot_be_blank() {
        let people = parse(serde_json::json!({
            "people": {
                "me": {"name": "  ", "accounts": ["telegram:1"]}
            }
        }));

        let error = people.validate().unwrap_err();

        assert_eq!(
            error.to_string(),
            "person `me` has a display name that must be non-empty and have no surrounding whitespace, got `  `"
        );
    }

    #[test]
    fn config_rows_keep_the_key_and_precompute_the_owner() {
        let people = parse(serde_json::json!({
            "people": {
                "me": {"name": "小明", "accounts": ["telegram:1", "qq:2"]},
                "wife": ["telegram:9"]
            }
        }));

        let rows = people.config_people(&["telegram:1".to_string()]);

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].key, "me");
        assert_eq!(rows[0].display_name.as_deref(), Some("小明"));
        assert!(rows[0].is_owner);
        assert_eq!(rows[1].key, "wife");
        assert!(!rows[1].is_owner);
    }
}
