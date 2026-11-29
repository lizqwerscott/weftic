//! Named people: one human behind several channel accounts.
//!
//! The config file groups the accounts that belong to the same person:
//!
//! ```toml
//! [people]
//! me = ["telegram:1060310332", "qq:123456789"]
//! ```
//!
//! A bare name (one without `:`) in `permissions.owner`, `access.dm_allow` or
//! a `access.groups[].deny` list expands to that person's accounts while the
//! config loads. The rest of the program — the rule table, the gate, the
//! WebUI — only ever sees concrete `channel:id` principals.

use std::collections::BTreeMap;

use anyhow::{Result, bail};
use serde::Deserialize;

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct People {
    people: BTreeMap<String, Vec<String>>,
}

impl People {
    pub fn is_empty(&self) -> bool {
        self.people.is_empty()
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.people.keys().map(String::as_str)
    }

    pub fn accounts(&self, name: &str) -> Option<&[String]> {
        self.people.get(name).map(Vec::as_slice)
    }

    /// The person a `channel:id` principal belongs to, if the config groups it.
    pub fn person_of(&self, principal: &str) -> Option<&str> {
        self.people
            .iter()
            .find(|(_, accounts)| accounts.iter().any(|account| account == principal))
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

        for (name, accounts) in &self.people {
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
}
