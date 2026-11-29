//! Message bodies for turn traces, stored once per digest.
//!
//! A turn's prompt repeats the session's history, and every call in a turn
//! repeats the prompt it grew from. Storing the JSON verbatim made the trace
//! table quadratic in the conversation's length (one real session reached
//! 1.8 GB); naming each distinct message by the digest of its JSON makes it
//! linear in what actually changed.

use anyhow::{Result, anyhow};
use rusqlite::params;
use sha2::{Digest, Sha256};

use crate::database::Database;
use crate::llm::ChatMessage;

/// How many digests one statement may name; SQLite caps bound parameters.
const CHUNK: usize = 500;

impl Database {
    pub(crate) async fn init_trace_messages_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS trace_messages (
                     digest TEXT PRIMARY KEY,
                     body   TEXT NOT NULL,
                     bytes  INTEGER NOT NULL
                 );",
            )?;
            Ok(())
        })
        .await
    }

    /// Store `messages` (skipping ones already stored) and return their
    /// digests in the order given.
    pub async fn remember_trace_messages(&self, messages: &[&ChatMessage]) -> Result<Vec<String>> {
        let mut digests = Vec::with_capacity(messages.len());
        let mut fresh: Vec<(String, String)> = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for message in messages {
            let body = serde_json::to_string(message)?;
            let digest = digest_of(&body);
            if seen.insert(digest.clone()) {
                fresh.push((digest.clone(), body));
            }
            digests.push(digest);
        }

        if !fresh.is_empty() {
            self.write(move |conn| {
                let tx = conn.transaction()?;
                {
                    let mut stmt = tx.prepare(
                        "INSERT OR IGNORE INTO trace_messages (digest, body, bytes)
                         VALUES (?1, ?2, ?3)",
                    )?;
                    for (digest, body) in &fresh {
                        stmt.execute(params![digest, body, body.len() as i64])?;
                    }
                }
                tx.commit()?;
                Ok(())
            })
            .await?;
        }

        Ok(digests)
    }

    /// The bodies named by `digests`, in the same order.
    pub async fn trace_message_bodies(&self, digests: &[String]) -> Result<Vec<String>> {
        if digests.is_empty() {
            return Ok(Vec::new());
        }
        let wanted = digests.to_vec();
        let found: std::collections::HashMap<String, String> = self
            .read(move |conn| {
                let mut found = std::collections::HashMap::new();
                for chunk in wanted.chunks(CHUNK) {
                    let placeholders = vec!["?"; chunk.len()].join(", ");
                    let sql = format!(
                        "SELECT digest, body FROM trace_messages WHERE digest IN ({placeholders})"
                    );
                    let mut stmt = conn.prepare(&sql)?;
                    let rows = stmt.query_map(rusqlite::params_from_iter(chunk.iter()), |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })?;
                    for row in rows {
                        let (digest, body) = row?;
                        found.insert(digest, body);
                    }
                }
                Ok(found)
            })
            .await?;

        digests
            .iter()
            .map(|digest| {
                found
                    .get(digest)
                    .cloned()
                    .ok_or_else(|| anyhow!("trace message {digest} is missing"))
            })
            .collect()
    }
}

/// The sha256 of a message body, lowercase hex.
fn digest_of(body: &str) -> String {
    let digest = Sha256::digest(body.as_bytes());
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_same_message_is_stored_once() {
        let database = Database::in_memory().await.unwrap();
        let first = ChatMessage::user("hello");
        let second = ChatMessage::user("hello");

        let a = database.remember_trace_messages(&[&first]).await.unwrap();
        let b = database.remember_trace_messages(&[&second]).await.unwrap();

        assert_eq!(a, b, "the same body has the same digest");
        let bodies = database.trace_message_bodies(&a).await.unwrap();
        assert_eq!(bodies.len(), 1);
        assert!(bodies[0].contains("hello"));
    }

    #[tokio::test]
    async fn a_missing_digest_is_reported_by_name() {
        let database = Database::in_memory().await.unwrap();

        let error = database
            .trace_message_bodies(&["deadbeef".to_string()])
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "trace message deadbeef is missing");
    }

    #[tokio::test]
    async fn bodies_come_back_in_the_order_asked_for() {
        let database = Database::in_memory().await.unwrap();
        let one = ChatMessage::user("one");
        let two = ChatMessage::user("two");
        let digests = database
            .remember_trace_messages(&[&one, &two])
            .await
            .unwrap();

        let bodies = database
            .trace_message_bodies(&[digests[1].clone(), digests[0].clone()])
            .await
            .unwrap();

        assert!(bodies[0].contains("two"));
        assert!(bodies[1].contains("one"));
    }
}
