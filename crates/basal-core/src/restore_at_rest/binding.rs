use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};

use super::{MARKER_KEY, MARKER_VERSION, Summary, positions, validate};
use crate::{CoreError, Result};

const INITIALIZATION_KEY: &str = "restore.local_initialization";

pub(crate) struct Binding {
    pub(crate) summary: Summary,
    pub(crate) initialization: LocalInitialization,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct LocalInitialization {
    run_id: String,
    marker_digest: String,
    #[serde(flatten)]
    pub(crate) state: InitializationState,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(crate) enum InitializationState {
    NotInitialized,
    Initialized { store_id: String },
}

impl LocalInitialization {
    pub(crate) fn save(&self, tx: &Transaction<'_>) -> Result<()> {
        save_meta(tx, INITIALIZATION_KEY, &encode(INITIALIZATION_KEY, self)?)
    }
}

/// Reads and validates all restore evidence in the caller's SQLite snapshot.
/// Only a store with no evidence returns `None`.
pub(crate) fn load_binding(conn: &Connection) -> Result<Option<Binding>> {
    let text = meta(conn, MARKER_KEY)?;
    let record = meta(conn, INITIALIZATION_KEY)?;
    let (text, record) = match (text, record) {
        (Some(text), Some(record)) => (text, record),
        (None, None) => {
            let exists: bool = conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM restored_programs)",
                [],
                |row| row.get(0),
            )?;
            return if exists {
                Err(CoreError::Corrupt(format!(
                    "restored_programs exists without {MARKER_KEY}"
                )))
            } else {
                Ok(None)
            };
        }
        (None, Some(_)) => return Err(CoreError::Corrupt(format!("missing {MARKER_KEY}"))),
        (Some(_), None) => return Err(CoreError::Corrupt(format!("missing {INITIALIZATION_KEY}"))),
    };
    let binding = Binding {
        summary: decode(MARKER_KEY, &text)?,
        initialization: decode(INITIALIZATION_KEY, &record)?,
    };
    let summary = &binding.summary;
    let initialization = &binding.initialization;
    if summary.version != MARKER_VERSION {
        return Err(CoreError::Corrupt(format!(
            "{MARKER_KEY}: unknown version {}",
            summary.version
        )));
    }
    validate(summary.inputs())
        .map_err(|error| CoreError::Corrupt(format!("{MARKER_KEY}: {error}")))?;
    if initialization.run_id != summary.run_id
        || initialization.marker_digest != marker_digest(&text)
    {
        return Err(CoreError::Corrupt(format!(
            "{INITIALIZATION_KEY} does not match {MARKER_KEY}"
        )));
    }
    if let InitializationState::Initialized { store_id } = &initialization.state
        && (store_id.is_empty() || meta(conn, "store_id")?.as_ref() != Some(store_id))
    {
        return Err(CoreError::Corrupt(format!(
            "{INITIALIZATION_KEY} does not match the stored store_id"
        )));
    }
    let (count, digest) = fingerprint(conn)?;
    if count != summary.restored_programs_count || digest != summary.restored_programs_digest {
        return Err(CoreError::Corrupt(format!(
            "restored_programs does not match {MARKER_KEY}"
        )));
    }
    positions::check(conn, &summary.old_rows_through)?;
    Ok(Some(binding))
}

pub(super) fn save_prepared(tx: &Transaction<'_>, summary: &Summary) -> Result<()> {
    let text = encode(MARKER_KEY, summary)?;
    save_meta(tx, MARKER_KEY, &text)?;
    LocalInitialization {
        run_id: summary.run_id.clone(),
        marker_digest: marker_digest(&text),
        state: InitializationState::NotInitialized,
    }
    .save(tx)
}

pub(super) fn exclude_programs(tx: &Transaction<'_>) -> Result<(u64, String)> {
    tx.execute_batch(
        "INSERT OR IGNORE INTO restored_programs SELECT run_id FROM codemode_runs;
         INSERT OR IGNORE INTO restored_programs SELECT run_id FROM codemode_tool_calls;
         INSERT OR IGNORE INTO restored_programs SELECT run_id FROM codemode_scopes;",
    )?;
    fingerprint(tx)
}

fn fingerprint(conn: &Connection) -> Result<(u64, String)> {
    let mut statement = conn.prepare("SELECT run_id FROM restored_programs ORDER BY run_id")?;
    let mut ids = statement.query([])?;
    let mut hash = blake3::Hasher::new();
    let mut count = 0;
    while let Some(row) = ids.next()? {
        let id: String = row.get(0)?;
        // Frame each UTF-8 id so different boundaries cannot hash to the same input.
        hash.update(&(id.len() as u64).to_le_bytes());
        hash.update(id.as_bytes());
        count += 1;
    }
    Ok((count, hash.finalize().to_hex().to_string()))
}

fn marker_digest(text: &str) -> String {
    blake3::hash(text.as_bytes()).to_hex().to_string()
}

fn meta(conn: &Connection, key: &str) -> Result<Option<String>> {
    Ok(conn
        .query_row("SELECT value FROM meta WHERE key=?1", [key], |r| r.get(0))
        .optional()?)
}

pub(super) fn save_meta(tx: &Transaction<'_>, key: &str, text: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO meta(key,value) VALUES (?1,?2)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![key, text],
    )?;
    Ok(())
}

pub(super) fn decode<T: serde::de::DeserializeOwned>(key: &str, text: &str) -> Result<T> {
    if !text.trim_start().starts_with('{') {
        return Err(CoreError::Corrupt(format!("{key}: expected a JSON object")));
    }
    serde_json::from_str(text).map_err(|error| CoreError::Corrupt(format!("{key}: {error}")))
}

pub(super) fn encode(key: &str, value: &impl Serialize) -> Result<String> {
    serde_json::to_string(value)
        .map_err(|error| CoreError::Store(format!("cannot encode {key}: {error}")))
}
