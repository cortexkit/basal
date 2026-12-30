use std::fmt;

use rusqlite::{Connection, Transaction, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{MARKER_KEY, MARKER_VERSION, Summary, positions, programs, validate, watermark};
use crate::{CoreError, Result};

const INITIALIZATION_KEY: &str = "restore.local_initialization";

pub(crate) struct Binding {
    pub(crate) summary: Summary,
    pub(crate) initialization: LocalInitialization,
    pub(super) watermark: watermark::Watermark,
}

pub(crate) enum Evidence {
    Pristine,
    Held(Box<Binding>),
    Released(programs::ProgramExclusions),
}

/// Identity of one prepared copy, comparable without exposing its value.
#[derive(PartialEq, Eq)]
pub struct PlacementIdentity(String);

#[cfg(test)]
impl PlacementIdentity {
    pub(super) fn as_str_for_test(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for PlacementIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PlacementIdentity").finish_non_exhaustive()
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum LocalInitialization {
    NotInitialized {
        run_id: String,
        marker_digest: String,
        // Only a missing field is legacy evidence. A present field must be an ID.
        #[serde(
            default,
            deserialize_with = "decode_placement_id",
            skip_serializing_if = "Option::is_none"
        )]
        placement_id: Option<String>,
    },
    Initialized {
        run_id: String,
        marker_digest: String,
        store_id: String,
    },
}

impl Binding {
    pub(crate) fn initialize(&mut self, tx: &Transaction<'_>, store_id: &str) -> Result<()> {
        let (run_id, marker_digest) = self.initialization.marker();
        self.initialization = LocalInitialization::Initialized {
            run_id: run_id.into(),
            marker_digest: marker_digest.into(),
            store_id: store_id.into(),
        };
        self.initialization.save(tx)?;
        programs::ProgramExclusions::save_held(tx, &self.summary, Some(store_id))
    }
}

impl LocalInitialization {
    fn marker(&self) -> (&str, &str) {
        match self {
            Self::NotInitialized {
                run_id,
                marker_digest,
                ..
            }
            | Self::Initialized {
                run_id,
                marker_digest,
                ..
            } => (run_id, marker_digest),
        }
    }

    pub(super) fn same_marker(&self, other: &Self) -> bool {
        self.marker() == other.marker()
    }

    fn save(&self, tx: &Transaction<'_>) -> Result<()> {
        save_meta(tx, INITIALIZATION_KEY, &encode(INITIALIZATION_KEY, self)?)
    }
}

/// `restore.program_exclusions` also records the outcome of the restore review.
/// Even with no copied programs, the Catalog marker or custom waits can outlive
/// that review. If the outcome is lost, treating the store as new would let copied
/// installation IDs revoke local permissions. A saved deadline alone does not
/// establish that the database was restored.
pub(super) fn check_pristine(conn: &Connection) -> Result<()> {
    let (copied, other) = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM restored_programs),
                EXISTS (SELECT 1 FROM local_install_ids WHERE origin='restored') OR
                EXISTS (SELECT 1 FROM restored_customs) OR
                EXISTS (SELECT 1 FROM meta WHERE key=?1)",
        [super::catalog::KEY],
        |row| Ok((row.get::<_, bool>(0)?, row.get::<_, bool>(1)?)),
    )?;
    if copied {
        return Err(CoreError::Corrupt(format!(
            "restored_programs exists without {MARKER_KEY}"
        )));
    }
    if other {
        return Err(CoreError::Corrupt(format!("missing {}", programs::KEY)));
    }
    Ok(())
}

/// Reads and validates all restore evidence in the caller's SQLite snapshot.
pub(crate) fn load_binding(conn: &Connection) -> Result<Evidence> {
    let text = meta(conn, MARKER_KEY)?;
    let record = meta(conn, INITIALIZATION_KEY)?;
    let (text, record) = match (text, record) {
        (Some(text), Some(record)) => (text, record),
        (None, None) => {
            if let Some(record) = programs::ProgramExclusions::load(conn)? {
                record.check_released(conn)?;
                return Ok(Evidence::Released(record));
            }
            check_pristine(conn)?;
            return Ok(Evidence::Pristine);
        }
        (None, Some(_)) => return Err(CoreError::Corrupt(format!("missing {MARKER_KEY}"))),
        (Some(_), None) => return Err(CoreError::Corrupt(format!("missing {INITIALIZATION_KEY}"))),
    };
    let summary: Summary = decode(MARKER_KEY, &text)?;
    let initialization: LocalInitialization = decode(INITIALIZATION_KEY, &record)?;
    if summary.version != MARKER_VERSION {
        return Err(CoreError::Corrupt(format!(
            "{MARKER_KEY}: unknown version {}",
            summary.version
        )));
    }
    validate(summary.inputs())
        .map_err(|error| CoreError::Corrupt(format!("{MARKER_KEY}: {error}")))?;
    let digest = marker_digest(&text);
    if initialization.marker() != (summary.run_id.as_str(), digest.as_str()) {
        return Err(CoreError::Corrupt(format!(
            "{INITIALIZATION_KEY} does not match {MARKER_KEY}"
        )));
    }
    let store_id = match &initialization {
        LocalInitialization::NotInitialized { .. } => None,
        LocalInitialization::Initialized { store_id, .. } => {
            if store_id.is_empty() || meta(conn, "store_id")?.as_ref() != Some(store_id) {
                return Err(CoreError::Corrupt(format!(
                    "{INITIALIZATION_KEY} does not match the stored store_id"
                )));
            }
            Some(store_id.as_str())
        }
    };
    let programs = programs::ProgramExclusions::load(conn)?
        .ok_or_else(|| CoreError::Corrupt(format!("missing {}", programs::KEY)))?;
    programs.check_held(&summary, store_id)?;
    programs::check_fingerprint(
        conn,
        summary.restored_programs_count,
        &summary.restored_programs_digest,
        MARKER_KEY,
    )?;
    positions::check(conn, &summary.old_rows_through)?;
    let watermark = watermark::Watermark::load_held(conn, &summary, &digest)?;
    Ok(Evidence::Held(Box::new(Binding {
        summary,
        initialization,
        watermark,
    })))
}

/// Reads the unused placement identity for exactly this restore in the caller's
/// checked SQLite snapshot. A transaction must already be open on `conn`.
/// This does not establish that the database and lease are the exact staged pair.
pub fn staged_placement_identity(
    conn: &Connection,
    run_id: &str,
    restored_at_ms: i64,
) -> Result<Option<PlacementIdentity>> {
    if conn.is_autocommit() {
        return Err(CoreError::Invalid(
            "placement identity requires a read snapshot".into(),
        ));
    }
    crate::schema::check_exchanged_requests_layout(conn)?;
    let Evidence::Held(binding) = load_binding(conn)? else {
        return Ok(None);
    };
    if binding.summary.run_id != run_id || binding.summary.restored_at_ms != restored_at_ms {
        return Ok(None);
    }
    match binding.initialization {
        LocalInitialization::NotInitialized { placement_id, .. } => {
            Ok(placement_id.map(PlacementIdentity))
        }
        LocalInitialization::Initialized { .. } => Ok(None),
    }
}

/// Reads the completed backup review for exactly `run`, if it is still current.
/// Uses the caller's transaction if open, or makes one read snapshot otherwise.
pub fn released_receipt(conn: &Connection, run: &str) -> Result<Option<Value>> {
    let tx = if conn.is_autocommit() {
        Some(Transaction::new_unchecked(
            conn,
            TransactionBehavior::Deferred,
        )?)
    } else {
        None
    };
    let Evidence::Released(record) = load_binding(tx.as_deref().unwrap_or(conn))? else {
        return Ok(None);
    };
    if record.run_id != run {
        return Ok(None);
    }
    Ok(record.release_receipt())
}

pub(super) fn save_prepared(
    tx: &Transaction<'_>,
    summary: &Summary,
    end_facts: Vec<watermark::EndFact>,
    cutoff: Option<i64>,
) -> Result<()> {
    let text = encode(MARKER_KEY, summary)?;
    let digest = marker_digest(&text);
    watermark::Watermark::new(summary, &digest, end_facts, cutoff)?.save(tx)?;
    save_meta(tx, MARKER_KEY, &text)?;
    let mut random = [0; 16];
    getrandom::fill(&mut random)
        .map_err(|_| CoreError::Store("cannot generate placement identity".into()))?;
    LocalInitialization::NotInitialized {
        run_id: summary.run_id.clone(),
        marker_digest: digest,
        placement_id: Some(format!("{:032x}", u128::from_be_bytes(random))),
    }
    .save(tx)?;
    programs::ProgramExclusions::save_held(tx, summary, None)
}

pub(super) fn remove_held_markers(tx: &Transaction<'_>) -> Result<()> {
    if tx.execute(
        "DELETE FROM meta WHERE key IN (?1,?2)",
        [MARKER_KEY, INITIALIZATION_KEY],
    )? != 2
    {
        return Err(CoreError::Corrupt("missing restore hold markers".into()));
    }
    Ok(())
}

fn decode_placement_id<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<String>, D::Error> {
    let id = String::deserialize(d)?;
    if id.len() != 32
        || !id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(serde::de::Error::custom("invalid placement identity"));
    }
    Ok(Some(id))
}

fn marker_digest(text: &str) -> String {
    blake3::hash(text.as_bytes()).to_hex().to_string()
}

pub(super) fn meta(conn: &Connection, key: &str) -> Result<Option<String>> {
    let mut stmt = conn.prepare("SELECT value FROM meta WHERE key=?1")?;
    let mut rows = stmt.query([key])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let value = row.get(0)?;
    if rows.next()?.is_some() {
        return Err(CoreError::Corrupt(format!("duplicate {key}")));
    }
    Ok(Some(value))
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
    serde_json::from_str(text).map_err(|_| CoreError::Corrupt(format!("{key}: invalid record")))
}

pub(super) fn encode(key: &str, value: &impl Serialize) -> Result<String> {
    serde_json::to_string(value)
        .map_err(|error| CoreError::Store(format!("cannot encode {key}: {error}")))
}
