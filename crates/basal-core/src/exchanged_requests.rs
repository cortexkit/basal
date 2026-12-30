//! Identifiers of requests accepted by a store that has since been exchanged.

use std::collections::BTreeSet;

use rusqlite::{Connection, Transaction, params};
use sha2::{Digest, Sha256};

use crate::{CoreError, Result, Store, retention::BATCH};

const CARRY_WINDOW_MS: i64 = 30 * 24 * 60 * 60 * 1_000;

pub type RequestSet = BTreeSet<(Kind, [u8; 32])>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    FlowCall,
    ProgramCall,
    ProgramRun,
    Event,
}

impl Kind {
    pub const ALL: [Self; 4] = [
        Self::FlowCall,
        Self::ProgramCall,
        Self::ProgramRun,
        Self::Event,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FlowCall => "flow_call",
            Self::ProgramCall => "program_call",
            Self::ProgramRun => "program_run",
            Self::Event => "event",
        }
    }

    fn from_stored(kind: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|candidate| candidate.as_str() == kind)
            .ok_or_else(|| CoreError::Corrupt("invalid exchanged request kind".into()))
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Identity<'a> {
    FlowCall { carrier: &'a str, call_key: &'a str },
    ProgramCall { carrier: &'a str, call_key: &'a str },
    ProgramRun { run_id: &'a str },
    Event { trigger_key: &'a str },
}

impl Identity<'_> {
    pub const fn kind(self) -> Kind {
        match self {
            Self::FlowCall { .. } => Kind::FlowCall,
            Self::ProgramCall { .. } => Kind::ProgramCall,
            Self::ProgramRun { .. } => Kind::ProgramRun,
            Self::Event { .. } => Kind::Event,
        }
    }

    /// Length prefixes distinguish identities even when concatenating their fields gives the same bytes.
    pub fn digest(self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"basal/exchanged-request/v1\0");
        let mut field = |text: &str| {
            hash.update((text.len() as u64).to_be_bytes());
            hash.update(text.as_bytes());
        };
        field(self.kind().as_str());
        match self {
            Self::FlowCall { carrier, call_key } | Self::ProgramCall { carrier, call_key } => {
                field(carrier);
                field(call_key);
            }
            Self::ProgramRun { run_id } => field(run_id),
            Self::Event { trigger_key } => field(trigger_key),
        }
        hash.finalize().into()
    }
}

/// A match lasts until retention deletes the row, even if its expiry has passed.
pub fn contains(conn: &Connection, identity: Identity<'_>) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM exchanged_requests WHERE kind = ?1 AND digest = ?2)",
        )?
        .query_row(
            params![identity.kind().as_str(), identity.digest().as_slice()],
            |row| row.get(0),
        )?)
}

/// A keyed program can be known by either its carrier or its scope-derived run ID.
pub fn contains_program(
    conn: &Connection,
    carrier: &str,
    call_key: &str,
    run_id: Option<&str>,
) -> Result<bool> {
    if contains(conn, Identity::ProgramCall { carrier, call_key })? {
        return Ok(true);
    }
    match run_id {
        Some(run_id) => contains(conn, Identity::ProgramRun { run_id }),
        None => Ok(false),
    }
}

/// Carries an identifier into the arriving store without shortening an existing expiry.
pub fn insert(tx: &Transaction<'_>, kind: Kind, digest: [u8; 32], expires_at: i64) -> Result<()> {
    tx.prepare_cached(
        "INSERT INTO exchanged_requests(kind, digest, expires_at) VALUES (?1, ?2, ?3)
         ON CONFLICT(kind, digest) DO UPDATE SET expires_at = excluded.expires_at
         WHERE exchanged_requests.expires_at < excluded.expires_at",
    )?
    .execute(params![kind.as_str(), digest.as_slice(), expires_at])?;
    Ok(())
}

/// Reads the identities a store leaves behind, without migrating it. The caller
/// holds the same read transaction as for its other exchange evidence. Only
/// Undo of a used replacement supplies a restore time to read raw event history.
pub fn capture(
    conn: &Connection,
    schema_version: i64,
    reference_ms: i64,
    events_since_ms: Option<i64>,
) -> Result<RequestSet> {
    let mut requests = RequestSet::new();
    // Both call tables predate the oldest supported destination (77). Check
    // the real tables and their identity columns even if they contain no rows.
    check_call_layout(conn, "flow_tool_calls", false)?;
    let mut flow = conn
        .prepare("SELECT carrier, call_key FROM main.flow_tool_calls ORDER BY carrier, call_key")?;
    let mut rows = flow.query([])?;
    while let Some(row) = rows.next()? {
        let carrier: String = row.get(0)?;
        let call_key: String = row.get(1)?;
        let identity = Identity::FlowCall {
            carrier: &carrier,
            call_key: &call_key,
        };
        requests.insert((identity.kind(), identity.digest()));
    }

    check_call_layout(conn, "codemode_tool_calls", true)?;
    let mut programs = conn.prepare(
        "SELECT carrier, call_key, run_id FROM main.codemode_tool_calls ORDER BY carrier, call_key",
    )?;
    let mut rows = programs.query([])?;
    while let Some(row) = rows.next()? {
        let carrier: String = row.get(0)?;
        let call_key: String = row.get(1)?;
        let run_id: String = row.get(2)?;
        for identity in [
            Identity::ProgramCall {
                carrier: &carrier,
                call_key: &call_key,
            },
            Identity::ProgramRun { run_id: &run_id },
        ] {
            requests.insert((identity.kind(), identity.digest()));
        }
    }

    if schema_version >= 79 {
        crate::schema::check_exchanged_requests_layout(conn)?;
        let mut carried = conn.prepare(
            "SELECT kind, digest FROM main.exchanged_requests WHERE expires_at > ?1
             ORDER BY kind, digest",
        )?;
        let mut rows = carried.query([reference_ms])?;
        while let Some(row) = rows.next()? {
            let kind = Kind::from_stored(&row.get::<_, String>(0)?)?;
            let digest: [u8; 32] = row.get(1)?;
            requests.insert((kind, digest));
        }
    }
    if let Some(restored_at_ms) = events_since_ms {
        capture_events(conn, restored_at_ms, &mut requests)?;
    }
    Ok(requests)
}

fn capture_events(conn: &Connection, restored_at_ms: i64, requests: &mut RequestSet) -> Result<()> {
    let mut inbox = conn.prepare(
        "SELECT flow_id, trigger_id FROM main.trigger_inbox
         WHERE admitted_at >= ?1 AND trigger_id GLOB 'event:*'
         ORDER BY flow_id, trigger_id, attempt",
    )?;
    let mut rows = inbox.query([restored_at_ms])?;
    while let Some(row) = rows.next()? {
        let flow_id: String = row.get(0)?;
        let trigger_id: String = row.get(1)?;
        let trigger_key = crate::admission::trigger_key(&flow_id, &trigger_id);
        requests.insert((
            Kind::Event,
            Identity::Event {
                trigger_key: &trigger_key,
            }
            .digest(),
        ));
    }

    // Tombstones have no admission time. A run from the backup whose
    // tombstone is new since the restore must also be carried.
    let mut tombstones = conn.prepare(
        "SELECT key FROM main.tombstones WHERE kind = 'trigger' AND pruned_at >= ?1 ORDER BY key",
    )?;
    let mut rows = tombstones.query([restored_at_ms])?;
    while let Some(row) = rows.next()? {
        let key: String = row.get(0)?;
        if is_event_trigger_key(&key) {
            requests.insert((Kind::Event, Identity::Event { trigger_key: &key }.digest()));
        }
    }
    Ok(())
}

fn is_event_trigger_key(key: &str) -> bool {
    // The length is in bytes, so delimiters inside a flow ID are not part of
    // the trigger ID. Parse in Rust because SQLite text functions stop at NUL.
    key.split_once(':')
        .and_then(|(len, tail)| tail.get(len.parse::<usize>().ok()?..))
        .is_some_and(|trigger| trigger.starts_with("\0event:"))
}

fn check_call_layout(conn: &Connection, table: &str, needs_run_id: bool) -> Result<()> {
    let valid: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE name = ?1
                        AND type = 'table' AND rootpage > 0)
         AND (SELECT COUNT(*) FROM pragma_table_info(?1, 'main')
              WHERE type = 'TEXT' AND \"notnull\" = 1 AND (
                (name = 'carrier' AND pk = 1) OR (name = 'call_key' AND pk = 2)
                OR (?2 AND name = 'run_id' AND pk = 0))) = 2 + ?2",
        params![table, needs_run_id],
        |row| row.get(0),
    )?;
    if !valid {
        return Err(CoreError::Corrupt(
            "missing or changed request identity columns".into(),
        ));
    }
    Ok(())
}

pub fn carried_expiry(reference_ms: i64) -> Result<i64> {
    reference_ms
        .checked_add(CARRY_WINDOW_MS)
        .ok_or_else(|| CoreError::Invalid("request expiry is out of range".into()))
}

/// Refreshes the backup's unexpired identifiers and merges the outgoing set
/// into the private staged store before its bytes are recorded for placement.
pub fn stage_place(tx: &Transaction<'_>, requests: &RequestSet, reference_ms: i64) -> Result<()> {
    let expires_at = carried_expiry(reference_ms)?;
    tx.execute(
        "DELETE FROM exchanged_requests WHERE expires_at <= ?1",
        [reference_ms],
    )?;
    tx.execute(
        "UPDATE exchanged_requests SET expires_at = ?1 WHERE expires_at < ?1",
        [expires_at],
    )?;
    for &(kind, digest) in requests {
        insert(tx, kind, digest, expires_at)?;
    }
    Ok(())
}

/// Deletes one batch of due identifiers and reports whether more may be due.
pub(crate) fn prune(store: &Store, now: i64) -> Result<bool> {
    let due: bool = store.read(|conn| {
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM exchanged_requests WHERE expires_at <= ?1)",
            [now],
            |row| row.get(0),
        )?)
    })?;
    if !due {
        return Ok(false);
    }
    store.write(|tx| {
        let deleted = tx.execute(
            "DELETE FROM exchanged_requests WHERE (kind, digest) IN (
                 SELECT kind, digest FROM exchanged_requests WHERE expires_at <= ?1
                 ORDER BY expires_at, kind, digest LIMIT ?2
             )",
            params![now, BATCH as i64],
        )?;
        Ok(deleted == BATCH)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exchanged_request_digests_are_length_prefixed_and_kind_specific() {
        let trigger_key = crate::admission::trigger_key("cat", "event:雪");
        let vectors = [
            (
                Identity::FlowCall {
                    carrier: "ab",
                    call_key: "c",
                },
                "79e2d315cc63dce0598e5f8e876e72a810f29ceabb9172fb1e7adfe81458db01",
            ),
            (
                Identity::FlowCall {
                    carrier: "a",
                    call_key: "bc",
                },
                "3e9e0738ecc91cac56437a8a26bfbb13f1a6cb718bec77688c8594eb9b58eff8",
            ),
            (
                Identity::ProgramCall {
                    carrier: "ab",
                    call_key: "c",
                },
                "0606e39d99e1854fcc3ea67f29cc10deff0f428cde1fa2478aba8f52afd681b9",
            ),
            (
                Identity::ProgramRun {
                    run_id: "sample-run",
                },
                "a9c81c47ac758719fbe1df0cc1190b3d117fed0e63ec52a49a1c8922d66fc35b",
            ),
            (
                Identity::Event {
                    trigger_key: &trigger_key,
                },
                "f8695174fc8f1ac1b73c0df2a4e303775c4c6beb5d0955830e4e2f7e198570c7",
            ),
        ];
        for (identity, expected) in vectors {
            let actual = format!(
                "{:x}",
                sha2::digest::Output::<Sha256>::from(identity.digest())
            );
            assert_eq!(actual, expected);
        }
    }
}
