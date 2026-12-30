//! Identifiers of requests accepted by a store that has since been exchanged.

use rusqlite::{Connection, Transaction, params};
use sha2::{Digest, Sha256};

use crate::{Result, Store, retention::BATCH};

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
