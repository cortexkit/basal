use std::num::NonZeroU32;

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{RemovalScope, RemovalSource};
use crate::{CoreError, Result};

mod copied;
pub(crate) use copied::{CopiedSource, has_provider_secrets};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct Removal<'a> {
    pub flow: &'a str,
    pub install_id: &'a str,
    pub version: NonZeroU32,
    pub scope: RemovalScope,
    pub catalog: bool,
    pub retirement: bool,
}

impl Removal<'_> {
    pub(crate) fn body(&self) -> Value {
        let Self {
            install_id,
            version,
            scope,
            catalog,
            retirement,
            ..
        } = *self;
        let mut request = json!({"flow_install_id": install_id});
        if let RemovalScope::OneVersion { version } = scope {
            request["flow_version"] = json!(version);
        }
        let mut body = json!({"request": request, "retirement": retirement, "version": version});
        if catalog {
            body["catalog"] = json!(true);
            body["install_id"] = json!(install_id);
        }
        body
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Binding {
    run_id: String,
    restored_at_ms: i64,
}

pub(crate) fn binding(conn: &Connection) -> rusqlite::Result<Option<Binding>> {
    conn.prepare_cached("SELECT run_id, restored_at_ms FROM undo_tracking WHERE singleton=1")?
        .query_row([], |row| {
            Ok(Binding {
                run_id: row.get(0)?,
                restored_at_ms: row.get(1)?,
            })
        })
        .optional()
}

fn scope_fields(scope: RemovalScope) -> (&'static str, Option<NonZeroU32>) {
    match scope {
        RemovalScope::AllVersions {} => ("all_versions", None),
        RemovalScope::OneVersion { version } => ("one_version", Some(version)),
    }
}

fn record_digest(
    binding: &Binding,
    identity: &RemovalSource,
    removal: &Removal<'_>,
    disposition: &str,
) -> [u8; 32] {
    let fields = serde_json::to_vec(&(
        &binding.run_id,
        binding.restored_at_ms,
        identity,
        removal,
        disposition,
    ))
    .expect("removal evidence contains only serializable primitives");
    let mut hash = Sha256::new();
    hash.update(b"basal undo removal v1\0");
    hash.update(fields);
    hash.finalize().into()
}

fn insert(
    tx: &Transaction<'_>,
    binding: &Binding,
    seq: Option<i64>,
    removal: &Removal<'_>,
    disposition: &str,
) -> Result<()> {
    let identity = match seq {
        Some(seq) => RemovalSource::LocalJob { seq },
        None => RemovalSource::DenialOnly {
            install_id: removal.install_id.into(),
            scope: removal.scope,
        },
    };
    let (scope, scope_version) = scope_fields(removal.scope);
    let digest = record_digest(binding, &identity, removal, disposition);
    let added = tx.execute(
        "INSERT INTO undo_removals(seq,flow_id,install_id,scope,scope_version,version,catalog,retirement,disposition,digest)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
         ON CONFLICT(install_id,scope,coalesce(scope_version,0)) WHERE seq IS NULL AND exchange_id IS NULL DO NOTHING",
        params![seq, removal.flow, removal.install_id, scope, scope_version.map(NonZeroU32::get), removal.version.get(),
            removal.catalog, removal.retirement, disposition, digest.as_slice()],
    )?;
    if added != 0 {
        tx.execute(
            "UPDATE undo_tracking SET record_count=record_count+1 WHERE singleton=1",
            [],
        )?;
    }
    Ok(())
}

pub(crate) fn record_job(
    tx: &Transaction<'_>,
    binding: &Binding,
    seq: i64,
    removal: &Removal<'_>,
) -> Result<()> {
    insert(tx, binding, Some(seq), removal, "waiting")
}

pub(crate) fn record_unproven_removal(
    tx: &Transaction<'_>,
    binding: &Binding,
    removal: &Removal<'_>,
    source: CopiedSource,
) -> Result<()> {
    let disposition = if copied::contains(tx, removal, source)? {
        "denial_only"
    } else {
        "unclassified"
    };
    insert(tx, binding, None, removal, disposition)
}

/// A flow or version removal also removes its saved copied identities.
/// Reapproving a restored version gives it a new ID, so the current install
/// and card rows may no longer name the copies.
pub(crate) fn record_copied_removals(
    tx: &Transaction<'_>,
    binding: &Binding,
    flow: &str,
    target: Option<(u32, CopiedSource)>,
) -> Result<()> {
    copied::for_removal(tx, flow, target, |install_id, version, catalog| {
        let version = self::version(version)?;
        let scope = if target.is_some() {
            RemovalScope::OneVersion { version }
        } else {
            RemovalScope::AllVersions {}
        };
        insert(
            tx,
            binding,
            None,
            &Removal {
                flow,
                install_id,
                version,
                scope,
                catalog,
                retirement: catalog,
            },
            "denial_only",
        )
    })
}

/// A checked waiting job. The digest is also the token rechecked after the remote call.
pub(crate) struct CheckedJob {
    pub body: Value,
    pub digest: [u8; 32],
}

pub(crate) fn check_job(
    conn: &Connection,
    binding: &Binding,
    seq: i64,
    flow: &str,
    body: &Value,
) -> rusqlite::Result<Option<CheckedJob>> {
    with_waiting_removal(conn, seq, |removal, stored| {
        let digest = record_digest(
            binding,
            &RemovalSource::LocalJob { seq },
            removal,
            "waiting",
        );
        let expected = removal.body();
        (digest.as_slice() == stored && removal.flow == flow && expected == *body).then_some(
            CheckedJob {
                body: expected,
                digest,
            },
        )
    })
}

pub(crate) fn settle_job(
    tx: &Transaction<'_>,
    binding: &Binding,
    seq: i64,
    checked: &[u8; 32],
    success: bool,
) -> Result<bool> {
    let disposition = if success {
        "confirmed"
    } else {
        "definite_failure"
    };
    let digest = with_waiting_removal(tx, seq, |removal, stored| {
        let identity = RemovalSource::LocalJob { seq };
        (stored == checked && record_digest(binding, &identity, removal, "waiting") == *checked)
            .then(|| record_digest(binding, &identity, removal, disposition))
    })?;
    if let Some(digest) = digest {
        tx.execute(
            "UPDATE undo_removals SET disposition=?2,digest=?3 WHERE seq=?1",
            params![seq, disposition, digest.as_slice()],
        )?;
    }
    Ok(digest.is_some())
}

fn with_waiting_removal<T>(
    conn: &Connection,
    seq: i64,
    read: impl FnOnce(&Removal<'_>, &[u8]) -> Option<T>,
) -> rusqlite::Result<Option<T>> {
    Ok(conn
        .prepare_cached(
            "SELECT flow_id,install_id,scope,scope_version,version,catalog,retirement,digest
         FROM undo_removals WHERE seq=?1 AND disposition='waiting'",
        )?
        .query_row([seq], |row| {
            let Some(version) = NonZeroU32::new(row.get(4)?) else {
                return Ok(None);
            };
            let scope = match (
                row.get::<_, String>(2)?.as_str(),
                row.get::<_, Option<u32>>(3)?,
            ) {
                ("all_versions", None) => RemovalScope::AllVersions {},
                ("one_version", Some(v)) if v == version.get() => {
                    RemovalScope::OneVersion { version }
                }
                _ => return Ok(None),
            };
            let flow: String = row.get(0)?;
            let install_id: String = row.get(1)?;
            let catalog: i64 = row.get(5)?;
            let retirement: i64 = row.get(6)?;
            if flow.is_empty()
                || install_id.is_empty()
                || !matches!(catalog, 0 | 1)
                || !matches!(retirement, 0 | 1)
            {
                return Ok(None);
            }
            let removal = Removal {
                flow: &flow,
                install_id: &install_id,
                version,
                scope,
                catalog: catalog == 1,
                retirement: retirement == 1,
            };
            Ok(read(&removal, row.get_ref(7)?.as_blob()?))
        })
        .optional()?
        .flatten())
}

pub(crate) fn prepare_in_tx(tx: &Transaction<'_>, run_id: &str, restored_at_ms: i64) -> Result<()> {
    tx.execute_batch(
        "DELETE FROM undo_removals;
         DELETE FROM undo_ended_attempts;
         DELETE FROM undo_transfer_authority;
         DELETE FROM undo_copied_installs;",
    )?;
    tx.execute(
        "INSERT INTO undo_tracking(singleton,run_id,restored_at_ms,record_count) VALUES (1,?1,?2,0)
         ON CONFLICT(singleton) DO UPDATE SET run_id=excluded.run_id,restored_at_ms=excluded.restored_at_ms,record_count=0",
        params![run_id, restored_at_ms],
    )?;
    copied::save(tx)?;
    Ok(())
}

pub(crate) fn version(value: u32) -> Result<NonZeroU32> {
    NonZeroU32::new(value)
        .ok_or_else(|| CoreError::Corrupt("secret removal version is zero".into()))
}
