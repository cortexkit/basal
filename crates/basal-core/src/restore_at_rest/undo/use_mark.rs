use rusqlite::{Connection, OptionalExtension, Transaction, params, types::ValueRef};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::Result;

/// Only intact, matching evidence can prove the replacement never did work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplacementUse {
    Unused,
    Used,
}

/// Called only on new preparation, never on a retry or on release.
pub(in crate::restore_at_rest) fn prepare_in_tx(
    tx: &Transaction<'_>,
    run_id: &str,
    restored_at_ms: i64,
) -> Result<()> {
    let digest = digest(run_id.as_bytes(), restored_at_ms, false);
    tx.execute(
        "INSERT INTO undo_use(singleton,run_id,restored_at_ms,used,digest)
         VALUES (1,?1,?2,0,?3)
         ON CONFLICT(singleton) DO UPDATE SET run_id=excluded.run_id,
            restored_at_ms=excluded.restored_at_ms, used=0, digest=excluded.digest",
        params![run_id, restored_at_ms, digest.as_slice()],
    )?;
    Ok(())
}

/// Returns the binding proved unused, if any. The caller must still compare
/// it with the restore being captured. A malformed row is not proof; a database
/// read error, including a missing table, still propagates.
pub(in crate::restore_at_rest) fn read_unused(conn: &Connection) -> Result<Option<(String, i64)>> {
    Ok(conn
        .prepare_cached(
            "SELECT run_id, restored_at_ms, digest FROM undo_use WHERE singleton=1 AND used=0",
        )?
        .query_row([], |row| {
            let (ValueRef::Text(run_id), ValueRef::Integer(at), ValueRef::Blob(stored)) =
                (row.get_ref(0)?, row.get_ref(1)?, row.get_ref(2)?)
            else {
                return Ok(None);
            };
            let Ok(run) = std::str::from_utf8(run_id) else {
                return Ok(None);
            };
            Ok(
                (!run.is_empty() && at >= 0 && stored == digest(run_id, at, false))
                    .then(|| (run.to_owned(), at)),
            )
        })
        .optional()?
        .flatten())
}

/// Ordinary stores and already-used replacements take a singleton lookup and
/// no write. Keep damaged evidence in place rather than refreshing its digest.
pub(crate) fn mark_used_in_tx(tx: &Transaction<'_>) -> Result<()> {
    if let Some((run_id, at)) = read_unused(tx)? {
        let used = digest(run_id.as_bytes(), at, true);
        tx.prepare_cached("UPDATE undo_use SET used=1, digest=?1 WHERE singleton=1")?
            .execute([used.as_slice()])?;
    }
    Ok(())
}

fn digest(run_id: &[u8], restored_at_ms: i64, used: bool) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"basal undo use v1\0");
    hasher.update(restored_at_ms.to_be_bytes());
    hasher.update([u8::from(used)]);
    hasher.update(run_id);
    hasher.finalize().into()
}
