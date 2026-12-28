use std::collections::BTreeMap;

use super::{State, clear_in_tx, mark_used_in_tx, read};
use crate::{CoreError, Result};
use rusqlite::{Connection, Transaction, params};

pub(crate) fn seed_meta(tx: &Transaction<'_>, key: &str, value: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO meta(key,value) VALUES (?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![key, value],
    )?;
    Ok(())
}

pub(crate) fn use_records(conn: &Connection) -> Result<BTreeMap<String, String>> {
    Ok(conn
        .prepare("SELECT key,value FROM meta WHERE key GLOB 'restore.agent.use:*'")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?)
}

#[test]
fn mark_and_clear_target_the_exact_owner_in_the_callers_transaction() {
    let mut conn = crate::agent_move::tests::migrated();
    let tx = conn.transaction().unwrap();
    seed_meta(&tx, "restore.agent.use:Case_Ä%:a", "unused").unwrap();
    seed_meta(&tx, "restore.agent.use:case_Ä%:a", "unused").unwrap();
    tx.commit().unwrap();

    let tx = conn.transaction().unwrap();
    mark_used_in_tx(&tx, "Case_Ä%:a").unwrap();
    assert_eq!(read(&tx, "Case_Ä%:a").unwrap(), Some(State::Used));
    assert_eq!(read(&tx, "case_Ä%:a").unwrap(), Some(State::Unused));
    tx.rollback().unwrap();
    assert_eq!(read(&conn, "Case_Ä%:a").unwrap(), Some(State::Unused));

    let tx = conn.transaction().unwrap();
    mark_used_in_tx(&tx, "Case_Ä%:a").unwrap();
    mark_used_in_tx(&tx, "Case_Ä%:a").unwrap();
    mark_used_in_tx(&tx, "absent").unwrap();
    assert_eq!(read(&tx, "absent").unwrap(), None);
    assert_eq!(read(&tx, "Case_Ä%:a").unwrap(), Some(State::Used));
    clear_in_tx(&tx, "Case_Ä%:a").unwrap();
    tx.commit().unwrap();
    assert_eq!(read(&conn, "Case_Ä%:a").unwrap(), None);
    assert_eq!(read(&conn, "case_Ä%:a").unwrap(), Some(State::Unused));
}

#[test]
fn only_the_exact_two_text_values_are_readable() {
    let mut conn = crate::agent_move::tests::migrated();
    let tx = conn.transaction().unwrap();
    let key = "restore.agent.use:bad";
    for bad in ["Unused", "used ", "unused\0", "", "0"] {
        seed_meta(&tx, key, bad).unwrap();
        assert!(matches!(read(&tx, "bad"), Err(CoreError::Corrupt(_))));
        mark_used_in_tx(&tx, "bad").unwrap();
        assert_eq!(use_records(&tx).unwrap()[key], bad);
    }
    // SQLite permits a blob in a TEXT column, even one holding the same bytes.
    let blob = b"unused".as_slice();
    tx.execute("UPDATE meta SET value=?1 WHERE key=?2", params![blob, key])
        .unwrap();
    assert!(matches!(read(&tx, "bad"), Err(CoreError::Corrupt(_))));
    mark_used_in_tx(&tx, "bad").unwrap();
    assert_eq!(
        tx.query_row("SELECT value FROM meta WHERE key=?1", [key], |r| r
            .get::<_, Vec<u8>>(0))
            .unwrap(),
        blob
    );
    tx.commit().unwrap();
}
