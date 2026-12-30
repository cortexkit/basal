use super::*;

const HERE: &str = "agent_0000000000000040";
const OTHER: &str = "agent_0000000000000041";

#[test]
fn epoch_and_return_mark_only_write_when_changed() {
    let mut conn = crate::runtime_authorization_regressions::connection();
    let tx = conn.transaction().unwrap();
    let before = tx.total_changes();
    mark_move_returned(&tx, HERE).unwrap();
    clear_move_returned(&tx, HERE).unwrap();
    delete(&tx, HERE).unwrap();
    assert_eq!(read(&tx, HERE).unwrap(), None);
    assert_eq!(tx.total_changes(), before);

    record(&tx, HERE, u64::MAX).unwrap();
    record(&tx, HERE, u64::MAX).unwrap();
    clear_move_returned(&tx, HERE).unwrap();
    assert_eq!(tx.total_changes(), before + 1);

    mark_move_returned(&tx, HERE).unwrap();
    mark_move_returned(&tx, HERE).unwrap();
    assert_eq!(tx.total_changes(), before + 2);
    assert_eq!(
        read(&tx, HERE).unwrap(),
        Some(SavedEpoch {
            epoch: u64::MAX,
            move_returned: true
        })
    );

    record(&tx, HERE, u64::MAX).unwrap();
    assert_eq!(tx.total_changes(), before + 3);
    assert_eq!(
        read(&tx, HERE).unwrap(),
        Some(SavedEpoch {
            epoch: u64::MAX,
            move_returned: false
        })
    );

    record(&tx, HERE, 2).unwrap();
    mark_move_returned(&tx, HERE).unwrap();
    clear_move_returned(&tx, HERE).unwrap();
    assert_eq!(tx.total_changes(), before + 6);
    assert_eq!(
        read(&tx, HERE).unwrap(),
        Some(SavedEpoch {
            epoch: 2,
            move_returned: false
        })
    );
}

#[test]
fn reads_and_mutations_take_part_in_the_callers_transaction() {
    let mut conn = crate::runtime_authorization_regressions::connection();
    let tx = conn.transaction().unwrap();
    record(&tx, HERE, 3).unwrap();
    record(&tx, OTHER, 4).unwrap();
    tx.commit().unwrap();

    let tx = conn.transaction().unwrap();
    delete(&tx, HERE).unwrap();
    mark_move_returned(&tx, OTHER).unwrap();
    assert_eq!(read(&tx, HERE).unwrap(), None);
    assert_eq!(
        read(&tx, OTHER).unwrap(),
        Some(SavedEpoch {
            epoch: 4,
            move_returned: true
        })
    );
    tx.rollback().unwrap();

    assert_eq!(
        read(&conn, HERE).unwrap(),
        Some(SavedEpoch {
            epoch: 3,
            move_returned: false
        })
    );
    assert_eq!(
        read(&conn, OTHER).unwrap(),
        Some(SavedEpoch {
            epoch: 4,
            move_returned: false
        })
    );
    let holds: i64 = conn
        .query_row("SELECT count(*) FROM agent_move_holds", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(holds, 0);
}
