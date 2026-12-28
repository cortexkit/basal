use rusqlite::{Connection, Transaction};

use super::{KINDS, NOW, TableRows, assert_unchanged, retire_held, rows, text};
use crate::restore_at_rest::interrupted::tests::dump_entire_store;
use crate::run_store_sql::{self, Receipt};
use crate::{Result, Store, cards};

mod fixtures;
mod passive;

fn before_retirement(conn: &Connection) -> Result<()> {
    let counts = conn.query_row(
        "SELECT (SELECT count(*) FROM obligations WHERE state='unknown'),
                (SELECT count(*) FROM decision_cards WHERE state='open'),
                (SELECT count(*) FROM decision_answer_cursors WHERE ack_pending=1),
                (SELECT count(*) FROM decision_withdrawals),
                (SELECT count(*) FROM install_cards WHERE state='pending')",
        [],
        |r| {
            Ok([
                r.get::<_, i64>(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
            ])
        },
    )?;
    assert!(counts.into_iter().all(|count| count > 0), "{counts:?}");
    assert!(
        run_store_sql::obligation(conn, "closed", 0)?
            .unwrap()
            .receipt
            .is_none()
    );
    Ok(())
}

fn assert_retired(conn: &Connection) -> Result<()> {
    let remaining: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM obligations)
             OR EXISTS (SELECT 1 FROM decision_cards WHERE state='open' OR consent_path IS NOT NULL)
             OR EXISTS (SELECT 1 FROM decision_answer_cursors)
             OR EXISTS (SELECT 1 FROM decision_withdrawals)
             OR EXISTS (SELECT 1 FROM install_cards WHERE state='pending' OR provider IS NOT NULL)
             OR EXISTS (SELECT 1 FROM package_cards WHERE state='pending' OR provider IS NOT NULL)
             OR EXISTS (SELECT 1 FROM catalog_copy_cards WHERE state='pending' OR provider IS NOT NULL)",
        [],
        |r| r.get(0),
    )?;
    assert!(!remaining, "copied work not retired");
    let receipt = run_store_sql::obligation(conn, "closed", 0)?.unwrap();
    assert_eq!(receipt.receipt, Some(Receipt::Unknown));
    assert_eq!(receipt.settled_at, Some(NOW));
    let audit_count: i64 = conn.query_row(
        "SELECT count(*) FROM audit WHERE at=?1 AND action='obligation.settled_unobserved'
           AND json_extract(detail,'$.reason')='backup_restored'",
        [NOW],
        |r| r.get(0),
    )?;
    assert_eq!(audit_count, 5);
    let marked: String = conn.query_row(
        "SELECT disposition FROM catalog_copy_cards WHERE flow_id='copy-filed'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(marked, "backup_restored:3");
    Ok(())
}

fn retire_and_repeat(store: &Store) -> Vec<TableRows> {
    store.read(before_retirement).unwrap();
    let before = dump_entire_store(store);
    let history = store.read(approval_history).unwrap();
    store.write(retire_held).unwrap();
    store.read(assert_retired).unwrap();
    assert_eq!(store.read(approval_history).unwrap(), history);
    let after = dump_entire_store(store);
    // This includes all restore metadata, the approval and serving history,
    // and the live program and delivery rows created after the held open.
    assert_unchanged(
        &before,
        &after,
        &[
            "audit",
            "catalog_copy_cards",
            "classify_costs",
            "decision_answer_cursors",
            "decision_cards",
            "decision_withdrawals",
            "install_cards",
            "installs",
            "local_install_ids",
            "obligations",
            "package_approvals",
            "package_cards",
            "run_history",
            "sqlite_sequence",
        ],
    );
    store
        .write(|tx| {
            let changes = tx.total_changes();
            retire_held(tx)?;
            assert_eq!(tx.total_changes(), changes);
            Ok(())
        })
        .unwrap();
    assert_unchanged(&after, &dump_entire_store(store), &[]);
    after
}

fn approval_history(conn: &Connection) -> Result<Vec<super::Row>> {
    let mut history = Vec::new();
    for kind in KINDS {
        history.extend(
            rows(conn, cards::table(kind).0)?
                .into_iter()
                .map(|mut row| {
                    row.retain(|column, _| {
                        matches!(
                            column.as_str(),
                            "card_id" | "version" | "attempt" | "install_id"
                        )
                    });
                    row
                }),
        );
    }
    history.extend(
        rows(conn, "installs")?
            .into_iter()
            .filter(|row| row["state"] == text("approved")),
    );
    history.extend(
        rows(conn, "package_approvals")?
            .into_iter()
            .filter(|row| row["state"] == text("declined")),
    );
    history.extend(
        rows(conn, "decision_cards")?
            .into_iter()
            .filter(|row| row["state"] == text("declined"))
            .map(|mut row| {
                row.remove("consent_path");
                row
            }),
    );
    Ok(history)
}

fn setup(store: &Store, ddl: &str) {
    store.write(|tx| Ok(tx.execute_batch(ddl)?)).unwrap();
}

#[test]
fn composite_retirement_preserves_the_review_on_either_computer() {
    for this_computer in [true, false] {
        let (_fixture, store) = fixtures::copied(this_computer, true);
        retire_and_repeat(&store);
    }
}

#[test]
fn composite_retirement_rolls_back_on_step_error_and_commit_error() {
    let (_fixture, store) = fixtures::copied(true, true);
    store.read(before_retirement).unwrap();
    // The trigger interrupts install retirement only if obligation and
    // decision retirement have already changed this transaction's rows.
    setup(
        &store,
        "CREATE TRIGGER reject_install_retirement BEFORE UPDATE OF state ON install_cards
         WHEN OLD.state='pending' AND NEW.state='refused'
           AND NOT EXISTS (SELECT 1 FROM obligations)
           AND NOT EXISTS (SELECT 1 FROM decision_cards WHERE state='open')
           AND NOT EXISTS (SELECT 1 FROM decision_answer_cursors)
           AND NOT EXISTS (SELECT 1 FROM decision_withdrawals)
         BEGIN SELECT RAISE(ABORT,'injected install retirement failure'); END;",
    );
    let before = dump_entire_store(&store);
    let error = store.write(retire_held).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("injected install retirement failure"),
        "{error}"
    );
    assert_unchanged(&before, &dump_entire_store(&store), &[]);

    // The last retirement step succeeds and only COMMIT sees the violation.
    setup(
        &store,
        "DROP TRIGGER reject_install_retirement;
         CREATE TABLE reject_commit (
           missing_key TEXT REFERENCES meta(key) DEFERRABLE INITIALLY DEFERRED
         );
         CREATE TRIGGER reject_retirement_commit AFTER UPDATE OF disposition ON catalog_copy_cards
         WHEN NEW.flow_id='copy-filed' AND NEW.disposition='backup_restored:3'
         BEGIN INSERT INTO reject_commit VALUES ('absent-test-key'); END;",
    );
    let before = dump_entire_store(&store);
    let mut reached_commit = false;
    let error = store
        .write(|tx: &Transaction<'_>| {
            let foreign_keys: bool = tx.pragma_query_value(None, "foreign_keys", |r| r.get(0))?;
            assert!(foreign_keys);
            retire_held(tx)?;
            assert_retired(tx)?;
            reached_commit = true;
            Ok(())
        })
        .unwrap_err();
    assert!(reached_commit, "the callback must succeed: {error}");
    assert!(
        error.to_string().contains("FOREIGN KEY constraint failed"),
        "{error}"
    );
    assert_unchanged(&before, &dump_entire_store(&store), &[]);
}
