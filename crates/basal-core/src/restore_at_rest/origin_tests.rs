use super::{Inputs, prepare};
use crate::restore_at_rest::interrupted::tests::{Fixture, dump, dump_entire_store};
use crate::{CoreError, Store, catalog_copy_cards, secret_revocation};
use rusqlite::types::Value as SqlValue;

/// Only `failed_at` and `failure_code` may change. The original request and
/// retry history stay available, with no delivery acknowledgement.
pub(super) fn expect_quarantine(store: &Store, rows: &mut [Vec<SqlValue>], seq: i64, now: i64) {
    store
        .read(|conn| {
            let query = conn.prepare("SELECT * FROM outbox")?;
            let sequence = query.column_index("seq")?;
            let row = rows
                .iter_mut()
                .find(|row| row[sequence] == SqlValue::Integer(seq))
                .unwrap();
            for (field, value) in [
                ("failed_at", SqlValue::Integer(now)),
                ("failure_code", SqlValue::Text("restore_source_only".into())),
            ] {
                let column = query.column_index(field)?;
                assert_eq!(row[column], SqlValue::Null);
                row[column] = value;
            }
            Ok(())
        })
        .unwrap();
}

const INPUTS: Inputs<'static> = Inputs {
    run_id: "install-origin",
    this_computer: true,
    restored_at_ms: 10_000,
    read_at_ms: 11_000,
};

pub(super) fn revokes(store: &Store) -> Vec<String> {
    store
        .read(|conn| {
            Ok(conn
                .prepare(
                    "SELECT json_extract(body, '$.request.flow_install_id') FROM outbox
                     WHERE kind='secret.revoke_flow_grants' ORDER BY seq",
                )?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

fn reserve(store: &Store, flow: &str) -> String {
    store
        .write(|tx| {
            let card = catalog_copy_cards::reserve(
                tx,
                catalog_copy_cards::Reservation {
                    flow_id: flow,
                    agent: "operator",
                    version: 1,
                    hash: &[0; 32],
                    intent_seq: 1,
                    origin: "update",
                    ensure_generation: None,
                    now: 1,
                },
            )?;
            Ok(tx.query_row(
                "SELECT install_id FROM catalog_copy_cards WHERE card_id=?1",
                [card],
                |row| row.get(0),
            )?)
        })
        .unwrap()
}

pub(super) fn proofs(store: &Store) -> Vec<String> {
    store
        .read(|conn| {
            Ok(conn
                .prepare("SELECT install_id FROM local_install_ids ORDER BY install_id")?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

fn enqueue(store: &Store, flow: &str, id: &str, now: i64, late_approval: bool) {
    store
        .write(|tx| secret_revocation::enqueue_catalog_attempt(tx, flow, id, 1, now, late_approval))
        .unwrap();
}

#[test]
fn a_copied_revoke_is_never_delivered_on_restart_after_release() {
    use super::{FinishDecision, barriers, finish, programs_tests::open};
    use std::sync::Arc;

    for this_computer in [true, false] {
        let mut f = Fixture::new("copied-revoke-drain");
        let inputs = Inputs {
            this_computer,
            ..INPUTS
        };
        enqueue(f.store(), "former", "former-install", 1, false);
        prepare(f.store(), inputs).unwrap();
        drop(f.take_reopened());
        let held = open(f.root()).unwrap();
        finish(&held, inputs.run_id, FinishDecision::NoReview).unwrap();
        drop(held);

        for _ in 0..2 {
            // This host panics on a vault call, including one made by recovery.
            let rt = barriers::runtime(Arc::new(open(f.root()).unwrap()), true);
            rt.drain_secret_revocations().unwrap();
            assert_eq!(revokes(rt.store()), ["former-install"]);
            rt.store().read(|conn| {
                assert!(conn.query_row(
                    "SELECT delivered_at IS NULL AND failure_code='restore_source_only'
                     AND failed_at=?1 AND attempts=0 FROM outbox WHERE kind='secret.revoke_flow_grants'",
                    [inputs.restored_at_ms],
                    |row| row.get::<_, bool>(0),
                )?);
                Ok(())
            }).unwrap();
        }
    }
}

#[test]
fn pristine_install_proofs_allow_reopen_and_are_discarded_on_preparation() {
    let mut f = Fixture::new("pristine-install-origin");
    let first = f
        .store()
        .write(crate::cards::mint_proven_install_id)
        .unwrap();
    drop(f.take_reopened());
    let store = super::programs_tests::open(f.root()).unwrap();
    let second = store.write(crate::cards::mint_proven_install_id).unwrap();
    assert_ne!(first, second);
    let local = proofs(&store);
    assert!(local.contains(&first));
    assert!(local.contains(&second));
    store
        .read(|conn| {
            assert!(!super::is_restored(conn)?);
            let detail: String = conn.query_row(
                "EXPLAIN QUERY PLAN SELECT 1 FROM local_install_ids WHERE origin='restored'",
                [],
                |r| r.get(3),
            )?;
            assert!(detail.starts_with("SEARCH local_install_ids"), "{detail}");
            assert!(detail.contains("local_install_ids_restored"), "{detail}");
            Ok(())
        })
        .unwrap();

    prepare(&store, INPUTS).unwrap();
    assert!(proofs(&store).is_empty());
    let restored = store.write(crate::cards::mint_proven_install_id).unwrap();
    store
        .read(|conn| {
            let origin: String = conn.query_row(
                "SELECT origin FROM local_install_ids WHERE install_id=?1",
                [&restored],
                |r| r.get(0),
            )?;
            assert_eq!(origin, "restored");
            Ok(())
        })
        .unwrap();
}

#[test]
fn only_a_new_committed_preparation_resets_install_origin_proofs() {
    let f = Fixture::new("prepare-install-origin");
    let store = f.store();
    let original = reserve(store, "original-attempt");
    assert_eq!(proofs(store), [original.as_str()]);
    store
        .read(|conn| {
            let origin: String = conn.query_row(
                "SELECT origin FROM local_install_ids WHERE install_id=?1",
                [&original],
                |row| row.get(0),
            )?;
            assert_eq!(origin, "pristine");
            Ok(())
        })
        .unwrap();
    let cards = store
        .read(|conn| Ok(dump(conn, "catalog_copy_cards")))
        .unwrap();

    let first = prepare(store, INPUTS).unwrap();
    assert!(proofs(store).is_empty());
    assert!(revokes(store).is_empty());
    assert_eq!(
        store
            .read(|conn| Ok(dump(conn, "catalog_copy_cards")))
            .unwrap(),
        cards
    );

    let fresh = reserve(store, "local-attempt");
    assert_eq!(proofs(store), [fresh.as_str()]);
    let writes = store.write_transactions_for_test();
    let before = dump_entire_store(store);
    assert_eq!(prepare(store, INPUTS).unwrap(), first);
    assert_eq!(store.write_transactions_for_test(), writes);
    assert_eq!(dump_entire_store(store), before);

    let next = Inputs {
        run_id: "install-origin-again",
        ..INPUTS
    };
    store
        .write(|tx| {
            Ok(tx.execute_batch(
                "CREATE TRIGGER fail_preparation BEFORE UPDATE OF value ON meta
                 WHEN NEW.key='restore.program_exclusions' BEGIN
                     SELECT CASE WHEN EXISTS (SELECT 1 FROM local_install_ids)
                         THEN RAISE(ABORT, 'origin proofs were not reset') END;
                     SELECT RAISE(ABORT, 'test failure after proof reset');
                 END;",
            )?)
        })
        .unwrap();
    let before = dump_entire_store(store);
    let error = prepare(store, next).unwrap_err();
    assert!(
        matches!(error, CoreError::Store(message) if message.contains("test failure after proof reset"))
    );
    assert_eq!(proofs(store), [fresh]);
    assert_eq!(dump_entire_store(store), before);

    store
        .write(|tx| Ok(tx.execute_batch("DROP TRIGGER fail_preparation")?))
        .unwrap();
    prepare(store, next).unwrap();
    assert!(proofs(store).is_empty());
    assert!(revokes(store).is_empty());
}

#[test]
fn proved_catalog_cleanup_deduplicates_but_late_approval_adds_another_job() {
    let f = Fixture::new("catalog-cleanup-origin");
    let store = f.store();
    let copied_job = reserve(store, "copied-with-job");
    let copied = reserve(store, "copied-without-job");
    enqueue(store, "copied-with-job", &copied_job, 1, false);
    assert_eq!(revokes(store), [copied_job.as_str()]);
    let outbox = || store.read(|conn| Ok(dump(conn, "outbox"))).unwrap();
    let mut copied_outbox = outbox();
    expect_quarantine(store, &mut copied_outbox, 1, INPUTS.restored_at_ms);

    prepare(store, INPUTS).unwrap();
    assert_eq!(outbox(), copied_outbox);
    for late in [false, true] {
        enqueue(store, "copied-without-job", &copied, 2, late);
        enqueue(store, "copied-with-job", &copied_job, 2, late);
    }
    assert_eq!(outbox(), copied_outbox);
    assert_eq!(revokes(store), [copied_job.as_str()]);

    let fresh = reserve(store, "locally-reserved");
    assert_eq!(proofs(store), [fresh.as_str()]);
    enqueue(store, "locally-reserved", &fresh, 3, false);
    assert_eq!(revokes(store), [copied_job.as_str(), fresh.as_str()]);
    let first = outbox();
    assert_eq!(first[..1], copied_outbox);
    enqueue(store, "locally-reserved", &fresh, 4, false);
    assert_eq!(outbox(), first);
    enqueue(store, "locally-reserved", &fresh, 5, true);
    assert_eq!(
        revokes(store),
        [copied_job.as_str(), fresh.as_str(), fresh.as_str()]
    );
    assert_eq!(outbox()[..2], first);
}
