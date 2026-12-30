use rusqlite::{params, types::Value as SqlValue};

use super::*;
use crate::clock::Clock;
use crate::restore_at_rest::{
    binding::{self, Evidence},
    catalog::{Confirmation, Marker, Selection},
    interrupted::tests::{Fixture, dump_entire_store},
    prepare,
    review::{
        Permission, Replacement,
        candidates::tests::{INPUTS, approve_own, approve_package},
    },
    stopped::tests::{add_flow, manifest, one_shot, schedule},
};
use crate::{
    CoreError,
    restore_at_rest::review::{Rejection, Review},
};

mod privacy;
mod reuse;
mod veto;

const WATERMARK: &str = "restore.review_watermark";
const END: i64 = 75_000;

fn exec(store: &Store, sql: &str) {
    store.write(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
}

fn open_snapshot(store: &Store) -> Result<SnapshotRead> {
    let epoch = CatalogEpoch::capture(store);
    store.read(|conn| {
        let tx = conn.unchecked_transaction()?;
        let result = read_snapshot(&tx, epoch)?;
        tx.commit()?;
        Ok(result)
    })
}

fn held(store: &Store) -> Snapshot {
    read_store(store).unwrap().unwrap()
}

pub(crate) fn cleared(snapshot: &Snapshot) -> Vec<Finding> {
    findings_with_permission(snapshot, |_| Permission::Cleared)
}

pub(crate) fn confirm_fixture_key(findings: &mut [Finding], flow_id: &str) {
    if let Some(finding) = findings
        .iter_mut()
        .find(|finding| finding.flow_id == flow_id)
    {
        finding.key_confirmed = true;
    }
}

pub(in crate::restore_at_rest) fn findings_with_permission(
    snapshot: &Snapshot,
    permission: impl Fn(&str) -> Permission,
) -> Vec<Finding> {
    snapshot
        .candidates()
        .map(|row| Finding {
            flow_id: row.flow_id.into(),
            candidate_digest: row.digest,
            facts_digest: [71; 32],
            permission: permission(row.flow_id),
            key_confirmed: false,
            replacement: Replacement::Cleared,
        })
        .collect()
}

fn joined(snapshot: &Snapshot) -> Review {
    let Join::Review(review) = snapshot.join(&cleared(snapshot)).unwrap() else {
        panic!("expected a joined review");
    };
    review
}

fn dump_except_watermark(store: &Store) -> Vec<(String, Vec<Vec<SqlValue>>)> {
    let mut snapshot = dump_entire_store(store);
    let (_, meta) = snapshot
        .iter_mut()
        .find(|(table, _)| table == "meta")
        .unwrap();
    let old_len = meta.len();
    meta.retain(|row| !matches!(&row[0], SqlValue::Text(key) if key == WATERMARK));
    assert_eq!(meta.len(), old_len - 1);
    assert!(
        meta.iter()
            .any(|row| matches!(&row[0], SqlValue::Text(key) if key == "commit_seq"))
    );
    snapshot
}

pub(in crate::restore_at_rest) fn own_payload(
    tx: &Transaction<'_>,
    flow: &str,
    script: &str,
    manifest: &str,
) -> Result<()> {
    approve_own(tx, flow)?;
    let hash = crate::ids::code_hash(script, manifest);
    tx.execute(
        "UPDATE installs SET script=?2,manifest=?3,code_hash=?4 WHERE flow_id=?1",
        params![flow, script, manifest, hash.as_slice()],
    )?;
    Ok(())
}

#[test]
fn finite_end_and_tied_reminder_take_one_write_and_never_resurrect() {
    for tied in [false, true] {
        let fixture = Fixture::new(if tied { "review-tie" } else { "review-end" });
        let store = fixture.store();
        let clock = Clock::manual(END - 1);
        store.set_clock(clock.clone());
        store
            .write(|tx| {
                add_flow(tx, "flow", "template", None, false);
                approve_package(tx)?;
                binding::save_meta(tx, "commit_seq", "19")?;
                if tied {
                    add_flow(tx, "reminder", "own", None, false);
                    let spec = one_shot(END);
                    own_payload(tx, "reminder", "return 1;", &manifest(&spec))?;
                    schedule(tx, "reminder", &spec, Some(END), false);
                }
                Ok(())
            })
            .unwrap();
        let summary = prepare(store, INPUTS).unwrap();
        assert_eq!(summary.reminders.len(), usize::from(tied));
        let writes = store.write_transactions_for_test();
        let tables = dump_except_watermark(store);

        for _ in 0..2 {
            let before = held(store);
            assert_eq!(before.candidates.binding.summary, summary);
            assert_eq!(before.effective_cutoff(), INPUTS.restored_at_ms);
            assert_eq!(before.next_due_ms(), Some(END));
            assert_eq!(before.held_count(), 1 + usize::from(tied));
            assert!(
                before
                    .candidates()
                    .all(|row| row.locally_eligible && !row.expired)
            );
            let review = joined(&before);
            assert_eq!(review.would_resume().len(), before.held_count());
            assert_eq!(review.status()["restore"]["missed"], 0);
        }
        assert_eq!(store.write_transactions_for_test(), writes);

        clock.set(END);
        assert!(matches!(
            open_snapshot(store).unwrap(),
            SnapshotRead::AdvancementNeeded(_)
        ));
        assert_eq!(store.write_transactions_for_test(), writes);
        let crossed = held(store);
        assert_eq!(crossed.effective_cutoff(), END);
        assert_eq!(crossed.next_due_ms(), None);
        assert_eq!(crossed.candidates.binding.summary, summary);
        let watch = crossed
            .candidates()
            .find(|row| row.flow_id == "flow")
            .unwrap();
        assert!(watch.expired && !watch.locally_eligible);
        let review = joined(&crossed);
        assert!(review.would_resume().is_empty());
        assert_eq!(review.status()["restore"]["missed"], usize::from(tied));
        if tied {
            let page = review
                .page(crossed.run_id(), review.review_id(), 0)
                .unwrap();
            assert_eq!(page["reminders"][0]["flow_id"], "reminder");
            assert_eq!(page["reminders"][0]["at_ms"], END);
        }
        for now in [END + 1, END - 1, END] {
            clock.set(now);
            let repeated = held(store);
            assert_eq!(repeated.effective_cutoff(), END);
            assert_eq!(joined(&repeated).status(), review.status());
        }
        assert_eq!(store.write_transactions_for_test(), writes + 1);
        assert_eq!(dump_except_watermark(store), tables);
    }
}

#[test]
fn an_empty_held_set_is_not_a_nonempty_set_with_no_clearance() {
    for count in [0, 1] {
        let fixture = Fixture::new(if count == 0 {
            "review-empty"
        } else {
            "review-unavailable"
        });
        let store = fixture.store();
        assert!(read_store(store).unwrap().is_none());
        if count == 1 {
            store
                .write(|tx| {
                    add_flow(tx, "flow", "own", None, false);
                    approve_own(tx, "flow")
                })
                .unwrap();
        }
        prepare(store, INPUTS).unwrap();
        let snapshot = held(store);
        let mut findings = cleared(&snapshot);
        for finding in &mut findings {
            finding.permission = Permission::Unavailable;
            finding.replacement = Replacement::Unavailable;
        }
        let Join::Review(review) = snapshot.join(&findings).unwrap() else {
            panic!("expected review with unavailable findings");
        };
        assert_eq!(snapshot.held_count(), count);
        assert_eq!(review.status()["restore"]["count"], 0);
    }
}

#[test]
fn waiting_to_advance_discards_local_authority_from_the_read_snapshot() {
    let fixture = Fixture::new("review-writer-snapshot");
    let store = fixture.store();
    let clock = Clock::manual(END - 1);
    store.set_clock(clock.clone());
    store
        .write(|tx| {
            add_flow(tx, "flow", "template", None, false);
            approve_package(tx)?;
            add_flow(tx, "ordinary", "own", None, false);
            approve_own(tx, "ordinary")
        })
        .unwrap();
    let summary = prepare(store, INPUTS).unwrap();
    let before = held(store);
    assert_eq!(joined(&before).would_resume().len(), 2);

    clock.set(END);
    let SnapshotRead::AdvancementNeeded(observed) = open_snapshot(store).unwrap() else {
        panic!("expected a crossing before acquiring the writer");
    };
    // Another writer changes the pin after the observation but before the
    // review can acquire its writer. The restore binding is untouched.
    exec(
        store,
        "UPDATE installs SET install_id='new-pin', revoked_at=1 WHERE flow_id='ordinary'",
    );
    clock.set(END - 1);
    let after = observed.advance_store(store).unwrap().unwrap();
    assert_eq!(after.candidates.binding.summary, summary);
    assert_eq!(after.effective_cutoff(), END);
    assert_eq!(after.next_due_ms(), None);
    assert!(after.candidates().all(|row| !row.locally_eligible));
    let ordinary = |snapshot: &Snapshot| {
        snapshot
            .candidates()
            .find(|row| row.flow_id == "ordinary")
            .unwrap()
            .digest
    };
    assert_ne!(ordinary(&before), ordinary(&after));
    assert!(matches!(
        after.join(&cleared(&before)).unwrap(),
        Join::Rejected(Rejection::DigestMismatch)
    ));
    assert_eq!(joined(&after).status(), joined(&held(store)).status());
}

#[test]
fn a_save_or_commit_error_never_returns_a_composed_snapshot() {
    let fixture = Fixture::new("review-write-failure");
    let store = fixture.store();
    store.set_clock(Clock::manual(END));
    store
        .write(|tx| {
            add_flow(tx, "flow", "template", None, false);
            approve_package(tx)
        })
        .unwrap();
    prepare(store, INPUTS).unwrap();
    exec(
        store,
        "CREATE TRIGGER reject_review BEFORE UPDATE ON meta
                 WHEN NEW.key='restore.review_watermark'
                 BEGIN SELECT RAISE(ABORT, 'review save rejected'); END;",
    );
    let before = dump_entire_store(store);
    assert!(
        read_store(store)
            .unwrap_err()
            .to_string()
            .contains("review save rejected")
    );
    assert_eq!(dump_entire_store(store), before);

    exec(
        store,
        "DROP TRIGGER reject_review;
                 CREATE TABLE reject_review_commit (
                     missing_key TEXT REFERENCES meta(key) DEFERRABLE INITIALLY DEFERRED
                 );
                 CREATE TRIGGER reject_review AFTER UPDATE ON meta
                 WHEN NEW.key='restore.review_watermark'
                 BEGIN INSERT INTO reject_review_commit VALUES ('absent-review-key'); END;",
    );
    let before = dump_entire_store(store);
    assert!(
        read_store(store)
            .unwrap_err()
            .to_string()
            .contains("FOREIGN KEY constraint failed")
    );
    assert_eq!(dump_entire_store(store), before);
    assert!(matches!(
        open_snapshot(store).unwrap(),
        SnapshotRead::AdvancementNeeded(_)
    ));

    exec(
        store,
        "DROP TRIGGER reject_review; DROP TABLE reject_review_commit;",
    );
    let saved = held(store);
    assert_eq!(saved.effective_cutoff(), END);
    assert!(saved.candidates().next().unwrap().expired);
}

fn catalog_fixture() -> Fixture {
    let fixture = unconfirmed_catalog_fixture("review-catalog");
    confirm_copied_catalog(fixture.store());
    assert_eq!(joined(&held(fixture.store())).would_resume().len(), 2);
    fixture
}

fn unconfirmed_catalog_fixture(name: &str) -> Fixture {
    let fixture = Fixture::new(name);
    let store = fixture.store();
    store.write(|tx| {
        add_flow(tx, "ordinary", "own", None, false);
        approve_own(tx, "ordinary")?;
        add_flow(tx, "copy", "catalog", None, false);
        let hash = crate::ids::code_hash("return 1;", "{}");
        tx.execute(
            "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,
                  state_epoch,op_kinds,generation,installed,catalog_semver,archive_sha256)
             VALUES ('copy',2,'item-copy','inc',?1,'return 1;','{}',1,'[]',0,1,'1.0.0',?2)",
            params![hash.as_slice(), "ab".repeat(32)],
        )?;
        tx.execute_batch("UPDATE catalog_copies SET serving_install_id='copy-pin', approved_via='catalog_install'")?;
        Ok(())
    }).unwrap();
    prepare(store, INPUTS).unwrap();
    fixture
}

pub(in crate::restore_at_rest::review) fn confirm_copied_catalog(store: &Store) {
    store
        .write(|tx| {
            let Evidence::Held(binding) = binding::load_binding(tx)? else {
                panic!("expected a held binding")
            };
            let mut marker = Marker::load_held(tx, &binding)?;
            let packages = marker.baseline.clone();
            tx.execute_batch(
                "UPDATE catalog_generation SET committed=1,committed_id='confirmed';
                          UPDATE catalog_installs SET generation=1;",
            )?;
            marker.selection = Some(Selection {
                id: "confirmed".into(),
                sequence: 1,
                packages: packages.clone(),
                pending_withdrawals: Default::default(),
            });
            marker.confirmation = Some(Confirmation {
                id: "confirmed".into(),
                sequence: 1,
                packages,
            });
            marker.save(tx)
        })
        .unwrap();
}

#[test]
fn confirming_the_package_cannot_restore_a_copy_marked_for_removal() {
    let fixture = catalog_fixture();
    let store = fixture.store();
    let before = joined(&held(store));
    assert!(before.would_resume().contains("copy"));

    // A package can be installed again while its old copy still owes a removal.
    exec(
        store,
        "UPDATE catalog_copies SET detach_generation=1,detach_deferred='moving' WHERE flow_id='copy'",
    );
    let snapshot = held(store);
    let copy = snapshot.candidates().find(|c| c.flow_id == "copy").unwrap();
    assert_eq!(copy.catalog_qualified, Some(true));
    assert!(!copy.locally_eligible);
    let review = joined(&snapshot);
    assert_ne!(before.review_id(), review.review_id());
    assert!(review.would_resume().contains("ordinary"));
    assert!(!review.would_resume().contains("copy"));
}

#[test]
fn damaged_catalog_refuses_only_catalog_but_invalid_binding_refuses_everything() {
    let fixture = catalog_fixture();
    let store = fixture.store();
    let marker = store
        .read(|conn| Ok(binding::meta(conn, "restore.catalog")?.unwrap()))
        .unwrap();
    for sql in [
        "DELETE FROM meta WHERE key='restore.catalog'",
        "UPDATE meta SET value='not-json' WHERE key='restore.catalog'",
        "UPDATE meta SET value=json_set(value, '$.run_id', 'wrong-run') WHERE key='restore.catalog'",
        "UPDATE catalog_generation SET committed_id=NULL",
    ] {
        exec(store, sql);
        let refused = held(store);
        assert_eq!(refused.held_count(), 2);
        assert_eq!(
            joined(&refused)
                .would_resume()
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["ordinary"]
        );
        store
            .write(|tx| binding::save_meta(tx, "restore.catalog", &marker))
            .unwrap();
    }
    let writes = store.write_transactions_for_test();
    exec(
        store,
        "DELETE FROM meta WHERE key='restore.review_watermark'",
    );
    assert!(matches!(read_store(store), Err(CoreError::Corrupt(_))));
    assert!(matches!(open_snapshot(store), Err(CoreError::Corrupt(_))));
    exec(
        store,
        "DELETE FROM meta WHERE key='restore.local_initialization'",
    );
    assert!(
        matches!(read_store(store), Err(CoreError::Corrupt(error)) if error.contains("restore.local_initialization"))
    );
    assert_eq!(store.write_transactions_for_test(), writes + 2);
}

#[test]
fn an_open_snapshot_uses_the_epoch_captured_before_its_first_read() {
    use std::sync::atomic::Ordering;

    let fixture = catalog_fixture();
    let store = fixture.store();
    let writes = store.write_transactions_for_test();
    let epoch = CatalogEpoch::capture(store);
    let stale = store
        .read(|conn| {
            let tx = conn.unchecked_transaction()?;
            assert!(matches!(binding::load_binding(&tx)?, Evidence::Held(_)));
            // Model a complete evidence transition while SQLite still has the
            // old view. Sampling on entry to read_snapshot would miss it.
            store.mark_held_catalog_evidence_unsaved();
            store
                .held_catalog_evidence_epoch
                .fetch_add(1, Ordering::AcqRel);
            let SnapshotRead::Ready(snapshot) = read_snapshot(&tx, epoch)? else {
                panic!("expected a held snapshot");
            };
            tx.commit()?;
            Ok(snapshot)
        })
        .unwrap();
    assert_eq!(
        stale
            .candidates()
            .find(|row| row.flow_id == "copy")
            .unwrap()
            .catalog_qualified,
        Some(false)
    );
    assert_eq!(
        joined(&stale)
            .would_resume()
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["ordinary"]
    );
    assert_eq!(joined(&held(store)).would_resume().len(), 2);
    assert_eq!(store.write_transactions_for_test(), writes);
}
