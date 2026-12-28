use super::*;
use crate::{
    replacement::{RECEIPT_KEY, VETO_KEY},
    replacement_decision::ReplacementDecision,
};

fn veto(store: &Store) {
    let decision = ReplacementDecision::from_registration(Some("local"), Some(10))
        .unwrap()
        .unwrap();
    store.apply_replacement(Some(&decision), END - 1).unwrap();
}

fn recheck(store: &Store, review: &Review, findings: &[Finding]) -> Recompute {
    store
        .write(|tx| recompute(store, tx, review.review_id(), findings))
        .unwrap()
}

#[test]
fn replacement_veto_revises_even_an_empty_or_already_ineligible_review() {
    for (name, add_ineligible) in [("empty-veto", false), ("refused-veto", true)] {
        let fixture = Fixture::new(name);
        let store = fixture.store();
        store.set_clock(Clock::manual(END - 1));
        if add_ineligible {
            store
                .write(|tx| {
                    add_flow(tx, "flow", "own", None, false);
                    Ok(())
                })
                .unwrap();
        }
        prepare(store, INPUTS).unwrap();
        let snapshot = held(store);
        let findings = cleared(&snapshot);
        let original = joined(&snapshot);
        assert!(original.would_resume().is_empty());
        assert!(matches!(
            recheck(store, &original, &findings),
            Recompute::Current(_)
        ));

        veto(store);
        let snapshot = held(store);
        let current = joined(&snapshot);
        assert!(current.would_resume().is_empty());
        assert_ne!(original.review_id(), current.review_id());
        assert!(matches!(
            current.page(snapshot.run_id(), original.review_id(), 0),
            Err(crate::restore_at_rest::review::PageError::Stale)
        ));
        assert!(matches!(
            recheck(store, &original, &findings),
            Recompute::Stale
        ));
        assert!(matches!(
            recheck(store, &current, &findings),
            Recompute::Current(_)
        ));
        if add_ineligible {
            let before = original.row("flow").unwrap();
            let after = current.row("flow").unwrap();
            assert_eq!(after["causes"], before["causes"]);
        }
    }
}

#[test]
fn replacement_veto_cannot_be_bypassed_by_confirming_copied_catalog_data() {
    let mut fixture = unconfirmed_catalog_fixture("veto-copied-catalog");
    let store = fixture.store();
    store.set_clock(Clock::manual(END - 1));
    let before = joined(&held(store));
    assert!(before.would_resume().contains("ordinary"));
    assert!(!before.would_resume().contains("copy"));
    let tables = dump_entire_store(store);
    veto(store);
    let mut after = dump_entire_store(store);
    let (_, meta) = after.iter_mut().find(|(table, _)| table == "meta").unwrap();
    meta.retain(
        |row| !matches!(&row[0], SqlValue::Text(key) if key == RECEIPT_KEY || key == VETO_KEY),
    );
    assert_eq!(after, tables);
    assert!(joined(&held(store)).would_resume().is_empty());

    fixture.reopen(END - 1);
    let store = fixture.store();
    store.apply_replacement(None, END - 1).unwrap();
    confirm_copied_catalog(store);
    let snapshot = held(store);
    assert_eq!(snapshot.held_count(), 2);
    let catalog = snapshot
        .candidates()
        .find(|row| row.flow_id == "copy")
        .unwrap();
    assert_eq!(catalog.catalog_qualified, Some(true));
    assert!(snapshot.candidates().all(|row| !row.locally_eligible));
    let review = joined(&snapshot);
    assert!(review.would_resume().is_empty());
    assert!(
        review
            .page(snapshot.run_id(), review.review_id(), 0)
            .is_ok()
    );
    assert!(matches!(
        recheck(store, &review, &cleared(&snapshot)),
        Recompute::Current(current) if current.would_resume().is_empty()
    ));
}

#[test]
fn damaged_replacement_veto_fails_reads_and_recompute_before_recording_a_crossing() {
    let fixture = Fixture::new("damaged-veto");
    let store = fixture.store();
    let clock = Clock::manual(END - 1);
    store.set_clock(clock.clone());
    store
        .write(|tx| {
            add_flow(tx, "flow", "own", None, false);
            let spec = one_shot(END);
            own_payload(tx, "flow", "return 1;", &manifest(&spec))?;
            schedule(tx, "flow", &spec, Some(END), false);
            Ok(())
        })
        .unwrap();
    prepare(store, INPUTS).unwrap();
    let snapshot = held(store);
    let original = joined(&snapshot);
    let findings = cleared(&snapshot);
    veto(store);
    for bad in ["{", r#"{"run_id":"different-run"}"#] {
        store
            .write(|tx| binding::save_meta(tx, VETO_KEY, bad))
            .unwrap();
        let before = dump_entire_store(store);
        for now in [END - 1, END] {
            clock.set(now);
            let writes = store.write_transactions_for_test();
            assert!(matches!(open_snapshot(store), Err(CoreError::Corrupt(_))));
            assert!(matches!(read_store(store), Err(CoreError::Corrupt(_))));
            assert_eq!(store.write_transactions_for_test(), writes);
            store
                .write(|tx| {
                    let changes = tx.total_changes();
                    assert!(matches!(
                        recompute(store, tx, original.review_id(), &findings),
                        Err(CoreError::Corrupt(_))
                    ));
                    assert_eq!(tx.total_changes(), changes);
                    Ok(())
                })
                .unwrap();
            assert_eq!(dump_entire_store(store), before);
        }
    }
}
