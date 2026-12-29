use super::{ordinary_denials::commit, *};
use crate::CoreError;
use crate::catalog_consumer::held::SELECTED_ROWS_PASSES;
use crate::clock::Clock;
use crate::restore_at_rest::catalog::{HELD_MARKER_LOADS, Marker};
use crate::restore_at_rest::{FinishDecision, FinishOutcome, ReleaseChoice, finish, review};

const RELEASE_AT: i64 = 20_000;

pub(super) fn check_flags(store: &Store, expected: &[(&str, u32, bool, bool)]) {
    let rows = store
        .read(|conn| {
            Ok(conn
                .prepare(
                    "SELECT package, version, installed, awaiting_local_check
             FROM catalog_installs ORDER BY package, version",
                )?
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, u32>(1)?,
                        row.get::<_, bool>(2)?,
                        row.get::<_, bool>(3)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .unwrap();
    let rows: Vec<_> = rows
        .iter()
        .map(|(name, version, installed, waiting)| {
            (
                name.strip_prefix("example--").unwrap(),
                *version,
                *installed,
                *waiting,
            )
        })
        .collect();
    assert_eq!(rows, expected);
}

fn current_review(store: &Store) -> (review::Review, Vec<review::Finding>) {
    let page = review::read_store(store).unwrap().unwrap();
    let findings = review::cleared(&page);
    let review::Join::Review(review) = page.join(&findings).unwrap() else {
        panic!("expected a current review");
    };
    (review, findings)
}

#[test]
fn finish_local_check_rearms_unchanged_pins_and_checks_changed_and_new_versions() {
    let f = candidates::mixed_fixture().reopen_serving();
    let store = f.rt.store();
    store.set_clock(Clock::manual(RELEASE_AT));
    apply(
        &f.rt,
        "active",
        true,
        vec![
            root("copy", 2),
            root("new", 1),
            template_root("template", 1),
        ],
        false,
    );
    exec(
        store,
        "UPDATE catalog_installs SET awaiting_local_check=1 WHERE installed=1",
    );
    let (review, findings) = current_review(store);
    assert_eq!(
        review
            .would_resume()
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["ordinary", "template"]
    );
    let decision = || FinishDecision::Reviewed {
        review_id: review.review_id(),
        choice: ReleaseChoice::SwitchBackOn,
        findings: &findings,
    };

    let before = snapshot(store, true);
    HELD_MARKER_LOADS.set(0);
    SELECTED_ROWS_PASSES.set(0);
    let FinishOutcome::Recorded { receipt } = finish(store, INPUTS.run_id, decision()).unwrap()
    else {
        panic!("expected a recorded release");
    };
    assert_eq!(HELD_MARKER_LOADS.get(), 1);
    assert_eq!(SELECTED_ROWS_PASSES.get(), 1);
    let after = snapshot(store, true);
    for table in [
        "catalog_copies",
        "catalog_copy_cards",
        "catalog_generation",
        "outbox",
        "template_event_outbox",
    ] {
        assert_eq!(before[table], after[table], "{table}");
    }

    let check_release = |store: &Store| {
        check_flags(
            store,
            &[
                ("copy", 1, false, true),
                ("copy", 2, true, false),
                ("new", 1, true, false),
                ("template", 1, true, false),
            ],
        );
        store
            .read(|conn| {
                assert_eq!(
                    rows(
                        conn,
                        "SELECT flow_id FROM flows WHERE state='enabled' ORDER BY flow_id"
                    )?,
                    ["ordinary", "template"].map(|id| vec![SqlValue::Text(id.into())])
                );
                let tx = conn.unchecked_transaction()?;
                let marker = Marker::load_released(&tx)?.unwrap();
                assert_eq!(marker.baseline, marker.selection.unwrap().packages);
                assert_eq!(marker.baseline["example--copy"].version, 2);
                Ok(())
            })
            .unwrap();
    };
    check_release(store);
    let mut f = f;
    for _ in 0..2 {
        f = f.reopen_serving();
        let store = f.rt.store();
        check_release(store);
        let before = snapshot(store, true);
        assert_eq!(
            finish(store, INPUTS.run_id, decision()).unwrap(),
            FinishOutcome::Repeat {
                receipt: receipt.clone()
            }
        );
        assert_eq!(snapshot(store, true), before);
    }
}

#[test]
fn finish_local_check_keep_off_does_not_use_an_unsaved_or_mismatched_confirmation() {
    let f = candidates::mixed_fixture().reopen_serving();
    let store = f.rt.store();
    store.set_clock(Clock::manual(RELEASE_AT));
    let roots = vec![root("copy", 1), template_root("template", 1)];
    let active = reply("active", true, &roots);
    let (position, _) = apply(&f.rt, "active", true, roots, false);
    let (review, findings) = current_review(store);
    assert!(review.would_resume().contains("copy"));
    fn keep_off<'a>(
        review: &'a review::Review,
        findings: &'a [review::Finding],
    ) -> FinishDecision<'a> {
        FinishDecision::Reviewed {
            review_id: review.review_id(),
            choice: ReleaseChoice::KeepAllOff,
            findings,
        }
    }

    store.mark_held_catalog_evidence_unsaved();
    let before = snapshot(store, true);
    assert_eq!(
        finish(store, INPUTS.run_id, keep_off(&review, &findings)).unwrap(),
        FinishOutcome::Changed
    );
    assert_eq!(snapshot(store, true), before);

    save(store, &position, &GenerationEvidence::decode(&active));
    exec(
        store,
        "UPDATE catalog_installs SET incarnation='different' WHERE package='example--template'",
    );
    let (mismatched, findings) = current_review(store);
    // A row mismatch makes the entire confirmation unusable, even for an
    // unchanged copy whose own row still matches.
    assert!(!mismatched.would_resume().contains("copy"));
    assert!(matches!(
        finish(store, INPUTS.run_id, keep_off(&mismatched, &findings)).unwrap(),
        FinishOutcome::Recorded { receipt: Some(_) }
    ));
    check_flags(
        store,
        &[("copy", 1, true, true), ("template", 1, true, true)],
    );
    assert!(
        store
            .read(|conn| rows(conn, "SELECT flow_id FROM flows WHERE state='enabled'"))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn finish_local_check_rolls_back_if_selected_pin_changes_before_assignment() {
    let f = candidates::mixed_fixture().reopen_serving();
    let store = f.rt.store();
    store.set_clock(Clock::manual(RELEASE_AT));
    apply(
        &f.rt,
        "active",
        true,
        vec![root("copy", 1), template_root("template", 1)],
        false,
    );
    let (review, findings) = current_review(store);
    assert!(review.would_resume().contains("copy"));
    let decision = || FinishDecision::Reviewed {
        review_id: review.review_id(),
        choice: ReleaseChoice::SwitchBackOn,
        findings: &findings,
    };

    // Change the row after the set matched, but before the checking write.
    // Generation is not part of PackageIdentity, so the exact write must
    // also use the sequence from the confirmation.
    exec(
        store,
        "CREATE TRIGGER change_pin AFTER UPDATE OF awaiting_local_check ON catalog_installs
        WHEN NEW.package='example--copy' AND NEW.awaiting_local_check=1 BEGIN
            UPDATE catalog_installs SET generation=generation+1 WHERE package=NEW.package;
        END",
    );
    let before = snapshot(store, true);
    assert!(matches!(finish(store, INPUTS.run_id, decision()),
        Err(CoreError::Corrupt(message)) if message == "selected Catalog flow copy cannot be rearmed"));
    assert_eq!(snapshot(store, true), before);
    exec(store, "DROP TRIGGER change_pin");
    assert!(matches!(
        finish(store, INPUTS.run_id, decision()).unwrap(),
        FinishOutcome::Recorded { .. }
    ));
    check_flags(
        store,
        &[("copy", 1, true, false), ("template", 1, true, false)],
    );
}

#[test]
fn finish_local_check_assigns_again_on_a_second_restore() {
    let mut f = catalog_runtime();
    commit(&f.rt, "backup", vec![root("a", 1), root("b", 1)]);
    for (run, withhold, flags) in [
        ("copy", "b", [("a", 1, true, false), ("b", 1, true, true)]),
        ("second", "a", [("a", 1, true, true), ("b", 1, true, false)]),
    ] {
        let inputs = Inputs {
            run_id: run,
            ..INPUTS
        };
        assert!(
            prepare(f.rt.store(), inputs)
                .unwrap()
                .held_flow_ids
                .is_empty()
        );
        f = f.reopen_serving();
        let store = f.rt.store();
        store.set_clock(Clock::manual(RELEASE_AT));
        let roots = vec![root("a", 1), root("b", 1)];
        let mut active = reply(run, true, &roots);
        active["active"]["pinned_status"] = json!([
            {"name":format!("@example/{withhold}"), "version":"1.0.0", "state":"unknown"}
        ]);
        let (position, _) = apply(&f.rt, run, false, roots, false);
        save(store, &position, &GenerationEvidence::decode(&active));
        assert_eq!(
            finish(store, run, FinishDecision::NoReview).unwrap(),
            FinishOutcome::Recorded { receipt: None }
        );
        f = f.reopen_serving();
        check_flags(f.rt.store(), &flags);
    }
}
