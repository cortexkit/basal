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

pub(super) fn finish_keep_off(store: &Store) {
    let (review, findings) = current_review(store);
    assert!(matches!(
        finish(
            store,
            INPUTS.run_id,
            FinishDecision::Reviewed {
                review_id: review.review_id(),
                choice: ReleaseChoice::KeepAllOff,
                findings: &findings,
            }
        )
        .unwrap(),
        FinishOutcome::Recorded { receipt: Some(_) }
    ));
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

#[test]
fn finish_local_check_blocks_authority_without_replacing_the_source_or_lifting_the_pause() {
    use crate::standing::{self, Source};

    let f = candidates::mixed_fixture().reopen_serving();
    let store = f.rt.store();
    store.set_clock(Clock::manual(RELEASE_AT));
    finish_keep_off(store);
    check_flags(
        store,
        &[("copy", 1, true, true), ("template", 1, true, true)],
    );
    exec(store,
        "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,
                              installed_at,approval_ref,install_id)
         VALUES ('copy',1,zeroblob(32),'{}','return 2;','other','approved',1,'approved','other-pin')");
    store
        .write(|tx| {
            for (flow, source) in [
                ("copy", Source::CatalogCopy),
                ("template", Source::CatalogTemplate),
            ] {
                let current = standing::serving_current(tx, flow)?.unwrap();
                assert_eq!(current.source, source);
                assert!(current.held);
                assert!(standing::serving_approval(tx, flow)?.is_none(), "{flow}");
            }
            assert!(!standing::catalog_serves_move(
                tx,
                "template",
                1,
                &standing::UNKNOWN_HASH
            )?);
            // A replaced-version permission check is another way a flow can be resumed.
            tx.execute("SAVEPOINT permission_loss", [])?;
            tx.execute(
                "UPDATE flows SET disabled_by=?1,disabled_reason='grant_lost' WHERE flow_id='copy'",
                [crate::install::BASAL_ACTOR],
            )?;
            assert!(!crate::grant_loss::resume_under_new_approval(
                tx, "copy", RELEASE_AT
            )?);
            assert!(crate::install::is_disabled(tx, "copy")?);
            tx.execute_batch("ROLLBACK TO permission_loss; RELEASE permission_loss")?;
            // Model the completed local check without issuing an enable.
            tx.execute("UPDATE catalog_installs SET awaiting_local_check=0", [])?;
            for (flow, source) in [
                ("copy", Source::CatalogCopy),
                ("template", Source::CatalogTemplate),
            ] {
                assert_eq!(standing::serving_approval(tx, flow)?.unwrap().0, source);
                assert!(crate::install::is_disabled(tx, flow)?);
            }
            assert!(standing::catalog_serves_move(
                tx,
                "template",
                1,
                &standing::UNKNOWN_HASH
            )?);
            Ok(())
        })
        .unwrap();
}

#[test]
fn permission_recovery_requires_both_home_and_catalog_confirmation() {
    use crate::restore_at_rest::home_wait;

    let f = candidates::mixed_fixture().reopen_serving();
    let store = f.rt.store();
    store.set_clock(Clock::manual(RELEASE_AT));
    finish_keep_off(store);
    let f = f.reopen_serving();
    f.rt.store()
        .write(|tx| {
            // Model a permission pause rather than a personal stop. Neither
            // confirmation alone can restore permission to run the copy.
            tx.execute(
                "UPDATE flows SET disabled_by=?1,disabled_reason='grant_lost' WHERE flow_id='copy'",
                [crate::install::BASAL_ACTOR],
            )?;
            let recover = || crate::grant_loss::resume_under_new_approval(tx, "copy", RELEASE_AT);
            for package_first in [true, false] {
                tx.execute("SAVEPOINT checks", [])?;
                tx.execute(
                    "INSERT OR REPLACE INTO meta(key,value) VALUES (?1,?2)",
                    params![format!("restore.home.wait:{AGENT}"), INPUTS.run_id],
                )?;
                assert!(!recover()?);
                for (check_package, both) in [(package_first, false), (!package_first, true)] {
                    if check_package {
                        tx.execute("UPDATE catalog_installs SET awaiting_local_check=0", [])?;
                    } else {
                        home_wait::clear_in_tx(tx, AGENT)?;
                    }
                    assert!(crate::install::is_disabled(tx, "copy")?);
                    assert_eq!(recover()?, both);
                }
                assert!(!crate::install::is_disabled(tx, "copy")?);
                tx.execute_batch("ROLLBACK TO checks; RELEASE checks")?;
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn finish_local_check_new_starts_follow_revocation_removal_and_wait_precedence() {
    use crate::templates::TemplateError;

    let f = catalog_runtime();
    let package = "example--start";
    commit(&f.rt, "earlier", vec![template_root("start", 1)]);
    commit(&f.rt, "installed", vec![template_root("start", 2)]);
    prepare(f.rt.store(), INPUTS).unwrap();
    let f = f.reopen_serving();
    assert_eq!(
        finish(f.rt.store(), INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    let f = f.reopen_serving();
    let rt = &f.rt;
    let store = rt.store();
    store.set_clock(Clock::manual(RELEASE_AT));
    // A package under the same name must not hide a Catalog wait.
    exec(
        store,
        "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
         SELECT package,version,script,manifest,code_hash,0 FROM catalog_installs WHERE installed=1;
         INSERT INTO package_approvals(package,version,code_hash,state,install_id)
         SELECT package,version,code_hash,'approved','other-pin' FROM package_versions",
    );
    let start = |version| {
        rt.instantiate_selected(
            package,
            version,
            AGENT,
            &json!({}),
            "30m",
            crate::packages::InstanceMaker::Agent { agent_id: AGENT },
        )
        .map(|(reply, _)| reply)
    };
    let refusal = |version| {
        let Err(TemplateError::Refused(error)) = start(version) else {
            panic!("expected a refusal for {version:?}");
        };
        error
    };
    let unchanged = snapshot(store, true);
    for version in [None, Some(1), Some(2), Some(3)] {
        let error = refusal(version);
        assert_eq!(error.code, "restore_pending");
        assert_eq!(error.detail["retryable"], true);
        assert_eq!(
            error.message.as_deref(),
            Some("The Catalog has not confirmed this automation on this computer yet.")
        );
    }
    assert_eq!(snapshot(store, true), unchanged);
    exec(
        store,
        "UPDATE catalog_installs SET revoked_at=1 WHERE version=1",
    );
    assert_eq!(refusal(Some(1)).code, "version_revoked");
    exec(
        store,
        "UPDATE catalog_installs SET revoked_at=1 WHERE installed=1",
    );
    assert_eq!(refusal(Some(3)).code, "version_revoked");
    exec(
        store,
        "UPDATE catalog_installs SET revoked_at=NULL,installed=0 WHERE version=2;
                 UPDATE catalog_installs SET revoked_at=NULL WHERE version=1",
    );
    assert_eq!(refusal(Some(1)).detail["reason"], "removed");
    exec(
        store,
        "UPDATE catalog_installs SET installed=1,awaiting_local_check=0 WHERE version=2",
    );
    for (version, code) in [(1, "version_not_approved"), (3, "not_found")] {
        let error = refusal(Some(version));
        assert_eq!(error.code, code);
        assert_eq!(
            error.message,
            Some(format!(
                "Version {version} of {package:?} isn't installed on this computer."
            ))
        );
    }
    assert_eq!(start(Some(2)).unwrap()["version"], 2);
}

#[test]
fn finish_local_check_waiting_history_cannot_waive_consent_or_break_other_updates() {
    let f = candidates::mixed_fixture().reopen_serving();
    apply(
        &f.rt,
        "active",
        true,
        vec![root("copy", 2), template_root("template", 1)],
        false,
    );
    finish_keep_off(f.rt.store());
    let f = f.reopen_serving();
    let rt = &f.rt;
    let store = rt.store();
    check_flags(
        store,
        &[
            ("copy", 1, false, true),
            ("copy", 2, true, false),
            ("template", 1, true, false),
        ],
    );
    let review = |version| {
        rt.review_catalog_root(&rt.prepare_catalog_root(root("copy", version)).unwrap())
            .unwrap()
    };
    assert!(!review(1).asks_nothing_new, "reusing unchecked history");
    exec(
        store,
        "UPDATE catalog_installs SET awaiting_local_check=1 WHERE package='example--copy' AND installed=1",
    );
    assert!(
        !review(3).asks_nothing_new,
        "unchecked installed comparison"
    );
    exec(
        store,
        "UPDATE catalog_installs SET awaiting_local_check=0 WHERE package='example--copy'",
    );
    assert!(review(1).asks_nothing_new);
    assert!(review(3).asks_nothing_new);
    exec(store, &format!(
        "UPDATE catalog_copies SET approved_card_id='earlier-card',approved_via=NULL;
         UPDATE catalog_installs SET op_kinds='[{{\"module\":\"{CORE_MODULE}\",\"op\":\"board.read\",\"kind\":\"unknown\"}}]'
         WHERE package='example--copy' AND version=1"));
    let roots = [
        rt.prepare_catalog_root(root("copy", 3))
            .unwrap()
            .with_generation_connect_ref(Some("connect-ref".into())),
        rt.prepare_catalog_root(root("other", 1)).unwrap(),
    ];
    let expected = rt.catalog_progress().unwrap().committed;
    assert!(matches!(
        rt.commit_catalog_generation(expected, "next", &roots, &[]),
        Err(Error::Store(CoreError::Corrupt(_)))
    ));
    exec(
        store,
        "UPDATE catalog_installs SET awaiting_local_check=1 WHERE package='example--copy' AND version=1",
    );
    assert!(matches!(
        rt.commit_catalog_generation(expected, "next", &roots, &[])
            .unwrap(),
        Commit::Applied {
            reserved_cards: true,
            ..
        }
    ));
    let fileable = rt.catalog_cards_to_file().unwrap();
    let [(flow, version, card)] = fileable.as_slice() else {
        panic!("expected one update card: {fileable:?}");
    };
    assert_eq!((flow.as_str(), *version), ("copy", 3));
    assert!(rt.catalog_copy_update_growth(card).unwrap().is_none());
    assert!(
        rt.catalog_package_installed("example--other", "@example/other")
            .unwrap()
    );

    // The checked install's own approval can cover the next target independently.
    commit(rt, "covered", vec![root("copy", 4)]);
    assert!(rt.catalog_cards_to_file().unwrap().is_empty());
    assert_eq!(
        store
            .read(|conn| rows(conn, "SELECT version,approved_via FROM catalog_copies"))
            .unwrap(),
        [vec![
            SqlValue::Integer(4),
            SqlValue::Text("catalog_install".into())
        ]]
    );
}
