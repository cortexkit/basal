use super::*;

enum Boundary {
    Reminder,
    Watch { refused: bool },
}

impl Boundary {
    fn setup(&self, tx: &Transaction<'_>) -> Result<()> {
        match self {
            Self::Reminder => {
                add_flow(tx, "flow", "own", None, false);
                let spec = one_shot(END);
                own_payload(tx, "flow", "return 1;", &manifest(&spec))?;
                schedule(tx, "flow", &spec, Some(END), false);
            }
            Self::Watch { refused } => {
                add_flow(tx, "flow", "template", None, false);
                approve_package(tx)?;
                if *refused {
                    tx.execute("UPDATE package_approvals SET state='revoked'", [])?;
                }
            }
        }
        binding::save_meta(tx, "commit_seq", "19")
    }
}

fn assert_crossed_state(store: &Store, boundary: Boundary, old_review: &Review) {
    let SnapshotRead::Ready(snapshot) = open_snapshot(store).unwrap() else {
        panic!("the crossing must already be durable");
    };
    assert_eq!(snapshot.effective_cutoff(), END);
    assert_eq!(snapshot.next_due_ms(), None);
    let candidate = snapshot.candidates().next().unwrap();
    assert!(!candidate.locally_eligible);
    let review = joined(&snapshot);
    assert_ne!(review.review_id(), old_review.review_id());
    assert!(review.would_resume().is_empty());
    match boundary {
        Boundary::Reminder => {
            assert!(!candidate.expired);
            assert_eq!(review.status()["restore"]["missed"], 1);
            let page = review
                .page(snapshot.run_id(), review.review_id(), 0)
                .unwrap();
            assert_eq!(page["reminders"][0]["flow_id"], "flow");
            assert_eq!(page["reminders"][0]["at_ms"], END);
            assert_eq!(page["reminders"][0]["outcome"], "not_started");
        }
        Boundary::Watch { .. } => {
            assert!(candidate.expired);
            assert_eq!(review.status()["restore"]["missed"], 0);
        }
    }
}

fn crossing_commits_only_the_watermark(name: &str, boundary: Boundary) {
    let mut fixture = Fixture::new(name);
    let store = fixture.store();
    let clock = Clock::manual(END - 1);
    store.set_clock(clock.clone());
    store.write(|tx| boundary.setup(tx)).unwrap();
    prepare(store, INPUTS).unwrap();

    let before = held(store);
    assert_eq!(before.held_count(), 1);
    assert_eq!(before.next_due_ms(), Some(END));
    assert!(!before.candidates().next().unwrap().expired);
    let findings = cleared(&before);
    let Join::Review(old_review) = before.join(&findings).unwrap() else {
        panic!("expected a review before the crossing");
    };
    assert_eq!(old_review.status()["restore"]["missed"], 0);
    assert_eq!(
        old_review.would_resume().is_empty(),
        matches!(boundary, Boundary::Watch { refused: true })
    );
    let tables = dump_except_watermark(store);
    clock.set(END);
    let result = store
        .write(|tx| {
            let changes = tx.total_changes();
            let result = recompute(store, tx, old_review.review_id(), &findings)?;
            assert_eq!(tx.total_changes(), changes + 1);
            Ok(result)
        })
        .unwrap();
    assert!(matches!(result, Recompute::Stale), "{result:?}");
    assert_eq!(dump_except_watermark(store), tables);

    fixture.reopen(END - 1);
    let store = fixture.store();
    let result = store
        .write(|tx| {
            let changes = tx.total_changes();
            let result = recompute(store, tx, old_review.review_id(), &findings)?;
            assert_eq!(tx.total_changes(), changes);
            Ok(result)
        })
        .unwrap();
    assert!(matches!(result, Recompute::Stale), "{result:?}");
    assert_crossed_state(store, boundary, &old_review);
}

#[test]
fn reminder_crossing_commits_and_stays_stale_after_reopen() {
    crossing_commits_only_the_watermark("reuse-reminder", Boundary::Reminder);
}

#[test]
fn watch_end_commits_and_stays_stale_after_reopen() {
    crossing_commits_only_the_watermark("reuse-watch", Boundary::Watch { refused: false });
}

#[test]
fn already_refused_watch_end_commits_and_stays_stale_after_reopen() {
    crossing_commits_only_the_watermark("reuse-refused-watch", Boundary::Watch { refused: true });
}

#[test]
fn unchanged_review_and_stale_findings_do_not_write() {
    let fixture = Fixture::new("reuse-unchanged");
    let store = fixture.store();
    store.set_clock(Clock::manual(END - 1));
    store.write(|tx| Boundary::Reminder.setup(tx)).unwrap();
    prepare(store, INPUTS).unwrap();
    let snapshot = held(store);
    let findings = cleared(&snapshot);
    let Join::Review(old_review) = snapshot.join(&findings).unwrap() else {
        panic!("expected a review before recomputing");
    };
    let recheck = |findings: &[Finding]| {
        let before = dump_entire_store(store);
        let result = store
            .write(|tx| {
                let changes = tx.total_changes();
                let result = recompute(store, tx, old_review.review_id(), findings)?;
                assert_eq!(tx.total_changes(), changes);
                Ok(result)
            })
            .unwrap();
        assert_eq!(dump_entire_store(store), before);
        result
    };

    let Recompute::Current(review) = recheck(&findings) else {
        panic!("the unchanged review must still match");
    };
    assert_eq!(review.review_id(), old_review.review_id());
    assert_eq!(review.status(), old_review.status());

    let mut different_facts = findings.clone();
    different_facts[0].facts_digest = [72; 32];
    assert!(matches!(
        snapshot.join(&different_facts).unwrap(),
        Join::Review(review) if review.review_id() != old_review.review_id()
    ));
    assert!(matches!(recheck(&different_facts), Recompute::Stale));

    exec(
        store,
        "UPDATE flows SET params=json_set(params, '$.label', 'changed') WHERE flow_id='flow'",
    );
    assert!(matches!(
        held(store).join(&findings).unwrap(),
        Join::Rejected(Rejection::DigestMismatch)
    ));
    assert!(matches!(recheck(&findings), Recompute::Stale));
}

#[test]
fn malformed_findings_return_typed_rejection_and_allow_caller_commit() {
    let fixture = Fixture::new("reuse-rejection");
    let store = fixture.store();
    store.set_clock(Clock::manual(END - 1));
    store.write(|tx| Boundary::Reminder.setup(tx)).unwrap();
    prepare(store, INPUTS).unwrap();
    let snapshot = held(store);
    assert!(snapshot.replacement_checks_pending());
    let old_review = joined(&snapshot);
    let mut findings = cleared(&snapshot);
    findings[0].replacement = Replacement::NotRequired;
    for (findings, rejection, value) in [
        (&[][..], Rejection::InvalidSet, "invalid-set"),
        (&findings[..], Rejection::ReplacementRequired, "replacement"),
    ] {
        let result = store
            .write(|tx| {
                binding::save_meta(tx, "reuse.test", value)?;
                recompute(store, tx, old_review.review_id(), findings)
            })
            .unwrap();
        assert!(matches!(result, Recompute::Rejected(reason) if reason == rejection));
        assert_eq!(
            store
                .read(|conn| binding::meta(conn, "reuse.test"))
                .unwrap()
                .as_deref(),
            Some(value)
        );
    }
}

#[test]
fn crossing_takes_precedence_over_a_join_rejection() {
    let fixture = Fixture::new("reuse-advance-first");
    let store = fixture.store();
    let clock = Clock::manual(END - 1);
    store.set_clock(clock.clone());
    store.write(|tx| Boundary::Reminder.setup(tx)).unwrap();
    prepare(store, INPUTS).unwrap();
    let snapshot = held(store);
    let old_review = joined(&snapshot);
    clock.set(END);

    let result = store
        .write(|tx| recompute(store, tx, old_review.review_id(), &[]))
        .unwrap();
    assert!(matches!(result, Recompute::Stale));
    assert_crossed_state(store, Boundary::Reminder, &old_review);
}

#[test]
fn catalog_evidence_lost_before_recompute_makes_the_old_review_stale() {
    let fixture = catalog_fixture();
    let store = fixture.store();
    let snapshot = held(store);
    let findings = cleared(&snapshot);
    let old_review = joined(&snapshot);
    let tables = dump_entire_store(store);
    let result = store
        .write(|tx| recompute(store, tx, old_review.review_id(), &findings))
        .unwrap();
    assert!(matches!(result, Recompute::Current(_)));

    store.mark_held_catalog_evidence_unsaved();
    let result = store
        .write(|tx| recompute(store, tx, old_review.review_id(), &findings))
        .unwrap();
    assert!(matches!(result, Recompute::Stale));
    assert_eq!(dump_entire_store(store), tables);
}

#[test]
fn watermark_write_failure_rolls_back_the_callers_transaction() {
    let fixture = Fixture::new("reuse-write-error");
    let store = fixture.store();
    let clock = Clock::manual(END - 1);
    store.set_clock(clock.clone());
    store.write(|tx| Boundary::Reminder.setup(tx)).unwrap();
    prepare(store, INPUTS).unwrap();
    let snapshot = held(store);
    let findings = cleared(&snapshot);
    let old_review = joined(&snapshot);
    exec(
        store,
        "CREATE TRIGGER reject_review BEFORE UPDATE ON meta
                 WHEN NEW.key='restore.review_watermark'
                 BEGIN SELECT RAISE(ABORT, 'review save rejected'); END;",
    );
    let before = dump_entire_store(store);
    clock.set(END);

    let error = store
        .write(|tx| {
            binding::save_meta(tx, "reuse.test", "must-rollback")?;
            recompute(store, tx, old_review.review_id(), &findings)
        })
        .unwrap_err();
    assert!(error.to_string().contains("review save rejected"));
    assert_eq!(dump_entire_store(store), before);
    assert!(matches!(
        open_snapshot(store).unwrap(),
        SnapshotRead::AdvancementNeeded(_)
    ));
}
