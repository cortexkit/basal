use serde_json::{Value, json};

use super::super::{
    Inputs, MARKER_KEY, MARKER_VERSION, Reminder,
    interrupted::tests::{Fixture, dump_entire_store},
    prepare,
    programs_tests::simulate_release,
    review::{Evidence, Review},
    stopped::tests::{add_flow, manifest, one_shot, run, schedule},
};
use super::{advance::Outcome, read::Snapshot, *};
use crate::{Durability, RestoreHold, Store, clock::Clock};

const INPUTS: Inputs<'static> = Inputs {
    run_id: "watermark-run",
    this_computer: false,
    restored_at_ms: 100,
    read_at_ms: 200,
};

fn summary(held: &[&str], reminders: Vec<Reminder>) -> Summary {
    Summary {
        version: MARKER_VERSION,
        run_id: "watermark-run".into(),
        this_computer: false,
        restored_at_ms: 100,
        read_at_ms: 200,
        replacement_checks_pending: true,
        counts: Default::default(),
        held_flow_ids: held.iter().map(|id| (*id).into()).collect(),
        reminders,
        old_rows_through: Default::default(),
        restored_programs_count: 0,
        restored_programs_digest: "program-set".into(),
    }
}

fn reminder(trigger: &str, due_ms: i64, outcome: ReminderOutcome) -> Reminder {
    Reminder {
        flow_id: "reminder".into(),
        trigger_id: trigger.into(),
        due_ms,
        outcome,
        agent_id: None,
        note: None,
    }
}

fn fact(flow_id: &str, incarnation: i64, end_ms: Option<i64>) -> EndFact {
    EndFact {
        flow_id: flow_id.into(),
        incarnation,
        end_ms,
    }
}

fn write_summary(store: &Store, summary: &Summary) -> String {
    // Whitespace makes the stored text's digest differ from a re-encoding.
    let text = serde_json::to_string_pretty(summary).unwrap();
    store
        .write(|tx| binding::save_meta(tx, MARKER_KEY, &text))
        .unwrap();
    let stored = store
        .read(|conn| binding::meta(conn, MARKER_KEY))
        .unwrap()
        .unwrap();
    blake3::hash(stored.as_bytes()).to_hex().to_string()
}

fn persist(store: &Store, watermark: &Watermark) {
    store.write(|tx| watermark.save(tx)).unwrap();
}

fn load(store: &Store, summary: &Summary, digest: &str) -> Result<Watermark> {
    store.read(|conn| Watermark::load_held(conn, summary, digest))
}

fn saved_digest(store: &Store) -> String {
    let text = store
        .read(|conn| binding::meta(conn, MARKER_KEY))
        .unwrap()
        .unwrap();
    blake3::hash(text.as_bytes()).to_hex().to_string()
}

fn read_snapshot(store: &Store) -> Result<Snapshot> {
    let writes = store.write_transactions_for_test();
    let snapshot = store.read(|conn| {
        let tx = conn.unchecked_transaction()?;
        let changes = tx.total_changes();
        let snapshot = read::read(store, &tx);
        assert_eq!(tx.total_changes(), changes);
        snapshot
    });
    assert_eq!(store.write_transactions_for_test(), writes);
    snapshot
}

fn assert_ready(store: &Store, summary: &Summary, cutoff: i64, next_due: Option<i64>) {
    let snapshot = read_snapshot(store).unwrap();
    let Snapshot::Ready {
        binding,
        effective_cutoff,
        next_due_ms,
    } = snapshot
    else {
        panic!("expected a ready snapshot, got {snapshot:?}");
    };
    assert_eq!(&binding.summary, summary);
    assert_eq!(effective_cutoff, cutoff);
    assert_eq!(next_due_ms, next_due);
}

fn expect_crossing(store: &Store) -> read::Crossing {
    let snapshot = read_snapshot(store).unwrap();
    let Snapshot::AdvancementNeeded(crossing) = snapshot else {
        panic!("expected a crossing, got {snapshot:?}");
    };
    crossing
}

fn assert_corrupt(result: Result<Watermark>, reason: &str) {
    match result {
        Err(CoreError::Corrupt(message)) => assert_eq!(message, format!("{KEY}: {reason}")),
        other => panic!("expected a corrupt watermark, got {other:?}"),
    }
}

fn assert_held_refused(fixture: &mut Fixture, reason: &str) {
    let error = CoreError::Corrupt(format!("{KEY}: {reason}"));
    let store = fixture.store();
    assert_eq!(
        store.read(binding::load_binding).map(|_| ()),
        Err(error.clone())
    );
    assert_eq!(read_snapshot(store).map(|_| ()), Err(error.clone()));
    let writes = store.write_transactions_for_test();
    assert_eq!(prepare(store, INPUTS), Err(error.clone()));
    assert_eq!(
        prepare(
            store,
            Inputs {
                run_id: "superseding-run",
                ..INPUTS
            }
        ),
        Err(error.clone())
    );
    assert_eq!(store.write_transactions_for_test(), writes);

    drop(fixture.take_reopened());
    let serving = Store::open_serving(fixture.root().join("core.db"), Durability::throwaway());
    assert_eq!(serving.map(|_| ()), Err(error.clone()));
    fixture.reopen(INPUTS.restored_at_ms);
    assert!(
        matches!(fixture.store().restore_hold(), RestoreHold::Invalid(message) if *message == error.to_string())
    );
}

fn review(summary: &Summary, watermark: &Watermark) -> Review {
    let evidence = summary
        .held_flow_ids
        .iter()
        .map(|id| {
            (
                id.clone(),
                Evidence {
                    identity_digest: [0; 32],
                    eligible: false,
                },
            )
        })
        .collect();
    Review::new(summary, watermark.effective_cutoff(summary), &evidence).unwrap()
}

#[test]
fn captures_only_held_instances_and_keeps_their_original_ends() {
    let fixture = Fixture::new("watermark-capture");
    let store = fixture.store();
    let leftover = Watermark::new(&summary(&[], vec![]), "unbound-digest", vec![], None).unwrap();
    persist(store, &leftover);
    assert!(matches!(
        store.read(binding::load_binding).unwrap(),
        binding::Evidence::Pristine
    ));
    assert!(matches!(read_snapshot(store).unwrap(), Snapshot::NotHeld));
    store
        .write(|tx| {
            add_flow(tx, "finite", "template", None, false);
            add_flow(tx, "past", "template", None, false);
            add_flow(tx, "ongoing", "template", None, false);
            add_flow(tx, "absent", "own", None, false);
            add_flow(tx, "unlisted", "template", Some("agent-a"), false);
            tx.execute(
                "UPDATE template_instances SET expires_at=?1 WHERE flow_id='ongoing'",
                [i64::MAX],
            )?;
            tx.execute(
                "UPDATE template_instances SET expires_at=90 WHERE flow_id='past'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let summary = prepare(store, INPUTS).unwrap();
    let digest = saved_digest(store);
    let initial = load(store, &summary, &digest).unwrap();
    let expected = [
        fact("finite", 3, Some(75_000)),
        fact("ongoing", 3, None),
        fact("past", 3, Some(90)),
    ];
    assert_eq!(initial.end_facts(), expected);
    assert_eq!(initial.cutoff, None);
    assert_eq!(initial.effective_cutoff(&summary), INPUTS.restored_at_ms);
    assert_eq!(initial.next_boundary(&summary), Some(75_000));
    assert_eq!(
        initial.latest_crossing(&summary, INPUTS.restored_at_ms),
        None
    );

    let record = Watermark::new(
        &summary,
        &digest,
        expected.iter().rev().cloned().collect(),
        Some(75_000),
    )
    .unwrap();
    persist(store, &record);
    store
        .write(|tx| {
            tx.execute("UPDATE template_instances SET expires_at=90000, incarnation=4 WHERE flow_id='finite'", [])?;
            tx.execute("DELETE FROM template_instances WHERE flow_id='ongoing'", [])?;
            tx.execute(
                "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at) VALUES('absent','{}','[]',80000)",
                [],
            )?;
            Ok(())
        })
        .unwrap();

    let loaded = load(store, &summary, &digest).unwrap();
    assert_eq!(loaded.end_facts(), expected);
    assert_eq!(loaded.summary_digest(), digest);
    assert_eq!(loaded.effective_cutoff(&summary), 75_000);
    assert_eq!(loaded.next_boundary(&summary), None);
    assert_eq!(loaded.latest_crossing(&summary, 100_000), None);
    store.set_clock(Clock::manual(110));
    assert!(matches!(
        store.read(binding::load_binding).unwrap(),
        binding::Evidence::Held(_)
    ));
    let writes = store.write_transactions_for_test();
    let before = store.read(|conn| binding::meta(conn, KEY)).unwrap();
    assert_eq!(prepare(store, INPUTS).unwrap(), summary);
    assert_eq!(store.write_transactions_for_test(), writes);
    assert_eq!(store.read(|conn| binding::meta(conn, KEY)).unwrap(), before);
}

#[test]
fn carry_over_preserves_missed_occurrences_and_bound_ends_after_rollback() {
    use ReminderOutcome::{NotStarted, StartedUnknown, Upcoming};

    let mut fixture = Fixture::new("watermark-carry-crossed");
    let store = fixture.store();
    store.set_clock(Clock::manual(220));
    store
        .write(|tx| {
            for (flow, end) in [
                ("past", 90),
                ("watch", 160),
                ("dropped", 190),
                ("ongoing", i64::MAX),
            ] {
                add_flow(tx, flow, "template", None, false);
                tx.execute(
                    "UPDATE template_instances SET expires_at=?2 WHERE flow_id=?1",
                    rusqlite::params![flow, end],
                )?;
            }
            for (flow, due) in [("at-cutoff", 200), ("earlier", 120), ("waiting", 250)] {
                add_flow(tx, flow, "own", None, false);
                schedule(tx, flow, &one_shot(due), Some(due), false);
            }
            add_flow(tx, "interrupted", "own", None, false);
            run(
                tx,
                "interrupted",
                110,
                &manifest(&one_shot(110)),
                "{}",
                true,
            );
            Ok(())
        })
        .unwrap();
    let first = prepare(store, INPUTS).unwrap();
    assert_eq!(first.counts.reminders_upcoming, 3);
    let digest = saved_digest(store);
    let first_watermark = load(store, &first, &digest).unwrap();
    let crossed = Watermark::new(&first, &digest, first_watermark.end_facts, Some(200)).unwrap();
    persist(store, &crossed);
    let first_review = review(&first, &crossed);
    let first_page = first_review
        .page(&first.run_id, first_review.review_id(), 0)
        .unwrap();

    fixture.reopen(50);
    let store = fixture.store();
    store
        .write(|tx| {
            add_flow(tx, "new", "template", None, false);
            tx.execute_batch(
                "UPDATE flows SET disabled_by='operator:person' WHERE flow_id='dropped';
                 UPDATE template_instances SET incarnation=4,expires_at=400 WHERE flow_id='watch';
                 DELETE FROM template_instances WHERE flow_id='ongoing';
                 INSERT INTO template_instances(flow_id,params,grant_guards,expires_at)
                     VALUES('at-cutoff','{}','[]',195);
                 UPDATE template_instances SET expires_at=180 WHERE flow_id='new';",
            )?;
            Ok(())
        })
        .unwrap();
    let next = Inputs {
        run_id: "watermark-carry-rolled-back",
        restored_at_ms: 50,
        ..INPUTS
    };
    let second = prepare(store, next).unwrap();
    let loaded = load(store, &second, &saved_digest(store)).unwrap();
    assert_eq!(
        second
            .reminders
            .iter()
            .map(|r| (r.flow_id.as_str(), r.outcome))
            .collect::<Vec<_>>(),
        [
            ("at-cutoff", NotStarted),
            ("earlier", NotStarted),
            ("interrupted", StartedUnknown),
            ("waiting", Upcoming)
        ]
    );
    assert_eq!(loaded.cutoff, Some(160));
    assert_eq!(
        loaded.end_facts(),
        [
            fact("new", 3, Some(180)),
            fact("ongoing", 3, None),
            fact("past", 3, Some(90)),
            fact("watch", 3, Some(160)),
        ]
    );
    assert_eq!(loaded.next_boundary(&second), Some(180));
    let second_review = review(&second, &loaded);
    let second_page = second_review
        .page(&second.run_id, second_review.review_id(), 0)
        .unwrap();
    assert_eq!(second_page["reminders"], first_page["reminders"]);
}

#[test]
fn carry_over_preserves_an_end_crossed_by_the_restore_time_alone() {
    let fixture = Fixture::new("watermark-carry-floor");
    let store = fixture.store();
    store
        .write(|tx| {
            add_flow(tx, "watch", "template", None, false);
            tx.execute(
                "UPDATE template_instances SET expires_at=100 WHERE flow_id='watch'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let first = prepare(store, INPUTS).unwrap();
    assert_eq!(
        load(store, &first, &saved_digest(store)).unwrap().cutoff,
        None
    );

    for (run_id, restored_at_ms, expected_cutoff) in
        [("earlier", 50, Some(100)), ("at-end", 100, None)]
    {
        let next = prepare(
            store,
            Inputs {
                run_id,
                restored_at_ms,
                ..INPUTS
            },
        )
        .unwrap();
        let watermark = load(store, &next, &saved_digest(store)).unwrap();
        assert_eq!(watermark.end_facts(), [fact("watch", 3, Some(100))]);
        assert_eq!(watermark.cutoff, expected_cutoff);
        assert_eq!(watermark.next_boundary(&next), None);
    }
}

#[test]
fn earlier_restore_after_release_uses_fresh_watermark_and_keeps_program_floor() {
    let mut fixture = Fixture::new("watermark-released");
    let store = fixture.store();
    store
        .write(|tx| {
            add_flow(tx, "watch", "template", None, false);
            add_flow(tx, "one-shot", "own", None, false);
            schedule(tx, "one-shot", &one_shot(200), Some(200), false);
            tx.execute(
                "INSERT INTO codemode_late_acks(custodian,through_seq) VALUES ('old',91)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let first = prepare(store, INPUTS).unwrap();
    let old = load(store, &first, &saved_digest(store)).unwrap();
    let crossed = Watermark::new(
        &first,
        old.summary_digest(),
        old.end_facts().to_vec(),
        Some(75_000),
    )
    .unwrap();
    persist(store, &crossed);
    assert_eq!(review(&first, &crossed).status()["restore"]["missed"], 1);
    drop(fixture.take_reopened());

    let serving =
        Store::open_serving(fixture.root().join("core.db"), Durability::throwaway()).unwrap();
    simulate_release(&serving);
    assert!(matches!(serving.restore_hold(), RestoreHold::Held(_)));
    assert!(matches!(
        serving.read(binding::load_binding).unwrap(),
        binding::Evidence::Released(_)
    ));
    assert_eq!(
        load(&serving, &first, old.summary_digest()).unwrap().cutoff,
        Some(75_000)
    );
    assert!(matches!(
        read_snapshot(&serving).unwrap(),
        Snapshot::NotHeld
    ));
    serving.write(|tx| {
        tx.execute("DELETE FROM codemode_late_acks", [])?;
        tx.execute("UPDATE flows SET state='enabled',disabled_by=NULL,disabled_reason=NULL,disabled_at=NULL WHERE flow_id='watch'", [])?;
        tx.execute("UPDATE template_instances SET incarnation=4,expires_at=95000 WHERE flow_id='watch'", [])?;
        Ok(())
    }).unwrap();

    let next = Inputs {
        run_id: "watermark-new-run",
        restored_at_ms: 50,
        ..INPUTS
    };
    let second = prepare(&serving, next).unwrap();
    let fresh = load(&serving, &second, &saved_digest(&serving)).unwrap();
    assert_eq!(second.held_flow_ids, ["watch"]);
    assert!(second.reminders.is_empty());
    assert_eq!(second.old_rows_through.codemode_late_results, 91);
    assert_eq!(fresh.end_facts(), [fact("watch", 4, Some(95_000))]);
    assert_eq!(fresh.cutoff, None);
    assert_eq!(fresh.next_boundary(&second), Some(95_000));
}

#[test]
fn snapshot_observes_a_finite_end_at_equality_with_the_configured_clock() {
    const END: i64 = 75_000;
    let fixture = Fixture::new("watermark-read-end");
    let store = fixture.store();
    store
        .write(|tx| {
            add_flow(tx, "watch", "template", None, false);
            Ok(())
        })
        .unwrap();
    let summary = prepare(store, INPUTS).unwrap();
    assert!(summary.reminders.is_empty());
    let digest = saved_digest(store);
    let clock = Clock::manual(END - 1);
    store.set_clock(clock.clone());
    assert!(crate::store::system_now_ms() > END);
    assert_ready(store, &summary, INPUTS.restored_at_ms, Some(END));

    let expected = read::Crossing {
        boundary_ms: END,
        run_id: summary.run_id.clone(),
        summary_digest: digest.clone(),
        end_facts: vec![fact("watch", 3, Some(END))],
    };
    for now in [END, END + 1] {
        clock.set(now);
        assert_eq!(expect_crossing(store), expected);
    }
    assert_eq!(load(store, &summary, &digest).unwrap().cutoff, None);
}

#[test]
fn snapshot_has_no_next_due_for_an_ongoing_watch_or_an_end_covered_by_restore() {
    let fixture = Fixture::new("watermark-read-no-due");
    let store = fixture.store();
    store
        .write(|tx| {
            for (flow, end) in [("past", 90), ("ongoing", i64::MAX)] {
                add_flow(tx, flow, "template", None, false);
                tx.execute(
                    "UPDATE template_instances SET expires_at=?1 WHERE flow_id=?2",
                    rusqlite::params![end, flow],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let summary = prepare(store, INPUTS).unwrap();
    assert!(summary.reminders.is_empty());
    store.set_clock(Clock::manual(i64::MAX));
    assert_ready(store, &summary, INPUTS.restored_at_ms, None);
}

#[test]
fn snapshot_uses_reminder_and_bound_end_boundaries_and_retains_the_cutoff_after_rollback() {
    let fixture = Fixture::new("watermark-read-union");
    let store = fixture.store();
    store
        .write(|tx| {
            for (flow, end) in [("early", 150), ("tied", 200)] {
                add_flow(tx, flow, "template", None, false);
                tx.execute(
                    "UPDATE template_instances SET expires_at=?1 WHERE flow_id=?2",
                    rusqlite::params![end, flow],
                )?;
            }
            for (flow, due) in [("reminder-tied", 200), ("reminder-late", 300)] {
                add_flow(tx, flow, "own", None, false);
                schedule(tx, flow, &one_shot(due), Some(due), false);
            }
            Ok(())
        })
        .unwrap();
    let summary = prepare(store, INPUTS).unwrap();
    let digest = saved_digest(store);
    assert_eq!(summary.counts.reminders_upcoming, 2);
    store
        .write(|tx| {
            tx.execute(
                "UPDATE template_instances SET expires_at=125 WHERE flow_id='early'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let clock = Clock::manual(149);
    store.set_clock(clock.clone());
    assert_ready(store, &summary, INPUTS.restored_at_ms, Some(150));
    for (now, latest) in [(150, 150), (299, 200), (310, 300)] {
        clock.set(now);
        assert_eq!(expect_crossing(store).boundary_ms, latest);
    }

    let prior = load(store, &summary, &digest).unwrap();
    let committed = Watermark::new(&summary, &digest, prior.end_facts, Some(200)).unwrap();
    persist(store, &committed);
    clock.set(120);
    assert_ready(store, &summary, 200, Some(300));
}

#[test]
fn finite_end_crosses_without_a_reminder_and_the_restore_time_is_a_floor() {
    let summary = summary(&["old", "at-restore", "ongoing", "watch"], vec![]);
    let facts = vec![
        fact("old", 1, Some(80)),
        fact("at-restore", 1, Some(100)),
        fact("ongoing", 1, None),
        fact("watch", 1, Some(150)),
    ];
    let watermark = Watermark::new(&summary, "digest", facts.clone(), None).unwrap();
    assert_eq!(watermark.effective_cutoff(&summary), 100);
    assert_eq!(watermark.next_boundary(&summary), Some(150));
    assert_eq!(watermark.latest_crossing(&summary, 149), None);
    assert_eq!(watermark.latest_crossing(&summary, 150), Some(150));
    assert_eq!(watermark.latest_crossing(&summary, 151), Some(150));

    let crossed = Watermark::new(&summary, "digest", facts, Some(150)).unwrap();
    assert_eq!(crossed.next_boundary(&summary), None);
    assert_eq!(crossed.latest_crossing(&summary, i64::MAX), None);
    assert_eq!(review(&summary, &crossed).status()["restore"]["missed"], 0);
}

#[test]
fn tied_occurrences_and_ends_cross_together_and_survive_clock_rollback() {
    use ReminderOutcome::Upcoming;

    let fixture = Fixture::new("watermark-tie");
    let store = fixture.store();
    let summary = summary(
        &["reminder", "watch"],
        vec![
            reminder("one", 150, Upcoming),
            reminder("two", 150, Upcoming),
            reminder("later", 200, Upcoming),
        ],
    );
    let digest = write_summary(store, &summary);
    let facts = vec![fact("watch", 1, Some(150))];
    let initial = Watermark::new(&summary, &digest, facts.clone(), None).unwrap();
    assert_eq!(initial.next_boundary(&summary), Some(150));
    assert_eq!(initial.latest_crossing(&summary, 149), None);
    assert_eq!(initial.latest_crossing(&summary, 150), Some(150));
    assert_eq!(initial.latest_crossing(&summary, 210), Some(200));
    assert_eq!(review(&summary, &initial).status()["restore"]["missed"], 0);

    let crossed = Watermark::new(&summary, &digest, facts, Some(150)).unwrap();
    persist(store, &crossed);
    let loaded = load(store, &summary, &digest).unwrap();
    assert_eq!(loaded.effective_cutoff(&summary), 150);
    assert_eq!(loaded.latest_crossing(&summary, 110), None);
    assert_eq!(loaded.next_boundary(&summary), Some(200));
    assert_eq!(review(&summary, &loaded).status()["restore"]["missed"], 2);
}

#[test]
fn rejects_damage_and_checks_semantics_even_with_a_recomputed_checksum() {
    use ReminderOutcome::{NotStarted, StartedUnknown, Upcoming};

    let mut fixture = Fixture::new("watermark-invalid");
    fixture
        .store()
        .write(|tx| {
            add_flow(tx, "a", "template", None, false);
            add_flow(tx, "b", "template", None, false);
            add_flow(tx, "reminder", "own", None, false);
            Ok(())
        })
        .unwrap();
    let mut summary = prepare(fixture.store(), INPUTS).unwrap();
    summary.reminders = vec![
        reminder("past", 110, NotStarted),
        reminder("interrupted", 120, StartedUnknown),
        reminder("next", 150, Upcoming),
    ];
    fixture
        .store()
        .write(|tx| {
            let end_facts = capture_end_facts(tx, &summary.held_flow_ids)?;
            binding::save_prepared(tx, &summary, end_facts, None)
        })
        .unwrap();
    let digest = saved_digest(fixture.store());
    let valid = || {
        Watermark::new(
            &summary,
            &digest,
            vec![fact("a", 1, Some(130)), fact("b", 2, None)],
            Some(130),
        )
        .unwrap()
    };
    persist(fixture.store(), &valid());
    assert!(load(fixture.store(), &summary, &digest).is_ok());
    let reencoded = serde_json::to_string_pretty(&summary).unwrap();
    let wrong_digest = blake3::hash(reencoded.as_bytes()).to_hex().to_string();
    assert_corrupt(
        load(fixture.store(), &summary, &wrong_digest),
        "does not match the restore hold binding",
    );

    type Edit = fn(&mut Watermark);
    let damage: [Edit; 3] = [
        |r| r.checksum.clear(),
        |r| r.cutoff = Some(150),
        |r| r.end_facts[1].incarnation += 1,
    ];
    for edit in damage {
        let mut record = valid();
        edit(&mut record);
        persist(fixture.store(), &record);
        assert_held_refused(&mut fixture, "checksum does not match");
    }

    let wrong_binding = "does not match the restore hold binding";
    let wrong_cutoff = "cutoff does not match a review boundary";
    let wrong_ends = "invalid bound instance ends";
    let cases: [(&str, Edit); 10] = [
        ("unknown version", |r| r.version = VERSION + 1),
        (wrong_binding, |r| r.run_id = "other-run".into()),
        (wrong_binding, |r| r.summary_digest = "other-summary".into()),
        (wrong_cutoff, |r| r.cutoff = Some(125)),
        (wrong_cutoff, |r| r.cutoff = Some(110)),
        (wrong_cutoff, |r| r.cutoff = Some(120)),
        (wrong_ends, |r| r.end_facts.swap(0, 1)),
        (wrong_ends, |r| r.end_facts[1].flow_id = "a".into()),
        (wrong_ends, |r| r.end_facts[1].flow_id = "unlisted".into()),
        (wrong_ends, |r| r.end_facts[1].end_ms = Some(i64::MAX)),
    ];
    for (reason, edit) in cases {
        let mut record = valid();
        edit(&mut record);
        record.checksum = record.checksum().unwrap();
        persist(fixture.store(), &record);
        assert_held_refused(&mut fixture, reason);
    }
}

#[test]
fn missing_or_malformed_records_are_corrupt_without_leaking_stored_text() {
    const SECRET: &str = "private-stored-value";

    let mut fixture = Fixture::new("watermark-malformed");
    fixture
        .store()
        .write(|tx| {
            add_flow(tx, SECRET, "template", None, false);
            Ok(())
        })
        .unwrap();
    let summary = prepare(fixture.store(), INPUTS).unwrap();
    let digest = saved_digest(fixture.store());
    let record = load(fixture.store(), &summary, &digest).unwrap();
    fixture
        .store()
        .write(|tx| {
            tx.execute("DELETE FROM meta WHERE key=?1", [KEY])?;
            Ok(())
        })
        .unwrap();
    assert_held_refused(&mut fixture, "missing record");

    assert!(!format!("{record:?}").contains(SECRET));
    assert!(!format!("{:?}", record.end_facts()[0]).contains(SECRET));
    let original = serde_json::to_value(&record).unwrap();
    let mut wrong_type = original.clone();
    wrong_type["cutoff"] = json!(SECRET);
    let mut missing_cutoff = original.clone();
    missing_cutoff.as_object_mut().unwrap().remove("cutoff");
    let mut missing_end = original;
    missing_end["end_facts"][0]
        .as_object_mut()
        .unwrap()
        .remove("end_ms");
    for text in [wrong_type, missing_cutoff, missing_end]
        .iter()
        .map(Value::to_string)
        .chain(["{".into()])
    {
        fixture
            .store()
            .write(|tx| binding::save_meta(tx, KEY, &text))
            .unwrap();
        assert_held_refused(&mut fixture, "invalid record");
    }

    fixture
        .store()
        .write(|tx| binding::save_meta(tx, KEY, "[]"))
        .unwrap();
    assert_held_refused(&mut fixture, "expected a JSON object");

    fixture
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE meta SET value=?1 WHERE key=?2",
                rusqlite::params![SECRET.as_bytes(), KEY],
            )?;
            Ok(())
        })
        .unwrap();
    assert_held_refused(&mut fixture, "expected JSON text");
}

fn assert_advance_ready(
    outcome: Outcome,
    cutoff: i64,
    next_due: Option<i64>,
    saved: bool,
) -> Box<binding::Binding> {
    let Outcome::Ready {
        binding,
        effective_cutoff,
        next_due_ms,
        recorded,
    } = outcome
    else {
        panic!("expected a held snapshot, got {outcome:?}");
    };
    assert_eq!(effective_cutoff, cutoff);
    assert_eq!(next_due_ms, next_due);
    assert_eq!(recorded, saved);
    assert_eq!(
        binding.watermark.cutoff,
        (cutoff > binding.summary.restored_at_ms).then_some(cutoff)
    );
    binding
}

fn store_without_watermark(store: &Store) -> Vec<(String, Vec<Vec<rusqlite::types::Value>>)> {
    let mut snapshot = dump_entire_store(store);
    let (_, meta) = snapshot
        .iter_mut()
        .find(|(table, _)| table == "meta")
        .unwrap();
    meta.retain(|row| !matches!(&row[0], rusqlite::types::Value::Text(key) if key == KEY));
    snapshot
}

#[test]
fn advancement_crosses_tied_reminders_and_an_end_once_across_restart() {
    let mut fixture = Fixture::new("watermark-advance-ties");
    let store = fixture.store();
    let clock = Clock::manual(199);
    store.set_clock(clock.clone());
    store
        .write(|tx| {
            add_flow(tx, "watch", "template", None, false);
            tx.execute("UPDATE template_instances SET expires_at=200", [])?;
            for (flow, due) in [("first", 200), ("second", 200), ("later", 300)] {
                add_flow(tx, flow, "own", None, false);
                schedule(tx, flow, &one_shot(due), Some(due), false);
            }
            Ok(())
        })
        .unwrap();
    let prepared = prepare(store, INPUTS).unwrap();
    let writes = store.write_transactions_for_test();
    let evidence = prepared
        .held_flow_ids
        .iter()
        .map(|id| {
            (
                id.clone(),
                Evidence {
                    identity_digest: [0; 32],
                    eligible: id != "watch",
                },
            )
        })
        .collect();
    let initial = assert_advance_ready(advance::read_store(store).unwrap(), 100, Some(200), false);
    let project = |binding: &binding::Binding| {
        Review::new(
            &binding.summary,
            binding.watermark.effective_cutoff(&binding.summary),
            &evidence,
        )
        .unwrap()
    };
    let before = project(&initial);
    assert_eq!(before.status()["restore"]["missed"], 0);
    assert_eq!(before.would_resume().len(), 3);
    assert_eq!(store.write_transactions_for_test(), writes);

    let tables = store_without_watermark(store);
    clock.set(200);
    let crossed = assert_advance_ready(advance::read_store(store).unwrap(), 200, Some(300), true);
    assert_eq!(crossed.summary, prepared);
    assert_eq!(crossed.watermark.end_facts(), [fact("watch", 3, Some(200))]);
    let after = project(&crossed);
    assert_eq!(after.status()["restore"]["missed"], 2);
    assert_eq!(
        after
            .would_resume()
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["later"]
    );
    for now in [200, 201, 140] {
        clock.set(now);
        let binding =
            assert_advance_ready(advance::read_store(store).unwrap(), 200, Some(300), false);
        assert_eq!(project(&binding).status(), after.status());
    }
    assert_eq!(store.write_transactions_for_test(), writes + 1);
    assert_eq!(store_without_watermark(store), tables);

    fixture.reopen(110);
    let binding = assert_advance_ready(
        advance::read_store(fixture.store()).unwrap(),
        200,
        Some(300),
        false,
    );
    assert_eq!(project(&binding).status(), after.status());
}

#[test]
fn advancement_records_a_finite_end_without_adding_a_missed_reminder() {
    const END: i64 = 75_000;
    let mut fixture = Fixture::new("watermark-advance-end");
    let store = fixture.store();
    store
        .write(|tx| {
            add_flow(tx, "watch", "template", None, false);
            Ok(())
        })
        .unwrap();
    let summary = prepare(store, INPUTS).unwrap();
    assert!(summary.reminders.is_empty());
    let clock = Clock::manual(END - 1);
    store.set_clock(clock.clone());
    let writes = store.write_transactions_for_test();
    assert_advance_ready(advance::read_store(store).unwrap(), 100, Some(END), false);
    assert_eq!(store.write_transactions_for_test(), writes);

    clock.set(END);
    let bound = assert_advance_ready(advance::read_store(store).unwrap(), END, None, true);
    assert_eq!(
        review(&bound.summary, &bound.watermark).status()["restore"]["missed"],
        0
    );
    clock.set(END + 1);
    assert_advance_ready(advance::read_store(store).unwrap(), END, None, false);
    assert_eq!(store.write_transactions_for_test(), writes + 1);

    fixture.reopen(END - 1);
    let bound = assert_advance_ready(
        advance::read_store(fixture.store()).unwrap(),
        END,
        None,
        false,
    );
    assert_eq!(bound.watermark.end_facts(), [fact("watch", 3, Some(END))]);
}

#[test]
fn advancement_keeps_the_highest_observed_writer_or_committed_boundary() {
    let fixture = Fixture::new("watermark-advance-max");
    let store = fixture.store();
    store
        .write(|tx| {
            for (flow, due) in [
                ("first", 150),
                ("second", 200),
                ("third", 300),
                ("fourth", 400),
            ] {
                add_flow(tx, flow, "own", None, false);
                schedule(tx, flow, &one_shot(due), Some(due), false);
            }
            Ok(())
        })
        .unwrap();
    prepare(store, INPUTS).unwrap();
    let clock = Clock::manual(155);
    store.set_clock(clock.clone());
    let first = expect_crossing(store);
    clock.set(145);
    let advanced = store
        .write(|tx| advance::advance(tx, Some(&first)))
        .unwrap();
    assert_advance_ready(advanced, 150, Some(200), true);

    clock.set(200);
    let second = expect_crossing(store);
    clock.set(320);
    let advanced = store
        .write(|tx| {
            clock.set_unnoticed(410);
            advance::advance(tx, Some(&second))
        })
        .unwrap();
    assert_advance_ready(advanced, 300, Some(400), true);

    clock.set(120);
    let unchanged = store
        .write(|tx| {
            let changes = tx.total_changes();
            let outcome = advance::advance(tx, Some(&second))?;
            assert_eq!(tx.total_changes(), changes);
            Ok(outcome)
        })
        .unwrap();
    assert_advance_ready(unchanged, 300, Some(400), false);
}

#[test]
fn advancement_restarts_from_the_new_binding_after_prepare() {
    let fixture = Fixture::new("watermark-advance-reprepare");
    let store = fixture.store();
    store
        .write(|tx| {
            for (flow, due) in [("first", 200), ("later", 300)] {
                add_flow(tx, flow, "own", None, false);
                schedule(tx, flow, &one_shot(due), Some(due), false);
            }
            Ok(())
        })
        .unwrap();
    prepare(store, INPUTS).unwrap();
    let clock = Clock::manual(200);
    store.set_clock(clock.clone());
    let observed = expect_crossing(store);
    clock.set(100);
    let second = prepare(
        store,
        Inputs {
            run_id: "watermark-reprepared",
            restored_at_ms: 50,
            ..INPUTS
        },
    )
    .unwrap();
    let bound = store
        .write(|tx| advance::advance(tx, Some(&observed)))
        .unwrap();
    assert_eq!(
        assert_advance_ready(bound, 50, Some(200), false).summary,
        second
    );

    clock.set(310);
    let bound = store
        .write(|tx| advance::advance(tx, Some(&observed)))
        .unwrap();
    assert_eq!(assert_advance_ready(bound, 300, None, true).summary, second);
}

#[test]
fn advancement_discards_observations_with_a_different_summary_digest_or_bound_ends() {
    let fixture = Fixture::new("watermark-advance-binding");
    let store = fixture.store();
    store
        .write(|tx| {
            add_flow(tx, "watch", "template", None, false);
            Ok(())
        })
        .unwrap();
    let mut summary = prepare(store, INPUTS).unwrap();
    let clock = Clock::manual(75_000);
    store.set_clock(clock.clone());
    let observed = expect_crossing(store);
    let ends = observed.end_facts.clone();
    // Keep the run and its boundaries while changing the exact summary text.
    summary.read_at_ms += 1;
    store
        .write(|tx| binding::save_prepared(tx, &summary, ends, None))
        .unwrap();
    clock.set(120);
    let outcome = store
        .write(|tx| advance::advance(tx, Some(&observed)))
        .unwrap();
    assert_eq!(
        assert_advance_ready(outcome, 100, Some(75_000), false).summary,
        summary
    );

    clock.set(75_000);
    let observed = expect_crossing(store);
    let replaced = vec![fact("watch", 4, Some(75_000))];
    persist(
        store,
        &Watermark::new(&summary, &observed.summary_digest, replaced.clone(), None).unwrap(),
    );
    clock.set(120);
    let outcome = store
        .write(|tx| advance::advance(tx, Some(&observed)))
        .unwrap();
    assert_eq!(
        assert_advance_ready(outcome, 100, Some(75_000), false)
            .watermark
            .end_facts(),
        replaced
    );
}

#[test]
fn advancement_requires_a_store_writer_and_refuses_leftover_watermarks() {
    let mut held = Fixture::new("watermark-advance-held");
    let pristine = Fixture::new("watermark-advance-pristine");
    let store = held.store();
    store.set_clock(Clock::manual(75_000));
    store
        .write(|tx| {
            add_flow(tx, "watch", "template", None, false);
            Ok(())
        })
        .unwrap();
    let summary = prepare(store, INPUTS).unwrap();
    let observed = expect_crossing(store);
    let refused = store
        .read(|conn| advance::advance(&conn.unchecked_transaction()?, Some(&observed)))
        .unwrap_err();
    assert_eq!(
        refused,
        CoreError::Store("restore review advancement requires a store write transaction".into())
    );
    persist(
        pristine.store(),
        &load(store, &summary, &observed.summary_digest).unwrap(),
    );

    drop(held.take_reopened());
    let released =
        Store::open_serving(held.root().join("core.db"), Durability::throwaway()).unwrap();
    simulate_release(&released);
    assert!(matches!(released.restore_hold(), RestoreHold::Held(_)));
    for store in [pristine.store(), &released] {
        store.set_clock(Clock::manual(75_000));
        let writes = store.write_transactions_for_test();
        assert!(matches!(
            advance::read_store(store).unwrap(),
            Outcome::NotHeld
        ));
        assert_eq!(store.write_transactions_for_test(), writes);
        let result = store
            .write(|tx| advance::advance(tx, Some(&observed)))
            .unwrap();
        assert!(matches!(result, Outcome::NotHeld));
        assert_eq!(
            load(store, &summary, &observed.summary_digest)
                .unwrap()
                .cutoff,
            None
        );
    }
}

#[test]
fn advancement_publishes_no_snapshot_when_saving_or_committing_fails() {
    let fixture = Fixture::new("watermark-advance-write-failure");
    let store = fixture.store();
    store.set_clock(Clock::manual(75_000));
    store
        .write(|tx| {
            add_flow(tx, "watch", "template", None, false);
            Ok(())
        })
        .unwrap();
    let summary = prepare(store, INPUTS).unwrap();
    let digest = saved_digest(store);

    store
        .write(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER reject_watermark BEFORE UPDATE ON meta
                 WHEN NEW.key = 'restore.review_watermark'
                 BEGIN SELECT RAISE(ABORT, 'watermark save rejected'); END;",
            )?;
            Ok(())
        })
        .unwrap();
    let error = advance::read_store(store).unwrap_err();
    assert!(
        error.to_string().contains("watermark save rejected"),
        "{error}"
    );
    assert_eq!(load(store, &summary, &digest).unwrap().cutoff, None);

    store
        .write(|tx| {
            let foreign_keys: bool = tx.pragma_query_value(None, "foreign_keys", |r| r.get(0))?;
            assert!(foreign_keys);
            // The trigger accepts the update but leaves a constraint violation
            // that SQLite reports only on commit.
            tx.execute_batch(
                "DROP TRIGGER reject_watermark;
                 CREATE TABLE reject_commit (
                     missing_key TEXT REFERENCES meta(key) DEFERRABLE INITIALLY DEFERRED
                 );
                 CREATE TRIGGER reject_watermark AFTER UPDATE ON meta
                 WHEN NEW.key = 'restore.review_watermark'
                 BEGIN INSERT INTO reject_commit VALUES ('absent-test-key'); END;",
            )?;
            Ok(())
        })
        .unwrap();
    let before = dump_entire_store(store);
    let error = advance::read_store(store).unwrap_err();
    assert!(
        error.to_string().contains("FOREIGN KEY constraint failed"),
        "{error}"
    );
    assert_eq!(dump_entire_store(store), before);
    assert_eq!(load(store, &summary, &digest).unwrap().cutoff, None);

    let rollback = CoreError::Store("caller declined to commit".into());
    store
        .write(|tx| {
            tx.execute_batch("DROP TRIGGER reject_watermark; DROP TABLE reject_commit;")?;
            Ok(())
        })
        .unwrap();
    let result = store.write::<()>(|tx| {
        assert_advance_ready(advance::advance(tx, None)?, 75_000, None, true);
        Err(rollback.clone())
    });
    assert_eq!(result, Err(rollback));
    assert_eq!(load(store, &summary, &digest).unwrap().cutoff, None);
    assert_advance_ready(advance::read_store(store).unwrap(), 75_000, None, true);
}
