use rusqlite::types::Value as SqlValue;
use serde_json::json;

use super::{FinishDecision, FinishOutcome, ReleaseChoice, finish};
use crate::{
    CoreError, RestoreHold, Store,
    clock::Clock,
    restore_at_rest::{
        Inputs, binding, confirm_pending_task,
        interrupted::tests::Fixture,
        pending_tasks, prepare,
        programs_tests::{open, prepare_with_reminders, snapshot_without_lease},
        released_receipt,
        review::{self, Finding, Join, Review},
        stopped::tests::{add_flow, manifest, one_shot, schedule},
    },
};

#[path = "customs_tests.rs"]
mod customs;
#[path = "cutoff.rs"]
mod cutoff;
#[path = "home_wait.rs"]
mod home_wait;
#[path = "refusal.rs"]
mod refusal;
#[path = "release_repairs.rs"]
mod release_repairs;
#[path = "restart.rs"]
mod restart;
#[path = "rollback.rs"]
mod rollback;

const INPUTS: Inputs<'static> = Inputs {
    run_id: "finish-repeat",
    this_computer: true,
    restored_at_ms: 10_000,
    read_at_ms: 20_000,
};
const REVIEW_ID: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const WATERMARK_KEY: &str = "restore.review_watermark";
const TIMER_DUE: i64 = 50_000;

#[test]
fn replacement_does_not_import_the_source_computers_install_settings() {
    use crate::install_policy::IMPORTED_INSTALL_SETTINGS_KEY;

    let settings = r#"{"self":"ask","net_hosts":["example.com"]}"#;
    for this_computer in [true, false] {
        let f = Fixture::new("settings-origin");
        let store = f.store();
        store
            .write(|tx| binding::save_meta(tx, IMPORTED_INSTALL_SETTINGS_KEY, settings))
            .unwrap();
        let inputs = Inputs {
            this_computer,
            ..INPUTS
        };
        let saved = prepare(store, inputs).unwrap();
        assert_eq!(prepare(store, inputs).unwrap(), saved);
        let fallback = store
            .read(|conn| binding::meta(conn, IMPORTED_INSTALL_SETTINGS_KEY))
            .unwrap();
        assert_eq!(fallback.as_deref(), this_computer.then_some(settings));
    }
}

fn check_repeat(store: &Store, run: &str, decision: FinishDecision<'_>) -> FinishOutcome {
    finish_unchanged(store, run, decision).unwrap()
}

fn finish_unchanged(
    store: &Store,
    run: &str,
    decision: FinishDecision<'_>,
) -> crate::Result<FinishOutcome> {
    let before = snapshot_without_lease(store);
    let outcome = finish(store, run, decision);
    assert_eq!(snapshot_without_lease(store), before);
    outcome
}

fn keyless_manifest(flow_id: &str, schedule_spec: &str) -> String {
    json!({
        "id": flow_id,
        "version": 2,
        "purpose": "Test restore release.",
        "explanation": "Runs on a schedule without using any keys.",
        "trigger": {"schedule": serde_json::from_str::<serde_json::Value>(schedule_spec).unwrap()},
    })
    .to_string()
}

fn seeded(name: &str, active: bool) -> Fixture {
    let f = Fixture::new(name);
    f.store()
        .write(|tx| {
            let spec = one_shot(TIMER_DUE);
            add_flow(
                tx,
                "timer",
                "own",
                (!active).then_some("operator:person"),
                false,
            );
            review::own_payload(tx, "timer", "return 1;", &keyless_manifest("timer", &spec))?;
            schedule(tx, "timer", &spec, active.then_some(TIMER_DUE), !active);
            restart::seed_program(tx, "copied-program", 1)
        })
        .unwrap();
    assert_eq!(outbox(f.store()).len(), 1);
    f
}

fn held_fixture(name: &str, active: bool) -> Fixture {
    let f = seeded(name, active);
    let summary = prepare(f.store(), INPUTS).unwrap();
    assert_eq!(summary.held_flow_ids.len(), usize::from(active));
    assert_eq!(summary.restored_programs_count, 1);
    f
}

fn serving(f: &mut Fixture) -> Store {
    drop(f.take_reopened());
    let store = open(f.root()).unwrap();
    store.set_clock(Clock::manual(INPUTS.read_at_ms));
    assert_eq!(outbox(&store).len(), 1);
    store
}

fn confirm_literal_one_shot_fixture(findings: &mut [Finding], flow_id: &str) {
    // The timer fixtures bypass installation and use a literal one-shot time;
    // the stored manifest validator only accepts a template parameter there.
    // Stand in for a confirmed key to test release and rearm without a wait.
    review::confirm_fixture_key(findings, flow_id);
}

fn current_review(store: &Store) -> (Review, Vec<Finding>) {
    let snapshot = review::read_store(store).unwrap().unwrap();
    let mut findings = review::cleared(&snapshot);
    if snapshot.next_due_ms() == Some(TIMER_DUE) {
        confirm_literal_one_shot_fixture(&mut findings, "timer");
    }
    let Join::Review(review) = snapshot.join(&findings).unwrap() else {
        panic!("expected a current review");
    };
    (review, findings)
}

#[test]
fn durable_use_starts_at_first_timer_admission_after_release() {
    use crate::restore_at_rest::undo::use_mark::read_unused;
    use crate::{Config, Durability, InstallRequest, NoHooks, Runtime};
    use basal_host::{MockCatalog, mock::MockHost};
    use std::sync::Arc;

    let f = Fixture::new("durable-use-released-timer");
    let source = f.root().join("source");
    let placed = f.root().join("placed");
    for path in [&source, &placed] {
        std::fs::create_dir(path).unwrap();
    }
    let source_db = source.join("core.db");
    let placed_db = placed.join("core.db");
    let catalog = Arc::new(MockCatalog::standard());
    let author = "agent-a";
    catalog.add_agent(author);
    let clock = Clock::manual(1_000);
    let start = |store| {
        Runtime::new(
            Arc::new(store),
            Arc::new(MockHost::new()),
            catalog.clone(),
            Arc::new(NoHooks),
            None,
            Config {
                clock: clock.clone(),
                ..Config::default()
            },
        )
        .unwrap()
    };
    let donor = start(Store::open(&source_db, Durability::throwaway()).unwrap());
    let installed = donor
        .install(&InstallRequest {
            script: "return 1;".into(),
            manifest: json!({"id":"timer", "version":1, "purpose":"Test restored timer admission.",
                "explanation":"Runs once a minute without making any calls or changing stored data.",
                "trigger":{"schedule":{"interval":"1m"}}})
            .to_string(),
            author: author.into(),
            loop_override: false,
        })
        .unwrap();
    donor
        .approve("timer", 1, &installed.code_hash, "card")
        .unwrap();
    let due = donor
        .scheduler()
        .unwrap()
        .schedule("timer")
        .unwrap()
        .unwrap()
        .next_due
        .unwrap();
    drop(donor);
    std::fs::copy(source_db, &placed_db).unwrap();

    let offline = Store::open(&placed_db, Durability::throwaway()).unwrap();
    prepare(&offline, INPUTS).unwrap();
    drop(offline);
    let store = open(&placed).unwrap();
    store.set_clock(Clock::manual(INPUTS.read_at_ms));
    let (review, findings) = current_review(&store);
    assert!(review.would_resume().contains("timer"));
    assert!(matches!(
        finish(
            &store,
            INPUTS.run_id,
            FinishDecision::Reviewed {
                review_id: review.review_id(),
                choice: ReleaseChoice::SwitchBackOn,
                findings: &findings,
            },
        )
        .unwrap(),
        FinishOutcome::Recorded { .. }
    ));
    drop(store);
    clock.set(INPUTS.read_at_ms);
    let rt = start(open(&placed).unwrap());
    let scheduler = rt.scheduler().unwrap();
    let scheduled = scheduler.schedule("timer").unwrap().unwrap();
    assert_eq!(scheduled.next_due, Some(due));
    assert!(scheduler.tick().unwrap().admitted.is_empty());
    assert_eq!(
        rt.store().read(read_unused).unwrap(),
        Some((INPUTS.run_id.into(), INPUTS.restored_at_ms))
    );
    clock.set(due.as_millisecond());
    let tick = scheduler.tick().unwrap();
    let quarantine = rt
        .store()
        .read(|conn| {
            let mut rows =
                conn.prepare("SELECT detail FROM audit WHERE action='schedule.corrupt'")?;
            Ok(rows
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .unwrap();
    assert!(quarantine.is_empty(), "{quarantine:?}");
    assert!(scheduler.dropped().unwrap().is_empty());
    assert_eq!(tick.new_runs().len(), 1, "{tick:?}");
    assert_eq!(rt.store().read(read_unused).unwrap(), None);
}

#[test]
fn restore_review_receipts_match_readback_after_restart() {
    use crate::restore_at_rest::undo::use_mark::read_unused;

    let mut cases = Vec::new();
    for (choice, other) in [
        (ReleaseChoice::KeepAllOff, ReleaseChoice::SwitchBackOn),
        (ReleaseChoice::SwitchBackOn, ReleaseChoice::KeepAllOff),
    ] {
        let mut f = held_fixture("receipt-example", true);
        let store = serving(&mut f);
        let (review, findings) = current_review(&store);
        assert!(review.would_resume().contains("timer"));
        let unused = Some((INPUTS.run_id.into(), INPUTS.restored_at_ms));
        assert_eq!(store.read(read_unused).unwrap(), unused);
        let run = INPUTS.run_id;
        let review_id = review.review_id();
        let decision = |choice| FinishDecision::Reviewed {
            review_id,
            choice,
            findings: &findings,
        };
        let FinishOutcome::Recorded {
            receipt: Some(saved),
        } = finish(&store, run, decision(choice)).unwrap()
        else {
            panic!("expected a recorded choice");
        };
        assert_eq!(
            check_repeat(&store, run, decision(other)),
            FinishOutcome::Changed
        );
        drop(store);
        let reopened = open(f.root()).unwrap();
        assert_eq!(reopened.read(read_unused).unwrap(), unused);
        let readback = reopened
            .read(|conn| released_receipt(conn, run))
            .unwrap()
            .unwrap();
        assert_eq!(readback, saved);
        assert_eq!(
            check_repeat(&reopened, run, decision(choice)),
            FinishOutcome::Repeat {
                receipt: Some(saved.clone())
            }
        );
        let request = |choice| json!({"run":run,"review_id":review_id,"choice":choice});
        cases.push(json!({
            "pending":review.status(), "submit":request(choice), "receipt":saved,
            "conflicting_submit":request(other), "conflict_code":"restore_changed",
            "readback_request":{"run":run}, "readback":readback,
        }));
    }
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/restore-receipts-v1-pretag/cases.json");
    let text = serde_json::to_string_pretty(&cases).unwrap() + "\n";
    if std::env::var_os("BASAL_WRITE_VECTORS").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &text).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), text);
}

#[test]
fn finish_outcome_debug_redacts_receipts() {
    let receipt = Some(json!({"run": INPUTS.run_id, "review_id": REVIEW_ID}));
    assert_eq!(format!("{:?}", FinishOutcome::Changed), "Changed");
    assert_eq!(
        format!(
            "{:?}",
            FinishOutcome::Recorded {
                receipt: receipt.clone()
            }
        ),
        "Recorded { .. }",
    );
    assert_eq!(
        format!("{:?}", FinishOutcome::Repeat { receipt }),
        "Repeat { .. }"
    );
}

#[test]
fn reviewed_repeat_after_reopen_ignores_findings_and_leaves_cleared_task_unchanged() {
    let mut f = Fixture::new("finish-reviewed-repeat");
    prepare_with_reminders(f.store(), INPUTS, 8_000, false);
    let watermark = f
        .store()
        .read(|conn| binding::meta(conn, WATERMARK_KEY))
        .unwrap()
        .unwrap();
    drop(f.take_reopened());
    let serving = open(f.root()).unwrap();
    serving.set_clock(Clock::manual(INPUTS.restored_at_ms));
    let choice = ReleaseChoice::SwitchBackOn;
    let (review, findings) = current_review(&serving);
    let review_id = review.review_id();
    let receipt = serving
        .read(|conn| released_receipt(conn, INPUTS.run_id))
        .unwrap();
    assert_eq!(receipt, None);
    assert_eq!(
        finish(
            &serving,
            INPUTS.run_id,
            FinishDecision::Reviewed {
                review_id,
                choice,
                findings: &findings
            },
        )
        .unwrap(),
        FinishOutcome::Recorded {
            receipt: Some(json!({
                "restore": null, "released": true, "run": INPUTS.run_id,
                "review_id": review_id, "choice": "switch_back_on",
            }))
        },
    );
    assert!(matches!(serving.restore_hold(), RestoreHold::Held(_)));
    let tasks = serving.read(pending_tasks).unwrap();
    assert_eq!(tasks.len(), 2);
    assert_eq!(tasks[1].code(), "restore_reminders_due");
    assert!(
        serving
            .write(|tx| confirm_pending_task(tx, &tasks[1]))
            .unwrap()
    );
    drop(serving);

    let reopened = open(f.root()).unwrap();
    assert_eq!(
        reopened
            .read(|conn| binding::meta(conn, WATERMARK_KEY))
            .unwrap(),
        Some(watermark),
    );
    let receipt = reopened
        .read(|conn| released_receipt(conn, INPUTS.run_id))
        .unwrap();
    assert!(receipt.is_some());

    let reviewed = |review_id, choice| FinishDecision::Reviewed {
        review_id,
        choice,
        findings: &[],
    };
    assert_eq!(
        check_repeat(&reopened, INPUTS.run_id, reviewed(review_id, choice)),
        FinishOutcome::Repeat { receipt },
    );
    for (run, decision) in [
        ("different-run", reviewed(review_id, choice)),
        (INPUTS.run_id, reviewed(REVIEW_ID, choice)),
        (
            INPUTS.run_id,
            reviewed(review_id, ReleaseChoice::KeepAllOff),
        ),
        (INPUTS.run_id, FinishDecision::NoReview),
    ] {
        assert_eq!(
            check_repeat(&reopened, run, decision),
            FinishOutcome::Changed,
        );
    }
    let remaining = reopened.read(pending_tasks).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].code(), "restore_automations_paused");
}

#[test]
fn no_review_repeat_after_reopen_has_no_receipt() {
    for this_computer in [true, false] {
        check_no_review_after_reopen(Inputs {
            this_computer,
            ..INPUTS
        });
    }
}

#[test]
fn finish_discards_all_copied_residence_epochs() {
    use crate::residence_epoch;

    let mut f = seeded("finish-residence-epochs", false);
    let agents = ["agent_0000000000000040", "agent_0000000000000041"];
    f.store()
        .write(|tx| {
            residence_epoch::record(tx, agents[0], 31)?;
            residence_epoch::mark_move_returned(tx, agents[0])?;
            residence_epoch::record(tx, agents[1], 48)?;
            binding::save_meta(tx, "residence.epoch-other", "keep")
        })
        .unwrap();
    assert!(prepare(f.store(), INPUTS).unwrap().held_flow_ids.is_empty());
    let serving = serving(&mut f);
    serving
        .read(|conn| {
            for id in agents {
                assert!(residence_epoch::read(conn, id)?.is_some());
            }
            Ok(())
        })
        .unwrap();

    assert_eq!(
        finish(&serving, INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    drop(serving);
    let reopened = open(f.root()).unwrap();
    reopened
        .read(|conn| {
            for id in agents {
                assert_eq!(residence_epoch::read(conn, id)?, None);
            }
            assert_eq!(
                binding::meta(conn, "residence.epoch-other")?.as_deref(),
                Some("keep")
            );
            Ok(())
        })
        .unwrap();
}

fn check_no_review_after_reopen(inputs: Inputs<'_>) {
    let mut f = Fixture::new("finish-no-review-repeat");
    f.store()
        .write(|tx| {
            add_flow(tx, "paused-timer", "own", Some("operator:person"), false);
            schedule(tx, "paused-timer", &one_shot(50_000), None, true);
            restart::seed_program(tx, "copied-program", 1)
        })
        .unwrap();
    assert!(prepare(f.store(), inputs).unwrap().held_flow_ids.is_empty());
    drop(f.take_reopened());
    let serving = open(f.root()).unwrap();
    serving.set_clock(Clock::manual(inputs.read_at_ms));
    assert!(matches!(serving.restore_hold(), RestoreHold::Held(_)));
    assert_eq!(outbox(&serving).len(), 1);
    assert_eq!(
        review::read_store(&serving).unwrap().unwrap().held_count(),
        0
    );
    assert_eq!(
        finish(&serving, inputs.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None },
    );
    assert!(matches!(serving.restore_hold(), RestoreHold::Held(_)));
    assert!(matches!(
        serving.read(binding::load_binding).unwrap(),
        binding::Evidence::Released(_)
    ));
    assert_eq!(
        check_repeat(&serving, inputs.run_id, FinishDecision::NoReview),
        FinishOutcome::Repeat { receipt: None },
    );
    assert!(matches!(serving.restore_hold(), RestoreHold::Held(_)));
    drop(serving);

    let reopened = open(f.root()).unwrap();
    assert!(matches!(reopened.restore_hold(), RestoreHold::Absent));
    assert!(outbox(&reopened).is_empty());
    reopened.read(|conn| {
        assert_eq!(released_receipt(conn, inputs.run_id)?, None);
        assert!(restart::enabled(conn)?.is_empty());
        assert_eq!(conn.query_row(
            "SELECT disabled_by FROM flows WHERE flow_id='paused-timer' AND state='disabled' AND removed=0",
            [], |row| row.get::<_, String>(0),
        )?, "operator:person");
        Ok(())
    }).unwrap();
    assert_eq!(
        check_repeat(&reopened, inputs.run_id, FinishDecision::NoReview),
        FinishOutcome::Repeat { receipt: None },
    );
    assert_eq!(
        check_repeat(&reopened, "different-run", FinishDecision::NoReview),
        FinishOutcome::Changed,
    );
    assert_eq!(
        check_repeat(
            &reopened,
            inputs.run_id,
            FinishDecision::Reviewed {
                review_id: REVIEW_ID,
                choice: ReleaseChoice::KeepAllOff,
                findings: &[],
            },
        ),
        FinishOutcome::Changed,
    );
    assert!(reopened.read(pending_tasks).unwrap().is_empty());
}

fn outbox(store: &Store) -> Vec<Vec<SqlValue>> {
    snapshot_without_lease(store)
        .into_iter()
        .find(|(table, _)| table == "outbox")
        .unwrap()
        .1
}

#[test]
fn copied_revoke_must_name_a_retired_installation_before_placement() {
    for (body, reason) in [
        ("{}", "invalid copied key revocation"),
        (
            r#"{"request":{"flow_install_id":"live-id"},"version":1}"#,
            "the backup still uses",
        ),
    ] {
        let f = Fixture::new("copied-revoke-refusal");
        f.store()
            .write(|tx| {
                add_flow(tx, "timer", "own", None, false);
                review::own_payload(tx, "timer", "return 1;", &manifest(&one_shot(50_000)))?;
                tx.execute(
                    "UPDATE installs SET install_id='live-id' WHERE flow_id='timer'",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO outbox(at,kind,flow_id,body,retry_at) VALUES
                (1,'secret.revoke_flow_grants','timer',?1,90000)",
                    [body],
                )?;
                Ok(())
            })
            .unwrap();
        let before = snapshot_without_lease(f.store());
        let error = prepare(f.store(), INPUTS).unwrap_err();
        assert!(
            matches!(error, CoreError::Corrupt(ref text) if text.contains(reason)),
            "{error}"
        );
        assert_eq!(snapshot_without_lease(f.store()), before);
    }
}

#[test]
fn copied_revoke_at_the_floor_blocks_every_choice_even_in_backoff() {
    for choice in [
        None,
        Some(ReleaseChoice::KeepAllOff),
        Some(ReleaseChoice::SwitchBackOn),
    ] {
        let mut f = Fixture::new("finish-copied-revoke");
        f.store()
            .write(|tx| {
                if choice.is_some() {
                    let spec = one_shot(50_000);
                    add_flow(tx, "timer", "own", None, false);
                    review::own_payload(tx, "timer", "return 1;", &keyless_manifest("timer", &spec))?;
                    schedule(tx, "timer", &spec, Some(50_000), false);
                }
                restart::seed_program(tx, "copied-program", 1)?;
                tx.execute_batch(
                    "INSERT INTO outbox(seq,at,kind,flow_id,body,retry_at,delivered_at,bus_published_at) VALUES
                       (2,1,'secret.revoke_flow_grants','timer','{}',1,2,NULL),
                       (3,1,'secret.revoke_flow_grants','timer','{}',1,NULL,2);
                     INSERT INTO outbox(seq,at,kind,flow_id,body,retry_at) VALUES
                       (4,1,'secret.revoke_flow_grants','timer','{\"version\":1,\"request\":{\"flow_install_id\":\"former-install\"}}',90000);",
                )?;
                Ok(())
            })
            .unwrap();
        let summary = prepare(f.store(), INPUTS).unwrap();
        assert_eq!(summary.old_rows_through.outbox, 4);
        drop(f.take_reopened());
        let store = open(f.root()).unwrap();
        store.set_clock(Clock::manual(20_000));
        assert_eq!(outbox(&store).len(), 4);
        // Even a backed-off revoke is quarantined. Simulate losing the mark
        // to prove release independently refuses a still-sendable copied row.
        store
            .write(|tx| {
                assert_eq!(
                    tx.execute(
                        "UPDATE outbox SET failed_at=NULL,failure_code=NULL WHERE seq=4
                 AND failed_at=?1 AND failure_code='restore_source_only' AND delivered_at IS NULL",
                        [INPUTS.restored_at_ms],
                    )?,
                    1
                );
                Ok(())
            })
            .unwrap();
        let reviewed = choice.map(|choice| {
            let (review, findings) = current_review(&store);
            assert_eq!(
                review
                    .would_resume()
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
                ["timer"],
            );
            (review, findings, choice)
        });
        let decision = || match &reviewed {
            Some((review, findings, choice)) => FinishDecision::Reviewed {
                review_id: review.review_id(),
                choice: *choice,
                findings,
            },
            None => FinishDecision::NoReview,
        };
        let before = snapshot_without_lease(&store);
        assert!(matches!(
            finish(&store, INPUTS.run_id, decision()),
            Err(CoreError::Corrupt(_)),
        ));
        assert_eq!(snapshot_without_lease(&store), before);

        store
            .write(|tx| {
                tx.execute_batch(
                    "UPDATE outbox SET failed_at=1,failure_code='test_failed' WHERE seq=4;
                 INSERT INTO outbox(seq,at,kind,flow_id,body,retry_at) VALUES
                     (5,1,'secret.revoke_flow_grants','timer','{}',1);",
                )?;
                Ok(())
            })
            .unwrap();
        let before = outbox(&store);
        assert_eq!(before.len(), 5);
        // Release retires only the first outbox row, leaving all revokes unchanged.
        let revokes = &before[1..];
        let result = finish(&store, INPUTS.run_id, decision()).unwrap();
        assert!(
            matches!(result, FinishOutcome::Recorded { receipt } if receipt.is_some() == choice.is_some())
        );
        assert_eq!(outbox(&store), revokes);
        drop(store);
        let reopened = open(f.root()).unwrap();
        assert_eq!(outbox(&reopened), revokes);
        let enabled_timers: i64 = reopened
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT count(*) FROM flows JOIN schedules USING (flow_id)
                     WHERE flow_id='timer' AND flows.state='enabled' AND schedules.state='active'
                       AND next_due_ms=50000",
                    [],
                    |row| row.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(
            enabled_timers,
            i64::from(choice == Some(ReleaseChoice::SwitchBackOn))
        );
    }
}
