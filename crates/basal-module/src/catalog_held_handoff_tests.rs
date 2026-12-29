use super::*;
use basal_core::CoreError;
use basal_core::restore_at_rest::{FinishDecision, FinishOutcome};
use std::sync::mpsc::{self, Receiver, Sender};

fn pause() -> (Receiver<()>, Sender<()>, impl FnOnce() + Send + 'static) {
    let (entered, waiting) = mpsc::channel();
    let (resume, permit) = mpsc::channel();
    (waiting, resume, move || {
        entered.send(()).unwrap();
        permit.recv_timeout(TIMEOUT).unwrap();
    })
}

fn pause_generation_lookup(held: &Held) -> (Receiver<()>, Sender<()>) {
    let (entered, waiting) = mpsc::channel();
    let (resume, permit) = mpsc::channel();
    *lock(&held.transport.entorhinal.delayed_read) = Some((entered, permit));
    (waiting, resume)
}

fn finish(held: &Held) -> basal_core::Result<FinishOutcome> {
    held.module.finish_restore(RUN, FinishDecision::NoReview)
}

fn finish_without_wait(held: &Held) -> basal_core::Result<FinishOutcome> {
    std::thread::scope(|scope| {
        let (finished, result) = mpsc::channel();
        scope.spawn(move || finished.send(finish(held)).unwrap());
        result
            .recv_timeout(TIMEOUT)
            .expect("release waited for the reader")
    })
}

fn assert_no_target_work(held: &Held) {
    assert_eq!(count(held, "catalog.read_blob"), 0);
    assert_no_ack(held);
    assert_eq!(progress(held).committed_id, None);
}

#[test]
fn release_handoff_records_or_repeats_while_lookup_is_unanswered() {
    for repeat in [false, true] {
        let fixture = Fixture::new();
        let package = query_version(&fixture, 1);
        let held = Held::open(fixture);
        publish(&held, generation(G, false, &[package]));
        let (entered, respond) = pause_generation_lookup(&held);
        let worker = worker(&held);
        entered.recv_timeout(TIMEOUT).unwrap();

        if repeat {
            // Offline finish does not need the module handoff. Calling
            // Module::finish_restore on the recorded decision must still close
            // the Catalog reader on this handle.
            assert_eq!(
                restore_at_rest::finish(held.module.rt.store(), RUN, FinishDecision::NoReview)
                    .unwrap(),
                FinishOutcome::Recorded { receipt: None }
            );
        }
        let expected = if repeat {
            FinishOutcome::Repeat { receipt: None }
        } else {
            FinishOutcome::Recorded { receipt: None }
        };
        assert_eq!(finish_without_wait(&held).unwrap(), expected);
        let store = held.module.rt.store();
        let writes = store.write_transactions_for_test();
        respond.send(()).unwrap();
        drop(worker);
        step(&mut Refresh::default(), &held, &Wake::default()).unwrap();
        assert_eq!(store.write_transactions_for_test(), writes);
        assert_eq!(count(&held, "catalog.install_generation"), 1);
        assert_no_target_work(&held);
    }
}

#[test]
fn release_handoff_resolves_a_reply_contending_with_finish() {
    for outcome in ["recorded", "changed", "rollback"] {
        let fixture = Fixture::new();
        let package = query_version(&fixture, 1);
        let held = Held::open(fixture);
        publish(&held, generation(G, false, &[package]));
        if outcome == "rollback" {
            sql(&held, "CREATE TRIGGER reject_finish BEFORE DELETE ON meta
                WHEN OLD.key='restore.local_initialization' BEGIN SELECT RAISE(ABORT, 'finish blocked'); END");
        }
        let store = held.module.rt.store();
        let (lookup_entered, respond) = pause_generation_lookup(&held);
        let worker = worker(&held);
        lookup_entered.recv_timeout(TIMEOUT).unwrap();
        let writes = store.write_transactions_for_test();

        let (finishing, finish_permit, pause_finish) = pause();
        store.on_next_write_for_test(pause_finish);
        let (contending, arrived) = mpsc::channel();
        *lock(&held.module.held_catalog_handoff.on_contended_reply) =
            Some(Box::new(move || contending.send(()).unwrap()));
        let finished = std::thread::scope(|scope| {
            let finishing_thread = scope.spawn(|| {
                let run = if outcome == "changed" {
                    "other-run"
                } else {
                    RUN
                };
                held.module.finish_restore(run, FinishDecision::NoReview)
            });
            finishing.recv_timeout(TIMEOUT).unwrap();
            respond.send(()).unwrap();
            arrived.recv_timeout(TIMEOUT).unwrap();
            finish_permit.send(()).unwrap();
            finishing_thread.join().unwrap()
        });
        drop(worker);
        assert_eq!(count(&held, "catalog.install_generation"), 1);
        match outcome {
            "recorded" => {
                assert_eq!(finished.unwrap(), FinishOutcome::Recorded { receipt: None });
                assert_eq!(store.write_transactions_for_test(), writes + 1);
                assert_no_target_work(&held);
            }
            "changed" | "rollback" => {
                if outcome == "changed" {
                    assert_eq!(finished.unwrap(), FinishOutcome::Changed);
                } else {
                    assert!(finished.unwrap_err().to_string().contains("finish blocked"));
                    sql(&held, "DROP TRIGGER reject_finish");
                }
                let settled = progress(&held);
                assert_eq!(settled.committed_id.as_deref(), Some(G));
                assert_eq!(settled.acked, settled.committed);
                assert_eq!(count(&held, "catalog.read_blob"), 1);
                assert_eq!(count(&held, "catalog.ack_activation"), 1);
                assert_eq!(
                    finish(&held).unwrap(),
                    FinishOutcome::Recorded { receipt: None }
                );
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn release_handoff_is_busy_from_receipt_through_acknowledgement() {
    for phase in ["receipt", "evidence", "archive", "commit", "ack"] {
        let fixture = Fixture::new();
        let package = query_version(&fixture, 1);
        let held = Held::open(fixture);
        publish(&held, generation(G, false, &[package]));
        let store = held.module.rt.store();
        let (entered, resume, block) = pause();
        match phase {
            "receipt" => {
                *lock(&held.module.held_catalog_handoff.before_evidence) = Some(Box::new(block));
            }
            "evidence" => store.on_next_write_for_test(block),
            "commit" => {
                let rt = held.module.rt.clone();
                // The write after evidence is saved commits the prepared target.
                store.on_next_write_for_test(move || rt.store().on_next_write_for_test(block));
            }
            "archive" | "ack" => {
                let method = if phase == "archive" {
                    "catalog.read_blob"
                } else {
                    "catalog.ack_activation"
                };
                let mut block = Some(block);
                *lock(&held.transport.observe_request) = Some(Box::new(move |observed| {
                    if observed == method
                        && let Some(block) = block.take()
                    {
                        block();
                    }
                }));
            }
            _ => unreachable!(),
        }

        let worker = worker(&held);
        entered.recv_timeout(TIMEOUT).unwrap();
        let writes = store.write_transactions_for_test();
        assert!(
            matches!(finish_without_wait(&held), Err(CoreError::Unavailable(_))),
            "{phase}"
        );
        assert_eq!(store.write_transactions_for_test(), writes, "{phase}");
        resume.send(()).unwrap();
        drop(worker);

        let settled = progress(&held);
        assert_eq!(settled.committed_id.as_deref(), Some(G), "{phase}");
        assert_eq!(settled.acked, settled.committed, "{phase}");
        assert_eq!(
            finish(&held).unwrap(),
            FinishOutcome::Recorded { receipt: None },
            "{phase}"
        );
    }
}

#[test]
fn release_handoff_blocks_until_the_retained_denial_is_saved() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let next = query_version(&fixture, 2);
    seed(&fixture, "copied", std::slice::from_ref(&package));
    let held = Held::open(fixture);
    let mut refresh = Refresh::default();
    let wake = Wake::default();
    block_evidence_write(&held);
    let mut read = revoked(&package);
    read["ready"] = generation(G, false, std::slice::from_ref(&next))["ready"].clone();
    publish(&held, read);
    let retry = step(&mut refresh, &held, &wake).unwrap_err();
    assert!(
        matches!(retry.failure.as_ref(), Failure::Store(error) if error.to_string().contains("evidence blocked"))
    );
    let store = held.module.rt.store();
    let writes = store.write_transactions_for_test();
    assert!(matches!(finish(&held), Err(CoreError::Unavailable(_))));
    assert_eq!(store.write_transactions_for_test(), writes);
    assert!(
        !differences(&held).entries[0]
            .original
            .as_ref()
            .unwrap()
            .denied
    );

    sql(&held, "DROP TRIGGER reject_evidence");
    publish(&held, generation(H, false, &[next]));
    let before = progress(&held);
    let (looking_up, respond) = pause_generation_lookup(&held);
    std::thread::scope(|scope| {
        let refreshing = scope.spawn(|| step(&mut refresh, &held, &wake));
        looking_up.recv_timeout(TIMEOUT).unwrap();
        // The retry must persist the old denial before starting a new lookup,
        // without applying the ready target from the failed read.
        assert!(
            differences(&held).entries[0]
                .original
                .as_ref()
                .unwrap()
                .denied
        );
        assert_eq!(progress(&held), before);
        assert_eq!(
            finish_without_wait(&held).unwrap(),
            FinishOutcome::Recorded { receipt: None }
        );
        respond.send(()).unwrap();
        refreshing.join().unwrap().unwrap();
    });
    assert_eq!(count(&held, "catalog.install_generation"), 2);
    assert_eq!(progress(&held), before);
    assert_no_ack(&held);
}
