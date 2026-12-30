use super::*;
use crate::{
    agent_move::restored_use::{self, State as UseState},
    decisions::{self, Answered, CardState},
    reconcile::Resolution,
};
use basal_host::{DecisionAnswer, DecisionKind, DecisionPath};

const RESTORED_OWNER: &str = "agent_reconcile";

fn restored_owner(f: &Fixture) {
    f.store
        .write(|tx| {
            tx.execute(
                "INSERT INTO flows(flow_id,owner,created_at) VALUES(?1,?2,0)",
                params![f.live.flow_id, RESTORED_OWNER],
            )?;
            restored_use::seed_unused_for_test(tx, RESTORED_OWNER)
        })
        .unwrap();
}

fn assert_mark(f: &Fixture, state: UseState) {
    assert_eq!(
        f.store
            .read(|c| restored_use::read(c, RESTORED_OWNER))
            .unwrap(),
        Some(state)
    );
}

fn unknown(f: &Fixture) {
    f.seed(true, false);
    f.run()
        .enter()
        .unwrap()
        .finish(|r| {
            r.append(
                1,
                Body::Unknown {
                    position: 0,
                    reason: "basal_restarted".into(),
                },
            )?;
            Ok(())
        })
        .unwrap();
}
fn raised(
    f: &Fixture,
    card: &decisions::DecisionRecord,
    choice: &str,
) -> (DecisionPath, DecisionAnswer) {
    let path = DecisionPath::Consent("consent-provider".into());
    f.store
        .write(|tx| {
            tx.execute(
                "UPDATE decision_cards SET consent_path=?2 WHERE seq=?1",
                params![card.seq, path.key()],
            )?;
            decisions::mark_raised(tx, card.seq, card.revision, "decision-id")
        })
        .unwrap();
    (
        path,
        DecisionAnswer {
            grant_context: None,
            elicitation_id: "decision-id".into(),
            choice: Some(choice.into()),
            presence_verified: false,
            dedup_key: Some(card.dedup_key.clone()),
            flow_id: card.flow_id.clone(),
            version: card.version,
            decision: DecisionKind::Reconcile,
            run_id: card.run_id.clone(),
            call_key: card.call_key.clone(),
        },
    )
}

#[test]
fn leave_only_declines_the_card_and_does_not_block_a_later_resolution() {
    let f = Fixture::new();
    restored_owner(&f);
    unknown(&f);
    let cards = f.hosts.decisions_due(100).unwrap();
    assert_eq!(cards.len(), 1);
    let (path, answer) = raised(&f, &cards[0], decisions::LEAVE);
    let before = f.log.records.lock().unwrap().len();
    assert_eq!(
        f.hosts.answer_decision(&path, &answer, 101).unwrap().0,
        Answered::Now(CardState::Declined)
    );
    assert_mark(&f, UseState::Used);
    assert_eq!(f.log.records.lock().unwrap().len(), before);
    assert!(f.state().calls[&0].unknown.is_some());
    assert!(f.hosts.decisions_due(102).unwrap().is_empty());
    f.store
        .write(|tx| restored_use::seed_unused_for_test(tx, RESTORED_OWNER))
        .unwrap();
    assert_eq!(
        f.hosts
            .resolve(
                &f.live.run_id,
                0,
                Resolution::NotApplied,
                "operator",
                None,
                103
            )
            .unwrap(),
        RunState::Pending
    );
    assert_mark(&f, UseState::Used);
    let state = f.state();
    assert!(state.calls[&0].unknown.is_none());
    assert_eq!(state.calls[&0].resolutions.len(), 1);
    assert_eq!(state.calls[&0].resolutions[0].attempts, 1);
}

#[test]
fn live_resolution_syncs_exact_attempt_once_and_replays_observed_usage() {
    let f = Fixture::new();
    restored_owner(&f);
    unknown(&f);
    let cards = f.hosts.decisions_due(100).unwrap();
    let (path, answer) = raised(&f, &cards[0], decisions::APPLIED);
    assert_eq!(
        f.hosts.answer_decision(&path, &answer, 101).unwrap().0,
        Answered::Now(CardState::Applied)
    );
    assert_mark(&f, UseState::Used);
    f.store
        .write(|tx| restored_use::seed_unused_for_test(tx, RESTORED_OWNER))
        .unwrap();
    assert_eq!(
        f.hosts.answer_decision(&path, &answer, 102).unwrap().0,
        Answered::AlreadyAnswered(CardState::Applied)
    );
    assert_mark(&f, UseState::Unused);
    assert_eq!(f.state().calls[&0].resolutions.len(), 1);
    assert!(
        f.state().calls[&0]
            .arrival
            .as_ref()
            .unwrap()
            .value
            .as_str()
            .contains(crate::reconcile::RECONCILED_AS_APPLIED)
    );
    let recovered = RecoveredHosts::recover(
        f.store.clone(),
        f.log.clone(),
        f.log.clone(),
        &f.log.recovered(),
        budgets(),
        Arc::new(NoHooks),
        f.clock.clone(),
    )
    .unwrap();
    assert!(recovered.decisions_due(104).unwrap().is_empty());
    assert_mark(&f, UseState::Unused);
    let state = recovered
        .registry()
        .get(&f.live.run_id)
        .unwrap()
        .enter()
        .unwrap()
        .finish(|r| Ok(r.state().clone()))
        .unwrap();
    assert_eq!(state.calls[&0].arrival, f.state().calls[&0].arrival);

    let f = Fixture::new();
    restored_owner(&f);
    unknown(&f);
    f.hosts
        .resolve(
            &f.live.run_id,
            0,
            Resolution::ObservedResult(f.completion().outcome),
            "operator",
            None,
            100,
        )
        .unwrap();
    assert_mark(&f, UseState::Used);
    let arrival = f.state().calls[&0].arrival.clone().unwrap();
    assert_eq!(
        arrival.usage,
        Some(Usage {
            input_tokens: 4,
            output_tokens: 2
        })
    );
    assert_eq!(arrival.cost_micros, Some(1));
}

#[test]
fn an_unknown_reason_with_other_text_still_raises_its_card() {
    for (stored, shown) in [
        // A completion sink stores its detail after the reason.
        (
            "provider_lost_run: provider forgot the run",
            "provider_lost_run",
        ),
        // Earlier builds stored the error text of a failed send.
        ("store: database is locked", "basal_restarted"),
    ] {
        for closed in [false, true] {
            let f = Fixture::new();
            f.seed(true, true);
            f.run()
                .enter()
                .unwrap()
                .finish(|r| {
                    r.append(
                        1,
                        Body::Unknown {
                            position: 0,
                            reason: stored.into(),
                        },
                    )?;
                    Ok(())
                })
                .unwrap();
            if closed {
                f.close();
            }
            let cards = f.hosts.decisions_due(100).unwrap();
            assert_eq!(cards.len(), 1, "{stored}, closed: {closed}");
            let basal_host::DecisionContext::Reconcile { unknown_reason, .. } =
                cards[0].context().unwrap()
            else {
                panic!("not a reconcile card")
            };
            assert_eq!(unknown_reason.as_str(), shown);
        }
    }
}

#[test]
fn an_unreadable_card_is_logged_once() {
    let logs = crate::test_support::logs::CapturedLogs::new();
    let f = Fixture::new();
    f.store
        .write(|tx| {
            tx.execute(
                "INSERT INTO decision_cards(dedup_key,kind,flow_id,version,run_id,instance,card,state,created_at)
                 VALUES('unreadable','grant_lost','flow',1,'gone',1,'{}','open',0)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    for now in 100..103 {
        assert!(f.hosts.decisions_due(now).unwrap().is_empty());
    }
    let logs = logs.0.lock().unwrap();
    let warnings = logs
        .iter()
        .filter(|(_, fields)| fields.contains("unreadable decision card"));
    assert_eq!(warnings.count(), 1, "{logs:?}");
}

#[test]
fn decisions_due_revalidates_registry_generation_after_its_sqlite_transaction() {
    let f = Fixture::new();
    unknown(&f);
    let cards = f
        .hosts
        .decisions_due_interleave(100, || {
            f.run()
                .claim(1, |generation, a| {
                    a.records().append(generation, Body::Activated)?;
                    Ok(())
                })
                .unwrap();
        })
        .unwrap();
    assert!(
        cards.is_empty(),
        "a candidate from a previous registry generation must not be raised"
    );
    assert_eq!(f.hosts.decisions_due(101).unwrap().len(), 1);
}

#[test]
fn recovered_durable_resolution_finishes_an_open_card_without_reasking() {
    let f = Fixture::new();
    restored_owner(&f);
    unknown(&f);
    let card = f.hosts.decisions_due(100).unwrap().remove(0);
    f.run()
        .enter()
        .unwrap()
        .finish(|r| {
            r.append(
                1,
                Body::Resolution(crate::run_records::Resolution {
                    position: 0,
                    attempts: 1,
                    idempotency_key: None,
                    choice: "not_applied".into(),
                    observed_outcome: None,
                    usage: None,
                    elicitation_id: "lost-commit".into(),
                }),
            )?;
            Ok(())
        })
        .unwrap();
    let recovered = RecoveredHosts::recover(
        f.store.clone(),
        f.log.clone(),
        f.log.clone(),
        &f.log.recovered(),
        budgets(),
        Arc::new(NoHooks),
        f.clock.clone(),
    )
    .unwrap();
    assert_mark(&f, UseState::Unused);
    assert!(recovered.decisions_due(101).unwrap().is_empty());
    assert_mark(&f, UseState::Used);
    let cards = f.store.read(decisions::all).unwrap();
    assert_eq!(cards[0].seq, card.seq);
    assert_eq!(cards[0].state, CardState::Applied);
}

#[test]
fn cancel_card_commits_with_terminal_history_and_recovers_before_attach() {
    let f = Fixture::new();
    restored_owner(&f);
    unknown(&f);
    f.hosts
        .configure_decisions(Arc::new(Effects), Arc::new(Effects))
        .unwrap();
    let card = f.hosts.decisions_due(100).unwrap().remove(0);
    let (path, answer) = raised(&f, &card, decisions::CANCEL);
    assert_eq!(
        f.hosts.answer_decision(&path, &answer, 101).unwrap().0,
        Answered::Now(CardState::Applied)
    );
    assert_mark(&f, UseState::Used);
    assert_eq!(
        f.store
            .read(|c| sql::history(c, &f.live.run_id))
            .unwrap()
            .unwrap()
            .state,
        RunState::Cancelled
    );
    assert!(f.hosts.registry().get(&f.live.run_id).is_none());
    assert_eq!(
        f.store.read(decisions::all).unwrap()[0].state,
        CardState::Applied
    );

    let f = Fixture::new();
    restored_owner(&f);
    unknown(&f);
    f.hosts.decisions_due(100).unwrap();
    f.run()
        .enter()
        .unwrap()
        .finish(|r| {
            r.append(
                1,
                Body::Resolution(crate::run_records::Resolution {
                    position: 0,
                    attempts: 1,
                    idempotency_key: None,
                    choice: "cancel".into(),
                    observed_outcome: None,
                    usage: None,
                    elicitation_id: "lost-commit".into(),
                }),
            )?;
            Ok(())
        })
        .unwrap();
    let recovered = RecoveredHosts::recover(
        f.store.clone(),
        f.log.clone(),
        f.log.clone(),
        &f.log.recovered(),
        budgets(),
        Arc::new(NoHooks),
        f.clock.clone(),
    )
    .unwrap();
    assert_mark(&f, UseState::Unused);
    recovered
        .configure_decisions(Arc::new(Effects), Arc::new(Effects))
        .unwrap();
    assert_mark(&f, UseState::Used);
    assert!(recovered.registry().get(&f.live.run_id).is_none());
    assert_eq!(
        f.store.read(decisions::all).unwrap()[0].state,
        CardState::Applied
    );
    assert_eq!(
        f.store
            .read(|c| sql::history(c, &f.live.run_id))
            .unwrap()
            .unwrap()
            .state,
        RunState::Cancelled
    );
}

#[test]
fn closed_resolution_is_sqlite_only_and_settles_cost_and_exact_card() {
    let f = Fixture::new();
    // An accepted call: without a handle, closing settles a query outright
    // (closed_obligations::closing), and no card would be raised.
    f.seed(true, true);
    f.run()
        .enter()
        .unwrap()
        .finish(|r| {
            r.append(
                1,
                Body::Unknown {
                    position: 0,
                    reason: "basal_restarted".into(),
                },
            )?;
            Ok(())
        })
        .unwrap();
    f.close();
    let card = f.hosts.decisions_due(100).unwrap().remove(0);
    let before = f.log.records.lock().unwrap().len();
    assert_eq!(
        f.hosts
            .resolve(
                &f.live.run_id,
                0,
                Resolution::ObservedResult(f.completion().outcome),
                "operator",
                Some(&card),
                101
            )
            .unwrap(),
        RunState::Cancelled
    );
    assert_eq!(f.log.records.lock().unwrap().len(), before);
    assert_eq!(f.obligation().state, ObligationState::Settled);
    f.store
        .read(|c| {
            assert_eq!(
                c.query_row("SELECT charged FROM classify_costs", [], |r| r
                    .get::<_, f64>(0))?,
                0.000001
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(
        f.store.read(decisions::all).unwrap()[0].state,
        CardState::Applied
    );
    assert!(
        f.hosts
            .resolve(
                &f.live.run_id,
                0,
                Resolution::NotApplied,
                "operator",
                None,
                102
            )
            .is_err()
    );
    assert!(
        f.hosts
            .resolve(
                &f.live.run_id,
                0,
                Resolution::ObservedResult(f.completion().outcome),
                "operator",
                Some(&card),
                102
            )
            .is_err()
    );
}

#[test]
fn history_lost_is_not_recovered_and_close_keeps_saved_broca_obligations_without_fabricated_calls()
{
    let f = Fixture::new();
    f.store
        .write(|tx| {
            tx.execute("UPDATE live_runs SET history_lost=1", [])?;
            Ok(())
        })
        .unwrap();
    let recovered = RecoveredHosts::recover(
        f.store.clone(),
        f.log.clone(),
        f.log.clone(),
        &[],
        budgets(),
        Arc::new(NoHooks),
        f.clock.clone(),
    )
    .unwrap();
    assert!(recovered.registry().snapshot().is_empty());
    assert!(
        f.store
            .read(|c| Ok(c.query_row(
                "SELECT EXISTS(SELECT 1 FROM live_runs WHERE flow_id='flow')",
                [],
                |r| r.get::<_, bool>(0)
            )?))
            .unwrap()
    );
    // Production's broca_calls table still has a foreign key to the legacy
    // journal table. The test table accepts a saved snapshot without creating
    // an unrelated journal row; staged identity comes from live/history snapshots.
    f.store.write(|tx| { tx.execute("DROP TABLE broca_calls", [])?; tx.execute_batch("CREATE TABLE broca_calls(send_id TEXT PRIMARY KEY,run_id TEXT,position INTEGER,snapshot TEXT)")?;
        tx.execute("INSERT INTO broca_calls VALUES('send','run-host',7,?1)", [json!({"params":"{\"frozen\":true}","handle":"late-handle","acknowledged":false}).to_string()])?; Ok(()) }).unwrap();
    recovered
        .cancel_history_lost(&f.live.run_id, "operator", 101)
        .unwrap();
    assert!(
        f.store
            .read(|c| sql::live(c, &f.live.run_id))
            .unwrap()
            .is_none()
    );
    let history = f
        .store
        .read(|c| sql::history(c, &f.live.run_id))
        .unwrap()
        .unwrap();
    assert!(history.history_lost);
    assert!(
        history
            .error_detail
            .unwrap()
            .contains("nothing was sent again")
    );
    assert_eq!(
        f.store
            .read(
                |c| Ok(c.query_row("SELECT count(*) FROM run_calls", [], |r| r.get::<_, i64>(0))?)
            )
            .unwrap(),
        0
    );
    let obligation = f
        .store
        .read(|c| sql::obligation(c, &f.live.run_id, 7))
        .unwrap()
        .unwrap();
    assert_eq!(obligation.handle.as_deref(), Some("late-handle"));
    assert_eq!(obligation.detail["params"], "{\"frozen\":true}");
    assert!(
        recovered
            .cancel_history_lost(&f.live.run_id, "operator", 102)
            .is_err()
    );
    let completion = Completion {
        run_id: f.live.run_id.clone(),
        position: 7,
        handle: "late-handle".into(),
        outcome: HostOutcome::fulfilled(JsonText::null()),
    };
    assert_eq!(
        recovered.complete(&completion).unwrap(),
        CompletionAck::Accepted
    );
    assert_eq!(
        recovered.complete(&completion).unwrap(),
        CompletionAck::Duplicate
    );
    let mut missing = completion;
    missing.position = 99;
    assert_eq!(
        recovered.complete(&missing).unwrap(),
        CompletionAck::Quarantined
    );
}

#[test]
fn competing_effective_answers_have_one_exact_attempt_winner() {
    let f = Fixture::new();
    unknown(&f);
    let card = f.hosts.decisions_due(100).unwrap().remove(0);
    let results = std::thread::scope(|scope| {
        let a = scope.spawn(|| {
            f.hosts.resolve(
                &f.live.run_id,
                0,
                Resolution::NotApplied,
                "operator",
                Some(&card),
                101,
            )
        });
        let b = scope.spawn(|| {
            f.hosts.resolve(
                &f.live.run_id,
                0,
                Resolution::ReconciledAsApplied,
                "operator",
                Some(&card),
                101,
            )
        });
        [a.join().unwrap(), b.join().unwrap()]
    });
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(f.state().calls[&0].resolutions.len(), 1);
    assert_eq!(
        f.store.read(decisions::all).unwrap()[0].state,
        CardState::Applied
    );
}

#[test]
fn an_old_card_cannot_resolve_a_new_unknown_attempt() {
    let f = Fixture::new();
    restored_owner(&f);
    unknown(&f);
    let card = f.hosts.decisions_due(100).unwrap().remove(0);
    f.hosts
        .resolve(
            &f.live.run_id,
            0,
            Resolution::NotApplied,
            "operator",
            None,
            101,
        )
        .unwrap();
    f.store
        .write(|tx| restored_use::seed_unused_for_test(tx, RESTORED_OWNER))
        .unwrap();
    f.run()
        .enter()
        .unwrap()
        .finish(|r| {
            let mut intent = r.state().calls[&0].intent.clone().unwrap();
            intent.attempts = 2;
            r.append(1, Body::Intent(intent))?;
            r.append(
                1,
                Body::Unknown {
                    position: 0,
                    reason: "basal_restarted".into(),
                },
            )?;
            Ok(())
        })
        .unwrap();
    let before = f.log.records.lock().unwrap().len();
    assert!(
        f.hosts
            .resolve(
                &f.live.run_id,
                0,
                Resolution::ReconciledAsApplied,
                "operator",
                Some(&card),
                102
            )
            .is_err()
    );
    assert_eq!(f.log.records.lock().unwrap().len(), before);
    assert_mark(&f, UseState::Unused);
    let new_card = f.hosts.decisions_due(103).unwrap().remove(0);
    assert_eq!(new_card.instance, 2);
    assert!(f.state().calls[&0].unknown.is_some());
}

#[test]
fn decisions_due_revalidates_callbacks_and_claims_that_write_no_record() {
    for recordless_claim in [false, true] {
        let f = Fixture::new();
        unknown(&f);
        let due = f
            .hosts
            .decisions_due_interleave(100, || {
                if recordless_claim {
                    f.run().claim(1, |_, _| Ok(())).unwrap();
                } else {
                    f.run()
                        .enter()
                        .unwrap()
                        .finish(|r| {
                            r.append(
                                1,
                                Body::Unknown {
                                    position: 0,
                                    reason: "basal_restarted".into(),
                                },
                            )?;
                            Ok(())
                        })
                        .unwrap();
                }
            })
            .unwrap();
        assert!(due.is_empty());
        assert_eq!(f.hosts.decisions_due(101).unwrap().len(), 1);
    }
}

/// An accepted call left unknown, which closing keeps `unknown` because a
/// completion can still arrive under its handle.
fn accepted_unknown(f: &Fixture) {
    f.seed(true, true);
    f.run()
        .enter()
        .unwrap()
        .finish(|r| {
            r.append(
                1,
                Body::Unknown {
                    position: 0,
                    reason: "basal_restarted".into(),
                },
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn every_answer_to_a_closed_runs_card_settles_its_call() {
    let applied = crate::reconcile::reconciled_as_applied();
    for (choice, card_state, receipt) in [
        (decisions::LEAVE, CardState::Declined, Receipt::Unknown),
        (decisions::NOT_APPLIED, CardState::Applied, Receipt::Unknown),
        (decisions::CANCEL, CardState::Applied, Receipt::Unknown),
        (
            decisions::APPLIED,
            CardState::Applied,
            Receipt::Value(crate::ids::payload_hash(applied.settlement, &applied.value)),
        ),
    ] {
        let f = Fixture::new();
        restored_owner(&f);
        accepted_unknown(&f);
        f.close();
        assert_mark(&f, UseState::Unused);
        assert_eq!(f.obligation().state, ObligationState::Unknown);
        let card = f.hosts.decisions_due(100).unwrap().remove(0);
        let (path, answer) = raised(&f, &card, choice);
        assert_eq!(
            f.hosts.answer_decision(&path, &answer, 101).unwrap().0,
            Answered::Now(card_state),
            "{choice}"
        );
        assert_mark(&f, UseState::Used);
        let row = f.obligation();
        assert_eq!(
            (row.state, row.receipt),
            (ObligationState::Settled, Some(receipt)),
            "{choice}"
        );
        assert!(f.hosts.decisions_due(102).unwrap().is_empty(), "{choice}");
        f.store
            .read(|c| {
                assert_eq!(
                    c.query_row(
                        "SELECT charged FROM classify_costs WHERE kind='flow'",
                        [],
                        |r| r.get::<_, f64>(0)
                    )?,
                    0.000002,
                    "{choice}"
                );
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn an_expired_closed_card_keeps_its_call_unknown() {
    let f = Fixture::new();
    restored_owner(&f);
    accepted_unknown(&f);
    f.close();
    let card = f.hosts.decisions_due(100).unwrap().remove(0);
    let (path, mut answer) = raised(&f, &card, decisions::LEAVE);
    answer.choice = None;
    assert_eq!(
        f.hosts.answer_decision(&path, &answer, 101).unwrap().0,
        Answered::Now(CardState::Expired)
    );
    assert_eq!(f.obligation().state, ObligationState::Unknown);
    assert_mark(&f, UseState::Unused);
}

/// Older builds closed a timed-out call as `open` with nothing able to
/// settle it, and left `unknown` rows standing after the operator answered
/// their card. Startup brings both in line once, then finds nothing.
#[test]
fn startup_repair_ends_rows_older_closes_left_and_then_finds_nothing() {
    let f = Fixture::new();
    f.seed(true, false);
    let query = serde_json::to_value(&f.state().calls[&0]).unwrap();
    f.close();
    let mut write = query.clone();
    write["identity"]["class"] = json!("mutation");
    f.store
        .write(|tx| {
            let row = |position: u64, handle: Option<&str>, state, detail: &serde_json::Value| {
                let mut detail = detail.clone();
                detail["identity"]["position"] = json!(position);
                detail["intent"]["call"]["position"] = json!(position);
                sql::insert_obligation(
                    tx,
                    &sql::Obligation {
                        run_id: f.live.run_id.clone(),
                        position,
                        handle: handle.map(str::to_owned),
                        state,
                        audit_at: 20,
                        detail,
                        receipt: None,
                        settled_at: None,
                    },
                )
            };
            row(5, None, ObligationState::Open, &query)?;
            row(6, None, ObligationState::Open, &write)?;
            row(7, Some("handle"), ObligationState::Unknown, &write)?;
            row(8, Some("handle"), ObligationState::Open, &write)?;
            row(9, Some("handle"), ObligationState::Unknown, &write)?;
            tx.execute(
                "INSERT INTO decision_cards(dedup_key,kind,flow_id,version,run_id,position,call_key,instance,card,state,created_at,answered_at,choice) VALUES
                (?2,'reconcile','flow',1,?1,7,'',1,'{}','declined',90,95,'leave'),
                (?3,'reconcile','flow',1,?1,9,'',1,'{}','expired', 90,95,NULL)",
                params![
                    f.live.run_id,
                    decisions::reconcile_key(&f.live.flow_id, &f.live.run_id, 7),
                    decisions::reconcile_key(&f.live.flow_id, &f.live.run_id, 9)
                ],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(f.hosts.repair_closed_obligations().unwrap(), 3);
    let state = |position| {
        f.store
            .read(|c| Ok(sql::obligation(c, &f.live.run_id, position)?.unwrap()))
            .unwrap()
    };
    // A query settles; it has no effect to report.
    assert_eq!(
        (state(5).state, state(5).receipt),
        (ObligationState::Settled, Some(Receipt::Unknown))
    );
    // A plain write is put in front of the operator, with its reason.
    assert_eq!(state(6).state, ObligationState::Unknown);
    assert_eq!(state(6).detail["unknown"], "basal_restarted");
    // The operator left it: nothing else will ever settle it.
    assert_eq!(state(7).state, ObligationState::Settled);
    // A completion can still arrive under its handle.
    assert_eq!(state(8).state, ObligationState::Open);
    // An expired card was never answered.
    assert_eq!(state(9).state, ObligationState::Unknown);
    let cards = f.hosts.decisions_due(100).unwrap();
    assert_eq!(
        cards.iter().map(|c| c.position).collect::<Vec<_>>(),
        [Some(6)]
    );
    assert_eq!(f.hosts.repair_closed_obligations().unwrap(), 0);
}

const DAY: i64 = basal_host::core_consent::DECISION_EXPIRES_IN_MS as i64;

/// The run's call is unknown and its card, raised at 100, has expired.
fn expired(f: &Fixture) {
    unknown(f);
    let card = f.hosts.decisions_due(100).unwrap().remove(0);
    let (path, mut answer) = raised(f, &card, decisions::LEAVE);
    answer.choice = None;
    assert_eq!(
        f.hosts.answer_decision(&path, &answer, 101).unwrap().0,
        Answered::Now(CardState::Expired)
    );
    f.hosts
        .configure_decisions(Arc::new(Effects), Arc::new(Effects))
        .unwrap();
}

fn error_kind(f: &Fixture) -> Option<String> {
    f.store
        .read(|c| sql::history(c, &f.live.run_id))
        .unwrap()
        .and_then(|history| history.error_kind)
}

#[test]
fn an_answer_and_the_undecided_end_have_one_winner() {
    // Whichever comes first wins.
    let f = Fixture::new();
    expired(&f);
    f.clock.set(100 + DAY - 1);
    assert!(!f.hosts.end_undecided(&f.live.run_id, false).unwrap());
    f.clock.set(100 + DAY);
    let resolve = |f: &Fixture| {
        f.hosts.resolve(
            &f.live.run_id,
            0,
            Resolution::NotApplied,
            "operator",
            None,
            100 + DAY,
        )
    };
    assert_eq!(resolve(&f).unwrap(), RunState::Pending);
    assert!(!f.hosts.end_undecided(&f.live.run_id, false).unwrap());
    assert_eq!(f.state().calls[&0].resolutions.len(), 1);

    let f = Fixture::new();
    expired(&f);
    f.clock.set(100 + DAY);
    assert!(f.hosts.end_undecided(&f.live.run_id, false).unwrap());
    assert!(resolve(&f).is_err());
    assert_eq!(error_kind(&f).as_deref(), Some("undecided"));
    assert_eq!(f.obligation().state, ObligationState::Settled);

    for _ in 0..10 {
        let f = Fixture::new();
        expired(&f);
        f.clock.set(100 + DAY);
        let (answered, ended) = std::thread::scope(|scope| {
            let answer = scope.spawn(|| resolve(&f).is_ok());
            let end = scope.spawn(|| f.hosts.end_undecided(&f.live.run_id, false).unwrap());
            (answer.join().unwrap(), end.join().unwrap())
        });
        assert_ne!(answered, ended, "exactly one of them applies");
        assert_eq!(
            error_kind(&f).as_deref(),
            ended.then_some("undecided"),
            "answered: {answered}"
        );
    }
}

#[test]
fn a_recorded_undecided_end_waits_for_the_engine_but_an_operators_cancel_does_not() {
    for (elicitation_id, undecided) in [("decision-id", true), ("", false)] {
        let f = Fixture::new();
        restored_owner(&f);
        expired(&f);
        f.clock.set(100 + DAY);
        f.run()
            .enter()
            .unwrap()
            .finish(|r| {
                r.append(
                    1,
                    Body::Resolution(crate::run_records::Resolution {
                        position: 0,
                        attempts: 1,
                        idempotency_key: None,
                        choice: "cancel".into(),
                        observed_outcome: None,
                        usage: None,
                        elicitation_id: elicitation_id.into(),
                    }),
                )?;
                Ok(())
            })
            .unwrap();
        // An operator's cancellation in progress ends the run itself.
        assert!(undecided || !f.hosts.end_undecided(&f.live.run_id, false).unwrap());
        let recovered = RecoveredHosts::recover(
            f.store.clone(),
            f.log.clone(),
            f.log.clone(),
            &f.log.recovered(),
            budgets(),
            Arc::new(NoHooks),
            f.clock.clone(),
        )
        .unwrap();
        recovered
            .configure_decisions(Arc::new(Effects), Arc::new(Effects))
            .unwrap();
        assert_eq!(
            recovered.registry().get(&f.live.run_id).is_some(),
            undecided
        );
        if undecided {
            assert!(recovered.end_undecided(&f.live.run_id, false).unwrap());
        }
        assert_mark(
            &f,
            if undecided {
                UseState::Unused
            } else {
                UseState::Used
            },
        );
        assert_eq!(error_kind(&f).as_deref(), undecided.then_some("undecided"));
        let actions: Vec<(String, String)> = f
            .store
            .read(|c| {
                Ok(c.prepare(
                    "SELECT actor,action FROM audit WHERE action LIKE 'reconcile.%' ORDER BY seq",
                )?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?)
            })
            .unwrap();
        let expected = if undecided {
            ("basal", "reconcile.undecided")
        } else {
            ("operator", "reconcile.cancel")
        };
        assert_eq!(actions, [(expected.0.into(), expected.1.into())]);
    }
}

#[test]
fn a_new_attempt_gets_its_own_day() {
    let f = Fixture::new();
    unknown(&f);
    f.hosts.decisions_due(100).unwrap();
    // Reconciled without the card, so the open card is updated to ask about
    // the next attempt.
    f.hosts
        .resolve(
            &f.live.run_id,
            0,
            Resolution::NotApplied,
            "operator",
            None,
            101,
        )
        .unwrap();
    f.run()
        .enter()
        .unwrap()
        .finish(|r| {
            let mut intent = r.state().calls[&0].intent.clone().unwrap();
            intent.attempts = 2;
            r.append(1, Body::Intent(intent))?;
            r.append(
                1,
                Body::Unknown {
                    position: 0,
                    reason: "basal_restarted".into(),
                },
            )?;
            Ok(())
        })
        .unwrap();
    let card = f.hosts.decisions_due(100 + DAY).unwrap().remove(0);
    assert_eq!(card.instance, 2);
    let (path, answer) = raised(&f, &card, decisions::LEAVE);
    assert_eq!(
        f.hosts
            .answer_decision(&path, &answer, 101 + DAY)
            .unwrap()
            .0,
        Answered::Now(CardState::Declined)
    );
    f.hosts
        .configure_decisions(Arc::new(Effects), Arc::new(Effects))
        .unwrap();
    f.clock.set(99 + 2 * DAY);
    assert!(!f.hosts.end_undecided(&f.live.run_id, false).unwrap());
    f.clock.set(100 + 2 * DAY);
    assert!(f.hosts.end_undecided(&f.live.run_id, false).unwrap());
}

#[test]
fn a_card_accepted_after_its_run_ended_is_withdrawn() {
    let f = Fixture::new();
    unknown(&f);
    let card = f.hosts.decisions_due(100).unwrap().remove(0);
    let path = DecisionPath::Consent("consent-provider".into());
    let withdrawn = f
        .store
        .write(|tx| {
            tx.execute(
                "UPDATE decision_cards SET consent_path=?2 WHERE seq=?1",
                params![card.seq, path.key()],
            )?;
            decisions::withdraw_run_cards(tx, &f.live.run_id, 101)?;
            decisions::mark_raised(tx, card.seq, card.revision, "late-card")?;
            Ok(tx.query_row(
                "SELECT consent_path,elicitation_id FROM decision_withdrawals",
                [],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )?)
        })
        .unwrap();
    assert_eq!(withdrawn, (path.key(), "late-card".into()));
}

/// A pass that has no card to raise looks once at each live run, and reads
/// neither the runs without an unknown call nor the cards already answered.
#[test]
fn a_pass_without_a_due_card_reads_no_run_and_no_answered_card() {
    use crate::run_decisions::LOOKS;
    let steps = |runs: usize, answered: usize| {
        let f = crate::runtime_authorization_regressions::TestRuntime::new();
        f.rt.store()
            .write(|tx| {
                tx.execute(
                    "INSERT INTO flows(flow_id,created_at) VALUES('flow',0)",
                    [],
                )?;
                for n in 0..answered {
                    tx.execute(
                        "INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at,answered_at)
                         VALUES(?1,'reenable','flow',1,?2,'{}','declined',0,0)",
                        params![format!("answered-{n}"), n as i64 + 1],
                    )?;
                }
                Ok(())
            })
            .unwrap();
        for n in 0..runs {
            f.rt.fixture_run(
                &format!("run-{n}"),
                "flow",
                1,
                "return 1",
                "{}",
                crate::run_records::State::new(0),
            )
            .unwrap();
        }
        assert!(f.rt.decisions_due().unwrap().is_empty());
        LOOKS.with(|looks| looks.set(0));
        let (due, steps) =
            f.rt.store()
                .steps_for_test(|| f.rt.decisions_due().unwrap());
        assert!(due.is_empty());
        assert_eq!(
            LOOKS.with(|looks| looks.get()),
            runs,
            "one look at each run"
        );
        steps
    };
    let alone = steps(0, 0);
    assert!(steps(20, 0) <= alone + alone / 10, "runs must not be read");
    assert!(steps(0, 500) <= alone + alone / 10, "nor answered cards");
}

/// Of many live runs, only the one that a card is about is looked at a second
/// time before the card is raised.
#[test]
fn only_the_subject_of_a_due_card_is_looked_at_again() {
    use crate::run_decisions::LOOKS;
    let f = crate::runtime_authorization_regressions::TestRuntime::new();
    f.rt.store()
        .write(|tx| {
            tx.execute("INSERT INTO flows(flow_id,created_at) VALUES('flow',0)", [])?;
            Ok(())
        })
        .unwrap();
    for n in 0..10 {
        let id = format!("run-{n}");
        f.rt.fixture_run(
            &id,
            "flow",
            1,
            "return 1",
            "{}",
            crate::run_records::State::new(0),
        )
        .unwrap();
    }
    let call = crate::run_records::CallIdentity::new(
        basal_proto::HostCall {
            position: 0,
            kind: basal_proto::CallKind::Op {
                module: "mock".into(),
                op: "send".into(),
            },
            args: basal_proto::JsonText::null(),
        },
        crate::StoredClass::Mutation,
    );
    f.rt.fixture_append(
        "run-3",
        Body::Intent(crate::run_records::Intent {
            call,
            idempotency_key: Some("key".into()),
            frozen_request: basal_proto::JsonText::null(),
            attempts: 1,
            dispatch_count_window: None,
            audit_at: 0,
            reservation: None,
        }),
    )
    .unwrap();
    f.rt.fixture_append(
        "run-3",
        Body::Unknown {
            position: 0,
            reason: "connection_lost".into(),
        },
    )
    .unwrap();
    LOOKS.with(|looks| looks.set(0));
    let due = f.rt.decisions_due().unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].run_id.as_deref(), Some("run-3"));
    assert_eq!(LOOKS.with(|looks| looks.get()), 11);
}
