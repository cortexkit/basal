use super::*;

const LOCAL: &str = "f-alpha";
const INCOMING: &str = "f-incoming";
const USE_REASON: &str =
    "This Fonso's automations were used on the destination computer after the backup was restored.";

fn no_waiting() -> Arc<dyn Transport> {
    Arc::new(crate::unconfigured::NoWaitingTransport)
}

fn confirm_before_edit(receiver: &Computer) {
    use basal_core::restore_at_rest::HomeWaitRefresh;
    use std::time::{Duration, Instant};

    struct Here;
    impl Transport for Here {
        fn catalog(&self) -> Result<Value, WireError> {
            panic!("unexpected Catalog lookup")
        }

        fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
            panic!("unexpected unbounded call")
        }

        fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
            panic!("unexpected tool call")
        }

        fn management_with_timeout(
            &self,
            module: &str,
            op: &str,
            params: Value,
            _: Duration,
        ) -> Result<Value, WireError> {
            assert_eq!((module, op), ("entorhinal", "agent.where_many"));
            assert_eq!(params, json!({"agentIds":[AGENT]}));
            Ok(json!({"agents":[{
                "agent_id":AGENT,"known":true,"stale":false,"status":"held_here","epoch":1
            }]}))
        }
    }

    let deadline = Instant::now() + Duration::from_secs(60);
    let rt = &receiver.module.rt;
    assert_eq!(
        rt.refresh_restored_homes(&Here, deadline, None).unwrap(),
        HomeWaitRefresh::Page {
            cleared: 1,
            next_position: None,
            remaining: false,
        }
    );
    assert_eq!(mark(receiver), ["unused"]);
}

fn restore_and_keep_off(dir: &Path, this_computer: bool) {
    use basal_core::restore_at_rest::{FinishDecision, FinishOutcome, ReleaseChoice, review};
    use basal_core::{RestoreHold, Store, restore_at_rest};

    let path = dir.join("store.db");
    // The staged backup includes the SQLite store, not the serving run log.
    std::fs::remove_dir_all(dir.join("run-log")).unwrap();
    let staged = Store::open(&path, Durability::throwaway()).unwrap();
    restore_at_rest::prepare(
        &staged,
        restore_at_rest::Inputs {
            run_id: "arrival-at-a-restored-store",
            this_computer,
            restored_at_ms: 999_998,
            read_at_ms: 999_999,
        },
    )
    .unwrap();
    drop(staged);

    let held = Store::open_serving(&path, Durability::throwaway()).unwrap();
    assert!(matches!(held.restore_hold(), RestoreHold::Held(_)));
    assert_eq!(
        held.read(|conn| restored_use::read(conn, AGENT)).unwrap(),
        Some(restored_use::State::Unused)
    );
    let snapshot = review::read_store(&held).unwrap().unwrap();
    assert!(snapshot.held_count() > 0);
    // Keep all off does not depend on a successful permission or residence check.
    let findings = snapshot.gather(no_waiting().as_ref(), std::time::Instant::now(), |_| {
        review::Checks {
            facts_digest: [0; 32],
            permission: review::Permission::Unavailable,
            key_confirmed: false,
            replacement: review::Replacement::Unavailable,
        }
    });
    let review::Join::Review(page) = snapshot.join(&findings).unwrap() else {
        panic!("expected a current review");
    };
    let decision = FinishDecision::Reviewed {
        review_id: page.review_id(),
        choice: ReleaseChoice::KeepAllOff,
        findings: &findings,
    };
    assert!(matches!(
        restore_at_rest::finish(&held, snapshot.run_id(), decision).unwrap(),
        FinishOutcome::Recorded { receipt: Some(receipt) } if receipt["choice"] == "keep_all_off"
    ));
    assert!(matches!(held.restore_hold(), RestoreHold::Held(_)));
}

const INSTALL_CARD: &str = "INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at)
    SELECT 'pending-card','f-alpha',1,code_hash,author,'{}','pending',1 FROM installs WHERE flow_id='f-alpha'";
const DECISION: &str =
    "INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at)
    VALUES ('open-decision','reenable','f-alpha',1,0,'{}','open',1)";
const OBLIGATION: &str = "INSERT INTO obligations(run_id,position,state,audit_at,detail)
    VALUES ('run-a-1',0,'unknown',100,'{}')";
const LIVE_RUN: &str = "INSERT INTO live_runs(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,attempt,admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,deadline_ms,self_input,params_input,grant_guards,end_instance)
    SELECT 'live-run','f-alpha',1,snapshot_id,'t2','schedule','{}',1,20,2,0,0,0,600000,'null','null','null',0 FROM run_snapshots WHERE flow_id='f-alpha'";
const SNAPSHOT: &str = "INSERT INTO run_snapshots(flow_id,flow_version,code_hash,script,manifest)
    SELECT flow_id,version,code_hash,script,manifest FROM installs WHERE flow_id='f-alpha'";

fn restored(door: &Arc<FakeDoor>, transport: Arc<dyn Transport>, historical: bool) -> Computer {
    let computer = Computer::with_transport("restored-arrival", door, transport);
    if historical {
        computer.seed();
        computer.exec(INSTALL_CARD);
        computer.exec(DECISION);
        computer.exec(OBLIGATION);
    } else {
        computer.flow(LOCAL);
        computer.exec(SNAPSHOT);
    }
    let computer = computer.restart_with(door, true, None, |dir| {
        restore_and_keep_off(dir, historical);
    });
    assert!(matches!(
        computer.module.rt.store().restore_hold(),
        basal_core::RestoreHold::Absent
    ));
    assert_eq!(mark(&computer), ["unused"]);
    assert_eq!(
        computer.sql("SELECT disabled_by FROM flows WHERE flow_id='f-alpha'"),
        ["operator:restore"]
    );
    if historical {
        assert_eq!(computer.sql("SELECT state FROM install_cards"), ["refused"]);
        assert_eq!(computer.sql("SELECT state FROM decision_cards"), ["stale"]);
        assert!(computer.sql("SELECT run_id FROM obligations").is_empty());
        let settled = computer
            .module
            .rt
            .store()
            .read(|conn| basal_core::run_store_sql::obligation(conn, "run-a-1", 0))
            .unwrap()
            .unwrap();
        assert_eq!(
            settled.receipt,
            Some(basal_core::run_store_sql::Receipt::Unknown)
        );
    }
    computer
}

fn mark(computer: &Computer) -> Vec<String> {
    computer.sql(&format!(
        "SELECT value FROM meta WHERE key='restore.agent.use:{AGENT}'"
    ))
}

fn invalid_mark(computer: &Computer) {
    computer.exec(&format!(
        "UPDATE meta SET value='Used' WHERE key='restore.agent.use:{AGENT}'"
    ));
}

fn mark_used(computer: &Computer) {
    computer
        .module
        .rt
        .store()
        .write(|tx| restored_use::mark_used_in_tx(tx, AGENT))
        .unwrap();
}

fn source_item(
    door: &Arc<FakeDoor>,
    has_item: bool,
    sealed_under: &str,
    receive_under: &str,
) -> Value {
    let source = Computer::new("restored-arrival-source", door);
    if has_item {
        source.flow(INCOMING);
    }
    let prepared = source
        .sample("source", Op::Prepare.method(), sealed_under)
        .unwrap();
    source
        .sample("source", Op::Export.method(), sealed_under)
        .unwrap();
    seal(door, receive_under, &prepared);
    assert_eq!(
        prepared["items"].as_array().unwrap().len(),
        usize::from(has_item)
    );
    prepared["items"][0].clone()
}

fn flows(computer: &Computer) -> Vec<String> {
    computer.sql("SELECT flow_id FROM flows WHERE removed=0 ORDER BY flow_id")
}

fn checkpoint(computer: &Computer) -> (String, Vec<Vec<String>>) {
    let rt = &computer.module.rt;
    (
        rt.store().read(|c| agent_move::fingerprint(c, AGENT)).unwrap(),
        vec![
            computer.sql("SELECT cut_id||':'||step||':'||updated_at||':'||COALESCE(fingerprint,'-') FROM agent_move_cuts ORDER BY cut_id"),
            computer.sql("SELECT cut_id||':'||op||':'||request||':'||reply FROM agent_move_replies ORDER BY cut_id,op"),
            computer.sql("SELECT kind||':'||cut_id FROM agent_move_holds"),
            mark(computer),
        ],
    )
}

fn assert_busy(error: ErrorBody, expected: &str) {
    assert_eq!(error.code, RefusalCode::Busy, "{error:?}");
    assert_eq!(error.detail.unwrap()["refs"][0]["reason_code"], expected);
}

fn assert_used(error: ErrorBody) {
    assert_eq!(error.code, RefusalCode::LocalAdvanced);
    assert_eq!(
        error.message,
        format!(
            "this computer's flows for agent {AGENT} have data the cut doesn't hold: {USE_REASON}"
        )
    );
}

fn assert_store_error(error: ErrorBody) {
    assert_eq!(error.code, RefusalCode::Unavailable);
    assert!(error.message.starts_with("basal's store:"), "{error:?}");
    assert!(
        error.message.contains("invalid restore agent use record"),
        "{error:?}"
    );
}

fn step(computer: &Computer, op: Op) -> Result<Value, ErrorBody> {
    computer.sample("receiver", op.method(), BACK)
}

#[test]
fn restored_direct_arrival_replaces_the_whole_set_and_replays_after_restart() {
    for has_item in [false, true] {
        let door = FakeDoor::new();
        source_item(&door, has_item, BACK, BACK);
        let receiver = restored(&door, no_waiting(), true);
        assert_eq!(
            step(&receiver, Op::Diverged).unwrap(),
            json!({"refs":[{"state":"at_cut"}]})
        );
        let imported = step(&receiver, Op::Import).unwrap();
        assert_eq!(
            imported["items"].as_array().unwrap().len(),
            usize::from(has_item)
        );
        assert_eq!(mark(&receiver), ["unused"]);
        assert_eq!(step(&receiver, Op::Activate).unwrap(), json!({}));
        let receiver = receiver.restart(&door);
        assert_eq!(
            flows(&receiver),
            if has_item { vec![INCOMING] } else { vec![] }
        );
        assert!(mark(&receiver).is_empty());
        assert!(receiver.sql("SELECT run_id FROM live_runs").is_empty());
        assert_eq!(
            receiver.sql("SELECT flow_id FROM agent_move_pending"),
            if has_item { vec![INCOMING] } else { vec![] }
        );
        let before = checkpoint(&receiver);
        assert_eq!(step(&receiver, Op::Import).unwrap(), imported);
        assert_eq!(step(&receiver, Op::Activate).unwrap(), json!({}));
        assert_eq!(checkpoint(&receiver), before);

        let unmarked = Computer::new("ordinary-unused", &door);
        unmarked.flow(LOCAL);
        step(&unmarked, Op::Import).unwrap();
        step(&unmarked, Op::Activate).unwrap();
        assert!(flows(&unmarked).contains(&LOCAL.into()));
        assert!(mark(&unmarked).is_empty());
    }
}

fn busy_row(receiver: &Computer, expected: &str) {
    receiver.exec(match expected {
        "run_active" => LIVE_RUN,
        "reconcile_open" => "UPDATE decision_cards SET state='open',answered_at=NULL",
        "obligation" => {
            "INSERT INTO obligations(run_id,position,state,audit_at,detail)
             VALUES ('run-a-1',1,'unknown',100,'{}')"
        }
        "approval_open" => {
            "UPDATE install_cards SET state='pending',decided_by=NULL,decided_at=NULL"
        }
        _ => unreachable!(),
    });
}

fn busy_reason(row: &str) -> &str {
    if row == "obligation" {
        "reconcile_open"
    } else {
        row
    }
}

#[test]
fn a_later_replacement_does_not_hide_work_since_restore() {
    let door = FakeDoor::new();
    source_item(&door, true, BACK, BACK);
    let receiver = restored(&door, no_waiting(), true);
    confirm_before_edit(&receiver);
    receiver.install_draft("f-after-restore");
    assert_eq!(mark(&receiver), ["used"]);
    let receiver = receiver.reopen(&door, &replacement_tests::decision());
    assert!(flows(&receiver).iter().any(|flow| flow == LOCAL));
    assert_eq!(
        receiver.sql("SELECT flow_id FROM flows WHERE removed=0 AND NOT EXISTS (SELECT 1 FROM meta WHERE key='replacement_stop:' || flow_id)"),
        Vec::<String>::new()
    );
    assert_eq!(
        step(&receiver, Op::Diverged).unwrap(),
        json!({"refs":[{"state":"advanced","reason":USE_REASON}]})
    );
    let before = checkpoint(&receiver);
    assert_used(step(&receiver, Op::Import).unwrap_err());
    assert_eq!(checkpoint(&receiver), before);
}

#[test]
fn restored_direct_arrival_rechecks_busy_and_prefers_later_use() {
    for has_item in [false, true] {
        for expected in [
            "run_active",
            "reconcile_open",
            "obligation",
            "approval_open",
        ] {
            let door = FakeDoor::new();
            source_item(&door, has_item, BACK, BACK);
            let receiver = restored(&door, no_waiting(), true);
            assert_eq!(
                step(&receiver, Op::Diverged).unwrap(),
                json!({"refs":[{"state":"at_cut"}]})
            );
            busy_row(&receiver, expected);
            let before = checkpoint(&receiver);
            assert_busy(
                step(&receiver, Op::Import).unwrap_err(),
                busy_reason(expected),
            );
            assert_eq!(checkpoint(&receiver), before);
            confirm_before_edit(&receiver);
            receiver.install_draft("f-after-diverged");
            assert_eq!(
                step(&receiver, Op::Diverged).unwrap(),
                json!({"refs":[{"state":"advanced","reason":USE_REASON}]})
            );
            let before = checkpoint(&receiver);
            assert_used(step(&receiver, Op::Import).unwrap_err());
            assert_eq!(checkpoint(&receiver), before);

            let receiver = restored(&door, no_waiting(), true);
            step(&receiver, Op::Import).unwrap();
            busy_row(&receiver, expected);
            let before = checkpoint(&receiver);
            assert_busy(
                step(&receiver, Op::Activate).unwrap_err(),
                busy_reason(expected),
            );
            assert_eq!(checkpoint(&receiver), before);
            confirm_before_edit(&receiver);
            receiver.install_draft("f-after-import");
            let before = checkpoint(&receiver);
            assert_used(step(&receiver, Op::Activate).unwrap_err());
            assert_eq!(checkpoint(&receiver), before);
        }
    }
}

#[test]
fn restored_accepting_import_rechecks_the_receiver_in_its_write() {
    for has_item in [false, true] {
        for expected in [
            "run_active",
            "reconcile_open",
            "obligation",
            "approval_open",
            "freeze",
        ] {
            let door = FakeDoor::new();
            let item = source_item(&door, has_item, BACK, BACK);
            let receiver = restored(&door, no_waiting(), true);
            let rt = &receiver.module.rt;
            let data = &receiver.module.agent_data;
            let kind = ArrivalKind::DirectMove;
            let (_, params) = sample("receiver", Op::Import.method(), BACK);
            let cut = Cut {
                cut_id: BACK.into(),
                agent: Some(AGENT.into()),
                side: "receiver".into(),
                step: "imported".into(),
                refs: params["refs"].clone(),
                session_ref: item["sessionRef"].as_str().map(str::to_owned),
                end_offset: item["endOffset"].as_u64(),
                digest: item["digest"].as_str().map(str::to_owned),
                fingerprint: None,
                dropped: None,
            };
            rt.store()
                .read(|c| check_import(c, AGENT, kind, has_item))
                .unwrap()
                .unwrap();
            // Commit the intervening change after the initial check, before
            // the accepting write shared by stream and empty imports.
            let accept = || data.record_import(rt, &cut, kind, &params, &json!({"items":[]}));
            if expected == "freeze" {
                receiver
                    .sample("source", Op::Prepare.method(), CUT)
                    .unwrap();
                let before = checkpoint(&receiver);
                assert_eq!(accept().unwrap_err().code, RefusalCode::LocalAdvanced);
                assert_eq!(checkpoint(&receiver), before);
            } else {
                busy_row(&receiver, expected);
                let before = checkpoint(&receiver);
                assert_busy(accept().unwrap_err(), busy_reason(expected));
                assert_eq!(checkpoint(&receiver), before);
                mark_used(&receiver);
                let before = checkpoint(&receiver);
                assert_used(accept().unwrap_err());
                assert_eq!(checkpoint(&receiver), before);
            }
            invalid_mark(&receiver);
            let before = checkpoint(&receiver);
            assert_store_error(accept().unwrap_err());
            assert_eq!(checkpoint(&receiver), before);
            assert!(
                rt.store()
                    .read(|c| agent_move::recorded_reply(c, BACK, op_name(Op::Import)))
                    .unwrap()
                    .is_none()
            );
        }
    }
}

#[test]
fn restored_bad_mark_allows_exact_import_replay_but_not_new_decisions() {
    for has_item in [false, true] {
        let door = FakeDoor::new();
        source_item(&door, has_item, BACK, BACK);
        let receiver = restored(&door, no_waiting(), true);
        invalid_mark(&receiver);
        busy_row(&receiver, "run_active");
        let before = checkpoint(&receiver);
        assert_store_error(step(&receiver, Op::Diverged).unwrap_err());
        assert_store_error(step(&receiver, Op::Import).unwrap_err());
        assert_eq!(checkpoint(&receiver), before);

        let receiver = restored(&door, no_waiting(), true);
        let imported = step(&receiver, Op::Import).unwrap();
        invalid_mark(&receiver);
        busy_row(&receiver, "run_active");
        let before = checkpoint(&receiver);
        assert_eq!(step(&receiver, Op::Import).unwrap(), imported);
        assert_store_error(step(&receiver, Op::Activate).unwrap_err());
        assert_eq!(checkpoint(&receiver), before);
    }
}

#[test]
fn restored_arrival_leaves_a_new_outbound_freeze_in_place() {
    for has_item in [false, true] {
        let door = FakeDoor::new();
        source_item(&door, has_item, BACK, BACK);
        let receiver = restored(&door, no_waiting(), true);
        step(&receiver, Op::Import).unwrap();
        receiver
            .sample("source", Op::Prepare.method(), CUT)
            .unwrap();
        receiver.sample("source", Op::Export.method(), CUT).unwrap();
        let before = checkpoint(&receiver);
        let error = step(&receiver, Op::Activate).unwrap_err();
        if has_item {
            assert_busy(error, "move_in_progress");
        } else {
            assert_eq!(error.code, RefusalCode::LocalAdvanced);
        }
        assert_eq!(checkpoint(&receiver), before);
        assert_eq!(mark(&receiver), ["unused"]);
    }
}

const LOCAL_VALUE: &str =
    "INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('f-alpha','after','1',1,1)";

fn record_old_cut(receiver: &Computer, brought_item: bool) {
    receiver
        .module
        .rt
        .store()
        .write(|tx| {
            agent_move::save_cut(
                tx,
                &Cut {
                    cut_id: ABORTED.into(),
                    agent: Some(AGENT.into()),
                    side: "receiver".into(),
                    step: "activated".into(),
                    refs: json!([{"ref_kind":REF_KIND,"ref":AGENT}]),
                    session_ref: brought_item.then(|| session_ref(AGENT, ABORTED)),
                    end_offset: brought_item.then_some(0),
                    digest: None,
                    fingerprint: Some(agent_move::fingerprint(tx, AGENT)?),
                    dropped: None,
                },
                12,
            )
        })
        .unwrap();
}

#[test]
fn restored_archive_keeps_ordinary_comparison_even_if_activate_omits_the_source_cut() {
    for has_item in [false, true] {
        let door = FakeDoor::new();
        source_item(&door, has_item, CUT, BACK);
        let (_, direct) = sample("receiver", Op::Import.method(), BACK);
        let mut archive = direct.clone();
        archive["sourceCutId"] = json!(CUT);
        let receiver = restored(&door, no_waiting(), false);
        record_old_cut(&receiver, true);
        receiver.exec(LOCAL_VALUE);
        assert_eq!(
            step(&receiver, Op::Diverged).unwrap(),
            json!({"refs":[{"state":"at_cut"}]})
        );
        let before = checkpoint(&receiver);
        let error = receiver
            .call(Op::Import.method(), archive.clone())
            .unwrap_err();
        assert_eq!(error.code, RefusalCode::LocalAdvanced);
        assert!(error.message.contains("since its last move"));
        assert_eq!(checkpoint(&receiver), before);

        for later_write in [None, Some(LOCAL_VALUE), Some(LIVE_RUN)] {
            let receiver = restored(&door, no_waiting(), false);
            receiver.call(Op::Import.method(), archive.clone()).unwrap();
            let receiver = receiver.restart(&door);
            if let Some(sql) = later_write {
                receiver.exec(sql);
                let before = checkpoint(&receiver);
                let error = receiver
                    .call(Op::Activate.method(), direct.clone())
                    .unwrap_err();
                if has_item && sql == LIVE_RUN {
                    assert_busy(error, "run_active");
                } else {
                    assert_eq!(error.code, RefusalCode::LocalAdvanced);
                }
                assert_eq!(checkpoint(&receiver), before);
            } else {
                receiver
                    .call(Op::Activate.method(), direct.clone())
                    .unwrap();
                assert_eq!(
                    flows(&receiver),
                    if has_item {
                        vec![LOCAL, INCOMING]
                    } else {
                        vec![LOCAL]
                    }
                );
                assert!(mark(&receiver).is_empty());
            }
        }
    }
}

#[test]
fn restored_activation_needs_direct_requests_from_both_steps() {
    for has_item in [false, true] {
        for has_saved_import in [false, true] {
            let door = FakeDoor::new();
            source_item(&door, has_item, BACK, BACK);
            let receiver = restored(&door, no_waiting(), false);
            step(&receiver, Op::Import).unwrap();
            let (_, mut activate) = sample("receiver", Op::Activate.method(), BACK);
            if has_saved_import {
                activate["sourceCutId"] = json!(CUT);
            } else {
                receiver.exec("DELETE FROM agent_move_replies WHERE op='import'");
            }
            receiver.call(Op::Activate.method(), activate).unwrap();
            assert!(flows(&receiver).contains(&LOCAL.into()));
            assert!(mark(&receiver).is_empty());
        }
    }
}

#[test]
fn restored_carried_move_and_late_imports_never_replace_the_whole_set() {
    for kind in ["move", "late"] {
        for has_item in [false, true] {
            let door = FakeDoor::new();
            let item = source_item(&door, has_item, CUT, CUT);
            let mut params = carried_tests::params(kind, BACK, &item);
            if !has_item {
                params["carried"]["streams"] = json!([]);
            }
            let waiting = carried_tests::WaitingPeer::at(BACK);
            let receiver = restored(&door, waiting.clone(), true);
            assert_eq!(
                receiver
                    .call(Op::Diverged.method(), params.clone())
                    .unwrap()["refs"][0]["state"],
                "advanced"
            );
            let before = checkpoint(&receiver);
            assert_eq!(
                code(receiver.call(Op::Import.method(), params.clone())),
                RefusalCode::LocalAdvanced
            );
            assert_eq!(checkpoint(&receiver), before);
            mark_used(&receiver);
            assert_eq!(
                receiver
                    .call(Op::Diverged.method(), params.clone())
                    .unwrap(),
                json!({"refs":[{"state":"advanced","reason":USE_REASON}]})
            );
            assert_used(
                receiver
                    .call(Op::Import.method(), params.clone())
                    .unwrap_err(),
            );
            invalid_mark(&receiver);
            assert_store_error(
                receiver
                    .call(Op::Diverged.method(), params.clone())
                    .unwrap_err(),
            );
            assert_store_error(
                receiver
                    .call(Op::Import.method(), params.clone())
                    .unwrap_err(),
            );

            let receiver = restored(&door, waiting, false);
            assert_eq!(
                receiver
                    .call(Op::Diverged.method(), params.clone())
                    .unwrap()["refs"][0]["state"],
                "at_cut"
            );
            receiver.call(Op::Import.method(), params.clone()).unwrap();
            receiver.call(Op::Activate.method(), params).unwrap();
            assert_eq!(
                flows(&receiver),
                if has_item {
                    vec![LOCAL, INCOMING]
                } else {
                    vec![LOCAL]
                }
            );
            assert!(mark(&receiver).is_empty());
        }
    }
}

#[test]
fn restored_ordinary_import_keeps_the_existing_busy_rules() {
    for has_item in [false, true] {
        let door = FakeDoor::new();
        source_item(&door, has_item, CUT, BACK);
        let receiver = restored(&door, no_waiting(), false);
        // An open decision by itself doesn't change an existing empty cut's
        // fingerprint, so the ordinary local comparison still says unused.
        record_old_cut(&receiver, false);
        receiver.exec(DECISION);
        let params =
            json!({"cutId": BACK,"sourceCutId":CUT,"refs":[{"ref_kind":REF_KIND,"ref":AGENT}]});
        if has_item {
            assert_busy(
                receiver.call(Op::Import.method(), params).unwrap_err(),
                "reconcile_open",
            );
        } else {
            receiver.call(Op::Import.method(), params.clone()).unwrap();
            receiver.call(Op::Activate.method(), params).unwrap();
            assert_eq!(flows(&receiver), [LOCAL]);
        }
    }
}
