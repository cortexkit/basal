use super::*;
use crate::replacement::mark_copy;
use crate::replacement_decision::ReplacementDecision;
use crate::replacement_stop::{self, Stop};
use crate::{Durability, Store};

const AT: i64 = 1200;
const BETA: &str = "f-beta";
const ALPHA: &str = "f-alpha";
const INSTANCE_ID: &str = "remind-at_0011223344556677";
const ABORTED: &str = "cccccccccccccccccccccccccccccccc";

fn flow<'a>(staged: &'a Staged, id: &str) -> &'a Map<String, Value> {
    staged.of_kind("flow").find(|f| f["flow_id"] == id).unwrap()
}

fn stop_fields(flow: &Map<String, Value>) -> [Value; 4] {
    ["state", "disabled_by", "disabled_reason", "disabled_at"].map(|key| flow[key].clone())
}

fn ordinary_pause(at: i64) -> [Value; 4] {
    [
        json!("disabled"),
        json!("operator:operator"),
        json!("paused"),
        json!(at),
    ]
}

fn imported(id: &str) -> Cut {
    Cut {
        cut_id: id.into(),
        agent: Some(AGENT.into()),
        side: "receiver".into(),
        step: "imported".into(),
        refs: json!([]),
        session_ref: Some("0".repeat(32)),
        end_offset: None,
        digest: None,
        fingerprint: None,
        dropped: None,
    }
}

#[test]
fn frozen_and_archived_copies_export_only_ordinary_pauses_and_reopen_stopped() {
    let mut source = migrated();
    populate(&source);
    let t = tx(&mut source);
    // An ownerless flow still moves with the sole author of its versions.
    t.execute("UPDATE flows SET owner=NULL WHERE flow_id=?1", [ALPHA])
        .unwrap();
    freeze(&t, AGENT, CUT, 1000).unwrap().unwrap();
    let sealed_bytes = encode(&t, AGENT, CUT).unwrap().unwrap();
    let before = stream::decode(&sealed_bytes).unwrap();
    let original = fingerprint(&t, AGENT).unwrap();
    assert_eq!(flow(&before, ALPHA)["state"], "enabled");
    for id in [ALPHA, BETA, INSTANCE_ID] {
        mark_copy(&t, id, AT).unwrap();
    }
    assert_eq!(fingerprint(&t, AGENT).unwrap(), original);

    let stopped = staged_from(&t, CUT);
    let text = serde_json::to_string(&stopped.records).unwrap();
    for private in [
        "operator:replacement",
        "computer_replaced",
        "replacement_stop:",
    ] {
        assert!(!text.contains(private), "export leaked {private}");
    }
    assert_eq!(stop_fields(flow(&stopped, ALPHA)), ordinary_pause(AT));
    assert_eq!(flow(&stopped, ALPHA)["schedule"]["state"], "disabled");
    assert_eq!(
        stop_fields(flow(&stopped, BETA)),
        stop_fields(flow(&before, BETA))
    );

    archive(&t, AGENT, CUT, "archive", AT + 1).unwrap();
    let archived = staged_from(&t, BACK);
    assert_eq!(stop_fields(flow(&archived, ALPHA)), ordinary_pause(AT));
    assert_eq!(flow(&archived, ALPHA)["schedule"]["state"], "disabled");
    assert!(reopen(&t, AGENT, CUT, AT + 2).unwrap());
    assert!(
        replacement_stop::read(&t, ALPHA)
            .unwrap()
            .unwrap()
            .replacement
    );

    // A real departure shouldn't mistake the local replacement label for a
    // person's pause on the removed flow's retained row.
    freeze(&t, AGENT, BACK, AT + 3).unwrap().unwrap();
    release(&t, AGENT, BACK, "away", AT + 3).unwrap();
    assert_eq!(
        rows(&t, "SELECT disabled_by FROM flows WHERE flow_id='f-alpha'"),
        [MOVE_ACTOR]
    );
    assert_eq!(
        rows(&t, "SELECT disabled_by FROM flows WHERE flow_id='f-beta'"),
        ["operator:operator"]
    );
}

#[test]
fn pending_copy_exports_live_then_saved_persons_stop_before_ordinary_pause() {
    let source = migrated();
    populate(&source);
    let staged = staged_from(&source, CUT);
    let mut destination = receiver();
    let t = tx(&mut destination);
    activate(&t, AGENT, CUT, &staged, 1000).unwrap().unwrap();
    for id in [ALPHA, BETA, INSTANCE_ID] {
        mark_copy(&t, id, AT).unwrap();
    }
    t.execute_batch("UPDATE flows SET disabled_by='operator:restore' WHERE flow_id='f-alpha'")
        .unwrap();
    let onward = staged_from(&t, BACK);
    assert_eq!(stop_fields(flow(&onward, ALPHA)), ordinary_pause(AT));
    assert_eq!(flow(&onward, ALPHA)["schedule"]["state"], "disabled");
    assert_eq!(stop_fields(flow(&onward, BETA)), ordinary_pause(30));

    t.execute_batch("UPDATE flows SET disabled_by='operator:local', disabled_reason='paused', disabled_at=1310 WHERE flow_id='f-beta'").unwrap();
    let onward = staged_from(&t, BACK);
    assert_eq!(
        stop_fields(flow(&onward, BETA)),
        [
            json!("disabled"),
            json!("operator:local"),
            json!("paused"),
            json!(1310)
        ]
    );
}

#[test]
fn staged_arrival_stays_recorded_across_reopen_import_retry_and_activation_refusal() {
    let source = migrated();
    populate(&source);
    source
        .execute_batch(&format!(
            "INSERT INTO flows(flow_id,owner,created_at,state,disabled_by,disabled_reason,disabled_at)
             VALUES ('draft','{AGENT}',8,'disabled','runtime','run_limit_saturated',9),
                    ('enabled-draft','{AGENT}',8,'enabled',NULL,NULL,NULL);
             INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
             VALUES ('enabled-draft',1,'{{\"interval\":\"1m\"}}','active',0,120000,0);"
        ))
        .unwrap();
    let staged = staged_from(&source, CUT);
    let dir = crate::test_support::timestamp_scratch("move", "replacement");
    let open = || Store::open(dir.join("core.db"), Durability::throwaway()).unwrap();
    let store = open();
    store
        .write(|tx| {
            crate::run_store_sql::install_schema(tx)?;
            crate::run_cutover::initialize_broca_fixture(tx)?;
            save_cut(tx, &imported(CUT), 1500)?;
            save_cut(tx, &imported(ABORTED), 1500)?;
            Ok(())
        })
        .unwrap();
    let decision = ReplacementDecision::from_registration(Some("test-machine"), Some(10)).unwrap();
    store.apply_replacement(decision.as_ref(), AT).unwrap();
    drop(store);

    let store = open();
    store
        .write(|tx| {
            // The retry's clock is earlier than the pause, but the committed cut
            // id, not its timestamp, is what puts the incoming flows on hold.
            save_cut(tx, &imported(CUT), 1000)?;
            let mut bad = staged.clone();
            bad.records
                .iter_mut()
                .find(|f| f["kind"] == "flow" && f["flow_id"] == ALPHA)
                .unwrap()["created_at"] = Value::Null;
            assert!(matches!(
                activate(tx, AGENT, CUT, &bad, 1000)?,
                Err(ActivateRefusal::Rejected(_))
            ));
            assert_eq!(rows(tx, "SELECT flow_id FROM flows"), Vec::<String>::new());
            Ok(())
        })
        .unwrap();
    store
        .write(|tx| {
            activate(tx, AGENT, CUT, &staged, 1000)?.unwrap();
            for id in [ALPHA, BETA, INSTANCE_ID, "draft", "enabled-draft"] {
                assert!(replacement_stop::read(tx, id)?.unwrap().replacement, "{id}");
            }
            assert_eq!(
                rows(tx, "SELECT disabled_by FROM flows WHERE flow_id='draft'"),
                ["runtime"]
            );
            assert_eq!(
                rows(
                    tx,
                    "SELECT disabled_by FROM flows WHERE flow_id='enabled-draft'"
                ),
                ["operator:replacement"]
            );
            assert_eq!(
                rows(tx, "SELECT disabled_by FROM flows WHERE flow_id='f-beta'"),
                [MOVE_ACTOR]
            );
            lift_move(tx, BETA, AT)?;
            assert_eq!(
                rows(tx, "SELECT disabled_by FROM flows WHERE flow_id='f-beta'"),
                ["operator:operator"]
            );
            lift_move(tx, ALPHA, AT)?;
            assert_eq!(
                rows(tx, "SELECT disabled_by FROM flows WHERE flow_id='f-alpha'"),
                ["operator:replacement"]
            );
            assert_eq!(
                rows(tx, "SELECT state FROM schedules"),
                ["disabled", "disabled"]
            );
            assert_eq!(
                rows(
                    tx,
                    "SELECT key FROM meta WHERE key LIKE 'replacement_arrival:%'"
                ),
                [format!("replacement_arrival:{ABORTED}")]
            );
            save_cut(
                tx,
                &Cut {
                    step: "aborted".into(),
                    ..imported(ABORTED)
                },
                1000,
            )?;
            assert!(
                rows(
                    tx,
                    "SELECT key FROM meta WHERE key LIKE 'replacement_arrival:%'"
                )
                .is_empty()
            );
            Ok(())
        })
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn fresh_arrival_clears_both_stop_facts_only_on_replaced_flows() {
    let source = migrated();
    populate(&source);
    let staged = staged_from(&source, BACK);
    let mut destination = receiver();
    let t = tx(&mut destination);
    activate(&t, AGENT, BACK, &staged, AT).unwrap().unwrap();
    t.execute_batch(&format!(
        "INSERT INTO flows(flow_id,owner,created_at) VALUES ('own','{AGENT}',1);
         INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
         VALUES ('own',1,zeroblob(32),'m','s','{AGENT}','validated',1);"
    ))
    .unwrap();
    save_cut(
        &t,
        &Cut {
            step: "activated".into(),
            fingerprint: Some(fingerprint(&t, AGENT).unwrap()),
            ..imported(CUT)
        },
        AT,
    )
    .unwrap();
    mark_copy(&t, ALPHA, AT).unwrap();
    mark_copy(&t, "own", AT).unwrap();
    replacement_stop::write(
        &t,
        BETA,
        Stop {
            donor_pause: true,
            returned_without_data: false,
            at_ms: AT,
            ..Stop::default()
        },
    )
    .unwrap();
    assert_eq!(
        rows(&t, "SELECT disabled_by FROM flows WHERE flow_id='f-alpha'"),
        [MOVE_ACTOR]
    );
    assert_eq!(local(&t, AGENT).unwrap(), Local::AtCut);
    save_cut(&t, &imported(BACK), AT - 1).unwrap();
    activate(&t, AGENT, BACK, &staged, AT).unwrap().unwrap();
    assert_eq!(replacement_stop::read(&t, ALPHA).unwrap(), None);
    assert_eq!(replacement_stop::read(&t, BETA).unwrap(), None);
    assert!(
        replacement_stop::read(&t, "own")
            .unwrap()
            .unwrap()
            .replacement
    );
    assert_eq!(
        rows(&t, "SELECT disabled_by FROM flows WHERE flow_id='f-alpha'"),
        [MOVE_ACTOR]
    );
    lift_move(&t, ALPHA, AT).unwrap();
    lift_move(&t, BETA, AT).unwrap();
    assert_eq!(
        rows(&t, "SELECT state FROM flows WHERE flow_id='f-alpha'"),
        ["enabled"]
    );
    assert_eq!(
        rows(&t, "SELECT disabled_by FROM flows WHERE flow_id='f-beta'"),
        ["operator:operator"]
    );
}

#[test]
fn recorded_arrival_keeps_replaced_copy_not_in_the_stream_stopped() {
    let source = migrated();
    populate(&source);
    let mut staged = staged_from(&source, BACK);
    let mut destination = receiver();
    let t = tx(&mut destination);
    activate(&t, AGENT, BACK, &staged, AT).unwrap().unwrap();
    save_cut(
        &t,
        &Cut {
            step: "activated".into(),
            fingerprint: Some(fingerprint(&t, AGENT).unwrap()),
            ..imported(CUT)
        },
        AT,
    )
    .unwrap();
    save_cut(&t, &imported(BACK), AT + 1).unwrap();
    t.execute(
        "INSERT INTO meta(key,value) VALUES (?1,?2)",
        params![format!("{}{}", crate::replacement::STAGED_PREFIX, BACK), AT],
    )
    .unwrap();
    let donor = Stop {
        donor_pause: true,
        returned_without_data: false,
        at_ms: AT - 1,
        ..Stop::default()
    };
    for id in [BETA, INSTANCE_ID] {
        replacement_stop::write(&t, id, donor).unwrap();
    }
    t.execute_batch(
        "INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at)
         VALUES ('f-alpha','m.ev','k2','{}','backlog',100);",
    )
    .unwrap();
    staged
        .records
        .retain(|record| record.get("flow_id").and_then(Value::as_str) != Some(INSTANCE_ID));
    activate(&t, AGENT, BACK, &staged, AT - 2).unwrap().unwrap();
    assert_eq!(
        rows(&t, "SELECT state FROM event_receipts WHERE event_key='k2'"),
        ["refused"]
    );
    assert_eq!(
        replacement_stop::read(&t, INSTANCE_ID).unwrap(),
        Some(donor)
    );
    assert_eq!(
        rows(&t, "SELECT removed_by FROM flows WHERE package='remind-at'"),
        [REPLACED]
    );
    assert_eq!(
        replacement_stop::read(&t, BETA).unwrap(),
        Some(Stop {
            replacement: true,
            ..donor
        })
    );
}

#[test]
fn conflict_words_require_a_replacement_stop_on_the_named_flow_or_all_live_flows() {
    let mut conn = migrated();
    populate(&conn);
    let t = tx(&mut conn);
    assert_eq!(local(&t, AGENT).unwrap(), Local::Advanced);
    let named = advance(&t, AGENT).unwrap();
    assert_eq!(named.flow.as_ref().unwrap().1, ALPHA);
    mark_copy(&t, BETA, AT).unwrap();
    assert!(!named.replacement_conflict(&t, AGENT).unwrap());
    mark_copy(&t, ALPHA, AT).unwrap();
    assert!(named.replacement_conflict(&t, AGENT).unwrap());

    save_cut(
        &t,
        &Cut {
            step: "activated".into(),
            fingerprint: Some("previous".into()),
            ..imported(CUT)
        },
        AT,
    )
    .unwrap();
    assert_eq!(local(&t, AGENT).unwrap(), Local::Advanced);
    let unnamed = advance(&t, AGENT).unwrap();
    assert!(unnamed.flow.is_none());
    replacement_stop::write(
        &t,
        INSTANCE_ID,
        Stop {
            donor_pause: true,
            returned_without_data: false,
            at_ms: AT,
            ..Stop::default()
        },
    )
    .unwrap();
    assert!(!unnamed.replacement_conflict(&t, AGENT).unwrap());
    mark_copy(&t, INSTANCE_ID, AT).unwrap();
    assert!(unnamed.replacement_conflict(&t, AGENT).unwrap());
    restored_use::seed_unused_for_test(&t, AGENT).unwrap();
    restored_use::mark_used_in_tx(&t, AGENT).unwrap();
    let used = advance(&t, AGENT).unwrap();
    assert!(!used.replacement_conflict(&t, AGENT).unwrap());
    assert!(used.sentence(200).contains("after the backup was restored"));
    replacement_stop::clear(&t, ALPHA).unwrap();
    assert!(!named.replacement_conflict(&t, AGENT).unwrap());
    assert!(!unnamed.replacement_conflict(&t, AGENT).unwrap());
    assert!(
        !unnamed
            .replacement_conflict(&t, "agent_without_flows")
            .unwrap()
    );
}
