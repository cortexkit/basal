use super::*;
use crate::restore_at_rest::{
    Inputs, Summary, prepare,
    programs_tests::{simulate_release, simulate_release_in_tx},
};

const RUN: &str = "restore-run";

fn inputs(run_id: &str) -> Inputs<'_> {
    Inputs {
        run_id,
        this_computer: false,
        restored_at_ms: 10,
        read_at_ms: 11,
    }
}

fn open_placed(folder: &Folder) -> Store {
    crate::run_cutover::Migration::new(
        Arc::new(folder.open()),
        folder.0.join("run-log"),
        Arc::new(NoHooks),
    )
    .run()
    .unwrap();
    // A placed backup includes the SQLite store, not its execution log.
    std::fs::remove_dir_all(folder.0.join("run-log")).unwrap();
    folder.open()
}

fn prepare_hold(folder: &Folder) -> (Store, Summary) {
    let store = open_placed(folder);
    exec(
        &store,
        "INSERT INTO flows(flow_id,created_at) VALUES ('normal',1);
         INSERT INTO flows(flow_id,created_at,state,disabled_by,disabled_reason,disabled_at) VALUES
           ('persona',1,'disabled','persona-off','persona_off',7);",
    );
    let summary = prepare(&store, inputs(RUN)).unwrap();
    drop(store);
    (folder.serving(), summary)
}

#[test]
fn invalid_restore_hold_refuses_before_writing_with_or_without_a_decision() {
    let folder = Folder::new("invalid-binding");
    let store = folder.open();
    exec(
        &store,
        "INSERT INTO flows(flow_id,created_at) VALUES ('normal',1);
         INSERT INTO meta VALUES ('restore.at_rest','broken');",
    );
    drop(store);
    let store = folder.open();
    assert!(matches!(store.restore_hold(), RestoreHold::Invalid(_)));
    assert!(apply(&store, None, NOW, 0).is_err());
    assert!(apply(&store, Some(&decision("A", 10)), NOW, 0).is_err());
    assert_eq!(meta(&store, RECEIPT_KEY), None);
    assert_eq!(flow_stop(&store, FLOW), None);
}

#[test]
fn held_decision_vetoes_even_with_a_newer_donor_receipt_and_does_not_change_the_hold() {
    let folder = Folder::new("held");
    let (store, summary) = prepare_hold(&folder);
    let donor = r#"{"decisions":[{"machine_id":"A","counts_again_ms":100}]}"#;
    store
        .write(|tx| {
            tx.execute(
                "INSERT INTO meta(key,value) VALUES (?1,?2)",
                params![RECEIPT_KEY, donor],
            )?;
            Ok(())
        })
        .unwrap();
    let marker = meta(&store, "restore.at_rest");
    let before = flow_stop(&store, FLOW);
    apply(&store, None, NOW, 0).unwrap();
    apply(&store, Some(&decision("A", 10)), NOW, 1).unwrap();
    assert!(store.read(|conn| veto_for_run(conn, RUN)).unwrap());
    assert_eq!(meta(&store, RECEIPT_KEY).as_deref(), Some(donor));
    assert_eq!(meta(&store, "restore.at_rest"), marker);
    assert!(matches!(store.restore_hold(), RestoreHold::Held(held) if *held == summary));
    assert_eq!(flow_stop(&store, FLOW), before);
    assert_eq!(key(&store, FLOW), None);
    assert_eq!(key(&store, "persona"), None);
    drop(store);

    let store = folder.serving();
    apply(&store, Some(&decision("A", 10)), NOW, 0).unwrap();
    apply(&store, None, NOW, 0).unwrap();
    for bad in ["{", r#"{"run_id":"other"}"#] {
        store
            .write(|tx| {
                tx.execute(
                    "UPDATE meta SET value=?2 WHERE key=?1",
                    params![VETO_KEY, bad],
                )?;
                Ok(())
            })
            .unwrap();
        apply(&store, None, NOW, 0).unwrap();
        assert!(apply(&store, Some(&decision("A", 101)), NOW, 0).is_err());
        assert!(store.read(|conn| veto_for_run(conn, RUN)).is_err());
        assert!(
            store
                .write(|tx| consume_replacement_veto(tx, RUN, NOW))
                .is_err()
        );
        assert_eq!(meta(&store, VETO_KEY).as_deref(), Some(bad));
        assert_eq!(key(&store, FLOW), None);
    }
}

#[test]
fn consume_veto_participates_in_the_release_transaction_and_keeps_independent_labels() {
    let folder = Folder::new("release-helper");
    let (store, summary) = prepare_hold(&folder);
    let before = flow_stop(&store, FLOW);
    assert!(
        !store
            .write(|tx| consume_replacement_veto(tx, RUN, NOW))
            .unwrap()
    );
    assert_eq!(key(&store, FLOW), None);

    apply(&store, Some(&decision("A", 10)), NOW, 1).unwrap();
    exec(
        &store,
        "INSERT INTO agent_move_cuts(cut_id,side,step,refs,updated_at)
         VALUES ('arriving','receiver','imported','[]',1);
         INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at,
                                    consent_path,elicitation_id)
         VALUES ('copied','reenable','normal',1,1,'{}','open',1,'consent:cingulate','donor-card');",
    );
    let rollback: Result<()> = store.write(|tx| {
        assert!(consume_replacement_veto(tx, RUN, NOW)?);
        simulate_release_in_tx(&store, tx)?;
        Err(CoreError::Invalid("cancel simulated release".into()))
    });
    assert!(rollback.is_err());
    assert!(meta(&store, "restore.at_rest").is_some());
    assert!(store.read(|conn| veto_for_run(conn, RUN)).unwrap());
    assert_eq!(key(&store, "persona"), None);
    assert_eq!(meta(&store, "replacement_arrival:arriving"), None);

    assert!(
        store
            .write(|tx| consume_replacement_veto(tx, RUN, NOW))
            .unwrap()
    );
    assert_eq!(meta(&store, VETO_KEY), None);
    assert!(matches!(store.restore_hold(), RestoreHold::Held(held) if *held == summary));
    assert_eq!(flow_stop(&store, FLOW), before);
    assert_eq!(
        flow_stop(&store, "persona"),
        Some(("persona-off".into(), "persona_off".into(), 7))
    );
    assert!(key(&store, FLOW).unwrap().replacement);
    assert!(key(&store, "persona").unwrap().replacement);
    assert_eq!(
        count(&store, "SELECT count(*) FROM decision_withdrawals"),
        0
    );
    assert_eq!(
        meta(&store, "replacement_arrival:arriving"),
        Some(NOW.to_string())
    );
}

#[test]
fn preparing_a_new_restore_converts_donor_pauses_and_repeats_do_not_write() {
    let folder = Folder::new("donor-pauses");
    let store = open_placed(&folder);
    exec(
        &store,
        "INSERT INTO flows(flow_id,created_at) VALUES ('normal',1),('held',1);
         INSERT INTO flows(flow_id,created_at,state,disabled_by,disabled_reason,disabled_at) VALUES
            ('person',1,'disabled','operator:alice','personal pause',4),
            ('persona',1,'disabled','persona-off','persona_off',5),
            ('restore-only',1,'disabled','operator:restore','restored',6);
         INSERT INTO persona_off VALUES ('package','persona','operator',5);
         INSERT INTO agent_move_cuts(cut_id,side,step,refs,updated_at)
            VALUES ('cut','receiver','imported','[]',1);
         INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq)
            VALUES ('catalog-intent','package','agent','on',1);",
    );
    let registration = decision("A", 10);
    apply(&store, Some(&registration), NOW, 1).unwrap();
    let before_person = flow_stop(&store, "person");
    let before_persona = flow_stop(&store, "persona");
    assert!(meta(&store, "replacement_arrival:cut").is_some());
    exec(
        &store,
        "INSERT INTO meta VALUES ('replacement.veto','unreadable donor record');
         INSERT INTO flows(flow_id,created_at) VALUES ('new',1);",
    );

    let summary = prepare(&store, inputs(RUN)).unwrap();
    assert_eq!(summary.held_flow_ids, ["new"]);
    for record in [RECEIPT_KEY, VETO_KEY, "replacement_arrival:cut"] {
        assert_eq!(meta(&store, record), None, "{record}");
    }
    for id in [FLOW, "held", "restore-only"] {
        let (by, reason, _) = flow_stop(&store, id).unwrap();
        assert_eq!(
            (by.as_str(), reason.as_str()),
            ("operator:operator", "paused")
        );
        assert_eq!(key(&store, id), None);
    }
    assert_eq!(flow_stop(&store, "person"), before_person);
    assert_eq!(key(&store, "person"), None);
    assert_eq!(flow_stop(&store, "persona"), before_persona);
    assert_eq!(count(&store, "SELECT count(*) FROM persona_off"), 1);
    for id in ["persona", "catalog-intent"] {
        let stop = key(&store, id).unwrap();
        assert!(stop.donor_pause && !stop.replacement);
    }

    drop(store);
    let store = folder.serving();
    apply(&store, Some(&registration), NOW, 1).unwrap();
    let veto = meta(&store, VETO_KEY);
    let receipt = meta(&store, RECEIPT_KEY);
    let writes = store.write_transactions_for_test();
    assert_eq!(prepare(&store, inputs(RUN)).unwrap(), summary);
    assert_eq!(store.write_transactions_for_test(), writes);
    assert_eq!(meta(&store, VETO_KEY), veto);
    assert_eq!(meta(&store, RECEIPT_KEY), receipt);

    let next = "next-restore";
    let summary = prepare(&store, inputs(next)).unwrap();
    assert_eq!(summary.held_flow_ids, ["new"]);
    assert_eq!(meta(&store, VETO_KEY), None);
    assert_eq!(meta(&store, RECEIPT_KEY), None);
    apply(&store, None, NOW, 0).unwrap();
    apply(&store, Some(&registration), NOW, 1).unwrap();
    assert!(store.read(|conn| veto_for_run(conn, next)).unwrap());
    assert!(store.read(|conn| veto_for_run(conn, RUN)).is_err());
}

#[test]
fn a_local_veto_outlasts_a_copied_persona_stop_and_needs_operator_resume() {
    for (name, local_decision) in [("donor-persona", false), ("local-persona", true)] {
        let folder = Folder::new(name);
        let store = Arc::new(folder.open());
        let runtime = start(store.clone(), NOW);
        let manifest = serde_json::json!({"id":"persona-package","version":1,
            "purpose":"Test restored persona switch","trigger":{"schedule":{"interval":"1h"}}})
        .to_string();
        crate::test_support::seed_stored_version(&runtime, "return true;", &manifest, true)
            .unwrap();
        exec(
            &store,
            "INSERT INTO flows(flow_id,created_at,approved_version,package,persona_id) VALUES
                ('persona',1,1,'persona-package','persona');
             INSERT INTO package_personas(package,version,persona_id,digest,source)
                VALUES ('persona-package',1,'persona','digest','{}');",
        );
        assert_eq!(
            runtime
                .switch_persona("persona-package", "persona", false, "operator")
                .unwrap(),
            Some((true, 1))
        );
        drop(runtime);
        let registration = decision("A", 10);
        apply(&store, Some(&registration), NOW, 1).unwrap();
        let original = flow_stop(&store, "persona");
        drop(store);
        std::fs::remove_dir_all(folder.0.join("run-log")).unwrap();

        let store = folder.open();
        assert!(
            prepare(&store, inputs(RUN))
                .unwrap()
                .held_flow_ids
                .is_empty()
        );
        let stop = key(&store, "persona").unwrap();
        assert!(stop.donor_pause && !stop.replacement);
        drop(store);

        let store = folder.serving();
        apply(
            &store,
            local_decision.then_some(&registration),
            NOW,
            u64::from(local_decision),
        )
        .unwrap();
        store
            .write(|tx| {
                assert_eq!(consume_replacement_veto(tx, RUN, NOW)?, local_decision);
                simulate_release_in_tx(&store, tx)
            })
            .unwrap();
        assert_eq!(flow_stop(&store, "persona"), original);
        let stop = key(&store, "persona").unwrap();
        assert!(stop.donor_pause);
        assert_eq!(stop.replacement, local_decision);
        drop(store);

        let store = Arc::new(folder.serving());
        apply(&store, None, NOW, 0).unwrap();
        let runtime = start(store.clone(), NOW);
        let operator = Actor::Operator("operator".into());
        assert!(matches!(
            runtime.enable_flow_as("persona", &operator),
            Err(crate::InstallError::PersonaOff(_))
        ));
        assert_eq!(key(&store, "persona"), Some(stop));
        assert_eq!(
            runtime
                .switch_persona("persona-package", "persona", true, "operator")
                .unwrap(),
            Some((true, 0))
        );
        assert_eq!(
            flow_stop(&store, "persona"),
            if local_decision {
                replacement_labels(NOW)
            } else {
                Some(("operator:operator".into(), "paused".into(), NOW))
            }
        );
        assert_eq!(key(&store, "persona").is_some(), local_decision);
        assert!(runtime.enable_flow_as("persona", &operator).unwrap());
        assert_eq!(flow_stop(&store, "persona"), None);
        assert_eq!(key(&store, "persona"), None);
    }
}

#[test]
fn leftover_veto_is_applied_once_only_with_exact_local_release_evidence() {
    let same = decision("A", 10);
    let newer = decision("A", 11);
    for (name, registration, bad_veto) in [
        ("absent", None, None),
        ("equal", Some(&same), None),
        ("newer", Some(&newer), None),
        ("wrong-run", None, Some(r#"{"run_id":"old-run"}"#)),
        ("damaged", None, Some("{")),
    ] {
        let folder = Folder::new(name);
        let (store, _) = prepare_hold(&folder);
        apply(&store, Some(&same), NOW, 1).unwrap();
        simulate_release(&store);
        if let Some(bad) = bad_veto {
            store
                .write(|tx| {
                    tx.execute(
                        "UPDATE meta SET value=?2 WHERE key=?1",
                        params![VETO_KEY, bad],
                    )?;
                    Ok(())
                })
                .unwrap();
        }
        drop(store);

        let store = folder.serving();
        assert!(matches!(store.restore_hold(), RestoreHold::Absent));
        if let Some(bad) = bad_veto {
            assert!(apply(&store, registration, NOW, 0).is_err());
            assert_eq!(meta(&store, VETO_KEY).as_deref(), Some(bad));
            assert_eq!(key(&store, "persona"), None);
            continue;
        }
        apply(&store, registration, NOW, 1).unwrap();
        assert_eq!(meta(&store, VETO_KEY), None);
        assert!(key(&store, "persona").unwrap().replacement);
        apply(&store, registration, NOW + 1, 0).unwrap();
    }
}
