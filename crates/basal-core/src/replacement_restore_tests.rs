use super::*;
use crate::restore_at_rest::{Inputs, Summary, prepare, programs_tests::simulate_release};

const RUN: &str = "restore-run";

fn prepare_hold(folder: &Folder) -> (Store, Summary) {
    crate::run_cutover::Migration::new(
        Arc::new(folder.open()),
        folder.0.join("run-log"),
        Arc::new(NoHooks),
    )
    .run()
    .unwrap();
    // A placed backup includes the SQLite store, not its execution log.
    std::fs::remove_dir_all(folder.0.join("run-log")).unwrap();
    let store = folder.open();
    exec(
        &store,
        "INSERT INTO flows(flow_id,created_at) VALUES ('normal',1);
         INSERT INTO flows(flow_id,created_at,state,disabled_by,disabled_reason,disabled_at) VALUES
           ('persona',1,'disabled','persona-off','persona_off',7);",
    );
    let summary = prepare(
        &store,
        Inputs {
            run_id: RUN,
            this_computer: false,
            restored_at_ms: 10,
            read_at_ms: 11,
        },
    )
    .unwrap();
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
        Err(CoreError::Invalid("cancel simulated release".into()))
    });
    assert!(rollback.is_err());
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
