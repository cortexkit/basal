use std::collections::BTreeMap;

use rusqlite::types::Value as SqlValue;
use serde_json::json;

use super::{
    Inputs,
    interrupted::tests::{Fixture, dump, rich_fixture},
    prepare,
    programs_tests::simulate_release,
};
use crate::{
    CoreError, Durability, RestoreHold, Store,
    agent_move::{
        self, Cut, Hold,
        restored_use::{
            self, mark_used_in_tx,
            tests::{seed_meta, use_records},
        },
    },
};

#[test]
fn unfinished_moves_end_without_reopening_a_completed_departure() {
    for this_computer in [true, false] {
        let fixture = Fixture::new("restore-interrupted-moves");
        let store = fixture.store();
        store.write(|tx| {
            tx.execute_batch(
                "INSERT INTO agent_move_holds VALUES
                    ('before','frozen','bare',NULL,1),
                    ('preparing','frozen','prepare',NULL,1),
                    ('sending','frozen','out',NULL,1),
                    ('away','moved','left','other',1),
                    ('saved','archived','archive','saved-file',1);
                 INSERT INTO agent_move_cuts(cut_id,agent_id,side,step,refs,session_ref,updated_at) VALUES
                    ('prepare','preparing','source','prepared','[]','a',1),
                    ('out','sending','source','exported','[]','b',1),
                    ('in','receiving','receiver','imported','[]','c',1),
                    ('left','away','source','released','[]','d',1),
                    ('archive','saved','source','released','[]','e',1),
                    ('active','here','receiver','activated','[]','f',1);
                 INSERT INTO agent_move_replies SELECT cut_id,'op','{}','{}' FROM agent_move_cuts;",
            )?;
            Ok(())
        }).unwrap();
        let inputs = Inputs {
            run_id: "restored",
            this_computer,
            restored_at_ms: 10_000,
            read_at_ms: 1,
        };
        let summary = prepare(store, inputs).unwrap();
        store
            .read(|conn| {
                for id in ["before", "preparing", "sending", "receiving"] {
                    assert_eq!(agent_move::hold(conn, id)?, None, "{id}");
                }
                for id in ["bare", "prepare", "out", "in"] {
                    let cut = agent_move::cut(conn, id)?.unwrap();
                    assert_eq!(cut.step, "aborted");
                    assert_eq!(cut.session_ref, None);
                    assert!(agent_move::recorded_reply(conn, id, "op")?.is_none());
                }
                for (id, step) in [
                    ("left", "released"),
                    ("archive", "released"),
                    ("active", "activated"),
                ] {
                    assert_eq!(agent_move::cut(conn, id)?.unwrap().step, step);
                    assert!(agent_move::recorded_reply(conn, id, "op")?.is_some());
                }
                assert!(matches!(
                    agent_move::hold(conn, "away")?,
                    Some(Hold::Moved { .. })
                ));
                assert!(matches!(
                    agent_move::hold(conn, "saved")?,
                    Some(Hold::Archived { .. })
                ));
                Ok(())
            })
            .unwrap();
        let writes = store.write_transactions_for_test();
        assert_eq!(prepare(store, inputs).unwrap(), summary);
        assert_eq!(store.write_transactions_for_test(), writes);
    }
}

fn seed_restored_owners(store: &Store) -> Cut {
    store.write(|tx| {
        let old_cut = Cut {
            cut_id: "old-cut".into(),
            agent: Some("agent-a".into()),
            side: "receiver".into(),
            step: "activated".into(),
            refs: json!([{"ref_kind":"agent","ref":"agent-a"}]),
            session_ref: Some("old-stream".into()),
            end_offset: Some(23),
            digest: Some("old-digest".into()),
            fingerprint: Some(agent_move::fingerprint(tx, "agent-a")?),
            dropped: None,
        };
        agent_move::save_cut(tx, &old_cut, 50)?;
        tx.execute_batch(
            r#"INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('flow-live','counter','42',2,3);
             UPDATE flows SET owner='expired-only',package='expired-pkg' WHERE flow_id='flow-ended';
             INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version)
                 VALUES ('flow-ended','{}','[]',2,1);
             INSERT INTO flows(flow_id,owner,state,disabled_by,created_at) VALUES
                 ('other-copy','another-fonso','disabled','basal',1),
                 ('person-paused','paused-only','disabled','basal',1),
                 ('pending',NULL,'disabled','basal',1),
                 ('owned-pending','stored-owner','disabled','basal',1),
                 ('uninstalled','uninstalled-only','disabled','basal',1),
                 ('frozen','frozen-owner','disabled','basal',1),
                 ('away','already-away','disabled','basal',1),
                 ('archived','saved','disabled','basal',1),
                 ('retired-confirmed','retired-confirmation','disabled','basal',1),
                 ('retired-row','retired-in-row','disabled','basal',1),
                 ('retired-reason','retired-by-reason','disabled','basal',1),
                 ('operator-flow','operator','disabled','basal',1),
                 ('local-flow','local:author','disabled','basal',1),
                 ('empty-owner','','disabled','basal',1),
                 ('ambiguous',NULL,'disabled','basal',1),
                 ('unowned',NULL,'disabled','basal',1),
                 ('moved-tombstone','moved-flow-only','disabled','basal',1),
                 ('catalog-tombstone','ended-catalog-flow','disabled','basal',1);
             UPDATE flows SET removed=1,removed_by='operator' WHERE flow_id='uninstalled';
             UPDATE flows SET removed=1,removed_by='moved:remote' WHERE flow_id='moved-tombstone';
             UPDATE flows SET removed=1,removed_by='catalog' WHERE flow_id='catalog-tombstone';
             UPDATE flows SET disabled_by='operator:person',disabled_reason='paused',disabled_at=2
                 WHERE flow_id='person-paused';
             UPDATE flows SET agent_retirement='{"agent_id":"retired-in-row"}' WHERE flow_id='retired-row';
             UPDATE flows SET disabled_by='basal',disabled_reason='agent_retired' WHERE flow_id='retired-reason';
             INSERT INTO retired_agent_confirmations(agent_id,status,confirmed_at_ms)
                 VALUES ('retired-confirmation','retired',1);
             INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,approval_ref,installed_at) VALUES
                 ('pending',1,zeroblob(32),'{}','return 1','pending-author','validated',NULL,1),
                 ('owned-pending',1,zeroblob(32),'{}','return 1','not-the-owner','validated',NULL,1),
                 ('ambiguous',1,zeroblob(32),'{}','return 1','ambiguous-a','superseded','card:past',1),
                 ('ambiguous',2,zeroblob(32),'{}','return 2','ambiguous-b','validated',NULL,1);
             INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at)
                 VALUES ('copied-install','pending',1,zeroblob(32),'pending-author','{}','pending',1);
             INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,removed_by) VALUES
                 ('catalog-intent','pkg','catalog-only','on',1,NULL),
                 ('catalog-removed','pkg','removed-catalog-intent','off',1,'catalog'),
                 ('catalog-away','pkg','already-away','on',1,NULL),
                 ('catalog-archived','pkg','saved','on',1,NULL),
                 ('catalog-retired','pkg','retired-confirmation','on',1,NULL),
                 ('retired-row','pkg','not-the-flow-owner','on',1,NULL);
             INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES
                 ('already-away','moved','left','other-host',1),
                 ('saved','archived','saved-cut','archive-file',1);"#,
        )?;
        agent_move::freeze(tx, "frozen-owner", "unfinished", 200)?.unwrap();
        // A previous receiver's records are not evidence about this restore.
        seed_meta(tx, "restore.agent.use:agent-a", "used")?;
        seed_meta(tx, "restore.agent.use:ghost", "old-value")?;
        seed_meta(tx, "restore.agent.use", "not-in-family")?;
        seed_meta(tx, "restore.agent.use_extra:ghost", "not-in-family")?;
        seed_meta(tx, "restore.agent.Use:ghost", "not-in-family")?;
        Ok(old_cut)
    }).unwrap()
}

fn unchanged_restore_rows(store: &Store) -> BTreeMap<&'static str, Vec<Vec<SqlValue>>> {
    store
        .read(|conn| {
            let mut rows: BTreeMap<_, _> = [
                "kv",
                "installs",
                "retired_agent_confirmations",
                "catalog_copies",
            ]
            .into_iter()
            .map(|table| (table, dump(conn, table)))
            .collect();
            // The rich fixture's original flows are stopped and its live runs are
            // closed by preparation. The already-disabled flows and old run must
            // keep their data, as must the completed move and archive holds.
            let mut flows = dump(conn, "flows");
            flows.retain(|row| matches!(&row[0], SqlValue::Text(id) if !id.starts_with("flow-")));
            rows.insert("flows", flows);
            for (table, keep) in [
                ("run_history", ["run-ended"].as_slice()),
                ("agent_move_holds", ["already-away", "saved"].as_slice()),
                (
                    "meta",
                    [
                        "restore.agent.use",
                        "restore.agent.use_extra:ghost",
                        "restore.agent.Use:ghost",
                    ]
                    .as_slice(),
                ),
            ] {
                let mut selected = dump(conn, table);
                selected.retain(|row| match &row[0] {
                    SqlValue::Text(id) => keep.contains(&id.as_str()),
                    _ => false,
                });
                rows.insert(table, selected);
            }
            Ok(rows)
        })
        .unwrap()
}

fn simulate_post_retirement_release(fixture: &mut Fixture) {
    // Test boundary: model the released rows after copied work has been
    // retired. This does not run retirement, release, or the review writer.
    drop(fixture.take_reopened());
    let serving =
        Store::open_serving(fixture.root().join("core.db"), Durability::throwaway()).unwrap();
    serving
        .write(|tx| {
            assert!(
                tx.execute(
                    "UPDATE obligations SET state='settled',receipt_unknown=1,settled_at=10001
             WHERE state='unknown'",
                    [],
                )? > 0
            );
            assert_eq!(
                tx.execute(
                    "UPDATE decision_cards SET state='stale',answered_at=10001 WHERE state='open'",
                    [],
                )?,
                1
            );
            assert_eq!(
                tx.execute(
                    "UPDATE install_cards SET state='refused',decided_by='basal',decided_at=10001
             WHERE state='pending'",
                    [],
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
    simulate_release(&serving);
    drop(serving);
    fixture.reopen(10_002);
    assert!(matches!(
        fixture.store().restore_hold(),
        RestoreHold::Absent
    ));
}

#[test]
fn restored_use_records_rebuild_only_for_distinct_restores() {
    for this_computer in [true, false] {
        let mut f = rich_fixture("restore-agent-use");
        let old_cut = seed_restored_owners(f.store());
        let unchanged = unchanged_restore_rows(f.store());
        let first = Inputs {
            run_id: "first-restore",
            this_computer,
            restored_at_ms: 10_000,
            read_at_ms: 1,
        };
        let summary = prepare(f.store(), first).unwrap();
        f.reopen(50_000);

        let mut expected: BTreeMap<String, String> = [
            "restore.agent.use:agent-a",
            "restore.agent.use:another-fonso",
            "restore.agent.use:catalog-only",
            "restore.agent.use:expired-only",
            "restore.agent.use:frozen-owner",
            "restore.agent.use:paused-only",
            "restore.agent.use:pending-author",
            "restore.agent.use:stored-owner",
            "restore.agent.use:uninstalled-only",
        ]
        .into_iter()
        .map(|key| (key.into(), "unused".into()))
        .collect();
        assert_eq!(f.store().read(use_records).unwrap(), expected);
        assert_eq!(unchanged_restore_rows(f.store()), unchanged);
        f.store()
            .read(|conn| {
                assert_eq!(agent_move::cut(conn, "old-cut")?, Some(old_cut.clone()));
                assert_ne!(
                    agent_move::fingerprint(conn, "agent-a")?,
                    old_cut.fingerprint.unwrap()
                );
                assert_eq!(agent_move::hold(conn, "frozen-owner")?, None);
                Ok(())
            })
            .unwrap();

        f.store()
            .write(|tx| {
                // Seed marker states in the staged fixture, not through an action
                // on a held store, to check that the retry does not rewrite them.
                seed_meta(tx, "restore.agent.use:agent-a", "used")?;
                seed_meta(tx, "restore.agent.use:expired-only", "invalid")?;
                Ok(())
            })
            .unwrap();
        expected.insert("restore.agent.use:agent-a".into(), "used".into());
        expected.insert("restore.agent.use:expired-only".into(), "invalid".into());
        f.reopen(50_000);
        let writes = f.store().write_transactions_for_test();
        assert_eq!(prepare(f.store(), first).unwrap(), summary);
        assert_eq!(f.store().write_transactions_for_test(), writes);
        f.reopen(50_000);
        assert_eq!(f.store().read(use_records).unwrap(), expected);

        // Give the second staged backup a different Catalog-only owner.
        f.store().write(|tx| {
            tx.execute("UPDATE catalog_copies SET agent_id='second-catalog-owner' WHERE flow_id='catalog-intent'", [])?;
            Ok(())
        }).unwrap();
        let second = Inputs {
            run_id: "second-restore",
            ..first
        };
        prepare(f.store(), second).unwrap();
        f.reopen(60_000);
        expected.insert("restore.agent.use:agent-a".into(), "unused".into());
        expected.insert("restore.agent.use:expired-only".into(), "unused".into());
        expected.remove("restore.agent.use:catalog-only");
        expected.insert(
            "restore.agent.use:second-catalog-owner".into(),
            "unused".into(),
        );
        assert_eq!(f.store().read(use_records).unwrap(), expected);

        simulate_post_retirement_release(&mut f);
        assert_eq!(f.store().read(use_records).unwrap(), expected);
        assert!(matches!(
            prepare(f.store(), second),
            Err(CoreError::Invalid(_))
        ));
        exercise_local_use(&mut f, expected);
    }
}

fn exercise_local_use(fixture: &mut Fixture, mut expected: BTreeMap<String, String>) {
    fixture.store().write(|tx| {
        let retired: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM obligations WHERE state='settled' AND receipt_unknown=1)
                 AND NOT EXISTS (SELECT 1 FROM obligations WHERE state<>'settled')
                 AND EXISTS (SELECT 1 FROM decision_cards WHERE dedup_key='dk-ended-0' AND state='stale')
                 AND EXISTS (SELECT 1 FROM install_cards WHERE card_id='copied-install' AND state='refused')",
            [],
            |r| r.get(0),
        )?;
        assert!(retired);

        // Model a review that switched on just this copy, using the same
        // transaction helper the review writer will call.
        assert_eq!(tx.execute(
            "UPDATE flows SET state='enabled',disabled_by=NULL,disabled_reason=NULL,disabled_at=NULL
             WHERE flow_id='flow-live' AND state='disabled' AND disabled_by='operator:restore'",
            [],
        )?, 1);
        mark_used_in_tx(tx, "agent-a")?;
        Ok(())
    }).unwrap();
    expected.insert("restore.agent.use:agent-a".into(), "used".into());
    assert_eq!(fixture.store().read(use_records).unwrap(), expected);

    fixture
        .store()
        .write(|tx| seed_meta(tx, "restore.agent.use:expired-only", "invalid"))
        .unwrap();
    fixture
        .store()
        .write(|tx| {
            assert_eq!(tx.execute(
            r#"UPDATE template_instances SET params='{"new":true}' WHERE flow_id='flow-ended'"#,
            [],
        )?, 1);
            mark_used_in_tx(tx, "expired-only")?;
            Ok(())
        })
        .unwrap();
    fixture.reopen(10_003);
    expected.insert("restore.agent.use:expired-only".into(), "invalid".into());
    fixture.store().read(|conn| {
        assert_eq!(use_records(conn)?, expected);
        assert!(matches!(restored_use::read(conn, "expired-only"), Err(CoreError::Corrupt(_))));
        let local_change_committed: bool = conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM template_instances WHERE flow_id='flow-ended' AND json_extract(params,'$.new'))
                 AND EXISTS (SELECT 1 FROM flows WHERE flow_id='flow-live' AND state='enabled' AND disabled_by IS NULL)
                 AND EXISTS (SELECT 1 FROM flows WHERE flow_id='flow-tpl' AND state='disabled' AND disabled_by='operator:restore')
                 AND EXISTS (SELECT 1 FROM flows WHERE flow_id='person-paused' AND state='disabled' AND disabled_by='operator:person')",
            [],
            |r| r.get(0),
        )?;
        assert!(local_change_committed);
        Ok(())
    }).unwrap();
}
