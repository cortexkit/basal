use rusqlite::{Transaction, types::Value as SqlValue};

use super::retire;
use crate::restore_at_rest::{
    Inputs,
    barriers::{add_cards, add_outboxes, held_runtime},
    binding::{Binding, Evidence, load_binding},
    interrupted::tests::{Fixture, dump_entire_store},
    prepare,
};
use crate::{CoreError, Runtime, bus_outbox::enqueue_late_result_wake};

fn copied_store(name: &str) -> (Fixture, Runtime) {
    let mut f = Fixture::new(name);
    f.store()
        .write(|tx| {
            add_cards(tx)?;
            add_outboxes(tx)?;
            tx.execute_batch(
                r#"INSERT INTO outbox(seq,at,kind,flow_id,body,failed_at,failure_code) VALUES
                    (15,1,'test.unrelated','flow-a','{}',1,'test_failed'),
                    (16,1,'secret.revoke_flow_grants','flow-a','{}',1,'test_failed'),
                    (17,1,'flow.owner_cards','','{"agent_id":"home","notice_id":"failed-card"}',1,'test_failed'),
                    (18,1,'flow.owner_notice','flow-failed-notice','{"notice_id":"failed-notice"}',1,'test_failed'),
                    (19,1,'run.removed','flow-a','{"run_id":"failed-removal","install_generation":2}',1,'test_failed');
                 INSERT INTO outbox(seq,at,kind,flow_id,body,delivered_at,bus_published_at) VALUES
                    (20,1,'flow_copy_changed.v1','flow-c','{}',NULL,1),
                    (21,1,'flow.owner_cards','','{}',1,1),
                    (22,1,'flow.owner_cards','','{}',1,NULL),
                    (23,1,'flow.owner_cards','','{}',NULL,1),
                    (24,1,'run.removed','flow-a','{}',1,NULL),
                    (25,1,'secret.flow_install_status','flow-a','{}',NULL,1),
                    (26,1,'flow.owner_notice','flow-a','opaque body',1,NULL);
                 UPDATE outbox SET failed_at=1,failure_code='test_failed' WHERE seq IN (12,13,20);
                 UPDATE outbox SET retry_at=1 WHERE seq=13;
                 UPDATE outbox SET bus_retry_at=3600000,bus_attempts=2 WHERE seq=9;
                 INSERT INTO attribution_facts(fact_id,body,recorded_at) VALUES
                    ('fact-copy','{"fact_id":"fact-copy","workload":"flow","task":"flow-a",
                    "effective_from_ms":1,"recorded_at_ms":1}',1);
                 INSERT INTO tombstones(kind,key,run_id,pruned_at)
                    VALUES('idempotency_key','old-key','run-pruned',1);
                 INSERT INTO codemode_late_results(custodian,entry,event_id,settled_at)
                    VALUES('reserved:broca','{}','copied-result',1);
                 INSERT INTO codemode_late_acks(custodian,through_seq) VALUES('reserved:broca',1);
                 UPDATE flow_version_event_outbox SET seq=29 WHERE position=5;
                 INSERT INTO flow_version_event_sequences(flow_id,version,seq) VALUES('flow-b',1,29);"#,
            )?;
            Ok(())
        })
        .unwrap();
    let summary = prepare(
        f.store(),
        Inputs {
            run_id: "retire-queues",
            this_computer: false,
            restored_at_ms: 10_000,
            read_at_ms: 0,
        },
    )
    .unwrap();
    let floors = summary.old_rows_through;
    assert_eq!(floors.outbox, 27);
    assert_eq!(floors.flow_version_event_outbox, 5);
    assert_eq!(
        floors.template_event_outbox,
        [("tpl-a".into(), 7), ("tpl-b".into(), 2)].into()
    );
    drop(f.take_reopened());
    let rt = held_runtime(&f);
    (f, rt)
}

fn held_binding(tx: &Transaction<'_>) -> crate::Result<Box<Binding>> {
    let Evidence::Held(binding) = load_binding(tx)? else {
        panic!("expected a held binding in the writer");
    };
    Ok(binding)
}

fn add_later_work(tx: &Transaction<'_>) -> crate::Result<()> {
    tx.execute_batch(
        "INSERT INTO codemode_late_results(custodian,entry,event_id,settled_at)
            VALUES('reserved:broca','{}','local-result',120000);",
    )?;
    enqueue_late_result_wake(
        tx,
        "reserved:broca",
        "local-call",
        "ok",
        "local-result",
        120_000,
    )?;
    tx.execute_batch(
        "INSERT INTO outbox(at,kind,flow_id,body) VALUES(120000,'flow_copy_changed.v1','flow-c','{}');
         INSERT INTO flows(flow_id,created_at,package) VALUES('tpl-local',120000,'templates');
         INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version,seq)
            VALUES('tpl-local','{}','[]',200000,1,2);
         UPDATE template_instances SET seq=8 WHERE flow_id='tpl-a';
         UPDATE template_instances SET seq=3 WHERE flow_id='tpl-b';
         INSERT INTO template_event_outbox(flow_id,seq,event_name,body,retry_at) VALUES
            ('tpl-a',8,'flow_instance_extended','{}',120000),
            ('tpl-b',3,'flow_instance_extended','{}',120000),
            ('tpl-local',2,'flow_instance_created','{}',120000);
         INSERT INTO flow_version_event_sequences(flow_id,version,seq) VALUES('flow-b',2,1);
         INSERT INTO flow_version_event_outbox(flow_id,version,seq,body,retry_at)
            VALUES('flow-b',2,1,'{}',120000);",
    )?;
    Ok(())
}

#[test]
fn restored_approvals_do_not_reuse_the_original_fact_or_event_id() {
    let (_fixture, rt) = copied_store("restored-approval-ids");
    let store = rt.store();
    store
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO flows(flow_id,owner,approved_version,created_at,first_approved_at)
                   VALUES('later','agent_test',1,10,20);
                 INSERT INTO flows(flow_id,owner,package,approved_version,created_at,first_approved_at)
                   VALUES('instance','agent_test','shared',1,10,20);",
            )?;
            for flow in ["later", "instance"] {
                crate::attribution::flow_approved(tx, flow, false, 120_000)?;
                crate::attribution::flow_approved(tx, flow, false, 120_001)?;
            }
            for state in ["active", "revoked"] {
                crate::template_events::enqueue_version(
                    tx,
                    ("flow-b", 1),
                    ("flow", "new-install", &[0; 32]),
                    state,
                    120_000,
                )?;
            }
            Ok(())
        })
        .unwrap();
    store.read(|conn| {
        let page = crate::attribution::read(conn, 100_000, 10)?;
        assert_eq!(page["through"], 120_001);
        assert_eq!(page["facts"].as_array().unwrap().len(), 2);
        let mut stmt = conn.prepare(
            "SELECT fact_id FROM attribution_facts WHERE fact_id LIKE 'basal:flow:%' ORDER BY seq",
        )?;
        let ids = stmt.query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(ids, [
            format!("basal:flow:later:v1:{}", store.store_id()),
            format!("basal:flow:instance:created:{}", store.store_id()),
        ]);
        let mut stmt = conn.prepare(
            "SELECT event_key FROM flow_version_event_outbox WHERE flow_id='flow-b' AND version=1 ORDER BY seq",
        )?;
        let keys = stmt.query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(keys, [1, 2, 29, 120_000, 120_001].map(|seq| format!("flow-b:1:{seq}")));
        Ok(())
    }).unwrap();
}

#[test]
fn retires_only_copied_delivery_rows_and_claim_check_bodies() {
    let (_fixture, rt) = copied_store("retire-queues");
    let store = rt.store();
    store.write(add_later_work).unwrap();
    let failed_rows = || {
        store
            .read(|conn| {
                Ok(conn
                    .prepare("SELECT seq FROM outbox WHERE failed_at IS NOT NULL ORDER BY seq")?
                    .query_map([], |row| row.get::<_, i64>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .unwrap()
    };
    assert_eq!(failed_rows(), [10, 12, 13, 15, 16, 17, 18, 19, 20]);
    assert_eq!(rt.secret_install_wait_next_wake().unwrap(), Some(1));

    let claim_checks = [
        ("flow_instance_rescheduled", "tpl-a:7", true),
        ("flow_version_changed", "flow-b:1:29", true),
        ("flow_instance_created", "tpl-b:2", true),
        ("flow_instance_extended", "tpl-b:3", false),
        ("flow_instance_created", "tpl-local:2", false),
        ("flow_version_changed", "flow-b:2:1", false),
    ];
    let read = |name, key| rt.claim_check_event_body(name, key).unwrap();
    for (name, key, _) in claim_checks {
        assert!(read(name, key).is_some(), "{key}");
    }
    let mut expected = dump_entire_store(store);
    for (table, rows) in &mut expected {
        match table.as_str() {
            "outbox" => rows.retain(|row| {
                matches!(row[0], SqlValue::Integer(10 | 15 | 16 | 20..=25 | 28 | 29))
            }),
            "template_event_outbox" => rows.retain(|row| {
                matches!(
                    (&row[0], &row[1]),
                    (SqlValue::Text(flow), SqlValue::Integer(seq))
                        if matches!((flow.as_str(), *seq), ("tpl-a", 8) | ("tpl-b", 3) | ("tpl-local", 2))
                )
            }),
            "flow_version_event_outbox" => rows.retain(|row| row[0] == SqlValue::Integer(6)),
            _ => {}
        }
    }
    store
        .write(|tx| {
            let binding = held_binding(tx)?;
            retire(tx, &binding)?;
            let changes = tx.total_changes();
            retire(tx, &binding)?;
            assert_eq!(tx.total_changes(), changes, "second call changed rows");
            Ok(())
        })
        .unwrap();
    // Both the quarantined revoke and the previously failed revoke remain,
    // alongside the unrelated kind and the copy that was already published.
    assert_eq!(
        failed_rows(),
        [10, 15, 16, 20],
        "failed delivery rows still visible"
    );
    assert_eq!(rt.secret_install_wait_next_wake().unwrap(), None);
    for (name, key, retired) in claim_checks {
        assert_eq!(read(name, key).is_none(), retired, "{key}");
    }
    let after = dump_entire_store(store);
    for ((table, rows), (expected_table, expected_rows)) in after.iter().zip(&expected) {
        assert_eq!(table, expected_table);
        assert_eq!(rows, expected_rows, "{table}");
    }
    assert_eq!(after.len(), expected.len());
}

#[test]
fn rolls_back_every_queue_on_late_failure() {
    let (_fixture, rt) = copied_store("retire-queues-rollback");
    let store = rt.store();
    store
        .write(|tx| {
            // FAIL preserves earlier changes in the failing statement, so the
            // caller must roll back even the last version payload deletion.
            tx.execute_batch(
                "CREATE TRIGGER fail_queue_retirement AFTER DELETE ON flow_version_event_outbox
                 WHEN NOT EXISTS (SELECT 1 FROM outbox WHERE seq=27)
                   AND NOT EXISTS (SELECT 1 FROM template_event_outbox)
                   AND NOT EXISTS (SELECT 1 FROM flow_version_event_outbox)
                 BEGIN SELECT RAISE(FAIL,'synthetic private trigger text'); END;",
            )?;
            Ok(())
        })
        .unwrap();
    let before = dump_entire_store(store);
    let error = store
        .write(|tx| {
            let binding = held_binding(tx)?;
            retire(tx, &binding)
        })
        .unwrap_err();
    assert_eq!(
        error,
        CoreError::Store("could not retire copied delivery queues".into())
    );
    assert_eq!(dump_entire_store(store), before);
}
