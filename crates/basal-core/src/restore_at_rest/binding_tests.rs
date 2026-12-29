use super::{
    Inputs, MARKER_KEY, PlacementIdentity, Store,
    interrupted::tests::{Fixture, dump_entire_store, new_program, rich_fixture},
    prepare, staged_placement_identity,
};
use crate::{CoreError, Durability, codemode::store::insert_run};
use rusqlite::params;
use serde_json::{Value, json};

const R1: Inputs<'static> = Inputs {
    run_id: "r1",
    this_computer: false,
    restored_at_ms: 10_000,
    read_at_ms: 20_000,
};
const R2: Inputs<'static> = Inputs {
    run_id: "r2",
    this_computer: true,
    ..R1
};
const RECORD_KEY: &str = "restore.local_initialization";

fn exec(store: &Store, sql: &str) {
    store.write(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
}

fn exclusions(store: &Store) -> Vec<String> {
    store
        .read(|conn| {
            Ok(conn
                .prepare("SELECT run_id FROM restored_programs ORDER BY run_id")?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

fn text(store: &Store, key: &str) -> String {
    store
        .read(
            |conn| Ok(conn.query_row("SELECT value FROM meta WHERE key=?1", [key], |r| r.get(0))?),
        )
        .unwrap()
}

fn record(store: &Store) -> Value {
    serde_json::from_str(&text(store, RECORD_KEY)).unwrap()
}

pub(super) fn placement_identity(
    store: &Store,
    inputs: Inputs<'_>,
) -> crate::Result<Option<PlacementIdentity>> {
    store.read(|conn| {
        let tx = conn.unchecked_transaction()?;
        staged_placement_identity(&tx, inputs.run_id, inputs.restored_at_ms)
    })
}

fn assert_refusal_without_writes(store: &Store, inputs: Inputs<'_>, message: &str) -> CoreError {
    let before = dump_entire_store(store);
    let writes = store.write_transactions_for_test();
    let error = prepare(store, inputs).unwrap_err();
    assert!(matches!(error, CoreError::Corrupt(_)), "{error}");
    assert!(error.to_string().contains(message), "{error}");
    assert_eq!(store.write_transactions_for_test(), writes);
    assert_eq!(dump_entire_store(store), before);
    error
}

#[test]
fn deleted_evidence_refuses_repeat_and_supersession_without_writes() {
    for (sql, message) in [
        (
            "DELETE FROM meta WHERE key='restore.at_rest'",
            "missing restore.at_rest",
        ),
        (
            "DELETE FROM meta WHERE key='restore.local_initialization'",
            "missing restore.local_initialization",
        ),
        (
            "DELETE FROM restored_programs WHERE run_id='prog-done'",
            "restored_programs does not match",
        ),
        (
            "UPDATE restored_programs SET run_id='substitute' WHERE run_id='prog-done'",
            "restored_programs does not match",
        ),
        (
            "DELETE FROM meta WHERE key IN ('restore.at_rest','restore.local_initialization')",
            "restored_programs exists without",
        ),
    ] {
        let f = rich_fixture("binding-evidence");
        prepare(f.store(), R1).unwrap();
        exec(f.store(), sql);
        assert_refusal_without_writes(f.store(), R1, message);
        assert_refusal_without_writes(f.store(), R2, message);
    }
}

#[test]
fn initialized_identity_must_match_the_persisted_id() {
    let f = Fixture::new("binding-identity");
    prepare(f.store(), R1).unwrap();
    exec(
        f.store(),
        "UPDATE meta SET value=json_set(json_remove(value,'$.placement_id'),
           '$.state','initialized','$.store_id','stale-id') WHERE key='restore.local_initialization'",
    );
    assert_refusal_without_writes(f.store(), R1, "does not match the stored store_id");
    assert_refusal_without_writes(f.store(), R2, "does not match the stored store_id");
}

#[test]
fn staged_identity_is_scoped_and_retry_keeps_it() {
    let f = Fixture::new("placement-identity-retry");
    let store = f.store();
    assert_eq!(placement_identity(store, R1).unwrap(), None);
    assert!(matches!(
        store.read(|conn| staged_placement_identity(conn, R1.run_id, R1.restored_at_ms)),
        Err(CoreError::Invalid(_))
    ));
    let summary = prepare(store, R1).unwrap();
    let identity = placement_identity(store, R1).unwrap().unwrap();
    let original = record(store);
    let id = original["placement_id"].as_str().unwrap();
    assert_eq!(id.len(), 32);
    assert!(id.bytes().all(|b| b"0123456789abcdef".contains(&b)));
    assert!(!format!("{identity:?}").contains(id));
    assert_eq!(placement_identity(store, R2).unwrap(), None);
    assert_eq!(
        placement_identity(
            store,
            Inputs {
                restored_at_ms: R1.restored_at_ms + 1,
                ..R1
            }
        )
        .unwrap(),
        None
    );
    let writes = store.write_transactions_for_test();
    assert_eq!(prepare(store, R1).unwrap(), summary);
    assert_eq!(store.write_transactions_for_test(), writes);
    assert!(record(store) == original);
    assert_eq!(placement_identity(store, R1).unwrap(), Some(identity));
}

#[test]
fn legacy_prepared_marker_is_readable_without_staged_identity() {
    let mut f = Fixture::new("placement-identity-legacy");
    let summary = prepare(f.store(), R1).unwrap();
    exec(
        f.store(),
        "UPDATE meta SET value=json_remove(value,'$.placement_id') WHERE key='restore.local_initialization'",
    );
    let original = record(f.store());
    drop(f.take_reopened());
    let path = f.root().join("core.db");
    let inspected = Store::open(&path, Durability::throwaway()).unwrap();
    assert_eq!(prepare(&inspected, R1).unwrap(), summary);
    assert_eq!(record(&inspected), original);
    assert_eq!(placement_identity(&inspected, R1).unwrap(), None);
    let old_store_id = inspected.store_id().to_owned();
    drop(inspected);
    let first = Store::open_serving(path, Durability::throwaway()).unwrap();
    assert_ne!(first.store_id(), old_store_id);
    assert_eq!(placement_identity(&first, R1).unwrap(), None);
}

#[test]
fn staged_identity_rejects_malformed_and_ambiguous_evidence() {
    let f = Fixture::new("placement-identity-damaged");
    let store = f.store();
    prepare(store, R1).unwrap();
    let saved = record(store);
    let private = "private-malformed-placement-identity";
    let mut damaged = Vec::new();
    for bad in [
        Value::Null,
        json!(123),
        json!(private),
        json!("A".repeat(32)),
        json!("0".repeat(31)),
    ] {
        let mut changed = saved.clone();
        changed["placement_id"] = bad;
        damaged.push(changed.to_string());
    }
    let mut changed = saved.clone();
    changed["store_id"] = json!(store.store_id());
    damaged.push(changed.to_string());
    changed["state"] = json!("initialized");
    damaged.push(changed.to_string());
    damaged.push(format!(
        "{{\"placement_id\":{},{}",
        saved["placement_id"],
        &saved.to_string()[1..]
    ));
    let mut changed = saved;
    changed["marker_digest"] = json!("broken-marker-digest");
    damaged.push(changed.to_string());
    for text in damaged {
        store
            .write(|tx| {
                tx.execute(
                    "UPDATE meta SET value=?1 WHERE key=?2",
                    params![text, RECORD_KEY],
                )?;
                Ok(())
            })
            .unwrap();
        let err = placement_identity(store, R1).unwrap_err();
        assert!(matches!(err, CoreError::Corrupt(_)));
        assert!(!format!("{err:?}").contains(private));
        assert!(!err.to_string().contains(private));
    }
}

#[test]
fn staged_identity_refuses_duplicate_initialization_rows() {
    let f = Fixture::new("placement-identity-duplicate-row");
    prepare(f.store(), R1).unwrap();
    let conn = rusqlite::Connection::open(f.root().join("core.db")).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    tx.execute_batch(
        "ALTER TABLE meta RENAME TO original_meta;
         CREATE TABLE meta AS SELECT * FROM original_meta;
         INSERT INTO meta SELECT * FROM original_meta WHERE key='restore.local_initialization';",
    )
    .unwrap();
    assert!(matches!(
        staged_placement_identity(&tx, R1.run_id, R1.restored_at_ms),
        Err(CoreError::Corrupt(reason)) if reason == "duplicate restore.local_initialization"
    ));
}

#[test]
fn offline_repeat_does_not_absorb_local_program_and_new_restore_keeps_exclusions() {
    let mut f = Fixture::new("binding-repeat");
    f.store().write(|tx| {
        assert!(insert_run(tx, &new_program("run", 1), None)?);
        tx.execute_batch(
            "INSERT INTO codemode_tool_calls(carrier,call_key,run_id,scope,custodian,published,withdrawal)
             VALUES ('carrier','a','run','{}','agent',1,'{}'),('carrier','b','call','{}','agent',0,NULL);
             INSERT INTO codemode_scopes(run_id,request) VALUES ('scope','{}'),('run','{}');
             INSERT INTO codemode_tombstones(run_id,pruned_at) VALUES ('tombstone-only',42);",
        )?;
        Ok(())
    }).unwrap();
    let first = prepare(f.store(), R1).unwrap();
    assert_eq!(exclusions(f.store()), ["call", "run", "scope"]);
    assert_eq!(first.restored_programs_count, 3);
    let framed = b"\x04\0\0\0\0\0\0\0call\x03\0\0\0\0\0\0\0run\x05\0\0\0\0\0\0\0scope";
    assert_eq!(
        first.restored_programs_digest,
        blake3::hash(framed).to_hex().to_string()
    );
    let first_id = placement_identity(f.store(), R1).unwrap().unwrap();
    let expected = json!({
        "run_id": "r1", "state": "not_initialized",
        "marker_digest": blake3::hash(text(f.store(), MARKER_KEY).as_bytes()).to_hex().to_string(),
        "placement_id": first_id.as_str_for_test(),
    });
    assert!(
        record(f.store()) == expected,
        "first initialization record did not match"
    );
    assert_eq!(prepare(f.store(), R1).unwrap(), first);
    assert_eq!(
        placement_identity(f.store(), R1).unwrap().as_ref(),
        Some(&first_id)
    );

    drop(f.take_reopened());
    let serving = Store::open_serving(f.root().join("core.db"), Durability::throwaway()).unwrap();
    serving
        .write(|tx| {
            assert!(insert_run(tx, &new_program("local", 20_000), None)?);
            // Simulate ordinary pruning of the only source for `scope`.
            tx.execute("DELETE FROM codemode_scopes WHERE run_id='scope'", [])?;
            Ok(())
        })
        .unwrap();
    drop(serving);
    f.reopen(99_000);
    let before = dump_entire_store(f.store());
    let writes = f.store().write_transactions_for_test();
    assert_eq!(prepare(f.store(), R1).unwrap(), first);
    assert_eq!(f.store().write_transactions_for_test(), writes);
    assert_eq!(dump_entire_store(f.store()), before);
    assert_eq!(exclusions(f.store()), ["call", "run", "scope"]);
    assert_eq!(placement_identity(f.store(), R1).unwrap(), None);

    let second = prepare(f.store(), R2).unwrap();
    assert_eq!(exclusions(f.store()), ["call", "local", "run", "scope"]);
    assert_eq!(second.restored_programs_count, 4);
    assert!(second.replacement_checks_pending);
    let second_id = placement_identity(f.store(), R2).unwrap().unwrap();
    assert_ne!(first_id, second_id);
    let expected = json!({
        "run_id": "r2", "state": "not_initialized",
        "marker_digest": blake3::hash(text(f.store(), MARKER_KEY).as_bytes()).to_hex().to_string(),
        "placement_id": second_id.as_str_for_test(),
    });
    assert!(
        record(f.store()) == expected,
        "second initialization record did not match"
    );
}

#[test]
fn queue_floors_survive_pruning_and_reserve_the_next_sequence() {
    let f = Fixture::new("binding-floor-pruned");
    exec(f.store(),
        "INSERT INTO outbox(seq,at,kind,flow_id,body) VALUES (9,0,'kind','flow','{}');
         DELETE FROM outbox;
         INSERT INTO codemode_late_acks(custodian,through_seq) VALUES ('agent',19),('agent-2',40);
         INSERT INTO flows(flow_id,owner,created_at) VALUES ('flow','agent',0);
         INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version)
         VALUES ('flow','{}','[]',99999,1);
         INSERT INTO flow_version_event_outbox(position,flow_id,version,seq,body,retry_at) VALUES (2,'flow',1,1,'{}',0);
         INSERT INTO template_event_outbox(flow_id,seq,event_name,body,retry_at)
         VALUES ('flow',4,'flow_instance_created','{}',0);",
    );
    let first = prepare(f.store(), R1).unwrap();
    assert_eq!(first.old_rows_through.outbox, 9);
    assert_eq!(first.old_rows_through.codemode_late_results, 40);
    assert_eq!(first.old_rows_through.flow_version_event_outbox, 2);
    assert_eq!(first.old_rows_through.template_event_outbox["flow"], 4);
    exec(
        f.store(),
        "DELETE FROM codemode_late_acks;
         DELETE FROM flow_version_event_outbox;
         DELETE FROM template_event_outbox;",
    );
    let second = prepare(f.store(), R2).unwrap();
    assert_eq!(second.old_rows_through, first.old_rows_through);

    exec(f.store(),
        "INSERT INTO outbox(at,kind,flow_id,body) VALUES (0,'kind','flow','{}');
         INSERT INTO codemode_late_results(custodian,entry,event_id,settled_at) VALUES ('agent','{}','new',0);",
    );
    let (wake, result): (i64, i64) = f
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT outbox.seq, codemode_late_results.seq FROM outbox, codemode_late_results",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap();
    assert_eq!((wake, result), (10, 41));
}

#[test]
fn raises_existing_allocator_entries_to_the_copied_positions() {
    let f = Fixture::new("binding-floor-existing");
    exec(f.store(),
        "INSERT INTO outbox(seq,at,kind,flow_id,body) VALUES (9,0,'kind','flow','{}');
         INSERT INTO codemode_late_results(seq,custodian,entry,event_id,settled_at) VALUES (40,'agent','{}','old',0);
         UPDATE sqlite_sequence SET seq=2 WHERE name IN ('outbox','codemode_late_results');",
    );
    let first = prepare(f.store(), R1).unwrap();
    assert_eq!(first.old_rows_through.outbox, 9);
    assert_eq!(first.old_rows_through.codemode_late_results, 40);
    let sequence: Vec<(String, i64)> = f.store().read(|c| Ok(c.prepare(
        "SELECT name,seq FROM sqlite_sequence WHERE name IN ('outbox','codemode_late_results') ORDER BY name",
    )?.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<rusqlite::Result<_>>()?)).unwrap();
    assert_eq!(
        sequence,
        [("codemode_late_results".into(), 40), ("outbox".into(), 9)]
    );
}

#[test]
fn refuses_to_prepare_if_a_queue_has_no_higher_position() {
    let f = Fixture::new("binding-floor-exhausted");
    exec(
        f.store(),
        "INSERT INTO codemode_late_acks(custodian,through_seq) VALUES ('agent',9223372036854775807)",
    );
    let before = dump_entire_store(f.store());
    let error = prepare(f.store(), R1).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("codemode_late_results: no higher position left"),
        "{error}"
    );
    assert_eq!(dump_entire_store(f.store()), before);
}

#[test]
fn rejects_bound_markers_when_allocators_are_lower_or_exhausted() {
    let f = rich_fixture("binding-floor-allocator-invalid");
    prepare(f.store(), R1).unwrap();
    exec(
        f.store(),
        "UPDATE sqlite_sequence SET seq=0 WHERE name='outbox'",
    );
    assert_refusal_without_writes(f.store(), R1, "outbox: allocator below restore floor");
    assert_refusal_without_writes(f.store(), R2, "outbox: allocator below restore floor");
    exec(
        f.store(),
        "UPDATE sqlite_sequence SET seq=3 WHERE name='outbox';
         UPDATE sqlite_sequence SET seq=9223372036854775807 WHERE name='codemode_late_results';",
    );
    assert_refusal_without_writes(
        f.store(),
        R1,
        "codemode_late_results: no higher position left",
    );
    assert_refusal_without_writes(
        f.store(),
        R2,
        "codemode_late_results: no higher position left",
    );
}

#[test]
fn marker_binding_covers_exact_bytes_and_every_required_field() {
    let f = Fixture::new("binding-marker");
    prepare(f.store(), R1).unwrap();
    let original = text(f.store(), MARKER_KEY);
    let whitespace = format!(" {original}");
    f.store()
        .write(|tx| {
            tx.execute(
                "UPDATE meta SET value=?1 WHERE key=?2",
                params![whitespace, MARKER_KEY],
            )?;
            Ok(())
        })
        .unwrap();
    assert_refusal_without_writes(
        f.store(),
        R1,
        "restore.local_initialization does not match restore.at_rest",
    );

    // Bind each edited text so its structural or range check must refuse it.
    let malformed = "restore.at_rest: invalid record";
    for (field, message) in [
        ("restored_programs_count", malformed),
        ("restored_programs_digest", malformed),
        ("codemode_late_results", malformed),
        ("version", malformed),
        (
            "outbox",
            "outbox: restore position exceeds SQLite integer range",
        ),
    ] {
        let mut edited: Value = serde_json::from_str(&original).unwrap();
        match field {
            "outbox" => edited["old_rows_through"]["outbox"] = json!(i64::MAX as u64 + 1),
            "version" => edited["version"] = json!("private-summary-value"),
            "codemode_late_results" => {
                edited["old_rows_through"]
                    .as_object_mut()
                    .unwrap()
                    .remove(field)
                    .unwrap();
            }
            _ => {
                edited.as_object_mut().unwrap().remove(field).unwrap();
            }
        }
        let edited = edited.to_string();
        let digest = blake3::hash(edited.as_bytes()).to_hex().to_string();
        f.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE meta SET value=?1 WHERE key=?2",
                    params![edited, MARKER_KEY],
                )?;
                tx.execute(
                    "UPDATE meta SET value=json_set(value,'$.marker_digest',?1) WHERE key=?2",
                    params![digest, RECORD_KEY],
                )?;
                Ok(())
            })
            .unwrap();
        let error = assert_refusal_without_writes(f.store(), R2, message);
        assert_eq!(error, CoreError::Corrupt(message.into()));
    }
}
