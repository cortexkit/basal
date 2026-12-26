use super::*;
use basal_core::codemode::retention::{RETENTION_MS, sweep};

const CUSTODIAN: &str = "reserved:broca";

fn seed_entry(tx: &Transaction<'_>, event: &str, settled_at: i64) -> basal_core::Result<()> {
    let entry = late_results::LateEntry::new(
        late_results::kinds::RESULT,
        "reserved:prefrontal",
        "invoking-scope",
        7,
        CUSTODIAN,
        event,
        event,
        settled_at as u64,
    )
    .with_result(json!(43));
    tx.execute(
        "INSERT INTO codemode_late_results(custodian,entry,event_id,settled_at) VALUES (?1,?2,?3,?4)",
        params![CUSTODIAN, serde_json::to_string(&entry).unwrap(), event, settled_at],
    )?;
    Ok(())
}

fn owe_local_reply(codemode: &Codemode, key: &str) {
    codemode
        .store
        .write(|tx| {
            seed_run(tx, key, false, Some("42"))?;
            seed_carrier(tx, key, key, false, false, None)
        })
        .unwrap();
    codemode.late_lock.lock().unwrap().held.insert(
        CallRecord {
            carrier: CUSTODIAN.into(),
            key: key.into(),
        },
        key.into(),
    );
}

fn feed(store: &Store) -> Vec<(i64, String, bool)> {
    store
        .read(|conn| {
            Ok(conn
                .prepare("SELECT seq,entry,expired FROM codemode_late_results ORDER BY seq")?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

fn saved_through(store: &Store) -> Option<i64> {
    store
        .read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT through_seq FROM codemode_late_acks WHERE custodian=?1",
                    [CUSTODIAN],
                    |row| row.get(0),
                )
                .optional()?)
        })
        .unwrap()
}

#[test]
fn held_late_empty_cursor_and_acks_keep_copied_rows() {
    let f = Fixture::new();
    let staged = f.staged();
    staged.write(|tx| seed_entry(tx, "copied", NOW)).unwrap();
    let copied = feed(&staged);
    let floor = copied[0].0;
    f.prepare(staged);
    let store = f.serving();
    let codemode = f.start(store.clone());
    let broca = route(false);
    let mut other = route(false);
    other.principal = Principal::Reserved {
        module_id: "aft".into(),
    };
    other.bind_identity = BindIdentity::new("aft", "test");
    let before = store.write_transactions_for_test();
    let zero = json!({"provider_incarnation":codemode.incarnation,"seq":0});
    for custodian in [&broca, &other] {
        let empty = codemode.late(custodian, json!({})).unwrap();
        assert_eq!(empty, json!({"entries":[],"cursor":zero,"more":false}));
        assert_eq!(
            codemode
                .late(custodian, json!({"since":empty["cursor"]}))
                .unwrap(),
            empty,
        );
        assert_eq!(
            codemode
                .ack(custodian, json!({"through":empty["cursor"]}))
                .unwrap(),
            json!({})
        );
    }
    assert_eq!(store.write_transactions_for_test(), before);

    owe_local_reply(&codemode, "local");
    let page = codemode.late(&broca, json!({"since":zero})).unwrap();
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    assert_eq!(page["entries"][0]["call_key"], "local");
    assert_eq!(page["cursor"]["seq"], floor + 1);

    let before = store.write_transactions_for_test();
    let at_floor = json!({"provider_incarnation":codemode.incarnation,"seq":floor});
    assert_eq!(
        codemode.ack(&broca, json!({"through":at_floor})).unwrap(),
        json!({})
    );
    assert_eq!(store.write_transactions_for_test(), before);
    assert_eq!(saved_through(&store), None);

    codemode
        .ack(&broca, json!({"through":page["cursor"]}))
        .unwrap();
    assert_eq!(feed(&store), copied);
    assert_eq!(saved_through(&store), Some(floor + 1));
    assert_eq!(
        codemode
            .late(&broca, json!({"since":page["cursor"]}))
            .unwrap(),
        json!({"entries":[],"cursor":page["cursor"],"more":false}),
    );
    codemode.stop().unwrap();
}

#[test]
fn held_late_saved_through_is_not_the_head_and_survives_restart() {
    let f = Fixture::new();
    let staged = f.staged();
    let copied_through = 500;
    staged
        .write(|tx| {
            seed_entry(tx, "already-pruned", NOW)?;
            tx.execute("DELETE FROM codemode_late_results", [])?;
            tx.execute(
                "INSERT INTO codemode_late_acks(custodian,through_seq) VALUES (?1,?2)",
                params![CUSTODIAN, copied_through],
            )?;
            assert_eq!(
                tx.query_row(
                    "SELECT seq FROM sqlite_sequence WHERE name='codemode_late_results'",
                    [],
                    |row| row.get::<_, i64>(0),
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
    f.prepare(staged);

    let store = f.serving();
    let codemode = f.start(store.clone());
    let broca = route(false);
    let empty = codemode.late(&broca, json!({})).unwrap();
    assert_eq!(empty["entries"], json!([]));
    assert_eq!(empty["cursor"]["seq"], 0);
    let copied_cursor = json!({"provider_incarnation":codemode.incarnation,"seq":copied_through});
    assert!(
        codemode
            .late(&broca, json!({"since":copied_cursor}))
            .is_err()
    );
    assert!(
        codemode
            .ack(&broca, json!({"through":copied_cursor}))
            .is_err()
    );

    owe_local_reply(&codemode, "local");
    let page = codemode
        .late(&broca, json!({"since":empty["cursor"]}))
        .unwrap();
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    assert_eq!(page["entries"][0]["call_key"], "local");
    assert_eq!(page["cursor"]["seq"], copied_through + 1);
    codemode.stop().unwrap();
    drop((codemode, store));

    let store = f.serving();
    let codemode = f.start(store.clone());
    let before = store.write_transactions_for_test();
    assert_eq!(
        codemode
            .late(&broca, json!({"since":page["cursor"]}))
            .unwrap_err()
            .code,
        late_results::CURSOR_INCARNATION_CHANGED,
    );
    assert_eq!(
        codemode
            .ack(&broca, json!({"through":page["cursor"]}))
            .unwrap_err()
            .code,
        late_results::CURSOR_INCARNATION_CHANGED,
    );
    let replay = codemode.late(&broca, json!({})).unwrap();
    assert_eq!(store.write_transactions_for_test(), before);
    assert_eq!(replay["entries"], page["entries"]);
    assert_eq!(replay["cursor"]["seq"], page["cursor"]["seq"]);
    assert_ne!(
        replay["cursor"]["provider_incarnation"],
        page["cursor"]["provider_incarnation"]
    );
    assert_eq!(saved_through(&store), Some(copied_through));
    codemode.stop().unwrap();
}

fn publication_state(store: &Store) -> (bool, i64) {
    store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT published,(SELECT COUNT(*) FROM outbox) FROM codemode_tool_calls WHERE call_key='local'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?)
        })
        .unwrap()
}

#[test]
fn held_late_refuses_before_publication_or_due_maintenance() {
    let f = Fixture::new();
    let staged = f.staged();
    staged.write(|tx| seed_entry(tx, "copied", 1)).unwrap();
    let copied = feed(&staged);
    f.prepare(staged);
    let store = f.serving();
    let codemode = f.start(store.clone());
    let broca = route(false);
    owe_local_reply(&codemode, "local");

    f.clock.advance(RETENTION_MS - NOW + 1);
    let before = store.write_transactions_for_test();
    let stale = json!({"provider_incarnation":"previous-start","seq":0});
    // The local reply would make this cursor valid if it were published first.
    let ahead = json!({"provider_incarnation":codemode.incarnation,"seq":copied[0].0 + 1});
    for cursor in [stale, ahead] {
        assert!(codemode.late(&broca, json!({"since":cursor})).is_err());
        assert!(codemode.ack(&broca, json!({"through":cursor})).is_err());
        assert_eq!(store.write_transactions_for_test(), before);
        assert_eq!(feed(&store), copied);
        assert_eq!(saved_through(&store), None);
        assert_eq!(publication_state(&store), (false, 0));
    }

    let page = codemode.late(&broca, json!({})).unwrap();
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    assert_eq!(page["entries"][0]["call_key"], "local");
    assert_eq!(publication_state(&store), (true, 1));
    assert_eq!(saved_through(&store), None);
    let reduced = &feed(&store)[0];
    assert_eq!(reduced.0, copied[0].0);
    assert!(reduced.2);
    let body: Value = serde_json::from_str(&reduced.1).unwrap();
    assert_eq!(body["kind"], "expired");
    assert!(body.get("result").is_none());

    sweep(&store, 7 * RETENTION_MS + 1).unwrap();
    assert_eq!(saved_through(&store), Some(copied[0].0));
    let left = feed(&store);
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].0, copied[0].0 + 1);
    let remaining_wakes = store
        .read(|conn| {
            Ok(
                conn.query_row("SELECT COUNT(*),MIN(kind) FROM outbox", [], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                })?,
            )
        })
        .unwrap();
    assert_eq!(remaining_wakes, (1, "codemode.late_result_ready".into()));
    codemode.stop().unwrap();
}

#[test]
fn held_late_inventory_caps_count_and_trim_only_local_rows() {
    let f = Fixture::new();
    let staged = f.staged();
    staged
        .write(|tx| {
            for n in 0..1001 {
                seed_entry(tx, &format!("copied:{n}"), NOW)?;
            }
            Ok(())
        })
        .unwrap();
    let copied = feed(&staged);
    let floor = copied.last().unwrap().0;
    f.prepare(staged);
    let store = f.serving();
    let codemode = f.start(store.clone());
    store
        .write(|tx| {
            for n in 0..999 {
                seed_entry(tx, &format!("local:{n}"), NOW)?;
            }
            Ok(())
        })
        .unwrap();

    owe_local_reply(&codemode, "local-at-cap");
    codemode.publish().unwrap();
    let all = feed(&store);
    assert_eq!(all.len(), copied.len() + 1000);
    assert_eq!(all[..copied.len()], copied);
    assert_eq!(saved_through(&store), None);

    owe_local_reply(&codemode, "local-over-cap");
    codemode.publish().unwrap();
    let trimmed = feed(&store);
    assert_eq!(trimmed.len(), copied.len() + 1000);
    assert_eq!(trimmed[..copied.len()], copied);
    assert_eq!(trimmed[copied.len()].0, floor + 2);
    assert_eq!(saved_through(&store), Some(floor + 1));
    codemode.stop().unwrap();
}
