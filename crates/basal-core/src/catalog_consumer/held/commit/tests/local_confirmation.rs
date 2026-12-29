use super::{
    finish_local_check::{check_flags, finish_keep_off},
    ordinary_denials::commit,
    *,
};
use crate::catalog_consumer::Error;
use crate::catalog_consumer::confirmation::{
    ConfirmationCandidate, ConfirmationWrite, ReleasedCatalogPosition,
};
use crate::restore_at_rest::catalog::Marker;
use crate::restore_at_rest::{FinishDecision, FinishOutcome, finish};

fn release(f: TestRuntime) -> TestRuntime {
    let f = f.reopen_serving();
    assert_eq!(
        finish(f.rt.store(), INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    f.reopen_serving()
}

fn waiting(names: &[&str]) -> TestRuntime {
    let f = catalog_runtime();
    commit(
        &f.rt,
        "copied",
        names.iter().map(|name| root(name, 1)).collect(),
    );
    prepare(f.rt.store(), INPUTS).unwrap();
    release(f)
}

fn read_position(rt: &Runtime) -> ReleasedCatalogPosition {
    rt.released_catalog_position().unwrap().unwrap()
}

fn candidates<'a>(
    rt: &Runtime,
    pos: &'a ReleasedCatalogPosition,
    value: &'a Value,
) -> Vec<ConfirmationCandidate<'a>> {
    rt.catalog_confirmation_candidates(pos, &GenerationEvidence::decode(value))
        .unwrap()
        .unwrap()
}

fn condemn(value: &mut Value, pins: &[Root]) {
    value["active"]["state"] = json!("degraded");
    value["active"]["error"] = json!({"code":"pinned_revoked"});
    value["active"]["pinned_status"] = json!(
        pins.iter()
            .map(|pin| {
                json!({"name":pin.item_id,"version":pin.catalog_semver,"state":"revoked"})
            })
            .collect::<Vec<_>>()
    );
}

#[test]
fn local_confirmation_repairs_waiting_bytes_without_progress_or_copy_work() {
    let f = fixture();
    let expected = vec![root("a", 1)];
    let f = f.reopen_serving();
    apply(&f.rt, "same-id", false, vec![root("a", 1)], false);
    finish_keep_off(f.rt.store());
    let f = f.reopen_serving();
    let rt = &f.rt;
    let store = rt.store();
    // Simulate copied bytes that failed local observation, even though their
    // version still binds the hash of the valid archive.
    exec(store, "UPDATE catalog_installs SET script='copied script', manifest='{}',
             state_epoch=42, op_kinds='\"unknown\"', connect_refs='\"copied\"' WHERE package='example--a';
             INSERT OR REPLACE INTO catalog_tool_policies VALUES ('example--a',1,'copied','stale','ordinary');");
    let pos = read_position(rt);
    assert!(pos.awaiting_local_check());
    assert_eq!(pos.progress().committed_id.as_deref(), Some("same-id"));
    let mut value = reply("same-id", true, &expected);
    value["active"]["closure"][0]["connect_ref"] = json!("fresh-connect");
    let read = GenerationEvidence::decode(&value);
    assert!(rt.record_released_catalog_denials(&pos, &read).unwrap());
    let before = snapshot(store, true);
    let untouched = snapshot(store, false);
    let [candidate] = rt
        .catalog_confirmation_candidates(&pos, &read)
        .unwrap()
        .unwrap()
        .try_into()
        .ok()
        .unwrap();
    assert_eq!(candidate.identity().version, 1);
    assert_eq!(candidate.manifest_sha256(), "verified-by-transport");
    let prepared = rt
        .prepare_catalog_confirmation(candidate, root("a", 1))
        .unwrap();
    assert_eq!(snapshot(store, true), before);
    assert_eq!(
        rt.commit_catalog_confirmation(prepared).unwrap(),
        ConfirmationWrite::Confirmed {
            reserved_cards: false
        }
    );
    assert_eq!(rt.catalog_progress().unwrap(), *pos.progress());
    assert_eq!(snapshot(store, false), untouched);
    check_flags(store, &[("a", 1, true, false), ("b", 1, true, true)]);
    store
        .read(|conn| {
            assert_eq!(
                rows(
                    conn,
                    "SELECT script,state_epoch,json_extract(op_kinds,'$[0].kind'),connect_refs,generation
                               FROM catalog_installs WHERE package='example--a'"
                )?,
                [vec![
                    SqlValue::Text("return 1;".into()),
                    SqlValue::Integer(1),
                    SqlValue::Text("query".into()),
                    SqlValue::Text("\"fresh-connect\"".into()),
                    SqlValue::Integer(pos.progress().committed),
                ]]
            );
            assert!(
                rows(
                    conn,
                    "SELECT * FROM catalog_tool_policies WHERE module='copied'"
                )?
                .is_empty()
            );
            Ok(())
        })
        .unwrap();

    let count = || store.write(|tx| Ok(tx.total_changes())).unwrap();
    let before = count();
    assert!(rt.record_released_catalog_denials(&pos, &read).unwrap());
    assert!(
        rt.catalog_confirmation_candidates(&pos, &read)
            .unwrap()
            .unwrap()
            .is_empty()
    );
    assert_eq!(count(), before);
}

#[test]
fn local_confirmation_validates_envelope_and_checks_each_flow_separately() {
    let f = waiting(&["a", "b", "c", "d", "e"]);
    let rt = &f.rt;
    let store = rt.store();
    // Older restored stores need not have committed a Catalog id yet.
    exec(store, "UPDATE catalog_generation SET committed_id=NULL;
                 UPDATE meta SET value=json_set(value, '$.selection', NULL) WHERE key='restore.catalog';");
    let pos = read_position(rt);
    assert_eq!(pos.progress().committed_id, None);
    let active = [
        root("a", 1),
        root("b", 1),
        root("c", 1),
        root("d", 1),
        root("e", 1),
    ];
    let mut value = reply("active", true, &active);
    condemn(&mut value, &[root("e", 1)]);
    let ready = reply(
        "ready",
        false,
        &[Root {
            incarnation: "replacement-a".into(),
            ..root("a", 2)
        }],
    );
    value["ready"] = ready["ready"].clone();
    value["locked"][0] = ready["locked"][0].clone();
    // B is a flow dependency with its own installed row and no lock of its own.
    value["active"]["closure"][1]["root"] = json!(false);
    value["locked"].as_array_mut().unwrap().remove(1);
    let read = GenerationEvidence::decode(&value);
    assert!(rt.record_released_catalog_denials(&pos, &read).unwrap());

    let before = snapshot(store, true);
    for (field, invalid) in [
        ("locked", json!(null)),
        ("generation", json!(null)),
        ("ready", json!([{}, {}])),
    ] {
        let mut bad = value.clone();
        bad[field] = invalid;
        assert!(candidates(rt, &pos, &bad).is_empty());
    }
    let mut bad = value.clone();
    bad["active"]["consumers"] = json!(["other"]);
    assert!(candidates(rt, &pos, &bad).is_empty());
    let mut bad = value.clone();
    bad["active"]["pinned_status"][0]["state"] = json!(null);
    assert!(candidates(rt, &pos, &bad).is_empty());
    let mut bad = value.clone();
    bad["locked"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"@example/a","incarnation":"another"}));
    assert!(candidates(rt, &pos, &bad).is_empty());
    let mut bad = value.clone();
    bad["locked"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"@example/b","incarnation":"another"}));
    assert!(candidates(rt, &pos, &bad).is_empty());
    let mut bad = value.clone();
    let repeated = bad["active"]["closure"][0].clone();
    bad["active"]["closure"]
        .as_array_mut()
        .unwrap()
        .push(repeated);
    assert!(candidates(rt, &pos, &bad).is_empty());

    let mut different = value.clone();
    different["active"]["closure"][1]["archive_sha256"] = json!("unexpected");
    assert!(
        candidates(rt, &pos, &different)
            .iter()
            .all(|candidate| candidate.identity().package != "example--b")
    );

    let [dependency, corrupt, unavailable] = candidates(rt, &pos, &value).try_into().ok().unwrap();
    assert_eq!(dependency.identity().package, "example--b");
    assert_eq!(corrupt.identity().package, "example--c");
    assert_eq!(unavailable.identity().package, "example--d");
    let wrong = Root {
        script: "return 57;".into(),
        ..root("c", 1)
    };
    assert!(matches!(rt.prepare_catalog_confirmation(corrupt, wrong),
        Err(Error::Content { field, reason }) if field == "version" && reason == "this version already has different bytes"
    ));
    assert_eq!(snapshot(store, true), before);
    let prepared = rt
        .prepare_catalog_confirmation(dependency, root("b", 1))
        .unwrap();
    assert_eq!(
        rt.commit_catalog_confirmation(prepared).unwrap(),
        ConfirmationWrite::Confirmed {
            reserved_cards: false
        }
    );
    check_flags(
        store,
        &[
            ("a", 1, true, true),
            ("b", 1, true, false),
            ("c", 1, true, true),
            ("d", 1, true, true),
            ("e", 1, true, true),
        ],
    );
    assert_eq!(rt.catalog_progress().unwrap(), *pos.progress());
}

#[test]
fn local_confirmation_aborts_stale_positions_and_rows_without_repairing() {
    let f = waiting(&["a"]);
    let rt = &f.rt;
    let store = rt.store();
    let value = reply("copied", true, &[root("a", 1)]);
    let prepare_a = |pos| {
        let [candidate] = candidates(rt, pos, &value).try_into().ok().unwrap();
        rt.prepare_catalog_confirmation(candidate, root("a", 1))
            .unwrap()
    };
    let pos = read_position(rt);
    let prepared = prepare_a(&pos);
    commit(rt, "next", vec![root("unrelated", 1)]);
    let before = snapshot(store, true);
    assert_eq!(
        rt.commit_catalog_confirmation(prepared).unwrap(),
        ConfirmationWrite::Stale
    );
    assert!(
        rt.catalog_confirmation_candidates(&pos, &GenerationEvidence::decode(&value))
            .unwrap()
            .is_none()
    );
    assert_eq!(snapshot(store, true), before);

    let pos = read_position(rt);
    let prepared = prepare_a(&pos);
    // The local generation of the row is checked as well as the commit position.
    exec(
        store,
        "UPDATE catalog_installs SET generation=generation+1 WHERE package='example--a'",
    );
    let before = snapshot(store, true);
    assert_eq!(
        rt.commit_catalog_confirmation(prepared).unwrap(),
        ConfirmationWrite::Stale
    );
    assert_eq!(snapshot(store, true), before);

    let prepared = prepare_a(&pos);
    exec(
        store,
        "UPDATE catalog_installs SET installed=0 WHERE package='example--a'",
    );
    let before = snapshot(store, true);
    assert_eq!(
        rt.commit_catalog_confirmation(prepared).unwrap(),
        ConfirmationWrite::Stale
    );
    assert_eq!(snapshot(store, true), before);

    exec(
        store,
        "UPDATE catalog_installs SET installed=1 WHERE package='example--a'",
    );
    let prepared = prepare_a(&pos);
    crate::restore_at_rest::prepare(
        store,
        Inputs {
            run_id: "second-backup",
            ..INPUTS
        },
    )
    .unwrap();
    let before = snapshot(store, true);
    assert_eq!(
        rt.commit_catalog_confirmation(prepared).unwrap(),
        ConfirmationWrite::Stale
    );
    let mut negative = value;
    condemn(&mut negative, &[root("a", 1)]);
    assert!(
        !rt.record_released_catalog_denials(&pos, &GenerationEvidence::decode(&negative))
            .unwrap()
    );
    assert_eq!(snapshot(store, true), before);
}

#[test]
fn local_confirmation_preserves_denials_but_refuses_a_damaged_release_cutoff() {
    let f = waiting(&["a", "b"]);
    let rt = &f.rt;
    let store = rt.store();
    exec(
        store,
        "UPDATE meta SET value=json_set(value, '$.preparation_sequence', -1)
         WHERE key='restore.catalog'",
    );
    let position = read_position(rt);
    let mut value = reply("copied", true, &[root("a", 1), root("b", 1)]);
    condemn(&mut value, &[root("a", 1)]);
    let read = GenerationEvidence::decode(&value);
    assert!(
        rt.record_released_catalog_denials(&position, &read)
            .unwrap()
    );
    assert!(matches!(
        rt.catalog_confirmation_candidates(&position, &read),
        Err(crate::CoreError::Corrupt(_))
    ));
    store
        .read(|conn| {
            assert_eq!(
                rows(
                    conn,
                    "SELECT revoked_at IS NOT NULL, awaiting_local_check
                     FROM catalog_installs ORDER BY package"
                )?,
                [1, 0].map(|revoked| vec![SqlValue::Integer(revoked), SqlValue::Integer(1)])
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn local_confirmation_denials_survive_failed_repair_stale_position_and_reopen() {
    let f = waiting(&["a", "legacy", "other"]);
    let rt = &f.rt;
    let store = rt.store();
    let pos = read_position(rt);
    let absent = root("denied-before-arrival", 1);
    let negative_pins = [root("a", 1), root("legacy", 1), absent];
    let mut negative = reply("next", true, &negative_pins);
    condemn(&mut negative, &negative_pins);
    negative["locked"] = json!(false);
    negative["ready"] = json!({});
    negative["active"]["consumers"] = json!(false);
    let read = GenerationEvidence::decode(&negative);

    let sequence = commit(rt, "next", vec![root("legacy", 1)]);
    exec(
        store,
        "UPDATE catalog_installs SET archive_sha256=NULL, catalog_semver=NULL
                 WHERE package='example--legacy';
                 CREATE TRIGGER reject_denials BEFORE UPDATE ON meta WHEN NEW.key='restore.catalog'
                 BEGIN SELECT RAISE(ABORT, 'denial write failed'); END;",
    );
    let before = snapshot(store, true);
    assert!(rt.record_released_catalog_denials(&pos, &read).is_err());
    assert_eq!(snapshot(store, true), before);
    exec(store, "DROP TRIGGER reject_denials");

    assert!(
        rt.record_released_catalog_denials(&pos, &read.denials_only())
            .unwrap()
    );
    let replay = || {
        rt.record_released_catalog_denials(&pos, &GenerationEvidence::decode(&negative))
            .unwrap()
    };
    let count = || store.write(|tx| Ok(tx.total_changes())).unwrap();
    let before = count();
    assert!(replay());
    assert_eq!(count(), before);

    let current = read_position(rt);
    let value = reply("next", true, &[root("other", 1)]);
    let [candidate] = candidates(rt, &current, &value).try_into().ok().unwrap();
    let prepared = rt
        .prepare_catalog_confirmation(candidate, root("other", 1))
        .unwrap();
    exec(store, "UPDATE catalog_installs SET script='copied' WHERE package='example--other';
                 CREATE TRIGGER reject_clear BEFORE UPDATE OF awaiting_local_check ON catalog_installs
                 WHEN NEW.awaiting_local_check=0 BEGIN SELECT RAISE(ABORT, 'clear failed'); END;");
    let before = snapshot(store, true);
    assert!(rt.commit_catalog_confirmation(prepared).is_err());
    assert_eq!(snapshot(store, true), before);
    exec(store, "DROP TRIGGER reject_clear");

    let [candidate] = candidates(rt, &current, &value).try_into().ok().unwrap();
    let prepared = rt
        .prepare_catalog_confirmation(candidate, root("other", 1))
        .unwrap();
    let mut late = value.clone();
    condemn(&mut late, &[root("other", 1)]);
    assert!(
        rt.record_released_catalog_denials(&current, &GenerationEvidence::decode(&late))
            .unwrap()
    );
    let before = snapshot(store, true);
    assert_eq!(
        rt.commit_catalog_confirmation(prepared).unwrap(),
        ConfirmationWrite::Stale
    );
    assert_eq!(snapshot(store, true), before);

    let f = f.reopen_serving();
    let rt = &f.rt;
    assert_eq!(rt.catalog_progress().unwrap().committed, sequence);
    commit(rt, "after-reopen", vec![root("denied-before-arrival", 1)]);
    rt.store()
        .read(|conn| {
            assert_eq!(
                rows(
                    conn,
                    "SELECT package,revoked_at IS NOT NULL FROM catalog_installs ORDER BY package"
                )?,
                [
                    ("a", 1),
                    ("denied-before-arrival", 1),
                    ("legacy", 0),
                    ("other", 1)
                ]
                .map(|(name, revoked)| vec![
                    SqlValue::Text(format!("example--{name}")),
                    SqlValue::Integer(revoked)
                ])
            );
            let tx = conn.unchecked_transaction()?;
            let marker = Marker::load_released(&tx)?.unwrap();
            assert_eq!(marker.denials.len(), 4);
            Ok(())
        })
        .unwrap();
}
