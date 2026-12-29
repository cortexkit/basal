use basal_host::{OpDecl, OpKind, core_identity::CORE_MODULE};
use rusqlite::Connection;
use rusqlite::params;
use rusqlite::types::Value as SqlValue;
use serde_json::{Value, json};

use super::super::release::{Absence, ReleaseDifference, ReleaseGeneration, SelectionState};
use super::super::{EvidenceWrite, HeldAckAction, load_state};
use super::*;
use crate::catalog_consumer::Commit;
use crate::packages::{PackageReconciler, RegistrationIntake};
use crate::restore_at_rest::{Inputs, prepare};
use crate::runtime_authorization_regressions::TestRuntime;
use crate::{RestoreHold, Store};

mod candidates;
mod catch_up;
mod explicit_refusals;
mod finish_local_check;
mod finish_revocations;
mod finish_withdrawals;
mod local_confirmation;
mod ordinary_denials;
mod ready_updates;
mod release_coverage;
mod review;

const INPUTS: Inputs<'static> = Inputs {
    run_id: "copy",
    this_computer: false,
    restored_at_ms: 100,
    read_at_ms: 101,
};
const AGENT: &str = "agent_0123456789abcdef";

fn exec(store: &Store, sql: &str) {
    store.write(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
}

fn root(name: &str, version: u32) -> Root {
    let package = format!("example--{name}");
    Root {
        item_id: format!("@example/{name}"),
        incarnation: format!("inc-{name}"),
        catalog_semver: format!("{version}.0.0"),
        archive_sha256: format!("digest-{name}-{version}"),
        manifest: json!({
            "id": package, "version": version, "state_epoch": version,
            "purpose":"Test a catalog copy.", "explanation":"Reads the agent's own board on a schedule.",
            "changes":"The version returns a different test value.",
            "trigger":{"schedule":{"interval":"1m"}},
            "audience":{"kind":"agent","id":"$self"}, "board_read":["$audience"],
            "ops":[{"module":CORE_MODULE,"op":"board.read"}]
        }).to_string(),
        package,
        version,
        script: format!("return {version};"),
    }
}

fn template_root(name: &str, version: u32) -> Root {
    let mut template = root(name, version);
    let mut manifest: Value = serde_json::from_str(&template.manifest).unwrap();
    manifest["params"] = json!({});
    manifest["template"] = json!({"max_per_agent":10,"max_lifetime":"1d"});
    template.manifest = manifest.to_string();
    template
}

fn catalog_runtime() -> TestRuntime {
    let f = TestRuntime::new();
    f.catalog.add_agent(AGENT);
    f.catalog.set_op(
        CORE_MODULE,
        "board.read",
        OpDecl {
            kind: Some(OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    f
}

fn fixture() -> TestRuntime {
    let f = catalog_runtime();
    let roots = ["a", "b"].map(|name| f.rt.prepare_catalog_root(root(name, 1)).unwrap());
    assert!(matches!(
        f.rt.commit_catalog_generation(0, "copied", &roots, &[])
            .unwrap(),
        Commit::Applied { .. }
    ));
    assert_eq!(
        f.rt.ensure_catalog_instance(
            PackageReconciler::Core,
            "example--a",
            AGENT,
            1,
            Default::default(),
        )
        .unwrap()["state"],
        "ensured"
    );
    exec(
        f.rt.store(),
        &format!(
            "UPDATE catalog_installs SET script='copied script', manifest='{{}}', state_epoch=42,
           op_kinds='[{{\"module\":\"{CORE_MODULE}\",\"op\":\"board.read\",\"kind\":\"unknown\"}}]';
         UPDATE catalog_installs SET revoked_at=99 WHERE package='example--b';
         UPDATE catalog_tool_policies SET policy='classify';
         INSERT INTO catalog_tool_policies VALUES ('example--a',1,'copied','stale','ordinary');
         INSERT INTO outbox(at,kind,flow_id,body) VALUES (9,'run.removed','flow-a','{{}}');"
        ),
    );
    prepare(f.rt.store(), INPUTS).unwrap();
    f
}

fn reply(id: &str, active: bool, roots: &[Root]) -> Value {
    let closure = roots
        .iter()
        .map(|root| {
            json!({
                "kind":"flow", "name":root.item_id,"version":root.catalog_semver,
                "archive_sha256":root.archive_sha256,"manifest_sha256":"verified-by-transport",
                "root":true,"incarnation":root.incarnation
            })
        })
        .collect::<Vec<_>>();
    let target =
        json!({"generation_id":id,"closure":closure,"state":"active","consumers":["basal"]});
    let locks = roots
        .iter()
        .map(|root| {
            json!({
                "name":root.item_id,"incarnation":root.incarnation
            })
        })
        .collect::<Vec<_>>();
    if active {
        json!({"generation":42,"active":target,"ready":[],"locked":locks})
    } else {
        json!({"generation":42,"active":null,"ready":[target],"locked":locks})
    }
}

fn position(store: &Store) -> HeldProgress {
    store.held_catalog_progress().unwrap().unwrap()
}

fn save(store: &Store, expected: &HeldProgress, read: &GenerationEvidence<'_>) {
    store.mark_held_catalog_evidence_unsaved();
    assert!(matches!(
        store
            .record_held_catalog_evidence(expected, read, false)
            .unwrap(),
        EvidenceWrite::Saved { .. }
    ));
}

fn apply(
    rt: &Runtime,
    id: &str,
    active: bool,
    roots: Vec<Root>,
    omissions_held: bool,
) -> (HeldProgress, usize) {
    let before = position(rt.store());
    let value = reply(id, active, &roots);
    let read = GenerationEvidence::decode(&value);
    save(rt.store(), &before, &read);
    let prepared = roots
        .into_iter()
        .map(|root| {
            rt.prepare_held_catalog_root(&before, root)
                .unwrap()
                .unwrap()
        })
        .collect::<Vec<_>>();
    let result = if active {
        rt.commit_held_active_catalog_generation(&before, id, &prepared, &read, omissions_held)
    } else {
        rt.commit_held_catalog_generation(&before, id, &prepared, &read)
    };
    let HeldCommit::Applied {
        position,
        omissions_held,
        ..
    } = result.unwrap()
    else {
        panic!("expected a held commitment");
    };
    assert_eq!(
        position.progress().committed,
        before.progress().committed + 1
    );
    assert_eq!(position.progress().committed_id.as_deref(), Some(id));
    (position, omissions_held)
}

fn rows(conn: &Connection, sql: &str) -> crate::Result<Vec<Vec<SqlValue>>> {
    let mut statement = conn.prepare(sql)?;
    let n = statement.column_count();
    let result = statement
        .query_map([], |row| {
            (0..n).map(|i| row.get::<_, SqlValue>(i)).collect()
        })?
        .collect::<rusqlite::Result<Vec<Vec<SqlValue>>>>()?;
    Ok(result)
}

fn snapshot(store: &Store, include_catalog: bool) -> BTreeMap<String, Vec<Vec<SqlValue>>> {
    store
        .read(|conn| {
            let mut statement =
                conn.prepare("SELECT name FROM sqlite_schema WHERE type='table'")?;
            let names = statement.query_map([], |row| row.get::<_, String>(0))?;
            let mut out = BTreeMap::new();
            for name in names {
                let name = name?;
                let selected = match name.as_str() {
                    "catalog_installs" | "catalog_tool_policies" if !include_catalog => continue,
                    "catalog_generation" if !include_catalog => {
                        "SELECT use_rev,synced_rev,use_dirty FROM catalog_generation".to_owned()
                    }
                    "meta" if !include_catalog => {
                        "SELECT * FROM meta WHERE key<>'restore.catalog'".to_owned()
                    }
                    _ => format!("SELECT * FROM \"{name}\""),
                };
                let mut rows = rows(conn, &selected)?;
                rows.sort_by_cached_key(|row| format!("{row:?}"));
                out.insert(name, rows);
            }
            Ok(out)
        })
        .unwrap()
}

fn assert_selection(store: &Store, id: &str, confirmed: &[&str], withdrawn: &[&str]) {
    store
        .read(|conn| {
            let marker = load_state(conn)?.unwrap().marker;
            let selection = marker.selection.unwrap();
            assert_eq!(selection.id, id);
            assert_eq!(
                selection
                    .pending_withdrawals
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
                withdrawn
            );
            let packages = marker
                .confirmation
                .as_ref()
                .map(|confirmation| {
                    assert_eq!(confirmation.id, id);
                    assert_eq!(confirmation.sequence, selection.sequence);
                    confirmation.packages.keys().map(String::as_str).collect()
                })
                .unwrap_or_else(Vec::new);
            assert_eq!(packages, confirmed);
            Ok(())
        })
        .unwrap();
}

#[test]
fn release_differences_keep_withdrawals_for_packages_installed_during_hold() {
    let f = catalog_runtime();
    let rt = &f.rt;
    let store = rt.store();
    prepare(store, INPUTS).unwrap();
    let differences = || {
        store
            .read(|conn| store.held_catalog_differences(conn, INPUTS.run_id))
            .unwrap()
            .unwrap()
    };
    assert!(differences().entries.is_empty());

    apply(rt, "G", true, vec![root("a", 1)], false);
    assert_selection(store, "G", &["example--a"], &[]);
    let mut installed = differences().entries;
    assert_eq!(installed.len(), 1);
    let installed = installed.pop().unwrap();
    assert_eq!(installed.original, None);
    assert_eq!(
        installed.latest.as_ref().unwrap().identity.package,
        "example--a"
    );
    assert_eq!(installed.absence, None);

    let (removed, _) = apply(rt, "H", true, vec![], false);
    assert_selection(store, "H", &[], &["example--a"]);
    let withdrawn = differences();
    assert_eq!(withdrawn.selection, SelectionState::Selected);
    assert_eq!(
        withdrawn.entries,
        vec![ReleaseDifference {
            package: "example--a".into(),
            original: None,
            latest: None,
            absence: Some(Absence::Withdrawn),
            confirmed: None,
        }]
    );

    save(store, &removed, &GenerationEvidence::default());
    assert_eq!(differences(), withdrawn);

    let (selected, _) = apply(rt, "J", true, vec![root("a", 1)], false);
    assert_selection(store, "J", &["example--a"], &[]);
    assert_eq!(
        differences().entries,
        vec![ReleaseDifference {
            confirmed: Some(ReleaseGeneration {
                id: "J".into(),
                sequence: selected.progress().committed,
            }),
            ..installed
        }]
    );
}

#[test]
fn active_commits_repair_copies_and_advance_without_touching_automation() {
    use crate::restore_at_rest::undo::{ReplacementUse, use_mark_tests as replacement};

    let f = fixture();
    let rt = &f.rt;
    let store = rt.store();
    let mut untouched = snapshot(store, false);
    untouched.remove("undo_use");
    assert_eq!(untouched["catalog_copies"].len(), 1);
    assert_eq!(untouched["flows"].len(), 1);
    assert!(!untouched["outbox"].is_empty());
    replacement::seed_unused(store);

    let (first, _) = apply(rt, "G", true, vec![root("a", 1)], false);
    replacement::assert_use(store, ReplacementUse::Used);
    assert_eq!(first.progress().acked, first.progress().committed);
    assert_selection(store, "G", &["example--a"], &["example--b"]);
    let fixed = root("a", 1);
    store
        .read(|conn| {
            let row: (String, String, i64, String, Option<i64>) = conn.query_row(
                "SELECT script,manifest,state_epoch,op_kinds,revoked_at
             FROM catalog_installs WHERE package='example--a'",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )?;
            assert_eq!(
                row,
                (
                    fixed.script,
                    fixed.manifest,
                    1,
                    format!(r#"[{{"module":"{CORE_MODULE}","op":"board.read","kind":"query"}}]"#),
                    None,
                )
            );
            assert_eq!(
                rows(
                    conn,
                    "SELECT module,op,policy FROM catalog_tool_policies WHERE package='example--a'"
                )?,
                vec![vec![
                    SqlValue::Text(CORE_MODULE.into()),
                    SqlValue::Text("board.read".into()),
                    SqlValue::Text("ordinary".into())
                ]]
            );
            let other: String = conn.query_row(
                "SELECT op_kinds FROM catalog_installs WHERE package='example--b'",
                [],
                |row| row.get(0),
            )?;
            assert!(other.contains("unknown"));
            Ok(())
        })
        .unwrap();

    let unchanged = root("a", 1);
    replacement::seed_unused(store);
    let mut value = reply("H", true, std::slice::from_ref(&unchanged));
    value["active"]["closure"]
        .as_array_mut()
        .unwrap()
        .push(json!({"kind":"skill","name":"unrelated"}));
    let read = GenerationEvidence::decode(&value);
    save(store, &first, &read);
    let prepared = rt
        .prepare_held_catalog_root(&first, unchanged)
        .unwrap()
        .unwrap();
    assert!(prepared.observed.is_none());
    let HeldCommit::Applied {
        position: second, ..
    } = rt
        .commit_held_active_catalog_generation(&first, "H", &[prepared], &read, false)
        .unwrap()
    else {
        panic!("a new active generation with identical flow packages must commit");
    };
    assert_eq!(second.progress().acked, second.progress().committed);
    assert_selection(store, "H", &["example--a"], &["example--b"]);
    replacement::assert_use(store, ReplacementUse::Unused);

    let mut reselected = root("b", 1);
    reselected.archive_sha256 = "new-pin-same-row".into();
    let (ready, _) = apply(rt, "I", false, vec![reselected], false);
    replacement::assert_use(store, ReplacementUse::Used);
    assert_eq!(ready.progress().acked, second.progress().committed);
    assert_selection(store, "I", &[], &[]);
    store
        .read(|conn| {
            let marker = load_state(conn)?.unwrap().marker;
            let package = &marker.selection.as_ref().unwrap().packages["example--b"];
            assert!(marker.identity_denied(conn, package)?);
            assert_eq!(
                marker.denials.iter().next().unwrap().archive_sha256,
                "digest-b-1"
            );
            assert_eq!(
                rows(
                    conn,
                    "SELECT revoked_at FROM catalog_installs WHERE package='example--b'"
                )?,
                vec![vec![SqlValue::Integer(99)]]
            );
            Ok(())
        })
        .unwrap();

    let (empty, omission_count) = apply(rt, "J", true, vec![], true);
    assert_eq!(empty.progress().acked, empty.progress().committed);
    assert_eq!(omission_count, 2);
    assert_selection(store, "J", &[], &[]);

    let (updated, _) = apply(rt, "K", true, vec![root("a", 2)], false);
    assert_eq!(updated.progress().acked, updated.progress().committed);
    assert_selection(store, "K", &["example--a"], &["example--b"]);
    assert_eq!(
        store
            .read(|conn| rows(
                conn,
                "SELECT version FROM catalog_installs WHERE package='example--a' AND installed=1",
            ))
            .unwrap(),
        vec![vec![SqlValue::Integer(2)]]
    );
    let mut after = snapshot(store, false);
    after.remove("undo_use");
    assert_eq!(after, untouched);
}

#[test]
fn copied_metadata_cannot_bypass_observation_or_current_intake() {
    let f = fixture();
    let rt = &f.rt;
    let store = rt.store();
    let expected = position(store);
    let unchanged = snapshot(store, true);

    f.catalog.set_module_missing(CORE_MODULE, true);
    assert!(
        matches!(
            rt.prepare_held_catalog_root(&expected, root("a", 1)),
            Err(Error::Transient(_))
        ),
        "a copied row must not bypass observation when the module is unavailable"
    );
    assert_eq!(snapshot(store, true), unchanged);
    f.catalog.set_module_missing(CORE_MODULE, false);

    let mut changed = root("a", 1);
    changed.script = "return 42;".into();
    assert!(
        matches!(rt.prepare_held_catalog_root(&expected, changed), Err(Error::Content { field, .. }) if field == "version")
    );
    assert_eq!(snapshot(store, true), unchanged);

    let mut older = root("a", 1);
    let mut manifest: Value = serde_json::from_str(&older.manifest).unwrap();
    manifest["ends"] = json!("unsupported");
    older.manifest = manifest.to_string();
    let intake = RegistrationIntake::new(&older.script, &older.manifest).unwrap();
    store
        .write(|tx| {
            tx.execute(
                "UPDATE catalog_installs SET code_hash=?1 WHERE package='example--a'",
                [intake.hash],
            )?;
            Ok(())
        })
        .unwrap();
    let unchanged = snapshot(store, true);
    assert!(
        matches!(rt.prepare_held_catalog_root(&expected, older), Err(Error::Content { field, .. }) if field == "manifest")
    );
    assert_eq!(snapshot(store, true), unchanged);
}

#[test]
fn held_commit_and_settlement_are_guarded_by_durable_progress_and_hold() {
    let f = fixture();
    let rt = &f.rt;
    let store = rt.store();
    let initial = position(store);
    let pending_roots = [root("a", 1)];
    let pending_value = reply("G", false, &pending_roots);
    let pending_read = GenerationEvidence::decode(&pending_value);
    save(store, &initial, &pending_read);
    let [a] = pending_roots;
    let prepared = [rt.prepare_held_catalog_root(&initial, a).unwrap().unwrap()];

    exec(store, "CREATE TRIGGER refuse_marker BEFORE UPDATE OF value ON meta
                 WHEN NEW.key='restore.catalog' BEGIN SELECT RAISE(ABORT, 'marker write blocked'); END");
    let original = snapshot(store, true);
    assert!(
        matches!(rt.commit_held_catalog_generation(&initial, "G", &prepared, &pending_read), Err(Error::Store(error)) if error.to_string().contains("marker write blocked"))
    );
    assert_eq!(snapshot(store, true), original);
    exec(store, "DROP TRIGGER refuse_marker");

    let mut invalid = pending_value.clone();
    invalid["generation"] = json!("unreadable");
    assert!(matches!(
        rt.commit_held_catalog_generation(
            &initial,
            "G",
            &prepared,
            &GenerationEvidence::decode(&invalid)
        ),
        Err(Error::Content { .. })
    ));
    let HeldCommit::Applied {
        position: pending, ..
    } = rt
        .commit_held_catalog_generation(&initial, "G", &prepared, &pending_read)
        .unwrap()
    else {
        panic!("expected a pending held commitment");
    };
    let original = snapshot(store, true);
    assert_eq!(
        store
            .held_catalog_ack_action(&pending, &pending_read)
            .unwrap(),
        HeldAckAction::Send
    );
    invalid = pending_value.clone();
    invalid["locked"][0]["incarnation"] = json!("other");
    assert_eq!(
        store
            .held_catalog_ack_action(&pending, &GenerationEvidence::decode(&invalid))
            .unwrap(),
        HeldAckAction::None
    );
    invalid = pending_value.clone();
    invalid["ready"][0]["closure"][0]["archive_sha256"] = json!("other");
    assert_eq!(
        store
            .held_catalog_ack_action(&pending, &GenerationEvidence::decode(&invalid))
            .unwrap(),
        HeldAckAction::None
    );
    assert_eq!(snapshot(store, true), original);

    let active = reply("G", true, &[root("a", 1)]);
    assert_eq!(
        store
            .held_catalog_ack_action(&pending, &GenerationEvidence::decode(&active))
            .unwrap(),
        HeldAckAction::Settle
    );
    exec(
        store,
        "UPDATE catalog_installs SET installed=0 WHERE package='example--a'",
    );
    let original = snapshot(store, true);
    assert_eq!(
        store
            .held_catalog_ack_action(&pending, &pending_read)
            .unwrap(),
        HeldAckAction::None
    );
    assert_eq!(snapshot(store, true), original);

    // The new ready target is empty, but the omitted copied install still
    // counts as previous. It creates a new debt rather than settling either id.
    let (empty, _) = apply(rt, "H", false, vec![], false);
    assert_eq!(empty.progress().acked, initial.progress().acked);
    let original = snapshot(store, true);
    assert_eq!(
        store.settle_held_catalog_ack(&pending).unwrap(),
        Err(HeldWriteRefusal::Superseded)
    );
    assert!(matches!(
        rt.commit_held_catalog_generation(&initial, "G", &prepared, &pending_read)
            .unwrap(),
        HeldCommit::Refused(HeldWriteRefusal::Superseded)
    ));
    assert_eq!(snapshot(store, true), original);
    assert_eq!(store.settle_held_catalog_ack(&empty).unwrap(), Ok(true));
    assert_eq!(store.settle_held_catalog_ack(&empty).unwrap(), Ok(false));

    prepare(
        store,
        Inputs {
            run_id: "different-run",
            ..INPUTS
        },
    )
    .unwrap();
    let replacement = position(store);
    assert_eq!(replacement.progress().committed, empty.progress().committed);
    // Keep the new sequence and id to exercise the run check independently.
    let old_run = HeldProgress {
        run_id: empty.run_id,
        progress: replacement.progress,
    };
    let original = snapshot(store, true);
    assert!(matches!(
        rt.commit_held_catalog_generation(&old_run, "G", &prepared, &pending_read)
            .unwrap(),
        HeldCommit::Refused(HeldWriteRefusal::Superseded)
    ));
    assert_eq!(
        store.settle_held_catalog_ack(&old_run).unwrap(),
        Err(HeldWriteRefusal::Superseded)
    );
    assert_eq!(snapshot(store, true), original);

    let (last, _) = apply(rt, "G", false, vec![root("a", 1)], false);
    store
        .write(|tx| {
            tx.execute(
                "DELETE FROM meta WHERE key IN ('restore.at_rest', 'restore.local_initialization')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(matches!(store.restore_hold(), RestoreHold::Held(_)));
    let released = snapshot(store, true);
    assert_eq!(
        store.settle_held_catalog_ack(&last).unwrap(),
        Err(HeldWriteRefusal::Unavailable)
    );
    assert_eq!(
        store.held_catalog_ack_action(&last, &pending_read).unwrap(),
        HeldAckAction::Refused(HeldWriteRefusal::Unavailable)
    );
    assert!(matches!(
        rt.commit_held_catalog_generation(&last, "G", &prepared, &pending_read)
            .unwrap(),
        HeldCommit::Refused(HeldWriteRefusal::Unavailable)
    ));
    assert_eq!(snapshot(store, true), released);
}
