use std::collections::BTreeSet;

use super::*;
use crate::CoreError;
use crate::packages::PackageError;
use crate::restore_at_rest::catalog::DeniedPin;
use crate::restore_at_rest::{FinishDecision, FinishOutcome, finish};

pub(super) fn commit(rt: &Runtime, id: &str, roots: Vec<Root>) -> i64 {
    let expected = rt.catalog_progress().unwrap().committed;
    let prepared = roots
        .into_iter()
        .map(|r| rt.prepare_catalog_root(r).unwrap())
        .collect::<Vec<_>>();
    assert!(matches!(
        rt.commit_catalog_generation(expected, id, &prepared, &[])
            .unwrap(),
        Commit::Applied { .. }
    ));
    let progress = rt.catalog_progress().unwrap();
    assert_eq!(progress.committed, expected + 1);
    assert_eq!(progress.committed_id.as_deref(), Some(id));
    progress.committed
}

fn marker_text(store: &Store) -> String {
    store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT value FROM meta WHERE key='restore.catalog'",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap()
}

fn released() -> TestRuntime {
    let f = catalog_runtime();
    let store = f.rt.store();
    assert!(rows_in_store(store, "SELECT value FROM meta WHERE key='restore.catalog'").is_empty());
    commit(&f.rt, "copied", vec![root("reuse", 1)]);
    // Keep an uninstalled row from before exact pins were recorded.
    exec(
        store,
        "UPDATE catalog_installs SET installed=0, catalog_semver=NULL, archive_sha256=NULL
         WHERE package='example--reuse'",
    );
    assert!(prepare(store, INPUTS).unwrap().held_flow_ids.is_empty());
    let f = f.reopen_serving();
    let rt = &f.rt;
    let store = rt.store();

    apply(rt, "held-first", true, vec![root("withdrawn", 1)], false);
    let (held, _) = apply(rt, "held-current", true, vec![root("control", 1)], false);
    assert_selection(
        store,
        "held-current",
        &["example--control"],
        &["example--withdrawn"],
    );
    let denied = [root("insert", 1), root("reuse", 1), root("not-arrived", 1)];
    let mut read = reply("degraded", true, &denied);
    read["active"]["state"] = json!("degraded");
    read["active"]["error"] = json!({"code":"pinned_revoked"});
    read["active"]["pinned_status"] = json!(
        denied
            .iter()
            .map(|r| { json!({"name":r.item_id, "version":r.catalog_semver, "state":"revoked"}) })
            .collect::<Vec<_>>()
    );
    save(store, &held, &GenerationEvidence::decode(&read));
    store
        .read(|conn| {
            let marker = load_state(conn)?.unwrap().marker;
            assert_eq!(
                marker.denials,
                denied
                    .into_iter()
                    .map(|r| DeniedPin {
                        item_id: r.item_id,
                        catalog_semver: r.catalog_semver,
                        archive_sha256: r.archive_sha256,
                    })
                    .collect::<BTreeSet<_>>()
            );
            assert!(!marker.baseline.contains_key("example--withdrawn"));
            Ok(())
        })
        .unwrap();
    let mut marker: Value = serde_json::from_str(&marker_text(store)).unwrap();
    // The released baseline contains the retained install, not the original
    // backup baseline or the withdrawn package.
    marker["baseline"] = marker["selection"]["packages"].clone();
    marker["settled_versions"] = json!({"example--control":1});
    assert_eq!(
        finish(store, INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    let f = f.reopen_serving();
    assert!(matches!(f.rt.store().restore_hold(), RestoreHold::Absent));
    assert_eq!(
        serde_json::from_str::<Value>(&marker_text(f.rt.store())).unwrap(),
        marker
    );
    f
}

pub(super) fn rows_in_store(store: &Store, sql: &str) -> Vec<Vec<SqlValue>> {
    store.read(|conn| rows(conn, sql)).unwrap()
}

#[test]
fn released_denials_revoke_inserted_and_reused_pins() {
    let f = released();
    let rt = &f.rt;
    let store = rt.store();
    let mut marker: Value = serde_json::from_str(&marker_text(store)).unwrap();
    let matching_rows = || {
        rows_in_store(
            store,
            "SELECT package, installed, catalog_semver, archive_sha256,
                                    revoked_at IS NOT NULL FROM catalog_installs
                             WHERE version=1 AND package IN
                                    ('example--reuse','example--insert','example--not-arrived')
                             ORDER BY package",
        )
    };
    assert_eq!(
        matching_rows(),
        [vec![
            SqlValue::Text("example--reuse".into()),
            SqlValue::Integer(0),
            SqlValue::Null,
            SqlValue::Null,
            SqlValue::Integer(0),
        ]]
    );

    commit(rt, "ordinary-first", vec![root("control", 2)]);
    let sequence = commit(
        rt,
        "ordinary-second",
        vec![root("insert", 1), root("reuse", 1)],
    );
    assert_eq!(
        matching_rows(),
        ["insert", "reuse"].map(|name| vec![
            SqlValue::Text(format!("example--{name}")),
            SqlValue::Integer(1),
            SqlValue::Text("1.0.0".into()),
            SqlValue::Text(format!("digest-{name}-1")),
            SqlValue::Integer(1),
        ])
    );
    let ensure = |package, generation| {
        rt.ensure_catalog_instance(
            PackageReconciler::Core,
            package,
            AGENT,
            generation,
            Default::default(),
        )
    };
    for package in ["example--insert", "example--reuse"] {
        assert!(matches!(
            ensure(package, sequence),
            Err(PackageError::Refused {
                code: "version_revoked",
                ..
            })
        ));
    }
    assert_eq!(
        serde_json::from_str::<Value>(&marker_text(store)).unwrap(),
        marker
    );
    let sequence = commit(rt, "ordinary-later", vec![root("insert", 2)]);
    let served = ensure("example--insert", sequence).unwrap();
    assert_eq!(served["state"], "ensured");
    assert_eq!(served["version"], 2);
    marker["settled_versions"]["example--insert"] = json!(2);
    assert_eq!(
        serde_json::from_str::<Value>(&marker_text(store)).unwrap(),
        marker
    );
}

#[test]
fn unusable_released_marker_prevents_ordinary_commit_without_writes() {
    let f = released();
    let rt = &f.rt;
    let store = rt.store();
    let original = marker_text(store);
    let expected = rt.catalog_progress().unwrap().committed;
    let prepared = rt.prepare_catalog_root(root("new", 1)).unwrap();
    let assert_corrupt = |case: &str, reason: &str| {
        let before = snapshot(store, true);
        let result = rt.commit_catalog_generation(
            expected,
            "unusable",
            std::slice::from_ref(&prepared),
            &[],
        );
        assert!(
            matches!(&result, Err(Error::Store(CoreError::Corrupt(message))) if message.contains(reason)),
            "{case}: {result:?}"
        );
        assert_eq!(snapshot(store, true), before, "{case}");
    };
    let save_marker = |text: &str| {
        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO meta(key,value) VALUES ('restore.catalog',?1)
                     ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    [text],
                )?;
                Ok(())
            })
            .unwrap();
    };
    exec(store, "DELETE FROM meta WHERE key='restore.catalog'");
    assert_corrupt("missing", "missing marker");
    save_marker("{");
    assert_corrupt("malformed", "restore.catalog:");
    for (path, value, reason) in [
        ("/run_id", json!("other"), "different restore run"),
        ("/denials/0/item_id", json!(""), "incomplete denied pin"),
        (
            "/denials/0/catalog_semver",
            json!(""),
            "incomplete denied pin",
        ),
        (
            "/denials/0/archive_sha256",
            json!(""),
            "incomplete denied pin",
        ),
        (
            "/selection/pending_withdrawals",
            json!([""]),
            "invalid pending withdrawal",
        ),
        (
            "/selection/pending_withdrawals",
            json!(["example--control"]),
            "invalid pending withdrawal",
        ),
    ] {
        let mut damaged: Value = serde_json::from_str(&original).unwrap();
        *damaged.pointer_mut(path).unwrap() = value;
        save_marker(&damaged.to_string());
        assert_corrupt(path, reason);
    }
}
