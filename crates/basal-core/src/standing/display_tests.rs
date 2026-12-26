use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use jiff::tz::TimeZone;
use rusqlite::{Connection, params};
use serde_json::json;

use crate::{
    Result, Runtime,
    display::approved_source,
    runtime_authorization_regressions::{TestRuntime, connection},
};

fn manifest(version: u32, name: &str) -> String {
    json!({
        "id": "display-test",
        "version": version,
        "title": format!("Title for {name}"),
        "purpose": "Display test.",
        "trigger": {"schedule": {"interval": "1h"}},
        "display": {"name": [name]},
    })
    .to_string()
}

fn flow(conn: &Connection, id: &str, package: Option<&str>, version: Option<u32>) -> Result<()> {
    conn.execute(
        "INSERT INTO flows(flow_id,created_at,package,approved_version) VALUES (?1,0,?2,?3)",
        params![id, package, version],
    )?;
    Ok(())
}

fn registered(
    conn: &Connection,
    package: &str,
    version: u32,
    state: &str,
    name: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
         VALUES (?1,?2,zeroblob(32),?3,'return 1',0)",
        params![package, version, manifest(version, name)],
    )?;
    conn.execute(
        "INSERT INTO package_approvals(package,version,code_hash,state)
         VALUES (?1,?2,zeroblob(32),?3)",
        params![package, version, state],
    )?;
    Ok(())
}

fn catalog(
    conn: &Connection,
    package: &str,
    version: u32,
    installed: bool,
    name: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO catalog_installs(package,version,code_hash,manifest,script,item_id,incarnation,
             state_epoch,op_kinds,generation,installed)
         VALUES (?1,?2,zeroblob(32),?3,'return 1','item','incarnation',1,'[]',1,?4)",
        params![package, version, manifest(version, name), installed],
    )?;
    Ok(())
}

fn own(conn: &Connection, flow: &str, version: u32, approved: bool, name: &str) -> Result<()> {
    let (state, reference) = if approved {
        ("approved", Some("ref"))
    } else {
        ("validated", None)
    };
    conn.execute(
        "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approval_ref)
         VALUES (?1,?2,zeroblob(32),?3,'return 1','operator',?4,0,?5)",
        params![flow, version, manifest(version, name), state, reference],
    )?;
    Ok(())
}

fn snapshot(conn: &Connection, flow: &str, version: u32, seed: u8, name: &str) -> Result<i64> {
    conn.execute(
        "INSERT INTO run_snapshots(flow_id,flow_version,code_hash,script,manifest)
         VALUES (?1,?2,?3,'return 1',?4)",
        params![
            flow,
            version,
            [seed; 32].as_slice(),
            manifest(version, name)
        ],
    )?;
    Ok(conn.last_insert_rowid())
}

fn assert_source(rt: &Runtime, package: &str, version: Option<u32>, expected: Option<(u32, &str)>) {
    assert_eq!(
        rt.store()
            .read(|c| approved_source(c, package, version))
            .unwrap(),
        expected.map(|(version, name)| manifest(version, name)),
        "{package} {version:?}"
    );
}

fn assert_name(rt: &Runtime, flow: &str, expected: &str) {
    assert_eq!(
        rt.shown_flow_name(flow, &TimeZone::UTC).unwrap(),
        expected,
        "{flow}"
    );
}

#[test]
fn approved_source_prefers_newest_matching_registered_then_exact_catalog() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    rt.store()
        .write(|tx| {
            flow(tx, "copy", Some("shared"), Some(1))?;
            registered(tx, "shared", 1, "approved", "Registered one")?;
            registered(tx, "shared", 2, "approved", "Registered two")?;
            registered(tx, "shared", 3, "pending", "Pending three")?;
            registered(tx, "shared", 4, "declined", "Declined four")?;
            catalog(tx, "shared", 1, false, "Catalog one")?;
            catalog(tx, "shared", 5, true, "Catalog five")?;
            Ok(())
        })
        .unwrap();
    assert_source(rt, "shared", Some(1), Some((2, "Registered two")));
    assert_source(rt, "shared", Some(5), Some((2, "Registered two")));
    assert_source(rt, "shared", None, Some((2, "Registered two")));
    assert_name(rt, "copy", "Registered two");

    for (mismatched, expected) in [(2, (1, "Registered one")), (1, (1, "Catalog one"))] {
        rt.store()
            .write(|tx| {
                tx.execute(
                "UPDATE package_approvals SET code_hash=?1 WHERE package='shared' AND version=?2",
                params![[1_u8; 32].as_slice(), mismatched],
            )?;
                Ok(())
            })
            .unwrap();
        assert_source(rt, "shared", Some(1), Some(expected));
        assert_name(rt, "copy", expected.1);
    }
    assert_source(rt, "shared", Some(2), None);
    assert_source(rt, "shared", None, None);

    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE catalog_installs SET revoked_at=1 WHERE package='shared' AND version=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_source(rt, "shared", Some(1), Some((1, "Catalog one")));
    assert_name(rt, "copy", "Catalog one");
}

#[test]
fn shown_flow_name_keeps_package_and_own_fallback_order() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    rt.store()
        .write(|tx| {
            flow(tx, "pending-copy", Some("pending"), None)?;
            registered(tx, "pending", 1, "pending", "Pending one")?;
            registered(tx, "pending", 2, "pending", "Pending two")?;
            snapshot(tx, "pending-copy", 3, 0, "Pending copy snapshot")?;

            flow(tx, "local", None, Some(1))?;
            own(tx, "local", 1, true, "Own approved one")?;
            own(tx, "local", 2, false, "Own pending two")?;
            flow(tx, "draft", None, None)?;
            own(tx, "draft", 1, false, "Draft one")?;
            own(tx, "draft", 2, false, "Draft two")?;
            snapshot(tx, "draft", 3, 0, "Draft snapshot")?;

            for (flow_id, package) in [("moved-copy", Some("uninstalled")), ("moved-own", None)] {
                flow(tx, flow_id, package, None)?;
                snapshot(
                    tx,
                    flow_id,
                    2,
                    0,
                    &format!("{flow_id} first snapshot of two"),
                )?;
                snapshot(
                    tx,
                    flow_id,
                    2,
                    1,
                    &format!("{flow_id} second snapshot of two"),
                )?;
                snapshot(tx, flow_id, 1, 0, &format!("{flow_id} snapshot of one"))?;
            }
            Ok(())
        })
        .unwrap();
    assert_source(rt, "pending", None, None);
    assert_source(rt, "uninstalled", None, None);
    assert_name(rt, "pending-copy", "Pending two");
    assert_name(rt, "local", "Own approved one");
    assert_name(rt, "draft", "Draft two");
    assert_name(rt, "moved-copy", "moved-copy second snapshot of two");
    assert_name(rt, "moved-own", "moved-own second snapshot of two");
}

#[test]
fn shown_flow_name_ignores_serving_filters() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    let cases = [
        "unpinned",
        "removed",
        "expired",
        "id-only",
        "instance-revoked",
    ];
    rt.store().write(|tx| {
        registered(tx, "registered", 1, "approved", "Registered words")?;
        registered(tx, "registered", 2, "pending", "Registered fallback")?;
        catalog(tx, "catalog", 1, true, "Catalog words")?;
        for source in ["registered", "catalog"] {
            for case in cases {
                let id = format!("{source}-{case}");
                flow(tx, &id, Some(source), Some(1))?;
                let pin = format!("pin-{id}");
                if case != "unpinned" {
                    tx.execute(
                        "INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES (?1,1,?2)",
                        params![id,pin],
                    )?;
                }
                match case {
                    "removed" => tx.execute("UPDATE flows SET removed=1 WHERE flow_id=?1", [&id])?,
                    "expired" => tx.execute(
                        "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version)
                         VALUES (?1,'{}','[]',0,1)",
                        [&id],
                    )?,
                    "id-only" => tx.execute("INSERT INTO revoked_install_ids(install_id) VALUES (?1)", [&pin])?,
                    "instance-revoked" => tx.execute(
                        "INSERT INTO instance_revocations(flow_id,version,reason,revoked_at) VALUES (?1,1,'test',1)",
                        [&id],
                    )?,
                    _ => 0,
                };
            }
        }
        for (flow_id, name) in [("own-null-id", "Own null id"), ("own-id-only", "Own revoked id"), ("own-removed", "Own removed")] {
            flow(tx, flow_id, None, Some(1))?;
            own(tx, flow_id, 1, true, name)?;
            own(tx, flow_id, 2, false, "Own fallback")?;
        }
        tx.execute_batch(
            "UPDATE installs SET install_id='own-approved-id' WHERE flow_id='own-id-only' AND version=1;
             INSERT INTO revoked_install_ids(install_id) VALUES ('own-approved-id');
             UPDATE flows SET removed=1 WHERE flow_id='own-removed';",
        )?;
        Ok(())
    }).unwrap();
    for (source, name) in [
        ("registered", "Registered words"),
        ("catalog", "Catalog words"),
    ] {
        for case in cases {
            assert_name(rt, &format!("{source}-{case}"), name);
        }
    }
    assert_name(rt, "own-null-id", "Own null id");
    assert_name(rt, "own-id-only", "Own revoked id");
    assert_name(rt, "own-removed", "Own removed");
}

#[test]
fn unrelated_rows_add_no_sqlite_steps_to_warmed_approved_source() {
    let mut conn = connection();
    registered(&conn, "both", 2, "approved", "Registered two").unwrap();
    catalog(&conn, "both", 1, true, "Catalog one").unwrap();
    catalog(&conn, "catalog-only", 1, true, "Catalog only").unwrap();
    registered(&conn, "pending-only", 1, "pending", "Pending one").unwrap();
    // Seed both revocation indexes so the baseline doesn't benefit from an empty index.
    conn.execute_batch(
        "INSERT INTO flows(flow_id,created_at,package,approved_version) VALUES ('target',0,'both',1);
         INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES ('target',1,'target-id');
         INSERT INTO instance_revocations(flow_id,version,reason,revoked_at) VALUES ('target',1,'test',1);
         INSERT INTO revoked_install_ids(install_id) VALUES ('target-id');",
    ).unwrap();

    let steps = Arc::new(AtomicU64::new(0));
    let counted = steps.clone();
    conn.progress_handler(
        1,
        Some(move || {
            counted.fetch_add(1, Ordering::Relaxed);
            false
        }),
    )
    .unwrap();
    let measure = || {
        [
            ("both", Some(manifest(2, "Registered two"))),
            ("catalog-only", Some(manifest(1, "Catalog only"))),
            ("pending-only", None),
        ]
        .map(|(package, expected)| {
            approved_source(&conn, package, Some(1)).unwrap();
            steps.store(0, Ordering::Relaxed);
            let source = approved_source(&conn, package, Some(1)).unwrap();
            let count = steps.load(Ordering::Relaxed);
            assert_eq!(source, expected, "{package}");
            count
        })
    };
    let before = measure();
    assert!(before.into_iter().all(|count| count > 0), "{before:?}");

    for n in 1..=200 {
        let id = format!("noise-{n}");
        registered(&conn, &id, 1, "approved", "Other registered").unwrap();
        catalog(&conn, &id, 1, true, "Other Catalog").unwrap();
        flow(&conn, &id, Some(&id), Some(1)).unwrap();
        let snapshot_id = snapshot(&conn, &id, 1, 0, "Other snapshot").unwrap();
        conn.execute(
            "INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,
                 admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,
                 cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq)
             VALUES (?1,?1,1,?2,'t','manual','{}',0,?2,1,'failed',0,'{}',1,0,0,0,1,1,'closed',0,0,?2)",
            params![id,snapshot_id],
        ).unwrap();
        conn.execute(
            "INSERT INTO instance_revocations(flow_id,version,reason,revoked_at) VALUES (?1,1,'test',1)",
            [&id],
        ).unwrap();
        conn.execute(
            "INSERT INTO revoked_install_ids(install_id) VALUES (?1)",
            [&id],
        )
        .unwrap();
    }
    assert_eq!(measure(), before);
}
