use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use rusqlite::{
    Connection, OptionalExtension,
    hooks::{AuthAction, AuthContext, Authorization},
    params,
};
use serde_json::{Value, json};

use super::{MoveProof, UNKNOWN_HASH, movement_approval, withdrawn_code};
use crate::{
    Result, Runtime,
    agent_move::{self, catalog_version_serves, stream},
    runtime_authorization_regressions::{TestRuntime, connection},
};

const AGENT: &str = "agent";
const MATCHING: [u8; 32] = [0x12; 32];
const OTHER: [u8; 32] = [0x34; 32];
const CATALOG: &str = r#"{"id":"template","version":1,"purpose":"Test.","trigger":{"schedule":{"interval":"1h"}},"params":{},"template":{"max_per_agent":10,"max_lifetime":"until_stopped"}}"#;
const PLACE: &str = r#"{"id":"template","version":1,"purpose":"Test.","trigger":{"schedule":{"interval":"1h"}},"fs":{"read":["$params.path"]},"params":{"path":{"type":"path","under":["$projects"]}},"template":{"max_per_agent":10,"max_lifetime":"until_stopped"}}"#;

fn flow(conn: &Connection, id: &str, package: Option<&str>, version: Option<u32>) -> Result<()> {
    conn.execute(
        "INSERT INTO flows(flow_id,created_at,owner,package,approved_version,state,disabled_by)
         VALUES (?1,0,?2,?3,?4,'disabled','move')",
        params![id, AGENT, package, version],
    )?;
    Ok(())
}

fn instance(conn: &Connection, id: &str, version: Option<u32>, expires: i64) -> Result<()> {
    conn.execute(
        "INSERT INTO template_instances(flow_id,params,grant_guards,current_version,expires_at)
         VALUES (?1,'{}','[]',?2,?3)",
        params![id, version, expires],
    )?;
    Ok(())
}

fn waiting(conn: &Connection, id: &str, hash: &[u8; 32]) -> Result<()> {
    conn.execute(
        "INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since)
         VALUES (?1,?2,'cut',1,?3,'{\"state\":\"enabled\"}',0)",
        params![id, AGENT, hash.as_slice()],
    )?;
    Ok(())
}

fn catalog(
    conn: &Connection,
    package: &str,
    version: u32,
    hash: &[u8; 32],
    manifest: &str,
    installed: bool,
) -> Result<()> {
    conn.execute(
        "INSERT INTO catalog_installs(package,version,code_hash,manifest,script,item_id,incarnation,
             state_epoch,op_kinds,generation,installed)
         VALUES (?1,?2,?3,?4,'return 2','item','incarnation',1,'[]',1,?5)",
        params![package, version, hash.as_slice(), manifest, installed],
    )?;
    Ok(())
}

fn registered(
    conn: &Connection,
    package: &str,
    version: u32,
    hash: &[u8; 32],
    manifest: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
         VALUES (?1,?2,?3,?4,'return 1',0)",
        params![package, version, hash.as_slice(), manifest],
    )?;
    Ok(())
}

fn approve(conn: &Connection, package: &str, version: u32, hash: &[u8; 32]) -> Result<()> {
    conn.execute(
        "INSERT INTO package_approvals(package,version,code_hash,state,install_id)
         VALUES (?1,?2,?3,'approved',?1)",
        params![package, version, hash.as_slice()],
    )?;
    Ok(())
}

fn revoke_instance(conn: &Connection, id: &str, version: u32) -> Result<()> {
    conn.execute(
        "INSERT INTO instance_revocations(flow_id,version,reason,revoked_at) VALUES (?1,?2,'test',1)",
        params![id, version],
    )?;
    Ok(())
}

fn own(conn: &Connection, id: &str, hash: &[u8; 32]) -> Result<()> {
    conn.execute(
        "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approval_ref)
         VALUES (?1,1,?2,?3,'return 0',?4,'approved',0,'ref')",
        params![id, hash.as_slice(), CATALOG, AGENT],
    )?;
    Ok(())
}

fn assert_check(rt: &Runtime, id: &str, approved: bool) {
    let report = rt.check_moved_flows(Some(id)).unwrap();
    let (lifted, waiting): (&[&str], &[&str]) = if approved { (&[id], &[]) } else { (&[], &[id]) };
    assert_eq!(report.approved, lifted, "{id}");
    assert_eq!(report.waiting, waiting, "{id}");
    assert_eq!(
        rt.store()
            .read(|c| agent_move::pending(c, Some(id)))
            .unwrap()
            .is_empty(),
        approved,
        "{id}"
    );
}

#[test]
fn catalog_membership_requires_the_exact_template_but_not_its_pin_or_install_flag() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    let cases = [
        ("replaced", MATCHING, true),
        ("unknown", UNKNOWN_HASH, true),
        ("wrong-hash", OTHER, false),
        ("no-instance", MATCHING, false),
        ("no-params", MATCHING, false),
        ("array-params", MATCHING, false),
        ("revoked", MATCHING, false),
        ("instance-revoked", MATCHING, false),
        ("uninstalled", MATCHING, false),
        ("other-version", MATCHING, false),
        ("removed", MATCHING, true),
        ("expired", MATCHING, true),
        ("id-only", MATCHING, true),
        ("older-than-current", MATCHING, true),
    ];
    rt.store().write(|tx| {
        for (id, hash, _) in cases {
            flow(tx, id, Some(id), Some(if id == "other-version" { 2 } else { 1 }))?;
            if id != "no-instance" {
                let current = if id == "older-than-current" { 2 } else { 1 };
                instance(tx, id, Some(current), if id == "expired" { 0 } else { i64::MAX })?;
            }
            let manifest = match id {
                "no-params" => "{}",
                "array-params" => r#"{"params":[]}"#,
                _ => CATALOG,
            };
            catalog(tx, id, 1, &MATCHING, manifest, false)?;
            if id != "uninstalled" {
                catalog(tx, id, 2, &OTHER, CATALOG, true)?;
            }
            match id {
                "revoked" => { tx.execute("UPDATE catalog_installs SET revoked_at=1 WHERE package=?1 AND version=1", [id])?; }
                "instance-revoked" => revoke_instance(tx, id, 1)?,
                "removed" => { tx.execute("UPDATE flows SET removed=1 WHERE flow_id=?1", [id])?; }
                "id-only" => tx.execute_batch(
                    "INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES ('id-only',1,'catalog-pin');
                     INSERT INTO revoked_install_ids(install_id) VALUES ('catalog-pin');",
                )?,
                _ => (),
            }
            waiting(tx, id, &hash)?;
        }
        Ok(())
    }).unwrap();

    for (id, hash, expected) in cases {
        assert_eq!(
            rt.store()
                .read(|c| catalog_version_serves(c, id, 1, &hash))
                .unwrap(),
            expected,
            "{id}"
        );
        assert_check(rt, id, expected);
    }
}

#[test]
fn standalone_catalog_membership_does_not_read_registered_or_decode_the_flow_version() {
    let mut conn = connection();
    for id in ["registered", "damaged"] {
        flow(&conn, id, Some("registered"), Some(1)).unwrap();
        instance(&conn, id, Some(1), i64::MAX).unwrap();
    }
    registered(&conn, "registered", 1, &MATCHING, CATALOG).unwrap();
    approve(&conn, "registered", 1, &MATCHING).unwrap();
    catalog(&conn, "registered", 1, &OTHER, CATALOG, true).unwrap();
    conn.execute(
        "UPDATE flows SET approved_version='damaged' WHERE flow_id='damaged'",
        [],
    )
    .unwrap();
    conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Read {
            table_name: "package_approvals" | "package_versions",
            ..
        } => Authorization::Deny,
        _ => Authorization::Allow,
    }))
    .unwrap();
    for id in ["registered", "damaged", "missing"] {
        assert!(
            !catalog_version_serves(&conn, id, 1, &MATCHING).unwrap(),
            "{id}"
        );
    }
}

#[test]
fn moved_registered_approval_checks_both_hashes_at_the_awaited_version() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    let cases = [
        ("matching", Some(1), MATCHING, MATCHING, MATCHING, true),
        ("other", Some(1), MATCHING, MATCHING, OTHER, false),
        ("unknown", Some(1), MATCHING, MATCHING, UNKNOWN_HASH, false),
        (
            "stored-zero",
            Some(1),
            UNKNOWN_HASH,
            UNKNOWN_HASH,
            UNKNOWN_HASH,
            true,
        ),
        ("newer-match", Some(2), MATCHING, MATCHING, MATCHING, true),
        ("newer-other", Some(2), MATCHING, MATCHING, OTHER, true),
        (
            "newer-unknown",
            Some(2),
            MATCHING,
            MATCHING,
            UNKNOWN_HASH,
            true,
        ),
        (
            "newer-mismatched-approval-match",
            Some(2),
            MATCHING,
            OTHER,
            MATCHING,
            false,
        ),
        (
            "newer-mismatched-approval-other",
            Some(2),
            MATCHING,
            OTHER,
            OTHER,
            false,
        ),
        (
            "newer-mismatched-approval-unknown",
            Some(2),
            MATCHING,
            OTHER,
            UNKNOWN_HASH,
            false,
        ),
        (
            "no-approved-version",
            None,
            MATCHING,
            MATCHING,
            MATCHING,
            false,
        ),
        (
            "mismatched-approval",
            Some(1),
            OTHER,
            MATCHING,
            MATCHING,
            false,
        ),
        ("catalog-fallback", Some(1), OTHER, MATCHING, MATCHING, true),
        (
            "uninstalled-catalog",
            Some(1),
            MATCHING,
            MATCHING,
            MATCHING,
            true,
        ),
        ("revoked", Some(1), MATCHING, MATCHING, MATCHING, false),
        (
            "instance-revoked",
            Some(1),
            MATCHING,
            MATCHING,
            MATCHING,
            false,
        ),
        ("removed", Some(1), MATCHING, MATCHING, MATCHING, true),
        ("expired", Some(1), MATCHING, MATCHING, MATCHING, true),
        ("id-only", Some(1), MATCHING, MATCHING, MATCHING, true),
    ];
    rt.store()
        .write(|tx| {
            for (id, version, stored, approved, awaited, _) in cases {
                flow(tx, id, Some(id), version)?;
                registered(tx, id, version.unwrap_or(1), &stored, CATALOG)?;
                approve(tx, id, version.unwrap_or(1), &approved)?;
                match id {
                    "catalog-fallback" | "uninstalled-catalog" => {
                        instance(tx, id, Some(1), i64::MAX)?;
                        catalog(tx, id, 1, &MATCHING, CATALOG, id == "catalog-fallback")?;
                    }
                    "revoked" => {
                        tx.execute(
                            "UPDATE package_approvals SET state='revoked' WHERE package=?1",
                            [id],
                        )?;
                    }
                    "instance-revoked" => revoke_instance(tx, id, 1)?,
                    "removed" => {
                        tx.execute("UPDATE flows SET removed=1 WHERE flow_id=?1", [id])?;
                    }
                    "expired" => instance(tx, id, Some(1), 0)?,
                    "id-only" => {
                        tx.execute(
                            "INSERT INTO revoked_install_ids(install_id) VALUES (?1)",
                            [id],
                        )?;
                    }
                    _ => (),
                }
                waiting(tx, id, &awaited)?;
            }
            Ok(())
        })
        .unwrap();
    for (id, version, _, _, awaited, expected) in cases {
        let approval = rt
            .store()
            .read(|c| movement_approval(c, id, Some(id), 1, &awaited))
            .unwrap();
        assert_eq!(
            (
                approval.version,
                approval.proof == MoveProof::Approved,
                approval.from_catalog
            ),
            (version.unwrap_or(1), expected, id == "catalog-fallback"),
            "{id}"
        );
        assert_check(rt, id, expected);
    }
}

#[test]
fn moved_ongoing_copy_checks_the_local_limit_even_without_a_source_hash() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    let finite = CATALOG.replace("until_stopped", "30d");
    for (id, hash, proof) in [
        ("known", MATCHING, MoveProof::Approved),
        ("legacy", UNKNOWN_HASH, MoveProof::CheckSettings),
    ] {
        rt.store()
            .write(|tx| {
                flow(tx, id, Some(id), Some(1))?;
                instance(tx, id, Some(1), i64::MAX)?;
                registered(tx, id, 1, &MATCHING, &finite)?;
                approve(tx, id, 1, &MATCHING)?;
                waiting(tx, id, &hash)?;
                assert_eq!(movement_approval(tx, id, Some(id), 1, &hash)?.proof, proof);
                Ok(())
            })
            .unwrap();
        assert_check(rt, id, false);
        let reason = rt
            .store()
            .read(|conn| agent_move::waiting::reason(conn, id))
            .unwrap()
            .unwrap();
        assert_eq!(reason.code, agent_move::waiting::SETTINGS_DONT_FIT);
    }
}

#[test]
fn moved_own_approval_requires_the_awaited_hash_version_and_no_revocation() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    let cases = [
        ("matching", Some(1), MATCHING, MATCHING, true),
        ("other", Some(1), MATCHING, OTHER, false),
        ("unknown", Some(1), MATCHING, UNKNOWN_HASH, false),
        ("stored-zero", Some(1), UNKNOWN_HASH, UNKNOWN_HASH, true),
        ("other-version", Some(2), MATCHING, MATCHING, false),
        ("unapproved", None, MATCHING, MATCHING, false),
        ("revoked", Some(1), MATCHING, MATCHING, false),
        ("id-only", Some(1), MATCHING, MATCHING, true),
        ("removed", Some(1), MATCHING, MATCHING, true),
    ];
    rt.store()
        .write(|tx| {
            for (id, version, stored, awaited, _) in cases {
                flow(tx, id, None, version)?;
                own(tx, id, &stored)?;
                match id {
                    "revoked" => {
                        tx.execute("UPDATE installs SET revoked_at=1 WHERE flow_id=?1", [id])?;
                    }
                    "id-only" => tx.execute_batch(
                        "UPDATE installs SET install_id='own-id' WHERE flow_id='id-only';
                     INSERT INTO revoked_install_ids(install_id) VALUES ('own-id');",
                    )?,
                    "removed" => {
                        tx.execute("UPDATE flows SET removed=1 WHERE flow_id=?1", [id])?;
                    }
                    _ => (),
                }
                waiting(tx, id, &awaited)?;
            }
            Ok(())
        })
        .unwrap();
    for (id, _, _, _, expected) in cases {
        assert_check(rt, id, expected);
    }
}

#[test]
fn catalog_place_setting_controls_the_wait_and_catalog_lift_requests_sync() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    let use_index = || {
        rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT use_rev,use_dirty FROM catalog_generation",
                    [],
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?)),
                )?)
            })
            .unwrap()
    };
    rt.store()
        .write(|tx| {
            for (id, registered_manifest, catalog_manifest) in [
                ("place-in-catalog", CATALOG, PLACE),
                ("place-in-registered", PLACE, CATALOG),
            ] {
                flow(tx, id, Some(id), Some(1))?;
                instance(tx, id, Some(1), i64::MAX)?;
                registered(tx, id, 1, &MATCHING, registered_manifest)?;
                approve(tx, id, 1, &MATCHING)?;
                catalog(tx, id, 1, &MATCHING, catalog_manifest, true)?;
                waiting(tx, id, &MATCHING)?;
            }
            tx.execute("UPDATE catalog_generation SET use_dirty=0", [])?;
            Ok(())
        })
        .unwrap();
    let before = use_index();
    assert!(!before.1);
    assert_check(rt, "place-in-catalog", false);
    assert_eq!(use_index(), before);

    assert_check(rt, "place-in-registered", true);
    assert_eq!(use_index(), (before.0 + 1, true));
}

fn snapshot(conn: &Connection, id: &str, hash: &[u8; 32], script: &str) -> Result<i64> {
    Ok(conn.query_row(
        "INSERT INTO run_snapshots(flow_id,flow_version,code_hash,script,manifest)
         VALUES (?1,1,?2,?3,'{}') RETURNING snapshot_id",
        params![id, hash.as_slice(), script],
        |r| r.get(0),
    )?)
}

fn exported(conn: &Connection) -> Result<stream::Staged> {
    let bytes = agent_move::encode(conn, AGENT, "cut")?.unwrap();
    Ok(stream::decode(&bytes).unwrap())
}

#[test]
fn export_carries_registered_hash_before_catalog_and_the_waited_hash_before_both() {
    let conn = connection();
    for (id, registered_here, catalog_here, waiting_for, expected) in [
        ("both", true, true, None, json!("12".repeat(32))),
        ("only-catalog", false, true, None, json!("34".repeat(32))),
        ("neither", false, false, None, Value::Null),
        (
            "known",
            true,
            true,
            Some([0x56; 32]),
            json!("56".repeat(32)),
        ),
        ("unknown", true, true, Some(UNKNOWN_HASH), Value::Null),
    ] {
        flow(&conn, id, Some(id), Some(1)).unwrap();
        if registered_here {
            // No approval row: export carries the stored bytes, not a serving decision.
            registered(&conn, id, 1, &MATCHING, CATALOG).unwrap();
        }
        if catalog_here {
            catalog(&conn, id, 1, &OTHER, CATALOG, true).unwrap();
        }
        snapshot(&conn, id, &[0x78; 32], "return 3").unwrap();
        if let Some(hash) = waiting_for {
            waiting(&conn, id, &hash).unwrap();
        }
        let staged = exported(&conn).unwrap();
        let row = staged.of_kind("flow").find(|r| r["flow_id"] == id).unwrap();
        assert_eq!(row["package_code_hash"], expected, "{id}");
    }
}

fn retired_withdrawn_sql(
    conn: &Connection,
    flow_id: &str,
) -> Result<Option<(i64, String, String)>> {
    let instance: Option<(Option<String>, i64)> = conn.query_row(
        "SELECT f.package,t.current_version FROM template_instances t JOIN flows f USING(flow_id)
         WHERE t.flow_id=?1 AND f.approved_version IS NULL AND t.current_version IS NOT NULL",
        [flow_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?;
    let Some((package, version)) = instance else {
        return Ok(None);
    };
    Ok(conn
        .query_row(
            "SELECT script,manifest FROM package_versions WHERE package=?1 AND version=?2
         UNION ALL SELECT script,manifest FROM catalog_installs WHERE package=?1 AND version=?2
         UNION ALL SELECT script,manifest FROM run_snapshots WHERE flow_id=?3 AND flow_version=?2
         LIMIT 1",
            params![package, version, flow_id],
            |r| Ok((version, r.get(0)?, r.get(1)?)),
        )
        .optional()?)
}

#[test]
fn export_withdrawn_version_uses_first_code_and_recomputes_its_hash() {
    let conn = connection();
    for (id, approved, current, stored, expected) in [
        ("registered", None, Some(1), (true, true), Some("return 1")),
        ("catalog", None, Some(1), (false, true), Some("return 2")),
        ("snapshot", None, Some(1), (false, false), Some("return 3")),
        ("no-current", None, None, (true, true), None),
        ("still-approved", Some(1), Some(1), (true, true), None),
    ] {
        flow(&conn, id, Some(id), approved).unwrap();
        instance(
            &conn,
            id,
            current,
            if id == "registered" { 0 } else { i64::MAX },
        )
        .unwrap();
        if stored.0 {
            registered(&conn, id, 1, &MATCHING, CATALOG).unwrap();
        }
        if stored.1 {
            catalog(&conn, id, 1, &OTHER, CATALOG, false).unwrap();
        }
        snapshot(&conn, id, &[0x56; 32], "return 3").unwrap();
        snapshot(&conn, id, &[0x78; 32], "return 4").unwrap();

        let old = retired_withdrawn_sql(&conn, id).unwrap();
        let projected = withdrawn_code(&conn, id)
            .unwrap()
            .map(|code| (code.version, code.script, code.manifest));
        assert_eq!(projected, old, "{id}");
        let staged = exported(&conn).unwrap();
        let rows: Vec<_> = staged
            .of_kind("snapshot")
            .filter(|r| r["flow_id"] == id)
            .collect();
        if let Some(script) = expected {
            let manifest = if id == "snapshot" { "{}" } else { CATALOG };
            let hash = stream::hex(&crate::ids::code_hash(script, manifest));
            assert_eq!(rows.len(), 1, "{id}");
            assert_eq!(rows[0]["flow_version"], 1, "{id}");
            assert_eq!(rows[0]["script"], script, "{id}");
            assert_eq!(rows[0]["manifest"], manifest, "{id}");
            assert_eq!(rows[0]["code_hash"], hash, "{id}");
        } else {
            assert!(rows.is_empty(), "{id}");
        }
    }
}

#[test]
fn unrelated_rows_add_no_sqlite_steps_to_warmed_movement_approval() {
    let mut conn = connection();
    flow(&conn, "own", None, Some(1)).unwrap();
    own(&conn, "own", &MATCHING).unwrap();
    for id in ["both", "registered", "revoked"] {
        flow(&conn, id, Some(id), Some(1)).unwrap();
        instance(&conn, id, Some(1), i64::MAX).unwrap();
        registered(&conn, id, 1, &MATCHING, CATALOG).unwrap();
        approve(&conn, id, 1, &MATCHING).unwrap();
        catalog(&conn, id, 1, &MATCHING, CATALOG, id != "registered").unwrap();
    }
    // A nonempty revocation index avoids a cheaper empty-tree lookup.
    revoke_instance(&conn, "revoked", 1).unwrap();
    conn.execute(
        "INSERT INTO revoked_install_ids(install_id) VALUES ('revoked')",
        [],
    )
    .unwrap();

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
            ("own", None, true, false),
            ("both", Some("both"), true, true),
            ("registered", Some("registered"), true, false),
            ("revoked", Some("revoked"), false, false),
        ]
        .map(|(id, package, approved, from_catalog)| {
            movement_approval(&conn, id, package, 1, &MATCHING).unwrap();
            steps.store(0, Ordering::Relaxed);
            let result = movement_approval(&conn, id, package, 1, &MATCHING).unwrap();
            let count = steps.load(Ordering::Relaxed);
            assert_eq!(
                (
                    result.version,
                    result.proof == MoveProof::Approved,
                    result.from_catalog
                ),
                (1, approved, from_catalog),
                "{id}"
            );
            count
        })
    };
    let before = measure();
    assert!(before.into_iter().all(|count| count > 0), "{before:?}");
    for n in 1..=200 {
        let id = format!("noise-{n}");
        flow(&conn, &id, Some(&id), Some(1)).unwrap();
        instance(&conn, &id, Some(1), i64::MAX).unwrap();
        registered(&conn, &id, 1, &MATCHING, CATALOG).unwrap();
        approve(&conn, &id, 1, &MATCHING).unwrap();
        catalog(&conn, &id, 1, &MATCHING, CATALOG, true).unwrap();
        revoke_instance(&conn, &id, 1).unwrap();
        conn.execute(
            "INSERT INTO revoked_install_ids(install_id) VALUES (?1)",
            [&id],
        )
        .unwrap();
        let snap = snapshot(&conn, &id, &MATCHING, "return 3").unwrap();
        conn.execute(
            "INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,
                 admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,
                 cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq)
             VALUES (?1,?1,1,?2,'t','manual','{}',0,?2,1,'failed',0,'{}',1,0,0,0,1,1,'closed',0,0,?2)",
            params![id,snap],
        ).unwrap();
    }
    assert_eq!(measure(), before);
}
