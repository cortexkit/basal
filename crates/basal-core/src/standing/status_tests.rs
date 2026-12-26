use std::collections::BTreeMap;

use rusqlite::{Connection, params};
use serde_json::{Value, json};

use super::{History, own_status, package_status};
use crate::{
    CoreError, Result, gate::InstallHold, install_status::holds,
    runtime_authorization_regressions::TestRuntime,
};

fn flow(conn: &Connection, id: &str, package: Option<&str>, version: u8) -> Result<()> {
    conn.execute(
        "INSERT INTO flows(flow_id,created_at,approved_version,package) VALUES (?1,0,?2,?3)",
        params![id, version, package],
    )?;
    Ok(())
}

fn package(
    conn: &Connection,
    name: &str,
    version: u8,
    state: &str,
    held: bool,
    catalog: Option<&str>,
) -> Result<()> {
    let bytes = [version; 32];
    conn.execute(
        "INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
         VALUES (?1,?2,?3,'{}','return 1',0)",
        params![name, version, bytes.as_slice()],
    )?;
    conn.execute(
        "INSERT INTO package_approvals(package,version,code_hash,state,catalog_held,catalog)
         VALUES (?1,?2,?3,?4,?5,?6)",
        params![name, version, bytes.as_slice(), state, held, catalog],
    )?;
    Ok(())
}

fn instance_version(conn: &Connection, flow: &str, version: u8) -> Result<()> {
    conn.execute(
        "INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES (?1,?2,?3)",
        params![flow, version, format!("pin-{flow}-{version}")],
    )?;
    Ok(())
}

fn revoke_instance(conn: &Connection, flow: &str, version: u8) -> Result<()> {
    conn.execute(
        "INSERT INTO instance_revocations(flow_id,version,reason,revoked_at) VALUES (?1,?2,'test',0)",
        params![flow, version],
    )?;
    Ok(())
}

fn damaged_fixture(conn: &Connection, seed: impl FnOnce() -> Result<()>) -> Result<()> {
    conn.pragma_update(None, "ignore_check_constraints", true)?;
    let seeded = seed();
    conn.pragma_update(None, "ignore_check_constraints", false)?;
    seeded
}

fn hash(byte: u8) -> String {
    crate::ids::hex(&[byte; 32])
}

fn unknown() -> Value {
    json!({"state":"unknown","code_hash":null})
}

#[test]
fn holds_of_many_flows_match_the_hold_of_each() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    rt.store()
        .write(|tx| {
            for (package, held, state, catalog) in [
                (
                    "held",
                    true,
                    "approved",
                    Some(r#"{"code":"catalog_unreachable","stale_since_ms":5}"#),
                ),
                ("bare", true, "approved", None),
                ("fresh", false, "approved", Some("{}")),
                ("revoked", true, "revoked", Some("{}")),
                ("malformed", true, "approved", Some("not json")),
            ] {
                let seed = || self::package(tx, package, 1, state, held, catalog);
                if package == "malformed" {
                    damaged_fixture(tx, seed)?;
                } else {
                    seed()?;
                }
                // One instance is revoked; another has no install id for the version.
                for (n, install, revoked) in [(1, true, false), (2, true, true), (3, false, false)]
                {
                    let id = format!("{package}-{n}");
                    flow(tx, &id, Some(package), 1)?;
                    if install {
                        instance_version(tx, &id, 1)?;
                    }
                    if revoked {
                        revoke_instance(tx, &id, 1)?;
                    }
                }
            }
            tx.execute(
                "INSERT INTO flows(flow_id,created_at,approved_version) VALUES ('own',0,1)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let mut flows: Vec<String> = rt
        .store()
        .read(|c| {
            Ok(c.prepare("SELECT flow_id FROM flows")?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap();
    assert_eq!(flows.len(), 16);
    flows.push("held-1".into());
    let each: BTreeMap<_, _> = flows
        .iter()
        .filter_map(|flow| Some((flow.clone(), rt.install_hold(flow, 1)?)))
        .collect();
    assert_eq!(each.keys().collect::<Vec<_>>(), ["bare-1", "held-1"]);
    assert_eq!(
        each["bare-1"],
        InstallHold {
            reason: "catalog_status_stale".into(),
            since_ms: None
        }
    );
    assert_eq!(
        json!(each["held-1"]),
        json!({"reason":"catalog_unreachable","since_ms":5})
    );
    assert!(
        matches!(rt.install_status("malformed-1", Some(1)), Err(CoreError::Corrupt(msg)) if msg.starts_with("catalog status: "))
    );
    assert!(rt.install_hold("malformed-1", 1).is_none());
    let batch = |flows: &[String]| {
        rt.store()
            .read(|c| holds(c, &json!(flows).to_string()))
            .unwrap()
    };
    let retired = rt
        .store()
        .read(|c| retired_holds(c, &json!(flows).to_string()))
        .unwrap();
    assert_eq!(batch(&flows), retired);
    assert_eq!(retired, each);
    assert!(batch(&["held-2".into(), "bare-3".into()]).is_empty());
}

fn retired_holds(conn: &Connection, flows: &str) -> Result<BTreeMap<String, InstallHold>> {
    let mut statement = conn.prepare(
        "SELECT f.flow_id,a.catalog FROM flows f
         JOIN instance_install_ids i ON i.flow_id=f.flow_id AND i.version=f.approved_version
         JOIN package_approvals a ON a.package=f.package AND a.version=f.approved_version
         LEFT JOIN instance_revocations r ON r.flow_id=f.flow_id AND r.version=f.approved_version
         WHERE a.catalog_held AND a.state='approved' AND r.version IS NULL
           AND f.flow_id IN (SELECT value FROM json_each(?1))",
    )?;
    let mut rows = statement.query([flows])?;
    let mut holds = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let text: Option<String> = row.get(1)?;
        if let Ok(catalog) = serde_json::from_str::<Value>(text.as_deref().unwrap_or("null")) {
            holds.insert(
                row.get(0)?,
                InstallHold {
                    reason: catalog["code"]
                        .as_str()
                        .unwrap_or("catalog_status_stale")
                        .into(),
                    since_ms: catalog["stale_since_ms"].as_i64(),
                },
            );
        }
    }
    Ok(holds)
}

#[test]
fn local_flow_status_selects_approved_then_highest_stored_and_maps_cards() {
    let fixture = crate::runtime_authorization_regressions::TestRuntime::new();
    let rt = &fixture.rt;
    rt.store().write(|tx| {
        tx.execute("INSERT INTO flows(flow_id,created_at,approved_version) VALUES ('sample',0,3)", [])?;
        for (version, state, reference, kind) in [
            (1, "superseded", Some("legacy"), None),
            (2, "validated", None, None),
            (3, "approved", Some("policy"), Some("policy")),
            (4, "validated", None, None),
        ] {
            tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,approval_ref,approval_kind,approval_rule,installed_at)
                VALUES ('sample',?1,?2,'{}','return 1','operator',?3,?4,?5,'self',0)",
                params![version, [version as u8; 32].as_slice(), state, reference, kind])?;
        }
        Ok(())
    }).unwrap();
    let status = |version| rt.install_status("sample", version).unwrap();
    let hash = |version| crate::ids::hex(&[version; 32]);
    assert_eq!(
        status(None),
        json!({"state":"active","code_hash":hash(3),"approval":{"kind":"policy","rule":"self"}})
    );
    assert_eq!(
        status(Some(1)),
        json!({"state":"active","code_hash":hash(1),"approval":{"kind":"unknown"}})
    );
    assert_eq!(
        status(Some(2)),
        json!({"state":"pending","code_hash":hash(2)})
    );
    assert_eq!(status(Some(5)), json!({"state":"unknown","code_hash":null}));
    for (card, reason, expected) in [
        ("pending", None, "pending"),
        ("refused", Some("unavailable"), "pending"),
        ("stale", None, "pending"),
        ("withdrawn", None, "pending"),
        ("declined", None, "declined"),
        ("expired", None, "expired"),
        ("rejected", Some("provider_refusal"), "pending"),
        ("rejected", None, "declined"),
    ] {
        rt.store().write(|tx| {
            tx.execute("INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,decided_by,created_at,rejected_reason)
                VALUES ('card','sample',2,?1,'operator','{}',?2,?3,0,?4)
                ON CONFLICT(card_id) DO UPDATE SET state=excluded.state,decided_by=excluded.decided_by,rejected_reason=excluded.rejected_reason",
                params![[2u8; 32].as_slice(), card, (card != "pending").then_some("basal"), reason])?;
            Ok(())
        }).unwrap();
        assert_eq!(
            status(Some(2)),
            json!({"state":expected,"code_hash":hash(2)}),
            "{card} {reason:?}"
        );
    }
    for (state, disposition, reason, expected) in [
        (
            "pending",
            Some("waiting_on_keys"),
            None,
            json!({"state":"pending","waiting_on":"keys","code_hash":hash(2)}),
        ),
        (
            "declined",
            None,
            Some("keys_ended"),
            json!({"state":"declined","reason":"keys_ended","code_hash":hash(2)}),
        ),
    ] {
        rt.store().write(|tx| {
            tx.execute("UPDATE install_cards SET state=?1,disposition=?2,rejected_reason=?3,decided_by=?4 WHERE card_id='card'",
                params![state, disposition, reason, (state != "pending").then_some("basal")])?;
            Ok(())
        }).unwrap();
        assert_eq!(status(Some(2)), expected);
    }
    rt.store()
        .write(|tx| {
            tx.execute_batch(
                "UPDATE installs SET revoked_at=0 WHERE flow_id='sample' AND version=3;
            UPDATE flows SET approved_version=NULL WHERE flow_id='sample';",
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(status(None), json!({"state":"pending","code_hash":hash(4)}));
    assert_eq!(
        status(Some(3)),
        json!({"state":"revoked","code_hash":hash(3)})
    );
}

#[test]
fn own_history_is_typed_but_never_changes_public_status_or_holds() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    let cases = [
        (
            1_u8,
            "superseded",
            Some(10),
            Some("previous"),
            Some(History::Replaced),
        ),
        (
            2,
            "superseded",
            Some(0),
            Some("previous"),
            Some(History::Replaced),
        ),
        (
            3,
            "superseded",
            Some(10),
            Some("basal:superseded"),
            Some(History::Replaced),
        ),
        (
            4,
            "superseded",
            None,
            Some("basal:superseded"),
            Some(History::Unanswered),
        ),
        (
            5,
            "superseded",
            None,
            Some("previous"),
            Some(History::Legacy),
        ),
        (6, "superseded", None, None, Some(History::Legacy)),
        (7, "approved", Some(0), Some("basal:superseded"), None),
    ];
    rt.store().write(|tx| {
        flow(tx, "own", None, 7)?;
        tx.execute("UPDATE flows SET removed=1 WHERE flow_id='own'", [])?;
        for (version, state, time, reference, _) in cases {
            let seed = || {
                tx.execute(
                    "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approved_at,approval_ref)
                     VALUES ('own',?1,?2,'{}','return 1','operator',?3,0,?4,?5)",
                    params![version, [version; 32].as_slice(), state, time, reference],
                )?;
                Ok(())
            };
            if reference.is_none() {
                damaged_fixture(tx, seed)?;
            } else {
                seed()?;
            }
        }
        Ok(())
    }).unwrap();

    for revoked in [false, true] {
        if revoked {
            rt.store()
                .write(|tx| {
                    tx.execute("UPDATE installs SET revoked_at=0 WHERE flow_id='own'", [])?;
                    Ok(())
                })
                .unwrap();
        }
        for (version, _, _, _, history) in cases {
            let row = rt
                .store()
                .read(|c| own_status(c, "own", Some(version.into())))
                .unwrap()
                .unwrap();
            assert_eq!(row.version.history, history, "own version {version}");
            let expected = if revoked {
                json!({"state":"revoked","code_hash":hash(version)})
            } else {
                json!({"state":"active","code_hash":hash(version),"approval":{"kind":"unknown"}})
            };
            assert_eq!(
                rt.install_status("own", Some(version.into())).unwrap(),
                expected
            );
            assert!(rt.install_hold("own", version.into()).is_none());
        }
    }
}

#[test]
fn package_status_orders_versions_and_revocation_wins_over_holds() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    rt.store().write(|tx| {
        for (v, state, held) in [(1, "approved", true), (2, "approved", false), (3, "pending", false), (4, "pending", false)] {
            package(tx, "pkg", v, state, held, None)?;
        }
        tx.execute_batch(
            "UPDATE package_approvals SET approval_kind='policy',approval_rule='persona' WHERE package='pkg' AND version IN (1,2);
             INSERT INTO package_personas(package,version,persona_id,digest,source) VALUES ('pkg',1,'persona','test','{}');
             INSERT INTO package_cards(package,version,card_id,code_hash,author,card,state,decided_by,created_at,rejected_reason,disposition)
             VALUES ('pkg',3,'pkg-pending',zeroblob(32),'operator','{}','pending',NULL,0,NULL,'waiting_on_keys'),
                    ('pkg',4,'pkg-declined',zeroblob(32),'operator','{}','declined','operator',0,'keys_ended',NULL);"
        )?;
        flow(tx, "copy", Some("pkg"), 1)?;
        for v in 1..=4 {
            instance_version(tx, "copy", v)?;
        }
        Ok(())
    }).unwrap();

    let selected = rt
        .store()
        .read(|c| package_status(c, "pkg", Some(1)))
        .unwrap()
        .unwrap();
    assert_eq!(selected.version.history, None);

    let held = json!({"state":"held","code_hash":hash(1),"approval":{"kind":"persona"}});
    let active =
        json!({"state":"active","code_hash":hash(2),"approval":{"kind":"policy","rule":"persona"}});
    let pending = json!({"state":"pending","code_hash":hash(3)});
    let declined = json!({"state":"declined","code_hash":hash(4)});
    assert_eq!(rt.install_status("copy", None).unwrap(), held);
    assert_eq!(rt.install_status("pkg", None).unwrap(), active);
    for id in ["copy", "pkg"] {
        for (v, expected) in [(1, &held), (2, &active), (3, &pending), (4, &declined)] {
            assert_eq!(
                &rt.install_status(id, Some(v)).unwrap(),
                expected,
                "{id} v{v}"
            );
        }
    }

    rt.store()
        .write(|tx| {
            revoke_instance(tx, "copy", 1)?;
            revoke_instance(tx, "copy", 2)
        })
        .unwrap();
    for v in [1, 2] {
        assert_eq!(
            rt.install_status("copy", Some(v.into())).unwrap(),
            json!({"state":"revoked","code_hash":hash(v)})
        );
        assert!(rt.install_hold("copy", v.into()).is_none());
    }
    assert_eq!(rt.install_status("copy", None).unwrap(), declined);
}

fn catalog_card(
    conn: &Connection,
    id: &str,
    version: u8,
    code_hash: &[u8],
    disposition: Option<&str>,
) -> Result<()> {
    conn.execute(
        "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq) VALUES (?1,'shared',?1,'on',1)",
        [id],
    )?;
    conn.execute(
        "INSERT INTO catalog_copy_cards(flow_id,version,attempt,card_id,origin,code_hash,install_id,intent_seq,state,created_at,disposition)
         VALUES (?1,?2,1,?1,'ensure',?3,?1,1,'pending',0,?4)",
        params![id, version, code_hash, disposition],
    )?;
    Ok(())
}

#[test]
fn competing_catalog_cards_and_packages_keep_status_branch_order() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    rt.store().write(|tx| {
        for id in ["shared", "bad-card", "unpinned", "bad-package"] {
            package(tx, id, 1, "approved", false, None)?;
        }
        catalog_card(tx, "shared", 1, &[9; 32], None)?;
        damaged_fixture(tx, || {
            catalog_card(tx, "bad-card", 1, &[9; 2], None)?;
            tx.execute("UPDATE package_approvals SET code_hash=zeroblob(3) WHERE package='bad-package'", [])?;
            Ok(())
        })?;
        flow(tx, "pinned", Some("shared"), 2)?;
        instance_version(tx, "pinned", 2)?;
        catalog_card(tx, "pinned", 2, &[9; 32], Some("waiting_on_keys"))?;
        flow(tx, "unpinned", Some("unpinned"), 1)?;
        catalog_card(tx, "unpinned", 1, &[9; 32], Some("waiting_on_keys"))?;
        Ok(())
    }).unwrap();

    assert_eq!(
        rt.install_status("shared", None).unwrap(),
        json!({"state":"active","code_hash":hash(1),"approval":{"kind":"unknown"}})
    );
    assert_eq!(
        rt.install_status("bad-card", None),
        Err(CoreError::Corrupt("digest of 2 bytes".into()))
    );
    assert_eq!(
        rt.install_status("bad-package", None),
        Err(CoreError::Corrupt("digest of 3 bytes".into()))
    );
    assert_eq!(rt.install_status("pinned", None).unwrap(), unknown());
    assert_eq!(rt.install_status("pinned", Some(2)).unwrap(), unknown());
    let waiting = json!({"state":"pending","waiting_on":"keys","code_hash":hash(9)});
    assert_eq!(rt.install_status("unpinned", None).unwrap(), waiting);
    assert_eq!(rt.install_status("unpinned", Some(1)).unwrap(), waiting);
    assert!(rt.install_hold("unpinned", 1).is_none());

    for (reason, reply_reason) in [
        ("keys_ended", true),
        ("keys_deadline_elapsed", true),
        ("other", false),
    ] {
        rt.store().write(|tx| {
            tx.execute("UPDATE catalog_copy_cards SET state='declined',disposition=NULL,rejected_reason=?1 WHERE flow_id='unpinned'", [reason])?;
            Ok(())
        }).unwrap();
        let expected = if reply_reason {
            json!({"state":"declined","reason":reason,"code_hash":hash(9)})
        } else {
            unknown()
        };
        assert_eq!(rt.install_status("unpinned", None).unwrap(), expected);
    }
}

#[test]
fn presentation_ignores_serving_filters_but_holds_still_require_an_instance_version() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    let catalog = json!({"code":"catalog_unreachable","stale_since_ms":42});
    rt.store().write(|tx| {
        package(tx, "pkg", 1, "approved", true, Some(&catalog.to_string()))?;
        for id in ["removed", "expired", "id-only", "unpinned"] {
            flow(tx, id, Some("pkg"), 1)?;
            if id != "unpinned" {
                instance_version(tx, id, 1)?;
            }
        }
        tx.execute_batch(
            "UPDATE package_approvals SET code_hash=zeroblob(32),install_id='approval-pkg' WHERE package='pkg';
             UPDATE flows SET removed=1 WHERE flow_id='removed';
             INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,incarnation,current_version)
                 VALUES ('expired','{}','[]',0,1,NULL);
             INSERT INTO revoked_install_ids(install_id) VALUES ('approval-pkg'),('pin-id-only-1'),('own-id');
             INSERT INTO flows(flow_id,created_at,approved_version) VALUES ('own',0,1);
             INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approval_ref,install_id)
                 VALUES ('own',1,zeroblob(32),'{}','return 1','operator','approved',0,'ref','own-id');"
        )?;
        Ok(())
    }).unwrap();

    let held =
        json!({"state":"held","code_hash":hash(0),"approval":{"kind":"unknown"},"catalog":catalog});
    let expected_hold = InstallHold {
        reason: "catalog_unreachable".into(),
        since_ms: Some(42),
    };
    for id in ["removed", "expired", "id-only", "pkg"] {
        assert_eq!(rt.install_status(id, None).unwrap(), held, "{id}");
        assert_eq!(rt.install_hold(id, 1), Some(expected_hold.clone()), "{id}");
    }
    assert_eq!(rt.install_status("unpinned", None).unwrap(), unknown());
    assert!(rt.install_hold("unpinned", 1).is_none());
    assert_eq!(
        rt.install_status("own", None).unwrap(),
        json!({"state":"active","code_hash":hash(0),"approval":{"kind":"unknown"}})
    );
    assert!(rt.install_hold("own", 1).is_none());

    let ids = json!(["removed", "expired", "id-only", "unpinned", "own", "pkg"]).to_string();
    let bulk = rt.store().read(|c| holds(c, &ids)).unwrap();
    assert_eq!(bulk, rt.store().read(|c| retired_holds(c, &ids)).unwrap());
    assert_eq!(
        bulk,
        ["removed", "expired", "id-only"]
            .map(|id| (id.into(), expected_hold.clone()))
            .into()
    );
}

#[test]
fn unrelated_rows_add_no_sqlite_steps_to_warmed_status_calls() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    rt.store().write(|tx| {
        package(tx, "target-package", 1, "approved", false, None)?;
        flow(tx, "target-copy", Some("target-package"), 1)?;
        instance_version(tx, "target-copy", 1)?;
        flow(tx, "target-own", None, 1)?;
        tx.execute_batch(
            "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approval_ref)
                 VALUES ('target-own',1,zeroblob(32),'{}','return 1','operator','approved',0,'ref');
             INSERT INTO revoked_install_ids(install_id) VALUES ('pin-revoked-copy-1');"
        )?;
        // An empty revocation index could skip a comparison even for a point lookup.
        flow(tx, "revoked-copy", Some("target-package"), 1)?;
        instance_version(tx, "revoked-copy", 1)?;
        revoke_instance(tx, "revoked-copy", 1)
    }).unwrap();
    let measure = || {
        [
            ("target-copy", "active"),
            ("target-own", "active"),
            ("revoked-copy", "revoked"),
        ]
        .map(|(id, state)| {
            rt.install_status(id, None).unwrap();
            let (reply, count) = rt.store().steps_for_test(|| rt.install_status(id, None));
            assert_eq!(reply.unwrap()["state"], state, "{id}");
            count
        })
    };
    let before = measure();
    assert!(before.into_iter().all(|count| count > 0), "{before:?}");
    rt.store().write(|tx| {
        for n in 1..=200 {
            let id = format!("noise-{n}");
            package(tx, &id, 1, "approved", false, None)?;
            flow(tx, &id, Some(&id), 1)?;
            instance_version(tx, &id, 1)?;
            revoke_instance(tx, &id, 1)?;
            tx.execute("INSERT INTO revoked_install_ids(install_id) VALUES (?1)", [format!("pin-{id}-1")])?;
            tx.execute(
                "INSERT INTO run_snapshots(snapshot_id,flow_id,flow_version,code_hash,script,manifest)
                 VALUES (?1,?2,1,zeroblob(32),'return 1','{}')",
                params![n, id],
            )?;
            tx.execute(
                "INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq)
                 VALUES (?2,?2,1,?1,'t','manual','{}',0,?1,1,'failed',0,'{}',1,0,0,0,1,1,'closed',0,0,?1)",
                params![n, id],
            )?;
        }
        Ok(())
    }).unwrap();
    assert_eq!(measure(), before);
}
