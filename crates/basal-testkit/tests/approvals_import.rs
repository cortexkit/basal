mod common;

use basal_core::Runtime;
use basal_core::approvals_import::{Backoff, Outcome};
use basal_core::packages::CatalogPinState;
use basal_host::approvals_export::{ExportError, OP};
use basal_host::transport::{Transport, WireError};
use basal_testkit::harness::{World, test_manifest};
use common::{query_i64, runtime, sql};
use rusqlite::params;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::sync::{Mutex, mpsc};
use std::time::Duration;

const HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

struct Export<'a> {
    rt: &'a Runtime,
    pages: Mutex<VecDeque<(Value, Result<Value, WireError>)>>,
}

impl Transport for Export<'_> {
    fn catalog(&self) -> Result<Value, WireError> {
        unreachable!()
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        unreachable!()
    }
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        assert_eq!((module, op), ("prefrontal", OP));
        let (done, check) = mpsc::channel();
        let rt = self.rt.clone();
        let writer = std::thread::spawn(move || {
            let locked = rt.store().write(|_| Ok(())).is_ok();
            let _ = done.send(locked);
        });
        assert_eq!(
            check.recv_timeout(Duration::from_secs(5)),
            Ok(true),
            "export held the writer"
        );
        writer.join().unwrap();
        let (expected, reply) = self
            .pages
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected export call");
        assert_eq!(params, expected);
        reply
    }
}

fn policy() -> Value {
    json!({"kind":"install_policy", "self":"ask", "workspace":"allow", "net_hosts":["example.com"]})
}

fn record(id: &str, v: u32, state: &str, install_id: Option<&str>, approval: Value) -> Value {
    json!({"kind":"flow","flow_id":id,"version":v,"code_hash":HASH,"install_id":install_id,
        "state":state,"approval":approval,"author":{"kind":"agent","agent_id":"ALF"},
        "audience":{"kind":"agent","id":"ALF"},"attempt":null})
}

fn package(id: &str, v: u32, state: &str, install_id: &str, approval: Value) -> Value {
    json!({"kind":"package","package_id":id,"version":v,"code_hash":HASH,"install_id":install_id,
        "state":state,"approval":approval,"attempt":4,"hold":false,"catalog":null,
        "catalog_values":{"name":id,"version":"1.0"},"catalog_observed_at_ms":400})
}

fn export(
    rt: &Runtime,
    pages: impl IntoIterator<Item = (Value, Result<Value, WireError>)>,
) -> Outcome {
    let stand_in = Export {
        rt,
        pages: Mutex::new(pages.into_iter().collect()),
    };
    let result = rt.import_approvals(&stand_in).unwrap();
    assert!(
        stand_in.pages.lock().unwrap().is_empty(),
        "not all pages read"
    );
    result
}

fn one(rt: &Runtime, records: Vec<Value>) -> Outcome {
    export(
        rt,
        [(
            json!({"limit":200}),
            Ok(json!({"records":records,"next":null})),
        )],
    )
}

fn pending(rt: &Runtime) {
    sql(rt, "DELETE FROM meta WHERE key='approvals_import_done'");
}

fn add_flow(rt: &Runtime, id: &str, v: u32, state: &str, identity: Option<&str>, manifest: &Value) {
    let mut manifest = manifest.clone();
    manifest["id"] = json!(id);
    manifest["version"] = json!(v);
    rt.store().write(|tx| {
        tx.execute("INSERT INTO flows(flow_id,owner,created_at) VALUES(?1,'ALF',1) ON CONFLICT DO NOTHING", [id])?;
        if state == "approved" {
            tx.execute("UPDATE flows SET approved_version=?2 WHERE flow_id=?1", params![id,v])?;
        }
        tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,
            approval_ref,approval_kind,approved_at,install_id)
            VALUES(?1,?2,zeroblob(32),?3,'return 1;','ALF',?4,1,?5,?6,?7,?8)",
            params![id,v,manifest.to_string(),state,(state!="validated").then_some("legacy"),
                (state!="validated").then_some("unknown"),(state!="validated").then_some(2),identity])?;
        Ok(())
    }).unwrap();
}

const ADD_CARDS: &str = "INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at,attempt,install_id,retry_at)
    SELECT flow_id || ':' || version,flow_id,version,code_hash,author,'{}','pending',1,2,install_id,1
    FROM installs WHERE state='validated' AND revoked_at IS NULL";

fn cell(rt: &Runtime, statement: &str) -> String {
    rt.store()
        .read(|c| Ok(c.query_row(statement, [], |r| r.get(0))?))
        .unwrap()
}

fn has_finding(rt: &Runtime, id: &str, version: u32, code: &str) -> bool {
    rt.approvals_import_diagnostics()
        .unwrap()
        .findings
        .iter()
        .any(|f| f.id == id && f.version == version && f.code == code)
}

#[test]
fn import_reads_all_pages_outside_the_writer_and_failed_pages_do_not_commit() {
    let world = World::new("approvals-atomic");
    let rt = runtime(&world);
    pending(&rt);
    add_flow(&rt, "to-revoke", 1, "approved", None, &test_manifest());
    let first =
        json!({"records":[record("to-revoke",1,"revoked",None,Value::Null)],"next":"opaque"});
    let initial = json!({"limit":200});
    let second = json!({"limit":200,"after":"opaque"});
    assert_eq!(
        export(
            &rt,
            [
                (initial.clone(), Ok(first.clone())),
                (second.clone(), Err(WireError::NeverSent("offline".into()))),
            ]
        ),
        Outcome::Blocked(ExportError::Unavailable)
    );
    assert!(!rt.approvals_import_done().unwrap());
    assert_eq!(
        query_i64(
            &rt,
            "SELECT COUNT(*) FROM installs WHERE revoked_at IS NULL AND install_id IS NULL"
        ),
        1
    );
    assert_eq!(
        query_i64(&rt, "SELECT COUNT(*) FROM revoked_install_ids"),
        0
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT COUNT(*) FROM meta WHERE key LIKE 'approvals_import_%' OR key='flow_install_policy'"
        ),
        0
    );

    // Fault after reconciliation has written rows but before it can open the gate.
    sql(
        &rt,
        "CREATE TRIGGER fail_import BEFORE INSERT ON meta WHEN NEW.key='approvals_import_done'
        BEGIN SELECT RAISE(ABORT, 'before import commit'); END;",
    );
    let snapshot = [
        (initial.clone(), Ok(first.clone())),
        (
            second.clone(),
            Ok(json!({"records":[policy()],"next":null})),
        ),
    ];
    let cut = Export {
        rt: &rt,
        pages: Mutex::new(snapshot.clone().into()),
    };
    assert!(
        rt.import_approvals(&cut)
            .unwrap_err()
            .to_string()
            .contains("before import commit")
    );
    assert!(!rt.approvals_import_done().unwrap());
    assert_eq!(
        query_i64(
            &rt,
            "SELECT COUNT(*) FROM installs WHERE revoked_at IS NULL AND install_id IS NULL"
        ),
        1
    );
    assert_eq!(
        query_i64(&rt, "SELECT COUNT(*) FROM revoked_install_ids"),
        0
    );
    sql(&rt, "DROP TRIGGER fail_import");

    assert_eq!(export(&rt, snapshot), Outcome::Committed);
    let listed = rt.revoked_install_ids(None, 10).unwrap().unwrap();
    let minted = cell(&rt, "SELECT install_id FROM installs");
    assert_eq!(minted.len(), 32);
    assert_eq!(listed, json!({"install_ids":[minted],"next":null}));
    assert_eq!(
        cell(
            &rt,
            "SELECT disabled_by || ':' || disabled_reason FROM flows"
        ),
        "basal:import_revoked"
    );
    let stored: Value = serde_json::from_str(&cell(
        &rt,
        "SELECT value FROM meta WHERE key='flow_install_policy'",
    ))
    .unwrap();
    assert_eq!(
        stored,
        json!({"self":"ask","workspace":"allow","net_hosts":["example.com"]})
    );
    assert_eq!(export(&rt, []), Outcome::AlreadyDone);
    assert_eq!(rt.revoked_install_ids(None, 10).unwrap().unwrap(), listed);
    assert_eq!(
        query_i64(&rt, "SELECT COUNT(*) FROM flow_version_event_outbox"),
        0
    );
}

#[test]
fn import_reconciles_flow_revisions_and_proof_without_version_events() {
    let world = World::new("approvals-flow-reconciliation");
    let rt = runtime(&world);
    pending(&rt);
    let fixed = test_manifest();
    let mut plain = fixed.clone();
    plain["sinks"] = json!([]);
    plain["status"] = json!([]);
    plain.as_object_mut().unwrap().remove("facts");
    let mut global = plain.clone();
    global["audience"] = json!({"kind":"global"});
    global["status"] = json!(["$audience"]);
    let mut secret = plain.clone();
    secret["secrets"] = json!([{"name":"key","target":{"scheme":"https","host":"x.test","path":"/repos/a"},"methods":["GET"]}]);
    for (id, v, state, install_id, manifest) in [
        ("ordered", 1, "validated", None, &plain),
        ("ordered", 2, "approved", None, &plain),
        ("ordered", 3, "validated", Some("v3"), &plain),
        ("ordered", 4, "validated", Some("v4"), &plain),
        ("unknown", 1, "approved", None, &plain),
        ("fixed", 1, "approved", None, &fixed),
        ("global", 1, "approved", None, &global),
        ("pending-proof", 1, "validated", None, &fixed),
        ("collision", 1, "validated", None, &plain),
        ("decline", 1, "validated", None, &plain),
        ("local-only", 1, "approved", None, &fixed),
        ("pending", 1, "validated", Some("old-pending"), &plain),
        ("secret-policy", 1, "approved", None, &secret),
        ("secret-card", 1, "validated", None, &secret),
        ("historic", 1, "superseded", None, &plain),
        ("old-revoked", 1, "superseded", Some("old-v1"), &plain),
        ("old-revoked", 2, "approved", Some("keep-v2"), &plain),
        ("mismatch", 1, "validated", None, &plain),
    ] {
        add_flow(&rt, id, v, state, install_id, manifest);
    }
    sql(&rt, ADD_CARDS);
    sql(&rt,"UPDATE flows SET state='disabled',disabled_by='core',disabled_reason='old' WHERE flow_id='ordered';
             UPDATE installs SET revoked_at=10 WHERE flow_id='historic';
             UPDATE installs SET approval_kind=NULL WHERE flow_id='unknown';
             UPDATE installs SET author='OTHER' WHERE flow_id='ordered' AND version=4;");
    let card = json!({"kind":"card","answered_at_ms":100});
    let policy_approval = json!({"kind":"policy","rule":"self"});
    let mut wrong_hash = record("mismatch", 1, "active", None, card.clone());
    wrong_hash["code_hash"] = json!("11".repeat(32));
    let mut pending_export = record("pending", 1, "pending", Some("old-pending"), Value::Null);
    pending_export["attempt"] = json!(7);
    assert_eq!(
        one(
            &rt,
            vec![
                record("ordered", 4, "active", Some("v4"), card.clone()),
                record("ordered", 3, "active", Some("v3"), card.clone()),
                record("ordered", 2, "revoked", None, Value::Null),
                record("ordered", 1, "held", None, card.clone()),
                record(
                    "unknown",
                    1,
                    "held",
                    Some("adopted-id"),
                    policy_approval.clone()
                ),
                record(
                    "fixed",
                    1,
                    "active",
                    Some("fixed-id"),
                    policy_approval.clone()
                ),
                record(
                    "global",
                    1,
                    "active",
                    Some("global-id"),
                    policy_approval.clone()
                ),
                record("secret-policy", 1, "active", None, policy_approval.clone()),
                record(
                    "secret-card",
                    1,
                    "active",
                    Some("accepted-secret"),
                    card.clone()
                ),
                record(
                    "pending-proof",
                    1,
                    "active",
                    Some("needs-proof"),
                    policy_approval
                ),
                record("collision", 1, "active", Some("v4"), card.clone()),
                record("decline", 1, "declined", None, Value::Null),
                record("old-revoked", 1, "revoked", Some("old-v1"), Value::Null),
                record("old-revoked", 2, "active", Some("keep-v2"), card.clone()),
                record("missing", 1, "revoked", Some("export-only"), Value::Null),
                record("missing", 2, "active", None, card),
                pending_export,
                wrong_hash,
                policy(),
            ]
        ),
        Outcome::Committed
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT approved_version || ':' || state || ':' || owner FROM flows WHERE flow_id='ordered'"
        ),
        "4:enabled:OTHER"
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT approval_kind FROM installs WHERE flow_id='ordered' AND version=4"
        ),
        "import"
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT state FROM installs WHERE flow_id='ordered' AND version=3"
        ),
        "validated"
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT state FROM install_cards WHERE flow_id='ordered' AND version=3"
        ),
        "stale"
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT approval_kind || ':' || approval_rule || ':' || install_id FROM installs WHERE flow_id='unknown'"
        ),
        "policy:self:adopted-id"
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT state FROM install_cards WHERE flow_id='decline'"
        ),
        "declined"
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT state || ':' || attempt FROM install_cards WHERE flow_id='pending'"
        ),
        "withdrawn:7"
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT attempt FROM owed_card_refiles WHERE id='pending'"
        ),
        8
    );
    assert_eq!(query_i64(&rt, "SELECT COUNT(*) FROM owed_card_refiles"), 3);
    assert_eq!(
        query_i64(
            &rt,
            "SELECT count(*) FROM owed_card_refiles o JOIN installs i ON (i.flow_id,i.version,i.install_id)=(o.id,o.version,o.install_id) WHERE o.id='collision' AND i.state='validated' AND length(o.install_id)=32"
        ),
        1
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT state || ':' || approved_version FROM flows WHERE flow_id='old-revoked'"
        ),
        "enabled:2"
    );
    assert_eq!(
        query_i64(&rt, "SELECT COUNT(*) FROM installs WHERE flow_id='missing'"),
        0
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT COUNT(*) FROM installs WHERE revoked_at IS NOT NULL"
        ),
        7
    );
    assert_eq!(
        query_i64(&rt, "SELECT COUNT(*) FROM revoked_install_ids"),
        8
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT approval_kind || ':' || install_id FROM installs WHERE flow_id='secret-card'"
        ),
        "import:accepted-secret"
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT COUNT(*) FROM revoked_install_ids WHERE install_id IN ('fixed-id','global-id','export-only','old-v1')"
        ),
        4
    );
    assert!(has_finding(&rt, "ordered", 1, "older_approval"));
    assert!(has_finding(&rt, "ordered", 3, "newer_export_approval"));
    assert!(has_finding(&rt, "collision", 1, "install_id_collision"));
    assert!(has_finding(&rt, "missing", 1, "version_not_stored"));
    assert!(has_finding(&rt, "missing", 2, "version_not_stored"));
    assert!(has_finding(&rt, "mismatch", 1, "identity_mismatch"));
    assert_eq!(
        query_i64(&rt, "SELECT COUNT(*) FROM flow_version_event_outbox"),
        0
    );
}

#[test]
fn import_keeps_held_package_watermark_and_refiles_materialized_pending_version() {
    let world = World::new("approvals-package-reconciliation");
    let rt = runtime(&world);
    pending(&rt);
    sql(&rt,"INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
        VALUES ('pack',1,'return 1;','{}',zeroblob(32),1),('pack',2,'return 2;','{}',zeroblob(32),1),
               ('pack',3,'return 3;','{}',zeroblob(32),1);
        INSERT INTO package_approvals(package,version,code_hash) SELECT package,version,code_hash FROM package_versions;
        INSERT INTO flows(flow_id,owner,approved_version,package,created_at) VALUES ('instance','ALF',1,'pack',1),('revoked-instance','ALF',3,'pack',1);
        INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES ('instance',1,'instance-v1'),('revoked-instance',3,'instance-v3');");
    let mut v1 = package(
        "pack",
        1,
        "held",
        "pack-v1",
        json!({"kind":"policy","rule":"self"}),
    );
    v1["hold"] = json!(true);
    v1["catalog"] = json!({"state":"held","reason":"stale"});
    let mut v2 = package("pack", 2, "active", "pack-v2", json!({"kind":"card"}));
    v2["kind"] = json!("template");
    assert_eq!(
        one(
            &rt,
            vec![
                v1,
                v2,
                package("pack", 3, "revoked", "pack-v3", Value::Null),
                package("missing-pack", 1, "revoked", "missing-pack-v1", Value::Null),
                package(
                    "missing-pack",
                    2,
                    "active",
                    "missing-pack-v2",
                    json!({"kind":"card"})
                ),
                json!({"kind":"template_instance","instance_id":"not-here","template":"pack","version":1,"agent_id":"ALF"}),
                policy(),
            ]
        ),
        Outcome::Committed
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT state || ':' || install_id FROM package_approvals WHERE version=1"
        ),
        "pending:pack-v1"
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT state || ':' || approval_kind || ':' || install_id FROM package_approvals WHERE version=2"
        ),
        "approved:import:pack-v2"
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT attempt FROM owed_card_refiles WHERE kind='package' AND id='pack' AND version=1 AND install_id='pack-v1'"
        ),
        5
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT COUNT(*) FROM instance_revocations WHERE flow_id='instance'"
        ),
        0
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT COUNT(*) FROM instance_revocations WHERE flow_id='revoked-instance' AND version=3"
        ),
        1
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT COUNT(*) FROM revoked_install_ids WHERE install_id IN ('pack-v3','instance-v3','missing-pack-v1')"
        ),
        3
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT COUNT(*) FROM package_versions WHERE package='missing-pack'"
        ),
        0
    );
    assert!(has_finding(&rt, "missing-pack", 1, "version_not_stored"));
    assert!(has_finding(&rt, "missing-pack", 2, "version_not_stored"));
    assert!(has_finding(&rt, "not-here", 1, "version_not_stored"));
    assert!(
        !rt.report_package_catalog_status("pack", 1, CatalogPinState::Fresh, 399, None)
            .unwrap()
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT catalog_held FROM package_approvals WHERE version=1"
        ),
        1
    );
    assert_eq!(
        serde_json::from_str::<Value>(&cell(
            &rt,
            "SELECT catalog FROM package_approvals WHERE version=1"
        ))
        .unwrap(),
        json!({"state":"held","reason":"stale"})
    );
    assert_eq!(
        serde_json::from_str::<Value>(&cell(
            &rt,
            "SELECT catalog_values FROM package_approvals WHERE version=1"
        ))
        .unwrap(),
        json!({"name":"pack","version":"1.0","abilities":[]})
    );
    assert_eq!(
        query_i64(&rt, "SELECT COUNT(*) FROM flow_version_event_outbox"),
        0
    );
}

fn pinned_params(sample: &Value) -> Value {
    assert_eq!(sample["request"]["method"], OP);
    assert_eq!(sample["route"]["principal"], "reserved:basal");
    // The export was captured with low limits to force a second page. Basal
    // uses its normal page size but must forward the captured cursor unchanged.
    let mut params = sample["request"]["params"].clone();
    params["limit"] = json!(200);
    params
}

fn pinned_page(mut sample: Value) -> (Value, Result<Value, WireError>) {
    let params = pinned_params(&sample);
    (params, Ok(sample["reply"].take()))
}

fn seed_pinned_versions(rt: &Runtime, page: &Value) {
    // The export contains approvals, not executable bytes. Give the local
    // versions the captured hashes but no prior approval or install identity.
    for record in page["reply"]["records"].as_array().unwrap() {
        let kind = record["kind"].as_str().unwrap();
        if !matches!(kind, "flow" | "package" | "template") {
            continue;
        }
        let hash = record["code_hash"].as_str().unwrap();
        assert_eq!(hash.len(), 64);
        let hash: Vec<u8> = (0..hash.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hash[i..i + 2], 16).unwrap())
            .collect();
        let version = u32::try_from(record["version"].as_u64().unwrap()).unwrap();
        if kind == "flow" {
            let id = record["flow_id"].as_str().unwrap();
            let mut manifest = test_manifest();
            manifest["audience"] = record["audience"].clone();
            manifest["sinks"] = json!([]);
            manifest["status"] = json!(["$audience"]);
            manifest.as_object_mut().unwrap().remove("facts");
            if id == "flow-pending" {
                // Vault cleanup is only needed for a flow that declares secrets.
                manifest["secrets"] = json!([{"name":"key","target":{"scheme":"https","host":"x.test","path":"/repos/a"},"methods":["GET"]}]);
            }
            add_flow(rt, id, version, "validated", None, &manifest);
            rt.store()
                .write(|tx| {
                    tx.execute(
                        "UPDATE installs SET code_hash=?3 WHERE flow_id=?1 AND version=?2",
                        params![id, version, hash],
                    )?;
                    Ok(())
                })
                .unwrap();
        } else {
            let id = record["package_id"].as_str().unwrap();
            rt.store().write(|tx| {
                tx.execute("INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                    VALUES(?1,?2,'return 1;','{}',?3,1)", params![id, version, hash])?;
                tx.execute("INSERT INTO package_approvals(package,version,code_hash) VALUES(?1,?2,?3)",
                    params![id, version, hash])?;
                Ok(())
            }).unwrap();
        }
    }
}

#[test]
fn import_commits_pinned_prefrontal_pages() {
    let page1: Value = serde_json::from_str(include_str!(
        "fixtures/prefrontal-7012d733c5/flow-approvals-export-v1/page-1.json"
    ))
    .unwrap();
    let page2: Value = serde_json::from_str(include_str!(
        "fixtures/prefrontal-7012d733c5/flow-approvals-export-v1/page-2.json"
    ))
    .unwrap();
    let world = World::new("approvals-pinned-pages");
    let rt = runtime(&world);
    pending(&rt);
    seed_pinned_versions(&rt, &page1);

    assert_eq!(
        export(&rt, [pinned_page(page1), pinned_page(page2)]),
        Outcome::Committed
    );
    assert!(rt.approvals_import_done().unwrap());
    let policy: Value = serde_json::from_str(&cell(
        &rt,
        "SELECT value FROM meta WHERE key='flow_install_policy'",
    ))
    .unwrap();
    assert_eq!(
        policy,
        json!({"self":"ask","workspace":"allow","net_hosts":["api.example.test"]})
    );
    assert_pinned_active_flow(&rt, "flow-active");
    assert!(has_finding(&rt, "instance-sample", 1, "version_not_stored"));

    let held = || {
        rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT state,install_id,catalog_held,catalog,catalog_observed_at_ms,catalog_values
                     FROM package_approvals WHERE package='package-held' AND version=1",
                    [],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, bool>(2)?,
                            r.get::<_, String>(3)?,
                            r.get::<_, i64>(4)?,
                            r.get::<_, String>(5)?,
                        ))
                    },
                )?)
            })
            .unwrap()
    };
    let before = held();
    let (state, install_id, catalog_held, catalog, watermark, catalog_values) = &before;
    assert_eq!(state, "approved");
    assert_eq!(install_id, "install-package-held-1");
    assert!(*catalog_held);
    assert_eq!(
        serde_json::from_str::<Value>(catalog).unwrap(),
        json!({"code":"catalog_status_stale","stale_since_ms":300,"state":"held"})
    );
    assert_eq!(*watermark, 400);
    assert_eq!(
        serde_json::from_str::<Value>(catalog_values).unwrap(),
        json!({"name":"@example/package-held","version":"1.0.0","abilities":[]})
    );
    for observed_at in [399, 400] {
        assert!(
            !rt.report_package_catalog_status(
                "package-held",
                1,
                CatalogPinState::Fresh,
                observed_at,
                None
            )
            .unwrap()
        );
        assert_eq!(held(), before);
    }
    assert_eq!(
        cell(
            &rt,
            "SELECT state || ':' || install_id FROM package_approvals
             WHERE package='template-approved' AND version=1"
        ),
        "approved:install-template-approved-1"
    );
}

fn assert_pinned_active_flow(rt: &Runtime, id: &str) {
    let row: (String, String, Option<u32>, Option<u32>) = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT i.state,i.install_id,f.approved_version,c.attempt
                 FROM installs i JOIN flows f USING(flow_id)
                 LEFT JOIN install_cards c USING(flow_id,version)
                 WHERE i.flow_id=?1 AND i.version=1 AND i.revoked_at IS NULL",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?)
        })
        .unwrap();
    assert_eq!(
        row,
        ("approved".into(), format!("install-{id}-1"), Some(1), None),
        "{id}"
    );
}

#[test]
fn import_reconciles_pinned_prefrontal_flow_states() {
    let states: Value = serde_json::from_str(include_str!(
        "fixtures/prefrontal-7012d733c5/flow-approvals-export-v1/states-page-1.json"
    ))
    .unwrap();
    let world = World::new("approvals-pinned-states");
    let rt = runtime(&world);
    pending(&rt);
    seed_pinned_versions(&rt, &states);

    assert_eq!(export(&rt, [pinned_page(states)]), Outcome::Committed);
    assert!(rt.approvals_import_done().unwrap());
    assert_pinned_active_flow(&rt, "flow-legacy");
    assert_eq!(
        cell(&rt, "SELECT i.install_id || ':' || c.state || ':' || c.attempt
            FROM installs i JOIN install_cards c USING(flow_id,version)
            WHERE i.flow_id='flow-declined' AND i.version=1 AND i.state='validated' AND i.revoked_at IS NULL"),
        "install-flow-declined-1:declined:1"
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT i.install_id || ':' || c.attempt
            FROM installs i JOIN install_cards c USING(flow_id,version)
            WHERE i.flow_id='flow-revoked' AND i.version=1 AND i.revoked_at IS NOT NULL"
        ),
        "install-flow-revoked-1:1"
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT COUNT(*) FROM revoked_install_ids
             WHERE install_id IN ('install-flow-revoked-1','install-package-revoked-1','install-template-revoked-1')"
        ),
        3
    );

    let pending_id = cell(
        &rt,
        "SELECT i.install_id
        FROM installs i JOIN install_cards c USING(flow_id,version)
        WHERE i.flow_id='flow-pending' AND i.version=1 AND i.state='validated'
          AND i.revoked_at IS NULL AND c.state='withdrawn' AND c.attempt=1",
    );
    assert_ne!(pending_id, "install-flow-pending-1");
    assert_eq!(
        cell(
            &rt,
            "SELECT install_id || ':' || attempt FROM owed_card_refiles
            WHERE kind='flow' AND id='flow-pending' AND version=1"
        ),
        format!("{pending_id}:2")
    );
    let cleanup: Value = serde_json::from_str(&cell(
        &rt,
        "SELECT body FROM outbox
        WHERE kind='secret.revoke_flow_grants' AND flow_id='flow-pending'
          AND delivered_at IS NULL AND failed_at IS NULL",
    ))
    .unwrap();
    assert_eq!(
        cleanup["request"],
        json!({"flow_install_id":"install-flow-pending-1","flow_version":1})
    );
}

#[test]
fn import_damaged_prefrontal_export_does_not_commit() {
    let damaged: Value = serde_json::from_str(include_str!(
        "fixtures/prefrontal-7012d733c5/flow-approvals-export-v1/damaged-refusal.json"
    ))
    .unwrap();
    let world = World::new("approvals-pinned-damaged");
    let rt = runtime(&world);
    pending(&rt);
    add_flow(&rt, "flow-missing", 1, "approved", None, &test_manifest());
    let damaged_reply = WireError::Refused {
        code: damaged["reply"]["code"].as_str().unwrap().into(),
        message: damaged["reply"]["message"].as_str().unwrap().into(),
    };
    assert_eq!(
        export(&rt, [(pinned_params(&damaged), Err(damaged_reply))]),
        Outcome::Blocked(ExportError::Refused)
    );
    assert!(!rt.approvals_import_done().unwrap());
    assert_eq!(
        query_i64(
            &rt,
            "SELECT COUNT(*) FROM meta WHERE key LIKE 'approvals_import_%' OR key='flow_install_policy'"
        ),
        0
    );
    assert_eq!(
        query_i64(&rt, "SELECT COUNT(*) FROM revoked_install_ids"),
        0
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT COUNT(*) FROM installs WHERE flow_id='flow-missing' AND version=1
            AND state='approved' AND install_id IS NULL AND revoked_at IS NULL"
        ),
        1
    );
}

#[test]
fn import_rejects_missing_or_duplicate_policy_and_invalid_package_members() {
    let world = World::new("approvals-contract-refusals");
    let rt = runtime(&world);
    pending(&rt);
    assert_eq!(
        export(
            &rt,
            [
                (
                    json!({"limit":200}),
                    Ok(
                        json!({"records":[record("missing-policy",1,"pending",None,Value::Null)],"next":"opaque"})
                    )
                ),
                (
                    json!({"limit":200,"after":"opaque"}),
                    Ok(json!({"records":[],"next":null}))
                ),
            ]
        ),
        Outcome::Blocked(ExportError::MissingPolicy)
    );
    assert_eq!(
        one(&rt, vec![policy(), policy()]),
        Outcome::Blocked(ExportError::DuplicatePolicy)
    );
    let mut no_hold = package("pack", 1, "pending", "pack-1", Value::Null);
    no_hold.as_object_mut().unwrap().remove("hold");
    assert_eq!(
        one(&rt, vec![policy(), no_hold]),
        Outcome::Blocked(ExportError::MissingHold)
    );
    let mut with_abilities = package("pack", 1, "pending", "pack-1", Value::Null);
    with_abilities["catalog_values"]["abilities"] = json!(["draft"]);
    assert_eq!(
        one(&rt, vec![policy(), with_abilities]),
        Outcome::Blocked(ExportError::PackageAbilities)
    );
    assert!(!rt.approvals_import_done().unwrap());
}

#[test]
fn import_retry_backoff_starts_at_thirty_seconds_and_caps_at_fifteen_minutes() {
    let mut backoff = Backoff::default();
    assert_eq!(
        std::array::from_fn::<_, 8, _>(|_| backoff.on_failure().as_secs()),
        [30, 60, 120, 240, 480, 900, 900, 900]
    );
}
