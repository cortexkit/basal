mod common;

use basal_core::approvals_import::{Backoff, Outcome};
use basal_core::packages::CatalogPinState;
use basal_core::{ActivationEnd, Clock, Config, NoHooks, RunState, Runtime, Store};
use basal_host::approvals_export::{ExportError, OP};
use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind};
use basal_host::flow_scope::flow_route_key;
use basal_host::mock::MockHost;
use basal_host::transport::{Transport, WireError};
use basal_host::{
    CallClass, CallRequest, CompletionSink, DecisionPath, Dispatched, Host, TransportError,
};
use basal_proto::{CallKind, JsonText};
use basal_testkit::harness::{World, test_manifest};
use common::{query_i64, runtime, sql};
use rusqlite::params;
use serde_json::{Value, json};
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex, mpsc};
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
fn import_adopts_exported_package_id_only_over_unbound_pending_id() {
    let world = World::new("approvals-package-identity");
    let rt = runtime(&world);
    pending(&rt);
    sql(&rt, "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
        VALUES ('pack',1,'return 1;','{}',zeroblob(32),1),('pack',2,'return 2;','{}',zeroblob(32),1),
               ('pack',3,'return 3;','{}',zeroblob(32),1),('pack',4,'return 4;','{}',zeroblob(32),1);
        INSERT INTO package_approvals(package,version,code_hash,install_id)
            SELECT package,version,code_hash,'local-' || version FROM package_versions;
        UPDATE package_approvals SET state='approved',approval_kind='card' WHERE version=2;
        UPDATE package_approvals SET install_id=NULL WHERE version=4;
        INSERT INTO package_cards(package,version,card_id,code_hash,author,card,state,created_at,attempt,install_id)
            VALUES ('pack',3,'legacy',zeroblob(32),'ALF','{}','pending',1,2,'local-3');");
    let card = json!({"kind":"card"});
    assert_eq!(
        one(
            &rt,
            vec![
                policy(),
                package("pack", 1, "active", "canonical-1", card.clone()),
                package("pack", 2, "active", "canonical-2", card.clone()),
                package("pack", 3, "active", "canonical-3", card.clone()),
                package("pack", 4, "active", "local-2", card),
            ],
        ),
        Outcome::Committed
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT install_id || ':' || state || ':' || approval_kind FROM package_approvals WHERE version=1"
        ),
        "canonical-1:approved:import"
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT install_id || ':' || state || ':' || approval_kind FROM package_approvals WHERE version=2"
        ),
        "local-2:approved:card"
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT install_id || ':' || state FROM package_approvals WHERE version=3"
        ),
        "local-3:pending"
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT install_id || ':' || state || ':' || attempt FROM package_cards"
        ),
        "local-3:withdrawn:4"
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT count(*) FROM owed_card_refiles WHERE version=3"
        ),
        0
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT count(*) FROM package_approvals p JOIN owed_card_refiles o ON (p.package,p.version,p.install_id)=(o.id,o.version,o.install_id) WHERE p.version=4 AND p.state='pending' AND length(p.install_id)=32 AND o.attempt=5 AND o.reason='missing_proof'"
        ),
        1
    );
    assert!(!has_finding(&rt, "pack", 1, "install_id_mismatch"));
    for version in [2, 3, 4] {
        assert!(has_finding(&rt, "pack", version, "install_id_mismatch"));
    }
    assert_eq!(
        query_i64(&rt, "SELECT count(*) FROM flow_version_event_outbox"),
        0
    );
}

#[test]
fn import_settles_other_parent_states_and_keeps_the_refile_floor() {
    let world = World::new("approvals-package-states");
    let rt = runtime(&world);
    pending(&rt);
    sql(&rt, "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
        VALUES ('pack',1,'return 1;','{}',zeroblob(32),1),('pack',2,'return 2;','{}',zeroblob(32),1),
               ('pack',3,'return 3;','{}',zeroblob(32),1),('pack',4,'return 4;','{}',zeroblob(32),1),
               ('pack',5,'return 5;','{}',zeroblob(32),1),('pack',6,'return 6;','{}',zeroblob(32),1),
               ('absent',1,'return 1;','{}',zeroblob(32),1);
        INSERT INTO package_approvals(package,version,code_hash) SELECT package,version,code_hash FROM package_versions;");
    let mut mismatch = package("pack", 5, "revoked", "other-bytes", Value::Null);
    mismatch["code_hash"] = json!("11".repeat(32));
    assert_eq!(
        one(
            &rt,
            vec![
                policy(),
                package("pack", 2, "active", "pack-2", json!({"kind":"card"})),
                package("pack", 3, "declined", "pack-3", Value::Null),
                package("pack", 4, "active", "pack-4", Value::Null),
                mismatch,
                package("pack", 6, "pending", "pack-6", Value::Null),
            ],
        ),
        Outcome::Committed
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT state FROM package_approvals WHERE package='pack' AND version=1"
        ),
        "pending"
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT state || ':' || install_id || ':' || attempt || ':' || catalog_observed_at_ms FROM package_approvals WHERE package='pack' AND version=3"
        ),
        "declined:pack-3:4:400"
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT state FROM package_approvals WHERE package='pack' AND version=5 AND catalog_values IS NULL AND attempt IS NULL"
        ),
        "pending"
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT group_concat(debt, ',') FROM (SELECT id || ':' || version || ':' || attempt || ':' || reason AS debt FROM owed_card_refiles ORDER BY id,version)"
        ),
        "absent:1:1:newest,pack:4:5:missing_proof,pack:6:5:newest"
    );
    assert!(has_finding(&rt, "pack", 5, "identity_mismatch"));
}

#[test]
fn import_refile_rechecks_instance_use_but_retains_missing_proof() {
    let world = World::new("switch-refile-instance-use");
    let rt = runtime(&world);
    pending(&rt);
    sql(&rt, "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
        VALUES ('missing-proof',1,'return 1;','{}',zeroblob(32),1),('instance-only',1,'return 1;','{}',zeroblob(32),1),
               ('instance-only',2,'return 2;','{}',zeroblob(32),1);
        INSERT INTO package_approvals(package,version,code_hash) SELECT package,version,code_hash FROM package_versions;
        INSERT INTO flows(flow_id,owner,approved_version,package,created_at) VALUES ('instance','ALF',1,'instance-only',1);
        INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES ('instance',1,'instance-v1');");
    assert_eq!(
        one(
            &rt,
            vec![
                policy(),
                package(
                    "missing-proof",
                    1,
                    "active",
                    "missing-proof-v1",
                    Value::Null
                ),
                package(
                    "instance-only",
                    2,
                    "active",
                    "instance-only-v2",
                    json!({"kind":"card"})
                ),
            ]
        ),
        Outcome::Committed
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT reason FROM owed_card_refiles WHERE id='instance-only'"
        ),
        "instance"
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT reason FROM owed_card_refiles WHERE id='missing-proof'"
        ),
        "missing_proof"
    );
    sql(
        &rt,
        "UPDATE flows SET approved_version=2 WHERE flow_id='instance'",
    );
    let (instance, _) = rt.next_switch_refile().unwrap().unwrap();
    assert_eq!(instance.id, "instance-only");
    assert!(rt.claim_switch_refile(&instance).unwrap().is_none());
    let (missing, _) = rt.next_switch_refile().unwrap().unwrap();
    assert_eq!(missing.id, "missing-proof");
    assert!(rt.claim_switch_refile(&missing).unwrap().is_some());
    let refiles = rt.approvals_import_diagnostics().unwrap();
    assert_eq!(refiles.owed, 1);
    assert_eq!(refiles.refile_findings[0].id, "instance-only");
}

const INSTANCE_OWNER: &str = "agent_47120287c700722b";
const SIBLING_OWNER: &str = "agent_1234567890abcdef";
// 2026-05-01T00:00:00Z, on a schedule interval boundary.
const T0: i64 = 1_777_593_600_000;

fn instance_config(clock: &Clock) -> Config {
    Config {
        clock: clock.clone(),
        auto_resume: false,
        ..common::config()
    }
}

fn register_parent(rt: &Runtime, version: u32, scheduled: bool) -> Value {
    let mut manifest = test_manifest();
    manifest["id"] = json!("parent");
    manifest["version"] = json!(version);
    manifest["sinks"][0]["agent"] = json!("$self");
    manifest["status"] = json!(["$self"]);
    manifest["facts"]["targets"] = json!(["$self"]);
    if scheduled {
        manifest["trigger"] = json!({"schedule":{"interval":"1m"}});
    }
    basal_core::test_support::describe_test_upgrade(rt, &mut manifest, true);
    rt.register_approved_package_fixture(
        &format!("await sink.digest('$self', 'from v{version}'); return {version};"),
        &manifest.to_string(),
    )
    .unwrap()["code_hash"]
        .clone()
}

fn materialize(rt: &Runtime, version: u32, owner: &str) -> String {
    rt.ensure_instance("parent", version, owner, i64::from(version))
        .unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn legacy_import_pending(rt: &Runtime) {
    // Use real instance and run creation to seed snapshots and schedules.
    // Then restore the parent approval rows and outboxes to upgrade state.
    pending(rt);
    sql(rt, "UPDATE package_approvals SET state='pending',install_id=NULL,approval_ref=NULL,approval_kind=NULL;
        DELETE FROM flow_version_event_outbox;");
}

fn instance_id(rt: &Runtime, flow: &str, version: u32) -> String {
    rt.store()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT install_id FROM instance_install_ids WHERE flow_id=?1 AND version=?2",
                params![flow, version],
                |r| r.get(0),
            )?)
        })
        .unwrap()
}

fn admit_instance(rt: &Runtime, flow: &str, trigger: &str) -> String {
    rt.admit_trigger(flow, trigger, JsonText::null())
        .unwrap()
        .run_id()
        .expect("instance run admitted")
        .to_owned()
}

#[test]
fn import_holds_a_legacy_schedule_until_card_and_newer_fresh_pin() {
    let world = World::new("approvals-legacy-schedule");
    world.catalog.add_agent(INSTANCE_OWNER);
    let clock = Clock::manual(T0);
    let rt = world
        .runtime(Arc::new(NoHooks), instance_config(&clock))
        .unwrap();
    let hash = register_parent(&rt, 1, true);
    let instance = materialize(&rt, 1, INSTANCE_OWNER);
    let own_id = instance_id(&rt, &instance, 1);
    legacy_import_pending(&rt);

    let mut parent = package(
        "parent",
        1,
        "held",
        "catalog-parent",
        json!({"kind":"policy","rule":"self"}),
    );
    parent["code_hash"] = hash.clone();
    parent["hold"] = json!(true);
    parent["catalog"] = json!({"state":"held","reason":"stale"});
    assert_eq!(one(&rt, vec![policy(), parent]), Outcome::Committed);
    assert_eq!(instance_id(&rt, &instance, 1), own_id);
    assert_eq!(
        rt.flow(&instance).unwrap().unwrap().approved_version,
        Some(1)
    );
    assert_eq!(
        query_i64(&rt, "SELECT count(*) FROM instance_revocations"),
        0
    );

    clock.advance(60_000);
    let tick = rt.scheduler().unwrap().tick().unwrap();
    let [run] = tick.new_runs()[..] else {
        panic!("expected one schedule fire: {tick:?}");
    };
    assert!(matches!(
        rt.resume(run).unwrap(),
        ActivationEnd::Deferred { .. }
    ));
    assert_eq!(rt.activation_count(run).unwrap(), 0);
    assert!(
        !rt.report_package_catalog_status("parent", 1, CatalogPinState::Fresh, 399, None)
            .unwrap()
    );

    let binding = json!({"package":"parent","version":1,"code_hash":hash,"attempt":5});
    rt.store().write(|tx| {
        // Stand in for filing the owed card; settle it through the real answer path.
        assert_eq!(tx.execute("INSERT INTO package_cards(package,version,card_id,code_hash,author,card,state,created_at,
            attempt,install_id,provider,request_id,binding,request,send_result)
            SELECT p.package,p.version,'new-card',p.code_hash,'operator','{}','pending',?1,o.attempt,o.install_id,
                'cingulate','answered-card',?2,'{}','filed'
            FROM package_approvals p JOIN owed_card_refiles o ON (o.id,o.version)=(p.package,p.version)",
            params![clock.now_ms(),binding.to_string()])?, 1);
        Ok(())
    }).unwrap();
    assert!(
        rt.answer_install_on(
            &DecisionPath::Consent("cingulate".into()),
            &InstallAnswer {
                kind: InstallKind::Package,
                elicitation_id: "answered-card".into(),
                dedup_key: None,
                subject: "parent".into(),
                version: 1,
                code_hash: hash.as_str().unwrap().into(),
                binding,
                attempt: 5,
                choice: InstallChoice::Approved,
            }
        )
        .unwrap()
    );
    assert_eq!(
        cell(
            &rt,
            "SELECT install_id || ':' || state || ':' || approval_kind || ':' || catalog_held || ':' || catalog_observed_at_ms FROM package_approvals"
        ),
        "catalog-parent:approved:card:1:400"
    );
    clock.advance(1_000);
    assert!(matches!(
        rt.resume(run).unwrap(),
        ActivationEnd::Deferred { .. }
    ));
    assert_eq!(rt.activation_count(run).unwrap(), 0);
    assert!(world.mock.effects().is_empty());

    assert!(
        rt.report_package_catalog_status("parent", 1, CatalogPinState::Fresh, 401, None)
            .unwrap()
    );
    clock.advance(2_000);
    assert_eq!(common::result(&common::finish(&rt, &world, run)), json!(1));
    assert_eq!(world.mock.effects().len(), 1);
    let before_revocation = admit_instance(&rt, &instance, "before-revocation");
    assert!(
        rt.report_package_catalog_status("parent", 1, CatalogPinState::Revoked, 400, None)
            .unwrap()
    );
    assert!(matches!(
        rt.resume(&before_revocation).unwrap(),
        ActivationEnd::Revoked { .. }
    ));
    assert_eq!(
        rt.run(&before_revocation).unwrap().state,
        RunState::Cancelled
    );
    assert_eq!(world.mock.effects().len(), 1);
    assert_eq!(
        rt.revoked_install_ids(None, 10).unwrap().unwrap(),
        json!({"install_ids":["catalog-parent",own_id],"next":null})
    );
}

struct RecordRoutes {
    mock: MockHost,
    flow: String,
    retained: Mutex<HashSet<String>>,
}

impl Host for RecordRoutes {
    fn classify(&self, kind: &CallKind) -> CallClass {
        self.mock.classify(kind)
    }

    fn dispatch(&self, request: &CallRequest) -> Result<Dispatched, TransportError> {
        self.mock.dispatch(request)
    }

    fn now_ms(&self) -> f64 {
        self.mock.now_ms()
    }

    fn random(&self) -> f64 {
        self.mock.random()
    }

    fn attach(&self, sink: Arc<dyn CompletionSink>) {
        self.mock.attach(sink);
    }

    fn retain_flow_routes(&self, flow: &str, live: &HashSet<String>) {
        if self.flow == flow {
            self.retained.lock().unwrap().clone_from(live);
        }
    }
}

#[test]
fn import_keeps_legacy_instance_ids_and_retains_live_older_route() {
    let world = World::new("approvals-legacy-instances");
    world.catalog.add_agent(INSTANCE_OWNER);
    world.catalog.add_agent(SIBLING_OWNER);
    let clock = Clock::manual(T0);
    let config = instance_config(&clock);
    let rt = world.runtime(Arc::new(NoHooks), config.clone()).unwrap();
    let v1_hash = register_parent(&rt, 1, false);
    let first = materialize(&rt, 1, INSTANCE_OWNER);
    let sibling = materialize(&rt, 1, SIBLING_OWNER);
    let old = admit_instance(&rt, &first, "live-v1");
    let v2_hash = register_parent(&rt, 2, false);
    assert_eq!(materialize(&rt, 2, INSTANCE_OWNER), first);
    assert_eq!(materialize(&rt, 2, SIBLING_OWNER), sibling);
    let ids = [
        instance_id(&rt, &first, 1),
        instance_id(&rt, &first, 2),
        instance_id(&rt, &sibling, 1),
        instance_id(&rt, &sibling, 2),
    ];
    assert_eq!(ids.iter().collect::<HashSet<_>>().len(), 4);
    legacy_import_pending(&rt);
    rt.store().write(|tx| {
        tx.execute("INSERT INTO instance_revocations(flow_id,version,reason,revoked_at) VALUES (?1,1,'operator',?2)", params![sibling, T0])?;
        Ok(())
    }).unwrap();
    let card = json!({"kind":"card"});
    let mut v1 = package("parent", 1, "active", "parent-v1", card.clone());
    v1["code_hash"] = v1_hash;
    let mut v2 = package("parent", 2, "active", "parent-v2", card);
    v2["code_hash"] = v2_hash;
    let mut not_parent = record(&first, 1, "revoked", Some(&ids[0]), Value::Null);
    not_parent["code_hash"] = json!("11".repeat(32));
    assert_eq!(
        one(
            &rt,
            vec![
                policy(),
                v2,
                v1,
                not_parent,
                json!({"kind":"template_instance","instance_id":first,"template":"parent","version":1,"agent_id":INSTANCE_OWNER}),
            ]
        ),
        Outcome::Committed
    );
    assert!(
        !rt.approvals_import_diagnostics()
            .unwrap()
            .findings
            .iter()
            .any(|f| f.kind == "instance")
    );
    assert_eq!(
        [
            instance_id(&rt, &first, 1),
            instance_id(&rt, &first, 2),
            instance_id(&rt, &sibling, 1),
            instance_id(&rt, &sibling, 2)
        ],
        ids
    );
    assert_eq!(
        rt.revoked_install_ids(None, 10).unwrap().unwrap(),
        json!({"install_ids":[ids[2]],"next":null})
    );
    assert_eq!(
        query_i64(&rt, "SELECT count(*) FROM flow_version_event_outbox"),
        0
    );
    drop(rt);

    let host = Arc::new(RecordRoutes {
        mock: world.mock.clone(),
        flow: first.clone(),
        retained: Mutex::default(),
    });
    let rt = Runtime::new(
        Arc::new(Store::open(world.store_path(), world.durability).unwrap()),
        host.clone(),
        Arc::new(world.catalog.clone()),
        Arc::new(NoHooks),
        Some(world.source.clone()),
        config,
    )
    .unwrap();
    rt.recover().unwrap();
    assert_eq!(
        *host.retained.lock().unwrap(),
        HashSet::from([flow_route_key(&first, 1), flow_route_key(&first, 2)])
    );
    assert_eq!(rt.run(&old).unwrap().flow_version, Some(1));
    assert_eq!(common::result(&common::finish(&rt, &world, &old)), json!(1));

    let cancelled = admit_instance(&rt, &first, "now-revoked");
    let delivering = admit_instance(&rt, &sibling, "still-active");
    assert!(
        rt.store()
            .write(|tx| basal_core::install::revoke(tx, &first, 2, "operator", T0))
            .unwrap()
    );
    assert!(matches!(
        rt.resume(&cancelled).unwrap(),
        ActivationEnd::Revoked { .. }
    ));
    assert_eq!(
        common::result(&common::finish(&rt, &world, &delivering)),
        json!(2)
    );
    assert_eq!(world.mock.effects().len(), 2);
    assert_eq!(
        rt.revoked_install_ids(None, 10).unwrap().unwrap(),
        json!({"install_ids":[ids[2],ids[1]],"next":null})
    );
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
