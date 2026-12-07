#[path = "catalog_provider_secrets.rs"]
mod provider_secrets;
#[path = "catalog_card_vectors.rs"]
mod vectors;

use super::{OWNER, manifest};
use crate::common::{Fixture, Options, fixture};
use basal_core::flow_scope::ScopePublisher;
use basal_core::ids::{code_hash, hex};
use basal_host::catalog_snapshot::CatalogSnapshot;
use basal_host::consent::{Consent, DecisionSink};
use basal_host::core_host::CoreHost;
use basal_host::flow_refusal::{FlowRefusal, RefusalReason};
use basal_host::flow_scope::ScopeSession;
use basal_host::mock::MockHost;
use basal_host::routing::{ModuleOpsHost, RoutingHost};
use basal_host::subc_catalog::SubcCatalog;
use basal_host::transport::{Transport, WireError};
use basal_host::{ConsentError, InstallCard, MockCatalog};
use basal_module::{caller::Caller, module::Hosts};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicBool, Ordering},
};
use subc_protocol::scope::{ScopeEnd, ScopeRecord, ScopeRecordResult};

const SCRIPT: &str = "/*\n```\n*/\nreturn 1;\n";
const CARD: &str = "catalog-install-card";
const OTHER: &str = "agent_d1e7002e2c9b9f43";
const PACK: &str = "cortexkit--flow-board-tidy";

fn ensure_pack_copy(f: &Fixture, agent: &str) -> String {
    f.module
        .handle(
            &Caller::Core,
            "flow.instance.ensure",
            json!({
                "package":PACK,"version":3,"agent_id":agent,"generation":1
            }),
        )
        .unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn pack_manifest() -> Value {
    json!({
        "id":PACK, "version":3, "purpose":"Tidy a board",
        "explanation":"Reads a chosen calendar and posts a digest to the chosen room.",
        "trigger":{"schedule":{"interval":"1h"}},
        "abilities":[{"key":"calendar","token":"cap/calendar.read@1","scope":["calendars"]}],
        "destinations":[{"key":"digest","kind":"room"},
            {"key":"alert","kind":"notice","severity_max":"attention"}]
    })
}

fn pack_preview(m: &Value) -> Value {
    json!({"package":PACK,"version":3,"manifest":m.to_string(),"script":SCRIPT})
}

#[test]
fn pack_catalog_preview_and_registration_are_catalog_only() {
    let (f, status, cards) = setup("pack-catalog-preview");
    let m = pack_manifest();
    let preview = f
        .module
        .handle(&Caller::Core, "flow.card_preview", pack_preview(&m))
        .unwrap();
    assert_eq!(preview["card_facts"], facts(&m, None));
    assert!(f.module.rt.get_package(PACK, 3).is_err());

    let plain = request(&m, None, false);
    for caller in [Caller::Core, Caller::Operator] {
        assert_eq!(
            f.module
                .handle(&caller, "package.register", plain.clone())
                .unwrap_err()
                .code,
            "pack_template_unsupported"
        );
    }
    let mut template = m.clone();
    template["params"] = json!({"limit":{"type":"integer","min":1,"max":2}});
    template["template"] = json!({"max_per_agent":1,"max_lifetime":"1h"});
    assert_eq!(
        f.module
            .handle(&Caller::Core, "flow.card_preview", pack_preview(&template))
            .unwrap_err()
            .code,
        "pack_template_unsupported"
    );

    let mut catalog_request = plain;
    catalog_request["catalog"] = json!({"install_id":"board-tidy-v3","name":"@cortexkit/flow-board-tidy",
        "version":"3.0.0","abilities":["calendar"]});
    assert_eq!(
        f.module
            .handle(&Caller::Core, "package.register", catalog_request.clone())
            .unwrap()["outcome"],
        "card_raised",
        "catalog metadata and binding are not an approval"
    );
    assert_eq!(cards.0.lock().unwrap().len(), 1);
    assert_eq!(
        f.module
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({
                    "package":PACK,"version":3,"agent_id":OWNER,"generation":1
                })
            )
            .unwrap_err()
            .code,
        "version_pending"
    );
    *status.0.lock().unwrap() = Some(answer("approved", facts(&m, Some(OWNER))));
    catalog_request["catalog_card"] = json!({"card_id":CARD});
    catalog_request["agent_id"] = json!(OWNER);
    assert_eq!(
        f.module
            .handle(&Caller::Core, "package.register", catalog_request)
            .unwrap()["approval"],
        json!({"kind":"catalog_card","card_id":CARD})
    );
}

fn legacy_pack_binding() -> Value {
    // The pack_binding_request case from test-vectors/ck-catalog-v1/card-picks.json
    // in the Prefrontal repository at commit 3afba4a90d (tag ck-catalog-v1-card-picks-r2).
    // File SHA-256: 2d6fcc25e50b1c157dee25f2e1d8ea089a5b15a304fc0835add4bf319cbc13be.
    json!({
        "package": "cortexkit--flow-board-tidy", "version": 3,
        "code_hash": "db66caa727b9af9da0828b87c7bc8ed6ed08896f6fbd33236c9aaf327d62d909",
        "agent_id": "test-agent",
        "abilities": {"cap/calendar.read@1": {"state": "granted", "scope": {
            "calendars": ["cal-personal", "also-bound"]
        }}},
        "destinations": {
            "digest": {"kind": "room", "room_id": "room-updates"},
            "alert": {"kind": "notice", "severity_max": "attention"}
        }
    })
}

fn pack_binding() -> Value {
    let mut binding = legacy_pack_binding();
    binding["abilities"] = json!({
        "calendar": {
            "token": "cap/calendar.read@1", "provider": "cerebellum", "state": "granted",
            "scope": {"calendars":["cal-personal", "also-bound"]}, "ops":["events.list"]
        }
    });
    binding
}

#[test]
fn pack_binding_rejects_legacy_token_keys() {
    let (f, status, _) = setup("legacy-pack-binding");
    let m = pack_manifest();
    *status.0.lock().unwrap() = Some(answer("approved", facts(&m, None)));
    let registered = register(&f, &m, None, true);
    let mut legacy = legacy_pack_binding();
    legacy["code_hash"] = registered["code_hash"].clone();
    assert_eq!(
        f.module
            .handle(&Caller::Core, "package.pack_binding", legacy)
            .unwrap_err()
            .code,
        "pack_binding_invalid_params"
    );
}

#[test]
fn pack_binding_checks_keyed_requests_against_immutable_bytes() {
    let (f, status, _) = setup("pack-binding-vector");
    let m = pack_manifest();
    *status.0.lock().unwrap() = Some(answer("approved", facts(&m, None)));
    let registered = register(&f, &m, None, true);
    let apply = |input| {
        f.module
            .handle(&Caller::Core, "package.pack_binding", input)
    };
    let mut vector = pack_binding();
    assert_eq!(
        apply(vector.clone()).unwrap_err().code,
        "pack_binding_hash_mismatch"
    );
    vector["code_hash"] = registered["code_hash"].clone();
    let mut bad = vector.clone();
    bad["destinations"]["alert"]["severity_max"] = json!("warn");
    assert_eq!(
        apply(bad).unwrap_err().code,
        "pack_binding_invalid_severity"
    );
    for (caller, expected) in [
        (Caller::Operator, "not_permitted"),
        (Caller::Local, "operator_attestation_required"),
        (Caller::OperatorApp, "operator_attestation_required"),
        (
            Caller::Module {
                module_id: "cerebellum".into(),
            },
            "not_permitted",
        ),
        (crate::common::agent(OWNER), "not_permitted"),
    ] {
        assert_eq!(
            f.module
                .handle(&caller, "package.pack_binding", vector.clone())
                .unwrap_err()
                .code,
            expected
        );
    }
    let mut bad = vector.clone();
    bad["abilities"]["cap/calendar.read@1"] = bad["abilities"]["calendar"].clone();
    assert_eq!(
        apply(bad).unwrap_err().code,
        "pack_binding_undeclared_ability"
    );
    for (field, invalid) in [
        ("token", json!("cap/reminders.read@1")),
        ("provider", json!("not/a/module")),
        ("ops", json!([])),
        ("ops", json!(["events.list", "events.list"])),
        ("ops", json!([""])),
        ("scope", json!("not an object")),
        ("scope", Value::Null),
        ("scope", json!({"list":"not-declared"})),
    ] {
        let mut bad = vector.clone();
        bad["abilities"]["calendar"][field] = invalid;
        assert_eq!(
            apply(bad).unwrap_err().code,
            "pack_binding_invalid_params",
            "{field}"
        );
    }
    let mut bad = vector.clone();
    bad["destinations"]["unknown"] = bad["destinations"]["digest"].clone();
    assert_eq!(
        apply(bad).unwrap_err().code,
        "pack_binding_undeclared_destination"
    );
    let mut bad = vector.clone();
    bad["destinations"]["digest"] = bad["destinations"]["alert"].clone();
    assert_eq!(
        apply(bad).unwrap_err().code,
        "pack_binding_destination_kind_mismatch"
    );
    assert_eq!(apply(vector.clone()).unwrap(), json!({"applied":true}));
    assert_eq!(apply(vector.clone()).unwrap(), json!({"applied":false}));

    let stored = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT binding FROM package_pack_bindings
            WHERE package=?1 AND version=3 AND agent_id='test-agent'",
                [PACK],
                |row| row.get::<_, String>(0),
            )?)
        })
        .unwrap();
    let stored: Value = serde_json::from_str(&stored).unwrap();
    assert_eq!(
        stored,
        json!({"abilities":vector["abilities"],"destinations":vector["destinations"]})
    );
}

const PREFRONTAL_PACK_BINDING_REQUEST_SHA256: &str =
    "014b501b41a639b6c2d7aff8bfce36ba5a1805866bf5655167d9faf552898202";

#[test]
fn pack_binding_accepts_prefrontal_card_picks_request() {
    // Pinned package.pack_binding request from Prefrontal's
    // ck-catalog-v1/card-picks sample (see the README next to the file).
    // Hash the file bytes before parsing so a silent edit fails here
    // instead of weakening the contract check.
    let bytes = std::fs::read(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/vectors/prefrontal-card-picks-v1/pack-binding-request.json"),
    )
    .unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&bytes)),
        PREFRONTAL_PACK_BINDING_REQUEST_SHA256
    );
    let mut request: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(request["package"], PACK);
    assert_eq!(request["version"], 3);
    // The smallest manifest the recorded request binds against: the ability
    // key, token and scope names it names, and the destination keys, kinds
    // and notice ceiling it binds.
    let m = json!({
        "id": PACK, "version": 3, "purpose": "Tidy a board",
        "explanation": "Reads a chosen calendar and posts a digest to the chosen room.",
        "trigger": {"schedule": {"interval": "1h"}},
        "abilities": [{"key": "calendar", "token": "cap/calendar.read@1", "scope": ["calendar"]}],
        "destinations": [{"key": "digest", "kind": "room"},
            {"key": "alert", "kind": "notice", "severity_max": "attention"}]
    });
    let (f, status, _) = setup("prefrontal-card-picks-binding");
    *status.0.lock().unwrap() = Some(answer("approved", facts(&m, None)));
    let registered = register(&f, &m, None, true);
    // code_hash pins the request to the registered immutable bytes, so it
    // comes from this registration; the sample's hash is Prefrontal's own
    // source bytes. Everything else is sent exactly as recorded.
    request["code_hash"] = registered["code_hash"].clone();
    assert_eq!(
        f.module
            .handle(&Caller::Core, "package.pack_binding", request.clone())
            .unwrap(),
        json!({"applied": true}),
        "recorded request: {request}"
    );
    let stored: String = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT binding FROM package_pack_bindings
            WHERE package=?1 AND version=?2 AND agent_id=?3",
                (
                    request["package"].as_str().unwrap(),
                    request["version"].as_u64().unwrap() as i64,
                    request["agent_id"].as_str().unwrap_or_default(),
                ),
                |row| row.get::<_, String>(0),
            )?)
        })
        .unwrap();
    let stored: Value = serde_json::from_str(&stored).unwrap();
    assert_eq!(
        stored,
        json!({"abilities": request["abilities"], "destinations": request["destinations"]}),
        "stored binding must match the recorded request"
    );
}

#[test]
fn pack_copies_stay_held_until_effective_binding_is_complete_and_stop_on_revocation() {
    let (f, status, _) = setup("pack-copied-hold");
    let m = pack_manifest();
    *status.0.lock().unwrap() = Some(answer("approved", facts(&m, None)));
    let registered = register(&f, &m, None, true);
    assert_eq!(registered["outcome"], "approved");
    let owner = ensure_pack_copy(&f, OWNER);
    let other = ensure_pack_copy(&f, OTHER);
    let run = crate::common::admit(&f, &owner, "one");
    let check_waiting = || {
        f.module.engine.run_until_idle(20).unwrap();
        assert_eq!(
            f.module.rt.run(&run).unwrap().state,
            basal_core::RunState::Pending
        );
        assert_eq!(f.module.rt.activation_count(&run).unwrap(), 0);
    };
    let check_hold = |flow: &str, reason: Option<&str>| {
        let expected = reason.map_or(Value::Null, |reason| json!({"reason":reason}));
        let details = f
            .module
            .handle(&Caller::Operator, "flow.details", json!({"flow_id":flow}))
            .unwrap();
        assert_eq!(details["install_hold"], expected);
        for op in ["flow.overview", "flow.list"] {
            let result = f.module.handle(&Caller::Operator, op, json!({})).unwrap();
            let row = result["flows"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["flow_id"] == flow)
                .unwrap();
            assert_eq!(row["install_hold"], expected, "{op}");
            assert_eq!(row["state"], "enabled", "{op}");
        }
    };
    check_hold(&owner, Some("pack_binding_incomplete"));
    check_waiting();

    let mut binding = pack_binding();
    binding["code_hash"] = registered["code_hash"].clone();
    binding["destinations"]["alert"]["severity_max"] = json!("info");
    binding.as_object_mut().unwrap().remove("agent_id");
    let apply = |input| {
        assert_eq!(
            f.module
                .handle(&Caller::Core, "package.pack_binding", input)
                .unwrap(),
            json!({"applied":true})
        )
    };
    apply(binding.clone());
    check_hold(&owner, None);
    check_hold(&other, None);

    binding["agent_id"] = json!(OWNER);
    binding["abilities"]["calendar"]["state"] = json!("pending");
    apply(binding.clone());
    check_hold(&owner, Some("pack_binding_incomplete"));
    check_hold(&other, None);
    binding["abilities"]["calendar"]["state"] = json!("not_required");
    let notice = binding["destinations"]
        .as_object_mut()
        .unwrap()
        .remove("alert")
        .unwrap();
    apply(binding.clone());
    check_hold(&owner, Some("pack_binding_incomplete"));
    binding["destinations"]["alert"] = notice;
    apply(binding);
    check_hold(&owner, None);

    assert_eq!(
        f.module
            .handle(
                &Caller::Core,
                "package.catalog_status",
                json!({
                    "package":PACK,"version":3,"state":"revoked","observed_at_ms":3
                })
            )
            .unwrap(),
        json!({"applied":true})
    );
    f.clock.advance(10_000);
    f.module.engine.run_until_idle(20).unwrap();
    assert_eq!(
        f.module.rt.run(&run).unwrap().state,
        basal_core::RunState::Cancelled
    );
    assert_eq!(f.module.rt.activation_count(&run).unwrap(), 0);
    assert!(f.module.rt.install_hold(&owner, 3).is_none());
}

#[test]
fn pack_copies_hold_on_destinations_without_a_runtime_binding_shape() {
    for kind in ["agent_inbox", "plexus_action"] {
        let (f, status, _) = setup("pack-destination-unsupported");
        let mut m = pack_manifest();
        m["destinations"] = json!([{"key":"outside", "kind":kind}]);
        *status.0.lock().unwrap() = Some(answer("approved", facts(&m, None)));
        register(&f, &m, None, true);
        let copy = ensure_pack_copy(&f, OWNER);
        assert_eq!(
            f.module.rt.install_hold(&copy, 3).unwrap().reason,
            "pack_runtime_unavailable",
            "{kind}"
        );
    }
}

#[derive(Default)]
struct PackWire {
    status: EntorhinalStatusStandIn,
    synced: AtomicBool,
    records: Mutex<Vec<ScopeRecord>>,
    calls: Mutex<Vec<PackSend>>,
    catalog: OnceLock<Arc<CatalogSnapshot>>,
}

type PackSend = (String, String, String, Value);

impl Transport for PackWire {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(json!({"modules":[
            {"module_id":"prefrontal", "capabilities":{"provides":["flow-scopes/v1", "flow-room-post/v1", "flow-notice/v1"]}},
            {"module_id":"cerebellum", "capabilities":{"provides":["flow-scopes/v1", "cap/calendar.read@1"]},
             "roles":[{"role":"management_surface", "operations":[{"name":"ability.call","kind":"query"}],
                "config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}]}
        ]}))
    }

    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        Some(
            self.catalog
                .get_or_init(|| self.catalog_snapshot().unwrap())
                .clone(),
        )
    }

    fn supports_flow_authority(&self) -> bool {
        true
    }

    fn flow_scope_session(&self) -> Option<ScopeSession> {
        Some(ScopeSession {
            connection: 1,
            synced: self.synced.load(Ordering::SeqCst),
        })
    }

    fn publish_flow_scopes(
        &self,
        _: ScopeSession,
        records: Vec<ScopeRecord>,
        _: Vec<ScopeEnd>,
    ) -> Result<Vec<ScopeRecordResult>, WireError> {
        self.synced.store(true, Ordering::SeqCst);
        let replies = records.iter().map(|record| serde_json::from_value(json!({
            "ref":record.scope_ref, "scope_epoch":record.scope_epoch, "outcome":"created", "version":1,
        })).unwrap()).collect();
        self.records.lock().unwrap().extend(records);
        Ok(replies)
    }

    fn management(&self, module: &str, op: &str, args: Value) -> Result<Value, WireError> {
        self.status.management(module, op, args)
    }

    fn provider_ready(&self, _: &str, module: &str, op: &str) -> Result<(), FlowRefusal> {
        if self.records.lock().unwrap().last().is_some_and(|record| {
            record.carriers[0]
                .targets
                .as_ref()
                .is_some_and(|targets| targets.iter().any(|target| target == module))
        }) {
            Ok(())
        } else {
            Err(FlowRefusal::new(
                RefusalReason::TargetFlowUnsupported,
                module,
                op,
            ))
        }
    }

    fn management_for_flow(
        &self,
        route: &str,
        module: &str,
        op: &str,
        args: Value,
    ) -> Result<Value, WireError> {
        self.provider_ready(route, module, op).unwrap();
        self.calls
            .lock()
            .unwrap()
            .push((route.into(), module.into(), op.into(), args.clone()));
        match (module, op) {
            ("cerebellum", "ability.call") if args["args"]["refuse"] == true => {
                Err(WireError::Refused {
                    code: "binding_unavailable".into(),
                    message: "test provider refused".into(),
                })
            }
            ("cerebellum", "ability.call") => Ok(json!({"key":args["key"]})),
            ("prefrontal", "sink.room.post") => {
                Ok(json!({"room_id":args["room_id"],"seq":1,"replayed":false}))
            }
            ("prefrontal", "sink.notice.send" | "sink.notice.resolve") => Ok(json!({"ok":true})),
            _ => panic!("unexpected call {module}.{op}"),
        }
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("pack calls must use the flow's management route in this fixture")
    }
}

const PACK_SCRIPT: &str = "
  async function result(call) { try { return await call(); } catch (error) { return error.code; } }
  return [
    await result(() => ability.call('calendar', 'events.list', {scope:{calendars:['not-bound']}})),
    await result(() => ability.call('work', 'events.list', {})),
    await result(() => ability.call('calendar', 'events.list', {refuse:true})),
    await result(() => ability.call('calendar', 'events.write', {})),
    await result(() => ability.call('unknown', 'events.list', {})),
    await result(() => sink.room.post('$dest:alert', 'wrong kind')),
    await result(() => sink.room.post('$dest:unknown', 'unknown key')),
    await result(() => sink.room.post('rm_literal', 'literal room')),
    await result(() => sink.room.post('$dest:digest', 'bound room')),
    await result(() => sink.notice.send({destination:'$dest:alert', key:'cal', title:'Alert', severity:'attention'})),
    await result(() => sink.notice.send({destination:'$dest:alert', key:'cal', title:'Alert', severity:'info'})),
    await result(() => sink.notice.resolve({destination:'$dest:alert', key:'cal', resolution:'Read'})),
  ];
";

#[test]
fn pack_runtime_dispatches_granted_keys_after_scope_reconcile() {
    let wire = Arc::new(PackWire::default());
    let catalog = MockCatalog::standard();
    catalog.add_named_agent(OWNER, "Owner");
    catalog.set_capability("cerebellum", "cap/calendar.read@1", true);
    let ops = Arc::new(ModuleOpsHost::new(
        wire.clone(),
        Arc::new(SubcCatalog::new(wire.clone())),
    ));
    let host = Arc::new(RoutingHost::new(ops, Arc::new(CoreHost::new(wire.clone()))));
    let f = fixture(
        "pack-runtime",
        Options {
            install_gate: basal_core::InstallGate::Core,
            hosts: Some(Hosts {
                transport: wire.clone(),
                host,
                catalog: Arc::new(catalog.clone()),
                consent: Arc::new(BasalCards::default()),
                hooks: Arc::new(basal_core::NoHooks),
            }),
            ..Options::default()
        },
    );
    let mut m = pack_manifest();
    m["abilities"]
        .as_array_mut()
        .unwrap()
        .push(json!({"key":"work", "token":"cap/calendar.read@1", "scope":["calendars"]}));
    let mut proof = facts(&m, None);
    proof["code_hash"] = json!(hex(&code_hash(PACK_SCRIPT, &m.to_string())));
    *wire.status.0.lock().unwrap() = Some(answer("approved", proof));
    let mut registration = request(&m, None, true);
    registration["script"] = json!(PACK_SCRIPT);
    let registered = f
        .module
        .handle(&Caller::Core, "package.register", registration)
        .unwrap();
    let flow = ensure_pack_copy(&f, OWNER);
    let rt = &f.module.rt;
    let dry_run = || {
        f.module
            .handle(
                &Caller::Operator,
                "flow.dry_run",
                json!({
                    "flow_id":flow, "mode":"live", "trigger":{}
                }),
            )
            .unwrap()
    };
    let dry = dry_run();
    assert_eq!(dry["summary"]["mode"], "capture");
    let calls = &dry["summary"]["runs"][0]["calls"];
    assert_eq!(calls[0]["args"]["key"], "calendar");
    assert_eq!(calls[0]["action"], "captured");
    assert_eq!(
        calls[0]["note"],
        "op not checked: no bound op list for this ability"
    );
    assert_eq!(calls[8]["args"]["room_id"], "$dest:digest");
    assert_eq!(calls[8]["action"], "captured");
    assert_eq!(calls[10]["args"]["destination"], "$dest:alert");
    assert_eq!(calls[10]["action"], "captured");
    assert!(wire.calls.lock().unwrap().is_empty());

    let binding_woke_publisher = Arc::new(AtomicBool::new(false));
    let wake = binding_woke_publisher.clone();
    rt.on_work(Arc::new(move || wake.store(true, Ordering::SeqCst)));
    let mut publisher = ScopePublisher::default();
    let targets = || {
        wire.records.lock().unwrap().last().unwrap().carriers[0]
            .targets
            .clone()
            .unwrap()
    };
    let reconcile = |publisher: &mut ScopePublisher| {
        assert!(
            !publisher.reconcile(rt, &*wire),
            "{:?}",
            rt.flow_scope_issues()
        );
    };
    let apply = |input: &Value| {
        assert_eq!(
            f.module
                .handle(&Caller::Core, "package.pack_binding", input.clone())
                .unwrap()["applied"],
            true
        )
    };
    let mut binding = pack_binding();
    binding["code_hash"] = registered["code_hash"].clone();
    binding["agent_id"] = json!(OWNER);
    binding["destinations"]["digest"]["room_id"] = json!("rm_updates");
    binding["destinations"]["alert"]["severity_max"] = json!("info");
    binding["abilities"]["work"] = binding["abilities"]["calendar"].clone();
    binding["abilities"]["work"]["scope"] = json!({"calendars":["work-only"]});
    binding["abilities"]["calendar"]["state"] = json!("pending");
    binding["abilities"]["work"]["state"] = json!("pending");
    apply(&binding);
    reconcile(&mut publisher);
    assert_eq!(targets(), ["prefrontal"]);
    let run = crate::common::admit(&f, &flow, "bound-runtime");
    f.module.engine.run_until_idle(20).unwrap();
    assert_eq!(rt.run(&run).unwrap().state, basal_core::RunState::Pending);
    assert!(wire.calls.lock().unwrap().is_empty());

    binding_woke_publisher.store(false, Ordering::SeqCst);
    binding["abilities"]["calendar"]["state"] = json!("granted");
    binding["abilities"]["work"]["state"] = json!("granted");
    apply(&binding);
    assert!(binding_woke_publisher.load(Ordering::SeqCst));
    assert!(rt.install_hold(&flow, 3).is_none());
    f.clock.advance(10_000);
    f.module.engine.run_until_idle(20).unwrap();
    assert_eq!(rt.run(&run).unwrap().state, basal_core::RunState::Pending);
    assert_eq!(rt.activation_count(&run).unwrap(), 0);
    assert_eq!(targets(), ["prefrontal"]);
    assert!(wire.calls.lock().unwrap().is_empty());

    reconcile(&mut publisher);
    assert_eq!(targets(), ["cerebellum", "prefrontal"]);
    let dry = dry_run();
    let calls = &dry["summary"]["runs"][0]["calls"];
    assert!(calls[0].get("note").is_none());
    assert_eq!(calls[3]["outcome"]["rejected"], "ability_op_unknown");
    assert!(wire.calls.lock().unwrap().is_empty());

    f.clock.advance(10_000);
    f.module.engine.run_until_idle(20).unwrap();
    let result = |run: &str| -> Value {
        serde_json::from_str(rt.run(run).unwrap().result.as_deref().expect("pack ran")).unwrap()
    };
    let expected = json!([
        {"key":"calendar"}, {"key":"work"}, "binding_unavailable", "ability_op_unknown", "ability_unbound",
        "destination_kind_mismatch", "destination_unbound", "destination_unbound",
        {"room_id":"rm_updates","seq":1,"replayed":false}, "notice_severity_above_grant",
        {"ok":true}, {"ok":true}
    ]);
    assert_eq!(result(&run), expected);
    let sent = wire.calls.lock().unwrap().clone();
    assert_eq!(sent.len(), 6);
    let route = basal_host::flow_scope::route_key(&flow, Some(3));
    assert!(sent.iter().all(|call| call.0 == route));
    assert_eq!(
        sent[0].3,
        json!({
            "key":"calendar","token":"cap/calendar.read@1","op":"events.list", "args":{"scope":{"calendars":["not-bound"]}},
            "scope":{"calendars":["cal-personal","also-bound"]}
        })
    );
    assert_eq!(
        sent[1].3,
        json!({
            "key":"work","token":"cap/calendar.read@1","op":"events.list","args":{},"scope":{"calendars":["work-only"]}
        })
    );
    assert_eq!(sent[3].3["room_id"], "rm_updates");
    assert_eq!(sent[4].3["severity"], "info");
    assert!(sent[4].3.get("destination").is_none());
    assert!(sent[5].3.get("destination").is_none());
    assert_eq!(sent[5].3["resolution"], "Read");

    catalog.set_capability("cerebellum", "cap/calendar.read@1", false);
    let changed = crate::common::admit(&f, &flow, "provider-changed");
    f.module.engine.run_until_idle(20).unwrap();
    assert_eq!(result(&changed)[0], "ability_provider_changed");
    assert_eq!(wire.calls.lock().unwrap().len(), 9);

    catalog.set_capability("cerebellum", "cap/calendar.read@1", true);
    binding["abilities"]["calendar"]["state"] = json!("not_required");
    binding["abilities"]["work"]["state"] = json!("not_required");
    apply(&binding);
    let ungranted = crate::common::admit(&f, &flow, "ungranted-before-reconcile");
    f.module.engine.run_until_idle(20).unwrap();
    assert_eq!(result(&ungranted)[0], "ability_unbound");
    assert_eq!(wire.calls.lock().unwrap().len(), 12);
    binding["abilities"]["calendar"]["state"] = json!("refused");
    apply(&binding);
    reconcile(&mut publisher);
    assert_eq!(targets(), ["prefrontal"]);
}

#[derive(Default)]
struct EntorhinalStatusStandIn(
    Mutex<Option<Value>>,
    Mutex<Vec<Value>>,
    Mutex<std::collections::VecDeque<Result<Value, WireError>>>,
);

impl Transport for EntorhinalStatusStandIn {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(json!({"modules":[]}))
    }

    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        if (module, op) == ("claustrum", "secret.request_flow_approval") {
            self.1.lock().unwrap().push(params);
            return self
                .2
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected vault call");
        }
        assert_eq!(
            (module, op, params),
            ("entorhinal", "catalog.card_status", json!({"card_id":CARD}))
        );
        self.0
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| WireError::NeverSent("stand-in disconnected".into()))
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("a management status read cannot use a tool route");
    }
}

#[derive(Default)]
struct BasalCards(Mutex<Vec<Value>>);

impl Consent for BasalCards {
    fn install_catalog(&self) -> Result<(String, Vec<Value>), ConsentError> {
        Ok((
            "cingulate".into(),
            vec![json!({"module_id":"cingulate","capabilities":{"provides":[
            "consent/v1", basal_core::card_render::CARD_EXPLANATIONS, basal_core::card_render::CARD_TEXT
            ]}})],
        ))
    }

    fn file_install(&self, _: &str, request: &Value, _: &InstallCard) -> Result<String, WireError> {
        let mut cards = self.0.lock().unwrap();
        cards.push(request.clone());
        Ok(format!("basal-card-{}", cards.len()))
    }

    fn attach(&self, _: Arc<dyn DecisionSink>) {}
}

fn setup(tag: &str) -> (Fixture, Arc<EntorhinalStatusStandIn>, Arc<BasalCards>) {
    let status = Arc::new(EntorhinalStatusStandIn::default());
    let cards = Arc::new(BasalCards::default());
    let catalog = MockCatalog::standard();
    catalog.add_named_agent(OWNER, "Owner");
    catalog.add_named_agent(OTHER, "Other");
    let f = fixture(
        tag,
        Options {
            hosts: Some(catalog_hosts(status.clone(), cards.clone(), catalog)),
            ..Options::default()
        },
    );
    (f, status, cards)
}

fn catalog_hosts(
    status: Arc<EntorhinalStatusStandIn>,
    cards: Arc<BasalCards>,
    catalog: MockCatalog,
) -> Hosts {
    Hosts {
        transport: status,
        host: Arc::new(MockHost::new()),
        consent: cards,
        catalog: Arc::new(catalog),
        hooks: Arc::new(basal_core::NoHooks),
    }
}

fn request(m: &Value, agent: Option<&str>, source: bool) -> Value {
    let mut args = json!({"script":SCRIPT,"manifest":m.to_string()});
    if source {
        args["catalog_card"] = json!({"card_id":CARD});
    }
    if let Some(agent) = agent {
        args["agent_id"] = json!(agent);
    }
    args
}

fn facts(m: &Value, agent: Option<&str>) -> Value {
    let mut facts = json!({"basal_id":m["id"],"version":m["version"],"code_hash":hex(&code_hash(SCRIPT, &m.to_string())),"audience":m["audience"]});
    if let Some(agent) = agent {
        facts["agent_id"] = json!(agent);
    }
    facts
}

fn preview_input(m: &Value, agent: Option<&str>) -> Value {
    let mut input = request(m, agent, false);
    input["package"] = m["id"].clone();
    input["version"] = m["version"].clone();
    input
}

fn answer(state: &str, proof: Value) -> Value {
    json!({"state":state,"subject":{"name":"@example/flow","version":"1.0.0"},"answered_at_ms":1,"facts":{"prefrontal":proof}})
}

fn pinned_reply(name: &str) -> Value {
    let vectors: Value =
        serde_json::from_str(include_str!("../vectors/ck-catalog-v1/card-proof.json")).unwrap();
    vectors["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["name"] == name)
        .unwrap()["reply"]
        .clone()
}

fn register(f: &Fixture, m: &Value, agent: Option<&str>, source: bool) -> Value {
    f.module
        .handle(&Caller::Core, "package.register", request(m, agent, source))
        .unwrap()
}

fn ensure(f: &Fixture, agent: &str) -> Result<Value, basal_module::ops::OpError> {
    f.module.handle(
        &Caller::Core,
        "flow.instance.ensure",
        json!({"package":"dark-wake","version":1,"agent_id":agent,"generation":1}),
    )
}

#[test]
fn catalog_provider_secret_requires_connect_inputs() {
    let (f, _, _) = setup("catalog-provider-connect");
    let mut m = manifest(1);
    m["secrets"] = json!([{
        "provider":"github",
        "target":{"scheme":"https","host":"api.github.com","path":"/repos"},
        "methods":["GET"]
    }]);
    let error = f
        .module
        .handle(
            &Caller::Core,
            "flow.card_preview",
            preview_input(&m, Some(OWNER)),
        )
        .unwrap_err();
    assert_eq!(error.code, "connect_ref_required");
}

#[test]
fn catalog_preview_words_self_audience_without_showing_the_code_hash() {
    let (f, _, _) = setup("catalog-preview-self-audience");
    let mut m = crate::common::events_manifest("dark-wake");
    m["audience"] = json!({"kind":"agent","id":"$self"});
    m["sinks"][0]["agent"] = json!("$audience");
    for (agent, audience) in [
        (Some(OWNER), "Audience: Owner"),
        (
            Some("agent_0000000000000000"),
            "Audience: the Alfonso it's installed for",
        ),
        (None, "Audience: the Alfonso it's installed for"),
    ] {
        let input = preview_input(&m, agent);
        for input in [input.clone(), json!({"flows":[input]})] {
            let reply = f
                .module
                .handle(&Caller::Core, "flow.card_preview", input)
                .unwrap();
            let section = reply["card_section"].as_str().unwrap();
            assert!(section.lines().any(|line| line == audience), "{section}");
            assert!(!section.contains("$self"), "{section}");
            assert!(!section.contains("Code hash"), "{section}");
        }
    }
}

#[test]
fn catalog_preview_uses_the_basal_presentation_without_registering() {
    let (f, _, cards) = setup("catalog-preview");
    let m = manifest(1);
    let input = preview_input(&m, Some(OWNER));
    let preview = f
        .module
        .handle(&Caller::Core, "flow.card_preview", input.clone())
        .unwrap();
    assert_eq!(preview["card_facts"], facts(&m, Some(OWNER)));
    assert!(f.module.rt.get_package("dark-wake", 1).is_err());
    assert!(cards.0.lock().unwrap().is_empty());
    assert!(
        f.module
            .handle(&Caller::Operator, "flow.card_preview", input.clone())
            .is_err()
    );
    assert!(
        f.module
            .handle(&crate::common::agent(OWNER), "flow.card_preview", input)
            .is_err()
    );

    assert_eq!(register(&f, &m, None, false)["outcome"], "card_raised");
    let captured = cards.0.lock().unwrap();
    let card = &captured[0];
    let mut lines = vec![
        card["title"].as_str().unwrap().to_owned(),
        card["prompt"].as_str().unwrap().to_owned(),
    ];
    let row = |r: &Value| {
        format!(
            "{}: {}",
            r["label"].as_str().unwrap(),
            r["value"].as_str().unwrap()
        )
    };
    let captured_facts = card["facts"].as_array().unwrap();
    assert!(
        captured_facts
            .iter()
            .any(|fact| fact["label"] == "Code hash")
    );
    lines.extend(
        captured_facts
            .iter()
            .filter(|fact| fact["label"] != "Code hash")
            .map(row),
    );
    lines.push(format!(
        "What it does: {}",
        card["explanation"]["text"].as_str().unwrap()
    ));
    lines.extend(
        card["warnings"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|warning| warning.as_str().unwrap().to_owned()),
    );
    lines.extend(
        card["capabilities"]["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(row),
    );
    assert_eq!(card["source"]["text"], SCRIPT);
    lines.push(format!(
        "Source (JavaScript)\n````javascript\n{}````",
        card["source"]["text"].as_str().unwrap(),
    ));
    assert_eq!(
        preview.to_string(),
        json!({"card_section":lines.join("\n"),"card_facts":facts(&m, Some(OWNER))}).to_string()
    );
    assert!(
        lines
            .join("\n")
            .starts_with("New flow\nInstall dark wake?\n")
    );
    println!("sample preview: {} bytes", lines.join("\n").len());
}

#[test]
fn catalog_preview_and_register_share_one_card_in_request_order() {
    let (f, status, cards) = setup("catalog-preview-batch");
    let first = manifest(1);
    let mut template = manifest(1);
    template["id"] = json!("bounded-template");
    template["params"] = json!({"count":{"type":"integer","min":1,"max":2}});
    template["template"] = json!({"max_per_agent":1,"max_lifetime":"1h"});
    let mut last = manifest(1);
    last["id"] = json!("alpha-flow");
    let inputs = [&first, &template, &last].map(|m| preview_input(m, Some(OWNER)));
    let preview = |input| f.module.handle(&Caller::Core, "flow.card_preview", input);
    let batch = preview(json!({"flows":inputs})).unwrap();
    let [a, b, c] = inputs.map(|input| {
        preview(input).unwrap()["card_section"]
            .as_str()
            .unwrap()
            .to_owned()
    });
    assert_eq!(
        batch["card_section"],
        format!("{a}\n\n{b}\nNeeds separate Basal approval.\n\n{c}")
    );
    let mut template_facts = facts(&template, Some(OWNER));
    template_facts["requires_basal_approval"] = json!(true);
    assert_eq!(
        batch["card_facts"],
        json!({"flows":[facts(&first, Some(OWNER)),template_facts,facts(&last, Some(OWNER))]})
    );
    for m in [&first, &template, &last] {
        assert!(
            f.module
                .rt
                .get_package(m["id"].as_str().unwrap(), 1)
                .is_err()
        );
    }
    assert!(cards.0.lock().unwrap().is_empty());

    *status.0.lock().unwrap() = Some(answer("approved", batch["card_facts"].clone()));
    for m in [&last, &first] {
        assert_eq!(
            register(&f, m, Some(OWNER), true)["approval"],
            json!({"kind":"catalog_card","card_id":CARD})
        );
    }
    assert!(cards.0.lock().unwrap().is_empty());
    assert_eq!(
        register(&f, &template, Some(OWNER), true)["outcome"],
        "card_raised"
    );
    assert_eq!(cards.0.lock().unwrap().len(), 1);
}

#[test]
fn catalog_preview_rejects_mixed_agents_duplicates_and_bad_flow_counts() {
    let (f, _, _) = setup("catalog-preview-batch-invalid");
    let first = manifest(1);
    let mut second = manifest(1);
    second["id"] = json!("second-flow");
    let code = |flows| {
        f.module
            .handle(&Caller::Core, "flow.card_preview", json!({"flows":flows}))
            .unwrap_err()
            .code
    };
    let named = preview_input(&first, Some(OWNER));
    for agent in [Some(OTHER), None] {
        assert_eq!(
            code(vec![named.clone(), preview_input(&second, agent)]),
            "mixed_agent_ids"
        );
    }
    assert_eq!(code(vec![named.clone(), named.clone()]), "duplicate_flow");
    assert_eq!(code(vec![]), "invalid_params");
    assert_eq!(code(vec![named; 65]), "invalid_params");
}

#[test]
fn catalog_preview_enforces_the_serialized_batch_facts_limit() {
    let (f, status, cards) = setup("catalog-preview-batch-size");
    let m = manifest(1);
    let base = json!({"flows":[facts(&m, Some(""))]}).to_string().len();
    let at_cap = "a".repeat(16_384 - base);
    let over_cap = format!("{at_cap}a");
    let preview = |agent| {
        f.module.handle(
            &Caller::Core,
            "flow.card_preview",
            json!({"flows":[preview_input(&m, Some(agent))]}),
        )
    };
    let proof = preview(&at_cap).unwrap()["card_facts"].clone();
    assert_eq!(proof.to_string().len(), 16_384);
    assert_eq!(preview(&over_cap).unwrap_err().code, "card_facts_too_large");

    *status.0.lock().unwrap() = Some(answer(
        "approved",
        json!({"flows":[facts(&m, Some(&over_cap))]}),
    ));
    assert_eq!(
        register(&f, &m, Some(&over_cap), true)["outcome"],
        "card_raised"
    );
    *status.0.lock().unwrap() = Some(answer("approved", proof));
    assert_eq!(
        register(&f, &m, Some(&at_cap), true)["approval"]["kind"],
        "catalog_card"
    );
    assert_eq!(cards.0.lock().unwrap().len(), 1);
}

#[test]
fn catalog_preview_refuses_bad_manifests_and_registration_refuses_secrets() {
    let (f, status, cards) = setup("catalog-preview-refuse");
    let mut m = manifest(1);
    m.as_object_mut().unwrap().remove("explanation");
    let mut input = request(&m, None, false);
    input["package"] = m["id"].clone();
    input["version"] = m["version"].clone();
    let baseline = f
        .module
        .handle(&Caller::Core, "package.register", request(&m, None, false))
        .unwrap_err();
    assert_eq!(baseline.code, "explanation_required");
    assert_eq!(
        f.module
            .handle(&Caller::Core, "flow.card_preview", input)
            .unwrap_err()
            .code,
        baseline.code
    );
    let mut m = manifest(1);
    m["secrets"] = json!([]);
    *status.0.lock().unwrap() = Some(answer("approved", facts(&m, None)));
    let baseline = f
        .module
        .handle(&Caller::Core, "package.register", request(&m, None, false))
        .unwrap_err();
    assert_eq!(baseline.code, "secrets_require_flow_install");
    assert_eq!(
        f.module
            .handle(&Caller::Core, "package.register", request(&m, None, true))
            .unwrap_err()
            .code,
        baseline.code
    );
    assert!(cards.0.lock().unwrap().is_empty());
    assert!(f.module.rt.get_package("dark-wake", 1).is_err());
}

#[test]
fn catalog_preview_matches_tagged_fact_types() {
    let (f, _, _) = setup("catalog-fact-types");
    let check = pinned_reply("card_facts_pass_through");
    let approved = pinned_reply("card_status_approved");
    assert_eq!(approved["facts"]["prefrontal"], check["card_facts"]);
    let agent = check["card_facts"]["agent_id"].as_str().unwrap();
    let m = json!({
        "id":check["card_facts"]["basal_id"], "version":3,
        "purpose":"Compare catalog approval facts.",
        "explanation":"Tests the catalog card fact shapes.",
        "trigger":{"schedule":{"interval":"1m"}},
        "audience":{"kind":"agent","id":"$self"}
    });
    let mut input = request(&m, Some(agent), false);
    input["package"] = m["id"].clone();
    input["version"] = m["version"].clone();
    let preview = f
        .module
        .handle(&Caller::Core, "flow.card_preview", input)
        .unwrap();

    // The sample supplies no matching source bytes. Compare the fact shape
    // using the test package's hash and its stored $self audience placeholder.
    let mut expected = approved["facts"]["prefrontal"].clone();
    assert!(expected["code_hash"].is_string());
    assert!(expected["audience"]["id"].is_string());
    expected["code_hash"] = json!(hex(&code_hash(SCRIPT, &m.to_string())));
    expected["audience"]["id"] = json!("$self");
    assert_eq!(preview["card_facts"], expected);
}

#[test]
fn catalog_card_approves_only_the_named_copy_and_remembers_the_card() {
    let (f, status, cards) = setup("catalog-scoped");
    let m = manifest(1);
    *status.0.lock().unwrap() = Some(answer("approved", facts(&m, Some(OWNER))));
    let approval = json!({"kind":"catalog_card","card_id":CARD});
    let got = register(&f, &m, Some(OWNER), true);
    assert_eq!(got["outcome"], "approved");
    assert_eq!(got["card_id"], Value::Null);
    assert_eq!(got["approval"], approval);
    assert_eq!(register(&f, &m, Some(OWNER), true)["new"], false);
    assert_eq!(
        f.module.rt.install_status("dark-wake", Some(1)).unwrap()["state"],
        "pending"
    );
    assert_eq!(ensure(&f, OTHER).unwrap_err().code, "version_pending");
    let owner = ensure(&f, OWNER).unwrap();
    let id = owner["flow_id"].as_str().unwrap();
    let details = f
        .module
        .handle(&Caller::Operator, "flow.details", json!({"flow_id":id}))
        .unwrap();
    assert_eq!(details["approval"], approval);
    assert_eq!(
        f.module.rt.install_status(id, Some(1)).unwrap()["approval"],
        approval
    );
    assert!(cards.0.lock().unwrap().is_empty());
    *status.0.lock().unwrap() = Some(answer("approved", facts(&m, Some(OTHER))));
    assert_eq!(register(&f, &m, Some(OTHER), true)["approval"], approval);
    assert!(ensure(&f, OTHER).is_ok());
    assert!(cards.0.lock().unwrap().is_empty());
    f.module
        .handle(
            &Caller::Core,
            "package.catalog_status",
            json!({"package":"dark-wake","version":1,"state":"revoked","observed_at_ms":3}),
        )
        .unwrap();
    assert_eq!(
        f.module.rt.install_status(id, Some(1)).unwrap()["state"],
        "revoked"
    );
    assert_eq!(ensure(&f, OWNER).unwrap_err().code, "version_revoked");
}

#[test]
fn catalog_card_without_an_agent_approves_the_package_version() {
    let (f, status, cards) = setup("catalog-global");
    let m = manifest(1);
    *status.0.lock().unwrap() = Some(answer("approved", facts(&m, None)));
    let got = register(&f, &m, None, true);
    assert_eq!(
        got["approval"],
        json!({"kind":"catalog_card","card_id":CARD})
    );
    assert_eq!(got["card_id"], Value::Null);
    assert!(ensure(&f, OTHER).is_ok());
    assert!(cards.0.lock().unwrap().is_empty());
}

#[test]
fn catalog_card_unusable_proofs_fall_back_to_basal() {
    let (f, status, cards) = setup("catalog-mismatch");
    for (index, case) in [
        "basal_id",
        "version",
        "code_hash",
        "audience",
        "agent_id",
        "agent_missing",
        "agent_extra",
        "pending",
        "declined",
        "expired",
        "unknown",
        "failed_read",
        "wrong_module",
    ]
    .into_iter()
    .enumerate()
    {
        let mut m = manifest(1);
        m["id"] = json!(format!("catalog-{index}"));
        let agent = (case != "agent_extra").then_some(OWNER);
        let mut proof = facts(&m, Some(OWNER));
        let mut reply = match case {
            "pending" | "declined" | "expired" | "unknown" => {
                pinned_reply(&format!("card_status_{case}"))
            }
            "agent_extra" => answer("approved", proof),
            "agent_missing" => answer("approved", facts(&m, None)),
            "failed_read" | "wrong_module" => answer("approved", proof),
            field => {
                proof[field] = json!("mismatch");
                answer("approved", proof)
            }
        };
        if case == "wrong_module" {
            reply["facts"] = json!({"not-prefrontal":facts(&m, agent)});
        }
        *status.0.lock().unwrap() = (case != "failed_read").then_some(reply);
        let got = register(&f, &m, agent, true);
        assert_eq!(got["outcome"], "card_raised", "{case}");
        assert_ne!(got["card_id"], CARD, "{case}");
        assert_eq!(cards.0.lock().unwrap().len(), index + 1, "{case}");
    }
}

#[test]
fn catalog_card_batch_checks_identity_bytes_and_scope_before_approving() {
    let (f, status, cards) = setup("catalog-batch-mismatch");
    for (index, case) in [
        "missing",
        "version",
        "code_hash",
        "audience",
        "agent_id",
        "duplicate",
    ]
    .into_iter()
    .enumerate()
    {
        let mut m = manifest(1);
        m["id"] = json!(format!("batch-{index}"));
        let proof = facts(&m, Some(OWNER));
        let mut other = proof.clone();
        other["basal_id"] = json!("other-flow");
        let mut entry = proof.clone();
        let mut flows = vec![other];
        match case {
            "missing" => {}
            "duplicate" => flows.extend([entry, proof]),
            "version" => {
                entry["version"] = json!(2);
                flows.push(entry);
            }
            field => {
                entry[field] = json!("mismatch");
                flows.push(entry);
            }
        }
        *status.0.lock().unwrap() = Some(answer("approved", json!({"flows":flows})));
        assert_eq!(
            register(&f, &m, Some(OWNER), true)["outcome"],
            "card_raised",
            "{case}"
        );
        assert_eq!(cards.0.lock().unwrap().len(), index + 1, "{case}");
    }
}

#[test]
fn catalog_card_template_needs_an_earlier_approved_template_and_an_unbound_proof() {
    let (f, status, cards) = setup("catalog-template");
    let apply = |m: &Value, agent| {
        *status.0.lock().unwrap() = Some(answer("approved", facts(m, agent)));
        register(&f, m, agent, true)
    };
    let ordinary = manifest(1);
    assert_eq!(apply(&ordinary, None)["outcome"], "approved");
    let mut m = manifest(2);
    m["params"] = json!({"count":{"type":"integer","min":1,"max":2}});
    m["template"] = json!({"max_per_agent":1,"max_lifetime":"1h"});
    m["changes"] = json!("Introduce a bounded template.");
    let preview = |m: &Value, agent| {
        f.module
            .handle(
                &Caller::Core,
                "flow.card_preview",
                json!({"flows":[preview_input(m, agent)]}),
            )
            .unwrap()["card_facts"]["flows"][0]
            .clone()
    };
    assert_eq!(preview(&m, None)["requires_basal_approval"], true);
    assert_eq!(
        apply(&m, None)["outcome"],
        "card_raised",
        "ordinary predecessor"
    );
    m["version"] = json!(3);
    assert_eq!(
        apply(&m, None)["outcome"],
        "card_raised",
        "pending template predecessor"
    );
    f.module.rt.approve_package_fixture("dark-wake", 2).unwrap();
    m["version"] = json!(4);
    assert_eq!(preview(&m, Some(OWNER))["requires_basal_approval"], true);
    assert_eq!(
        apply(&m, Some(OWNER))["outcome"],
        "card_raised",
        "bound template proof"
    );
    m["version"] = json!(5);
    assert_eq!(preview(&m, None), facts(&m, None));
    assert_eq!(apply(&m, None)["approval"]["kind"], "catalog_card");
    assert_eq!(cards.0.lock().unwrap().len(), 3);
}
