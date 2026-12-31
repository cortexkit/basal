use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use basal_host::consent::{Consent, DecisionSink};
use basal_host::install_settings::{InstallMode, InstallSettings};
use basal_host::transport::{Transport, WireError};
use basal_host::{
    CardDecision, Catalog, ConsentError, EventDecl, InstallCard, MockCatalog, MockConsent, OpDecl,
    OpKind, mock::MockHost,
};
use basal_module::module::Hosts;

use super::*;

#[path = "activation_drift.rs"]
mod activation_drift;
#[path = "persona_filing.rs"]
mod persona_filing;
#[path = "persona_switch.rs"]
mod persona_switch;

const SCRIPT: &str = "return 1;";

fn persona(source: Value) -> Value {
    json!({"id":"test.persona-1", "digest":"a".repeat(64), "source":source})
}

fn package(id: &str) -> Value {
    json!({"id":id,"version":1,"purpose":"Check persona registration.",
        "explanation":"Runs on a timer for the agent assigned to this package.",
        "trigger":{"schedule":{"interval":"15m"}}})
}

fn register_args(script: &str, manifest: &Value, persona: Value) -> Value {
    json!({"script":script,"manifest":manifest.to_string(),"persona":persona})
}

fn ensure_args(id: &str) -> Value {
    json!({"package":id,"version":1,"agent_id":OWNER,"generation":1})
}

fn no_registration(f: &Fixture) {
    for table in [
        "package_versions",
        "package_approvals",
        "package_tool_policies",
        "package_personas",
        "package_owners",
        "package_cards",
    ] {
        assert_eq!(count(f, table), 0, "{table}");
    }
}

#[test]
fn strict_shape_and_stamped_source_precede_writes() {
    let f = setup("persona-admission");
    let id = "persona-admission";
    let manifest = package(id);
    let mut malformed = vec![
        Value::Null,
        json!([]),
        persona(json!({"kind":"person","module":"prefrontal"})),
        persona(json!({"kind":"catalog","catalog_install_id":"x","publisher":"no space"})),
        persona(json!({"kind":"module","module":""})),
        persona(json!({"kind":"agent","agent_id":"agent_"})),
        persona(json!({"kind":"agent","agent_id":"agent_x","publisher":"y"})),
    ];
    let mut p = persona(json!({"kind":"person"}));
    p["id"] = json!("Uppercase");
    malformed.push(p);
    let mut p = persona(json!({"kind":"person"}));
    p["digest"] = json!("A".repeat(64));
    malformed.push(p);
    let mut p = persona(json!({"kind":"person"}));
    p["unasked"] = json!(true);
    malformed.push(p);
    for persona in malformed {
        let reg = f
            .module
            .handle(
                &Caller::Core,
                "package.register",
                register_args(SCRIPT, &manifest, persona.clone()),
            )
            .unwrap_err();
        let mut ensure = ensure_args(id);
        ensure["persona"] = persona.clone();
        let ensured = f
            .module
            .handle(&Caller::Core, "flow.instance.ensure", ensure)
            .unwrap_err();
        assert_eq!(reg.code, "invalid_params", "{persona}");
        assert_eq!(ensured.code, "invalid_params", "{persona}");
    }

    let module = Caller::Module {
        module_id: "magic-context".into(),
    };
    let person = persona(json!({"kind":"person"}));
    let wrong_module = persona(json!({"kind":"module","module":"magic-context"}));
    for (caller, persona) in [
        (&Caller::Core, wrong_module.clone()),
        (&module, person.clone()),
    ] {
        let refused = f
            .module
            .handle(
                caller,
                "package.register",
                register_args(SCRIPT, &manifest, persona),
            )
            .unwrap_err();
        assert_eq!(refused.code, "persona_source_mismatch");
        assert_eq!(refused.detail.unwrap()["persona"]["approved"], false);
    }
    let mut ensure = ensure_args(id);
    ensure["persona"] = wrong_module;
    assert_eq!(
        f.module
            .handle(&Caller::Core, "flow.instance.ensure", ensure)
            .unwrap_err()
            .code,
        "persona_source_mismatch"
    );
    no_registration(&f);
    assert_eq!(count(&f, "instance_generations"), 0);

    let mut ensure = ensure_args(id);
    ensure["project_id"] = json!("project_example");
    ensure["persona"] = person;
    assert_eq!(
        f.module
            .handle(&Caller::Core, "flow.instance.ensure", ensure)
            .unwrap_err()
            .code,
        "invalid_params"
    );
}

#[test]
fn module_source_approves_and_ensure_can_admit_a_run() {
    let f = setup("persona-approved");
    for (id, module, caller) in [
        ("persona-core", "prefrontal", Caller::Core),
        (
            "persona-mc",
            "magic-context",
            Caller::Module {
                module_id: "magic-context".into(),
            },
        ),
    ] {
        let mut m = package(id);
        m["ops"] = json!([{"module":"mock","op":"send"},{"module":"mock","op":"echo"}]);
        let source = json!({"kind":"module","module":module});
        let request_persona = persona(source.clone());
        let reply = f
            .module
            .handle(
                &caller,
                "package.register",
                register_args(SCRIPT, &m, request_persona.clone()),
            )
            .unwrap();
        assert_eq!(reply["state"], "approved");
        assert_eq!(reply["approval"], json!({"kind":"persona"}));
        assert_eq!(reply["card_id"], Value::Null);
        assert_eq!(
            reply["persona"],
            json!({"approved":true,"reason":null,"grew":[],"card":"none"})
        );
        f.module.rt.store().read(|conn| {
            let (state, approval, rule, id, digest, stored_source, kinds): (String, String, String, String, String, String, String) = conn.query_row(
                "SELECT state,approval_kind,approval_rule,persona_id,digest,source,op_kinds
                 FROM package_approvals JOIN package_personas USING(package,version) WHERE package=?1", [id],
                |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?)))?;
            assert_eq!([state.as_str(), approval.as_str(), rule.as_str()], ["approved", "policy", "persona"]);
            assert_eq!(id, request_persona["id"]);
            assert_eq!(digest, request_persona["digest"]);
            assert_eq!(serde_json::from_str::<Value>(&stored_source).unwrap(), source);
            assert_eq!(serde_json::from_str::<Value>(&kinds).unwrap(), json!([
                {"module":"mock","op":"echo","kind":"query"},
                {"module":"mock","op":"send","kind":"mutate"},
            ]));
            Ok(())
        }).unwrap();
        let mut ensure = ensure_args(id);
        ensure["persona"] = request_persona;
        let ensured = f
            .module
            .handle(&caller, "flow.instance.ensure", ensure)
            .unwrap();
        let flow = ensured["flow_id"].as_str().unwrap();
        let run = f
            .module
            .rt
            .admit_trigger(flow, "persona-test", basal_proto::JsonText::null())
            .unwrap();
        assert!(
            matches!(run, basal_core::Admission::Admitted { .. }),
            "{run:?}"
        );
    }
    assert_eq!(count(&f, "package_cards"), 0);
    assert!(f.consent.cards().is_empty());
}

#[derive(Default)]
struct CaptureCard(Mutex<Vec<Value>>);

impl Consent for CaptureCard {
    fn install_catalog(&self) -> Result<(String, Vec<Value>), ConsentError> {
        Ok((
            "cingulate".into(),
            vec![json!({"module_id":"cingulate","capabilities":{"provides":[
                "consent/v1", basal_core::card_render::CARD_EXPLANATIONS, basal_core::card_render::CARD_TEXT
            ]}})],
        ))
    }

    fn file_install(&self, _: &str, request: &Value, _: &InstallCard) -> Result<String, WireError> {
        self.0.lock().unwrap().push(request.clone());
        Ok("card-1".into())
    }

    fn attach(&self, _: Arc<dyn DecisionSink>) {}
}

fn hosts(catalog: Arc<dyn Catalog>, consent: Arc<dyn Consent>) -> Hosts {
    Hosts {
        transport: Arc::new(basal_module::unconfigured::NoWaitingTransport),
        host: Arc::new(MockHost::new()),
        catalog,
        consent,
        hooks: Arc::new(basal_core::NoHooks),
    }
}

#[test]
fn two_personas_pin_the_same_version_without_a_card() {
    let f = setup("persona-shared-version");
    let id = "board-tidy";
    let m = package(id);
    let pinned = |id: &str, digest: &str| json!({"id":id,"digest":digest.repeat(64),"source":{"kind":"module","module":"prefrontal"}});
    let main = pinned("alfonso", "a");
    let say = pinned("alfonso-say", "b");
    for p in [&main, &say] {
        let reply = f
            .module
            .handle(
                &Caller::Core,
                "package.register",
                register_args(SCRIPT, &m, p.clone()),
            )
            .unwrap();
        assert_eq!(reply["state"], "approved");
        assert_eq!(reply["approval"], json!({"kind":"persona"}));
        assert_eq!(reply["persona"]["approved"], true);
        assert_eq!(reply["card_id"], Value::Null);
    }
    assert_eq!(count(&f, "package_approvals"), 1);
    assert_eq!(count(&f, "package_personas"), 2);
    assert_eq!(count(&f, "package_cards"), 0);
    assert!(f.consent.cards().is_empty());
}

#[test]
fn catalog_source_files_the_existing_package_card_bytes_and_conflict_preserves_them() {
    let consent = Arc::new(CaptureCard::default());
    let f = fixture(
        "persona-card-catalog",
        Options {
            hosts: Some(hosts(Arc::new(MockCatalog::standard()), consent.clone())),
            ..Options::default()
        },
    );
    let id = "persona-card-catalog";
    let mut m = package(id);
    m["params"] = json!({"count":{"type":"integer","min":1,"max":2}});
    m["template"] = json!({"max_per_agent":1,"max_lifetime":"1h"});
    let plain = json!({"script":SCRIPT,"manifest":m.to_string()});
    let mut request = plain.clone();
    request["persona"] = persona(json!({
        "kind":"catalog","catalog_install_id":"id:10","publisher":"Publisher.1"
    }));
    let reply = f
        .module
        .handle(&Caller::Core, "package.register", request.clone())
        .unwrap();
    assert_eq!(
        reply["persona"],
        json!({"approved":false,"reason":"persona_source_unverified","grew":[],"card":"filed"})
    );
    let plain_consent = Arc::new(CaptureCard::default());
    let plain_store = fixture(
        "plain-card-catalog",
        Options {
            hosts: Some(hosts(
                Arc::new(MockCatalog::standard()),
                plain_consent.clone(),
            )),
            ..Options::default()
        },
    );
    let plain_reply = plain_store
        .module
        .handle(&Caller::Core, "package.register", plain)
        .unwrap();
    assert!(plain_reply.get("persona").is_none());
    assert_eq!(
        serde_json::to_string(&consent.0.lock().unwrap()[0]).unwrap(),
        serde_json::to_string(&plain_consent.0.lock().unwrap()[0]).unwrap()
    );
    f.module
        .rt
        .store()
        .read(|conn| {
            let reason: String = conn.query_row(
                "SELECT reason FROM package_personas WHERE package=?1",
                [id],
                |r| r.get(0),
            )?;
            assert_eq!(reason, "persona_source_unverified");
            Ok(())
        })
        .unwrap();

    let mut conflict = request.clone();
    conflict["script"] = json!("return 2;");
    assert_eq!(
        f.module
            .handle(&Caller::Core, "package.register", conflict)
            .unwrap_err()
            .code,
        "package_version_conflict"
    );
    let unchanged = f
        .module
        .handle(&Caller::Core, "package.register", request)
        .unwrap();
    assert_eq!(unchanged["card_id"], reply["card_id"]);
    assert_eq!(unchanged["state"], "pending");
    assert_eq!(unchanged["code_hash"], reply["code_hash"]);
    assert_eq!(consent.0.lock().unwrap().len(), 1);
}

#[test]
fn eligible_second_persona_binds_but_does_not_replace_a_filed_card() {
    let f = setup("persona-agent-card");
    let m = package("persona-agent-card");
    let first = persona(json!({"kind":"agent","agent_id":OWNER}));
    let reply = f
        .module
        .handle(
            &Caller::Core,
            "package.register",
            register_args(SCRIPT, &m, first),
        )
        .unwrap();
    assert_eq!(
        reply["persona"],
        json!({"approved":false,"reason":"persona_source_agent","grew":[],"card":"filed"})
    );
    let mut second = person();
    second["id"] = json!("different");
    let attached = f
        .module
        .handle(
            &Caller::Core,
            "package.register",
            register_args(SCRIPT, &m, second),
        )
        .unwrap();
    assert_eq!(attached["state"], "pending");
    assert_eq!(attached["card_id"], reply["card_id"]);
    assert_eq!(
        attached["persona"],
        json!({"approved":false,"reason":"persona_card_exists","grew":[],"card":"filed"})
    );
    assert_eq!(count(&f, "package_personas"), 2);
    assert_eq!(f.consent.cards().len(), 1);
}

#[test]
fn eligible_second_persona_can_approve_when_no_card_was_sent() {
    let f = setup("persona-pending-without-card");
    let id = "persona-pending-without-card";
    let m = package(id);
    f.module
        .rt
        .register_package(SCRIPT, &m.to_string())
        .unwrap();
    let mut ensure = ensure_args(id);
    ensure["persona"] = persona(json!({"kind":"agent","agent_id":OWNER}));
    let pending = f
        .module
        .handle(&Caller::Core, "flow.instance.ensure", ensure)
        .unwrap_err();
    assert_eq!(pending.code, "version_pending");
    assert_eq!(
        pending.detail.unwrap()["persona"]["reason"],
        "persona_source_agent"
    );
    assert_eq!(count(&f, "package_cards"), 0);

    let mut second = person();
    second["id"] = json!("eligible");
    let reply = f
        .module
        .handle(
            &Caller::Core,
            "package.register",
            register_args(SCRIPT, &m, second),
        )
        .unwrap();
    assert_eq!(reply["state"], "approved");
    assert_eq!(reply["approval"], json!({"kind":"persona"}));
    assert_eq!(reply["card_id"], Value::Null);
    assert_eq!(count(&f, "package_personas"), 2);
    assert_eq!(count(&f, "package_cards"), 0);
    assert!(f.consent.cards().is_empty());
}

#[test]
fn attaching_personas_preserves_existing_card_approval() {
    let f = setup("persona-attach-to-card");
    let id = "persona-attach-to-card";
    let m = package(id);
    common::register_approved_package(&f, SCRIPT, &m);
    let reply = register_persona(&f, &m);
    assert_eq!(reply["state"], "approved");
    assert_eq!(reply["approval"], json!({"kind":"card"}));
    assert_eq!(reply["persona"]["approved"], false);
    let mut ensure = ensure_args(id);
    ensure["persona"] = person();
    ensure["persona"]["id"] = json!("another");
    let instance = f
        .module
        .handle(&Caller::Core, "flow.instance.ensure", ensure)
        .unwrap();
    assert_eq!(instance["persona"]["approved"], false);
    let status = f
        .module
        .rt
        .install_status(instance["flow_id"].as_str().unwrap(), Some(1))
        .unwrap();
    assert_eq!(status["approval"], json!({"kind":"card"}));
    assert_eq!(count(&f, "package_approvals"), 1);
    assert_eq!(count(&f, "package_personas"), 2);
    assert_eq!(f.consent.cards().len(), 1);
}

#[test]
fn reregistering_a_card_approved_template_reports_no_pending_card() {
    let f = setup("persona-card-approved-reregister");
    let id = "persona-card-approved-reregister";
    let mut m = package(id);
    m["params"] = json!({"count":{"type":"integer","min":1,"max":2}});
    m["template"] = json!({"max_per_agent":1,"max_lifetime":"1h"});
    // The first registration files a card because a template exceeds the
    // persona bound; the operator approves it.
    let first = f
        .module
        .handle(
            &Caller::Core,
            "package.register",
            register_args(SCRIPT, &m, person()),
        )
        .unwrap();
    assert_eq!(first["outcome"], "card_raised");
    assert_eq!(
        first["persona"],
        json!({"approved":false,"reason":"bound_template","grew":[],"card":"filed"})
    );
    let card = first["card_id"].as_str().unwrap().to_owned();
    assert!(f.consent.decide(&card, CardDecision::Approve, "operator"));
    assert_eq!(count(&f, "package_cards"), 1);
    // Re-registering the same approved bytes with a revised persona (a new
    // digest, as when its text is edited) keeps the binding without filing
    // another card.
    let mut revised = person();
    revised["digest"] = json!("b".repeat(64));
    let reply = f
        .module
        .handle(
            &Caller::Core,
            "package.register",
            register_args(SCRIPT, &m, revised),
        )
        .unwrap();
    assert_eq!(reply["outcome"], "approved");
    assert_eq!(reply["card_id"], card);
    assert_eq!(
        reply["persona"],
        json!({"approved":false,"reason":"bound_template","grew":[],"card":"none"})
    );
    assert_eq!(count(&f, "package_cards"), 1);
    assert_eq!(f.consent.cards().len(), 1);
}

#[test]
fn template_uses_only_intake_lookup_and_requires_card_approval() {
    let f = setup("persona-template");
    let mut m = package("persona-template");
    m["params"] = json!({"m":{"type":"enum","values":["mock"]}});
    m["ops"] = json!([{"module":"$params.m","op":"echo"}]);
    m["template"] = json!({"max_per_agent":1,"max_lifetime":"1h"});
    let reply = f
        .module
        .handle(
            &Caller::Core,
            "package.register",
            register_args(SCRIPT, &m, persona(json!({"kind":"person"}))),
        )
        .unwrap();
    assert_eq!(reply["persona"]["reason"], "bound_template");
    assert_eq!(reply["persona"]["card"], "filed");
    assert_eq!(
        f.catalog.tool_contract_reads(),
        vec![("mock".into(), "echo".into())]
    );
    f.module
        .rt
        .store()
        .read(|conn| {
            let (kinds, reason): (Option<String>, String) = conn.query_row(
                "SELECT op_kinds,reason FROM package_personas WHERE package='persona-template'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert_eq!(kinds, None);
            assert_eq!(reason, "bound_template");
            Ok(())
        })
        .unwrap();
    let instantiate = || {
        f.module.handle(&Caller::Core, "flow.instantiate", json!({
        "template":"persona-template","version":1,"agent_id":OWNER,"params":{"m":"mock"},"expires_in":"1h"
    }))
    };
    assert_eq!(instantiate().unwrap_err().code, "version_pending");
    assert!(f.consent.decide(
        reply["card_id"].as_str().unwrap(),
        CardDecision::Approve,
        "operator"
    ));
    assert!(instantiate().is_ok());
}

struct TwoSnapshots {
    validation: Arc<MockCatalog>,
    observation: Arc<MockCatalog>,
    count: AtomicUsize,
}

impl Catalog for TwoSnapshots {
    fn request_snapshot(&self) -> Option<Arc<dyn Catalog>> {
        Some(match self.count.fetch_add(1, Ordering::SeqCst) {
            0 => self.validation.clone(),
            1 => self.observation.clone(),
            _ => panic!("registration acquired an extra snapshot"),
        })
    }

    fn event(&self, _: &str, _: &str, _: u32) -> Option<EventDecl> {
        unreachable!()
    }
    fn op(&self, _: &str, _: &str) -> Option<OpDecl> {
        unreachable!()
    }
    fn agent_known(&self, _: &str) -> Result<bool, WireError> {
        unreachable!()
    }
    fn agent_id(&self, _: &str) -> Result<Option<String>, WireError> {
        unreachable!()
    }
    fn resolve_agents(&self, _: &[&str]) -> Result<Vec<Option<String>>, WireError> {
        unreachable!()
    }
}

fn register_between_snapshots(change: impl FnOnce(&MockCatalog)) {
    let validation = Arc::new(MockCatalog::standard());
    let observation = Arc::new(MockCatalog::standard());
    change(&observation);
    let catalog = Arc::new(TwoSnapshots {
        validation,
        observation,
        count: AtomicUsize::new(0),
    });
    let consent = Arc::new(MockConsent::new());
    let f = fixture(
        "persona-snapshot",
        Options {
            hosts: Some(hosts(catalog.clone(), consent.clone())),
            ..Options::default()
        },
    );
    let mut manifest = package("persona-snapshot");
    manifest["ops"] = json!([{"module":"mock","op":"echo"}]);
    let err = f
        .module
        .handle(
            &Caller::Core,
            "package.register",
            register_args(SCRIPT, &manifest, persona(json!({"kind":"person"}))),
        )
        .unwrap_err();
    assert_eq!(err.code, "persona_catalog_unavailable");
    assert_eq!(err.detail.unwrap()["retryable"], true);
    assert_eq!(catalog.count.load(Ordering::SeqCst), 2);
    assert_eq!(
        catalog.validation.tool_contract_reads(),
        vec![("mock".into(), "echo".into())]
    );
    no_registration(&f);
    assert!(consent.cards().is_empty());
}

#[test]
fn observation_rejects_provider_error_and_removed_or_kindless_op() {
    register_between_snapshots(|c| c.fail_op_lookup(Some(WireError::Unreadable("offline".into()))));
    register_between_snapshots(|c| c.remove_op("mock", "echo"));
    register_between_snapshots(|c| {
        c.set_op(
            "mock",
            "echo",
            OpDecl {
                kind: None,
                cause_echo: false,
                shell_capable: false,
            },
        )
    });
}

#[test]
fn observation_rejects_model_tag_on_an_ordinary_policy() {
    register_between_snapshots(|c| {
        c.set_tool_contract(
            "mock",
            "echo",
            json!({
                "capabilities":["llm.classify/v1"],"modes":["flow"],"input_schema":{"type":"object"}
            }),
        )
    });
}

fn person() -> Value {
    persona(json!({"kind":"person"}))
}

fn declare(f: &Fixture, module: &str, op: &str, kind: OpKind) {
    f.catalog.set_op(
        module,
        op,
        OpDecl {
            kind: Some(kind),
            cause_echo: false,
            shell_capable: false,
        },
    );
}

fn register_persona(f: &Fixture, m: &Value) -> Value {
    f.module
        .handle(
            &Caller::Core,
            "package.register",
            register_args(SCRIPT, m, person()),
        )
        .unwrap_or_else(|err| panic!("manifest {m}: {err:?}"))
}

#[test]
fn register_approves_board_tidy_with_own_agent_audience_targets() {
    let f = setup("persona-board-tidy");
    let m: Value = serde_json::from_str(include_str!(
        "../../../../templates/board-tidy/manifest.json"
    ))
    .unwrap();
    for grant in m["ops"].as_array().unwrap() {
        declare(
            &f,
            grant["module"].as_str().unwrap(),
            grant["op"].as_str().unwrap(),
            OpKind::Query,
        );
    }
    let reply = register_persona(&f, &m);
    assert_eq!(reply["state"], "approved");
    assert_eq!(reply["approval"], json!({"kind":"persona"}));
    assert_eq!(
        reply["persona"],
        json!({"approved":true,"reason":null,"grew":[],"card":"none"})
    );
    assert_eq!(reply["card_id"], Value::Null);
    assert_eq!(count(&f, "package_cards"), 0);
    assert!(f.consent.cards().is_empty());
}

#[test]
fn register_files_cards_for_each_reachable_bound_violation() {
    let f = setup("persona-bound-cards");
    let cost = json!({"per_run":0.1,"usd":1.0,"window":"1h"});
    let audience = json!({"kind":"global"});
    declare(&f, "prefrontal", "board.read", OpKind::Query);
    f.catalog.set_tool_contract(
        "mock",
        "echo",
        json!({
            "capabilities":["llm.classify/v1"],"modes":["flow"],"input_schema":{"type":"object"}
        }),
    );
    let cases = [
        (
            "bound_op_model_tool",
            json!({"ops":[{"module":"mock","op":"echo"}],"model_cost_usd":cost}),
        ),
        ("bound_model_cost", json!({"model_cost_usd":cost})),
        (
            "bound_op_for_target",
            json!({"audience":audience,"ops":[{"module":"mock","op":"send","for_target":"delegate"}]}),
        ),
        (
            "bound_net",
            json!({"net":{"fetch":[{"host":"example.com"}]}}),
        ),
        ("bound_fs_write", json!({"fs":{"write":[f.dir]}})),
        ("bound_fs_read", json!({"fs":{"read":[f.dir]}})),
        (
            "bound_private_content_providers",
            json!({"private_content_providers":["example-provider"]}),
        ),
        (
            "bound_claims",
            json!({"claims":[{"agent":"$self","source_kind":"example"}]}),
        ),
        (
            "bound_facts",
            json!({"audience":audience,"facts":{"targets":["$audience"]}}),
        ),
        (
            "bound_sink_room",
            json!({"audience":{"kind":"agent","id":"$self"},"sinks":[{"kind":"room","room_id":"rm_fleet"}]}),
        ),
        (
            "bound_sink_target",
            json!({"audience":audience,"sinks":[{"agent":"$audience","digest_max":"silent"}]}),
        ),
        (
            "bound_break_through",
            json!({"sinks":[{"agent":"$self","digest_max":"wake","break_through":true}]}),
        ),
        (
            "bound_board_target",
            json!({"audience":audience,"board":[{"agent":"$audience","title":"My work"}]}),
        ),
        (
            "bound_status_target",
            json!({"audience":audience,"status":["$audience"]}),
        ),
        (
            "bound_board_read_target",
            json!({"audience":audience,"board_read":["$audience"],"ops":[{"module":"prefrontal","op":"board.read"}]}),
        ),
        ("bound_audience", json!({"audience":audience})),
        ("bound_max_targets", json!({"max_targets":1})),
        (
            "bound_template",
            json!({"params":{"count":{"type":"integer","min":1,"max":2}},"template":{"max_per_agent":1,"max_lifetime":"1h"}}),
        ),
    ];
    let expected = cases.len();
    for (reason, grants) in cases {
        let mut m = package(&reason.replace('_', "-"));
        m.as_object_mut()
            .unwrap()
            .extend(grants.as_object().unwrap().clone());
        let reply = register_persona(&f, &m);
        assert_eq!(reply["state"], "pending", "{m}");
        assert_eq!(reply["outcome"], "card_raised", "{m}");
        assert!(reply["card_id"].is_string(), "{m}");
        assert_eq!(
            reply["persona"],
            json!({"approved":false,"reason":reason,"grew":[],"card":"filed"}),
            "{m}"
        );
    }
    assert_eq!(f.consent.cards().len(), expected);
    for (code, grants) in [
        ("package_names_agent", json!({"status":[OWNER]})),
        (
            "install_refused",
            json!({"ops":[{"module":"mock","op":"not-declared"}]}),
        ),
        (
            "model_cost_cap_required",
            json!({"ops":[{"module":"mock","op":"echo"}]}),
        ),
    ] {
        let mut m = package("persona-earlier-refusals");
        m.as_object_mut()
            .unwrap()
            .extend(grants.as_object().unwrap().clone());
        let err = f
            .module
            .handle(
                &Caller::Core,
                "package.register",
                register_args(SCRIPT, &m, person()),
            )
            .unwrap_err();
        assert_eq!(err.code, code, "{m}: {err:?}");
        if code == "install_refused" {
            assert!(format!("{err:?}").contains("UnknownOp"));
        }
        assert_eq!(
            err.detail.unwrap()["persona"],
            json!({"approved":false,"reason":null,"grew":[],"card":"none"})
        );
    }
    assert_eq!(count(&f, "package_versions"), expected as i64);
    assert_eq!(f.consent.cards().len(), expected);
}

#[derive(Default)]
struct EnsureCatalog {
    inner: MockCatalog,
    tool_catalog_down: AtomicBool,
    tool_catalog_reads: AtomicUsize,
}

impl Catalog for EnsureCatalog {
    fn supports_flow_calls(&self, module: &str) -> bool {
        self.inner.supports_flow_calls(module)
    }

    fn event(&self, module: &str, name: &str, version: u32) -> Option<EventDecl> {
        self.inner.event(module, name, version)
    }

    fn op(&self, module: &str, op: &str) -> Option<OpDecl> {
        self.inner.op(module, op)
    }

    fn lookup_op(&self, module: &str, op: &str) -> Result<Option<OpDecl>, WireError> {
        self.inner.lookup_op(module, op)
    }

    fn tool_contract(&self, module: &str, op: &str) -> Result<Option<Value>, WireError> {
        self.tool_catalog_reads.fetch_add(1, Ordering::Relaxed);
        if self.tool_catalog_down.load(Ordering::Relaxed) {
            Err(WireError::Unreadable("tool.catalog unavailable".into()))
        } else {
            self.inner.tool_contract(module, op)
        }
    }

    fn agent_known(&self, agent: &str) -> Result<bool, WireError> {
        self.inner.agent_known(agent)
    }

    fn agent_id(&self, agent: &str) -> Result<Option<String>, WireError> {
        self.inner.agent_id(agent)
    }

    fn resolve_agents(&self, agents: &[&str]) -> Result<Vec<Option<String>>, WireError> {
        self.inner.resolve_agents(agents)
    }
}

fn setup_ensure_catalog(tag: &str) -> (Fixture, Arc<EnsureCatalog>) {
    let catalog = Arc::new(EnsureCatalog {
        inner: MockCatalog::standard(),
        ..EnsureCatalog::default()
    });
    catalog.inner.add_named_agent(OWNER, "Renamable");
    let f = fixture(
        tag,
        Options {
            warm_spares: 0,
            hosts: Some(hosts(catalog.clone(), Arc::new(MockConsent::new()))),
            ..Options::default()
        },
    );
    (f, catalog)
}

#[test]
fn ensure_approves_an_unoffered_version_and_preserves_the_cached_reply() {
    let (f, catalog) = setup_ensure_catalog("persona-ensure-unoffered");
    let id = "persona-ensure-unoffered";
    let mut m = package(id);
    m["ops"] = json!([{"module":"mock","op":"echo"}]);
    f.module
        .rt
        .register_package(SCRIPT, &m.to_string())
        .unwrap();
    let ensure = |args| f.module.handle(&Caller::Core, "flow.instance.ensure", args);
    let plain = ensure_args(id);
    let mut args = plain.clone();
    args["persona"] = person();
    let reply = ensure(args.clone()).unwrap();
    assert_eq!(reply["approval"], json!({"kind":"persona"}));
    assert_eq!(
        reply["persona"],
        json!({"approved":true,"reason":null,"grew":[],"card":"none"})
    );
    assert_eq!(ensure(plain.clone()).unwrap(), reply);
    assert_eq!(count(&f, "package_cards"), 0);
    for flow_id in [id, reply["flow_id"].as_str().unwrap()] {
        let status = f
            .module
            .handle(
                &Caller::Operator,
                "flow.install_status",
                json!({"flow_id":flow_id}),
            )
            .unwrap();
        assert_eq!(status["state"], "active");
        assert_eq!(status["approval"], json!({"kind":"persona"}));
    }
    let reads = catalog.tool_catalog_reads.load(Ordering::Relaxed);
    catalog.tool_catalog_down.store(true, Ordering::Relaxed);
    let mut next_plain = plain;
    next_plain["generation"] = json!(2);
    let next = ensure(next_plain).unwrap();
    assert_eq!(next["approval"], json!({"kind":"persona"}));
    assert!(next.get("persona").is_none());
    args["generation"] = json!(2);
    assert_eq!(ensure(args.clone()).unwrap(), next);
    args["persona"]["source"] = json!({"kind":"module","module":"wrong"});
    assert_eq!(
        ensure(args.clone()).unwrap_err().code,
        "persona_source_mismatch"
    );
    args["generation"] = json!(3);
    args["persona"] = person();
    assert_eq!(ensure(args.clone()).unwrap()["persona"], reply["persona"]);
    assert_eq!(catalog.tool_catalog_reads.load(Ordering::Relaxed), reads);

    let rt = &f.module.rt;
    rt.store()
        .write(|tx| {
            assert!(basal_core::install::revoke(
                tx,
                reply["flow_id"].as_str().unwrap(),
                1,
                "test revoke",
                rt.config().clock.now_ms(),
            )?);
            Ok(())
        })
        .unwrap();
    let error = ensure(args).unwrap_err();
    assert_eq!(error.code, "version_revoked");
    assert_eq!(error.detail.unwrap()["persona"], reply["persona"]);
    assert_eq!(catalog.tool_catalog_reads.load(Ordering::Relaxed), reads);
}

#[test]
fn ensure_pending_card_refusals_carry_the_stored_persona_reason() {
    let f = setup("persona-ensure-card");
    let id = "persona-ensure-card";
    let m = package(id);
    let reply = f
        .module
        .handle(
            &Caller::Core,
            "package.register",
            json!({"script":SCRIPT,"manifest":m.to_string()}),
        )
        .unwrap();
    let card = reply["card_id"].as_str().unwrap();
    let mut args = ensure_args(id);
    args["persona"] = person();
    let ensure = |args| f.module.handle(&Caller::Core, "flow.instance.ensure", args);
    let error = ensure(args.clone()).unwrap_err();
    assert_eq!(error.code, "version_pending");
    assert_eq!(
        error.detail.unwrap(),
        json!({"retryable":true,"persona":{
            "approved":false,"reason":"persona_card_exists","grew":[],"card":"none"
        }})
    );
    assert!(f.consent.decide(card, CardDecision::Reject, "operator"));
    let error = ensure(args).unwrap_err();
    assert_eq!(error.code, "version_not_approved");
    assert_eq!(
        error.detail.unwrap(),
        json!({"persona":{
            "approved":false,"reason":"persona_card_exists","grew":[],"card":"none"
        }})
    );
    assert!(ensure(ensure_args(id)).unwrap_err().detail.is_none());
    assert_eq!(count(&f, "instance_generations"), 0);
}

#[test]
fn ensure_with_persona_keeps_not_found_for_an_unknown_version() {
    let id = "persona-ensure-unknown";
    let f = setup(id);
    let ensure = |args| f.module.handle(&Caller::Core, "flow.instance.ensure", args);
    common::register_approved_package(&f, SCRIPT, &package(id));
    let mut args = ensure_args(id);
    args["generation"] = json!(2);
    let saved = ensure(args.clone()).unwrap();
    for generation in [1, 2, 3] {
        let error = ensure(json!({
            "package":id,"version":2,"agent_id":OWNER,"generation":generation,"persona":person()
        }))
        .unwrap_err();
        assert_eq!(error.code, "not_found", "generation {generation}");
        assert_eq!(
            error.detail.unwrap()["persona"],
            json!({"approved":false,"reason":null,"grew":[],"card":"none"})
        );
    }
    assert_eq!(ensure(args).unwrap(), saved);
    assert_eq!(count(&f, "package_personas"), 0);
}

#[test]
fn ensure_catalog_outages_leave_pending_version_untouched() {
    let id = "persona-ensure-offline";
    let (f, catalog) = setup_ensure_catalog(id);
    let mut m = package(id);
    m["ops"] = json!([{"module":"mock","op":"echo"}]);
    let rt = &f.module.rt;
    rt.register_package(SCRIPT, &m.to_string()).unwrap();
    let mut args = ensure_args(id);
    args["persona"] = person();
    let ensure = || {
        f.module
            .handle(&Caller::Core, "flow.instance.ensure", args.clone())
    };
    let reads = catalog.tool_catalog_reads.load(Ordering::Relaxed);
    for (op_catalog_down, tool_reads) in [(true, reads), (false, reads + 1)] {
        catalog.inner.fail_op_lookup(
            op_catalog_down.then(|| WireError::Unreadable("op catalog unavailable".into())),
        );
        catalog
            .tool_catalog_down
            .store(!op_catalog_down, Ordering::Relaxed);
        let error = ensure().unwrap_err();
        assert_eq!(error.code, "persona_catalog_unavailable");
        assert_eq!(error.detail.unwrap()["retryable"], true);
        assert_eq!(
            catalog.tool_catalog_reads.load(Ordering::Relaxed),
            tool_reads
        );
        for table in [
            "package_personas",
            "package_cards",
            "instance_generations",
            "flows",
        ] {
            assert_eq!(count(&f, table), 0, "{table}");
        }
        rt.store()
            .read(|conn| {
                let state: String = conn.query_row(
                    "SELECT state FROM package_approvals WHERE package=?1",
                    [id],
                    |row| row.get(0),
                )?;
                assert_eq!(state, "pending");
                Ok(())
            })
            .unwrap();
    }
    catalog.tool_catalog_down.store(false, Ordering::Relaxed);
    assert_eq!(ensure().unwrap()["persona"]["approved"], true);
    assert_eq!(count(&f, "package_cards"), 0);
}

#[test]
fn final_package_versions_omit_persona_including_a_drift_held_reregister() {
    let f = setup("persona-final");
    for (id, state, bound) in [
        ("persona-drift-held", "declined", true),
        ("persona-final-declined", "declined", false),
        ("persona-final-revoked", "revoked", false),
    ] {
        let m = package(id);
        if bound {
            register_persona(&f, &m);
        } else {
            f.module
                .rt
                .register_package(SCRIPT, &m.to_string())
                .unwrap();
        }
        f.module.rt.store().write(|tx| {
            tx.execute("UPDATE package_approvals SET state=?2,approval_kind=NULL,approval_rule=NULL WHERE package=?1", [id, state])?;
            if bound {
                tx.execute("UPDATE package_personas SET reason='bound_op_unresolved' WHERE package=?1", [id])?;
            }
            Ok(())
        }).unwrap();
        let mut args = ensure_args(id);
        args["persona"] = person();
        let ensure = f
            .module
            .handle(&Caller::Core, "flow.instance.ensure", args)
            .unwrap_err();
        let register = f.module.handle(
            &Caller::Core,
            "package.register",
            register_args(SCRIPT, &m, person()),
        );
        match state {
            "declined" => {
                assert_eq!(ensure.code, "version_not_approved");
                let register = register.unwrap();
                assert_eq!(register["state"], "declined");
                assert!(register.get("persona").is_none());
            }
            "revoked" => {
                assert_eq!(ensure.code, "version_revoked");
                let register = register.unwrap_err();
                assert_eq!(register.code, "version_revoked");
                assert!(
                    register
                        .detail
                        .as_ref()
                        .and_then(|d| d.get("persona"))
                        .is_none()
                );
            }
            _ => unreachable!(),
        }
        assert!(
            ensure
                .detail
                .as_ref()
                .and_then(|d| d.get("persona"))
                .is_none()
        );
    }
    assert_eq!(count(&f, "package_personas"), 1);
    assert_eq!(count(&f, "package_cards"), 0);
}

#[test]
fn a_card_approved_version_tells_the_persona_it_was_approved_by_card() {
    let f = setup("persona-card-approved");
    let id = "persona-card-approved";
    let m = package(id);
    let filed = f
        .module
        .handle(
            &Caller::Core,
            "package.register",
            json!({"script":SCRIPT,"manifest":m.to_string()}),
        )
        .unwrap();
    assert!(f.consent.decide(
        filed["card_id"].as_str().unwrap(),
        CardDecision::Approve,
        "operator"
    ));
    // The version runs, but the persona did not approve it.
    let expected = json!({"approved":false,"reason":"approved_by_card","grew":[],"card":"none"});
    // The first register attaches the persona to the approved version; the
    // repeat reads the stored binding back.
    for attempt in ["attach", "repeat"] {
        let reply = register_persona(&f, &m);
        assert_eq!(reply["state"], "approved", "{attempt}: {reply}");
        assert_eq!(reply["approval"], json!({"kind":"card"}), "{attempt}");
        assert_eq!(reply["persona"], expected, "{attempt}");
    }
    let mut args = ensure_args(id);
    args["persona"] = person();
    let ensured = f
        .module
        .handle(&Caller::Core, "flow.instance.ensure", args)
        .unwrap();
    assert_eq!(ensured["persona"], expected);
    // The reason is reported, not recorded: the binding itself keeps no
    // reason, so readers of the stored binding (flow overview and details)
    // are unchanged.
    let stored: Option<String> = f
        .module
        .rt
        .store()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT reason FROM package_personas WHERE package=?1",
                [id],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(stored, None);
}

#[test]
fn ensure_attaches_to_an_imported_version_and_preserves_same_id_provenance() {
    let (f, catalog) = setup_ensure_catalog("persona-attach-import");
    let id = "persona-attach-import";
    let mut m = package(id);
    m["ops"] = json!([{"module":"mock","op":"send"}]);
    f.module
        .rt
        .register_package(SCRIPT, &m.to_string())
        .unwrap();
    f.module.rt.store().write(|tx| {
        tx.execute("UPDATE package_approvals SET state='approved',approval_kind='import' WHERE package=?1", [id])?;
        Ok(())
    }).unwrap();
    let ensure = |args| f.module.handle(&Caller::Core, "flow.instance.ensure", args);
    let mut args = ensure_args(id);
    args["generation"] = json!(2);
    let plain = ensure(args.clone()).unwrap();
    args["persona"] = person();
    args["generation"] = json!(1);
    assert_eq!(ensure(args.clone()).unwrap_err().code, "generation_stale");
    args["generation"] = json!(2);
    assert_eq!(ensure(args.clone()).unwrap(), plain);
    assert_eq!(count(&f, "package_personas"), 0);
    let reads = catalog.tool_catalog_reads.load(Ordering::Relaxed);
    catalog.tool_catalog_down.store(true, Ordering::Relaxed);
    args["generation"] = json!(3);
    let attached = ensure(args.clone()).unwrap();
    assert!(attached.get("approval").is_none());
    assert_eq!(
        attached["persona"],
        json!({"approved":false,"reason":"approved_by_import","grew":[],"card":"none"})
    );
    for (generation, field, value) in [
        (4, "source", json!({"kind":"agent","agent_id":OWNER})),
        (5, "digest", json!("b".repeat(64))),
    ] {
        // A persona already bound keeps its record when its source or files
        // change: the ensure is a no-op that describes the stored binding.
        let mut changed = args.clone();
        changed["generation"] = json!(generation);
        changed["persona"][field] = value;
        assert_eq!(ensure(changed).unwrap()["persona"], attached["persona"]);
        assert_eq!(count(&f, "package_personas"), 1);
    }
    args["generation"] = json!(6);
    args["persona"]["id"] = json!("another");
    assert_eq!(ensure(args).unwrap()["persona"], attached["persona"]);
    assert_eq!(count(&f, "package_personas"), 2);
    assert_eq!(catalog.tool_catalog_reads.load(Ordering::Relaxed), reads);
    let mut plain = ensure_args(id);
    plain["generation"] = json!(7);
    assert!(ensure(plain).unwrap().get("persona").is_none());
    f.module
        .rt
        .store()
        .read(|conn| {
            let row: (String, String, String, Option<String>) = conn.query_row(
                "SELECT persona_id,digest,source,op_kinds FROM package_personas
                 WHERE package=?1 AND persona_id='test.persona-1'",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?;
            assert_eq!(
                row,
                (
                    "test.persona-1".into(),
                    "a".repeat(64),
                    "{\"kind\":\"person\"}".into(),
                    None
                )
            );
            Ok(())
        })
        .unwrap();
}

fn next_version(m: &Value) -> Value {
    let mut next = m.clone();
    next["version"] = json!(2);
    next["changes"] = json!("Revises the package grants.");
    next
}

#[test]
fn persona_approval_setting_files_a_card_only_for_a_new_decision() {
    let id = "persona-approval-setting";
    let f = setup(id);
    let settings = f.module.install_settings_for_test();
    let set = |mode| {
        settings.apply(InstallSettings {
            persona: Some(mode),
            ..Default::default()
        });
    };
    set(InstallMode::Allow);

    let v1 = package(id);
    let approved = register_persona(&f, &v1);
    assert_eq!(approved["outcome"], "approved");
    assert_eq!(
        approved["persona"],
        json!({"approved":true,"reason":null,"grew":[],"card":"none"})
    );
    assert!(f.consent.cards().is_empty());

    set(InstallMode::Ask);
    let existing = register_persona(&f, &v1);
    assert_eq!(existing["outcome"], "approved");
    assert_eq!(existing["persona"], approved["persona"]);
    assert!(f.consent.cards().is_empty());

    let pending = register_persona(&f, &next_version(&v1));
    assert_eq!(pending["outcome"], "card_raised");
    assert!(pending["card_id"].is_string());
    assert_eq!(
        pending["persona"],
        json!({"approved":false,"reason":"persona_approval_off","grew":[],"card":"filed"})
    );
    assert_eq!(f.consent.cards().len(), 1);
}

#[test]
fn restored_bound_persona_uses_this_computers_setting_on_first_request() {
    for (ask, ensure) in [(true, false), (false, true)] {
        let id = "restored-persona-setting";
        let f = setup(id);
        let settings = f.module.install_settings_for_test();
        let set = |mode| {
            settings.apply(InstallSettings {
                persona: Some(mode),
                ..Default::default()
            });
        };
        set(InstallMode::Allow);
        let manifest = package(id);
        assert_eq!(register_persona(&f, &manifest)["outcome"], "approved");
        f.module
            .rt
            .store()
            .write(|tx| {
                tx.execute_batch(
                    "UPDATE package_approvals SET state='pending',install_id='replacement-install',
                 approval_ref=NULL,approval_kind=NULL,approval_rule='restore_pending';",
                )?;
                Ok(())
            })
            .unwrap();
        set(if ask {
            InstallMode::Ask
        } else {
            InstallMode::Allow
        });
        if ensure {
            let mut args = ensure_args(id);
            args["persona"] = person();
            let reply = f
                .module
                .handle(&Caller::Core, "flow.instance.ensure", args)
                .unwrap();
            assert_eq!(reply["approval"]["kind"], "persona");
            assert!(f.consent.cards().is_empty());
        } else {
            let reply = register_persona(&f, &manifest);
            assert_eq!(reply["new"], false);
            assert_eq!(reply["outcome"], "card_raised");
            assert_eq!(reply["persona"]["reason"], "persona_approval_off");
            assert_eq!(f.consent.cards().len(), 1);
        }
    }
}

#[test]
fn persona_approval_setting_keeps_ensure_pending_without_filing() {
    let id = "persona-approval-ensure";
    let f = setup(id);
    f.module
        .rt
        .register_package(SCRIPT, &package(id).to_string())
        .unwrap();
    f.module.install_settings_for_test().apply(InstallSettings {
        persona: Some(InstallMode::Ask),
        ..Default::default()
    });

    let mut args = ensure_args(id);
    args["persona"] = person();
    let error = f
        .module
        .handle(&Caller::Core, "flow.instance.ensure", args)
        .unwrap_err();
    assert_eq!(error.code, "version_pending");
    assert_eq!(
        error.detail.unwrap()["persona"],
        json!({"approved":false,"reason":"persona_approval_off","grew":[],"card":"none"})
    );
    assert_eq!(count(&f, "instance_generations"), 0);
    assert_eq!(count(&f, "package_cards"), 0);
}

#[test]
fn register_reports_the_exact_sorted_growth_and_accepts_identical_grants() {
    let f = setup("persona-growth");
    let digest = |cap| json!([{"agent":"$self","digest_max":cap}]);
    let op = json!([{"module":"mock","op":"echo"}]);
    let cases = [
        (
            "adds-op",
            json!({}),
            json!({"ops":op}),
            json!([{"kind":"op_added","item":"mock.echo"}]),
        ),
        (
            "louder",
            json!({"sinks":digest("piggyback")}),
            json!({"sinks":digest("wake")}),
            json!([{"kind":"digest_louder","item":"wake"}]),
        ),
        (
            "first-digest",
            json!({}),
            json!({"sinks":digest("wake")}),
            json!([{"kind":"sink_added","item":"digest"}]),
        ),
        (
            "adds-target",
            json!({}),
            json!({"status":["$self"],"board":[{"agent":"$self","title":"Work"}]}),
            json!([
                {"kind":"target_added","item":"board"},{"kind":"target_added","item":"status"}
            ]),
        ),
        (
            "adds-many",
            json!({"sinks":digest("piggyback")}),
            json!({"ops":op,"sinks":digest("wake"),"status":["$self"]}),
            json!([
                {"kind":"digest_louder","item":"wake"},{"kind":"op_added","item":"mock.echo"},{"kind":"target_added","item":"status"}
            ]),
        ),
        (
            "mutates",
            json!({"ops":op}),
            json!({"ops":op}),
            json!([{"kind":"op_mutate","item":"mock.echo"}]),
        ),
        (
            "identical",
            json!({"ops":op,"sinks":digest("wake")}),
            json!({}),
            json!([]),
        ),
    ];
    for (name, before, after, grew) in cases {
        let mut m = package(&format!("persona-growth-{name}"));
        m.as_object_mut()
            .unwrap()
            .extend(before.as_object().unwrap().clone());
        assert_eq!(
            register_persona(&f, &m)["approval"],
            json!({"kind":"persona"})
        );
        let mut next = next_version(&m);
        next.as_object_mut()
            .unwrap()
            .extend(after.as_object().unwrap().clone());
        if name == "mutates" {
            declare(&f, "mock", "echo", OpKind::Mutate);
        }
        let reply = register_persona(&f, &next);
        if name == "mutates" {
            declare(&f, "mock", "echo", OpKind::Query);
        }
        if name == "identical" {
            assert_eq!(reply["approval"], json!({"kind":"persona"}));
            assert_eq!(
                reply["persona"],
                json!({"approved":true,"reason":null,"grew":[],"card":"none"})
            );
        } else {
            assert_eq!(reply["state"], "pending");
            assert_eq!(
                reply["persona"],
                json!({"approved":false,"reason":"persona_grew","grew":grew,"card":"filed"}),
                "{name}"
            );
        }
    }
}

#[test]
fn register_treats_retained_mutation_as_growth_over_unobserved_baselines() {
    let f = setup("persona-growth-unobserved");
    for (id, is_template, retain) in [
        ("import-baseline", false, true),
        ("template-baseline", true, true),
        ("import-removed-op", false, false),
        ("template-removed-op", true, false),
    ] {
        let mut m = package(id);
        m["ops"] = json!([{"module":"mock","op":"send"}]);
        // Make only v1 a template: its persona intake records no op kinds.
        // Keep v2 concrete so its persona intake reaches grant comparison.
        let mut next = next_version(&m);
        if is_template {
            m["params"] = json!({"count":{"type":"integer","min":1,"max":2}});
            m["template"] = json!({"max_per_agent":1,"max_lifetime":"1h"});
            let reply = register_persona(&f, &m);
            assert_eq!(reply["persona"]["reason"], "bound_template");
            assert!(f.consent.decide(
                reply["card_id"].as_str().unwrap(),
                CardDecision::Approve,
                "operator"
            ));
        } else {
            f.module
                .rt
                .register_package(SCRIPT, &m.to_string())
                .unwrap();
            f.module.rt.store().write(|tx| {
                tx.execute("UPDATE package_approvals SET state='approved',approval_kind='import' WHERE package=?1", [id])?;
                Ok(())
            }).unwrap();
        }
        if !retain {
            next.as_object_mut().unwrap().remove("ops");
        }
        let status = &register_persona(&f, &next)["persona"];
        let mut grew = Vec::new();
        if retain {
            grew.push(json!({"kind":"op_mutate","item":"mock.send"}));
        }
        if is_template {
            grew.push(json!({"kind":"template_changed","item":"params"}));
            grew.push(json!({"kind":"template_changed","item":"template"}));
        }
        assert_eq!(
            status,
            &json!({
                "approved":grew.is_empty(),
                "reason":(!grew.is_empty()).then_some("persona_grew"),
                "grew":grew,
                "card":if grew.is_empty() { "none" } else { "filed" }
            }),
            "{id}"
        );
    }
}

#[test]
fn ensure_uses_source_bound_growth_then_card_reason_precedence() {
    let f = setup("persona-reason-order");
    for (reason, source, bound_fails, grows) in [
        (
            "persona_source_agent",
            json!({"kind":"agent","agent_id":OWNER}),
            true,
            true,
        ),
        ("bound_net", json!({"kind":"person"}), true, true),
        ("persona_grew", json!({"kind":"person"}), false, true),
        (
            "persona_card_exists",
            json!({"kind":"person"}),
            false,
            false,
        ),
    ] {
        let id = format!("reason-{}", reason.replace('_', "-"));
        let first = package(&id);
        assert_eq!(register_persona(&f, &first)["state"], "approved");
        let mut next = next_version(&first);
        if bound_fails {
            next["net"] = json!({"fetch":[{"host":"example.com"}]});
        }
        if grows {
            next["ops"] = json!([{"module":"mock","op":"echo"}]);
        }
        let filed = f
            .module
            .handle(
                &Caller::Core,
                "package.register",
                json!({"script":SCRIPT,"manifest":next.to_string()}),
            )
            .unwrap();
        assert!(filed["card_id"].is_string());
        let err = f.module.handle(&Caller::Core, "flow.instance.ensure", json!({
            "package":id,"version":2,"agent_id":OWNER,"generation":1,"persona":persona(source)
        })).unwrap_err();
        assert_eq!(err.code, "version_pending");
        let mut grew = Vec::new();
        if grows {
            grew.push(json!({"kind":"op_added","item":"mock.echo"}));
        }
        if bound_fails {
            grew.push(json!({"kind":"web_host_added","item":"example.com"}));
        }
        assert_eq!(
            err.detail.unwrap()["persona"],
            json!({"approved":false,"reason":reason,"grew":grew,"card":"none"})
        );
    }
    assert_eq!(count(&f, "instance_generations"), 0);
}
