use super::{
    BasalCards, EntorhinalStatusStandIn, Fixture, MockCatalog, OWNER, Options, SCRIPT, WireError,
    catalog_hosts, fixture, manifest, preview_input, request, setup,
};
use basal_host::builtins::BuiltinHost;
use basal_host::{CallClass, CallRequest, CompletionSink, Dispatched, Host, TransportError};
use basal_module::caller::Caller;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

const INSTALL_ID: &str = "fixture-catalog-install";
const CONNECT_REF: &str = "opaque connector / sample";

fn provider_secret(provider: &str) -> Value {
    json!({
        "provider":provider,
        "target":{"scheme":"https","host":"api.github.com","path":"/repos"},
        "methods":["GET"]
    })
}

fn provider_manifest(version: u32) -> Value {
    let mut m = manifest(version);
    m["net"] = json!({"fetch":[{"host":"api.github.com","methods":["GET"]}]});
    m["secrets"] = json!([provider_secret("github")]);
    if version != 1 {
        m["changes"] = json!("Update the sample flow for the same provider.");
    }
    m
}

fn connect(mut input: Value) -> Value {
    input["connect_ref"] = json!(CONNECT_REF);
    input["install_id"] = json!(INSTALL_ID);
    input
}

fn register_input(m: &Value, agent: Option<&str>) -> Value {
    let mut input = request(m, agent, true);
    input["catalog"] = json!({"install_id":INSTALL_ID,"name":"@fixture/dark-wake","version":"1.0.0","abilities":[]});
    input
}

fn call(f: &Fixture, op: &str, params: Value) -> Result<Value, basal_module::ops::OpError> {
    f.module.handle(&Caller::Core, op, params)
}

#[test]
fn provider_intake_distinguishes_catalog_and_own_secrets() {
    let (f, status, cards) = setup("provider-intake");
    let provider = provider_manifest(1);
    let mut named = provider.clone();
    named["secrets"][0]
        .as_object_mut()
        .unwrap()
        .remove("provider");
    named["secrets"][0]["name"] = json!("my-github-key");
    let mut credential = named.clone();
    credential["secrets"][0]
        .as_object_mut()
        .unwrap()
        .remove("name");
    credential["secrets"][0]["credential"] = json!("Key:GH.entry_1-v2");
    for ordinary in [&named, &provider, &credential] {
        assert!(basal_core::manifest::Manifest::parse_ordinary(&ordinary.to_string()).is_ok());
    }
    assert!(basal_core::manifest::Manifest::parse_stored(&provider.to_string()).is_ok());
    for (manifest, code) in [
        (&named, "secret_name_not_allowed_in_catalog"),
        (&credential, "secret_credential_not_allowed_in_catalog"),
    ] {
        assert_eq!(
            call(
                &f,
                "flow.card_preview",
                connect(preview_input(manifest, Some(OWNER)))
            )
            .unwrap_err()
            .code,
            code
        );
        assert_eq!(
            call(
                &f,
                "package.register",
                register_input(manifest, Some(OWNER))
            )
            .unwrap_err()
            .code,
            "catalog_registration_moved"
        );
    }
    let mut catalog_without_card = register_input(&provider, None);
    catalog_without_card
        .as_object_mut()
        .unwrap()
        .remove("catalog_card");
    assert_eq!(
        call(&f, "package.register", catalog_without_card)
            .unwrap_err()
            .code,
        "catalog_registration_moved"
    );
    assert_eq!(
        call(
            &f,
            "flow.card_preview",
            connect(preview_input(&provider, None))
        )
        .unwrap_err()
        .code,
        "secret_requires_agent"
    );
    for bad in ["UpperCase", "-first", "naïve", "", &"a".repeat(65)] {
        let mut m = provider.clone();
        m["secrets"][0]["provider"] = json!(bad);
        assert!(
            call(
                &f,
                "flow.card_preview",
                connect(preview_input(&m, Some(OWNER)))
            )
            .is_err(),
            "{bad}"
        );
    }
    let mut both = provider.clone();
    both["secrets"][0]["name"] = json!("a-name");
    assert!(
        call(
            &f,
            "flow.card_preview",
            connect(preview_input(&both, Some(OWNER)))
        )
        .is_err()
    );
    assert_eq!(
        call(
            &f,
            "package.register",
            register_input(&provider, Some(OWNER))
        )
        .unwrap_err()
        .code,
        "catalog_registration_moved"
    );
    assert!(f.module.rt.get_package("dark-wake", 1).is_err());

    named.as_object_mut().unwrap().remove("explanation");
    basal_core::test_support::seed_stored_version(&f.module.rt, SCRIPT, &named.to_string(), true)
        .unwrap();
    assert_eq!(
        call(
            &f,
            "flow.card_preview",
            connect(preview_input(&named, Some(OWNER)))
        )
        .unwrap_err()
        .code,
        "explanation_required"
    );
    assert!(status.1.lock().unwrap().is_empty());
    assert!(cards.0.lock().unwrap().is_empty());
}

#[test]
fn provider_intake_checks_credential_ids_and_exactly_one_selector() {
    use basal_core::manifest::Manifest;

    let mut m = provider_manifest(1);
    m["secrets"][0].as_object_mut().unwrap().remove("provider");
    for id in ["".to_owned(), "x".repeat(129), "a/b".into(), "a é".into()] {
        m["secrets"][0]["credential"] = json!(id);
        assert!(Manifest::parse_ordinary(&m.to_string()).is_err(), "{id:?}");
    }
    for id in [":".to_owned(), ":".repeat(128)] {
        m["secrets"][0]["credential"] = json!(id);
        assert!(Manifest::parse_ordinary(&m.to_string()).is_ok(), "{id:?}");
    }
    for fields in [
        vec![],
        vec!["name", "provider"],
        vec!["name", "credential"],
        vec!["provider", "credential"],
        vec!["name", "provider", "credential"],
    ] {
        let mut m = m.clone();
        let declaration = m["secrets"][0].as_object_mut().unwrap();
        declaration.remove("credential");
        for &field in &fields {
            declaration.insert(field.into(), json!("key"));
        }
        assert!(
            Manifest::parse_ordinary(&m.to_string()).is_err(),
            "{fields:?}"
        );
    }
}

#[test]
fn provider_preview_sorts_needs_but_keeps_vault_order_and_objects() {
    let (f, status, _) = setup("provider-preview-order");
    let mut first = provider_manifest(1);
    first["secrets"] = json!([provider_secret("zeta"), provider_secret("0.alpha_1-")]);
    let mut second = provider_manifest(1);
    second["id"] = json!("other-flow");
    second["secrets"] = json!([provider_secret("zeta")]);
    let replies = [
        json!({"status":"approval_required","request_id":"first"}),
        json!({"status":"pick_entry","entries":[{"key":"second"}]}),
        json!({"opaque":{"request_id":"third"}}),
    ];
    status
        .2
        .lock()
        .unwrap()
        .extend(replies.iter().cloned().map(Ok));
    let mut flows = [&first, &second].map(|m| preview_input(m, Some(OWNER)));
    flows[0]["install_id"] = json!(INSTALL_ID);
    flows[1]["install_id"] = json!("other-catalog-install");
    let input = json!({"flows":flows,"connect_ref":CONNECT_REF});
    let out = call(&f, "flow.card_preview", input.clone()).unwrap();
    assert_eq!(
        out["needs"],
        json!([{"provider":"0.alpha_1-"},{"provider":"zeta"}])
    );
    assert_eq!(out["vault"], json!(replies));
    let requests = std::mem::take(&mut *status.1.lock().unwrap());
    assert_eq!(
        requests
            .iter()
            .map(|r| r["provider"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["zeta", "0.alpha_1-", "zeta"]
    );
    for (i, request) in requests.iter().enumerate() {
        assert_eq!(request["connect_ref"], CONNECT_REF);
        assert_eq!(request["target"], first["secrets"][0]["target"]);
        assert_eq!(request["methods"], json!(["GET"]));
        assert!(request.get("name").is_none());
        assert_eq!(
            request["flow"]["code_hash"],
            out["card_facts"]["flows"][usize::from(i == 2)]["code_hash"]
        );
    }
    assert_eq!(requests[0]["flow"], requests[1]["flow"]);
    assert_ne!(
        requests[0]["flow"]["install_id"],
        requests[2]["flow"]["install_id"]
    );

    status.2.lock().unwrap().push_back(Err(WireError::Refused {
        code: "provider_denied".into(),
        message: "private provider detail".into(),
    }));
    assert_eq!(
        call(&f, "flow.card_preview", input).unwrap_err().code,
        "provider_denied"
    );
    assert_eq!(
        status.1.lock().unwrap().len(),
        1,
        "stop on first vault refusal"
    );

    let regular = preview_input(&manifest(1), Some(OWNER));
    let mut batch_entry = regular.clone();
    batch_entry["install_id"] = json!(INSTALL_ID);
    for (input, with_connect) in [
        (regular.clone(), connect(regular.clone())),
        (
            json!({"flows":[regular]}),
            json!({"flows":[batch_entry],"connect_ref":CONNECT_REF}),
        ),
    ] {
        let plain = call(&f, "flow.card_preview", input).unwrap();
        let with_connect = call(&f, "flow.card_preview", with_connect).unwrap();
        assert_eq!(plain.to_string(), with_connect.to_string());
        assert!(with_connect.get("needs").is_none() && with_connect.get("vault").is_none());
    }
}

#[test]
fn provider_batch_preview_validates_install_ids_per_flow() {
    let (f, _, _) = setup("provider-batch-install-id-validation");
    let mut flow = preview_input(&manifest(1), Some(OWNER));
    for top_level in [json!(INSTALL_ID), Value::Null] {
        let error = call(
            &f,
            "flow.card_preview",
            json!({"flows":[flow],"install_id":top_level}),
        )
        .unwrap_err();
        assert_eq!(error.code, "invalid_params");
        assert!(
            error
                .message
                .contains("flows[].install_id replaces top-level install_id")
        );
    }
    for bad in [
        Value::Null,
        json!(1),
        json!(""),
        json!("a/b"),
        json!("a".repeat(65)),
    ] {
        flow["install_id"] = bad.clone();
        let error = call(&f, "flow.card_preview", json!({"flows":[flow]})).unwrap_err();
        assert_eq!(error.code, "invalid_params", "{bad}");
        assert_eq!(error.message, "invalid install_id", "{bad}");
    }
    for valid in ["A".to_owned(), "_aB-1234".repeat(8)] {
        flow["install_id"] = json!(valid);
        call(&f, "flow.card_preview", json!({"flows":[flow]})).unwrap();
    }
}
fn instance_install(f: &Fixture, owner: &str, version: u32) -> (String, String) {
    f.module
        .rt
        .store()
        .read(|conn| {
            Ok(conn.query_row(
            "SELECT i.flow_id,i.install_id FROM instance_install_ids i JOIN flows f USING(flow_id)
             WHERE f.package='dark-wake' AND f.owner=?1 AND i.version=?2",
            rusqlite::params![owner, version],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?)
        })
        .unwrap()
}
#[test]
fn ordinary_package_and_its_instance_get_distinct_install_ids() {
    let (f, _, _) = setup("package-no-secret-identity");
    let m = manifest(1);
    call(&f, "package.register", request(&m, None, false)).unwrap();
    let package_install: String = f
        .module
        .rt
        .store()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT install_id FROM package_approvals WHERE package='dark-wake' AND version=1",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(package_install.len(), 32);
    assert!(package_install.bytes().all(|b| b.is_ascii_hexdigit()));
    f.module.rt.approve_package_fixture("dark-wake", 1).unwrap();
    f.module
        .rt
        .ensure_instance("dark-wake", 1, OWNER, 1)
        .unwrap();
    let (_, id) = instance_install(&f, OWNER, 1);
    assert_eq!(id.len(), 32);
    assert!(id.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_ne!(id, package_install);
}

struct RefusingVault {
    codes: Mutex<VecDeque<&'static str>>,
    calls: Mutex<Vec<(String, String, Value)>>,
}

impl Host for RefusingVault {
    fn secret_use(
        &self,
        request: &CallRequest,
        hash: &str,
        params: Value,
    ) -> Result<Value, WireError> {
        self.calls
            .lock()
            .unwrap()
            .push((request.flow_id.clone(), hash.to_owned(), params));
        let code = self
            .codes
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected secret use");
        Err(WireError::Refused {
            code: code.into(),
            message: "private provider detail".into(),
        })
    }

    fn classify(&self, _: &basal_proto::CallKind) -> CallClass {
        CallClass::Query
    }

    fn dispatch(&self, _: &CallRequest) -> Result<Dispatched, TransportError> {
        panic!("the built-in must use secret_use")
    }

    fn now_ms(&self) -> f64 {
        0.0
    }

    fn random(&self) -> f64 {
        0.5
    }

    fn attach(&self, _: Arc<dyn CompletionSink>) {}
}

#[test]
fn provider_secret_refusals_reach_script_without_a_card() {
    use basal_core::test_support::seed_stored_version;

    let codes = ["needs_connect", "approval_required"];
    let vault = Arc::new(RefusingVault {
        codes: Mutex::new(codes.into()),
        calls: Mutex::default(),
    });
    let status = Arc::new(EntorhinalStatusStandIn::default());
    let cards = Arc::new(BasalCards::default());
    let catalog = MockCatalog::standard();
    catalog.add_named_agent(OWNER, "Owner");
    let mut hosts = catalog_hosts(status.clone(), cards.clone(), catalog);
    hosts.host = Arc::new(BuiltinHost::default().with_secret_host(vault.clone()));
    let f = fixture(
        "provider-runtime",
        Options {
            hosts: Some(hosts),
            ..Options::with_worker()
        },
    );
    let script = "return await net.fetch('https://api.github.com/repos/example', {secret:'github'}).catch(error => [error.code, error.data.code]);";
    let flow_id = "dark-wake";
    let m = json!({
        "id":flow_id,"version":1,"purpose":"Test provider vault refusals",
        "explanation":"Checks the refusal reported to a script after vault dispatch.",
        "trigger":{"schedule":{"interval":"1h"}},
        "net":{"fetch":[{"host":"api.github.com","methods":["GET"]}]},
        "secrets":[provider_secret("github")]
    });
    let hash = seed_stored_version(&f.module.rt, script, &m.to_string(), false).unwrap();
    let hash = basal_core::ids::hex(&hash);
    for code in codes {
        let run = crate::common::admit(&f, flow_id, code);
        f.module.engine.run_until_idle(20).unwrap();
        let result = f
            .module
            .rt
            .run(&run)
            .unwrap()
            .result
            .expect("fetch refusal reached script");
        assert_eq!(
            serde_json::from_str::<Value>(&result).unwrap(),
            json!([code, code])
        );
    }
    let calls = vault.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    for (flow, stamped_hash, params) in calls.iter() {
        assert_eq!(flow, flow_id);
        assert_eq!(stamped_hash, &hash);
        assert_eq!(
            params,
            &json!({"provider":"github","method":"GET",
            "target":{"scheme":"https","host":"api.github.com","port":443,"path":"/repos/example"}})
        );
    }
    assert!(cards.0.lock().unwrap().is_empty());
}
