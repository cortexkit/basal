use super::{
    BasalCards, EntorhinalStatusStandIn, Fixture, MockCatalog, OWNER, Options, WireError,
    catalog_hosts, fixture, manifest, request, setup,
};
use basal_core::manifest::Manifest;
use basal_host::builtins::BuiltinHost;
use basal_host::{CallClass, CallRequest, CompletionSink, Dispatched, Host, TransportError};
use basal_module::caller::Caller;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

const INSTALL_ID: &str = "fixture-catalog-install";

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

fn register_input(m: &Value, agent: Option<&str>) -> Value {
    let mut input = request(m, agent, true);
    input["catalog"] = json!({"install_id":INSTALL_ID,"name":"@fixture/dark-wake","version":"1.0.0","abilities":[]});
    input
}

fn call(f: &Fixture, op: &str, params: Value) -> Result<Value, basal_module::ops::OpError> {
    f.module.handle(&Caller::Core, op, params)
}

#[test]
fn provider_intake_parses_ordinary_secrets_and_refuses_legacy_registration() {
    let (f, status, cards) = setup("provider-intake");
    let provider = provider_manifest(1);
    let mut named = provider.clone();
    named["secrets"][0]
        .as_object_mut()
        .unwrap()
        .remove("provider");
    named["secrets"][0]["name"] = json!("my-github-key");
    let mut credential = named.clone();
    credential["secrets"][0]["credential"] = json!("Key:GH.entry_1-v2");
    for ordinary in [&named, &provider, &credential] {
        assert!(Manifest::parse_ordinary(&ordinary.to_string()).is_ok());
    }
    assert!(Manifest::parse_stored(&provider.to_string()).is_ok());
    for manifest in [&named, &credential, &provider] {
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
    for bad in ["UpperCase", "-first", "naïve", "", &"a".repeat(65)] {
        let mut m = provider.clone();
        m["secrets"][0]["provider"] = json!(bad);
        assert!(Manifest::parse_ordinary(&m.to_string()).is_err(), "{bad}");
    }
    assert!(f.module.rt.get_package("dark-wake", 1).is_err());
    assert_eq!(status.calls.load(std::sync::atomic::Ordering::Relaxed), 0);
    assert!(cards.0.lock().unwrap().is_empty());
}

#[test]
fn provider_intake_checks_credential_ids_and_allowed_selector_combinations() {
    let mut m = provider_manifest(1);
    m["secrets"][0].as_object_mut().unwrap().remove("provider");
    m["secrets"][0]["name"] = json!("github-key");
    for id in ["".to_owned(), "x".repeat(129), "a/b".into(), "a é".into()] {
        m["secrets"][0]["credential"] = json!(id);
        assert!(Manifest::parse_ordinary(&m.to_string()).is_err(), "{id:?}");
    }
    for id in [":".to_owned(), ":".repeat(128)] {
        m["secrets"][0]["credential"] = json!(id);
        assert!(Manifest::parse_ordinary(&m.to_string()).is_ok(), "{id:?}");
    }
    for bad in ["", "-first", "naïve", "Key:GH", &"a".repeat(65)] {
        let mut m = m.clone();
        m["secrets"][0]["name"] = json!(bad);
        assert!(Manifest::parse_ordinary(&m.to_string()).is_err(), "{bad:?}");
    }
    let mut legacy = m.clone();
    legacy["secrets"][0].as_object_mut().unwrap().remove("name");
    assert!(Manifest::parse_stored(&legacy.to_string()).is_ok());

    let mut duplicate = m.clone();
    duplicate["secrets"].as_array_mut().unwrap().push(json!({
        "name":"github-key",
        "target":m["secrets"][0]["target"],
        "methods":["GET"]
    }));
    assert!(
        Manifest::parse_ordinary(&duplicate.to_string())
            .unwrap_err()
            .to_string()
            .contains("invalid or duplicate secret declaration")
    );
    for fields in [
        vec![],
        vec!["name", "provider"],
        vec!["provider", "credential"],
        vec!["name", "provider", "credential"],
    ] {
        let mut m = m.clone();
        let declaration = m["secrets"][0].as_object_mut().unwrap();
        declaration.remove("credential");
        declaration.remove("name");
        for &field in &fields {
            declaration.insert(field.into(), json!("key"));
        }
        assert!(
            Manifest::parse_ordinary(&m.to_string()).is_err(),
            "{fields:?}"
        );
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
