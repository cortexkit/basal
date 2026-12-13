#[path = "catalog_provider_secrets.rs"]
mod provider_secrets;
#[path = "catalog_card_vectors.rs"]
mod vectors;

use super::{OWNER, manifest};
use crate::common::{Fixture, Options, fixture};
use basal_host::consent::{Consent, DecisionSink};
use basal_host::mock::MockHost;
use basal_host::transport::{Transport, WireError};
use basal_host::{ConsentError, InstallCard, MockCatalog};
use basal_module::{caller::Caller, module::Hosts};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const SCRIPT: &str = "/*\n```\n*/\nreturn 1;\n";
const CARD: &str = "catalog-install-card";
#[derive(Default)]
struct EntorhinalStatusStandIn {
    reply: Mutex<Option<Value>>,
    calls: AtomicUsize,
}

impl Transport for EntorhinalStatusStandIn {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(json!({"modules":[]}))
    }

    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        assert_eq!(
            (module, op, params),
            ("entorhinal", "catalog.card_status", json!({"card_id":CARD}))
        );
        self.reply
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

#[test]
fn catalog_registration_moved_refuses_legacy_members_without_store_or_peer_calls() {
    let (f, status, cards) = setup("catalog-registration-moved");
    let m = manifest(1);
    let catalog = json!({
        "install_id":"dark-wake-v1", "name":"@example/dark-wake", "version":"1.0.0"
    });
    let mut bare = request(&m, None, false);
    bare["catalog"] = catalog.clone();
    let approved = request(&m, Some(OWNER), true);
    let mut both = approved.clone();
    both["catalog"] = catalog;
    let mut null_catalog = request(&m, None, false);
    null_catalog["catalog"] = Value::Null;
    let mut null_card = request(&m, None, false);
    null_card["catalog_card"] = Value::Null;
    let capture = |args: Value| {
        let error = f
            .module
            .handle(&Caller::Core, "package.register", args.clone())
            .unwrap_err();
        assert!(error.detail.is_none());
        json!({"request":{"method":"package.register","params":args},
            "reply":{"error":{"code":error.code,"message":error.message}}})
    };
    let recorded = capture(bare);
    let hash = basal_core::ids::hex(&basal_core::ids::code_hash(SCRIPT, &m.to_string()));
    *status.reply.lock().unwrap() = Some(json!({
        "state":"approved", "subject":{"name":"@example/flow","version":"1.0.0"},
        "answered_at_ms":1, "facts":{"prefrontal":{
            "basal_id":m["id"],"version":m["version"],"code_hash":hash,
            "audience":m["audience"],"agent_id":OWNER
        }}
    }));
    for args in [approved.clone(), both, null_catalog, null_card] {
        assert_eq!(capture(args)["reply"], recorded["reply"]);
    }
    *status.reply.lock().unwrap() = None;
    assert_eq!(capture(approved)["reply"], recorded["reply"]);
    assert_eq!(
        recorded["reply"]["error"]["code"],
        "catalog_registration_moved"
    );
    assert_eq!(status.calls.load(Ordering::Relaxed), 0);
    assert!(cards.0.lock().unwrap().is_empty());
    f.module
        .rt
        .store()
        .read(|c| {
            let writes: i64 = c.query_row(
            "SELECT (SELECT count(*) FROM package_versions) + (SELECT count(*) FROM package_owners)
               + (SELECT count(*) FROM package_approvals) + (SELECT count(*) FROM package_cards)
               + (SELECT count(*) FROM catalog_installs) + (SELECT count(*) FROM flows)",
            [], |r| r.get(0),
        )?;
            assert_eq!(writes, 0);
            Ok(())
        })
        .unwrap();

    let sample = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/catalog-flows-v1/register-catalog-registration-moved.json");
    let serialized = serde_json::to_string_pretty(&recorded).unwrap() + "\n";
    if std::env::var_os("BASAL_WRITE_VECTORS").is_some() {
        std::fs::create_dir_all(sample.parent().unwrap()).unwrap();
        std::fs::write(&sample, &serialized).unwrap();
    }
    assert_eq!(std::fs::read_to_string(sample).unwrap(), serialized);
}

#[test]
fn package_registration_refuses_retired_manifest_fields_as_unknown() {
    let (f, _, cards) = setup("package-unknown-manifest-fields");
    for field in ["abilities", "destinations"] {
        let mut manifest = manifest(1);
        manifest[field] = json!([]);
        let err = f
            .module
            .handle(
                &Caller::Core,
                "package.register",
                request(&manifest, None, false),
            )
            .unwrap_err();
        assert_eq!(err.code, "install_refused");
        assert!(
            err.message.contains(&format!("unknown field `{field}`")),
            "{err:?}"
        );
    }
    assert!(cards.0.lock().unwrap().is_empty());
}

#[test]
fn retired_flow_card_preview_is_an_unknown_method() {
    let (f, _, _) = setup("retired-flow-card-preview");
    let op = "flow.card_preview";
    let m = manifest(1);
    let mut input = request(&m, Some(OWNER), false);
    input["package"] = m["id"].clone();
    input["version"] = m["version"].clone();
    for caller in [
        Caller::Core,
        Caller::Operator,
        Caller::Local,
        Caller::OperatorApp,
        Caller::Module {
            module_id: "entorhinal".into(),
        },
        crate::common::agent(OWNER),
        Caller::Other("unverified".into()),
    ] {
        let error = f
            .module
            .handle(&caller, op, input.clone())
            .expect_err("retired operation must refuse every caller");
        assert_eq!(error.code, "unknown_method", "{caller:?}");
    }
    assert!(
        basal_module::manifest::OPERATIONS
            .iter()
            .all(|decl| decl.0 != op)
    );
}

#[test]
fn package_registration_refuses_missing_explanation_and_secrets() {
    let (f, _, cards) = setup("package-registration-refuse");
    let mut m = manifest(1);
    m.as_object_mut().unwrap().remove("explanation");
    let baseline = f
        .module
        .handle(&Caller::Core, "package.register", request(&m, None, false))
        .unwrap_err();
    assert_eq!(baseline.code, "explanation_required");
    let mut m = manifest(1);
    m["secrets"] = json!([]);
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
        "catalog_registration_moved"
    );
    assert!(cards.0.lock().unwrap().is_empty());
    assert!(f.module.rt.get_package("dark-wake", 1).is_err());
}
