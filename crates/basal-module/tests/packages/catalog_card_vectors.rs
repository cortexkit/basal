use super::{BasalCards, EntorhinalStatusStandIn, catalog_hosts};
use crate::common::{Fixture, Options};
use basal_core::packages::{provider_instance_install_id, provider_package_install_id};
use basal_host::MockCatalog;
use basal_module::caller::Caller;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::Path, sync::Arc};

const ALFONSO_AGENT: &str = "agent_1111111111111111";
const OTHER_AGENT: &str = "agent_2222222222222222";
const PREVIEW: &str = "flow.card_preview";

fn manifest(id: &str) -> Value {
    json!({
        "id": id,
        "version": 1,
        "purpose": "Summarize review activity.",
        "explanation": "Handles review events for the assigned agent.",
        "trigger": {"events": [{"module": "plexus", "name": "pull_request_review", "version": 1}]},
        "audience": {"kind": "agent", "id": "$self"},
        "sinks": [{"agent": "$audience", "digest_max": "silent"}],
    })
}

fn source(manifest: &Value, agent: Option<&str>) -> Value {
    let mut params = json!({"manifest": manifest.to_string(), "script": "return 1;"});
    if let Some(agent) = agent {
        params["agent_id"] = json!(agent);
    }
    params
}

fn preview_params(manifest: &Value, agent: Option<&str>) -> Value {
    let mut params = source(manifest, agent);
    params["package"] = manifest["id"].clone();
    params["version"] = manifest["version"].clone();
    params
}

pub(super) fn exchange(f: &Fixture, method: &str, params: Value) -> Value {
    let reply = match f.module.handle(&Caller::Core, method, params.clone()) {
        Ok(result) => json!({"result": result}),
        Err(error) => {
            let mut body = json!({"code": error.code, "message": error.message});
            if let Some(detail) = error.detail {
                body["detail"] = detail;
            }
            json!({"error": body})
        }
    };
    json!({"request": {"method": method, "params": params}, "reply": reply})
}
fn fixture() -> (Fixture, Arc<EntorhinalStatusStandIn>, Arc<BasalCards>) {
    let status = Arc::new(EntorhinalStatusStandIn::default());
    let cards = Arc::new(BasalCards::default());
    let catalog = MockCatalog::standard();
    catalog.add_named_agent(ALFONSO_AGENT, "Sample Alfonso");
    let f = crate::common::fixture(
        "catalog-card-vectors",
        Options {
            hosts: Some(catalog_hosts(status.clone(), cards.clone(), catalog)),
            ..Options::default()
        },
    );
    (f, status, cards)
}

fn preview_refusals(f: &Fixture, first: &Value, second: &Value) -> [(&'static str, Value); 4] {
    let named = preview_params(first, Some(ALFONSO_AGENT));
    let mut secrets = first.clone();
    secrets["secrets"] = json!([]);
    [
        (
            "preview-mixed-agent-ids.json",
            json!({"flows": [named, preview_params(second, Some(OTHER_AGENT))]}),
            "mixed_agent_ids",
        ),
        (
            "preview-duplicate-flow.json",
            json!({"flows": [named, named]}),
            "duplicate_flow",
        ),
        (
            "preview-card-facts-too-large.json",
            preview_params(first, Some(&"a".repeat(16_384))),
            "card_facts_too_large",
        ),
        (
            "preview-secrets.json",
            preview_params(&secrets, None),
            "secrets_require_flow_install",
        ),
    ]
    .map(|(name, params, code)| {
        let capture = exchange(f, PREVIEW, params);
        assert_eq!(capture["reply"]["error"]["code"], code, "{name}");
        (name, capture)
    })
}
fn batch_provider_previews(
    f: &Fixture,
    status: &EntorhinalStatusStandIn,
) -> [(&'static str, Value); 2] {
    const CONNECT_REF: &str = "sample-batch-connector-ref";
    let specs = [
        (
            "sample-batch-github",
            "github",
            "api.github.com",
            "sample-github-install",
        ),
        (
            "sample-batch-linear",
            "linear",
            "api.linear.app",
            "sample-linear-install",
        ),
    ];
    let bound_ids = specs.map(|(package, _, _, install_id)| {
        provider_instance_install_id(
            &provider_package_install_id(install_id, package, 1),
            ALFONSO_AGENT,
        )
    });
    let mut flows = specs.map(|(package, provider, host, install_id)| {
        let mut m = manifest(package);
        m["net"] = json!({"fetch":[{"host":host,"methods":["GET"]}]});
        m["secrets"] = json!([{
            "provider":provider, "target":{"scheme":"https","host":host,"path":"/"},
            "methods":["GET"]
        }]);
        let mut flow = preview_params(&m, Some(ALFONSO_AGENT));
        flow["install_id"] = json!(install_id);
        flow
    });
    let vault = std::array::from_fn::<_, 2, _>(|i| {
        let provider = specs[i].1;
        // Encode the expected binding in the synthetic statement so it is visible in the vector.
        let statement = json!({"flow_install_id":bound_ids[i], "provider":provider});
        json!({
            "status":"approval_required", "request_id":format!("sample-{provider}-request"),
            "statement_b64url":URL_SAFE_NO_PAD.encode(statement.to_string()),
            "expires_at_ms":2000000000000_i64
        })
    });
    let prior_calls = status.1.lock().unwrap().len();
    status
        .2
        .lock()
        .unwrap()
        .extend(vault.iter().cloned().map(Ok));
    let preview = exchange(f, PREVIEW, json!({"flows":flows,"connect_ref":CONNECT_REF}));
    let result = &preview["reply"]["result"];
    assert_eq!(
        result["needs"],
        json!([{"provider":"github"},{"provider":"linear"}]),
        "{preview}"
    );
    assert_eq!(result["vault"], json!(vault));
    {
        let calls = status.1.lock().unwrap();
        assert_eq!(calls.len(), prior_calls + flows.len());
        for (i, request) in calls[prior_calls..].iter().enumerate() {
            assert_eq!(request["provider"], specs[i].1);
            assert_eq!(request["connect_ref"], CONNECT_REF);
            assert_eq!(request["flow"]["install_id"], bound_ids[i]);
        }
    }

    flows[1].as_object_mut().unwrap().remove("install_id");
    let missing = exchange(f, PREVIEW, json!({"flows":flows,"connect_ref":CONNECT_REF}));
    let error = &missing["reply"]["error"];
    assert_eq!(error["code"], "connect_ref_required", "{missing}");
    assert!(
        error["message"].as_str().unwrap().contains(specs[1].0),
        "{missing}"
    );
    assert_eq!(status.1.lock().unwrap().len(), prior_calls + flows.len());
    [
        ("preview-provider-batch.json", preview),
        ("preview-provider-batch-missing-install-id.json", missing),
    ]
}

fn exchanges() -> BTreeMap<&'static str, Value> {
    let (f, status, cards) = fixture();
    let first = manifest("sample-review");
    let second = manifest("sample-follow-up");
    let mut template = manifest("sample-review-template");
    template["params"] = json!({"count": {"type": "integer", "min": 1, "max": 2}});
    template["template"] = json!({"max_per_agent": 1, "max_lifetime": "1h"});

    let single = exchange(&f, PREVIEW, preview_params(&first, None));
    let flows = [&first, &second, &template].map(|m| preview_params(m, None));
    let batch = exchange(&f, PREVIEW, json!({"flows": flows}));
    let batch_facts = &batch["reply"]["result"]["card_facts"]["flows"];
    assert_eq!(batch_facts[2]["requires_basal_approval"], true);

    let alfonso = manifest("sample-alfonso-review");
    let scoped = exchange(&f, PREVIEW, preview_params(&alfonso, Some(ALFONSO_AGENT)));
    assert_eq!(
        scoped["reply"]["result"]["card_facts"]["agent_id"],
        ALFONSO_AGENT
    );

    let mut captures = BTreeMap::from(preview_refusals(&f, &first, &second));
    captures.insert("preview-single.json", single);
    captures.insert("preview-multi.json", batch);
    captures.insert("preview-alfonso.json", scoped);

    let mut provider = manifest("sample-review-with-vault");
    provider["net"] = json!({"fetch":[{"host":"api.github.com","methods":["GET"]}]});
    provider["secrets"] = json!([{
        "provider":"github", "target":{"scheme":"https","host":"api.github.com","path":"/repos"},
        "methods":["GET"]
    }]);
    let mut params = preview_params(&provider, Some(ALFONSO_AGENT));
    params["install_id"] = json!("sample-provider-catalog-install");
    captures.insert(
        "preview-provider-secret-missing-connect-ref.json",
        exchange(&f, PREVIEW, params.clone()),
    );
    status.2.lock().unwrap().push_back(Ok(json!({
        "status":"approval_required", "request_id":"sample-vault-request",
        "statement_b64url":"c2FtcGxlLXN0YXRlbWVudA", "expires_at_ms":2000000000000_i64
    })));
    params["connect_ref"] = json!("sample-connector-ref");
    let preview = exchange(&f, PREVIEW, params);
    captures.insert("preview-provider-secret.json", preview);
    captures.extend(batch_provider_previews(&f, &status));
    assert!(cards.0.lock().unwrap().is_empty());
    captures
}

#[test]
fn catalog_card_vectors_match_real_dispatch_and_sha256sums() {
    for (bytes, hash) in [
        (
            include_bytes!("../vectors/ck-catalog-v1/card-proof.json").as_slice(),
            "9bbecce313cdf4e41019061b15d74e066d52386c7660d1a146558aa35cef6ab1",
        ),
        (
            include_bytes!("../vectors/catalog-card-status-v1/records.json").as_slice(),
            "63bf3a0e545a4a0f2bfd01acf77e83f36997a338f54767c3e2ce9816db336419",
        ),
    ] {
        assert_eq!(
            format!("{:x}", Sha256::digest(bytes)),
            hash,
            "pinned peer fixture changed"
        );
    }
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/catalog-card-v1");
    let built_in_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/basal-flow-install-cards-v1.8");
    let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some();
    if write {
        fs::create_dir_all(&built_in_dir).unwrap();
    }
    let exchanges = exchanges();
    let mut digests = BTreeMap::new();
    for (name, exchange) in &exchanges {
        if let Some(section) = exchange["reply"]["result"]["card_section"].as_str() {
            assert!(!section.contains("$self"), "{name}: {section}");
            assert!(!section.contains("Code hash"), "{name}: {section}");
        }
        let actual = serde_json::to_string_pretty(exchange).unwrap() + "\n";
        let replacement = match *name {
            "preview-provider-secret.json" => Some("catalog-preview-provider-secret.json"),
            "preview-provider-batch.json" => Some("catalog-preview-provider-batch.json"),
            _ => None,
        };
        if let Some(replacement) = replacement {
            // Keep the v1 bytes in the v1 checksum while pinning the current
            // response in v1.8.
            let historical = fs::read(dir.join(name)).unwrap();
            digests.insert(*name, Sha256::digest(historical));
            let path = built_in_dir.join(replacement);
            if write {
                fs::write(&path, &actual).unwrap();
            }
            assert_eq!(
                fs::read_to_string(&path)
                    .unwrap_or_else(|error| panic!("cannot read {replacement}: {error}")),
                actual,
                "built-in grant vector drift: {replacement}"
            );
        } else {
            let path = dir.join(name);
            if write {
                fs::write(&path, &actual).unwrap();
            }
            assert_eq!(
                fs::read_to_string(&path)
                    .unwrap_or_else(|error| panic!("cannot read {name}: {error}")),
                actual,
                "handler vector drift: {name}"
            );
            digests.insert(*name, Sha256::digest(actual.as_bytes()));
        }
    }
    let sums_path = dir.join("SHA256SUMS");
    let previous_sums = fs::read_to_string(&sums_path).unwrap();
    // The preview still runs against its pinned replies. Retired registration
    // replies remain published history and must not be regenerated.
    for name in [
        "register-alfonso-approved.json",
        "register-catalog.json",
        "register-mismatch.json",
        "register-multi-approved.json",
        "register-provider-secret.json",
        "register-single-approved.json",
    ] {
        let hash = Sha256::digest(fs::read(dir.join(name)).unwrap());
        assert!(
            previous_sums
                .lines()
                .any(|line| line == format!("{hash:x}  {name}")),
            "historical vector: {name}"
        );
        digests.insert(name, hash);
    }
    let sums = digests
        .iter()
        .map(|(name, hash)| format!("{hash:x}  {name}\n"))
        .collect::<String>();
    if write {
        fs::write(&sums_path, &sums).unwrap();
    }
    assert_eq!(fs::read_to_string(sums_path).unwrap(), sums);

    let mut names: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    let expected: Vec<_> = ["README.md", "SHA256SUMS"]
        .into_iter()
        .chain(digests.keys().copied())
        .collect();
    assert_eq!(
        names, expected,
        "every vector must be replayed or checksum-verified"
    );
}
