//! Pinned Service Connections discovery replies, replayed through the catalog
//! read and the admission checks a codemode run uses.

use std::sync::{Arc, Mutex};

use basal_host::catalog_snapshot::CatalogSnapshot;
use basal_host::run_scope::{self, CatalogEntry, CatalogGap, CatalogRead, ResolvedCatalog};
use basal_host::transport::{Transport, WireError};
use cortexkit_role_tool_provider::catalog::CatalogAnswer;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::Catalog;

const SUMS_SHA256: &str = "5ed8e901d493ff8f88a7e048bd3b9c76e8e48ec68bd35dcac4352a516ebe9c14";
const PROVIDER: &str = "plexus";
const SEARCH: [&str; 2] = ["web_search", "github_code_search"];
const PLUGINS: [&str; 6] = [
    "zeta_blank",
    "zeta_edit",
    "zeta_export",
    "zeta_missing",
    "zeta_remove",
    "zeta_search",
];

const CATALOG_JSON: &[u8] =
    include_bytes!("../../../../test-vectors/plexus-tool-catalog-dynamic-v1.1/catalog.json");
const GRANTED: &[u8] = include_bytes!(
    "../../../../test-vectors/plexus-tool-catalog-dynamic-v1.1/discovery-granted.json"
);
const UNGRANTED: &[u8] = include_bytes!(
    "../../../../test-vectors/plexus-tool-catalog-dynamic-v1.1/discovery-ungranted.json"
);
const SUMS: &[u8] =
    include_bytes!("../../../../test-vectors/plexus-tool-catalog-dynamic-v1.1/SHA256SUMS");
const PLUGIN_SUMS_SHA256: &str = "b78e6c2475c0e66ef78e7ac22abb3a6bc404e5f50c1216f9f25629827818ac67";
const PLUGIN_CATALOG_JSON: &[u8] =
    include_bytes!("../../../../test-vectors/plexus-plugin-codemode-v2-pretag/catalog.json");
const PLUGIN_SUMS: &[u8] =
    include_bytes!("../../../../test-vectors/plexus-plugin-codemode-v2-pretag/SHA256SUMS");

/// The manifest schemas of the two search tools. A name the daemon manifest
/// declares keeps this schema; the live catalog answer does not replace it.
fn manifest_schema(name: &str) -> Value {
    match name {
        "web_search" => json!({"type":"object","additionalProperties":false,
            "properties":{"query":{"type":"string"}}}),
        "github_code_search" => json!({"type":"object","additionalProperties":false,
            "properties":{"query":{"type":"string"}},"required":["query"]}),
        other => panic!("no manifest schema for {other}"),
    }
}

fn record(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).expect("recorded catalog file is JSON")
}

fn assert_sums(sums: &[u8], sums_sha256: &str, files: &[(&str, &[u8])]) {
    assert_eq!(format!("{:x}", Sha256::digest(sums)), sums_sha256);
    let text = std::str::from_utf8(sums).expect("SHA256SUMS is utf-8");
    let mut seen = Vec::new();
    for line in text.lines() {
        let (hash, name) = line
            .split_once("  ")
            .unwrap_or_else(|| panic!("checksum line is not shasum form: {line}"));
        let bytes = files
            .iter()
            .find(|(listed, _)| *listed == name)
            .unwrap_or_else(|| panic!("checksum names an unexpected file: {name}"))
            .1;
        assert_eq!(hash, format!("{:x}", Sha256::digest(bytes)), "{name}");
        seen.push(name);
    }
    let mut names: Vec<_> = files.iter().map(|(name, _)| *name).collect();
    names.sort_unstable();
    seen.sort_unstable();
    assert_eq!(
        seen, names,
        "SHA256SUMS must cover exactly the pinned files"
    );
}

fn assert_folder_sums() {
    assert_sums(
        SUMS,
        SUMS_SHA256,
        &[
            ("catalog.json", CATALOG_JSON),
            ("discovery-granted.json", GRANTED),
            ("discovery-ungranted.json", UNGRANTED),
        ],
    );
}

fn is_plugin_tag(tag: &str) -> bool {
    tag.strip_prefix(cortexkit_role_tool_provider::PLUGIN_NAMESPACE)
        .is_some_and(|rest| rest.starts_with(':'))
}

fn plugin_tagged(answer: &CatalogAnswer) -> Vec<&str> {
    answer
        .tools
        .iter()
        .filter(|tool| tool.capabilities.iter().any(|tag| is_plugin_tag(tag)))
        .map(|tool| tool.name.as_str())
        .collect()
}

struct Replay {
    reply: Value,
    calls: Mutex<Vec<(String, Value)>>,
}

impl Transport for Replay {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("the daemon catalog is passed in; admission must not read it here")
    }
    fn management(&self, _: &str, op: &str, _: Value) -> Result<Value, WireError> {
        panic!("unexpected management op {op}")
    }
    fn tool(&self, _: &str, name: &str, _: Value, _: &str) -> Result<Value, WireError> {
        Err(WireError::Refused {
            code: "principal_denied".into(),
            message: format!("unscoped {name} is not the admission catalog read"),
        })
    }
    fn role_on_run_scope(
        &self,
        _: &subc_protocol::scope::ScopeSelector,
        _: &subc_protocol::BindIdentity,
        module: &str,
        name: &str,
        arguments: Value,
    ) -> Result<Value, WireError> {
        assert_eq!(module, PROVIDER);
        self.calls
            .lock()
            .unwrap()
            .push((name.to_owned(), arguments));
        match name {
            "role.describe" => Ok(json!({"majors":[{"version":"tool-provider/v1",
                "ops":["role.describe","tool.catalog"],"stability":"alpha"}],
                "implementation_version":"1"})),
            "tool.catalog" => Ok(self.reply.clone()),
            other => panic!("unexpected role op {other}"),
        }
    }
}

fn daemon(dynamic: bool) -> Arc<CatalogSnapshot> {
    let mut provides = vec![cortexkit_role_tool_provider::CALL_MODES_CAPABILITY];
    if dynamic {
        provides.push(run_scope::TOOL_CATALOG_DYNAMIC_CAPABILITY);
    }
    let tools: Vec<_> = SEARCH
        .iter()
        .map(|name| json!({"name":name,"execution_mode":"pure","schema":manifest_schema(name)}))
        .collect();
    CatalogSnapshot::from_value(json!({"modules":[{
        "module_id": PROVIDER,
        "capabilities": {"provides": provides},
        "roles": [{
            "role": "tool_provider",
            "tools": tools,
            "identity_scope": [],
            "concurrency": "serial",
            "emits_push": false,
            "sub_supervises": false
        }]
    }]}))
    .expect("daemon catalog decodes")
}

fn entries(names: &[&str]) -> Vec<CatalogEntry> {
    names
        .iter()
        .map(|name| CatalogEntry {
            tool: (*name).to_owned(),
            module: PROVIDER.to_owned(),
            op: (*name).to_owned(),
        })
        .collect()
}

/// Resolve `reply` the way `admit_tool` does: one preset-less catalog read on
/// the run scope, then the admission checks that compile each kept schema.
fn admit(reply: &Value, names: &[&str], dynamic: bool) -> (ResolvedCatalog, Catalog) {
    let replay = Replay {
        reply: reply.clone(),
        calls: Mutex::new(Vec::new()),
    };
    let scope = subc_protocol::scope::ScopeSelector::new(
        subc_protocol::Principal::Reserved {
            module_id: basal_host::core_identity::CORE_MODULE.into(),
        },
        "fixture-run",
        Some(1),
    );
    let identity = run_scope::catalog_read_identity("fixture-run");
    let read = CatalogRead {
        scope: &scope,
        identity: &identity,
    };
    let snapshot = daemon(dynamic);
    let resolved = run_scope::catalog_from_snapshot(
        &replay,
        &read,
        &snapshot,
        &entries(names),
        None,
        &std::collections::BTreeMap::new(),
    )
    .expect("the catalog resolves");
    let calls = replay.calls.lock().unwrap().clone();
    assert_eq!(
        calls
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["role.describe", "tool.catalog"],
        "admission reads the catalog once, on the run scope, with no preset"
    );
    assert_eq!(calls[1].1, json!({"params":{}}));
    let admitted = super::catalog(&resolved.catalog, &resolved.gaps)
        .expect("admission accepts the resolved catalog");
    assert!(
        admitted.warnings.is_empty(),
        "a dropped schema would warn: {:?}",
        admitted.warnings
    );
    (resolved, admitted)
}

fn callable_names(catalog: &Catalog) -> Vec<&str> {
    catalog
        .callable
        .as_array()
        .expect("callable catalog is an array")
        .iter()
        .map(|entry| entry["name"].as_str().expect("tool name"))
        .collect()
}

fn plugin_names(catalog: &Catalog) -> Vec<&str> {
    catalog
        .callable
        .as_array()
        .expect("callable catalog is an array")
        .iter()
        .filter(|entry| {
            entry["capabilities"].as_array().is_some_and(|tags| {
                tags.iter()
                    .any(|tag| tag.as_str().is_some_and(is_plugin_tag))
            })
        })
        .map(|entry| entry["name"].as_str().expect("tool name"))
        .collect()
}

fn search_entries(resolved: &ResolvedCatalog) -> Vec<Value> {
    resolved
        .catalog
        .as_array()
        .expect("resolved catalog is an array")
        .iter()
        .filter(|entry| SEARCH.contains(&entry["name"].as_str().unwrap_or("")))
        .cloned()
        .collect()
}

fn gap_names(gaps: &[CatalogGap]) -> Vec<&str> {
    gaps.iter()
        .flat_map(|gap| gap.tools.iter().map(String::as_str))
        .collect()
}

/// Granted discovery admits the six plugin tools. Ungranted admits none of
/// them. Both keep the two search tools on the static path a provider uses
/// when it does not declare a dynamic catalog.
#[test]
fn pinned_discovery_replies_admit_granted_plugin_tools() {
    assert_folder_sums();
    let granted_record = record(GRANTED);
    let ungranted_record = record(UNGRANTED);
    for record in [&granted_record, &ungranted_record] {
        assert_eq!(record["request"]["name"], "tool.catalog");
        assert_eq!(record["request"]["arguments"], json!({"params":{}}));
        assert_eq!(record["route"]["call_mode"], "codemode");
    }

    let granted_answer: CatalogAnswer =
        serde_json::from_value(granted_record["reply"].clone()).expect("granted reply decodes");
    let ungranted_answer: CatalogAnswer =
        serde_json::from_value(ungranted_record["reply"].clone()).expect("ungranted reply decodes");
    assert_eq!(
        plugin_tagged(&granted_answer).as_slice(),
        PLUGINS.as_slice()
    );
    assert!(plugin_tagged(&ungranted_answer).is_empty());

    let all: Vec<&str> = SEARCH.into_iter().chain(PLUGINS).collect();
    let (granted, granted_admitted) = admit(&granted_record["reply"], &all, true);
    let (ungranted, ungranted_admitted) = admit(&ungranted_record["reply"], &all, true);
    assert!(granted.gaps.is_empty(), "{:?}", granted.gaps);
    assert_eq!(callable_names(&granted_admitted), all);
    assert_eq!(
        plugin_names(&granted_admitted).as_slice(),
        PLUGINS.as_slice()
    );
    assert_eq!(
        callable_names(&ungranted_admitted).as_slice(),
        SEARCH.as_slice()
    );
    assert!(plugin_names(&ungranted_admitted).is_empty());
    assert_eq!(gap_names(&ungranted.gaps).as_slice(), PLUGINS.as_slice());
    for gap in &ungranted.gaps {
        assert_eq!(gap.reason, run_scope::RefusalReason::NotDeclared);
        assert_eq!(gap.module, PROVIDER);
    }
    for name in PLUGINS {
        assert!(!ungranted_admitted.tools.contains_key(name), "{name}");
        let dropped = ungranted_admitted
            .unavailable
            .get(name)
            .unwrap_or_else(|| panic!("{name} was neither admitted nor refused"));
        assert_eq!(dropped.reason, "tool_not_declared");
        assert_eq!(dropped.module, PROVIDER);
    }

    for entry in granted_admitted
        .callable
        .as_array()
        .expect("callable catalog is an array")
    {
        let name = entry["name"].as_str().expect("tool name");
        assert_eq!(entry["module"], PROVIDER);
        assert_eq!(entry["op"], name);
        if PLUGINS.contains(&name) {
            assert_eq!(entry["capabilities"], json!(["plugin:zeta/v1"]));
            let recorded = granted_answer
                .tools
                .iter()
                .find(|tool| tool.name == name)
                .unwrap_or_else(|| panic!("{name} missing from the granted reply"));
            assert_eq!(entry["input_schema"], recorded.input_schema);
            assert!(entry.get("result_format").is_none(), "{name}");
        }
    }

    // The two search tools are declared in the manifest, so they stay on the
    // static path: the manifest schema, not the live catalog schema, and the
    // same entries whether or not the provider also declares a dynamic catalog.
    let (static_only, _) = admit(&granted_record["reply"], &SEARCH, false);
    assert!(static_only.gaps.is_empty(), "{:?}", static_only.gaps);
    let static_catalog = static_only.catalog.as_array().expect("catalog array");
    assert_eq!(
        search_entries(&granted).as_slice(),
        static_catalog.as_slice()
    );
    assert_eq!(
        search_entries(&ungranted).as_slice(),
        static_catalog.as_slice()
    );
    for entry in static_catalog {
        let name = entry["name"].as_str().expect("tool name");
        assert_eq!(entry["input_schema"], manifest_schema(name));
        assert_eq!(entry["result_format"], "tool-result/v1");
        assert_ne!(
            entry["input_schema"],
            granted_answer
                .tools
                .iter()
                .find(|tool| tool.name == name)
                .expect("search tool")
                .input_schema
        );
        let tags = entry["capabilities"].as_array().expect("capabilities");
        assert!(
            tags.iter()
                .all(|tag| !tag.as_str().is_some_and(is_plugin_tag))
        );
    }
}

/// Every recorded dynamic plugin row survives admission with its result format;
/// the supervisor uses that field to unwrap the matching tool replies.
#[test]
fn pinned_plugin_tool_result_catalog_admits_all_plugins() {
    let files: [(&str, &[u8]); 8] = [
        (
            "card-declined.json",
            include_bytes!(
                "../../../../test-vectors/plexus-plugin-codemode-v2-pretag/card-declined.json"
            ),
        ),
        ("catalog.json", PLUGIN_CATALOG_JSON),
        (
            "outcome-unknown.json",
            include_bytes!(
                "../../../../test-vectors/plexus-plugin-codemode-v2-pretag/outcome-unknown.json"
            ),
        ),
        (
            "success-json-text.json",
            include_bytes!(
                "../../../../test-vectors/plexus-plugin-codemode-v2-pretag/success-json-text.json"
            ),
        ),
        (
            "success-not-negotiated.json",
            include_bytes!(
                "../../../../test-vectors/plexus-plugin-codemode-v2-pretag/success-not-negotiated.json"
            ),
        ),
        (
            "success-prose.json",
            include_bytes!(
                "../../../../test-vectors/plexus-plugin-codemode-v2-pretag/success-prose.json"
            ),
        ),
        (
            "success-structured.json",
            include_bytes!(
                "../../../../test-vectors/plexus-plugin-codemode-v2-pretag/success-structured.json"
            ),
        ),
        (
            "vendor-error.json",
            include_bytes!(
                "../../../../test-vectors/plexus-plugin-codemode-v2-pretag/vendor-error.json"
            ),
        ),
    ];
    assert_sums(PLUGIN_SUMS, PLUGIN_SUMS_SHA256, &files);

    let recorded = record(PLUGIN_CATALOG_JSON);
    assert_eq!(recorded["request"]["name"], "tool.catalog");
    assert_eq!(recorded["route"]["call_mode"], "codemode");
    assert_eq!(
        recorded["route"]["consumer_capabilities"],
        json!(["tool-result/v1"])
    );
    let answer: CatalogAnswer =
        serde_json::from_value(recorded["reply"].clone()).expect("plugin catalog decodes");
    assert_eq!(plugin_tagged(&answer).as_slice(), PLUGINS.as_slice());
    let search = recorded["reply"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "zeta_search")
        .unwrap();
    assert_eq!(
        search["description"],
        "Search workspaces by title. Reads data.\nReturns: { documents[] { id, owner { id, name }, title }, total }"
    );

    let (resolved, admitted) = admit(&recorded["reply"], &PLUGINS, true);
    assert!(resolved.gaps.is_empty(), "{:?}", resolved.gaps);
    assert_eq!(callable_names(&admitted), PLUGINS);
    assert_eq!(plugin_names(&admitted), PLUGINS);
    for entry in admitted.callable.as_array().unwrap() {
        let name = entry["name"].as_str().unwrap();
        assert_eq!(entry["module"], PROVIDER);
        assert_eq!(entry["op"], name);
        assert_eq!(entry["capabilities"], json!(["plugin:zeta/v1"]));
        assert_eq!(entry["result_format"], "tool-result/v1");
        assert!(matches!(
            admitted.tools[name].result_format.as_ref(),
            Some(cortexkit_role_tool_provider::result::ResultFormat::ToolResultV1)
        ));
    }
}
