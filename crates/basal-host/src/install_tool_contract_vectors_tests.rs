use super::*;
use sha2::{Digest, Sha256};
use std::sync::Mutex;

const ROLE: &str =
    include_str!("../../../test-vectors/basal-install-tool-contract-read-v1/role-describe.json");
const CATALOG: &str =
    include_str!("../../../test-vectors/basal-install-tool-contract-read-v1/tool-catalog.json");
const FLOW: &str = include_str!(
    "../../../test-vectors/basal-install-tool-contract-read-v1/tool-catalog-flow-preset.json"
);
const README: &str =
    include_str!("../../../test-vectors/basal-install-tool-contract-read-v1/README.md");
const SUMS: &str =
    include_str!("../../../test-vectors/basal-install-tool-contract-read-v1/SHA256SUMS");

struct Recorder {
    first_empty: bool,
    lists_flow: bool,
    calls: Mutex<Vec<(String, Value)>>,
}

impl Transport for Recorder {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(
            json!({"modules":[{"module_id":"cerebellum","capabilities":{"provides":[]},
            "roles":[{"role":"tool_provider","tools":[{"name":"example",
                "execution_mode":"pure","schema":{}}],"identity_scope":[],
                "concurrency":"serial","emits_push":false,"sub_supervises":false}]}]}),
        )
    }

    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("unexpected management call")
    }

    fn tool(
        &self,
        module: &str,
        name: &str,
        arguments: Value,
        key: &str,
    ) -> Result<Value, WireError> {
        // Use the same body builder and serializer as SubcTransport::tool and call.
        let body = crate::transport::tool_body(name, arguments.clone(), key)?;
        self.calls.lock().unwrap().push((module.into(), body));
        if name == "role.describe" {
            return Ok(json!({"majors":[{"version":"tool-provider/v1",
                "ops":["role.describe","tool.catalog"],"stability":"alpha"}],
                "implementation_version":"1"}));
        }
        assert_eq!(name, "tool.catalog");
        let is_flow = arguments.get("preset") == Some(&json!("flow"));
        let tools = if !self.first_empty || is_flow {
            json!([{"name":"example","schema_digest":"0".repeat(64),"semantics":1,
                "capabilities":[],"input_schema":{"type":"object"}}])
        } else {
            json!([])
        };
        Ok(
            json!({"generation":"synthetic","catalog_digest":"synthetic","tools":tools,
            "presets":if self.lists_flow { json!(["flow"]) } else { json!([]) }}),
        )
    }
}

fn record(first_empty: bool, lists_flow: bool) -> Vec<(String, Value)> {
    let recorder = Arc::new(Recorder {
        first_empty,
        lists_flow,
        calls: Mutex::new(Vec::new()),
    });
    let result = SubcCatalog::new(recorder.clone()).tool_contract("cerebellum", "example");
    if first_empty && !lists_flow {
        assert!(matches!(result, Err(WireError::Unreadable(_))));
    } else {
        assert!(result.unwrap().is_some());
    }
    recorder.calls.lock().unwrap().clone()
}

fn vectors(calls: Vec<(String, Value)>, count: usize) -> Vec<String> {
    assert_eq!(calls.len(), count);
    let mut keys = std::collections::HashSet::new();
    calls
        .into_iter()
        .enumerate()
        .map(|(index, (module, mut body))| {
            assert_eq!(module, "cerebellum");
            let key = body["call_key"].as_str().expect("call key");
            let suffix = key
                .strip_prefix("basal-catalog-read-")
                .expect("call key prefix");
            let (nanos, sequence) = suffix.split_once('-').expect("timestamp and sequence");
            assert!(!nanos.is_empty() && nanos.bytes().all(|b| b.is_ascii_digit()));
            assert!(!sequence.is_empty() && sequence.bytes().all(|b| b.is_ascii_digit()));
            assert!(
                keys.insert(key.to_owned()),
                "a fresh key is required per call"
            );
            body["call_key"] = json!(format!("basal-catalog-read-0-{index}"));
            format!(
                "{}\n",
                String::from_utf8(serde_json::to_vec(&body).unwrap()).unwrap()
            )
        })
        .collect()
}

#[test]
fn install_tool_contract_vectors() {
    let standard = vectors(record(false, true), 2);
    let fallback = vectors(record(true, true), 3);
    let absent = vectors(record(true, false), 2);
    assert_eq!(standard, fallback[..2]);
    assert_eq!(standard, absent);

    let files = [
        ("README.md", README, README),
        ("role-describe.json", fallback[0].as_str(), ROLE),
        ("tool-catalog-flow-preset.json", fallback[2].as_str(), FLOW),
        ("tool-catalog.json", fallback[1].as_str(), CATALOG),
    ];
    let sums: String = files
        .iter()
        .map(|(name, contents, _)| format!("{:x}  {name}\n", Sha256::digest(contents.as_bytes())))
        .collect();
    if std::env::var_os("BASAL_WRITE_VECTORS").is_some() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/basal-install-tool-contract-read-v1");
        for (name, contents, _) in files.iter().skip(1) {
            std::fs::write(dir.join(name), contents).unwrap();
        }
        std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
    } else {
        for (name, actual, fixture) in files {
            assert_eq!(actual, fixture, "{name}");
        }
        assert_eq!(sums, SUMS);
    }
}
