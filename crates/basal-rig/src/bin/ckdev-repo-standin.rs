//! Prefrontal needs a repository catalog to compose a head plan. This rig-only
//! provider reads one embedded fixture, never a path on the host filesystem.

use std::process::ExitCode;

use async_trait::async_trait;
use basal_core::codemode::canonical::to_canonical_json;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subc_client_rs::{HandlerOutcome, ModuleHandler, RequestCtx};
use subc_protocol::PROTOCOL_VERSION;
use subc_protocol::manifest::{
    CapabilityDeclarations, Concurrency, ExecutionMode, ModuleManifest, ProviderRole, Tool,
};
use subc_protocol::tool_call::ToolCallRequest;

const MODULE: &str = "ckdev-repo-standin";
const ROLE: &str = "tool-provider/v1";
const CAPABILITY: &str = "code.read/v1";
const FILE: &str = "fixture.txt";
const TEXT: &str = "Synthetic repository fixture for the isolated Basal rig.\n";
const DESCRIPTION: &str = "Read the rig's embedded fixture.txt. No host files are available.";

fn schema() -> Value {
    json!({
        "type": "object",
        "properties": {"path": {"type": "string", "const": FILE}},
        "required": ["path"],
        "additionalProperties": false,
    })
}

fn manifest() -> ModuleManifest {
    ModuleManifest::builder(MODULE, env!("CARGO_PKG_VERSION"))
        .protocol_ver(PROTOCOL_VERSION)
        .capabilities(Some(CapabilityDeclarations {
            provides: vec![ROLE.into()],
            requires: vec![],
            must_never_reach: vec![],
        }))
        .provides(vec![ProviderRole::ToolProvider {
            tools: vec![Tool {
                name: "read".into(),
                description: Some(DESCRIPTION.into()),
                execution_mode: ExecutionMode::Pure,
                schema: schema(),
            }],
            identity_scope: vec![],
            concurrency: Concurrency::ModuleManaged,
            emits_push: false,
            sub_supervises: false,
        }])
        .build()
}

fn digest(value: &Value) -> String {
    format!("{:x}", Sha256::digest(to_canonical_json(value)))
}

fn error(code: &str, message: &str) -> HandlerOutcome {
    HandlerOutcome::Error {
        code: code.into(),
        message: message.into(),
    }
}

fn response(value: Value) -> HandlerOutcome {
    HandlerOutcome::Response(serde_json::to_vec(&value).expect("fixture JSON serializes"))
}

fn catalog(arguments: &Value) -> HandlerOutcome {
    let Some(args) = arguments.as_object() else {
        return error("invalid_request", "expected catalog arguments");
    };
    if args
        .keys()
        .any(|key| !matches!(key.as_str(), "preset" | "params" | "digest_only"))
        || args
            .get("preset")
            .is_some_and(|p| !p.is_null() && p != "head")
        || args.get("params").is_some_and(|p| !p.is_object())
        || args
            .get("digest_only")
            .is_some_and(|flag| !flag.is_boolean())
    {
        return error(
            "invalid_request",
            "the rig serves only the default and head tool catalogs",
        );
    }
    let input_schema = schema();
    let tool = json!({
        "name": "read",
        "description": DESCRIPTION,
        "capabilities": [CAPABILITY],
        "schema_digest": digest(&input_schema),
        "semantics": 1,
        "input_schema": input_schema,
    });
    // The pinned repository fixture hashes the requested preset and tool list,
    // and advertises supported presets only on the default catalog.
    let mut answer = json!({"tools": [tool]});
    if arguments["preset"].is_null() {
        answer["presets"] = json!(["head"]);
    }
    let mut content = answer.clone();
    content["preset"] = arguments["preset"].clone();
    let catalog_digest = digest(&content);
    if arguments["digest_only"] == true {
        return response(json!({"generation": "g1", "catalog_digest": catalog_digest}));
    }
    answer["generation"] = json!("g1");
    answer["catalog_digest"] = json!(catalog_digest);
    response(answer)
}

fn reply(body: &[u8]) -> HandlerOutcome {
    let Ok(request) = serde_json::from_slice::<ToolCallRequest>(body) else {
        return error("invalid_request", "expected a tool request");
    };
    match request.name.as_str() {
        "role.describe" if request.arguments == json!({}) => response(json!({
            "majors": [{"version": ROLE, "ops": ["role.describe", "tool.catalog"], "stability": "alpha"}],
            "implementation_version": env!("CARGO_PKG_VERSION"),
            "capabilities": [],
            "tool_capabilities": [CAPABILITY],
        })),
        "role.describe" => error("invalid_request", "role.describe takes no arguments"),
        "tool.catalog" => catalog(&request.arguments),
        "read" if request.arguments == json!({"path": FILE}) => response(json!({
            "content": [{"type": "text", "text": TEXT}],
            "structuredContent": {"text": TEXT},
            "isError": false,
        })),
        "read" => error(
            "invalid_request",
            "the rig can read only the embedded fixture.txt",
        ),
        _ => error(
            "unknown_method",
            "the rig repository fixture serves only discovery, catalog and read",
        ),
    }
}

struct StandIn;

#[async_trait]
impl ModuleHandler for StandIn {
    async fn handle(&self, _ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        reply(&body)
    }
}

fn main() -> ExitCode {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let runtime = tokio::runtime::Runtime::new().expect("repository fixture runtime");
    match runtime.block_on(subc_client_rs::serve(manifest(), StandIn)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{MODULE}: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(body: &str) -> Value {
        let HandlerOutcome::Response(body) = reply(body.as_bytes()) else {
            panic!("expected a tool response to {body}");
        };
        serde_json::from_slice(&body).unwrap()
    }

    #[test]
    fn head_preflight_discovers_exactly_one_repository_read_tool() {
        let manifest = manifest();
        assert_eq!(manifest.module_id, "ckdev-repo-standin");
        assert_eq!(
            manifest.capabilities.unwrap().provides,
            ["tool-provider/v1"]
        );
        let [ProviderRole::ToolProvider { tools, .. }] = manifest.provides.as_slice() else {
            panic!("expected exactly one tool provider");
        };
        let [tool] = tools.as_slice() else {
            panic!("expected exactly one tool");
        };
        assert_eq!(tool.name, "read");
        let describe = answer(r#"{"name":"role.describe","arguments":{}}"#);
        assert_eq!(
            describe["majors"],
            json!([
                {"version":"tool-provider/v1","ops":["role.describe","tool.catalog"],"stability":"alpha"}
            ])
        );

        let default = answer(r#"{"name":"tool.catalog","arguments":{"params":{}}}"#);
        assert_eq!(default["presets"], json!(["head"]));
        let head = answer(
            r#"{"name":"tool.catalog","arguments":{"preset":"head","params":{"behavior":"interactive","scope":"all","tool_descs":"full"}}}"#,
        );
        assert_ne!(default["catalog_digest"], head["catalog_digest"]);
        for catalog in [default, head.clone()] {
            let [catalog_tool] = catalog["tools"].as_array().unwrap().as_slice() else {
                panic!("expected only read in the catalog");
            };
            assert_eq!(catalog_tool["name"], "read");
            assert_eq!(catalog_tool["capabilities"], json!(["code.read/v1"]));
            assert_eq!(catalog_tool["input_schema"], tool.schema);
            assert_eq!(
                catalog_tool["schema_digest"],
                "b95ef780ee256d3d72eaffe623688f94f5f7a56cf7f3989a6555d02a95b5e57c"
            );
        }
        let probe =
            answer(r#"{"name":"tool.catalog","arguments":{"preset":"head","digest_only":true}}"#);
        assert_eq!(
            probe,
            json!({"generation": head["generation"], "catalog_digest": head["catalog_digest"]})
        );
    }

    #[test]
    fn reads_only_the_embedded_fixture() {
        let read = answer(r#"{"name":"read","arguments":{"path":"fixture.txt"}}"#);
        assert_eq!(read["isError"], false);
        assert_eq!(
            read["content"][0]["text"],
            "Synthetic repository fixture for the isolated Basal rig.\n"
        );
        for (request, expected) in [
            (
                r#"{"name":"read","arguments":{"path":"../fixture.txt"}}"#,
                "invalid_request",
            ),
            (
                r#"{"name":"read","arguments":{"path":"/fixture.txt"}}"#,
                "invalid_request",
            ),
            (
                r#"{"name":"tool.catalog","arguments":{"preset":"worker"}}"#,
                "invalid_request",
            ),
            (r#"{"name":"bash","arguments":{}}"#, "unknown_method"),
        ] {
            let HandlerOutcome::Error { code, .. } = reply(request.as_bytes()) else {
                panic!("expected refusal for {request}");
            };
            assert_eq!(code, expected, "{request}");
        }
    }
}
