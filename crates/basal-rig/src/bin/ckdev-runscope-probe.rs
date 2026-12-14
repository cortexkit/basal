//! A tool provider for the isolated ckdev-flows rig, never production.
//! Identity comes only from the daemon's bind stamp, not tool arguments.
//! The daemon owns scope expiry and closes routes when their scope ends.

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;
use basal_core::codemode::canonical::to_canonical_json;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subc_client_rs::{
    BindDecision, HandlerOutcome, ModuleHandler, RequestCtx, RouteBindRequest, RouteHandle,
};
use subc_protocol::manifest::{
    CapabilityDeclarations, Concurrency, ExecutionMode, ModuleManifest, ProviderRole, Tool,
};
use subc_protocol::scope::ScopeStamp;
use subc_protocol::tool_call::ToolCallRequest;
use subc_protocol::{PROTOCOL_VERSION, Principal};

const TOOL: &str = "probe_echo";
const DESCRIPTION: &str = "Echo text and the daemon-attested run identity (rig only).";

fn schema() -> Value {
    json!({"type":"object","required":["text"],"properties":{"text":{"type":"string"}},"additionalProperties":false})
}

fn manifest() -> ModuleManifest {
    ModuleManifest::builder("ckdev-runscope-probe", env!("CARGO_PKG_VERSION"))
        .protocol_ver(PROTOCOL_VERSION)
        .provides(vec![ProviderRole::ToolProvider {
            tools: vec![Tool {
                name: TOOL.into(),
                description: Some(DESCRIPTION.into()),
                execution_mode: ExecutionMode::Unfenceable,
                schema: schema(),
            }],
            identity_scope: vec![],
            concurrency: Concurrency::ModuleManaged,
            emits_push: false,
            sub_supervises: false,
        }])
        .capabilities(Some(CapabilityDeclarations {
            provides: vec!["agent-run-scopes/v1".into()],
            requires: vec![],
            must_never_reach: vec![],
        }))
        .build()
}

fn identity(scope: Option<&ScopeStamp>) -> Result<(&str, &str), &'static str> {
    let scope = scope.ok_or("run_scope_required")?;
    let run_id = scope
        .attributes
        .run_id
        .as_deref()
        .ok_or("run_scope_required")?;
    let core_owner = matches!(&scope.owner, Principal::Reserved { module_id } if basal_host::core_identity::is_core_module(module_id));
    if !core_owner {
        return Err("scope_mismatch");
    }
    if !scope.owner_authorized {
        return Err("scope_mismatch");
    }
    if scope.attributes.delegates {
        return Err("scope_mismatch");
    }
    if scope.attributes.flow_id.is_some() {
        return Err("scope_mismatch");
    }
    let agent_id = scope
        .attributes
        .agent_id
        .as_deref()
        .ok_or("scope_mismatch")?;
    Ok((agent_id, run_id))
}

fn digest(value: &Value) -> String {
    format!("{:x}", Sha256::digest(to_canonical_json(value)))
}

fn reply(scope: Option<&ScopeStamp>, body: &[u8]) -> HandlerOutcome {
    let (agent_id, run_id) = match identity(scope) {
        Ok(identity) => identity,
        Err(code) => {
            return HandlerOutcome::Error {
                code: code.into(),
                message: "probe needs a core-owned agent run scope".into(),
            };
        }
    };
    let request: ToolCallRequest = match serde_json::from_slice(body) {
        Ok(request) => request,
        Err(e) => {
            return HandlerOutcome::Error {
                code: "invalid_request".into(),
                message: e.to_string(),
            };
        }
    };
    // Basal reads provider metadata on the same stamped run route before it
    // dispatches any program call. The daemon catalog only grants the tool name.
    let result = match request.name.as_str() {
        "role.describe" if request.arguments == json!({}) => json!({
            "majors":[{"version":"tool-provider/v1","ops":["role.describe","tool.catalog"],"stability":"alpha"}],
            "implementation_version":env!("CARGO_PKG_VERSION"),
        }),
        "tool.catalog" if request.arguments["preset"].is_null() => {
            let schema = schema();
            let tools = json!([{
                "name":TOOL,"description":DESCRIPTION,"capabilities":[],"semantics":1,
                "schema_digest":digest(&schema),"input_schema":schema,
            }]);
            let mut catalog = json!({"generation":"g1","catalog_digest":digest(&tools)});
            if request.arguments["digest_only"] != true {
                catalog["tools"] = tools;
            }
            catalog
        }
        TOOL if request.arguments["text"].is_string() => {
            json!({"text":request.arguments["text"],"agent_id":agent_id,"run_id":run_id})
        }
        _ => {
            return HandlerOutcome::Error {
                code: "invalid_request".into(),
                message: "expected a probe catalog query or probe_echo with string text".into(),
            };
        }
    };
    HandlerOutcome::Response(serde_json::to_vec(&result).unwrap())
}

#[derive(Default)]
struct Probe {
    scopes: Mutex<HashMap<(u16, u32), ScopeStamp>>,
}

#[async_trait]
impl ModuleHandler for Probe {
    async fn on_bind(&self, request: &RouteBindRequest) -> BindDecision {
        if let Some(scope) = &request.scope {
            self.scopes.lock().unwrap().insert(
                (request.handle.channel, request.handle.epoch),
                scope.clone(),
            );
        }
        BindDecision::accept()
    }

    async fn on_route_gone(&self, handle: &RouteHandle) {
        self.scopes
            .lock()
            .unwrap()
            .remove(&(handle.channel, handle.epoch));
    }

    async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let scopes = self.scopes.lock().unwrap();
        let handle = ctx.route_handle();
        let scope = scopes.get(&(handle.channel, handle.epoch));
        reply(scope, &body)
    }
}

fn main() -> std::process::ExitCode {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let runtime = tokio::runtime::Runtime::new().expect("probe runtime");
    match runtime.block_on(subc_client_rs::serve(manifest(), Probe::default())) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("ckdev-runscope-probe: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stamp() -> ScopeStamp {
        serde_json::from_value(json!({"owner":{"kind":"reserved","module_id":"prefrontal"},"ref":"run:rig","scope_epoch":3,"kind":"ephemeral","attributes":{"agent_id":"agent-rig","run_id":"run-rig"},"owner_authorized":true})).unwrap()
    }

    #[test]
    fn accepts_core_owned_run_identity() {
        assert_eq!(identity(Some(&stamp())), Ok(("agent-rig", "run-rig")));
    }

    #[test]
    fn run_scope_probe_serves_provider_catalog_before_echo() {
        let scope = stamp();
        let query = |body: &[u8]| {
            let HandlerOutcome::Response(bytes) = reply(Some(&scope), body) else {
                panic!("the run-scoped provider must answer discovery and echo");
            };
            serde_json::from_slice::<Value>(&bytes).unwrap()
        };
        let description = query(br#"{"name":"role.describe","arguments":{}}"#);
        assert_eq!(description["majors"][0]["version"], "tool-provider/v1");
        assert_eq!(
            description["majors"][0]["ops"],
            json!(["role.describe", "tool.catalog"])
        );
        let body = br#"{"name":"tool.catalog","arguments":{"params":{}}}"#;
        let catalog = query(body);
        assert_eq!(catalog["tools"][0]["name"], "probe_echo");
        assert_eq!(
            catalog["tools"][0]["input_schema"]["required"],
            json!(["text"])
        );
        assert!(
            matches!(reply(None, body), HandlerOutcome::Error { code, .. } if code == "run_scope_required")
        );
        let echoed = query(br#"{"name":"probe_echo","arguments":{"text":"hi"}}"#);
        assert_eq!(
            echoed,
            json!({"text":"hi","agent_id":"agent-rig","run_id":"run-rig"})
        );
    }

    #[test]
    fn requires_run_id() {
        let mut stamp = stamp();
        stamp.attributes.run_id = None;
        assert_eq!(identity(Some(&stamp)), Err("run_scope_required"));
        assert_eq!(identity(None), Err("run_scope_required"));
    }

    #[test]
    fn requires_agent_id() {
        let mut stamp = stamp();
        stamp.attributes.agent_id = None;
        assert_eq!(identity(Some(&stamp)), Err("scope_mismatch"));
    }

    #[test]
    fn requires_core_owner() {
        let mut stamp = stamp();
        stamp.owner = Principal::Reserved {
            module_id: "other".into(),
        };
        assert_eq!(identity(Some(&stamp)), Err("scope_mismatch"));
    }

    #[test]
    fn requires_authorized_owner() {
        let mut stamp = stamp();
        stamp.owner_authorized = false;
        assert_eq!(identity(Some(&stamp)), Err("scope_mismatch"));
    }

    #[test]
    fn refuses_delegation() {
        let mut stamp = stamp();
        stamp.attributes.delegates = true;
        assert_eq!(identity(Some(&stamp)), Err("scope_mismatch"));
    }

    #[test]
    fn refuses_flow_scope() {
        let mut stamp = stamp();
        stamp.attributes.flow_id = Some("flow-rig".into());
        assert_eq!(identity(Some(&stamp)), Err("scope_mismatch"));
    }
}
