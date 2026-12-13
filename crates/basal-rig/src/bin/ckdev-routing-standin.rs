//! The isolated rig's fixed answer to Prefrontal's head model availability check.

use std::process::ExitCode;

use async_trait::async_trait;
use serde_json::{Value, json};
use subc_client_rs::{HandlerOutcome, ModuleHandler, RequestCtx};
use subc_protocol::PROTOCOL_VERSION;
use subc_protocol::manifest::{
    CapabilityDeclarations, Concurrency, ManagementOperation, ManagementOperationKind,
    ModuleManifest, ProviderRole,
};

const MODULE: &str = "ckdev-routing-standin";
const HEAD_CHOICES: &str = "route.head_choices";
const CHOICES: &[u8] =
    br#"{"result":{"models":[{"provider":"openai","model":"gpt-6-luna","variants":[]}]}}"#;

fn manifest() -> ModuleManifest {
    ModuleManifest::builder(MODULE, env!("CARGO_PKG_VERSION"))
        .protocol_ver(PROTOCOL_VERSION)
        .capabilities(Some(CapabilityDeclarations {
            provides: vec!["routing/v1".into()],
            requires: vec![],
            must_never_reach: vec![],
        }))
        .provides(vec![ProviderRole::ManagementSurface {
            operations: vec![ManagementOperation {
                name: HEAD_CHOICES.into(),
                kind: ManagementOperationKind::Query,
                description: None,
            }],
            config_schema: json!({"type":"object"}),
            observability: vec![],
            identity_scope: vec![],
            concurrency: Concurrency::ModuleManaged,
        }])
        .build()
}

fn error(code: &str, message: &str) -> HandlerOutcome {
    HandlerOutcome::Error {
        code: code.into(),
        message: message.into(),
    }
}

fn reply(body: &[u8]) -> HandlerOutcome {
    let Ok(request) = serde_json::from_slice::<Value>(body) else {
        return error("invalid_request", "expected a JSON management request");
    };
    match request["method"].as_str() {
        Some(HEAD_CHOICES) if request["params"] == json!({"runner_module":"broca"}) => {
            // Prefrontal's hire reader needs only provider, model and variants.
            // No runner or routing state is involved; see the rig README.
            HandlerOutcome::Response(CHOICES.to_vec())
        }
        Some(HEAD_CHOICES) => error("invalid_request", "the rig only offers Broca head choices"),
        Some(_) => error("unknown_method", "the rig only serves route.head_choices"),
        None => error("invalid_request", "expected a management method"),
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
    let runtime = tokio::runtime::Runtime::new().expect("routing fixture runtime");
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

    #[test]
    fn advertises_only_the_head_choices_query_on_routing_v1() {
        let manifest = manifest();
        assert_eq!(manifest.module_id, "ckdev-routing-standin");
        assert_eq!(manifest.capabilities.unwrap().provides, ["routing/v1"]);
        let [ProviderRole::ManagementSurface { operations, .. }] = manifest.provides.as_slice()
        else {
            panic!("expected one management surface");
        };
        let [operation] = operations.as_slice() else {
            panic!("expected one management operation");
        };
        assert_eq!(operation.name, "route.head_choices");
        assert_eq!(operation.kind, ManagementOperationKind::Query);
    }

    #[test]
    fn broca_hire_gets_only_the_rig_head_model() {
        let HandlerOutcome::Response(body) =
            reply(br#"{"method":"route.head_choices","params":{"runner_module":"broca"}}"#)
        else {
            panic!("the pinned hire request should get a model offer");
        };
        let answer: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            answer,
            json!({"result":{"models":[{"provider":"openai","model":"gpt-6-luna","variants":[]}]}})
        );
    }

    #[test]
    fn refuses_requests_outside_the_broca_hire_fixture() {
        for (request, expected) in [
            (r#"{"method":"route.select","params":{}}"#, "unknown_method"),
            (
                r#"{"method":"route.head_choices","params":{"runner_module":"thalamus-harness"}}"#,
                "invalid_request",
            ),
            (r#"{"method":"route.head_choices"}"#, "invalid_request"),
            ("not JSON", "invalid_request"),
        ] {
            let HandlerOutcome::Error { code, .. } = reply(request.as_bytes()) else {
                panic!("expected refusal for {request}");
            };
            assert_eq!(code, expected, "{request}");
        }
    }
}
