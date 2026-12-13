//! Management calls over the rig's daemon.
//!
//! Management calls send `{method, params}` on a route the
//! daemon opens and stamps. The caller is whoever the daemon says opened the
//! route: this process is a plain local client, so its routes are `direct`;
//! calls relayed through the callosum stub arrive as `reserved:callosum`.
//!
//! Agent calls use the selector returned by core's `session.scope_identity`
//! query, as the OpenCode host does. The suite never constructs a scope stamp.

use std::path::Path;
use std::time::Duration;

use serde_json::{Value, json};
use subc_client_rs::consumer::{CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

/// A refusal: the provider's error code and message, or a transport failure
/// (code `transport`, or the daemon's route-open refusal code).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub code: String,
    pub message: String,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

pub type Reply = Result<Value, Refusal>;

/// The reply as JSON evidence: `{"ok": result}` or `{"refused": {code, message}}`.
pub fn evidence(reply: &Reply) -> Value {
    match reply {
        Ok(value) => json!({ "ok": value }),
        Err(r) => json!({ "refused": { "code": r.code, "message": r.message } }),
    }
}

pub struct Client {
    consumer: SubcConsumer,
    timeout: Duration,
}

/// Scoped calls can wait for an install dry run or a worker program.
const SCOPED_CALL_TIMEOUT: Duration = Duration::from_secs(150);

impl Client {
    pub async fn connect(connection_file: &Path, timeout: Duration) -> Result<Self, String> {
        let consumer = SubcConsumer::connect(
            connection_file,
            ConsumerOptions {
                call_timeout: timeout,
                ..Default::default()
            },
        )
        .await
        .map_err(|e| format!("cannot connect through {}: {e}", connection_file.display()))?;
        Ok(Self { consumer, timeout })
    }

    fn options(&self) -> CallOptions {
        CallOptions {
            timeout: self.timeout,
            route_retry_deadline: self.timeout,
            ..Default::default()
        }
    }

    fn scoped_options(&self) -> CallOptions {
        CallOptions {
            timeout: SCOPED_CALL_TIMEOUT,
            route_retry_deadline: self.timeout,
            ..Default::default()
        }
    }

    /// One management call on an unscoped route bound with `identity`.
    pub async fn call(
        &self,
        module: &str,
        identity: &BindIdentity,
        method: &str,
        params: Value,
    ) -> Reply {
        let reply = self
            .consumer
            .call(
                target(module),
                identity.clone(),
                body(method, params),
                self.options(),
            )
            .await;
        decode(reply)
    }

    /// Call a tool using the scope selector core returned for a host session.
    /// The daemon allows a plain local client (`Direct`) to open agent-scoped
    /// routes. It refuses that client on run-scoped routes, which only basal
    /// may carry; a closed run must be refused before that carrier check.
    pub async fn tool_scoped(
        &self,
        module: &str,
        identity: &BindIdentity,
        selector: Value,
        request: Value,
    ) -> Reply {
        self.request_scoped(
            RouteTarget::ToolProvider {
                module_id: module.into(),
            },
            identity,
            selector,
            serde_json::to_vec(&request).unwrap(),
            decode_tool,
        )
        .await
    }

    async fn request_scoped(
        &self,
        target: RouteTarget,
        identity: &BindIdentity,
        selector: Value,
        request: Vec<u8>,
        decode: fn(Result<Vec<u8>, CallError>) -> Reply,
    ) -> Reply {
        let selector = serde_json::from_value(selector).map_err(|e| Refusal {
            code: "invalid_selector".into(),
            message: e.to_string(),
        })?;
        let route = self
            .consumer
            .open_route_scoped(target, identity.clone(), selector, self.scoped_options())
            .await
            .map_err(refusal)?;
        let reply = self
            .consumer
            .request(&route, request, self.scoped_options())
            .await;
        let _ = self.consumer.close_handle(&route, Default::default()).await;
        decode(reply)
    }

    /// Exercise basal as a registered head. Installs send the fixture's inline
    /// bytes to management; other actions use the agent-facing tool.
    pub async fn flow(
        &self,
        head: &BindIdentity,
        session: &str,
        action: &str,
        mut arguments: Value,
    ) -> Reply {
        let selector = self.head_scope(head, session).await?;
        if action == "install" {
            return self
                .request_scoped(
                    target("basal"),
                    head,
                    selector,
                    body("flow.install", arguments),
                    decode,
                )
                .await;
        }
        arguments["action"] = json!(action);
        let result = self
            .tool_scoped(
                "basal",
                head,
                selector,
                json!({"name":"flow", "arguments":arguments}),
            )
            .await?;
        result
            .get("structuredContent")
            .filter(|value| value.is_object())
            .cloned()
            .ok_or_else(|| Refusal {
                code: "missing_flow_result".into(),
                message: result.to_string(),
            })
    }

    /// Resolve a current selector using the same bind as the registered head.
    pub async fn head_scope(&self, head: &BindIdentity, session: &str) -> Reply {
        self.call(
            basal_host::core_identity::CORE_MODULE,
            head,
            "session.scope_identity",
            json!({"harness":"opencode", "session":session}),
        )
        .await
    }

    /// A call relayed through the callosum stub: the stub's own route to its
    /// target carries the daemon-attested principal `reserved:callosum`.
    pub async fn operator(&self, op: &str, params: Value) -> Reply {
        self.call(STUB_MODULE, &stub_identity(), op, params).await
    }

    /// A basal op called as the operator, through the stub.
    pub async fn basal_as_operator(&self, method: &str, params: Value) -> Reply {
        self.operator("basal.call", json!({ "method": method, "params": params }))
            .await
    }

    /// Hire the project's Broca head through the rig's attested Callosum stub.
    /// The project's exact start folder must already have bound approval.
    /// The live suite needs a separate runner-scoped route before it can use
    /// this call: the hire reply supplies only the agent ID, not the scope.
    pub async fn hire_project_head(
        &self,
        request_key: &str,
        name: &str,
        project_id: &str,
        start_folder: &str,
    ) -> Result<String, Refusal> {
        let (method, params) =
            project_head_hire_request(request_key, name, project_id, start_folder);
        started_hire_id(self.operator(method, params).await?)
    }

    pub async fn close(&self) {
        self.consumer.close().await;
    }
}

/// The callosum stub's module id.
pub const STUB_MODULE: &str = "callosum";

/// Core's hire operation, forwarded by the stub without changing its envelope.
pub const AGENT_HIRE: &str = "agent.hire";

fn project_head_hire_request(
    request_key: &str,
    name: &str,
    project_id: &str,
    start_folder: &str,
) -> (&'static str, Value) {
    // Prefrontal's hire-app-v1 samples distinguish a project head from a
    // supervised hiree by omitting `placement.hire` for the head.
    (
        AGENT_HIRE,
        json!({
            "request_key": request_key,
            "name": name,
            "tag": "basal rig contract",
            "placement": {"project_id": project_id},
            "persona": "swe-head",
            "purpose": "Exercise the isolated basal contract.",
            "harness": "broca",
            "model": {"provider": "openai", "model": "gpt-6-luna"},
            "start_folder": start_folder,
        }),
    )
}

fn started_hire_id(result: Value) -> Result<String, Refusal> {
    if result["state"] == "started"
        && let Some(id) = result["agent_id"].as_str().filter(|id| !id.is_empty())
    {
        return Ok(id.to_owned());
    }
    // A failed hire can already have an agent ID; keep the checkpoint and
    // refusal in the evidence instead of treating that ID as a started head.
    Err(Refusal {
        code: result["code"]
            .as_str()
            .unwrap_or("invalid_hire_reply")
            .to_owned(),
        message: result.to_string(),
    })
}

/// The bind identity the suite uses for its own unscoped routes. It is the
/// opener's word about itself and grants nothing: basal and core decide the
/// caller from the daemon's stamp.
pub fn suite_identity() -> BindIdentity {
    BindIdentity::new("basal-rig", "basal-rig:contract")
}

fn stub_identity() -> BindIdentity {
    BindIdentity::new("basal-rig", "basal-rig:operator")
}

fn target(module: &str) -> RouteTarget {
    RouteTarget::ManagementSurface {
        module_id: module.to_owned(),
    }
}

fn body(method: &str, params: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({ "method": method, "params": params }))
        .expect("a JSON value always serialises")
}

fn refusal(error: CallError) -> Refusal {
    if let Some(body) = error.route_open_refusal() {
        return Refusal {
            code: body.code.clone(),
            message: body.message.clone(),
        };
    }
    Refusal {
        code: error.code().unwrap_or("transport").to_owned(),
        message: error.to_string(),
    }
}

// ToolProvider replies are the provider's JSON itself; only management replies
// use a result/error envelope. Tool refusals arrive as daemon Error frames.
fn decode_tool(reply: Result<Vec<u8>, CallError>) -> Reply {
    let bytes = reply.map_err(refusal)?;
    serde_json::from_slice(&bytes).map_err(|e| Refusal {
        code: "undecodable_reply".into(),
        message: format!("{e}: {}", String::from_utf8_lossy(&bytes)),
    })
}

fn decode(reply: Result<Vec<u8>, CallError>) -> Reply {
    let value = decode_tool(reply)?;
    if let Some(error) = value.get("error") {
        return Err(Refusal {
            code: error["code"].as_str().unwrap_or("unknown").to_owned(),
            message: error["message"].as_str().unwrap_or("").to_owned(),
        });
    }
    match value.get("result") {
        Some(result) => Ok(result.clone()),
        None => Err(Refusal {
            code: "no_result_envelope".into(),
            message: value.to_string(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_head_onboarding_sends_agent_hire() {
        let (method, params) =
            project_head_hire_request("hire-rig-head", "RigHead", "pj-rig", "/rig/projects/pj-rig");
        assert_eq!(
            serde_json::from_slice::<Value>(&body(method, params)).unwrap(),
            json!({
                "method": "agent.hire",
                "params": {
                    "request_key": "hire-rig-head",
                    "name": "RigHead",
                    "tag": "basal rig contract",
                    "placement": {"project_id": "pj-rig"},
                    "persona": "swe-head",
                    "purpose": "Exercise the isolated basal contract.",
                    "harness": "broca",
                    "model": {"provider": "openai", "model": "gpt-6-luna"},
                    "start_folder": "/rig/projects/pj-rig",
                }
            })
        );
    }

    #[test]
    fn hire_reply_requires_a_started_head_not_just_an_assigned_id() {
        let hired = decode(Ok(
            br#"{"result":{"agent_id":"agent_00000002","state":"started"}}"#.to_vec(),
        ))
        .and_then(started_hire_id);
        assert_eq!(hired.unwrap(), "agent_00000002");

        let note_failed = json!({
            "agent_id": "agent_00000004", "code": "note_failed", "state": "failed", "step": "e"
        });
        let refused = started_hire_id(note_failed.clone()).unwrap_err();
        assert_eq!(refused.code, "note_failed");
        assert_eq!(
            serde_json::from_str::<Value>(&refused.message).unwrap(),
            note_failed
        );

        let unapproved = json!({"code":"folder_not_approved", "state":"refused"});
        assert_eq!(
            started_hire_id(unapproved).unwrap_err().code,
            "folder_not_approved"
        );
        assert_eq!(
            started_hire_id(json!({"state":"started", "agent_id":""}))
                .unwrap_err()
                .code,
            "invalid_hire_reply"
        );
    }

    #[test]
    fn tool_replies_are_bare_json_not_management_envelopes() {
        let result = json!({"status":"completed","value":{"answer":42},"error":"ordinary data"});
        assert_eq!(
            decode_tool(Ok(serde_json::to_vec(&result).unwrap())),
            Ok(result)
        );
    }

    #[test]
    fn tool_refusals_preserve_the_cpu_budget_code() {
        let error =
            subc_protocol::ErrorBody::new("budget_exhausted:js_cpu", "run budget exhausted");
        let refusal = decode_tool(Err(CallError::Module(error))).unwrap_err();
        assert_eq!(refusal.code, "budget_exhausted:js_cpu");
    }
}
