//! Supervised Broca stand-in for the isolated contract rig. It accepts a
//! plan-bearing first note but never opens a model provider connection.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use basal_host::core_identity::CORE_MODULE;
use basal_rig::carrier::{HeadCall, MODULE, PROBE, RELAY, RelayRequest, read_token};
use basal_rig::client::suite_identity;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subc_client_rs::consumer::{CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_client_rs::{
    BindDecision, HandlerOutcome, ModuleHandler, RequestCtx, RouteBindRequest, RouteHandle,
};
use subc_protocol::manifest::{
    CapabilityDeclarations, Concurrency, ManagementOperation, ManagementOperationKind,
    ModuleManifest, ProviderRole, TrustTier,
};
use subc_protocol::scope::{ScopeKind, ScopeSelector};
use subc_protocol::{BindIdentity, PROTOCOL_VERSION, Principal, RouteTarget};
use subtle::ConstantTimeEq;
use tokio::sync::OnceCell;

// Published Broca discovery response; see the rig README for provenance.
const DESCRIBE: &str = include_str!("ckdev-broca-carrier/role-describe-serves.json");
const ROUTE_WAIT: Duration = Duration::from_secs(10);
const CALL_WAIT: Duration = Duration::from_secs(120);

fn manifest() -> ModuleManifest {
    let routing = serde_json::from_value(json!({"runner": {
        "follows_account_choice":true,
        "harness_limits":{"broca":{"capabilities":["one_off","fork_answer","submit_tool","final_text","plans","output_cap"]}},
        "harnesses":["broca"]
    }})).expect("runner declaration");
    let operations = [
        "role.describe",
        "session.send",
        "session.send_status",
        "send.status",
        "session.baseline",
        "run.status",
        RELAY,
    ];
    ModuleManifest::builder(MODULE, env!("CARGO_PKG_VERSION"))
        .protocol_ver(PROTOCOL_VERSION)
        .trust_tier(Some(TrustTier::FirstParty))
        .role_declarations(BTreeMap::from([("routing/v1".into(), routing)]))
        .capabilities(Some(CapabilityDeclarations {
            provides: vec!["scope-workdir/v1".into(), "bind-no-project/v1".into()],
            requires: vec![],
            must_never_reach: vec![],
        }))
        .provides(vec![ProviderRole::ManagementSurface {
            operations: operations
                .into_iter()
                .map(|name| ManagementOperation {
                    name: name.into(),
                    kind: if matches!(name, "session.send" | RELAY) {
                        ManagementOperationKind::Mutate
                    } else {
                        ManagementOperationKind::Query
                    },
                    description: None,
                })
                .collect(),
            config_schema: json!({"type":"object"}),
            observability: vec![],
            identity_scope: vec![],
            concurrency: Concurrency::ModuleManaged,
        }])
        .build()
}

#[derive(Clone)]
struct HeadRoute {
    agent_id: String,
    session: String,
    selector: ScopeSelector,
    folder: Option<String>,
}

fn core_principal(principal: Option<&Principal>) -> bool {
    matches!(principal, Some(Principal::Reserved { module_id }) if module_id == CORE_MODULE)
}

impl HeadRoute {
    fn from_bind(request: &RouteBindRequest) -> Option<Self> {
        let scope = request.scope.as_ref()?;
        if !core_principal(request.principal.as_ref())
            || !core_principal(Some(&scope.owner))
            || !scope.owner_authorized
            || scope.kind != ScopeKind::Head
            || scope.attributes.flow_id.is_some()
            || scope.attributes.run_id.is_some()
            || request.identity.session.is_empty()
        {
            return None;
        }
        Some(Self {
            agent_id: scope.attributes.agent_id.clone()?,
            session: request.identity.session.clone(),
            selector: ScopeSelector::new(
                scope.owner.clone(),
                &scope.scope_ref,
                Some(scope.scope_epoch),
            ),
            folder: scope.workdir.clone(),
        })
    }
}

#[derive(Clone)]
enum Caller {
    Core(HeadRoute),
    Driver,
}

struct Head {
    route: HeadRoute,
    first_note: String,
    baseline: Value,
    receipts: HashMap<String, Value>,
}

type RouteKey = (u16, u32);

struct Carrier {
    runtime: PathBuf,
    connection_file: PathBuf,
    consumer: OnceCell<SubcConsumer>,
    routes: Mutex<HashMap<RouteKey, Caller>>,
    heads: Mutex<HashMap<String, Head>>,
}

fn error(code: &str, message: impl Into<String>) -> HandlerOutcome {
    HandlerOutcome::Error {
        code: code.into(),
        message: message.into(),
    }
}

fn result(value: Value) -> HandlerOutcome {
    HandlerOutcome::Response(bytes(&json!({"result":value})))
}

fn bytes(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).expect("JSON value serializes")
}

fn key(handle: &RouteHandle) -> RouteKey {
    (handle.channel, handle.epoch)
}

fn driver_bind(request: &RouteBindRequest) -> bool {
    request.principal == Some(Principal::Direct)
        && request.scope.is_none()
        && request.identity == suite_identity()
}

fn token_matches(expected: &str, presented: &str) -> bool {
    bool::from(expected.as_bytes().ct_eq(presented.as_bytes()))
}

fn baseline(plan: &Value) -> Option<Value> {
    let digest = plan["composition_digest"].as_str()?;
    let providers = plan["composition"]["providers"].as_array()?;
    let mut items = BTreeMap::new();
    let mut names = Vec::new();
    for entry in providers {
        let provider = entry["provider"].as_str()?;
        let item_digest = format!("{:x}", Sha256::digest(bytes(&json!([provider, plan]))));
        items.insert(provider, item_digest);
        names.extend(
            entry["tools"]
                .as_array()?
                .iter()
                .filter_map(|tool| tool["name"].as_str()),
        );
    }
    names.sort_unstable();
    Some(json!({
        "items":items.into_iter().map(|(provider, item_digest)|json!({"provider":provider,"item_digest":item_digest})).collect::<Vec<_>>(),
        "composition_digest":digest,"tool_names":names,
        "accepted_generation":0,"applied_generation":0
    }))
}

fn land_note(
    heads: &mut HashMap<String, Head>,
    route: &HeadRoute,
    params: &Value,
) -> HandlerOutcome {
    let Some(send_id) = params["send_id"].as_str().filter(|id| !id.is_empty()) else {
        return error("invalid_request", "runner send has no send_id");
    };
    let first = !heads.contains_key(&route.agent_id);
    if first {
        // Prefrontal puts model selection in the plan, not the send envelope.
        // The carrier only needs the plan's catalog to record the first send.
        let Some(baseline) = baseline(&params["plan"]) else {
            return error("invalid_request", "the first head send must have a plan");
        };
        heads.insert(
            route.agent_id.clone(),
            Head {
                route: route.clone(),
                first_note: send_id.into(),
                baseline,
                receipts: HashMap::new(),
            },
        );
    }
    let head = heads
        .get_mut(&route.agent_id)
        .expect("first note initialized the head");
    if head.route.session != route.session || head.route.selector != route.selector {
        return error("scope_changed", "the rig head's session or scope changed");
    }
    if let Some(reply) = head.receipts.get(send_id) {
        return result(reply.clone());
    }
    // This is a terminal runner receipt, not a model turn. Replays return the
    // same receipt, so the suite can count distinct accepted sends.
    let run_hash = Sha256::digest(bytes(&json!([route.session, send_id])));
    let mut reply =
        json!({"state":"finished","run_id":format!("run-rig-{run_hash:x}"),"reason":"completed"});
    if first {
        reply["baseline"] = head.baseline.clone();
    }
    head.receipts.insert(send_id.into(), reply.clone());
    result(reply)
}

fn handle_runner(
    heads: &mut HashMap<String, Head>,
    route: &HeadRoute,
    method: &str,
    params: &Value,
) -> HandlerOutcome {
    if method == "session.send" {
        return land_note(heads, route, params);
    }
    let head = heads
        .get(&route.agent_id)
        .filter(|head| head.route.selector == route.selector);
    match method {
        "session.baseline" => match head {
            Some(head) => result(json!({"state":"ready","baseline":head.baseline})),
            None => result(json!({"state":"not_yet"})),
        },
        "session.send_status" | "send.status" => result(
            head.and_then(|head| head.receipts.get(params["send_id"].as_str()?))
                .cloned()
                .unwrap_or_else(|| json!({"state":"unknown"})),
        ),
        "run.status" => match head.and_then(|head| {
            head.receipts
                .values()
                .find(|r| r["run_id"] == params["run_id"])
        }) {
            Some(receipt) => result(json!({"state":"completed","run_id":receipt["run_id"]})),
            None => error("run_not_found", "no such fixture receipt"),
        },
        _ => error(
            "unknown_method",
            "operation is not implemented by the rig carrier",
        ),
    }
}

fn management_allowed(module: &str, method: &str) -> bool {
    matches!(
        (module, method),
        ("basal", "flow.install")
            | (
                CORE_MODULE,
                "board.post"
                    | "board.register_primary"
                    | "persona.check"
                    | "persona.flush"
                    | "persona.flows.override"
                    | "persona.flows.revoke_version"
            )
    )
}

fn tool_allowed(module: &str, request: &Value) -> bool {
    matches!(
        (module, request["name"].as_str()),
        ("basal", Some("flow" | "codemode")) | (PROBE, Some("probe_echo"))
    )
}

fn forwarded(reply: Result<Vec<u8>, CallError>) -> HandlerOutcome {
    match reply {
        Ok(body) => HandlerOutcome::Response(body),
        Err(call) => {
            let body = match &call {
                CallError::Module(body) => Some(body),
                _ => call.route_open_refusal(),
            };
            match body {
                Some(body) => match &body.detail {
                    Some(detail) => HandlerOutcome::ErrorWithDetail {
                        code: body.code.clone(),
                        message: body.message.clone(),
                        detail: detail.clone(),
                    },
                    None => error(&body.code, &body.message),
                },
                None => error(call.code().unwrap_or("rig_transport"), call.to_string()),
            }
        }
    }
}

impl Carrier {
    async fn relay(&self, mut request: RelayRequest) -> HandlerOutcome {
        let authenticated =
            read_token(&self.runtime).is_ok_and(|token| token_matches(&token, &request.token));
        request.token.clear();
        if !authenticated {
            return error(
                "rig_driver_required",
                "the runner relay requires the rig driver fixture token",
            );
        }
        let route = {
            let heads = self.heads.lock().unwrap();
            let Some(head) = heads.get(&request.agent_id) else {
                return error(
                    "rig_head_not_ready",
                    "no plan-bearing note has arrived for this head",
                );
            };
            match &request.call {
                HeadCall::Observe => {
                    return result(json!({
                        "session":head.route.session, "start_folder":head.route.folder,
                        "first_note":head.first_note, "accepted_notes":head.receipts.len(),
                    }));
                }
                HeadCall::CheckAuthor { author } => {
                    return result(json!(
                        *author
                            == json!({
                                "scope":head.route.selector.scope_ref,
                                "agent_id":request.agent_id,
                            })
                    ));
                }
                _ => head.route.clone(),
            }
        };

        let (target, body, selector, retry_open) = match request.call {
            HeadCall::Management {
                module,
                method,
                params,
            } if management_allowed(&module, &method) => (
                RouteTarget::ManagementSurface { module_id: module },
                json!({"method":method,"params":params}),
                route.selector,
                true,
            ),
            HeadCall::Tool { module, request } if tool_allowed(&module, &request) => (
                RouteTarget::ToolProvider { module_id: module },
                request,
                route.selector,
                true,
            ),
            HeadCall::ClosedRunProbe { selector, request }
                if selector.owner == route.selector.owner
                    && selector.scope_ref != route.selector.scope_ref
                    && selector.scope_epoch.is_some()
                    && tool_allowed(PROBE, &request) =>
            {
                (
                    RouteTarget::ToolProvider {
                        module_id: PROBE.into(),
                    },
                    request,
                    selector,
                    false,
                )
            }
            _ => {
                return error(
                    "rig_call_not_allowed",
                    "this call is outside the rig's scoped cases",
                );
            }
        };
        self.forward(target, &route.session, selector, body, retry_open)
            .await
    }

    async fn forward(
        &self,
        target: RouteTarget,
        session: &str,
        selector: ScopeSelector,
        body: Value,
        retry_open: bool,
    ) -> HandlerOutcome {
        let consumer = match self
            .consumer
            .get_or_try_init(|| {
                SubcConsumer::connect(
                    &self.connection_file,
                    ConsumerOptions {
                        call_timeout: CALL_WAIT,
                        ..Default::default()
                    },
                )
            })
            .await
        {
            Ok(consumer) => consumer,
            Err(error_body) => return error("rig_transport", error_body.to_string()),
        };
        let deadline = Instant::now() + ROUTE_WAIT;
        let route = loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let open = consumer
                .open_route_scoped(
                    target.clone(),
                    BindIdentity::new(MODULE, session),
                    selector.clone(),
                    CallOptions {
                        timeout: remaining,
                        route_retry_deadline: remaining,
                        ..Default::default()
                    }
                    .with_consumer_capability("tool-result/v1")
                    .expect("valid tool-result capability"),
                )
                .await;
            match open {
                Ok(route) => break route,
                Err(e)
                    if retry_open
                        && Instant::now() < deadline
                        && e.route_open_refusal().is_some_and(|body| {
                            matches!(body.code.as_str(), "scope_not_synced" | "scope_not_live")
                        }) =>
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(e) => return forwarded(Err(e)),
            }
        };
        let reply = consumer
            .request(
                &route,
                bytes(&body),
                CallOptions {
                    timeout: CALL_WAIT,
                    ..Default::default()
                },
            )
            .await;
        let _ = consumer.close_handle(&route, Default::default()).await;
        forwarded(reply)
    }
}

#[async_trait]
impl ModuleHandler for Carrier {
    async fn on_bind(&self, request: &RouteBindRequest) -> BindDecision {
        let caller = if driver_bind(request) {
            Some(Caller::Driver)
        } else {
            HeadRoute::from_bind(request).map(Caller::Core)
        };
        if let Some(caller) = caller {
            self.routes
                .lock()
                .unwrap()
                .insert(key(&request.handle), caller);
        }
        // Discovery does not require the fixture token or a head scope.
        BindDecision::accept()
    }

    async fn on_route_gone(&self, handle: &RouteHandle) {
        self.routes.lock().unwrap().remove(&key(handle));
    }

    async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let Ok(request) = serde_json::from_slice::<Value>(&body) else {
            return error(
                "invalid_request",
                "expected the management request envelope",
            );
        };
        let method = request["method"].as_str().unwrap_or_default();
        if method == "role.describe" {
            return result(serde_json::from_str(DESCRIBE).expect("recorded runner response"));
        }
        let caller = self
            .routes
            .lock()
            .unwrap()
            .get(&key(&ctx.route_handle()))
            .cloned();
        match (caller, method) {
            (Some(Caller::Driver), RELAY) => {
                match serde_json::from_value(request["params"].clone()) {
                    Ok(params) => self.relay(params).await,
                    Err(_) => error("invalid_request", "invalid rig driver request"),
                }
            }
            (Some(Caller::Core(route)), method) if method != RELAY => handle_runner(
                &mut self.heads.lock().unwrap(),
                &route,
                method,
                &request["params"],
            ),
            _ => error(
                "rig_caller_not_admitted",
                "the request needs the rig driver or a prefrontal head bind",
            ),
        }
    }
}

fn main() -> std::process::ExitCode {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let Some(connection_file) = std::env::var_os("SUBC_CONNECTION_FILE").map(PathBuf::from) else {
        eprintln!("ckdev-broca-carrier: missing isolated rig connection file");
        return std::process::ExitCode::FAILURE;
    };
    let Some(runtime) = connection_file.parent() else {
        eprintln!("ckdev-broca-carrier: missing isolated rig runtime path");
        return std::process::ExitCode::FAILURE;
    };
    let runner = Carrier {
        runtime: runtime.into(),
        connection_file,
        consumer: OnceCell::new(),
        routes: Mutex::default(),
        heads: Mutex::default(),
    };
    let runtime = tokio::runtime::Runtime::new().expect("runner fixture runtime");
    match runtime.block_on(subc_client_rs::serve(manifest(), runner)) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("ckdev-broca-carrier: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use subc_protocol::scope::{ScopeAttributes, ScopeStamp};

    fn core() -> Principal {
        Principal::Reserved {
            module_id: "prefrontal".into(),
        }
    }

    fn bind(identity: BindIdentity) -> RouteBindRequest {
        RouteBindRequest::new(
            RouteHandle::detached(2, 1),
            RouteTarget::ManagementSurface {
                module_id: MODULE.into(),
            },
            identity,
        )
    }

    fn head_stamp() -> ScopeStamp {
        ScopeStamp::new(core(), "opaque-head", 7, ScopeKind::Head)
            .with_owner_authorized(true)
            .with_workdir(Some("/rig/project".into()))
            .with_attributes(ScopeAttributes::new().with_agent_id(Some("agent-test".into())))
    }

    #[test]
    fn only_a_prefrontal_head_stamp_selects_the_runner_route() {
        let input = bind(BindIdentity::new("broca", "native-session")).with_scope(head_stamp());
        assert!(HeadRoute::from_bind(&input.clone().with_principal(Principal::Direct)).is_none());
        assert!(
            HeadRoute::from_bind(
                &input
                    .clone()
                    .with_principal(core())
                    .with_scope(head_stamp().with_owner_authorized(false))
            )
            .is_none()
        );
        let head = HeadRoute::from_bind(&input.with_principal(core())).unwrap();
        assert_eq!(head.agent_id, "agent-test");
        assert_eq!(head.session, "native-session");
        assert_eq!(
            serde_json::to_value(head.selector).unwrap(),
            json!({
                "owner":{"kind":"reserved","module_id":"prefrontal"},"ref":"opaque-head","scope_epoch":7,
            })
        );
    }

    #[test]
    fn driver_requires_the_direct_bind_and_exact_token() {
        let input = bind(suite_identity());
        assert!(!driver_bind(&input.clone().with_principal(core())));
        assert!(!driver_bind(
            &input
                .clone()
                .with_principal(Principal::Direct)
                .with_scope(head_stamp())
        ));
        assert!(!driver_bind(
            &bind(BindIdentity::new("basal-rig", "other")).with_principal(Principal::Direct)
        ));
        assert!(driver_bind(&input.with_principal(Principal::Direct)));
        let token = "0".repeat(64);
        assert!(token_matches(&token, &token));
        assert!(!token_matches(&token, &"0".repeat(63)));
        assert!(!token_matches(&token, &format!("{}1", "0".repeat(63))));
    }

    #[test]
    fn first_note_requires_a_plan_and_replays_its_receipt_without_another_send() {
        let route = HeadRoute::from_bind(
            &bind(BindIdentity::new("broca", "native-session"))
                .with_principal(core())
                .with_scope(head_stamp()),
        )
        .unwrap();
        let mut heads = HashMap::new();
        let mut send = json!({"send_id":"first","prompt":"Welcome", "model":{"provider":"openai","model":"gpt-6-luna"}});
        assert!(matches!(
            land_note(&mut heads, &route, &send),
            HandlerOutcome::Error { .. }
        ));
        assert!(heads.is_empty());
        send["plan"] = json!({"composition_digest":"test", "composition":{"providers":[{"provider":"basal","tools":[{"name":"codemode"}]}]}});
        let first = land_note(&mut heads, &route, &send);
        assert_eq!(first, land_note(&mut heads, &route, &send));
        assert_eq!(heads["agent-test"].receipts.len(), 1);
        let HandlerOutcome::Response(body) = first else {
            panic!("expected a finished receipt");
        };
        let reply: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(reply["result"]["state"], "finished");
        assert_eq!(reply["result"]["baseline"]["composition_digest"], "test");
        assert_eq!(
            reply["result"]["baseline"]["tool_names"],
            json!(["codemode"])
        );
    }

    #[test]
    fn first_hire_note_carries_model_selection_only_in_the_plan() {
        // The creating send has the head's model in plan.model, as in Broca's
        // first-owner wire sample. The session arrives on the bind, not here.
        let request = json!({
            "method": "session.send",
            "params": {
                "send_id": "hire-note:hire-rig-head",
                "prompt": "Your operator hired you as an Alfonso.",
                "session_class": "head",
                "on_restart": "resume",
                "plan": {
                    "model": {"provider": "openai", "model": "gpt-6-luna", "service_tier": "standard"},
                    "composition_digest": "test-composition",
                    "composition": {"providers": [
                        {"provider": "ckdev-repo-standin", "tools": [{"name": "read", "capabilities": ["code.read/v1"]}]}
                    ], "step_transform_items": []},
                    "tool_items": [{"provider": "ckdev-repo-standin", "preset": "head", "params": {}}],
                    "system_text_items": [{"provider": "prefrontal", "preset": "head", "params": {}}],
                    "step_transform_items": [],
                },
            },
        });
        let route = HeadRoute::from_bind(
            &bind(BindIdentity::new("broca", "alfonso:head:agent-test"))
                .with_principal(core())
                .with_scope(head_stamp()),
        )
        .unwrap();
        let mut heads = HashMap::new();
        let receipt = handle_runner(
            &mut heads,
            &route,
            request["method"].as_str().unwrap(),
            &request["params"],
        );
        let HandlerOutcome::Response(body) = &receipt else {
            panic!("expected a completed hire-note receipt, got {receipt:?}");
        };
        let value: Value = serde_json::from_slice(body).unwrap();
        assert_eq!(value["result"]["state"], "finished");
        assert_eq!(value["result"]["reason"], "completed");
        assert!(
            value["result"]["run_id"]
                .as_str()
                .is_some_and(|id| !id.is_empty())
        );
        assert_eq!(
            value["result"]["baseline"]["composition_digest"],
            "test-composition"
        );
        assert_eq!(value["result"]["baseline"]["tool_names"], json!(["read"]));
        let head = &heads["agent-test"];
        assert_eq!(head.route.session, "alfonso:head:agent-test");
        assert_eq!(head.route.selector, route.selector);

        let other_session = HeadRoute {
            session: "another-session".into(),
            ..route.clone()
        };
        assert!(matches!(
            land_note(&mut heads, &other_session, &request["params"]),
            HandlerOutcome::Error { code, .. } if code == "scope_changed"
        ));
        assert!(matches!(
            land_note(&mut heads, &route, &json!({"prompt": "No send ID"})),
            HandlerOutcome::Error { code, .. } if code == "invalid_request"
        ));
    }

    #[test]
    fn relay_is_not_a_general_broca_carrier_proxy() {
        assert!(management_allowed("basal", "flow.install"));
        assert!(management_allowed("prefrontal", "board.post"));
        assert!(management_allowed("prefrontal", "persona.flush"));
        assert!(!management_allowed("prefrontal", "board.retire"));
        assert!(!management_allowed("prefrontal", "agent.create"));
        assert!(!management_allowed("prefrontal", "agent.hire"));
        assert!(!management_allowed("claustrum", "secret.read"));
        assert!(tool_allowed(PROBE, &json!({"name":"probe_echo"})));
        assert!(tool_allowed("basal", &json!({"name":"codemode"})));
        assert!(!tool_allowed("basal", &json!({"name":"probe_echo"})));
    }
}
