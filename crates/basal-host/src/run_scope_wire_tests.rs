//! Codemode routes over a real `SubcTransport` against a fake daemon whose
//! providers apply the admission rules of the real ones, so a route basal
//! opens the wrong way is refused here as it is live.
//!
//! The fake daemon stamps each bind the way subc does: with the record of
//! the scope the route was opened under (none for an unscoped open), the
//! opener's principal, and the call mode derived from that stamp
//! (`derive_call_mode`: a scope with `run_id` is codemode, anything else
//! without `flow_id` is classic). Basal can't name a call mode itself; it
//! gets codemode only by opening under the run's scope.
//!
//! - `cerebellum` admits basal only when the bind has an ephemeral scope with
//!   `run_id` and no `flow_id`, owned by an authorized `prefrontal`,
//!   principal `reserved:basal` and call mode codemode (else
//!   `principal_denied`), and when the run's parent is linked and its agent
//!   has a live head route (else `run_parent_unavailable`). Role ops
//!   (`role.describe`, `tool.catalog`, `late_results`, `late_results.ack`,
//!   `tool.withdraw`) must carry no envelope `call_key`, `tool.catalog` takes
//!   only the members the role defines (no `preset`: cerebellum serves no
//!   catalog presets), and a tool call needs a `call_key`; each violation is
//!   refused `invalid_request`. An envelope `preset` is refused too, as
//!   `invalid_request` with `details.reason_code` set to `unknown_field` on a
//!   role op or `unsupported_value` on a tool call.
//! - `aft` refuses a bind whose harness is not a host harness name, and
//!   refuses a tool call whose envelope `preset` names something other than a
//!   preset its preset-less `tool.catalog` answer lists (by default none). It
//!   reads no envelope preset on role ops, and a `tool.catalog` without a
//!   `preset` argument gets its `head` catalog.
//! - `entorhinal` defines no catalog presets, so its `tool.catalog` refuses a
//!   `preset` argument, and any other member the role does not define, as
//!   `invalid_request`.
//! - `broca` is used to check role refusal envelopes.

use super::*;
use std::collections::{BTreeMap, BTreeSet};
use subc_protocol::call_mode::{CallMode, derive_call_mode};
use subc_protocol::scope::{ParentState, ScopeKind, ScopeSelector, ScopeStamp};
use subc_protocol::{Flags, Frame, FrameType, Principal, Priority};

const RUN: &str = "run-1";
const AGENT: &str = "agent-1";

fn core() -> Principal {
    Principal::Reserved {
        module_id: "prefrontal".into(),
    }
}

/// The run scope core opened, and the selector basal opens routes under.
fn run_selector() -> ScopeSelector {
    ScopeSelector::new(core(), RUN, Some(19))
}

/// The head scope the run was opened from.
fn head_selector() -> ScopeSelector {
    ScopeSelector::new(core(), "agent-scope", Some(7))
}

fn run_stamp(parent_state: &str) -> ScopeStamp {
    serde_json::from_value(json!({
        "owner":{"kind":"reserved","module_id":"prefrontal"},"ref":RUN,"scope_epoch":19,
        "kind":"ephemeral","parent":{"owner":{"kind":"reserved","module_id":"prefrontal"},
        "ref":"agent-scope","scope_epoch":7},"parent_state":parent_state,
        "attributes":{"agent_id":AGENT,"run_id":RUN},"owner_authorized":true
    }))
    .unwrap()
}

fn head_stamp() -> ScopeStamp {
    serde_json::from_value(json!({
        "owner":{"kind":"reserved","module_id":"prefrontal"},"ref":"agent-scope","scope_epoch":7,
        "kind":"head","attributes":{"agent_id":AGENT,"delegates":true},"owner_authorized":true
    }))
    .unwrap()
}

/// One request a provider received: the provider, the request name, the
/// bind's call mode, whether the envelope carried a `call_key`, the envelope
/// `preset`, and the `preset` member of the request's arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Received {
    module: String,
    name: String,
    call_mode: CallMode,
    call_key: bool,
    preset: Option<String>,
    catalog_preset: Option<String>,
}

#[derive(Default)]
struct Daemon {
    /// Live scope records by (ref, epoch), all owned by prefrontal.
    scopes: BTreeMap<(String, u64), ScopeStamp>,
    /// Agents with a live head route.
    head_routes: BTreeSet<String>,
    /// Bound routes by channel: provider and the bind's call mode.
    routes: BTreeMap<u16, (String, CallMode)>,
    /// The presets each fake provider lists in its preset-less `tool.catalog`
    /// answer, as AFT lists `head`, `worker` and `reader`. A provider absent
    /// here lists none and serves only its default variant.
    served_presets: BTreeMap<String, Vec<String>>,
    /// The error body a provider answers one request with, by the request's
    /// tool name or management `method`, before any of its own checks.
    tool_refusals: BTreeMap<String, Value>,
    /// The error body the daemon refuses a route.open with, by provider.
    bind_refusals: BTreeMap<String, Value>,
    /// The `tools` a provider's `tool.catalog` answer lists instead of its
    /// default one tool, by provider.
    catalog_tools: BTreeMap<String, Value>,
    received: Vec<Received>,
}

fn error_body(code: &str, message: &str) -> Value {
    json!({"code":code,"message":message})
}

fn host_harness(harness: &str) -> bool {
    matches!(harness, "opencode" | "pi" | "runner")
        || harness.starts_with("mcp:")
        || harness.starts_with("fed:")
}

impl Daemon {
    /// Admits or refuses one `route.open`, as subc and the target provider
    /// together would. `Ok` carries the call mode the bind was stamped with.
    fn bind(&self, open: &Value) -> Result<(String, CallMode), Value> {
        let module = open["target"]["module_id"].as_str().unwrap().to_owned();
        let stamp = match open.get("scope") {
            None | Some(Value::Null) => None,
            Some(selector) => {
                let selector: ScopeSelector = serde_json::from_value(selector.clone()).unwrap();
                let key = (
                    selector.scope_ref.clone(),
                    selector.scope_epoch.unwrap_or(0),
                );
                match self.scopes.get(&key).filter(|_| selector.owner == core()) {
                    Some(stamp) => Some(stamp.clone()),
                    None => return Err(error_body("scope_not_live", "no such scope")),
                }
            }
        };
        // The opener's principal: basal, unless the open names another
        // consumer identity.
        let principal = open["consumer_identity"]["module_id"]
            .as_str()
            .unwrap_or("basal")
            .to_owned();
        let call_mode = derive_call_mode(stamp.as_ref());
        if let Some(refusal) = self.bind_refusals.get(&module) {
            return Err(refusal.clone());
        }
        match module.as_str() {
            "cerebellum" => {
                let admitted = stamp.as_ref().is_some_and(|stamp| {
                    stamp.kind == ScopeKind::Ephemeral
                        && stamp.attributes.run_id.is_some()
                        && stamp.attributes.flow_id.is_none()
                        && stamp.owner == core()
                        && stamp.owner_authorized
                }) && principal == "basal"
                    && call_mode == CallMode::Codemode;
                if !admitted {
                    return Err(error_body(
                        "principal_denied",
                        "basal may call only on a codemode run scope",
                    ));
                }
                let stamp = stamp.unwrap();
                let parent_live = stamp.parent_state == Some(ParentState::Linked)
                    && stamp
                        .attributes
                        .agent_id
                        .as_ref()
                        .is_some_and(|agent| self.head_routes.contains(agent));
                if !parent_live {
                    return Err(error_body(
                        "run_parent_unavailable",
                        "the run's parent session is not live",
                    ));
                }
            }
            "aft" if !host_harness(open["identity"]["harness"].as_str().unwrap_or("")) => {
                return Err(error_body(
                    "config_divergence",
                    "configure payload invalid field 'harness'",
                ));
            }
            _ => {}
        }
        Ok((module, call_mode))
    }

    /// Answers one request on a bound route, or refuses it with an error body.
    fn answer(&mut self, channel: u16, body: &Value) -> Result<Value, Value> {
        let (module, call_mode) = self.routes[&channel].clone();
        let module = module.clone();
        let method = body["method"].as_str().unwrap_or_default();
        let name = body["name"].as_str().unwrap_or_default();
        // A queued refusal answers before the provider does, whichever surface
        // the request arrived on.
        if let Some(refusal) = self
            .tool_refusals
            .get(name)
            .or_else(|| self.tool_refusals.get(method))
        {
            if module != "broca" {
                self.received.push(Received {
                    module,
                    name: name.into(),
                    call_mode,
                    call_key: body.get("call_key").is_some(),
                    preset: None,
                    catalog_preset: None,
                });
            }
            return Err(refusal.clone());
        }
        let name = body["name"].as_str().unwrap().to_owned();
        let call_key = body.get("call_key").is_some();
        let preset = body
            .get("preset")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let catalog_preset = body["arguments"]
            .get("preset")
            .and_then(Value::as_str)
            .map(str::to_owned);
        self.received.push(Received {
            module: module.clone(),
            name: name.clone(),
            call_mode,
            call_key,
            preset: preset.clone(),
            catalog_preset: catalog_preset.clone(),
        });
        let role_op = matches!(
            name.as_str(),
            "role.describe"
                | "tool.catalog"
                | "late_results"
                | "late_results.ack"
                | "tool.withdraw"
        );
        // Each fake provider serves only the presets its preset-less catalog
        // answer lists, for both catalog reads and tool calls.
        let requested_preset = if name == "tool.catalog" {
            catalog_preset.as_deref()
        } else if !role_op {
            preset.as_deref()
        } else {
            None
        };
        if let Some(preset) = requested_preset
            && !self
                .served_presets
                .get(&module)
                .is_some_and(|served| served.iter().any(|listed| listed == preset))
        {
            return Err(error_body(
                "invalid_request",
                &format!("preset: unsupported_value {preset}"),
            ));
        }
        if module == "entorhinal" && name == "tool.catalog" {
            let allowed = ["params", "composition", "system_text", "digest_only"];
            if let Some(member) = body["arguments"]
                .as_object()
                .into_iter()
                .flat_map(|members| members.keys())
                .find(|key| !allowed.contains(&key.as_str()))
            {
                return Err(error_body(
                    "invalid_request",
                    &format!("unsupported catalog member or type: {member}"),
                ));
            }
        }
        if module == "cerebellum" {
            if role_op && call_key {
                return Err(error_body(
                    "invalid_request",
                    "role ops carry no envelope call_key",
                ));
            }
            if !role_op && !call_key {
                return Err(error_body("invalid_request", "a tool call needs call_key"));
            }
            // Cerebellum serves no catalog presets, so it refuses an envelope
            // preset by name on every request rather than ignoring it.
            if preset.is_some() {
                let reason_code = if role_op {
                    "unknown_field"
                } else {
                    "unsupported_value"
                };
                return Err(json!({"code":"invalid_request",
                    "message":format!("preset: {reason_code}"),
                    "details":{"field":"preset","reason_code":reason_code}}));
            }
            if name == "tool.catalog" {
                let allowed = ["params", "composition", "system_text", "digest_only"];
                if let Some(member) = body["arguments"]
                    .as_object()
                    .into_iter()
                    .flat_map(|members| members.keys())
                    .find(|key| !allowed.contains(&key.as_str()))
                {
                    return Err(error_body(
                        "invalid_request",
                        &format!("unknown catalog member {member}"),
                    ));
                }
            }
        }
        Ok(match name.as_str() {
            "role.describe" => json!({"majors":[{"version":"tool-provider/v1",
                "ops":["role.describe","tool.catalog"],"stability":"alpha"}],"implementation_version":"1"}),
            "tool.catalog" => {
                let tool = match module.as_str() {
                    "cerebellum" => "recall",
                    "entorhinal" => "search",
                    _ => "read",
                };
                // A provider declares its presets only in the answer to a
                // read that names none, so a read with a preset gets an answer
                // without the list.
                let listed = catalog_preset
                    .is_none()
                    .then(|| self.served_presets.get(&module).cloned())
                    .flatten();
                let mut answer = json!({"generation":"g","catalog_digest":"d","tools":[{"name":tool,
                    "schema_digest":"0".repeat(64),"semantics":1,"capabilities":[],
                    "input_schema":{"type":"object"},"modes":["classic","codemode"],
                    "result_format":"tool-result/v1"}]});
                if let Some(tools) = self.catalog_tools.get(&module) {
                    answer["tools"] = tools.clone();
                }
                if let Some(listed) = listed {
                    answer["presets"] = json!(listed);
                }
                if catalog_preset.is_some() {
                    answer["tools"][0]["capabilities"] = json!(["code.read/v1"]);
                }
                answer
            }
            "late_results" => {
                json!({"entries":[],"cursor":{"provider_incarnation":"fake","seq":0},"more":false})
            }
            _ => {
                json!({"content":[{"type":"text","text":"ok"}],"structuredContent":body["arguments"]})
            }
        })
    }
}

/// Runs `test` against a transport connected to a fake daemon holding the
/// run scope (with the given parent state) and the head scope, with a live
/// head route for the run's agent.
fn with_daemon(parent_state: &str, test: impl FnOnce(Arc<SubcTransport>, Arc<Mutex<Daemon>>)) {
    use std::sync::atomic::{AtomicU64, Ordering};
    use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION, write_atomic};
    use subc_transport::{authenticate_server, read_frame, write_frame};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "basal-run-scope-wire-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("subc-connection.json");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind(("127.0.0.1", 0)))
        .unwrap();
    let info = ConnectionInfo {
        schema: SCHEMA_VERSION,
        wire_version: None,
        endpoints: vec![Endpoint {
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(),
        }],
        key: vec![7; 32],
        daemon_id: [9; 16],
        pid: std::process::id(),
        daemon_ver: "0.44.5".into(),
    };
    write_atomic(&file, &info).unwrap();
    let state = Arc::new(Mutex::new(Daemon::default()));
    {
        let mut daemon = state.lock().unwrap();
        daemon
            .scopes
            .insert((RUN.into(), 19), run_stamp(parent_state));
        daemon
            .scopes
            .insert(("agent-scope".into(), 7), head_stamp());
        daemon.head_routes.insert(AGENT.into());
    }
    let shared = state.clone();
    let server = runtime.spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        authenticate_server(
            &mut stream,
            &info.key,
            &info.daemon_id,
            "0.44.5",
            Duration::from_secs(10),
        )
        .await
        .unwrap();
        let mut next_channel = 10u16;
        while let Some(frame) = read_frame(&mut stream).await.unwrap() {
            if frame.header.ty != FrameType::Request {
                continue;
            }
            let body: Value = serde_json::from_slice(&frame.body).unwrap();
            let reply = if frame.header.channel == 0 {
                if body["op"] == "route.open" {
                    let bound = shared.lock().unwrap().bind(&body);
                    bound.map(|route| {
                        next_channel += 1;
                        shared.lock().unwrap().routes.insert(next_channel, route);
                        json!({"op":"route.open","route_channel":next_channel,"route_epoch":1})
                    })
                } else {
                    // route.close and other control requests.
                    Ok(json!({"result":null}))
                }
            } else {
                shared.lock().unwrap().answer(frame.header.channel, &body)
            };
            let (ty, body) = match reply {
                Ok(body) => (FrameType::Response, body),
                Err(error) => (FrameType::Error, error),
            };
            let response = Frame::build(
                ty,
                Flags::new(false, Priority::Passive, false),
                frame.header.channel,
                frame.header.epoch,
                frame.header.corr,
                serde_json::to_vec(&body).unwrap(),
            )
            .unwrap();
            write_frame(&mut stream, &response).await.unwrap();
        }
    });
    let transport =
        SubcTransport::connect_with_file(Duration::from_secs(10), Some(&file), None).unwrap();
    test(transport.clone(), state);
    server.abort();
    drop(transport);
    drop(runtime);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A daemon catalog listing cerebellum's `recall`, AFT's `read` and
/// entorhinal's `search`, all from providers declaring call modes.
fn daemon_catalog() -> Value {
    let module = |id: &str, tool: &str| {
        json!({"module_id":id,"capabilities":{"provides":[cortexkit_role_tool_provider::CALL_MODES_CAPABILITY]},
        "roles":[{"role":"tool_provider","tools":[{"name":tool,"execution_mode":"pure",
            "schema":{"type":"object"}}],"identity_scope":[],"concurrency":"serial",
            "emits_push":false,"sub_supervises":false}]})
    };
    json!({"modules":[module("cerebellum","recall"),module("aft","read"),module("entorhinal","search")]})
}

fn entries() -> Vec<crate::run_scope::CatalogEntry> {
    [
        ("cerebellum", "recall"),
        ("aft", "read"),
        ("entorhinal", "search"),
    ]
    .into_iter()
    .map(|(module, op)| crate::run_scope::CatalogEntry {
        tool: format!("{module}_{op}"),
        module: module.into(),
        op: op.into(),
    })
    .collect()
}

fn read_catalogs(
    transport: &SubcTransport,
    scope: &ScopeSelector,
    preset: Option<&str>,
) -> crate::run_scope::ResolvedCatalog {
    let identity = crate::run_scope::catalog_read_identity(RUN);
    let read = crate::run_scope::CatalogRead {
        scope,
        identity: &identity,
    };
    crate::run_scope::catalog(transport, &read, &daemon_catalog(), &entries(), preset)
        .expect("the catalog resolves")
}

fn received(state: &Mutex<Daemon>) -> Vec<Received> {
    state.lock().unwrap().received.clone()
}

#[test]
fn admission_reads_and_run_calls_reach_each_provider_as_codemode() {
    with_daemon("linked", |transport, state| {
        let resolved = read_catalogs(&transport, &run_selector(), None);
        assert!(resolved.gaps.is_empty(), "{:?}", resolved.gaps);
        let names: Vec<_> = resolved
            .catalog
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].clone())
            .collect();
        assert_eq!(
            names,
            [
                json!("cerebellum_recall"),
                json!("aft_read"),
                json!("entorhinal_search")
            ]
        );
        // Tool calls and a custody read all use the run’s registered scope.
        let flow = format!("codemode:{RUN}");
        transport.configure_flow(
            &flow,
            Some(crate::flow_scope::RegisteredScope {
                selector: crate::flow_scope::FlowScope {
                    owner: core(),
                    scope_ref: RUN.into(),
                    epoch: 19,
                },
                targets: ["cerebellum", "aft"].map(String::from).into(),
            }),
        );
        let options = RunToolOptions {
            identity: BindIdentity::new("opencode", "head-session"),
            reply_timeout: Duration::from_secs(10),
            preset: None,
            routed: false,
        };
        for (module, op) in [("cerebellum", "recall"), ("aft", "read")] {
            let reply = transport
                .tool_for_run(
                    &flow,
                    module,
                    op,
                    json!({"q":module}),
                    &format!("bk1-{module}"),
                    &options,
                )
                .unwrap_or_else(|error| panic!("{module}.{op}: {error:?}"));
            assert_eq!(reply["structuredContent"], json!({"q":module}));
        }
        transport
            .role_for_run(&flow, "cerebellum", "late_results", json!({}), &options)
            .expect("late results read");
        let received = received(&state);
        let mut seen: Vec<_> = received
            .iter()
            .map(|r| (r.module.as_str(), r.name.as_str(), r.call_key))
            .collect();
        // The catalog reads of different providers run at the same time. Their
        // order among each other is open, but each provider's own is not.
        seen[..6].sort_by_key(|(module, ..)| {
            ["cerebellum", "aft", "entorhinal"]
                .iter()
                .position(|known| known == module)
        });
        assert_eq!(
            seen,
            [
                ("cerebellum", "role.describe", false),
                ("cerebellum", "tool.catalog", false),
                ("aft", "role.describe", false),
                ("aft", "tool.catalog", false),
                ("entorhinal", "role.describe", false),
                ("entorhinal", "tool.catalog", false),
                ("cerebellum", "recall", true),
                ("aft", "read", true),
                ("cerebellum", "late_results", false),
            ]
        );
        for request in &received {
            assert_eq!(request.call_mode, CallMode::Codemode, "{request:?}");
            assert_eq!(request.preset, None, "{request:?}");
            assert_eq!(request.catalog_preset, None, "{request:?}");
        }
    });
}

/// A provider declaring `tool-catalog-dynamic/v1` lists a plugin tool its
/// manifest doesn't name. Admission keeps it, and a program's call to it
/// reaches that provider on the run scope under the catalog's op name.
#[test]
fn a_dynamic_providers_plugin_tool_is_admitted_and_reached_on_the_run_scope() {
    with_daemon("linked", |transport, state| {
        let plugin_schema = json!({"type":"object","properties":{"title":{"type":"string"}}});
        state.lock().unwrap().catalog_tools.insert(
            "connections".into(),
            json!([{"name":"linear_create_issue","schema_digest":"0".repeat(64),"semantics":1,
                "capabilities":["plugin:cortexkit.linear/v1"],"input_schema":plugin_schema,
                "modes":["classic","codemode"]}]),
        );
        let daemon = json!({"modules":[{"module_id":"connections","capabilities":{"provides":[
                cortexkit_role_tool_provider::CALL_MODES_CAPABILITY,
                crate::run_scope::TOOL_CATALOG_DYNAMIC_CAPABILITY]},
            "roles":[{"role":"tool_provider","tools":[{"name":"status","execution_mode":"pure",
                "schema":{"type":"object"}}],"identity_scope":[],"concurrency":"serial",
                "emits_push":false,"sub_supervises":false}]}]});
        let entries = [crate::run_scope::CatalogEntry {
            tool: "linear_create_issue".into(),
            module: "connections".into(),
            op: "linear_create_issue".into(),
        }];
        let identity = crate::run_scope::catalog_read_identity(RUN);
        let read = crate::run_scope::CatalogRead {
            scope: &run_selector(),
            identity: &identity,
        };
        let resolved =
            crate::run_scope::catalog(transport.as_ref(), &read, &daemon, &entries, None)
                .expect("the catalog resolves");
        assert!(resolved.gaps.is_empty(), "{:?}", resolved.gaps);
        let tool = &resolved.catalog[0];
        assert_eq!(tool["input_schema"], plugin_schema);

        // The program's call goes out exactly as a static tool's does.
        let flow = format!("codemode:{RUN}");
        transport.configure_flow(
            &flow,
            Some(crate::flow_scope::RegisteredScope {
                selector: crate::flow_scope::FlowScope {
                    owner: core(),
                    scope_ref: RUN.into(),
                    epoch: 19,
                },
                targets: ["connections"].map(String::from).into(),
            }),
        );
        let options = RunToolOptions {
            identity: BindIdentity::new("opencode", "head-session"),
            reply_timeout: Duration::from_secs(10),
            preset: None,
            routed: false,
        };
        let reply = transport
            .tool_for_run(
                &flow,
                tool["module"].as_str().unwrap(),
                tool["op"].as_str().unwrap(),
                json!({"title":"t"}),
                "bk1-plugin",
                &options,
            )
            .expect("the plugin tool answers");
        assert_eq!(reply["structuredContent"], json!({"title":"t"}));
        let call = received(&state)
            .into_iter()
            .find(|request| request.name == "linear_create_issue")
            .expect("the provider received the call");
        assert_eq!(call.module, "connections");
        assert_eq!(call.call_mode, CallMode::Codemode);
        assert!(call.call_key);
    });
}

/// AFT's preset-less catalog supplies its tools. Only a provider listing the
/// run's preset gets it in a tool-call envelope. `late_results` omits it.
#[test]
fn core_selected_preset_reaches_only_providers_that_list_it() {
    // AFT serves `worker`, so the run's `worker` reaches it. A provider that
    // lists only `head` and `worker` serves no `reader`, so a `reader` run
    // sends it none.
    let cases: [(&str, &[&str]); 2] = [
        ("worker", &["head", "worker", "reader"]),
        ("reader", &["head", "worker"]),
    ];
    for (preset, served) in cases {
        with_daemon("linked", |transport, state| {
            state.lock().unwrap().served_presets.insert(
                "aft".into(),
                served.iter().map(|name| (*name).to_owned()).collect(),
            );
            let resolved = read_catalogs(&transport, &run_selector(), Some(preset));
            assert!(resolved.gaps.is_empty(), "{:?}", resolved.gaps);
            let uses_preset = served.contains(&preset);
            let expected: BTreeSet<String> =
                uses_preset.then(|| "aft".to_owned()).into_iter().collect();
            assert_eq!(resolved.preset_modules, expected, "{resolved:?}");
            let aft_read = resolved
                .catalog
                .as_array()
                .unwrap()
                .iter()
                .find(|tool| tool["module"] == "aft")
                .unwrap();
            assert!(aft_read.get("capabilities").is_none(), "{aft_read}");

            let flow = format!("codemode:{RUN}");
            transport.configure_flow(
                &flow,
                Some(crate::flow_scope::RegisteredScope {
                    selector: crate::flow_scope::FlowScope {
                        owner: core(),
                        scope_ref: RUN.into(),
                        epoch: 19,
                    },
                    targets: ["aft", "cerebellum", "entorhinal"].map(String::from).into(),
                }),
            );
            // The program's calls, each carrying the preset only when its
            // provider serves it, as the run's supervisor decides it.
            let options = |module: &str| RunToolOptions {
                routed: false,
                identity: BindIdentity::new("opencode", "head-session"),
                reply_timeout: Duration::from_secs(10),
                preset: resolved
                    .preset_modules
                    .contains(module)
                    .then(|| preset.to_owned()),
            };
            for (module, op) in [
                ("aft", "read"),
                ("cerebellum", "recall"),
                ("entorhinal", "search"),
            ] {
                transport
                    .tool_for_run(
                        &flow,
                        module,
                        op,
                        json!({"q":"hello"}),
                        &format!("bk1-{module}"),
                        &options(module),
                    )
                    .unwrap_or_else(|error| panic!("{module}.{op}: {error:?}"));
            }
            // Custody options may still hold a preset; the request never sends
            // it, so cerebellum accepts the read.
            transport
                .role_for_run(
                    &flow,
                    "cerebellum",
                    "late_results",
                    json!({}),
                    &options("aft"),
                )
                .expect("custody reads without a preset");

            let received = received(&state);
            assert_eq!(received.len(), 10);
            let aft_catalog_presets: Vec<_> = received
                .iter()
                .filter(|request| request.module == "aft" && request.name == "tool.catalog")
                .map(|request| request.catalog_preset.as_deref())
                .collect();
            assert_eq!(aft_catalog_presets, [None]);
            for request in &received {
                let expected = (request.module == "aft" && request.name == "read" && uses_preset)
                    .then_some(preset);
                assert_eq!(request.preset.as_deref(), expected, "{request:?}");
                if request.module != "aft" || request.name != "tool.catalog" {
                    assert_eq!(request.catalog_preset, None, "{request:?}");
                }
            }
        });
    }
}

#[test]
fn aft_preset_error_frames_keep_the_provider_refusal() {
    let message = "a tool call on a route bound under a scope must name its catalog preset (\"head\", \"worker\" or \"reader\")";
    // ErrorWithDetail uses the same Error frame with a `detail` member.
    for detail in [None, Some(json!({"field":"preset"}))] {
        with_daemon("linked", |transport, state| {
            let mut error = error_body("invalid_request", message);
            if let Some(detail) = &detail {
                error["detail"] = detail.clone();
            }
            state
                .lock()
                .unwrap()
                .tool_refusals
                .insert("read".into(), error);
            let flow = format!("codemode:{RUN}");
            transport.configure_flow(
                &flow,
                Some(crate::flow_scope::RegisteredScope {
                    selector: crate::flow_scope::FlowScope {
                        owner: core(),
                        scope_ref: RUN.into(),
                        epoch: 19,
                    },
                    targets: ["aft".into()].into(),
                }),
            );
            let options = RunToolOptions {
                identity: BindIdentity::new("opencode", "sidekick-fixture"),
                reply_timeout: Duration::from_secs(10),
                preset: None,
                routed: false,
            };
            let refusal = transport
                .tool_for_run(&flow, "aft", "read", json!({}), "bk1", &options)
                .unwrap_err();
            match (refusal, detail) {
                (
                    WireError::Refused {
                        code,
                        message: actual,
                    },
                    None,
                ) => {
                    assert_eq!(code, "invalid_request");
                    assert_eq!(actual, message);
                }
                (
                    WireError::RefusedDetails {
                        code,
                        message: actual,
                        detail,
                    },
                    Some(expected),
                ) => {
                    assert_eq!(code, "invalid_request");
                    assert_eq!(actual, message);
                    assert_eq!(detail, expected);
                }
                other => panic!("expected a provider refusal, got {other:?}"),
            }
        });
    }
}

#[test]
fn the_fake_cerebellum_refuses_reads_off_the_run_scope_or_without_a_live_parent() {
    // Read on the head scope: the bind is classic, so cerebellum refuses it
    // permanently, while AFT and entorhinal still answer.
    with_daemon("linked", |transport, state| {
        let resolved = read_catalogs(&transport, &head_selector(), None);
        assert_eq!(resolved.gaps.len(), 1, "{:?}", resolved.gaps);
        let gap = &resolved.gaps[0];
        assert_eq!(gap.module, "cerebellum");
        assert!(gap.problem.contains("principal_denied"), "{}", gap.problem);
        assert!(!gap.message().contains("retrying the run may succeed"));
        assert!(
            received(&state)
                .iter()
                .all(|r| r.module != "cerebellum" && r.call_mode == CallMode::Classic)
        );
    });
    // On the run scope, but the run's parent is not linked.
    with_daemon("pending", |transport, _| {
        let resolved = read_catalogs(&transport, &run_selector(), None);
        assert_eq!(resolved.gaps.len(), 1, "{:?}", resolved.gaps);
        assert_eq!(resolved.gaps[0].module, "cerebellum");
        assert!(
            resolved.gaps[0].problem.contains("run_parent_unavailable"),
            "{}",
            resolved.gaps[0].problem
        );
        // A head that calls cerebellum makes the next run's bind succeed.
        assert!(
            resolved.gaps[0]
                .message()
                .contains("retrying the run may succeed")
        );
    });
}

#[test]
fn the_fake_cerebellum_refuses_envelope_keys_on_role_ops_and_unknown_catalog_members() {
    with_daemon("linked", |transport, _| {
        let flow = format!("codemode:{RUN}");
        transport.configure_flow(
            &flow,
            Some(crate::flow_scope::RegisteredScope {
                selector: crate::flow_scope::FlowScope {
                    owner: core(),
                    scope_ref: RUN.into(),
                    epoch: 19,
                },
                targets: ["cerebellum"].map(String::from).into(),
            }),
        );
        let options = RunToolOptions {
            identity: BindIdentity::new("opencode", "head-session"),
            reply_timeout: Duration::from_secs(10),
            preset: None,
            routed: false,
        };
        // tool_for_run always sends an envelope call key.
        let keyed = transport.tool_for_run(
            &flow,
            "cerebellum",
            "tool.catalog",
            json!({"params":{}}),
            "bk1-x",
            &options,
        );
        assert!(
            matches!(&keyed, Err(WireError::Refused { code, .. }) if code == "invalid_request"),
            "{keyed:?}"
        );
        // A tool call naming a preset is refused, since cerebellum serves none.
        let preset = transport.tool_for_run(
            &flow,
            "cerebellum",
            "recall",
            json!({}),
            "bk1-preset",
            &RunToolOptions {
                preset: Some("worker".into()),
                ..options.clone()
            },
        );
        assert!(
            matches!(&preset, Err(error) if format!("{error:?}").contains("unsupported_value")),
            "{preset:?}"
        );
        let identity = crate::run_scope::catalog_read_identity(RUN);
        let unknown = transport.role_on_run_scope(
            &run_selector(),
            &identity,
            "cerebellum",
            "tool.catalog",
            json!({"params":{},"call_mode":"codemode"}),
        );
        assert!(
            matches!(&unknown, Err(WireError::Refused { code, message }) if code == "invalid_request" && message.contains("unknown catalog member")),
            "{unknown:?}"
        );
    });
}

/// A codemode program has no flow scope. It must read a provider's
/// `flow_scope_required` refusal as sent, whether refused at bind or after.
#[test]
fn a_program_reads_a_providers_refusal_as_the_provider_sent_it() {
    let (module, op) = ("cerebellum", "recall");
    for (refused, bind_refusal) in [
        ("flow_scope_required", false),
        ("flow_scope_required", true),
        // A code that basal has no meaning of its own for.
        ("run_parent_unavailable", true),
    ] {
        with_daemon("linked", |transport, state| {
            let refusal = json!({
                "code": refused,
                "message": "this provider needs a daemon-stamped flow scope",
                "detail": {"provider":module,"call":op},
            });
            {
                let mut daemon = state.lock().unwrap();
                if bind_refusal {
                    daemon.bind_refusals.insert(module.into(), refusal.clone());
                } else {
                    daemon.tool_refusals.insert(op.into(), refusal.clone());
                }
            }
            let flow = format!("codemode:{RUN}");
            transport.configure_flow(
                &flow,
                Some(crate::flow_scope::RegisteredScope {
                    selector: crate::flow_scope::FlowScope {
                        owner: core(),
                        scope_ref: RUN.into(),
                        epoch: 19,
                    },
                    targets: [module].map(String::from).into(),
                }),
            );
            let options = RunToolOptions {
                identity: BindIdentity::new("opencode", "head-session"),
                reply_timeout: Duration::from_secs(10),
                preset: None,
                routed: false,
            };
            let reply = transport.tool_for_run(&flow, module, op, json!({"q":1}), "bk1", &options);
            match reply {
                Err(WireError::RefusedDetails {
                    code,
                    message,
                    detail,
                }) if !bind_refusal => {
                    assert_eq!(code, refused);
                    assert_eq!(message, refusal["message"]);
                    assert_eq!(detail, refusal["detail"]);
                }
                Err(WireError::RouteRefused {
                    code,
                    message,
                    detail,
                }) if bind_refusal => {
                    assert_eq!(code, refused);
                    assert_eq!(message, refusal["message"]);
                    assert_eq!(detail.as_ref(), Some(&refusal["detail"]));
                }
                other => panic!("{module}.{op} answered {other:?}, bind refusal: {bind_refusal}"),
            }
        });
    }
}

/// A provider on another computer checks the run's scope as that computer
/// knows it. Its refusal of a sent call stays plain, while a refusal to open the
/// route here is typed as the end of the run's own scope.
#[test]
fn a_remote_scope_refusal_is_told_apart_from_the_end_of_the_local_scope() {
    use crate::flow_refusal::RefusalReason::{ScopeEnded, ScopeNotLive};
    const REMOTE: &str = "fed:00000000000000000000000000000001:aft";
    let local = |code: &str| match code {
        "scope_not_live" => ScopeNotLive,
        _ => ScopeEnded,
    };
    for code in ["scope_ended", "scope_expired", "scope_not_live"] {
        for at_bind in [false, true] {
            with_daemon("linked", |transport, state| {
                let refusal = json!({"code":code,"message":"the scope ended"});
                {
                    let mut daemon = state.lock().unwrap();
                    if at_bind {
                        daemon.bind_refusals.insert(REMOTE.into(), refusal);
                    } else {
                        for op in ["read", "late_results"] {
                            daemon.tool_refusals.insert(op.into(), refusal.clone());
                        }
                    }
                }
                let flow = format!("codemode:{RUN}");
                transport.configure_flow(
                    &flow,
                    Some(crate::flow_scope::RegisteredScope {
                        selector: crate::flow_scope::FlowScope {
                            owner: core(),
                            scope_ref: RUN.into(),
                            epoch: 19,
                        },
                        targets: [REMOTE.to_owned()].into(),
                    }),
                );
                let options = RunToolOptions {
                    identity: BindIdentity::new("opencode", "head-session"),
                    reply_timeout: Duration::from_secs(10),
                    preset: None,
                    routed: true,
                };
                for reply in [
                    transport.tool_for_run(&flow, REMOTE, "read", json!({}), "bk1", &options),
                    transport.role_for_run(&flow, REMOTE, "late_results", json!({}), &options),
                ] {
                    let as_expected = match &reply {
                        Err(WireError::Refused { code: sent, .. }) => !at_bind && sent == code,
                        Err(WireError::Typed(refusal)) => at_bind && refusal.reason == local(code),
                        _ => false,
                    };
                    assert!(as_expected, "{code}, at bind {at_bind}: {reply:?}");
                }
            });
        }
    }
}

/// The same refusal on a role request the run makes on its own scope, which
/// Broca answers for the binds the program will use.
#[test]
fn a_role_request_reads_a_providers_flow_refusal_as_the_provider_sent_it() {
    with_daemon("linked", |transport, state| {
        let refusal = json!({
            "code": "flow_scope_required",
            "message": "Basal model tools require a daemon-stamped flow scope",
        });
        state
            .lock()
            .unwrap()
            .tool_refusals
            .insert("role.describe".into(), refusal);
        let identity = crate::run_scope::catalog_read_identity(RUN);
        let reply = transport.role_on_run_scope(
            &run_selector(),
            &identity,
            "broca",
            "role.describe",
            json!({}),
        );
        match reply {
            Err(WireError::Refused { code, message }) => {
                assert_eq!(code, "flow_scope_required");
                assert_eq!(
                    message,
                    "Basal model tools require a daemon-stamped flow scope"
                );
            }
            other => panic!("the program was answered {other:?}"),
        }
    });
}
