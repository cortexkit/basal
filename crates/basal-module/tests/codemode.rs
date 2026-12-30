#[path = "codemode/abilities.rs"]
mod abilities;
#[path = "codemode/checks.rs"]
mod checks;
mod common;
#[path = "codemode/large_results.rs"]
mod large_results;
#[path = "codemode/plexus_replies.rs"]
mod plexus_replies;
#[path = "codemode/provider_names.rs"]
mod provider_names;
#[path = "codemode/script_diagnostics.rs"]
mod script_diagnostics;
#[path = "codemode/tool_routes.rs"]
mod tool_routes;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::Duration;

use basal_core::NoHooks;
use basal_host::mock::MockHost;
use basal_host::transport::{Transport, WireError};
use basal_host::{MockCatalog, MockConsent};
use basal_module::module::Hosts;
use basal_module::tool::Context;
use cortexkit_role_tool_provider::call::{ToolCallRequest, ToolCallRequestExt};
use serde_json::{Value, json};
use subc_protocol::{Principal, scope::ScopeStamp};

struct ParkedOpen {
    id: String,
    entered: mpsc::Sender<()>,
    resume: mpsc::Receiver<()>,
}

// The aliases and provider ops in prefrontal's sidekick run-scope reply.
const SIDEKICK_TOOLS: [(&str, &str); 8] = [
    ("git_history", "git_history"),
    ("glob", "sidekick.reader.glob"),
    ("grep", "sidekick.reader.grep"),
    ("outline", "sidekick.reader.outline"),
    ("read", "sidekick.reader.read"),
    ("read_json", "read_json"),
    ("search", "sidekick.reader.search"),
    ("zoom", "sidekick.reader.zoom"),
];

#[derive(Default)]
struct Core {
    scopes: basal_testkit::run_scopes::RunScopes,
    host: MockHost,
    opens: Mutex<Vec<Value>>,
    parked_open: Mutex<Option<ParkedOpen>>,
    closes: Mutex<Vec<Value>>,
    /// Gets a message when a scope close arrives, before `closes` records it.
    closing: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    state: Mutex<(usize, bool)>,
    changed: Condvar,
    refusal: Mutex<Option<WireError>>,
    mismatch: Mutex<bool>,
    identities: Mutex<Vec<subc_protocol::BindIdentity>>,
    catalog_identities: Mutex<Vec<subc_protocol::BindIdentity>>,
    /// The daemon's stamp for each run scope core opened, with the invoking
    /// scope the run was opened from, keyed by scope ref.
    run_stamps: Mutex<std::collections::BTreeMap<String, (ScopeStamp, Value)>>,
    /// The scope each admission-time catalog read was sent under.
    catalog_scopes: Mutex<Vec<subc_protocol::scope::ScopeSelector>>,
    /// The arguments of each admission-time `tool.catalog` read.
    catalog_arguments: Mutex<Vec<Value>>,
    /// The provider module and envelope preset of each run tool call.
    tool_presets: Mutex<Vec<(String, Option<String>)>>,
    preset: Mutex<Option<String>>,
    /// Core's catalog for the run lists an AFT-like provider, which lists
    /// `head`, `worker` and `reader` as the presets it serves, and a
    /// cerebellum-like provider that lists none, instead of `mock`.
    two_providers: AtomicBool,
    /// Serve prefrontal's frozen catalog for a sidekick run.
    sidekick: AtomicBool,
    store: Mutex<Option<Arc<basal_core::Store>>>,
    held_provider: AtomicBool,
    tool_result: Mutex<Option<Value>>,
    /// What a released `echo` call is refused with, instead of its input.
    tool_refusal: Mutex<Option<WireError>>,
    unreadable_catalog: Mutex<Option<String>>,
    catalog_refusal: Mutex<Option<WireError>>,
    extra_entries: Mutex<Vec<basal_host::run_scope::CatalogEntry>>,
    omitted_providers: Mutex<Vec<Value>>,
    consent_provider: AtomicBool,
    onward_keys: Mutex<Vec<String>>,
    onward: Mutex<Option<(String, String, Value)>>,
    late_reads: AtomicUsize,
    late_acks: AtomicUsize,
    /// The provider can't be reached for acknowledgements.
    acks_fail: AtomicBool,
    routing: Mutex<Option<tool_routes::Routing>>,
    abilities: Mutex<Option<abilities::Provider>>,
    /// Holds back the next `tool.catalog` answer until a message arrives.
    hold_catalog: Mutex<Option<mpsc::Receiver<()>>>,
    dynamic_tools: AtomicBool,
    removal_catalog: Mutex<Option<provider_names::RemovalCatalog>>,
    plexus_replay: Mutex<Option<plexus_replies::Provider>>,
    /// A plugin that checks the calls of the session's programs.
    checker: Mutex<Option<checks::Checker>>,
}

impl Core {
    fn release(&self) {
        let mut state = match self.state.lock() {
            Ok(state) => state,
            Err(poison) if std::thread::panicking() => {
                // A failed wait asserts while holding this lock. Teardown must
                // release blocked providers without hiding that failure in an abort.
                eprintln!("codemode fixture: releasing poisoned state during unwinding");
                poison.into_inner()
            }
            Err(poison) => panic!("codemode fixture state poisoned: {poison}"),
        };
        state.1 = true;
        self.changed.notify_all();
    }
    fn wait_sent(&self, count: usize) {
        let sent = self.state.lock().unwrap();
        let (sent, timeout) = self
            .changed
            .wait_timeout_while(sent, Duration::from_secs(180), |sent| sent.0 < count)
            .unwrap();
        assert!(!timeout.timed_out(), "provider not entered: {sent:?}");
    }
}
impl Transport for Core {
    fn hook_for_run(
        &self,
        run: &str,
        module: &str,
        call: Value,
        options: &basal_host::transport::RunToolOptions,
    ) -> Result<Value, WireError> {
        assert!(run.starts_with("codemode:"));
        assert_eq!(options.identity, context().bind_identity);
        let checker = self.checker.lock().unwrap();
        checker.as_ref().expect("a checker").answer(module, &call)
    }

    fn provider_ready(
        &self,
        _: &str,
        module: &str,
        op: &str,
    ) -> Result<(), basal_host::flow_refusal::FlowRefusal> {
        if self.dynamic_tools.load(Ordering::SeqCst) {
            assert_eq!(module, "mock");
            assert!(provider_names::DYNAMIC_TOOLS.contains(&op), "wire op {op}");
        }
        Ok(())
    }

    fn configure_flow(&self, run: &str, scope: Option<basal_host::flow_scope::RegisteredScope>) {
        if let Some(routing) = self.routing.lock().unwrap().as_mut()
            && let Some(scope) = scope
        {
            routing.scope = Some((run.to_owned(), scope));
        }
    }

    fn tool_for_run(
        &self,
        run: &str,
        module: &str,
        name: &str,
        input: Value,
        key: &str,
        options: &basal_host::transport::RunToolOptions,
    ) -> Result<Value, WireError> {
        if module == "plexus"
            && let Some(provider) = self.plexus_replay.lock().unwrap().as_mut()
        {
            return Ok(provider.tool(run, name, input, key));
        }
        if let Some(routing) = self.routing.lock().unwrap().as_mut() {
            return routing.send(
                self,
                tool_routes::Attempt {
                    run: run.into(),
                    provider: module.into(),
                    op: name.into(),
                    input,
                    key: key.into(),
                    identity: options.identity.clone(),
                    intent_provider: None,
                },
            );
        }
        self.identities
            .lock()
            .unwrap()
            .push(options.identity.clone());
        // Only the AFT-like provider advertises presets; the other providers
        // receive calls without one.
        let expected_preset = if module == "aft" {
            self.preset.lock().unwrap().clone()
        } else {
            None
        };
        if options.preset != expected_preset {
            return Err(WireError::Refused {
                code: "invalid_request".into(),
                message: format!(
                    "run tool request to {module} has preset {:?}, expected {expected_preset:?}",
                    options.preset
                ),
            });
        }
        self.tool_presets
            .lock()
            .unwrap()
            .push((module.into(), options.preset.clone()));
        assert!(options.reply_timeout > Duration::from_secs(30));
        if let Some(provider) = self.abilities.lock().unwrap().as_mut() {
            assert_eq!(module, "cerebellum");
            assert!(run.starts_with("codemode:"));
            assert!(key.starts_with("bk1-"));
            return Ok(provider.call(name, input));
        }
        if module == "prefrontal" {
            assert!(SIDEKICK_TOOLS.iter().any(|(_, op)| *op == name));
            if name == "sidekick.reader.grep"
                && let Some(reply) = self.tool_result.lock().unwrap().as_ref()
            {
                return Ok(reply.clone());
            }
            return Ok(
                json!({"content":[{"type":"text","text":name}],"structuredContent":{"op":name}}),
            );
        }
        if module != "mock" {
            return Ok(input);
        }
        if let Some(checker) = self.checker.lock().unwrap().as_ref() {
            self.state.lock().unwrap().0 += 1;
            return Ok(checker.reply(&input));
        }
        if self.dynamic_tools.load(Ordering::SeqCst) {
            return Ok(
                json!({"content":[{"type":"text","text":name}],"structuredContent":{"op":name}}),
            );
        }
        if !self.held_provider.load(Ordering::SeqCst)
            && let Some(result) = self.tool_result.lock().unwrap().as_ref()
        {
            return Ok(result.clone());
        }
        if self.held_provider.load(Ordering::SeqCst) {
            assert_eq!((module, name), ("mock", "echo"));
            self.onward_keys.lock().unwrap().push(key.into());
            let mut state = self.state.lock().unwrap();
            state.0 += 1;
            let retry = self.consent_provider.load(Ordering::SeqCst) && state.0 > 1;
            drop(state);
            if retry {
                return Ok(
                    json!({"content":[{"type":"text","text":"Grant already active"}],"structuredContent":input}),
                );
            }
            *self.onward.lock().unwrap() = Some((run.into(), key.into(), input));
            self.changed.notify_all();
            return Ok(
                json!({"content":[{"type":"text","text":"Waiting for a person"}],"held":{"reason":if self.consent_provider.load(Ordering::SeqCst) {"consent"} else {"login_handoff"}}}),
            );
        }
        self.tool_for_flow(run, module, name, input, key)
    }
    fn role_for_run(
        &self,
        run: &str,
        module: &str,
        name: &str,
        arguments: Value,
        options: &basal_host::transport::RunToolOptions,
    ) -> Result<Value, WireError> {
        if module == "plexus"
            && let Some(provider) = self.plexus_replay.lock().unwrap().as_mut()
        {
            assert!(options.preset.is_none());
            return Ok(provider.role(run, name, arguments));
        }
        if let Some(routing) = self.routing.lock().unwrap().as_mut() {
            return routing.custody(module, name);
        }
        assert!(self.held_provider.load(Ordering::SeqCst));
        assert_eq!(module, "mock");
        let (route, key, input) = self.onward.lock().unwrap().clone().unwrap();
        assert_eq!(run, route);
        match name {
            "late_results" => {
                let state = self.state.lock().unwrap();
                self.late_reads.fetch_add(1, Ordering::SeqCst);
                self.changed.notify_all();
                let ready = state.1;
                let scope = self.opens.lock().unwrap()[0]["run_id"].clone();
                let entries = if ready && self.consent_provider.load(Ordering::SeqCst) {
                    vec![
                        json!({"kind":"not_started","owner":"reserved:prefrontal","ref":scope,"scope_epoch":19,"custodian":"reserved:basal","call_key":key,"event_id":"consent-result","settled_at":100,"reason":"consent","detail":{"consent":"approved"}}),
                    ]
                } else if ready {
                    let result = self.tool_result.lock().unwrap().clone().unwrap_or_else(|| {
                        json!({"content":[{"type":"text","text":"Ready"}],"structuredContent":input})
                    });
                    vec![
                        json!({"kind":"result","owner":"reserved:prefrontal","ref":scope,"scope_epoch":19,
                    "custodian":"reserved:basal","call_key":key,"event_id":"login-result","settled_at":100,
                    "result":result}),
                    ]
                } else {
                    vec![]
                };
                Ok(
                    json!({"entries":entries,"cursor":{"provider_incarnation":"fake","seq":if ready {1} else {0}},"more":false}),
                )
            }
            "late_results.ack" => {
                self.late_acks.fetch_add(1, Ordering::SeqCst);
                if self.acks_fail.load(Ordering::SeqCst) {
                    return Err(WireError::Unknown("provider went away".into()));
                }
                Ok(json!({}))
            }
            _ => panic!("unexpected custody operation {name}"),
        }
    }
    fn catalog(&self) -> Result<Value, WireError> {
        if let Some(provider) = self.plexus_replay.lock().unwrap().as_ref() {
            return Ok(provider.daemon_catalog());
        }
        if self.abilities.lock().unwrap().is_some() {
            return Ok(abilities::catalog());
        }
        if self.sidekick.load(Ordering::SeqCst) {
            let tools = SIDEKICK_TOOLS.map(
                |(_, op)| json!({"name":op,"execution_mode":"pure","schema":{"type":"object"}}),
            );
            return Ok(json!({"modules":[{"module_id":"prefrontal",
                "capabilities":{"provides":[cortexkit_role_tool_provider::CALL_MODES_CAPABILITY]},
                "roles":[{"role":"tool_provider","identity_scope":[],"concurrency":"module_managed",
                    "emits_push":false,"sub_supervises":false,"tools":tools}]}]}));
        }
        if self.two_providers.load(Ordering::SeqCst) {
            let module = |id: &str, tool: &str| {
                json!({"module_id":id,"capabilities":{"provides":["agent-run-scopes/v1"]},"roles":[{
                "role":"tool_provider","identity_scope":[],"concurrency":"module_managed","emits_push":false,"sub_supervises":false,
                "tools":[{"name":tool,"execution_mode":"pure","schema":{"type":"object"}}]}]})
            };
            return Ok(json!({"modules":[module("aft","read"),module("cerebellum","recall")]}));
        }
        let mut answer = json!({"modules":[{"module_id":"mock","capabilities":{"provides":["agent-run-scopes/v1"]},"roles":[{
            "role":"tool_provider","identity_scope":[],"concurrency":"module_managed","emits_push":false,"sub_supervises":false,
            "tools":[{"name":"echo","execution_mode":"mutating","schema":{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}}]}]}]});
        if let Some(catalog) = self.removal_catalog.lock().unwrap().as_ref() {
            // A program can use only the listed tools that the module declares.
            let tools = catalog.reply["tools"].as_array().unwrap().iter();
            answer["modules"][0]["module_id"] = json!("plexus");
            answer["modules"][0]["roles"][0]["tools"] = tools
                .map(|tool| {
                    json!({"name":tool["name"],"execution_mode":"pure","schema":{"type":"object"}})
                })
                .collect();
        }
        if self.dynamic_tools.load(Ordering::SeqCst) {
            answer["modules"][0]["capabilities"]["provides"] = json!([
                cortexkit_role_tool_provider::CALL_MODES_CAPABILITY,
                basal_host::run_scope::TOOL_CATALOG_DYNAMIC_CAPABILITY
            ]);
        }
        Ok(answer)
    }
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        assert_eq!(module, "prefrontal");
        match op {
            "codemode.run_scope.open" => {
                let id = params["run_id"].as_str().unwrap();
                if let Some(store) = self.store.lock().unwrap().as_ref() {
                    assert!(
                        store
                            .read(|conn| Ok(matches!(
                                basal_core::codemode::store::lookup(conn, id)?,
                                basal_core::codemode::store::Lookup::Found(_)
                            )))
                            .unwrap(),
                        "record must precede open"
                    );
                }
                self.opens.lock().unwrap().push(params.clone());
                let parked = {
                    let mut pending = self.parked_open.lock().unwrap();
                    if pending.as_ref().is_some_and(|open| open.id == id) {
                        pending.take()
                    } else {
                        None
                    }
                };
                if let Some(parked) = parked {
                    parked.entered.send(()).unwrap();
                    parked.resume.recv_timeout(Duration::from_secs(30)).unwrap();
                }
                // A worker run (an open with no agent_id) gets the stamp core
                // gives one: the head it works for, and the worker's own scope
                // as parent. An agent run gets the agent's id.
                let attributes = match params.get("agent_id") {
                    Some(agent) => {
                        let agent = if *self.mismatch.lock().unwrap() {
                            "forged"
                        } else {
                            agent.as_str().unwrap()
                        };
                        json!({"agent_id":agent,"run_id":id})
                    }
                    None => json!({"on_behalf_of_agent":"agent","run_id":id}),
                };
                let mut stamp = json!({"owner":{"kind":"reserved","module_id":"prefrontal"},"ref":id,"scope_epoch":19,"kind":"ephemeral",
                        "attributes":attributes,"owner_authorized":true});
                if params.get("agent_id").is_none() {
                    stamp["parent"] = json!({"owner":{"kind":"reserved","module_id":"prefrontal"},
                        "ref":params["invoking_scope"]["ref"],"scope_epoch":params["invoking_scope"]["epoch"]});
                }
                self.run_stamps.lock().unwrap().insert(
                    id.into(),
                    (
                        serde_json::from_value(stamp.clone()).unwrap(),
                        params["invoking_scope"].clone(),
                    ),
                );
                self.host.set_scope_description(Principal::Reserved { module_id:"prefrontal".into() },id,Ok(serde_json::from_value(json!({
                    "status":"live","scope_epoch":19,"daemon_incarnation":"test","owner_synced":true,"owner_configured":true,
                    "scope":stamp})).unwrap()));
                // A matching daemon stamp from a previously published scope
                // cannot override core refusing the codemode grant. Keep that
                // stamp valid so this test exercises the refusal itself.
                if let Some(error) = self.refusal.lock().unwrap().clone() {
                    return Err(error);
                }
                let plexus_entry = self
                    .plexus_replay
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(plexus_replies::Provider::entry);
                let mut entries = if let Some(entry) = plexus_entry {
                    vec![entry]
                } else if self.abilities.lock().unwrap().is_some() {
                    abilities::entries()
                } else if self.sidekick.load(Ordering::SeqCst) {
                    SIDEKICK_TOOLS
                        .map(|(tool, op)| basal_host::run_scope::CatalogEntry {
                            tool: tool.into(),
                            module: "prefrontal".into(),
                            op: op.into(),
                        })
                        .into()
                } else if self.two_providers.load(Ordering::SeqCst) {
                    [("aft", "read"), ("cerebellum", "recall")]
                        .map(|(module, op)| basal_host::run_scope::CatalogEntry {
                            tool: format!("{module}_{op}"),
                            module: module.into(),
                            op: op.into(),
                        })
                        .into()
                } else {
                    let (module, name) = if self.removal_catalog.lock().unwrap().is_some() {
                        ("plexus", "web_search")
                    } else {
                        ("mock", "echo")
                    };
                    vec![basal_host::run_scope::CatalogEntry {
                        tool: name.into(),
                        module: module.into(),
                        op: name.into(),
                    }]
                };
                entries.extend(self.extra_entries.lock().unwrap().iter().cloned());
                let mut opened = self
                    .scopes
                    .open(serde_json::from_value(params.clone()).unwrap(), entries)?;
                opened.preset = self.preset.lock().unwrap().clone();
                let mut reply = serde_json::to_value(opened).unwrap();
                let omitted = self.omitted_providers.lock().unwrap();
                if !omitted.is_empty() {
                    reply["omitted_providers"] = json!(*omitted);
                }
                if let Some(routes) = self
                    .routing
                    .lock()
                    .unwrap()
                    .as_ref()
                    .and_then(|routing| routing.routes.as_ref())
                {
                    reply["tool_routes"] = routes.clone();
                }
                if let Some(checker) = self.checker.lock().unwrap().as_ref() {
                    checker.join(&mut reply);
                }
                Ok(reply)
            }
            "codemode.run_scope.close" => {
                if let Some(closing) = self.closing.lock().unwrap().take() {
                    let _ = closing.send(());
                }
                self.closes.lock().unwrap().push(params.clone());
                Ok(
                    serde_json::to_value(
                        self.scopes.close(serde_json::from_value(params).unwrap()),
                    )
                    .unwrap(),
                )
            }
            _ => panic!("unexpected management op {op}"),
        }
    }
    fn tool(&self, _: &str, name: &str, _: Value, _: &str) -> Result<Value, WireError> {
        // An unscoped route reaches the provider as a classic call from
        // basal, which a cerebellum-like provider refuses.
        assert!(
            matches!(name, "role.describe" | "tool.catalog"),
            "unscoped action send"
        );
        Err(WireError::Refused {
            code: "principal_denied".into(),
            message: "basal may call only on a codemode run scope".into(),
        })
    }
    fn management_on_run_scope(
        &self,
        scope: &subc_protocol::scope::ScopeSelector,
        identity: &subc_protocol::BindIdentity,
        module: &str,
        op: &str,
        params: Value,
    ) -> Result<Value, WireError> {
        assert_eq!(module, "cerebellum");
        assert_eq!(
            *identity,
            basal_host::run_scope::catalog_read_identity(&scope.scope_ref)
        );
        // The provider's tool list may be read before, after or meanwhile.
        for seen in &*self.catalog_scopes.lock().unwrap() {
            assert_eq!(seen, scope);
        }
        let stamps = self.run_stamps.lock().unwrap();
        let (stamp, _) = &stamps[&scope.scope_ref];
        assert_eq!(scope.owner, stamp.owner);
        assert_eq!(scope.scope_epoch, Some(stamp.scope_epoch));
        assert_eq!(
            stamp.attributes.agent_id.as_deref(),
            params["agent_id"].as_str()
        );
        assert!(stamp.attributes.flow_id.is_none());
        assert_eq!(
            subc_protocol::call_mode::derive_call_mode(Some(stamp)),
            subc_protocol::call_mode::CallMode::Codemode
        );
        self.abilities
            .lock()
            .unwrap()
            .as_mut()
            .expect("ability provider")
            .list(op, params)
    }
    fn role_on_run_scope(
        &self,
        scope: &subc_protocol::scope::ScopeSelector,
        identity: &subc_protocol::BindIdentity,
        module: &str,
        name: &str,
        arguments: Value,
    ) -> Result<Value, WireError> {
        assert!(
            matches!(module, "mock" | "aft" | "cerebellum")
                || (module == "plexus"
                    && (self.removal_catalog.lock().unwrap().is_some()
                        || self.plexus_replay.lock().unwrap().is_some()))
                || (module == "prefrontal" && self.sidekick.load(Ordering::SeqCst)),
            "{module}"
        );
        self.catalog_scopes.lock().unwrap().push(scope.clone());
        // Like cerebellum, the provider admits basal only on a codemode run's
        // own scope: an ephemeral scope with run_id and no flow_id, owned by
        // an authorized prefrontal, whose call mode the daemon derives
        // as codemode, and whose parent is the live head scope it was opened
        // from.
        let stamps = self.run_stamps.lock().unwrap();
        let admitted = stamps.get(&scope.scope_ref).filter(|(stamp, invoking)| {
            scope.owner == stamp.owner
                && scope.scope_epoch == Some(stamp.scope_epoch)
                && stamp.kind == subc_protocol::scope::ScopeKind::Ephemeral
                && stamp.attributes.run_id.is_some()
                && stamp.attributes.flow_id.is_none()
                && stamp.owner
                    == (Principal::Reserved {
                        module_id: "prefrontal".into(),
                    })
                && stamp.owner_authorized
                && subc_protocol::call_mode::derive_call_mode(Some(stamp))
                    == subc_protocol::call_mode::CallMode::Codemode
                // An agent run was opened from the head's scope. A worker run
                // (a provider declaring worker-runs/v1 admits it) was opened
                // from the worker's own scope, which is its stamped parent.
                && (*invoking == json!({"ref":"agent-scope","epoch":7})
                    || (stamp.attributes.on_behalf_of_agent.is_some()
                        && stamp.parent.as_ref().is_some_and(|parent| {
                            *invoking
                                == json!({"ref":parent.scope_ref,"epoch":parent.scope_epoch})
                        })))
        });
        if admitted.is_none() {
            return Err(WireError::Refused {
                code: "principal_denied".into(),
                message: "basal may call only on a codemode run scope".into(),
            });
        }
        drop(stamps);
        // Catalog reads bind as a headless runner in the caller's project
        // root, never with the caller's own harness or session.
        assert_eq!(identity.harness, "runner");
        assert!(identity.session.starts_with("basal:codemode:"));
        self.catalog_identities
            .lock()
            .unwrap()
            .push(identity.clone());
        if name == "tool.catalog"
            && let Some(error) = self.catalog_refusal.lock().unwrap().clone()
        {
            return Err(error);
        }
        if self.unreadable_catalog.lock().unwrap().as_deref() == Some(module) {
            // A permanent refusal, which retrying the run does not change.
            return Err(WireError::Refused {
                code: "principal_denied".into(),
                message: "provider catalog refused".into(),
            });
        }
        if name == "tool.catalog"
            && let Some(held) = self.hold_catalog.lock().unwrap().take()
        {
            held.recv_timeout(Duration::from_secs(20))
                .expect("something else was to happen before this answer");
        }
        match name {
            "role.describe" => {
                let mut describe = json!({"majors":[{"version":"tool-provider/v1","ops":["role.describe","tool.catalog"],"stability":"alpha"}],"implementation_version":"test"});
                if self
                    .removal_catalog
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|c| c.advertises)
                {
                    describe["capabilities"] = json!(["tool-catalog-removed/v1"]);
                }
                Ok(describe)
            }
            "tool.catalog" => {
                self.catalog_arguments
                    .lock()
                    .unwrap()
                    .push(arguments.clone());
                if module == "plexus"
                    && let Some(provider) = self.plexus_replay.lock().unwrap().as_ref()
                {
                    return Ok(provider.role_catalog());
                }
                if let Some(catalog) = self.removal_catalog.lock().unwrap().as_ref() {
                    assert_eq!(module, "plexus");
                    return Ok(catalog.reply.clone());
                }
                let presets = ["head", "worker", "reader"];
                let preset = arguments.get("preset");
                if let Some(member) = arguments
                    .as_object()
                    .into_iter()
                    .flat_map(|members| members.keys())
                    .find(|member| *member != "params" && *member != "preset")
                {
                    return Err(WireError::Refused {
                        code: "invalid_request".into(),
                        message: format!("unsupported catalog member or type: {member}"),
                    });
                }
                if let Some(preset) = preset
                    && (module != "aft"
                        || !preset.as_str().is_some_and(|name| presets.contains(&name)))
                {
                    return Err(WireError::Refused {
                        code: "invalid_request".into(),
                        message: format!("unsupported preset {preset}"),
                    });
                }
                assert_eq!(arguments["params"], json!({}));
                if self.abilities.lock().unwrap().is_some() {
                    return Ok(abilities::role_catalog());
                }
                if module == "prefrontal" {
                    let tools = SIDEKICK_TOOLS.map(|(_, op)| {
                        let mut tool = json!({"name":op,"schema_digest":"0".repeat(64),"semantics":1,
                            "capabilities":[],"input_schema":{},"modes":["codemode"]});
                        if op.starts_with("sidekick.reader.") {
                            tool["result_format"] = json!("tool-result/v1");
                        }
                        tool
                    });
                    return Ok(json!({"generation":"test","catalog_digest":"test","tools":tools}));
                }
                let tool = match module {
                    "aft" => "read",
                    "cerebellum" => "recall",
                    _ => "echo",
                };
                let mut tool = json!({"name":tool,"schema_digest":"0".repeat(64),"semantics":1,"capabilities":[],"input_schema":{}});
                if let Some(routing) = self.routing.lock().unwrap().as_ref() {
                    if routing.marked {
                        tool["remote"] = json!(true);
                    }
                    if routing.clash {
                        tool["input_schema"] =
                            json!({"type":"object","properties":{"machine":{"type":"string"}}});
                    }
                }
                if self.held_provider.load(Ordering::SeqCst)
                    || self.tool_result.lock().unwrap().is_some()
                    || self.checker.lock().unwrap().is_some()
                {
                    tool["result_format"] = json!("tool-result/v1");
                }
                let mut answer =
                    json!({"generation":"test","catalog_digest":"test","tools":[tool]});
                if self.dynamic_tools.load(Ordering::SeqCst) {
                    answer["tools"][0]["modes"] = json!(["codemode"]);
                    let tools = answer["tools"].as_array_mut().unwrap();
                    let entries = self.extra_entries.lock().unwrap();
                    let entries = entries.iter().filter(|entry| entry.module == module);
                    tools.extend(entries.map(|entry| {
                        json!({
                            "name":entry.op,"schema_digest":"0".repeat(64),"semantics":1,
                            "capabilities":["plugin:synthetic"],"input_schema":{"type":"object"},
                            "modes":["codemode"],"result_format":"tool-result/v1"
                        })
                    }));
                }
                if module == "aft" && preset.is_none() {
                    answer["presets"] = json!(presets);
                }
                Ok(answer)
            }
            _ => panic!("unscoped action send"),
        }
    }
    fn tool_for_flow(
        &self,
        route: &str,
        module: &str,
        op: &str,
        input: Value,
        key: &str,
    ) -> Result<Value, WireError> {
        assert!(route.starts_with("codemode:"));
        assert_eq!((module, op), ("mock", "echo"));
        assert!(key.starts_with("bk1-"));
        self.state.lock().unwrap().0 += 1;
        self.changed.notify_all();
        drop(
            self.changed
                .wait_while(self.state.lock().unwrap(), |state| !state.1)
                .unwrap(),
        );
        match self.tool_refusal.lock().unwrap().clone() {
            Some(refusal) => Err(refusal),
            None => Ok(input),
        }
    }
}
struct Rig {
    fixture: common::Fixture,
    core: Arc<Core>,
}
impl Drop for Rig {
    fn drop(&mut self) {
        self.core.release();
        // This caller-owned store clone is only for assertions during the run;
        // it must not outlive the fixture's module shutdown and cleanup.
        self.core.store.lock().unwrap().take();
    }
}
fn rig(tag: &str, missing_worker: bool) -> Rig {
    let core = Arc::new(Core::default());
    // The tools of the two providers `Core::two_providers` swaps in.
    let catalog = MockCatalog::standard();
    for (module, op) in [("aft", "read"), ("cerebellum", "recall")] {
        catalog.set_op(
            module,
            op,
            basal_host::OpDecl {
                kind: Some(basal_host::OpKind::Query),
                cause_echo: false,
                shell_capable: false,
            },
        );
    }
    let hosts = Hosts {
        host: Arc::new(core.host.clone()),
        transport: core.clone(),
        catalog: Arc::new(catalog),
        consent: Arc::new(MockConsent::new()),
        hooks: Arc::new(NoHooks),
    };
    let save = core.clone();
    let fixture = common::fixture_with_store(
        tag,
        common::Options {
            hosts: Some(hosts),
            worker_binary: missing_worker.then(|| std::env::temp_dir().join("no-worker")),
            ..Default::default()
        },
        move |store| {
            *save.store.lock().unwrap() = Some(store);
            Ok(())
        },
    );
    Rig { fixture, core }
}
fn context() -> Context {
    Context { call_mode: cortexkit_role_tool_provider::CallMode::Classic, consumer_capabilities: None, bind_identity: subc_protocol::BindIdentity::new("agent-harness", "agent-session"),principal:Principal::Reserved { module_id:"broca".into() },scope:Some(serde_json::from_value::<ScopeStamp>(json!({
        "owner":{"kind":"reserved","module_id":"prefrontal"},"ref":"agent-scope","scope_epoch":7,"kind":"head",
        "attributes":{"agent_id":"agent"},"owner_authorized":true})).unwrap()) }
}
fn call(rig: &Rig, key: &str, code: &str, wait: Duration) -> Value {
    rig.fixture
        .module
        .handle_tool(
            &context(),
            ToolCallRequest::new("codemode", json!({"code":code})).with_call_key(key),
            wait,
        )
        .unwrap()
}

fn recorded_warnings(rig: &Rig, result: &Value) -> Vec<Value> {
    let run_id = result["structuredContent"]["run_id"].as_str().unwrap();
    let store = rig.core.store.lock().unwrap().as_ref().unwrap().clone();
    let basal_core::codemode::store::Lookup::Found(run) = store
        .read(|conn| basal_core::codemode::store::lookup(conn, run_id))
        .unwrap()
    else {
        panic!("missing run {run_id}");
    };
    serde_json::from_str(&run.warnings).unwrap()
}

fn held_context() -> Context {
    Context {
        consumer_capabilities: Some(vec!["tool-result/v1".into(), "held-reply/v1".into()]),
        ..context()
    }
}

fn late_result_counts(rig: &Rig) -> (i64, i64) {
    rig.fixture
        .module
        .rt
        .store()
        .read(|conn| {
            Ok((
                conn.query_row("SELECT COUNT(*) FROM codemode_late_results", [], |row| {
                    row.get(0)
                })?,
                conn.query_row(
                    "SELECT COUNT(*) FROM outbox WHERE kind='codemode.late_result_ready'",
                    [],
                    |row| row.get(0),
                )?,
            ))
        })
        .unwrap()
}

#[test]
fn inline_answer_needs_no_late_result_or_wake() {
    let rig = rig("inline-no-late-result", false);
    let reply = call(&rig, "inline-only", "return 42;", Duration::from_secs(180));
    assert_eq!(reply["structuredContent"]["status"], "completed");
    assert_eq!(late_result_counts(&rig), (0, 0));
    let published = rig
        .fixture
        .module
        .rt
        .store()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT published FROM codemode_tool_calls WHERE call_key='inline-only'",
                [],
                |row| row.get::<_, i64>(0),
            )?)
        })
        .unwrap();
    assert_eq!(published, 1);

    let page = rig
        .fixture
        .module
        .handle_tool(
            &held_context(),
            ToolCallRequest::new("late_results", json!({"since":null})),
            Duration::ZERO,
        )
        .unwrap();
    assert_eq!(page["entries"], json!([]));
    assert_eq!(late_result_counts(&rig), (0, 0));
}

#[test]
fn legacy_prefrontal_ack_is_inert_for_the_new_custodian() {
    let rig = rig("late-core-rename", true);
    let store = rig.fixture.module.rt.store();
    store.write(|tx| {
        tx.execute("INSERT INTO codemode_late_acks VALUES ('reserved:prefrontal-core',12684)", [])?;
        for (seq, custodian) in [(2,"reserved:prefrontal"),(3,"reserved:broca"),(4,"reserved:prefrontal")] {
            let entry = cortexkit_role_tool_provider::late_results::LateEntry::new("result", "reserved:prefrontal", "session", 7, custodian, format!("call-{seq}"), format!("event-{seq}"), common::T0 as u64).with_result(json!(seq));
            tx.execute("INSERT INTO codemode_late_results(seq,custodian,entry,event_id,settled_at) VALUES (?1,?2,?3,?4,?5)", rusqlite::params![seq,custodian,serde_json::to_string(&entry).unwrap(),format!("event-{seq}"),common::T0])?;
        }
        Ok(())
    }).unwrap();
    let ctx = Context {
        principal: Principal::Reserved {
            module_id: "prefrontal".into(),
        },
        scope: None,
        ..context()
    };
    let request = |op: &str, args: Value| {
        rig.fixture
            .module
            .handle_tool(&ctx, ToolCallRequest::new(op, args), Duration::ZERO)
    };
    let page = request("late_results", json!({"since":null,"limit":1})).unwrap();
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    assert_eq!(page["entries"][0]["custodian"], "reserved:prefrontal");
    assert_eq!(page["cursor"]["seq"], 2);
    assert_eq!(page["more"], true);
    let mut legacy_cursor = page["cursor"].clone();
    legacy_cursor["seq"] = json!(12684);
    assert!(request("late_results", json!({"since":legacy_cursor})).is_err());
    request("late_results.ack", json!({"through":page["cursor"]})).unwrap();
    let next = request("late_results", json!({"since":page["cursor"]})).unwrap();
    assert_eq!(next["entries"].as_array().unwrap().len(), 1);
    assert_eq!(next["entries"][0]["custodian"], "reserved:prefrontal");
    assert_eq!(next["cursor"]["seq"], 4);
    request("late_results.ack", json!({"through":next["cursor"]})).unwrap();
    request("late_results.ack", json!({"through":page["cursor"]})).unwrap();
    let empty = request("late_results", json!({"since":next["cursor"]})).unwrap();
    assert_eq!(empty["entries"], json!([]));
    assert_eq!(empty["cursor"], next["cursor"]);
    assert_eq!(
        request("late_results", json!({})).unwrap()["entries"],
        json!([])
    );
    store
        .read(|conn| {
            for (custodian, expected) in [
                ("reserved:prefrontal", 4),
                ("reserved:prefrontal-core", 12684),
            ] {
                let seq: i64 = conn.query_row(
                    "SELECT through_seq FROM codemode_late_acks WHERE custodian=?1",
                    [custodian],
                    |r| r.get(0),
                )?;
                assert_eq!(seq, expected);
            }
            let custodian: String =
                conn.query_row("SELECT custodian FROM codemode_late_results", [], |r| {
                    r.get(0)
                })?;
            assert_eq!(custodian, "reserved:broca");
            Ok(())
        })
        .unwrap();
}

#[test]
fn running_reply_is_held_only_when_the_route_declared_both_capabilities() {
    let rig = rig("running-held-gating", false);
    let request = ToolCallRequest::new(
        "codemode",
        json!({"code":"return await tools.echo({n:42});"}),
    )
    .with_call_key("running-held");
    rig.fixture
        .module
        .handle_tool(&context(), request.clone(), Duration::ZERO)
        .unwrap();
    rig.core.wait_sent(1);
    rig.fixture.clock.advance(26_000);
    for capabilities in [
        None,
        Some(vec![]),
        Some(vec!["tool-result/v1".into()]),
        Some(vec!["held-reply/v1".into()]),
        held_context().consumer_capabilities,
    ] {
        let supported = capabilities.as_ref().is_some_and(|caps| caps.len() == 2);
        let context = Context {
            consumer_capabilities: capabilities,
            ..context()
        };
        let reply = rig
            .fixture
            .module
            .handle_tool(&context, request.clone(), Duration::ZERO)
            .unwrap();
        assert_eq!(reply["structuredContent"]["status"], "running");
        assert_eq!(
            reply["structuredContent"]["run_id"],
            basal_module::codemode::run_id("agent", "running-held")
        );
        assert_eq!(
            reply.get("held"),
            supported.then(|| json!({"reason":"running"})).as_ref()
        );
        assert!(
            !reply["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("Waiting on the person")
        );
    }
    rig.core.release();
    let final_reply = rig
        .fixture
        .module
        .handle_tool(&held_context(), request, Duration::from_secs(180))
        .unwrap();
    assert_eq!(final_reply["structuredContent"]["value"], json!({"n":42}));
    assert!(final_reply.get("held").is_none());
    let page = rig
        .fixture
        .module
        .handle_tool(
            &held_context(),
            ToolCallRequest::new("late_results", json!({"since":null})),
            Duration::ZERO,
        )
        .unwrap();
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    assert_eq!(page["entries"][0]["call_key"], "running-held");
    assert_eq!(page["entries"][0]["result"], final_reply);
    assert_eq!(late_result_counts(&rig), (1, 1));
}

#[test]
fn running_reply_mirrors_the_consent_held_call_reason() {
    let rig = rig("running-held-consent", false);
    rig.core.held_provider.store(true, Ordering::SeqCst);
    rig.core.consent_provider.store(true, Ordering::SeqCst);
    let request = ToolCallRequest::new(
        "codemode",
        json!({"code":"return await tools.echo({n:1});"}),
    )
    .with_call_key("person-held");
    rig.fixture
        .module
        .handle_tool(&held_context(), request.clone(), Duration::ZERO)
        .unwrap();
    rig.core.wait_sent(1);
    let state = rig.core.state.lock().unwrap();
    let (state, timeout) = rig
        .core
        .changed
        .wait_timeout_while(state, Duration::from_secs(180), |_| {
            rig.core.late_reads.load(Ordering::SeqCst) == 0
        })
        .unwrap();
    assert!(!timeout.timed_out(), "held call never reached late intake");
    drop(state);
    rig.fixture.clock.advance(26_000);
    let reply = rig
        .fixture
        .module
        .handle_tool(&held_context(), request.clone(), Duration::ZERO)
        .unwrap();
    rig.core.release();
    let final_reply = rig
        .fixture
        .module
        .handle_tool(&held_context(), request, Duration::from_secs(180))
        .unwrap();
    assert_eq!(reply["held"], json!({"reason":"consent"}));
    assert!(
        reply["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("echo (call 1) needs their consent")
    );
    let page = rig
        .fixture
        .module
        .handle_tool(
            &held_context(),
            ToolCallRequest::new("late_results", json!({"since":null})),
            Duration::ZERO,
        )
        .unwrap();
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    assert_eq!(page["entries"][0]["call_key"], "person-held");
    assert_eq!(page["entries"][0]["result"], final_reply);
    assert_eq!(late_result_counts(&rig), (1, 1));
}

#[test]
fn withdraw_by_original_key_cancels_a_running_held_reply() {
    let rig = rig("running-held-withdraw", false);
    let request = ToolCallRequest::new(
        "codemode",
        json!({"code":"return await tools.echo({n:1});"}),
    )
    .with_call_key("withdraw-held");
    rig.fixture
        .module
        .handle_tool(&held_context(), request.clone(), Duration::ZERO)
        .unwrap();
    rig.core.wait_sent(1);
    rig.fixture.clock.advance(26_000);
    let reply = rig
        .fixture
        .module
        .handle_tool(&held_context(), request.clone(), Duration::ZERO)
        .unwrap();
    assert_eq!(reply["held"]["reason"], "running");
    let withdrawn = rig
        .fixture
        .module
        .handle_tool(
            &held_context(),
            ToolCallRequest::new("tool.withdraw", json!({"call_key":"withdraw-held"})),
            Duration::ZERO,
        )
        .unwrap();
    assert_eq!(
        withdrawn,
        json!({"answer":"already_started","outcome":"unknown"})
    );
    let final_reply = rig
        .fixture
        .module
        .handle_tool(&held_context(), request, Duration::ZERO)
        .unwrap();
    assert_eq!(final_reply["structuredContent"]["status"], "cancelled");
    assert!(final_reply.get("held").is_none());
    rig.core.release();
}

#[test]
fn a_description_is_made_to_fit_and_a_wrong_field_is_named() {
    let rig = rig("description-label", false);
    let run = |key: &str, arguments: Value| {
        rig.fixture.module.handle_tool(
            &context(),
            ToolCallRequest::new("codemode", arguments).with_call_key(key),
            Duration::from_secs(10),
        )
    };
    let long = format!("a{}", "é".repeat(1_000));
    for (key, given, stored) in [
        ("lines", "a\nb\r\nc\u{2028}d", "a b c d"),
        ("long", long.as_str(), &long[..1_023]),
    ] {
        let result = run(key, json!({"code":"return 1;","description":given})).unwrap();
        let fields = &result["structuredContent"];
        assert_eq!(fields["status"], "completed", "{result}");
        assert_eq!(fields["description"], stored);
    }
    for (key, arguments, field, message) in [
        (
            "code",
            json!({"code":["return 1;"]}),
            "code",
            "code must be text: the JavaScript program to run.",
        ),
        (
            "size",
            json!({"code":" ".repeat(1024 * 1024 + 1)}),
            "code",
            "code is longer than 1 MiB.",
        ),
        (
            "description",
            json!({"code":"return 1;","description":5}),
            "description",
            "description must be text.",
        ),
    ] {
        let error = run(key, arguments).unwrap_err();
        assert_eq!(error.code, "invalid_request");
        assert_eq!(error.message, message);
        assert_eq!(error.detail.unwrap()["field"], field);
    }
}

#[test]
fn a_slow_withdrawal_does_not_hold_up_another() {
    let rig = rig("parallel-withdraw", false);
    let running = call(
        &rig,
        "slow",
        "return await tools.echo({n:1});",
        Duration::ZERO,
    );
    assert_eq!(running["structuredContent"]["status"], "running");
    rig.core.wait_sent(1);
    let withdraw = |key: &str| {
        rig.fixture
            .module
            .handle_tool(
                &held_context(),
                ToolCallRequest::new("tool.withdraw", json!({"call_key":key})),
                Duration::ZERO,
            )
            .unwrap()
    };
    let wait = Duration::from_secs(60);
    std::thread::scope(|scope| {
        let (closing, closed) = std::sync::mpsc::channel();
        *rig.core.closing.lock().unwrap() = Some(closing);
        let core = rig.core.closes.lock().unwrap();
        let (done, slow) = std::sync::mpsc::channel();
        scope.spawn(move || done.send(withdraw("slow")).unwrap());
        closed.recv_timeout(wait).unwrap();
        let (done, other) = std::sync::mpsc::channel();
        scope.spawn(move || done.send(withdraw("other")).unwrap());
        assert_eq!(
            other
                .recv_timeout(wait)
                .expect("a withdrawal waited for another call's"),
            json!({"answer":"unknown_call"})
        );
        drop(core);
        assert_eq!(
            slow.recv_timeout(wait).unwrap(),
            json!({"answer":"already_started","outcome":"unknown"})
        );
    });
    rig.core.release();
}

fn wait_for(what: &str, done: impl Fn() -> bool) {
    let until = std::time::Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(std::time::Instant::now() < until, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// The one worker this rig started is gone and holds no place in the pool. It
/// starts alongside the scope, so it may outlive the reply for a moment.
fn wait_worker_ended(rig: &Rig) {
    let pool = &rig.fixture.module.codemode_pool;
    wait_for(
        "the worker of a program that never started lives on",
        || {
            let workers = pool.handouts();
            workers.len() == 1 && workers[0].end_reason.is_some() && pool.stats().live == 0
        },
    );
}

#[test]
fn the_worker_is_asked_for_before_core_answers_the_scope_open() {
    let rig = rig("worker-alongside-open", false);
    let (entered, at_open) = mpsc::channel();
    let (resume, parked) = mpsc::channel();
    *rig.core.parked_open.lock().unwrap() = Some(ParkedOpen {
        id: basal_module::codemode::run_id("agent", "alongside"),
        entered,
        resume: parked,
    });
    let pool = &rig.fixture.module.codemode_pool;
    let reply = std::thread::scope(|threads| {
        let program =
            threads.spawn(|| call(&rig, "alongside", "return 42;", Duration::from_secs(180)));
        at_open.recv_timeout(Duration::from_secs(15)).unwrap();
        wait_for("no worker was asked for while the scope opened", || {
            pool.handouts().len() == 1
        });
        resume.send(()).unwrap();
        program.join().unwrap()
    });
    assert_eq!(reply["structuredContent"]["value"], json!(42), "{reply}");
    assert_eq!(pool.handouts().len(), 1, "the program ran on that worker");
}

#[test]
fn core_scope_shapes_and_stamp_mismatch_end_the_worker_without_a_program() {
    let rig = rig("tool-scope-mismatch", false);
    *rig.core.mismatch.lock().unwrap() = true;
    let result = call(&rig, "mismatch", "return 1;", Duration::from_secs(10));
    wait_worker_ended(&rig);
    assert_eq!(result["structuredContent"]["status"], "failed");
    assert_eq!(
        result["structuredContent"]["error"]["code"],
        "scope_mismatch"
    );
    let open = rig.core.opens.lock().unwrap()[0].clone();
    assert_eq!(
        open,
        json!({"agent_id":"agent","invoking_scope":{"ref":"agent-scope","epoch":7},"run_id":open["run_id"],"expires_at_ms":common::T0+2_460_000,"outer_call_key":"mismatch"})
    );
    assert_eq!(
        rig.core.closes.lock().unwrap().as_slice(),
        [json!({"run_id":open["run_id"],"epoch":19})]
    );
    assert_eq!(rig.core.state.lock().unwrap().0, 0);
}

/// A worker session's own scope as core stamps it: core-owned and authorized,
/// kind `worker`, the head it works for named for attribution only, and no
/// agent_id.
fn worker_context(scope_ref: &str) -> Context {
    Context {
        scope: Some(serde_json::from_value::<ScopeStamp>(json!({
            "owner":{"kind":"reserved","module_id":"prefrontal"},"ref":scope_ref,"scope_epoch":5,"kind":"worker",
            "parent":{"owner":{"kind":"reserved","module_id":"prefrontal"},"ref":"agent-scope","scope_epoch":7},
            "attributes":{"on_behalf_of_agent":"agent"},"owner_authorized":true})).unwrap()),
        ..context()
    }
}

#[test]
fn a_worker_scope_runs_a_worker_run_that_names_no_agent() {
    let rig = rig("worker-run", false);
    rig.core.release();
    let result = rig
        .fixture
        .module
        .handle_tool(
            &worker_context("task-1"),
            ToolCallRequest::new(
                "codemode",
                json!({"code":"return await tools.echo({n:3});"}),
            )
            .with_call_key("worker"),
            Duration::from_secs(10),
        )
        .unwrap();
    assert_eq!(
        result["structuredContent"]["status"], "completed",
        "{result}"
    );
    assert_eq!(result["structuredContent"]["value"], json!({"n":3}));
    let id = basal_module::codemode::worker_run_id("task-1", "worker");
    assert_eq!(result["structuredContent"]["run_id"], id);
    // Prefrontal gets the worker's own scope and no agent_id member at all,
    // plus the outer codemode call's key for resolving message tags.
    let open = rig.core.opens.lock().unwrap()[0].clone();
    assert_eq!(
        open,
        json!({"invoking_scope":{"ref":"task-1","epoch":5},"run_id":id,"expires_at_ms":common::T0+2_460_000,"outer_call_key":"worker"})
    );
    // The head is recorded for audit; the run has no agent of its own.
    let recorded: (String, Option<String>, Option<String>) = rig
        .core
        .store
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT agent_id,worker_scope,on_behalf_of_agent FROM codemode_runs WHERE run_id=?1",
                [&id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?)
        })
        .unwrap();
    assert_eq!(
        recorded,
        (String::new(), Some("task-1".into()), Some("agent".into()))
    );
}

#[test]
fn a_worker_run_that_misses_a_tool_is_told_to_ask_its_fonso() {
    let rig = rig("worker-missing-tool", false);
    *rig.core.checker.lock().unwrap() = Some(checks::Checker::Approval);
    rig.core.release();
    let result = rig
        .fixture
        .module
        .handle_tool(
            &worker_context("task-1"),
            ToolCallRequest::new(
                "codemode",
                json!({"code":"return await tools.linear_save_issue({});"}),
            )
            .with_call_key("worker"),
            Duration::from_secs(10),
        )
        .unwrap();
    let run = &result["structuredContent"];
    assert_eq!(run["error"]["code"], "script", "{run}");
    let message = run["error"]["message"].as_str().unwrap();
    assert!(message.contains("Available tools: echo (1)."), "{message}");
    assert!(!message.contains("bash_watch"), "{message}");
    assert!(
        message.contains(
            " Workers have no tools from plugins. If you need one, tell your Fonso what you need.\n"
        ),
        "{message}"
    );
    assert!(!message.contains("directly"), "{message}");
}

#[test]
fn sidekick_run_uses_the_frozen_prefrontal_catalog_without_a_preset() {
    let rig = rig("sidekick-reader", false);
    rig.core.sidekick.store(true, Ordering::SeqCst);
    *rig.core.preset.lock().unwrap() = Some("reader".into());
    // The relay can wrap an onward Error frame in a successful response.
    // The wrapper lacks the required `content` of a tool-result/v1 reply.
    *rig.core.tool_result.lock().unwrap() = Some(json!({"outcome":"provider_error","error":{
        "code":"invalid_request",
        "message":"a tool call on a route bound under a scope must name its catalog preset (\"head\", \"worker\" or \"reader\")"
    }}));
    let mut caller = worker_context("sidekick-scope");
    caller.bind_identity = subc_protocol::BindIdentity::new("opencode", "sidekick-fixture");
    let program = r#"
        const read = await tools.read({});
        try { await tools.grep({}); }
        catch (e) { return [read, {code:e.code, message:e.message, outcome:e.outcome}]; }
    "#;
    let result = rig
        .fixture
        .module
        .handle_tool(
            &caller,
            ToolCallRequest::new("codemode", json!({"code":program})),
            Duration::from_secs(10),
        )
        .unwrap();
    assert_eq!(
        result["structuredContent"]["status"], "completed",
        "{result}"
    );
    assert_eq!(
        result["structuredContent"]["value"],
        json!([{"op":"sidekick.reader.read"}, {
            "code":"reply_unreadable", "message":"missing field `content`", "outcome":"outcome_unknown"
        }]),
    );
    let open = &rig.core.opens.lock().unwrap()[0];
    assert!(open.get("agent_id").is_none());
    assert_eq!(
        open["invoking_scope"],
        json!({"ref":"sidekick-scope","epoch":5})
    );
    assert_eq!(
        rig.core.catalog_arguments.lock().unwrap().as_slice(),
        [json!({"params":{}})]
    );
    assert_eq!(
        rig.core.tool_presets.lock().unwrap().as_slice(),
        [
            ("prefrontal".to_owned(), None),
            ("prefrontal".to_owned(), None)
        ]
    );
}

#[test]
fn a_scope_naming_neither_an_agent_nor_a_worker_is_refused_before_core_is_asked() {
    let rig = rig("worker-run-refused", false);
    let shapes = [
        // A head's scope with no `agent_id`, even though it names an `on_behalf_of_agent`.
        json!({"kind":"head","attributes":{"on_behalf_of_agent":"agent"},"owner_authorized":true}),
        // A worker scope core does not vouch for.
        json!({"kind":"worker","attributes":{"on_behalf_of_agent":"agent"},"owner_authorized":false}),
        // A worker run's own scope: codemode never runs inside a run.
        json!({"kind":"worker","attributes":{"on_behalf_of_agent":"agent","run_id":"r"},"owner_authorized":true}),
    ];
    for shape in shapes {
        let mut stamp = json!({"owner":{"kind":"reserved","module_id":"prefrontal"},"ref":"task-1","scope_epoch":5});
        stamp
            .as_object_mut()
            .unwrap()
            .extend(shape.as_object().unwrap().clone());
        let caller = Context {
            scope: Some(serde_json::from_value::<ScopeStamp>(stamp).unwrap()),
            ..context()
        };
        let error = rig
            .fixture
            .module
            .handle_tool(
                &caller,
                ToolCallRequest::new("codemode", json!({"code":"return 1;"})).with_call_key("x"),
                Duration::from_secs(10),
            )
            .unwrap_err();
        assert_eq!(error.code, "scope_mismatch", "{shape}");
    }
    assert!(rig.core.opens.lock().unwrap().is_empty());
}

#[test]
fn refused_open_preserves_core_code_and_detail_and_ends_the_worker() {
    for (code, detail) in [
        ("not_granted", None),
        ("expiry_too_far", Some(json!({"ceiling_ms":2_700_000}))),
        (
            "codemode_unavailable",
            Some(json!({"reason":"core_unscoped"})),
        ),
    ] {
        let rig = rig(code, false);
        *rig.core.refusal.lock().unwrap() = Some(match detail.clone() {
            Some(detail) => WireError::RefusedDetails {
                code: code.into(),
                message: "core refusal".into(),
                detail,
            },
            None => WireError::Refused {
                code: code.into(),
                message: "core refusal".into(),
            },
        });
        let result = call(&rig, code, "return 1;", Duration::from_secs(10));
        wait_worker_ended(&rig);
        assert_eq!(result["structuredContent"]["status"], code);
        assert_eq!(result["structuredContent"]["error"]["code"], code);
        assert_eq!(
            result["structuredContent"]["error"]["message"],
            "core refusal"
        );
        assert_eq!(result["structuredContent"].get("detail"), detail.as_ref());
        assert!(rig.core.closes.lock().unwrap().is_empty());
        assert_eq!(rig.core.state.lock().unwrap().0, 0);
    }
}

#[test]
fn scope_causes_stay_in_the_record_but_not_in_the_program_report() {
    for (detail, visible) in [
        (json!({"causes":[{"code":"app_only"}]}), None),
        (
            json!({"causes":[{"code":"app_only"}],"reason":"pending"}),
            Some(json!({"reason":"pending"})),
        ),
        (json!({}), Some(json!({}))),
    ] {
        let rig = rig("scope-causes", false);
        *rig.core.refusal.lock().unwrap() = Some(WireError::RefusedDetails {
            code: "not_granted".into(),
            message: "not available".into(),
            detail: detail.clone(),
        });
        let result = call(&rig, "start", "return 1;", Duration::from_secs(10));
        let fields = &result["structuredContent"];
        assert_eq!(fields["error"]["code"], "not_granted");
        assert_eq!(fields["error"].get("detail"), visible.as_ref());
        assert_eq!(fields.get("detail"), visible.as_ref());
        let warnings = fields["warnings"].as_array().unwrap();
        assert_eq!(warnings.len(), usize::from(visible.is_some()));
        assert!(!result.to_string().contains("app_only"));
        assert_eq!(recorded_warnings(&rig, &result)[0]["detail"], detail);
    }
}

#[test]
fn a_program_that_could_not_start_says_so_in_plain_words() {
    use basal_host::flow_refusal::{FlowRefusal, RefusalReason};
    let mut ended = FlowRefusal::new(RefusalReason::ScopeEnded, "", "");
    ended.message = Some("the session's scope ended".into());
    ended.detail = Some(json!({"scope":"agent-scope"}));
    for (error, code, message) in [
        (
            WireError::Typed(ended),
            "scope_ended",
            "the session's scope ended",
        ),
        (
            WireError::NeverSent("request not sent: broken pipe".into()),
            "codemode_unavailable",
            "The program did not start, so nothing ran: the connection to Agent Coordination failed. Try again in a moment.",
        ),
        (
            WireError::TimedOut("30s".into()),
            "codemode_unavailable",
            "The program did not start, so nothing ran: Agent Coordination did not answer in time. Try again in a moment.",
        ),
    ] {
        let refused = matches!(error, WireError::Typed(_));
        let rig = rig("plain-start-error", false);
        *rig.core.refusal.lock().unwrap() = Some(error);
        let result = call(&rig, "start", "return 1;", Duration::from_secs(10));
        let fields = &result["structuredContent"];
        assert_eq!(fields["error"]["code"], code, "{result}");
        assert_eq!(fields["error"]["message"], message);
        // A refusal opened nothing. After a lost answer the scope may be open,
        // so basal opens it again to learn its epoch and close it.
        let opens = rig.core.opens.lock().unwrap().len();
        assert_eq!(opens, if refused { 1 } else { 2 }, "{code}");
        if refused {
            // No warning says that the scope could not be closed.
            let warnings = fields["warnings"].as_array().unwrap();
            assert_eq!(warnings.len(), 1, "{warnings:?}");
            assert_eq!(warnings[0]["code"], "core_refusal_detail");
            assert_eq!(fields["error"]["detail"], json!({"scope":"agent-scope"}));
        }
        let text = result["content"][0]["text"].as_str().unwrap();
        for debug in ["NeverSent", "TimedOut", "Typed(", "Some("] {
            assert!(!text.contains(debug), "{text}");
        }
    }
}

#[test]
fn withdrawing_or_stopping_a_finished_program_reports_it_as_finished() {
    for stop in [false, true] {
        let rig = rig("finished-then-withdrawn", false);
        rig.core.held_provider.store(true, Ordering::SeqCst);
        rig.core.acks_fail.store(true, Ordering::SeqCst);
        let running = call(
            &rig,
            "finished",
            "return (await tools.echo({n:1})).n + 41;",
            Duration::ZERO,
        );
        assert_eq!(running["structuredContent"]["status"], "running");
        rig.core.wait_sent(1);
        rig.core.release();
        let until = std::time::Instant::now() + Duration::from_secs(180);
        while !rig.fixture.module.program_value_held_for_test() {
            assert!(std::time::Instant::now() < until, "the program never ended");
            std::thread::sleep(Duration::from_millis(5));
        }
        let request = if stop {
            cortexkit_role_tool_provider::stop_session::StopSessionArguments::new("stop")
                .into_request()
        } else {
            ToolCallRequest::new("tool.withdraw", json!({"call_key":"finished"}))
        };
        let answer = rig
            .fixture
            .module
            .handle_tool(&context(), request, Duration::ZERO)
            .unwrap();
        let result = call(&rig, "finished", "", Duration::ZERO);
        assert_eq!(result["structuredContent"]["status"], "completed");
        assert_eq!(result["structuredContent"]["value"], 42);
        if stop {
            assert_eq!(answer["items"][0]["outcome"], "already_finished");
        } else {
            assert_eq!(
                answer,
                json!({"answer":"completed","result":result,"result_retained":true})
            );
        }
    }
}

#[test]
fn a_provider_code_that_is_not_snake_case_reaches_its_caller_and_no_one_else() {
    let rig = rig("foreign-code", false);
    *rig.core.tool_refusal.lock().unwrap() = Some(WireError::Refused {
        code: "Not-Found".into(),
        message: "no such record".into(),
    });
    let running = call(
        &rig,
        "refused",
        "return await tools.echo({n:1});",
        Duration::ZERO,
    );
    assert_eq!(running["structuredContent"]["status"], "running");
    rig.core.wait_sent(1);
    rig.core.release();
    let result = call(&rig, "refused", "", Duration::from_secs(180));
    assert_eq!(result["isError"], true);
    assert_eq!(result["errorCode"], "provider_error");
    assert_eq!(result["structuredContent"]["error"]["code"], "Not-Found");

    let mut other = context();
    other.scope.as_mut().unwrap().attributes.agent_id = Some("other-agent".into());
    let answer = rig
        .fixture
        .module
        .handle_tool(
            &other,
            ToolCallRequest::new("codemode", json!({"code":"return 7;"})).with_call_key("other"),
            Duration::from_secs(180),
        )
        .unwrap();
    assert_eq!(answer["structuredContent"]["value"], 7);

    let late = rig
        .fixture
        .module
        .handle_tool(
            &context(),
            ToolCallRequest::new("late_results", json!({})),
            Duration::ZERO,
        )
        .unwrap();
    assert_eq!(late["entries"][0]["result"], result);
}

#[test]
fn retried_key_attaches_to_running_run_and_finished_result() {
    let rig = rig("tool-attach", false);
    let first = call(
        &rig,
        "retry",
        "return await tools.echo({n:1});",
        Duration::ZERO,
    );
    rig.core.wait_sent(1);
    let retry = call(&rig, "retry", "not JavaScript", Duration::ZERO);
    assert_eq!(first, retry);
    assert_eq!(rig.core.opens.lock().unwrap().len(), 1);
    assert_eq!(rig.core.state.lock().unwrap().0, 1);
    rig.core.release();
    let result = call(&rig, "retry", "return 999;", Duration::from_secs(10));
    assert_eq!(result["structuredContent"]["status"], "completed");
    assert_eq!(result["structuredContent"]["value"], json!({"n":1}));
    assert_eq!(
        call(&rig, "retry", "return 999;", Duration::from_secs(1)),
        result
    );
    // The answer doesn't wait for the scope's close.
    wait_for("the run's scope stays open", || {
        !rig.core.closes.lock().unwrap().is_empty()
    });
    assert_eq!(rig.core.closes.lock().unwrap().len(), 1);
}

#[test]
fn keyless_calls_run_twice_have_no_withdrawal_or_late_result_and_warn() {
    let rig = rig("tool-keyless", false);
    rig.core.release();
    for _ in 0..2 {
        let result = rig
            .fixture
            .module
            .handle_tool(
                &held_context(),
                ToolCallRequest::new(
                    "codemode",
                    json!({"code":"return await tools.echo({n:1});"}),
                ),
                Duration::ZERO,
            )
            .unwrap();
        assert_eq!(result["structuredContent"]["status"], "completed");
        assert!(result.get("held").is_none());
        assert_eq!(result["structuredContent"]["keyless"], true);
        assert!(
            result["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("had no key and can't be recovered")
        );
    }
    let opens = rig.core.opens.lock().unwrap();
    assert_eq!(opens.len(), 2);
    assert_ne!(opens[0]["run_id"], opens[1]["run_id"]);
    assert_eq!(rig.core.state.lock().unwrap().0, 2);
    for request in [
        ToolCallRequest::new("tool.withdraw", json!({"call_key":"not-held"})),
        ToolCallRequest::new("late_results", json!({"since":null})),
    ] {
        let result = rig
            .fixture
            .module
            .handle_tool(&context(), request, Duration::ZERO)
            .unwrap();
        assert!(result["answer"] == "unknown_call" || result["entries"] == json!([]));
    }
}

#[test]
fn tool_manifest_description_and_schema_are_pinned_and_old_entries_are_gone() {
    use subc_protocol::manifest::ProviderRole;
    let manifest = basal_module::manifest::manifest();
    assert!(
        manifest
            .capabilities
            .as_ref()
            .unwrap()
            .provides
            .iter()
            .any(|cap| cap == "tool-provider/v1")
    );
    let tools = manifest
        .provides
        .iter()
        .find_map(|role| match role {
            ProviderRole::ToolProvider { tools, .. } => Some(tools),
            _ => None,
        })
        .unwrap();
    assert_eq!(tools.len(), 2);
    assert_eq!(tools[0].name, "codemode");
    assert_eq!(
        tools[0].description.as_deref().unwrap(),
        include_str!("fixtures/codemode-description.txt").trim_end()
    );
    assert_eq!(tools[0].schema, basal_module::tool::schema());
    let rig = rig("old-entry-removed", true);
    for op in ["codemode.run", "codemode.result", "codemode.cancel"] {
        assert!(
            !basal_module::manifest::OPERATIONS
                .iter()
                .any(|(name, _, _)| *name == op)
        );
        assert_eq!(
            rig.fixture
                .module
                .handle(&basal_module::caller::Caller::Core, op, json!({}))
                .unwrap_err()
                .code,
            "unknown_method"
        );
        assert!(!include_str!("../../../docs/ops.md").contains(&format!("`{op}`")));
        assert!(!include_str!("../../../docs/ops.md").contains(&format!("## {op}\n")));
    }
}

#[test]
fn tools_model_is_reported_as_a_missing_tool() {
    let rig = rig("missing-model", false);
    rig.core.release();
    let result = call(
        &rig,
        "missing-model",
        "return await tools.model({prompt:'hello'});",
        Duration::from_secs(10),
    );
    let run = &result["structuredContent"];
    assert_eq!(run["status"], "failed");
    assert_eq!(run["error"]["code"], "script", "{run}");
    assert_eq!(run["call_count"], 0);
    let message = run["error"]["message"].as_str().unwrap();
    assert_eq!(
        message,
        "TypeError: tools.model is not available in this codemode run. Available tools: echo (1). Not every tool is available inside programs; call a missing one directly, outside the program. To wait inside a program, use waitFor or sleep.\nat line 1: return await tools.model({prompt:'hello'});"
    );
    assert_eq!(rig.core.state.lock().unwrap().0, 0);
}

#[test]
fn invalid_input_rejection_renders_the_schema_diagnostic_as_plain_text() {
    let rig = rig("invalid-input-message", false);
    rig.core.release();
    let result = call(
        &rig,
        "invalid-input",
        "return await tools.echo({});",
        Duration::from_secs(10),
    );
    let run = &result["structuredContent"];
    assert_eq!(run["status"], "failed");
    assert_eq!(run["error"]["code"], "invalid_input");
    let message = run["error"]["message"].as_str().unwrap();
    assert!(
        message.starts_with("echo (call 1) failed: echo: invalid input: "),
        "{message}"
    );
    assert!(
        message.contains("missing required field \"n\""),
        "{message}"
    );
    assert!(message.ends_with("echo takes: n (required)."), "{message}");
    assert!(
        result["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains(message)
    );
    assert_eq!(rig.core.state.lock().unwrap().0, 0);
}

#[test]
fn daemon_schema_not_program_arguments_governs_dispatch_and_result_renders() {
    let rig = rig("tool-schema", false);
    rig.core.release();
    let result = call(
        &rig,
        "schema",
        "console.log('partial'); try { await tools.echo({n:'wrong'}); } catch (e) { console.log(e.code); } return {answer:42};",
        Duration::from_secs(10),
    );
    assert_eq!(result["structuredContent"]["status"], "completed");
    assert!(result["structuredContent"].get("description").is_none());
    assert_eq!(result["structuredContent"]["value"], json!({"answer":42}));
    assert_eq!(
        result["structuredContent"]["calls"][0]["code"],
        "invalid_input"
    );
    assert_eq!(rig.core.state.lock().unwrap().0, 0);
    let text = result["content"][0]["text"].as_str().unwrap();
    for section in [
        "completed",
        "person wait",
        "Return value:",
        "Output:",
        "partial",
        "echo | refused | false",
    ] {
        assert!(text.contains(section), "{text}");
    }
    let result = rig
        .fixture
        .module
        .handle_tool(
            &context(),
            ToolCallRequest::new("codemode", json!({"code":"return 1;","agent_id":"forged"}))
                .with_call_key("override"),
            Duration::ZERO,
        )
        .unwrap_err();
    assert_eq!(result.code, "invalid_request");
    assert_eq!(rig.core.opens.lock().unwrap().len(), 1);
}

#[test]
fn codemode_workers_are_separate_from_flow_pool_and_never_shared() {
    let rig = rig("codemode-pools", false);
    let before = rig.fixture.module.pool.stats();
    for key in ["one", "two"] {
        call(&rig, key, "return await tools.echo({n:1});", Duration::ZERO);
    }
    rig.core.wait_sent(2);
    assert_eq!(rig.fixture.module.pool.stats(), before);
    let workers = rig.fixture.module.codemode_pool.handouts();
    assert_eq!(workers.len(), 2);
    assert_ne!(workers[0].pid, workers[1].pid);
    assert!(
        workers
            .iter()
            .all(|worker| worker.binding == basal_module::pool::Binding::Codemode)
    );
    rig.core.release();
    for key in ["one", "two"] {
        assert_eq!(
            call(&rig, key, "", Duration::from_secs(10))["structuredContent"]["status"],
            "completed"
        );
    }
    assert_eq!(
        call(&rig, "three", "return 3;", Duration::from_secs(10))["structuredContent"]["value"],
        3
    );
    let workers = rig.fixture.module.codemode_pool.handouts();
    assert_eq!(workers.len(), 3);
    assert!(
        workers[..2]
            .iter()
            .all(|worker| worker.pid != workers[2].pid)
    );
}

#[test]
fn codemode_pool_retires_even_an_unused_lease() {
    let rig = rig("codemode-unused", false);
    for _ in 0..2 {
        drop(
            rig.fixture
                .module
                .codemode_pool
                .acquire(basal_module::pool::Binding::Codemode)
                .unwrap(),
        );
        assert_eq!(rig.fixture.module.codemode_pool.stats().live, 0);
    }
    let workers = rig.fixture.module.codemode_pool.handouts();
    assert_ne!(workers[0].pid, workers[1].pid);
}

#[cfg(target_os = "linux")]
#[test]
fn codemode_linux_worker_address_space_equals_protocol_limit() {
    let rig = rig("codemode-limit", false);
    call(
        &rig,
        "limit",
        "return await tools.echo({n:1});",
        Duration::ZERO,
    );
    rig.core.wait_sent(1);
    let pid = rig.fixture.module.codemode_pool.handouts()[0].pid;
    let mut limits = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // The null new-limit pointer reads the live child without changing it.
    assert_eq!(
        unsafe {
            libc::prlimit(
                pid as libc::pid_t,
                libc::RLIMIT_AS,
                std::ptr::null(),
                &mut limits,
            )
        },
        0
    );
    assert_eq!(limits.rlim_cur, basal_proto::CODEMODE_ADDRESS_SPACE_BYTES);
    assert_eq!(limits.rlim_max, basal_proto::CODEMODE_ADDRESS_SPACE_BYTES);
    rig.core.release();
    assert_eq!(
        call(&rig, "limit", "", Duration::from_secs(10))["structuredContent"]["status"],
        "completed"
    );
}

#[test]
fn codemode_engine_budgets_still_apply_end_to_end() {
    for (code, status) in [
        (
            "return new ArrayBuffer(1024 * 1024).byteLength;",
            "completed",
        ),
        (
            "try { new ArrayBuffer(80 * 1024 * 1024); } catch (_) {} return 4;",
            "budget_exhausted:memory",
        ),
        (
            "function f() { return f(); } try { f(); } catch (_) {} return 4;",
            "budget_exhausted:stack",
        ),
        ("while (true) {}", "budget_exhausted:js_cpu"),
    ] {
        let rig = rig("codemode-budgets", false);
        let result = call(&rig, "budget", code, Duration::from_secs(180));
        assert_eq!(result["structuredContent"]["status"], status, "{result}");
        if let Some(budget) = status.strip_prefix("budget_exhausted:") {
            assert_eq!(result["isError"], true);
            assert_eq!(result["errorCode"], "budget_exhausted");
            assert_eq!(result["structuredContent"]["budget"], budget);
        } else {
            assert!(result.get("isError").is_none());
        }
    }
}

fn shutdown_module(tag: &str) -> (basal_module::module::Module, std::path::PathBuf, Arc<Core>) {
    let dir = common::scratch(tag);
    let core = Arc::new(Core::default());
    let pool = common::pool_config(&common::Options::default());
    let module = basal_module::module::Module::start(
        basal_module::module::ModuleConfig {
            store_path: dir.join("basal.db"),
            durability: basal_core::Durability::throwaway(),
            runtime: basal_core::Config {
                clock: basal_core::Clock::manual(common::T0),
                ..Default::default()
            },
            pool: pool.clone(),
            engine: Default::default(),
            dry_run: basal_module::dryrun::DryRunConfig::new(dir.join("dry-run")),
        },
        Hosts {
            host: Arc::new(core.host.clone()),
            transport: core.clone(),
            catalog: Arc::new(MockCatalog::standard()),
            consent: Arc::new(MockConsent::new()),
            hooks: Arc::new(NoHooks),
        },
        Arc::new(basal_module::pool::ProcessSpawner::new(&pool)),
    )
    .unwrap();
    module
        .handle_tool(
            &context(),
            ToolCallRequest::new(
                "codemode",
                json!({"code":"return await tools.echo({n:1});"}),
            )
            .with_call_key("held"),
            Duration::ZERO,
        )
        .unwrap();
    core.wait_sent(1);
    (module, dir, core)
}

#[test]
fn codemode_shutdown_after_store_cut_revokes_a_held_worker() {
    let (module, dir, core) = shutdown_module("codemode-cut");
    let workers = module.codemode_pool.clone();
    assert_eq!(workers.stats().busy, 1);
    module.rt.store().cut();
    let (done, receiver) = std::sync::mpsc::channel();
    let dropping = std::thread::spawn(move || {
        drop(module);
        done.send(()).unwrap();
    });
    let result = receiver.recv_timeout(Duration::from_secs(2));
    if result.is_err() {
        core.release();
    }
    dropping.join().unwrap();
    result.expect("shutdown must not wait on a held provider");
    assert_eq!(workers.stats().busy, 0);
    core.release();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn module_drop_releases_codemode_store_before_a_held_provider_returns() {
    let (module, dir, core) = shutdown_module("codemode-drop");
    let (done, receiver) = std::sync::mpsc::channel();
    let dropping = std::thread::spawn(move || {
        drop(module);
        done.send(()).unwrap();
    });
    let result = receiver.recv_timeout(Duration::from_secs(2));
    if result.is_err() {
        core.release();
    }
    dropping.join().unwrap();
    result.expect("shutdown must not retain a store through a provider");
    let store = basal_core::Store::open(dir.join("basal.db"), basal_core::Durability::throwaway());
    core.release();
    let store = store.expect("writer lease retained after drop");
    let (status, code): (String, String) = store
        .read(|conn| {
            Ok(
                conn.query_row("SELECT status,error_code FROM codemode_runs", [], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })?,
            )
        })
        .unwrap();
    assert_eq!(
        (status.as_str(), code.as_str()),
        ("interrupted", "basal_restarted")
    );
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn unhandled_rejections_warn_but_handled_rejections_and_logs_do_not() {
    let rig = rig("unhandled", false);
    let result = rig.fixture.module.handle_tool(&context(),ToolCallRequest::new("codemode",json!({
        "code":"Promise.reject('unobserved'); Promise.reject('handled').catch(() => {}); console.log('not a warning'); return 1;",
        "limits":{"output_bytes":1}})).with_call_key("unhandled"),Duration::from_secs(10)).unwrap();
    assert_eq!(result["structuredContent"]["status"], "completed");
    assert_eq!(result["structuredContent"]["value"], 1);
    assert_eq!(result["structuredContent"]["output"], "");
    let warnings = result["structuredContent"]["warnings"].as_array().unwrap();
    let rejections: Vec<_> = warnings
        .iter()
        .filter(|warning| warning["code"] == "unhandled_rejection")
        .collect();
    assert_eq!(rejections.len(), 1);
    assert_eq!(rejections[0]["message"], "unobserved");
    assert!(
        result["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("Warning: unobserved")
    );
}

#[test]
fn catalog_generation_tracks_content_and_schema_pins_refuse_changes() {
    use cortexkit_role_tool_provider::call::SchemaPin;
    let all = basal_module::tool::catalog(json!({"params":{}})).unwrap();
    let head = basal_module::tool::catalog(json!({"preset":"head","params":{}})).unwrap();
    let worker = basal_module::tool::catalog(json!({"preset":"worker","params":{}})).unwrap();
    let digest = basal_module::tool::catalog(json!({"params":{},"digest_only":true})).unwrap();
    let names = |catalog: &Value| {
        catalog["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(names(&all), ["codemode", "flow"]);
    assert_eq!(head["tools"], all["tools"]);
    assert_eq!(names(&worker), ["codemode"]);
    assert_eq!(all["tools"][1]["result_format"], "tool-result/v1");
    assert_eq!(all["catalog_digest"], digest["catalog_digest"]);
    assert_eq!(all["generation"], digest["generation"]);
    assert_eq!(head["generation"], all["generation"]);
    assert_eq!(worker["generation"], head["generation"]);
    assert_ne!(head["catalog_digest"], all["catalog_digest"]);
    assert_ne!(worker["catalog_digest"], head["catalog_digest"]);
    let codemode = basal_module::tool::catalog_tool();
    let rig = rig("schema-pins", false);
    for (pin, code) in [
        (
            SchemaPin::new("codemode", "0".repeat(64), 1),
            "tool_schema_changed",
        ),
        (
            SchemaPin::new("codemode", codemode.schema_digest, 999),
            "tool_semantics_changed",
        ),
    ] {
        let error = rig
            .fixture
            .module
            .handle_tool(
                &context(),
                ToolCallRequest::new("codemode", json!({"code":"return 1;"}))
                    .with_call_key("pinned")
                    .with_schema_pin(&pin),
                Duration::ZERO,
            )
            .unwrap_err();
        assert_eq!(error.code, code);
    }
    assert!(rig.core.opens.lock().unwrap().is_empty());
    assert!(rig.fixture.module.codemode_pool.handouts().is_empty());
}

#[test]
fn shipped_schema_pins_codemode() {
    use cortexkit_role_tool_provider::{call::SchemaPin, catalog::schema_digest};

    let current = basal_module::tool::catalog_tool().schema_digest;
    let rig = rig("shipped-schema-pins", false);
    let pinned = |digest: &str, key: &str| {
        ToolCallRequest::new(
            "codemode",
            json!({"code":"return 42;","limits":{"tool_calls":1}}),
        )
        .with_schema_pin(&SchemaPin::new("codemode", digest, 1))
        .with_call_key(key)
    };
    for schema in [
        include_str!("../src/schema_history/codemode-c917d2eb.json"),
        include_str!("../src/schema_history/codemode-30a862f9.json"),
    ] {
        let old = schema_digest(&serde_json::from_str(schema).unwrap()).unwrap();
        assert_ne!(old, current);
        let reply = rig
            .fixture
            .module
            .handle_tool(&context(), pinned(&old, &old), Duration::from_secs(180))
            .unwrap();
        assert_eq!(reply["structuredContent"]["status"], "completed");
    }

    let unknown = "0".repeat(64);
    let error = rig
        .fixture
        .module
        .handle_tool(&context(), pinned(&unknown, "unknown"), Duration::ZERO)
        .unwrap_err();
    assert_eq!(error.code, "tool_schema_changed");
    assert_eq!(
        error.detail,
        Some(json!({"tool":"codemode","expected":unknown,"current":current}))
    );
}

#[test]
fn a_pin_of_the_current_major_runs_and_another_major_is_refused() {
    let rig = rig("major-pins", false);
    let current = basal_module::tool::catalog_tool().schema_digest;
    // A definition this release doesn't know. After a rollback, chats still
    // pin the later release's.
    let later = "0".repeat(64);
    let run = |digest: &str, major: u64, key: &str, arguments: Value| {
        let mut request = ToolCallRequest::new("codemode", arguments).with_call_key(key);
        request.schema_pin = Some(format!("tp2:codemode:{digest}:{major}"));
        rig.fixture
            .module
            .handle_tool(&context(), request, Duration::from_secs(180))
    };
    for (key, digest) in [("current", &current), ("later", &later)] {
        let reply = run(digest, 1, key, json!({"code":"return 42;"})).unwrap();
        assert_eq!(reply["structuredContent"]["status"], "completed");
        // This caller's definition has `run_id`, so it may read on.
        let run_id = &reply["structuredContent"]["run_id"];
        let read = run(digest, 1, &format!("read-{key}"), json!({"run_id":run_id})).unwrap();
        assert_ne!(read["isError"], true, "{read}");
    }
    let error = run(
        &later,
        1,
        "argument",
        json!({"code":"return 42;","locale":"en"}),
    )
    .unwrap_err();
    assert_eq!(error.code, "invalid_request");
    let error = run(&current, 2, "major", json!({"code":"return 42;"})).unwrap_err();
    assert_eq!(error.code, "tool_major_changed");
    assert_eq!(
        error.detail,
        Some(json!({"tool":"codemode",
            "expected":format!("tp2:codemode:{current}:2"),
            "current":format!("tp2:codemode:{current}:1")}))
    );
    assert_eq!(rig.fixture.module.codemode_pool.handouts().len(), 2);
}

#[test]
fn forwarded_bind_identity_is_configuration_not_agent_authority() {
    let rig = rig("bind-identity", false);
    rig.core.release();
    let mut caller = context();
    caller.bind_identity = subc_protocol::BindIdentity::new("forged-agent", "agent:forged");
    let expected = caller.bind_identity.clone();
    let result = rig
        .fixture
        .module
        .handle_tool(
            &caller,
            ToolCallRequest::new(
                "codemode",
                json!({
        "code":"return await tools.echo({n:1});"}),
            )
            .with_call_key("identity"),
            Duration::from_secs(10),
        )
        .unwrap();
    assert_eq!(result["structuredContent"]["status"], "completed");
    assert_eq!(rig.core.identities.lock().unwrap().as_slice(), [expected]);
    // Admission-time catalog reads use a headless runner's harness and session.
    // The admitted run scope supplies project attribution for all child routes.
    let reads = rig.core.catalog_identities.lock().unwrap().clone();
    assert_eq!(reads.len(), 2, "role.describe and tool.catalog");
    for read in &reads {
        assert_eq!(read.harness, "runner");
        let wire = serde_json::to_value(read).unwrap();
        assert!(wire.get("project_root").is_none());
        assert!(wire.get("project_id").is_none());
        assert!(read.session.starts_with("basal:codemode:"));
    }
    assert_eq!(rig.core.opens.lock().unwrap()[0]["agent_id"], "agent");
    *rig.core.mismatch.lock().unwrap() = true;
    let result = rig
        .fixture
        .module
        .handle_tool(
            &caller,
            ToolCallRequest::new("codemode", json!({"code":"return 1;"}))
                .with_call_key("identity-mismatch"),
            Duration::from_secs(10),
        )
        .unwrap();
    assert_eq!(
        result["structuredContent"]["error"]["code"],
        "scope_mismatch"
    );
    assert_eq!(rig.core.identities.lock().unwrap().len(), 1);
}

#[test]
fn admission_reads_catalogs_on_the_run_scope_core_opened() {
    let rig = rig("catalog-run-scope", false);
    rig.core.release();
    let result = call(
        &rig,
        "catalog-scope",
        "return await tools.echo({n:1});",
        Duration::from_secs(10),
    );
    assert_eq!(
        result["structuredContent"]["status"], "completed",
        "{result}"
    );
    assert!(
        result["structuredContent"]["warnings"]
            .as_array()
            .is_none_or(Vec::is_empty),
        "{result}"
    );
    let run_id = rig.core.opens.lock().unwrap()[0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let expected = subc_protocol::scope::ScopeSelector::new(
        Principal::Reserved {
            module_id: "prefrontal".into(),
        },
        run_id,
        Some(19),
    );
    assert_eq!(
        rig.core.catalog_scopes.lock().unwrap().as_slice(),
        [expected.clone(), expected],
        "role.describe and tool.catalog both go over the run's own scope"
    );
    assert_eq!(
        rig.core.catalog_arguments.lock().unwrap().as_slice(),
        [json!({"params":{}})],
        "a catalog read without a core preset names none"
    );
    assert_eq!(
        rig.core.tool_presets.lock().unwrap().as_slice(),
        [("mock".to_owned(), None)]
    );
}

/// Core chose a preset for the run. Both providers list their tools without a
/// preset, so only AFT's tool call carries the preset it advertises.
#[test]
fn core_run_scope_preset_reaches_only_providers_that_list_it() {
    let rig = rig("catalog-preset", false);
    *rig.core.preset.lock().unwrap() = Some("worker".into());
    rig.core.two_providers.store(true, Ordering::SeqCst);
    rig.core.release();
    let result = call(
        &rig,
        "catalog-preset",
        "const a = await tools.aft_read({n:1}); const c = await tools.cerebellum_recall({n:2}); return [a, c];",
        Duration::from_secs(10),
    );
    assert_eq!(
        result["structuredContent"]["status"], "completed",
        "{result}"
    );
    assert_eq!(
        result["structuredContent"]["value"],
        json!([{"n":1},{"n":2}]),
        "{result}"
    );
    assert_eq!(
        rig.core.catalog_arguments.lock().unwrap().as_slice(),
        [json!({"params":{}}), json!({"params":{}})],
        "both providers list tools in their first catalog read"
    );
    assert_eq!(
        rig.core.tool_presets.lock().unwrap().as_slice(),
        [
            ("aft".to_owned(), Some("worker".to_owned())),
            ("cerebellum".to_owned(), None)
        ],
        "only the call to the provider serving presets carries the run's preset"
    );
}

#[test]
fn tool_result_errors_reach_programs_with_provider_detail() {
    let detail = json!({"code":"rate_limited","message":"slow down","retry_after_ms":1500});
    let mut large_detail = detail.clone();
    large_detail["padding"] = json!("x".repeat(basal_proto::MAX_DETAIL_BYTES + 1));
    for late in [false, true] {
        for detail in [Some(detail.clone()), None, Some(large_detail.clone())] {
            let rig = rig("tool-result-error-detail", false);
            rig.core.held_provider.store(late, Ordering::SeqCst);
            let mut reply = json!({
                "content":[{"type":"text","text":"rate limited"}],
                "isError":true,
                "errorCode":"rate_limited"
            });
            if let Some(detail) = &detail {
                reply["structuredContent"] = detail.clone();
            }
            *rig.core.tool_result.lock().unwrap() = Some(reply);
            let program = r#"
                try {
                    await tools.echo({n:20});
                    return {unexpected_success: true};
                } catch (e) {
                    const {padding, ...detail} = e.detail ?? {};
                    return {
                        code: e.code,
                        message: e.message,
                        detail: e.detail === undefined ? null : detail,
                        retry_after_ms: e.detail?.retry_after_ms ?? null,
                        padding_length: padding?.length ?? 0,
                        padding_intact: padding === undefined || padding === 'x'.repeat(padding.length)
                    };
                }
            "#;
            if late {
                assert_eq!(
                    call(&rig, "detail-key", program, Duration::from_millis(20))["structuredContent"]
                        ["status"],
                    "running"
                );
                rig.core.wait_sent(1);
                rig.core.release();
            }
            let result = call(&rig, "detail-key", program, Duration::from_secs(180));
            let result = &result["structuredContent"];
            assert_eq!(result["status"], "completed", "{result}");
            assert_eq!(result["value"]["code"], "rate_limited");
            assert_eq!(result["value"]["message"], "rate limited");
            assert_eq!(
                result["value"]["retry_after_ms"],
                if detail.is_some() {
                    json!(1500)
                } else {
                    Value::Null
                }
            );
            let mut expected_detail = detail.unwrap_or(Value::Null);
            let padding = expected_detail
                .as_object_mut()
                .and_then(|detail| detail.remove("padding"));
            assert_eq!(result["value"]["detail"], expected_detail);
            assert_eq!(
                result["value"]["padding_length"],
                padding.as_ref().and_then(Value::as_str).map_or(0, str::len)
            );
            assert_eq!(result["value"]["padding_intact"], true);
            assert_eq!(result["calls"][0]["outcome"], "error");
            assert_eq!(result["calls"][0]["code"], "rate_limited");
            if late {
                assert_eq!(result["calls"][0]["waited_on_person"], true);
                assert_eq!(rig.core.state.lock().unwrap().0, 1);
                assert!(rig.core.late_acks.load(Ordering::SeqCst) > 0);
            }
        }
    }
}

#[test]
fn held_provider_late_content_resumes_the_program_with_its_structured_value() {
    let rig = rig("held-late-value", false);
    rig.core.held_provider.store(true, Ordering::SeqCst);
    let program = "const answer = await tools.echo({n:20}); return answer.n + 22;";
    let first = call(&rig, "held-key", program, Duration::from_millis(20));
    assert_eq!(first["structuredContent"]["status"], "running");
    rig.core.wait_sent(1);
    let state = rig.core.state.lock().unwrap();
    let (state, timeout) = rig
        .core
        .changed
        .wait_timeout_while(state, Duration::from_secs(180), |_| {
            rig.core.late_reads.load(Ordering::SeqCst) == 0
        })
        .unwrap();
    assert!(
        !timeout.timed_out(),
        "held call never started the late-result reader"
    );
    drop(state);
    rig.core.release();
    let result = call(&rig, "held-key", program, Duration::from_secs(180));
    assert_eq!(
        result["structuredContent"]["status"], "completed",
        "{result}"
    );
    assert_eq!(result["structuredContent"]["value"], 42);
    assert_eq!(
        result["structuredContent"]["calls"][0]["waited_on_person"],
        true
    );
    assert_eq!(
        rig.core.state.lock().unwrap().0,
        1,
        "held calls are never resent"
    );
    assert!(rig.core.late_acks.load(Ordering::SeqCst) > 0);
}

#[test]
fn consent_approval_rejects_not_started_and_the_program_chooses_a_new_call() {
    let rig = rig("consent-program-retry", false);
    rig.core.held_provider.store(true, Ordering::SeqCst);
    rig.core.consent_provider.store(true, Ordering::SeqCst);
    let program = r#"
        let answer;
        try { answer = await tools.echo({n:20}); }
        catch (error) {
            if (error.code !== 'not_started' || error.detail.consent !== 'approved') throw error;
            answer = await tools.echo({n:22});
        }
        return answer.n + 20;
    "#;
    assert_eq!(
        call(&rig, "consent-key", program, Duration::from_millis(20))["structuredContent"]["status"],
        "running"
    );
    rig.core.wait_sent(1);
    rig.core.release();
    let result = call(&rig, "consent-key", program, Duration::from_secs(180));
    assert_eq!(
        result["structuredContent"]["status"], "completed",
        "{result}"
    );
    assert_eq!(result["structuredContent"]["value"], 42);
    assert_eq!(
        result["structuredContent"]["calls"][0]["outcome"],
        "withdrawn"
    );
    assert_eq!(result["structuredContent"]["calls"][1]["outcome"], "ok");
    let keys = rig.core.onward_keys.lock().unwrap();
    assert_eq!(keys.len(), 2);
    assert_ne!(keys[0], keys[1], "only a fresh program call gets a new key");
}

#[test]
fn omitted_providers_reach_the_result_and_run_diagnostics() {
    let rig = rig("omitted-provider", false);
    rig.core.two_providers.store(true, Ordering::SeqCst);
    *rig.core.omitted_providers.lock().unwrap() = vec![
        json!({"module":"broca","code":"preflight_admission_retry_exhausted","message":"unavailable"}),
        json!({"module":"basal","code":"module_warming","message":"restarting"}),
        json!({"module":"other","code":"future_code","message":"unknown"}),
    ];
    let result = call(
        &rig,
        "omitted-provider",
        "return await tools.cerebellum_recall({n:42});",
        Duration::from_secs(10),
    );
    assert_eq!(
        result["structuredContent"]["status"], "completed",
        "{result}"
    );
    assert_eq!(result["structuredContent"]["value"], json!({"n":42}));
    let expected = json!([
        {"code":"tools_unavailable","module":"broca","reason":"provider_unavailable","tools":[],"message":"broca was left out of this program: it could not be reached; retry the program if you need its tools","detail":{"code":"preflight_admission_retry_exhausted"}},
        {"code":"tools_unavailable","module":"basal","reason":"provider_unavailable","tools":[],"message":"basal was left out of this program: it was restarting; retry the program if you need its tools","detail":{"code":"module_warming"}},
        {"code":"tools_unavailable","module":"other","reason":"provider_unavailable","tools":[],"message":"other was left out of this program: it could not be reached; retry the program if you need its tools","detail":{"code":"future_code"}}
    ]);
    assert_eq!(result["structuredContent"]["warnings"], expected);
    assert_eq!(json!(recorded_warnings(&rig, &result)), expected);
    let text = result["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("broca was left out of this program"),
        "{text}"
    );
}

#[test]
fn catalog_warnings_for_an_untouched_provider_stay_in_run_diagnostics() {
    let rig = rig("unused-unreadable-catalog", false);
    rig.core.two_providers.store(true, Ordering::SeqCst);
    *rig.core.unreadable_catalog.lock().unwrap() = Some("aft".into());
    let result = call(
        &rig,
        "unused-unreadable-catalog",
        "return await tools.cerebellum_recall({n:42});",
        Duration::from_secs(10),
    );
    assert_eq!(
        result["structuredContent"]["status"], "completed",
        "{result}"
    );
    assert_eq!(result["structuredContent"]["value"], json!({"n":42}));
    assert_eq!(
        result["structuredContent"]["calls"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        result["structuredContent"]["calls"][0]["tool"],
        "cerebellum_recall"
    );
    assert_eq!(result["structuredContent"]["warnings"], json!([]));
    let text = result["content"][0]["text"].as_str().unwrap();
    assert!(!text.contains("Warning:"), "{text}");
    assert!(!text.contains("provider catalog refused"), "{text}");
    let warnings = recorded_warnings(&rig, &result);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(warnings[0]["code"], "tools_unavailable");
    assert_eq!(warnings[0]["module"], "aft");
    assert_eq!(warnings[0]["tools"], json!(["aft_read"]));
    assert_eq!(warnings[0]["reason"], "catalog_unreadable");
    assert_eq!(
        warnings[0]["message"],
        "codemode can't use aft_read from provider aft: its tool.catalog could not be read for this run: refused (principal_denied): provider catalog refused"
    );
}

#[test]
fn catalog_refusal_detail_reaches_warning_and_program() {
    let rig = rig("catalog-refusal-detail", false);
    *rig.core.catalog_refusal.lock().unwrap() = Some(WireError::RefusedDetails {
        code: "codemode_chat_unavailable".into(),
        message: "provider catalog refused".into(),
        detail: json!({"reason":"parent_pending"}),
    });
    let result = call(
        &rig,
        "catalog-refusal-detail",
        "try { await tools.echo({}); } catch (error) { return error.message; }",
        Duration::from_secs(10),
    );
    let message = "codemode can't use echo from provider mock: its tool.catalog could not be read for this run: refused (codemode_chat_unavailable): provider catalog refused (reason: parent_pending)";
    assert_eq!(result["structuredContent"]["value"], message);
    let expected = json!({"code":"tools_unavailable","module":"mock","reason":"catalog_unreadable",
        "tools":["echo"],"message":message,"detail":{"reason":"parent_pending"}});
    assert_eq!(result["structuredContent"]["warnings"], json!([expected]));
    assert_eq!(recorded_warnings(&rig, &result), vec![expected]);
    assert!(
        result["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains(message)
    );
}

#[test]
fn an_unreadable_provider_catalog_drops_its_tools_and_the_run_still_starts() {
    let rig = rig("legacy-format-unreadable", false);
    *rig.core.unreadable_catalog.lock().unwrap() = Some("mock".into());
    let program = r#"
        try { await tools.echo({n:1}); }
        catch (error) { return [error.code, error.detail.reason, error.detail.module, error.message, Object.keys(tools)]; }
        return "sent";
    "#;
    let result = call(&rig, "unreadable-format", program, Duration::from_secs(10));
    assert_eq!(
        result["structuredContent"]["status"], "completed",
        "{result}"
    );
    assert_eq!(
        result["structuredContent"]["value"],
        json!([
            "tool_unavailable",
            "catalog_unreadable",
            "mock",
            "codemode can't use echo from provider mock: its tool.catalog could not be read for this run: refused (principal_denied): provider catalog refused",
            []
        ])
    );
    assert_eq!(
        result["structuredContent"]["calls"][0]["outcome"],
        "tool_unavailable"
    );
    let warnings = result["structuredContent"]["warnings"].as_array().unwrap();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(warnings[0]["code"], "tools_unavailable");
    assert_eq!(
        warnings[0]["reason"],
        basal_host::run_scope::RefusalReason::CatalogUnreadable.code()
    );
    assert_eq!(warnings[0]["module"], "mock");
    assert_eq!(warnings[0]["tools"], json!(["echo"]));
    assert!(warnings[0].get("detail").is_none());
    // The provider refused the read permanently, so the warning does not
    // suggest retrying the run.
    let message = warnings[0]["message"].as_str().unwrap();
    assert_eq!(
        message,
        "codemode can't use echo from provider mock: its tool.catalog could not be read for this run: refused (principal_denied): provider catalog refused"
    );
    assert!(
        !message.contains("retrying the run may succeed"),
        "{message}"
    );
    let text = result["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("Warning: codemode can't use echo from provider mock"),
        "{text}"
    );
    assert_eq!(
        rig.core.state.lock().unwrap().0,
        0,
        "the dropped tool was never sent"
    );
}

#[test]
fn a_bad_catalog_entry_does_not_stop_valid_tool_calls_and_stays_in_run_diagnostics() {
    let rig = rig("bad-catalog-entry", false);
    for name in [
        "llm.classify/v1",
        "__proto__",
        "constructor",
        "prototype",
        "tools",
        "console",
    ] {
        rig.core
            .extra_entries
            .lock()
            .unwrap()
            .push(basal_host::run_scope::CatalogEntry {
                tool: name.into(),
                module: "mock".into(),
                op: "echo".into(),
            });
    }
    rig.core.release();
    let result = call(
        &rig,
        "bad-catalog-entry",
        r#"
        const blocked = ["llm.classify/v1", "llm_classify/v1", "__proto__", "constructor", "prototype", "tools", "console"];
        const reachable = blocked.filter(name => name in tools);
        return {echo: await tools.echo({n:42}), reachable};
    "#,
        Duration::from_secs(10),
    );
    assert_eq!(
        result["structuredContent"]["status"], "completed",
        "{result}"
    );
    assert_eq!(
        result["structuredContent"]["value"],
        json!({"echo":{"n":42}, "reachable":[]})
    );
    assert_eq!(rig.core.state.lock().unwrap().0, 1);
    assert_eq!(result["structuredContent"]["warnings"], json!([]));
    let warnings = recorded_warnings(&rig, &result);
    assert_eq!(warnings.len(), 6, "{warnings:?}");
    let warning = &warnings[0];
    assert_eq!(warning["code"], "tool_entry_invalid");
    assert_eq!(warning["module"], "mock");
    assert_eq!(warning["tool"], "llm_classify/v1");
    assert_eq!(warning["reason"], "invalid tool name");
    assert_eq!(
        warning["message"],
        "Catalog entry \"llm_classify/v1\" was dropped: invalid tool name."
    );
    let text = result["content"][0]["text"].as_str().unwrap();
    assert!(!text.contains("Warning:"), "{text}");
    assert!(!text.contains("Catalog entry"), "{text}");
}

#[test]
fn an_unused_duplicate_catalog_entry_stays_in_run_diagnostics() {
    let rig = rig("unused-duplicate-catalog-entry", false);
    for _ in 0..2 {
        rig.core
            .extra_entries
            .lock()
            .unwrap()
            .push(basal_host::run_scope::CatalogEntry {
                tool: "duplicated".into(),
                module: "mock".into(),
                op: "echo".into(),
            });
    }
    rig.core.release();
    let result = call(
        &rig,
        "unused-duplicate-catalog-entry",
        "return await tools.echo({n:42});",
        Duration::from_secs(10),
    );
    assert_eq!(
        result["structuredContent"]["status"], "completed",
        "{result}"
    );
    assert_eq!(result["structuredContent"]["value"], json!({"n":42}));
    assert_eq!(rig.core.state.lock().unwrap().0, 1);
    assert_eq!(result["structuredContent"]["warnings"], json!([]));
    let text = result["content"][0]["text"].as_str().unwrap();
    assert!(!text.contains("Warning:"), "{text}");
    let warnings = recorded_warnings(&rig, &result);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(warnings[0]["code"], "tool_entry_invalid");
    assert_eq!(warnings[0]["tool"], "duplicated");
    assert_eq!(warnings[0]["reason"], "duplicate tool name");
    assert_eq!(
        warnings[0]["message"],
        "Catalog entry \"duplicated\" was dropped: duplicate tool name."
    );
}

#[test]
fn a_duplicate_catalog_name_is_unavailable_and_never_sent() {
    let rig = rig("duplicate-catalog-entry", false);
    rig.core
        .extra_entries
        .lock()
        .unwrap()
        .push(basal_host::run_scope::CatalogEntry {
            tool: "echo".into(),
            module: "mock".into(),
            op: "echo".into(),
        });
    rig.core.release();
    let result = call(
        &rig,
        "duplicate-catalog-entry",
        r#"
        try { await tools.echo({n:42}); }
        catch (error) { return [error.code, error.detail.reason, error.detail.module, error.message]; }
        return "sent";
    "#,
        Duration::from_secs(10),
    );
    assert_eq!(
        result["structuredContent"]["status"], "completed",
        "{result}"
    );
    assert_eq!(
        result["structuredContent"]["value"],
        json!([
            "tool_unavailable",
            "duplicate tool name",
            "mock",
            "Catalog entry \"echo\" was dropped: duplicate tool name."
        ])
    );
    assert_eq!(rig.core.state.lock().unwrap().0, 0);
    let warnings = result["structuredContent"]["warnings"].as_array().unwrap();
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0]["reason"], "duplicate tool name");
    assert_eq!(warnings, &recorded_warnings(&rig, &result));
    let text = result["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("Warning: Catalog entry \"echo\" was dropped: duplicate tool name."),
        "{text}"
    );
}

#[test]
fn parked_scope_open_does_not_block_other_admissions_or_hide_key_collision() {
    let rig = rig("parallel-admission", true);
    let (entered, at_open) = mpsc::channel();
    let (resume, parked) = mpsc::channel();
    *rig.core.parked_open.lock().unwrap() = Some(ParkedOpen {
        id: basal_module::codemode::run_id("agent", "parked"),
        entered,
        resume: parked,
    });
    *rig.core.refusal.lock().unwrap() = Some(WireError::Refused {
        code: "not_permitted".into(),
        message: "fixture refuses scope open".into(),
    });
    std::thread::scope(|threads| {
        let rig = &rig;
        threads.spawn(|| {
            call(rig, "parked", "return 1;", Duration::ZERO);
        });
        at_open.recv_timeout(Duration::from_secs(15)).unwrap();
        let (done, finished) = mpsc::channel();
        threads.spawn(move || {
            let mut other = context();
            other.scope.as_mut().unwrap().attributes.agent_id = Some("other".into());
            let module = &rig.fixture.module;
            let request = |key: &str| {
                module.handle_tool(
                    &other,
                    ToolCallRequest::new("codemode", json!({"code":"return 2;"}))
                        .with_call_key(key),
                    Duration::ZERO,
                )
            };
            let conflict = request("parked");
            let unrelated = request("independent");
            let _ = done.send((conflict, unrelated));
        });
        let result = finished.recv_timeout(Duration::from_secs(3));
        resume.send(()).unwrap();
        let (conflict, unrelated) = result.expect("an unrelated admission waited for scope open");
        let conflict = conflict.unwrap_err();
        assert_eq!(conflict.code, "invalid_request");
        assert_eq!(conflict.detail, Some(json!({"field":"call_key"})));
        assert_eq!(unrelated.unwrap()["errorCode"], "not_permitted");
    });
}
