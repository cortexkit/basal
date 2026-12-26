//! Admission of codemode runs asked for by a worker session (a *worker run*)
//! next to runs asked for by a head (an *agent run*).

use super::*;
use basal_host::mock::MockHost;
use basal_host::run_scope::Scope;
use basal_host::transport::{Transport, WireError};
use serde_json::json;
use std::sync::Mutex;

const HEAD: &str = "SYNAPSE";

fn core() -> Principal {
    Principal::Reserved {
        module_id: "prefrontal".into(),
    }
}

/// prefrontal's run-scope ops. Every open gets run scope `rs-<run_id>`
/// at epoch 7; each request is kept so a test can read what basal sent.
#[derive(Default)]
struct Core {
    opens: Mutex<Vec<Value>>,
    closes: Mutex<Vec<Value>>,
    /// The tools of provider `notes` that every run gets.
    tools: Mutex<Vec<&'static str>>,
    /// Send the provider's tool list along with the open reply.
    sends_catalogs: bool,
    /// How often the provider itself was asked for its tool list.
    catalog_reads: std::sync::atomic::AtomicUsize,
    /// Stands for Basal dying while a provider is asked for its tool list.
    dies_at_catalog: bool,
    /// A recorded open reply to answer with instead, but for the run's own scope
    /// and expiry.
    recorded: Mutex<Option<Value>>,
}

impl Core {
    /// The recorded reply's tools as their provider lists them.
    fn recorded_tools(&self) -> Option<Vec<Value>> {
        let recorded = self.recorded.lock().unwrap();
        let tools = recorded.as_ref()?["catalog"].as_array().unwrap();
        Some(tools.iter().map(|entry| entry["op"].clone()).collect())
    }

    fn tool_catalog(&self) -> Value {
        let tools: Vec<_> = self
            .tools
            .lock()
            .unwrap()
            .iter()
            .map(|name| {
                json!({"name":name,"schema_digest":"0".repeat(64),"semantics":1,
                    "capabilities":[],"input_schema":{"type":"object"},"modes":["codemode"]})
            })
            .collect();
        json!({"generation":"1","catalog_digest":"notes","tools":tools})
    }
}

const PROVIDER: &str = "notes";

impl Transport for Core {
    fn catalog(&self) -> std::result::Result<Value, WireError> {
        if let Some(tools) = self.recorded_tools() {
            let tools: Vec<_> = tools
                .iter()
                .map(|op| json!({"name":op,"execution_mode":"pure","schema":{"type":"object"}}))
                .collect();
            return Ok(json!({"modules":[{"module_id":"kestrel-files",
                "capabilities":{"provides":[cortexkit_role_tool_provider::CALL_MODES_CAPABILITY]},
                "roles":[{"role":"tool_provider","tools":tools,"identity_scope":[],
                    "concurrency":"serial","emits_push":false,"sub_supervises":false}]}]}));
        }
        let tools = self.tools.lock().unwrap();
        if tools.is_empty() {
            return Ok(json!({"modules":[]}));
        }
        let tools: Vec<_> = tools
            .iter()
            .map(|name| json!({"name":name,"execution_mode":"pure","schema":{"type":"object"}}))
            .collect();
        Ok(json!({"modules":[{
            "module_id": PROVIDER,
            "capabilities": {"provides": [cortexkit_role_tool_provider::CALL_MODES_CAPABILITY]},
            "roles": [{"role":"tool_provider","tools":tools,"identity_scope":[],
                "concurrency":"serial","emits_push":false,"sub_supervises":false}]
        }]}))
    }
    fn role_on_run_scope(
        &self,
        _: &subc_protocol::scope::ScopeSelector,
        _: &subc_protocol::BindIdentity,
        module: &str,
        name: &str,
        _: Value,
    ) -> std::result::Result<Value, WireError> {
        if let Some(tools) = self.recorded_tools()
            && name == "tool.catalog"
        {
            assert_eq!(module, "kestrel-files", "only a tool provider is read");
            let tools: Vec<_> = tools
                .iter()
                .map(|op| {
                    json!({"name":op,"schema_digest":"0".repeat(64),"semantics":1,
                        "capabilities":[],"input_schema":{"type":"object"},"modes":["codemode"],
                        "result_ops":["append"]})
                })
                .collect();
            return Ok(json!({"generation":"1","catalog_digest":"k","tools":tools}));
        }
        match name {
            "role.describe" => Ok(json!({"majors":[{"version":"tool-provider/v1",
                "ops":["role.describe","tool.catalog"],"stability":"alpha"}],
                "implementation_version":"1"})),
            "tool.catalog" => {
                assert!(!self.dies_at_catalog, "Basal died");
                self.catalog_reads
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(self.tool_catalog())
            }
            other => panic!("unexpected role op {other}"),
        }
    }
    fn management(
        &self,
        _: &str,
        op: &str,
        params: Value,
    ) -> std::result::Result<Value, WireError> {
        match op {
            "codemode.run_scope.open" => {
                self.opens.lock().unwrap().push(params.clone());
                if let Some(mut reply) = self.recorded.lock().unwrap().clone() {
                    reply["scope"] = json!({"epoch":7,
                        "ref":format!("rs-{}", params["run_id"].as_str().unwrap())});
                    reply["expires_at_ms"] = params["expires_at_ms"].clone();
                    return Ok(reply);
                }
                let catalog: Vec<_> = self
                    .tools
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|name| json!({"tool":name,"module":PROVIDER,"op":name}))
                    .collect();
                let mut reply = json!({"scope":{"ref":format!("rs-{}", params["run_id"].as_str().unwrap()),"epoch":7},
                    "expires_at_ms":params["expires_at_ms"],"catalog":catalog});
                if self.sends_catalogs {
                    reply["tool_catalogs"] = json!({PROVIDER:{"answer":self.tool_catalog()}});
                }
                Ok(reply)
            }
            "codemode.run_scope.close" => {
                self.closes.lock().unwrap().push(params);
                Ok(json!({"closed":true,"already_closed":false}))
            }
            other => panic!("unexpected management op {other}"),
        }
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> std::result::Result<Value, WireError> {
        panic!("admission does not call tools")
    }
}

/// Describe run `run`'s scope with `attributes` and, when given, a parent
/// `(ref, epoch)` owned by core.
fn describe(host: &MockHost, run: &str, attributes: Value, parent: Option<(&str, u64)>) {
    let mut scope = json!({"owner":core(),"ref":format!("rs-{run}"),"scope_epoch":7,
        "kind":"ephemeral","owner_authorized":true,"attributes":attributes});
    if let Some((reference, epoch)) = parent {
        scope["parent"] = json!({"owner":core(),"ref":reference,"scope_epoch":epoch});
    }
    host.set_scope_description(
        core(),
        &format!("rs-{run}"),
        Ok(serde_json::from_value(json!({
        "status":"live","scope_epoch":7,"daemon_incarnation":"daemon","owner_synced":true,
        "owner_configured":true,"scope":scope}))
        .unwrap()),
    );
}

/// A worker run's stamp as core and the daemon make it: the run, the head the
/// worker works for, and the worker's own scope as parent.
fn worker_stamp(host: &MockHost, run: &str, worker: &str) {
    describe(
        host,
        run,
        json!({"run_id":run,"on_behalf_of_agent":HEAD}),
        Some((worker, 3)),
    );
}

struct Fixture {
    store: super::super::store::tests::TempStore,
    host: MockHost,
    core: Core,
    clock: Clock,
    bind: subc_protocol::BindIdentity,
}

impl Fixture {
    fn new() -> Self {
        Self {
            store: super::super::store::tests::temp_store(),
            host: MockHost::default(),
            core: Core::default(),
            clock: Clock::manual(100),
            bind: subc_protocol::BindIdentity::new("test", "session"),
        }
    }

    fn admit(&self, run: &str, caller: RunCaller<'_>, invoking: &str) -> Admission {
        self.admit_with(
            &self.invocation(run, caller, invoking),
            &json!({"code":"return 42;"}),
        )
    }

    fn invocation<'a>(
        &'a self,
        run: &'a str,
        caller: RunCaller<'a>,
        invoking: &str,
    ) -> ToolInvocation<'a> {
        ToolInvocation {
            run_id: run,
            caller,
            invoking_scope: Scope {
                reference: invoking.into(),
                epoch: 3,
            },
            carrier: "direct",
            call_key: None,
            record_scope: "null",
            custodian: "reserved:prefrontal",
            bind_identity: &self.bind,
            read_on: true,
            asked_at: std::time::Instant::now(),
            cancelled: &|| false,
        }
    }

    fn admit_with(&self, invocation: &ToolInvocation<'_>, arguments: &Value) -> Admission {
        admit_tool(
            &self.store.store,
            &self.host,
            &self.core,
            &self.clock,
            invocation,
            arguments,
            |_| {},
        )
        .unwrap()
    }

    /// `(worker_scope, on_behalf_of_agent, agent_id)` as stored for `run`.
    fn recorded(&self, run: &str) -> (Option<String>, Option<String>, String) {
        self.store
            .store
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT worker_scope,on_behalf_of_agent,agent_id FROM codemode_runs WHERE run_id=?1",
                    [run],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?)
            })
            .unwrap()
    }
}

/// The run started, with a start token.
fn started(admission: Admission) {
    match admission {
        Admission::Admitted {
            run,
            start: Some(_),
        } => assert_eq!(run.status, store::Status::Running),
        other => panic!("expected a started run, got {other:?}"),
    }
}

/// The run was admitted and then failed with `code` before it started.
fn failed(admission: Admission, code: &str) {
    match admission {
        Admission::Admitted { run, start: None } => {
            assert_eq!(run.status, store::Status::Failed);
            assert_eq!(run.error.as_ref().unwrap().code, code, "{:?}", run.error);
        }
        other => panic!("expected a failed run, got {other:?}"),
    }
}

#[test]
fn a_worker_run_opens_without_an_agent_id_and_records_its_head_for_audit() {
    let f = Fixture::new();
    worker_stamp(&f.host, "w1", "task:1");
    started(f.admit("w1", RunCaller::Worker, "task:1"));
    let opens = f.core.opens.lock().unwrap();
    assert_eq!(opens.len(), 1);
    assert!(opens[0].get("agent_id").is_none(), "{}", opens[0]);
    assert!(opens[0].get("outer_call_key").is_none(), "{}", opens[0]);
    assert_eq!(
        opens[0]["invoking_scope"],
        json!({"ref":"task:1","epoch":3})
    );
    assert_eq!(opens[0]["run_id"], "w1");
    drop(opens);
    // The head is attribution only: it is never the run's agent.
    assert_eq!(
        f.recorded("w1"),
        (Some("task:1".into()), Some(HEAD.into()), String::new())
    );
}

#[test]
fn an_agent_run_is_unchanged() {
    let f = Fixture::new();
    describe(&f.host, "a1", json!({"run_id":"a1","agent_id":HEAD}), None);
    started(f.admit("a1", RunCaller::Agent(HEAD), "head:1"));
    let opens = f.core.opens.lock().unwrap();
    assert_eq!(opens[0]["agent_id"], HEAD);
    let mut keys: Vec<_> = opens[0].as_object().unwrap().keys().cloned().collect();
    keys.sort();
    assert_eq!(
        keys,
        ["agent_id", "expires_at_ms", "invoking_scope", "run_id"]
    );
    drop(opens);
    assert_eq!(f.recorded("a1"), (None, None, HEAD.to_owned()));
}

#[test]
fn run_scope_open_uses_the_invocations_outer_call_key_not_program_arguments() {
    let f = Fixture::new();
    describe(&f.host, "a1", json!({"run_id":"a1","agent_id":HEAD}), None);
    let invocation = ToolInvocation {
        call_key: Some("provider-codemode-call"),
        ..f.invocation("a1", RunCaller::Agent(HEAD), "head:1")
    };

    for field in ["outer_call_key", "call_key"] {
        let mut arguments = json!({"code":"return 42;"});
        arguments[field] = json!("program-supplied-key");
        match f.admit_with(&invocation, &arguments) {
            Admission::Refused(refusal) => assert_eq!(refusal.code, "invalid_request"),
            other => panic!("expected a refusal for {field}, got {other:?}"),
        }
        assert!(f.core.opens.lock().unwrap().is_empty());
    }

    started(f.admit_with(&invocation, &json!({"code":"return 42;"})));
    let opens = f.core.opens.lock().unwrap();
    assert_eq!(opens.len(), 1);
    assert_eq!(opens[0]["outer_call_key"], "provider-codemode-call");
    let captured: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/codemode-run-scope-open-v1/open-request.json"
    ))
    .unwrap();
    assert_eq!(opens[0], captured);
}

#[test]
fn a_worker_run_scope_must_be_a_worker_runs_shape() {
    let cases = [
        // An agent identity on a worker run, alone or beside the head.
        (json!({"run_id":"w","agent_id":HEAD}), Some(("task:1", 3))),
        (
            json!({"run_id":"w","agent_id":HEAD,"on_behalf_of_agent":HEAD}),
            Some(("task:1", 3)),
        ),
        // No head named at all.
        (json!({"run_id":"w"}), Some(("task:1", 3))),
        // Another run's scope.
        (
            json!({"run_id":"other","on_behalf_of_agent":HEAD}),
            Some(("task:1", 3)),
        ),
        // Not a child of the worker that asked, or of its current epoch.
        (json!({"run_id":"w","on_behalf_of_agent":HEAD}), None),
        (
            json!({"run_id":"w","on_behalf_of_agent":HEAD}),
            Some(("task:2", 3)),
        ),
        (
            json!({"run_id":"w","on_behalf_of_agent":HEAD}),
            Some(("task:1", 4)),
        ),
    ];
    for (attributes, parent) in cases {
        let f = Fixture::new();
        describe(&f.host, "w", attributes.clone(), parent);
        failed(f.admit("w", RunCaller::Worker, "task:1"), "scope_mismatch");
        assert_eq!(
            f.core.opens.lock().unwrap().len(),
            1,
            "closing asked for the scope again"
        );
        assert_eq!(
            *f.core.closes.lock().unwrap(),
            [json!({"run_id":"w","epoch":7})]
        );
        assert_eq!(f.recorded("w").1, None, "{attributes} {parent:?}");
    }
}

#[test]
fn an_agent_run_scope_must_not_have_a_worker_runs_shape() {
    for attributes in [
        json!({"run_id":"a","on_behalf_of_agent":HEAD}),
        json!({"run_id":"a","agent_id":HEAD,"on_behalf_of_agent":HEAD}),
    ] {
        let f = Fixture::new();
        describe(&f.host, "a", attributes.clone(), Some(("head:1", 3)));
        failed(
            f.admit("a", RunCaller::Agent(HEAD), "head:1"),
            "scope_mismatch",
        );
    }
}

#[test]
fn core_refusing_a_worker_run_reaches_the_caller_with_cores_code() {
    struct Refusing;
    impl Transport for Refusing {
        fn catalog(&self) -> std::result::Result<Value, WireError> {
            Ok(json!({"modules":[]}))
        }
        fn management(&self, _: &str, _: &str, _: Value) -> std::result::Result<Value, WireError> {
            Err(WireError::Refused {
                code: "worker_runs_unsupported".into(),
                message: "core does not open worker runs yet".into(),
            })
        }
        fn tool(
            &self,
            _: &str,
            _: &str,
            _: Value,
            _: &str,
        ) -> std::result::Result<Value, WireError> {
            panic!("admission does not call tools")
        }
    }
    let f = Fixture::new();
    let admission = admit_tool(
        &f.store.store,
        &f.host,
        &Refusing,
        &f.clock,
        &ToolInvocation {
            run_id: "w",
            caller: RunCaller::Worker,
            invoking_scope: Scope {
                reference: "task:1".into(),
                epoch: 3,
            },
            carrier: "direct",
            call_key: None,
            record_scope: "null",
            custodian: "reserved:prefrontal",
            bind_identity: &f.bind,
            read_on: true,
            asked_at: std::time::Instant::now(),
            cancelled: &|| false,
        },
        &json!({"code":"return 42;"}),
        |_| {},
    )
    .unwrap();
    failed(admission, "worker_runs_unsupported");
}

#[test]
fn the_per_caller_cap_keys_on_the_workers_own_scope_not_its_head() {
    let f = Fixture::new();
    for (run, worker) in [
        ("a1", "task:A"),
        ("a2", "task:A"),
        ("b1", "task:B"),
        ("b2", "task:B"),
    ] {
        worker_stamp(&f.host, run, worker);
        started(f.admit(run, RunCaller::Worker, worker));
    }
    // Both workers work for the same head and each has its own two runs.
    for (run, worker) in [("a3", "task:A"), ("b3", "task:B")] {
        worker_stamp(&f.host, run, worker);
        match f.admit(run, RunCaller::Worker, worker) {
            Admission::Refused(refusal) => assert_eq!(refusal.code, "busy"),
            other => panic!("expected busy, got {other:?}"),
        }
    }
    // The head's own cap is untouched by its workers' runs.
    describe(&f.host, "h1", json!({"run_id":"h1","agent_id":HEAD}), None);
    started(f.admit("h1", RunCaller::Agent(HEAD), "head:1"));
    let counts = |owner: store::RunOwner<'static>| {
        f.store
            .store
            .read(|conn| store::running_counts(conn, owner))
            .unwrap()
    };
    assert_eq!(counts(store::RunOwner::Worker("task:A")), (2, 5));
    assert_eq!(counts(store::RunOwner::Agent(HEAD)), (1, 5));
    // An agent whose id is empty never counts a worker run as its own.
    assert_eq!(counts(store::RunOwner::Agent("")), (0, 5));
}

#[test]
fn the_overall_cap_counts_worker_and_agent_runs_together() {
    let f = Fixture::new();
    for n in 0..MAX_BASAL_RUNS {
        let (run, worker) = (format!("w{n}"), format!("task:{n}"));
        worker_stamp(&f.host, &run, &worker);
        started(f.admit(&run, RunCaller::Worker, &worker));
    }
    describe(&f.host, "h", json!({"run_id":"h","agent_id":HEAD}), None);
    match f.admit("h", RunCaller::Agent(HEAD), "head:1") {
        Admission::Refused(refusal) => assert_eq!(refusal.code, "busy"),
        other => panic!("expected busy, got {other:?}"),
    }
}

/// What `run`'s row holds itself, and the names in the list it was admitted
/// with.
fn catalog_of(store: &Store, run: &str) -> (String, Vec<String>) {
    let (own, list): (String, String) = store
        .read(|conn| {
            let own = conn.query_row(
                "SELECT catalog FROM codemode_runs WHERE run_id=?1",
                [run],
                |row| row.get(0),
            )?;
            Ok((own, store::run_catalog(conn, run)?.unwrap()))
        })
        .unwrap();
    let list: Vec<Value> = serde_json::from_str(&list).unwrap();
    let names = list
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_owned())
        .collect();
    (own, names)
}

fn shared_catalogs(store: &Store) -> i64 {
    store
        .read(|conn| {
            Ok(
                conn.query_row("SELECT COUNT(*) FROM codemode_catalogs", [], |row| {
                    row.get(0)
                })?,
            )
        })
        .unwrap()
}

#[test]
fn programs_with_the_same_tools_share_one_stored_list() {
    let f = Fixture::new();
    *f.core.tools.lock().unwrap() = vec!["read", "write"];
    for (run, worker) in [("one", "w1"), ("two", "w2")] {
        worker_stamp(&f.host, run, worker);
        started(f.admit(run, RunCaller::Worker, worker));
    }
    let both = vec!["read".to_owned(), "write".to_owned()];
    for run in ["one", "two"] {
        assert_eq!(catalog_of(&f.store.store, run), ("[]".into(), both.clone()));
    }
    assert_eq!(shared_catalogs(&f.store.store), 1);

    // A provider that drops a tool changes the list, not the earlier runs'.
    *f.core.tools.lock().unwrap() = vec!["read"];
    worker_stamp(&f.host, "three", "w3");
    started(f.admit("three", RunCaller::Worker, "w3"));
    assert_eq!(shared_catalogs(&f.store.store), 2);
    assert_eq!(
        catalog_of(&f.store.store, "three"),
        ("[]".into(), vec!["read".to_owned()])
    );
    assert_eq!(catalog_of(&f.store.store, "one").1, both);
}

/// The scope is stored with the tool list, so a Basal that dies in between
/// knows only that it asked for one. It opens the scope again to close it.
#[test]
fn a_start_cut_before_its_one_commit_leaves_a_scope_that_can_be_closed() {
    let mut f = Fixture::new();
    f.core.dies_at_catalog = true;
    *f.core.tools.lock().unwrap() = vec!["read"];
    worker_stamp(&f.host, "one", "w1");
    let cut = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        f.admit("one", RunCaller::Worker, "w1")
    }));
    assert!(cut.is_err());
    let opened: Option<String> = f
        .store
        .store
        .read(
            |conn| Ok(conn.query_row("SELECT opened FROM codemode_scopes", [], |row| row.get(0))?),
        )
        .unwrap();
    assert_eq!(opened, None, "the start made a commit of its own for it");
    assert_eq!(f.recorded("one").1, None);

    super::super::scope::close(&f.store.store, &f.core, "one", f.clock.now_ms()).unwrap();
    let opens = f.core.opens.lock().unwrap();
    assert_eq!(opens.len(), 2);
    assert_eq!(opens[0], opens[1]);
    assert_eq!(
        *f.core.closes.lock().unwrap(),
        [json!({"run_id":"one","epoch":7})]
    );
}

#[test]
fn tool_lists_from_the_open_reply_are_used_but_not_stored_with_the_scope() {
    let mut stored = Vec::new();
    for (sends_catalogs, reads) in [(false, 1), (true, 0)] {
        let mut f = Fixture::new();
        f.core.sends_catalogs = sends_catalogs;
        *f.core.tools.lock().unwrap() = vec!["read"];
        worker_stamp(&f.host, "one", "w1");
        started(f.admit("one", RunCaller::Worker, "w1"));
        assert_eq!(
            f.core
                .catalog_reads
                .load(std::sync::atomic::Ordering::SeqCst),
            reads
        );
        let opened: String = f
            .store
            .store
            .read(|conn| {
                Ok(conn.query_row("SELECT opened FROM codemode_scopes", [], |row| row.get(0))?)
            })
            .unwrap();
        stored.push((catalog_of(&f.store.store, "one"), opened));
    }
    assert_eq!(stored[0], stored[1]);
    assert!(!stored[1].1.contains("tool_catalogs"), "{}", stored[1].1);
}

#[test]
fn a_program_whose_list_cannot_be_stored_never_names_it() {
    let f = Fixture::new();
    *f.core.tools.lock().unwrap() = vec!["read"];
    f.store
        .store
        .write(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER stop BEFORE INSERT ON codemode_catalogs
                 BEGIN SELECT RAISE(ABORT, 'stopped before the list'); END;",
            )?;
            Ok(())
        })
        .unwrap();
    worker_stamp(&f.host, "one", "w1");
    failed(
        f.admit("one", RunCaller::Worker, "w1"),
        "storage_unavailable",
    );
    // The run still has the empty list it was inserted with, which reads back.
    assert_eq!(catalog_of(&f.store.store, "one"), ("[]".into(), Vec::new()));
}

#[path = "step_hooks_start_tests.rs"]
mod step_hooks_start;
