use super::*;

#[test]
fn limits_diagnostics_name_values_and_advertised_bounds() {
    for (field, maximum) in [
        ("wall_ms", 1_800_000),
        ("tool_calls", 200),
        ("output_bytes", 65_536),
    ] {
        for value in [json!(0), json!(maximum + 1), json!("1"), json!(1.5)] {
            let refusal = limits(Some(&json!({field: value}))).unwrap_err();
            assert_eq!(refusal.code, "invalid_limits");
            assert_eq!(
                refusal.message,
                format!(
                    "limits.{field} is {value}; it must be a whole number from 1 to {maximum}."
                )
            );
        }
        let schema = &limits_schema()["properties"][field];
        assert_eq!(schema["minimum"], 1);
        assert_eq!(schema["maximum"], maximum);
    }
    for value in [json!(-0.01), json!(0.51), json!(true)] {
        let refusal = limits(Some(&json!({"model_cost_usd":value}))).unwrap_err();
        assert_eq!(refusal.code, "invalid_limits");
        assert_eq!(
            refusal.message,
            format!("limits.model_cost_usd is {value}; it must be a number from 0 to 0.5.")
        );
    }
    assert_eq!(
        limits_schema()["properties"]["model_cost_usd"]["maximum"],
        0.5
    );
    let refusal = limits(Some(&json!({"timeout_ms":"unknown"}))).unwrap_err();
    assert_eq!(refusal.code, "invalid_limits");
    assert_eq!(
        refusal.message,
        "limits.timeout_ms is not a limit. Limits are wall_ms, tool_calls, output_bytes and model_cost_usd."
    );
    let refusal = limits(Some(&json!([1]))).unwrap_err();
    assert_eq!(refusal.code, "invalid_limits");
    assert_eq!(refusal.message, "limits is [1]; it must be an object.");
}

#[test]
fn program_dollar_limits_are_defaulted_lower_only_and_nonnegative() {
    assert_eq!(limits(None).unwrap().model_cost_usd, 0.50);
    for amount in [0.0, 0.30, 0.50] {
        assert_eq!(
            limits(Some(&json!({"model_cost_usd":amount})))
                .unwrap()
                .model_cost_usd,
            amount
        );
    }
    for amount in [json!(0.51), json!(-0.01), json!("0.30"), Value::Null] {
        assert_eq!(
            limits(Some(&json!({"model_cost_usd":amount})))
                .unwrap_err()
                .code,
            "invalid_limits"
        );
    }
}
use basal_host::mock::MockHost;
use serde_json::json;
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::time::Duration;

use super::super::store::tests::temp_store;

const NOW: i64 = 100;

fn request(id: &str, agent: &str) -> Value {
    json!({
        "run_id": id, "agent_id": agent, "program": "return 1;", "catalog": [],
        "scope": {"owner": {"kind": "reserved", "module_id": "prefrontal"}, "ref": "scope:run", "epoch": 19},
        "deadline_ms": 1000
    })
}

fn description(agent: &str) -> basal_host::ScopeDescription {
    serde_json::from_value(json!({
        "status": "live", "scope_epoch": 19,
        "daemon_incarnation": "daemon:attesting", "owner_synced": true,
        "owner_configured": true,
        "scope": {"owner": {"kind": "reserved", "module_id": "prefrontal"},
            "ref": "scope:run", "scope_epoch": 19, "kind": "head",
            "attributes": {"agent_id": agent, "run_id": "run"}, "owner_authorized": true}
    }))
    .unwrap()
}

fn set_description(host: &MockHost, answer: basal_host::ScopeDescription) {
    host.set_scope_description(
        Principal::Reserved {
            module_id: "prefrontal".into(),
        },
        "scope:run",
        Ok(answer),
    );
}

fn host(agent: &str) -> MockHost {
    host_for_run(agent, "run")
}

fn host_for_run(agent: &str, run_id: &str) -> MockHost {
    let host = MockHost::new();
    let mut answer = description(agent);
    answer.scope.as_mut().unwrap().attributes.run_id = Some(run_id.into());
    set_description(&host, answer);
    host
}

struct DescribeHost<F>(F);

impl<F> Host for DescribeHost<F>
where
    F: Fn(
            &Principal,
            &str,
        )
            -> std::result::Result<basal_host::ScopeDescription, basal_host::ScopeDescribeError>
        + Send
        + Sync,
{
    fn scope_describe(
        &self,
        owner: &Principal,
        scope_ref: &str,
    ) -> std::result::Result<basal_host::ScopeDescription, basal_host::ScopeDescribeError> {
        (self.0)(owner, scope_ref)
    }
    fn classify(&self, _: &basal_proto::CallKind) -> basal_host::CallClass {
        panic!("admission must not classify a flow call")
    }
    fn dispatch(
        &self,
        _: &basal_host::CallRequest,
    ) -> std::result::Result<basal_host::Dispatched, basal_host::TransportError> {
        panic!("admission must not dispatch a flow call")
    }
    fn attach(&self, _: Arc<dyn basal_host::CompletionSink>) {}
    fn now_ms(&self) -> f64 {
        panic!("admission must use its injected clock")
    }
    fn random(&self) -> f64 {
        panic!("admission must not request host randomness")
    }
}

fn database_path(store: &Store) -> String {
    store
        .read(|c| {
            Ok(c.query_row(
                "SELECT file FROM pragma_database_list WHERE name = 'main'",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap()
}

fn accept(store: &Store, host: &MockHost, clock: &Clock, request: &Value) -> Admission {
    admit(store, host, clock, Platform::Unix, request).unwrap()
}

fn stored(admission: Admission) -> (Box<RunRecord>, Option<Box<Start>>) {
    match admission {
        Admission::Admitted { run, start } => (run, start),
        other => panic!("expected a new run, got {other:?}"),
    }
}

fn refused(store: &Store, host: &MockHost, request: &Value, code: &str) {
    let before = row_count(store);
    match accept(store, host, &Clock::manual(NOW), request) {
        Admission::Refused(refusal) => {
            assert_eq!(refusal.code, code);
            assert!(!refusal.message.is_empty());
        }
        other => panic!("expected {code} with no start token, got {other:?}"),
    }
    assert_eq!(row_count(store), before, "refusal must create no row");
}

fn row_count(store: &Store) -> i64 {
    store
        .read(|c| Ok(c.query_row("SELECT COUNT(*) FROM codemode_runs", [], |r| r.get(0))?))
        .unwrap()
}

fn recorded_catalog(store: &Store, run_id: &str) -> Value {
    let text = store.read(|c| store::run_catalog(c, run_id)).unwrap();
    serde_json::from_str(&text.expect("a stored run")).unwrap()
}

fn entry(name: &str) -> Value {
    json!({"name": name, "input_schema": true, "module": "notes", "op": "list"})
}

fn seed(store: &Store, agent: &str, count: usize) {
    for i in 0..count {
        store
            .write(|tx| {
                let id = format!("seed:{agent}:{i}");
                let run = NewRun {
                    agent_id: agent,
                    ..super::super::store::tests::new_run(&id)
                };
                assert!(store::insert_run(tx, &run, None)?);
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn known_id_precedes_every_check_and_returns_the_original_payload() {
    let t = temp_store();
    let h = host("agent");
    let mut first = request("run", "agent");
    first["description"] = json!("first description");
    first["catalog"] = json!([entry("read")]);
    let (original, start) = stored(accept(&t.store, &h, &Clock::manual(NOW), &first));
    assert!(start.is_some());
    seed(&t.store, "agent", 1);
    let repeat = json!({"run_id": "run", "program": false, "catalog": null,
        "description": "x".repeat(5000), "scope": null, "limits": {"unknown": 0}});
    let Admission::Existing(run) = admit(
        &t.store,
        &h,
        &Clock::manual(NOW),
        Platform::Windows,
        &repeat,
    )
    .unwrap() else {
        panic!("a known id must bypass all checks without another start token");
    };
    assert_eq!(run, original);
    assert_eq!(run.description.as_deref(), Some("first description"));
    assert_eq!(h.scope_queries().len(), 1);
    assert_eq!(row_count(&t.store), 2);
}

#[test]
fn concurrent_first_admits_grant_one_start_token() {
    let t = Arc::new(temp_store());
    seed(&t.store, "agent", 1);
    let mock = Arc::new(host_for_run("agent", "same"));
    let rendezvous = Arc::new((Mutex::new(0), Condvar::new()));
    let h = Arc::new(DescribeHost({
        let mock = mock.clone();
        move |owner: &Principal, scope_ref: &str| {
            // Both callers must finish their initial unknown-id read before
            // either can insert. A bounded wait also catches a misplaced lock
            // without leaving the test suite stuck at a barrier forever.
            let (arrivals, wake) = &*rendezvous;
            let mut arrived = arrivals.lock().unwrap();
            *arrived += 1;
            wake.notify_all();
            let (arrived, _) = wake
                .wait_timeout_while(arrived, Duration::from_secs(5), |n| *n < 2)
                .unwrap();
            assert_eq!(
                *arrived, 2,
                "both admissions must reach describe without a write lock"
            );
            mock.scope_describe(owner, scope_ref)
        }
    }));
    let mut threads = Vec::new();
    for _ in 0..2 {
        let (t, h) = (t.clone(), h.clone());
        threads.push(std::thread::spawn(move || {
            admit(
                &t.store,
                &*h,
                &Clock::manual(NOW),
                Platform::Unix,
                &request("same", "agent"),
            )
            .unwrap()
        }));
    }
    let mut starts = 0;
    let mut existing = 0;
    for thread in threads {
        match thread.join().unwrap() {
            Admission::Admitted { start: Some(_), .. } => starts += 1,
            Admission::Existing(_) => existing += 1,
            other => panic!("unexpected concurrent admission {other:?}"),
        }
    }
    assert_eq!((starts, existing), (1, 1));
    assert_eq!(mock.scope_queries().len(), 2);
    assert_eq!(row_count(&t.store), 2);
}

#[test]
fn describe_can_write_while_admission_is_attesting() {
    let t = temp_store();
    let path = database_path(&t.store);
    let h = DescribeHost(move |_: &Principal, _: &str| {
        // A separate connection probes SQLite's actual write lock, with no
        // busy wait. Calling Store::write here could instead deadlock on the
        // store's connection mutex and hide the regression behind a timeout.
        let mut connection = crate::sqlite::open(&path).unwrap();
        connection
            .pragma_update(None, "synchronous", "OFF")
            .unwrap();
        connection.busy_timeout(Duration::ZERO).unwrap();
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .expect("describe must be able to acquire the SQLite write lock");
        tx.execute(
            "INSERT INTO meta (key, value) VALUES ('describe_probe', 'written')",
            [],
        )
        .unwrap();
        tx.commit().unwrap();
        Ok(description("agent"))
    });
    let (_, start) = stored(
        admit(
            &t.store,
            &h,
            &Clock::manual(NOW),
            Platform::Unix,
            &request("run", "agent"),
        )
        .unwrap(),
    );
    assert!(start.is_some());
    let written: String = t
        .store
        .read(|c| {
            Ok(c.query_row(
                "SELECT value FROM meta WHERE key = 'describe_probe'",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(written, "written");
}

#[test]
fn known_id_needs_no_write_lock_or_describe() {
    let t = temp_store();
    let h = host("agent");
    let (original, _) = stored(accept(
        &t.store,
        &h,
        &Clock::manual(NOW),
        &request("run", "agent"),
    ));
    let path = database_path(&t.store);
    t.store
        .read(|c| {
            c.busy_timeout(Duration::ZERO)?;
            Ok(())
        })
        .unwrap();
    let mut connection = crate::sqlite::open(path).unwrap();
    connection
        .pragma_update(None, "synchronous", "OFF")
        .unwrap();
    let writer = connection
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    let Admission::Existing(run) = admit(
        &t.store,
        &h,
        &Clock::manual(NOW),
        Platform::Windows,
        &json!({"run_id":"run"}),
    )
    .unwrap() else {
        panic!("known id must return through a read-only lookup");
    };
    assert_eq!(run, original);
    assert_eq!(h.scope_queries().len(), 1);
    writer.rollback().unwrap();
}

#[test]
fn pruned_id_is_unknown_and_never_admitted_again() {
    use crate::restore_at_rest::undo::{ReplacementUse, use_mark_tests as replacement};

    let t = temp_store();
    replacement::seed_unused(&t.store);
    let h = host_for_run("agent", "pruned");
    let mut req = request("pruned", "agent");
    req["deadline_ms"] = json!(NOW);
    stored(accept(&t.store, &h, &Clock::manual(NOW), &req));
    replacement::assert_use(&t.store, ReplacementUse::Used);
    replacement::seed_unused(&t.store);
    assert!(matches!(
        accept(&t.store, &h, &Clock::manual(NOW), &req),
        Admission::Existing(_)
    ));
    replacement::assert_use(&t.store, ReplacementUse::Unused);
    super::super::retention::sweep(&t.store, NOW + 24 * 60 * 60 * 1000 + 1).unwrap();
    req["deadline_ms"] = json!(i64::MAX);
    refused(&t.store, &h, &req, "unknown_run");
    replacement::assert_use(&t.store, ReplacementUse::Unused);
    assert_eq!(h.scope_queries().len(), 1);
    assert_eq!(
        t.store.read(|c| store::lookup(c, "pruned")).unwrap(),
        Lookup::Pruned
    );
}

#[test]
fn windows_admission_uses_the_same_scope_and_budget_checks() {
    let t = temp_store();
    let h = host_for_run("agent", "windows");
    let admitted = admit(
        &t.store,
        &h,
        &Clock::manual(NOW),
        Platform::Windows,
        &request("windows", "agent"),
    )
    .unwrap();
    assert!(matches!(
        admitted,
        Admission::Admitted { start: Some(_), .. }
    ));
    assert_eq!(row_count(&t.store), 1);
    assert_eq!(h.scope_queries().len(), 1);
}

#[test]
fn scope_shape_precedes_attestation_and_needs_no_flow_targets() {
    let t = temp_store();
    let h = host("agent");
    for scope in [
        None,
        Some(Value::Null),
        Some(json!({})),
        Some(
            json!({"owner": {"kind": "reserved", "module_id": "prefrontal"}, "ref": "scope:run", "epoch": "19"}),
        ),
        Some(
            json!({"owner": {"kind": "reserved", "module_id": "prefrontal"}, "ref": "scope:run", "epoch": 19, "extra": true}),
        ),
    ] {
        let mut req = request("run", "agent");
        if let Some(scope) = scope {
            req["scope"] = scope;
        } else {
            req.as_object_mut().unwrap().remove("scope");
        }
        req["program"] = json!(false);
        refused(&t.store, &h, &req, "no_scope");
    }
    assert!(h.scope_queries().is_empty());
    let (run, start) = stored(accept(
        &t.store,
        &h,
        &Clock::manual(NOW),
        &request("run", "agent"),
    ));
    assert_eq!(run.status, Status::Running);
    let start = start.unwrap();
    assert!(start.scope.targets.is_empty());
    assert!(!start.tools.contains_key("model"));
    assert!(!start.tools.contains_key("classify"));
    assert_eq!(start.scope.selector.scope_ref, "scope:run");
    assert_eq!(start.scope.selector.epoch, 19);
}

#[test]
fn non_reserved_owner_and_blank_ref_are_refused_before_describe() {
    let t = temp_store();
    let h = host("agent");
    for scope in [
        json!({"owner": {"kind": "direct"}, "ref": "scope:run", "epoch": 19}),
        json!({"owner": {"kind": "reserved", "module_id": "prefrontal"}, "ref": " \t\n", "epoch": 19}),
    ] {
        let mut req = request("run", "agent");
        req["scope"] = scope;
        refused(&t.store, &h, &req, "no_scope");
    }
    assert!(h.scope_queries().is_empty());
}

#[test]
fn unavailable_describe_has_no_authority() {
    let t = temp_store();
    let h = MockHost::new();
    refused(&t.store, &h, &request("run", "agent"), "no_scope");
    assert_eq!(h.scope_queries().len(), 1);
}

#[test]
fn non_live_status_and_epoch_mismatch_precede_request_validation() {
    let t = temp_store();
    let h = host("agent");
    for answer in [
        {
            let mut d = description("agent");
            d.status = ScopeStatus::Ended;
            d
        },
        {
            let mut d = description("agent");
            d.scope_epoch = Some(20);
            d
        },
        {
            let mut d = description("agent");
            d.scope_epoch = None;
            d
        },
        {
            let mut d = description("agent");
            d.scope = None;
            d
        },
    ] {
        set_description(&h, answer);
        let mut req = request("run", "wrong agent");
        req["program"] = json!(false);
        refused(&t.store, &h, &req, "no_scope");
    }
}

#[test]
fn attested_agent_mismatch_precedes_request_limits_and_catalog() {
    let t = temp_store();
    let h = host("actual-agent");
    let mut req = request("run", "claimed-agent");
    req["program"] = json!(false);
    req["limits"] = json!({"unknown": 0});
    req["catalog"] = json!(false);
    refused(&t.store, &h, &req, "scope_mismatch");
    let mut d = description("actual-agent");
    d.scope.as_mut().unwrap().attributes.agent_id = None;
    set_description(&h, d);
    refused(
        &t.store,
        &h,
        &request("run", "claimed-agent"),
        "scope_mismatch",
    );
}

#[test]
fn attested_run_match_grants_one_start_token() {
    let t = temp_store();
    let h = host_for_run("agent", "attested-run");
    let req = request("attested-run", "agent");
    let (run, start) = stored(accept(&t.store, &h, &Clock::manual(NOW), &req));
    assert_eq!(run.run_id, "attested-run");
    assert_eq!(run.agent_id, "agent");
    assert!(start.is_some());
    assert_eq!(row_count(&t.store), 1);
    assert_eq!(h.scope_queries().len(), 1);
    assert!(matches!(
        accept(&t.store, &h, &Clock::manual(NOW), &req),
        Admission::Existing(_)
    ));
    assert_eq!(h.scope_queries().len(), 1);
}

#[test]
fn attested_run_mismatch_or_absence_precedes_request_limits_and_catalog() {
    let t = temp_store();
    let h = host("agent");
    for run_id in [Some("different-run".to_owned()), None] {
        let mut answer = description("agent");
        answer.scope.as_mut().unwrap().attributes.run_id = run_id;
        set_description(&h, answer);
        let mut req = request("run", "agent");
        refused(&t.store, &h, &req, "scope_mismatch");
        req["program"] = json!(false);
        req["limits"] = json!({"unknown": 0});
        req["catalog"] = json!(false);
        refused(&t.store, &h, &req, "scope_mismatch");
    }
    assert_eq!(h.scope_queries().len(), 4);
    assert_eq!(row_count(&t.store), 0);
}

#[test]
fn required_request_fields_are_checked_after_attestation_before_limits() {
    let t = temp_store();
    let h = host("agent");
    for key in ["run_id", "agent_id", "program", "catalog", "deadline_ms"] {
        let mut req = request("run", "agent");
        req.as_object_mut().unwrap().remove(key);
        req["limits"] = json!({"unknown": 0});
        refused(&t.store, &h, &req, "invalid_request");
    }
    for (key, value) in [
        ("run_id", json!(42)),
        ("agent_id", json!(null)),
        ("program", json!([])),
        ("deadline_ms", json!(1.5)),
        ("deadline_ms", json!("1000")),
        ("deadline_ms", json!(u64::MAX)),
        ("description", json!(null)),
    ] {
        let mut req = request("run", "agent");
        req[key] = value;
        refused(&t.store, &h, &req, "invalid_request");
    }
    assert_eq!(h.scope_queries().len(), 12);
}

#[test]
fn script_byte_limit_is_inclusive() {
    let t = temp_store();
    let h = host("agent");
    let mut req = request("run", "agent");
    req["program"] = json!("x".repeat(MAX_SCRIPT_BYTES + 1));
    refused(&t.store, &h, &req, "invalid_request");
    req["program"] = json!("x".repeat(MAX_SCRIPT_BYTES));
    let (run, start) = stored(accept(&t.store, &h, &Clock::manual(NOW), &req));
    assert_eq!(run.program.len(), MAX_SCRIPT_BYTES);
    assert!(start.is_some());
}

#[test]
fn description_utf8_byte_limit_is_inclusive_and_preserves_the_text() {
    let t = temp_store();
    let h = host("agent");
    let mut req = request("run", "agent");
    let text = "é".repeat(512);
    req["description"] = json!(format!("{text}x"));
    refused(&t.store, &h, &req, "invalid_request");
    req["description"] = json!(text);
    let (run, _) = stored(accept(&t.store, &h, &Clock::manual(NOW), &req));
    assert_eq!(run.description.as_deref(), Some(text.as_str()));
    let Lookup::Found(found) = t.store.read(|c| store::lookup(c, "run")).unwrap() else {
        panic!("missing run");
    };
    assert_eq!(found.description, run.description);
}

#[test]
fn descriptions_refuse_each_line_break_character() {
    let t = temp_store();
    let h = host("agent");
    for newline in ['\n', '\r', '\u{2028}', '\u{2029}'] {
        let mut req = request("run", "agent");
        req["description"] = json!(format!("a{newline}b"));
        refused(&t.store, &h, &req, "invalid_request");
    }
}

#[test]
fn limits_refuse_unknown_keys_and_non_positive_non_integer_values() {
    let t = temp_store();
    let h = host("agent");
    for limits in [
        json!(null),
        json!([]),
        json!({"unknown": 1}),
        json!({"tool_calls": 0}),
        json!({"wall_ms": 0}),
        json!({"output_bytes": 0}),
        json!({"wall_ms": -1}),
        json!({"wall_ms": 1.5}),
        json!({"tool_calls": "1"}),
        json!({"wall_ms": u64::MAX}),
    ] {
        let mut req = request("run", "agent");
        req["limits"] = limits;
        req["catalog"] = json!(false);
        refused(&t.store, &h, &req, "invalid_limits");
    }
}

#[test]
fn tool_and_output_limits_accept_the_cap_and_refuse_cap_plus_one() {
    let t = temp_store();
    let h = host("agent");
    for limits in [json!({"tool_calls": 201}), json!({"output_bytes": 65537})] {
        let mut req = request("run", "agent");
        req["limits"] = limits;
        refused(&t.store, &h, &req, "invalid_limits");
    }
    let mut req = request("run", "agent");
    req["limits"] = json!({"tool_calls": 200, "output_bytes": 65536, "wall_ms": 1_800_000});
    let (run, start) = stored(accept(&t.store, &h, &Clock::manual(NOW), &req));
    let start = start.unwrap();
    assert_eq!(
        start.limits,
        Limits {
            wall_ms: Some(1_800_000),
            ..Limits::default()
        }
    );
    assert_eq!(start.wall_deadline_ms, 1000);
    assert_eq!(
        serde_json::from_str::<Limits>(&run.limits).unwrap(),
        start.limits
    );
}

#[test]
fn catalog_must_be_an_array() {
    let t = temp_store();
    let h = host("agent");
    for catalog in [json!(null), json!({})] {
        let mut req = request("run", "agent");
        req["catalog"] = catalog;
        refused(&t.store, &h, &req, "invalid_catalog");
    }
}

fn dropped_entry(bad: Value, reason: &str) {
    let t = temp_store();
    let h = host("agent");
    let mut req = request("run", "agent");
    req["catalog"] = json!([bad, entry("good")]);
    let (run, start) = stored(accept(&t.store, &h, &Clock::manual(NOW), &req));
    let start = start.unwrap();
    assert_eq!(start.tools.keys().collect::<Vec<_>>(), ["good"]);
    let warnings: Vec<Value> = serde_json::from_str(&run.warnings).unwrap();
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0]["code"], "tool_entry_invalid");
    assert!(warnings[0]["reason"].as_str().unwrap().contains(reason));
    let name = req["catalog"][0]["name"].as_str();
    assert_eq!(
        warnings[0]["tool"],
        name.map_or(json!(0), |name| json!(name))
    );
    assert_eq!(
        warnings[0].get("module"),
        req["catalog"][0].get("module").filter(|v| v.is_string())
    );
    if let Some(name) = name {
        assert!(!start.tools.contains_key(name));
        assert_eq!(
            start.unavailable.contains_key(name),
            check_name(name).is_ok()
        );
        if let Some(unavailable) = start.unavailable.get(name) {
            assert_eq!(unavailable.reason, warnings[0]["reason"].as_str().unwrap());
        }
    }
    let callable = json!([entry("good")]);
    assert_eq!(recorded_catalog(&t.store, &run.run_id), callable);
    assert_eq!(run.catalog_digest, catalog_digest(&callable).unwrap());
}

#[test]
fn malformed_catalog_entries_are_dropped_individually() {
    dropped_entry(json!(false), "must be an object");
    for bad in [
        json!({"name":"read"}),
        json!({"name":"read", "module":"notes", "op":"list", "extra":true}),
        {
            let mut e = entry("read");
            e["extra"] = json!(true);
            e
        },
    ] {
        dropped_entry(
            bad,
            "expected name, input_schema, module, op and optional result_format",
        );
    }
    let mut bad = entry("read");
    bad["name"] = json!(false);
    dropped_entry(bad, "name must be a string");
}

#[test]
fn a_slash_in_one_tool_name_does_not_refuse_the_catalog() {
    dropped_entry(entry("llm_classify/v1"), "invalid tool name");
}

#[test]
fn tool_names_are_ascii_identifiers_of_at_most_128_bytes() {
    let t = temp_store();
    let h = host("agent");
    for name in [
        "1abc".to_owned(),
        "".to_owned(),
        "a b".to_owned(),
        "é".to_owned(),
        "x".repeat(129),
    ] {
        dropped_entry(entry(&name), "invalid tool name");
    }
    let mut req = request("run", "agent");
    let longest = "x".repeat(128);
    req["catalog"] = json!([entry(&longest), entry("_A0")]);
    let (_, start) = stored(accept(&t.store, &h, &Clock::manual(NOW), &req));
    assert_eq!(
        start
            .unwrap()
            .tools
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["_A0", longest.as_str()]
    );
}

#[test]
fn provider_names_are_mapped_only_in_the_program_catalog() {
    let t = temp_store();
    let h = host("agent");
    let mut req = request("run", "agent");
    req["catalog"] = json!([
        {"name":"notion_notion-search", "input_schema":true, "module":"mock", "op":"notion_notion-search"},
        {"name":"other.read-v2", "input_schema":true, "module":"mock", "op":"other.read-v2"},
        entry("_A0")
    ]);
    let (run, start) = stored(accept(&t.store, &h, &Clock::manual(NOW), &req));
    let tools = start.unwrap().tools;
    assert_eq!(
        tools.keys().map(String::as_str).collect::<Vec<_>>(),
        ["_A0", "notion_notion_search", "other_read_v2"]
    );
    assert_eq!(tools["notion_notion_search"].op, "notion_notion-search");
    assert_eq!(tools["other_read_v2"].op, "other.read-v2");
    let issued = json!([
        {"name":"notion_notion_search", "input_schema":true, "module":"mock", "op":"notion_notion-search"},
        {"name":"other_read_v2", "input_schema":true, "module":"mock", "op":"other.read-v2"},
        entry("_A0")
    ]);
    assert_eq!(recorded_catalog(&t.store, &run.run_id), issued);
    assert_eq!(run.catalog_digest, catalog_digest(&issued).unwrap());
}

#[test]
fn removed_tool_catalog_drops_bad_notices_without_hiding_live_or_unavailable_tools() {
    use cortexkit_role_tool_provider::catalog::{CatalogAnswer, MAX_REMOVED_TOOLS};

    let admitted = catalog(
        &json!([entry("still_live"), {
            "name":"unavailable_tool", "input_schema":42, "module":"mock", "op":"unavailable_tool"
        }]),
        &[],
    )
    .unwrap();
    assert!(admitted.tools.contains_key("still_live"));
    assert!(admitted.unavailable.contains_key("unavailable_tool"));

    let mut notices = vec![
        json!({"name":"still-live", "message":"This cannot hide the live tool."}),
        json!({"name":"unavailable-tool", "message":"This cannot override a drop."}),
        json!({"name":"gone-bad", "message":7}),
        json!({"name":"gone-big", "message":"é".repeat(151)}),
        json!({"name":"gone-line", "message":"Line one\u{2028}Line two"}),
        json!({"name":"gone-control", "message":"Contains an escape: \u{1b}"}),
        json!({"name":"gone-direction", "message":"Contains a direction override: \u{202e}"}),
        json!({"name":"gone/bad", "message":"Not a program name."}),
        json!({"name":"gone-bad", "message":"The service removed this tool."}),
        json!({"name":"gone.bad", "message":"An older notice for the same program name."}),
    ];
    notices.resize(MAX_REMOVED_TOOLS, Value::Null);
    notices.push(json!({"name":"gone_late", "message":"Beyond the reply limit."}));
    let answer: CatalogAnswer = serde_json::from_value(json!({
        "generation":"g", "catalog_digest":"d", "removed":notices
    }))
    .unwrap();
    let removed = removed_reasons(&admitted, answer.read_removed().cloned().collect());
    assert_eq!(
        removed,
        BTreeMap::from([("gone_bad".into(), "The service removed this tool.".into())])
    );
}

#[test]
fn reserved_tool_names_are_dropped_and_never_exposed() {
    for name in ["__proto__", "constructor", "prototype", "tools", "console"] {
        dropped_entry(entry(name), "reserved tool name");
    }
}

#[test]
fn mapped_catalog_names_still_have_to_be_valid_and_unreserved() {
    let catalog = catalog(&json!([entry("1-a"), entry("--proto--")]), &[]).unwrap();
    assert!(catalog.tools.is_empty());
    assert!(catalog.unavailable.is_empty());
    assert_eq!(catalog.warnings.len(), 2);
    assert_eq!(catalog.warnings[0]["tool"], "1_a");
    assert_eq!(catalog.warnings[0]["reason"], "invalid tool name");
    assert_eq!(catalog.warnings[1]["tool"], "__proto__");
    assert_eq!(catalog.warnings[1]["reason"], "reserved tool name");
}

#[test]
fn duplicate_tool_names_drop_every_claim_and_warn_once() {
    let t = temp_store();
    let h = host("agent");
    let mut req = request("run", "agent");
    let mut other = entry("read");
    other["module"] = json!("calendar");
    req["catalog"] = json!([entry("read"), other, entry("good")]);
    let (run, start) = stored(accept(&t.store, &h, &Clock::manual(NOW), &req));
    let start = start.unwrap();
    assert!(!start.tools.contains_key("read"));
    assert!(start.tools.contains_key("good"));
    assert_eq!(start.unavailable["read"].reason, "duplicate tool name");
    let warnings: Vec<Value> = serde_json::from_str(&run.warnings).unwrap();
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0]["tool"], "read");
    assert_eq!(warnings[0]["reason"], "duplicate tool name");
    let callable = json!([entry("good")]);
    assert_eq!(recorded_catalog(&t.store, &run.run_id), callable);
    assert_eq!(run.catalog_digest, catalog_digest(&callable).unwrap());
}

#[test]
fn mapped_catalog_names_drop_all_clashing_spellings_and_warn_once() {
    let catalog = catalog(
        &json!([
            entry("notion_notion-search"),
            entry("notion_notion.search"),
            entry("notion_notion_search"),
            entry("other")
        ]),
        &[],
    )
    .unwrap();
    assert_eq!(catalog.callable, json!([entry("other")]));
    assert!(!catalog.tools.contains_key("notion_notion_search"));
    assert_eq!(catalog.warnings.len(), 1);
    let warning = &catalog.warnings[0];
    assert_eq!(warning["tool"], "notion_notion_search");
    assert_eq!(warning["reason"], "duplicate tool name");
    assert_eq!(
        warning["message"],
        "Catalog entry \"notion_notion_search\" was dropped: duplicate tool name; \"notion_notion-search\", \"notion_notion.search\", \"notion_notion_search\" map to the same name."
    );
    assert_eq!(
        catalog.unavailable["notion_notion_search"].message,
        warning["message"].as_str().unwrap()
    );
}

#[test]
fn module_and_op_are_nonempty_strings_with_a_128_byte_cap() {
    for field in ["module", "op"] {
        for value in [json!(""), json!("x".repeat(129)), json!(null)] {
            let mut e = entry("read");
            e[field] = value;
            dropped_entry(e, &format!("invalid {field}"));
        }
    }
}

#[test]
fn unavailable_names_are_checked_and_collisions_drop_every_claim() {
    use basal_host::run_scope::{CatalogGap, RefusalReason};
    let gap = |module: &str, names: &[&str]| CatalogGap {
        module: module.into(),
        tools: names.iter().map(|name| (*name).into()).collect(),
        reason: RefusalReason::CatalogUnreadable,
        problem: "provider catalog refused".into(),
        detail: None,
        refusal: None,
    };
    let gaps = [
        gap(
            "aft",
            &[
                "llm.classify/v1",
                "constructor",
                "good",
                "repeated",
                "malformed",
                "lost",
            ],
        ),
        gap("other", &["repeated"]),
    ];
    let mut malformed = entry("malformed");
    malformed["op"] = json!(false);
    let catalog = catalog(&json!([entry("good"), malformed, entry("retained")]), &gaps).unwrap();
    assert_eq!(catalog.tools.keys().collect::<Vec<_>>(), vec!["retained"]);
    assert!(!catalog.unavailable.contains_key("llm.classify/v1"));
    assert!(!catalog.unavailable.contains_key("llm_classify/v1"));
    assert!(!catalog.unavailable.contains_key("constructor"));
    for name in ["good", "repeated", "malformed"] {
        assert_eq!(catalog.unavailable[name].reason, "duplicate tool name");
        assert_eq!(
            catalog
                .warnings
                .iter()
                .filter(|warning| warning["tool"] == name)
                .count(),
            1
        );
    }
    assert_eq!(catalog.unavailable["lost"].reason, "catalog_unreadable");
    assert_eq!(catalog.warnings.len(), 5);
    assert_eq!(catalog.callable, json!([entry("retained")]));
}

#[test]
fn mapped_catalog_gaps_keep_their_program_names_and_block_colliding_entries() {
    use basal_host::run_scope::{CatalogGap, RefusalReason};
    let gap = CatalogGap {
        module: "mock".into(),
        tools: vec!["lost.tool".into(), "a-tool".into()],
        reason: RefusalReason::CatalogUnreadable,
        problem: "catalog refused".into(),
        detail: None,
        refusal: None,
    };
    let catalog = catalog(&json!([entry("a_tool")]), &[gap]).unwrap();
    assert!(catalog.tools.is_empty());
    assert_eq!(catalog.unavailable["a_tool"].reason, "duplicate tool name");
    assert_eq!(
        catalog.unavailable["lost_tool"].reason,
        "catalog_unreadable"
    );
    assert_eq!(
        catalog.unavailable["lost_tool"].message,
        "codemode can't use lost_tool, a_tool from provider mock: catalog refused"
    );
}

#[test]
fn schema_failures_and_external_refs_drop_only_the_bad_entry() {
    for (schema, reason) in [
        (
            json!({"type":"uncompilable"}),
            "the schema does not compile:",
        ),
        (
            json!({"$ref":"https://example.org/schema"}),
            "not a same-document fragment",
        ),
        (
            json!({"$ref":"file:///etc/schema.json"}),
            "not a same-document fragment",
        ),
    ] {
        let mut e = entry("read");
        e["input_schema"] = schema;
        dropped_entry(e, reason);
    }
}

#[test]
fn same_document_schema_compiles_once_and_scope_targets_come_from_modules() {
    let t = temp_store();
    let h = host("agent");
    let mut e = entry("read");
    e["input_schema"] = json!({"$defs":{"input":{"type":"integer"}}, "$ref":"#/$defs/input"});
    let mut other = entry("other");
    other["module"] = json!("calendar");
    let mut req = request("run", "agent");
    req["catalog"] = json!([e, other, entry("third")]);
    let (run, start) = stored(accept(&t.store, &h, &Clock::manual(NOW), &req));
    let start = start.unwrap();
    assert!(start.tools["read"].input_schema.is_valid(&json!(42)));
    assert!(!start.tools["read"].input_schema.is_valid(&json!("42")));
    assert_eq!(
        start.scope.targets.into_iter().collect::<Vec<_>>(),
        vec!["calendar", "notes"]
    );
    assert_eq!(run.agent_id, "agent");
    assert_eq!(run.catalog_digest.len(), 64);
}

#[test]
fn agent_cap_is_two_attested_nonterminal_runs_in_the_transaction() {
    for at_cap in [2, 3] {
        let t = temp_store();
        let h = host_for_run("actual", "new");
        seed(&t.store, "actual", at_cap);
        refused(&t.store, &h, &request("new", "actual"), "busy");
        refused(&t.store, &h, &request("new", "other"), "scope_mismatch");
    }
    let t = temp_store();
    let h = host_for_run("actual", "new");
    seed(&t.store, "actual", 1);
    let (_, start) = stored(accept(
        &t.store,
        &h,
        &Clock::manual(NOW),
        &request("new", "actual"),
    ));
    assert!(start.is_some());
    assert_eq!(
        t.store
            .read(|c| store::running_counts(c, store::RunOwner::Agent("actual")))
            .unwrap(),
        (2, 2)
    );
}

#[test]
fn basal_cap_is_sixteen_nonterminal_runs_in_the_transaction() {
    for at_cap in [16, 17] {
        let t = temp_store();
        let h = host_for_run("new-agent", "new");
        for i in 0..at_cap {
            seed(&t.store, &format!("agent:{i}"), 1);
        }
        refused(&t.store, &h, &request("new", "new-agent"), "busy");
    }
    let t = temp_store();
    let h = host_for_run("new-agent", "new");
    for i in 0..15 {
        seed(&t.store, &format!("agent:{i}"), 1);
    }
    stored(accept(
        &t.store,
        &h,
        &Clock::manual(NOW),
        &request("new", "new-agent"),
    ));
    assert_eq!(
        t.store
            .read(|c| store::running_counts(c, store::RunOwner::Agent("new-agent")))
            .unwrap(),
        (1, 16)
    );
}

#[test]
fn concurrent_distinct_admits_cannot_overfill_the_agent_cap() {
    let t = Arc::new(temp_store());
    seed(&t.store, "agent", 1);
    let barrier = Arc::new(Barrier::new(2));
    let threads: Vec<_> = (0..2)
        .map(|i| {
            let (t, barrier) = (t.clone(), barrier.clone());
            std::thread::spawn(move || {
                let id = format!("new:{i}");
                let h = host_for_run("agent", &id);
                barrier.wait();
                accept(&t.store, &h, &Clock::manual(NOW), &request(&id, "agent"))
            })
        })
        .collect();
    let mut admitted = 0;
    let mut busy = 0;
    for thread in threads {
        match thread.join().unwrap() {
            Admission::Admitted { start: Some(_), .. } => admitted += 1,
            Admission::Refused(refusal) if refusal.code == "busy" => busy += 1,
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!((admitted, busy), (1, 1));
    assert_eq!(
        t.store
            .read(|c| store::running_counts(c, store::RunOwner::Agent("agent")))
            .unwrap(),
        (2, 2)
    );
}

#[test]
fn deadline_at_or_before_admission_inserts_terminal_without_a_start_token() {
    let t = temp_store();
    for deadline in [NOW - 1, NOW] {
        let id = format!("expired:{deadline}");
        let h = host_for_run("agent", &id);
        let mut req = request(&id, "agent");
        req["deadline_ms"] = json!(deadline);
        let (run, start) = stored(accept(&t.store, &h, &Clock::manual(NOW), &req));
        assert!(
            start.is_none(),
            "expired run must not register a scope or spawn"
        );
        assert_eq!(run.status, Status::BudgetExhausted(Budget::Wall));
        assert_eq!(run.error.unwrap().code, "budget_exhausted:wall");
        assert_eq!(run.duration_ms, Some(0));
        assert_eq!(run.ended_at, Some(NOW));
        assert!(run.output.is_empty());
        assert!(
            t.store
                .read(|c| store::calls(c, &run.run_id))
                .unwrap()
                .is_empty()
        );
    }
    assert_eq!(
        t.store
            .read(|c| store::running_counts(c, store::RunOwner::Agent("agent")))
            .unwrap(),
        (0, 0)
    );
}

#[test]
fn wall_deadline_uses_the_injected_clock_and_saturating_addition() {
    let t = temp_store();
    let h = host("agent");
    let mut req = request("run", "agent");
    req["limits"] = json!({"wall_ms": 1});
    let (_, start) = stored(accept(&t.store, &h, &Clock::manual(NOW), &req));
    assert_eq!(start.unwrap().wall_deadline_ms, NOW + 1);
    let h = host_for_run("agent", "default");
    let (_, start) = stored(accept(
        &t.store,
        &h,
        &Clock::manual(NOW),
        &request("default", "agent"),
    ));
    assert_eq!(start.unwrap().wall_deadline_ms, 1000);
}

#[test]
fn invalid_catalog_precedes_busy() {
    let t = temp_store();
    let h = host("agent");
    seed(&t.store, "agent", 2);
    let mut req = request("run", "agent");
    req["catalog"] = json!(null);
    refused(&t.store, &h, &req, "invalid_catalog");
}

#[test]
fn per_tool_result_format_is_optional_typed_and_preserved() {
    let legacy = entry("read");
    let mut content = entry("read_content");
    content["result_format"] = json!("tool-result/v1");
    let mut future = entry("read_future");
    future["result_format"] = json!("future/v2");
    let catalog = catalog(&json!([legacy, content, future]), &[]).unwrap();
    let tools = catalog.tools;
    assert!(tools["read"].result_format.is_none());
    assert_eq!(
        tools["read_content"].result_format,
        Some(cortexkit_role_tool_provider::result::ResultFormat::ToolResultV1)
    );
    assert_eq!(
        tools["read_future"].result_format,
        Some(cortexkit_role_tool_provider::result::ResultFormat::Unknown(
            "future/v2".into()
        ))
    );
    let mut invalid = entry("invalid");
    invalid["result_format"] = json!(true);
    dropped_entry(invalid, "result_format must be a string");
}
