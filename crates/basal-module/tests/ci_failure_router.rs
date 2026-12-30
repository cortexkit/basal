//! Execute the shipped CI failure router with real workers and stored deduplication state.
//! Synthetic Plexus notices resolve to digest-verified bodies before owner routing.
mod common;
#[path = "common/github_bindings.rs"]
mod github_bindings;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use basal_core::{Manifest, NoHooks, RunState};
use basal_host::mock::MockHost;
use basal_host::{
    CallClass, CallRequest, CompletionSink, Dispatched, EventBody, EventDecl, EventOrigin, Host,
    HostOutcome, InstallStatus, MockCatalog, MockConsent, OpDecl, OpKind, TransportError,
};
use basal_module::{caller::Caller, module::Hosts};
use basal_proto::{CallKind, JsonText, Primitive};
use common::{Fixture, Options};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const MANIFEST: &str = include_str!("../../../flows/ci-failure-router/manifest.json");
const SCRIPT: &str = include_str!("../../../flows/ci-failure-router/flow.js");
const BASAL: &str = "agent_0000000000000009";
const PLEX: &str = "agent_0000000000000024";

#[derive(Default)]
struct CiHost {
    mock: MockHost,
    bodies: Mutex<BTreeMap<String, Value>>,
    writes: Mutex<Vec<Value>>,
    resolved: AtomicUsize,
    refuse: AtomicBool,
    reads: Mutex<Vec<Value>>,
    supersession: Mutex<Option<HostOutcome>>,
    job_log_reads: Mutex<Vec<String>>,
    job_log: Mutex<Option<HostOutcome>>,
    bindings: github_bindings::MockBindings,
}

fn text(value: Value) -> JsonText {
    JsonText::new(value.to_string()).unwrap()
}

fn supersession_reply(repository: &str, run_id: u64, superseded: bool) -> HostOutcome {
    let newer = superseded.then(|| {
        json!({
            "id":run_id + 1, "run_number":8, "status":"queued", "conclusion":null,
            "created_at":"2027-01-01T12:01:00Z",
            "url":format!("https://github.com/{repository}/actions/runs/{}", run_id + 1)
        })
    });
    HostOutcome::fulfilled(text(json!({
        "result":{
            "repository":repository, "superseded":superseded,
            "run":{"id":run_id, "run_number":7, "status":"completed", "conclusion":"failure",
                "created_at":"2027-01-01T12:00:00Z"},
            "newer":newer
        }
    })))
}

fn job_log_reply(repository: &str, job_id: u64, log: &str) -> HostOutcome {
    HostOutcome::fulfilled(text(json!({
        "result": {
            "repository": repository, "job_id": job_id, "total_bytes": log.len(),
            "truncated": false, "text": log
        }
    })))
}

impl CiHost {
    fn answer(&self, request: &CallRequest) -> Option<HostOutcome> {
        let args: Value = serde_json::from_str(request.args.as_str()).unwrap();
        if request.kind
            == (CallKind::Op {
                module: "plexus".into(),
                op: "github_read".into(),
            })
        {
            if args["action"] == "github.bindings.list" {
                return Some(self.bindings.answer(request.args.as_str()));
            }
            assert_eq!(args.as_object().unwrap().len(), 3);
            let repository = args["repository"].as_str().unwrap().to_owned();
            assert!(repository.starts_with("cortexkit/"));
            assert_eq!(repository, repository.to_ascii_lowercase());
            if args["action"] == "github.actions.job_log" {
                assert_eq!(args["args"].as_object().unwrap().len(), 2);
                let job_id = args["args"]["job_id"].as_u64().unwrap();
                assert!(job_id > 0);
                assert_eq!(args["args"]["max_bytes"], 65536);
                self.job_log_reads
                    .lock()
                    .unwrap()
                    .push(request.args.as_str().to_owned());
                return Some(
                    self.job_log
                        .lock()
                        .unwrap()
                        .clone()
                        .unwrap_or_else(|| job_log_reply(&repository, job_id, "")),
                );
            }
            assert_eq!(args["action"], "github.actions.run.superseded");
            assert_eq!(args["args"].as_object().unwrap().len(), 1);
            let run_id = args["args"]["run_id"].as_u64().unwrap();
            assert!(run_id > 0);
            self.reads.lock().unwrap().push(args);
            return Some(
                self.supersession
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(|| supersession_reply(&repository, run_id, false)),
            );
        }
        if request.kind == CallKind::Primitive(Primitive::SinkDigest) {
            let item = &args["item"];
            assert!(item["title"].as_str().unwrap().chars().count() <= 80);
            assert!(item["body"].as_str().unwrap().len() <= 4096);
            assert!(serde_json::to_vec(&item["data"]).unwrap().len() <= 8192);
            assert!(serde_json::to_vec(item).unwrap().len() <= 16384);
            assert!(item["links"].as_array().unwrap().len() <= 8);
            self.writes.lock().unwrap().push(args);
            if self.refuse.swap(false, Ordering::Relaxed) {
                return Some(HostOutcome::rejected(text(json!({
                    "code":"sink_target_not_in_audience", "message":"unknown agent"
                }))));
            }
            return Some(HostOutcome::fulfilled(text(json!({"ok":true}))));
        }
        if request.kind
            == (CallKind::Op {
                module: "plexus".into(),
                op: "events_get".into(),
            })
        {
            let body = self.bodies.lock().unwrap()[args["event_key"].as_str().unwrap()].to_string();
            self.resolved.fetch_add(1, Ordering::Relaxed);
            return Some(HostOutcome::fulfilled(text(json!({
                "body":body, "digest":format!("{:x}", Sha256::digest(body.as_bytes())),
                "event_key":args["event_key"], "event_name":args["event_name"]
            }))));
        }
        None
    }
}

impl Host for CiHost {
    fn supports_core_capability(&self, capability: &str) -> bool {
        capability == basal_host::core_host::FLOW_DIGEST_REPLACE_KEY_V1
    }
    fn classify(&self, kind: &CallKind) -> CallClass {
        self.mock.classify(kind)
    }
    fn dispatch(&self, request: &CallRequest) -> Result<Dispatched, TransportError> {
        if let Some(outcome) = self.answer(request) {
            return Ok(Dispatched::Completed(outcome));
        }
        self.mock.dispatch(request)
    }
    fn dispatch_classified(
        &self,
        request: &CallRequest,
        class: CallClass,
    ) -> Result<Dispatched, TransportError> {
        if let Some(outcome) = self.answer(request) {
            return Ok(Dispatched::Completed(outcome));
        }
        self.mock.dispatch_classified(request, class)
    }
    fn dispatch_committed(&self, request: &CallRequest) {
        self.mock.dispatch_committed(request);
    }
    fn now_ms(&self) -> f64 {
        self.mock.now_ms()
    }
    fn random(&self) -> f64 {
        self.mock.random()
    }
    fn attach(&self, sink: Arc<dyn CompletionSink>) {
        self.mock.attach(sink);
    }
    fn install_status(&self, flow: &str, version: u32) -> Result<InstallStatus, TransportError> {
        self.mock.install_status(flow, version)
    }
}

struct Test {
    f: Fixture,
    host: Arc<CiHost>,
}
impl Test {
    fn new() -> Self {
        let host = Arc::new(CiHost::default());
        let catalog = MockCatalog::standard();
        catalog.set_op(
            "plexus",
            "events_get",
            OpDecl {
                kind: Some(OpKind::Query),
                cause_echo: false,
                shell_capable: false,
            },
        );
        catalog.set_op(
            "plexus",
            "github_read",
            OpDecl {
                kind: Some(OpKind::Query),
                cause_echo: false,
                shell_capable: false,
            },
        );
        for (_, owner, _) in github_bindings::routing() {
            catalog.add_agent(&owner);
        }
        for name in ["github_ci_job_failed", "github_ci_run_completed"] {
            catalog.set_event(
                "plexus",
                name,
                2,
                EventDecl {
                    headers: ["kind", "repo", "project", "pr", "branch", "conclusion"]
                        .map(str::to_owned)
                        .into(),
                    origin: EventOrigin::External,
                    body: EventBody::Resolved {
                        resolve_op: "events_get".into(),
                    },
                },
            );
        }
        let consent = MockConsent::new();
        let f = common::fixture(
            "ci-failure-router",
            Options {
                hosts: Some(Hosts {
                    host: host.clone(),
                    catalog: Arc::new(catalog),
                    consent: Arc::new(consent.clone()),
                    transport: Arc::new(basal_module::unconfigured::NoWaitingTransport),
                    hooks: Arc::new(NoHooks),
                }),
                ..Options::with_worker()
            },
        );
        basal_core::test_support::seed_stored_version(&f.module.rt, SCRIPT, MANIFEST, false)
            .unwrap();
        Self { f, host }
    }
    fn notice(&self, body: Value, repo: &str, branch: &str, admitted: bool) -> Option<String> {
        let run = self.run_notice(body, repo, branch, admitted)?;
        let done = self.f.module.rt.run(&run).unwrap();
        assert_eq!(done.state, RunState::Succeeded, "{done:#?}");
        Some(run)
    }

    fn run_notice(
        &self,
        mut body: Value,
        repo: &str,
        branch: &str,
        admitted: bool,
    ) -> Option<String> {
        let name = if body["kind"] == "ci_job" {
            "github_ci_job_failed"
        } else {
            "github_ci_run_completed"
        };
        let key = format!("{:064x}", self.host.bodies.lock().unwrap().len() + 1);
        body["event_key"] = json!(key);
        let bytes = body.to_string();
        let conclusion = body["conclusion"].as_str().unwrap_or("").to_owned();
        self.host.bodies.lock().unwrap().insert(key.clone(), body);
        let resolved = self.host.resolved.load(Ordering::Relaxed);
        let report = self
            .f
            .module
            .rt
            .admit_events(&[basal_core::events::Notice {
                published_at_ms: self.f.clock.now_ms(),
                subject: format!("ck.account.event.plexus.{name}.v2"),
                event_key: key,
                digest: format!("{:x}", Sha256::digest(bytes.as_bytes())),
                headers: [
                    ("kind".into(), name.into()),
                    ("repo".into(), repo.into()),
                    ("branch".into(), branch.into()),
                    ("conclusion".into(), conclusion),
                ]
                .into(),
            }])
            .unwrap();
        let startable = self.f.module.rt.startable().unwrap();
        if !admitted {
            assert_eq!((report.filtered_out, report.admitted), (1, 0));
            assert!(startable.is_empty());
            assert_eq!(self.host.resolved.load(Ordering::Relaxed), resolved);
            return None;
        }
        assert_eq!(report.admitted, 1);
        assert_eq!(startable.len(), 1);
        let run = startable[0].0.clone();
        self.f.module.engine.run_until_idle(1000).unwrap();
        Some(run)
    }
    fn ci(&self, body: Value) -> String {
        let repo = body["repo"].as_str().unwrap().to_owned();
        let branch = body["head_branch"].as_str().unwrap_or("").to_owned();
        self.notice(body, &repo, &branch, true).unwrap()
    }
    fn writes(&self) -> Vec<Value> {
        self.host.writes.lock().unwrap().clone()
    }
    fn reads(&self) -> Vec<Value> {
        self.host.reads.lock().unwrap().clone()
    }
    fn supersession(&self, outcome: HostOutcome) {
        *self.host.supersession.lock().unwrap() = Some(outcome);
    }
    fn job_log(&self, outcome: HostOutcome) {
        *self.host.job_log.lock().unwrap() = Some(outcome);
    }
    fn job_log_reads(&self) -> Vec<String> {
        self.host.job_log_reads.lock().unwrap().clone()
    }
    fn memory(&self) -> Value {
        let stored: String = self
            .f
            .module
            .rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT value FROM kv WHERE flow_id='ci-failure-router' AND key='ci-router'",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
        serde_json::from_str(&stored).unwrap()
    }
}

fn job(repo: &str, id: u64) -> Value {
    let mut body: Value =
        serde_json::from_str(include_str!("data/template-ci-job-v2.json")).unwrap();
    body["repo"] = json!(repo);
    body["id"] = json!(id);
    body["name"] = json!(format!("linux shard {id}"));
    body["url"] = json!(format!(
        "https://github.com/{repo}/actions/runs/42/job/{id}"
    ));
    body
}
fn run(repo: &str, conclusion: &str) -> Value {
    let mut body: Value =
        serde_json::from_str(include_str!("data/template-ci-run-v2.json")).unwrap();
    body["repo"] = json!(repo);
    body["conclusion"] = json!(conclusion);
    body["url"] = json!(format!("https://github.com/{repo}/actions/runs/42"));
    body
}

fn completed_at(t: &Test, age_ms: i64) -> String {
    jiff::Timestamp::from_millisecond(t.host.now_ms() as i64 - age_ms)
        .unwrap()
        .to_zoned(jiff::tz::TimeZone::UTC)
        .strftime("%Y-%m-%dT%H:%M:%SZ")
        .to_string()
}

#[test]
fn published_manifest_is_global_with_only_ci_v2_repo_filters_and_minimal_grants() {
    Manifest::parse_ordinary(MANIFEST).unwrap();
    let value: Value = serde_json::from_str(MANIFEST).unwrap();
    assert_eq!(value["audience"], json!({"kind":"global"}));
    assert_eq!(value["version"], 24);
    println!(
        "ci-failure-router v{} code hash: {}",
        value["version"],
        basal_core::ids::hex(&basal_core::ids::code_hash(SCRIPT, &value.to_string()))
    );
    assert!(
        value["purpose"]
            .as_str()
            .unwrap()
            .contains("cortexkit/cerebellum")
    );
    assert!(
        value["purpose"]
            .as_str()
            .unwrap()
            .contains("CI off by owner decision")
    );
    assert_eq!(
        value["sinks"],
        json!([{"agent":"$audience", "digest_max":"wake"}])
    );
    assert_eq!(
        value["ops"],
        json!([{"module":"plexus", "op":"events_get"}, {"module":"plexus", "op":"github_read"}])
    );
    assert_eq!(
        value["trigger"]["events"],
        json!([
            {"module":"plexus", "name":"github_ci_job_failed", "version":2, "match":{"repo":"cortexkit/*"}, "max_age":"6h"},
            {"module":"plexus", "name":"github_ci_run_completed", "version":2, "match":{"repo":"cortexkit/*"}, "max_age":"6h"}
        ])
    );
    assert_eq!(value["deadline"], "2m");
    assert!(value.get("params").is_none());
    assert!(value.get("template").is_none());
    assert!((1..=1500).contains(&value["explanation"].as_str().unwrap().chars().count()));
    assert!(value["changes"].as_str().unwrap().chars().count() <= 600);
}

#[test]
fn two_repos_route_to_distinct_stable_owners() {
    let t = Test::new();
    t.ci(job("CortexKit/Basal", 101));
    t.ci(job("cortexkit/plexus", 101));
    let writes = t.writes();
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[0]["agent"], BASAL);
    assert_eq!(writes[1]["agent"], PLEX);
    assert_eq!(writes[0]["replace_key"], "ci:cortexkit/basal:42:1");
    assert_eq!(writes[1]["replace_key"], "ci:cortexkit/plexus:42:1");
    assert_eq!(t.memory()["runs"].as_object().unwrap().len(), 2);
}

#[test]
fn newly_bound_repo_routes_without_flow_changes() {
    let t = Test::new();
    let mut snapshot = github_bindings::snapshot();
    snapshot["bindings"].as_array_mut().unwrap().push(json!({
        "repository":"cortexkit/brand-new", "agent_id":PLEX, "app_handle_id":"brand-new-app"
    }));
    snapshot["bindings"]
        .as_array_mut()
        .unwrap()
        .sort_by_key(|b| b["repository"].as_str().unwrap().to_owned());
    t.host.bindings.set(github_bindings::reply(snapshot));
    t.ci(job("cortexkit/brand-new", 101));
    assert_eq!(t.writes().len(), 1);
    assert_eq!(t.writes()[0]["agent"], PLEX);
}

#[test]
fn bindings_cache_reuses_then_refreshes_at_ten_minutes() {
    let t = Test::new();
    t.host.mock.set_clock(common::T0 as f64);
    t.ci(job("cortexkit/basal", 101));
    let original = github_bindings::snapshot();
    let checked_at = common::T0;
    let cached = github_bindings::cache(&t.f, "ci-failure-router");
    assert_eq!(
        cached,
        json!({"generation":38, "checked_at":checked_at, "bindings":original["bindings"]})
    );
    let mut refreshed = original.clone();
    refreshed["generation"] = json!(39);
    let basal = refreshed["bindings"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|b| b["repository"] == "cortexkit/basal")
        .unwrap();
    basal["agent_id"] = json!(PLEX);
    basal["app_handle_id"] = json!("replacement-app");
    t.host
        .bindings
        .set(github_bindings::reply(refreshed.clone()));

    t.host.mock.set_clock((common::T0 + 599_999) as f64);
    t.ci(job("cortexkit/basal", 102));
    assert_eq!(t.writes().last().unwrap()["agent"], BASAL);
    assert_eq!(t.host.bindings.reads.lock().unwrap().len(), 1);
    assert_eq!(github_bindings::cache(&t.f, "ci-failure-router"), cached);

    t.host.mock.set_clock((common::T0 + 600_000) as f64);
    t.ci(job("cortexkit/basal", 103));
    assert_eq!(t.writes().last().unwrap()["agent"], PLEX);
    assert_eq!(t.host.bindings.reads.lock().unwrap().len(), 2);
    assert_eq!(
        github_bindings::cache(&t.f, "ci-failure-router"),
        json!({
            "generation":39, "checked_at":checked_at + 600_000, "bindings":refreshed["bindings"]
        })
    );
}

#[test]
fn bindings_read_errors_keep_warm_routes_and_throttle_retries() {
    for outcome in [
        github_bindings::unavailable(),
        HostOutcome::rejected(text(json!({"code":"store_failure"}))),
    ] {
        let t = Test::new();
        t.host.mock.set_clock(common::T0 as f64);
        t.ci(job("cortexkit/basal", 101));
        t.host.bindings.set(outcome);
        for (id, elapsed) in [(102, 600_000), (103, 600_001)] {
            t.host.mock.set_clock((common::T0 + elapsed) as f64);
            t.ci(job("cortexkit/basal", id));
        }
        assert_eq!(t.host.bindings.reads.lock().unwrap().len(), 2);
        assert_eq!(t.writes().len(), 3);
        assert!(t.writes().iter().all(|w| w["agent"] == BASAL));
        assert_eq!(
            github_bindings::cache(&t.f, "ci-failure-router"),
            json!({
                "generation":38, "checked_at":common::T0 + 600_000,
                "bindings":github_bindings::snapshot()["bindings"]
            })
        );
    }
}

#[test]
fn bindings_read_errors_without_cache_fail_the_run_visibly() {
    for outcome in [
        github_bindings::unavailable(),
        HostOutcome::rejected(text(json!({"code":"store_failure"}))),
    ] {
        let t = Test::new();
        t.host.bindings.set(outcome);
        let run = t
            .run_notice(job("cortexkit/basal", 101), "cortexkit/basal", "main", true)
            .unwrap();
        let done = t.f.module.rt.run(&run).unwrap();
        assert_eq!(done.state, RunState::Failed, "{done:#?}");
        assert!(done.error_detail.unwrap().contains(
            "repository owners unknown: Plexus bindings could not be read (store_failure)"
        ));
        assert!(t.writes().is_empty());
    }
}

#[test]
fn a_repository_has_an_owner_only_while_its_binding_exists() {
    let t = Test::new();
    let mut snapshot = github_bindings::snapshot();
    snapshot["bindings"].as_array_mut().unwrap().push(json!({
        "repository":"cortexkit/motor-private", "agent_id":PLEX, "app_handle_id":"private-app"
    }));
    snapshot["bindings"]
        .as_array_mut()
        .unwrap()
        .sort_by_key(|b| b["repository"].as_str().unwrap().to_owned());
    t.host.bindings.set(github_bindings::reply(snapshot));
    t.host.mock.set_clock(common::T0 as f64);
    t.ci(job("cortexkit/motor-private", 101));
    assert_eq!(t.writes().len(), 1);
    assert_eq!(t.writes()[0]["agent"], PLEX);

    // Without the binding, the next refresh leaves the repository unowned.
    t.host
        .bindings
        .set(github_bindings::reply(github_bindings::snapshot()));
    t.host.mock.set_clock((common::T0 + 600_000) as f64);
    t.ci(job("cortexkit/motor-private", 102));
    assert_eq!(t.writes().len(), 1);
}

#[test]
fn unmapped_repos_write_nothing() {
    let t = Test::new();
    for repo in [
        "cortexkit/opencode-interceptor",
        "cortexkit/orw",
        "cortexkit/tree-sitter-scss",
        "cortexkit/new-repo",
    ] {
        t.ci(job(repo, 101));
        t.ci(run(repo, "startup_failure"));
    }
    assert!(t.writes().is_empty());
    assert_eq!(t.memory()["unmapped"], 8);
    assert!(t.memory()["runs"].as_object().unwrap().is_empty());
}

#[test]
fn ignored_workflow_run_is_dropped() {
    let t = Test::new();
    let mut body = run("cortexkit/aft", "failure");
    body["name"] = json!("Design gate");
    t.ci(body);
    assert!(t.writes().is_empty());
    assert!(t.memory()["runs"].as_object().unwrap().is_empty());
}

#[test]
fn review_findings_workflows_and_jobs_are_ignored_fleet_wide() {
    for repo in [
        "cortexkit/basal",
        "cortexkit/magic-context",
        "cortexkit/plexus",
    ] {
        for name in ["Review findings", "rEvIeW FiNdInGs", "review-findings"] {
            let t = Test::new();
            let mut failed = job(repo, 101);
            failed["workflow_name"] = json!(name);
            failed["head_branch"] = json!("train/review");
            t.ci(failed);
            let mut finished = run(repo, "failure");
            finished["name"] = json!(name);
            finished["head_branch"] = json!("train/review");
            t.ci(finished);
            assert!(t.writes().is_empty(), "{repo}: {name}");
            assert!(t.reads().is_empty());
            assert!(t.job_log_reads().is_empty());
        }

        // A shared job can appear inside a differently named workflow.
        let t = Test::new();
        let mut failed = job(repo, 101);
        failed["workflow_name"] = json!("CI");
        failed["name"] = json!("review-findings");
        t.ci(failed);
        t.ci(run(repo, "failure"));
        assert!(t.writes().is_empty(), "{repo}: review-findings job");
        assert!(t.reads().is_empty());
        assert!(t.job_log_reads().is_empty());

        // Similar names still describe ordinary, actionable checks.
        let mut other = job(repo, 102);
        other["workflow_name"] = json!("Review findings integration");
        other["name"] = json!("review-findings-tests");
        other["head_branch"] = json!("train/review");
        t.ci(other);
        assert_eq!(t.writes()[0]["action"], "wake");
    }
}

#[test]
fn workflow_titles_and_bodies_name_the_actual_workflow() {
    let t = Test::new();
    let mut failed = job("cortexkit/basal", 101);
    failed["workflow_name"] = json!("Smoke");
    t.ci(failed);
    for conclusion in ["failure", "success"] {
        let mut finished = run("cortexkit/basal", conclusion);
        finished["name"] = json!("Smoke");
        t.ci(finished);
    }
    let writes = t.writes();
    assert!(
        writes[0]["item"]["body"]
            .as_str()
            .unwrap()
            .contains("Workflow Smoke")
    );
    for (index, write) in writes.iter().enumerate() {
        assert_eq!(write["item"]["data"]["observed"]["workflow"], "Smoke");
        assert_eq!(write["replace_key"], "ci:cortexkit/basal:42:1");
        if index > 0 {
            assert!(
                !write["item"]["body"]
                    .as_str()
                    .unwrap()
                    .contains("Workflow Smoke")
            );
        }
    }
    assert_eq!(
        writes[0]["item"]["title"],
        "cortexkit/basal: Smoke failed on main"
    );
    assert_eq!(
        writes[1]["item"]["title"],
        "cortexkit/basal: Smoke failed on main"
    );
    assert_eq!(
        writes[2]["item"]["title"],
        "cortexkit/basal: Smoke green again on main"
    );
    assert_eq!(writes[0]["action"], "wake");
    assert!(writes[1..].iter().all(|write| write["action"] == "silent"));
}

#[test]
fn silent_runs_share_one_branch_digest_with_a_count_and_newest_attempts() {
    let t = Test::new();
    let repo = "cortexkit/magic-context";
    let branch = "feat/embedding-dimensions-405";
    for id in 42..=47 {
        let mut failed = job(repo, id + 1000);
        failed["run_id"] = json!(id);
        failed["workflow_name"] = json!(format!("Smoke {id}"));
        failed["head_branch"] = json!(branch);
        failed["completed_at"] = json!("2027-01-01T12:00:00Z");
        t.ci(failed.clone());
        // Duplicate job deliveries and a completion do not inflate the count.
        t.ci(failed.clone());
        let mut finished = run(repo, "failure");
        finished["run_id"] = json!(id);
        finished["name"] = failed["workflow_name"].clone();
        finished["head_branch"] = json!(branch);
        finished["completed_at"] = failed["completed_at"].clone();
        t.ci(finished);
    }
    let writes = t.writes();
    assert_eq!(writes.len(), 12);
    let mut pending = BTreeMap::new();
    for write in &writes {
        assert_eq!(write["action"], "silent");
        assert_eq!(write["replace_key"], format!("ci-branch:{repo}:{branch}"));
        pending.insert(write["replace_key"].as_str().unwrap(), &write["item"]);
    }
    assert_eq!(pending.len(), 1);
    let newest = &writes.last().unwrap()["item"];
    assert_eq!(newest["data"]["observed"]["run_count"], 6);
    assert_eq!(
        newest["title"],
        format!("{repo}: Smoke 47 failed on {branch}")
    );
    let body = newest["body"].as_str().unwrap();
    assert!(
        body.starts_with(&format!("6 recent run attempts on {branch}")),
        "{body}"
    );
    assert!(body.find("Run 47,").unwrap() < body.find("Run 46,").unwrap());
    assert!(body.contains("Run 44,"));
    assert!(!body.contains("Run 43,"));
    assert!(!body.contains("Run 42,"));
    assert!(t.reads().is_empty());
    assert!(t.job_log_reads().is_empty());

    // An older completion delivered last must not displace the newest summary.
    let mut older = run(repo, "failure");
    older["run_id"] = json!(41);
    older["head_branch"] = json!(branch);
    older["completed_at"] = json!("2027-01-01T11:00:00Z");
    t.ci(older);
    let writes = t.writes();
    let last = writes.last().unwrap();
    assert_eq!(last["item"]["data"]["observed"]["run_count"], 7);
    assert_eq!(last["item"]["title"], newest["title"]);

    for (repo, branch) in [(repo, "feat/other"), ("cortexkit/plexus", branch)] {
        let mut other = run(repo, "failure");
        other["head_branch"] = json!(branch);
        t.ci(other);
        let writes = t.writes();
        let last = writes.last().unwrap();
        assert_eq!(last["replace_key"], format!("ci-branch:{repo}:{branch}"));
        assert_eq!(last["item"]["data"]["observed"]["run_count"], 1);
    }
}

#[test]
fn wake_branches_keep_separate_run_keys_and_silent_updates() {
    for branch in ["main", "release/v19", "feat/owner"] {
        let t = Test::new();
        for id in [42, 43] {
            let mut failed = job("cortexkit/basal", id + 1000);
            failed["run_id"] = json!(id);
            failed["head_branch"] = json!(branch);
            t.ci(failed);
            let mut finished = run("cortexkit/basal", "failure");
            finished["run_id"] = json!(id);
            finished["head_branch"] = json!(branch);
            t.ci(finished);
        }
        let writes = t.writes();
        assert_eq!(writes.len(), 4);
        for (index, write) in writes.iter().enumerate() {
            assert_eq!(
                write["action"],
                if index % 2 == 0 { "wake" } else { "silent" }
            );
            assert_eq!(
                write["replace_key"],
                format!("ci:cortexkit/basal:{}:1", 42 + index / 2)
            );
        }
    }
}

#[test]
fn magic_context_design_gate_is_ignored_off_master_and_train_branches() {
    // A contributor PR blocked by the design gate is expected; the same gate
    // failing on master or a train branch is real breakage and still wakes.
    for (branch, wakes) in [
        ("fix/status-threshold-model-fallback", false),
        ("master", true),
        ("train/2026-10", true),
    ] {
        let t = Test::new();
        let mut failed = job("cortexkit/magic-context", 101);
        failed["workflow_name"] = json!("design-gate");
        failed["name"] = json!("design-gate / design-gate");
        failed["head_branch"] = json!(branch);
        t.ci(failed);
        let mut finished = run("cortexkit/magic-context", "failure");
        finished["name"] = json!("design-gate");
        finished["head_branch"] = json!(branch);
        t.ci(finished);
        let wakes_seen = t.writes().iter().filter(|w| w["action"] == "wake").count();
        assert_eq!(wakes_seen > 0, wakes, "{branch}");
        if !wakes {
            assert!(t.writes().is_empty(), "{branch}");
        }
    }
}

#[test]
fn magic_context_design_gate_job_in_another_workflow_is_ignored_off_master() {
    // The reusable gate also reports as a job inside other workflows.
    let t = Test::new();
    // bench/* is a magic-context wake branch where the design gate is still
    // ignored, so the other job on it wakes while the gate job sends nothing.
    let mut failed = job("cortexkit/magic-context", 101);
    failed["workflow_name"] = json!("CI");
    failed["name"] = json!("design-gate");
    failed["head_branch"] = json!("bench/fix");
    t.ci(failed);
    assert!(t.writes().is_empty());
    let mut other = job("cortexkit/magic-context", 102);
    other["workflow_name"] = json!("CI");
    other["head_branch"] = json!("bench/fix");
    t.ci(other);
    assert_eq!(t.writes()[0]["action"], "wake");
}

#[test]
fn ignored_workflow_job_with_workflow_name_is_dropped() {
    let t = Test::new();
    let mut body = job("cortexkit/aft", 101);
    body["workflow_name"] = json!("Design gate");
    t.ci(body);
    assert!(t.writes().is_empty());
    assert!(t.memory()["runs"].as_object().unwrap().is_empty());
}

#[test]
fn job_without_workflow_name_from_ignored_repo_still_wakes() {
    let t = Test::new();
    let body = job("cortexkit/aft", 101);
    assert!(body.get("workflow_name").is_none());
    t.ci(body);
    assert_eq!(t.writes().len(), 1);
    assert_eq!(t.writes()[0]["action"], "wake");
    assert_eq!(t.writes()[0]["agent"], "agent_0000000000000001");
}

#[test]
fn quiet_repo_updates_silently_while_other_repos_still_wake() {
    let t = Test::new();
    t.ci(job("cortexkit/cerebellum", 101));
    let writes = t.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["action"], "silent");
    assert_eq!(writes[0]["agent"], "agent_0000000000000012");
    assert_eq!(
        writes[0]["replace_key"],
        "ci-branch:cortexkit/cerebellum:main"
    );
    assert!(
        writes[0]["item"]["body"]
            .as_str()
            .unwrap()
            .contains("Failed jobs: linux shard 101")
    );
    assert_eq!(
        t.memory()["runs"]["ci:cortexkit/cerebellum:42:1"]["jobs"]
            .as_object()
            .unwrap()
            .len(),
        1
    );

    t.ci(job("cortexkit/basal", 102));
    let writes = t.writes();
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[1]["action"], "wake");
    assert_eq!(writes[1]["agent"], BASAL);
}

#[test]
fn stale_job_completion_sends_nothing_and_creates_no_run_entry() {
    let t = Test::new();
    let mut body = job("cortexkit/basal", 101);
    body["completed_at"] = json!(completed_at(&t, 7 * common::HOUR));
    t.ci(body);

    assert!(t.writes().is_empty());
    assert!(t.memory()["runs"].as_object().unwrap().is_empty());
}

#[test]
fn recent_job_completion_wakes() {
    let t = Test::new();
    let mut body = job("cortexkit/basal", 101);
    body["completed_at"] = json!(completed_at(&t, 30 * 60 * 1000));
    t.ci(body);

    let writes = t.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["action"], "wake");
}

#[test]
fn job_without_completion_timestamp_still_wakes() {
    let t = Test::new();
    let mut body = job("cortexkit/basal", 101);
    body.as_object_mut().unwrap().remove("completed_at");
    t.ci(body);

    let writes = t.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["action"], "wake");
}

#[test]
fn stale_run_completion_sends_nothing() {
    let t = Test::new();
    let mut body = run("cortexkit/basal", "failure");
    body["completed_at"] = json!(completed_at(&t, 7 * common::HOUR));
    t.ci(body);

    assert!(t.writes().is_empty());
}

fn set_host_clock(t: &Test, at: &str) {
    let ms = at.parse::<jiff::Timestamp>().unwrap().as_millisecond();
    t.host.mock.set_clock(ms as f64);
}

/// Built from a real outage: Plexus stored an item at 02:28:14Z, but the event
/// bus only published it at 08:49:42Z. Plexus saw the completion within the
/// six-hour window, so the publish delay must not make it stale.
#[test]
fn job_observed_promptly_wakes_after_a_long_publish_delay() {
    let t = Test::new();
    set_host_clock(&t, "2026-10-25T08:49:42Z");
    let mut body = job("cortexkit/basal", 101);
    body["completed_at"] = json!("2026-10-25T02:28:14Z");
    body["observed_at"] = json!("2026-10-25T02:28:14.000Z");
    t.ci(body);

    let writes = t.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["action"], "wake");
}

/// A rescan: Plexus first stored the completion more than six hours after it
/// happened. It stays stale even though the run is only moments later.
#[test]
fn job_observed_long_after_completion_is_stale_even_when_published_promptly() {
    let t = Test::new();
    set_host_clock(&t, "2026-10-25T12:00:05Z");
    let mut body = job("cortexkit/basal", 101);
    body["completed_at"] = json!("2026-10-25T05:59:59Z");
    body["observed_at"] = json!("2026-10-25T12:00:00.000Z");
    t.ci(body);

    assert!(t.writes().is_empty());
    assert!(t.memory()["runs"].as_object().unwrap().is_empty());
}

/// Exactly six hours between completion and first observation is not stale;
/// one millisecond more is. The run clock is well past both.
#[test]
fn observed_six_hour_boundary_wakes_and_one_millisecond_more_is_stale() {
    let t = Test::new();
    set_host_clock(&t, "2026-10-25T13:00:00Z");
    let mut late = job("cortexkit/basal", 101);
    late["completed_at"] = json!("2026-10-25T06:00:00Z");
    late["observed_at"] = json!("2026-10-25T12:00:00.001Z");
    t.ci(late);
    assert!(t.writes().is_empty());

    let mut boundary = job("cortexkit/basal", 102);
    boundary["completed_at"] = json!("2026-10-25T06:00:00Z");
    boundary["observed_at"] = json!("2026-10-25T12:00:00.000Z");
    t.ci(boundary);
    let writes = t.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["action"], "wake");
}

/// Bodies Plexus stored before it added observed_at, or with an unreadable
/// one, keep measuring age against the run's clock.
#[test]
fn missing_or_unparseable_observed_at_measures_completion_age_at_run_time() {
    for observed in [None, Some(json!("not a time")), Some(json!(null))] {
        let t = Test::new();
        set_host_clock(&t, "2026-10-25T12:00:00Z");
        let mut stale = job("cortexkit/basal", 101);
        stale["completed_at"] = json!("2026-10-25T05:59:59Z");
        if let Some(observed) = &observed {
            stale["observed_at"] = observed.clone();
        }
        t.ci(stale);
        assert!(t.writes().is_empty(), "stale with observed_at {observed:?}");

        set_host_clock(&t, "2026-10-25T12:00:00Z");
        let mut fresh = job("cortexkit/basal", 102);
        fresh["completed_at"] = json!("2026-10-25T11:00:00Z");
        if let Some(observed) = &observed {
            fresh["observed_at"] = observed.clone();
        }
        t.ci(fresh);
        let writes = t.writes();
        assert_eq!(writes.len(), 1, "fresh with observed_at {observed:?}");
        assert_eq!(writes[0]["action"], "wake");
    }
}

/// The attempt-start fields Plexus sends for each body kind, always present and
/// null when GitHub gives no value.
fn start_fields(kind: &str) -> [&'static str; 2] {
    if kind == "run" {
        ["created_at", "run_started_at"]
    } else {
        ["run_created_at", "started_at"]
    }
}

/// A run or job body finished at 2026-12-02T01:46Z and first stored by Plexus
/// moments later, with both start fields null.
fn finished_today(kind: &str) -> Value {
    let mut body = if kind == "run" {
        run("cortexkit/basal", "startup_failure")
    } else {
        job("cortexkit/basal", 101)
    };
    body["completed_at"] = json!("2026-12-02T01:46:00Z");
    body["observed_at"] = json!("2026-12-02T01:46:30.000Z");
    for field in start_fields(kind) {
        body[field] = Value::Null;
    }
    body
}

/// Built from a real case: runs created in early November sat queued or
/// awaiting approval until GitHub ended them as failures a month later, when
/// their pull request closed. completed_at and observed_at are both fresh, so
/// only the attempt's start shows the run was abandoned. Either start field
/// alone is enough; an attempt that took two hours still reports.
#[test]
fn attempt_ended_a_month_after_it_began_is_dropped_and_two_hours_reports() {
    for kind in ["run", "job"] {
        for field in start_fields(kind) {
            let old = Test::new();
            set_host_clock(&old, "2026-12-02T02:00:00Z");
            let mut body = finished_today(kind);
            body[field] = json!("2026-11-02T01:45:00Z");
            old.ci(body);
            assert!(
                old.writes().is_empty(),
                "{kind} {field}: {:?}",
                old.writes()
            );
            assert!(old.memory()["runs"].as_object().unwrap().is_empty());

            let recent = Test::new();
            set_host_clock(&recent, "2026-12-02T02:00:00Z");
            let mut body = finished_today(kind);
            body[field] = json!("2026-12-01T23:46:00Z");
            recent.ci(body);
            let writes = recent.writes();
            assert_eq!(writes.len(), 1, "{kind} {field}");
            assert_eq!(writes[0]["action"], "wake", "{kind} {field}");
        }
    }
}

/// A run's created_at (and a job's run_created_at) is the run's first creation
/// and stays put on a re-run, so a re-run attempt that started recently still
/// reports although the run was created four days earlier.
#[test]
fn rerun_attempt_started_recently_reports_although_its_run_is_days_old() {
    for kind in ["run", "job"] {
        let t = Test::new();
        set_host_clock(&t, "2026-12-02T02:00:00Z");
        let [created, started] = start_fields(kind);
        let mut body = finished_today(kind);
        body["run_attempt"] = json!(2);
        body[created] = json!("2026-11-28T01:00:00Z");
        body[started] = json!("2026-12-02T01:00:00Z");
        t.ci(body);
        let writes = t.writes();
        assert_eq!(writes.len(), 1, "{kind}");
        assert_eq!(writes[0]["action"], "wake", "{kind}");
        assert!(
            !writes[0]["item"]["body"]
                .as_str()
                .unwrap()
                .contains("started"),
            "{kind}: {}",
            writes[0]["item"]["body"]
        );
    }
}

/// Unknown start times leave today's rules in charge: null (as Plexus sends
/// when GitHub gives no value), unparseable, and absent (bodies stored before
/// Plexus sent these fields) all report a fresh completion.
#[test]
fn unknown_attempt_start_keeps_the_existing_rules() {
    for kind in ["run", "job"] {
        for case in ["null", "unparseable", "absent"] {
            let t = Test::new();
            set_host_clock(&t, "2026-12-02T02:00:00Z");
            let mut body = finished_today(kind);
            for field in start_fields(kind) {
                match case {
                    "null" => {}
                    "unparseable" => body[field] = json!("not a time"),
                    _ => {
                        body.as_object_mut().unwrap().remove(field);
                    }
                }
            }
            t.ci(body);
            let writes = t.writes();
            assert_eq!(writes.len(), 1, "{kind} {case}");
            assert_eq!(writes[0]["action"], "wake", "{kind} {case}");
        }
    }
}

/// A finished run's line names its finish time in UTC, converted from any
/// offset Plexus reports; a job event's line describes a run still in
/// progress, so it carries no time.
#[test]
fn finished_run_line_shows_the_utc_finish_time() {
    let t = Test::new();
    set_host_clock(&t, "2026-11-02T02:00:00Z");
    let mut failed = job("cortexkit/basal", 101);
    failed["completed_at"] = json!("2026-11-02T01:40:00Z");
    t.ci(failed);
    let mut finished = run("cortexkit/basal", "failure");
    finished["completed_at"] = json!("2026-11-02T03:52:30.500+02:00");
    t.ci(finished);

    let writes = t.writes();
    assert_eq!(writes.len(), 2);
    assert!(
        writes[0]["item"]["body"]
            .as_str()
            .unwrap()
            .contains("\nRun 42, attempt 1, jobs arriving\n"),
        "{}",
        writes[0]["item"]["body"]
    );
    assert!(
        writes[1]["item"]["body"]
            .as_str()
            .unwrap()
            .starts_with("Run 42, attempt 1, finished red (failure) at 2026-11-02 01:52Z\n"),
        "{}",
        writes[1]["item"]["body"]
    );

    // A run that waited over a day (but under three) also shows its start.
    let t = Test::new();
    set_host_clock(&t, "2026-12-02T02:00:00Z");
    let mut waited = finished_today("run");
    waited["conclusion"] = json!("failure");
    waited["created_at"] = json!("2026-11-30T01:45:00Z");
    t.ci(waited);
    let writes = t.writes();
    assert_eq!(writes.len(), 1);
    assert!(
        writes[0]["item"]["body"].as_str().unwrap().contains(
            "\nRun 42, attempt 1, finished red (failure) at 2026-12-02 01:46Z, started 2026-11-30 01:45Z\n"
        ),
        "{}",
        writes[0]["item"]["body"]
    );
}

/// An unknown or unparseable finish time never makes an event stale, however
/// late the run clock is or long ago the run was created, and the line then
/// shows no time.
#[test]
fn missing_or_unparseable_completion_time_reports_without_a_time() {
    for completed in [None, Some(json!("not a time")), Some(json!(null))] {
        let t = Test::new();
        set_host_clock(&t, "2026-12-02T02:00:00Z");
        let mut body = run("cortexkit/basal", "startup_failure");
        match &completed {
            Some(value) => body["completed_at"] = value.clone(),
            None => {
                body.as_object_mut().unwrap().remove("completed_at");
            }
        }
        body["observed_at"] = json!("2026-11-02T01:53:10.000Z");
        body["created_at"] = json!("2026-11-02T01:45:00Z");
        t.ci(body);

        let writes = t.writes();
        assert_eq!(writes.len(), 1, "completed_at {completed:?}");
        assert_eq!(writes[0]["action"], "wake");
        assert!(
            writes[0]["item"]["body"]
                .as_str()
                .unwrap()
                .contains("\nRun 42, attempt 1, finished red (startup_failure)\nCommit"),
            "completed_at {completed:?}: {}",
            writes[0]["item"]["body"]
        );
    }
}

#[test]
fn cancelled_run_without_failed_jobs_sends_nothing() {
    let t = Test::new();
    t.ci(run("cortexkit/basal", "cancelled"));
    assert!(t.writes().is_empty());
    assert!(t.memory()["runs"].as_object().unwrap().is_empty());
}

#[test]
fn cancelled_run_after_a_failure_updates_silently() {
    let t = Test::new();
    t.ci(job("cortexkit/basal", 101));
    t.ci(run("cortexkit/basal", "cancelled"));
    let writes = t.writes();
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(writes[1]["action"], "silent");
    assert_eq!(writes[1]["replace_key"], "ci:cortexkit/basal:42:1");
}

#[test]
fn nine_failed_jobs_send_only_the_new_job_after_the_first_wake() {
    let t = Test::new();
    for id in 101..=109 {
        let log = ["writes", "reads", "recovers", "retries", "times_out"]
            .map(|case| format!("test shard_{id}::bounded_job_log::{case} ... FAILED\n"))
            .concat();
        t.job_log(job_log_reply("cortexkit/basal", id, &log));
        t.ci(job("cortexkit/basal", id));
    }
    t.ci(run("cortexkit/basal", "failure"));

    let writes = t.writes();
    assert_eq!(writes.len(), 10);
    let sizes = writes[..9]
        .iter()
        .map(|write| serde_json::to_vec(&write["item"]).unwrap().len())
        .collect::<Vec<_>>();
    eprintln!(
        "Nine job digest item bytes: {sizes:?}, total {}",
        sizes.iter().sum::<usize>()
    );
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(writes[0]["replace_key"], "ci:cortexkit/basal:42:1");
    for (id, write) in (102..=109).zip(&writes[1..9]) {
        let item = &write["item"];
        let body = item["body"].as_str().unwrap();
        assert_eq!(write["action"], "silent");
        assert_eq!(
            write["replace_key"],
            format!("ci:cortexkit/basal:42:1:{id}")
        );
        assert_eq!(item["title"], writes[0]["item"]["title"]);
        assert_eq!(body.lines().count(), 2, "{body}");
        assert!(body.contains(&format!("linux shard {id}")), "{body}");
        assert!(
            body.contains(&format!("shard_{id}::bounded_job_log::writes")),
            "{body}"
        );
        assert!(
            body.lines()
                .any(|line| line
                    == format!("Run 42, attempt 1: {} jobs have failed so far", id - 100)),
            "{body}"
        );
        assert_eq!(
            item["data"]["observed"]["failed_jobs"],
            format!("linux shard {id}")
        );
        assert_eq!(
            item["links"],
            json!([{
                "kind":"url", "url":format!("https://github.com/cortexkit/basal/actions/runs/42/job/{id}")
            }])
        );
        for earlier in 101..id {
            assert!(
                !item.to_string().contains(&format!("shard {earlier}")),
                "{item}"
            );
            assert!(
                !item.to_string().contains(&format!("shard_{earlier}::")),
                "{item}"
            );
        }
    }
    assert_eq!(writes[9]["action"], "wake");
    let end = writes[9]["item"]["body"].as_str().unwrap();
    assert!(!end.contains("linux shard 101"), "{end}");
    for id in 102..=109 {
        assert!(end.contains(&format!("linux shard {id}")), "{end}");
    }
    assert!(!end.contains("::bounded_job_log::"), "{end}");
    assert_eq!(
        end.matches("Their failing tests are in the earlier notices.")
            .count(),
        1
    );
    let run = &t.memory()["runs"]["ci:cortexkit/basal:42:1"];
    assert_eq!(run["firstWakeJobIds"], json!(["101"]));
    assert_eq!(run["jobs"].as_object().unwrap().len(), 9);
}

#[test]
fn a_refused_small_job_digest_does_not_hide_its_tests_at_completion() {
    let t = Test::new();
    let repo = "cortexkit/basal";
    t.ci(job(repo, 101));
    t.job_log(job_log_reply(repo, 102, "test sent::fails ... FAILED\n"));
    t.ci(job(repo, 102));
    t.host.refuse.store(true, Ordering::Relaxed);
    t.job_log(job_log_reply(repo, 103, "test refused::fails ... FAILED\n"));
    let id = t.ci(job(repo, 103));
    let done = t.f.module.rt.run(&id).unwrap();
    let result: Value = serde_json::from_str(done.result.as_ref().unwrap()).unwrap();
    assert_eq!(result["refusals"][0]["code"], "sink_target_not_in_audience");
    assert_eq!(
        t.memory()["runs"]["ci:cortexkit/basal:42:1"]["jobDigestTestIds"],
        json!(["102"])
    );
    t.ci(run(repo, "failure"));
    let writes = t.writes();
    assert_eq!(writes.len(), 4);
    assert_eq!(writes[2]["action"], "silent");
    assert_eq!(writes[3]["action"], "wake");
    let end = writes[3]["item"]["body"].as_str().unwrap();
    assert!(
        end.contains("linux shard 103\nFailing tests: refused::fails"),
        "{end}"
    );
    assert!(!end.contains("sent::fails"), "{end}");
    assert!(
        end.contains("Their failing tests are in the earlier notices."),
        "{end}"
    );
}

#[test]
fn completion_reads_old_saved_state_without_assuming_test_summaries_were_sent() {
    let t = Test::new();
    let key = "ci:cortexkit/basal:42:1";
    let completed = "2027-01-01T12:00:00Z"
        .parse::<jiff::Timestamp>()
        .unwrap()
        .as_millisecond();
    let old = json!({
        "newest": completed, "unmapped": 0, "mainFailures": {},
        "runs": { (key): {
            "jobs": {"101": "linux shard 101", "102": "linux shard 102"},
            "links": ["https://github.com/cortexkit/basal/actions/runs/42/job/101"],
            "completed": completed, "branch": "main", "sha": "0123456789ab", "conclusion": "failure",
            "supersessionChecked": true, "superseded": false, "firstWakeJobIds": ["101"],
            "failingTests": {"102": {"names": ["old::fails"], "more": 0, "partial": false}}
        }}
    }).to_string();
    t.f.module.rt.store().write(|tx| {
        tx.execute(
            "INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('ci-failure-router','ci-router',?1,?2,1)",
            (&old, old.len() as i64),
        )?;
        Ok(())
    }).unwrap();

    t.ci(run("cortexkit/basal", "failure"));
    let writes = t.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(writes[0]["replace_key"], key);
    let body = writes[0]["item"]["body"].as_str().unwrap();
    assert!(
        body.contains("Failed since first notice: linux shard 102"),
        "{body}"
    );
    assert!(body.contains("Failing tests: old::fails"), "{body}");
    assert!(!body.contains("earlier notices"), "{body}");
    assert_eq!(t.memory()["runs"][key]["firstWakeJobIds"], json!(["101"]));
}

#[test]
fn a_small_job_digest_omits_a_key_over_200_utf8_bytes() {
    let t = Test::new();
    let attempt = "é".repeat(88);
    for id in 101..=102 {
        let mut event = job("cortexkit/basal", id);
        event["run_attempt"] = json!(attempt);
        t.ci(event);
    }
    let writes = t.writes();
    assert_eq!(writes.len(), 2);
    assert_eq!(
        writes[0]["replace_key"],
        format!("ci:cortexkit/basal:42:{attempt}")
    );
    assert_eq!(writes[1]["action"], "silent");
    assert!(writes[1].get("replace_key").is_none());
    assert_eq!(
        writes[1]["item"]["data"]["observed"]["failed_jobs"],
        "linux shard 102"
    );
}

fn on_early_train(mut event: Value) -> Value {
    event["head_branch"] = json!("train/early-2027-01-01");
    event
}

#[test]
fn early_train_reads_job_logs_now_and_wakes_once_at_completion() {
    let t = Test::new();
    let repo = "cortexkit/aft";
    for id in 101..=102 {
        t.job_log(job_log_reply(
            repo,
            id,
            &format!("test shard_{id}::fails ... FAILED\n"),
        ));
        t.ci(on_early_train(job(repo, id)));
        assert!(t.writes().is_empty());
        assert_eq!(t.job_log_reads().len(), (id - 100) as usize);
    }
    assert_eq!(t.reads().len(), 1);
    t.ci(on_early_train(run(repo, "failure")));
    let writes = t.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(writes[0]["replace_key"], "ci:cortexkit/aft:42:1");
    let body = writes[0]["item"]["body"].as_str().unwrap();
    for id in 101..=102 {
        assert!(
            body.contains(&format!(
                "linux shard {id}\nFailing tests: shard_{id}::fails"
            )),
            "{body}"
        );
    }
    assert_eq!(t.job_log_reads().len(), 2);
    assert_eq!(t.reads().len(), 1);
    t.ci(on_early_train(job(repo, 103)));
    assert_eq!(t.writes().len(), 1);
    assert_eq!(
        t.memory()["runs"]["ci:cortexkit/aft:42:1"]["jobs"]["103"],
        "linux shard 103"
    );
}

#[test]
fn early_train_checks_supersession_before_reading_any_logs() {
    let t = Test::new();
    let repo = "cortexkit/aft";
    t.supersession(supersession_reply(repo, 42, true));
    t.ci(on_early_train(job(repo, 101)));
    t.ci(on_early_train(run(repo, "failure")));
    assert_eq!(t.reads().len(), 1);
    assert!(t.job_log_reads().is_empty());
    assert!(t.writes().is_empty());
}

#[test]
fn early_train_without_known_started_jobs_wakes_for_the_first_late_failure() {
    let t = Test::new();
    let repo = "cortexkit/aft";
    let mut unstarted = job(repo, 101);
    unstarted["runner_name"] = Value::Null;
    t.ci(on_early_train(unstarted));
    assert!(t.writes().is_empty());
    t.ci(on_early_train(run(repo, "failure")));
    assert_eq!(t.writes()[0]["action"], "silent");
    t.ci(on_early_train(job(repo, 102)));
    t.ci(on_early_train(job(repo, 103)));
    let writes = t.writes();
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[1]["action"], "wake");
    let body = writes[1]["item"]["body"].as_str().unwrap();
    assert!(
        body.contains("Failed jobs: linux shard 101 (not started), linux shard 102"),
        "{body}"
    );
    assert!(body.contains("finished red (failure)"), "{body}");
}

fn assert_failing_tests(log: &str, expected: &str) {
    let t = Test::new();
    t.job_log(job_log_reply("cortexkit/basal", 101, log));
    t.ci(job("cortexkit/basal", 101));
    let writes = t.writes();
    let body = writes[0]["item"]["body"].as_str().unwrap();
    assert!(body.lines().any(|line| line == expected), "{body}");
    assert_eq!(writes[0]["action"], "wake");
}

#[test]
fn rust_libtest_log_names_failed_tests() {
    assert_failing_tests(
        "2027-01-01T12:00:01.0000000Z running 4 tests\n\
         2027-01-01T12:00:01.0000000Z test parser::accepts ... ok\n\
         2027-01-01T12:00:01.0000000Z test parser::rejects ... FAILED\n\
         2027-01-01T12:00:01.0000000Z test router::wakes ... FAILED\n\
         2027-01-01T12:00:01.0000000Z failures:\n\
         2027-01-01T12:00:01.0000000Z \n\
         2027-01-01T12:00:01.0000000Z ---- parser::rejects stdout ----\n\
         2027-01-01T12:00:01.0000000Z thread 'parser::rejects' panicked at src/lib.rs:3\n\
         2027-01-01T12:00:01.0000000Z failures:\n\
         2027-01-01T12:00:01.0000000Z     parser::rejects\n\
         2027-01-01T12:00:01.0000000Z     router::wakes\n\
         2027-01-01T12:00:01.0000000Z     summary_only::fails\n\
         2027-01-01T12:00:01.0000000Z \n\
         2027-01-01T12:00:01.0000000Z test result: FAILED. 1 passed; 3 failed\n",
        "Failing tests: parser::rejects, router::wakes, summary_only::fails",
    );
}

#[test]
fn nextest_log_names_failures_and_timeouts() {
    assert_failing_tests(
        "Starting 3 tests across 1 binary\n\
             PASS [   0.123s] basal::parser::accepts\n\
             FAIL [   1.234s] basal::parser::rejects\n\
          TIMEOUT [  60.000s] basal::router::waits\n\
         Summary [  60.000s] 3 tests run: 1 passed, 1 failed, 1 timed out\n",
        "Failing tests: basal::parser::rejects, basal::router::waits",
    );
}

/// Real nextest output carries a progress counter and the binary id before the
/// test path, and libtest's own line for the same test must not count twice.
#[test]
fn nextest_progress_counter_and_binary_id_are_dropped() {
    assert_failing_tests(
        "    FAIL [   0.412s] ( 623/2506) motor-module storage::journal_tests::hard_budget\n\
         test storage::journal_tests::hard_budget ... FAILED\n\
         TIMEOUT [  60.001s] (2506/2506) basal-module::ci_failure_router waits_for_ever\n\
         Summary [  61.000s] 2506 tests run: 2504 passed, 1 failed, 1 timed out\n\
            FAIL [   0.412s] ( 623/2506) motor-module storage::journal_tests::hard_budget\n",
        "Failing tests: storage::journal_tests::hard_budget, waits_for_ever",
    );
}

#[test]
fn bun_log_names_failed_tests() {
    assert_failing_tests(
        "bun test v1.2.0\n\
         router.test.ts:\n\
         (pass) router > ignores green [0.12ms]\n\
         (fail) router > wakes owner [1.23ms]\n\
         (fail) router > retains digest [0.50ms]\n\
          1 pass\n 2 fail\nRan 3 tests across 1 file.\n",
        "Failing tests: router > wakes owner, router > retains digest",
    );
}

#[test]
fn go_log_names_failed_tests_and_subtests() {
    assert_failing_tests(
        "=== RUN   TestRouter\n\
         === RUN   TestRouter/wakes_owner\n\
             router_test.go:12: got false, want true\n\
         --- FAIL: TestRouter (0.01s)\n\
             --- FAIL: TestRouter/wakes_owner (0.00s)\n\
         --- PASS: TestHealthy (0.00s)\n\
         FAIL\nFAIL example.com/router 0.015s\n",
        "Failing tests: TestRouter, TestRouter/wakes_owner",
    );
}

#[test]
fn pytest_log_names_failed_tests_without_assertion_details() {
    assert_failing_tests(
        "================ short test summary info ================\n\
         FAILED tests/test_router.py::test_wakes - AssertionError: assert False\n\
         FAILED tests/test_router.py::TestDigest::test_replaces[red] - ValueError: stale\n\
         ================ 2 failed, 1 passed in 0.42s ================\n",
        "Failing tests: tests/test_router.py::test_wakes, tests/test_router.py::TestDigest::test_replaces[red]",
    );
}

#[test]
fn vitest_and_jest_logs_name_failed_files_and_tests() {
    assert_failing_tests(
        " FAIL  tests/router.test.ts > router\n\
           × wakes owner 12ms\n\
           ✓ ignores green 1ms\n\
         FAIL tests/digest.test.js\n\
           ✕ replaces the previous digest (5 ms)\n\
         Tests: 2 failed, 1 passed, 3 total\n",
        "Failing tests: tests/router.test.ts > router, wakes owner, tests/digest.test.js, replaces the previous digest",
    );
}

#[test]
fn job_log_names_are_deduplicated_bounded_and_control_free() {
    let long_name = "é🦀".repeat(100);
    let mut log = format!("(fail) {long_name}\n(fail) control\u{0007}free\u{009b}\n");
    for name in ["third", "fourth", "fifth", "sixth", "seventh", "third"] {
        log.push_str(&format!("(fail) {name}\n"));
    }
    let t = Test::new();
    t.job_log(job_log_reply("cortexkit/basal", 101, &log));
    t.ci(job("cortexkit/basal", 101));
    let writes = t.writes();
    let line = writes[0]["item"]["body"]
        .as_str()
        .unwrap()
        .lines()
        .find(|line| line.starts_with("Failing tests: "))
        .unwrap();
    assert_eq!(
        line,
        format!(
            "Failing tests: {}..., controlfree, third, fourth, fifth (+2 more)",
            "é🦀".repeat(26)
        )
    );
    assert!(!line.chars().any(char::is_control));
    let memory = t.memory();
    let tests = &memory["runs"]["ci:cortexkit/basal:42:1"]["failingTests"]["101"];
    assert_eq!(tests["names"].as_array().unwrap().len(), 5);
    assert_eq!(tests["more"], 2);
    assert!(tests["names"][0].as_str().unwrap().len() <= 160);
}

#[test]
fn job_log_request_bytes_are_pinned_and_duplicate_deliveries_do_not_reread() {
    let t = Test::new();
    t.job_log(job_log_reply(
        "cortexkit/basal",
        101,
        "test first::fails ... FAILED\n",
    ));
    t.ci(job("CortexKit/Basal", 101));
    assert_eq!(
        t.job_log_reads(),
        vec![
            r#"{"action":"github.actions.job_log","repository":"cortexkit/basal","args":{"job_id":101,"max_bytes":65536}}"#
        ]
    );
    t.job_log(job_log_reply(
        "cortexkit/basal",
        102,
        "test second::fails ... FAILED\n",
    ));
    t.ci(job("cortexkit/basal", 102));
    let writes = t.writes();
    assert_eq!(writes[1]["action"], "silent");
    let body = writes[1]["item"]["body"].as_str().unwrap();
    assert!(!body.contains("first::fails"), "{body}");
    assert!(
        body.contains("linux shard 102; Failing tests: second::fails"),
        "{body}"
    );
    t.ci(job("cortexkit/basal", 102));
    assert_eq!(t.writes().len(), 2);
    t.ci(run("cortexkit/basal", "failure"));
    t.ci(run("cortexkit/basal", "failure"));
    let writes = t.writes();
    assert_eq!(writes[2]["action"], "wake");
    assert_eq!(writes[3]["action"], "silent");
    for write in &writes[2..] {
        let body = write["item"]["body"].as_str().unwrap();
        assert!(
            body.contains("Their failing tests are in the earlier notices."),
            "{body}"
        );
        assert!(!body.contains("second::fails"), "{body}");
        assert!(!body.contains("first::fails"), "{body}");
    }
    t.ci(run("cortexkit/basal", "success"));
    let writes = t.writes();
    let body = writes.last().unwrap()["item"]["body"].as_str().unwrap();
    assert!(
        body.contains("Previously failed since first notice: linux shard 102"),
        "{body}"
    );
    assert!(!body.contains("first::fails"), "{body}");
    assert!(!body.contains("second::fails"), "{body}");
    assert_eq!(t.job_log_reads().len(), 2);
}

#[test]
fn refused_rejected_or_unreadable_job_logs_never_block_the_digest_or_retry() {
    let mut outcomes = vec![
        HostOutcome::fulfilled(text(json!({"result":{"text":null}}))),
        HostOutcome::rejected(text(json!({"code":"read_dispatch_failed"}))),
        HostOutcome::rejected(text(json!({"error":{"code":"module_grant_absent"}}))),
    ];
    for code in [
        "job_not_finished",
        "job_log_unavailable",
        "job_log_redirect_refused",
        "job_log_read_limit",
        "job_log_download_failed",
        "repository_not_visible",
        "job_log_arguments_invalid",
        "github_actions_quota_exhausted",
    ] {
        outcomes.push(HostOutcome::fulfilled(text(json!({
            "error":{"code":code, "detail":{"retry_after_ms":60000}}
        }))));
    }
    for outcome in outcomes {
        let t = Test::new();
        t.job_log(outcome);
        let id = t.ci(job("cortexkit/basal", 101));
        let done = t.f.module.rt.run(&id).unwrap();
        let result: Value = serde_json::from_str(done.result.as_ref().unwrap()).unwrap();
        assert_eq!(result["refusals"].as_array().unwrap().len(), 1);
        t.ci(job("cortexkit/basal", 101));
        t.ci(run("cortexkit/basal", "failure"));
        assert_eq!(t.job_log_reads().len(), 1);
        assert_eq!(t.writes().len(), 2);
        assert_eq!(t.writes()[0]["action"], "wake");
        assert_eq!(
            t.writes()[0]["item"]["body"],
            "Workflow unknown\nFailed jobs: linux shard 101\nRun 42, attempt 1, jobs arriving\nCommit 0123456789ab"
        );
        assert!(
            !t.writes()[1]["item"]["body"]
                .as_str()
                .unwrap()
                .contains("Failing tests:")
        );
    }
}

#[test]
fn truncated_log_tail_reports_only_names_present_in_the_tail() {
    let t = Test::new();
    t.job_log(HostOutcome::fulfilled(text(json!({"result":{
        "repository":"cortexkit/basal", "job_id":101, "total_bytes":1000000,
        "truncated":true, "text":"panicked at src/lib.rs:12\nfailures:\n    tail::only\n\ntest result: FAILED\n"
    }}))));
    t.ci(job("cortexkit/basal", 101));
    let writes = t.writes();
    let body = writes[0]["item"]["body"].as_str().unwrap();
    assert!(
        body.lines()
            .any(|line| line == "Failing tests (partial log): tail::only"),
        "{body}"
    );
    assert!(!body.contains("more"));
    t.ci(run("cortexkit/basal", "failure"));
    let updated = t.writes();
    let end = updated.last().unwrap()["item"]["body"].as_str().unwrap();
    assert!(end.contains("1 job failed in total"), "{end}");
    assert!(!end.contains("tail::only"), "{end}");
    assert_eq!(t.job_log_reads().len(), 1);
}

#[test]
fn a_partial_log_without_a_test_name_still_warns_the_reader() {
    let t = Test::new();
    t.job_log(HostOutcome::fulfilled(text(json!({"result":{
        "truncated":true,"text":"test result: FAILED. 0 passed; 1 failed\n"
    }}))));
    t.ci(job("cortexkit/basal", 101));
    let body = &t.writes()[0]["item"]["body"];
    assert!(
        body.as_str()
            .unwrap()
            .contains("Partial log. Check the full job for failures.")
    );
}

#[test]
fn a_complete_log_lists_failures_from_both_test_programs() {
    assert_failing_tests(
        "2026-01-02T01:02:03.1234567Z test first::writes ... FAILED\ntest result: FAILED. 0 passed; 1 failed\n2026-01-02T01:02:04.1234567Z test second::reads ... FAILED\ntest result: FAILED. 0 passed; 1 failed\n",
        "Failing tests: first::writes, second::reads",
    );
}

#[test]
fn policy_silenced_ignored_stale_and_superseded_jobs_never_read_logs() {
    let quiet = job("cortexkit/cerebellum", 101);
    let mut contributor = job("cortexkit/basal", 101);
    contributor["head_branch"] = json!("feature/contributor");
    contributor["actor"] = json!("outside-contributor");
    let mut wake_branch = job("cortexkit/magic-context", 101);
    wake_branch["head_branch"] = json!("feature/seat");
    let mut ignored_workflow = job("cortexkit/aft", 101);
    ignored_workflow["workflow_name"] = json!("Design gate");
    let mut ignored_job = job("cortexkit/aft", 101);
    ignored_job["name"] = json!("design-gate");
    let mut unknown = job("cortexkit/unmapped", 101);
    unknown["workflow_name"] = json!("CI");
    for event in [
        quiet,
        contributor,
        wake_branch,
        ignored_workflow,
        ignored_job,
        unknown,
        never_started(101),
    ] {
        let t = Test::new();
        t.ci(event);
        assert!(t.job_log_reads().is_empty());
        assert!(t.writes().iter().all(|write| write["action"] == "silent"));
    }
    let stale = Test::new();
    let mut event = job("cortexkit/basal", 101);
    event["completed_at"] = json!(completed_at(&stale, 7 * common::HOUR));
    stale.ci(event);
    assert!(stale.job_log_reads().is_empty());
    assert!(stale.writes().is_empty());

    let superseded = Test::new();
    superseded.supersession(supersession_reply("cortexkit/basal", 42, true));
    superseded.ci(job("cortexkit/basal", 101));
    superseded.ci(job("cortexkit/basal", 102));
    superseded.ci(run("cortexkit/basal", "failure"));
    assert!(superseded.job_log_reads().is_empty());
    assert!(superseded.writes().is_empty());

    let queue = Test::new();
    let mut main = job("cortexkit/basal", 101);
    main["workflow_name"] = json!("CI");
    queue.ci(main);
    let before = queue.job_log_reads();
    let mut repeated = job("cortexkit/basal", 102);
    repeated["name"] = json!("linux shard 101");
    repeated["workflow_name"] = json!("CI");
    repeated["head_branch"] = json!("gh-readonly-queue/main/pr-9");
    repeated["run_id"] = json!(43);
    queue.ci(repeated);
    assert_eq!(queue.job_log_reads(), before);
    assert_eq!(queue.writes()[1]["action"], "silent");
}

#[test]
fn non_test_failures_add_no_names_line() {
    let t = Test::new();
    t.job_log(job_log_reply(
        "cortexkit/basal",
        101,
        "error: could not compile `basal`\nProcess completed with exit code 101.\n",
    ));
    t.ci(job("cortexkit/basal", 101));
    let writes = t.writes();
    assert_eq!(
        writes[0]["item"]["body"],
        "Workflow unknown\nFailed jobs: linux shard 101\nRun 42, attempt 1, jobs arriving\nCommit 0123456789ab"
    );
    assert_eq!(t.job_log_reads().len(), 1);
}

#[test]
fn many_failing_test_summaries_fit_the_digest_and_memory_limits() {
    let t = Test::new();
    let mut log = String::new();
    for id in 1..=7 {
        log.push_str(&format!("(fail) test_{id}_{}\n", "é🦀".repeat(100)));
    }
    let repo = "cortexkit/aft";
    let branch = "train/early-summary-limits";
    t.job_log(job_log_reply(repo, 101, &log));
    for id in 101..=108 {
        let mut event = job(repo, id);
        event["head_branch"] = json!(branch);
        t.ci(event);
    }
    let mut end = run(repo, "failure");
    end["head_branch"] = json!(branch);
    t.ci(end);
    let writes = t.writes();
    let body = writes.last().unwrap()["item"]["body"].as_str().unwrap();
    assert!(body.len() <= 4096);
    assert!(body.contains("Failing tests:"));
    assert!(body.lines().any(|line| line.ends_with(" (+2 more)")));
    assert!(body.ends_with("Some test summaries didn't fit. Check the full run."));
    assert!(serde_json::to_vec(&t.memory()).unwrap().len() <= 48000);
    assert_eq!(t.job_log_reads().len(), 8);
}

#[test]
fn digest_body_never_repeats_title_or_reports_unavailable_test_names() {
    let failed = Test::new();
    failed.ci(job("cortexkit/basal", 101));
    let failed_item = failed.writes()[0]["item"].clone();

    let green = Test::new();
    green.ci(job("cortexkit/basal", 101));
    green.ci(run("cortexkit/basal", "success"));
    let green_writes = green.writes();
    let green_item = green_writes.last().unwrap()["item"].clone();

    let red_without_jobs = Test::new();
    red_without_jobs.ci(run("cortexkit/basal", "failure"));
    let red_item = red_without_jobs.writes()[0]["item"].clone();

    for item in [&failed_item, &green_item, &red_item] {
        let title = item["title"].as_str().unwrap();
        let body = item["body"].as_str().unwrap();
        assert!(!body.contains(title), "{body}");
        assert!(!body.contains("test names unavailable"), "{body}");
    }

    assert_eq!(failed_item["title"], "cortexkit/basal: CI failed on main");
    assert_eq!(
        failed_item["body"],
        "Workflow unknown\nFailed jobs: linux shard 101\nRun 42, attempt 1, jobs arriving\nCommit 0123456789ab"
    );
    assert_eq!(
        green_item["title"],
        "cortexkit/basal: CI green again on main"
    );
    assert_eq!(
        green_item["body"],
        "Run 42, attempt 1, finished green (success) at 2027-01-01 12:45Z\n1 job failed in total"
    );
    assert_eq!(
        green_item["links"],
        json!([{
            "kind":"url", "url":"https://github.com/cortexkit/basal/actions/runs/42"
        }])
    );
    assert_eq!(red_item["title"], "cortexkit/basal: CI failed on main");
    assert_eq!(
        red_item["body"],
        "1 recent run attempt on main\nNewest 1 shown; history limited to 14 days and the retained byte budget.\n\nWorkflow CI\nFailed jobs not reported yet\nRun 42, attempt 1, finished red (failure) at 2027-01-01 12:45Z\nCommit 0123456789ab"
    );
}

#[test]
fn digest_links_put_the_run_first_and_keep_at_most_three_failed_jobs() {
    let t = Test::new();
    for id in 101..=108 {
        t.ci(job("cortexkit/basal", id));
    }
    t.ci(run("cortexkit/basal", "failure"));

    let writes = t.writes();
    let links = writes.last().unwrap()["item"]["links"].as_array().unwrap();
    assert_eq!(links.len(), 4);
    assert_eq!(
        links[0]["url"],
        "https://github.com/cortexkit/basal/actions/runs/42"
    );
    for (link, id) in links[1..].iter().zip(101..=103) {
        assert_eq!(
            link["url"],
            format!("https://github.com/cortexkit/basal/actions/runs/42/job/{id}")
        );
    }
}

#[test]
fn oversized_failed_job_digest_stays_within_core_item_limits() {
    let t = Test::new();
    let mut event = job("cortexkit/basal", 108);
    let url = format!(
        "https://github.com/cortexkit/basal/actions/runs/42/job/{}",
        "x".repeat(900)
    );
    event["name"] = json!("é🦀".repeat(8000));
    event["url"] = json!(url);
    event["head_branch"] = json!(format!("main-{}", "b".repeat(12000)));
    event["head_sha"] = json!("a".repeat(12000));

    t.ci(event);

    let item = &t.writes()[0]["item"];
    assert!(item["title"].as_str().unwrap().chars().count() <= 80);
    assert!(item["title"].as_str().unwrap().ends_with('…'));
    assert!(item["body"].as_str().unwrap().len() <= 4096);
    assert!(serde_json::to_vec(&item["data"]).unwrap().len() <= 8192);
    assert!(serde_json::to_vec(item).unwrap().len() <= 16 * 1024);
    assert!(
        item["data"]["observed"]["failed_jobs"]
            .as_str()
            .unwrap()
            .len()
            <= 256
    );
    assert_eq!(
        item["data"]["truncated"]["link_url"]["original_bytes"],
        json!(url.len())
    );
    assert_eq!(
        item["data"]["truncated"]["observed.branch"]["original_bytes"],
        json!(12005)
    );
    assert_eq!(
        item["data"]["truncated"]["observed.head_sha"]["original_bytes"],
        json!(12000)
    );
}

#[test]
fn tests_failures_on_land_branches_in_aft_still_wake() {
    let t = Test::new();
    let mut body = job("cortexkit/aft", 101);
    body["name"] = json!("Tests");
    body["head_branch"] = json!("land/123");
    t.ci(body);
    let mut merge_group = job("cortexkit/aft", 102);
    merge_group["run_id"] = json!(43);
    merge_group["name"] = json!("Tests");
    merge_group["head_branch"] = json!("gh-readonly-queue/main/pr-123-1");
    t.ci(merge_group);
    let writes = t.writes();
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(writes[0]["agent"], "agent_0000000000000001");
    assert_eq!(writes[1]["action"], "wake");
    assert_eq!(writes[1]["agent"], "agent_0000000000000001");
}

#[test]
fn contributor_branch_failures_record_silently_and_seat_branches_wake() {
    // A contributor's branch, such as a draft held by a design gate, is the
    // contributor's to fix: its failure is recorded without waking the owner.
    let contributor = |id: u64, tweak: &dyn Fn(&mut Value)| {
        let mut body = job("cortexkit/sample-10", id);
        body["run_id"] = json!(id);
        body["head_branch"] = json!("feat/opencode-v2-plugin");
        tweak(&mut body);
        body
    };
    type Case<'a> = (&'a str, &'a dyn Fn(&mut Value), &'a str);
    let cases: [Case; 9] = [
        (
            "contributor push",
            &|b| b["actor"] = json!("some-contributor"),
            "silent",
        ),
        (
            "operator re-ran a contributor's run",
            &|b| {
                b["actor"] = json!("some-contributor");
                b["triggering_actor"] = json!("ualtinok");
            },
            "silent",
        ),
        (
            "fork pushed under an operator-like login",
            &|b| b["head_repo_is_fork"] = json!(true),
            "silent",
        ),
        (
            "unknown fork",
            &|b| b["head_repo_is_fork"] = Value::Null,
            "silent",
        ),
        ("unknown actor", &|b| b["actor"] = Value::Null, "silent"),
        ("operator push", &|_| {}, "wake"),
        (
            "operator push, other case",
            &|b| b["actor"] = json!("UAltinok"),
            "wake",
        ),
        (
            "seat bot push",
            &|b| b["actor"] = json!("seat-alfonso[bot]"),
            "wake",
        ),
        (
            "third-party bot",
            &|b| b["actor"] = json!("dependabot[bot]"),
            "silent",
        ),
    ];
    for (id, (name, tweak, action)) in (201..).zip(cases) {
        let t = Test::new();
        t.ci(contributor(id, tweak));
        let writes = t.writes();
        assert_eq!(writes.len(), 1, "{name}");
        assert_eq!(writes[0]["action"], action, "{name}");
    }
}

#[test]
fn a_repository_with_wake_branches_wakes_only_on_those_branches() {
    // magic-context wakes only on master, train/* and bench/*, even for a branch
    // the operator pushed; other repositories keep the general rule.
    for (id, repo, branch, action) in [
        (401, "cortexkit/magic-context", "master", "wake"),
        (402, "cortexkit/magic-context", "train/2026-10", "wake"),
        (403, "cortexkit/magic-context", "bench/levels", "wake"),
        (
            404,
            "cortexkit/magic-context",
            "feat/operator-branch",
            "silent",
        ),
        (
            405,
            "cortexkit/magic-context",
            "gh-readonly-queue/master/pr-1",
            "silent",
        ),
        (406, "cortexkit/aft", "feat/operator-branch", "wake"),
    ] {
        let t = Test::new();
        let mut body = job(repo, id);
        body["run_id"] = json!(id);
        body["head_branch"] = json!(branch);
        body["actor"] = json!("ualtinok");
        body["head_repo_is_fork"] = json!(false);
        t.ci(body);
        assert_eq!(t.writes()[0]["action"], action, "{repo} {branch}");
    }
}

#[test]
fn protected_branches_wake_whoever_started_the_run() {
    for (id, branch) in (301..).zip([
        "main",
        "gh-readonly-queue/main/pr-9-1",
        "train/2026-10",
        "release/0.4",
    ]) {
        let t = Test::new();
        let mut body = job("cortexkit/sample-10", id);
        body["run_id"] = json!(id);
        body["head_branch"] = json!(branch);
        body["actor"] = json!("some-contributor");
        body["head_repo_is_fork"] = json!(true);
        t.ci(body);
        assert_eq!(t.writes()[0]["action"], "wake", "{branch}");
    }
}

#[test]
fn fleet_branch_job_and_timeout_updates_keep_their_own_links() {
    let t = Test::new();
    for id in 101..=103 {
        let mut body = job("cortexkit/basal", id);
        body["head_branch"] = json!("feature/ci");
        if id == 103 {
            body["conclusion"] = json!("timed_out");
        }
        t.ci(body);
        let writes = t.writes();
        assert_eq!(writes.len(), (id - 100) as usize);
        let last = writes.last().unwrap();
        assert_eq!(last["agent"], BASAL);
        assert_eq!(last["action"], if id == 101 { "wake" } else { "silent" });
        assert_eq!(
            last["replace_key"],
            if id == 101 {
                "ci:cortexkit/basal:42:1".to_owned()
            } else {
                format!("ci:cortexkit/basal:42:1:{id}")
            }
        );
        assert_eq!(
            last["item"]["title"],
            "cortexkit/basal: CI failed on feature/ci"
        );
        let body = last["item"]["body"].as_str().unwrap();
        let label = if id == 101 {
            "Failed jobs"
        } else {
            "Failed job"
        };
        assert!(
            body.contains(&format!("{label}: linux shard {id}")),
            "{body}"
        );
        assert_eq!(
            last["item"]["links"],
            json!([{"kind":"url", "url":format!("https://github.com/cortexkit/basal/actions/runs/42/job/{id}")}])
        );
    }
    assert_eq!(t.memory()["runs"].as_object().unwrap().len(), 1);
}

/// A failed job no runner picked up never started, as when GitHub refuses a
/// private repo's jobs for billing. Plexus sends `runner_name: null` for it.
fn never_started(id: u64) -> Value {
    let mut body = job("cortexkit/basal", id);
    body["runner_name"] = Value::Null;
    body["steps_run"] = json!(0);
    body
}

#[test]
fn jobs_that_never_started_record_silently_and_never_wake_the_run() {
    let t = Test::new();
    t.ci(never_started(101));
    t.ci(never_started(102));
    t.ci(run("cortexkit/basal", "failure"));
    let writes = t.writes();
    assert_eq!(writes.len(), 3);
    assert!(
        writes.iter().all(|write| write["action"] == "silent"),
        "{writes:?}"
    );
    let body = writes[2]["item"]["body"].as_str().unwrap();
    assert!(body.contains("linux shard 101 (not started)"), "{body}");
}

#[test]
fn a_job_that_started_still_wakes_beside_never_started_ones() {
    // A runner but no steps: it failed during runner setup, so it started.
    let mut setup_failure = job("cortexkit/basal", 103);
    setup_failure["runner_name"] = json!("GitHub Actions 7");
    setup_failure["steps_run"] = json!(0);
    // An older body without the field is not known to be unstarted.
    let t = Test::new();
    t.ci(job("cortexkit/basal", 104));
    assert_eq!(t.writes()[0]["action"], "wake");

    let t = Test::new();
    t.ci(never_started(101));
    t.ci(setup_failure);
    let writes = t.writes();
    assert_eq!(writes[0]["action"], "silent");
    assert_eq!(writes[1]["action"], "wake");

    // After a real wake, a later never-started job doesn't wake the
    // run's completion either.
    let t = Test::new();
    t.ci(job("cortexkit/basal", 105));
    t.ci(never_started(106));
    t.ci(run("cortexkit/basal", "failure"));
    let actions: Vec<_> = t.writes().iter().map(|w| w["action"].clone()).collect();
    assert_eq!(actions, [json!("wake"), json!("silent"), json!("silent")]);
}

#[test]
fn run_finished_after_new_jobs_wakes_and_names_only_jobs_since_first_notice() {
    let t = Test::new();
    for id in 101..=107 {
        t.ci(job("cortexkit/basal", id));
    }
    t.ci(run("cortexkit/basal", "failure"));
    t.ci(run("cortexkit/basal", "failure"));

    let writes = t.writes();
    assert_eq!(writes.len(), 9);
    assert_eq!(writes[0]["action"], "wake");
    assert!(writes[1..7].iter().all(|write| write["action"] == "silent"));
    let finished = &writes[7];
    assert_eq!(finished["action"], "wake");
    assert_eq!(finished["replace_key"], "ci:cortexkit/basal:42:1");
    assert_eq!(
        finished["item"]["title"],
        "cortexkit/basal: CI failed on main"
    );
    assert!(
        !finished["item"]["body"]
            .as_str()
            .unwrap()
            .contains("linux shard 101")
    );
    assert!(finished["item"]["body"].as_str().unwrap().contains(
        "Failed since first notice: linux shard 102, linux shard 103, linux shard 104, linux shard 105, linux shard 106, linux shard 107"
    ));
    assert_eq!(
        finished["item"]["data"]["observed"]["failed_jobs_since_first_notice"],
        "linux shard 102, linux shard 103, linux shard 104, linux shard 105, linux shard 106, linux shard 107"
    );
    assert!(
        t.memory()["runs"]["ci:cortexkit/basal:42:1"]["completionWoke"]
            .as_bool()
            .unwrap()
    );
    assert_eq!(writes[8]["action"], "silent");
}

#[test]
fn duplicate_job_id_adds_no_write_even_with_a_new_event_key() {
    let t = Test::new();
    t.ci(job("cortexkit/basal", 101));
    let duplicate = t.ci(job("cortexkit/basal", 101));
    assert_eq!(t.host.resolved.load(Ordering::Relaxed), 2);
    assert_eq!(t.writes().len(), 1);
    assert!(
        !t.f.module
            .rt
            .calls(&duplicate)
            .unwrap()
            .iter()
            .any(|c| c.kind == CallKind::Primitive(Primitive::SinkDigest))
    );
}

#[test]
fn rerun_attempt_gets_a_new_item_with_the_same_job_id() {
    let t = Test::new();
    t.ci(job("cortexkit/basal", 101));
    let mut body = job("cortexkit/basal", 101);
    body["run_attempt"] = json!(2);
    t.ci(body);
    let writes = t.writes();
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[0]["replace_key"], "ci:cortexkit/basal:42:1");
    assert_eq!(writes[1]["replace_key"], "ci:cortexkit/basal:42:2");
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(writes[1]["action"], "wake");
}

#[test]
fn superseded_attempt_and_later_events_send_nothing() {
    // On master, so magic-context's wake-branch list lets the first job wake and
    // the supersession read happen.
    let on_master = |repo: &str, id: u64| {
        let mut body = job(repo, id);
        body["head_branch"] = json!("master");
        body
    };
    for repo in ["cortexkit/aft", "cortexkit/magic-context"] {
        let t = Test::new();
        t.supersession(supersession_reply(repo, 42, true));
        t.ci(on_master(repo, 101));
        assert!(t.writes().is_empty());
        assert_eq!(
            t.memory()["runs"][format!("ci:{repo}:42:1")]["superseded"],
            true
        );
        t.supersession(supersession_reply(repo, 42, false));
        t.ci(on_master(repo, 102));
        t.ci(run(repo, "failure"));
        t.ci(run(repo, "success"));
        assert!(t.writes().is_empty());
        assert_eq!(
            t.reads(),
            vec![json!({
                "action":"github.actions.run.superseded", "repository":repo, "args":{"run_id":42}
            })]
        );
    }
}

#[test]
fn nonsuperseded_attempt_wakes_and_reads_only_once_per_attempt() {
    let t = Test::new();
    t.ci(job("CortexKit/Basal", 101));
    t.ci(job("cortexkit/basal", 102));
    t.ci(run("cortexkit/basal", "failure"));
    assert_eq!(
        t.reads(),
        vec![json!({
            "action":"github.actions.run.superseded", "repository":"cortexkit/basal", "args":{"run_id":42}
        })]
    );
    assert_eq!(t.writes()[0]["action"], "wake");
    assert_eq!(t.writes()[1]["action"], "silent");
    assert_eq!(t.writes()[2]["action"], "wake");
    let mut retry = job("cortexkit/basal", 101);
    retry["run_attempt"] = json!(2);
    t.ci(retry);
    assert_eq!(t.reads().len(), 2);
    assert_eq!(t.writes()[3]["action"], "wake");
}

#[test]
fn supersession_refusals_and_unreadable_replies_fail_open_and_are_logged() {
    for code in [
        "github_actions_quota_exhausted",
        "run_not_found",
        "repository_not_visible",
        "unreadable",
    ] {
        let t = Test::new();
        t.supersession(if code == "unreadable" {
            HostOutcome::fulfilled(text(json!({"result":{"superseded":"true"}})))
        } else {
            HostOutcome::fulfilled(text(
                json!({"error":{"code":code, "detail":{"retry_after_ms":60000}}}),
            ))
        });
        let id = t.ci(job("cortexkit/basal", 101));
        let done = t.f.module.rt.run(&id).unwrap();
        let result: Value = serde_json::from_str(done.result.as_ref().unwrap()).unwrap();
        assert!(
            result["refusals"][0]["code"]
                .as_str()
                .unwrap()
                .contains(code)
        );
        assert_eq!(t.writes()[0]["action"], "wake");
        t.ci(job("cortexkit/basal", 102));
        t.ci(run("cortexkit/basal", "failure"));
        assert_eq!(t.writes()[2]["action"], "wake");
        assert_eq!(t.reads().len(), 1);
    }
}

#[test]
fn supersession_answer_is_reused_after_sink_refusal() {
    let t = Test::new();
    t.host.refuse.store(true, Ordering::Relaxed);
    t.ci(job("cortexkit/basal", 101));
    t.ci(job("cortexkit/basal", 102));
    assert_eq!(t.reads().len(), 1);
    assert!(t.writes().iter().all(|write| write["action"] == "wake"));
}

#[test]
fn rejected_supersession_reads_fail_open_with_the_refusal_code() {
    for refusal in [
        json!({"code":"module_grant_absent", "message":"no grant"}),
        json!({"error":{"code":"read_dispatch_failed", "message":"read failed"}}),
    ] {
        let t = Test::new();
        t.supersession(HostOutcome::rejected(text(refusal.clone())));
        let id = t.ci(job("cortexkit/basal", 101));
        let done = t.f.module.rt.run(&id).unwrap();
        let result: Value = serde_json::from_str(done.result.as_ref().unwrap()).unwrap();
        let expected = refusal.get("error").unwrap_or(&refusal);
        assert_eq!(result["refusals"][0]["code"], expected["code"]);
        assert_eq!(t.writes()[0]["action"], "wake");
    }
}

#[test]
fn green_quiet_ignored_and_stale_events_never_read_supersession() {
    let t = Test::new();
    t.ci(run("cortexkit/basal", "success"));
    t.ci(job("cortexkit/cerebellum", 101));
    t.ci(run("cortexkit/cerebellum", "failure"));
    let mut ignored = job("cortexkit/aft", 101);
    ignored["workflow_name"] = json!("Design gate");
    t.ci(ignored);
    let mut ignored = job("cortexkit/aft", 102);
    ignored["name"] = json!("design-gate");
    t.ci(ignored);
    let mut stale = job("cortexkit/basal", 101);
    stale["completed_at"] = json!(completed_at(&t, 7 * common::HOUR));
    t.ci(stale);
    assert!(t.reads().is_empty());
}

#[test]
fn merge_queue_repeats_are_silent_until_main_workflow_goes_green() {
    for (branch, default_branch) in [("main", None), ("master", None), ("trunk", Some("trunk"))] {
        let t = Test::new();
        let mut main = job("cortexkit/aft", 101);
        main["workflow_name"] = json!("CI");
        main["name"] = json!("Tests");
        main["head_branch"] = json!(branch);
        main["default_branch"] = json!(default_branch);
        t.ci(main);
        let mut queued = job("cortexkit/aft", 102);
        queued["run_id"] = json!(43);
        queued["workflow_name"] = json!("CI");
        queued["name"] = json!("Tests");
        queued["head_branch"] = json!("gh-readonly-queue/main/pr-123-1");
        t.ci(queued.clone());
        let mut finished = run("cortexkit/aft", "failure");
        finished["run_id"] = json!(43);
        finished["head_branch"] = queued["head_branch"].clone();
        t.ci(finished);
        assert_eq!(t.writes()[0]["action"], "wake");
        assert_eq!(t.writes()[1]["action"], "silent");
        assert_eq!(t.writes()[2]["action"], "silent");
        assert_eq!(t.reads().len(), 1);

        let mut green = run("cortexkit/aft", "success");
        green["id"] = json!(44);
        green["run_id"] = json!(44);
        green["head_branch"] = json!(branch);
        green["default_branch"] = json!(default_branch);
        t.ci(green);
        assert!(t.memory()["mainFailures"].as_object().unwrap().is_empty());
        queued["run_id"] = json!(45);
        t.ci(queued);
        assert_eq!(t.writes()[3]["action"], "wake");
        assert_eq!(t.reads().len(), 2);
    }
}

#[test]
fn merge_queue_failure_flags_are_scoped_to_repo_workflow_and_job() {
    let t = Test::new();
    let mut main = job("cortexkit/aft", 101);
    main["workflow_name"] = json!("CI");
    t.ci(main);
    for (repo, workflow, id) in [
        ("cortexkit/basal", "CI", 101),
        ("cortexkit/aft", "Release", 101),
        ("cortexkit/aft", "CI", 102),
    ] {
        let mut queued = job(repo, id);
        queued["run_id"] = json!(id + 100);
        queued["workflow_name"] = json!(workflow);
        queued["head_branch"] = json!("gh-readonly-queue/main/pr-123-1");
        t.ci(queued);
    }
    assert_eq!(t.writes().len(), 4);
    assert!(t.writes().iter().all(|write| write["action"] == "wake"));
}

#[test]
fn main_failure_flags_share_the_memory_byte_cap_and_age_pruning() {
    let t = Test::new();
    for id in 1..=60 {
        t.f.clock.advance(3_600_000);
        let mut main = job("cortexkit/aft", id);
        main["run_id"] = json!(id);
        main["workflow_name"] = json!("CI");
        main["name"] = json!(format!("{} {id}", "é🦀".repeat(200)));
        t.ci(main);
    }
    let memory = t.memory();
    assert!(serde_json::to_vec(&memory).unwrap().len() <= 48000);
    let failures = memory["mainFailures"].as_object().unwrap();
    assert!(!failures.is_empty());
    assert!(failures.len() < 60);
    let mut fresh = job("cortexkit/basal", 200);
    fresh["run_id"] = json!(200);
    fresh["completed_at"] = json!("2027-01-16T12:00:00Z");
    t.ci(fresh);
    assert!(t.memory()["mainFailures"].as_object().unwrap().is_empty());
}

#[test]
fn ignored_job_names_and_completions_with_only_ignored_failures_send_nothing() {
    let t = Test::new();
    let mut ignored = job("cortexkit/aft", 101);
    ignored["name"] = json!("design-gate");
    t.ci(ignored.clone());
    t.ci(ignored.clone());
    assert!(t.writes().is_empty());
    t.ci(run("cortexkit/aft", "failure"));
    assert!(t.writes().is_empty());
    assert!(t.reads().is_empty());

    t.ci(job("cortexkit/aft", 102));
    t.ci(ignored);
    t.ci(run("cortexkit/aft", "failure"));
    assert_eq!(t.writes().len(), 2);
    assert_eq!(t.writes()[0]["action"], "wake");
    assert_eq!(t.writes()[1]["action"], "silent");
    assert_eq!(
        t.writes()[1]["item"]["data"]["observed"]["failed_jobs"],
        "linux shard 102"
    );
}

#[test]
fn red_run_without_jobs_creates_one_item_and_only_startup_failure_wakes() {
    // A plain red run with no failed job either has job events still arriving
    // or never ran a job (a fork run closed while awaiting approval), so it is
    // recorded silently; startup_failure can never produce a job, so it wakes.
    for (conclusion, action) in [("startup_failure", "wake"), ("failure", "silent")] {
        let t = Test::new();
        t.ci(run("cortexkit/basal", conclusion));
        let writes = t.writes();
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0]["agent"], BASAL);
        assert_eq!(writes[0]["action"], action, "{conclusion}");
        assert_eq!(
            writes[0]["replace_key"],
            if action == "wake" {
                "ci:cortexkit/basal:42:1"
            } else {
                "ci-branch:cortexkit/basal:main"
            }
        );
        assert_eq!(
            writes[0]["item"]["title"],
            "cortexkit/basal: CI failed on main"
        );
        assert_eq!(
            writes[0]["item"]["body"],
            format!(
                "{}Workflow CI\nFailed jobs not reported yet\nRun 42, attempt 1, finished red ({conclusion}) at 2027-01-01 12:45Z\nCommit 0123456789ab",
                if action == "wake" {
                    ""
                } else {
                    "1 recent run attempt on main\nNewest 1 shown; history limited to 14 days and the retained byte budget.\n\n"
                }
            )
        );
    }
}

#[test]
fn a_job_arriving_after_a_silent_red_run_still_wakes_once() {
    let t = Test::new();
    t.ci(run("cortexkit/basal", "failure"));
    t.ci(job("cortexkit/basal", 101));
    t.ci(job("cortexkit/basal", 102));
    let actions: Vec<_> = t.writes().iter().map(|w| w["action"].clone()).collect();
    assert_eq!(actions, [json!("silent"), json!("wake"), json!("silent")]);
}

#[test]
fn a_job_that_arrives_after_its_run_finished_keeps_how_the_run_ended() {
    for (conclusion, title, ended) in [
        (
            "success",
            "cortexkit/basal: CI green again on main",
            "Previously failed: linux shard 102\nRun 42, attempt 1: 2 jobs failed; finished green (success) at 2027-01-01 12:45Z",
        ),
        (
            "failure",
            "cortexkit/basal: CI failed on main",
            "Failed job: linux shard 102\nRun 42, attempt 1: 2 jobs failed; finished red (failure) at 2027-01-01 12:45Z",
        ),
    ] {
        let t = Test::new();
        let with_workflow = |id| {
            let mut body = job("cortexkit/basal", id);
            body["workflow_name"] = json!("CI");
            body
        };
        t.ci(with_workflow(101));
        t.ci(run("cortexkit/basal", conclusion));
        let flags = t.memory()["mainFailures"].clone();
        t.ci(with_workflow(102));
        let writes = t.writes();
        assert_eq!(writes.len(), 3, "{conclusion}");
        assert_eq!(writes[2]["action"], "silent", "{conclusion}");
        assert_eq!(writes[2]["replace_key"], "ci:cortexkit/basal:42:1:102");
        let item = &writes[2]["item"];
        assert_eq!(item["title"], title);
        assert_eq!(
            item["links"],
            json!([{
                "kind":"url", "url":"https://github.com/cortexkit/basal/actions/runs/42/job/102"
            }])
        );
        let body = item["body"].as_str().unwrap();
        assert!(body.contains(ended), "{conclusion}: {body}");
        assert_eq!(item["data"]["observed"]["conclusion"], conclusion);
        assert_eq!(
            item["data"]["observed"]["status"],
            writes[1]["item"]["data"]["observed"]["status"]
        );
        if conclusion == "success" {
            assert_eq!(flags, json!({}));
            assert_eq!(
                t.memory()["mainFailures"],
                flags,
                "the default branch isn't red again"
            );
        }
    }
}

#[test]
fn completed_red_updates_the_existing_item_then_green_updates_silently() {
    let t = Test::new();
    t.ci(job("cortexkit/basal", 101));
    t.ci(run("cortexkit/basal", "failure"));
    t.ci(run("cortexkit/basal", "success"));
    let writes = t.writes();
    assert_eq!(writes.len(), 3);
    assert!(
        writes
            .iter()
            .all(|w| w["replace_key"] == "ci:cortexkit/basal:42:1")
    );
    // The run finishing red adds no new failed job, so it must not wake again.
    assert_eq!(writes[1]["action"], "silent");
    assert_eq!(
        writes[1]["item"]["title"],
        "cortexkit/basal: CI failed on main"
    );
    assert!(
        writes[1]["item"]["body"]
            .as_str()
            .unwrap()
            .contains("finished red (failure)")
    );
    assert_eq!(writes[2]["action"], "silent");
    assert_eq!(
        writes[2]["item"]["title"],
        "cortexkit/basal: CI green again on main"
    );
}

#[test]
fn unknown_conclusion_and_branch_are_never_green() {
    let t = Test::new();
    let mut body = job("cortexkit/basal", 101);
    body["head_branch"] = Value::Null;
    body["conclusion"] = Value::Null;
    t.ci(body);
    let mut body = run("cortexkit/basal", "failure");
    body["head_branch"] = Value::Null;
    body["conclusion"] = Value::Null;
    t.ci(body);
    let writes = t.writes();
    assert_eq!(writes.len(), 2);
    for (index, write) in writes.into_iter().enumerate() {
        assert_eq!(write["action"], if index == 0 { "wake" } else { "silent" });
        let title = write["item"]["title"].as_str().unwrap();
        assert!(!title.contains("green"), "{title}");
        assert!(!write["item"]["body"].as_str().unwrap().contains("green"));
        assert_eq!(write["item"]["data"]["observed"]["conclusion"], "unknown");
        assert_eq!(write["item"]["data"]["observed"]["branch"], "unknown");
    }
}

#[test]
fn unreported_green_and_unrelated_attempt_green_write_nothing() {
    let t = Test::new();
    t.ci(run("cortexkit/basal", "success"));
    assert!(t.writes().is_empty());
    t.ci(job("cortexkit/basal", 101));
    let mut body = run("cortexkit/basal", "success");
    body["run_attempt"] = json!(2);
    t.ci(body);
    assert_eq!(t.writes().len(), 1);
}

#[test]
fn unknown_agent_refusal_is_logged_and_later_runs_continue() {
    let t = Test::new();
    t.host.refuse.store(true, Ordering::Relaxed);
    let id = t.ci(job("cortexkit/basal", 101));
    let done = t.f.module.rt.run(&id).unwrap();
    let result: Value = serde_json::from_str(done.result.as_ref().unwrap()).unwrap();
    assert_eq!(
        result["refusals"],
        json!([{"repo":"cortexkit/basal", "owner":BASAL, "code":"sink_target_not_in_audience"}])
    );
    assert_eq!(
        t.memory()["runs"]["ci:cortexkit/basal:42:1"]["firstWakeJobIds"],
        Value::Null
    );
    t.ci(job("cortexkit/basal", 102));
    assert_eq!(t.writes()[1]["action"], "wake");
    assert_eq!(
        t.memory()["runs"]["ci:cortexkit/basal:42:1"]["firstWakeJobIds"],
        json!(["101", "102"])
    );
    t.ci(job("cortexkit/plexus", 102));
    assert_eq!(t.writes().len(), 3);
    assert_eq!(t.writes()[2]["agent"], PLEX);
}

#[test]
fn non_cortexkit_headers_never_start_runs_and_verified_body_is_rechecked() {
    let t = Test::new();
    for body in [
        job("cortexkit/basal", 101),
        run("cortexkit/basal", "failure"),
    ] {
        for repo in ["other/basal", "", "cortexkit-other/basal"] {
            t.notice(body.clone(), repo, "main", false);
        }
    }
    let mut body = job("other/basal", 101);
    body["head_branch"] = json!("verified-branch");
    t.notice(body, "cortexkit/basal", "main", true);
    assert!(t.writes().is_empty());
    let mut body = job("cortexkit/plexus", 102);
    body["head_branch"] = json!("verified-branch");
    t.notice(body, "cortexkit/basal", "main", true);
    let writes = t.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["agent"], PLEX);
    assert!(
        writes[0]["item"]["title"]
            .as_str()
            .unwrap()
            .contains("on verified-branch")
    );
}

#[test]
fn fleet_memory_is_byte_bounded_and_age_pruned_across_many_repos() {
    let t = Test::new();
    let repos = [
        "basal",
        "aft",
        "plexus",
        "sample-08",
        "sample-23",
        "sample-20",
        "sample-17",
        "sample-21",
        "sample-25",
        "sample-06",
        "cerebellum",
        "sample-27",
    ];
    for id in 1..=120 {
        // Separate admissions so the runtime's hourly run limit does not mask KV eviction.
        t.f.clock.advance(3_600_000);
        let mut body = job(
            &format!("cortexkit/{}", repos[(id as usize - 1) % repos.len()]),
            id,
        );
        body["run_id"] = json!(id);
        body["completed_at"] = json!(format!("2027-01-01T12:{:02}:{:02}Z", id / 60, id % 60));
        body["name"] = json!("é🦀".repeat(50));
        body["head_branch"] = json!("b".repeat(256));
        t.ci(body);
    }
    let memory = t.memory();
    assert!(serde_json::to_vec(&memory).unwrap().len() <= 48000);
    let runs = memory["runs"].as_object().unwrap();
    assert!(!runs.is_empty());
    assert!(runs.len() < 120, "must actually reach the shared byte cap");
    assert!(runs.keys().all(|key| key.starts_with("ci:cortexkit/")));
    assert!(
        runs.keys()
            .any(|key| key.starts_with("ci:cortexkit/basal:"))
    );
    assert!(
        runs.keys()
            .any(|key| key.starts_with("ci:cortexkit/plexus:"))
    );
    for id in 121..=130 {
        t.ci(job("cortexkit/unmapped", id));
    }
    assert_eq!(t.memory()["unmapped"], 10);
    assert!(serde_json::to_vec(&t.memory()).unwrap().len() <= 48000);
    let mut fresh = job("cortexkit/basal", 200);
    fresh["run_id"] = json!(200);
    fresh["completed_at"] = json!("2027-01-16T12:00:00Z");
    t.ci(fresh);
    assert_eq!(t.memory()["runs"].as_object().unwrap().len(), 1);
    let count = t.writes().len();
    t.ci(job("cortexkit/plexus", 201));
    assert_eq!(t.writes().len(), count);
}

#[test]
fn capture_dry_run_fails_visibly_without_bindings_and_dispatches_nothing() {
    let t = Test::new();
    let sends = t.host.mock.total_sends();
    let reply = t
        .f
        .module
        .handle(
            &Caller::Operator,
            "flow.dry_run",
            json!({
                "flow_id":"ci-failure-router",
                "trigger":{"event":{
                    "module":"plexus", "name":"github_ci_job_failed", "version":2,
                    "event_key":"synthetic", "headers":{"repo":"cortexkit/basal", "branch":"main"},
                    "body":job("cortexkit/basal", 101)
                }}
            }),
        )
        .unwrap();
    assert_eq!(reply["summary"]["mode"], "capture");
    let runs = reply["summary"]["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["state"], "failed", "{reply:#}");
    assert!(
        runs[0]["error"]["detail"]
            .as_str()
            .unwrap()
            .contains("repository owners unknown: Plexus bindings could not be read (captured)")
    );
    assert_eq!(t.host.mock.total_sends(), sends);
    assert_eq!(t.host.resolved.load(Ordering::Relaxed), 0);
    assert!(t.writes().is_empty());
    assert!(t.host.bindings.reads.lock().unwrap().is_empty());
    let captured = runs[0]["calls"].as_array().unwrap();
    assert!(
        captured.iter().any(|call| call["op"] == "github_read"
            && call["args"] == json!({"action":"github.bindings.list"})
            && call["action"] == "captured"),
        "{reply:#}"
    );
}

#[test]
fn live_dry_run_reads_bindings_and_captures_sink_writes() {
    let t = Test::new();
    let sends = t.host.mock.total_sends();
    let reply = t
        .f
        .module
        .handle(
            &Caller::Operator,
            "flow.dry_run",
            json!({
                "flow_id":"ci-failure-router", "mode":"live",
                "trigger":{"event":{
                    "module":"plexus", "name":"github_ci_job_failed", "version":2,
                    "event_key":"synthetic", "headers":{"repo":"cortexkit/basal", "branch":"main"},
                    "body":job("cortexkit/basal", 101)
                }}
            }),
        )
        .unwrap();
    assert_eq!(reply["summary"]["mode"], "live");
    let runs = reply["summary"]["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["state"], "succeeded", "{reply:#}");
    assert_eq!(t.host.mock.total_sends(), sends);
    assert_eq!(t.host.resolved.load(Ordering::Relaxed), 0);
    assert!(t.writes().is_empty());
    assert_eq!(t.host.bindings.reads.lock().unwrap().len(), 1);
    let captured = runs[0]["calls"].as_array().unwrap();
    assert!(
        captured.iter().any(|call| call["kind"] == "sink.digest"
            && call["args"]["agent"] == BASAL
            && call["action"] == "captured"),
        "{reply:#}"
    );
    assert!(
        captured
            .iter()
            .filter(|call| call["action"] == "live")
            .all(|call| call["op"] == "github_read"),
        "{reply:#}"
    );
}

/// Pinned Plexus v2 start-time samples: real envelope bytes for a run created
/// on 2026-09-14 that GitHub ended as a failure on 2026-10-15, the same run
/// with null start fields, and one of its jobs. The bodies name the scratch
/// example-org repository, so each case is re-homed to cortexkit/basal through
/// the harness; the copied files stay byte-identical.
#[test]
fn pinned_ci_start_times_drop_only_the_abandoned_run() {
    let sums = include_str!("../../../test-vectors/plexus-ci-times-v1/SHA256SUMS");
    let with_times =
        include_str!("../../../test-vectors/plexus-ci-times-v1/ci_run_with_times.json");
    let without_times =
        include_str!("../../../test-vectors/plexus-ci-times-v1/ci_run_without_times.json");
    let job_with_times =
        include_str!("../../../test-vectors/plexus-ci-times-v1/ci_job_with_times.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums)),
        "b251f5dd408bb2a60084321db77ac9e64a99f6c20b5d28c322c1b8809e8f1aab"
    );
    assert_eq!(
        sums,
        format!(
            "{:x}  ci_job_with_times.json\n{:x}  ci_run_with_times.json\n{:x}  ci_run_without_times.json\n",
            Sha256::digest(job_with_times),
            Sha256::digest(with_times),
            Sha256::digest(without_times),
        )
    );

    // Every sample completed at 2026-10-15T02:00:00Z and was first stored a
    // second later, so running the router a minute after the completion leaves
    // only the attempt start to decide.
    let rehomed = |fixture: &str| {
        let mut body: Value = serde_json::from_str(fixture).unwrap();
        body["repo"] = json!("cortexkit/basal");
        body
    };

    let abandoned = Test::new();
    set_host_clock(&abandoned, "2026-10-15T02:01:00Z");
    abandoned.ci(rehomed(with_times));
    assert!(abandoned.writes().is_empty());
    assert!(abandoned.memory()["runs"].as_object().unwrap().is_empty());

    // Without start times the existing rules decide: a lone failure run is
    // recorded silently on its branch, as red_run_without_jobs expects.
    let no_times = Test::new();
    set_host_clock(&no_times, "2026-10-15T02:01:00Z");
    no_times.ci(rehomed(without_times));
    let writes = no_times.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["agent"], BASAL);
    assert_eq!(writes[0]["action"], "silent");
    assert_eq!(
        writes[0]["replace_key"],
        "ci-branch:cortexkit/basal:feature/example-change"
    );
    assert_eq!(
        writes[0]["item"]["title"],
        "cortexkit/basal: Tests failed on feature/example-change"
    );

    // The job ran for a second a month after its run was created, so it is
    // not abandoned. It still records silently: Plexus sent runner_name null
    // for a job no runner picked up, and the branch is a contributor's fork
    // branch (see the never-started and contributor-branch tests).
    let job_case = Test::new();
    set_host_clock(&job_case, "2026-10-15T02:01:00Z");
    job_case.ci(rehomed(job_with_times));
    let writes = job_case.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["agent"], BASAL);
    assert_eq!(writes[0]["action"], "silent");
    assert_eq!(
        writes[0]["replace_key"],
        "ci-branch:cortexkit/basal:feature/example-change"
    );
    assert!(job_case.job_log_reads().is_empty());
}
