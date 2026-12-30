//! Execute the fleet GitHub digests and per-agent GitHub reactions with synthetic
//! events whose bodies the worker resolves and verifies before running either script.
mod common;
#[path = "common/github_bindings.rs"]
mod github_bindings;
#[path = "github_events/github_bot.rs"]
mod github_bot;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use basal_core::{Manifest, NoHooks, RunState};
use basal_host::mock::MockHost;
use basal_host::{
    CallClass, CallRequest, CompletionSink, Dispatched, EventBody, EventDecl, EventOrigin, Host,
    HostOutcome, InstallStatus, MockCatalog, MockConsent, OpDecl, OpKind, TransportError,
};
use basal_module::module::Hosts;
use basal_proto::{CallKind, JsonText, Primitive};
use common::{Fixture, Options};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const MANIFEST: &str = include_str!("../../../flows/github-events/manifest.json");
const SCRIPT: &str = include_str!("../../../flows/github-events/flow.js");
const BASAL: &str = "agent_0000000000000009";
const PLEX: &str = "agent_0000000000000024";
const EVENTS: [&str; 3] = [
    "github_issue_changed",
    "github_pr_changed",
    "github_release_published",
];

#[derive(Default)]
struct GithubHost {
    mock: MockHost,
    bodies: Mutex<BTreeMap<String, Value>>,
    writes: Mutex<Vec<Value>>,
    items: Mutex<BTreeMap<String, Value>>,
    /// Flow IDs and journaled arguments of the package's untargeted reactions.
    reactions: Mutex<Vec<(String, Value)>>,
    /// What `github_react` answers; a fulfilled `{ok:true}` when unset.
    react_outcome: Mutex<Option<HostOutcome>>,
    bindings: github_bindings::MockBindings,
}

fn text(value: Value) -> JsonText {
    JsonText::new(value.to_string()).unwrap()
}

impl GithubHost {
    fn answer(&self, request: &CallRequest) -> Option<HostOutcome> {
        let args: Value = serde_json::from_str(request.args.as_str()).unwrap();
        match &request.kind {
            CallKind::Primitive(Primitive::SinkDigest) => {
                let item = &args["item"];
                assert!(item["title"].as_str().unwrap().chars().count() <= 200);
                assert!(item["body"].as_str().unwrap().len() <= 4096);
                assert!(serde_json::to_vec(&item["data"]).unwrap().len() <= 8192);
                assert!(serde_json::to_vec(item).unwrap().len() <= 16384);
                assert!(item["links"].as_array().unwrap().len() <= 8);
                self.items.lock().unwrap().insert(
                    args["replace_key"].as_str().unwrap().to_owned(),
                    item.clone(),
                );
                self.writes.lock().unwrap().push(args);
                Some(HostOutcome::fulfilled(text(json!({"ok":true}))))
            }
            CallKind::Op { module, op } if module == "plexus" && op == "events_get" => {
                let body =
                    self.bodies.lock().unwrap()[args["event_key"].as_str().unwrap()].to_string();
                Some(HostOutcome::fulfilled(text(json!({
                    "body":body, "digest":format!("{:x}", Sha256::digest(body.as_bytes())),
                    "event_key":args["event_key"], "event_name":args["event_name"]
                }))))
            }
            CallKind::Op { module, op } if module == "plexus" && op == "github_react" => {
                self.reactions
                    .lock()
                    .unwrap()
                    .push((request.flow_id.clone(), args));
                Some(
                    self.react_outcome
                        .lock()
                        .unwrap()
                        .clone()
                        .unwrap_or_else(|| HostOutcome::fulfilled(text(json!({"ok":true})))),
                )
            }
            CallKind::Op { module, op } if module == "plexus" && op == "github_read" => {
                if args["action"] == "github.bindings.list" {
                    Some(self.bindings.answer(request.args.as_str()))
                } else {
                    Some(HostOutcome::fulfilled(text(
                        json!({"result":{"superseded":false}}),
                    )))
                }
            }
            CallKind::Op { .. } | CallKind::OpFor { .. } => {
                panic!("flow made an unexpected op: {request:?}")
            }
            _ => None,
        }
    }
}

impl Host for GithubHost {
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
    host: Arc<GithubHost>,
}

impl Test {
    fn new() -> Self {
        Self::with_flow(SCRIPT, MANIFEST, &EVENTS)
    }

    fn with_flow(script: &str, manifest: &str, events: &[&str]) -> Self {
        let (f, host, _) = Self::fixture(events);
        basal_core::test_support::seed_stored_version(&f.module.rt, script, manifest, false)
            .unwrap();
        Self { f, host }
    }

    fn fixture(events: &[&str]) -> (Fixture, Arc<GithubHost>, MockConsent) {
        let versions: Vec<_> = events.iter().map(|name| (*name, 2)).collect();
        Self::fixture_versions(&versions)
    }

    fn fixture_versions(events: &[(&str, u32)]) -> (Fixture, Arc<GithubHost>, MockConsent) {
        let host = Arc::new(GithubHost::default());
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
        // Plexus declares that a reaction never emits an event, so the
        // event-triggered package can register without a loop override.
        catalog.set_op(
            "plexus",
            "github_react",
            OpDecl {
                kind: Some(OpKind::Mutate),
                cause_echo: false,
                shell_capable: false,
            },
        );
        catalog.set_emits_events("plexus", "github_react", Some(false));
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
        for &(name, version) in events {
            catalog.set_event(
                "plexus",
                name,
                version,
                EventDecl {
                    headers: ["kind", "repo", "agent"].map(str::to_owned).into(),
                    origin: EventOrigin::External,
                    body: EventBody::Resolved {
                        resolve_op: "events_get".into(),
                    },
                },
            );
        }
        let consent = MockConsent::new();
        let f = common::fixture(
            "github-events",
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
        (f, host, consent)
    }

    fn event(&self, body: Value) -> Value {
        let name = match body["kind"].as_str() {
            Some("pull_request") => EVENTS[1],
            Some("release") => EVENTS[2],
            _ => EVENTS[0],
        };
        let repo = body["repo"].as_str().unwrap().to_owned();
        self.notice(body, name, &repo)
    }

    fn notice(&self, body: Value, name: &str, header_repo: &str) -> Value {
        self.notice_with_clock(body, name, header_repo, self.f.clock.now_ms())
    }

    fn notice_with_clock(&self, body: Value, name: &str, header_repo: &str, now: i64) -> Value {
        Self::successful_result(self.run_notice(body, name, header_repo, now))
    }

    fn successful_result(done: basal_core::Run) -> Value {
        assert_eq!(done.state, RunState::Succeeded, "{done:#?}");
        done.result
            .map(|value| serde_json::from_str(&value).unwrap())
            .unwrap_or(Value::Null)
    }

    fn run_notice(
        &self,
        mut body: Value,
        name: &str,
        header_repo: &str,
        now: i64,
    ) -> basal_core::Run {
        // Generate a fresh key for each notice, even when its body reuses a template.
        let key = format!("{:064x}", self.host.bodies.lock().unwrap().len() + 1);
        body["event_key"] = json!(key);
        self.run_keyed_notice(body, name, header_repo, now)
    }

    fn run_keyed_notice(
        &self,
        body: Value,
        name: &str,
        header_repo: &str,
        now: i64,
    ) -> basal_core::Run {
        self.host.mock.set_clock(now as f64);
        let notice = self.store_notice(body, name, [("kind", name), ("repo", header_repo)]);
        let report = self.f.module.rt.admit_events(&[notice]).unwrap();
        assert_eq!(report.admitted, 1);
        self.finish_run()
    }

    fn store_notice<'a>(
        &self,
        body: Value,
        name: &str,
        headers: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> basal_core::events::Notice {
        let key = body["event_key"].as_str().unwrap().to_owned();
        let bytes = body.to_string();
        self.host.bodies.lock().unwrap().insert(key.clone(), body);
        basal_core::events::Notice {
            published_at_ms: self.f.clock.now_ms(),
            subject: format!("ck.account.event.plexus.{name}.v2"),
            event_key: key,
            digest: format!("{:x}", Sha256::digest(bytes.as_bytes())),
            headers: headers
                .into_iter()
                .map(|(key, value)| (key.into(), value.into()))
                .collect(),
        }
    }

    fn finish_run(&self) -> basal_core::Run {
        let startable = self.f.module.rt.startable().unwrap();
        assert_eq!(startable.len(), 1);
        let run = startable[0].0.clone();
        self.f.module.engine.run_until_idle(1000).unwrap();
        self.f.module.rt.run(&run).unwrap()
    }

    fn writes(&self) -> Vec<Value> {
        self.host.writes.lock().unwrap().clone()
    }

    fn memory(&self) -> Value {
        let stored: String = self
            .f
            .module
            .rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT value FROM kv WHERE flow_id='github-events' AND key='github-events'",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
        serde_json::from_str(&stored).unwrap()
    }
}

fn item(kind: &str, action: &str) -> Value {
    let mut body = json!({
        "event_key":null, "kind":kind, "repo":"cortexkit/basal", "action":action,
        "number":42, "title":"Synthetic subject", "state":"open",
        "url":"https://github.com/cortexkit/basal/issues/42", "author":"someone",
        "updated_at":null, "actor_logins":["someone"], "actor_unknown":null,
        "comment_url":null, "comment_author":null
    });
    if kind == "pull_request" {
        body.as_object_mut().unwrap().extend(
            json!({
                "draft":false, "merged":false, "head_ref":"topic", "base_ref":"main"
            })
            .as_object()
            .unwrap()
            .clone(),
        );
    }
    body
}

#[test]
fn manifest_declares_v2_repo_events_global_sink_and_only_read_ops() {
    Manifest::parse_stored(MANIFEST).unwrap();
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    assert_eq!(manifest["version"], 15);
    // The trigger, global sink and two read operations are the only requested capabilities.
    assert_eq!(
        manifest.as_object().unwrap().keys().collect::<Vec<_>>(),
        [
            "audience",
            "changes",
            "deadline",
            "explanation",
            "format",
            "id",
            "ops",
            "purpose",
            "sinks",
            "trigger",
            "version"
        ]
    );
    assert_eq!(manifest["audience"], json!({"kind":"global"}));
    assert_eq!(
        manifest["sinks"],
        json!([{"agent":"$audience", "digest_max":"wake"}])
    );
    assert_eq!(
        manifest["ops"],
        json!([
            {"module":"plexus", "op":"events_get"},
            {"module":"plexus", "op":"github_read"}
        ])
    );
    assert_eq!(
        manifest["trigger"]["events"],
        json!(EVENTS.map(|name|
        json!({"module":"plexus", "name":name, "version":2, "match":{"repo":"cortexkit/*"}, "max_age":"6h"})))
    );
    assert!(
        manifest["purpose"]
            .as_str()
            .unwrap()
            .contains("owning agent")
    );
}

#[test]
fn shipped_flows_deliver_to_expected_owners_and_suppress_bot_wakes() {
    let github = Test::new();
    let router = Test::with_flow(
        include_str!("../../../flows/ci-failure-router/flow.js"),
        include_str!("../../../flows/ci-failure-router/manifest.json"),
        &["github_ci_job_failed", "github_ci_run_completed"],
    );
    let routing = github_bindings::routing();
    for (index, (repo, owner, bot)) in routing.iter().enumerate() {
        let owner = owner.as_str();
        // Advance time between repositories so rate limiting cannot suppress delivery.
        github.f.clock.set(common::T0 + index as i64 * 60_000);
        let repo = repo.to_owned();
        let mut issue = item("issue", "opened");
        issue["repo"] = json!(repo);
        let before = github.writes().len();
        github.event(issue.clone());
        let writes = github.writes();
        assert_eq!(writes.len(), before + 1, "{repo}");
        assert_eq!(writes.last().unwrap()["agent"], owner, "{repo}");
        assert_eq!(writes.last().unwrap()["action"], "wake", "{repo}");

        // A bound owner's bot must be suppressed even when a human delivers its event.
        // Unbound owners still receive events authored by unrelated automation.
        issue["author"] = json!(format!(
            "{}[bot]",
            if bot.is_empty() {
                "unrelated"
            } else {
                bot.as_str()
            }
        ));
        issue["number"] = json!(43);
        let result = github.event(issue);
        if bot.is_empty() {
            assert_eq!(github.writes().last().unwrap()["agent"], owner, "{repo}");
            assert_eq!(github.writes().len(), writes.len() + 1, "{repo}");
        } else {
            assert_eq!(
                result["events"][0]["suppressed_reason"], "own_bot_automated",
                "{repo}"
            );
            assert_eq!(github.writes().len(), writes.len(), "{repo}");
        }

        let mut job: Value =
            serde_json::from_str(include_str!("data/template-ci-job-v2.json")).unwrap();
        job["repo"] = json!(repo);
        job["id"] = json!(index + 1);
        job["run_id"] = json!(index + 1);
        if repo == "cortexkit/magic-context" {
            job["head_branch"] = json!("master");
        }
        router.notice(job, "github_ci_job_failed", &repo);
        let writes = router.writes();
        assert_eq!(writes.len(), index + 1, "{repo}");
        assert_eq!(writes.last().unwrap()["agent"], owner, "{repo}");
        let action = if repo == "cortexkit/cerebellum" {
            "silent"
        } else {
            "wake"
        };
        assert_eq!(writes.last().unwrap()["action"], action, "{repo}");
    }
    let mut job: Value =
        serde_json::from_str(include_str!("data/template-ci-job-v2.json")).unwrap();
    job["repo"] = json!("cortexkit/basal");
    job["id"] = json!(1000);
    job["run_id"] = json!(1000);
    job["head_branch"] = json!("feature/bot");
    job["actor"] = json!("dependabot[bot]");
    router.notice(job, "github_ci_job_failed", "cortexkit/basal");
    let writes = router.writes();
    assert_eq!(writes.len(), routing.len() + 1);
    assert_eq!(writes.last().unwrap()["agent"], BASAL);
    assert_eq!(writes.last().unwrap()["action"], "silent");
}

#[test]
fn shipped_flows_keep_shared_bindings_code_identical() {
    let shared = |script: &str| script.split("// END BINDINGS").next().unwrap().to_owned();
    assert_eq!(
        shared(SCRIPT),
        shared(include_str!("../../../flows/ci-failure-router/flow.js"))
    );
}

#[test]
fn newly_bound_repo_routes_without_flow_changes_and_uses_its_app_login() {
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
    let mut issue = item("issue", "opened");
    issue["repo"] = json!("cortexkit/brand-new");
    t.event(issue.clone());
    assert_eq!(t.writes().len(), 1);
    assert_eq!(t.writes()[0]["agent"], PLEX);

    issue["number"] = json!(43);
    issue["author"] = json!("BRAND-NEW-APP[bot]");
    assert_eq!(
        t.event(issue.clone())["events"][0]["suppressed_reason"],
        "own_bot_automated"
    );
    issue["number"] = json!(44);
    issue["author"] = json!("someone");
    issue["actor_logins"] = json!(["brand-new-app[bot]"]);
    assert_eq!(
        t.event(issue)["events"][0]["suppressed_reason"],
        "suppressed_actor_set"
    );
    assert_eq!(t.writes().len(), 1);
}

#[test]
fn bindings_cache_reuses_then_refreshes_at_ten_minutes() {
    let t = Test::new();
    t.event(item("issue", "opened"));
    let original = github_bindings::snapshot();
    let cached = github_bindings::cache(&t.f, "github-events");
    assert_eq!(
        cached,
        json!({"generation":38, "checked_at":common::T0, "bindings":original["bindings"]})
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

    t.f.clock.set(common::T0 + 599_999);
    let mut issue = item("issue", "opened");
    issue["number"] = json!(43);
    t.event(issue.clone());
    assert_eq!(t.writes().last().unwrap()["agent"], BASAL);
    assert_eq!(t.host.bindings.reads.lock().unwrap().len(), 1);
    assert_eq!(github_bindings::cache(&t.f, "github-events"), cached);

    t.f.clock.set(common::T0 + 600_000);
    issue["number"] = json!(44);
    t.event(issue);
    assert_eq!(t.writes().last().unwrap()["agent"], PLEX);
    assert_eq!(t.host.bindings.reads.lock().unwrap().len(), 2);
    assert_eq!(
        github_bindings::cache(&t.f, "github-events"),
        json!({
            "generation":39, "checked_at":common::T0 + 600_000, "bindings":refreshed["bindings"]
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
        t.event(item("issue", "opened"));
        t.host.bindings.set(outcome);
        for (number, elapsed) in [(43, 600_000), (44, 600_001)] {
            t.f.clock.set(common::T0 + elapsed);
            let mut issue = item("issue", "opened");
            issue["number"] = json!(number);
            t.event(issue);
        }
        assert_eq!(t.host.bindings.reads.lock().unwrap().len(), 2);
        assert_eq!(t.writes().len(), 3);
        assert!(t.writes().iter().all(|w| w["agent"] == BASAL));
        assert_eq!(
            github_bindings::cache(&t.f, "github-events"),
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
        let done = t.run_notice(
            item("issue", "opened"),
            EVENTS[0],
            "cortexkit/basal",
            common::T0,
        );
        assert_eq!(done.state, RunState::Failed, "{done:#?}");
        assert!(done.error_detail.unwrap().contains(
            "repository owners unknown: Plexus bindings could not be read (store_failure)"
        ));
        assert!(t.writes().is_empty());
        assert!(t.host.reactions.lock().unwrap().is_empty());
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
    let mut issue = item("issue", "opened");
    issue["repo"] = json!("cortexkit/motor-private");
    t.event(issue.clone());
    assert_eq!(t.writes().len(), 1);
    assert_eq!(t.writes()[0]["agent"], PLEX);

    // Without the binding, the next refresh leaves the repository unowned.
    t.host
        .bindings
        .set(github_bindings::reply(github_bindings::snapshot()));
    t.f.clock.advance(660_000);
    issue["number"] = json!(4242);
    t.event(issue);
    assert_eq!(t.writes().len(), 1);
}

#[test]
fn opened_issue_wakes_its_owner_without_reacting() {
    let t = Test::new();
    let result = t.event(item("issue", "opened"));
    let writes = t.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["agent"], BASAL);
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(writes[0]["replace_key"], "github:cortexkit/basal:issue:42");
    // Routing comparison fields stay in the run result, not the delivered item.
    let data = writes[0]["item"]["data"].as_object().unwrap();
    for field in ["would_owner", "would_action", "suppressed_reason", "rule"] {
        assert!(!data.contains_key(field), "{field}");
    }
    assert_eq!(data["repo"], "cortexkit/basal");
    assert_eq!(data["number"], 42);
    assert_eq!(result["events"][0]["event_key"], format!("{:064x}", 1));
    assert_eq!(result["events"][0]["would_owner"], BASAL);
    assert_eq!(result["events"][0]["would_action"], "wake");
    assert_eq!(result["events"][0]["rule"], "deliver");
    assert_eq!(result["delivered"], 1);
    assert!(
        writes[0]["item"]["body"]
            .as_str()
            .unwrap()
            .contains("cortexkit/basal Issue #42 opened observed at")
    );
    assert_eq!(t.memory()["items"].as_object().unwrap().len(), 1);
    assert!(result.get("reaction").is_none());
    let again = t.event(item("issue", "opened"));
    assert_eq!(again["delivered"], 1);
    assert!(again.get("reaction").is_none());
    assert!(t.host.reactions.lock().unwrap().is_empty());
}

#[test]
fn updates_and_releases_never_react() {
    let t = Test::new();
    for action in ["updated", "created", "closed", "reopened"] {
        let result = t.event(item("issue", action));
        assert_eq!(result["delivered"], 1, "{action}");
        assert!(result.get("reaction").is_none(), "{action}");
    }
    let result = t.event(item("pull_request", "synchronize"));
    assert_eq!(result["delivered"], 1);
    let release = json!({"repo":"cortexkit/basal", "kind":"release", "action":"published",
        "tag":"v1", "name":"Synthetic release",
        "url":"https://github.com/cortexkit/basal/releases/tag/v1", "updated_at":null,
        "author":"someone", "actor_logins":["someone"], "actor_unknown":null});
    let result = t.event(release);
    assert_eq!(result["delivered"], 1);
    assert!(result.get("reaction").is_none());
    assert_eq!(t.writes().len(), 6);
    assert!(
        t.writes()
            .iter()
            .all(|write| write["action"] == "piggyback")
    );
    assert!(t.host.reactions.lock().unwrap().is_empty());
}

#[test]
fn updates_replace_one_item_and_accumulate_times_with_newest_summary() {
    let t = Test::new();
    t.f.clock.set(
        "2026-07-01T10:00:00Z"
            .parse::<jiff::Timestamp>()
            .unwrap()
            .as_millisecond(),
    );
    t.event(item("issue", "opened"));
    t.f.clock.advance(60_000);
    let mut update = item("issue", "updated");
    update["title"] = json!("Newest synthetic title");
    let result = t.event(update);
    assert_eq!(result["events"][0]["would_action"], "piggyback");
    assert_eq!(t.host.items.lock().unwrap().len(), 1);
    let writes = t.writes();
    assert_eq!(writes[0]["replace_key"], writes[1]["replace_key"]);
    assert_eq!(writes[1]["agent"], BASAL);
    assert_eq!(writes[1]["action"], "piggyback");
    assert_eq!(writes[1]["item"]["data"]["observation_count"], 2);
    assert_eq!(
        writes[1]["item"]["body"],
        "- cortexkit/basal Issue #42 updated at 10:00Z and 10:01Z: \"Newest synthetic title\""
    );
    assert!(t.host.reactions.lock().unwrap().is_empty());
}

#[test]
fn comment_lines_and_links_survive_pushes() {
    let t = Test::new();
    set_clock(&t, "2026-07-01T10:00:00Z");
    let pr_url = "https://github.com/cortexkit/basal/pull/42";
    for minute in 0..13 {
        let mut body = item("pull_request", "updated");
        body["url"] = json!(pr_url);
        if let Some(author) = match minute {
            1 => Some("river"),
            5 => Some("sky"),
            9 => Some("rowan"),
            _ => None,
        } {
            body["actor_logins"] = json!([author]);
            body["comment_author"] = json!(author);
            body["comment_url"] = json!(format!("{pr_url}#issuecomment-{minute}"));
        }
        assert_eq!(t.event(body)["delivered"], 1);
        t.f.clock.advance(60_000);
    }

    let writes = t.writes();
    let digest = &writes[12]["item"];
    assert_eq!(
        digest["body"],
        "- cortexkit/basal PR #42 updated at 10:00Z, 10:01Z, 10:02Z, 10:03Z, 10:04Z, 10:05Z and 7 more: \"Synthetic subject\"\n\
         Comment by rowan seen at 10:09Z.\n\
         Comment by sky seen at 10:05Z.\n\
         Comment by river seen at 10:01Z."
    );
    assert_eq!(
        digest["links"],
        json!([
            {"kind":"url", "url":pr_url},
            {"kind":"url", "url":format!("{pr_url}#issuecomment-9")},
            {"kind":"url", "url":format!("{pr_url}#issuecomment-5")},
            {"kind":"url", "url":format!("{pr_url}#issuecomment-1")}
        ])
    );
    for (minute, write) in writes.iter().enumerate() {
        let action = if [1, 5, 9].contains(&minute) {
            "wake"
        } else {
            "piggyback"
        };
        assert_eq!(write["action"], action, "observation at minute {minute}");
    }
}

#[test]
fn plexus_comment_excerpt_vectors_render_link_and_wake() {
    let sums = include_str!("../../../test-vectors/github-comment-excerpt-v1/SHA256SUMS");
    let issue = include_str!("../../../test-vectors/github-comment-excerpt-v1/issue-comment.json");
    let pr = include_str!("../../../test-vectors/github-comment-excerpt-v1/pr-comment.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums)),
        "a5031b11a6688eb7bd64d5622b45c10b4215dbfe4bad09f0676a7bd68c1b2dc4"
    );
    assert_eq!(
        sums,
        format!(
            "{:x}  issue-comment.json\n{:x}  pr-comment.json\n",
            Sha256::digest(issue),
            Sha256::digest(pr)
        )
    );

    let t = Test::new();
    set_clock(&t, "2026-08-20T12:02:03.456Z");
    let repo = "cortexkit/basal";
    let cases = [
        (
            issue,
            "github_issue_changed",
            "Comment by elliot seen at 12:02Z: \"I can reproduce this.\"",
            "https://github.com/fixture-org/lanterns/issues/3#issuecomment-1",
        ),
        (
            pr,
            "github_pr_changed",
            "Comment by mira seen at 12:02Z: \"Thanks for the fix!\"",
            "https://github.com/fixture-org/lanterns/pull/7#issuecomment-1",
        ),
    ];
    for (i, (fixture, event_name, expected_line, comment_url)) in cases.into_iter().enumerate() {
        let mut body: Value = serde_json::from_str(fixture).unwrap();
        let key = body["event_key"].clone();
        body["repo"] = json!(repo);
        let result =
            Test::successful_result(t.run_keyed_notice(body, event_name, repo, t.f.clock.now_ms()));
        assert_eq!(result["delivered"], 1);
        assert_eq!(result["events"][0]["event_key"], key);
        let writes = t.writes();
        let write = &writes[i];
        assert_eq!(write["agent"], BASAL);
        assert_eq!(write["action"], "wake");
        assert_eq!(
            write["item"]["body"].as_str().unwrap().lines().nth(1),
            Some(expected_line)
        );
        assert_eq!(
            write["item"]["links"][1],
            json!({"kind":"url", "url":comment_url})
        );
    }
}

#[test]
fn comment_timestamps_replay_plexus_samples() {
    let sums =
        include_str!("../../../test-vectors/plexus-github-comment-times-v1-pretag/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums)),
        "4421512cd20bcdb31a29c042ca1d5d795a7377e52e8feac1e9eeddca8825905b"
    );

    let t = comment_timestamp_test();
    set_clock(&t, "2030-10-08T09:00:00Z");
    let cases = [
        (
            "fresh-comment.json",
            include_str!(
                "../../../test-vectors/plexus-github-comment-times-v1-pretag/fresh-comment.json"
            ),
            EVENTS[0],
            "wake",
            Some("New comment by sample-commenter at 08:51Z: \"A synthetic reply.\""),
        ),
        (
            "edited-comment.json",
            include_str!(
                "../../../test-vectors/plexus-github-comment-times-v1-pretag/edited-comment.json"
            ),
            EVENTS[1],
            "wake",
            Some("Comment edited by sample-commenter at 08:55Z: \"A synthetic reply.\""),
        ),
        (
            "no-comment.json",
            include_str!(
                "../../../test-vectors/plexus-github-comment-times-v1-pretag/no-comment.json"
            ),
            EVENTS[1],
            "piggyback",
            None,
        ),
    ];
    for (i, (name, fixture, event, action, byline)) in cases.into_iter().enumerate() {
        let checksum = format!("{:x}  {name}", Sha256::digest(fixture));
        assert!(sums.lines().any(|line| line == checksum), "{name}");
        let mut body: Value = serde_json::from_str(fixture).unwrap();
        let key = body["event_key"].clone();
        let mut links = vec![json!({"kind":"url", "url":body["url"]})];
        if let Some(comment_url) = body["comment_url"].as_str() {
            links.push(json!({"kind":"url", "url":comment_url}));
        }
        // Route the fixture through a synthetic binding in the flow's watched org.
        body["repo"] = json!(COMMENT_TIMESTAMP_REPO);
        let result = Test::successful_result(t.run_keyed_notice(
            body,
            event,
            COMMENT_TIMESTAMP_REPO,
            t.f.clock.now_ms(),
        ));
        assert_eq!(result["delivered"], 1, "{name}");
        assert_eq!(result["events"][0]["event_key"], key, "{name}");
        let write = &t.writes()[i];
        assert_eq!(write["agent"], BASAL, "{name}");
        assert_eq!(write["action"], action, "{name}");
        assert_eq!(comment_byline(write), byline, "{name}");
        assert_eq!(write["item"]["links"], json!(links), "{name}");
    }
}

#[test]
fn comment_timestamps_late_arrival_uses_github_time() {
    let t = comment_timestamp_test();
    set_clock(&t, "2026-07-01T04:08:40Z");
    let mut body = comment_timestamp_body();
    body["comment_created_at"] = json!("2026-07-01T03:38:36Z");
    body["comment_updated_at"] = body["comment_created_at"].clone();
    body["observed_at"] = json!("2026-07-01T03:39:00Z");

    assert_eq!(t.event(body.clone())["delivered"], 1);
    let expected = Some("New comment by sample-reader at 03:38Z (seen 04:08Z).");
    assert_eq!(comment_byline(&t.writes()[0]), expected);

    // A later push must keep the original comment observation time.
    set_clock(&t, "2026-07-01T04:09:00Z");
    body["action"] = json!("synchronize");
    for field in [
        "comment_author",
        "comment_url",
        "comment_created_at",
        "comment_updated_at",
    ] {
        body[field] = Value::Null;
    }
    assert_eq!(t.event(body)["delivered"], 1);
    assert_eq!(comment_byline(&t.writes()[1]), expected);
}

#[test]
fn comment_timestamps_handle_missing_malformed_and_partial_times() {
    let t = comment_timestamp_test();
    set_clock(&t, "2026-07-01T04:08:40Z");
    let fallback = "Comment by sample-reader seen at 04:08Z.";
    let cases = [
        (None, None, fallback),
        (Some("2026-07-01"), Some("2026-06-31T04:05:00Z"), fallback),
        (
            Some("2026-07-01T03:58:40Z"),
            Some("garbled"),
            "Comment by sample-reader at 03:58Z.",
        ),
        (
            None,
            Some("2026-07-01T03:58:39.999Z"),
            "Comment by sample-reader at 03:58Z (seen 04:08Z).",
        ),
        (
            Some("2026-07-01T03:58:40Z"),
            Some("2026-07-01T03:57:00Z"),
            "New comment by sample-reader at 03:58Z.",
        ),
    ];
    for (i, (created, updated, byline)) in cases.into_iter().enumerate() {
        let mut body = comment_timestamp_body();
        body["action"] = json!("edited");
        body["number"] = json!(i + 1);
        body["comment_created_at"] = json!(created);
        body["comment_updated_at"] = json!(updated);
        assert_eq!(t.event(body)["delivered"], 1, "case {i}");
        assert_eq!(comment_byline(&t.writes()[i]), Some(byline), "case {i}");
    }
}

const COMMENT_TIMESTAMP_REPO: &str = "cortexkit/fixture-lanterns";

fn comment_timestamp_test() -> Test {
    let t = Test::new();
    t.host.bindings.set(github_bindings::reply(json!({
        "generation": 1,
        "bindings": [{
            "repository": COMMENT_TIMESTAMP_REPO,
            "agent_id": BASAL,
            "app_handle_id": "fixture-lanterns-app"
        }]
    })));
    t
}

fn comment_timestamp_body() -> Value {
    let mut body = item("pull_request", "created");
    body["repo"] = json!(COMMENT_TIMESTAMP_REPO);
    body["url"] = json!(format!(
        "https://github.com/{COMMENT_TIMESTAMP_REPO}/pull/42"
    ));
    body["comment_url"] = json!(format!(
        "https://github.com/{COMMENT_TIMESTAMP_REPO}/pull/42#discussion_r8"
    ));
    body["comment_author"] = json!("sample-reader");
    body
}

fn comment_byline(write: &Value) -> Option<&str> {
    write["item"]["body"].as_str().unwrap().lines().nth(1)
}

#[test]
fn comment_excerpt_is_optional_quoted_sanitized_and_byte_capped() {
    let t = Test::new();
    set_clock(&t, "2026-07-01T10:00:00Z");
    let cases = [
        (None, "reader", "Comment by reader seen at 10:00Z.".into()),
        (
            Some(Value::Null),
            "reader",
            "Comment by reader seen at 10:00Z.".into(),
        ),
        (
            Some(json!(42)),
            "reader",
            "Comment by reader seen at 10:00Z.".into(),
        ),
        (
            Some(json!("")),
            "reader",
            "Comment by reader seen at 10:00Z.".into(),
        ),
        (
            Some(json!("I pushed the changes…")),
            "reader",
            "Comment by reader seen at 10:00Z: \"I pushed the changes…\"".into(),
        ),
        (
            Some(json!("a \"quote\"\n<and another line>\r")),
            "re<\"ad\r\ner",
            "Comment by re‹'ad  er seen at 10:00Z: \"a 'quote' ‹and another line> \"".into(),
        ),
        (
            Some(json!("🦀".repeat(100))),
            "reader",
            format!(
                "Comment by reader seen at 10:00Z: \"{}...\"",
                "🦀".repeat(69)
            ),
        ),
    ];
    for (i, (excerpt, author, line)) in cases.into_iter().enumerate() {
        let mut body = item("pull_request", "created");
        body["number"] = json!(i + 1);
        body["comment_author"] = json!(author);
        if let Some(excerpt) = excerpt {
            if excerpt.is_string() {
                body["comment_url"] = json!(format!(
                    "https://github.com/cortexkit/basal/pull/{}#issuecomment-1",
                    i + 1
                ));
            }
            body["comment_excerpt"] = excerpt;
        }
        assert_eq!(t.event(body)["delivered"], 1);
        assert_eq!(
            t.writes()[i]["item"]["body"],
            format!(
                "- cortexkit/basal PR #{} new comment observed at 10:00Z. \"Synthetic subject\"\n{line}",
                i + 1
            )
        );
    }
}

fn assert_comment_excerpt_line(excerpt: &str, expected: &str) {
    let t = Test::new();
    set_clock(&t, "2026-07-01T10:00:00Z");
    let mut body = item("pull_request", "created");
    body["comment_author"] = json!("reader");
    body["comment_url"] = json!("https://github.com/cortexkit/basal/pull/42#issuecomment-1");
    body["comment_excerpt"] = json!(excerpt);
    assert_eq!(t.event(body)["delivered"], 1);
    let writes = t.writes();
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(
        writes[0]["item"]["body"].as_str().unwrap().lines().nth(1),
        Some(expected)
    );
    assert_eq!(
        writes[0]["item"]["links"][1],
        json!({"kind":"url", "url":"https://github.com/cortexkit/basal/pull/42#issuecomment-1"})
    );
    assert_eq!(
        t.memory()["items"]["github:cortexkit/basal:pull_request:42"]["comment_count"],
        1
    );
}

#[test]
fn comment_excerpt_marker_only_has_no_quote() {
    assert_comment_excerpt_line(
        "  <!-- design-gate -->  ",
        "Comment by reader seen at 10:00Z.",
    );
}

#[test]
fn comment_excerpt_cut_marker_has_no_quote() {
    assert_comment_excerpt_line("<!-- design-gate", "Comment by reader seen at 10:00Z.");
}

#[test]
fn comment_excerpt_closed_marker_followed_by_text_is_quoted() {
    assert_comment_excerpt_line(
        "<!-- x --> Thanks",
        "Comment by reader seen at 10:00Z: \"‹!-- x --> Thanks\"",
    );
}

#[test]
fn comment_excerpt_ordinary_text_is_quoted() {
    assert_comment_excerpt_line("Thanks", "Comment by reader seen at 10:00Z: \"Thanks\"");
}

#[test]
fn many_comments_keep_six_newest_with_excerpts_under_memory_and_digest_limits() {
    let t = Test::new();
    set_clock(&t, "2026-07-01T10:00:00Z");
    let first = t.f.clock.now_ms();
    let pr_url = "https://github.com/cortexkit/basal/pull/42";
    let comment_url = |i| {
        let query = "a".repeat(if i == 18 { 50_000 } else { 3860 });
        format!("{pr_url}?{query}#issuecomment-{i}")
    };
    let excerpt = "é".repeat(140);
    for i in 0..20 {
        let mut body = item("pull_request", "updated");
        body["url"] = json!(pr_url);
        body["title"] = json!("🦀".repeat(1200));
        body["comment_author"] = json!(format!("reader-{i}"));
        body["comment_url"] = json!(comment_url(i));
        body["comment_excerpt"] = json!(excerpt);
        assert_eq!(t.event(body)["delivered"], 1);
        t.f.clock.advance(60_000);
    }

    let memory = t.memory();
    assert!(serde_json::to_vec(&memory).unwrap().len() <= 48_000);
    let history = &memory["items"]["github:cortexkit/basal:pull_request:42"];
    assert_eq!(history["comment_count"], 20);
    let comments = history["comments"].as_array().unwrap();
    assert_eq!(comments.len(), 6);
    for (comment, i) in comments.iter().zip((14..=19).rev()) {
        assert_eq!(
            *comment,
            json!({
                "author": format!("reader-{i}"),
                "time": first + 60_000 * i,
                "comment_url": if i == 18 { None } else { Some(comment_url(i)) },
                "excerpt": excerpt
            })
        );
    }

    let writes = t.writes();
    let digest = &writes[19]["item"];
    let lines = digest["body"].as_str().unwrap().lines().skip(1);
    let expected = (14..=19)
        .rev()
        .map(|i| format!("Comment by reader-{i} seen at 10:{i}Z: \"{excerpt}\""))
        .chain(["14 earlier comments.".into()])
        .collect::<Vec<_>>();
    assert_eq!(lines.collect::<Vec<_>>(), expected);
    assert_eq!(
        digest["links"],
        json!([
            {"kind":"url", "url":pr_url},
            {"kind":"url", "url":comment_url(19)}
        ])
    );
}

#[test]
fn commenter_wake_policy_leaves_echo_and_actor_suppression_in_place() {
    let t = Test::new();
    let mut body = item("pull_request", "updated");
    body["repo"] = json!("cortexkit/aft");
    for (author, expected) in [
        ("someone[BoT]", "piggyback"),
        ("UALTINOK", "piggyback"),
        ("CUBIC-dev-ai", "piggyback"),
        ("one-bot", "piggyback"),
        ("someone", "wake"),
    ] {
        body["comment_author"] = json!(author);
        body["actor_logins"] = json!([author, "another-human"]);
        let result = t.event(body.clone());
        assert_eq!(result["delivered"], 1);
        assert_eq!(result["events"][0]["would_action"], expected, "{author}");
        let writes = t.writes();
        let write = writes.last().unwrap();
        assert_eq!(write["action"], expected, "{author}");
        assert!(
            write["item"]["body"]
                .as_str()
                .unwrap()
                .contains(&format!("\nComment by {author} seen at "))
        );
    }
    body["actor_logins"] = json!(["ualtinok"]);
    assert_eq!(
        t.event(body.clone())["events"][0]["suppressed_reason"],
        "suppressed_actor_set"
    );
    body["action"] = json!("suppressed_own_echo");
    body["actor_logins"] = json!(["someone"]);
    assert_eq!(t.event(body)["events"][0]["suppressed_reason"], "own_echo");
    assert_eq!(t.writes().len(), 5);
    assert!(t.host.reactions.lock().unwrap().is_empty());
}

#[test]
fn own_bot_authored_pr_with_only_automated_activity_is_suppressed() {
    let t = Test::new();
    let mut body = item("pull_request", "synchronize");
    body["author"] = json!("NINE-BOT[bot]");
    body["actor_logins"] = json!(["dependabot[bot]"]);
    let result = t.event(body);
    assert!(t.writes().is_empty());
    assert_eq!(
        result["events"][0]["suppressed_reason"],
        "own_bot_automated"
    );
}

#[test]
fn own_bot_subject_with_human_comment_is_delivered() {
    let t = Test::new();
    let mut body = item("pull_request", "updated");
    body["author"] = json!("nine-bot[bot]");
    body["actor_logins"] = json!(["ualtinok"]);
    body["comment_author"] = json!("ualtinok");
    body["comment_url"] = json!("https://github.com/cortexkit/basal/pull/42#issuecomment-1");
    assert_eq!(t.event(body)["delivered"], 1);
    assert_eq!(t.writes()[0]["action"], "piggyback");
}

#[test]
fn sole_operator_and_all_suppressed_actors_are_dropped_case_insensitively() {
    let t = Test::new();
    for actors in [
        json!(["UALTINOK"]),
        json!(["Alfonso-AFT", "mc-ALFONSO", "nine-bot[bot]"]),
    ] {
        let mut body = item("issue", "updated");
        body["actor_logins"] = actors;
        let result = t.event(body);
        assert_eq!(
            result["events"][0]["suppressed_reason"],
            "suppressed_actor_set"
        );
    }
    assert!(t.writes().is_empty());
}

#[test]
fn an_agents_own_action_and_the_automation_it_triggers_never_wake() {
    // MC commented on its own PR, which set off a label and a design-gate
    // rerun: github-actions only acted because MC did.
    let t = Test::new();
    for (repo, actors) in [
        (
            "cortexkit/aft",
            json!(["github-actions[bot]", "one-bot[bot]"]),
        ),
        ("cortexkit/basal", json!(["GITHUB-ACTIONS", "ualtinok"])),
        (
            "cortexkit/basal",
            json!(["nine-bot", "github-actions[bot]"]),
        ),
    ] {
        let mut body = item("issue", "updated");
        body["repo"] = json!(repo);
        body["actor_logins"] = actors.clone();
        assert_eq!(
            t.event(body)["events"][0]["suppressed_reason"],
            "suppressed_actor_set",
            "{actors}"
        );
    }
    // github-actions alone, a human, or an unlisted review bot still wakes.
    for actors in [
        json!(["github-actions[bot]"]),
        json!(["github-actions[bot]", "ualtinok", "another-human"]),
        json!(["ualtinok", "coderabbitai[bot]"]),
    ] {
        let mut body = item("issue", "updated");
        body["actor_logins"] = actors.clone();
        assert_eq!(t.event(body)["delivered"], 1, "{actors}");
    }
}

#[test]
fn a_workflow_run_is_decided_by_who_started_it() {
    let t = Test::new();
    // Plexus carries the starter flat, as GitHub's user object.
    let run = |starter: Value, actors: Value| {
        let mut body = item("issue", "updated");
        body["triggering_actor"] = json!({"login": starter});
        body["actor"] = json!({"login": "someone-else"});
        body["actor_logins"] = actors;
        body
    };
    // Started by a suppressed login, and only suppressed or github-actions acted
    // (an empty set counts): an echo.
    for actors in [
        json!([]),
        json!(["github-actions[bot]"]),
        json!(["ualtinok"]),
    ] {
        let result = t.event(run(json!("ualtinok"), actors.clone()));
        assert_eq!(
            result["events"][0]["suppressed_reason"], "suppressed_actor_set",
            "{actors}"
        );
    }
    // Started by anyone else: wakes even when only the agent acted.
    let result = t.event(run(json!("another-human"), json!(["ualtinok"])));
    assert_eq!(result["delivered"], 1);
    // With no triggering_actor, the run's actor decides; a nested workflow_run,
    // when present, is the run itself.
    let mut body = item("issue", "updated");
    body["actor"] = "another-human".into();
    body["workflow_run"] = json!({"actor": "ualtinok"});
    body["actor_logins"] = json!(["github-actions[bot]"]);
    assert_eq!(
        t.event(body)["events"][0]["suppressed_reason"],
        "suppressed_actor_set"
    );
}

#[test]
fn magic_context_issues_are_delivered_again_after_its_lockdown() {
    let t = Test::new();
    let mut opened = item("issue", "opened");
    opened["repo"] = json!("cortexkit/magic-context");
    assert_eq!(t.event(opened)["delivered"], 1);
}

#[test]
fn operator_plus_another_human_is_delivered() {
    let t = Test::new();
    let mut body = item("issue", "updated");
    body["actor_logins"] = json!(["ualtinok", "another-human"]);
    assert_eq!(t.event(body)["delivered"], 1);
    assert_eq!(t.writes().len(), 1);
}

#[test]
fn project_actor_set_is_scoped_and_combined_with_operator_and_own_bot() {
    let t = Test::new();
    let mut body = item("issue", "updated");
    body["repo"] = json!("cortexkit/aft");
    body["actor_logins"] = json!(["CUBIC-dev-ai", "GREPTILE-apps", "ualtinok", "one-bot[bot]"]);
    assert_eq!(
        t.event(body.clone())["events"][0]["suppressed_reason"],
        "suppressed_actor_set"
    );
    body["actor_logins"] = json!(["cubic-dev-ai", "another-human"]);
    assert_eq!(t.event(body.clone())["delivered"], 1);
    body["repo"] = json!("cortexkit/basal");
    body["actor_logins"] = json!(["cubic-dev-ai"]);
    assert_eq!(t.event(body)["delivered"], 1);
}

#[test]
fn closed_or_merged_pr_with_reliably_empty_actors_is_dropped() {
    let t = Test::new();
    for merged in [false, true] {
        let mut body = item("pull_request", "closed");
        body["state"] = json!("closed");
        body["merged"] = json!(merged);
        body["actor_logins"] = json!([]);
        assert_eq!(
            t.event(body)["events"][0]["suppressed_reason"],
            "closed_pr_empty_actors"
        );
    }
    assert!(t.writes().is_empty());
}

#[test]
fn empty_and_unknown_actor_sets_never_match_the_suppression_set() {
    let t = Test::new();
    for actors in [json!([]), Value::Null] {
        let mut body = item("issue", "updated");
        body["actor_unknown"] = if actors.is_null() {
            json!({"reason":"enrichment_unavailable"})
        } else {
            Value::Null
        };
        body["actor_logins"] = actors;
        assert_eq!(t.event(body)["delivered"], 1);
    }
    let mut body = item("pull_request", "closed");
    body["state"] = json!("closed");
    body["actor_logins"] = Value::Null;
    body["actor_unknown"] = json!({"reason":"enrichment_unavailable"});
    assert_eq!(t.event(body)["delivered"], 1);
}

#[test]
fn reopened_pr_forces_open_before_empty_actor_check() {
    let t = Test::new();
    let mut body = item("pull_request", "reopened");
    body["state"] = json!("closed");
    body["actor_logins"] = json!([]);
    assert_eq!(t.event(body)["delivered"], 1);
    assert_eq!(t.writes()[0]["item"]["data"]["state"], "open");
    assert!(
        t.writes()[0]["item"]["body"]
            .as_str()
            .unwrap()
            .contains("reopened observed at")
    );
}

#[test]
fn unmapped_repo_is_counted_without_a_delivery() {
    let t = Test::new();
    let mut body = item("issue", "opened");
    body["repo"] = json!("cortexkit/unmapped");
    let result = t.event(body);
    assert_eq!(result["unmapped"], 1);
    assert_eq!(result["events"][0]["would_owner"], Value::Null);
    assert_eq!(result["events"][0]["suppressed_reason"], "unmapped_repo");
    assert_eq!(t.memory()["unmapped"], 1);
    assert!(t.writes().is_empty());
}

#[test]
fn bot_bindings_use_each_owners_login_and_missing_slugs_disable_only_bot_rule() {
    let t = Test::new();
    for (repo, bot) in [
        ("cortexkit/sample-01", "two-bot[bot]"),
        ("cortexkit/aft", "one-bot[bot]"),
    ] {
        let mut body = item("pull_request", "updated");
        body["repo"] = json!(repo);
        body["author"] = json!(bot);
        assert_eq!(
            t.event(body)["events"][0]["suppressed_reason"],
            "own_bot_automated"
        );
    }
    for (repo, owner) in [
        ("cortexkit/sample-21", "agent_0000000000000a21"),
        ("cortexkit/sample-15", "agent_0000000000000016"),
    ] {
        let mut body = item("pull_request", "updated");
        body["repo"] = json!(repo);
        body["author"] = json!("unrelated-bot[bot]");
        body["actor_logins"] = json!(["unrelated-bot[bot]"]);
        assert_eq!(t.event(body.clone())["events"][0]["would_owner"], owner);
        body["actor_logins"] = json!(["ualtinok"]);
        assert_eq!(
            t.event(body)["events"][0]["suppressed_reason"],
            "suppressed_actor_set"
        );
    }
    assert_eq!(t.writes().len(), 2);
}

#[test]
fn human_filer_is_not_a_commenter_and_bot_comments_do_not_bypass_authorship() {
    let t = Test::new();
    let mut body = item("pull_request", "updated");
    body["actor_logins"] = json!(["nine-bot[bot]"]);
    assert_eq!(
        t.event(body.clone())["events"][0]["suppressed_reason"],
        "suppressed_actor_set"
    );
    body["author"] = json!("nine-bot[bot]");
    body["actor_logins"] = json!(["another-human"]);
    assert_eq!(
        t.event(body.clone())["events"][0]["suppressed_reason"],
        "own_bot_automated"
    );
    body["comment_author"] = json!("someone[BoT]");
    body["comment_url"] = json!("https://github.com/cortexkit/basal/pull/42#issuecomment-2");
    assert_eq!(
        t.event(body)["events"][0]["suppressed_reason"],
        "own_bot_automated"
    );
    assert!(t.writes().is_empty());
}

#[test]
fn observation_times_cap_at_six_and_count_overflow_without_old_titles() {
    let t = Test::new();
    t.f.clock.set(
        "2026-07-01T10:00:00Z"
            .parse::<jiff::Timestamp>()
            .unwrap()
            .as_millisecond(),
    );
    for i in 0..9 {
        let mut body = item("issue", "updated");
        body["title"] = json!(format!("Synthetic observation {i}"));
        t.event(body);
        t.f.clock.advance(60_000);
    }
    assert_eq!(t.host.items.lock().unwrap().len(), 1);
    let last = t.writes().pop().unwrap();
    assert_eq!(
        last["item"]["body"],
        "- cortexkit/basal Issue #42 updated at 10:00Z, 10:01Z, 10:02Z, 10:03Z, 10:04Z, 10:05Z and 3 more: \"Synthetic observation 8\""
    );
    assert_eq!(last["item"]["data"]["overflow"], 3);
    assert_eq!(
        last["item"]["data"]["observation_times"]
            .as_array()
            .unwrap()
            .len(),
        6
    );
}

#[test]
fn modeled_debounce_rolls_caps_and_restarts_after_due_in_kv_and_data() {
    let t = Test::new();
    let first = t.f.clock.now_ms();
    for (minutes, due_minutes) in [(0, 30), (20, 50), (40, 60), (59, 60), (61, 91)] {
        t.f.clock.set(first + minutes * 60_000);
        let result = t.event(item("issue", "updated"));
        let data = t.writes().pop().unwrap()["item"]["data"].clone();
        assert_eq!(data["due_ms"], first + due_minutes * 60_000);
        assert_eq!(data["latest_ms"], first + minutes * 60_000);
        assert_eq!(
            data["first_seen_ms"],
            if minutes == 61 {
                first + 61 * 60_000
            } else {
                first
            }
        );
        for key in ["first_seen_ms", "latest_ms", "due_ms"] {
            assert_eq!(
                data[key],
                t.memory()["items"]["github:cortexkit/basal:issue:42"][key]
            );
            assert_eq!(result["events"][0][key], data[key]);
        }
    }
    assert_eq!(
        t.writes().len(),
        5,
        "debounce is modeled, not a delayed shadow write"
    );
}

#[test]
fn opened_pr_bypasses_debounce_and_first_update_starts_its_own_window() {
    let t = Test::new();
    let first = t.f.clock.now_ms();
    let opened = t.event(item("pull_request", "opened"));
    assert_eq!(opened["events"][0]["would_action"], "wake");
    assert_eq!(opened["events"][0]["due_ms"], first);
    t.f.clock.advance(5 * 60_000);
    let update = t.event(item("pull_request", "updated"));
    assert_eq!(update["events"][0]["first_seen_ms"], first + 5 * 60_000);
    assert_eq!(update["events"][0]["due_ms"], first + 35 * 60_000);
    assert!(opened.get("reaction").is_none());
    assert!(t.host.reactions.lock().unwrap().is_empty());
}

#[test]
fn rendering_sanitizes_vendor_text_and_allowlists_action_words() {
    let t = Test::new();
    let mut body = item("issue", "<wake>\r\n- forged action");
    body["title"] = json!("<tag> \"quoted\" 'apostrophe'\r\n- forged title");
    t.event(body);
    let rendered = t.writes()[0]["item"]["body"].as_str().unwrap().to_owned();
    assert!(rendered.contains("Issue #42 update observed at"));
    assert!(rendered.ends_with("\"‹tag> 'quoted' 'apostrophe'  - forged title\""));
    assert!(!rendered.contains(['<', '\r', '\n']));
    assert_eq!(rendered.matches('"').count(), 2);
    for (action, word) in [
        ("created", "new comment"),
        ("edited", "edit"),
        ("closed", "closed"),
        ("reopened", "reopened"),
        ("constructor", "update"),
    ] {
        let mut body = item("issue", action);
        body["number"] = json!(100 + t.writes().len());
        t.event(body);
        assert!(
            t.writes().last().unwrap()["item"]["body"]
                .as_str()
                .unwrap()
                .contains(&format!(" {word} observed at"))
        );
    }
}

#[test]
fn long_multibyte_titles_and_urls_fit_all_core_digest_limits() {
    let t = Test::new();
    let mut body = item("issue", "opened");
    body["title"] = json!("🦀é\"\n<".repeat(4_000));
    body["url"] = json!(format!(
        "https://github.com/cortexkit/basal/issues/42?{}",
        "x".repeat(20_000)
    ));
    assert_eq!(t.event(body)["delivered"], 1);
    let item = &t.writes()[0]["item"];
    assert!(item["body"].as_str().unwrap().ends_with("...\""));
    assert!(item["body"].as_str().unwrap().len() > 4000);
    assert!(
        item["data"]["truncated"]["observed.summary"]["original_bytes"]
            .as_u64()
            .unwrap()
            > 8192
    );
    assert!(item["links"].as_array().unwrap().is_empty());
    assert!(serde_json::to_vec(&t.memory()).unwrap().len() <= 48000);
}

#[test]
fn distinct_repo_kind_and_number_each_get_a_distinct_replacement_key() {
    let t = Test::new();
    t.event(item("issue", "updated"));
    t.event(item("pull_request", "updated"));
    let mut body = item("issue", "updated");
    body["number"] = json!(43);
    t.event(body.clone());
    body["repo"] = json!("cortexkit/plexus");
    t.event(body);
    assert_eq!(t.host.items.lock().unwrap().len(), 4);
    assert_eq!(t.memory()["items"].as_object().unwrap().len(), 4);
    // Each repository's item goes to that repository's owner.
    let agents: Vec<_> = t.writes().iter().map(|w| w["agent"].clone()).collect();
    assert_eq!(agents, [BASAL, BASAL, BASAL, PLEX]);
}

#[test]
fn identity_is_required_but_kind_and_action_have_no_whitelist() {
    let t = Test::new();
    for field in ["kind", "number"] {
        let mut body = item("issue", "opened");
        body[field] = Value::Null;
        assert_eq!(
            t.notice(body, EVENTS[0], "cortexkit/basal")["events"][0]["suppressed_reason"],
            "missing_identity"
        );
    }
    let mut body = item("discussion", "unknown-action");
    body["number"] = json!(0);
    assert_eq!(t.event(body)["delivered"], 1);
    assert_eq!(t.writes()[0]["action"], "piggyback");
    let mut body = item("issue", "suppressed_own_echo");
    assert_eq!(
        t.event(body.clone())["events"][0]["suppressed_reason"],
        "own_echo"
    );
    body["repo"] = Value::Null;
    t.notice(body, EVENTS[0], "cortexkit/basal");
    assert_eq!(t.writes().len(), 1);
}

#[test]
fn stale_drops_are_visible_and_six_hour_boundary_and_unknown_times_deliver() {
    let t = Test::new();
    t.f.clock.set(
        "2026-10-16T12:00:00Z"
            .parse::<jiff::Timestamp>()
            .unwrap()
            .as_millisecond(),
    );
    for field in ["completed_at", "updated_at"] {
        let mut body = item("issue", "updated");
        body[field] = json!("2026-10-16T05:59:59Z");
        let result = t.event(body);
        assert_eq!(result["events"][0]["suppressed_reason"], "stale");
        assert_eq!(result["events"][0]["would_owner"], BASAL);
        assert_eq!(result["delivered"], 0);
    }
    let mut body = item("issue", "updated");
    body["updated_at"] = json!("2026-10-16T06:00:00Z");
    assert_eq!(t.event(body)["delivered"], 1);
    assert_eq!(t.event(item("issue", "updated"))["delivered"], 1);
}

fn set_clock(t: &Test, at: &str) {
    t.f.clock
        .set(at.parse::<jiff::Timestamp>().unwrap().as_millisecond());
}

/// Built from a real outage: an issue was opened and stored by Plexus at
/// 02:28:14Z, but the event bus only published it at 08:49:42Z. Plexus saw it
/// within the six-hour window, so the publish delay must not make it stale.
#[test]
fn item_observed_promptly_is_delivered_after_a_long_publish_delay() {
    let t = Test::new();
    set_clock(&t, "2026-10-25T08:49:42Z");
    let mut body = item("issue", "opened");
    body["updated_at"] = json!("2026-10-25T02:28:14Z");
    body["observed_at"] = json!("2026-10-25T02:28:14.000Z");
    let result = t.event(body);
    assert_eq!(result["events"][0]["suppressed_reason"], Value::Null);
    assert_eq!(result["delivered"], 1);
}

/// A rescan: Plexus first stored the item more than six hours after it
/// happened. It stays stale even though the run is only moments later.
#[test]
fn item_observed_long_after_its_activity_is_stale_even_when_published_promptly() {
    let t = Test::new();
    set_clock(&t, "2026-10-25T12:00:05Z");
    for field in ["completed_at", "updated_at"] {
        let mut body = item("issue", "updated");
        body[field] = json!("2026-10-25T05:59:59Z");
        body["observed_at"] = json!("2026-10-25T12:00:00.000Z");
        let result = t.event(body);
        assert_eq!(result["events"][0]["suppressed_reason"], "stale");
        assert_eq!(result["delivered"], 0);
    }
}

/// Exactly six hours between activity and first observation is not stale;
/// one millisecond more is. The run clock is well past both.
#[test]
fn observed_six_hour_boundary_delivers_and_one_millisecond_more_is_stale() {
    let t = Test::new();
    set_clock(&t, "2026-10-25T13:00:00Z");
    let mut body = item("issue", "updated");
    body["updated_at"] = json!("2026-10-25T06:00:00Z");
    body["observed_at"] = json!("2026-10-25T12:00:00.000Z");
    assert_eq!(t.event(body)["delivered"], 1);
    let mut body = item("issue", "updated");
    body["updated_at"] = json!("2026-10-25T06:00:00Z");
    body["observed_at"] = json!("2026-10-25T12:00:00.001Z");
    assert_eq!(t.event(body)["events"][0]["suppressed_reason"], "stale");
}

/// Bodies Plexus stored before it added observed_at, or with an unreadable
/// one, keep measuring age against the run's clock.
#[test]
fn missing_or_unparseable_observed_at_measures_age_at_run_time() {
    let t = Test::new();
    set_clock(&t, "2026-10-25T12:00:00Z");
    for observed in [None, Some(json!("not a time")), Some(json!(null))] {
        let mut stale = item("issue", "updated");
        stale["updated_at"] = json!("2026-10-25T05:59:59Z");
        let mut fresh = item("issue", "updated");
        fresh["updated_at"] = json!("2026-10-25T11:00:00Z");
        if let Some(observed) = observed {
            stale["observed_at"] = observed.clone();
            fresh["observed_at"] = observed;
        }
        assert_eq!(t.event(stale)["events"][0]["suppressed_reason"], "stale");
        assert_eq!(t.event(fresh)["delivered"], 1);
    }
}

#[test]
fn verified_repo_is_rechecked_independently_of_notice_headers() {
    let t = Test::new();
    let mut body = item("issue", "opened");
    body["repo"] = json!("elsewhere/not-cortexkit");
    t.notice(body, EVENTS[0], "cortexkit/basal");
    assert!(t.writes().is_empty());
}

#[test]
fn release_uses_a_tag_identity_and_is_a_piggyback_update() {
    let t = Test::new();
    for tag_field in ["tag_name", "tag"] {
        let mut body = json!({"repo":"cortexkit/basal", "kind":"release", "action":"published",
            "name":"Synthetic release", "url":"https://github.com/cortexkit/basal/releases/tag/v1",
            "updated_at":null, "author":"someone", "actor_logins":["someone"], "actor_unknown":null});
        body[tag_field] = json!("v1");
        let result = t.event(body);
        assert_eq!(result["events"][0]["number"], "v1");
        assert_eq!(result["events"][0]["kind"], "release");
        assert_eq!(result["events"][0]["would_action"], "piggyback");
    }
    assert_eq!(t.host.items.lock().unwrap().len(), 1);
    assert_eq!(
        t.writes()[0]["replace_key"],
        "github:cortexkit/basal:release:v1"
    );
}

#[test]
fn utc_clock_covers_2026_dst_transitions() {
    let t = Test::new();
    for (timestamp, expected) in [
        ("2026-03-29T00:59:00Z", "00:59Z"),
        ("2026-03-29T01:00:00Z", "01:00Z"),
        ("2026-10-25T00:59:00Z", "00:59Z"),
        ("2026-10-25T01:00:00Z", "01:00Z"),
    ] {
        let now = timestamp
            .parse::<jiff::Timestamp>()
            .unwrap()
            .as_millisecond();
        let mut body = item("issue", "opened");
        body["number"] = json!(100 + t.writes().len());
        t.notice_with_clock(body, EVENTS[0], "cortexkit/basal", now);
        assert!(
            t.writes().last().unwrap()["item"]["body"]
                .as_str()
                .unwrap()
                .contains(&format!("observed at {expected}.")),
            "{timestamp}"
        );
    }
}

fn assert_utc_digest_time(timestamp: &str) {
    let t = Test::new();
    set_clock(&t, timestamp);
    let mut body = item("issue", "created");
    body["comment_author"] = json!("reader");
    t.event(body);
    assert_eq!(
        t.writes()[0]["item"]["body"],
        "- cortexkit/basal Issue #42 new comment observed at 10:15Z. \"Synthetic subject\"\nComment by reader seen at 10:15Z."
    );
}

#[test]
fn utc_clock_summer_matches_timestamp() {
    assert_utc_digest_time("2026-07-01T10:15:23Z");
}

#[test]
fn utc_clock_winter_matches_timestamp() {
    assert_utc_digest_time("2026-12-01T10:15:23Z");
}
