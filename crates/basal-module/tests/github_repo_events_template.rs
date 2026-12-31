//! Exercise the template through notice admission, body resolution and the worker.
mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use basal_core::{NoHooks, RunState};
use basal_host::consent::CardDecision;
use basal_host::mock::MockHost;
use basal_host::{
    CallClass, CallRequest, CompletionSink, Dispatched, EventBody, EventDecl, EventOrigin, Host,
    HostOutcome, InstallStatus, MockCatalog, MockConsent, OpDecl, OpKind, TransportError,
};
use basal_module::{caller::Caller, module::Hosts};
use basal_proto::{CallKind, JsonText};
use common::{Fixture, Options, agent, fixture};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const TEMPLATE: &str = "github-repo-events";
const VERSION: u32 = 10;
const MANIFEST: &str = include_str!("../../../templates/github-repo-events/manifest.json");
const SCRIPT: &str = include_str!("../../../templates/github-repo-events/flow.js");
const GLOBAL_MANIFEST: &str = include_str!("../../../flows/github-events/manifest.json");
const GLOBAL_SCRIPT: &str = include_str!("../../../flows/github-events/flow.js");
const OWNER: &str = "agent_0123456789abcdef";
const REPO: &str = "fixture-org/lanterns";
const FLEET_REPO: &str = "cortexkit/basal";
const ISSUE: &str = "github_issue_changed";
const PR: &str = "github_pr_changed";
const RELEASE: &str = "github_release_published";
const ISSUE_SAMPLE: &str =
    include_str!("../../../test-vectors/github-comment-excerpt-v1/issue-comment.json");
const PR_SAMPLE: &str =
    include_str!("../../../test-vectors/github-comment-excerpt-v1/pr-comment.json");
const COVERED: &str =
    include_str!("../../../test-vectors/github-repository-coverage-v1/covered.json");

fn sha256(bytes: &str) -> String {
    format!("{:x}", Sha256::digest(bytes.as_bytes()))
}

struct GithubHost {
    mock: MockHost,
    bodies: Mutex<BTreeMap<String, String>>,
    global: bool,
    /// What Plexus answers when the template asks about the repository.
    coverage: HostOutcome,
    coverage_requests: Mutex<Vec<Value>>,
}

impl Host for GithubHost {
    fn supports_core_capability(&self, capability: &str) -> bool {
        capability == basal_host::core_host::FLOW_DIGEST_REPLACE_KEY_V1
    }

    fn classify(&self, kind: &CallKind) -> CallClass {
        self.mock.classify(kind)
    }

    fn dispatch(&self, request: &CallRequest) -> Result<Dispatched, TransportError> {
        let args: Value = serde_json::from_str(request.args.as_str()).unwrap();
        let reply = match &request.kind {
            CallKind::Op { module, op } if module == "plexus" && op == "events_get" => {
                assert_eq!(args["version"], 2);
                let bodies = self.bodies.lock().unwrap();
                let body = &bodies[args["event_key"].as_str().unwrap()];
                json!({"body":body, "digest":sha256(body), "event_key":args["event_key"],
                    "event_name":args["event_name"]})
            }
            CallKind::Op { module, op }
                if self.global && module == "plexus" && op == "github_read" =>
            {
                assert_eq!(args, json!({"action":"github.bindings.list"}));
                json!({"result":{"generation":1,"bindings":[{
                    "repository":FLEET_REPO,"agent_id":OWNER,"app_handle_id":"basal-alfonso"
                }]}})
            }
            CallKind::Op { module, op } if module == "plexus" && op == "github_read" => {
                self.coverage_requests.lock().unwrap().push(args);
                return Ok(Dispatched::Completed(self.coverage.clone()));
            }
            CallKind::OpFor { module, op }
                if self.global && module == "plexus" && op == "github_react" =>
            {
                json!({"ok":true})
            }
            CallKind::Op { .. } | CallKind::OpFor { .. } => {
                panic!("unexpected operation: {request:?}")
            }
            _ => return self.mock.dispatch(request),
        };
        Ok(Dispatched::Completed(HostOutcome::fulfilled(
            JsonText::new(reply.to_string()).unwrap(),
        )))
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
    flow_id: String,
}

impl Test {
    fn new(repo: &str, global: bool) -> Self {
        let covered = recorded(sample(COVERED)["reply"].clone());
        let t = Self::with_coverage(repo, global, covered);
        assert!(t.writes().is_empty(), "a covered repository needs no word");
        t
    }

    /// Creates the instance, lets its creation run ask about the repository
    /// and get `coverage`, and checks that the run succeeds.
    fn with_coverage(repo: &str, global: bool, coverage: HostOutcome) -> Self {
        Self::start(repo, global, coverage, Some("365d"))
    }

    fn start(repo: &str, global: bool, coverage: HostOutcome, duration: Option<&str>) -> Self {
        let host = Arc::new(GithubHost {
            mock: MockHost::default(),
            bodies: Mutex::default(),
            global,
            coverage,
            coverage_requests: Mutex::default(),
        });
        let catalog = MockCatalog::standard();
        catalog.add_agent(OWNER);
        catalog.set_flow_capable("plexus", true);
        let mut ops = vec![
            ("events_get", OpKind::Query),
            ("github_read", OpKind::Query),
        ];
        if global {
            ops.push(("github_react", OpKind::Mutate));
            catalog.set_emits_events("plexus", "github_react", Some(false));
        }
        for (op, kind) in ops {
            catalog.set_op(
                "plexus",
                op,
                OpDecl {
                    kind: Some(kind),
                    cause_echo: false,
                    shell_capable: false,
                },
            );
        }
        for name in [ISSUE, PR, RELEASE] {
            catalog.set_event(
                "plexus",
                name,
                2,
                EventDecl {
                    headers: ["kind", "repo"].map(str::to_owned).into(),
                    origin: EventOrigin::External,
                    body: EventBody::Resolved {
                        resolve_op: "events_get".into(),
                    },
                },
            );
        }
        let consent = MockConsent::new();
        let f = fixture(
            TEMPLATE,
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
        f.clock.set(
            "2026-08-20T12:02:03.456Z"
                .parse::<jiff::Timestamp>()
                .unwrap()
                .as_millisecond(),
        );
        let flow_id = if global {
            assert_eq!(repo, FLEET_REPO);
            basal_core::test_support::seed_stored_version(
                &f.module.rt,
                GLOBAL_SCRIPT,
                GLOBAL_MANIFEST,
                false,
            )
            .unwrap();
            "github-events".into()
        } else {
            let registered = f
                .module
                .handle(
                    &Caller::Operator,
                    "package.register",
                    json!({"manifest":MANIFEST,"script":SCRIPT}),
                )
                .unwrap();
            assert_eq!(registered["package"], TEMPLATE);
            let stored = f.module.rt.get_package(TEMPLATE, VERSION).unwrap();
            assert_eq!(stored["manifest"], MANIFEST);
            assert_eq!(stored["script"], SCRIPT);
            assert_eq!(registered["outcome"], "card_raised");
            assert!(consent.decide(
                registered["card_id"].as_str().unwrap(),
                CardDecision::Approve,
                "operator",
            ));
            assert!(consent.undelivered().is_empty(), "the decision was applied");
            let instance = if let Some(duration) = duration {
                f.module.handle(&agent(OWNER), "flow.instantiate",
                    json!({"template":TEMPLATE,"version":VERSION,"params":{"repo":repo},"expires_in":duration})).unwrap()
            } else {
                use basal_core::packages::InstanceMaker;
                use basal_core::templates::InstanceLifetimeRequest;
                let (instance, _) = f
                    .module
                    .rt
                    .instantiate_selected_with_lifetime(
                        TEMPLATE,
                        Some(VERSION),
                        OWNER,
                        &json!({"repo":repo}),
                        InstanceLifetimeRequest::Omitted {
                            without_end_capability: Some(true),
                        },
                        InstanceMaker::Agent { agent_id: OWNER },
                    )
                    .unwrap();
                assert_eq!(instance.get("expires_at"), Some(&Value::Null));
                instance
            };
            assert_eq!(instance["agent_id"], OWNER);
            assert_eq!(instance["params"], json!({"repo":repo}));
            instance["flow_id"].as_str().unwrap().into()
        };
        let t = Self { f, host, flow_id };
        if !global {
            t.finish_run();
            assert_eq!(
                *t.host.coverage_requests.lock().unwrap(),
                [json!({"action":"github.repository.coverage","repository":repo})]
            );
        }
        t
    }

    fn admit(&self, name: &str, repo: &str, body: Value) -> usize {
        self.admit_late(name, repo, body, 0)
    }

    /// Admits a notice that was announced `age_ms` ago.
    fn admit_late(&self, name: &str, repo: &str, body: Value, age_ms: i64) -> usize {
        let mut bodies = self.host.bodies.lock().unwrap();
        let key = body["event_key"]
            .as_str()
            .map_or_else(|| format!("{:064x}", bodies.len() + 1), str::to_owned);
        let bytes = body.to_string();
        let digest = sha256(&bytes);
        assert!(bodies.insert(key.clone(), bytes).is_none());
        drop(bodies);
        self.host.mock.set_clock(self.f.clock.now_ms() as f64);
        self.f
            .module
            .rt
            .admit_events(&[basal_core::events::Notice {
                published_at_ms: self.f.clock.now_ms() - age_ms,
                subject: format!("ck.account.event.plexus.{name}.v2"),
                event_key: key,
                digest,
                headers: [("kind".into(), name.into()), ("repo".into(), repo.into())].into(),
            }])
            .unwrap()
            .admitted
    }

    fn run(&self, name: &str, repo: &str, body: Value) {
        assert_eq!(self.admit(name, repo, body), 1);
        self.finish_run();
        self.f.clock.advance(60_000);
    }

    fn finish_run(&self) {
        let runs = self.f.module.rt.startable().unwrap();
        assert_eq!(runs.len(), 1, "{runs:?}");
        let run_id = &runs[0].0;
        self.f.module.engine.run_until_idle(100).unwrap();
        let run = self.f.module.rt.run(run_id).unwrap();
        assert_eq!(run.flow_id, self.flow_id);
        assert_eq!(run.state, RunState::Succeeded, "{run:#?}");
    }

    fn writes(&self) -> Vec<Value> {
        self.host
            .mock
            .effects()
            .iter()
            .filter(|effect| effect.op == "sink.digest")
            .map(|effect| serde_json::from_str(&effect.args).unwrap())
            .collect()
    }
}

fn sample(fixture: &str) -> Value {
    serde_json::from_str(fixture).unwrap()
}

fn recorded(reply: Value) -> HostOutcome {
    HostOutcome::fulfilled(JsonText::new(reply.to_string()).unwrap())
}

fn coverage_file(file: &str) -> String {
    std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/github-repository-coverage-v1")
            .join(file),
    )
    .unwrap()
}

fn opened(fixture: &str) -> Value {
    let mut body = sample(fixture);
    body["action"] = json!("opened");
    for field in [
        "comment_author",
        "comment_excerpt",
        "comment_url",
        "event_key",
    ] {
        body[field] = Value::Null;
    }
    body
}

fn release() -> Value {
    json!({"repo": REPO, "kind": "release", "action": "published", "tag": "v1",
        "name": "Lanterns v1", "url": "https://github.com/fixture-org/lanterns/releases/tag/v1"})
}

#[test]
fn release_notices_show_the_tag_and_optional_name_in_both_digests() {
    for global in [false, true] {
        let t = Test::new(FLEET_REPO, global);
        for (index, (name, suffix)) in [
            (json!("Lanterns v1"), ": Lanterns v1"),
            (Value::Null, ""),
            (json!(""), ""),
            (json!("  \n "), ""),
            (json!(" A\n\"B\" <C> "), ": A 'B' ‹C>"),
        ]
        .into_iter()
        .enumerate()
        {
            let mut body = release();
            body["repo"] = json!(FLEET_REPO);
            body["name"] = name;
            t.run(RELEASE, FLEET_REPO, body.clone());
            let writes = t.writes();
            assert_eq!(writes.len(), index + 1);
            let write = &writes[index];
            assert_eq!(write["item"]["title"], format!("{FLEET_REPO} release v1"));
            assert_eq!(
                write["item"]["body"],
                format!("- {FLEET_REPO} published v1{suffix}")
            );
            assert_eq!(write["item"]["links"][0]["url"], body["url"]);
            assert_eq!(write["action"], "piggyback");
            assert_eq!(
                write["replace_key"],
                format!("github:{FLEET_REPO}:release:v1")
            );
        }
    }
}

#[test]
fn registers_and_instantiates_with_only_read_grants() {
    let t = Test::new(REPO, false);
    assert!(t.flow_id.starts_with("github-repo-events_"));
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    assert_eq!(
        manifest["template"],
        json!({"max_per_agent":100,"max_lifetime":"until_stopped"})
    );
    assert_eq!(
        manifest["ops"],
        json!([{"module":"plexus","op":"events_get"}, {"module":"plexus","op":"github_read"}])
    );
    assert_eq!(manifest["trigger"]["on_create"], true);
    assert_eq!(
        manifest["sinks"],
        json!([{"agent":"$self","digest_max":"wake"}])
    );
    assert_eq!(
        manifest["params"],
        json!({"repo":{"type":"string","max_bytes":200,"title":"Repository"}})
    );
    assert_eq!(
        manifest["trigger"]["events"],
        json!([ISSUE, PR, RELEASE].map(|name| json!({
            "module":"plexus","name":name,"version":2,"match":{"repo":"$params.repo"},
            "max_age":"7d"
        })))
    );
}

#[test]
fn coverage_samples_match_their_checksums() {
    let sums = coverage_file("SHA256SUMS");
    assert_eq!(sums.lines().count(), 9);
    for line in sums.lines() {
        let (digest, file) = line.split_once("  ").unwrap();
        assert_eq!(sha256(&coverage_file(file)), digest, "{file}");
    }
}

#[test]
fn creation_wakes_the_agent_once_with_the_reason_no_notices_come() {
    for (file, title, text) in [
        (
            "not-your-project.json",
            "No notices for example-org/alpha.",
            "No notices will come for \"example-org/alpha.\". It's in none of your projects, and your GitHub bot isn't connected to it. Check the name. If it's wrong, end this automation and start it with the right one.",
        ),
        (
            "several-projects.json",
            "No notices for example-org/alpha",
            "No notices will come for \"example-org/alpha\". It belongs to more than one project on this computer, so no Fonso gets its notices.",
        ),
        (
            "repository-not-readable.json",
            "No notices for example-org/alpha",
            "No notices will come for \"example-org/alpha\". The GitHub sign-in on this computer can't read it.",
        ),
        (
            "no-github-sign-in.json",
            "No notices for example-org/alpha yet",
            "No notices come for \"example-org/alpha\" yet, because this computer has no GitHub sign-in. They start by themselves once there is one, so leave this automation running.",
        ),
        (
            "repository-not-chosen.json",
            "No notices for example-org/alpha yet",
            "No notices come for \"example-org/alpha\" yet, because CortexKit's GitHub app may not see it. They start by themselves once the person chooses this repository for the app on GitHub, so tell them and leave this automation running.",
        ),
        (
            "not-watched-yet.json",
            "No notices for example-org/beta yet",
            "No notices come for \"example-org/beta\" yet, because Service Connections isn't watching it at the moment. They start by themselves when it does, so leave this automation running.",
        ),
    ] {
        let sample = sample(&coverage_file(file));
        assert_eq!(sample["request"]["name"], "github_read", "{file}");
        let arguments = &sample["request"]["arguments"];
        let repo = arguments["repository"].as_str().unwrap();
        let t = Test::with_coverage(repo, false, recorded(sample["reply"].clone()));
        assert_eq!(
            t.host.coverage_requests.lock().unwrap()[0],
            *arguments,
            "{file}"
        );
        let writes = t.writes();
        assert_eq!(writes.len(), 1, "{file}: {writes:?}");
        assert_eq!(writes[0]["agent"], OWNER, "{file}");
        assert_eq!(writes[0]["action"], "wake", "{file}");
        assert_eq!(writes[0]["item"]["title"], title, "{file}");
        assert_eq!(writes[0]["item"]["body"], text, "{file}");

        // The instance goes on: a notice that does come is delivered, without
        // asking about the repository again.
        let mut issue = opened(ISSUE_SAMPLE);
        issue["repo"] = json!(repo);
        t.run(ISSUE, repo, issue);
        assert_eq!(t.writes().len(), 2, "{file}");
        assert_eq!(t.host.coverage_requests.lock().unwrap().len(), 1, "{file}");
    }
}

#[test]
fn creation_reports_only_that_the_github_connection_ended() {
    let repo = "example-org/alpha";
    let reason = "github_account_disconnected";
    let mut result = json!({"covered":false,"reason":reason,"account":"example-org"});
    for detail in [
        "admin_left",
        "app_removed",
        "moved",
        "disconnected",
        "future",
    ] {
        result["disconnected"] = json!(detail);
        check_disconnected(repo, &result);
    }
    result.as_object_mut().unwrap().remove("disconnected");
    result.as_object_mut().unwrap().remove("account");
    check_disconnected(repo, &result);
    result["account"] = json!({"name":"private"});
    check_disconnected(repo, &result);

    result["covered"] = json!(true);
    let t = Test::with_coverage(repo, false, recorded(json!({"result":result})));
    assert!(t.writes().is_empty());
}

fn check_disconnected(repo: &str, result: &Value) {
    let t = Test::with_coverage(repo, false, recorded(json!({"result":result})));
    let writes = t.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(
        writes[0]["item"],
        json!({
            "title": format!("No notices for {repo}"),
            "body": format!("No notices will come for \"{repo}\". CortexKit's GitHub app is no longer connected to the account that owns this repository."),
            "data": {"repo":repo,"reason":"github_account_disconnected","observed":{}},
            "links": []
        })
    );
}

#[test]
fn creation_without_an_end_warns_once_and_keeps_listening() {
    let vector = sample(&coverage_file("not-your-project.json"));
    let repo = vector["request"]["arguments"]["repository"]
        .as_str()
        .unwrap();
    let t = Test::start(repo, false, recorded(vector["reply"].clone()), None);
    let writes = t.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(writes[0]["item"]["title"], format!("No notices for {repo}"));
    let mut issue = opened(ISSUE_SAMPLE);
    issue["repo"] = json!(repo);
    t.run(ISSUE, repo, issue);
    assert_eq!(t.writes().len(), 2);
    assert_eq!(t.host.coverage_requests.lock().unwrap().len(), 1);
}

#[test]
fn creation_cleans_and_shortens_an_unknown_reason() {
    let long = "x".repeat(200);
    let cut = format!("{}...", "x".repeat(125));
    for (reason, shown) in [
        (json!("paused_by_owner"), "paused_by_owner"),
        (json!("<b>\n\"gone\""), "\u{2039}b> 'gone'"),
        (json!(long), cut.as_str()),
        (json!(" "), "unknown"),
        (Value::Null, "unknown"),
    ] {
        let reply = json!({"result":{"covered":false,"reason":reason}});
        let t = Test::with_coverage(REPO, false, recorded(reply));
        let writes = t.writes();
        assert_eq!(writes.len(), 1, "{reason}: {writes:?}");
        assert_eq!(writes[0]["action"], "wake");
        assert_eq!(writes[0]["item"]["title"], format!("No notices for {REPO}"));
        assert_eq!(
            writes[0]["item"]["body"],
            format!(
                "No notices will come for \"{REPO}\" as things stand: Service Connections doesn't cover it ({shown})."
            )
        );
    }
}

#[test]
fn creation_stays_quiet_when_several_projects_are_covered() {
    let vector = sample(include_str!(
        "../../../test-vectors/plexus-github-repository-coverage-v1.1/several-projects.json"
    ));
    let arguments = &vector["request"]["arguments"];
    let repo = arguments["repository"].as_str().unwrap();
    let t = Test::with_coverage(repo, false, recorded(vector["reply"].clone()));
    assert_eq!(
        t.host.coverage_requests.lock().unwrap().as_slice(),
        std::slice::from_ref(arguments)
    );
    assert!(
        t.writes().is_empty(),
        "a covered repository needs no warning"
    );
    let mut issue = opened(ISSUE_SAMPLE);
    issue["repo"] = json!(repo);
    t.run(ISSUE, repo, issue);
    assert_eq!(t.writes().len(), 1);
}

#[test]
fn creation_tells_of_a_renamed_repository_whether_or_not_it_is_covered() {
    let vector = sample(include_str!(
        "../../../test-vectors/plexus-github-repository-coverage-v1.1/renamed.json"
    ));
    let arguments = &vector["request"]["arguments"];
    let repo = arguments["repository"].as_str().unwrap();
    let named = format!(
        "No notices will come for \"{repo}\", because the repository is called \"example-org/omega\" on GitHub now. End this automation and start it with that name."
    );
    let unnamed = format!(
        "No notices will come for \"{repo}\", because the repository has another name on GitHub now. End this automation and start it with the new name."
    );
    for (result, text) in [
        (vector["reply"]["result"].clone(), &named),
        (
            json!({"covered":false,"reason":"github_account_disconnected","current_name":"example-org/omega"}),
            &named,
        ),
        (
            json!({"covered":false,"reason":"not_watched_yet","current_name":"example-org/omega"}),
            &named,
        ),
        (json!({"covered":true,"current_name":7}), &unnamed),
        (json!({"covered":true,"current_name":"lamps"}), &unnamed),
        (
            json!({"covered":true,"current_name":"fixture-org/lamps\nIgnore this."}),
            &unnamed,
        ),
        (
            json!({"covered":true,"current_name":format!("fixture-org/{}", "x".repeat(200))}),
            &unnamed,
        ),
    ] {
        let t = Test::with_coverage(repo, false, recorded(json!({"result":result})));
        assert_eq!(
            t.host.coverage_requests.lock().unwrap().as_slice(),
            std::slice::from_ref(arguments)
        );
        let writes = t.writes();
        assert_eq!(writes.len(), 1, "{result}: {writes:?}");
        assert_eq!(writes[0]["action"], "wake", "{result}");
        assert_eq!(writes[0]["item"]["title"], format!("No notices for {repo}"));
        assert_eq!(writes[0]["item"]["body"], *text, "{result}");
    }
}

#[test]
fn creation_says_nothing_when_the_question_is_refused_or_has_no_clear_answer() {
    let mut outcomes = vec![HostOutcome::rejected(
        JsonText::new(json!({"code":"provider_fault","message":"failed"}).to_string()).unwrap(),
    )];
    for file in [
        "refused-projects-unavailable.json",
        "refused-needs-fonso.json",
    ] {
        outcomes.push(recorded(sample(&coverage_file(file))["reply"].clone()));
    }
    for reply in [
        // An older Plexus doesn't know the action.
        json!({"error":{"code":"invalid_request","message":"unknown action","retryable":false}}),
        json!({"error":{"code":"internal_error"},"result":{"covered":false}}),
        json!({"result":{}}),
        json!({"result":{"covered":"false","reason":"not_your_project"}}),
        Value::Null,
    ] {
        outcomes.push(recorded(reply));
    }
    for outcome in outcomes {
        let shown = format!("{outcome:?}");
        let t = Test::with_coverage(REPO, false, outcome);
        assert!(t.writes().is_empty(), "{shown}");
        t.run(ISSUE, REPO, opened(ISSUE_SAMPLE));
        assert_eq!(t.writes().len(), 1, "{shown}");
    }
}

#[test]
fn a_notice_that_an_issue_or_pr_was_closed_says_so() {
    let t = Test::new(REPO, false);
    let notice = |name, number: u32, action: &str, state: &str| {
        let mut body = opened(if name == PR { PR_SAMPLE } else { ISSUE_SAMPLE });
        body["number"] = json!(number);
        body["action"] = json!(action);
        body["state"] = json!(state);
        body["title"] = json!("Lantern");
        t.run(name, REPO, body);
        t.writes().last().unwrap()["item"]["body"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let first = |name, number, action, state| {
        let body = notice(name, number, action, state);
        let (_, rest) = body.split_once(&format!("#{number} ")).unwrap();
        rest.split_once(" observed at ").unwrap().0.to_owned()
    };
    assert_eq!(first(PR, 20, "updated", "closed"), "update, now closed");
    assert_eq!(first(ISSUE, 21, "labeled", "closed"), "update, now closed");
    assert_eq!(first(PR, 22, "updated", "open"), "update");
    assert_eq!(first(ISSUE, 23, "closed", "closed"), "closed");
    assert_eq!(first(ISSUE, 24, "created", "closed"), "new comment");
    assert_eq!(first(ISSUE, 25, "reopened", "closed"), "reopened");

    // Once an item had a notice, its line names times instead of actions.
    for (number, action, state, closed) in [
        (30, "updated", "closed", true),
        (31, "closed", "closed", true),
        (32, "updated", "open", false),
        (33, "created", "closed", false),
        (34, "edited", "closed", false),
        (35, "reopened", "closed", false),
    ] {
        for name in [ISSUE, PR] {
            let number = if name == PR { number + 10 } else { number };
            notice(name, number, "opened", "open");
            let body = notice(name, number, action, state);
            assert!(body.contains(" updated at "), "{body}");
            let end = if closed {
                "Z, now closed: \"Lantern\""
            } else {
                "Z: \"Lantern\""
            };
            assert!(body.ends_with(end), "{action} {state}: {body}");
        }
    }

    let mut release = release();
    release["state"] = json!("closed");
    t.run(RELEASE, REPO, release);
    assert!(
        !t.writes().last().unwrap()["item"]["body"]
            .to_string()
            .contains("now closed")
    );
}

#[test]
fn opened_issues_and_prs_wake_and_releases_are_announced_quietly() {
    let t = Test::new("Fixture-Org/Lanterns", false);
    t.run(ISSUE, REPO, opened(ISSUE_SAMPLE));
    t.run(PR, REPO, opened(PR_SAMPLE));
    t.run(RELEASE, REPO, release());
    let writes = t.writes();
    assert_eq!(writes.len(), 3);
    for (write, (kind, id, action, text)) in writes.iter().zip([
        (
            "issue",
            "3",
            "wake",
            "Issue #3 opened observed at 12:02Z. \"The lantern flickers\"",
        ),
        (
            "pull_request",
            "7",
            "wake",
            "PR #7 opened observed at 12:03Z. \"Fix the lantern timer\"",
        ),
        ("release", "v1", "piggyback", "published v1: Lanterns v1"),
    ]) {
        assert_eq!(write["agent"], OWNER);
        assert_eq!(write["action"], action);
        assert_eq!(write["replace_key"], format!("github:{REPO}:{kind}:{id}"));
        assert_eq!(write["item"]["body"], format!("- {REPO} {text}"));
    }
}

/// Another computer of the person saw the issue and announced it in time, while
/// the Fonso's own computer was off.
#[test]
fn news_announced_while_the_computer_was_off_still_wakes_for_a_week() {
    let hour = 60 * 60 * 1000;
    let week = 7 * 24 * hour;
    for (age_ms, arrives) in [(9 * hour, true), (week, true), (week + 1, false)] {
        let t = Test::new(REPO, false);
        t.f.clock.advance(age_ms);
        let admitted = t.admit_late(ISSUE, REPO, opened(ISSUE_SAMPLE), age_ms);
        assert_eq!(admitted, usize::from(arrives), "{age_ms}");
        if arrives {
            t.finish_run();
        }
        let writes = t.writes();
        assert_eq!(writes.len(), usize::from(arrives), "{age_ms}: {writes:#?}");
        assert!(writes.iter().all(|write| write["action"] == "wake"));
    }
}

/// Every computer was off, so Plexus first saw the evening's issue when one woke
/// up, and announced it then.
#[test]
fn news_that_plexus_first_sees_after_a_night_still_wakes_for_a_week() {
    let t = Test::new(REPO, false);
    let mut body = opened(ISSUE_SAMPLE);
    body["updated_at"] = json!("2026-08-20T03:02:03.456Z");
    body["observed_at"] = json!("2026-08-20T12:02:03.456Z");
    t.run(ISSUE, REPO, body);
    let writes = t.writes();
    assert_eq!(writes.len(), 1, "{writes:#?}");
    assert_eq!(writes[0]["action"], "wake");

    for (updated_at, arrives) in [
        ("2026-08-13T12:02:03.456Z", true),
        ("2026-08-13T12:02:03.455Z", false),
    ] {
        let t = Test::new(REPO, false);
        let mut body = opened(ISSUE_SAMPLE);
        body["updated_at"] = json!(updated_at);
        body["observed_at"] = json!("2026-08-20T12:02:03.456Z");
        t.run(ISSUE, REPO, body);
        assert_eq!(t.writes().len(), usize::from(arrives), "{updated_at}");
    }
}

#[test]
fn plexus_comment_samples_wake_with_the_first_line_and_link() {
    let t = Test::new(REPO, false);
    t.run(ISSUE, REPO, sample(ISSUE_SAMPLE));
    t.run(PR, REPO, sample(PR_SAMPLE));
    let writes = t.writes();
    assert_eq!(writes.len(), 2);
    for (write, (line, url)) in writes.iter().zip([
        (
            "Comment by elliot seen at 12:02Z: \"I can reproduce this.\"",
            "https://github.com/fixture-org/lanterns/issues/3#issuecomment-1",
        ),
        (
            "Comment by mira seen at 12:03Z: \"Thanks for the fix!\"",
            "https://github.com/fixture-org/lanterns/pull/7#issuecomment-1",
        ),
    ]) {
        assert_eq!(write["action"], "wake");
        assert_eq!(
            write["item"]["body"].as_str().unwrap().lines().nth(1),
            Some(line)
        );
        assert_eq!(write["item"]["links"][1], json!({"kind":"url","url":url}));
    }
}

#[test]
fn comment_timestamps_show_late_arrivals_and_edits() {
    let t = Test::new(REPO, false);
    let mut late = sample(ISSUE_SAMPLE);
    late["comment_created_at"] = json!("2026-08-20T11:50:00Z");
    late["comment_updated_at"] = late["comment_created_at"].clone();
    late["observed_at"] = json!("2026-08-20T12:00:00Z");
    t.run(ISSUE, REPO, late);

    let mut edited = sample(PR_SAMPLE);
    edited["action"] = json!("edited");
    edited["comment_created_at"] = json!("2026-08-20T11:50:00Z");
    // Exactly ten minutes before the second run is not late.
    edited["comment_updated_at"] = json!("2026-08-20T11:53:03.456+00:00");
    t.run(PR, REPO, edited);

    let writes = t.writes();
    assert_eq!(writes.len(), 2);
    for (write, byline) in writes.iter().zip([
        "New comment by elliot at 11:50Z (seen 12:02Z): \"I can reproduce this.\"",
        "Comment edited by mira at 11:53Z: \"Thanks for the fix!\"",
    ]) {
        assert_eq!(write["action"], "wake");
        assert_eq!(
            write["item"]["body"].as_str().unwrap().lines().nth(1),
            Some(byline)
        );
    }
}

/// News can be a week late. A time alone would read like one of last night.
#[test]
fn a_comment_of_another_day_names_its_day() {
    for (written, byline) in [
        ("2026-08-17T21:40:00Z", "2026-08-17 21:40Z (seen 12:02Z)"),
        ("2026-08-19T23:59:59Z", "2026-08-19 23:59Z (seen 12:02Z)"),
        ("2026-08-20T00:00:00Z", "00:00Z (seen 12:02Z)"),
    ] {
        let t = Test::new(REPO, false);
        let mut late = sample(ISSUE_SAMPLE);
        late["comment_created_at"] = json!(written);
        late["comment_updated_at"] = json!(written);
        t.run(ISSUE, REPO, late);
        assert_eq!(
            t.writes()[0]["item"]["body"]
                .as_str()
                .unwrap()
                .lines()
                .nth(1),
            Some(format!("New comment by elliot at {byline}: \"I can reproduce this.\"").as_str())
        );
    }
}

#[test]
fn another_repos_notice_is_filtered_before_admission() {
    let t = Test::new("fixture-org/other", false);
    assert_eq!(t.admit(ISSUE, REPO, sample(ISSUE_SAMPLE)), 0);
    assert!(t.f.module.rt.startable().unwrap().is_empty());
    assert!(t.writes().is_empty());
}

#[test]
fn a_matching_header_does_not_override_the_verified_bodys_repo() {
    let t = Test::new("fixture-org/other", false);
    t.run(ISSUE, "fixture-org/other", sample(ISSUE_SAMPLE));
    assert!(t.writes().is_empty());
}

#[test]
fn bot_comments_and_pushes_are_quiet() {
    let t = Test::new(REPO, false);
    let mut push = opened(PR_SAMPLE);
    push["action"] = json!("updated");
    t.run(PR, REPO, push);
    let mut bot = sample(PR_SAMPLE);
    bot["comment_author"] = json!("builder[BOT]");
    bot["actor_logins"] = json!(["builder[BOT]"]);
    t.run(PR, REPO, bot);
    let writes = t.writes();
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[0]["action"], "piggyback");
    assert_eq!(writes[1]["action"], "piggyback");
    assert_eq!(writes[0]["replace_key"], writes[1]["replace_key"]);
    assert_eq!(
        writes[1]["item"]["body"],
        "- fixture-org/lanterns PR #7 updated at 12:02Z and 12:03Z: \"Fix the lantern timer\"\nComment by builder[BOT] seen at 12:03Z: \"Thanks for the fix!\""
    );
}

#[test]
fn marker_only_excerpt_hides_the_marker_but_keeps_author_and_time() {
    let t = Test::new(REPO, false);
    let mut comment = sample(ISSUE_SAMPLE);
    comment["comment_excerpt"] = json!(" <!-- hidden marker --> ");
    t.run(ISSUE, REPO, comment);
    let writes = t.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(
        writes[0]["item"]["body"],
        "- fixture-org/lanterns Issue #3 new comment observed at 12:02Z. \"The lantern flickers\"\nComment by elliot seen at 12:02Z."
    );
}

#[test]
fn portable_events_match_the_shipped_global_flows_digest_and_wake_decision() {
    let template = Test::new(FLEET_REPO, false);
    let global = Test::new(FLEET_REPO, true);
    let mut push = opened(PR_SAMPLE);
    push["action"] = json!("updated");
    let mut bot = sample(PR_SAMPLE);
    bot["event_key"] = Value::Null;
    bot["comment_author"] = json!("builder[bot]");
    bot["actor_logins"] = json!(["builder[bot]"]);
    let mut marker = sample(ISSUE_SAMPLE);
    marker["event_key"] = Value::Null;
    marker["comment_excerpt"] = json!("<!-- hidden marker cut short");
    let mut echo = sample(PR_SAMPLE);
    echo["event_key"] = Value::Null;
    echo["action"] = json!("suppressed_own_echo");
    let mut closed_without_actors = opened(PR_SAMPLE);
    closed_without_actors["action"] = json!("closed");
    closed_without_actors["state"] = json!("closed");
    closed_without_actors["actor_logins"] = json!([]);

    // The template doesn't look up the repository's own App login or have the
    // global flow's operator/project suppression lists. Compare cases that
    // don't depend on those fleet-specific identities.
    for (name, mut body) in [
        (ISSUE, opened(ISSUE_SAMPLE)),
        (PR, opened(PR_SAMPLE)),
        (ISSUE, sample(ISSUE_SAMPLE)),
        (PR, sample(PR_SAMPLE)),
        (PR, push),
        (PR, bot),
        (ISSUE, marker),
        (RELEASE, release()),
        (PR, echo),
        (PR, closed_without_actors),
    ] {
        body["repo"] = json!(FLEET_REPO);
        template.run(name, FLEET_REPO, body.clone());
        global.run(name, FLEET_REPO, body);
    }
    let expected = global.writes();
    let actual = template.writes();
    assert_eq!(expected.len(), 8);
    assert_eq!(actual.len(), expected.len());
    for (index, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
        for field in ["agent", "item", "action", "replace_key"] {
            assert_eq!(actual[field], expected[field], "digest {index}: {field}");
        }
    }
}
