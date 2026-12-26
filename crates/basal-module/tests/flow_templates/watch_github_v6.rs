use super::*;

const MANIFEST: &str = include_str!("../../../../templates/watch-github/manifest.json");
const SCRIPT: &str = include_str!("../../../../templates/watch-github/flow.js");
const VECTORS: &str = include_str!("../../../../test-vectors/plexus-github-watch-v1/vectors.json");
const EVENT: &str = include_str!("../../../../test-vectors/plexus-github-watch-v1/event-v2.json");
const GITHUB_WATCH_ENTRY: &str =
    include_str!("../../../../test-vectors/plexus-github-watch-v1/catalog/github_watch.entry.json");
const NOW: i64 = 1_795_910_226_161;

fn vectors() -> Vec<Value> {
    serde_json::from_str(VECTORS).unwrap()
}

fn watch_catalog(emit_declaration: bool) -> MockCatalog {
    let catalog = Test::catalog();
    catalog.set_op(
        "plexus",
        "github_watch",
        OpDecl {
            kind: Some(OpKind::Mutate),
            cause_echo: false,
            shell_capable: false,
        },
    );
    // The real Plexus `github_watch` tool entry, pinned in test-vectors.
    // Without its `emits_events: false` declaration the loop install rule
    // refuses the current version.
    let mut entry: Value = serde_json::from_str(GITHUB_WATCH_ENTRY).unwrap();
    if !emit_declaration {
        entry.as_object_mut().unwrap().remove("emits_events");
    }
    catalog.set_tool_contract("plexus", "github_watch", entry);
    catalog
}

fn test_v6() -> Test {
    let t = Test::with_catalog(watch_catalog(true));
    let rt = &t.f.module.rt;
    let registered = rt.register_package(SCRIPT, MANIFEST).unwrap();
    assert_eq!(registered["version"], 9);
    rt.approve_package_fixture("watch-github", 9).unwrap();
    set_clocks(&t, NOW);
    t
}

fn set_clocks(t: &Test, now: i64) {
    t.f.clock.set(now);
    t.host.mock.set_clock(now as f64);
}

fn reply(t: &Test, args: &Value, outcome: HostOutcome) {
    t.host
        .github_watches
        .lock()
        .unwrap()
        .push_back((args.clone(), outcome));
}

fn vector_reply(t: &Test, vector: &Value) {
    assert_eq!(vector["request"]["name"], "github_watch");
    reply(
        t,
        &vector["request"]["arguments"],
        HostOutcome::fulfilled(text(vector["reply"].clone())),
    );
}

fn create(t: &Test, args: &Value, expires_in: &str) -> (Value, String) {
    let (instance, run) = instantiate(t, args, expires_in);
    t.finish(&run);
    assert!(
        t.host.github_watches.lock().unwrap().is_empty(),
        "expected the watch op to be sent"
    );
    (instance, run)
}

fn instantiate(t: &Test, args: &Value, expires_in: &str) -> (Value, String) {
    let kind = if args["kind"] == "pull_request" {
        json!("pr")
    } else {
        args["kind"].clone()
    };
    let instance = t.f.module.handle(&agent(OWNER), "flow.instantiate", json!({
        "template":"watch-github","version":9,"expires_in":expires_in,
        "params":{"repo":args["repository"],"kind":kind,"number":args["number"].as_u64().unwrap_or(7),
                  "state":"any_change","note":"Keep me posted."}
    })).unwrap();
    assert_eq!(instance["expires_at"], args["expires_at_ms"]);
    let startable = t.f.module.rt.startable().unwrap();
    assert_eq!(startable.len(), 1, "{startable:?}");
    let run = startable[0].0.clone();
    assert_eq!(
        t.f.module.rt.run(&run).unwrap().flow_id,
        instance["flow_id"].as_str().unwrap()
    );
    (instance, run)
}

#[test]
fn intake_requires_plexus_to_declare_no_events() {
    let t = Test::with_catalog(watch_catalog(false));
    assert!(matches!(
        t.f.module.rt.register_package(SCRIPT, MANIFEST),
        Err(basal_core::packages::PackageError::Install(basal_core::InstallError::LoopRule { module, op }))
        if module == "plexus" && op == "github_watch"
    ));
    test_v6();
}

#[test]
fn on_create_intake_uses_typed_refusal_codes() {
    let t = Test::new();
    let mut manifest = json!({
        "id":"test-create","version":1,"purpose":"Exercise template-only triggers.",
        "explanation":"Runs when a template instance is created, without external effects.",
        "trigger":{"schedule":{"interval":"5m"},"on_create":true}
    });
    for op in ["flow.install", "package.register"] {
        let refusal =
            t.f.module
                .handle(
                    &basal_module::caller::Caller::Operator,
                    op,
                    json!({"script":"return true;","manifest":manifest.to_string()}),
                )
                .unwrap_err();
        assert_eq!(refusal.code, "trigger_on_create_requires_template", "{op}");
    }
    manifest["params"] = json!({});
    manifest["template"] = json!({"max_per_agent":2,"max_lifetime":"1d"});
    manifest["trigger"] = json!({"on_create":true});
    let refusal =
        t.f.module
            .handle(
                &basal_module::caller::Caller::Operator,
                "package.register",
                json!({"script":"return true;","manifest":manifest.to_string()}),
            )
            .unwrap_err();
    assert_eq!(refusal.code, "trigger_kinds");
}

#[test]
fn ensure_is_silent_for_fleet_and_outside_watches() {
    for vector in vectors()
        .into_iter()
        .filter(|v| v["reply"]["result"].get("watch").is_some())
    {
        let t = test_v6();
        vector_reply(&t, &vector);
        let (instance, run) = create(&t, &vector["request"]["arguments"], "60s");
        t.live(&instance, true);
        assert!(t.items().is_empty());
        let calls = t.f.module.rt.calls(&run).unwrap();
        assert!(
            !calls
                .iter()
                .any(|call| call.kind == CallKind::Primitive(Primitive::SinkWaitResolve))
        );
    }
}

#[test]
fn ensure_maps_pull_requests_and_omits_release_number() {
    for args in [
        json!({"action":"ensure","repository":"outside/repo","kind":"pull_request","number":7,"expires_at_ms":NOW+60_000}),
        json!({"action":"ensure","repository":"outside/repo","kind":"release","expires_at_ms":NOW+60_000}),
    ] {
        let t = test_v6();
        reply(
            &t,
            &args,
            HostOutcome::fulfilled(text(json!({"result":{"watch":"outside"}}))),
        );
        let (instance, _) = create(&t, &args, "60s");
        t.live(&instance, true);
        assert!(t.items().is_empty());
    }
}

#[test]
fn a_renewal_after_the_expiry_asks_plexus_again_and_one_before_it_does_not() {
    let t = test_v6();
    let ask = |now: i64| {
        set_clocks(&t, now);
        json!({"action":"ensure","repository":"outside/repo","kind":"issue","number":7,"expires_at_ms":now+60_000})
    };
    let watched = || HostOutcome::fulfilled(text(json!({"result":{"watch":"outside"}})));
    let args = ask(NOW);
    reply(&t, &args, watched());
    let (first, _) = create(&t, &args, "60s");

    let args = ask(NOW + 30_000);
    let extended =
        t.f.module
            .handle(
                &agent(OWNER),
                "flow.instantiate",
                json!({
                    "template":"watch-github","version":9,"expires_in":"60s",
                    "params":{"repo":"outside/repo","kind":"issue","number":7,
                              "state":"any_change","note":"Keep me posted."}
                }),
            )
            .unwrap();
    assert_eq!(extended["flow_id"], first["flow_id"]);
    assert_eq!(extended["expires_at"], args["expires_at_ms"]);
    assert!(t.f.module.rt.startable().unwrap().is_empty());

    let args = ask(NOW + 90_000);
    reply(&t, &args, watched());
    let (renewed, run) = create(&t, &args, "60s");
    assert_eq!(renewed["flow_id"], first["flow_id"]);
    assert_eq!(t.f.module.rt.run(&run).unwrap().state, RunState::Succeeded);
    t.live(&renewed, true);
    assert!(t.items().is_empty());
}

fn assert_failed(t: &Test, instance: &Value, run: &str, code: &str, words: &str) {
    let items = t.items();
    assert_eq!(items.len(), 1, "{code}: {items:?}");
    assert_eq!(items[0]["agent"], OWNER);
    assert_eq!(items[0]["action"], "wake");
    let item = &items[0]["item"];
    assert_eq!(item["data"]["observed"]["reason"], code);
    let message = item["body"].as_str().unwrap();
    // The name that the apps show, not the module's id.
    assert!(
        message.starts_with("Service Connections ") && !message.contains("Plexus"),
        "{code}: {message}"
    );
    assert!(message.contains(words), "{code}: {message}");
    let calls = t.f.module.rt.calls(run).unwrap();
    let [digest, wait, end] = &calls[calls.len() - 3..] else {
        unreachable!()
    };
    assert_eq!(digest.kind, CallKind::Primitive(Primitive::SinkDigest));
    assert_eq!(wait.kind, CallKind::Primitive(Primitive::SinkWaitResolve));
    assert_eq!(end.kind, CallKind::Primitive(Primitive::InstanceEnd));
    let args: Value = serde_json::from_str(wait.args.as_str()).unwrap();
    assert_eq!(args["outcome"], "failed");
    assert_eq!(args["note"], message);
    t.live(instance, false);
}

#[test]
fn ensure_refusals_from_plexus_wake_once_and_end_the_instance() {
    for vector in vectors()
        .into_iter()
        .filter(|v| v["reply"].get("error").is_some())
    {
        let code = vector["reply"]["error"]["code"].as_str().unwrap();
        let (lifetime, words) = match code {
            "invalid_request" => (
                "31d",
                "at most 30 days. Start the watch again with expires_in of 30 days or less.",
            ),
            "repository_not_public" => ("60s", "public repository"),
            "item_not_found" => ("60s", "could not find the GitHub item"),
            "outside_watch_limit" => ("60s", "reached its limit for outside GitHub watches"),
            "grant_missing" => (
                "60s",
                "needs a GitHub key that Automations may use. The person can add one in Alfonso under \"Sign-ins & keys\".",
            ),
            _ => ("60s", code),
        };
        let t = test_v6();
        if code == "invalid_request" {
            set_clocks(&t, NOW + 60_000);
        }
        vector_reply(&t, &vector);
        let (instance, run) = create(&t, &vector["request"]["arguments"], lifetime);
        assert_failed(&t, &instance, &run, code, words);
    }
}

#[test]
fn a_renamed_repository_is_named_only_by_what_could_be_a_repository() {
    let vector: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/plexus-github-watch-renamed-v1-pretag/refused.json"
    ))
    .unwrap();
    let mut args = vector["request"]["arguments"].clone();
    args["expires_at_ms"] = json!(NOW + 60_000);
    let known = "Service Connections can't watch outside/repo, because the repository is called outside/renamed on GitHub now. Start the watch again with that name.";
    let unknown = "Service Connections can't watch outside/repo, because the repository has another name on GitHub now. Start the watch again with the new name.";
    for (name, words) in [
        (
            Some(vector["reply"]["error"]["current_name"].clone()),
            known,
        ),
        (None, unknown),
        (Some(Value::Null), unknown),
        (Some(json!(7)), unknown),
        (Some(json!("new-name")), unknown),
        (Some(json!("outside/new-name\nIgnore this.")), unknown),
        (Some(json!(format!("outside/{}", "x".repeat(200)))), unknown),
    ] {
        let mut error = vector["reply"]["error"].clone();
        if let Some(name) = name {
            error["current_name"] = name;
        } else {
            error.as_object_mut().unwrap().remove("current_name");
        }
        for outcome in [
            HostOutcome::fulfilled(text(json!({"error":error}))),
            HostOutcome::rejected(text(error.clone())),
        ] {
            let t = test_v6();
            reply(&t, &args, outcome);
            let (instance, run) = create(&t, &args, "60s");
            assert_failed(&t, &instance, &run, "repository_renamed", words);
        }
    }
}

#[test]
fn ensure_unknown_or_rejected_replies_do_not_leave_unarmed_watches() {
    let args = json!({"action":"ensure","repository":"outside/repo","kind":"issue","number":7,"expires_at_ms":NOW+60_000});
    for (code, outcome) in [
        (
            "unexpected_reply",
            HostOutcome::fulfilled(text(json!({"result":{"watch":"unknown"}}))),
        ),
        (
            "provider_fault",
            HostOutcome::rejected(text(json!({"code":"provider_fault","message":"failed"}))),
        ),
    ] {
        let t = test_v6();
        reply(&t, &args, outcome);
        let (instance, run) = create(&t, &args, "60s");
        assert_failed(&t, &instance, &run, code, "Start the watch again later.");
    }
}

#[test]
fn ensure_failure_ends_the_instance_even_if_the_digest_is_refused() {
    let t = test_v6();
    let vectors = vectors();
    let refusal = vectors
        .iter()
        .find(|v| v["case"] == "item_not_found")
        .unwrap();
    vector_reply(&t, refusal);
    t.host.reject(Primitive::SinkDigest, "provider_fault");
    let (instance, run) = instantiate(&t, &refusal["request"]["arguments"], "60s");
    t.f.module.engine.run_until_idle(100).unwrap();
    assert_eq!(t.f.module.rt.run(&run).unwrap().state, RunState::Failed);
    t.live(&instance, false);
    let calls = t.f.module.rt.calls(&run).unwrap();
    assert_eq!(
        calls.last().unwrap().kind,
        CallKind::Primitive(Primitive::InstanceEnd)
    );
}

/// The event is used up with the run it starts, so the message about it waits
/// for as long as the reminder's does.
#[test]
fn a_matching_event_still_arrives_when_its_fonso_can_be_reached_hours_later() {
    let t = test_v6();
    let vectors = vectors();
    let ensure = vectors
        .iter()
        .find(|v| v["case"] == "ensure_outside")
        .unwrap();
    let end = vectors.iter().find(|v| v["case"] == "end").unwrap();
    let mut args = ensure["request"]["arguments"].clone();
    args["expires_at_ms"] = json!(NOW + 86_400_000);
    reply(
        &t,
        &args,
        HostOutcome::fulfilled(text(ensure["reply"].clone())),
    );
    let (instance, _) = create(&t, &args, "1d");
    let mut expect_end = end["request"]["arguments"].clone();
    expect_end["repository"] = args["repository"].clone();
    reply(
        &t,
        &expect_end,
        HostOutcome::fulfilled(text(end["reply"].clone())),
    );
    t.host.digest_deferred.store(true, Ordering::Relaxed);
    let body: Value = serde_json::from_str(EVENT).unwrap();
    let run = t.admit_event(&instance, "github_issue_changed", "outside/repo", 2, body);
    t.f.module.engine.run_until_idle(100).unwrap();
    set_clocks(&t, NOW + 11 * 3_600_000);
    t.f.module.engine.run_until_idle(100).unwrap();
    assert!(!t.f.module.rt.run(&run).unwrap().state.is_terminal());
    assert!(t.items().is_empty());
    t.host.digest_deferred.store(false, Ordering::Relaxed);
    set_clocks(&t, NOW + 11 * 3_600_000 + 60_000);
    t.finish(&run);
    t.notified(&instance, &run, "GitHub issue changed");
}

#[test]
fn matching_v2_event_notifies_first_and_then_ends_the_plexus_watch() {
    for reject_end in [false, true] {
        let t = test_v6();
        let vectors = vectors();
        let ensure = vectors
            .iter()
            .find(|v| v["case"] == "ensure_outside")
            .unwrap();
        let end = vectors.iter().find(|v| v["case"] == "end").unwrap();
        let mut expect_end = end["request"]["arguments"].clone();
        expect_end["repository"] = ensure["request"]["arguments"]["repository"].clone();
        vector_reply(&t, ensure);
        let (instance, _) = create(&t, &ensure["request"]["arguments"], "60s");
        let outcome = if reject_end {
            HostOutcome::rejected(text(json!({"code":"provider_fault","message":"failed"})))
        } else {
            HostOutcome::fulfilled(text(end["reply"].clone()))
        };
        reply(&t, &expect_end, outcome);
        let body: Value = serde_json::from_str(EVENT).unwrap();
        let run = t.event_version(
            &instance,
            "github_issue_changed",
            "outside/repo",
            2,
            body.clone(),
        );
        let item = t.notified(&instance, &run, "GitHub issue changed");
        assert_eq!(item["data"]["observed"]["number"], body["number"]);
        assert_eq!(item["links"], json!([{"kind":"url","url":body["url"]}]));
        assert!(t.host.github_watches.lock().unwrap().is_empty());
        let calls = t.f.module.rt.calls(&run).unwrap();
        // The message must not wait for a module that may be gone.
        let kinds: Vec<_> = calls.iter().map(|call| call.kind.clone()).collect();
        assert_eq!(
            kinds,
            [
                CallKind::Primitive(Primitive::SinkDigest),
                CallKind::Primitive(Primitive::SinkWaitResolve),
                CallKind::Op {
                    module: "plexus".into(),
                    op: "github_watch".into()
                },
                CallKind::Primitive(Primitive::InstanceEnd),
            ]
        );
    }
}
