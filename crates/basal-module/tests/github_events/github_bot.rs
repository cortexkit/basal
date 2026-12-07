use super::{BASAL, EVENTS, PLEX, Test, item, text};
use basal_core::{RunState, events::Notice, packages::instance_id};
use basal_host::{CardDecision, HostOutcome};
use basal_module::caller::Caller;
use serde_json::{Value, json};

const MANIFEST: &str = include_str!("../../../../packages/github-bot/manifest.json");
const SCRIPT: &str = include_str!("../../../../packages/github-bot/flow.js");

fn setup() -> Test {
    let (f, host, consent) = Test::fixture(&EVENTS[..2]);
    let plexus = Caller::Module {
        module_id: "plexus".into(),
    };
    let registered = f
        .module
        .handle(
            &plexus,
            "package.register",
            json!({"manifest":MANIFEST,"script":SCRIPT}),
        )
        .unwrap();
    let card_id = registered["card_id"].as_str().unwrap();
    assert!(consent.decide(card_id, CardDecision::Approve, "operator"));
    for agent in [BASAL, PLEX] {
        f.module
            .handle(
                &plexus,
                "flow.instance.ensure",
                json!({
                    "package":"github-bot", "version":1, "agent_id":agent, "generation":1
                }),
            )
            .unwrap();
    }
    Test { f, host }
}

fn notice(t: &Test, event: usize, key: u64, mut body: Value) -> Notice {
    body["event_key"] = json!(format!("{key:064x}"));
    t.store_notice(body, EVENTS[event], [("agent", BASAL)])
}

#[test]
fn manifest_grants_only_own_scope_event_resolution_and_reactions() {
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    assert_eq!(manifest["audience"], json!({"kind":"agent","id":"$self"}));
    assert_eq!(
        manifest["ops"],
        json!([
            {"module":"plexus","op":"events_get"},
            {"module":"plexus","op":"github_react"}
        ])
    );
    let expected_events: Vec<_> = EVENTS[..2].iter().map(|name| {
        json!({"module":"plexus", "name":name, "version":2, "match":{"agent":"$self"}, "max_age":"6h"})
    }).collect();
    assert_eq!(manifest["trigger"]["events"], json!(expected_events));
    assert!(manifest.get("sinks").is_none());
}

#[test]
fn opened_issue_and_pr_react_on_the_owner_copy_with_item_stable_nonces() {
    let t = setup();
    let issue = notice(&t, 0, 1, item("issue", "opened"));
    let repeated_issue = notice(&t, 0, 2, item("issue", "opened"));
    let pr = notice(&t, 1, 3, item("pull_request", "opened"));
    for event in [&issue, &repeated_issue, &pr] {
        let report =
            t.f.module
                .rt
                .admit_events(std::slice::from_ref(event))
                .unwrap();
        assert_eq!((report.admitted, report.filtered_out), (1, 1));
        assert_eq!(
            Test::successful_result(t.finish_run()),
            json!({"reacted":true})
        );
    }
    let report = t.f.module.rt.admit_events(&[issue]).unwrap();
    assert_eq!((report.admitted, report.duplicate), (0, 1));

    let reactions = t.host.reactions.lock().unwrap();
    assert_eq!(reactions.len(), 3);
    for ((flow, args), (kind, nonce)) in reactions.iter().zip([
        ("issue", "github-bot:cortexkit/basal:issue:42:eyes"),
        ("issue", "github-bot:cortexkit/basal:issue:42:eyes"),
        ("pr", "github-bot:cortexkit/basal:pr:42:eyes"),
    ]) {
        assert_eq!(flow, &instance_id("github-bot", BASAL));
        assert_eq!(
            *args,
            json!({"repository":"cortexkit/basal", "kind":kind,
            "target":{"number":42}, "reaction":"eyes", "request_nonce":nonce})
        );
    }
    assert!(t.writes().is_empty());
}

#[test]
fn skips_own_bot_openings_and_non_open_updates() {
    let t = setup();
    for (event, kind) in [(0, "issue"), (1, "pull_request")] {
        let mut own = item(kind, "opened");
        own["author_is_agent_bot"] = json!(true);
        let update = item(kind, "reopened");
        for (index, body) in [own, update].into_iter().enumerate() {
            let key = (event * 2 + index + 1) as u64;
            let report =
                t.f.module
                    .rt
                    .admit_events(&[notice(&t, event, key, body)])
                    .unwrap();
            assert_eq!(report.admitted, 1);
            assert_eq!(Test::successful_result(t.finish_run()), Value::Null);
        }
    }
    assert!(t.host.reactions.lock().unwrap().is_empty());
}

#[test]
fn reaction_refusals_fail_the_run_with_the_plexus_code() {
    let t = setup();
    for (index, (code, outcome)) in [
        (
            "connector_home_not_held",
            HostOutcome::rejected(text(json!({
                "code":"connector_home_not_held", "message":"not held on this host"
            }))),
        ),
        (
            "policy_blocked",
            HostOutcome::fulfilled(text(json!({"error":{"code":"policy_blocked"}}))),
        ),
        (
            "agent_grant_absent",
            HostOutcome::fulfilled(text(json!({
                "isError":true, "result":{"status":"refused","refusal_code":"agent_grant_absent"}
            }))),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        *t.host.react_outcome.lock().unwrap() = Some(outcome);
        let mut body = item("pull_request", "opened");
        body["number"] = json!(index + 42);
        assert_eq!(
            t.f.module
                .rt
                .admit_events(&[notice(&t, 1, index as u64 + 1, body)])
                .unwrap()
                .admitted,
            1
        );
        let done = t.finish_run();
        assert_eq!(done.state, RunState::Failed, "{done:#?}");
        let detail = done.error_detail.unwrap();
        assert!(detail.contains(code), "{detail}");
        if code == "connector_home_not_held" {
            assert!(detail.contains("retry"), "{detail}");
        }
    }
}
