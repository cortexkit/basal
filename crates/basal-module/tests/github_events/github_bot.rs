use super::{BASAL, EVENTS, PLEX, Test, item, text};
use basal_core::{RunState, events::Notice, packages::instance_id};
use basal_host::{CardDecision, HostOutcome};
use basal_module::caller::Caller;
use basal_proto::JsonText;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::Path;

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

// Pinned Plexus captures for the github-bot package. Both folders are copies
// of Plexus's publish and handler samples; the files stay byte-identical.
const AGENT_HEADER_SUMS_SHA256: &str =
    "7c793c0e8ceda86079e5d010a3f130f7931c00fd6d402de7c84e7c6dccb5065e"; // Plexus folder github-events-agent-header-v1
const GITHUB_REACT_SUMS_SHA256: &str =
    "532f3c7f7367a160f630ff93cb98d64aab1f4826cdf4f75343c8921687f25e77"; // Plexus folder github-react-v1

const BOUND_ISSUE: &str =
    include_str!("../vectors/plexus-github-bot-v1/github-events-agent-header-v1/bound-issue.json");
const BOUND_PR: &str =
    include_str!("../vectors/plexus-github-bot-v1/github-events-agent-header-v1/bound-pr.json");
const UNBOUND_ISSUE: &str = include_str!(
    "../vectors/plexus-github-bot-v1/github-events-agent-header-v1/unbound-issue.json"
);
const ISSUE_SUCCESS: &str =
    include_str!("../vectors/plexus-github-bot-v1/github-react-v1/issue-success.json");
const PR_SUCCESS: &str =
    include_str!("../vectors/plexus-github-bot-v1/github-react-v1/pr-success.json");
const RECEIPT_REPLAY: &str =
    include_str!("../vectors/plexus-github-bot-v1/github-react-v1/receipt-replay.json");
const AGENT_REPOSITORY_CONFLICT: &str =
    include_str!("../vectors/plexus-github-bot-v1/github-react-v1/agent_repository_conflict.json");
const DELEGATING_SCOPE_REQUIRED: &str =
    include_str!("../vectors/plexus-github-bot-v1/github-react-v1/delegating_scope_required.json");
const CONNECTOR_HOME_NOT_HELD: &str =
    include_str!("../vectors/plexus-github-bot-v1/github-react-v1/connector_home_not_held.json");

/// Check one copied Plexus folder against its SHA256SUMS, the way the other
/// pinned sets under tests/vectors are checked.
fn check_pinned_folder(subfolder: &str, expected_sums: &str, expected_entries: usize) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/vectors/plexus-github-bot-v1")
        .join(subfolder);
    let sums = std::fs::read(dir.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&sums)),
        expected_sums,
        "{subfolder}"
    );
    let entries: Vec<_> = String::from_utf8(sums)
        .unwrap()
        .lines()
        .map(|line| {
            let (hash, file) = line.split_once("  ").unwrap();
            (hash.to_owned(), file.to_owned())
        })
        .collect();
    assert_eq!(entries.len(), expected_entries, "{subfolder}");
    assert_eq!(
        std::fs::read_dir(&dir).unwrap().count(),
        entries.len() + 1,
        "{subfolder}"
    );
    for (hash, file) in entries {
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(dir.join(&file)).unwrap())
            ),
            hash,
            "{subfolder}/{file}"
        );
    }
}

#[test]
fn plexus_github_bot_vectors_are_pinned() {
    check_pinned_folder("github-events-agent-header-v1", AGENT_HEADER_SUMS_SHA256, 4);
    check_pinned_folder("github-react-v1", GITHUB_REACT_SUMS_SHA256, 7);
}

/// Build a notice from a Plexus agent-header sample. The files stay
/// byte-identical; the scratch `sample-agent` label is re-homed to the given
/// test agent in memory so basal's real event matcher can route it to that
/// agent's package copy. `None` keeps the sample's missing agent header.
fn real_notice(t: &Test, sample: &str, agent: Option<&str>) -> Notice {
    let sample: Value = serde_json::from_str(sample).unwrap();
    let body_bytes = sample["body_bytes"].as_str().unwrap();
    let body: Value = serde_json::from_str(body_bytes).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(body_bytes.as_bytes())),
        sample["digest"].as_str().unwrap(),
        "sample digest must match its body_bytes"
    );
    let event_key = sample["headers"]["event_key"].as_str().unwrap().to_owned();
    assert_eq!(event_key, body["event_key"].as_str().unwrap());
    t.host
        .bodies
        .lock()
        .unwrap()
        .insert(event_key.clone(), body);
    let mut headers: BTreeMap<String, String> = sample["headers"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(key, value)| (key.clone(), value.as_str().unwrap().to_owned()))
        .collect();
    match agent {
        Some(agent) => {
            headers.insert("agent".to_owned(), agent.to_owned());
        }
        None => {
            headers.remove("agent");
        }
    }
    Notice {
        published_at_ms: t.f.clock.now_ms(),
        subject: sample["subject"].as_str().unwrap().to_owned(),
        event_key,
        digest: sample["digest"].as_str().unwrap().to_owned(),
        headers,
    }
}

#[test]
fn plexus_bound_notices_match_only_the_owner_copy() {
    let t = setup();
    // The bound samples name the scratch sample-agent; re-home that label to
    // the test agent in memory while the copied files stay byte-identical.
    for sample in [BOUND_ISSUE, BOUND_PR] {
        let notice = real_notice(&t, sample, Some(BASAL));
        let report =
            t.f.module
                .rt
                .admit_events(std::slice::from_ref(&notice))
                .unwrap();
        assert_eq!((report.admitted, report.filtered_out), (1, 1));
        // Drain the run so the next admission starts clean; the body outcome
        // is covered by the author-flag test below.
        t.finish_run();
    }
    let unbound = real_notice(&t, UNBOUND_ISSUE, None);
    let report =
        t.f.module
            .rt
            .admit_events(std::slice::from_ref(&unbound))
            .unwrap();
    assert_eq!((report.admitted, report.filtered_out), (0, 2));
    assert!(t.f.module.rt.startable().unwrap().is_empty());
}

#[test]
fn plexus_author_flag_decides_reaction() {
    let t = setup();
    // bound-pr (false) reacts, bound-issue (true) skips, unbound-issue (null)
    // reacts once its missing agent label is re-homed to the test agent.
    for (sample, reacts) in [
        (BOUND_PR, true),
        (BOUND_ISSUE, false),
        (UNBOUND_ISSUE, true),
    ] {
        let notice = real_notice(&t, sample, Some(BASAL));
        let report =
            t.f.module
                .rt
                .admit_events(std::slice::from_ref(&notice))
                .unwrap();
        assert_eq!(report.admitted, 1, "{sample}");
        if reacts {
            assert_eq!(
                Test::successful_result(t.finish_run()),
                json!({"reacted": true})
            );
        } else {
            assert_eq!(Test::successful_result(t.finish_run()), Value::Null);
        }
    }
    // Only the two reacting openings called github_react.
    assert_eq!(t.host.reactions.lock().unwrap().len(), 2);
}

/// Feed one recorded github_react reply through the fake host and drive the
/// real package with a real opening body. Each case gets a fresh fixture so
/// the samples' event keys stay byte-identical.
fn run_with_reply(reply_sample: &str, body_sample: &str) -> basal_core::Run {
    let t = setup();
    let reply: Value = serde_json::from_str(reply_sample).unwrap();
    let reply_bytes = reply["reply_bytes"].as_str().unwrap().to_owned();
    *t.host.react_outcome.lock().unwrap() =
        Some(HostOutcome::fulfilled(JsonText::new(reply_bytes).unwrap()));
    let notice = real_notice(&t, body_sample, Some(BASAL));
    assert_eq!(
        t.f.module
            .rt
            .admit_events(std::slice::from_ref(&notice))
            .unwrap()
            .admitted,
        1
    );
    let done = t.finish_run();
    assert_eq!(t.host.reactions.lock().unwrap().len(), 1);
    done
}

#[test]
fn plexus_github_react_success_and_replay_complete() {
    for (reply, body) in [
        (ISSUE_SUCCESS, UNBOUND_ISSUE),
        (RECEIPT_REPLAY, UNBOUND_ISSUE),
        (PR_SUCCESS, BOUND_PR),
    ] {
        let done = run_with_reply(reply, body);
        assert_eq!(done.state, RunState::Succeeded, "{done:#?}");
        let result: Value = serde_json::from_str(done.result.as_deref().unwrap()).unwrap();
        assert_eq!(result, json!({"reacted": true}));
    }
    // The replay bytes are byte-identical to the first success.
    let success: Value = serde_json::from_str(ISSUE_SUCCESS).unwrap();
    let replay: Value = serde_json::from_str(RECEIPT_REPLAY).unwrap();
    assert_eq!(success["reply_bytes"], replay["reply_bytes"]);
}

#[test]
fn plexus_github_react_refusals_fail_naming_the_code() {
    for (reply, code) in [
        (AGENT_REPOSITORY_CONFLICT, "agent_repository_conflict"),
        (DELEGATING_SCOPE_REQUIRED, "delegating_scope_required"),
        (CONNECTOR_HOME_NOT_HELD, "connector_home_not_held"),
    ] {
        let done = run_with_reply(reply, UNBOUND_ISSUE);
        assert_eq!(done.state, RunState::Failed, "{done:#?}");
        let detail = done.error_detail.unwrap();
        assert!(detail.contains(code), "{detail}");
        if code == "connector_home_not_held" {
            assert!(detail.contains("retry"), "{detail}");
        }
    }
}
