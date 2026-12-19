use super::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

const SUMS_SHA256: &str = "ba8eac8d93f1ae82bb1d00718e57114f62a362aba639cf8971cd13f3c3da0ed3";
const FILES: &[&str] = &[
    "cancelled.json",
    "catalog-fonso-flow.json",
    "catalog-fonsoless-flow.json",
    "catalog-install-check.json",
    "read.json",
    "refused-needs-fonso.json",
    "refused-not-read-only.json",
    "refused-permission-revoked.json",
    "timed-out.json",
];

fn vectors_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/plexus-plugin-flow-reads-v1-pretag")
}

fn capture(file: &str) -> Value {
    serde_json::from_slice(&std::fs::read(vectors_dir().join(file)).unwrap()).unwrap()
}

#[test]
fn plugin_reads_vectors_match_pinned_checksums() {
    let dir = vectors_dir();
    let manifest = std::fs::read(dir.join("SHA256SUMS")).unwrap();
    assert_eq!(format!("{:x}", Sha256::digest(&manifest)), SUMS_SHA256);
    let entries: BTreeMap<_, _> = std::str::from_utf8(&manifest)
        .unwrap()
        .lines()
        .map(|line| {
            let (digest, file) = line.split_once("  ").unwrap();
            (file, digest)
        })
        .collect();
    assert_eq!(entries.len(), FILES.len());
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), FILES.len() + 2); // README and SHA256SUMS
    for &file in FILES {
        let bytes = std::fs::read(dir.join(file)).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(&bytes)),
            entries[file],
            "{file}"
        );
    }
}

#[test]
fn plugin_reads_vectors_replay_install_and_script_outcomes() {
    let install = capture("catalog-install-check.json");
    assert_eq!(
        install["route"]["principal"],
        json!({"kind":"reserved","module_id":"basal"})
    );
    assert!(install["route"]["scope"].is_null());
    let (fake, f) = plexus_flow(
        "pinned-plexus-read",
        PLUGIN_READ,
        "try { return await ops.call('plexus','zeta_list_issues',{team:'web'}); } catch (e) { return e.data; }",
        install["reply"].clone(),
    );
    let catalog_calls = fake.calls("tool.catalog");
    assert!(!catalog_calls.is_empty());
    for call in &catalog_calls {
        assert_eq!(call["name"], install["request"]["name"]);
        // The capture omits the empty params object carried by basal's request.
        let mut arguments = install["request"]["arguments"].clone();
        assert!(arguments.get("params").is_none());
        arguments["params"] = json!({});
        assert_eq!(call["arguments"], arguments);
    }
    let sent = fake.install_requests().remove(0);
    let reads = sent["capabilities"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["label"] == "Can read")
        .unwrap();
    assert_eq!(reads["value"], "Zeta: List issues.");
    approve(&fake, &f.module);

    for (index, (file, expected_error)) in [
        ("read.json", None),
        ("refused-needs-fonso.json", Some("plugin_needs_fonso")),
        (
            "refused-permission-revoked.json",
            Some("agent_grant_absent"),
        ),
        ("timed-out.json", Some("request_deadline_exceeded")),
        ("cancelled.json", Some("cancelled")),
    ]
    .into_iter()
    .enumerate()
    {
        let recorded = capture(file);
        assert_eq!(recorded["route"]["call_mode"], "flow", "{file}");
        assert!(
            recorded["route"]["consumer_capabilities"].is_null(),
            "{file}"
        );
        let reply = &recorded["reply"];
        fake.enqueue(PLUGIN_READ, vec![Ok(reply.clone())]);
        let run = common::admit(&f, "host-flow", file);
        f.module.engine.run_until_idle(50).unwrap();
        let ended = f.module.rt.run(&run).unwrap();
        assert_eq!(ended.state, RunState::Succeeded, "{file}: {ended:?}");
        let script_value: Value = serde_json::from_str(ended.result.as_deref().unwrap()).unwrap();
        let calls = f.module.rt.calls(&run).unwrap();
        assert_eq!(calls.len(), 1, "{file}");
        assert_eq!(calls[0].class, basal_core::StoredClass::Query, "{file}");
        let outcome = calls[0].outcome.as_ref().unwrap();
        if let Some(code) = expected_error {
            assert_eq!(outcome.settlement, Settlement::Rejected, "{file}");
            assert_eq!(script_value["code"], code, "{file}");
            assert_eq!(script_value["detail"], reply["structuredContent"], "{file}");
        } else {
            assert_eq!(outcome.settlement, Settlement::Fulfilled, "{file}");
            assert_eq!(
                script_value,
                json!({"issues":[{"id":"ISS-1","title":"Fix the login page"}]})
            );
        }
        let sent = fake.calls(PLUGIN_READ);
        assert_eq!(sent.len(), index + 1, "{file}: a read was resent");
        assert_eq!(sent[index]["name"], recorded["request"]["name"], "{file}");
        assert_eq!(
            sent[index]["arguments"], recorded["request"]["arguments"],
            "{file}"
        );
        assert_eq!(sent[index]["call_key"], calls[0].idempotency_key, "{file}");
    }
    assert_eq!(fake.calls("tool.catalog"), catalog_calls);
}

#[test]
fn plugin_reads_vectors_fail_on_an_uncaught_read_only_refusal() {
    let install = capture("catalog-install-check.json");
    let refusal = capture("refused-not-read-only.json");
    assert_eq!(refusal["request"]["name"], "zeta_create_issue");
    assert!(
        !install["reply"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["name"] == "zeta_create_issue")
    );
    // The sample calls a write. Replay its reply on a read that was relabelled
    // after approval, since flows cannot install the write itself.
    let (fake, f) = plexus_flow(
        "pinned-plexus-relabelled",
        PLUGIN_READ,
        "return await ops.call('plexus','zeta_list_issues',{});",
        install["reply"].clone(),
    );
    approve(&fake, &f.module);
    let reply = &refusal["reply"];
    fake.enqueue(PLUGIN_READ, vec![Ok(reply.clone())]);
    let run = common::admit(&f, "host-flow", "relabelled");
    f.module.engine.run_until_idle(50).unwrap();
    let ended = f.module.rt.run(&run).unwrap();
    assert_eq!(ended.state, RunState::Failed, "{ended:?}");
    assert_eq!(
        ended.error_detail.as_deref(),
        Some("HostError: tool_not_read_only: flows can call only plugin tools marked read-only")
    );
    let calls = f.module.rt.calls(&run).unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].class, basal_core::StoredClass::Query);
    let outcome = calls[0].outcome.as_ref().unwrap();
    assert_eq!(outcome.settlement, Settlement::Rejected);
    let error: Value = serde_json::from_str(outcome.value.as_str()).unwrap();
    assert_eq!(error["code"], "tool_not_read_only");
    assert_eq!(error["detail"], reply["structuredContent"]);
    let sent = fake.calls(PLUGIN_READ);
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["arguments"], refusal["request"]["arguments"]);
}

#[test]
fn plugin_reads_vectors_describe_the_two_scoped_catalogs() {
    // Automations uses the unscoped install reply; these two captures document
    // what a provider returns if a caller explicitly requests a scoped catalog.
    let install = capture("catalog-install-check.json");
    let with_fonso = capture("catalog-fonso-flow.json");
    let without_fonso = capture("catalog-fonsoless-flow.json");
    for scoped in [&with_fonso, &without_fonso] {
        assert_eq!(scoped["request"], install["request"]);
        assert_eq!(scoped["route"]["call_mode"], "flow");
    }
    assert_eq!(
        with_fonso["route"]["scope"]["attributes"]["agent_id"],
        "agent-a"
    );
    assert_eq!(with_fonso["reply"]["tools"], install["reply"]["tools"]);
    assert!(without_fonso["route"]["scope"]["attributes"]["agent_id"].is_null());
    assert!(
        !without_fonso["reply"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["name"] == PLUGIN_READ)
    );
}
