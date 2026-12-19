//! Service Connections' recorded plugin replies through the real supervisor.
//!
//! This harness has a scripted worker, not a JavaScript engine. The assertions
//! cover the exact delivery frames the real codemode prelude resolves as tool
//! values or turns into `HostError` objects with `code` and `detail` fields.

use super::*;

const CATALOG: &[u8] =
    include_bytes!("../../../../test-vectors/plexus-plugin-codemode-v2-pretag/catalog.json");
const STRUCTURED: &[u8] = include_bytes!(
    "../../../../test-vectors/plexus-plugin-codemode-v2-pretag/success-structured.json"
);
const JSON_TEXT: &[u8] = include_bytes!(
    "../../../../test-vectors/plexus-plugin-codemode-v2-pretag/success-json-text.json"
);
const PROSE: &[u8] =
    include_bytes!("../../../../test-vectors/plexus-plugin-codemode-v2-pretag/success-prose.json");
const NOT_NEGOTIATED: &[u8] = include_bytes!(
    "../../../../test-vectors/plexus-plugin-codemode-v2-pretag/success-not-negotiated.json"
);
const CARD_DECLINED: &[u8] =
    include_bytes!("../../../../test-vectors/plexus-plugin-codemode-v2-pretag/card-declined.json");
const VENDOR_ERROR: &[u8] =
    include_bytes!("../../../../test-vectors/plexus-plugin-codemode-v2-pretag/vendor-error.json");
const OUTCOME_UNKNOWN: &[u8] = include_bytes!(
    "../../../../test-vectors/plexus-plugin-codemode-v2-pretag/outcome-unknown.json"
);

fn record(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).expect("recorded plugin reply is JSON")
}

fn fixture(names: &[&str]) -> Fixture {
    let f = Fixture::new();
    f.host.content_results.store(true, Ordering::SeqCst);
    let catalog = record(CATALOG);
    let rows = catalog["reply"]["tools"].as_array().unwrap();
    let tools: Vec<_> = names
        .iter()
        .map(|name| {
            let row = rows
                .iter()
                .find(|row| row["name"] == *name)
                .unwrap_or_else(|| panic!("{name} is absent from the recorded catalog"));
            assert_eq!(row["result_format"], "tool-result/v1");
            f.catalog.set_op(
                "plexus",
                name,
                OpDecl {
                    kind: Some(OpKind::Query),
                    cause_echo: false,
                    shell_capable: false,
                },
            );
            (*name, "plexus", *name, row["input_schema"].clone())
        })
        .collect();
    f.start(&tools, Limits::default(), 100_000);
    let ParentMessage::Activate(request) = f.parent.recv_timeout(TIMEOUT).unwrap() else {
        panic!("plugin run did not activate")
    };
    assert_eq!(request.profile, Profile::Codemode);
    assert_eq!(
        request.tools.iter().map(String::as_str).collect::<Vec<_>>(),
        names
    );
    f
}

fn send_recorded_reply(f: &Fixture, position: u64, recorded: &Value) {
    let name = recorded["request"]["name"].as_str().unwrap();
    f.issue(position, name, recorded["request"]["arguments"].clone());
    let attempt = f.attempt();
    assert_eq!(attempt.module, "plexus");
    assert_eq!(attempt.op, name);
    attempt.reply.send(Ok(recorded["reply"].clone())).unwrap();
}

#[test]
fn plugin_success_vectors_deliver_the_values_a_program_reads() {
    let f = fixture(&["zeta_search"]);
    for (position, (label, bytes)) in [
        ("success-structured.json", STRUCTURED),
        ("success-json-text.json", JSON_TEXT),
        ("success-prose.json", PROSE),
        ("success-not-negotiated.json", NOT_NEGOTIATED),
    ]
    .into_iter()
    .enumerate()
    {
        let recorded = record(bytes);
        assert_eq!(recorded["route"]["call_mode"], "codemode", "{label}");
        if label == "success-not-negotiated.json" {
            assert_eq!(recorded["route"]["consumer_capabilities"], Value::Null);
        } else {
            assert_eq!(
                recorded["route"]["consumer_capabilities"],
                json!(["tool-result/v1"]),
                "{label}"
            );
        }
        send_recorded_reply(&f, position as u64, &recorded);
        let delivery = f.delivery();
        assert_eq!(delivery.settlement, Settlement::Fulfilled, "{label}");
        let actual: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
        let expected = if label == "success-prose.json" {
            assert_eq!(
                recorded["reply"]["content"],
                json!([{"type":"text","text":"Saved the draft."}])
            );
            json!("Saved the draft.")
        } else {
            recorded["reply"]["structuredContent"].clone()
        };
        assert_eq!(actual, expected, "{label}");
        match label {
            "success-structured.json" => {
                assert_eq!(actual["documents"][0]["owner"]["name"], "Ada");
                assert_eq!(actual["total"], 1);
            }
            "success-json-text.json" => {
                // This is the value from which a program evaluates `r.body`.
                assert_eq!(actual["body"], "Ship it");
                assert_eq!(actual["id"], "c9");
            }
            "success-not-negotiated.json" => {
                // It is valid tool-result/v1, but its structured value wraps
                // the result under `response` and has no top-level `documents`.
                assert_eq!(actual["response"]["total"], 1);
                assert!(actual.get("documents").is_none());
            }
            _ => {}
        }
    }
    assert!(f.calls().iter().all(|call| call.outcome == Outcome::Ok));
    f.finish("null");
    assert_eq!(f.terminal()["status"], "completed");
}

#[test]
fn plugin_failure_vectors_reject_with_the_provider_error_code() {
    let f = fixture(&["zeta_remove", "zeta_search"]);
    for (position, (label, recorded, code)) in [
        (
            "card-declined.json",
            record(CARD_DECLINED),
            "consent_denied",
        ),
        ("vendor-error.json", record(VENDOR_ERROR), "mcp_tool_error"),
        (
            "outcome-unknown.json",
            record(OUTCOME_UNKNOWN),
            "outcome_unknown",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let reply = recorded["reply"].clone();
        send_recorded_reply(&f, position as u64, &recorded);
        let delivery = f.delivery();
        assert_eq!(delivery.settlement, Settlement::Rejected, "{label}");
        let error: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
        // The codemode prelude exposes this field to JavaScript as `e.code`.
        assert_eq!(error["code"], code, "{label}");
        assert_eq!(error["detail"], reply["structuredContent"], "{label}");
        assert_eq!(error["message"], reply["content"][0]["text"], "{label}");
        // A provider's outcome_unknown error code is not basal's own
        // OutcomeUnknown classification: both the frame and call row say error.
        assert_eq!(error["outcome"], "error", "{label}");
        assert_eq!(f.calls()[position].outcome, Outcome::Error, "{label}");
        assert_eq!(f.calls()[position].code.as_deref(), Some(code), "{label}");
    }
    f.finish("null");
    assert_eq!(f.terminal()["status"], "completed");
}
