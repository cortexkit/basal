//! Run the public skill's examples through the real capture-mode dry runner.

mod common;

use basal_core::dry_run_text::{CAPTURED_CODE, CAPTURED_MESSAGE};
use basal_module::dryrun::{DryRunRequest, DryTrigger, Mode};
use common::{Options, T0, fixture};
use serde_json::json;

const SKILL: &str = include_str!("../../../skills/flows/SKILL.md");
const EXAMPLE_AGENT: &str = "agent_0000000000000000";

#[test]
fn skill_flow_examples_pass_install_validation() {
    assert!(
        SKILL.len() < 16 * 1024,
        "the flows skill must be under 16 KiB"
    );
    let f = fixture("flows-skill", Options::default());
    f.catalog.add_agent(EXAMPLE_AGENT);

    // Every `json` fence is a manifest, paired with the next `js` fence under
    // the same heading. Put this marker immediately above an intentionally
    // invalid manifest fence to skip it and its script.
    const SKIP: &str = "<!-- invalid-flow-example -->";
    let mut previous = "";
    let mut heading = "(before first heading)";
    let mut manifest: Option<(String, String)> = None;
    let mut validated = 0;
    let mut lines = SKILL.split_inclusive('\n').enumerate();
    while let Some((index, line)) = lines.next() {
        let line = line.trim();
        if line.starts_with('#') && line.trim_start_matches('#').starts_with(' ') {
            assert!(manifest.is_none(), "{heading}: missing paired js fence");
            heading = line.trim_start_matches('#').trim();
        }
        let marker = line.chars().next();
        if let Some(marker @ ('`' | '~')) = marker {
            let fence_len = line.len() - line.trim_start_matches(marker).len();
            if fence_len >= 3 {
                let language = line[fence_len..].split_whitespace().next();
                let mut body = String::new();
                loop {
                    let (_, content) = lines.next().unwrap_or_else(|| {
                        panic!("{heading}, line {}: unclosed code fence", index + 1)
                    });
                    let closing = content.trim();
                    if closing.len() >= fence_len && closing.chars().all(|c| c == marker) {
                        break;
                    }
                    body.push_str(content);
                }
                if let Some((label, manifest)) = manifest.take() {
                    assert_eq!(language, Some("js"), "{label}: missing paired js fence");
                    validate(&f, &label, manifest, body);
                    validated += 1;
                } else if language == Some("json") && previous != SKIP {
                    manifest = Some((format!("{heading}, line {}", index + 1), body));
                }
                previous = "";
                continue;
            }
        }
        previous = line;
    }
    assert!(manifest.is_none(), "{heading}: missing paired js fence");
    assert!(validated > 0, "no flows skill examples were validated");
}

fn validate(f: &common::Fixture, label: &str, manifest: String, script: String) {
    // Use one synthetic fire so the script runs even when the clock would
    // produce no scheduled fires. Capture mode never sends its sink calls.
    let report = f
        .module
        .dry
        .run(&DryRunRequest {
            script,
            manifest,
            author: EXAMPLE_AGENT.into(),
            loop_override: false,
            mode: Mode::Capture,
            trigger: DryTrigger::Synthetic(
                json!({"kind": "schedule", "due": "2026-05-01T00:00:00Z"}),
            ),
            now_ms: T0,
        })
        .unwrap_or_else(|error| panic!("{label}: example refused: {error}"));
    let run = &report["runs"][0];
    let calls = run["calls"]
        .as_array()
        .unwrap_or_else(|| panic!("{label}: example did not run: {report}"));
    assert_eq!(
        run["calls_total"],
        json!(calls.len()),
        "{label}: truncated dry run"
    );
    for call in calls {
        let rejection = &call["outcome"]["rejected"];
        assert!(
            rejection.is_null() || rejection == CAPTURED_CODE,
            "{label}: call refused: {call}"
        );
    }
    // Awaiting a captured external call can stop a valid script. Do not
    // accept a syntax error or another script failure as a normal capture.
    let capture_error = format!("HostError: {CAPTURED_MESSAGE}");
    let stopped_at_capture = calls.iter().any(|call| call["action"] == CAPTURED_CODE)
        && run["state"] == "failed"
        && run["error"]["kind"] == "script"
        && run["error"]["detail"]
            .as_str()
            .and_then(|detail| detail.lines().next())
            == Some(capture_error.as_str());
    assert!(
        run["state"] == "succeeded" || stopped_at_capture,
        "{label}: script failed: {run}"
    );
}
