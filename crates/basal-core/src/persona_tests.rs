use serde_json::{Value, json};

use super::*;
use crate::manifest::{OpRef, TargetAuthority};

// Exercise the pure rules independently, even when admission requires two
// restricted grants to appear together (such as a room sink and its audience).
fn manifest(grants: Value) -> Manifest {
    let mut value = json!({
        "id": "persona-test", "version": 1, "purpose": "Check persona grants",
        "trigger": {"events": [{"module": "demo", "name": "ready", "version": 1}]}
    });
    value
        .as_object_mut()
        .unwrap()
        .extend(grants.as_object().unwrap().clone());
    serde_json::from_value(value).unwrap()
}

fn observations<const N: usize>(entries: [(&str, &str, OpObservation); N]) -> OpKinds {
    entries
        .into_iter()
        .map(|(module, op, observation)| ((module.into(), op.into()), observation))
        .collect()
}

const QUERY: OpObservation = OpObservation::Resolved {
    kind: OpKind::Query,
    model_tool: false,
};
const MUTATE: OpObservation = OpObservation::Resolved {
    kind: OpKind::Mutate,
    model_tool: false,
};
const MODEL_TOOL: OpObservation = OpObservation::Resolved {
    kind: OpKind::Query,
    model_tool: true,
};

fn assert_bound(manifest: &Manifest, kinds: &OpKinds, code: &'static str) {
    assert_eq!(persona_bound(manifest, kinds), Err(BoundViolation { code }));
}

#[test]
fn bound_01_unresolved_op() {
    let m = manifest(json!({"ops": [{"module": "demo", "op": "read"}]}));
    let kinds = observations([("demo", "read", OpObservation::Unresolved)]);
    assert_bound(&m, &kinds, "bound_op_unresolved");
    assert_bound(&m, &OpKinds::new(), "bound_op_unresolved");
}

#[test]
fn bound_02_model_tool() {
    let m = manifest(json!({"ops": [{"module": "demo", "op": "read"}]}));
    assert_bound(
        &m,
        &observations([("demo", "read", MODEL_TOOL)]),
        "bound_op_model_tool",
    );
}

#[test]
fn bound_03_model_cost() {
    let m = manifest(json!({"model_cost_usd": {"per_run": 0.1, "usd": 1.0, "window": "1h"}}));
    assert_bound(&m, &OpKinds::new(), "bound_model_cost");
}

#[test]
fn bound_04_for_target_without_audience() {
    // Construct the op on the typed manifest; decode requires an audience.
    let mut m = manifest(json!({}));
    m.ops.push(OpRef {
        module: "demo".into(),
        op: "write".into(),
        for_target: Some(TargetAuthority::Delegate),
    });
    assert_bound(
        &m,
        &observations([("demo", "write", MUTATE)]),
        "bound_op_for_target",
    );
}

#[test]
fn bound_05_net() {
    let m = manifest(json!({"net": {"fetch": [{"host": "example.com"}]}}));
    assert_bound(&m, &OpKinds::new(), "bound_net");
}

#[test]
fn bound_06_fs_write() {
    let m = manifest(json!({"fs": {"write": ["/work"]}}));
    assert_bound(&m, &OpKinds::new(), "bound_fs_write");
}

#[test]
fn bound_07_fs_or_git_read() {
    for grant in [
        json!({"fs": {"read": ["/work"]}}),
        json!({"git": {"read": ["/work"]}}),
    ] {
        assert_bound(&manifest(grant), &OpKinds::new(), "bound_fs_read");
    }
}

#[test]
fn bound_08_private_content_providers() {
    let m = manifest(json!({"private_content_providers": ["example-provider"]}));
    assert_bound(&m, &OpKinds::new(), "bound_private_content_providers");
}

#[test]
fn bound_09_claims() {
    let m = manifest(json!({"claims": [{"agent": "$self", "source_kind": "example"}]}));
    assert_bound(&m, &OpKinds::new(), "bound_claims");
}

#[test]
fn bound_11_facts_about_another_agent() {
    let m = manifest(json!({"facts": {"targets": ["$self", "agent_a"]}}));
    assert_bound(&m, &OpKinds::new(), "bound_facts");
}

#[test]
fn bound_12_room_sink() {
    let m = manifest(json!({"sinks": [{"kind": "room", "room_id": "room_a"}]}));
    assert_bound(&m, &OpKinds::new(), "bound_sink_room");
}

#[test]
fn bound_13_digest_target() {
    let m = manifest(json!({"sinks": [{"agent": "agent_a", "digest_max": "silent"}]}));
    assert_bound(&m, &OpKinds::new(), "bound_sink_target");
}

#[test]
fn bound_14_break_through() {
    let m = manifest(
        json!({"sinks": [{"agent": "$self", "digest_max": "wake", "break_through": true}]}),
    );
    assert_bound(&m, &OpKinds::new(), "bound_break_through");
}

#[test]
fn bound_15_board_target() {
    let m = manifest(json!({"board": [{"agent": "agent_a", "title": "My work"}]}));
    assert_bound(&m, &OpKinds::new(), "bound_board_target");
}

#[test]
fn bound_16_status_target() {
    let m = manifest(json!({"status": ["agent_a"]}));
    assert_bound(&m, &OpKinds::new(), "bound_status_target");
}

#[test]
fn bound_17_board_read_target() {
    let m = manifest(json!({"board_read": ["agent_a"]}));
    assert_bound(&m, &OpKinds::new(), "bound_board_read_target");
}

#[test]
fn bound_18_audience_beyond_self() {
    for audience in [
        json!({"kind": "workspace", "id": "workspace-a"}),
        json!({"kind": "global"}),
        json!({"kind": "agent", "id": "agent_0123456789abcdef"}),
    ] {
        assert_bound(
            &manifest(json!({"audience": audience})),
            &OpKinds::new(),
            "bound_audience",
        );
    }
}

#[test]
fn bound_19_max_targets() {
    let m = manifest(json!({"max_targets": 1}));
    assert_bound(&m, &OpKinds::new(), "bound_max_targets");
}

#[test]
fn bound_20_template_or_params() {
    for grants in [
        json!({"template": {}}),
        json!({"params": {"m": {"type": "string"}}}),
    ] {
        assert_bound(&manifest(grants), &OpKinds::new(), "bound_template");
    }
}

#[test]
fn bound_model_cost_precedes_room() {
    let m = manifest(json!({
        "model_cost_usd": {"per_run": 0.1, "usd": 1.0, "window": "1h"},
        "sinks": [{"kind": "room", "room_id": "room_a"}]
    }));
    assert_bound(&m, &OpKinds::new(), "bound_model_cost");
}

#[test]
fn bound_template_precedes_unresolved_op() {
    let m = manifest(json!({
        "params": {"m": {"type": "string"}},
        "ops": [{"module": "$params.m", "op": "read"}]
    }));
    assert_bound(
        &m,
        &observations([("$params.m", "read", OpObservation::Unresolved)]),
        "bound_template",
    );
}

#[test]
fn bound_template_rejects_grant_placeholders_even_with_defaults() {
    let m = manifest(json!({
        "params": {"m": {"type": "enum", "values": ["plexus"], "default": "plexus"}},
        "template": {"max_per_agent": 1, "max_lifetime": "1h"},
        "ops": [{"module": "$params.m", "op": "read"}]
    }));
    assert_bound(&m, &OpKinds::new(), "bound_template");
}

#[test]
fn bound_unresolved_precedes_model_tool_even_if_listed_second() {
    let m = manifest(json!({"ops": [
        {"module": "demo", "op": "model"}, {"module": "demo", "op": "unknown"}
    ]}));
    let kinds = observations([
        ("demo", "model", MODEL_TOOL),
        ("demo", "unknown", OpObservation::Unresolved),
    ]);
    assert_bound(&m, &kinds, "bound_op_unresolved");
}

#[test]
fn bound_allows_empty_grants_and_self_targets() {
    let m = manifest(json!({
        "fs": {}, "git": {}, "net": {}, "facts": {"targets": []},
        "ops": [{"module": "demo", "op": "write"}],
        "sinks": [{"agent": "$self", "digest_max": "wake"}, {"kind": "wait"}],
        "board": [{"agent": "$self", "title": "My work"}],
        "status": ["$self"], "board_read": ["$self"]
    }));
    assert_eq!(
        persona_bound(&m, &observations([("demo", "write", MUTATE)])),
        Ok(())
    );
}

#[test]
fn bound_allows_own_agent_audience_and_targets() {
    let m = Manifest::decode(
        r#"{
            "id": "persona-test", "version": 1, "purpose": "Check persona grants",
            "trigger": {"events": [{"module": "demo", "name": "ready", "version": 1}]},
            "audience": {"kind": "agent", "id": "$self"},
            "sinks": [{"agent": "$audience", "digest_max": "silent"}],
            "board": [{"agent": "$audience", "title": "My work"}],
            "status": ["$audience"], "board_read": ["$audience"]
        }"#,
    )
    .unwrap();
    assert_eq!(persona_bound(&m, &OpKinds::new()), Ok(()));
}

#[test]
fn bound_allows_board_tidy_manifest() {
    let m = Manifest::decode(include_str!("../../../templates/board-tidy/manifest.json")).unwrap();
    let kinds = m
        .ops
        .iter()
        .map(|op| ((op.module.clone(), op.op.clone()), QUERY))
        .collect();
    assert_eq!(persona_bound(&m, &kinds), Ok(()));
}

#[test]
fn bound_allows_non_private_facts_for_self() {
    for grants in [
        json!({"facts": {"targets": ["$self"]}}),
        json!({
            "audience": {"kind": "agent", "id": "$self"},
            "facts": {"targets": ["$audience"]}
        }),
        json!({"facts": {"targets": [], "text": true}}),
    ] {
        assert_eq!(persona_bound(&manifest(grants), &OpKinds::new()), Ok(()));
    }
}

#[test]
fn bound_refuses_private_facts_even_for_self() {
    let m = manifest(json!({"facts": {"targets": ["$self"], "text": true}}));
    assert_bound(&m, &OpKinds::new(), "bound_facts");
}

#[test]
fn bound_refuses_workspace_audience_with_facts() {
    let m = manifest(json!({
        "audience": {"kind": "workspace", "id": "workspace-a"},
        "facts": {"targets": ["$self"]}
    }));
    assert_bound(&m, &OpKinds::new(), "bound_audience");

    let m = manifest(json!({
        "audience": {"kind": "workspace", "id": "workspace-a"},
        "facts": {"targets": ["$audience"]}
    }));
    assert_bound(&m, &OpKinds::new(), "bound_facts");
}

#[test]
fn bound_audience_placeholder_requires_own_agent_audience() {
    for (grant, code) in [
        (
            json!({"sinks": [{"agent": "$audience", "digest_max": "silent"}]}),
            "bound_sink_target",
        ),
        (
            json!({"board": [{"agent": "$audience", "title": "My work"}]}),
            "bound_board_target",
        ),
        (json!({"status": ["$audience"]}), "bound_status_target"),
        (
            json!({"board_read": ["$audience"]}),
            "bound_board_read_target",
        ),
    ] {
        assert_bound(&manifest(grant.clone()), &OpKinds::new(), code);

        let mut broader_audience = grant;
        broader_audience["audience"] = json!({"kind": "global"});
        assert_bound(&manifest(broader_audience), &OpKinds::new(), code);
    }
}

fn assert_growth(
    prev: &Manifest,
    prev_kinds: Option<&OpKinds>,
    next: &Manifest,
    kinds: &OpKinds,
    expected: &[(&str, &str)],
) {
    use crate::classify_cost::ToolPolicies;
    use crate::grant_growth::{GrantVersion, compare};

    let policies = ToolPolicies::new();
    let grew = compare(
        GrantVersion {
            manifest: prev,
            kinds: prev_kinds,
            policies: &policies,
        },
        GrantVersion {
            manifest: next,
            kinds: Some(kinds),
            policies: &policies,
        },
    );
    let items: Vec<_> = grew
        .iter()
        .map(|g| (g.kind.as_str(), g.item.as_str()))
        .collect();
    assert_eq!(items, expected);
}

#[test]
fn growth_op_added() {
    let prev = manifest(json!({"ops": [{"module": "a", "op": "write"}]}));
    let next = manifest(json!({"ops": [{"module": "b", "op": "write"}]}));
    assert_growth(
        &prev,
        None,
        &next,
        &observations([("b", "write", MUTATE)]),
        &[("op_added", "b.write")],
    );
}

#[test]
fn growth_op_mutate() {
    let m = manifest(json!({"ops": [{"module": "demo", "op": "update"}]}));
    let prev_kinds = observations([("demo", "update", QUERY)]);
    let kinds = observations([("demo", "update", MUTATE)]);
    assert_growth(
        &m,
        Some(&prev_kinds),
        &m,
        &kinds,
        &[("op_mutate", "demo.update")],
    );
    assert_growth(&m, Some(&kinds), &m, &kinds, &[]);
    assert_growth(&m, Some(&kinds), &m, &prev_kinds, &[]);
}

#[test]
fn growth_unobserved_baseline_counts_only_retained_mutate_ops() {
    let prev = manifest(json!({"ops": [
        {"module": "demo", "op": "removed"}, {"module": "demo", "op": "write"},
        {"module": "demo", "op": "read"}
    ]}));
    let next = manifest(json!({"ops": [
        {"module": "demo", "op": "write"}, {"module": "demo", "op": "read"}
    ]}));
    let kinds = observations([("demo", "write", MUTATE), ("demo", "read", QUERY)]);
    assert_growth(&prev, None, &next, &kinds, &[("op_mutate", "demo.write")]);
    assert_growth(&prev, Some(&OpKinds::new()), &next, &kinds, &[]);
}

#[test]
fn growth_first_digest_only_adds_sink() {
    let prev = manifest(json!({}));
    let next = manifest(json!({"sinks": [{"agent": "$self", "digest_max": "wake"}]}));
    assert_growth(
        &prev,
        None,
        &next,
        &OpKinds::new(),
        &[("sink_added", "digest")],
    );
}

#[test]
fn growth_added_digest_recipient_reports_kind_once() {
    let prev = manifest(json!({"sinks": [{"agent": "$self", "digest_max": "piggyback"}]}));
    let next = manifest(json!({"sinks": [
        {"agent": "$self", "digest_max": "piggyback"},
        {"agent": "agent_a", "digest_max": "silent"},
        {"agent": "agent_b", "digest_max": "silent"}
    ]}));
    assert_growth(
        &prev,
        None,
        &next,
        &OpKinds::new(),
        &[("sink_added", "digest")],
    );
    assert_growth(&next, None, &prev, &OpKinds::new(), &[]);
}

#[test]
fn growth_added_second_room() {
    let prev = manifest(json!({"sinks": [{"kind": "room", "room_id": "room_a"}]}));
    let next = manifest(json!({"sinks": [
        {"kind": "room", "room_id": "room_a"}, {"kind": "room", "room_id": "room_b"}
    ]}));
    assert_growth(
        &prev,
        None,
        &next,
        &OpKinds::new(),
        &[("sink_added", "room")],
    );
    assert_growth(&next, None, &prev, &OpKinds::new(), &[]);
}

#[test]
fn growth_replacing_a_sink_identity_at_the_same_count() {
    let prev = manifest(json!({"sinks": [
        {"kind": "room", "room_id": "room_a"}, {"agent": "$audience", "digest_max": "silent"}
    ]}));
    let next = manifest(json!({"sinks": [
        {"kind": "room", "room_id": "room_b"}, {"agent": "$self", "digest_max": "silent"}
    ]}));
    assert_growth(
        &prev,
        None,
        &next,
        &OpKinds::new(),
        &[("sink_added", "digest"), ("sink_added", "room")],
    );
}

#[test]
fn growth_digest_louder_compares_each_recipient_and_full_order() {
    let at_cap = |cap| {
        manifest(json!({"sinks": [
            {"agent": "$self", "digest_max": "silent"}, {"agent": "agent_a", "digest_max": cap}
        ]}))
    };
    let silent = at_cap("silent");
    let piggyback = at_cap("piggyback");
    let wake = at_cap("wake");
    let kinds = OpKinds::new();
    assert_growth(
        &silent,
        None,
        &piggyback,
        &kinds,
        &[("digest_louder", "piggyback")],
    );
    assert_growth(
        &piggyback,
        None,
        &wake,
        &kinds,
        &[("digest_louder", "wake")],
    );
    assert_growth(&wake, None, &piggyback, &kinds, &[]);
    let same_max = manifest(json!({"sinks": [
        {"agent": "agent_a", "digest_max": "wake"}, {"agent": "$self", "digest_max": "piggyback"}
    ]}));
    assert_growth(
        &wake,
        None,
        &same_max,
        &kinds,
        &[("digest_louder", "piggyback")],
    );
}

#[test]
fn growth_target_added_compares_target_identities() {
    let prev = manifest(json!({"status": ["agent_a"]}));
    let next = manifest(json!({
        "board": [{"agent": "$self", "title": "My work"}],
        "status": ["$self"], "board_read": ["$self"]
    }));
    let kinds = OpKinds::new();
    assert_growth(
        &prev,
        None,
        &next,
        &kinds,
        &[
            ("target_added", "board"),
            ("target_added", "board_read"),
            ("target_added", "status"),
        ],
    );
    assert_growth(&next, None, &prev, &kinds, &[("target_added", "status")]);
    assert_growth(
        &manifest(json!({})),
        None,
        &prev,
        &kinds,
        &[("target_added", "status")],
    );
}

#[test]
fn growth_sorts_mixed_kinds_and_items() {
    let prev = manifest(json!({
        "ops": [{"module": "demo", "op": "update"}],
        "sinks": [{"agent": "$self", "digest_max": "piggyback"}]
    }));
    let next = manifest(json!({
        "ops": [
            {"module": "demo", "op": "update"}, {"module": "z", "op": "read"},
            {"module": "a", "op": "read"}
        ],
        "sinks": [
            {"agent": "$self", "digest_max": "wake"}, {"kind": "wait"},
            {"kind": "room", "room_id": "room_a"}
        ],
        "status": ["$self"]
    }));
    let prev_kinds = observations([("demo", "update", QUERY)]);
    let kinds = observations([
        ("demo", "update", MUTATE),
        ("z", "read", QUERY),
        ("a", "read", QUERY),
    ]);
    assert_growth(
        &prev,
        Some(&prev_kinds),
        &next,
        &kinds,
        &[
            ("digest_louder", "wake"),
            ("op_added", "a.read"),
            ("op_added", "z.read"),
            ("op_mutate", "demo.update"),
            ("sink_added", "room"),
            ("sink_added", "wait"),
            ("target_added", "status"),
        ],
    );
}

#[test]
fn a_catalog_installation_covers_changes_in_agent_coordination_alone() {
    let refused = Err(BoundViolation {
        code: "bound_op_mutates",
    });
    for (module, kind, expected) in [
        ("prefrontal", MUTATE, Ok(())),
        ("prefrontal", QUERY, Ok(())),
        ("demo", QUERY, Ok(())),
        ("demo", MUTATE, refused),
    ] {
        let m = manifest(json!({"ops": [{"module": module, "op": "act"}]}));
        let kinds = observations([(module, "act", kind)]);
        assert_eq!(catalog_install_bound(&m, &kinds), expected, "{module}");
        // A persona that a module registers keeps its own rules.
        assert_eq!(persona_bound(&m, &kinds), Ok(()), "{module}");
    }
}
