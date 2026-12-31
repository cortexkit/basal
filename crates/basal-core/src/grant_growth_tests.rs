use serde_json::{Value, json};

use super::*;

fn manifest(grants: Value) -> Manifest {
    let mut value = json!({
        "id": "growth-test", "version": 1, "purpose": "Compare version grants",
        "trigger": {"events": [{"module": "demo", "name": "ready", "version": 1}]}
    });
    value
        .as_object_mut()
        .unwrap()
        .extend(grants.as_object().unwrap().clone());
    // Test the comparison in isolation from package- and host-specific admission.
    serde_json::from_value(value).unwrap()
}

fn items(growth: &[Growth]) -> Vec<(&str, &str)> {
    growth
        .iter()
        .map(|g| (g.kind.as_str(), g.item.as_str()))
        .collect()
}

fn growth_for(prev: Value, next: Value) -> Vec<Growth> {
    let policies = ToolPolicies::new();
    let kinds = OpKinds::new();
    compare(
        GrantVersion {
            manifest: &manifest(prev),
            kinds: Some(&kinds),
            policies: &policies,
        },
        GrantVersion {
            manifest: &manifest(next),
            kinds: Some(&kinds),
            policies: &policies,
        },
    )
}

fn assert_growth(prev: Value, next: Value, expected: &[(&str, &str)]) {
    assert_eq!(items(&growth_for(prev, next)), expected);
}

#[test]
fn delegate_added() {
    let before = json!({"ops": [{"module": "demo", "op": "write"}]});
    let after = json!({"ops": [{"module": "demo", "op": "write", "for_target": "delegate"}]});
    assert_growth(
        before.clone(),
        after.clone(),
        &[("delegate_added", "demo.write")],
    );
    assert_growth(after.clone(), before, &[]);
    assert_growth(
        json!({}),
        after,
        &[("delegate_added", "demo.write"), ("op_added", "demo.write")],
    );
}

#[test]
fn unresolved_or_missing_next_op_kind_may_mutate() {
    let manifest = manifest(json!({"ops": [{"module": "demo", "op": "write"}]}));
    let key = ("demo".into(), "write".into());
    let query = OpKinds::from([(
        key.clone(),
        OpObservation::Resolved {
            kind: OpKind::Query,
            model_tool: false,
        },
    )]);
    let mutate = OpKinds::from([(
        key.clone(),
        OpObservation::Resolved {
            kind: OpKind::Mutate,
            model_tool: false,
        },
    )]);
    let unresolved = OpKinds::from([(key, OpObservation::Unresolved)]);
    let no_row = OpKinds::new();
    let policies = ToolPolicies::new();
    for next in [&unresolved, &no_row] {
        for (prev, expected) in [
            (&query, &[("op_mutate", "demo.write")][..]),
            (&mutate, &[]),
            (&unresolved, &[]),
        ] {
            let grew = compare(
                GrantVersion {
                    manifest: &manifest,
                    kinds: Some(prev),
                    policies: &policies,
                },
                GrantVersion {
                    manifest: &manifest,
                    kinds: Some(next),
                    policies: &policies,
                },
            );
            assert_eq!(items(&grew), expected);
        }
    }
}

#[test]
fn digest_louder_is_per_recipient_and_deduplicated() {
    let caps = |a, b| {
        json!({"sinks": [
            {"agent": "a", "digest_max": a}, {"agent": "b", "digest_max": b}
        ]})
    };
    assert_growth(
        caps("silent", "wake"),
        caps("wake", "wake"),
        &[("digest_louder", "wake")],
    );
    assert_growth(
        caps("silent", "piggyback"),
        caps("wake", "wake"),
        &[("digest_louder", "wake")],
    );
}

#[test]
fn break_through() {
    let digest = |on| json!({"sinks": [{"agent": "a", "digest_max": "wake", "break_through": on}]});
    assert_growth(digest(false), digest(true), &[("break_through", "a")]);
    assert_growth(digest(true), digest(false), &[]);
}

#[test]
fn room_mentions_added() {
    let room =
        |mentions| json!({"sinks": [{"kind": "room", "room_id": "room_a", "mentions": mentions}]});
    assert_growth(
        room(vec!["a", "b"]),
        room(vec!["a", "c"]),
        &[("room_mentions_added", "room_a")],
    );
    assert_growth(room(vec!["a", "b"]), room(vec!["b", "a"]), &[]);
    assert_growth(room(vec!["a", "b"]), room(vec!["b"]), &[]);
}

#[test]
fn notice_sink_added() {
    assert_growth(
        json!({}),
        json!({"sinks": [{"kind": "notice", "severity_max": "attention"}]}),
        &[("notice_sink_added", "notice")],
    );
}

#[test]
fn notice_louder() {
    let notice = |severity| json!({"sinks": [{"kind": "notice", "severity_max": severity}]});
    assert_growth(
        notice("info"),
        notice("attention"),
        &[("notice_louder", "attention")],
    );
    assert_growth(notice("attention"), notice("info"), &[]);
}

#[test]
fn two_new_board_targets_report_one_entry() {
    let old = json!({"board": [{"agent": "a", "title": "Old title"}]});
    let new =
        json!({"board": [{"agent": "a", "title": "New title"}, {"agent": "b"}, {"agent": "c"}]});
    assert_growth(old.clone(), new.clone(), &[("target_added", "board")]);
    assert_growth(new, old, &[]);
}

#[test]
fn max_targets_higher() {
    assert_growth(
        json!({"max_targets": 2}),
        json!({"max_targets": 3}),
        &[("max_targets_higher", "3")],
    );
    assert_growth(json!({"max_targets": 3}), json!({"max_targets": 2}), &[]);
}

#[test]
fn facts_added() {
    assert_growth(
        json!({}),
        json!({"facts": {"targets": ["a"], "text": true}}),
        &[
            ("facts_added", "facts"),
            ("facts_target_added", "a"),
            ("facts_text", "text"),
        ],
    );
}

#[test]
fn facts_target_added() {
    assert_growth(
        json!({"facts": {"targets": ["a", "b"]}}),
        json!({"facts": {"targets": ["a", "c"]}}),
        &[("facts_target_added", "c")],
    );
    assert_growth(
        json!({"facts": {"targets": ["a", "b"]}}),
        json!({"facts": {"targets": ["b"]}}),
        &[],
    );
}

#[test]
fn facts_text() {
    let before = json!({"facts": {"targets": ["a"]}});
    let after = json!({"facts": {"targets": ["a"], "text": true}});
    assert_growth(before.clone(), after.clone(), &[("facts_text", "text")]);
    assert_growth(after, before, &[]);
}

#[test]
fn secret_added_when_target_or_selector_changes() {
    let prev =
        json!({"secrets": [{"provider": "demo", "target": {"origin": "https://old.example"}}]});
    let next =
        json!({"secrets": [{"provider": "demo", "target": {"origin": "https://new.example"}}]});
    assert_growth(
        prev,
        next,
        &[(
            "secret_added",
            r#"provider:demo {"origin":"https://new.example"}"#,
        )],
    );
    assert_growth(
        json!({"secrets": [{"name": "demo", "target": {"origin": "https://new.example"}}]}),
        json!({"secrets": [{"credential": "demo", "target": {"origin": "https://new.example"}}]}),
        &[(
            "secret_added",
            r#"credential:demo {"origin":"https://new.example"}"#,
        )],
    );
}

#[test]
fn secret_changed_compares_effective_methods() {
    let old = json!({"secrets": [{"provider": "demo", "target": {"scheme": "https", "host": "api.example", "path": "/resource"}}]});
    let mut next = old.clone();
    next["secrets"][0]["methods"] = json!(["GET", "POST"]);
    assert_growth(
        old.clone(),
        next,
        &[(
            "secret_changed",
            r#"provider:demo {"scheme":"https","host":"api.example","path":"/resource"}"#,
        )],
    );
    let mut explicit_defaults = old.clone();
    explicit_defaults["secrets"][0]["methods"] = json!(["HEAD", "GET"]);
    assert_growth(explicit_defaults, old, &[]);
}

#[test]
fn web_host_added() {
    assert_growth(
        json!({"net": {"fetch": [{"host": "old.example"}]}}),
        json!({"net": {"fetch": [{"host": "new.example", "methods": ["POST"]}]}}),
        &[("web_host_added", "new.example")],
    );
}

#[test]
fn web_method_added() {
    let fetch = |methods| json!({"net": {"fetch": [{"host": "api.example", "methods": methods}]}});
    let default = json!({"net": {"fetch": [{"host": "api.example"}]}});
    assert_growth(
        default.clone(),
        fetch(vec!["GET", "POST"]),
        &[("web_method_added", "api.example POST")],
    );
    assert_growth(fetch(vec!["GET", "HEAD", "POST"]), default.clone(), &[]);
    assert_growth(default, fetch(vec!["HEAD", "GET"]), &[]);
    assert_growth(fetch(vec!["GET", "POST"]), fetch(vec!["POST", "GET"]), &[]);
}

#[test]
fn root_added_uses_path_components_and_access_set() {
    assert_growth(
        json!({"fs": {"read": ["~/a"]}, "git": {"read": ["~/a/b"]}}),
        json!({"fs": {"read": ["~/ab", "~/a/b"]}}),
        &[("root_added", "~/ab")],
    );
    assert_growth(
        json!({"fs": {"read": ["~/a"]}}),
        json!({"git": {"read": ["~/a"]}}),
        &[("root_added", "~/a")],
    );
}

#[test]
fn root_wider() {
    for (old, new) in [
        (
            json!({"fs": {"read": ["~/a/b"]}}),
            json!({"fs": {"read": ["~/a"]}}),
        ),
        (
            json!({"git": {"read": ["~/a/b"]}}),
            json!({"git": {"read": ["~/a"]}}),
        ),
        (
            json!({"fs": {"write": ["~/a/b"]}}),
            json!({"fs": {"write": ["~/a"]}}),
        ),
    ] {
        assert_growth(old.clone(), new.clone(), &[("root_wider", "~/a")]);
        assert_growth(new, old, &[]);
    }
}

#[test]
fn root_write_can_also_widen() {
    let old = json!({"fs": {"read": ["~/a/b"]}});
    assert_growth(
        old.clone(),
        json!({"fs": {"write": ["~/a/b"]}}),
        &[("root_write", "~/a/b")],
    );
    assert_growth(
        old.clone(),
        json!({"fs": {"write": ["~/a/b/c"]}}),
        &[("root_write", "~/a/b/c")],
    );
    assert_growth(
        old,
        json!({"fs": {"write": ["~/a"]}}),
        &[("root_wider", "~/a"), ("root_write", "~/a")],
    );
}

#[test]
fn audience_wider_by_order_or_changed_id() {
    let agent = json!({"audience": {"kind": "agent", "id": "a"}});
    let workspace = json!({"audience": {"kind": "workspace", "id": "w"}});
    let global = json!({"audience": {"kind": "global"}});
    assert_growth(
        agent.clone(),
        workspace.clone(),
        &[("audience_wider", "workspace")],
    );
    assert_growth(
        workspace.clone(),
        global.clone(),
        &[("audience_wider", "global")],
    );
    assert_growth(global, workspace.clone(), &[]);
    assert_growth(workspace.clone(), agent.clone(), &[]);
    assert_growth(
        agent,
        json!({"audience": {"kind": "agent", "id": "b"}}),
        &[("audience_wider", "agent")],
    );
    assert_growth(
        workspace,
        json!({"audience": {"kind": "workspace", "id": "other"}}),
        &[("audience_wider", "workspace")],
    );
}

#[test]
fn private_provider_added() {
    assert_growth(
        json!({"private_content_providers": ["a", "b"]}),
        json!({"private_content_providers": ["b", "c"]}),
        &[("private_provider_added", "c")],
    );
}

#[test]
fn claims_added() {
    assert_growth(
        json!({"claims": [{"agent": "a", "source_kind": "task"}]}),
        json!({"claims": [{"agent": "b", "source_kind": "task"}]}),
        &[("claims_added", r#"{"agent":"b","source_kind":"task"}"#)],
    );
}

#[test]
fn event_trigger_added_by_publisher_module() {
    let triggers = |module, name| json!({"trigger": {"events": [{"module": module, "name": name, "version": 1}]}});
    assert_growth(
        triggers("demo", "ready"),
        triggers("another", "ready"),
        &[("event_trigger_added", "another")],
    );
    assert_growth(triggers("demo", "ready"), triggers("demo", "changed"), &[]);
}

#[test]
fn unknown_template_members_and_parameter_types_stay_growth() {
    assert_growth(
        json!({"params": {"root": {"kind": "string"}}, "template": {"agent": "a"}}),
        json!({"params": {}, "template": {"agent": "b"}}),
        &[
            ("template_changed", "params"),
            ("template_changed", "template"),
        ],
    );
}

#[test]
fn narrower_and_equivalent_template_limits_do_not_grow() {
    let before = json!({"template": {"max_per_agent": 20, "max_lifetime": "24h"}});
    for template in [
        json!({"max_per_agent": 10, "max_lifetime": "12h", "max_live": 20}),
        json!({"max_per_agent": 20, "max_lifetime": "1d", "fire_is_due": false}),
        json!({"max_per_agent": 20, "max_lifetime": "01d", "max_live": null}),
    ] {
        assert_growth(before.clone(), json!({"template": template}), &[]);
    }
    assert_growth(
        json!({"template":{"max_per_agent":20,"max_lifetime":"until_stopped","max_live":50}}),
        json!({"template":{"max_per_agent":20,"max_lifetime":"365d","max_live":20}}),
        &[],
    );
}

#[test]
fn longer_template_lifetimes_do_not_grow() {
    let before = json!({"template":{"max_per_agent":20,"max_lifetime":"365d"}});
    for lifetime in ["730d", "until_stopped"] {
        let mut after = before.clone();
        after["template"]["max_lifetime"] = json!(lifetime);
        assert_growth(before.clone(), after, &[]);
    }
    for (before, after) in [("?", "7d"), ("7d", "?"), ("?", "!")] {
        assert_growth(
            json!({"template":{"max_lifetime":before}}),
            json!({"template":{"max_lifetime":after}}),
            &[("template_changed", "template")],
        );
    }
    assert_growth(
        json!({"template":{"max_lifetime":"?"}}),
        json!({"template":{"max_lifetime":"?"}}),
        &[],
    );
}

fn assert_template_text(before: Value, after: Value, item: &str, expected: &str) {
    let changes = growth_for(before, after);
    assert_eq!(
        json!(changes),
        json!([{"kind":"template_changed","item":item}]),
    );
    assert_eq!(
        crate::card_render::template_growth_text(&changes[0]).as_deref(),
        Some(expected),
    );
    assert_eq!(
        crate::card_render::growth_fact(&changes[0], &[]),
        json!({"label":"Permissions","value":expected}),
    );
}

#[test]
fn adding_or_removing_the_template_block_always_grows() {
    let plain = json!({});
    let template = json!({"template":{"max_per_agent":20,"max_lifetime":"365d"}});
    assert_template_text(
        template.clone(),
        plain.clone(),
        "template",
        "It no longer runs as copies that Fonsos start themselves.",
    );
    assert_template_text(
        plain,
        template,
        "template",
        "Fonsos can now start copies of it themselves.",
    );
}

#[test]
fn wider_template_limits_name_exactly_what_changed() {
    let before = json!({"template":{"max_per_agent":20,"max_lifetime":"365d","max_live":20}});
    for (field, value, sentence) in [
        (
            "max_per_agent",
            json!(100),
            "A Fonso can have up to 100 copies, before 20.",
        ),
        (
            "max_live",
            json!(50),
            "Up to 50 copies can run in all, before 20.",
        ),
        (
            "max_live",
            Value::Null,
            "There is no longer a total limit on copies. Before, up to 20 could run in all.",
        ),
        (
            "fire_is_due",
            json!(true),
            "Board items that wait for it now show its time as their due date.",
        ),
        (
            "future_limit",
            json!(true),
            "A template rule changed and may allow more than before.",
        ),
        (
            "max_lifetime",
            json!("?"),
            "A template rule changed and may allow more than before.",
        ),
    ] {
        let mut after = before.clone();
        after["template"][field] = value;
        assert_template_text(before.clone(), after, "template", sentence);
    }
    let mut before = before;
    let after = before.clone();
    before["template"]["fire_is_due"] = json!(true);
    assert_template_text(
        before,
        after,
        "template",
        "Board items that wait for it no longer show its time as their due date.",
    );
}

#[test]
fn parameter_bounds_compare_by_type_not_by_json_spelling() {
    for (wider, narrower) in [
        (
            json!({"type":"path","under":["~/Work","~/Pictures"]}),
            json!({"type":"path","under":["~/Work"]}),
        ),
        (
            json!({"type":"repo","under":["~/Work","$projects"]}),
            json!({"type":"repo","under":["$projects"]}),
        ),
        (
            json!({"type":"url","hosts":["old.example","new.example"]}),
            json!({"type":"url","hosts":["old.example"]}),
        ),
        (
            json!({"type":"duration","min":"1m","max":"1d"}),
            json!({"type":"duration","min":"120s","max":"24h"}),
        ),
        (
            json!({"type":"integer","min":-10,"max":5}),
            json!({"type":"integer","min":0,"max":5}),
        ),
        (
            json!({"type":"integer","min":0,"max":10}),
            json!({"type":"integer","min":0,"max":5}),
        ),
        (
            json!({"type":"string","max_bytes":100}),
            json!({"type":"string","max_bytes":50}),
        ),
        (
            json!({"type":"enum","values":["z","b","a"]}),
            json!({"type":"enum","values":["a","b"]}),
        ),
        (
            json!({"type":"timestamp","max_ahead":"7d"}),
            json!({"type":"timestamp","max_ahead":"24h"}),
        ),
        (
            json!({"type":"cron","max_per_day":24}),
            json!({"type":"cron","max_per_day":6}),
        ),
        (
            json!({"type":"tz","values":["UTC","Europe/Paris"]}),
            json!({"type":"tz","values":["UTC"]}),
        ),
        (json!({"type":"tz"}), json!({"type":"tz","values":["UTC"]})),
    ] {
        let setting = |mut declaration: Value| {
            declaration["title"] = json!("Folder");
            json!({"params":{"folder":declaration}})
        };
        let (wider, narrower) = (setting(wider), setting(narrower));
        assert_growth(wider.clone(), narrower.clone(), &[]);
        assert_template_text(
            narrower,
            wider,
            "params",
            "The setting \"Folder\" allows more than before.",
        );
    }
    assert_growth(
        json!({"params":{"mode":{"type":"enum","values":["a","b"],"title":"Mode","default":"a","labels":{"a":"A"}}}}),
        json!({"params":{"mode":{"type":"enum","values":["b","a"],"title":"New name","default":"b","labels":{"a":"New A"}}}}),
        &[],
    );
    assert_growth(
        json!({"params":{"delay":{"type":"duration","min":"60s","max":"1d"}}}),
        json!({"params":{"delay":{"type":"duration","min":"1m","max":"24h"}}}),
        &[],
    );
}

#[test]
fn added_settings_and_bounds_we_cannot_prove_narrower_stay_growth() {
    let none = json!({"params":{}});
    let folder =
        |root| json!({"params":{"folder":{"type":"path","under":[root],"title":"Folder"}}});
    let child = folder("~/Work/Link");
    let parent = folder("~/Work");
    for (before, after) in [
        (none.clone(), child.clone()),
        (child.clone(), parent.clone()),
        (parent, child.clone()),
    ] {
        assert_template_text(
            before,
            after,
            "params",
            "The setting \"Folder\" allows more than before.",
        );
    }
    assert_growth(child, none, &[]);
    assert_growth(
        json!({"params":{"length":{"type":"string","max_bytes":5}}}),
        json!({"params":{"length":{"type":"string","max_bytes":4,"future":true}}}),
        &[("template_changed", "params")],
    );
}

#[test]
fn narrowing_and_reordering_grants_is_not_growth() {
    assert_growth(
        json!({
            "state_epoch": 1, "title": "Old title", "max_targets": 3,
            "sinks": [{"kind": "wait"}, {"agent": "a", "digest_max": "piggyback"}],
            "ops": [{"module": "demo", "op": "write", "for_target": "delegate"}],
            "board_read": ["a", "b", "c"], "facts": {"targets": ["a", "b"], "text": true},
            "net": {"fetch": [{"host": "api.example", "methods": ["POST", "HEAD", "GET"]}]},
            "fs": {"write": ["~/a"]}
        }),
        json!({
            "state_epoch": 2, "title": "New title", "max_targets": 2,
            "sinks": [{"agent": "a", "digest_max": "silent"}],
            "ops": [{"module": "demo", "op": "write"}],
            "board_read": ["c", "a"], "facts": {"targets": ["b"]},
            "net": {"fetch": [{"host": "api.example"}]}, "fs": {"write": ["~/a/b"]}
        }),
        &[],
    );
}

fn costs(cap: Option<(f64, f64, &str)>) -> Manifest {
    let mut grants = json!({"ops": [{"module": "demo", "op": "call"}]});
    if let Some((per_run, usd, window)) = cap {
        grants["model_cost_usd"] = json!({"per_run": per_run, "usd": usd, "window": window});
    }
    manifest(grants)
}

fn assert_spend_growth(
    prev: &Manifest,
    prev_policy: Option<ToolPolicy>,
    next: &Manifest,
    next_policy: Option<ToolPolicy>,
    expected: &[(&str, &str)],
) {
    let policies = |policy: Option<ToolPolicy>| -> ToolPolicies {
        policy
            .into_iter()
            .map(|p| (("demo".into(), "call".into()), p))
            .collect()
    };
    let kinds = OpKinds::new();
    let grew = compare(
        GrantVersion {
            manifest: prev,
            kinds: Some(&kinds),
            policies: &policies(prev_policy),
        },
        GrantVersion {
            manifest: next,
            kinds: Some(&kinds),
            policies: &policies(next_policy),
        },
    );
    assert_eq!(items(&grew), expected);
}

#[test]
fn op_model_spend_on_a_retained_op() {
    let manifest = costs(Some((0.0, 0.0, "1h")));
    for prev in [
        Some(ToolPolicy::Ordinary),
        Some(ToolPolicy::LegacyOrdinary),
        None,
    ] {
        assert_spend_growth(
            &manifest,
            prev,
            &manifest,
            Some(ToolPolicy::Classify),
            &[("op_model_spend", "demo.call")],
        );
    }
}

#[test]
fn op_model_spend_on_first_positive_cap_ignores_inert_cap() {
    let next = manifest(json!({
        "ops": [{"module": "demo", "op": "call"}, {"module": "new", "op": "model"}],
        "model_cost_usd": {"per_run": 2.0, "usd": 20.0, "window": "1h"}
    }));
    let prev_policy = ToolPolicies::from([(("demo".into(), "call".into()), ToolPolicy::Ordinary)]);
    let mut next_policy = prev_policy.clone();
    next_policy.insert(("new".into(), "model".into()), ToolPolicy::Classify);
    let kinds = OpKinds::new();
    for cap in [None, Some((1.0, 10.0, "24h"))] {
        let grew = compare(
            GrantVersion {
                manifest: &costs(cap),
                kinds: Some(&kinds),
                policies: &prev_policy,
            },
            GrantVersion {
                manifest: &next,
                kinds: Some(&kinds),
                policies: &next_policy,
            },
        );
        assert_eq!(
            items(&grew),
            &[
                ("op_added", "new.model"),
                ("op_model_spend", "model_cost_usd")
            ]
        );
    }
}

#[test]
fn spend_cap_higher_per_run() {
    let model = Some(ToolPolicy::Classify);
    assert_spend_growth(
        &costs(Some((1.0, 10.0, "24h"))),
        model,
        &costs(Some((2.0, 10.0, "24h"))),
        model,
        &[("spend_cap_higher", "per_run")],
    );
}

#[test]
fn spend_cap_higher_usd() {
    let model = Some(ToolPolicy::Classify);
    assert_spend_growth(
        &costs(Some((1.0, 10.0, "24h"))),
        model,
        &costs(Some((1.0, 11.0, "24h"))),
        model,
        &[("spend_cap_higher", "usd")],
    );
}

#[test]
fn spend_cap_higher_window_is_independent_of_usd() {
    let model = Some(ToolPolicy::Classify);
    let prev = costs(Some((1.0, 10.0, "24h")));
    for usd in [10.0, 5.0] {
        assert_spend_growth(
            &prev,
            model,
            &costs(Some((1.0, usd, "1h"))),
            model,
            &[("spend_cap_higher", "window")],
        );
    }
    assert_spend_growth(&prev, model, &costs(Some((1.0, 10.0, "1d"))), model, &[]);
    assert_spend_growth(&prev, model, &costs(Some((1.0, 10.0, "25h"))), model, &[]);
}

#[test]
fn spend_cap_higher_removed_and_adding_a_cap_does_not_widen() {
    let model = Some(ToolPolicy::Classify);
    let capped = costs(Some((1.0, 10.0, "24h")));
    let uncapped = costs(None);
    assert_spend_growth(
        &capped,
        model,
        &uncapped,
        model,
        &[("spend_cap_higher", "removed")],
    );
    assert_spend_growth(&uncapped, model, &capped, model, &[]);
}

#[test]
fn caps_are_ignored_when_the_new_version_has_no_model_tool() {
    let model = Some(ToolPolicy::Classify);
    let ordinary = Some(ToolPolicy::Ordinary);
    let capped = costs(Some((1.0, 10.0, "24h")));
    for next in [costs(None), costs(Some((2.0, 20.0, "1h")))] {
        assert_spend_growth(&capped, model, &next, ordinary, &[]);
        assert_spend_growth(&capped, ordinary, &next, ordinary, &[]);
    }
    assert_spend_growth(&costs(None), ordinary, &capped, ordinary, &[]);
}
