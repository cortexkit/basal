use std::collections::HashMap;

use basal_module::{manifest, tool};
use cortexkit_role_tool_provider::{
    SYSTEM_TEXT_DEFAULT,
    catalog::{CatalogAnswer, MAX_GUIDE_BYTES, check_capability_guides},
    vectors::{CATALOG_DIRECT_JSON, CATALOG_TOOLS_JSON},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const TEXT_DIGEST: &str = "6f2ac5f17c12ab931c8392b047fed0a8b97a237e76f07b824d84b41d6dc059eb";
const FLOWS_SKILL: &str = include_str!("../../../skills/flows/SKILL.md");

#[test]
fn catalog_capability_guides_follow_returned_tools() {
    let programs = "basal:codemode/v1";
    let automations = "basal:flow.manage/v1";
    for (params, tags) in [
        (
            json!({"tools":["codemode","flow"]}),
            &[programs, automations][..],
        ),
        (json!({"tools":["codemode"]}), &[programs]),
        (json!({"tools":["flow"]}), &[automations]),
        (
            json!({"tools":["codemode","flow"],"direct":["flow"]}),
            &[automations],
        ),
        (json!({"tools":["codemode","flow"],"direct":[]}), &[]),
    ] {
        let wire = tool::catalog(json!({"params":params})).unwrap();
        let answer: CatalogAnswer = serde_json::from_value(wire.clone()).unwrap();
        check_capability_guides(&answer).unwrap();
        assert_eq!(
            answer
                .capability_guides
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            tags,
            "{params}"
        );
        if tags.contains(&programs) {
            let entry = &wire["capability_guides"][programs];
            assert_eq!(entry["title"], "Programs");
            assert_eq!(entry["summary"].as_str().unwrap().lines().count(), 1);
            assert!(entry.get("guide").is_none());
            assert!(entry.get("sections").is_none());
        }
        if tags.contains(&automations) {
            let entry = &wire["capability_guides"][automations];
            assert_eq!(entry["title"], "Automations");
            assert_eq!(entry["guide"], FLOWS_SKILL);
        }
    }
}

#[test]
fn catalog_capability_guides_are_covered_by_the_digest() {
    let unfiltered = tool::catalog(json!({})).unwrap();
    let filtered = tool::catalog(json!({"params":{"tools":["codemode","flow"]}})).unwrap();
    assert!(unfiltered.get("capability_guides").is_none());
    assert_eq!(filtered["tools"], unfiltered["tools"]);
    assert_eq!(filtered["generation"], unfiltered["generation"]);
    assert_ne!(filtered["catalog_digest"], unfiltered["catalog_digest"]);
}

#[test]
fn catalog_capability_guides_fit_the_flow_skill() {
    assert!(
        FLOWS_SKILL.len() <= MAX_GUIDE_BYTES,
        "skills/flows/SKILL.md is {} bytes, exceeding the catalog guide limit of {MAX_GUIDE_BYTES} bytes",
        FLOWS_SKILL.len()
    );
}

#[test]
fn catalog_tools_only_returns_codemode_for_a_head_that_requests_it() {
    let answer = tool::catalog(json!({
        "preset": "head",
        "params": {"tools": ["codemode"]},
        "system_text": {"preset": "head", "params": {}}
    }))
    .unwrap();
    assert_eq!(tool_names(&answer), ["codemode"]);
    assert_eq!(answer["system_text"]["tool_names"], json!(["codemode"]));
    assert_eq!(answer["system_text"]["item_digest"], TEXT_DIGEST);
}

#[test]
fn catalog_direct_selects_reply_tools_but_not_which_guidance_to_serve() {
    let guidance = include_str!("../src/codemode_system_text.md");
    for (params, direct_names, text) in [
        (
            json!({"tools":["codemode","flow"],"direct":["flow"]}),
            json!(["flow"]),
            guidance,
        ),
        (
            json!({"tools":["codemode"],"direct":[]}),
            json!([]),
            guidance,
        ),
        (json!({"tools":["flow"]}), json!(["flow"]), ""),
        (
            json!({"tools":["flow"],"direct":["flow"]}),
            json!(["flow"]),
            "",
        ),
    ] {
        let mut request = json!({
            "preset":"head","params":params,"system_text":{"preset":"head","params":{}}
        });
        let answer = tool::catalog(request.clone()).unwrap();
        assert_eq!(json!(tool_names(&answer)), direct_names, "{params}");
        let system_text = &answer["system_text"];
        assert_eq!(system_text["tool_names"], direct_names, "{params}");
        assert_eq!(system_text["text"], text, "{params}");
        let digest = format!("{:x}", Sha256::digest(text.as_bytes()));
        assert_eq!(system_text["item_digest"], digest, "{params}");
        assert_eq!(system_text["preflight_digest"], digest, "{params}");
        request["digest_only"] = json!(true);
        assert_eq!(
            tool::catalog(request).unwrap(),
            json!({"generation":answer["generation"],"catalog_digest":answer["catalog_digest"]})
        );
    }
}

#[test]
fn catalog_digest_covers_only_the_returned_tool_definitions() {
    let direct = tool::catalog(json!({
        "preset":"head", "params":{"tools":["codemode","flow"],"direct":["flow"]}
    }))
    .unwrap();
    let flow_only = tool::catalog(json!({"preset":"head", "params":{"tools":["flow"]}})).unwrap();
    let full = tool::catalog(json!({"preset":"head"})).unwrap();
    assert_eq!(direct, flow_only);
    assert_ne!(direct["catalog_digest"], full["catalog_digest"]);
}

#[test]
fn catalog_tools_refuses_a_name_not_in_the_requested_preset() {
    let error = tool::catalog(json!({
        "preset":"worker", "params":{"tools":["codemode","flow",false]}
    }))
    .unwrap_err();
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.detail.unwrap()["field"], "params.tools[1]");
}

#[test]
fn catalog_tools_matches_contract_vectors() {
    check_catalog_selector_vectors(CATALOG_TOOLS_JSON);
}

#[test]
fn catalog_direct_matches_contract_vectors() {
    check_catalog_selector_vectors(CATALOG_DIRECT_JSON);
}

fn check_catalog_selector_vectors(raw: &str) {
    let vectors: Value = serde_json::from_str(raw).unwrap();
    let cases = ["accept", "refuse"]
        .into_iter()
        .flat_map(|key| vectors[key].as_array().unwrap())
        .chain(vectors.get("unserved"));
    for case in cases {
        let label = case["name"].as_str().unwrap();
        let mut params = case["params"].clone();
        let entries: Vec<_> = ["tools", "direct"]
            .into_iter()
            .filter_map(|key| params[key].as_array())
            .flatten()
            .collect();
        // Map the fixture's served names to Basal's in provider order, leaving
        // malformed elements and unserved names alone.
        let served: Vec<_> = vectors["served"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|name| entries.is_empty() || entries.contains(name))
            .map(|name| name.as_str().unwrap())
            .collect();
        if !entries.is_empty() && served.len() > 2 {
            // This vector needs three distinct served names. Basal has two;
            // the Basal-specific direct subset test covers actual narrowing.
            assert_eq!(label, "direct subset uses provider order");
            continue;
        }
        let aliases: HashMap<_, _> = served.into_iter().zip(["codemode", "flow"]).collect();
        for key in ["tools", "direct"] {
            if let Some(list) = params.get_mut(key).and_then(Value::as_array_mut) {
                for entry in list {
                    if let Some(alias) = entry.as_str().and_then(|name| aliases.get(name)) {
                        *entry = json!(alias);
                    }
                }
            }
        }

        let answer = tool::catalog(json!({"preset":"head","params":params}));
        if let Some(selected) = case["selected"].as_array() {
            let selected = if case["params"].get("tools").is_none() {
                // The optional-list case expects the ordinary two-tool catalog.
                &selected[..aliases.len()]
            } else {
                selected.as_slice()
            };
            let expected: Vec<_> = selected
                .iter()
                .map(|name| aliases[name.as_str().unwrap()])
                .collect();
            assert_eq!(tool_names(&answer.expect(label)), expected, "{label}");
        } else {
            let error = answer.expect_err(label);
            assert_eq!(
                error.code,
                case["error"]["code"].as_str().unwrap(),
                "{label}"
            );
            assert_eq!(error.detail.unwrap(), case["error"]["detail"], "{label}");
        }
    }
}

fn tool_names(answer: &Value) -> Vec<&str> {
    answer["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect()
}

#[test]
fn catalog_answers_without_a_filter_keep_their_exact_bytes() {
    // Pin SHA-256 of complete replies to catch wire changes beyond tool definitions and text.
    let default_digests = [
        "b40079718b49cf1235d4bd58d7c12e1f691b3dbf8eb60eebcda25dc5f47c0ab7",
        "2be06dbbd187c05d2a55d1b92d62b7ba6ad9afd88ec108038641725f35057c83",
    ];
    // Worker and reader replies omit `flow` but still carry the generation
    // computed from the full catalog, before preset filtering.
    let preset_digests = [
        "1a80d00543a93200c8bcff930adeeb07bb8f5db572d918fce445f0c238754a10",
        "4ba868f334b872cbd78111a0a3cf5a4f2324e0681b59d8bbac787ef9d4385e61",
    ];
    // The head preset also carries `flow`, which basal serves to main agent
    // sessions directly; worker and reader sessions get `codemode` only.
    let head_digests = [
        "cda089c4f15a03a24b0bfad2c137e24470511396d1e009110000304bfe739d4a",
        "dad51b4acb80fadbb77687a9f83dad1c731480abcc0a88b0691d1bb1d757d012",
    ];
    for preset in [None, Some("head"), Some("worker"), Some("reader")] {
        let digests = match preset {
            None => default_digests,
            Some("head") => head_digests,
            Some(_) => preset_digests,
        };
        for (with_text, expected) in [false, true].into_iter().zip(digests) {
            let mut request = json!({"params":{}});
            if let Some(preset) = preset {
                request["preset"] = json!(preset);
            }
            if with_text {
                request["system_text"] = json!({"params":{}});
                if let Some(preset) = preset {
                    request["system_text"]["preset"] = json!(preset);
                }
            }
            let answer = tool::catalog(request.clone()).unwrap();
            let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(&answer).unwrap()));
            assert_eq!(digest, expected, "{preset:?}, with text {with_text}");
            request.as_object_mut().unwrap().remove("params");
            assert_eq!(tool::catalog(request).unwrap(), answer);
        }
    }
}

fn arguments() -> Value {
    json!({
        "params":{},
        "system_text":{"params":{}}
    })
}

#[test]
fn default_system_text_is_declared_and_its_exact_bytes_are_pinned() {
    let manifest = serde_json::to_value(manifest::manifest()).unwrap();
    assert!(
        manifest["capabilities"]["provides"]
            .as_array()
            .unwrap()
            .contains(&json!(SYSTEM_TEXT_DEFAULT))
    );
    let answer = tool::catalog(arguments()).unwrap();
    let text = answer["system_text"]["text"].as_str().unwrap();
    assert_eq!(text, include_str!("../src/codemode_system_text.md"));
    assert_eq!(
        format!("{:x}", Sha256::digest(text.as_bytes())),
        TEXT_DIGEST
    );
    assert_eq!(answer["system_text"]["item_digest"], TEXT_DIGEST);
    assert_eq!(answer["system_text"]["preflight_digest"], TEXT_DIGEST);
    assert_eq!(answer["presets"], json!(["head", "worker", "reader"]));
    assert_eq!(
        answer["system_text"]["tool_names"],
        json!(["codemode", "flow"])
    );
    assert!(answer["system_text"].get("composition_digest").is_none());
}

#[test]
fn catalog_tool_bytes_are_unchanged_by_system_text_support() {
    let with_text = tool::catalog(arguments()).unwrap();
    let without_text = tool::catalog(json!({"params":arguments()["params"]})).unwrap();
    assert!(without_text.get("system_text").is_none());
    assert_eq!(with_text["tools"], without_text["tools"]);
    // SHA-256 of the serialized tools array, so any change to a description,
    // schema or other tool field is deliberate. Heads register these bytes.
    assert_eq!(
        format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&with_text["tools"]).unwrap())
        ),
        "e0ed905d62e3a46e37fe704adae13930a92b41cb30aa52acedd9d2d41c101dbc"
    );
}

#[test]
fn catalog_response_bytes_are_pinned_for_each_preset() {
    // SHA-256 of each complete serialized catalog reply, including its tool definitions.
    for (preset, expected_digest) in [
        (
            None,
            "b40079718b49cf1235d4bd58d7c12e1f691b3dbf8eb60eebcda25dc5f47c0ab7",
        ),
        (
            Some("head"),
            "cda089c4f15a03a24b0bfad2c137e24470511396d1e009110000304bfe739d4a",
        ),
        (
            Some("worker"),
            "1a80d00543a93200c8bcff930adeeb07bb8f5db572d918fce445f0c238754a10",
        ),
        (
            Some("reader"),
            "1a80d00543a93200c8bcff930adeeb07bb8f5db572d918fce445f0c238754a10",
        ),
    ] {
        let mut request = json!({"params": {}});
        if let Some(preset) = preset {
            request["preset"] = json!(preset);
        }
        let answer = tool::catalog(request).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(serde_json::to_vec(&answer).unwrap())),
            expected_digest,
            "preset: {preset:?}"
        );
    }
}

#[test]
fn system_text_composition_and_digest_only_match_the_full_answer() {
    let mut request = arguments();
    let preflight = tool::catalog(request.clone()).unwrap();
    request["composition"] = json!({});
    let full = tool::catalog(request.clone()).unwrap();
    let composition_digest = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";
    assert_eq!(full["composition_digest"], composition_digest);
    assert_eq!(
        full["system_text"]["composition_digest"],
        composition_digest
    );
    assert_eq!(full["system_text"]["preflight_digest"], TEXT_DIGEST);
    assert_eq!(
        full["system_text"]["text"],
        preflight["system_text"]["text"]
    );
    request["digest_only"] = json!(true);
    assert_eq!(
        tool::catalog(request).unwrap(),
        json!({"generation":full["generation"],"catalog_digest":full["catalog_digest"]})
    );
    let without_text = tool::catalog(json!({"params":arguments()["params"]})).unwrap();
    assert_eq!(without_text["generation"], preflight["generation"]);
    assert_ne!(without_text["catalog_digest"], preflight["catalog_digest"]);
}

/// Naming the `head` preset for the system text alone leaves the catalog's
/// tools and text as the default's.
#[test]
fn head_system_text_on_the_default_catalog_matches_the_default() {
    let default = tool::catalog(arguments()).unwrap();
    let request =
        json!({"params":arguments()["params"],"system_text":{"preset":"head","params":{}}});
    let named = tool::catalog(request).unwrap();
    assert_eq!(named["tools"], default["tools"]);
    assert_eq!(named["system_text"], default["system_text"]);
    assert_eq!(named["generation"], default["generation"]);
}

#[test]
fn preset_discovery_and_selected_system_text_match_the_session() {
    let default = tool::catalog(json!({"params":{}})).unwrap();
    assert_eq!(default["presets"], json!(["head", "worker", "reader"]));
    let guidance = include_str!("../src/codemode_system_text.md");
    for (preset, names, text, digest) in [
        ("head", json!(["codemode", "flow"]), guidance, TEXT_DIGEST),
        ("worker", json!(["codemode"]), guidance, TEXT_DIGEST),
        ("reader", json!(["codemode"]), guidance, TEXT_DIGEST),
    ] {
        let answer = tool::catalog(json!({
            "preset":preset,"params":{},"system_text":{"preset":preset,"params":{}}
        }))
        .unwrap();
        let tools: Vec<_> = answer["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| &tool["name"])
            .collect();
        assert_eq!(tools, names.as_array().unwrap().iter().collect::<Vec<_>>());
        assert!(answer.get("presets").is_none(), "{preset}");
        assert_eq!(answer["system_text"]["tool_names"], names, "{preset}");
        assert_eq!(answer["system_text"]["text"], text, "{preset}");
        assert_eq!(answer["system_text"]["item_digest"], digest, "{preset}");
        assert_eq!(
            answer["system_text"]["preflight_digest"], digest,
            "{preset}"
        );
    }
}

#[test]
fn catalog_refuses_unknown_presets_and_system_text_params() {
    for (item, field) in [
        (
            json!({"preset":"codemode","params":{}}),
            "system_text.preset",
        ),
        (
            json!({"params":{"unknown":true}}),
            "system_text.params.unknown",
        ),
    ] {
        let mut request = arguments();
        request["system_text"] = item;
        let error = tool::catalog(request).unwrap_err();
        assert_eq!(error.code, "invalid_request");
        assert_eq!(error.detail.unwrap()["field"], field);
    }
    let mut request = arguments();
    request["preset"] = json!("codemode");
    let error = tool::catalog(request).unwrap_err();
    assert_eq!(error.detail.unwrap()["field"], "preset");
}
