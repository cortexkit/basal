use basal_core::manifest::{Manifest, ManifestError};
use basal_core::templates::{canonical_params, effective, instance_id, validate_values};
use serde_json::{Value, json};

fn base() -> Value {
    json!({"id":"watch","version":1,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Watch a condition.",
        "trigger":{"schedule":{"interval":"1m"}},
        "params":{},"template":{"max_per_agent":2,"max_live":3,"max_lifetime":"7d"}})
}
fn parse(value: &Value) -> Result<Manifest, ManifestError> {
    Manifest::parse(&value.to_string())
}

#[test]
fn on_create_decodes_as_a_template_only_optional_boolean() {
    let mut manifest = base();
    let legacy = Manifest::parse_stored(&manifest.to_string()).unwrap();
    assert_eq!(legacy.trigger.on_create, None);
    assert!(
        serde_json::to_value(&legacy.trigger)
            .unwrap()
            .get("on_create")
            .is_none()
    );

    for enabled in [false, true] {
        manifest["trigger"]["on_create"] = json!(enabled);
        assert_eq!(parse(&manifest).unwrap().trigger.on_create, Some(enabled));
    }
    for malformed in [json!("true"), json!(1), Value::Null] {
        manifest["trigger"]["on_create"] = malformed;
        assert!(matches!(parse(&manifest), Err(ManifestError::Decode(_))));
    }
    manifest["trigger"] = json!({"on_create":true});
    assert!(matches!(
        parse(&manifest),
        Err(ManifestError::TriggerKinds { .. })
    ));
    for enabled in [false, true] {
        let mut ordinary = base();
        ordinary.as_object_mut().unwrap().remove("params");
        ordinary.as_object_mut().unwrap().remove("template");
        ordinary["trigger"]["on_create"] = json!(enabled);
        assert!(matches!(
            Manifest::parse_ordinary(&ordinary.to_string()),
            Err(ManifestError::OnCreateRequiresTemplate)
        ));
    }
}

/// An absolute root as a manifest on this platform spells it: on Windows,
/// roots are drive paths.
#[cfg(unix)]
const TMP: &str = "/tmp";
#[cfg(windows)]
const TMP: &str = r"C:\tmp";
/// `TMP` joined with one more component, spelled for this platform.
fn under_tmp(name: &str) -> String {
    format!("{TMP}{}{name}", std::path::MAIN_SEPARATOR)
}
fn with_parameter(decl: Value) -> Value {
    let mut m = base();
    m["params"] = json!({"value":decl});
    m
}

#[test]
fn template_defaults_must_fit_their_own_bounds_at_registration() {
    for (declaration, valid) in [
        (json!({"type":"integer","min":1,"max":2,"default":3}), false),
        (
            json!({"type":"string","max_bytes":100,"default":"local"}),
            false,
        ),
        (
            json!({"type":"string","max_bytes":100,"default":null}),
            false,
        ),
        (
            json!({"type":"string","max_bytes":100,"default":["$params.literal"]}),
            false,
        ),
        (
            json!({"type":"string","max_bytes":100,"default":"$params.literal"}),
            true,
        ),
        (
            json!({"type":"tz","values":["Europe/Madrid"],"default":"UTC"}),
            false,
        ),
        (
            json!({"type":"tz","values":["Europe/Madrid"],"default":"local"}),
            true,
        ),
    ] {
        let result = parse(&with_parameter(declaration));
        if valid {
            result.unwrap();
        } else {
            assert!(
                matches!(result, Err(ManifestError::TemplateBoundInvalid { field, .. }) if field == "params.value")
            );
        }
    }
}

#[test]
fn cron_template_registration_combines_literal_and_parameter_schedule_fields() {
    let mut m = base();
    m["params"] = json!({"at":{"type":"cron","max_per_day":24},"zone":{"type":"tz"}});
    for (cron, zone) in [
        ("$params.at", "$params.zone"),
        ("$params.at", "America/New_York"),
        ("0 9 * * 1-5", "$params.zone"),
    ] {
        m["trigger"]["schedule"] = json!({"cron":cron,"tz":zone});
        let schedule = parse(&m).unwrap().trigger.schedule.unwrap();
        assert_eq!(schedule.cron.as_deref(), Some(cron));
        assert_eq!(schedule.tz.as_deref(), Some(zone));
    }
}

#[test]
fn cron_template_registration_refuses_bad_bounds_and_placeholder_positions() {
    let mut m = base();
    m["params"] = json!({"at":{"type":"cron","max_per_day":1},"zone":{"type":"tz"}});
    for (schedule, expected) in [
        (json!({"cron":"$params.zone"}), "trigger.schedule.cron"),
        (
            json!({"cron":"$params.at","tz":"$params.at"}),
            "trigger.schedule.tz",
        ),
        (
            json!({"tz":"$params.zone","interval":"1h"}),
            "trigger.schedule.tz",
        ),
        (json!({"tz":"$params.zone"}), "trigger.schedule.tz"),
    ] {
        m["trigger"]["schedule"] = schedule;
        assert!(matches!(
            parse(&m), Err(ManifestError::TemplatePlaceholderInvalid { field }) if field == expected
        ));
    }

    m["trigger"]["schedule"] = json!({"cron":"$params.at","tz":"$params.zone"});
    for bound in [json!(0), json!(25), json!(1.5)] {
        m["params"]["at"]["max_per_day"] = bound;
        assert!(matches!(
            parse(&m), Err(ManifestError::TemplateBoundInvalid { field, .. }) if field == "params.at"
        ));
    }
    m["params"]["at"]["max_per_day"] = json!(1);
    for zones in [
        json!(["america/new_york"]),
        json!(["Europe/Atlantis"]),
        Value::Null,
    ] {
        m["params"]["zone"]["values"] = zones;
        assert!(matches!(
            parse(&m), Err(ManifestError::TemplateBoundInvalid { field, .. }) if field == "params.zone"
        ));
    }

    m["params"]["zone"]["values"] = json!(["Europe/Madrid"]);
    m["trigger"]["schedule"]["cron"] = json!("0 9 31 2 *");
    assert!(matches!(parse(&m), Err(ManifestError::Schedule(_))));
    m["trigger"]["schedule"] = json!({"cron":"$params.at","tz":"europe/madrid"});
    assert!(matches!(parse(&m), Err(ManifestError::Schedule(_))));
}

#[test]
fn template_titles_are_literal_and_survive_parameter_substitution() {
    let mut m = with_parameter(json!({"type":"duration","min":"1m","max":"1h"}));
    m["title"] = json!("Build server health check");
    m["trigger"]["schedule"]["interval"] = json!("$params.value");
    let mut manifest = parse(&m).unwrap();
    assert_eq!(Manifest::parse_stored(&m.to_string()).unwrap(), manifest);

    effective(&mut manifest, &json!({"value":"5m"}));
    assert_eq!(manifest.title.as_deref(), Some("Build server health check"));
    assert_eq!(
        manifest.trigger.schedule.unwrap().interval.as_deref(),
        Some("5m")
    );
}

#[test]
fn parameter_names_and_count_are_bounded() {
    for name in ["", "Upper", "hy-phen", "space name", &"a".repeat(33), "é"] {
        let mut m = base();
        m["params"] = json!({name:{"type":"integer","min":0,"max":1}});
        assert!(
            matches!(parse(&m), Err(ManifestError::TemplateBoundInvalid { .. })),
            "{name}"
        );
    }
    for count in [16, 17] {
        let mut m = base();
        for n in 0..count {
            m["params"][format!("p{n}")] = json!({"type":"integer","min":0,"max":1});
        }
        assert_eq!(parse(&m).is_ok(), count == 16);
    }
    let mut m = base();
    m["params"] = json!({"a".repeat(32):{"type":"integer","min":0,"max":1}});
    assert!(parse(&m).is_ok());
}

#[test]
fn all_parameter_declarations_require_closed_valid_bounds() {
    for decl in [
        json!({"type":"path","under":[]}),
        json!({"type":"path","under":["relative"]}),
        json!({"type":"repo"}),
        json!({"type":"url","hosts":["*.example.com"]}),
        json!({"type":"url","hosts":["127.0.0.1"]}),
        json!({"type":"url","hosts":[]}),
        json!({"type":"duration","min":"1m","max":"0s"}),
        json!({"type":"integer","min":2,"max":1}),
        json!({"type":"integer","min":1}),
        json!({"type":"string","max_bytes":0}),
        json!({"type":"string","max_bytes":4097}),
        json!({"type":"enum","values":[]}),
        json!({"type":"enum","values":(0..33).map(|n|format!("v{n}")).collect::<Vec<_>>()}),
        json!({"type":"enum","values":["v","v"]}),
        json!({"type":"path","under":[TMP,TMP]}),
        json!({"type":"url","hosts":["example.com","example.com"]}),
        json!({"type":"timestamp","max_ahead":"forever"}),
        json!({"type":"unknown"}),
        json!({"type":"integer","min":0,"max":1,"typo":true}),
    ] {
        assert!(
            matches!(
                parse(&with_parameter(decl.clone())),
                Err(ManifestError::TemplateBoundInvalid { .. })
            ),
            "{decl}"
        );
    }
    assert!(parse(&with_parameter(json!({"type":"string","max_bytes":4096}))).is_ok());
    assert!(
        parse(&with_parameter(
            json!({"type":"enum","values":(0..32).map(|n|format!("v{n}")).collect::<Vec<_>>()})
        ))
        .is_ok()
    );
}

#[test]
fn the_projects_bound_is_allowed_only_under_a_path_or_repo_setting() {
    for under in [json!(["$projects"]), json!(["$projects", TMP])] {
        for kind in ["path", "repo"] {
            assert!(parse(&with_parameter(json!({"type":kind,"under":under}))).is_ok());
        }
    }
    for decl in [
        json!({"type":"path","under":["$projects","$projects"]}),
        json!({"type":"path","under":["$projects/site"]}),
        json!({"type":"path","under":["$Projects"]}),
        json!({"type":"url","hosts":["$projects"]}),
        json!({"type":"enum","values":["$projects","other"]}),
        // Which projects exist depends on the computer, so a default can't be
        // checked against them.
        json!({"type":"path","under":["$projects"],"default":under_tmp("report.txt")}),
    ] {
        assert!(
            matches!(
                parse(&with_parameter(decl.clone())),
                Err(ManifestError::TemplateBoundInvalid { .. })
            ),
            "{decl}"
        );
    }
    for grants in [
        json!({"fs":{"read":["$projects"]}}),
        json!({"fs":{"write":["$projects"]}}),
        json!({"git":{"read":["$projects"]}}),
        json!({"net":{"fetch":[{"host":"$projects"}]}}),
    ] {
        let mut m = with_parameter(json!({"type":"path","under":["$projects"]}));
        for (field, value) in grants.as_object().unwrap() {
            m[field] = value.clone();
        }
        assert!(parse(&m).is_err(), "{grants}");
    }
}

#[test]
fn duration_minimum_and_interval_maximum_apply_at_registration() {
    let m = with_parameter(json!({"type":"duration","min":"59s","max":"1h"}));
    assert!(matches!(
        parse(&m),
        Err(ManifestError::TemplateBoundInvalid { .. })
    ));
    let mut m = with_parameter(json!({"type":"duration","min":"1m","max":"730d"}));
    assert!(parse(&m).is_ok());
    m["trigger"]["schedule"]["interval"] = json!("$params.value");
    assert!(matches!(
        parse(&m),
        Err(ManifestError::TemplateBoundInvalid { .. })
    ));
    m["params"]["value"]["max"] = json!("365d");
    assert!(parse(&m).is_ok());
}

#[test]
fn template_limits_and_lifetime_are_bounded_and_required() {
    for field in ["max_per_agent", "max_live", "max_lifetime"] {
        for value in match field {
            "max_per_agent" => vec![json!(0), json!(101)],
            "max_live" => vec![json!(0), json!(10001)],
            _ => vec![json!("0s"), json!("never")],
        } {
            let mut m = base();
            m["template"][field] = value;
            assert!(
                matches!(parse(&m), Err(ManifestError::TemplateBoundInvalid { .. })),
                "{m}"
            );
        }
    }
    for field in ["max_per_agent", "max_lifetime"] {
        let mut m = base();
        m["template"].as_object_mut().unwrap().remove(field);
        assert!(matches!(
            parse(&m),
            Err(ManifestError::TemplateBoundInvalid { .. })
        ));
    }
    let mut m = base();
    m.as_object_mut().unwrap().remove("template");
    assert!(matches!(
        parse(&m),
        Err(ManifestError::TemplateBoundInvalid { .. })
    ));
    let mut m = base();
    m.as_object_mut().unwrap().remove("params");
    assert!(matches!(
        parse(&m),
        Err(ManifestError::TemplateBoundInvalid { .. })
    ));
    let mut m = base();
    m["template"] = json!({"max_per_agent":100,"max_live":10000,"max_lifetime":"1d"});
    assert!(parse(&m).is_ok());
}

#[test]
fn placeholders_must_occupy_whole_strings_in_typed_slots_only() {
    let mut m = with_parameter(json!({"type":"path","under":[TMP]}));
    for field in ["purpose", "placement", "title"] {
        m[field] = json!("$params.value");
        assert!(
            matches!(parse(&m),Err(ManifestError::TemplatePlaceholderInvalid { field:f }) if f==field)
        );
        m[field] = json!("ordinary");
    }
    for value in [
        "$params.value/suffix",
        "prefix $params.value",
        "$params.absent",
    ] {
        m["fs"] = json!({"read":[value]});
        assert!(
            matches!(
                parse(&m),
                Err(ManifestError::TemplatePlaceholderInvalid { .. })
            ),
            "{value}"
        );
    }
    for (decl, slot) in [
        (
            json!({"type":"string","max_bytes":100}),
            json!({"fs":{"read":["$params.value"]}}),
        ),
        (
            json!({"type":"path","under":[TMP]}),
            json!({"git":{"read":["$params.value"]}}),
        ),
        (
            json!({"type":"repo","under":[TMP]}),
            json!({"fs":{"write":["$params.value"]}}),
        ),
        (
            json!({"type":"url","hosts":["example.com"]}),
            json!({"trigger":{"schedule":{"interval":"$params.value"}}}),
        ),
    ] {
        let mut m = with_parameter(decl);
        for (key, value) in slot.as_object().unwrap() {
            m[key] = value.clone();
        }
        assert!(
            matches!(
                parse(&m),
                Err(ManifestError::TemplatePlaceholderInvalid { .. })
            ),
            "{m}"
        );
    }
}

#[test]
fn one_shot_requires_timestamp_placeholder_and_once_policy() {
    let mut m = with_parameter(json!({"type":"timestamp","max_ahead":"1d"}));
    m["trigger"] = json!({"schedule":{"at":"$params.value"}});
    assert!(parse(&m).is_ok());
    for (field, value) in [
        ("at", json!("2026-11-01T09:00:00Z")),
        ("tz", json!("UTC")),
        ("each_cap", json!(1)),
        ("missed", json!("skip")),
        ("missed", json!("each")),
    ] {
        let mut bad = m.clone();
        bad["trigger"]["schedule"][field] = value;
        assert!(
            matches!(parse(&bad),Err(ManifestError::TemplatePlaceholderInvalid { field:f }) if f==format!("trigger.schedule.{field}")),
            "{bad}"
        );
    }
    m["params"]["value"] = json!({"type":"duration","min":"1m","max":"1d"});
    assert!(matches!(
        parse(&m),
        Err(ManifestError::TemplatePlaceholderInvalid { .. })
    ));
}

#[test]
fn scalar_values_keep_spelling_and_enforce_types_and_bounds() {
    let mut m = base();
    m["params"] = json!({
        "cadence":{"type":"duration","min":"1m","max":"1h"},
        "count":{"type":"integer","min":-2,"max":2},
        "mode":{"type":"enum","values":["a","b"]},
        "note":{"type":"string","max_bytes":4096},
        "time":{"type":"timestamp","max_ahead":"1h"},
        "url":{"type":"url","hosts":["example.com"]}});
    let m = parse(&m).unwrap();
    let now = "2026-11-01T09:00:00Z"
        .parse::<jiff::Timestamp>()
        .unwrap()
        .as_millisecond();
    let valid = json!({"cadence":"060s","count":-2,"mode":"b","note":"x".repeat(4096),"time":"2026-11-01T09:30:00Z","url":"https://example.com/x"});
    assert_eq!(validate_values(&m, &valid, now).unwrap(), valid);
    for (name, value) in [
        ("cadence", json!("59s")),
        ("cadence", json!("61m")),
        ("count", json!(3)),
        ("count", json!(1.0)),
        ("count", json!(true)),
        ("mode", json!("c")),
        ("note", json!("x".repeat(4097))),
        ("note", json!("line\nline")),
        ("time", json!("2026-11-01T08:59:59Z")),
        ("time", json!("2026-11-01T10:00:01Z")),
        ("time", json!("2026-11-01T10:00:00+01:00")),
        ("url", json!("http://example.com")),
        ("url", json!("https://other.com")),
    ] {
        let mut values = valid.clone();
        values[name] = value;
        let refusal = validate_values(&m, &values, now).unwrap_err();
        assert_eq!(refusal.code, "param_out_of_bounds", "{name}");
        assert_eq!(refusal.detail["param"], name);
    }
}

#[test]
fn parameter_failures_are_reported_in_name_order_with_bounds() {
    let mut m = base();
    m["params"] =
        json!({"b":{"type":"integer","min":1,"max":2},"z":{"type":"integer","min":1,"max":2}});
    let m = parse(&m).unwrap();
    for (values, name, code) in [
        (json!({"a":1}), "a", "param_unknown"),
        (json!({"b":5}), "b", "param_out_of_bounds"),
        (json!({"b":1}), "z", "param_missing"),
        (json!({"z":9}), "b", "param_missing"),
    ] {
        let refusal = validate_values(&m, &values, 0).unwrap_err();
        assert_eq!(refusal.code, code);
        assert_eq!(refusal.detail["param"], name);
        assert_eq!(
            refusal.detail["bound"],
            if code == "param_unknown" {
                Value::Null
            } else {
                m.params.as_ref().unwrap()[name].clone()
            }
        );
    }
}

#[test]
fn effective_manifest_narrows_every_allowed_slot_and_preserves_static_grants() {
    let mut m = base();
    m["params"] = json!({"path":{"type":"path","under":[TMP]},"repo":{"type":"repo","under":[TMP]},"url":{"type":"url","hosts":["example.com"]},"interval":{"type":"duration","min":"1m","max":"1h"}});
    m["fs"] = json!({"read":["$params.path",TMP],"write":["$params.path"]});
    m["git"] = json!({"read":["$params.repo"]});
    m["net"] = json!({"fetch":[{"host":"$params.url"}]});
    m["trigger"]["schedule"]["interval"] = json!("$params.interval");
    let mut m = parse(&m).unwrap();
    let (file, repo) = (under_tmp("file"), under_tmp("repo"));
    effective(
        &mut m,
        &json!({"path":file,"repo":repo,"url":"https://example.com/only","interval":"2m"}),
    );
    assert_eq!(m.fs.as_ref().unwrap().read, vec![file.as_str(), TMP]);
    assert_eq!(m.fs.unwrap().write, vec![file]);
    assert_eq!(m.git.unwrap().read, vec![repo]);
    assert_eq!(m.net.unwrap().fetch[0].host, "example.com");
    assert_eq!(m.trigger.schedule.unwrap().interval.as_deref(), Some("2m"));
}

#[test]
fn template_ids_match_the_public_vectors() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/templates/instance-ids.json"
    ))
    .unwrap();
    let vectors = vectors.as_array().unwrap();
    assert!(
        !vectors.is_empty(),
        "the public template-ID vector set is empty"
    );
    let mut timestamp_cases = 0;
    for vector in vectors {
        if let Some(at) = vector["supplied_params"]["at"].as_str() {
            timestamp_cases += 1;
            let manifest = parse(&with_parameter(
                json!({"type":"timestamp","max_ahead":"1d"}),
            ))
            .unwrap();
            let now = "2026-11-01T00:00:00Z"
                .parse::<jiff::Timestamp>()
                .unwrap()
                .as_millisecond();
            assert_eq!(
                validate_values(&manifest, &json!({"value":at}), now).unwrap()["value"],
                vector["params"]["at"]
            );
        }
        assert_eq!(
            canonical_params(&vector["params"]),
            vector["canonical_params"]
        );
        assert_eq!(
            instance_id(
                vector["template"].as_str().unwrap(),
                vector["agent_id"].as_str().unwrap(),
                &vector["params"]
            ),
            vector["flow_id"]
        );
    }
    assert!(
        timestamp_cases > 0,
        "no public template-ID vector exercises timestamp normalization"
    );
    assert_ne!(
        instance_id("watch", "agent_test", &json!({})),
        basal_core::packages::instance_id("watch", "agent_test")
    );
    assert_ne!(
        instance_id("watch", "agent_test", &json!({"text":"first"})),
        instance_id("watch", "agent_test", &json!({"text":"second"}))
    );
}

#[test]
fn template_objects_refuse_duplicate_keys_nulls_and_unknown_fields() {
    let text = base().to_string();
    for replacement in [
        "\"params\":null",
        "\"params\":{\"a\":{\"type\":\"integer\",\"min\":0,\"max\":1},\"a\":{\"type\":\"integer\",\"min\":0,\"max\":2}}",
        "\"params\":{\"a\":{\"type\":\"integer\",\"min\":0,\"min\":1,\"max\":2}}",
    ] {
        assert!(
            Manifest::parse(&text.replace("\"params\":{}", replacement)).is_err(),
            "{replacement}"
        );
    }
    let mut m = base();
    m["template"]["extra"] = json!(true);
    assert!(matches!(
        parse(&m),
        Err(ManifestError::TemplateBoundInvalid { .. })
    ));
    let text = base().to_string();
    assert!(
        Manifest::parse(&text.replace(
            "\"max_per_agent\":2",
            "\"max_per_agent\":2,\"max_per_agent\":3"
        ))
        .is_err()
    );
}

#[test]
fn timestamps_normalize_utc_milliseconds_and_reject_finer_precision() {
    let m = parse(&with_parameter(
        json!({"type":"timestamp","max_ahead":"1h"}),
    ))
    .unwrap();
    let now = "2026-11-01T09:00:00Z"
        .parse::<jiff::Timestamp>()
        .unwrap()
        .as_millisecond();
    for text in [
        "2026-11-01T09:00:00Z",
        "2026-11-01T09:00:00.000Z",
        "2026-11-01t09:00:00+00:00",
        "2026-11-01T10:00:00+01:00",
        "2026-11-01T05:00:00-04:00",
    ] {
        let params = validate_values(&m, &json!({"value":text}), now).unwrap();
        assert_eq!(params, json!({"value":"2026-11-01T09:00:00Z"}));
    }
    assert_eq!(
        validate_values(&m, &json!({"value":"2026-11-01T09:00:00.1+00:00"}), now).unwrap(),
        json!({"value":"2026-11-01T09:00:00.100Z"})
    );
    for text in [
        "2026-11-01T09:00:00.0000Z",
        "2026-11-01T09:00:00.1234Z",
        "2026-11-01T09:00:00-00:00",
        "2026-11-01T09:00:00+24:00",
        "2026-11-01T09:00:00+01:60",
    ] {
        assert_eq!(
            validate_values(&m, &json!({"value":text}), now)
                .unwrap_err()
                .code,
            "param_out_of_bounds"
        );
    }
    assert_eq!(
        instance_id(
            "watch",
            "agent_test",
            &validate_values(&m, &json!({"value":"2026-11-01T09:00:00Z"}), now).unwrap()
        ),
        instance_id(
            "watch",
            "agent_test",
            &validate_values(&m, &json!({"value":"2026-11-01T09:00:00.000Z"}), now).unwrap()
        )
    );
    assert_eq!(
        instance_id(
            "watch",
            "agent_test",
            &validate_values(&m, &json!({"value":"2026-11-01T09:00:00Z"}), now).unwrap()
        ),
        instance_id(
            "watch",
            "agent_test",
            &validate_values(&m, &json!({"value":"2026-11-01T10:00:00+01:00"}), now).unwrap()
        )
    );
}

#[test]
fn timestamp_zone_and_bounds_refusals() {
    let m = parse(&with_parameter(
        json!({"type":"timestamp","max_ahead":"1h"}),
    ))
    .unwrap();
    let now = "2026-11-01T09:00:00Z"
        .parse::<jiff::Timestamp>()
        .unwrap()
        .as_millisecond();
    for text in ["2026-11-01T09:00:00", "2026-11-01"] {
        let error = validate_values(&m, &json!({"value":text}), now).unwrap_err();
        assert!(error.message.unwrap().contains(
            "`value` needs a time zone: write 2027-01-03T08:15:00Z or 2027-01-03T09:15:00+01:00."
        ));
    }
    for (utc, offset) in [
        ("2026-11-01T09:00:00Z", "2026-11-01T10:00:00+01:00"),
        ("2026-11-01T10:00:00Z", "2026-11-01T11:00:00+01:00"),
    ] {
        assert_eq!(
            validate_values(&m, &json!({"value":utc}), now).unwrap(),
            validate_values(&m, &json!({"value":offset}), now).unwrap()
        );
    }
    for text in ["2026-11-01T08:59:59Z", "2026-11-01T11:00:01+01:00"] {
        let error = validate_values(&m, &json!({"value":text}), now).unwrap_err();
        assert!(
            error
                .message
                .unwrap()
                .contains("`value` is out of bounds: it must be from now to 1 hour ahead.")
        );
    }
}

#[test]
fn template_migration_preserves_persona_flow_run_state_and_foreign_keys() {
    use basal_core::schema::MIGRATIONS;
    let conn = basal_core::sqlite::open_in_memory().unwrap();
    conn.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    let migration = MIGRATIONS
        .iter()
        .find(|m| m.statements.contains("CREATE TABLE template_instances"))
        .unwrap();
    for before in MIGRATIONS
        .iter()
        .take_while(|m| m.version < migration.version)
    {
        conn.execute_batch(before.statements).unwrap();
    }
    conn.execute_batch("INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at) VALUES ('persona',1,'return 1','{}',zeroblob(32),1); INSERT INTO flows(flow_id,owner,package,approved_version,created_at) VALUES ('persona_1234567890abcdef','agent_owner','persona',1,1); INSERT INTO runs(run_id,flow_id,trigger_id,attempt,trigger,script,manifest,code_hash,state,admitted_at,self_input) VALUES ('old','persona_1234567890abcdef','first',1,'{}','return 1','{}',zeroblob(32),'pending',1,'{\"agent_id\":\"agent_owner\"}'); INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('persona_1234567890abcdef','key','7',4,2);").unwrap();
    conn.execute_batch(migration.statements).unwrap();
    assert_eq!(
        conn.query_row("SELECT owner FROM flows", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "agent_owner"
    );
    assert_eq!(
        conn.query_row("SELECT revision FROM kv", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        2
    );
    let (identity,params,guards,incarnation,end): (String,Option<String>,Option<String>,Option<i64>,bool)=conn.query_row("SELECT self_input,params_input,grant_guards,template_incarnation,end_instance FROM runs",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).unwrap();
    assert_eq!(identity, "{\"agent_id\":\"agent_owner\"}");
    assert_eq!(params, None);
    assert_eq!(guards, None);
    assert_eq!(incarnation, None);
    assert!(!end);
    assert!(
        conn.prepare("PRAGMA foreign_key_check")
            .unwrap()
            .query([])
            .unwrap()
            .next()
            .unwrap()
            .is_none()
    );
}

#[test]
fn integer_bounds_and_values_remain_exact_script_numbers() {
    let safe = (1_i64 << 53) - 1;
    for decl in [
        json!({"type":"integer","min":-safe-1,"max":safe}),
        json!({"type":"integer","min":-safe,"max":safe+1}),
    ] {
        assert!(matches!(
            parse(&with_parameter(decl)),
            Err(ManifestError::TemplateBoundInvalid { .. })
        ));
    }
    let m = parse(&with_parameter(
        json!({"type":"integer","min":-safe,"max":safe}),
    ))
    .unwrap();
    for n in [-safe, safe] {
        assert_eq!(
            validate_values(&m, &json!({"value":n}), 0).unwrap(),
            json!({"value":n})
        );
    }
    for n in [-safe - 1, safe + 1] {
        assert_eq!(
            validate_values(&m, &json!({"value":n}), 0)
                .unwrap_err()
                .code,
            "param_out_of_bounds"
        );
    }
}

#[test]
fn admission_boundaries_are_not_manifest_input_fields() {
    let mut m = base();
    m["template_grants"] = json!({"14":[]});
    assert!(matches!(parse(&m), Err(ManifestError::Decode(_))));
}

#[test]
fn lifecycle_migration_preserves_existing_instances_and_adds_outbox() {
    use basal_core::schema::MIGRATIONS;
    let conn = basal_core::sqlite::open_in_memory().unwrap();
    conn.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    for migration in MIGRATIONS.iter().filter(|m| m.version < 27) {
        conn.execute_batch(migration.statements).unwrap();
    }
    conn.execute_batch("INSERT INTO flows(flow_id,owner,package,approved_version,created_at) VALUES ('watch_1234567890abcdef','owner','watch',1,0); INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,incarnation) VALUES ('watch_1234567890abcdef','{\"note\":\"kept\"}','[]',1000,3);").unwrap();
    conn.execute_batch(
        MIGRATIONS
            .iter()
            .find(|m| m.version == 27)
            .unwrap()
            .statements,
    )
    .unwrap();
    let row: (String, i64, i64, i64, bool) = conn
        .query_row(
            "SELECT params,expires_at,incarnation,seq,expiry_notified FROM template_instances",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .unwrap();
    assert_eq!(row, ("{\"note\":\"kept\"}".into(), 1000, 3, 0, false));
    assert_eq!(
        conn.query_row("SELECT count(*) FROM template_event_outbox", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert!(
        conn.prepare("PRAGMA foreign_key_check")
            .unwrap()
            .query([])
            .unwrap()
            .next()
            .unwrap()
            .is_none()
    );
}

#[test]
fn enum_module_placeholders_expand_trigger_and_grant() {
    let mut m = with_parameter(json!({"type":"enum","values":["synapse","other"]}));
    m["trigger"]["events"] =
        json!([{"module":"$params.value","name":"findings_changed","version":1}]);
    m["ops"] = json!([{"module":"$params.value","op":"events_get"}]);
    let mut manifest = parse(&m).unwrap();
    let values = validate_values(&manifest, &json!({"value":"synapse"}), 0).unwrap();
    effective(&mut manifest, &values);
    assert_eq!(
        manifest.trigger.events.as_ref().unwrap()[0].module,
        "synapse"
    );
    assert_eq!(manifest.ops[0].module, "synapse");
}

#[test]
fn module_placeholders_require_enum_in_each_position() {
    for decl in [
        json!({"type":"string","max_bytes":64}),
        json!({"type":"integer","min":1,"max":2}),
    ] {
        for field in ["trigger.events[0].module", "ops[0].module"] {
            let mut m = with_parameter(decl.clone());
            if field.starts_with("trigger") {
                m["trigger"]["events"] =
                    json!([{"module":"$params.value","name":"findings_changed","version":1}]);
            } else {
                m["ops"] = json!([{"module":"$params.value","op":"events_get"}]);
            }
            assert!(
                matches!(parse(&m), Err(ManifestError::TemplatePlaceholderInvalid { field: actual }) if actual == field)
            );
        }
    }
}

#[test]
fn combined_trigger_at_is_refused_with_typed_code() {
    let mut m = with_parameter(json!({"type":"timestamp","max_ahead":"7d"}));
    m["trigger"] = json!({"events":[{"module":"synapse","name":"findings_changed","version":1}],"schedule":{"at":"$params.value"}});
    let error = parse(&m).unwrap_err();
    assert_eq!(format!("{error:?}"), "CombinedTriggerAt");
    assert_eq!(
        error.to_string(),
        "a trigger with events cannot use the one-shot schedule.at"
    );
    m["trigger"]["schedule"]["at"] = json!("2026-11-01T09:00:00Z");
    assert!(matches!(parse(&m), Err(ManifestError::CombinedTriggerAt)));
}
