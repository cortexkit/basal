use super::*;

use crate::ops::OpError;

const VECTOR_DIRECTORY: &str = "catalog-flow-view-v2";
const UPDATED_VECTOR_DIRECTORY: &str = "catalog-flow-view-v2.6";

fn vector(name: &str, reply: &Value) {
    flow_vector_for(VECTOR_DIRECTORY, name, reply);
}

fn updated_vector(name: &str, reply: &Value) {
    flow_vector_for(UPDATED_VECTOR_DIRECTORY, name, reply);
}

fn error_vector(name: &str, error: &OpError) {
    let mut value = json!({"code":error.code, "message":error.message});
    if let Some(detail) = &error.detail {
        value["detail"] = detail.clone();
    }
    vector(name, &value);
}

fn prefrontal_fixture() -> Fixture {
    let fixture = Fixture::new();
    fixture.catalog.mock.set_flow_capable("prefrontal", true);
    for op in ["board.read", "board.waits_on_me", "work.unsettled"] {
        fixture.catalog.mock.set_op(
            "prefrontal",
            op,
            OpDecl {
                kind: Some(OpKind::Query),
                cause_echo: false,
                shell_capable: false,
            },
        );
    }
    fixture
}

fn assert_source(entry: &Value, member: &str, script: &str) {
    assert_eq!(
        entry["flow"]["source"],
        json!({
            "language":"javascript",
            "member":member,
            "sha256":wire::sha256(script),
            "bytes":script.len()
        })
    );
    assert!(entry["flow"]["source"].get("text").is_none());
}

fn contains_script(value: &Value, script: &str) -> bool {
    match value {
        Value::String(text) => text.contains(script),
        Value::Array(values) => values.iter().any(|value| contains_script(value, script)),
        Value::Object(values) => values.values().any(|value| contains_script(value, script)),
        _ => false,
    }
}

fn assert_no_script(reply: &Value, scripts: &[&str]) {
    for script in scripts {
        assert!(
            !contains_script(reply, script),
            "reply carried script text: {reply}"
        );
    }
    assert!(
        !reply["card_section"]
            .as_str()
            .unwrap()
            .contains("Source (JavaScript)")
    );
}

#[test]
fn catalog_flow_view_compact_v2_cto_templates_and_legacy_samples() {
    let fixture = prefrontal_fixture();
    let board_tidy = published_flow_package(
        &fixture,
        "board-tidy",
        "bbb781dfef5cdab68d8b842711d4c03ed1b56c4a",
        "d55666020c83d615325a4f5a35e6cf65b522c6d76c7500ef9dad78e6e6fe2026",
    );
    let remind_at = published_flow_package(
        &fixture,
        "remind-at",
        "597054d26aa5f7878afb887f8e5858ee668c6a41",
        "2620b0513e2e8c26e11f107b5e1500333586e7a33138f9b858fad98b2037beba",
    );
    let packages = [board_tidy, remind_at];
    assert!(BOARD_TIDY_SCRIPT.len() > 39_000);

    let legacy = check(&fixture, &packages);
    assert_eq!(legacy["flows"].as_array().unwrap().len(), 1);
    assert_eq!(legacy["flows"][0]["name"], REMIND_AT);
    assert!(contains_script(&legacy, BOARD_TIDY_SCRIPT));
    assert!(contains_script(&legacy, REMIND_AT_SCRIPT));
    updated_vector("cto-added-legacy.json", &legacy);

    let reply = check_compact_v2(&fixture, &packages);
    assert_eq!(reply["ok"], true, "{reply}");
    let flows = reply["flows"].as_array().unwrap();
    assert_eq!(flows.len(), 2, "{reply}");
    assert_eq!(flows[0]["name"], BOARD_TIDY);
    assert_eq!(flows[0]["version"], "5.0.0");
    assert_eq!(flows[0]["status"], "added");
    assert_source(&flows[0], "flow.js", BOARD_TIDY_SCRIPT);
    assert_eq!(flows[1]["name"], REMIND_AT);
    assert_eq!(flows[1]["version"], "6.0.0");
    assert_eq!(flows[1]["status"], "added");
    assert_source(&flows[1], "flow.js", REMIND_AT_SCRIPT);
    assert_no_script(&reply, &[BOARD_TIDY_SCRIPT, REMIND_AT_SCRIPT]);
    assert_eq!(reply["card_facts"][BOARD_TIDY]["version"], 5);
    assert_eq!(reply["card_facts"][REMIND_AT]["version"], 6);
    updated_vector("cto-added.json", &reply);
}

#[test]
fn catalog_flow_view_compact_v2_present_and_added_keep_request_order() {
    let fixture = Fixture::new();
    let existing_script = "return 'already-installed-source';";
    let existing = fixture.version(NAME, "1.0.0", manifest(1), existing_script);
    fixture.generation(1, vec![existing.clone()]);
    fixture.apply().unwrap();

    let added_script = "return 'new-flow-source';";
    let mut added = fixture.version(SECOND, "1.0.0", manifest(1), added_script);
    added["status"] = json!("added");
    let shown = present(existing);
    let reply = check_compact_v2(&fixture, &[shown, added]);
    let flows = reply["flows"].as_array().unwrap();
    assert_eq!(flows.len(), 2, "{reply}");
    assert_eq!(flows[0]["name"], NAME);
    assert_eq!(flows[0]["status"], "present");
    assert_source(&flows[0], "src/main.js", existing_script);
    assert_eq!(flows[1]["name"], SECOND);
    assert_eq!(flows[1]["status"], "added");
    assert_source(&flows[1], "src/main.js", added_script);
    assert!(reply["card_facts"].get(NAME).is_none());
    assert!(reply["card_facts"].get(SECOND).is_some());
    assert_no_script(&reply, &[existing_script, added_script]);
    vector("present-and-added.json", &reply);
}

#[test]
fn catalog_flow_view_compact_v2_update_rows_cover_empty_and_real_differences() {
    let fixture = Fixture::new();
    let script = "return 'unchanged-update-source';";
    let v1 = fixture.version(NAME, "1.0.0", manifest(1), script);
    fixture.generation(1, vec![v1]);
    fixture.apply().unwrap();
    let v2 = fixture.version(NAME, "2.0.0", manifest(2), script);
    let empty = check_compact_v2(&fixture, std::slice::from_ref(&v2));
    assert_eq!(
        empty["flows"][0]["flow"]["update"],
        json!({"from_version":1, "changes":null, "rows":[]})
    );
    assert_eq!(empty["flows"][0]["asks"], false);
    assert_no_script(&empty, &[script]);
    vector("update-empty.json", &empty);

    let fixture = Fixture::new();
    let mut before = manifest(1);
    before["net"] = json!({"fetch":[{"host":"old.example","methods":["GET"]}]});
    let before_script = "return 'before-permission-source';";
    let v1 = fixture.version(NAME, "1.0.0", before, before_script);
    fixture.generation(1, vec![v1]);
    fixture.apply().unwrap();

    let mut after = manifest(2);
    after["trigger"] = json!({"schedule":{"interval":"5m"}});
    after["net"] = json!({"fetch":[{"host":"new.example","methods":["GET","POST"]}]});
    let note = "Move to the new endpoint and allow the new writes.";
    after["changes"] = json!(note);
    let after_script = "return 'after-permission-source';";
    let v2 = fixture.version(NAME, "2.0.0", after, after_script);
    let changed = check_compact_v2(&fixture, std::slice::from_ref(&v2));
    assert_eq!(changed["ok"], true, "{changed}");
    let update = &changed["flows"][0]["flow"]["update"];
    assert_eq!(update["from_version"], 1);
    assert_eq!(update["changes"], note);
    let rows = update["rows"].as_array().unwrap();
    assert!(
        rows.iter().any(|row| {
            row["change"] == "changed" && row["before"].is_string() && row["after"].is_string()
        }),
        "{rows:?}"
    );
    assert!(
        rows.iter().any(|row| {
            row["change"] == "added" && row["before"].is_null() && row["after"].is_string()
        }),
        "{rows:?}"
    );
    assert!(
        rows.iter().any(|row| {
            row["change"] == "removed" && row["before"].is_string() && row["after"].is_null()
        }),
        "{rows:?}"
    );
    for row in rows {
        assert_eq!(row.as_object().unwrap().len(), 4, "{row}");
        assert!(row.get("change").is_some());
        assert!(row.get("label").is_some());
        assert!(row.get("before").is_some());
        assert!(row.get("after").is_some());
    }
    assert!(changed["flows"][0].get("asks").is_none());
    assert_no_script(&changed, &[before_script, after_script]);
    vector("update-changed.json", &changed);
}

#[test]
fn catalog_flow_view_compact_v2_refuses_every_other_review_value() {
    let fixture = Fixture::new();
    let package = fixture.version(NAME, "1.0.0", manifest(1), "return 1;");
    for review in [
        json!("compact/v1"),
        json!("v2"),
        json!(""),
        Value::Null,
        json!(false),
        json!(1),
        json!([]),
        json!({}),
    ] {
        let mut params = check_params(std::slice::from_ref(&package));
        params["review"] = review.clone();
        let error = fixture
            .module
            .handle(&caller(), "catalog_consumer.check", params)
            .unwrap_err();
        assert_eq!(error.code, "invalid_params", "{review}");
        assert!(error.message.contains("review"), "{error:?}");
        assert_eq!(error.detail, None);
    }
}

#[test]
fn catalog_flow_view_compact_v2_refuses_a_reply_over_one_mib() {
    let fixture = Fixture::new();
    let padded = |explanation_chars| {
        let mut value = manifest(1);
        value["purpose"] = json!("p".repeat(1024));
        value["explanation"] = json!("e".repeat(explanation_chars));
        value
    };
    let largest_name = "@example/flow-0000";
    let largest = fixture.version(largest_name, "1.0.0", padded(1500), "return 0;");
    let single = check_compact_v2(&fixture, std::slice::from_ref(&largest));
    let single_size = basal_core::codemode::canonical::to_canonical_json(&single).len();
    let small = fixture.version("@example/flow-0001", "1.0.0", padded(1400), "return 0;");
    let small_reply = check_compact_v2(&fixture, std::slice::from_ref(&small));
    let small_size = basal_core::codemode::canonical::to_canonical_json(&small_reply).len();
    assert!(single_size > small_size);
    let count = basal_proto::MAX_VALUE_BYTES / small_size + 10;
    let mut packages = vec![largest, small];
    for index in 2..count {
        let name = format!("@example/flow-{index:04}");
        packages.push(fixture.version(&name, "1.0.0", padded(1400), "return 0;"));
    }

    let mut params = check_params(&packages);
    params["review"] = json!("compact/v2");
    let error = match fixture
        .module
        .handle(&caller(), "catalog_consumer.check", params)
    {
        Err(error) => error,
        Ok(reply) => panic!(
            "reply had {} canonical bytes; count={count}, small_size={small_size}",
            basal_core::codemode::canonical::to_canonical_json(&reply).len()
        ),
    };
    assert_eq!(error.code, "review_too_large", "{error:?}");
    assert!(error.message.contains("1048576"), "{error:?}");
    let names = error.detail.as_ref().unwrap()["packages"]
        .as_array()
        .unwrap();
    assert_eq!(names.len(), count);
    assert_eq!(names[0], largest_name, "largest entry is named first");
    error_vector("review-too-large.json", &error);
}

#[test]
fn catalog_flow_view_compact_v2_added_provider_need() {
    let fixture = Fixture::new();
    let mut manifest = manifest(1);
    manifest["net"] = json!({"fetch":[{"host":"api.openai.com","methods":["GET"]}]});
    manifest["secrets"] = json!([{"provider":"openai","target":{"scheme":"https","host":"api.openai.com","path":"/apps"},"methods":["GET"]}]);
    let script = "return 1;";
    let package = fixture.version(NAME, "1.0.0", manifest, script);
    let reply = check_compact_v2(&fixture, std::slice::from_ref(&package));
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(
        reply["needs"],
        json!([{"provider":"openai","package":"@example/flow-watch","version":"1.0.0"}]),
        "{reply}"
    );
    let extra = reply["flows"][0]["flow"]["extra"]
        .as_array()
        .unwrap()
        .clone();
    assert!(
        extra.iter().any(|row| row["label"] == "Uses secrets"
            && row["value"] == "openai provider for api.openai.com"),
        "{reply}"
    );
    assert_eq!(reply["flows"][0]["status"], "added", "{reply}");
    assert_eq!(reply["flows"].as_array().unwrap().len(), 1, "{reply}");
    assert_source(&reply["flows"][0], "src/main.js", script);
    assert_no_script(&reply, &[script]);
    vector("added-provider-need.json", &reply);
}

#[test]
fn catalog_flow_view_compact_v2_added_two_keyed_flows_bind_needs_to_packages() {
    let fixture = Fixture::new();
    let mut first_manifest = manifest(1);
    first_manifest["net"] = json!({"fetch":[{"host":"api.openai.com","methods":["GET"]}]});
    first_manifest["secrets"] = json!([{"provider":"openai","target":{"scheme":"https","host":"api.openai.com","path":"/apps"},"methods":["GET"]}]);
    let first_script = "return 1;";
    let first = fixture.version(NAME, "1.0.0", first_manifest, first_script);
    let mut second_manifest = manifest(1);
    second_manifest["net"] = json!({"fetch":[{"host":"api.openai.com","methods":["GET"]},{"host":"api.github.com","methods":["GET"]}]});
    second_manifest["secrets"] = json!([
        {"provider":"openai","target":{"scheme":"https","host":"api.openai.com","path":"/apps"},"methods":["GET"]},
        {"provider":"github","target":{"scheme":"https","host":"api.github.com","path":"/repos"},"methods":["GET"]}
    ]);
    let second_script = "return 2;";
    let second = fixture.version(SECOND, "1.0.0", second_manifest, second_script);
    let reply = check_compact_v2(&fixture, &[first, second]);
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(
        reply["needs"],
        json!([
            {"provider":"github","package":"@example/flow-note","version":"1.0.0"},
            {"provider":"openai","package":"@example/flow-note","version":"1.0.0"},
            {"provider":"openai","package":"@example/flow-watch","version":"1.0.0"}
        ]),
        "{reply}"
    );
    let flows = reply["flows"].as_array().unwrap();
    assert_eq!(flows.len(), 2, "{reply}");
    assert_eq!(flows[0]["name"], NAME, "{reply}");
    assert_eq!(flows[0]["status"], "added", "{reply}");
    assert_eq!(flows[1]["name"], SECOND, "{reply}");
    assert_eq!(flows[1]["status"], "added", "{reply}");
    assert_source(&flows[0], "src/main.js", first_script);
    assert_source(&flows[1], "src/main.js", second_script);
    assert_no_script(&reply, &[first_script, second_script]);
    let second_extra = flows[1]["flow"]["extra"].as_array().unwrap().clone();
    assert!(
        second_extra.iter().any(|row| row["label"] == "Uses secrets"
            && row["value"] == "openai provider for api.openai.com"),
        "{reply}"
    );
    assert!(
        second_extra.iter().any(|row| row["label"] == "Uses secrets"
            && row["value"] == "github provider for api.github.com"),
        "{reply}"
    );
    vector("added-two-keyed-flows.json", &reply);
}
