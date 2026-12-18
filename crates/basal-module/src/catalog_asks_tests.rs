use super::*;

use basal_host::{EventBody, EventOrigin};

fn review(fixture: &Fixture, package: &Value, compact_v2: bool) -> Value {
    let mut params = check_params(std::slice::from_ref(package));
    if compact_v2 {
        params["review"] = json!("compact/v2");
    }
    fixture
        .module
        .handle(&caller(), "catalog_consumer.check", params)
        .unwrap()
}

fn asks_for(reply: &Value, compact_v2: bool) -> Option<bool> {
    let entry = if compact_v2 {
        reply["flows"]
            .as_array()
            .and_then(|flows| flows.iter().find(|entry| entry["name"] == NAME))
    } else {
        reply["card_facts"].get(NAME)
    };
    entry
        .and_then(|entry| entry.get("asks"))
        .and_then(Value::as_bool)
}

fn no_setup(_: &Fixture) {}

fn event_setup(fixture: &Fixture) {
    fixture.catalog.mock.set_event(
        "plexus",
        "pull_request_review",
        1,
        EventDecl {
            headers: vec!["repo".into()],
            origin: EventOrigin::External,
            body: EventBody::Inline,
        },
    );
}

fn model_setup(fixture: &Fixture) {
    model_op(fixture, OpKind::Query);
}

fn event_manifest(version: u32) -> Value {
    let mut value = manifest(version);
    value["trigger"] = json!({"events":[{
        "module":"plexus", "name":"pull_request_review", "version":1
    }]});
    value
}

fn template_manifest(version: u32) -> Value {
    let mut value = manifest(version);
    value["params"] = json!({"count":{"type":"integer","min":1,"max":5}});
    value["template"] = json!({"max_per_agent":4,"max_lifetime":"1h"});
    value
}

fn assert_update_asks_with(
    compact_v2: bool,
    case: &str,
    before: Value,
    after: Value,
    scripts: (&str, &str),
    expected: Option<bool>,
    setup: fn(&Fixture),
) {
    let fixture = Fixture::new();
    setup(&fixture);
    let installed = fixture.version(NAME, "1.0.0", before, scripts.0);
    fixture.generation(1, vec![installed]);
    fixture.apply().unwrap();

    let update = fixture.version(NAME, "2.0.0", after, scripts.1);
    let reply = review(&fixture, &update, compact_v2);
    assert_eq!(reply["ok"], true, "{case}: {reply}");
    assert!(
        reply["card_facts"][NAME]["update"].is_object(),
        "{case} must exercise an update: {reply}"
    );
    assert_eq!(asks_for(&reply, compact_v2), expected, "{case}: {reply}");
}

fn assert_update_asks(
    compact_v2: bool,
    case: &str,
    before: Value,
    after: Value,
    expected: Option<bool>,
    setup: fn(&Fixture),
) {
    assert_update_asks_with(
        compact_v2,
        case,
        before,
        after,
        ("return 'same script';", "return 'same script';"),
        expected,
        setup,
    );
}

#[test]
fn catalog_asks_false_for_grant_removal_and_script_only_updates() {
    for compact_v2 in [false, true] {
        let mut before = manifest(1);
        before["ops"] = json!([{"module":"mock","op":"echo"}]);
        assert_update_asks(
            compact_v2,
            "grant removal",
            before,
            manifest(2),
            Some(false),
            no_setup,
        );
        assert_update_asks_with(
            compact_v2,
            "script-only change",
            manifest(1),
            manifest(2),
            ("return 'before';", "return 'after';"),
            Some(false),
            no_setup,
        );
    }
}

#[test]
fn catalog_asks_omitted_for_new_packages_and_present_entries() {
    for compact_v2 in [false, true] {
        let fixture = Fixture::new();
        let package = fixture.version(NAME, "1.0.0", manifest(1), "return 1;");
        let added = review(&fixture, &package, compact_v2);
        assert_eq!(added["ok"], true, "{added}");
        assert_eq!(asks_for(&added, compact_v2), None, "new package: {added}");

        fixture.generation(1, vec![package.clone()]);
        fixture.apply().unwrap();
        let mut package = package;
        package["status"] = json!("present");
        let present = review(&fixture, &package, compact_v2);
        assert_eq!(present["ok"], true, "{present}");
        assert_eq!(
            asks_for(&present, compact_v2),
            None,
            "present entry: {present}"
        );
    }
}

#[test]
fn catalog_asks_omitted_for_every_kind_of_permission_growth() {
    for compact_v2 in [false, true] {
        let mut added_op = manifest(2);
        added_op["ops"] = json!([{"module":"mock","op":"echo"}]);
        assert_update_asks(
            compact_v2,
            "added op",
            manifest(1),
            added_op,
            None,
            no_setup,
        );

        let mut quieter = manifest(1);
        quieter["sinks"] = json!([{"agent":"$self","digest_max":"silent"}]);
        let mut louder = manifest(2);
        louder["sinks"] = json!([{"agent":"$self","digest_max":"wake"}]);
        assert_update_asks(compact_v2, "widened sink", quieter, louder, None, no_setup);

        let mut narrower = manifest(1);
        narrower["audience"] = json!({"kind":"agent","id":AGENT});
        let mut wider = manifest(2);
        wider["audience"] = json!({"kind":"global"});
        assert_update_asks(
            compact_v2,
            "widened audience",
            narrower,
            wider,
            None,
            no_setup,
        );

        let mut before = manifest(1);
        before["net"] = json!({"fetch":[{"host":"old.example","methods":["GET"]}]});
        let mut after = manifest(2);
        after["net"] = json!({"fetch":[
            {"host":"old.example","methods":["GET"]},
            {"host":"new.example","methods":["GET"]}
        ]});
        assert_update_asks(compact_v2, "new web host", before, after, None, no_setup);

        let mut before = manifest(1);
        before["net"] = json!({"fetch":[{"host":"api.github.com","methods":["GET"]}]});
        let mut after = manifest(2);
        after["net"] = before["net"].clone();
        after["secrets"] = json!([{
            "provider":"github",
            "target":{"scheme":"https","host":"api.github.com","path":"/repos"},
            "methods":["GET"]
        }]);
        let secret = after["secrets"].clone();
        assert_update_asks(
            compact_v2,
            "added secret",
            before.clone(),
            after,
            None,
            no_setup,
        );

        // Removing an ordinary grant is safe, but removing a secret does not
        // erase the installed version's existing key need.
        let mut installed_secret = before.clone();
        installed_secret["secrets"] = secret;
        let mut after = manifest(2);
        after["net"] = before["net"].clone();
        assert_update_asks(
            compact_v2,
            "installed secret need",
            installed_secret,
            after,
            None,
            no_setup,
        );

        let before = model_manifest(1);
        let mut after = model_manifest(2);
        after["model_cost_usd"]["per_run"] = json!(0.75);
        assert_update_asks(
            compact_v2,
            "raised spend cap",
            before,
            after,
            None,
            model_setup,
        );
    }
}

#[test]
fn catalog_asks_omitted_for_trigger_and_template_changes() {
    for compact_v2 in [false, true] {
        let before = event_manifest(1);
        let mut after = event_manifest(2);
        after["trigger"]["schedule"] = json!({"interval":"1m"});
        assert_update_asks(
            compact_v2,
            "new schedule trigger",
            before,
            after,
            None,
            event_setup,
        );

        let mut before = event_manifest(1);
        before["trigger"]["events"][0]["match"] = json!({"repo":"cortexkit/*"});
        let mut after = event_manifest(2);
        after["trigger"]["events"][0]["match"] = json!({"repo":"*"});
        assert_update_asks(
            compact_v2,
            "event match change",
            before,
            after,
            None,
            event_setup,
        );

        let mut before = template_manifest(1);
        before["trigger"]["on_create"] = json!(false);
        let mut after = template_manifest(2);
        after["trigger"]["on_create"] = json!(true);
        assert_update_asks(
            compact_v2,
            "on_create change",
            before,
            after,
            None,
            no_setup,
        );

        assert_update_asks(
            compact_v2,
            "flow to template",
            manifest(1),
            template_manifest(2),
            None,
            no_setup,
        );
        assert_update_asks(
            compact_v2,
            "template to flow",
            template_manifest(1),
            manifest(2),
            None,
            no_setup,
        );
    }
}
