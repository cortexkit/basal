mod common;
mod reader_vectors;

use basal_module::caller::{self, Caller};
use common::{
    Fixture, Options, agent, events_manifest, fixture, install_approved, register_approved_package,
};
use serde_json::json;
use subc_protocol::Principal;
use subc_protocol::scope::{ScopeKind, ScopeStamp};

fn assert_phone_title(f: &Fixture, flow_id: &str, title: &str) {
    let details = f
        .module
        .handle(
            &Caller::OperatorApp,
            "flow.details",
            json!({"flow_id":flow_id}),
        )
        .unwrap();
    let overview = f
        .module
        .handle(&Caller::OperatorApp, "flow.overview", json!({}))
        .unwrap();
    let entries = overview["flows"].as_array().unwrap();
    let row = entries
        .iter()
        .find(|row| row["flow_id"] == flow_id)
        .unwrap();
    assert_eq!(details["title"], title);
    assert_eq!(row["title"], title);
}

#[test]
fn display_op_vectors_match_phone_titles_and_explicit_versions() {
    let f = fixture("flow-display-vectors", Options::default());
    let mut ordinary = events_manifest("display-flow");
    ordinary["title"] = json!("Earlier flow title");
    install_approved(&f, &Caller::Operator, "return 1;", &ordinary);
    ordinary["version"] = json!(2);
    ordinary["title"] = json!("Current flow title");
    ordinary["changes"] = json!("Changes the flow title and returned value.");
    install_approved(&f, &Caller::Operator, "return 2;", &ordinary);

    let owner = "agent_display_owner";
    f.catalog.add_named_agent(owner, "Display owner");
    let mut template = events_manifest("display-template");
    template["title"] = json!("Template instance title");
    template["sinks"][0]["agent"] = json!("$self");
    template["params"] = json!({"note":{"type":"string","max_bytes":128}});
    template["template"] = json!({"max_per_agent":2,"max_live":3,"max_lifetime":"1d"});
    register_approved_package(&f, "return 1;", &template);
    let instance = f.module.handle(&agent(owner), "flow.instantiate", json!({
        "template":"display-template","version":1,"params":{"note":"not a title"},"expires_in":"1h"
    })).unwrap();
    let instance_id = instance["flow_id"].as_str().unwrap();
    assert_phone_title(&f, "display-flow", "Current flow title");
    assert_phone_title(&f, instance_id, "Template instance title");

    let mut cases = Vec::new();
    for (name, caller, params, key, expected) in [
        (
            "ordinary",
            "callosum",
            json!({"flow_id":"display-flow"}),
            "/result/title",
            "Current flow title",
        ),
        (
            "ordinary-null-version",
            "callosum",
            json!({"flow_id":"display-flow","flow_version":null}),
            "/result/title",
            "Current flow title",
        ),
        (
            "ordinary-earlier-version",
            "callosum",
            json!({"flow_id":"display-flow","flow_version":1}),
            "/result/title",
            "Earlier flow title",
        ),
        (
            "template-instance",
            "callosum",
            json!({"flow_id":instance_id}),
            "/result/title",
            "Template instance title",
        ),
        (
            "template-instance-version",
            "callosum",
            json!({"flow_id":instance_id,"flow_version":1}),
            "/result/title",
            "Template instance title",
        ),
        (
            "flow-unknown",
            "callosum",
            json!({"flow_id":"missing-flow"}),
            "/error/code",
            "flow_unknown",
        ),
        (
            "version-unknown",
            "callosum",
            json!({"flow_id":"display-flow","flow_version":99}),
            "/error/code",
            "flow_unknown",
        ),
        (
            "caller-refused",
            "plexus",
            json!({"flow_id":"display-flow"}),
            "/error/code",
            "not_permitted",
        ),
    ] {
        let mut case = json!({"name":name,"caller":format!("reserved:{caller}"),
            "request":{"method":"flow.display","params":params}});
        case["reply"] = reader_vectors::replay(&f.module, &case);
        assert_eq!(case["reply"].pointer(key), Some(&json!(expected)), "{name}");
        if key == "/result/title" {
            assert_eq!(case["reply"]["result"], json!({"title":expected}));
        }
        cases.push(case);
    }
    reader_vectors::check_vectors("flow-display-v1", cases);
}

#[test]
fn display_op_requires_verified_unscoped_callosum_route() {
    assert!(basal_module::manifest::OPERATIONS.iter().any(|op| {
        op.0 == "flow.display" && op.1 == subc_protocol::manifest::ManagementOperationKind::Query
    }));
    let f = fixture("flow-display-caller", Options::default());
    let callosum = Principal::Reserved {
        module_id: "callosum".into(),
    };
    let scope = ScopeStamp::new(callosum.clone(), "display-scope", 1, ScopeKind::Head);
    for caller in [
        caller::from_route(Some(&callosum), Some(&scope)),
        caller::from_route(Some(&Principal::Unverified), None),
        Caller::Other("reserved:callosum".into()),
        Caller::Local,
        Caller::OperatorApp,
        Caller::Core,
    ] {
        let err = f
            .module
            .handle(&caller, "flow.display", json!({}))
            .unwrap_err();
        assert_eq!(err.code, "not_permitted", "{caller:?}");
    }
    let caller = caller::from_route(Some(&callosum), None);
    for params in [
        json!({}),
        json!({"flow_id":"f","flow_version":"1"}),
        json!({"flow_id":"f","extra":1}),
    ] {
        let err = f
            .module
            .handle(&caller, "flow.display", params)
            .unwrap_err();
        assert_eq!(err.code, "invalid_params");
    }
}
