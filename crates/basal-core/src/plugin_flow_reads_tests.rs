//! Install admission of plugin tools: ops a provider serving dynamic tools
//! (`tool-catalog-dynamic/v1`) lists only in its `flow`-preset catalog.
use super::*;
use basal_host::MockCatalog;
use serde_json::json;

const PLUGIN_READ: &str = "linear_list_issues";

fn row(name: &str, read_only: bool, modes: Value) -> Value {
    let mut row = json!({"name":name,"schema_digest":"0".repeat(64),"semantics":1,
        "capabilities":["plugin:linear"],"modes":modes,
        "description":"Linear: List issues.","input_schema":{"type":"object"},
        "result_format":"tool-result/v1"});
    if read_only {
        row["read_only"] = json!(true);
    }
    row
}

fn catalog() -> MockCatalog {
    let catalog = MockCatalog::standard();
    catalog.set_dynamic_flow_tool(
        "plexus",
        PLUGIN_READ,
        row(PLUGIN_READ, true, json!(["flow"])),
    );
    catalog
}

fn manifest(op: &str, audience: Option<Value>) -> Manifest {
    let mut value = json!({"id":"plugin-reads","version":1,
        "explanation":"Reads Linear issues each morning and changes nothing.",
        "purpose":"Read Linear issues",
        "trigger":{"schedule":{"interval":"1h"}},
        "ops":[{"module":"plexus","op":op}]});
    if let Some(audience) = audience {
        value["audience"] = audience;
    }
    Manifest::parse(&value.to_string()).unwrap()
}

fn install(
    manifest: &Manifest,
    author: &str,
    catalog: &MockCatalog,
    package: bool,
    kinds: &mut crate::persona::OpKinds,
) -> std::result::Result<Validation, InstallError> {
    validate_observed(
        manifest,
        author,
        catalog,
        &ShellDenylist::default(),
        false,
        package,
        Some(kinds),
    )
}

#[test]
fn a_listed_plugin_read_is_admitted_as_a_query() {
    let mut kinds = crate::persona::OpKinds::new();
    let validation = install(
        &manifest(PLUGIN_READ, None),
        "ALF",
        &catalog(),
        false,
        &mut kinds,
    )
    .expect("an agent's flow may call a listed plugin read");
    let key = ("plexus".to_owned(), PLUGIN_READ.to_owned());
    assert_eq!(
        kinds.get(&key),
        Some(&crate::persona::OpObservation::Resolved {
            kind: OpKind::Query,
            model_tool: false,
        })
    );
    assert_eq!(
        validation.tool_policies.get(&key),
        Some(&crate::classify_cost::ToolPolicy::Ordinary)
    );
}

#[test]
fn a_plugin_row_that_is_not_a_flow_read_is_refused() {
    for (read_only, modes) in [(false, json!(["flow"])), (true, json!(["codemode"]))] {
        let catalog = catalog();
        catalog.set_dynamic_flow_tool(
            "plexus",
            "linear_create_issue",
            row("linear_create_issue", read_only, modes.clone()),
        );
        let refused = install(
            &manifest("linear_create_issue", None),
            "ALF",
            &catalog,
            false,
            &mut Default::default(),
        );
        assert!(
            matches!(
                refused,
                Err(InstallError::FlowOpNotServed { ref op, .. }) if op == "linear_create_issue"
            ),
            "read_only={read_only} modes={modes}: {refused:?}"
        );
    }
}

#[test]
fn a_plugin_read_must_declare_tool_result_v1() {
    for format in [None, Some("other-format/v1")] {
        let catalog = catalog();
        let mut row = row(PLUGIN_READ, true, json!(["flow"]));
        match format {
            Some(format) => row["result_format"] = json!(format),
            None => {
                row.as_object_mut().unwrap().remove("result_format");
            }
        }
        catalog.set_dynamic_flow_tool("plexus", PLUGIN_READ, row);
        let refused = install(
            &manifest(PLUGIN_READ, None),
            "ALF",
            &catalog,
            false,
            &mut Default::default(),
        );
        assert!(
            matches!(refused, Err(InstallError::FlowOpNotServed { ref reason, .. })
                if reason.contains("tool-result/v1")),
            "format={format:?}: {refused:?}"
        );
    }
}

#[test]
fn an_undeclared_op_no_plugin_row_lists_stays_unknown() {
    // On a provider serving dynamic tools, and on one that doesn't.
    for (catalog, module_op) in [
        (catalog(), "linear_delete_everything"),
        (MockCatalog::standard(), PLUGIN_READ),
    ] {
        let refused = install(
            &manifest(module_op, None),
            "ALF",
            &catalog,
            false,
            &mut Default::default(),
        );
        assert!(
            matches!(refused, Err(InstallError::UnknownOp { ref op, .. }) if op == module_op),
            "{module_op}: {refused:?}"
        );
    }
}

#[test]
fn a_missing_plugin_tool_might_still_be_available_in_chat() {
    let op = "local_clock_time";
    let Err(error) = install(
        &manifest(op, None),
        "ALF",
        &catalog(),
        false,
        &mut Default::default(),
    ) else {
        panic!("a tool absent from the automation list must be refused");
    };
    let message = error.to_string();
    assert!(
        message.contains("does not offer local_clock_time to automations"),
        "{message}"
    );
    assert!(message.contains("marked read-only"), "{message}");
    assert!(message.contains("UnknownOp"), "{message}");
}

#[test]
fn a_flow_owned_by_no_single_fonso_cannot_use_plugins() {
    let refusals = [
        ("operator", None),
        (crate::decisions::LOCAL_AUTHOR, None),
        ("ALF", Some(json!({"kind":"global"}))),
    ];
    for (author, audience) in refusals {
        let refused = install(
            &manifest(PLUGIN_READ, audience.clone()),
            author,
            &catalog(),
            false,
            &mut Default::default(),
        );
        assert!(
            matches!(
                refused,
                Err(InstallError::PluginNeedsFonso { ref module, ref op })
                    if module == "plexus" && op == PLUGIN_READ
            ),
            "{author} {audience:?}: {refused:?}"
        );
    }
    // A package copy belongs to the Fonso it was made for, whoever filed
    // the package.
    install(
        &manifest(PLUGIN_READ, None),
        crate::decisions::OPERATOR_ACTOR,
        &catalog(),
        true,
        &mut Default::default(),
    )
    .expect("each package copy belongs to one Fonso");
}
