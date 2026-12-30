//! The build gate for the subc manifest: the built `ck-basal --manifest`
//! must print a manifest subc-protocol's own type accepts and its own
//! checks pass, declaring exactly the ops basal serves. A manifest
//! regression fails here, in the build, rather than at the daemon's
//! registration.

use basal_testkit::dev_binary;
use std::collections::BTreeSet;
use std::process::Command;

use basal_module::manifest::{BUILD_GIT_DIRTY, BUILD_GIT_SHA, MODULE_ID, OPERATIONS};
use serde_json::Value;
use subc_protocol::PROTOCOL_VERSION;
use subc_protocol::manifest::{
    ManagementOperationKind, ModuleManifest, ProviderRole, validate_hello_provider_declarations,
    validate_manifest_capability_grammar,
};

#[test]
fn basal_declares_no_routing_consumers() {
    // Basal never selects a model: Broca's model tools route under Broca's own
    // consumer names, so basal's manifest carries no routing declarations.
    let manifest = basal_module::manifest::manifest();
    assert!(manifest.role_declarations.is_empty());
}

#[test]
fn declares_the_template_features_catalog_flows_can_require() {
    let provides = basal_module::manifest::manifest()
        .capabilities
        .unwrap()
        .provides;
    // The watch packages require `cap/basal.projects@1`, so without this
    // declaration every computer would skip them.
    for capability in [
        "cap-basal-cron/v1",
        "cap-basal-projects/v1",
        "cap-basal-ongoing/v1",
    ] {
        assert!(
            provides.iter().any(|cap| cap == capability),
            "{capability}: {provides:?}"
        );
    }
    // The catalog reads a declaration `cap-<area>[-<verb>]/v<major>` as a token
    // and ignores any other form, such as one with a third part.
    for name in provides.iter().filter(|name| name.starts_with("cap-")) {
        assert!(is_catalog_capability(name), "{name}");
    }
    assert!(!is_catalog_capability("cap-basal-project-folders/v1"));
}

fn is_catalog_capability(name: &str) -> bool {
    let Some((parts, major)) = name
        .strip_prefix("cap-")
        .and_then(|rest| rest.split_once("/v"))
    else {
        return false;
    };
    let parts: Vec<&str> = parts.split('-').collect();
    parts.len() <= 2
        && parts.iter().all(|part| {
            part.starts_with(|c: char| c.is_ascii_lowercase())
                && part
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        })
        && !major.is_empty()
        && !major.starts_with('0')
        && major.chars().all(|c| c.is_ascii_digit())
}

#[test]
fn declares_callosum_phone_operations_and_no_third_party_code() {
    // The expected Callosum declaration block, copied inline so the test
    // does not read an external file to pass.
    let expected = serde_json::json!({
        "operation_titles": {
            "flow.details": "See an automation's details",
            "flow.disable": "Pause automations",
            "flow.enable": "Resume automations",
            "flow.overview": "See automations",
            "flow.overview_watch": "Follow changes to automations",
            "flow.restore_status": "Review automations after a restore",
            "flow.restore_resume": "Confirm what runs after a restore",
            "flow.templates": "See ready-made automations",
            "flow.uninstall": "Remove automations"
        },
        "provider_declarations": {
            "callosum": {
                "version": 1,
                "phone_operations": [
                    {"surface": "management", "name": "flow.details", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.disable", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.enable", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.overview", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.overview_watch", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.restore_resume", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.restore_status", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.templates", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.uninstall", "audience": ["phone", "app"]}
                ]
            }
        },
        "hosts_third_party_code": false
    });
    let manifest = basal_module::manifest::manifest();
    // ck-basal runs no third-party code itself; scripts run only in the
    // separate ck-basal-worker process.
    assert_eq!(manifest.hosts_third_party_code, Some(false));
    let actual = serde_json::to_value(&manifest).expect("manifest serializes");
    assert_eq!(
        actual["provider_declarations"], expected["provider_declarations"],
        "Callosum declarations for paired phones and desktop apps differ"
    );
    assert_eq!(
        actual["hosts_third_party_code"],
        expected["hosts_third_party_code"],
    );
    // A person sees a title for each of them, never a technical name.
    assert_eq!(actual["operation_titles"], expected["operation_titles"]);
    // Both clients get exactly the same operations, never the host computer.
    let served: BTreeSet<&str> = OPERATIONS.iter().map(|(name, _, _)| *name).collect();
    let phone_operations = actual["provider_declarations"]["callosum"]["phone_operations"]
        .as_array()
        .expect("phone_operations is an array");
    assert_eq!(phone_operations.len(), 9);
    for operation in phone_operations {
        assert_eq!(operation["surface"], "management");
        assert_eq!(operation["audience"], serde_json::json!(["phone", "app"]));
        let name = operation["name"]
            .as_str()
            .expect("phone operation has a name");
        assert!(
            served.contains(name),
            "{name} is not a management operation basal serves"
        );
    }
    // The daemon's HELLO checks accept the declaration block.
    let hello = serde_json::json!({"manifest": {"provider_declarations": actual["provider_declarations"].clone()}});
    validate_hello_provider_declarations(&hello).expect("HELLO provider declarations");
}

#[test]
fn restore_review_wiring_manifest_requires_the_app_flow_operations() {
    let manifest = basal_module::manifest::manifest();
    let raw = serde_json::to_value(&manifest).unwrap();
    assert_eq!(
        raw["operation_requires"],
        serde_json::json!({
            "flow.restore_resume": ["flow.enable", "flow.restore_status"],
            "flow.restore_status": ["flow.details", "flow.overview"],
        })
    );
    assert_eq!(
        raw["flow_operations"],
        serde_json::json!(["diagnostics.findings"])
    );
    let management = manifest
        .provides
        .iter()
        .find_map(|role| match role {
            ProviderRole::ManagementSurface { operations, .. } => Some(operations),
            _ => None,
        })
        .unwrap();
    for (name, kind) in [
        ("flow.restore_status", ManagementOperationKind::Query),
        ("flow.restore_resume", ManagementOperationKind::Mutate),
    ] {
        assert!(
            management
                .iter()
                .any(|op| op.name == name && op.kind == kind)
        );
    }
}

#[test]
fn the_built_binary_prints_a_manifest_subc_protocol_accepts() {
    let output = Command::new(dev_binary(env!("CARGO_BIN_EXE_ck-basal")))
        .arg("--manifest")
        // Offline inspection must not need supervision.
        .env_remove("SUBC_MODULE_ID")
        .env_remove("SUBC_LAUNCH_NONCE")
        .output()
        .expect("run ck-basal --manifest");
    assert!(
        output.status.success(),
        "exit {:?}, stderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let raw: Value = serde_json::from_slice(&output.stdout).expect("--manifest prints JSON");
    // The daemon's own checks on the raw form, then the typed decode.
    validate_manifest_capability_grammar(&raw).expect("capability grammar");
    let manifest: ModuleManifest =
        serde_json::from_value(raw.clone()).expect("decodes as subc-protocol's ModuleManifest");
    manifest
        .validate_capability_grammar()
        .expect("typed capability grammar");
    if let Some(provenance) = &manifest.provenance {
        provenance.validate().expect("provenance");
    }
    // Nothing is lost or invented by the decode: re-encoding gives the same
    // document, so no field the binary prints is unknown to the protocol.
    assert_eq!(
        serde_json::to_value(&manifest).expect("re-encode"),
        raw,
        "the printed manifest has fields subc-protocol does not know"
    );

    assert_eq!(manifest.module_id, MODULE_ID);
    assert_eq!(manifest.display_name.as_deref(), Some("Automations"));
    assert_eq!(manifest.module_name.as_deref(), Some("Basal"));
    assert_eq!(manifest.icon.as_deref(), Some("workflow"));
    // ck-basal runs no third-party code itself; scripts run only in the
    // separate ck-basal-worker process.
    assert_eq!(manifest.hosts_third_party_code, Some(false));
    assert!(
        manifest
            .provider_declarations
            .as_ref()
            .is_some_and(|declarations| declarations.contains_key("callosum"))
    );
    assert!(
        manifest
            .capabilities
            .as_ref()
            .unwrap()
            .provides
            .iter()
            .any(|cap| cap == cortexkit_role_tool_provider::STOP_SESSION_V1),
        "basal must advertise session stop at the provider level"
    );
    assert!(
        manifest
            .capabilities
            .as_ref()
            .unwrap()
            .provides
            .iter()
            .any(|cap| cap == "bind-no-project/v1"),
        "basal must opt in to project-free bind identities"
    );
    assert!(
        manifest
            .capabilities
            .as_ref()
            .unwrap()
            .provides
            .iter()
            .any(|cap| cap == "ck-catalog-consumer-flow/v1"),
        "basal must advertise that it consumes catalog flow installs"
    );
    assert!(
        manifest
            .capabilities
            .as_ref()
            .unwrap()
            .provides
            .iter()
            .any(|cap| cap == "doctor/v1"),
        "basal must advertise its offline doctor commands"
    );
    assert_eq!(manifest.protocol_ver, PROTOCOL_VERSION);
    assert_eq!(manifest.module_version, env!("CARGO_PKG_VERSION"));
    let [
        ProviderRole::ToolProvider { tools, .. },
        ProviderRole::ManagementSurface { operations, .. },
        ProviderRole::InternalService {
            service_id,
            transport,
            agent_facing,
            operations: agent_data_ops,
        },
        ProviderRole::InternalService {
            service_id: catalog_service,
            transport: catalog_transport,
            agent_facing: catalog_agent_facing,
            operations: catalog_ops,
        },
    ] = manifest.provides.as_slice()
    else {
        panic!(
            "one tool provider, one management surface, the agent-data and catalog-consumer services, got {:?}",
            manifest.provides
        );
    };
    // Entorhinal opens its move routes to this service; the daemon refuses
    // a route to a service the module didn't declare.
    assert_eq!(service_id, cortexkit_role_agent_data::SERVICE_ID);
    assert_eq!(*transport, subc_protocol::manifest::InternalTransport::Bulk);
    assert!(!agent_facing);
    assert_eq!(agent_data_ops, cortexkit_role_agent_data::REQUIRED_OPS);
    // The flow-kind capability needs this service too: without it the daemon
    // refuses Entorhinal's route with role_not_provided and installs time out.
    assert_eq!(catalog_service, "catalog-consumer");
    assert_eq!(
        *catalog_transport,
        subc_protocol::manifest::InternalTransport::Bulk
    );
    assert!(!catalog_agent_facing);
    assert_eq!(
        catalog_ops,
        &["catalog_consumer.check", "catalog_consumer.prefetch"]
    );
    assert!(
        manifest
            .capabilities
            .as_ref()
            .unwrap()
            .provides
            .iter()
            .any(|cap| cap == cortexkit_role_agent_data::PROVIDES)
    );
    assert_eq!(tools.len(), 2);
    assert_eq!(tools[1].name, "flow");
    assert_eq!(tools[0].name, "codemode");
    assert!(
        manifest
            .capabilities
            .as_ref()
            .unwrap()
            .provides
            .iter()
            .any(|cap| cap == "call-modes/v1"),
        "the daemon registration must advertise call-modes/v1 so consumers check tool.catalog for per-tool modes"
    );
    assert_eq!(tools[0].schema, basal_module::tool::schema());
    let declared: BTreeSet<(String, bool)> = operations
        .iter()
        .map(|o| (o.name.clone(), o.kind == ManagementOperationKind::Query))
        .collect();
    let served: BTreeSet<(String, bool)> = OPERATIONS
        .iter()
        .map(|(n, k, _)| ((*n).to_owned(), *k == ManagementOperationKind::Query))
        .collect();
    assert_eq!(declared, served);
    assert!(declared.contains(&("diagnostics.findings".into(), true)));
    assert!(
        manifest
            .flow_operations
            .as_ref()
            .unwrap()
            .iter()
            .any(|op| op == "diagnostics.findings")
    );
    for name in [
        "package.register",
        "package.get",
        "flow.instance.ensure",
        "flow.instance.remove",
        "flow.install",
        "flow.dry_run",
        "flow.health",
        "flow.list",
        "flow.reconcile",
        "flow.drain",
        "flow.disable",
        "flow.enable",
    ] {
        assert!(
            declared.iter().any(|(n, _)| n == name),
            "{name} is not declared"
        );
    }
    assert!(operations.iter().all(|o| o.description.is_some()));
    assert!(
        operations
            .iter()
            .any(|o| o.name == "flow.list" && o.kind == ManagementOperationKind::Query)
    );
}

#[test]
fn the_manifest_and_version_declare_the_embedded_build_revision() {
    let output = Command::new(dev_binary(env!("CARGO_BIN_EXE_ck-basal")))
        .arg("--manifest")
        .output()
        .expect("run ck-basal --manifest");
    let manifest: ModuleManifest = serde_json::from_slice(&output.stdout).expect("manifest");
    let provenance = manifest
        .provenance
        .expect("the manifest declares build provenance");
    // A revision is declared only for a clean build that was told its commit
    // (script/stage.sh does both); every other build says it never derived one.
    let declared = (BUILD_GIT_SHA != "unknown" && !BUILD_GIT_DIRTY).then_some(BUILD_GIT_SHA);
    assert_eq!(provenance.build_git_sha.as_deref(), declared);
    assert_eq!(
        provenance.build_git_sha_absence_reason.is_some(),
        declared.is_none()
    );

    let output = Command::new(dev_binary(env!("CARGO_BIN_EXE_ck-basal")))
        .arg("--version")
        .output()
        .expect("run ck-basal --version");
    assert!(output.status.success());
    let line = String::from_utf8_lossy(&output.stdout);
    assert!(
        line.starts_with(&format!(
            "ck-basal {} ({BUILD_GIT_SHA}",
            env!("CARGO_PKG_VERSION")
        )),
        "{line}"
    );
}

#[test]
fn anything_but_the_manifest_or_version_flag_or_a_subc_connection_is_refused() {
    // `--help` and `-h` now print usage with exit 0 (see cli_help.rs) and
    // no longer belong in this refusal list.
    for args in [vec![], vec!["serve"], vec!["--version", "x"]] {
        let output = Command::new(dev_binary(env!("CARGO_BIN_EXE_ck-basal")))
            .args(&args)
            .output()
            .expect("run ck-basal");
        assert_eq!(output.status.code(), Some(64), "{args:?}");
    }
}
