use super::*;
use crate::manifest::Manifest;
use crate::runtime_authorization_regressions::TestRuntime;
use crate::{InstallError, InstallRequest, cards};

const SCRIPT: &str = "return 1;";
const INSTALL_ID: &str = "0123456789abcdef0123456789abcdef";

fn provider(text: bool) -> Value {
    let mut provides = vec!["consent/v1", CARD_EXPLANATIONS];
    if text {
        provides.push(CARD_TEXT);
    }
    json!({"module_id":"cingulate","capabilities":{"provides":provides}})
}

fn input<'a>(manifest_json: &'a str, catalog: &'a [Value]) -> CardInput<'a> {
    CardInput {
        version: Version {
            manifest_json,
            script: SCRIPT,
        },
        history: History::default(),
        attempt: 1,
        install_id: INSTALL_ID,
        provider: "cingulate",
        catalog,
    }
}

fn details() -> FlowDetails<'static> {
    FlowDetails {
        author: Author::Operator,
        session_ref: None,
        audience_name: None,
        workspace_name_error: None,
        room_titles: &[],
        deferred_digest_agents: &[],
        warnings: &Value::Null,
        dry_run_summary: &Value::Null,
        token_usage: &Value::Null,
        dry_run_text: None,
        secrets: &[],
    }
}

#[test]
fn package_requests_match_real_handler_captures_byte_for_byte() {
    const EXPLANATION: &str = "Checks the repository every 15 minutes and tells the agent what changed.\nIt reads nothing outside the repository.";
    const PACKAGE_SCRIPT: &str = "// package script bytes\n";
    let mut v1 = json!({"format":1,"id":"explanations","version":1,"template":{},
        "purpose":"Check the repository every 15 minutes.","trigger":{"schedule":{"interval":"15m"}},
        "sinks":[{"agent":"$self","digest_max":"silent"}]});
    let legacy = v1.to_string();
    v1["explanation"] = json!(EXPLANATION);
    let mut v2 = v1.clone();
    v2["version"] = json!(2);
    v2["sinks"][0]["digest_max"] = json!("wake");
    v2["template"] = json!({"fire_is_due":true});
    v2["changes"] = json!("Wakes the agent on review comments too.");
    let catalog = [provider(true)];
    for (manifest, prior, capture) in [
        (
            legacy.clone(),
            None,
            include_str!("../../../../test-vectors/flow-install-card-v1/legacy-package.json"),
        ),
        (
            v1.to_string(),
            None,
            include_str!("../../../../test-vectors/flow-install-card-v1/package-v1.json"),
        ),
        (
            v2.to_string(),
            Some(legacy.as_str()),
            include_str!("../../../../test-vectors/flow-install-card-v1/package-v2.json"),
        ),
    ] {
        let mut input = input(&manifest, &catalog);
        input.version.script = PACKAGE_SCRIPT;
        input.history.approved = prior.map(|manifest_json| Version {
            manifest_json,
            script: PACKAGE_SCRIPT,
        });
        let rendered = package(&input).unwrap();
        assert_eq!(rendered, serde_json::from_str::<Value>(capture).unwrap());
        assert_eq!(serde_json::to_string(&rendered).unwrap(), capture);
    }
}

fn manifest(version: u32) -> Value {
    json!({"id":"review-flow","version":version,"purpose":"Review the clock.",
        "explanation":"Reads the clock once an hour and changes nothing.",
        "trigger":{"schedule":{"interval":"1h"}}})
}

fn install_request(manifest: &Value) -> InstallRequest {
    InstallRequest {
        manifest: manifest.to_string(),
        script: SCRIPT.into(),
        author: "operator".into(),
        loop_override: false,
    }
}

#[test]
fn declined_v1_remains_update_history_and_multibyte_changes_are_uncut() {
    let fixture = TestRuntime::new();
    let v1 = fixture.rt.install(&install_request(&manifest(1))).unwrap();
    fixture.rt.store().write(|tx| {
        let card = cards::record(tx, &v1.flow_id, v1.version, &v1.code_hash, "operator", "{}", 1)?;
        tx.execute("UPDATE install_cards SET state='declined',decided_by='operator',decided_at=2 WHERE card_id=?1", [&card.card_id])?;
        Ok(())
    }).unwrap();
    let mut v2 = manifest(2);
    let changes = "🦀".repeat(300);
    let explanation = "語".repeat(1500);
    v2["changes"] = json!(changes);
    v2["explanation"] = json!(explanation);
    v2["title"] = json!("Review the clock");
    let request = install_request(&v2);
    fixture.rt.install(&request).unwrap();
    let catalog = [provider(false)];
    let mut input = input(&request.manifest, &catalog);
    input.history.has_earlier_version = fixture
        .rt
        .store()
        .read(|conn| Ok(earlier_flow_version(conn, &v1.flow_id, 2)?))
        .unwrap();
    let params = flow(&input, &details()).unwrap();
    assert_eq!(params["title"], "Flow update");
    assert_eq!(params["prompt"], "Update “Review the clock” to version 2?");
    assert_eq!(params["changes"]["text"], changes);
    assert_eq!(params["explanation"]["text"], explanation);
    assert!(params.get("comparison").is_none());
    assert!(params.get("capabilities").is_some());
}

#[test]
fn byte_ceiling_refuses_new_flow_and_package_but_exact_legacy_bytes_still_replay() {
    let fixture = TestRuntime::new();
    let mut value = manifest(2);
    value["changes"] = json!("🦀".repeat(301));
    let request = install_request(&value);
    let expected = ManifestError::ApprovalTextTooLong {
        field: "changes",
        bytes: 1204,
        cap: 1200,
    };
    assert_eq!(Manifest::parse(&request.manifest), Err(expected.clone()));
    assert_eq!(
        Manifest::parse_stored(&request.manifest)
            .unwrap()
            .changes
            .as_deref(),
        value["changes"].as_str()
    );
    assert!(
        matches!(fixture.rt.install(&request), Err(InstallError::Manifest(error)) if error == expected)
    );
    assert!(
        matches!(fixture.rt.register_package(SCRIPT, &request.manifest), Err(crate::packages::PackageError::Install(InstallError::Manifest(error))) if error == expected)
    );

    let hash = code_hash(SCRIPT, &request.manifest);
    fixture.rt.store().write(|tx| {
        tx.execute("INSERT INTO flows(flow_id,created_at) VALUES('review-flow',0)", [])?;
        tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,loop_override,state,installed_at,approval_ref,approved_at) VALUES('review-flow',2,?1,?2,?3,'operator',0,'approved',0,'legacy',1)", params![hash.as_slice(), request.manifest, SCRIPT])?;
        tx.execute("UPDATE flows SET approved_version=2 WHERE flow_id='review-flow'", [])?;
        tx.execute("INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at) VALUES('review-flow',2,?1,?2,?3,0)", params![SCRIPT, request.manifest, hash.as_slice()])?;
        Ok(())
    }).unwrap();
    let flow = fixture.rt.install(&request).unwrap();
    assert!(!flow.new);
    assert_eq!(flow.code_hash, hash);
    assert_eq!(
        fixture
            .rt
            .register_package(SCRIPT, &request.manifest)
            .unwrap()["new"],
        false
    );
    assert!(
        matches!(fixture.rt.install(&InstallRequest { script: "return 2;".into(), ..request }), Err(InstallError::Manifest(error)) if error == expected)
    );
}

#[test]
fn card_text_is_selected_by_provider_and_secrets_only_live_under_flow_identity() {
    let text = manifest(1).to_string();
    let dry = DryRunText {
        summary: "Reads nothing.".into(),
        would: vec![],
        problems: vec![],
    };
    let secrets = [SecretStatement {
        request_id: "01ARZ3NDEKTSV4RRFFQ69G5FAV",
        statement_b64url: "dGVzdA",
    }];
    let details = FlowDetails {
        dry_run_text: Some(&dry),
        secrets: &secrets,
        ..details()
    };
    for has_card_text in [false, true] {
        let catalog = [
            provider(has_card_text),
            json!({"module_id":"other","capabilities":{"provides":[CARD_TEXT]}}),
        ];
        let mut input = input(&text, &catalog);
        input.attempt = 2;
        let params = flow(&input, &details).unwrap();
        let hash = hex(&code_hash(SCRIPT, &text));
        assert_eq!(
            params["binding"],
            json!({"flow_id":"review-flow","version":1,"code_hash":hash,"attempt":2})
        );
        assert_eq!(
            params["dedup_key"],
            format!("flow_install:review-flow:1:2:{hash}")
        );
        assert_eq!(
            params["flow_install"]["flow_identity"]["install_id"],
            INSTALL_ID
        );
        assert_eq!(params["flow_install"]["secrets"], json!(secrets));
        assert!(params["flow_install"].get("install_id").is_none());
        assert!(params["flow_install"].get("dry_run_text").is_none());
        assert!(params.get("expires_in_ms").is_none());
        if has_card_text {
            assert_eq!(
                params["source"],
                json!({"language":"javascript","text":SCRIPT})
            );
            assert_eq!(params["dry_run_text"], json!(dry));
        } else {
            assert!(params.get("source").is_none());
            assert!(params.get("dry_run_text").is_none());
        }
    }
}

#[test]
fn missing_events_and_op_effects_come_from_the_daemon_catalog() {
    let mut value = manifest(1);
    value["trigger"]["events"] = json!(
        (1..=6)
            .map(|n| json!({"module":format!("module-{n}"), "name":"changed","version":1}))
            .collect::<Vec<_>>()
    );
    value["ops"] = json!([{"module":"module-1","op":"list"}, {"module":"module-2","op":"list"}]);
    let text = value.to_string();
    let catalog = [
        json!({"module_id":"module-1","events":[{"name":"changed","version":1}],
        "roles":[{"role":"management_surface","operations":[{"name":"list","kind":"query"}]}]}),
        provider(false),
    ];
    let params = flow(&input(&text, &catalog), &details()).unwrap();
    let warnings = params["warnings"].as_array().unwrap();
    assert_eq!(warnings.len(), 4);
    for (warning, n) in warnings[..3].iter().zip(2..=4) {
        assert!(warning.as_str().unwrap().contains(&format!("module-{n}")));
    }
    for n in 5..=6 {
        assert!(
            warnings[3]
                .as_str()
                .unwrap()
                .contains(&format!("module-{n}"))
        );
    }
    let rows = params["capabilities"]["rows"].as_array().unwrap();
    let row = |label| {
        rows.iter().find(|row| row["label"] == label).unwrap()["value"]
            .as_str()
            .unwrap()
    };
    assert!(row("Can read").contains("module-1"));
    assert!(!row("Can read").contains("module-2"));
    assert!(
        rows.iter().any(
            |row| row["value"].as_str().unwrap().contains("module-2") && row["label"] != "Runs"
        )
    );
}
