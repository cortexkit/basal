use basal_core::authorize::{self, ShellDenylist};
use basal_core::install::{self, InstallError};
use basal_core::manifest::{Audience, Manifest, ManifestError};
use basal_host::MockCatalog;
use basal_proto::{CallKind, Primitive};
use serde_json::{Value, json};

fn manifest(audience: Option<Value>) -> Value {
    let mut m = json!({
        "id": "audience-test", "version": 1, "explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose": "Delivery reach",
        "trigger": {"schedule": {"interval": "1h"}},
        "sinks": [{"agent": "SYNAPSE", "digest_max": "piggyback"}],
        "status": ["SYNAPSE"]
    });
    if let Some(audience) = audience {
        m["audience"] = audience;
        m["sinks"][0]["agent"] = json!("$audience");
        m["status"] = json!(["$audience"]);
    }
    m
}

fn parse(m: &Value) -> Result<Manifest, ManifestError> {
    Manifest::parse(&m.to_string())
}

#[test]
fn audience_field_shape_is_closed() {
    for value in [
        json!({"kind":"global"}),
        json!({"kind":"workspace","id":"team space"}),
        json!({"kind":"workspace","id":"$audience"}),
        json!({"kind":"agent","id":"SYNAPSE"}),
    ] {
        let m = parse(&manifest(Some(value.clone()))).unwrap();
        assert_eq!(serde_json::to_value(m.audience).unwrap(), value);
    }
    for bad in [
        json!({}),
        json!({"kind":"unknown"}),
        json!({"kind":"agent"}),
        json!({"kind":"workspace"}),
        json!({"kind":"global","id":"SYNAPSE"}),
        json!({"kind":"global","id":null}),
        json!({"kind":"global","extra":true}),
        json!({"kind":"agent","id":"SYNAPSE","extra":true}),
        json!({"kind":"workspace","id":"w","extra":true}),
        json!({"kind":"agent","id":null}),
        json!({"kind":"agent","id":""}),
        json!({"kind":"workspace","id":"  "}),
        json!({"kind":"workspace","id":"w".repeat(513)}),
    ] {
        assert!(
            parse(&manifest(Some(bad.clone()))).is_err(),
            "accepted {bad}"
        );
    }
}

#[test]
fn audience_sink_targets_cannot_mix_with_named_targets() {
    for field in ["sinks", "status"] {
        let mut m = manifest(Some(json!({"kind":"global"})));
        if field == "sinks" {
            m[field][0]["agent"] = json!("SYNAPSE");
        } else {
            m[field] = json!(["$audience", "SYNAPSE"]);
        }
        assert_eq!(parse(&m), Err(ManifestError::AudienceSinkNamed));
    }
    // Authors see this refusal as text: it must say which field to change
    // and to what, not print the error enum.
    let shown =
        basal_core::install::InstallError::Manifest(ManifestError::AudienceSinkNamed).to_string();
    assert!(
        shown.contains("digest sinks")
            && shown.contains("\"agent\": \"$audience\"")
            && shown.contains("status and board_read")
            && shown.contains("self.agent_id"),
        "{shown}"
    );
    assert!(!shown.contains("Manifest("), "{shown}");
}

#[test]
fn audience_placeholder_requires_audience_and_excludes_claims_and_agent_ids() {
    for field in ["sinks", "status", "claims", "facts", "audience"] {
        let mut m = manifest(None);
        match field {
            "sinks" => m[field][0]["agent"] = json!("$audience"),
            "status" => m[field] = json!(["$audience"]),
            "claims" => m[field] = json!([{"agent":"$audience","source_kind":"idle"}]),
            "facts" => m[field] = json!({"targets":["$audience"],"text":false}),
            _ => m[field] = json!({"kind":"agent","id":"$audience"}),
        }
        assert_eq!(
            parse(&m),
            Err(ManifestError::AudiencePlaceholderWithoutAudience),
            "{field}"
        );
    }
}

#[test]
fn agent_audience_resolves_to_same_stable_author() {
    let catalog = MockCatalog::standard();
    catalog.add_named_agent("agent_owner", "SYNAPSE");
    for id in ["SYNAPSE", "agent_owner"] {
        let m = parse(&manifest(Some(json!({"kind":"agent","id":id})))).unwrap();
        for author in ["agent_owner", "operator", "local:unverified"] {
            let result = install::validate(&m, author, &catalog, &ShellDenylist::default(), false);
            if id == "SYNAPSE" {
                assert_eq!(
                    result,
                    Err(InstallError::AudienceIdNotStable {
                        written: "SYNAPSE".into(),
                        stable: "agent_owner".into(),
                    })
                );
            } else {
                result.unwrap();
            }
        }
        assert!(matches!(
            install::validate(&m, "ALF", &catalog, &ShellDenylist::default(), false),
            Err(InstallError::ForeignAgentTarget {
                field: "audience.id",
                ..
            })
        ));
    }
    let m = parse(&manifest(Some(json!({"kind":"agent","id":"missing"})))).unwrap();
    assert!(matches!(
        install::validate(&m, "operator", &catalog, &ShellDenylist::default(), false),
        Err(InstallError::UnknownAgent {
            field: "audience.id",
            ..
        })
    ));
}

#[test]
fn all_authors_may_request_broad_audiences() {
    let catalog = MockCatalog::standard();
    catalog.add_workspace("team");
    for audience in [
        json!({"kind":"workspace","id":"team"}),
        json!({"kind":"global"}),
    ] {
        let m = parse(&manifest(Some(audience))).unwrap();
        for author in ["SYNAPSE", "operator", "local:unverified"] {
            install::validate(&m, author, &catalog, &ShellDenylist::default(), false).unwrap();
        }
    }
}

#[test]
fn workspace_audience_must_exist() {
    let catalog = MockCatalog::standard();
    let m = parse(&manifest(Some(json!({"kind":"workspace","id":"missing"})))).unwrap();
    for author in ["SYNAPSE", "operator", "local:unverified"] {
        assert!(
            matches!(install::validate(&m, author, &catalog, &ShellDenylist::default(), false), Err(InstallError::UnknownWorkspace(id)) if id == "missing")
        );
    }
}

#[test]
fn audience_writes_check_declared_sink_kind_not_recipient() {
    let catalog = MockCatalog::standard();
    let mut m = parse(&manifest(Some(json!({"kind":"global"})))).unwrap();
    for (kind, args) in [
        (
            Primitive::SinkDigest,
            json!({"agent":"unknown","item":{},"action":"wake"}),
        ),
        (
            Primitive::SinkStatus,
            json!({"agent":"unknown","value":"hello"}),
        ),
    ] {
        authorize::check(
            &m,
            &ShellDenylist::default(),
            &catalog,
            &CallKind::Primitive(kind),
            &args,
        )
        .unwrap();
        assert!(
            authorize::check(
                &m,
                &ShellDenylist::default(),
                &catalog,
                &CallKind::Primitive(kind),
                &json!({})
            )
            .is_err()
        );
    }
    assert_eq!(
        m.digest_cap("unknown"),
        Some(basal_core::manifest::DigestAction::Piggyback)
    );
    m.sinks.clear();
    m.status.clear();
    for kind in [Primitive::SinkDigest, Primitive::SinkStatus] {
        assert!(
            authorize::check(
                &m,
                &ShellDenylist::default(),
                &catalog,
                &CallKind::Primitive(kind),
                &json!({"agent":"unknown"})
            )
            .is_err()
        );
    }
}

#[test]
fn placeholder_recipients_are_refused_for_every_targeted_call() {
    let workspace = parse(&manifest(Some(json!({"kind":"workspace","id":"team"})))).unwrap();
    let agent = parse(&manifest(Some(json!({"kind":"agent","id":"agent_cloud"})))).unwrap();
    let plain = parse(&manifest(None)).unwrap();
    for kind in [
        Primitive::SinkDigest,
        Primitive::SinkStatus,
        Primitive::SinkBoard,
        Primitive::SinkWaitResolve,
        Primitive::Facts,
    ] {
        let kind = CallKind::Primitive(kind);
        for name in ["$audience", "$self", "$anything"] {
            let args = json!({"agent":name,"withdraw":true,"options":{"replace_key":"k"}});
            for m in [&workspace, &plain] {
                let refusal = authorize::placeholder_target(m, &kind, &args).unwrap_err();
                assert_eq!(refusal.code, authorize::codes::SINK_TARGET_PLACEHOLDER);
                assert_eq!(
                    refusal.message,
                    format!("\"{name}\" is a manifest placeholder; pass the recipient's agent id")
                );
            }
            assert_eq!(
                authorize::placeholder_target(&agent, &kind, &args)
                    .unwrap_err()
                    .message,
                format!(
                    "\"{name}\" is a manifest placeholder; pass the recipient's agent id (agent_cloud is this flow's approved audience)"
                )
            );
        }
        for args in [
            json!({"agent":"agent_cloud"}),
            json!({"agent":"SYNAPSE"}),
            json!({}),
        ] {
            authorize::placeholder_target(&agent, &kind, &args).unwrap();
        }
    }
    // Only recipient-taking calls are checked; module op arguments are the
    // module's own and may legitimately contain a `$` string.
    authorize::placeholder_target(
        &agent,
        &CallKind::Op {
            module: "mock".into(),
            op: "echo".into(),
        },
        &json!({"agent":"$audience"}),
    )
    .unwrap();
}

#[test]
fn static_writes_still_require_static_targets_and_caps() {
    let catalog = MockCatalog::standard();
    let m = parse(&manifest(None)).unwrap();
    assert_eq!(m.audience, None);
    for kind in [Primitive::SinkDigest, Primitive::SinkStatus] {
        authorize::check(
            &m,
            &ShellDenylist::default(),
            &catalog,
            &CallKind::Primitive(kind),
            &json!({"agent":"SYNAPSE"}),
        )
        .unwrap();
        assert!(
            authorize::check(
                &m,
                &ShellDenylist::default(),
                &catalog,
                &CallKind::Primitive(kind),
                &json!({"agent":"ALF"})
            )
            .is_err()
        );
    }
    assert!(
        authorize::check(
            &m,
            &ShellDenylist::default(),
            &catalog,
            &CallKind::Primitive(Primitive::SinkDigest),
            &json!({"agent":"SYNAPSE","action":"wake"})
        )
        .is_err()
    );
}

#[test]
fn audience_changes_are_covered_by_code_hash() {
    let a = manifest(Some(json!({"kind":"agent","id":"SYNAPSE"}))).to_string();
    let b = manifest(Some(json!({"kind":"global"}))).to_string();
    assert_ne!(
        basal_core::ids::code_hash("return 1;", &a),
        basal_core::ids::code_hash("return 1;", &b)
    );
    assert!(matches!(
        parse(&manifest(Some(json!({"kind":"global"}))))
            .unwrap()
            .audience,
        Some(Audience::Global {})
    ));
}

#[test]
fn delegating_grants_require_audience_and_closed_authority_values() {
    let mut m = manifest(None);
    m["ops"] = json!([{"module":"mock","op":"post","for_target":"delegate"}]);
    assert_eq!(parse(&m), Err(ManifestError::ForTargetRequiresAudience));
    m = manifest(Some(json!({"kind":"global"})));
    m["ops"] = json!([{"module":"mock","op":"post","for_target":"delegate"}]);
    assert_eq!(
        parse(&m).unwrap().ops[0].for_target,
        Some(basal_core::manifest::TargetAuthority::Delegate)
    );
    m["ops"][0]["for_target"] = json!("read");
    assert!(parse(&m).is_err());
    m["ops"] = json!([{"module":"mock","op":"post"},{"module":"mock","op":"post","for_target":"delegate"}]);
    assert!(matches!(parse(&m), Err(ManifestError::Duplicate { .. })));
}

#[test]
fn audience_run_bound_may_not_exceed_twelve_hours() {
    let mut m = manifest(Some(json!({"kind":"global"})));
    m["deadline"] = json!("12h");
    assert!(parse(&m).is_ok());
    m["deadline"] = json!("43201s");
    assert_eq!(parse(&m), Err(ManifestError::RunBoundExceedsAudienceLimit));
    m = manifest(None);
    m["deadline"] = json!("24h");
    assert!(parse(&m).is_ok());
}

#[test]
fn max_targets_defaults_to_sixty_four_and_accepts_only_one_to_1024() {
    let mut m = manifest(Some(json!({"kind":"global"})));
    assert_eq!(parse(&m).unwrap().max_targets, 64);
    for n in [1, 65, 1024] {
        m["max_targets"] = json!(n);
        assert_eq!(parse(&m).unwrap().max_targets, n);
    }
    for n in [0, 1025, -1] {
        m["max_targets"] = json!(n);
        assert!(parse(&m).is_err());
    }
}

#[test]
fn global_audience_public_facts_install_and_authorize_any_agent() {
    let catalog = MockCatalog::standard();
    let mut value = manifest(Some(json!({"kind":"global"})));
    value["facts"] = json!({"targets":["$audience"]});
    let m = parse(&value).unwrap();
    assert!(m.agents().is_empty());
    install::validate(&m, "operator", &catalog, &ShellDenylist::default(), false).unwrap();
    for agent in ["SYNAPSE", "ag_new", "unknown"] {
        authorize::check(
            &m,
            &ShellDenylist::default(),
            &catalog,
            &CallKind::Primitive(Primitive::Facts),
            &json!({"agent":agent,"options":{"include":["activity"]}}),
        )
        .unwrap();
    }
    assert!(
        authorize::check(
            &m,
            &ShellDenylist::default(),
            &catalog,
            &CallKind::Primitive(Primitive::Facts),
            &json!({"agent":"ag_new","options":{"include":["text"]}})
        )
        .is_err()
    );
}

#[test]
fn audience_facts_requires_global() {
    for audience in [
        json!({"kind":"workspace","id":"team"}),
        json!({"kind":"agent","id":"SYNAPSE"}),
    ] {
        let mut value = manifest(Some(audience));
        value["facts"] = json!({"targets":["$audience"]});
        assert_eq!(
            parse(&value),
            Err(ManifestError::AudienceFactsRequiresGlobal)
        );
    }
}

#[test]
fn audience_facts_refuses_private_text() {
    let mut value = manifest(Some(json!({"kind":"global"})));
    value["facts"] = json!({"targets":["$audience"],"text":true});
    assert_eq!(parse(&value), Err(ManifestError::AudienceFactsPrivateText));
}

#[test]
fn audience_facts_refuses_mixed_targets() {
    let mut value = manifest(Some(json!({"kind":"global"})));
    value["facts"] = json!({"targets":["$audience","SYNAPSE"]});
    assert_eq!(parse(&value), Err(ManifestError::AudienceFactsMixedTargets));
}
