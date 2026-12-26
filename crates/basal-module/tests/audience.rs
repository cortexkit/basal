mod common;
mod reader_vectors;
mod wire;

use basal_core::{InstallRequest, Manifest};
use basal_host::subc_catalog::SubcCatalog;
use basal_host::transport::WireError;
use basal_module::caller::{self, Caller};
use basal_module::module::Hosts;
use common::{Fixture, Options, T0, agent, events_manifest, fixture, install, install_approved};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use subc_protocol::Principal;

fn audience_manifest(id: &str, audience: Value) -> Value {
    let mut m = events_manifest(id);
    m["audience"] = audience;
    m["sinks"][0]["agent"] = json!("$audience");
    m["status"] = json!(["$audience"]);
    m
}

fn reserved(module_id: &str) -> Caller {
    caller::from_route(
        Some(&Principal::Reserved {
            module_id: module_id.into(),
        }),
        None,
    )
}

#[test]
fn audience_op_requires_verified_unscoped_plexus_route() {
    let f = fixture("audience-caller", Options::default());
    install_approved(
        &f,
        &Caller::Operator,
        "return 1;",
        &audience_manifest("reach", json!({"kind":"global"})),
    );
    let reply = f
        .module
        .handle(
            &reserved("plexus"),
            "flow.audience",
            json!({"flow_id":"reach"}),
        )
        .unwrap();
    assert_eq!(reply["flow_id"], "reach");
    assert_eq!(reply["audience"], json!({"kind":"global"}));
    for caller in [
        reserved("prefrontal"),
        reserved("callosum"),
        reserved("aft"),
        Caller::Local,
        Caller::OperatorApp,
        agent("SYNAPSE"),
        Caller::Other("reserved:plexus".into()),
        caller::from_route(Some(&Principal::Unverified), None),
        caller::from_route(None, None),
    ] {
        for flow in ["reach", "unknown"] {
            assert_eq!(
                f.module
                    .handle(&caller, "flow.audience", json!({"flow_id":flow}))
                    .unwrap_err()
                    .code,
                "flow_audience_caller_refused"
            );
        }
    }
    let scope = subc_protocol::scope::ScopeStamp::new(
        Principal::Reserved {
            module_id: "prefrontal".into(),
        },
        "s",
        1,
        subc_protocol::scope::ScopeKind::Head,
    )
    .with_attributes(
        subc_protocol::scope::ScopeAttributes::new().with_agent_id(Some("SYNAPSE".into())),
    )
    .with_owner_authorized(true);
    let scoped = caller::from_route(
        Some(&Principal::Reserved {
            module_id: "plexus".into(),
        }),
        Some(&scope),
    );
    assert_eq!(
        f.module
            .handle(&scoped, "flow.audience", json!({"flow_id":"reach"}))
            .unwrap_err()
            .code,
        "flow_audience_caller_refused"
    );
}

#[test]
fn audience_op_distinguishes_unknown_and_unapproved() {
    let f = fixture("audience-hidden", Options::default());
    install(
        &f,
        &Caller::Operator,
        "return 1;",
        &audience_manifest("pending", json!({"kind":"global"})),
    );
    let unknown = f
        .module
        .handle(
            &reserved("plexus"),
            "flow.audience",
            json!({"flow_id":"unknown"}),
        )
        .unwrap_err();
    let pending = f
        .module
        .handle(
            &reserved("plexus"),
            "flow.audience",
            json!({"flow_id":"pending"}),
        )
        .unwrap_err();
    assert_eq!(unknown.code, "flow_unknown");
    assert_eq!(pending.code, "flow_not_approved");
}

#[test]
fn audience_op_revision_tracks_the_approved_audience_not_the_version() {
    let f = fixture("audience-version", Options::default());
    let m = audience_manifest("versions", json!({"kind":"agent","id":"SYNAPSE"}));
    install_approved(&f, &Caller::Operator, "return 1;", &m);
    let read = || {
        f.module
            .handle(
                &reserved("plexus"),
                "flow.audience",
                json!({"flow_id":"versions"}),
            )
            .unwrap()
    };
    let initial = read();
    assert_eq!(
        initial["audience"],
        json!({"kind":"agent","agent_id":"SYNAPSE"})
    );
    let mut v2 = m.clone();
    v2["version"] = json!(2);
    v2["changes"] =
        json!("Changes the test behavior to exercise an upgrade while retaining its state.");
    install_approved(&f, &Caller::Operator, "return 2;", &v2);
    assert_eq!(read(), initial);
    let mut v3 = v2;
    v3["version"] = json!(3);
    v3["audience"] = json!({"kind":"global"});
    let pending = install(&f, &Caller::Operator, "return 3;", &v3);
    assert_eq!(read(), initial);
    assert!(f.consent.decide(
        pending["card_id"].as_str().unwrap(),
        basal_host::CardDecision::Approve,
        "operator"
    ));
    let changed = read();
    assert_eq!(changed["audience"], json!({"kind":"global"}));
    assert_ne!(changed["revision"], initial["revision"]);
}

#[test]
fn audience_reply_matches_documented_shape() {
    let docs = include_str!("../../../docs/ops.md");
    let section = docs
        .split("## flow.audience\n")
        .nth(1)
        .unwrap()
        .split("## flow.disable")
        .next()
        .unwrap();
    let shapes: Vec<Value> = section
        .split("```json\n")
        .skip(1)
        .map(|part| serde_json::from_str(part.split("```").next().unwrap()).unwrap())
        .collect();
    assert_eq!(
        shapes,
        [
            json!({"flow_id":"string"}),
            json!({"flow_id":"string","audience":"audience shape below","revision":"sha256:<hex>"}),
            json!({"kind":"global"}),
            json!({"kind":"workspace","workspace_id":"string","project_ids":["string"]}),
            json!({"kind":"agent","agent_id":"string"})
        ]
    );
    let f = fixture("audience-shape", Options::default());
    for params in [
        json!({}),
        json!({"flow_id":""}),
        json!({"flow_id":42}),
        json!({"flow_id":"shape-0","extra":true}),
    ] {
        assert_eq!(
            f.module
                .handle(&reserved("plexus"), "flow.audience", params)
                .unwrap_err()
                .code,
            "flow_audience_invalid_request"
        );
    }
    let decl = basal_module::manifest::OPERATIONS
        .iter()
        .find(|op| op.0 == "flow.audience")
        .unwrap();
    assert_eq!(
        decl.1,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
}

fn seed_approved(f: &Fixture, id: &str, audience: Option<Value>) {
    let m = audience.map_or_else(|| events_manifest(id), |a| audience_manifest(id, a));
    f.module.rt.store().write(|tx| {
        tx.execute("INSERT INTO flows(flow_id,owner,state,approved_version,created_at)
            VALUES (?1,'operator','enabled',1,?2)", rusqlite::params![id, T0])?;
        tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approved_at,approval_ref,approval_kind)
            VALUES (?1,1,zeroblob(32),?2,'return 1;','operator','approved',?3,?3,'synthetic-card','card')",
            rusqlite::params![id, m.to_string(), T0])?;
        Ok(())
    }).unwrap();
}

fn workspace_fixture(name: &str) -> (Fixture, Arc<wire::Fake>) {
    let fake = wire::Fake::new();
    fake.catalog.lock().unwrap()["modules"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "module_id":"entorhinal","roles":[{"role":"management_surface",
            "operations":[{"name":"enumerate","kind":"query"}],"config_schema":{},
            "observability":[],"identity_scope":[],"concurrency":"serial"}]
        }));
    let f = fixture(
        name,
        Options {
            hosts: Some(Hosts {
                transport: fake.clone(),
                catalog: Arc::new(SubcCatalog::new(fake.clone())),
                host: Arc::new(basal_host::mock::MockHost::new()),
                consent: Arc::new(basal_host::MockConsent::new()),
                hooks: Arc::new(basal_core::NoHooks),
            }),
            ..Options::default()
        },
    );
    seed_approved(&f, "flow-x", Some(json!({"kind":"workspace","id":"ws-a"})));
    (f, fake)
}

fn project_listing(ids: &[&str]) -> Value {
    let mut projects = vec![
        json!({"projectId":"outside","workspaceId":"ws-b"}),
        json!({"projectId":"unassigned"}),
    ];
    projects.extend(
        ids.iter()
            .map(|id| json!({"projectId":id,"workspaceId":"ws-a"})),
    );
    json!({"workspaces":[{"workspaceId":"ws-a"},{"workspaceId":"ws-b"}],"projects":projects})
}

#[test]
fn audience_op_workspace_revision_tracks_the_sorted_membership_set() {
    let (f, fake) = workspace_fixture("audience-workspace-revision");
    fake.enqueue(
        "enumerate",
        vec![
            Ok(project_listing(&["project-b", "project-a", "project-b"])),
            Ok(project_listing(&["project-a", "project-b"])),
            Ok(project_listing(&["project-a"])),
            Ok(json!({"workspaces":[{"workspaceId":"ws-a"}]})),
        ],
    );
    let read = || {
        f.module.handle(
            &reserved("plexus"),
            "flow.audience",
            json!({"flow_id":"flow-x"}),
        )
    };
    let first = read().unwrap();
    assert_eq!(
        first["audience"]["project_ids"],
        json!(["project-a", "project-b"])
    );
    assert_eq!(read().unwrap(), first);
    let changed = read().unwrap();
    assert_eq!(changed["audience"]["project_ids"], json!(["project-a"]));
    assert_ne!(changed["revision"], first["revision"]);
    assert_eq!(read().unwrap_err().code, "flow_audience_unavailable");
    for call in fake.calls("enumerate") {
        assert_eq!(call["params"], json!({"workspaceId":"ws-a"}));
    }
}

#[test]
fn audience_op_vectors_match_plexus_records() {
    const REFERENCE: &[u8] = include_bytes!("fixtures/plexus-flow-audience-v1.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(REFERENCE)),
        "f9460cd1f47b5d94cb55d6a20ae68208e144e46e978186d6ae453068be9dc080"
    );
    let reference: Value = serde_json::from_slice(REFERENCE).unwrap();
    assert_eq!(reference["version"], 1);
    let cases = reference["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 9);
    let mut vectors = Vec::new();
    let mut waived = Vec::new();
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let f = match name {
            "workspace" | "membership-unavailable" => {
                let (f, fake) = workspace_fixture(name);
                fake.enqueue(
                    "enumerate",
                    vec![if name == "workspace" {
                        Ok(project_listing(&["project-b", "project-a", "project-b"]))
                    } else {
                        Err(WireError::NeverSent("registry offline".into()))
                    }],
                );
                f
            }
            "flow-audience-conflict" => {
                // Waived: Basal enforces one approved head per flow.
                waived.push(name);
                continue;
            }
            _ => {
                let f = fixture(name, Options::default());
                match name {
                    "global" | "caller-refused" | "unknown-field" => {
                        seed_approved(&f, "flow-x", Some(json!({"kind":"global"})));
                    }
                    "agent" => {
                        seed_approved(&f, "flow-x", Some(json!({"kind":"agent","id":"ag_b"})))
                    }
                    "flow-not-approved" => {
                        let declined = install(
                            &f,
                            &Caller::Operator,
                            "return 1;",
                            &audience_manifest("pending-flow", json!({"kind":"global"})),
                        );
                        assert!(f.consent.decide(
                            declined["card_id"].as_str().unwrap(),
                            basal_host::CardDecision::Reject,
                            "operator"
                        ));
                    }
                    "flow-unknown" => {}
                    _ => panic!("unrecognized reference case {name}"),
                }
                f
            }
        };
        let mut actual = case.clone();
        actual["reply"] = reader_vectors::replay(&f.module, case);
        assert_eq!(&actual["reply"], &case["reply"], "{name}");
        vectors.push(actual);
    }
    assert_eq!(waived, ["flow-audience-conflict"]);
    assert_eq!(vectors.len(), 8);
    let f = fixture("audience-absent", Options::default());
    seed_approved(&f, "no-audience", None);
    let mut absent = json!({"name":"no-audience","caller":"reserved:plexus",
        "request":{"method":"flow.audience","params":{"flow_id":"no-audience"}}});
    absent["reply"] = reader_vectors::replay(&f.module, &absent);
    assert_eq!(absent["reply"]["error"]["code"], "flow_not_approved");
    vectors.push(absent);
    reader_vectors::check_vectors("flow-audience-v1", vectors);
}

#[test]
fn install_and_dry_run_apply_audience_authorship_and_resolution() {
    let f = fixture("audience-validation", Options::default());
    f.catalog.add_named_agent("agent_owner", "SYNAPSE");
    f.catalog.add_workspace("team");
    for (n, audience, author, expected) in [
        (
            2,
            json!({"kind":"agent","id":"ALF"}),
            "agent_owner",
            "foreign_agent_target",
        ),
        (
            3,
            json!({"kind":"agent","id":"missing"}),
            "operator",
            "install_refused",
        ),
        (
            4,
            json!({"kind":"workspace","id":"missing"}),
            "operator",
            "unknown_workspace",
        ),
    ] {
        let id = format!("invalid-{n}");
        let m = audience_manifest(&id, audience);
        let err = f
            .module
            .handle(
                &Caller::Operator,
                "flow.install",
                json!({"script":"return 1;","manifest":m.to_string(),"author":author}),
            )
            .unwrap_err();
        assert_eq!(err.code, expected);
        assert!(f.module.rt.flow(&id).unwrap().is_none());
        assert!(f.consent.cards().is_empty());
        let request = InstallRequest {
            script: "return 1;".into(),
            manifest: m.to_string(),
            author: author.into(),
            loop_override: false,
        };
        f.module
            .rt
            .store()
            .write(|tx| {
                basal_core::install::record(
                    tx,
                    &Manifest::parse(&request.manifest).unwrap(),
                    &request,
                    basal_core::install::Validation {
                        warnings: Vec::new(),
                        tool_policies: Default::default(),
                        changes_elsewhere: false,
                    },
                    T0,
                )
                .unwrap();
                Ok(())
            })
            .unwrap();
        let err = f
            .module
            .handle(
                &Caller::Operator,
                "flow.dry_run",
                json!({"flow_id":id,"trigger":{}}),
            )
            .unwrap_err();
        assert_eq!(err.code, expected);
    }
    for (n, caller, audience) in [
        (
            1,
            agent("agent_owner"),
            json!({"kind":"agent","id":"agent_owner"}),
        ),
        (2, Caller::Operator, json!({"kind":"global"})),
        (3, Caller::Operator, json!({"kind":"workspace","id":"team"})),
        (4, Caller::Local, json!({"kind":"global"})),
        (5, Caller::Local, json!({"kind":"workspace","id":"team"})),
        (6, Caller::Local, json!({"kind":"agent","id":"ALF"})),
        (7, agent("agent_owner"), json!({"kind":"global"})),
        (
            8,
            agent("agent_owner"),
            json!({"kind":"workspace","id":"team"}),
        ),
    ] {
        let id = format!("allowed-{n}");
        let reply = install(&f, &caller, "return 1;", &audience_manifest(&id, audience));
        assert_eq!(reply["state"], "pending");
        assert!(reply["dry_run"].get("error").is_none(), "{reply}");
        f.module
            .handle(
                &Caller::Operator,
                "flow.dry_run",
                json!({"flow_id":id,"trigger":{}}),
            )
            .unwrap();
    }
}

#[test]
fn agent_audience_names_are_refused_at_install() {
    let f = fixture("audience-stable-install", Options::default());
    let stable = "agent_0123456789abcdef";
    f.catalog.add_named_agent(stable, "CLOUD");
    for (n, caller) in [Caller::Operator, agent(stable), Caller::Local]
        .into_iter()
        .enumerate()
    {
        let id = format!("named-{n}");
        let m = audience_manifest(&id, json!({"kind":"agent","id":"CLOUD"}));
        let err = f
            .module
            .handle(
                &caller,
                "flow.install",
                json!({"script":"return 1;","manifest":m.to_string()}),
            )
            .unwrap_err();
        assert_eq!(err.code, "audience_id_not_stable");
        assert_eq!(
            err.message,
            "audience.id \"CLOUD\" is a name; use the agent's stable id \"agent_0123456789abcdef\""
        );
        assert_eq!(err.detail, Some(json!({"written":"CLOUD","stable":stable})));
        assert!(f.module.rt.flow(&id).unwrap().is_none());
    }
    assert!(f.consent.cards().is_empty());
    let m = audience_manifest("stable", json!({"kind":"agent","id":stable}));
    let text = m.to_string();
    let reply = install(&f, &agent(stable), "return 1;", &m);
    assert_eq!(reply["state"], "pending");
    assert!(reply["dry_run"].get("error").is_none(), "{reply}");
    let stored: String = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT manifest FROM installs WHERE flow_id='stable'",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(stored, text);
}

#[test]
fn agent_audience_packages_still_require_self() {
    let f = fixture("audience-package-self", Options::default());
    f.catalog.add_named_agent("agent_0123456789abcdef", "CLOUD");
    for id in ["CLOUD", "agent_0123456789abcdef"] {
        let m = audience_manifest("package-reach", json!({"kind":"agent","id":id}));
        let err = f
            .module
            .handle(
                &Caller::Core,
                "package.register",
                json!({"script":"return 1;","manifest":m.to_string()}),
            )
            .unwrap_err();
        assert_eq!(err.code, "package_names_agent");
    }
    let m = audience_manifest("package-reach", json!({"kind":"agent","id":"$self"}));
    f.module
        .handle(
            &Caller::Core,
            "package.register",
            json!({"script":"return 1;","manifest":m.to_string()}),
        )
        .unwrap();
}

#[test]
fn stored_agent_audience_name_lists_but_dry_run_refuses() {
    let f = fixture("audience-stored-name", Options::default());
    let stable = "agent_0123456789abcdef";
    f.catalog.add_named_agent(stable, "CLOUD");
    let text = audience_manifest("legacy", json!({"kind":"agent","id":"CLOUD"})).to_string();
    let m = Manifest::parse_stored(&text).unwrap();
    assert_eq!(
        m.audience,
        Some(basal_core::manifest::Audience::Agent { id: "CLOUD".into() })
    );
    let request = InstallRequest {
        script: "return 1;".into(),
        manifest: text,
        author: stable.into(),
        loop_override: false,
    };
    // Record the old version directly, as if it predates intake's stable-id rule.
    f.module
        .rt
        .store()
        .write(|tx| {
            basal_core::install::record(
                tx,
                &m,
                &request,
                basal_core::install::Validation {
                    warnings: Vec::new(),
                    tool_policies: Default::default(),
                    changes_elsewhere: false,
                },
                T0,
            )
            .unwrap();
            Ok(())
        })
        .unwrap();
    let list = f
        .module
        .handle(&Caller::Operator, "flow.list", json!({}))
        .unwrap();
    assert_eq!(list["flows"][0]["flow_id"], "legacy");
    assert_eq!(list["flows"][0]["pending_version"], 1);
    let err = f
        .module
        .handle(
            &Caller::Operator,
            "flow.dry_run",
            json!({"flow_id":"legacy","trigger":{}}),
        )
        .unwrap_err();
    assert_eq!(err.code, "audience_id_not_stable");
    assert_eq!(err.detail, Some(json!({"written":"CLOUD","stable":stable})));
}

#[test]
fn operator_live_dry_run_of_agent_global_flow_captures_sinks_without_enabling() {
    let f = fixture("audience-live-dry", Options::default());
    let script = "const digest = await sink.digest('ALF', { title: 'test' }, 'piggyback').catch(e => e.data.code); const status = await sink.status('ALF', 'test').catch(e => e.data.code); return { digest, status };";
    let reply = install(
        &f,
        &agent("SYNAPSE"),
        script,
        &audience_manifest("dry-global", json!({"kind":"global"})),
    );
    assert_eq!(reply["state"], "pending");
    assert_eq!(
        f.module
            .handle(
                &agent("SYNAPSE"),
                "flow.dry_run",
                json!({"flow_id":"dry-global","mode":"live","trigger":{}})
            )
            .unwrap_err()
            .code,
        "not_permitted"
    );
    let summary = f
        .module
        .handle(
            &Caller::Operator,
            "flow.dry_run",
            json!({"flow_id":"dry-global","mode":"live","trigger":{}}),
        )
        .unwrap();
    let run = &summary["summary"]["runs"][0];
    assert_eq!(
        run["result"],
        json!({"digest":"captured","status":"captured"}),
        "{summary}"
    );
    let calls = run["calls"].as_array().unwrap();
    assert_eq!(calls.len(), 2, "{summary}");
    assert!(
        calls.iter().all(|call| call["action"] == "captured"),
        "{summary}"
    );
    assert_eq!(
        f.module
            .rt
            .flow("dry-global")
            .unwrap()
            .unwrap()
            .approved_version,
        None
    );
    assert!(f.mock.effects().is_empty());
    assert_eq!(f.mock.total_sends(), 0);
    assert!(f.module.rt.outbox().unwrap().is_empty());
}

#[test]
fn unreadable_registries_refuse_install_and_dry_run() {
    use basal_host::subc_catalog::SubcCatalog;
    use basal_host::transport::WireError;
    use basal_module::module::Hosts;
    use std::sync::Arc;
    for (n, audience, op, expected) in [
        (
            0,
            json!({"kind":"agent","id":"SYNAPSE"}),
            "agent.list",
            "agent_registry_unavailable",
        ),
        (
            1,
            json!({"kind":"workspace","id":"team"}),
            "enumerate",
            "workspace_registry_unavailable",
        ),
    ] {
        for unreadable in [false, true] {
            let fake = wire::Fake::new();
            fake.catalog.lock().unwrap()["modules"].as_array_mut().unwrap().push(json!({"module_id":"entorhinal","roles":[{"role":"management_surface","operations":[{"name":"enumerate","kind":"query"}],"config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}]}));
            let failure = || {
                if unreadable {
                    Ok(json!({}))
                } else {
                    Err(WireError::NeverSent("registry offline".into()))
                }
            };
            fake.enqueue(op, vec![failure(), failure()]);
            let consent = basal_host::MockConsent::new();
            let f = fixture(
                "audience-registry-failure",
                Options {
                    hosts: Some(Hosts {
                        transport: fake.clone(),
                        catalog: Arc::new(SubcCatalog::new(fake.clone())),
                        host: Arc::new(basal_host::mock::MockHost::new()),
                        consent: Arc::new(consent.clone()),
                        hooks: Arc::new(basal_core::NoHooks),
                    }),
                    ..Options::default()
                },
            );
            let id = format!("registry-{n}");
            let mut m = audience_manifest(&id, audience.clone());
            m["trigger"] = json!({"schedule":{"interval":"1h"}});
            m["ops"] = json!([]);
            let err = f
                .module
                .handle(
                    &Caller::Operator,
                    "flow.install",
                    json!({"script":"return 1;","manifest":m.to_string()}),
                )
                .unwrap_err();
            assert_eq!(err.code, expected, "{err}");
            assert!(f.module.rt.flow(&id).unwrap().is_none());
            assert!(consent.cards().is_empty());
            let request = InstallRequest {
                script: "return 1;".into(),
                manifest: m.to_string(),
                author: "operator".into(),
                loop_override: false,
            };
            f.module
                .rt
                .store()
                .write(|tx| {
                    basal_core::install::record(
                        tx,
                        &Manifest::parse(&request.manifest).unwrap(),
                        &request,
                        basal_core::install::Validation {
                            warnings: Vec::new(),
                            tool_policies: Default::default(),
                            changes_elsewhere: false,
                        },
                        T0,
                    )
                    .unwrap();
                    Ok(())
                })
                .unwrap();
            assert_eq!(
                f.module
                    .handle(
                        &Caller::Operator,
                        "flow.dry_run",
                        json!({"flow_id":id,"trigger":{}})
                    )
                    .unwrap_err()
                    .code,
                expected
            );
            assert_eq!(fake.calls(op).len(), 2);
        }
    }
}

#[test]
fn audience_recipient_and_core_refusal_reach_script_unchanged() {
    use basal_host::core_host::CoreHost;
    use basal_host::transport::WireError;
    use basal_module::module::Hosts;
    use std::sync::Arc;
    let fake = wire::Fake::new();
    let catalog = basal_host::MockCatalog::standard();
    let consent = basal_host::MockConsent::new();
    let f = fixture(
        "audience-script",
        Options {
            hosts: Some(Hosts {
                transport: fake.clone(),
                catalog: Arc::new(catalog),
                host: Arc::new(CoreHost::new(fake.clone())),
                consent: Arc::new(consent.clone()),
                hooks: Arc::new(basal_core::NoHooks),
            }),
            ..Options::with_worker()
        },
    );
    for op in ["sink.digest", "sink.status"] {
        fake.enqueue(
            op,
            vec![Err(WireError::Refused {
                code: "sink_target_not_in_audience".into(),
                message: "recipient moved".into(),
            })],
        );
    }
    let script = "const result=[]; for (const write of [()=>sink.digest('outside',{title:'hello',body:'world'}),()=>sink.status('outside','ready')]) { try { await write(); } catch(e) { result.push(e.data); } } return result;";
    let reply = f.module.handle(&Caller::Operator, "flow.install", json!({"script":script,"manifest":audience_manifest("script-reach", json!({"kind":"global"})).to_string()})).unwrap();
    assert!(consent.decide(
        reply["card_id"].as_str().unwrap(),
        basal_host::CardDecision::Approve,
        "operator"
    ));
    let run = common::admit(&f, "script-reach", "one");
    f.module.engine.run_until_idle(50).unwrap();
    let done = f.module.rt.run(&run).unwrap();
    assert_eq!(done.state, basal_core::RunState::Succeeded, "{done:?}");
    let result: Value = serde_json::from_str(done.result.as_ref().unwrap()).unwrap();
    assert_eq!(
        result,
        json!([{"code":"sink_target_not_in_audience","message":"recipient moved"},{"code":"sink_target_not_in_audience","message":"recipient moved"}])
    );
    assert_eq!(fake.calls("sink.digest")[0]["params"]["agent"], "outside");
    assert_eq!(
        fake.calls("sink.digest")[0]["params"]["action"],
        "piggyback"
    );
    assert_eq!(fake.calls("sink.status")[0]["params"]["agent"], "outside");
}

#[test]
fn target_grants_and_audience_run_bounds_are_validated_by_install_and_dry_run() {
    for (id, code) in [
        ("delegate-without-audience", "for_target_requires_audience"),
        ("audience-long-run", "run_bound_exceeds_audience_limit"),
    ] {
        let f = fixture(id, Options::default());
        let mut m = audience_manifest(id, json!({"kind":"global"}));
        m["trigger"] = json!({"schedule":{"interval":"1h"}});
        m["ops"] = json!([]);
        let valid = Manifest::parse(&m.to_string()).unwrap();
        if code == "for_target_requires_audience" {
            m.as_object_mut().unwrap().remove("audience");
            m["sinks"] = json!([]);
            m["status"] = json!([]);
            m["ops"] = json!([{"module":"mock","op":"post","for_target":"delegate"}]);
        } else {
            m["deadline"] = json!("13h");
        }
        let request = InstallRequest {
            script: "return 1;".into(),
            manifest: m.to_string(),
            author: "operator".into(),
            loop_override: false,
        };
        assert_eq!(
            f.module
                .handle(
                    &Caller::Operator,
                    "flow.install",
                    json!({"script":request.script,"manifest":request.manifest})
                )
                .unwrap_err()
                .code,
            code
        );
        assert!(f.module.rt.flow(id).unwrap().is_none());
        // Seed draft bytes directly so dry run must independently validate them.
        f.module
            .rt
            .store()
            .write(|tx| {
                basal_core::install::record(
                    tx,
                    &valid,
                    &request,
                    basal_core::install::Validation {
                        warnings: Vec::new(),
                        tool_policies: Default::default(),
                        changes_elsewhere: false,
                    },
                    T0,
                )
                .unwrap();
                Ok(())
            })
            .unwrap();
        assert_eq!(
            f.module
                .handle(
                    &Caller::Operator,
                    "flow.dry_run",
                    json!({"flow_id":id,"trigger":{}})
                )
                .unwrap_err()
                .code,
            code
        );
    }
}

#[test]
fn audience_facts_install_refusals_are_typed() {
    let f = fixture("audience-facts-refusals", Options::default());
    for (audience, facts, expected) in [
        (
            Some(json!({"kind":"workspace","id":"team"})),
            json!({"targets":["$audience"]}),
            "audience_facts_requires_global",
        ),
        (
            Some(json!({"kind":"agent","id":"SYNAPSE"})),
            json!({"targets":["$audience"]}),
            "audience_facts_requires_global",
        ),
        (
            Some(json!({"kind":"global"})),
            json!({"targets":["$audience"],"text":true}),
            "audience_facts_private_text",
        ),
        (
            Some(json!({"kind":"global"})),
            json!({"targets":["$audience","SYNAPSE"]}),
            "audience_facts_mixed_targets",
        ),
        (
            None,
            json!({"targets":["$audience"]}),
            "audience_placeholder_without_audience",
        ),
    ] {
        let mut m = audience.map_or_else(
            || events_manifest("facts-refused"),
            |a| audience_manifest("facts-refused", a),
        );
        m["facts"] = facts;
        assert_eq!(
            f.module
                .handle(
                    &Caller::Operator,
                    "flow.install",
                    json!({"manifest":m.to_string(),"script":"return 1;"})
                )
                .unwrap_err()
                .code,
            expected
        );
    }
}

#[test]
fn global_audience_facts_core_unknown_agent_refusal_is_unchanged() {
    use basal_host::core_host::CoreHost;
    use basal_host::transport::WireError;
    use basal_module::module::Hosts;
    use std::sync::Arc;
    let fake = wire::Fake::new();
    let consent = basal_host::MockConsent::new();
    let f = fixture(
        "audience-facts-script",
        Options {
            hosts: Some(Hosts {
                transport: fake.clone(),
                catalog: Arc::new(basal_host::MockCatalog::standard()),
                host: Arc::new(CoreHost::new(fake.clone())),
                consent: Arc::new(consent.clone()),
                hooks: Arc::new(basal_core::NoHooks),
            }),
            ..Options::with_worker()
        },
    );
    fake.enqueue(
        "agent.facts",
        vec![Err(WireError::Refused {
            code: "unknown_agent".into(),
            message: "unknown owner".into(),
        })],
    );
    let mut m = audience_manifest("facts-script", json!({"kind":"global"}));
    m["facts"] = json!({"targets":["$audience"]});
    let reply = install(
        &f,
        &Caller::Operator,
        "try { await facts('ag_missing',{include:['activity']}); } catch(e) { return e.data; }",
        &m,
    );
    assert!(consent.decide(
        reply["card_id"].as_str().unwrap(),
        basal_host::CardDecision::Approve,
        "operator"
    ));
    let run = common::admit(&f, "facts-script", "one");
    f.module.engine.run_until_idle(50).unwrap();
    let done = f.module.rt.run(&run).unwrap();
    assert_eq!(done.state, basal_core::RunState::Succeeded);
    let result: Value = serde_json::from_str(done.result.as_ref().unwrap()).unwrap();
    assert_eq!(result["code"], "unknown_agent");
    assert_eq!(fake.calls("agent.facts").len(), 1);
}
