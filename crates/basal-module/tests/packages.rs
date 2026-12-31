#[path = "packages/catalog_card.rs"]
mod catalog_card;
mod common;
#[path = "packages/owner_vectors.rs"]
mod owner_vectors;
#[path = "packages/ownership.rs"]
mod ownership;
#[path = "packages/persona.rs"]
mod persona;

use basal_core::{Actor, packages::instance_id};
use basal_module::caller::Caller;
use common::{Fixture, Options, agent, events_manifest, fixture};
use serde_json::{Value, json};

const OWNER: &str = "agent_47120287c700722b";
fn setup(tag: &str) -> Fixture {
    let f = fixture(
        tag,
        Options {
            warm_spares: 0,
            ..Options::default()
        },
    );
    f.catalog.add_named_agent(OWNER, "Renamable");
    f
}
fn manifest(version: u32) -> Value {
    let mut m = events_manifest("dark-wake");
    m["version"] = json!(version);
    m["sinks"][0]["agent"] = json!("$self");
    m["status"] = json!(["$self"]);
    m["claims"] = json!([{"agent":"$self","source_kind":"idleness"}]);
    m["facts"] = json!({"targets":["$self"]});
    m
}
fn register(f: &Fixture, version: u32) -> Value {
    let mut manifest = manifest(version);
    basal_core::test_support::describe_test_upgrade(&f.module.rt, &mut manifest, true);
    common::register_approved_package(f, "return 1;", &manifest)
}
fn ensure(f: &Fixture, version: u32, generation: i64) -> Value {
    f.module.handle(&Caller::Core, "flow.instance.ensure", json!({"package":"dark-wake","version":version,"agent_id":OWNER,"generation":generation})).unwrap()
}
fn remove(f: &Fixture, generation: i64) -> Value {
    f.module
        .handle(
            &Caller::Core,
            "flow.instance.remove",
            json!({"package":"dark-wake","agent_id":OWNER,"generation":generation}),
        )
        .unwrap()
}

#[test]
fn instance_ids_match_all_shared_vectors() {
    for (p, a, expected) in [
        ("dark-wake", OWNER, "dark-wake_d04794834aa77fe7"),
        (
            "dark-wake",
            "agent_d1e7002e2c9b9f43",
            "dark-wake_4dc17caa47226d32",
        ),
        ("ci-watch", OWNER, "ci-watch_461d8a6c652aa677"),
    ] {
        assert_eq!(instance_id(p, a), expected);
    }
}

#[test]
fn packages_require_self_in_every_agent_field() {
    let f = setup("pkg-self-only");
    for field in ["sinks", "status", "claims", "facts", "board_read", "board"] {
        let mut m = manifest(1);
        match field {
            "sinks" => m["sinks"][0]["agent"] = json!("SYNAPSE"),
            "status" => m["status"] = json!(["SYNAPSE"]),
            "board" => m["board"] = json!([{"agent":"SYNAPSE","title":"Work"}]),
            "claims" => m["claims"][0]["agent"] = json!("SYNAPSE"),
            "board_read" => {
                m["board_read"] = json!(["SYNAPSE"]);
                m["ops"] = json!([{"module":"prefrontal","op":"board.read"}]);
            }
            _ => m["facts"]["targets"] = json!(["SYNAPSE"]),
        }
        let e = f
            .module
            .handle(
                &Caller::Core,
                "package.register",
                json!({"script":"return 1;","manifest":m.to_string()}),
            )
            .unwrap_err();
        assert_eq!(e.code, "package_names_agent", "{field}");
    }
    assert!(f.module.rt.get_package("dark-wake", 1).is_err());
}

#[test]
fn unowned_installs_refuse_self_in_every_agent_field() {
    let f = setup("pkg-install-self");
    for field in ["sinks", "status", "claims", "facts", "board_read", "board"] {
        let mut m = events_manifest("ordinary");
        match field {
            "sinks" => m["sinks"][0]["agent"] = json!("$self"),
            "status" => m["status"] = json!(["$self"]),
            "board" => m["board"] = json!([{"agent":"$self","title":"Work"}]),
            "claims" => m["claims"] = json!([{"agent":"$self","source_kind":"idleness"}]),
            "board_read" => {
                m["board_read"] = json!(["$self"]);
                m["ops"] = json!([{"module":"prefrontal","op":"board.read"}]);
            }
            _ => m["facts"] = json!({"targets":["$self"]}),
        }
        assert_eq!(
            f.module
                .handle(
                    &Caller::Operator,
                    "flow.install",
                    json!({"script":"return 1;","manifest":m.to_string()})
                )
                .unwrap_err()
                .code,
            "self_requires_package"
        );
    }
    assert!(f.module.rt.flow("ordinary").unwrap().is_none());
}

#[test]
fn unowned_installs_refuse_self_in_event_matches() {
    let f = setup("pkg-install-self-match");
    let mut m = events_manifest("ordinary");
    m["trigger"]["events"][0]["match"] = json!({"agent":"$self"});
    assert_eq!(
        f.module
            .handle(
                &Caller::Operator,
                "flow.install",
                json!({"script":"return 1;","manifest":m.to_string()})
            )
            .unwrap_err()
            .code,
        "self_requires_package"
    );
    assert!(f.module.rt.flow("ordinary").unwrap().is_none());
}

#[test]
fn board_read_package_and_template_preserve_self_grants() {
    let f = setup("pkg-board-read");
    f.catalog.set_op(
        "prefrontal",
        "board.read",
        basal_host::OpDecl {
            kind: Some(basal_host::OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    for template in [false, true] {
        let mut m = manifest(1);
        m["id"] = json!(if template {
            "board-template"
        } else {
            "board-package"
        });
        m["board_read"] = json!(["$self"]);
        m["ops"] = json!([{"module":"prefrontal","op":"board.read"}]);
        if template {
            m["params"] = json!({"count":{"type":"integer","min":1,"max":2}});
            m["template"] = json!({"max_per_agent":1,"max_lifetime":"1h"});
        }
        f.module
            .handle(
                &Caller::Core,
                "package.register",
                json!({"script":"return 1;","manifest":m.to_string()}),
            )
            .unwrap();
        let stored = f
            .module
            .handle(
                &Caller::Core,
                "package.get",
                json!({"package":m["id"],"version":1}),
            )
            .unwrap();
        assert_eq!(stored["manifest"], m.to_string());
    }
}

#[test]
fn registered_versions_are_immutable_and_get_returns_exact_bytes() {
    let f = setup("pkg-immutable");
    let first = register(&f, 1);
    assert_eq!(first["new"], true);
    let again = register(&f, 1);
    assert_eq!(again["new"], false);
    assert_eq!(again["code_hash"], first["code_hash"]);
    assert_eq!(
        f.module
            .handle(
                &Caller::Operator,
                "package.register",
                json!({"script":"return 2;","manifest":manifest(1).to_string()})
            )
            .unwrap_err()
            .code,
        "package_version_conflict"
    );
    let got = f
        .module
        .handle(
            &Caller::Core,
            "package.get",
            json!({"package":"dark-wake","version":1}),
        )
        .unwrap();
    assert_eq!(
        got,
        json!({"package":"dark-wake","version":1,"script":"return 1;","manifest":manifest(1).to_string(),"code_hash":first["code_hash"],"state_epoch":1})
    );
    assert!(f.consent.undelivered().is_empty());
    assert!(f.module.rt.cards("dark-wake").unwrap().is_empty());
    f.module
        .rt
        .store()
        .read(|c| {
            assert!(
                c.execute("UPDATE package_versions SET script='changed'", [])
                    .is_err()
            );
        assert!(c.execute("DELETE FROM package_versions", []).is_err());
        assert!(c.execute("INSERT OR REPLACE INTO package_versions SELECT package,version,'changed',manifest,code_hash,registered_at FROM package_versions",[]).is_err());
            Ok(())
        })
        .unwrap();
}

#[test]
fn ownership_admission_excludes_unlisted_modules_and_agents() {
    let f = setup("pkg-callers");
    register(&f, 1);
    for caller in [
        Caller::Operator,
        Caller::Local,
        agent(OWNER),
        agent("other"),
        Caller::Other("aft".into()),
        Caller::Module {
            module_id: "broca".into(),
        },
        Caller::Module {
            module_id: "ck-mc".into(),
        },
        Caller::Core,
    ] {
        for (op, params) in [
            (
                "package.register",
                json!({"script":"return 1;","manifest":manifest(1).to_string()}),
            ),
            ("package.get", json!({"package":"dark-wake","version":1})),
            (
                "flow.instance.ensure",
                json!({"package":"dark-wake","version":1,"agent_id":OWNER,"generation":1}),
            ),
            (
                "flow.instance.remove",
                json!({"package":"absent","agent_id":OWNER,"generation":1}),
            ),
        ] {
            let result = f.module.handle(&caller, op, params);
            if caller == Caller::Core || (caller == Caller::Operator && op == "package.register") {
                assert!(result.is_ok(), "{caller:?} {op}: {result:?}");
            } else {
                let code = if caller == Caller::Local {
                    "operator_attestation_required"
                } else {
                    "not_permitted"
                };
                assert_eq!(result.unwrap_err().code, code, "{caller:?} {op}");
            }
        }
    }
}

#[test]
fn generations_fence_stale_calls_and_record_absent_removals() {
    removing_an_absent_instance_records_generation();
    remove_before_ensure_fences_delayed_routes_and_preserves_first_reply();
    let f = setup("pkg-stale");
    register(&f, 1);
    register(&f, 2);
    ensure(&f, 2, 9);
    for (op, p) in [
        (
            "flow.instance.ensure",
            json!({"package":"dark-wake","version":1,"agent_id":OWNER,"generation":8}),
        ),
        (
            "flow.instance.remove",
            json!({"package":"dark-wake","agent_id":OWNER,"generation":7}),
        ),
    ] {
        let e = f.module.handle(&Caller::Core, op, p).unwrap_err();
        assert_eq!(e.code, "generation_stale");
        assert_eq!(e.detail.unwrap()["current"], 9);
    }
    assert_eq!(
        f.module
            .rt
            .flow(&instance_id("dark-wake", OWNER))
            .unwrap()
            .unwrap()
            .approved_version,
        Some(2)
    );
}

fn removing_an_absent_instance_records_generation() {
    let f = setup("pkg-absent");
    assert_eq!(remove(&f, 10)["removed"], false);
    let stored = f.module.rt.store().read(|c| Ok(c.query_row("SELECT generation FROM instance_generations WHERE package='dark-wake' AND agent_id=?1",[OWNER],|r|r.get::<_,i64>(0))?)).unwrap();
    assert_eq!(stored, 10);
    assert!(
        f.module
            .rt
            .flow(&instance_id("dark-wake", OWNER))
            .unwrap()
            .is_none()
    );
    assert_eq!(remove(&f, 10)["removed"], false);
    register(&f, 1);
    assert_eq!(ensure(&f, 1, 11)["new"], true);
}

fn remove_before_ensure_fences_delayed_routes_and_preserves_first_reply() {
    let f = setup("pkg-delayed-route");
    register(&f, 1);
    let removed = remove(&f, 10);
    assert_eq!(
        f.module
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({"package":"dark-wake","version":1,"agent_id":OWNER,"generation":9})
            )
            .unwrap_err()
            .code,
        "generation_stale"
    );
    assert!(
        f.module
            .rt
            .flow(&instance_id("dark-wake", OWNER))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        f.module
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({"package":"dark-wake","version":1,"agent_id":OWNER,"generation":10})
            )
            .unwrap_err()
            .code,
        "generation_conflict"
    );
    assert_eq!(remove(&f, 10), removed);
    ensure(&f, 1, 11);
    assert_eq!(remove(&f, 12)["removed"], true);
}

#[test]
fn removal_and_reensure_never_change_enable_state_or_actor() {
    let f = setup("pkg-enable");
    register(&f, 1);
    register(&f, 2);
    let id = instance_id("dark-wake", OWNER);
    ensure(&f, 1, 1);
    for (index, actor) in [
        None,
        Some(Actor::Operator("operator".into())),
        Some(Actor::Agent(OWNER.into())),
        Some(Actor::Runtime),
    ]
    .into_iter()
    .enumerate()
    {
        f.module.rt.enable_flow(&id).unwrap();
        if let Some(actor) = actor {
            f.module.rt.disable_flow(&id, &actor, "stop").unwrap();
        }
        let before = f.module.rt.flow(&id).unwrap().unwrap();
        remove(&f, 2 + index as i64 * 2);
        assert_eq!(f.module.rt.flow(&id).unwrap().unwrap(), before);
        ensure(&f, 1, 3 + index as i64 * 2);
        assert_eq!(f.module.rt.flow(&id).unwrap().unwrap(), before);
    }
}

#[test]
fn generations_resend_identical_replies_and_conflicts_record_nothing() {
    let f = setup("pkg-order");
    register(&f, 1);
    register(&f, 2);
    let created = ensure(&f, 1, 1);
    assert_eq!(created["previous_version"], Value::Null);
    assert_eq!(ensure(&f, 1, 1), created);
    for params in [
        json!({"package":"dark-wake","version":2,"agent_id":OWNER,"generation":1}),
        json!({"package":"dark-wake","agent_id":OWNER,"generation":1}),
    ] {
        let op = if params.get("version").is_some() {
            "flow.instance.ensure"
        } else {
            "flow.instance.remove"
        };
        assert_eq!(
            f.module.handle(&Caller::Core, op, params).unwrap_err().code,
            "generation_conflict"
        );
    }
    assert_eq!(
        ensure(&f, 1, 2),
        json!({"flow_id":instance_id("dark-wake",OWNER),"generation":2,"new":false,"previous_version":1})
    );
    assert_eq!(ensure(&f, 2, 3)["previous_version"], 1);
    assert_eq!(ensure(&f, 1, 4)["previous_version"], 2);
    let removed = remove(&f, 5);
    assert_eq!(removed["removed"], true);
    assert_eq!(remove(&f, 5), removed);
    assert_eq!(remove(&f, 6)["removed"], false);
    assert_eq!(ensure(&f, 1, 7)["new"], false);
    assert_eq!(
        f.module
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({"package":"dark-wake","version":99,"agent_id":OWNER,"generation":8})
            )
            .unwrap_err()
            .code,
        "not_found"
    );
    assert_eq!(remove(&f, 8)["removed"], true);
}

#[test]
fn package_length_and_unknown_agent_refusals_do_not_write() {
    let f = setup("pkg-refusals");
    let mut m = manifest(1);
    for length in [47, 63, 64, 128] {
        m["id"] = json!("p".repeat(length));
        assert_eq!(
            f.module
                .handle(
                    &Caller::Core,
                    "package.register",
                    json!({"script":"return 1;","manifest":m.to_string()})
                )
                .unwrap_err()
                .code,
            "package_id_too_long"
        );
    }
    m["id"] = json!("p".repeat(46));
    assert!(
        f.module
            .handle(
                &Caller::Operator,
                "package.register",
                json!({"script":"return 1;","manifest":m.to_string()})
            )
            .is_ok()
    );
    register(&f, 1);
    for agent in ["unknown", "Renamable"] {
        assert_eq!(
            f.module
                .handle(
                    &Caller::Core,
                    "flow.instance.ensure",
                    json!({"package":"dark-wake","version":1,"agent_id":agent,"generation":1})
                )
                .unwrap_err()
                .code,
            "agent_unknown"
        );
        assert_eq!(
            f.module
                .handle(
                    &Caller::Core,
                    "flow.instance.remove",
                    json!({"package":"dark-wake","agent_id":agent,"generation":1})
                )
                .unwrap()["removed"],
            false
        );
    }
    assert_eq!(
        f.module
            .handle(
                &Caller::Core,
                "package.get",
                json!({"package":"nope","version":1})
            )
            .unwrap_err()
            .code,
        "package_unknown"
    );
}

fn count(f: &Fixture, table: &str) -> i64 {
    f.module
        .rt
        .store()
        .read(|c| Ok(c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))?))
        .unwrap()
}

#[test]
fn ensure_refuses_a_failed_agent_registry_read_as_retryable_and_records_nothing() {
    use basal_host::transport::WireError;
    for failure in [
        WireError::NeverSent("core restarting".into()),
        WireError::TimedOut("agent.list timed out".into()),
        WireError::Unreadable("agent.list reply undecodable".into()),
    ] {
        let f = setup("pkg-registry-down");
        register(&f, 1);
        f.catalog.fail_agent_registry(Some(failure.clone()));
        let error = f
            .module
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({"package":"dark-wake","version":1,"agent_id":OWNER,"generation":1}),
            )
            .unwrap_err();
        assert_eq!(error.code, "agent_registry_unavailable", "{failure:?}");
        assert_eq!(error.detail, Some(json!({"retryable": true})));
        assert_eq!(count(&f, "flows"), 0);
        assert_eq!(count(&f, "instance_generations"), 0);
        // No generation was recorded, so core's resend of the same
        // generation succeeds once the registry answers again.
        f.catalog.fail_agent_registry(None);
        assert_eq!(ensure(&f, 1, 1)["new"], true);
    }
}

#[test]
fn ensure_refuses_an_agent_absent_from_an_answered_registry_as_unknown() {
    let f = setup("pkg-registry-absent");
    register(&f, 1);
    for agent in ["agent_0000000000000000", "Renamable"] {
        let error = f
            .module
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({"package":"dark-wake","version":1,"agent_id":agent,"generation":1}),
            )
            .unwrap_err();
        assert_eq!(error.code, "agent_unknown", "{agent}");
        assert_eq!(error.detail, None);
    }
    assert_eq!(count(&f, "flows"), 0);
    assert_eq!(count(&f, "instance_generations"), 0);
}

fn register_params(manifest: &Value) -> Value {
    json!({"script": "return 1;", "manifest": manifest.to_string()})
}

#[test]
fn package_gate_approves_package_versions_independently() {
    let f = setup("package-gate-registration");
    let v2 = manifest(2);
    let params = register_params(&v2);
    let legacy = |p: &Value| {
        let mut p = p.clone();
        p["catalog"] =
            json!({"install_id":"pin-one","name":"demo","version":"2.0.0","abilities":[]});
        p
    };
    let call = |caller, params| f.module.handle(caller, "package.register", params);
    assert_eq!(
        call(&Caller::Operator, legacy(&params)).unwrap_err().code,
        "catalog_registration_moved"
    );
    assert_eq!(count(&f, "package_versions"), 0);
    let first = call(&Caller::Core, params.clone()).unwrap();
    assert_eq!(first["outcome"], "card_raised");
    assert_eq!(first["new"], true);
    let card = first["card_id"].as_str().unwrap();
    let repeat = call(&Caller::Core, params.clone()).unwrap();
    assert_eq!(repeat["card_id"], card);
    assert_eq!(repeat["install_id"], first["install_id"]);
    assert_eq!(repeat["new"], false);
    assert_eq!(f.consent.raise_count(card), 1);
    assert!(
        f.consent
            .decide(card, basal_host::CardDecision::Approve, "operator")
    );
    assert_eq!(
        call(&Caller::Core, params.clone()).unwrap()["outcome"],
        "approved"
    );
    assert_eq!(
        call(&Caller::Core, legacy(&params)).unwrap_err().code,
        "catalog_registration_moved"
    );

    let mut v1 = v2;
    v1["version"] = json!(1);
    // An older version still gets its own decision after the newer version is approved.
    let older = call(&Caller::Operator, register_params(&v1)).unwrap();
    assert_eq!(older["outcome"], "card_raised");
    assert_ne!(older["install_id"], first["install_id"]);
    assert!(f.consent.decide(
        older["card_id"].as_str().unwrap(),
        basal_host::CardDecision::Approve,
        "operator"
    ));
    assert_eq!(
        call(&Caller::Operator, register_params(&v1)).unwrap()["outcome"],
        "approved"
    );
    assert_eq!(f.consent.raise_count(card), 1);
    for table in ["flows", "installs", "schedules"] {
        assert_eq!(count(&f, table), 0, "{table}");
    }
}

#[test]
fn restored_package_ensure_files_one_local_card_for_an_existing_version() {
    let f = setup("restored-package-card");
    let params = register_params(&manifest(1));
    let register = || {
        f.module
            .handle(&Caller::Core, "package.register", params.clone())
            .unwrap()
    };
    let original = register();
    let card = original["card_id"].as_str().unwrap();
    assert!(
        f.consent
            .decide(card, basal_host::CardDecision::Approve, "operator")
    );
    assert_eq!(register()["outcome"], "approved");
    let copy = ensure(&f, 1, 1);
    let flow = copy["flow_id"].as_str().unwrap();
    f.module
        .rt
        .disable_flow(flow, &Actor::Agent(OWNER.into()), "paused")
        .unwrap();
    f.module
        .rt
        .store()
        .write(|tx| {
            // Model the rows the restore release leaves behind; release itself is
            // covered by the core replacement fixture.
            tx.execute_batch(
                "UPDATE package_approvals SET state='pending',install_id='replacement-install',
             approval_ref=NULL,approval_kind=NULL,approval_rule='restore_pending';
             UPDATE package_cards SET provider=NULL;",
            )?;
            Ok(())
        })
        .unwrap();

    for _ in 0..2 {
        let err = f
            .module
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({
                    "package":"dark-wake", "version":1, "agent_id":OWNER, "generation":1,
                }),
            )
            .unwrap_err();
        assert_eq!(err.code, "version_pending");
        assert_eq!(f.consent.raise_count(card), 2);
    }
    let local = register();
    assert_eq!(local["outcome"], "card_raised");
    assert_eq!(local["new"], false);
    assert_eq!(local["install_id"], "replacement-install");
    assert_eq!(f.consent.raise_count(card), 2);
    assert!(!f.module.rt.flow(flow).unwrap().unwrap().enabled);
    assert!(
        f.consent
            .decide(card, basal_host::CardDecision::Approve, "operator")
    );
    assert_eq!(register()["outcome"], "approved");
    assert!(
        f.module
            .rt
            .enable_flow_as(flow, &Actor::Agent(OWNER.into()))
            .unwrap()
    );
}

#[test]
fn restored_package_ensure_refiles_expired_card_only_after_a_day() {
    use basal_core::cards::{Filing, FilingOrigin};
    use basal_host::MockConsent;
    use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind};

    const DAY_MS: i64 = 24 * 60 * 60 * 1_000;
    let f = setup("restored-package-card-expiry");
    let original = register(&f, 1);
    let card = original["card_id"].as_str().unwrap();
    assert_eq!(f.consent.raise_count(card), 1);
    let copy = ensure(&f, 1, 1);
    let flow = copy["flow_id"].as_str().unwrap();
    f.module
        .rt
        .disable_flow(flow, &Actor::Agent(OWNER.into()), "paused")
        .unwrap();
    f.module
        .rt
        .store()
        .write(|tx| {
            // A restored version gets a fresh install ID for its local approval.
            tx.execute_batch(
                "UPDATE package_approvals SET state='pending',install_id='replacement-install',
                 approval_ref=NULL,approval_kind=NULL,approval_rule='restore_pending';
                 UPDATE package_cards SET provider=NULL;",
            )?;
            Ok(())
        })
        .unwrap();

    let ensure = || {
        f.module
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({"package":"dark-wake", "version":1, "agent_id":OWNER, "generation":1}),
            )
            .unwrap_err()
            .code
    };
    let settle = |choice| {
        let (id, dedup, binding, attempt, hash): (String, Option<String>, String, u32, String) = f
            .module
            .rt
            .store()
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT request_id,dedup_key,binding,attempt,lower(hex(code_hash))
                     FROM package_cards WHERE package='dark-wake' AND version=1",
                    [],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                        ))
                    },
                )?)
            })
            .unwrap();
        let answer = InstallAnswer {
            kind: InstallKind::Package,
            elicitation_id: id,
            dedup_key: dedup,
            subject: "dark-wake".into(),
            version: 1,
            code_hash: hash,
            binding: serde_json::from_str(&binding).unwrap(),
            attempt,
            choice,
            presence_verified: false,
        };
        assert!(
            f.module
                .rt
                .answer_install_on(&MockConsent::path(), &answer)
                .unwrap()
        );
    };

    assert_eq!(ensure(), "version_pending");
    assert_eq!(f.consent.raise_count(card), 2);
    settle(InstallChoice::Expired);
    let clock = &f.module.rt.config().clock;
    let expired = clock.now_ms();
    clock.set(expired + DAY_MS - 1);
    assert_eq!(ensure(), "version_not_approved");
    // An ensure that already saw a pending card before expiry cannot skip
    // the wait by getting to reservation after the card settled.
    assert!(matches!(
        f.module.rt.begin_install_filing(
            InstallKind::Package,
            "dark-wake",
            1,
            MockConsent::PROVIDER,
            &Value::Null,
            FilingOrigin::RestoredPackageEnsure,
        ),
        Ok(Filing::Idle)
    ));
    assert_eq!(f.consent.raise_count(card), 2);

    clock.set(expired + DAY_MS);
    assert_eq!(ensure(), "version_pending");
    assert_eq!(ensure(), "version_pending");
    assert_eq!(f.consent.raise_count(card), 3);
    settle(InstallChoice::Declined);
    clock.set(expired + 2 * DAY_MS);
    assert_eq!(ensure(), "version_not_approved");
    assert_eq!(f.consent.raise_count(card), 3);
    assert!(!f.module.rt.flow(flow).unwrap().unwrap().enabled);
}

#[test]
fn package_gate_refiles_with_stable_identity_but_only_after_live_validation() {
    let f = setup("package-gate-refile");
    let mut m = manifest(1);
    m["ops"] = json!([{"module":"prefrontal","op":"board.read"}]);
    m["board_read"] = json!(["$self"]);
    let declare = || {
        f.catalog.set_op(
            "prefrontal",
            "board.read",
            basal_host::OpDecl {
                kind: Some(basal_host::OpKind::Query),
                cause_echo: false,
                shell_capable: false,
            },
        )
    };
    declare();
    let register = || {
        f.module
            .handle(&Caller::Core, "package.register", register_params(&m))
    };
    f.consent.set_unavailable(true);
    let error = register().unwrap_err();
    assert_eq!(error.code, "consent_unavailable");
    assert_eq!(error.detail, Some(json!({"retryable":true})));
    let installation: String = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT install_id FROM package_approvals WHERE state='pending'",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    f.consent.set_unavailable(false);
    f.catalog.remove_op("prefrontal", "board.read");
    assert!(register().unwrap_err().message.contains("UnknownOp"));
    assert!(f.consent.cards().is_empty());
    declare();
    let retry = register().unwrap();
    assert_eq!(retry["outcome"], "card_raised");
    assert_eq!(retry["new"], false);
    assert_eq!(retry["attempt"], 2);
    assert_eq!(retry["install_id"], installation);
    let card = retry["card_id"].as_str().unwrap();
    f.catalog.remove_op("prefrontal", "board.read");
    assert_eq!(register().unwrap()["outcome"], "card_raised");
    assert!(
        f.consent
            .decide(card, basal_host::CardDecision::Reject, "operator")
    );
    assert_eq!(register().unwrap()["outcome"], "declined");
    assert_eq!(f.consent.raise_count(card), 1);
}

#[test]
fn package_gate_refuses_namespace_collisions_in_both_directions() {
    let f = setup("package-gate-namespaces");
    let flow = events_manifest("ordinary");
    common::install(&f, &Caller::Operator, "return 1;", &flow);
    let mut m = manifest(1);
    m["id"] = json!("ordinary");
    assert_eq!(
        f.module
            .handle(&Caller::Core, "package.register", register_params(&m))
            .unwrap_err()
            .code,
        "flow_id_taken"
    );
    register(&f, 1);
    assert_eq!(
        f.module
            .handle(
                &Caller::Operator,
                "flow.install",
                register_params(&events_manifest("dark-wake"))
            )
            .unwrap_err()
            .code,
        "flow_id_taken"
    );
}

#[test]
fn package_gate_pending_versions_refuse_before_registry_and_leave_no_instance_work() {
    let f = setup("package-gate-pending");
    f.module
        .handle(
            &Caller::Core,
            "package.register",
            register_params(&manifest(1)),
        )
        .unwrap();
    let mut template = manifest(1);
    template["id"] = json!("templated");
    template["params"] = json!({"note":{"type":"string","max_bytes":100}});
    template["template"] = json!({"max_per_agent":1,"max_lifetime":"1h"});
    f.module
        .handle(
            &Caller::Core,
            "package.register",
            register_params(&template),
        )
        .unwrap();
    f.catalog
        .fail_agent_registry(Some(basal_host::transport::WireError::NeverSent(
            "registry offline".into(),
        )));
    for (method, params) in [
        (
            "flow.instance.ensure",
            json!({"package":"dark-wake","version":1,"agent_id":OWNER,"generation":1}),
        ),
        (
            "flow.instantiate",
            json!({"template":"templated","version":1,"agent_id":OWNER,"params":{"note":"a"},"expires_in":"1h"}),
        ),
    ] {
        let refused = f.module.handle(&Caller::Core, method, params).unwrap_err();
        assert_eq!(refused.code, "version_pending");
        assert_eq!(refused.detail, Some(json!({"retryable":true})));
    }
    for table in [
        "flows",
        "schedules",
        "template_instances",
        "template_event_outbox",
        "instance_generations",
        "instance_install_ids",
        "outbox",
    ] {
        assert_eq!(count(&f, table), 0, "{table}");
    }
}

#[test]
fn package_gate_explicit_held_version_materializes_but_versionless_skips_it() {
    let f = setup("package-gate-held");
    let mut m = manifest(1);
    m["params"] = json!({"note":{"type":"string","max_bytes":100}});
    m["template"] = json!({"max_per_agent":2,"max_lifetime":"1h"});
    common::register_approved_package(&f, "return 1;", &m);
    m["version"] = json!(2);
    m["changes"] = json!("A held revision used to verify explicit version selection.");
    common::register_approved_package(&f, "return 1;", &m);
    f.module.rt.store().write(|tx| {
        tx.execute("UPDATE package_approvals SET catalog_held=1 WHERE package='dark-wake' AND version=2", [])?;
        Ok(())
    }).unwrap();
    let latest = f.module.handle(&Caller::Core, "flow.instantiate", json!({"template":"dark-wake","agent_id":OWNER,"params":{"note":"a"},"expires_in":"1h"})).unwrap();
    assert_eq!(latest["version"], 1);
    let held = f.module.handle(&Caller::Core, "flow.instantiate", json!({"template":"dark-wake","version":2,"agent_id":OWNER,"params":{"note":"b"},"expires_in":"1h"})).unwrap();
    assert_eq!(held["version"], 2);
}

#[test]
fn package_gate_revocation_fences_current_instances_and_saved_replies_only_for_that_version() {
    let f = setup("package-gate-revoke");
    let other = "agent_1234567890abcdef";
    f.catalog.add_agent(other);
    for version in [1, 2] {
        let mut m = manifest(version);
        m["trigger"] = json!({"schedule":{"interval":"1h"}});
        basal_core::test_support::describe_test_upgrade(&f.module.rt, &mut m, true);
        common::register_approved_package(&f, "return 1;", &m);
    }
    let first = ensure(&f, 1, 1);
    let id = first["flow_id"].as_str().unwrap();
    ensure(&f, 2, 2);
    let sibling = f
        .module
        .handle(
            &Caller::Core,
            "flow.instance.ensure",
            json!({"package":"dark-wake","version":2,"agent_id":other,"generation":1}),
        )
        .unwrap();
    let other = sibling["flow_id"].as_str().unwrap();
    let rt = &f.module.rt;
    assert_eq!(count(&f, "instance_install_ids"), 3);
    let revoke = |flow, version| {
        rt.store()
            .write(|tx| {
                basal_core::install::revoke(
                    tx,
                    flow,
                    version,
                    "test revoke",
                    rt.config().clock.now_ms(),
                )
            })
            .unwrap()
    };
    assert!(revoke(id, 1));
    assert_eq!(rt.flow(id).unwrap().unwrap().approved_version, Some(2));
    assert!(revoke(id, 2));
    assert_eq!(rt.flow(id).unwrap().unwrap().approved_version, None);
    assert_eq!(rt.flow(other).unwrap().unwrap().approved_version, Some(2));
    let repeat = f
        .module
        .handle(
            &Caller::Core,
            "flow.instance.ensure",
            json!({"package":"dark-wake","version":2,"agent_id":OWNER,"generation":2}),
        )
        .unwrap_err();
    assert_eq!(repeat.code, "version_revoked");
    assert!(revoke("dark-wake", 2));
    assert_eq!(rt.flow(other).unwrap().unwrap().approved_version, None);
    rt.store()
        .read(|conn| {
            for flow in [id, other] {
                assert!(basal_core::install::revocation(conn, flow, 2)?.is_some());
            }
            let active: i64 = conn.query_row(
                "SELECT count(*) FROM schedules WHERE state='active'",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(active, 0);
            Ok(())
        })
        .unwrap();
}
