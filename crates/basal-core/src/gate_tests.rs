#[test]
fn catalog_templates_admitted_run_keeps_its_gate_after_renewal() {
    use basal_proto::JsonText;
    use serde_json::json;

    use crate::{Admission, catalog_consumer::Root, run_driver::Gate};

    let fixture = crate::runtime_authorization_regressions::TestRuntime::new();
    let rt = &fixture.rt;
    let agent = "agent_0123456789abcdef";
    let package = "example--flow-timer";
    fixture.catalog.add_agent(agent);
    let install = |version| {
        let root = rt.prepare_catalog_root(Root {
            item_id: "@example/flow-timer".into(),
            incarnation: "timer".into(),
            catalog_semver: format!("{version}.0.0"),
            archive_sha256: format!("{version:064x}"),
            package: package.into(),
            version,
            script: format!("return {version};"),
            manifest: json!({"id":package,"version":version,"purpose":"Test a catalog template.",
                "explanation":"Runs a timer with a bounded value.","trigger":{"schedule":{"interval":"1m"}},
                "params":{"count":{"type":"integer","min":1,"max":5}},
                "template":{"max_per_agent":4,"max_lifetime":"1h"}}).to_string(),
        }).unwrap();
        rt.commit_catalog_generation(
            rt.catalog_progress().unwrap().committed,
            &format!("timer-{version}"),
            &[root],
            &[],
        )
        .unwrap();
    };
    install(1);
    let values = json!({"count":1});
    let start = |version| {
        rt.instantiate(package, version, agent, &values, "30m")
            .unwrap()
    };
    let first = start(1);
    let flow = first["flow_id"].as_str().unwrap();
    let Admission::Admitted { run_id } = rt.admit_trigger(flow, "first", JsonText::null()).unwrap()
    else {
        panic!("the installed catalog template did not admit its trigger");
    };
    let check_gate = || {
        rt.store()
            .read(|c| {
                let live = crate::run_store_sql::live(c, &run_id)?.unwrap();
                assert_eq!(live.flow_version, 1);
                super::local_gate(c, &live)
            })
            .unwrap()
    };
    assert!(matches!(check_gate(), Gate::Open));
    install(2);
    let renewed = start(2);
    assert_eq!(renewed["version"], 2);
    assert_eq!(renewed["flow_id"], flow);
    assert!(matches!(check_gate(), Gate::Open));
}

fn with_retained_catalog_install_run(check: impl FnOnce(&crate::Runtime, &str)) {
    use basal_host::{OpDecl, OpKind};
    use basal_proto::JsonText;
    use serde_json::json;

    use crate::{Admission, catalog_consumer::Root, packages::PackageReconciler};

    let fixture = crate::runtime_authorization_regressions::TestRuntime::new();
    let rt = &fixture.rt;
    let agent = "agent_0123456789abcdef";
    let package = "example--flow-timer";
    let module = basal_host::core_identity::CORE_MODULE;
    fixture.catalog.add_agent(agent);
    fixture.catalog.set_op(
        module,
        "board.read",
        OpDecl {
            kind: Some(OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    let install = |version| {
        let root = rt
            .prepare_catalog_root(Root {
                item_id: "@example/flow-timer".into(),
                incarnation: "timer".into(),
                catalog_semver: format!("{version}.0.0"),
                archive_sha256: format!("{version:064x}"),
                package: package.into(),
                version,
                script: format!("return {version};"),
                manifest: json!({"id":package,"version":version,"purpose":"Test a catalog copy.",
                "explanation":"Reads the agent's own board on a schedule.",
                "changes":"The latest version reads the same board.",
                "trigger":{"schedule":{"interval":"1m"}},
                "audience":{"kind":"agent","id":"$self"},"board_read":["$audience"],
                "ops":[{"module":module,"op":"board.read"}]})
                .to_string(),
            })
            .unwrap();
        rt.commit_catalog_generation(
            rt.catalog_progress().unwrap().committed,
            &format!("timer-{version}"),
            &[root],
            &[],
        )
        .unwrap();
    };
    install(1);
    let first = rt
        .ensure_catalog_instance(
            PackageReconciler::Core,
            package,
            agent,
            1,
            Default::default(),
        )
        .unwrap();
    assert_eq!(first["state"], "ensured");
    let flow = first["flow_id"].as_str().unwrap();
    let serving = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT serving_install_id FROM catalog_copies WHERE flow_id=?1",
                [flow],
                |r| r.get::<_, String>(0),
            )?)
        })
        .unwrap();
    let Admission::Admitted { run_id } = rt.admit_trigger(flow, "first", JsonText::null()).unwrap()
    else {
        panic!("the catalog copy did not admit its trigger");
    };
    install(2);
    rt.store()
        .read(|c| {
            let (version, install): (u32, String) = c.query_row(
                "SELECT version,serving_install_id FROM catalog_copies WHERE flow_id=?1",
                [flow],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert_eq!((version, install), (2, serving));
            assert_eq!(
                crate::run_store_sql::live(c, &run_id)?
                    .unwrap()
                    .flow_version,
                1
            );
            Ok(())
        })
        .unwrap();
    check(rt, &run_id);
}

fn retained_catalog_install_gate(rt: &crate::Runtime, run: &str) -> crate::run_driver::Gate {
    rt.store()
        .read(|c| super::local_gate(c, &crate::run_store_sql::live(c, run)?.unwrap()))
        .unwrap()
}

#[test]
fn catalog_install_approval_gate_allows_retained_bound_run() {
    use crate::run_driver::Gate;
    with_retained_catalog_install_run(|rt, run| {
        assert!(matches!(retained_catalog_install_gate(rt, run), Gate::Open));
        rt.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE catalog_installs SET op_kinds='[]' WHERE version=1",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(matches!(
            retained_catalog_install_gate(rt, run),
            Gate::Deferred
        ));
    });
}

/// The released version also covered copies that change something in another
/// module. A run that it left under way still ends, or its flow would wait for it.
#[test]
fn a_retained_run_goes_on_under_an_approval_that_a_new_copy_would_not_get() {
    use crate::run_driver::Gate;
    with_retained_catalog_install_run(|rt, run| {
        let hash: Vec<u8> = rt
            .store()
            .write(|tx| {
                let changed = tx.execute(
                    r#"UPDATE catalog_installs SET
                         manifest=json_set(manifest,'$.ops',json('[{"module":"mock","op":"send"}]')),
                         op_kinds='[{"module":"mock","op":"send","kind":"mutate"}]'
                       WHERE version=1"#,
                    [],
                )?;
                assert_eq!(changed, 1);
                Ok(tx.query_row(
                    "SELECT code_hash FROM catalog_installs WHERE version=1",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
        assert!(matches!(retained_catalog_install_gate(rt, run), Gate::Open));
        let anew = rt
            .store()
            .read(|c| {
                crate::catalog_consumer::catalog_install_approval(
                    c,
                    "example--flow-timer",
                    1,
                    &hash,
                )
            })
            .unwrap();
        assert!(anew.is_none());
    });
}

/// The released version let the installation cover such a copy. Its next version
/// needs a card, and the person's approval must not cost them the run under way.
#[test]
fn approving_a_new_version_lets_a_run_go_on_that_the_installation_approved() {
    use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind};
    use basal_host::{OpDecl, OpKind};
    use basal_proto::JsonText;
    use serde_json::json;

    use crate::packages::PackageReconciler;
    use crate::{Admission, catalog_consumer::Root, run_driver::Gate};

    const AGENT: &str = "agent_0123456789abcdef";
    const PACKAGE: &str = "example--flow-sender";
    let fixture = crate::runtime_authorization_regressions::TestRuntime::new();
    let rt = &fixture.rt;
    fixture.catalog.add_agent(AGENT);
    fixture.catalog.set_flow_capable("mock", true);
    for (op, kind) in [("look", OpKind::Query), ("send", OpKind::Mutate)] {
        fixture.catalog.set_op(
            "mock",
            op,
            OpDecl {
                kind: Some(kind),
                cause_echo: false,
                shell_capable: false,
            },
        );
    }
    let install = |version: u32, op: &str| {
        let root = rt
            .prepare_catalog_root(Root {
                item_id: "@example/flow-sender".into(),
                incarnation: "sender".into(),
                catalog_semver: format!("{version}.0.0"),
                archive_sha256: format!("{version:064x}"),
                package: PACKAGE.into(),
                version,
                script: format!("return {version};"),
                manifest: json!({"id":PACKAGE,"version":version,"purpose":"Test a catalog copy.",
                    "explanation":"Sends something on a schedule.",
                    "changes":"The latest version sends the same.",
                    "trigger":{"schedule":{"interval":"1m"}},
                    "ops":[{"module":"mock","op":op}]})
                .to_string(),
            })
            .unwrap();
        rt.commit_catalog_generation(
            rt.catalog_progress().unwrap().committed,
            &format!("sender-{version}"),
            &[root],
            &[],
        )
        .unwrap();
    };
    install(1, "look");
    let ensured = rt
        .ensure_catalog_instance(
            PackageReconciler::Core,
            PACKAGE,
            AGENT,
            1,
            Default::default(),
        )
        .unwrap();
    assert_eq!(ensured["state"], "ensured");
    let flow = ensured["flow_id"].as_str().unwrap();
    let Admission::Admitted { run_id } = rt.admit_trigger(flow, "first", JsonText::null()).unwrap()
    else {
        panic!("the catalog copy did not admit its trigger");
    };
    // The installation doesn't cover a changing op any more, so version 1 gets
    // its op only after it serves.
    rt.store()
        .write(|tx| {
            let changed = tx.execute(
                r#"UPDATE catalog_installs SET
                     manifest=json_set(manifest,'$.ops',json('[{"module":"mock","op":"send"}]')),
                     op_kinds='[{"module":"mock","op":"send","kind":"mutate"}]'"#,
                [],
            )?;
            assert_eq!(changed, 1);
            Ok(())
        })
        .unwrap();

    install(2, "send");
    let answer = rt
        .store()
        .write(|tx| {
            Ok(tx.query_row(
                "UPDATE catalog_copy_cards SET provider='cingulate',request_id=card_id,
                     binding='{}',send_result='filed'
                 WHERE origin='update' AND state='pending'
                 RETURNING card_id,flow_id,version,lower(hex(code_hash)),attempt",
                [],
                |r| {
                    Ok(InstallAnswer {
                        kind: InstallKind::Flow,
                        elicitation_id: r.get(0)?,
                        dedup_key: None,
                        subject: r.get(1)?,
                        version: r.get(2)?,
                        code_hash: r.get(3)?,
                        binding: json!({}),
                        attempt: r.get(4)?,
                        choice: InstallChoice::Approved,
                        presence_verified: true,
                    })
                },
            )?)
        })
        .unwrap();
    assert!(matches!(
        retained_catalog_install_gate(rt, &run_id),
        Gate::Open
    ));
    assert!(
        rt.answer_install_on(
            &basal_host::DecisionPath::Consent("cingulate".into()),
            &answer
        )
        .unwrap()
    );
    let by_card: bool = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT version=2 AND approved_card_id IS NOT NULL AND approved_via IS NULL
                 FROM catalog_copies",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert!(by_card);
    assert!(matches!(
        retained_catalog_install_gate(rt, &run_id),
        Gate::Open
    ));

    let Admission::Admitted { run_id: card_run } =
        rt.admit_trigger(flow, "by-card", JsonText::null()).unwrap()
    else {
        panic!("the card-approved version did not admit its trigger");
    };
    let wait = |waiting: bool| {
        rt.store()
            .write(|tx| {
                Ok(tx.execute(
            "UPDATE catalog_installs SET awaiting_local_check=?1 WHERE installed=1 AND package=?2",
            rusqlite::params![waiting, PACKAGE],
        )?)
            })
            .unwrap();
    };
    wait(true);
    for run in [&run_id, &card_run] {
        assert!(matches!(
            retained_catalog_install_gate(rt, run),
            Gate::Deferred
        ));
    }
    wait(false);
    for run in [&run_id, &card_run] {
        assert!(matches!(retained_catalog_install_gate(rt, run), Gate::Open));
    }

    // Once the package is no longer installed, its installation approves nothing.
    rt.store()
        .write(|tx| Ok(tx.execute("UPDATE catalog_installs SET installed=0", [])?))
        .unwrap();
    assert!(!matches!(
        retained_catalog_install_gate(rt, &run_id),
        Gate::Open
    ));
}

#[test]
fn catalog_install_approval_gate_refuses_revoked_retained_run() {
    use crate::run_driver::Gate;
    with_retained_catalog_install_run(|rt, run| {
        assert!(matches!(retained_catalog_install_gate(rt, run), Gate::Open));
        // Mark only the version so the gate sees the revocation before run removal.
        rt.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE catalog_installs SET revoked_at=0 WHERE version=1",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(matches!(
            retained_catalog_install_gate(rt, run),
            Gate::Revoked { .. }
        ));
    });
}

#[test]
fn catalog_install_gate_defers_replaced_run_during_local_check() {
    use crate::run_driver::Gate;
    with_retained_catalog_install_run(|rt, run| {
        assert!(matches!(retained_catalog_install_gate(rt, run), Gate::Open));
        let sql = |statement: &str| {
            rt.store()
                .write(|tx| Ok(tx.execute_batch(statement)?))
                .unwrap()
        };
        sql("UPDATE catalog_installs SET awaiting_local_check=1 WHERE installed=1");
        assert!(matches!(
            retained_catalog_install_gate(rt, run),
            Gate::Deferred
        ));
        sql("UPDATE catalog_installs SET awaiting_local_check=NOT installed");
        assert!(matches!(
            retained_catalog_install_gate(rt, run),
            Gate::Deferred
        ));
        // A card can still identify its old approval while a package has no
        // installed row, but history alone cannot authorize running the copy.
        sql(
            "UPDATE catalog_copies SET version=1,approved_card_id='card-one',approved_via=NULL;
             UPDATE flows SET approved_version=1;
             UPDATE catalog_installs SET installed=0,awaiting_local_check=0",
        );
        assert!(matches!(
            retained_catalog_install_gate(rt, run),
            Gate::Deferred
        ));
        sql("UPDATE catalog_installs SET revoked_at=0 WHERE version=1");
        assert!(matches!(
            retained_catalog_install_gate(rt, run),
            Gate::Revoked { .. }
        ));
    });
}

#[test]
fn next_wake_includes_the_install_gate_retry() {
    let fixture = crate::runtime_authorization_regressions::TestRuntime::new();
    let rt = &fixture.rt;
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO flows(flow_id,created_at) VALUES('waiting',0)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    rt.fixture_run(
        "waiting",
        "waiting",
        1,
        "return 1",
        "{}",
        crate::run_records::State::new(0),
    )
    .unwrap();
    *rt.shared.retention_next.lock().unwrap() = Some(i64::MAX);
    rt.back_off("waiting", None).unwrap();
    let at = rt.shared.gate_backoff.lock().unwrap()["waiting"].retry_at_ms;
    assert_eq!(rt.next_wake_at(None).unwrap(), Some(at));
}

#[test]
fn a_gate_wait_ends_when_the_clock_was_put_back() {
    let mut fixture = crate::runtime_authorization_regressions::TestRuntime::new();
    let clock = crate::Clock::manual(3_600_000);
    std::sync::Arc::make_mut(&mut fixture.rt.config).clock = clock.clone();
    let rt = &fixture.rt;
    rt.back_off("waiting", None).unwrap();
    assert!(rt.gate_wait("waiting").is_some());
    clock.set(0);
    assert_eq!(rt.gate_wait("waiting"), None);
}

#[test]
fn new_gate_backoffs_reap_terminal_and_pruned_runs() {
    let fixture = crate::runtime_authorization_regressions::TestRuntime::new();
    let rt = &fixture.rt;
    rt.store()
        .write(|tx| {
            tx.execute("INSERT INTO flows(flow_id,created_at) VALUES('f',0)", [])?;
            Ok(())
        })
        .unwrap();
    for id in ["done", "gone", "waiting"] {
        rt.fixture_run(
            id,
            "f",
            1,
            "return 1",
            "{}",
            crate::run_records::State::new(1),
        )
        .unwrap();
        rt.back_off(id, None).unwrap();
    }
    for id in ["done", "gone"] {
        rt.fixture_finish(id, crate::RunState::Cancelled, None, None)
            .unwrap();
    }
    rt.store()
        .write(|tx| {
            tx.execute("DELETE FROM run_history WHERE run_id='gone'", [])?;
            Ok(())
        })
        .unwrap();
    rt.back_off("waiting", None).unwrap();
    let table = rt.shared.gate_backoff.lock().unwrap();
    assert_eq!(table.len(), 1);
    assert_eq!(table["waiting"].failures, 2);
}
