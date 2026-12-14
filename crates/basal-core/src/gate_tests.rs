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
    rt.back_off("waiting").unwrap();
    let at = rt.shared.gate_backoff.lock().unwrap()["waiting"].retry_at_ms;
    assert_eq!(rt.next_wake_at(None).unwrap(), Some(at));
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
        rt.back_off(id).unwrap();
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
    rt.back_off("waiting").unwrap();
    let table = rt.shared.gate_backoff.lock().unwrap();
    assert_eq!(table.len(), 1);
    assert_eq!(table["waiting"].failures, 2);
}
