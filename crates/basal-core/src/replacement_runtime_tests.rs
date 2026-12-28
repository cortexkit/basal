use super::*;
use basal_host::{CallClass, CallRequest, CompletionSink, Dispatched, Host, TransportError};
use basal_proto::CallKind;
use serde_json::json;

fn config(now: i64) -> Config {
    Config {
        clock: crate::Clock::manual(now),
        install_gate: crate::InstallGate::Off,
        auto_resume: false,
        ..Config::default()
    }
}

struct CheckRemovalsAtAttach {
    store: Arc<Store>,
    attached: std::sync::atomic::AtomicBool,
}

impl Host for CheckRemovalsAtAttach {
    fn classify(&self, _: &CallKind) -> CallClass {
        CallClass::Query
    }

    fn dispatch(&self, _: &CallRequest) -> std::result::Result<Dispatched, TransportError> {
        panic!("a run must not dispatch during startup")
    }

    fn attach(&self, _: Arc<dyn CompletionSink>) {
        assert_eq!(
            count(
                &self.store,
                "SELECT count(*) FROM outbox WHERE kind='run.removed' AND delivered_at IS NULL"
            ),
            0
        );
        assert_eq!(count(&self.store, "SELECT count(*) FROM live_runs"), 0);
        self.attached
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    fn now_ms(&self) -> f64 {
        NOW as f64
    }

    fn random(&self) -> f64 {
        0.5
    }
}

fn catalog() -> Arc<MockCatalog> {
    let catalog = Arc::new(MockCatalog::standard());
    catalog.set_event(
        "source",
        "changed",
        1,
        basal_host::EventDecl {
            headers: vec![],
            origin: basal_host::EventOrigin::External,
            body: basal_host::EventBody::Resolved {
                resolve_op: "events_get".into(),
            },
        },
    );
    catalog.set_op(
        "source",
        "events_get",
        basal_host::OpDecl {
            kind: Some(basal_host::OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    catalog
}

fn schedule_due(store: &Store, id: &str) -> i64 {
    store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT next_due_ms FROM schedules WHERE flow_id=?1",
                [id],
                |r| r.get(0),
            )?)
        })
        .unwrap()
}

fn receipts(store: &Store, id: &str) -> i64 {
    store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT count(*) FROM trigger_inbox WHERE flow_id=?1",
                [id],
                |r| r.get(0),
            )?)
        })
        .unwrap()
}

#[test]
fn startup_stops_old_runs_and_only_resume_restarts_schedules_events_and_owed_setup() {
    let folder = Folder::new("runtime");
    let store = Arc::new(folder.serving());
    let catalog = catalog();
    let rt = Runtime::new(
        store.clone(),
        Arc::new(MockHost::new()),
        catalog.clone(),
        Arc::new(NoHooks),
        None,
        config(1_000),
    )
    .unwrap();
    let due = 10_000;
    let once = jiff::Timestamp::from_millisecond(due).unwrap().to_string();
    for (id, trigger, ops, template) in [
        (
            "recurring",
            json!({"schedule":{"interval":"1h"},"events":[{"module":"source","name":"changed","version":1}]}),
            json!([{"module":"source","op":"events_get"}]),
            false,
        ),
        (
            "remind-at",
            json!({"schedule":{"at":"$params.at","missed":"once"}}),
            json!([]),
            true,
        ),
        (
            "setup",
            json!({"on_create":true,"schedule":{"interval":"1h"}}),
            json!([]),
            true,
        ),
    ] {
        let mut manifest = json!({"id":id,"version":1,"purpose":"Test replacement recovery",
            "explanation":"Checks automations starting only after an operator resumes them.",
            "trigger":trigger,"ops":ops});
        if template {
            manifest["params"] = if id == "remind-at" {
                json!({"at":{"type":"timestamp","max_ahead":"365d"}})
            } else {
                json!({})
            };
            manifest["template"] = json!({"max_per_agent":10,"max_lifetime":"1d"});
        }
        crate::test_support::seed_stored_version(
            &rt,
            "return true;",
            &manifest.to_string(),
            template,
        )
        .unwrap();
    }
    let reminder = rt
        .instantiate("remind-at", 1, "ALF", &json!({"at":once}), "1h")
        .unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let instantiate = |owner| {
        rt.instantiate("setup", 1, owner, &json!({}), "1h").unwrap()["flow_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let admitted = instantiate("ALF");
    let owed = instantiate("BASAL");
    assert!(rt.uninstall_flow(&owed).unwrap());
    assert_eq!(instantiate("BASAL"), owed);
    assert!(
        store
            .read(|conn| crate::templates::creation_missing(conn, &owed))
            .unwrap()
    );
    assert_eq!(receipts(&store, &admitted), 1);
    assert_eq!(receipts(&store, &owed), 1);

    let notice = crate::events::Notice {
        published_at_ms: 5_000,
        subject: "ck.account.event.source.changed.v1".into(),
        event_key: "old".into(),
        digest: "0".repeat(64),
        headers: Default::default(),
    };
    store
        .write(|tx| {
            tx.execute(
                "INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at)
            VALUES ('recurring',?1,?2,?3,'backlog',5000)",
                params![
                    notice.subject,
                    notice.event_key,
                    serde_json::to_string(&notice).unwrap()
                ],
            )?;
            tx.execute(
                "INSERT INTO schedule_fires(flow_id,trigger_id,version,due_ms,payload,planned_at)
            VALUES (?1,'old-fire',1,?2,'{}',?2)",
                params![reminder, due],
            )?;
            Ok(())
        })
        .unwrap();
    let setup_run: String = store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT run_id FROM live_runs WHERE flow_id=?1",
                [&admitted],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    drop(rt);
    drop(store);

    let store = Arc::new(folder.serving());
    apply(&store, Some(&decision("A", 10)), NOW, 1).unwrap();
    let host = Arc::new(CheckRemovalsAtAttach {
        store: store.clone(),
        attached: Default::default(),
    });
    let rt = Runtime::new(
        store.clone(),
        host.clone(),
        catalog,
        Arc::new(NoHooks),
        None,
        config(NOW),
    )
    .unwrap();
    assert!(host.attached.load(std::sync::atomic::Ordering::Relaxed));
    let old_setup = rt.run(&setup_run).unwrap();
    assert_eq!(old_setup.state, crate::RunState::Cancelled);
    assert_eq!(old_setup.error_kind.as_deref(), Some("removed"));
    assert_eq!(count(&store, "SELECT count(*) FROM schedule_fires"), 0);
    assert_eq!(receipts(&store, &reminder), 0);
    assert_eq!(receipts(&store, "recurring"), 0);
    assert_eq!(receipts(&store, &owed), 1);

    let operator = Actor::Operator("operator".into());
    for flow in ["recurring", &reminder, &admitted, &owed] {
        assert!(rt.enable_flow_as(flow, &operator).unwrap(), "{flow}");
    }
    assert_eq!(schedule_due(&store, &reminder), due);
    assert!(schedule_due(&store, "recurring") > NOW);
    assert_eq!(receipts(&store, &admitted), 1);
    assert_eq!(receipts(&store, &owed), 2);
    assert_eq!(
        rt.admit_events(std::slice::from_ref(&notice))
            .unwrap()
            .duplicate,
        1
    );
    let fresh = crate::events::Notice {
        event_key: "fresh".into(),
        published_at_ms: NOW,
        ..notice
    };
    assert_eq!(rt.admit_events(&[fresh]).unwrap().admitted, 1);
    assert_eq!(receipts(&store, "recurring"), 1);
    rt.scheduler().unwrap().tick().unwrap();
    assert_eq!(receipts(&store, &reminder), 1);
}
