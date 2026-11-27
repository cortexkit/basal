use crate::test_support::logs::CapturedLogs;
use crate::{
    ChannelError, Config, Durability, InstallGate, InstallRequest, NoHooks, Runtime, Store,
    WorkerChannel,
};
use basal_host::{CallClass, CallRequest, Dispatched, Host, TransportError};
use basal_proto::*;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

const KEY: &str = "secret-never-to-script";
const ENCODED: &str = "c2VjcmV0LW5ldmVyLXRvLXNjcmlwdA";

struct Carrier(
    AtomicUsize,
    std::sync::Mutex<Option<basal_host::flow_refusal::FlowRefusal>>,
);
impl Host for Carrier {
    fn secret_use(
        &self,
        request: &CallRequest,
        code_hash: &str,
        _: Value,
    ) -> Result<Value, basal_host::transport::WireError> {
        assert_eq!(request.flow_version, Some(1));
        assert_eq!(code_hash.len(), 64);
        self.0.fetch_add(1, Ordering::SeqCst);
        if let Some(refusal) = self.1.lock().unwrap().take() {
            return Err(basal_host::transport::WireError::Typed(refusal));
        }
        Ok(
            json!({"status":"released","kind":"agent_api_key","key_b64url":ENCODED,"location":"body:token"}),
        )
    }
    fn classify(&self, _: &CallKind) -> CallClass {
        CallClass::Query
    }
    fn dispatch(&self, _: &CallRequest) -> Result<Dispatched, TransportError> {
        panic!("no op forwarding")
    }
    fn now_ms(&self) -> f64 {
        0.0
    }
    fn random(&self) -> f64 {
        0.5
    }
    fn attach(&self, _: Arc<dyn basal_host::CompletionSink>) {}
}

struct Script {
    welcome: Welcome,
    activation: Option<u64>,
    issued: bool,
    awaiting: bool,
    cut_delivery: bool,
    result: Option<JsonText>,
}
impl Script {
    fn new(cut_delivery: bool) -> Self {
        Self {
            welcome: Welcome {
                protocol_version: PROTOCOL_VERSION,
                engine: "secret-scripted".into(),
                prelude_hash: PreludeHash([0; 32]),
                codemode_prelude_hash: PreludeHash([0; 32]),
                confinement: Confinement::None,
            },
            activation: None,
            issued: false,
            awaiting: false,
            cut_delivery,
            result: None,
        }
    }
}
impl WorkerChannel for Script {
    fn welcome(&self) -> &Welcome {
        &self.welcome
    }
    fn send(&mut self, message: &ParentMessage) -> Result<(), ChannelError> {
        match message {
            ParentMessage::Activate(request) => {
                self.activation = Some(request.activation_id);
                if let Some(recorded) = request.prefix.first() {
                    self.issued = true;
                    self.result = Some(
                        recorded
                            .outcome
                            .as_ref()
                            .expect("recorded delivery")
                            .value
                            .clone(),
                    );
                }
            }
            ParentMessage::Deliver(outcome) => {
                self.result = Some(outcome.value.clone());
                self.awaiting = false;
                if self.cut_delivery {
                    return Err(ChannelError::Closed);
                }
            }
            _ => {}
        }
        Ok(())
    }
    fn recv(&mut self, _: Duration) -> Result<WorkerMessage, ChannelError> {
        let activation_id = self.activation.ok_or(ChannelError::Closed)?;
        if self.awaiting {
            return Ok(WorkerMessage::Blocked { awaiting: vec![0] });
        }
        if !self.issued {
            self.issued = true;
            self.awaiting = true;
            return Ok(WorkerMessage::HostCall(HostCall {
                position: 0,
                kind: CallKind::Primitive(Primitive::NetFetch),
                args: JsonText::new(
                    json!({"url":"https://x.test/repos/a","options":{"secret":"key"}}).to_string(),
                )
                .unwrap(),
            }));
        }
        Ok(WorkerMessage::Finished {
            activation_id,
            result: ActivationResult::Completed {
                value: self
                    .result
                    .clone()
                    .expect("a delivered or replayed outcome"),
            },
        })
    }
    fn receiver(&mut self) -> Box<dyn crate::channel::WorkerReceiver> {
        panic!("uses recv")
    }
    fn fixture_inline_recv(&self) -> bool {
        true
    }
    fn kill(&mut self) {}
}

#[test]
fn flow_secret_use_readiness_shares_the_flow_call_grace() {
    use crate::test_support::ScriptedWorker;
    use basal_host::flow_refusal::{FlowRefusal, RefusalReason};
    for expire in [false, true] {
        let path = crate::test_support::timestamp_scratch("secret-readiness", "runtime");
        let clock = crate::Clock::manual(1_000);
        let carrier = Arc::new(Carrier(
            AtomicUsize::new(0),
            std::sync::Mutex::new(Some(FlowRefusal::new(
                RefusalReason::NoFlowScope,
                "claustrum",
                "secret.use",
            ))),
        ));
        let rt = Runtime::new(
            Arc::new(Store::open(path.join("store.db"), Durability::throwaway()).unwrap()),
            Arc::new(
                basal_host::builtins::BuiltinHost::default().with_secret_host(carrier.clone()),
            ),
            Arc::new(basal_host::MockCatalog::standard()),
            Arc::new(NoHooks),
            None,
            Config {
                clock: clock.clone(),
                install_gate: InstallGate::Off,
                ..Default::default()
            },
        )
        .unwrap();
        rt.retain_detail_for_test().unwrap();
        let manifest = json!({"id":"secret-readiness","version":1,
            "explanation":"Exercises secret readiness without sending HTTP.","purpose":"Check bounded secret readiness",
            "trigger":{"schedule":{"interval":"1h"}},"net":{"fetch":[{"host":"x.test","methods":["GET"]}]},
            "secrets":[{"name":"key","target":{"scheme":"https","host":"x.test","path":"/repos/a"},"methods":["GET"]}]}).to_string();
        let installed = rt
            .install(&InstallRequest {
                script: "return 1;".into(),
                manifest,
                author: "operator".into(),
                loop_override: false,
            })
            .unwrap();
        rt.approve("secret-readiness", 1, &installed.code_hash, "test:card")
            .unwrap();
        let run = rt
            .admit_trigger("secret-readiness", "one", JsonText::null())
            .unwrap()
            .run_id()
            .unwrap()
            .to_owned();
        let mut first = ScriptedWorker::new(vec![
            WorkerMessage::HostCall(HostCall {
                position: 0,
                kind: CallKind::Primitive(Primitive::NetFetch),
                args: JsonText::new(
                    json!({"url":"https://x.test/repos/a","options":{"secret":"key"}}).to_string(),
                )
                .unwrap(),
            }),
            WorkerMessage::Blocked { awaiting: vec![0] },
            WorkerMessage::Finished {
                activation_id: 0,
                result: ActivationResult::Suspended { awaited: vec![0] },
            },
        ]);
        assert_eq!(
            rt.activate(&run, &mut first).unwrap(),
            crate::ActivationEnd::Suspended { awaited: vec![0] }
        );
        assert!(
            !first
                .sent
                .iter()
                .any(|m| matches!(m, ParentMessage::Deliver(_)))
        );
        assert_eq!(carrier.0.load(Ordering::SeqCst), 1);
        assert!(rt.fixture_deferral(&run, 0).unwrap().proven_unsent);
        // The run can park while the first dispatch is still registered as
        // in flight. Join that dispatch before making the retry due.
        rt.quiesce();
        clock.advance(if expire { 60_000 } else { 1_000 });
        let mut next = ScriptedWorker::new(vec![
            WorkerMessage::Blocked { awaiting: vec![0] },
            WorkerMessage::Finished {
                activation_id: 0,
                result: ActivationResult::Completed {
                    value: JsonText::null(),
                },
            },
        ]);
        let end = rt.activate(&run, &mut next).unwrap();
        assert!(
            matches!(end, crate::ActivationEnd::Succeeded { .. }),
            "expire={expire}: {end:?}"
        );
        let call = rt.fixture_call_state(&run, 0).unwrap();
        let value: Value = serde_json::from_str(call.arrival.unwrap().value.as_str()).unwrap();
        if expire {
            assert_eq!(value["code"], "no_flow_scope");
            assert_eq!(value["module"], "claustrum");
            assert_eq!(carrier.0.load(Ordering::SeqCst), 1);
        } else {
            // The released credential's unsupported location refuses before
            // HTTP, proving the retry passed readiness without sending traffic.
            assert_eq!(value["code"], "secret_location_unsupported");
            assert_eq!(carrier.0.load(Ordering::SeqCst), 2);
        }
        assert_eq!(rt.flow_health().unwrap()[0].consecutive_failures, 0);
    }
}

#[test]
fn flow_secrets_material_stays_out_of_journal_logs_script_errors_and_replay_never_releases_again() {
    let logs = CapturedLogs::all_threads();
    let path = std::env::temp_dir().join(format!("basal-secret-journal-{}", std::process::id()));
    std::fs::create_dir_all(&path).unwrap();
    let store = Arc::new(Store::open(path.join("store.sqlite"), Durability::throwaway()).unwrap());
    let store_lifetime = Arc::downgrade(&store);
    let carrier = Arc::new(Carrier(AtomicUsize::new(0), Default::default()));
    let host =
        Arc::new(basal_host::builtins::BuiltinHost::default().with_secret_host(carrier.clone()));
    let rt = Runtime::new(
        store,
        host,
        Arc::new(basal_host::MockCatalog::standard()),
        Arc::new(NoHooks),
        None,
        Config {
            install_gate: InstallGate::Off,
            ..Config::default()
        },
    )
    .expect("runtime startup");
    let manifest = json!({"id":"secret-journal","version":1,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Journal security regression",
        "trigger":{"schedule":{"interval":"1h"}},"net":{"fetch":[{"host":"x.test","methods":["GET"]}]},
        "secrets":[{"name":"key","target":{"scheme":"https","host":"x.test","path":"/repos/a"},"methods":["GET"]}]}).to_string();
    let installed = rt
        .install(&InstallRequest {
            script: "return 1;".into(),
            manifest,
            author: "operator".into(),
            loop_override: false,
        })
        .unwrap();
    rt.approve("secret-journal", 1, &installed.code_hash, "test:card")
        .unwrap();
    let run = rt
        .admit_trigger("secret-journal", "one", JsonText::null())
        .unwrap()
        .run_id()
        .unwrap()
        .to_owned();
    let mut first = Script::new(true);
    rt.activate(&run, &mut first).unwrap();
    assert_eq!(carrier.0.load(Ordering::SeqCst), 1);
    let rows = rt.calls(&run).unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    let frozen: Value = serde_json::from_str(row.request.as_ref().unwrap().as_str()).unwrap();
    assert_eq!(
        frozen["credential"],
        json!({"name":"key","value":"[secret]"})
    );
    assert_eq!(
        frozen["flow_code_hash"],
        crate::ids::hex(&installed.code_hash)
    );
    let recorded = row.outcome.as_ref().unwrap().value.clone();
    assert_eq!(
        serde_json::from_str::<Value>(recorded.as_str()).unwrap()["code"],
        "secret_location_unsupported"
    );
    let mut replay = Script::new(false);
    assert!(matches!(
        rt.activate(&run, &mut replay).unwrap(),
        crate::ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(
        carrier.0.load(Ordering::SeqCst),
        1,
        "recorded replay must not reach the vault"
    );
    assert_eq!(replay.result, Some(recorded.clone()));
    for text in [
        row.args.as_str(),
        row.request.as_ref().unwrap().as_str(),
        recorded.as_str(),
        first.result.as_ref().unwrap().as_str(),
        replay.result.as_ref().unwrap().as_str(),
        &logs
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|(_, fields)| fields.as_str())
            .collect::<String>(),
    ] {
        assert!(!text.contains(KEY));
        assert!(!text.contains(ENCODED));
    }
    // Dispatch threads can retain the SQLite store after delivery has finished.
    // Join them before dropping the runtime and deleting its files on Windows.
    rt.quiesce();
    assert_eq!(
        rt.thread_handle_count(),
        0,
        "dispatch and wake threads must be joined before deleting the store"
    );
    drop(rt);
    assert!(
        store_lifetime.upgrade().is_none(),
        "the store must be closed before deleting its files"
    );
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn review_single_stale_secret_card_queues_cleanup_in_its_transaction() {
    let fixture = crate::runtime_authorization_regressions::TestRuntime::new();
    let rt = &fixture.rt;
    let manifest = json!({"id":"stale-secret","version":1,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"stale cleanup",
        "trigger":{"schedule":{"interval":"1h"}},"secrets":[{"name":"key","target":{"scheme":"https","host":"x.test","path":"/"},"methods":["GET"]}]}).to_string();
    let installed = rt
        .install(&InstallRequest {
            script: "return 1;".into(),
            manifest,
            author: "operator".into(),
            loop_override: false,
        })
        .unwrap();
    let card = rt
        .record_card("stale-secret", 1, &installed.code_hash, "operator", "{}")
        .unwrap();
    rt.store()
        .write(|tx| crate::install::supersede_pending_card(tx, "stale-secret", 1, 100))
        .unwrap();
    let body: String = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT body FROM outbox WHERE kind='secret.revoke_flow_grants'",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["request"],
        json!({"flow_install_id":card.install_id.unwrap(),"flow_version":1})
    );
}

struct SecondReviewProbeHost {
    reads: AtomicUsize,
}
impl Host for SecondReviewProbeHost {
    fn install_status(&self, _: &str, _: u32) -> Result<basal_host::InstallStatus, TransportError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Ok(basal_host::InstallStatus::Unknown)
    }
    fn classify(&self, _: &CallKind) -> CallClass {
        CallClass::Query
    }
    fn dispatch(&self, _: &CallRequest) -> Result<Dispatched, TransportError> {
        panic!("no dispatch")
    }
    fn now_ms(&self) -> f64 {
        0.0
    }
    fn random(&self) -> f64 {
        0.5
    }
    fn attach(&self, _: Arc<dyn basal_host::CompletionSink>) {}
}

#[test]
fn abandonment_keeps_an_attempt_that_may_have_filed() {
    let mut probe = None;
    let fixture = crate::runtime_authorization_regressions::TestRuntime::with_host_factory(|_| {
        let host = Arc::new(SecondReviewProbeHost {
            reads: AtomicUsize::new(0),
        });
        probe = Some(host.clone());
        host
    });
    let host = probe.unwrap();
    let rt = &fixture.rt;
    let manifest = json!({"id":"guarded-secret","version":1,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"guarded cleanup","trigger":{"schedule":{"interval":"1h"}},
        "secrets":[{"name":"key","target":{"scheme":"https","host":"x.test","path":"/"},"methods":["GET"]}]}).to_string();
    let installed = rt
        .install(&InstallRequest {
            script: "return 1;".into(),
            manifest,
            author: "operator".into(),
            loop_override: false,
        })
        .unwrap();
    let card = rt
        .record_card("guarded-secret", 1, &installed.code_hash, "operator", "{}")
        .unwrap();
    let id = card.install_id.unwrap();
    rt.store().write(|tx| {
        tx.execute("UPDATE install_cards SET attempt=7,request='{}',statements='[]',send_result='unknown' WHERE card_id=?1", [&card.card_id])?;
        Ok(())
    }).unwrap();
    assert!(
        !rt.abandon_prepared_secret_install("guarded-secret", 1, "not-the-current-id")
            .unwrap()
    );
    assert_eq!(host.reads.load(Ordering::SeqCst), 0);
    assert!(
        !rt.abandon_prepared_secret_install("guarded-secret", 1, &id)
            .unwrap()
    );
    assert_eq!(host.reads.load(Ordering::SeqCst), 0);
    let current = rt.cards("guarded-secret").unwrap()[0].clone();
    assert_eq!(current.attempt, Some(7));
    assert_eq!(current.install_id.as_deref(), Some(id.as_str()));
    assert!(
        !rt.abandon_prepared_secret_install("guarded-secret", 1, &id)
            .unwrap()
    );
    assert_eq!(host.reads.load(Ordering::SeqCst), 0);
    let prepared = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT state,request,statements,send_result FROM install_cards WHERE card_id=?1",
                [&card.card_id],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                    ))
                },
            )?)
        })
        .unwrap();
    assert_eq!(
        prepared,
        ("pending".into(), "{}".into(), "[]".into(), "unknown".into())
    );
    let queued: i64 = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT count(*) FROM outbox WHERE kind='secret.revoke_flow_grants'",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(queued, 0);
}
