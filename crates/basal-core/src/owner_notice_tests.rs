use super::*;
use crate::{ActivationEnd, ChannelError, WorkerChannel};
use basal_proto::{
    ActivationResult, Confinement, ParentMessage, PreludeHash, Welcome, WorkerMessage,
};
use std::time::Duration;

struct Worker {
    welcome: Welcome,
    result: Option<ActivationResult>,
    activation: u64,
    starts: usize,
    trigger: Option<JsonText>,
}
impl Worker {
    fn new(succeeds: bool) -> Self {
        Self {
            welcome: Welcome {
                protocol_version: basal_proto::PROTOCOL_VERSION,
                engine: "test".into(),
                prelude_hash: PreludeHash([0; 32]),
                codemode_prelude_hash: PreludeHash([0; 32]),
                confinement: Confinement::None,
            },
            result: Some(if succeeds {
                ActivationResult::Completed {
                    value: JsonText::null(),
                }
            } else {
                ActivationResult::Failed(basal_proto::Failure::Script {
                    message: "private detail must not leave basal".into(),
                })
            }),
            activation: 0,
            starts: 0,
            trigger: None,
        }
    }
}
impl WorkerChannel for Worker {
    fn welcome(&self) -> &Welcome {
        &self.welcome
    }
    fn send(&mut self, message: &ParentMessage) -> std::result::Result<(), ChannelError> {
        if let ParentMessage::Activate(request) = message {
            self.activation = request.activation_id;
            self.starts += 1;
            self.trigger = Some(request.trigger.clone());
        }
        Ok(())
    }
    fn recv(&mut self, _: Duration) -> std::result::Result<WorkerMessage, ChannelError> {
        Ok(WorkerMessage::Finished {
            activation_id: self.activation,
            result: self.result.take().expect("one activation"),
        })
    }
    fn receiver(&mut self) -> Box<dyn crate::channel::WorkerReceiver> {
        panic!("flow driver uses timed receives")
    }
    fn fixture_inline_recv(&self) -> bool {
        true
    }
    fn kill(&mut self) {}
}

fn drive(f: &Fixture, n: u64, preamble_error: Option<&str>, succeeds: bool) -> String {
    f.rt.admit_events(&[notice(n)]).unwrap();
    let id =
        f.rt.startable()
            .unwrap()
            .into_iter()
            .next()
            .expect("real event admitted")
            .0;
    if let Some(code) = preamble_error {
        f.reply(
            json!({"error":{"code":code,"message":"private event detail"}}),
            Settlement::Rejected,
        );
    } else {
        let mut body = reply();
        body["result"]["event_key"] = json!(notice(n).event_key);
        f.reply(body, Settlement::Fulfilled);
    }
    let mut worker = Worker::new(succeeds);
    let end = f.rt.activate(&id, &mut worker).unwrap();
    if preamble_error.is_some() {
        assert!(matches!(end, ActivationEnd::Failed { .. }), "{end:?}");
        assert_eq!(worker.starts, 0, "preamble failures never start script");
    } else {
        assert_eq!(worker.starts, 1);
        assert_eq!(
            f.rt.run(&id).unwrap().state,
            if succeeds {
                crate::RunState::Succeeded
            } else {
                crate::RunState::Failed
            }
        );
    }
    id
}
fn setup() -> Fixture {
    let f = Fixture::new(1000);
    f.approve("flow");
    // The approval creates attribution facts, which share the bus outbox.
    for event in f.rt.pending_bus_events(10).unwrap() {
        assert_eq!(event.name, "attribution_fact");
        f.rt.bus_event_published(&event).unwrap();
    }
    f
}
#[derive(Default)]
struct NoticeBus {
    sent: Vec<serde_json::Value>,
}
impl NoticeBus {
    fn drain(&mut self, f: &Fixture) {
        for event in f.rt.pending_bus_events(10).unwrap() {
            assert_eq!(event.name, "flow_owner_notice");
            let body: serde_json::Value = serde_json::from_str(&event.body).unwrap();
            assert_eq!(event.message_id, body["notice_id"]);
            f.rt.bus_event_published(&event).unwrap();
            self.sent.push(body);
        }
    }
}
fn failing_latched(f: &Fixture) -> bool {
    f.rt.store()
        .read(|c| {
            Ok(c.query_row(
        "SELECT failing_episode IS NOT NULL FROM flow_owner_notice_latches WHERE flow_id='flow'",
        [], |r| r.get(0),
    )?)
        })
        .unwrap()
}
pub(super) fn restart(f: &mut Fixture) {
    let mut scratch = Fixture::new(1000);
    std::mem::swap(&mut scratch.rt, &mut f.rt);
    drop(scratch);
    f.rt = Runtime::new(
        Arc::new(Store::open(f.path.join("basal.db"), Durability::throwaway()).unwrap()),
        f.source.clone(),
        Arc::new(f.catalog.clone()),
        Arc::new(crate::NoHooks),
        None,
        f.rt.config().clone(),
    )
    .expect("runtime startup");
}

#[test]
fn threshold_counts_real_preamble_failures() {
    let f = setup();
    let mut bus = NoticeBus::default();
    for n in 1..=3 {
        let id = drive(&f, n, Some("event_not_visible"), false);
        assert_eq!(
            f.rt.run(&id).unwrap().error_kind.as_deref(),
            Some("event_not_visible")
        );
        assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, n);
        bus.drain(&f);
        assert_eq!(bus.sent.len(), usize::from(n == 3));
    }
    let sent = bus.sent.remove(0);
    assert_eq!(sent["phase"], "preamble");
    assert_eq!(sent["consecutive_failures"], 3);
    assert_eq!(sent["error_kind"], "event_not_visible");
    assert_eq!(sent["notice_id"], "flow:1000:failing");
    assert!(!sent.to_string().contains("private"));
    assert!(f.rt.flow("flow").unwrap().unwrap().enabled);
}

#[test]
fn transient_body_deferrals_preserve_the_failure_streak_until_recovery() {
    let f = setup();
    let mut bus = NoticeBus::default();
    drive(&f, 1, Some("event_not_visible"), false);
    drive(&f, 2, Some("event_not_visible"), false);
    f.rt.admit_events(&[notice(3)]).unwrap();
    let id = f.rt.startable().unwrap()[0].0.clone();
    let mut worker = Worker::new(true);
    for code in [
        "flow_audience_unavailable",
        "store_failure",
        "module_warming",
    ] {
        f.reply(json!({"error":{"code":code}}), Settlement::Rejected);
        assert_eq!(
            f.rt.activate(&id, &mut worker).unwrap(),
            ActivationEnd::Requeued
        );
        assert_eq!(f.rt.run(&id).unwrap().state, crate::RunState::Pending);
        assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 2);
        assert!(!failing_latched(&f));
        bus.drain(&f);
        assert!(bus.sent.is_empty());
        assert_eq!(worker.starts, 0);
        let retry_at = f.rt.saved_event_body(&id).unwrap().unwrap().2.unwrap();
        f.rt.config.clock.set(retry_at);
    }
    let mut body = reply();
    body["result"]["event_key"] = json!(notice(3).event_key);
    f.reply(body, Settlement::Fulfilled);
    assert!(matches!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(worker.starts, 1);
    let trigger: serde_json::Value =
        serde_json::from_str(worker.trigger.unwrap().as_str()).unwrap();
    assert_eq!(trigger["event"]["body"], json!({"changed":true}));
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 0);
    bus.drain(&f);
    assert!(bus.sent.is_empty());
}

#[test]
fn deferred_body_expiry_counts_one_failure_with_the_provider_code_after_restart() {
    for enforce in [false, true] {
        let mut f = setup();
        let mut bus = NoticeBus::default();
        drive(&f, 1, Some("event_not_visible"), false);
        drive(&f, 2, Some("event_not_visible"), false);
        f.rt.admit_events(&[notice(3)]).unwrap();
        let id = f.rt.startable().unwrap()[0].0.clone();
        let mut worker = Worker::new(true);
        f.reply(
            json!({"error":{"code":"flow_audience_unavailable"}}),
            Settlement::Rejected,
        );
        assert_eq!(
            f.rt.activate(&id, &mut worker).unwrap(),
            ActivationEnd::Requeued
        );
        let deadline = f.rt.run(&id).unwrap().deadline_at.unwrap();
        assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 2);
        assert!(!failing_latched(&f));
        bus.drain(&f);
        assert!(bus.sent.is_empty());
        restart(&mut f);
        f.rt.config.clock.set(deadline);
        if enforce {
            assert_eq!(f.rt.enforce_deadlines().unwrap(), vec![id.clone()]);
        } else {
            assert_eq!(
                f.rt.activate(&id, &mut worker).unwrap(),
                ActivationEnd::NotRunnable {
                    state: crate::RunState::Failed
                }
            );
        }
        assert_eq!(
            f.rt.run(&id).unwrap().error_kind.as_deref(),
            Some("flow_audience_unavailable")
        );
        assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 3);
        assert!(failing_latched(&f));
        assert_eq!(worker.starts, 0);
        bus.drain(&f);
        let sent = bus.sent;
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["error_kind"], "flow_audience_unavailable");
        assert_eq!(sent[0]["consecutive_failures"], 3);
        assert!(f.rt.enforce_deadlines().unwrap().is_empty());
        assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 3);
    }
}

#[test]
fn once_per_episode_survives_delivery_and_restart() {
    let mut f = setup();
    let mut bus = NoticeBus::default();
    for n in 1..=10 {
        drive(&f, n, Some("event_not_visible"), false);
        bus.drain(&f);
        if n == 5 {
            restart(&mut f);
        }
    }
    assert_eq!(bus.sent.len(), 1);
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 10);
}
#[test]
fn recovery_rearms_a_new_episode() {
    let f = setup();
    let mut bus = NoticeBus::default();
    for n in 1..=3 {
        drive(&f, n, Some("event_not_visible"), false);
        bus.drain(&f);
    }
    let recovered = drive(&f, 4, None, true);
    bus.drain(&f);
    drive(&f, 5, None, true);
    bus.drain(&f);
    for n in 6..=8 {
        drive(&f, n, Some("event_not_visible"), false);
        bus.drain(&f);
    }
    let sent = bus.sent;
    assert_eq!(sent.len(), 3);
    assert_eq!(sent[1]["kind"], "recovered");
    assert_eq!(sent[1]["run_id"], recovered);
    assert!(sent[1]["error_kind"].is_null());
    assert!(sent[1]["phase"].is_null());
    assert_eq!(sent[1]["notice_id"], "flow:1000:recovered");
    assert_eq!(sent[2]["notice_id"], "flow:1001:failing");
}
#[test]
fn a_notice_id_is_not_used_again_after_an_older_store_was_put_back() {
    let f = setup();
    let mut bus = NoticeBus::default();
    for n in 1..=3 {
        drive(&f, n, Some("event_not_visible"), false);
    }
    drive(&f, 4, None, true);
    bus.drain(&f);
    bus.drain(&f);
    assert_eq!(bus.sent.len(), 2);
    // The older copy of the store has no episode yet.
    f.rt.store()
        .write(|tx| {
            tx.execute("UPDATE flow_owner_notice_latches SET episode=0", [])?;
            Ok(())
        })
        .unwrap();
    f.rt.config().clock.advance(5);
    for n in 5..=7 {
        drive(&f, n, Some("event_not_visible"), false);
    }
    bus.drain(&f);
    assert_eq!(bus.sent[2]["kind"], "failing");
    assert_eq!(bus.sent[2]["notice_id"], "flow:1005:failing");
}
#[test]
fn interleaved_success_and_exempt_refusals_do_not_alert() {
    let f = setup();
    let mut bus = NoticeBus::default();
    drive(&f, 1, Some("event_not_visible"), false);
    drive(&f, 2, Some("event_not_visible"), false);
    drive(&f, 3, None, true);
    for (n, kind) in [
        (4, "readiness_rejection"),
        (5, "agent_retired"),
        (6, "version_revoked"),
    ] {
        drive(&f, n, Some(kind), false);
    }
    drive(&f, 7, Some("event_not_visible"), false);
    drive(&f, 8, Some("event_not_visible"), false);
    bus.drain(&f);
    assert!(bus.sent.is_empty());
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 2);
}
#[test]
fn script_failures_use_the_same_health_streak() {
    let f = setup();
    let mut bus = NoticeBus::default();
    for n in 1..=3 {
        drive(&f, n, None, false);
    }
    bus.drain(&f);
    assert_eq!(bus.sent[0]["phase"], "script");
    assert_eq!(bus.sent[0]["error_kind"], "script");
}

#[test]
fn bus_retry_preserves_notice_and_blocks_only_the_same_flow_until_acknowledged() {
    let mut f = setup();
    for n in 1..=3 {
        drive(&f, n, Some("event_not_visible"), false);
    }
    let first = f.rt.pending_bus_events(10).unwrap().remove(0);
    assert_eq!(first.message_id, "flow:1000:failing");
    f.rt.bus_event_retry(&first).unwrap();
    drive(&f, 4, None, true);
    assert!(f.rt.uninstall_flow("flow").unwrap());
    let other = json!({"flow_id":"other","notice_id":"other:1:failing"}).to_string();
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO outbox(at,kind,flow_id,body) VALUES(1000,'flow.owner_notice','other',?1)",
                [other],
            )?;
            Ok(())
        })
        .unwrap();
    restart(&mut f);

    // The version-change publisher is independent of owner notice retries.
    for version_event in f.rt.pending_version_events(10).unwrap() {
        f.rt.claim_check_event_published(&version_event).unwrap();
    }
    let mut bus = NoticeBus::default();
    bus.drain(&f);
    assert_eq!(bus.sent.len(), 1, "only the other flow can publish now");
    assert_eq!(bus.sent[0]["notice_id"], "other:1:failing");
    assert_eq!(f.rt.next_bus_event_at().unwrap(), Some(1250));
    f.rt.config().clock.set(1249);
    assert!(f.rt.pending_bus_events(10).unwrap().is_empty());
    f.rt.config().clock.set(1250);
    let retry = f.rt.pending_bus_events(10).unwrap();
    assert_eq!(
        retry.len(),
        1,
        "recovery must wait for the failing notice's ack"
    );
    assert_eq!(retry[0].seq, first.seq);
    assert_eq!(retry[0].message_id, first.message_id);
    assert_eq!(
        retry[0].body, first.body,
        "a retry preserves every payload byte"
    );
    bus.drain(&f);
    bus.drain(&f);
    bus.drain(&f);
    assert_eq!(bus.sent.len(), 3);
    assert_eq!(bus.sent[1]["notice_id"], "flow:1000:failing");
    assert_eq!(bus.sent[2]["notice_id"], "flow:1000:recovered");
    assert!(f.rt.pending_bus_events(10).unwrap().is_empty());
    assert_eq!(f.rt.next_bus_event_at().unwrap(), None);
}

#[test]
fn restart_between_enqueue_and_send_keeps_the_notice() {
    let mut f = setup();
    let mut bus = NoticeBus::default();
    for n in 1..=3 {
        drive(&f, n, Some("event_not_visible"), false);
    }
    assert!(bus.sent.is_empty());
    restart(&mut f);
    bus.drain(&f);
    bus.drain(&f);
    assert_eq!(bus.sent.len(), 1);
}

#[test]
fn restart_uses_bus_state_regardless_of_legacy_call_backoff() {
    let mut f = setup();
    for n in 1..=3 {
        drive(&f, n, Some("event_not_visible"), false);
    }
    let mut bus = NoticeBus::default();
    bus.drain(&f);
    drive(&f, 4, None, true);
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE outbox SET attempts=22,retry_at=100000,failure_code='transport' \
                 WHERE kind='flow.owner_notice'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    restart(&mut f);

    assert_eq!(f.rt.outbox().unwrap().len(), 1);
    bus.drain(&f);
    bus.drain(&f);
    assert_eq!(bus.sent.len(), 2);
    assert_eq!(bus.sent[0]["notice_id"], "flow:1000:failing");
    assert_eq!(bus.sent[1]["notice_id"], "flow:1000:recovered");
    assert!(f.rt.outbox().unwrap().is_empty());
}
#[test]
fn rate_breaker_enqueues_one_independent_auto_disable() {
    let mut f = setup();
    let mut bus = NoticeBus::default();
    Arc::make_mut(&mut f.rt.config).rate = crate::RateLimits {
        max_runs: 1,
        saturated_windows_to_disable: 1,
        ..Default::default()
    };
    drive(&f, 1, Some("event_not_visible"), false);
    // Only triggers without a queue to wait in trip the breaker at once.
    for id in ["manual-1", "manual-2"] {
        f.rt.admit_trigger("flow", id, JsonText::null()).unwrap();
    }
    bus.drain(&f);
    assert_eq!(bus.sent.len(), 1);
    assert_eq!(bus.sent[0]["kind"], "auto_disabled");
    assert!(bus.sent[0]["phase"].is_null());
    assert_eq!(f.rt.decision_cards().unwrap().len(), 1);
}

#[test]
fn auto_disabled_notice_carries_the_latest_admitted_run_id() {
    let mut f = setup();
    let mut bus = NoticeBus::default();
    Arc::make_mut(&mut f.rt.config).rate = crate::RateLimits {
        max_runs: 2,
        saturated_windows_to_disable: 1,
        ..Default::default()
    };
    drive(&f, 1, Some("event_not_visible"), false);
    let latest = drive(&f, 2, None, true);
    f.rt.admit_trigger("flow", "manual", JsonText::null())
        .unwrap();
    bus.drain(&f);
    assert_eq!(bus.sent.len(), 1);
    assert_eq!(bus.sent[0]["kind"], "auto_disabled");
    assert_eq!(bus.sent[0]["run_id"], latest);
}

#[test]
fn auto_disabled_without_an_admitted_run_is_not_enqueued() {
    let f = setup();
    let logs = CapturedLogs::default();
    f.rt.store()
        .write(|tx| crate::owner_notice::auto_disabled_committed(tx, "flow", 1000))
        .unwrap();
    assert!(f.rt.outbox().unwrap().is_empty());
    assert!(
        logs.0
            .lock()
            .unwrap()
            .iter()
            .any(|(level, fields)| *level == tracing::Level::WARN
                && fields.contains("run_missing")
                && fields.contains("flow_id=\"flow\""))
    );
}

#[test]
fn typed_rejection_deadline_is_exempt_at_the_real_driver_boundary() {
    use basal_host::flow_refusal::{FlowRefusal, RefusalReason};
    let f = setup();
    let mut bus = NoticeBus::default();
    for n in 1..=2 {
        drive(&f, n, Some("event_not_visible"), false);
    }
    f.rt.admit_events(&[notice(3)]).unwrap();
    let id = f.rt.startable().unwrap()[0].0.clone();
    let refusal = FlowRefusal::new(RefusalReason::NoFlowScope, "plexus", "events_get");
    let value = refusal.outcome().value;
    use crate::run_records::{Arrival, ArrivalDurability, Body, CallIdentity};
    f.rt.fixture_append(
        &id,
        Body::Issued(CallIdentity::new(
            basal_proto::HostCall {
                position: 0,
                kind: CallKind::Op {
                    module: "plexus".into(),
                    op: "events_get".into(),
                },
                args: JsonText::new("{}").unwrap(),
            },
            crate::StoredClass::Query,
        )),
    )
    .unwrap();
    f.rt.fixture_append(
        &id,
        Body::Arrived(Arrival {
            position: 0,
            arrival_seq: 0,
            outcome: "rejected".into(),
            settlement: Settlement::Rejected,
            value_hash: crate::ids::payload_hash(Settlement::Rejected, &value),
            value,
            handle: None,
            usage: None,
            cost_micros: None,
            kv_effect: None,
            durability: ArrivalDurability {
                refusal_committed: true,
                ..Default::default()
            },
        }),
    )
    .unwrap();
    f.rt.fixture_append(
        &id,
        Body::ScopeCut {
            deadline_exempt: true,
        },
    )
    .unwrap();
    f.reply(json!({"error":{"code":"deadline"}}), Settlement::Rejected);
    let mut worker = Worker::new(false);
    f.rt.activate(&id, &mut worker).unwrap();
    assert_eq!(worker.starts, 0);
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 2);
    bus.drain(&f);
    assert!(bus.sent.is_empty());
}

/// Installs `id` as `author` and approves version 1, clearing the attribution
/// facts that share the bus outbox so later drains see only owner notices.
fn approve_as(f: &Fixture, id: &str, author: &str) {
    let mut request = f.request(id);
    request.author = author.into();
    let installed = f.rt.install(&request).unwrap();
    f.rt.approve(id, 1, &installed.code_hash, "test-approved")
        .unwrap();
    for event in f.rt.pending_bus_events(10).unwrap() {
        assert_eq!(event.name, "attribution_fact");
        f.rt.bus_event_published(&event).unwrap();
    }
}

#[test]
fn failing_notice_names_the_agent_owner() {
    let f = Fixture::new(1000);
    approve_as(&f, "flow", "ALF");
    let mut bus = NoticeBus::default();
    for n in 1..=3 {
        drive(&f, n, Some("event_not_visible"), false);
        bus.drain(&f);
    }
    assert_eq!(bus.sent.len(), 1);
    assert_eq!(bus.sent[0]["kind"], "failing");
    assert_eq!(
        bus.sent[0]["owner"],
        json!({"kind": "agent", "agent_id": "ALF"})
    );
}

#[test]
fn failing_notice_names_the_operator_owner() {
    let f = Fixture::new(1000);
    approve_as(&f, "flow", "operator");
    let mut bus = NoticeBus::default();
    for n in 1..=3 {
        drive(&f, n, Some("event_not_visible"), false);
        bus.drain(&f);
    }
    assert_eq!(bus.sent.len(), 1);
    assert_eq!(bus.sent[0]["kind"], "failing");
    assert_eq!(bus.sent[0]["owner"], json!({"kind": "operator"}));
}

/// Starts an instance that runs on events alone for `owner`, and returns its id.
fn event_instance(f: &Fixture, owner: &str) -> String {
    f.catalog.add_named_agent(owner, "Owner");
    let mut request = f.request("watch");
    let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
    manifest["params"] = json!({"repo":{"type":"string","max_bytes":4096}});
    manifest["template"] = json!({"max_per_agent":10,"max_lifetime":"1d"});
    manifest["trigger"]["events"][0]["match"] = json!({"repo":"$params.repo"});
    request.manifest = manifest.to_string();
    f.rt.register_approved_package_fixture(&request.script, &request.manifest)
        .unwrap();
    let instance =
        f.rt.instantiate("watch", 1, owner, &json!({"repo":"owner/repo"}), "1h")
            .unwrap();
    for event in f.rt.pending_bus_events(10).unwrap() {
        assert_eq!(event.name, "attribution_fact");
        f.rt.bus_event_published(&event).unwrap();
    }
    instance["flow_id"].as_str().unwrap().to_owned()
}

/// The event that a failed run was started by doesn't come again, so an
/// instance that starts on events alone is told about its first failure.
#[test]
fn failing_notice_of_an_event_instance_comes_at_once_and_names_its_agent() {
    let f = Fixture::new(1000);
    let owner = "agent_47120287c700722b";
    let id = event_instance(&f, owner);
    // The instance runs for its agent, not the template's author: prefrontal
    // routes the health notice to this same stored owner.
    assert_eq!(
        f.rt.flow(&id).unwrap().unwrap().owner.as_deref(),
        Some(owner)
    );
    let mut bus = NoticeBus::default();
    for n in 1..=3 {
        drive(&f, n, Some("event_not_visible"), false);
        bus.drain(&f);
        assert_eq!(bus.sent.len(), 1, "one notice per episode");
    }
    assert_eq!(bus.sent[0]["kind"], "failing");
    assert_eq!(bus.sent[0]["consecutive_failures"], 1);
    assert_eq!(
        bus.sent[0]["owner"],
        json!({"kind": "agent", "agent_id": owner})
    );
    // After a success, the next failure is a new episode.
    drive(&f, 4, None, true);
    bus.drain(&f);
    drive(&f, 5, None, false);
    bus.drain(&f);
    assert_eq!(bus.sent.len(), 3);
    assert_eq!(bus.sent[1]["kind"], "recovered");
    assert_eq!(bus.sent[2]["kind"], "failing");
    assert_eq!(bus.sent[2]["consecutive_failures"], 1);
    // Something the run needed wasn't ready. That is no fault of the flow, but
    // its event is gone. A stop by the person is no loss.
    for (n, error) in [
        (6, None),
        (7, Some("readiness_rejection")),
        (8, None),
        (9, Some("version_revoked")),
    ] {
        drive(&f, n, error, error.is_none());
        bus.drain(&f);
    }
    assert_eq!(bus.sent.len(), 6);
    assert_eq!(bus.sent[4]["kind"], "failing");
    assert_eq!(bus.sent[4]["error_kind"], "readiness_rejection");
    assert_eq!(bus.sent[4]["consecutive_failures"], 1);
    assert_eq!(bus.sent[5]["kind"], "recovered");
}

/// A run once a day would need three days to fail three times in a row.
#[test]
fn a_second_failure_is_told_when_the_first_one_is_half_a_day_old() {
    let half_a_day = 12 * 60 * 60 * 1000;
    for (apart, told) in [(half_a_day - 1, false), (half_a_day, true)] {
        let f = setup();
        let mut bus = NoticeBus::default();
        drive(&f, 1, None, false);
        bus.drain(&f);
        assert!(bus.sent.is_empty());
        f.rt.config().clock.advance(apart);
        drive(&f, 2, None, false);
        bus.drain(&f);
        assert_eq!(bus.sent.len(), usize::from(told), "{apart}");
        assert_eq!(failing_latched(&f), told);
        if told {
            assert_eq!(bus.sent[0]["kind"], "failing");
            assert_eq!(bus.sent[0]["consecutive_failures"], 2);
            assert_eq!(bus.sent[0]["failing_since_ms"], 1000);
        }
        drive(&f, 3, None, false);
        bus.drain(&f);
        assert_eq!(bus.sent.len(), 1);
        assert_eq!(
            bus.sent[0]["consecutive_failures"],
            if told { 2 } else { 3 }
        );
    }
}

#[test]
fn failing_notice_without_a_stored_owner_omits_owner_and_still_finishes() {
    let f = Fixture::new(1000);
    approve_as(&f, "flow", "ALF");
    f.rt.store()
        .write(|tx| {
            tx.execute("UPDATE flows SET owner=NULL WHERE flow_id='flow'", [])?;
            Ok(())
        })
        .unwrap();
    let mut bus = NoticeBus::default();
    // The terminal commit must not fail for a routing hint: each run still
    // finishes, and the notice is enqueued without `owner` (not null) so
    // prefrontal falls back to its own install-table lookup as before.
    for n in 1..=3 {
        drive(&f, n, Some("event_not_visible"), false);
        bus.drain(&f);
    }
    assert_eq!(bus.sent.len(), 1);
    assert_eq!(bus.sent[0]["kind"], "failing");
    assert!(bus.sent[0].get("owner").is_none());
}

/// Agent Coordination says in its message whether the Fonso can wait for the
/// next run. An older one refuses a notice with a member that it doesn't know.
#[test]
fn a_failing_notice_says_whether_the_flow_runs_again_only_if_core_reads_it() {
    #[derive(Clone, Copy)]
    enum Starts {
        Hourly,
        OnEvents,
        InstanceOnEvents,
    }
    let failing = |readable: bool, starts: Starts| {
        let f = match starts {
            Starts::Hourly => hourly(),
            Starts::OnEvents => setup(),
            Starts::InstanceOnEvents => {
                let f = Fixture::new(1000);
                event_instance(&f, "agent_47120287c700722b");
                f
            }
        };
        f.source
            .reads_owner_cards
            .store(readable, Ordering::Relaxed);
        for n in 1..=3 {
            drive(&f, n, Some("event_not_visible"), false);
        }
        drive(&f, 4, None, true);
        let mut bus = NoticeBus::default();
        bus.drain(&f);
        bus.drain(&f);
        assert_eq!(bus.sent.len(), 2);
        assert_eq!(bus.sent[0]["kind"], "failing");
        assert_eq!(bus.sent[1]["kind"], "recovered");
        assert_eq!(bus.sent[1].get("repeats"), None);
        bus.sent[0].get("repeats").cloned()
    };
    assert_eq!(failing(true, Starts::Hourly), Some(json!(true)));
    assert_eq!(failing(true, Starts::InstanceOnEvents), Some(json!(false)));
    // Its next event may be about something else, so Basal says nothing.
    assert_eq!(failing(true, Starts::OnEvents), None);
    assert_eq!(failing(false, Starts::Hourly), None);
    assert_eq!(failing(false, Starts::InstanceOnEvents), None);
}

/// A flow that runs every hour and on the event of [`drive`].
fn hourly() -> Fixture {
    let f = Fixture::new(1000);
    let mut request = f.request("flow");
    let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
    manifest["trigger"]["schedule"] = json!({"interval":"1h"});
    request.manifest = manifest.to_string();
    let installed = f.rt.install(&request).unwrap();
    f.rt.approve("flow", 1, &installed.code_hash, "test-approved")
        .unwrap();
    for event in f.rt.pending_bus_events(10).unwrap() {
        assert_eq!(event.name, "attribution_fact");
        f.rt.bus_event_published(&event).unwrap();
    }
    f
}

#[test]
fn a_notice_does_not_promise_runs_of_a_flow_that_is_stopped_or_over() {
    let says = |f: &Fixture, run: &str, flow: &str, now: i64| {
        f.rt.store()
            .write(|tx| crate::owner_notice::goes_on(tx, run, flow, now))
            .unwrap()
    };
    let set = |f: &Fixture, change: &str| {
        f.rt.store()
            .write(|tx| {
                tx.execute(&format!("UPDATE flows SET {change}"), [])?;
                Ok(())
            })
            .unwrap();
    };
    let f = hourly();
    let run = drive(&f, 1, None, false);
    assert_eq!(says(&f, &run, "flow", 1000), Some(true));
    set(&f, "state='disabled',disabled_by='operator:operator'");
    assert_eq!(says(&f, &run, "flow", 1000), None);
    set(&f, "state='enabled',disabled_by=NULL,removed=1");
    assert_eq!(says(&f, &run, "flow", 1000), None);

    let f = Fixture::new(1000);
    let watch = event_instance(&f, "agent_47120287c700722b");
    let run = drive(&f, 1, None, false);
    let end = 1000 + 60 * 60 * 1000;
    assert_eq!(says(&f, &run, &watch, end - 1), Some(false));
    // Its event is gone, whatever becomes of the watch.
    assert_eq!(says(&f, &run, &watch, end), Some(false));
}

/// After its message, a watch still tidies up, and a module that is away can hold
/// that up until the deadline. The Fonso has what it waited for.
#[test]
fn a_one_time_run_that_delivered_its_message_is_not_told_as_failed() {
    use crate::run_records::{Arrival, ArrivalDurability, Body, CallIdentity};
    let stored = json!({"disposition":"stored","fire_id":"wf_1","replayed":false});
    for (action, settlement, reply, told) in [
        ("wake", Settlement::Fulfilled, stored.clone(), false),
        ("piggyback", Settlement::Fulfilled, stored.clone(), true),
        (
            "wake",
            Settlement::Fulfilled,
            json!({"disposition":"episode_ended","fire_id":null,"replayed":false}),
            true,
        ),
        ("wake", Settlement::Rejected, json!({"code":"quota"}), true),
    ] {
        let f = Fixture::new(1000);
        let owner = "agent_47120287c700722b";
        let watch = event_instance(&f, owner);
        f.rt.admit_events(&[notice(1)]).unwrap();
        let id = f.rt.startable().unwrap()[0].0.clone();
        let args = json!({"agent":owner,"item":{"title":"Merged"},"action":action});
        f.rt.fixture_append(
            &id,
            Body::Issued(CallIdentity::new(
                basal_proto::HostCall {
                    position: 0,
                    kind: CallKind::Primitive(basal_proto::Primitive::SinkDigest),
                    args: JsonText::new(args.to_string()).unwrap(),
                },
                crate::StoredClass::KeyedMutation,
            )),
        )
        .unwrap();
        let value = JsonText::new(reply.to_string()).unwrap();
        f.rt.fixture_append(
            &id,
            Body::Arrived(Arrival {
                position: 0,
                arrival_seq: 0,
                outcome: match settlement {
                    Settlement::Fulfilled => "fulfilled",
                    Settlement::Rejected => "rejected",
                }
                .into(),
                settlement,
                value_hash: crate::ids::payload_hash(settlement, &value),
                value,
                handle: None,
                usage: None,
                cost_micros: None,
                kv_effect: None,
                durability: ArrivalDurability::default(),
            }),
        )
        .unwrap();
        f.reply(json!({"error":{"code":"deadline"}}), Settlement::Rejected);
        f.rt.activate(&id, &mut Worker::new(false)).unwrap();

        let run = f.rt.run(&id).unwrap();
        assert_eq!(run.state, crate::RunState::Failed);
        assert_eq!(run.error_kind.as_deref(), Some("deadline"));
        let mut bus = NoticeBus::default();
        bus.drain(&f);
        assert_eq!(bus.sent.len(), usize::from(told), "{action} {reply}");
        // The next failure is told all the same.
        if !told {
            drive(&f, 2, None, false);
            bus.drain(&f);
            assert_eq!(bus.sent.len(), 1);
            assert_eq!(bus.sent[0]["flow_id"], watch.as_str());
        }
    }
}

/// Fails the run of event `n` with the refusal of a call that the script made.
/// Without `passed_on`, the script caught it and failed with an error of its own.
fn fail_after_refusal(f: &Fixture, n: u64, kind: &CallKind, refusal: &str, passed_on: bool) {
    use crate::run_records::{Arrival, ArrivalDurability, Body, CallIdentity};
    f.rt.admit_events(&[notice(n)]).unwrap();
    let id = f.rt.startable().unwrap()[0].0.clone();
    let call = basal_proto::HostCall {
        position: 0,
        kind: kind.clone(),
        args: JsonText::new("{}").unwrap(),
    };
    let identity = CallIdentity::new(call, crate::StoredClass::Query);
    f.rt.fixture_append(&id, Body::Issued(identity)).unwrap();
    let value = JsonText::new(refusal).unwrap();
    let arrival = Arrival {
        position: 0,
        arrival_seq: 0,
        outcome: "rejected".into(),
        settlement: Settlement::Rejected,
        value_hash: crate::ids::payload_hash(Settlement::Rejected, &value),
        value,
        handle: None,
        usage: None,
        cost_micros: None,
        kv_effect: None,
        durability: ArrivalDurability::default(),
    };
    f.rt.fixture_append(&id, Body::Arrived(arrival)).unwrap();
    let mut body = reply();
    body["result"]["event_key"] = json!(notice(n).event_key);
    f.reply(body, Settlement::Fulfilled);
    let mut worker = Worker::new(false);
    if passed_on {
        worker.result = Some(ActivationResult::Failed(
            basal_proto::Failure::ScriptHostRejection {
                position: 0,
                message: "private detail must not leave basal".into(),
            },
        ));
    }
    f.rt.activate(&id, &mut worker).unwrap();
    assert_eq!(worker.starts, 1);
    // Only the notice names the refusal.
    let run = f.rt.run(&id).unwrap();
    assert_eq!(run.state, crate::RunState::Failed);
    assert_eq!(run.error_kind.as_deref(), Some("script"));
}

/// `script` alone sends a Fonso looking for a mistake in a script that is right.
#[test]
fn a_failing_notice_names_the_refusal_that_the_script_passed_on() {
    let op = |module: &str| CallKind::Op {
        module: module.into(),
        op: "github_read".into(),
    };
    let refused = |code: &str| json!({"code":code,"message":"private text"}).to_string();
    let longest = "a".repeat(128 - "script:plexus.".len());
    let longest_told = format!("script:plexus.{longest}");
    for (kind, refusal, passed_on, told) in [
        (
            op("plexus"),
            refused("sign_in_needed"),
            true,
            "script:plexus.sign_in_needed",
        ),
        (
            CallKind::OpFor {
                module: "magic-context".into(),
                op: "remember".into(),
            },
            refused("quota_2"),
            true,
            "script:magic-context.quota_2",
        ),
        (op("plexus"), refused(&longest), true, longest_told.as_str()),
        (
            op("plexus"),
            refused(&format!("{longest}a")),
            true,
            "script",
        ),
        (op("plexus"), refused("No such key: Bob"), true, "script"),
        (op("plexus"), refused(""), true, "script"),
        (
            op("plexus"),
            json!({"message":"x"}).to_string(),
            true,
            "script",
        ),
        (
            CallKind::Primitive(basal_proto::Primitive::NetFetch),
            refused("timeout"),
            true,
            "script",
        ),
        (op("plexus"), refused("sign_in_needed"), false, "script"),
    ] {
        let f = setup();
        for n in 1..=3 {
            fail_after_refusal(&f, n, &kind, &refusal, passed_on);
        }
        let mut bus = NoticeBus::default();
        bus.drain(&f);
        assert_eq!(bus.sent.len(), 1);
        assert_eq!(bus.sent[0]["error_kind"], told, "{refusal}");
        assert_eq!(bus.sent[0]["phase"], "script");
        assert!(!bus.sent[0].to_string().contains("private"));
    }
}
