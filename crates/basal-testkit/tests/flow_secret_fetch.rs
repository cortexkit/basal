use basal_core::{ActivationEnd, Clock, Config, InstallGate, NoHooks, RunState, Runtime, Store};
use basal_host::builtins::net::NoProxy;
use basal_host::builtins::{BuiltinConfig, BuiltinHost, NetConfig, StaticResolver};
use basal_host::transport::WireError;
use basal_host::{CallClass, CallRequest, Dispatched, Host, TransportError};
use basal_proto::{CallKind, JsonText, Settlement};
use basal_testkit::harness::World;
use basal_testkit::https::{Reply, TestServer};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const FLOW: &str = "secret-fetch";

struct Vault(Mutex<VecDeque<Value>>);

impl Host for Vault {
    fn secret_use(&self, _: &CallRequest, _: &str, _: Value) -> Result<Value, WireError> {
        let envelope = self.0.lock().unwrap().pop_front().expect("vault reply");
        // The management transport has already removed the outer envelope.
        Ok(envelope.get("result").expect("management result").clone())
    }

    fn classify(&self, _: &CallKind) -> CallClass {
        CallClass::Query
    }

    fn dispatch(&self, _: &CallRequest) -> Result<Dispatched, TransportError> {
        panic!("the vault fixture only serves secret.use")
    }

    fn now_ms(&self) -> f64 {
        0.0
    }

    fn random(&self) -> f64 {
        0.5
    }

    fn attach(&self, _: Arc<dyn basal_host::CompletionSink>) {}
}

struct Fixture {
    rt: Runtime,
    run: String,
    vault: Arc<Vault>,
    server: TestServer,
    world: World,
}

impl Fixture {
    fn new(replies: impl IntoIterator<Item = Value>) -> Self {
        Self::with_script(
            replies,
            r#"
            try {
                const out = await net.fetch('https://api.test/resource', {method: 'POST', secret: 'key'});
                return {status: out.status, body: out.body};
            } catch (error) {
                return {code: error.code, dataCode: error.data.code, message: error.message};
            }
        "#,
        )
    }

    fn with_script(replies: impl IntoIterator<Item = Value>, script: &str) -> Self {
        let world = World::new(FLOW);
        let server = TestServer::start(|_| {
            BTreeMap::from([("/resource".into(), Reply::text(200, "resource body"))])
        });
        let vault = Arc::new(Vault(Mutex::new(replies.into_iter().collect())));
        let host = BuiltinHost::new(BuiltinConfig {
            net: NetConfig {
                resolver: Arc::new(StaticResolver(BTreeMap::from([(
                    "api.test".into(),
                    vec![server.addr()],
                )]))),
                trust_anchors: Some(vec![server.trust_der()]),
                private_hosts: ["api.test".into()].into_iter().collect(),
                proxies: Arc::new(NoProxy),
                ..Default::default()
            },
        })
        .with_secret_host(vault.clone());
        let rt = Runtime::new(
            Arc::new(Store::open(world.store_path(), world.durability).unwrap()),
            Arc::new(host),
            Arc::new(world.catalog.clone()),
            Arc::new(NoHooks),
            Some(world.source.clone()),
            Config {
                clock: Clock::manual(1_000),
                install_gate: InstallGate::Off,
                deferral_retry: Duration::from_millis(100),
                auto_resume: false,
                ..Config::default()
            },
        )
        .unwrap();
        rt.retain_detail_for_test().unwrap();
        world
            .spec_with(
                &rt,
                script,
                &json!({
                    "id": FLOW,
                    "explanation": "Exercise the vault's response to a secret fetch.",
                    "purpose": "Check secret fetch refusal handling.",
                    "trigger": {"schedule":{"interval":"1h"}},
                    "net": {"fetch":[{"host":"api.test","methods":["POST"]}]},
                    "secrets": [{"name":"key","target":{"scheme":"https","host":"api.test","path":"/resource"},"methods":["POST"]}]
                }),
            )
            .unwrap();
        let run = rt
            .admit_trigger(FLOW, "one", JsonText::null())
            .unwrap()
            .run_id()
            .unwrap()
            .to_owned();
        Self {
            rt,
            run,
            vault,
            server,
            world,
        }
    }

    fn activate(&self) -> ActivationEnd {
        let end = self
            .rt
            .activate(&self.run, &mut self.world.source.spawn().unwrap())
            .unwrap();
        self.rt.quiesce();
        end
    }

    fn result(&self) -> Value {
        let run = self.rt.run(&self.run).unwrap();
        assert_eq!(run.state, RunState::Succeeded, "{run:?}");
        serde_json::from_str(run.result.unwrap().as_str()).unwrap()
    }

    fn admit(&mut self, trigger: &str) {
        self.run = self
            .rt
            .admit_trigger(FLOW, trigger, JsonText::null())
            .unwrap()
            .run_id()
            .unwrap()
            .to_owned();
    }

    /// The owner notices since the last call, sent as the module's publisher does.
    fn owner_notices(&self) -> Vec<Value> {
        let mut notices = Vec::new();
        loop {
            let events = self.rt.pending_bus_events(10).unwrap();
            if events.is_empty() {
                return notices;
            }
            for event in events {
                if event.name == "flow_owner_notice" {
                    notices.push(serde_json::from_str(&event.body).unwrap());
                }
                self.rt.bus_event_published(&event).unwrap();
            }
        }
    }
}

const KEY_REPLACED: &str = "The saved key was replaced. If you want to restore access for a Fonso-written automation, submit a higher version for approval rather than resubmitting the same version.";

fn refused(code: &str) -> Value {
    json!({"result":{"error":{"code":code,"class":"permanent"}}})
}

#[test]
fn saved_key_refusals_are_told_after_the_first_failed_run_and_once_until_it_works_again() {
    let mut f = Fixture::with_script(
        [
            refused("credential_replaced"),
            refused("credential_replaced"),
            released_key(),
            refused("not_found"),
        ],
        "return (await net.fetch('https://api.test/resource', {method: 'POST', secret: 'key'})).status;",
    );
    f.activate();
    let run = f.rt.run(&f.run).unwrap();
    assert_eq!(run.state, RunState::Failed, "{run:?}");
    let detail = run.error_detail.unwrap();
    assert!(detail.contains(KEY_REPLACED), "{detail}");
    let notices = f.owner_notices();
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert_eq!(notices[0]["kind"], "failing");
    assert_eq!(notices[0]["error_kind"], "credential_replaced");
    assert_eq!(notices[0]["consecutive_failures"], 1);
    assert_eq!(notices[0]["phase"], "script");
    assert_eq!(notices[0]["run_id"], f.run);

    f.admit("two");
    f.activate();
    assert_eq!(f.rt.run(&f.run).unwrap().state, RunState::Failed);
    assert_eq!(f.owner_notices(), Vec::<Value>::new());

    f.admit("three");
    f.activate();
    assert_eq!(f.rt.run(&f.run).unwrap().state, RunState::Succeeded);
    let notices = f.owner_notices();
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert_eq!(notices[0]["kind"], "recovered");

    f.admit("four");
    f.activate();
    let notices = f.owner_notices();
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert_eq!(notices[0]["error_kind"], "not_found");
}

#[test]
fn a_script_that_catches_a_replaced_saved_key_learns_what_to_do_and_only_the_log_tells_of_it() {
    let logs = basal_host::test_support::logs::CapturedLogs::all_threads();
    let f = Fixture::new([refused("credential_replaced")]);
    f.activate();
    assert_eq!(
        f.result(),
        json!({
            "code":"credential_replaced","dataCode":"credential_replaced","message":KEY_REPLACED
        })
    );
    assert_eq!(f.owner_notices(), Vec::<Value>::new());
    let warnings = logs
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, fields)| {
            fields.contains("a run succeeded although the automation could not use the saved key")
                && fields.contains("code=credential_replaced;")
        })
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    let (level, fields) = &warnings[0];
    assert_eq!(*level, tracing::Level::WARN);
    for part in [
        format!("flow_id={FLOW};"),
        "version=1;".into(),
        "code=credential_replaced;".into(),
    ] {
        assert!(fields.contains(&part), "{fields}");
    }
}

#[test]
fn not_found_does_not_imply_the_saved_key_was_deleted_or_replaced() {
    let logs = basal_host::test_support::logs::CapturedLogs::all_threads();
    let f = Fixture::new([refused("not_found")]);
    f.activate();
    assert_eq!(
        f.result(),
        json!({
            "code":"not_found","dataCode":"not_found",
            "message":"The automation could not use the saved key for this request. Check the request and its permission. If you want to restore access for a Fonso-written automation, submit a higher version for approval rather than resubmitting the same version."
        })
    );
    assert!(f.owner_notices().is_empty());
    let run_tag = format!("run_id={};", f.run);
    let captured = logs.0.lock().unwrap();
    let warnings: Vec<_> = captured
        .iter()
        .filter(|(level, fields)| {
            *level == tracing::Level::WARN
                && fields.contains(&run_tag)
                && fields.contains("code=not_found;")
        })
        .collect();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    let (_, fields) = warnings[0];
    assert!(
        fields.contains("a run succeeded although the automation could not use the saved key for a request; check the request and its permission"),
        "{fields}"
    );
    assert!(
        !fields.contains("deleted") && !fields.contains("replaced"),
        "{fields}"
    );
}

#[test]
fn in_body_approval_required_reaches_the_script_without_retry() {
    let f = Fixture::new([json!({"result":{"error":{
        "code":"approval_required","class":"permanent","detail":{"note":"private vault detail"}
    }}})]);
    f.activate();
    assert_eq!(
        f.result(),
        json!({
            "code":"approval_required","dataCode":"approval_required","message":"secret use was refused"
        })
    );
    assert!(f.vault.0.lock().unwrap().is_empty());
    assert_eq!(f.server.connections(), 0);
    assert!(f.rt.fixture_deferral(&f.run, 0).is_err());
}

#[test]
fn in_body_store_error_defers_the_fetch_unsent() {
    let f = Fixture::new([json!({"result":{"error":{"code":"store_error"}}})]);
    assert_eq!(f.activate(), ActivationEnd::Suspended { awaited: vec![0] });
    let deferred = f.rt.fixture_deferral(&f.run, 0).unwrap();
    assert!(deferred.proven_unsent);
    assert!(deferred.refund_dispatch);
    assert_eq!(deferred.retry_not_before, 1_100);
    assert!(f.vault.0.lock().unwrap().is_empty());
    assert_eq!(f.server.connections(), 0);
}

/// A reply the vault's own handler gave to `secret.use` for a named key:
/// `reply_while_closed` before it had caught up with delayed permission
/// removals, `reply_after_drain` once it had.
fn recorded(reply: &str) -> Value {
    let samples: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/vault-grant-revocations-pending-v1-pretag/cases.json"
    ))
    .unwrap();
    let case = samples["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["case"] == "named-flow-key")
        .unwrap();
    assert_eq!(case["request"]["method"], "secret.use");
    case[reply].clone()
}

fn pending_revocations() -> Value {
    recorded("reply_while_closed")
}

fn released_key() -> Value {
    recorded("reply_after_drain")
}

#[test]
fn pending_grant_revocations_retry_then_deliver_the_only_fetch() {
    let f = Fixture::new([pending_revocations(), released_key()]);
    assert_eq!(f.activate(), ActivationEnd::Suspended { awaited: vec![0] });
    assert_eq!(f.server.connections(), 0);
    assert_eq!(f.vault.0.lock().unwrap().len(), 1);
    let deferred = f.rt.fixture_deferral(&f.run, 0).unwrap();
    assert!(deferred.proven_unsent && deferred.refund_dispatch);
    assert_eq!(deferred.retry_not_before, 1_100);

    f.rt.config().clock.set(deferred.retry_not_before);
    f.activate();
    assert_eq!(f.result(), json!({"status":200,"body":"resource body"}));
    let seen = f.server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(
        seen[0].header("authorization"),
        Some("Bearer fixture-not-a-secret")
    );
    assert!(f.vault.0.lock().unwrap().is_empty());
    assert_eq!(f.rt.run(&f.run).unwrap().error_kind, None);
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 0);
}

#[test]
fn pending_grant_revocations_settle_unsent_with_vault_code_at_deadline() {
    let f = Fixture::new([pending_revocations(), pending_revocations(), released_key()]);
    assert_eq!(f.activate(), ActivationEnd::Suspended { awaited: vec![0] });
    let deadline = f.rt.run(&f.run).unwrap().deadline_at.unwrap();
    f.rt.config().clock.set(deadline - 1);
    assert_eq!(f.activate(), ActivationEnd::Suspended { awaited: vec![0] });
    let deferred = f.rt.fixture_deferral(&f.run, 0).unwrap();
    assert!(deferred.proven_unsent && deferred.refund_dispatch);
    assert_eq!(deferred.retry_not_before, deadline);

    // The sweep leaves a run to its call while the dispatch is still leaving.
    f.rt.quiesce();
    f.rt.config().clock.set(deadline + 1);
    assert_eq!(
        f.rt.enforce_deadlines().unwrap().as_slice(),
        std::slice::from_ref(&f.run)
    );
    let run = f.rt.run(&f.run).unwrap();
    assert_eq!(run.state, RunState::Failed);
    assert_eq!(run.error_kind.as_deref(), Some("deadline"));
    let call = f.rt.fixture_call_state(&f.run, 0).unwrap();
    assert!(call.unknown.is_none() && call.delivery_order.is_none());
    let arrival = call.arrival.unwrap();
    assert_eq!(arrival.settlement, Settlement::Rejected);
    let result: Value = serde_json::from_str(arrival.value.as_str()).unwrap();
    assert_eq!(result["code"], "grant_revocations_pending");
    assert_eq!(f.vault.0.lock().unwrap().len(), 1);
    assert_eq!(f.server.connections(), 0);
}

#[test]
fn unknown_transient_vault_code_reaches_the_script_without_retry() {
    let f = Fixture::new([json!({"result":{"error":{
        "code":"future_vault_conflict","class":"transient"
    }}})]);
    f.activate();
    assert_eq!(f.result()["code"], "future_vault_conflict");
    assert!(f.vault.0.lock().unwrap().is_empty());
    assert_eq!(f.server.connections(), 0);
    assert!(f.rt.fixture_deferral(&f.run, 0).is_err());
}
