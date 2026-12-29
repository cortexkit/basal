use super::*;
use crate::model::StoredClass;
use crate::run_records::{Body, CallIdentity, Claim, Deferred, Intent, State};
use basal_host::flow_scope::{FlowScope, RegisteredScope};
use basal_host::{
    CallClass, Dispatched, MockCatalog, TransportError,
    flow_refusal::{FlowRefusal, RefusalReason},
};
use basal_proto::{CallKind, JsonText};
use rusqlite::params;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

type Probe = (String, Option<String>, String, String);

struct ProbeHost {
    refusal: Mutex<FlowRefusal>,
    probes: Mutex<Vec<Probe>>,
    yes: AtomicBool,
    configured: Mutex<Option<String>>,
    on_probe: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
}
impl Host for ProbeHost {
    fn classify(&self, _: &CallKind) -> CallClass {
        CallClass::Query
    }
    fn dispatch(&self, _: &CallRequest) -> std::result::Result<Dispatched, TransportError> {
        Err(TransportError::Refused(lock(&self.refusal).clone()))
    }
    fn grant_would_ask(
        &self,
        flow: &str,
        route: &str,
        agent: Option<&str>,
        provider: &str,
        grant: &str,
    ) -> std::result::Result<bool, TransportError> {
        assert_eq!(lock(&self.configured).as_deref(), Some(route));
        lock(&self.probes).push((
            flow.into(),
            agent.map(str::to_owned),
            provider.into(),
            grant.into(),
        ));
        if let Some(callback) = lock(&self.on_probe).take() {
            callback();
        }
        Ok(self.yes.load(Ordering::SeqCst))
    }
    fn configure_flow(&self, flow: &str, scope: Option<RegisteredScope>) {
        *lock(&self.configured) = scope.map(|_| flow.into());
    }
    fn flow_head_configured(&self, route: &str) -> bool {
        lock(&self.configured).as_deref() == Some(route)
    }
    fn now_ms(&self) -> f64 {
        0.0
    }
    fn random(&self) -> f64 {
        0.5
    }
    fn attach(&self, _: Arc<dyn CompletionSink>) {}
}
struct Fixture {
    rt: Runtime,
    host: Arc<ProbeHost>,
    dir: std::path::PathBuf,
}
fn manifest(version: u32, targets: Value) -> String {
    json!({"id":"flow","version":version,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"restoration test","trigger":{"events":[{"module":"mock","name":"changed","version":1}]},"status":targets}).to_string()
}
fn absence(grant: Value) -> FlowRefusal {
    let mut r = FlowRefusal::new(RefusalReason::ModuleGrantAbsent, "plexus", "github");
    r.detail = Some(
        json!({"grant":grant,"grant_label":"github: create_issue on cortexkit/basal","layer":"module","connection":"github","action":"create_issue","cause":"missing"}),
    );
    r
}
impl Fixture {
    fn new(owner: &str) -> Self {
        Self::with_catalog(owner, |catalog, _| catalog as Arc<dyn basal_host::Catalog>)
    }
    /// A fixture whose runtime reads agents through the catalog `wrap`
    /// builds from the standard one and the store's path.
    fn with_catalog(
        owner: &str,
        wrap: impl FnOnce(Arc<MockCatalog>, std::path::PathBuf) -> Arc<dyn basal_host::Catalog>,
    ) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "basal-grant-loss-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Arc::new(
            Store::open(dir.join("store.sqlite"), crate::Durability::throwaway()).unwrap(),
        );
        let hash = crate::ids::code_hash("return 1", &manifest(1, json!([])));
        store.write(|tx| {
            tx.execute("INSERT INTO flows(flow_id,owner,approved_version,created_at) VALUES ('flow',?1,1,0)",[owner])?;
            tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at) VALUES ('flow',1,?1,?2,'return 1',?3,'approval','approved',0)",params![hash.as_slice(),manifest(1,json!([])),owner])?;
            Ok(())
        }).unwrap();
        let host = Arc::new(ProbeHost {
            refusal: Mutex::new(absence(json!("g1.opaque"))),
            probes: Mutex::new(Vec::new()),
            yes: AtomicBool::new(false),
            configured: Mutex::new(None),
            on_probe: Mutex::new(None),
        });
        let catalog = Arc::new(MockCatalog::standard());
        catalog.add_agent("old-agent");
        catalog.add_agent("new-agent");
        catalog.add_named_agent("old-agent", "OLD");
        let catalog = wrap(catalog, dir.join("store.sqlite"));
        let rt = Runtime::new(
            store,
            host.clone(),
            catalog,
            Arc::new(crate::NoHooks),
            None,
            Config {
                clock: crate::Clock::manual(0),
                ..Config::default()
            },
        )
        .expect("runtime startup");
        *rt.shared.retention_next.lock().unwrap() = Some(3_600_000);
        let f = Self { rt, host, dir };
        f.configure_head(true);
        f
    }
    fn configure_head(&self, ready: bool) {
        self.host.configure_flow(&basal_host::flow_scope::flow_route_key("flow", 1), ready.then(|| RegisteredScope {
            selector: serde_json::from_value::<FlowScope>(json!({"owner":{"kind":"reserved","module_id":"basal"},"ref":"flow-scope","epoch":1})).unwrap(),
            targets:["plexus".into()].into_iter().collect(),
        }));
    }
    fn lose(&self, run: &str, refusal: FlowRefusal, args: Value) {
        self.lose_after(run, refusal, args, true);
    }
    fn lose_after(&self, run: &str, refusal: FlowRefusal, args: Value, prior_unsent: bool) {
        let class = if prior_unsent {
            StoredClass::Query
        } else {
            StoredClass::KeyedMutation
        };
        *lock(&self.host.refusal) = refusal;
        // These are previously admitted calls. This bookkeeping fixture does not
        // exercise the scheduler's single-flow activation-slot admission gate.
        let mut state = State::new(0);
        state.generation = 1;
        state.claim = Some(Claim {
            first_claim_ms: 0,
            deadline_at: 600000,
        });
        state.activation_count = 1;
        state.script_started = true;
        state.phase = "script".into();
        self.rt
            .fixture_run(run, "flow", 1, "return 1", &manifest(1, json!([])), state)
            .unwrap();
        let args = JsonText::new(args.to_string()).unwrap();
        let call = basal_proto::HostCall {
            position: 0,
            kind: CallKind::Op {
                module: "plexus".into(),
                op: "github".into(),
            },
            args: args.clone(),
        };
        self.rt
            .fixture_append(
                run,
                Body::Intent(Intent {
                    call: CallIdentity::new(call, class),
                    idempotency_key: Some(crate::ids::idempotency_key("flow", run, 0)),
                    frozen_request: args,
                    attempts: 1,
                    dispatch_count_window: Some(crate::run_records::DispatchCount {
                        window_start: 0,
                        count: 1,
                    }),
                    audit_at: 0,
                    reservation: None,
                }),
            )
            .unwrap();
        if prior_unsent {
            self.rt
                .fixture_append(
                    run,
                    Body::Deferred(Deferred {
                        position: 0,
                        retry_not_before: 0,
                        cause: "fixture intent was not sent".into(),
                        audit_at: 0,
                        proven_unsent: true,
                        refund_dispatch: true,
                        attempt: None,
                    }),
                )
                .unwrap();
        }
        self.rt.fixture_dispatch_pending(run).unwrap();
        self.rt.shared.staged_owners.lock().unwrap().remove(run);
        if !self.rt.fixture_control_failure(run).unwrap() {
            let state = self.rt.staged_snapshot(run).unwrap();
            if state
                .calls
                .values()
                .any(|c| c.deferred.is_some() && c.arrival.is_none())
            {
                let live = self
                    .rt
                    .store()
                    .read(|c| crate::run_store_sql::live(c, run))
                    .unwrap()
                    .unwrap();
                self.rt
                    .staged_driver(run)
                    .unwrap()
                    .owned(live, state.generation)
                    .unwrap()
                    .park(&[0])
                    .unwrap();
            }
        }
    }
    fn approve(&self, owner: &str, targets: Value) {
        let m = manifest(2, targets);
        let hash = crate::ids::code_hash("return 2", &m);
        self.rt.store().write(|tx| {
            tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at) VALUES ('flow',2,?1,?2,'return 2',?3,'validated',0)",params![hash.as_slice(),m,owner])?;
            Ok(())
        }).unwrap();
        self.rt.approve("flow", 2, &hash, "approval-2").unwrap();
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn grant_absence_disables_and_keeps_one_durable_subject() {
    let f = Fixture::new("old-agent");
    let mut refusal = absence(json!("g1.opaque"));
    refusal.reason = RefusalReason::AgentGrantAbsent;
    f.lose("run-1", refusal, json!({}));
    assert_eq!(
        f.rt.flow("flow")
            .unwrap()
            .unwrap()
            .disabled_reason
            .as_deref(),
        Some("grant_lost")
    );
    assert_eq!(
        f.rt.calls("run-1").unwrap()[0].dispatch,
        crate::DispatchState::Deferred
    );
    assert_eq!(f.rt.grant_losses().unwrap().len(), 1);
    f.lose("run-2", absence(json!("g1.opaque")), json!({}));
    let subjects = f.rt.grant_losses().unwrap();
    assert_eq!(subjects.len(), 1);
    assert_eq!(subjects[0].run_id, "run-2");
    assert_eq!(subjects[0].revision, 2);
    assert_eq!(subjects[0].grant, "g1.opaque");
    let cards = f.rt.decision_cards().unwrap();
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0].kind, basal_host::DecisionKind::GrantLost);
    assert_eq!(cards[0].run_id.as_deref(), Some("run-2"));
    assert_eq!(cards[0].revision, 2);
}

/// A run goes on under its own version after an update. What it is refused then
/// says nothing about the version that serves now.
#[test]
fn a_refusal_of_a_replaced_version_ends_its_wait_and_leaves_the_new_one_alone() {
    let refused = |f: &Fixture| {
        f.rt.staged_snapshot("run").unwrap().calls[&0]
            .arrival
            .as_ref()
            .map(|arrival| arrival.settlement)
    };
    for update_first in [false, true] {
        for stopped in [false, true] {
            let f = Fixture::new("old-agent");
            let stop = || {
                if stopped {
                    f.rt.disable_flow("flow", &crate::Actor::Operator("op".into()), "manual stop")
                        .unwrap();
                }
            };
            if update_first {
                f.approve("old-agent", json!([]));
                stop();
                f.lose("run", absence(json!("g1.opaque")), json!({}));
            } else {
                f.lose("run", absence(json!("g1.opaque")), json!({}));
                assert_eq!(refused(&f), None, "the serving version's call waits");
                assert!(!f.rt.flow("flow").unwrap().unwrap().enabled);
                f.approve("old-agent", json!([]));
                // The new version ends the wait, and the old call is sent again.
                f.rt.startable().unwrap();
                stop();
                f.rt.fixture_dispatch_pending("run").unwrap();
            }
            assert_eq!(refused(&f), Some(basal_proto::Settlement::Rejected));

            f.rt.poll_lost_grants().unwrap();
            let flow = f.rt.flow("flow").unwrap().unwrap();
            assert_eq!(flow.approved_version, Some(2));
            assert_eq!(flow.enabled, !stopped, "update_first={update_first}");
            assert_eq!(
                flow.disabled_by.as_deref(),
                stopped.then_some("operator:op")
            );
            assert!(
                f.rt.grant_losses()
                    .unwrap()
                    .iter()
                    .all(|loss| loss.state == "cleared")
            );
            assert!(f.rt.decisions_due().unwrap().is_empty());
            assert_eq!(
                f.rt.decision_cards().unwrap().len(),
                usize::from(!update_first),
                "only the refusal under the serving version raised a card"
            );
        }
    }
}

#[test]
fn structured_grants_have_stable_keys_and_oversized_grants_are_not_echoed() {
    let f = Fixture::new("old-agent");
    f.lose(
        "run-1",
        absence(serde_json::from_str(r#"{"z":3,"a":{"y":2,"x":1}}"#).unwrap()),
        json!({}),
    );
    f.lose(
        "run-2",
        absence(serde_json::from_str(r#"{"a":{"x":1,"y":2},"z":3}"#).unwrap()),
        json!({}),
    );
    let losses = f.rt.grant_losses().unwrap();
    assert_eq!(losses.len(), 1);
    assert_eq!(losses[0].grant, r#"{"a":{"x":1,"y":2},"z":3}"#);
    assert_eq!(losses[0].revision, 2);
    let oversized = "x".repeat(4097);
    f.lose("run-3", absence(json!(oversized)), json!({}));
    let losses = f.rt.grant_losses().unwrap();
    let hashed = losses.iter().find(|g| !g.echoable).unwrap();
    assert_eq!(
        hashed.grant,
        blake3::hash(oversized.as_bytes()).to_hex().to_string()
    );
    assert!(!f.rt.flow("flow").unwrap().unwrap().enabled);
    assert_eq!(
        f.rt.decision_cards().unwrap().len(),
        1,
        "only the smaller structured grant has a card"
    );
    f.rt.poll_lost_grants().unwrap();
    assert_eq!(
        lock(&f.host.probes).len(),
        1,
        "a hashed fallback is not a provider reference"
    );
}

#[test]
fn grant_polling_uses_injected_backoff_and_requires_registered_scope() {
    let f = Fixture::new("old-agent");
    f.lose("run", absence(json!("g1.opaque")), json!({}));
    assert_eq!(f.rt.next_wake_at(None).unwrap(), Some(0));
    f.configure_head(false);
    assert_eq!(f.rt.poll_lost_grants().unwrap(), 1);
    assert!(lock(&f.host.probes).is_empty());
    assert_eq!(f.rt.next_wake_at(None).unwrap(), Some(1000));
    assert_eq!(f.rt.poll_lost_grants().unwrap(), 0);
    f.configure_head(true);
    f.rt.config.clock.set(1000);
    assert_eq!(f.rt.poll_lost_grants().unwrap(), 1);
    assert_eq!(f.rt.grant_losses().unwrap()[0].next_poll_at_ms, 3000);
    assert_eq!(
        lock(&f.host.probes)[0],
        (
            "flow".into(),
            Some("old-agent".into()),
            "plexus".into(),
            "g1.opaque".into()
        )
    );
    for _ in 0..10 {
        let at = f.rt.grant_losses().unwrap()[0].next_poll_at_ms;
        f.rt.config.clock.set(at);
        f.rt.poll_lost_grants().unwrap();
    }
    let loss = &f.rt.grant_losses().unwrap()[0];
    assert_eq!(loss.next_poll_at_ms - f.rt.config.clock.now_ms(), 60_000);
}

#[test]
fn a_lost_grant_is_checked_again_after_the_clock_was_put_back() {
    let f = Fixture::new("old-agent");
    f.lose("run", absence(json!("g1.opaque")), json!({}));
    f.configure_head(true);
    f.rt.config.clock.set(3_600_000);
    assert_eq!(f.rt.poll_lost_grants().unwrap(), 1);
    assert_eq!(f.rt.poll_lost_grants().unwrap(), 0);
    f.rt.config.clock.set(0);
    assert_eq!(f.rt.poll_lost_grants().unwrap(), 1);
    assert_eq!(f.rt.grant_losses().unwrap()[0].next_poll_at_ms, 2_000);
}

#[test]
fn restored_grant_reenables_only_its_own_disable() {
    for actor in [
        None,
        Some(crate::Actor::Operator("stop".into())),
        Some(crate::Actor::Agent("old-agent".into())),
    ] {
        let f = Fixture::new("old-agent");
        f.lose("run", absence(json!("g1.opaque")), json!({}));
        if let Some(actor) = &actor {
            f.rt.disable_flow("flow", actor, "manual stop").unwrap();
        }
        f.host.yes.store(true, Ordering::SeqCst);
        assert_eq!(f.rt.poll_lost_grants().unwrap(), 1);
        assert_eq!(f.rt.flow("flow").unwrap().unwrap().enabled, actor.is_none());
        assert_eq!(f.rt.grant_losses().unwrap()[0].state, "restored");
        assert_eq!(f.rt.poll_lost_grants().unwrap(), 0);
    }
}

#[test]
fn a_flow_stays_off_with_its_persona_when_another_stop_ends() {
    const PERSONA: &str = "test.persona";
    for by_card in [false, true] {
        let f = Fixture::new("old-agent");
        let package = json!({"id":"kept-off","version":1,"purpose":"restoration test",
            "explanation":"A scheduled package used by one persona.",
            "trigger":{"schedule":{"interval":"1h"}}});
        f.rt.register_approved_package_fixture("return 1", &package.to_string())
            .unwrap();
        let id = f.rt.ensure_instance("kept-off", 1, "old-agent", 1).unwrap()["flow_id"]
            .as_str()
            .unwrap()
            .to_owned();
        *lock(&f.host.configured) = None;
        f.host.configure_flow(
            &basal_host::flow_scope::flow_route_key(&id, 1),
            Some(RegisteredScope {
                selector: serde_json::from_value::<FlowScope>(json!({"owner":{"kind":"reserved","module_id":"basal"},"ref":"instance-scope","epoch":1})).unwrap(),
                targets: ["plexus".into()].into_iter().collect(),
            }),
        );
        f.rt.store()
            .write(|tx| {
                tx.execute(
                    "INSERT INTO package_personas(package,version,persona_id,digest,source) VALUES ('kept-off',1,?1,'digest','{}')",
                    [PERSONA],
                )?;
                if by_card {
                    crate::install::disable(tx, &id, &crate::install::Actor::Runtime, "rate", 0).unwrap();
                    crate::decisions::record_auto_disable(
                        tx,
                        &id,
                        &basal_host::DecisionContext::Reenable {
                            disabled_at_ms: 0,
                            disabled_reason: basal_host::DisabledReason::RunLimitSaturated,
                            limit: 1,
                            window_ms: 60_000,
                            saturated_windows: 1,
                        },
                        0,
                    )?;
                    tx.execute("UPDATE decision_cards SET consent_path='consent:cingulate',elicitation_id='card'", [])?;
                } else {
                    tx.execute(
                        "INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at)
                         VALUES (?1,'plexus','g1','Read access',1,'run',1,'polling',0,0)",
                        [&id],
                    )?;
                    crate::install::disable(tx, &id, &crate::install::Actor::Core, "grant_lost", 0).unwrap();
                }
                Ok(())
            })
            .unwrap();
        let switch = |on| {
            f.rt.switch_persona("kept-off", PERSONA, on, "operator")
                .unwrap()
                .unwrap()
        };
        assert_eq!(switch(false), (true, 0), "the flow is stopped already");

        if by_card {
            let answer = basal_host::DecisionAnswer {
                elicitation_id: "card".into(),
                choice: Some(crate::decisions::REENABLE.into()),
                presence_verified: true,
                dedup_key: None,
                flow_id: id.clone(),
                version: 1,
                decision: basal_host::DecisionKind::Reenable,
                run_id: None,
                call_key: None,
                grant_context: None,
            };
            let path = basal_host::DecisionPath::Consent("cingulate".into());
            assert_eq!(
                f.rt.answer_decision_on(&path, &answer).unwrap(),
                crate::decisions::Answered::Now(crate::decisions::CardState::Applied)
            );
        } else {
            f.host.yes.store(true, Ordering::SeqCst);
            assert_eq!(f.rt.poll_lost_grants().unwrap(), 1);
            assert_eq!(f.rt.grant_losses().unwrap()[0].state, "restored");
        }
        let stopped = f.rt.flow(&id).unwrap().unwrap();
        assert_eq!(
            (stopped.enabled, stopped.disabled_by.as_deref()),
            (false, Some("persona-off"))
        );
        assert!(
            f.rt.scheduler()
                .unwrap()
                .tick()
                .unwrap()
                .new_runs()
                .is_empty()
        );

        assert_eq!(switch(true), (true, 1));
        assert!(f.rt.flow(&id).unwrap().unwrap().enabled);
        f.rt.config.clock.set(3_600_000);
        assert_eq!(
            f.rt.scheduler().unwrap().tick().unwrap().new_runs().len(),
            1
        );
    }
}

#[test]
fn keeping_disabled_stops_polling_until_explicit_owner_enable() {
    let f = Fixture::new("old-agent");
    f.lose("run", absence(json!("g1.opaque")), json!({}));
    assert!(
        f.rt.stop_grant_polling("flow", "plexus", "g1.opaque")
            .unwrap()
    );
    f.host.yes.store(true, Ordering::SeqCst);
    f.rt.config.clock.set(1_000_000);
    assert_eq!(f.rt.poll_lost_grants().unwrap(), 0);
    assert!(lock(&f.host.probes).is_empty());
    assert!(!f.rt.flow("flow").unwrap().unwrap().enabled);
    assert!(!f.rt.check_grant_now("flow", "plexus", "g1.opaque").unwrap());
    assert!(
        f.rt.enable_flow_as("flow", &crate::Actor::Agent("old-agent".into()))
            .unwrap()
    );
    assert_eq!(f.rt.grant_losses().unwrap()[0].state, "cleared");
    f.rt.startable().unwrap();
    assert_eq!(
        f.rt.deferred_calls()
            .unwrap()
            .into_iter()
            .find(|(id, _, p, _)| id == "run" && *p == 0)
            .map(|(_, _, _, at)| at),
        Some(1_000_000)
    );
}

#[test]
fn immediate_check_and_multiple_grants_do_not_clear_other_causes() {
    let f = Fixture::new("old-agent");
    f.lose("run-1", absence(json!("first")), json!({}));
    f.lose("run-2", absence(json!("second")), json!({}));
    f.rt.poll_lost_grants().unwrap();
    f.rt.stop_grant_polling("flow", "plexus", "second").unwrap();
    assert!(f.rt.check_grant_now("flow", "plexus", "first").unwrap());
    f.host.yes.store(true, Ordering::SeqCst);
    assert_eq!(f.rt.poll_lost_grants().unwrap(), 1);
    assert!(!f.rt.flow("flow").unwrap().unwrap().enabled);
}

#[test]
fn local_revocation_stops_grant_polling_without_provider_calls() {
    let f = Fixture::new("old-agent");
    f.lose("run", absence(json!("g1.opaque")), json!({}));
    assert!(
        f.rt.store()
            .write(|tx| crate::install::revoke(tx, "flow", 1, "operator revoked", 0))
            .unwrap()
    );
    f.rt.poll_lost_grants().unwrap();
    assert_eq!(f.rt.grant_losses().unwrap()[0].state, "cleared");
    assert!(lock(&f.host.probes).is_empty());
    assert_eq!(f.rt.poll_lost_grants().unwrap(), 0);
    assert!(!f.rt.flow("flow").unwrap().unwrap().enabled);
}

#[test]
fn catalog_hold_defers_grant_restoration_without_revoking_the_install() {
    let f = Fixture::new("old-agent");
    // Only a package version can be placed on a catalog hold.
    f.rt.store().write(|tx| {
        tx.execute_batch("INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
            SELECT 'parent',version,code_hash,manifest,script,installed_at FROM installs WHERE flow_id='flow';
            INSERT INTO package_approvals(package,version,code_hash,install_id,state)
            SELECT package,version,code_hash,'parent-id','approved' FROM package_versions WHERE package='parent';
            UPDATE flows SET package='parent' WHERE flow_id='flow';
            INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES ('flow',1,'instance-id');")?;
        Ok(())
    }).unwrap();
    f.lose("run", absence(json!("g1.opaque")), json!({}));
    let held = |held| {
        f.rt.store()
            .write(|tx| {
                Ok(tx.execute(
        "UPDATE package_approvals SET catalog_held=?1 WHERE package='parent' AND version=1", [held],
    )?)
            })
            .unwrap()
    };
    assert_eq!(held(true), 1);
    f.host.yes.store(true, Ordering::SeqCst);
    assert_eq!(f.rt.poll_lost_grants().unwrap(), 1);
    assert_eq!(f.rt.grant_losses().unwrap()[0].state, "polling");
    assert!(lock(&f.host.probes).is_empty());
    assert!(
        f.rt.store()
            .read(|c| crate::install::approved(c, "flow"))
            .unwrap()
            .is_some()
    );
    assert!(
        f.rt.store()
            .read(|c| crate::install::revocation(c, "flow", 1))
            .unwrap()
            .is_none()
    );
    assert_eq!(held(false), 1);
    f.rt.config.clock.set(1000);
    assert_eq!(f.rt.poll_lost_grants().unwrap(), 1);
    assert_eq!(f.rt.grant_losses().unwrap()[0].state, "restored");
    assert!(f.rt.flow("flow").unwrap().unwrap().enabled);
    assert_eq!(lock(&f.host.probes).len(), 1);
}

#[test]
fn retirement_is_durable_health_without_a_card_and_enable_is_typed_refusal() {
    let f = Fixture::new("old-agent");
    f.lose(
        "run",
        FlowRefusal::new(RefusalReason::AgentRetired, "prefrontal", "sink.status"),
        json!({"agent":"old-agent"}),
    );
    assert_eq!(f.rt.run("run").unwrap().state, crate::RunState::Failed);
    assert_eq!(
        f.rt.flow("flow")
            .unwrap()
            .unwrap()
            .disabled_reason
            .as_deref(),
        Some("agent_retired")
    );
    let health = f.rt.flow_health().unwrap();
    assert_eq!(
        health[0].agent_retirement.as_ref().unwrap()["agent_id"],
        "old-agent"
    );
    assert!(!health[0].auto_disabled);
    assert!(f.rt.decision_cards().unwrap().is_empty());
    for actor in [
        crate::Actor::Operator("op".into()),
        crate::Actor::Agent("old-agent".into()),
        crate::Actor::Runtime,
        crate::Actor::Core,
    ] {
        assert!(matches!(
            f.rt.enable_flow_as("flow", &actor),
            Err(crate::InstallError::AgentRetired { .. })
        ));
    }
    assert!(matches!(
        f.rt.enable_flow("flow"),
        Err(crate::InstallError::AgentRetired { .. })
    ));
    f.approve("old-agent", json!([]));
    assert!(!f.rt.flow("flow").unwrap().unwrap().enabled);
}

#[test]
fn retirement_clears_only_when_reinstall_no_longer_involves_the_agent() {
    for (owner, targets, enabled) in [
        ("old-agent", json!([]), false),
        ("new-agent", json!([]), true),
        ("operator", json!(["old-agent"]), false),
        ("operator", json!(["OLD"]), false),
        ("operator", json!(["new-agent"]), true),
        ("operator", json!([]), true),
    ] {
        let f = Fixture::new("operator");
        f.lose(
            "run",
            FlowRefusal::new(RefusalReason::AgentRetired, "prefrontal", "sink.status"),
            json!({"agent":"old-agent"}),
        );
        f.approve(owner, targets);
        assert_eq!(
            f.rt.flow("flow").unwrap().unwrap().enabled,
            enabled,
            "owner={owner}"
        );
    }
}

#[test]
fn removed_flow_stops_restoration_without_provider_reads() {
    let f = Fixture::new("old-agent");
    f.lose("run", absence(json!("g1.opaque")), json!({}));
    f.rt.store()
        .write(|tx| {
            tx.execute("UPDATE flows SET removed=1 WHERE flow_id='flow'", [])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(f.rt.poll_lost_grants().unwrap(), 0);
    assert!(lock(&f.host.probes).is_empty());
    assert_eq!(f.rt.grant_losses().unwrap()[0].state, "cleared");
    assert!(!f.rt.flow("flow").unwrap().unwrap().enabled);
}

#[test]
fn stale_positive_diagnostic_cannot_clear_a_repeat_loss() {
    let f = Fixture::new("old-agent");
    f.lose("run", absence(json!("g1.opaque")), json!({}));
    f.host.yes.store(true, Ordering::SeqCst);
    let rt = f.rt.clone();
    *lock(&f.host.on_probe) = Some(Box::new(move || {
        let mut refusal = absence(json!("g1.opaque"));
        refusal.detail.as_mut().unwrap()["grant_label"] = json!("updated grant label");
        rt.store()
            .write(|tx| {
                crate::grant_loss::record_staged(
                    tx,
                    "flow",
                    "run",
                    &refusal,
                    rt.config.clock.now_ms(),
                )
            })
            .unwrap();
    }));
    f.rt.poll_lost_grants().unwrap();
    assert!(!f.rt.flow("flow").unwrap().unwrap().enabled);
    let loss = &f.rt.grant_losses().unwrap()[0];
    assert_eq!(loss.state, "polling");
    assert_eq!(loss.revision, 2);
    assert_eq!(loss.grant_label, "updated grant label");
}

/// The consent/v1 provider these cards are raised on.
fn cingulate() -> basal_host::DecisionPath {
    basal_host::DecisionPath::Consent("cingulate".into())
}

fn answer_for(f: &Fixture, choice: Option<&str>) -> basal_host::DecisionAnswer {
    let card = &f.rt.decision_cards().unwrap()[0];
    f.rt.select_decision_path(card.seq, &cingulate(), false)
        .unwrap();
    f.rt.decision_raised(card.seq, card.revision, "grant-card")
        .unwrap();
    basal_host::DecisionAnswer {
        grant_context: Some(card.context().unwrap()),
        elicitation_id: "grant-card".into(),
        choice: choice.map(str::to_owned),
        presence_verified: false,
        dedup_key: Some(card.dedup_key.clone()),
        flow_id: card.flow_id.clone(),
        version: 0,
        decision: basal_host::DecisionKind::GrantLost,
        run_id: None,
        call_key: None,
    }
}

#[test]
fn grant_card_expiry_keeps_polling_and_explicit_keep_stops_it() {
    for (choice, polling) in [(None, true), (Some("keep_disabled"), false)] {
        let f = Fixture::new("old-agent");
        f.lose("run", absence(json!("g1.card")), json!({}));
        let answer = answer_for(&f, choice);
        f.rt.answer_decision_on(&cingulate(), &answer).unwrap();
        assert_eq!(
            f.rt.grant_losses().unwrap()[0].state,
            if polling { "polling" } else { "stopped" }
        );
        assert_eq!(f.rt.poll_lost_grants().unwrap(), usize::from(polling));
        assert!(!f.rt.flow("flow").unwrap().unwrap().enabled);
        assert!(
            f.rt.decisions_due().unwrap().is_empty(),
            "a settled card is not repeatedly raised"
        );
    }
}

#[test]
fn keeping_a_flow_disabled_is_the_persons_own_stop() {
    let operator = crate::Actor::Operator("operator".into());
    for choice in [None, Some("keep_disabled")] {
        let f = Fixture::new("old-agent");
        f.lose("run", absence(json!("g1.card")), json!({}));
        f.rt.answer_decision_on(&cingulate(), &answer_for(&f, choice))
            .unwrap();
        let stopped_by = || f.rt.flow("flow").unwrap().unwrap().disabled_by;
        if choice.is_none() {
            assert_eq!(stopped_by().as_deref(), Some("basal"));
            f.approve("old-agent", json!([]));
            assert_eq!(stopped_by(), None, "a new version ends Basal's own pause");
            continue;
        }
        assert_eq!(stopped_by().as_deref(), Some("operator:operator"));
        assert!(matches!(
            f.rt.enable_flow_as("flow", &crate::Actor::Agent("old-agent".into())),
            Err(crate::InstallError::NotYourDisable { .. })
        ));
        f.approve("old-agent", json!([]));
        assert_eq!(stopped_by().as_deref(), Some("operator:operator"));
        assert!(f.rt.enable_flow_as("flow", &operator).unwrap());
        assert!(f.rt.flow("flow").unwrap().unwrap().enabled);
        assert_eq!(f.rt.grant_losses().unwrap()[0].state, "cleared");
    }
}

/// An earlier build kept the pause when a new version was approved, and also
/// paused a flow for what a run of the replaced version was refused.
fn paused_for_the_replaced_version(state: &str) -> Fixture {
    let f = Fixture::new("old-agent");
    f.approve("old-agent", json!([]));
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE flows SET state='disabled',disabled_by='basal',disabled_reason='grant_lost',disabled_at=0",
                [],
            )?;
            tx.execute(
                "INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,revision,state,next_poll_at,lost_at)
                 VALUES('flow','plexus','g1','label',1,'run',1,2,?1,0,0)",
                [state],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        f.rt.flow("flow").unwrap().unwrap().approved_version,
        Some(2)
    );
    f
}

#[test]
fn a_flow_that_an_earlier_build_paused_for_a_replaced_version_goes_on() {
    let enabled = |f: &Fixture| f.rt.flow("flow").unwrap().unwrap().enabled;
    // An earlier build had ended the checks. The start turns the flow on.
    let f = paused_for_the_replaced_version("cleared");
    f.rt.resume_replaced_versions_after_update().unwrap();
    assert!(enabled(&f));
    let writes = f.rt.store().write_transactions_for_test();
    f.rt.resume_replaced_versions_after_update().unwrap();
    assert_eq!(f.rt.store().write_transactions_for_test(), writes);

    // The pass that ends the checks for the replaced version does the same.
    let f = paused_for_the_replaced_version("polling");
    assert_eq!(f.rt.poll_lost_grants().unwrap(), 0);
    assert!(enabled(&f));
    assert_eq!(f.rt.grant_losses().unwrap()[0].state, "cleared");
}

#[test]
fn restored_home_wait_defers_passive_permission_recovery_but_not_disabling() {
    let f = paused_for_the_replaced_version("polling");
    let store = f.rt.store();
    store
        .write(|tx| {
            tx.execute(
                "INSERT INTO meta(key,value) VALUES ('restore.home.wait:old-agent','fixture')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let writes = store.write_transactions_for_test();
    f.rt.resume_replaced_versions_after_update().unwrap();
    assert_eq!(store.write_transactions_for_test(), writes);
    assert!(!f.rt.flow("flow").unwrap().unwrap().enabled);
    // Checks for the superseded version no longer stand, even if its owner waits.
    assert_eq!(f.rt.poll_lost_grants().unwrap(), 0);
    assert_eq!(f.rt.grant_losses().unwrap()[0].state, "cleared");
    assert!(!f.rt.flow("flow").unwrap().unwrap().enabled);
    assert!(f.rt.decisions_due().unwrap().is_empty());

    let operator = crate::Actor::Operator("operator".into());
    f.rt.disable_flow("flow", &operator, "operator_stop")
        .unwrap();
    store
        .write(|tx| crate::restore_at_rest::home_wait::clear_in_tx(tx, "old-agent"))
        .unwrap();
    f.rt.resume_replaced_versions_after_update().unwrap();
    let stopped = f.rt.flow("flow").unwrap().unwrap();
    assert!(!stopped.enabled);
    assert_eq!(stopped.disabled_reason.as_deref(), Some("operator_stop"));
}

/// The start leaves the flows of a held agent alone, so the end of the hold does
/// the same for that agent.
#[test]
fn a_flow_paused_for_a_replaced_version_goes_on_when_a_hold_ends() {
    for (state, goes_on) in [("cleared", true), ("stopped", false)] {
        let f = paused_for_the_replaced_version(state);
        f.rt.store()
            .write(|tx| {
                tx.execute(
                    "INSERT INTO agent_move_holds(agent_id,kind,cut_id,at)
                     VALUES('old-agent','frozen','cut',1),('other-agent','frozen','other',1)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        let enabled = || f.rt.flow("flow").unwrap().unwrap().enabled;
        let lift = |agent: &str, cut: &str| {
            f.rt.store()
                .write(|tx| crate::agent_move::lift(tx, agent, cut, 1))
                .unwrap();
        };
        f.rt.resume_replaced_versions_after_update().unwrap();
        lift("other-agent", "other");
        assert!(!enabled());
        lift("old-agent", "cut");
        assert_eq!(enabled(), goes_on, "{state}");
    }
}

#[test]
fn a_flow_that_something_else_keeps_off_stays_off_after_an_update() {
    for change in [
        "UPDATE flows SET disabled_by='operator:op'",
        "UPDATE flows SET disabled_reason='rate'",
        "UPDATE flows SET removed=1",
        "UPDATE flow_grant_losses SET state='stopped'",
        "INSERT INTO agent_move_holds(agent_id,kind,cut_id,at) VALUES('old-agent','frozen','cut',1)",
        "INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at)
         VALUES('flow','plexus','g2','label',1,'run-2',2,'polling',30000,0)",
    ] {
        for state in ["cleared", "polling"] {
            let f = paused_for_the_replaced_version(state);
            f.rt.store()
                .write(|tx| Ok(tx.execute_batch(change)?))
                .unwrap();
            f.rt.resume_replaced_versions_after_update().unwrap();
            f.rt.poll_lost_grants().unwrap();
            assert!(
                !f.rt.flow("flow").unwrap().unwrap().enabled,
                "{state}: {change}"
            );
        }
    }
}

/// The start as a whole: the answer "Keep disabled" that an earlier build took
/// counts first.
#[test]
fn a_start_after_an_update_turns_on_what_nobody_wanted_off() {
    for kept_off in [false, true] {
        let mut f = paused_for_the_replaced_version("cleared");
        if kept_off {
            f.rt.store()
                .write(|tx| {
                    tx.execute("UPDATE flow_grant_losses SET state='stopped'", [])?;
                    tx.execute(
                        "INSERT INTO decision_cards(dedup_key,kind,flow_id,version,run_id,instance,card,state,created_at,answered_at)
                         VALUES(?1,'grant_lost','flow',1,'run',1,'{}','declined',0,0)",
                        [crate::decisions::grant_lost_key("flow", "plexus", "g1")],
                    )?;
                    Ok(())
                })
                .unwrap();
        }
        let config = f.rt.config().clone();
        f.rt.stop_for_recovery();
        let mut scratch = Fixture::new("old-agent");
        std::mem::swap(&mut scratch.rt, &mut f.rt);
        drop(scratch);
        f.rt = Runtime::new(
            Arc::new(
                Store::open(f.dir.join("store.sqlite"), crate::Durability::throwaway()).unwrap(),
            ),
            f.host.clone(),
            Arc::new(MockCatalog::standard()),
            Arc::new(crate::NoHooks),
            None,
            config,
        )
        .expect("runtime startup");
        let flow = f.rt.flow("flow").unwrap().unwrap();
        assert_eq!(flow.enabled, !kept_off);
        assert_eq!(
            flow.disabled_by.as_deref(),
            kept_off.then_some("operator:operator")
        );
    }
}

/// An earlier build only ended the checks for the permission at this answer. The
/// next start makes the person's stop of it.
#[test]
fn an_older_answer_to_keep_a_flow_disabled_becomes_the_persons_stop_at_a_start() {
    for declined in [true, false] {
        let f = Fixture::new("old-agent");
        f.lose("run", absence(json!("g1.card")), json!({}));
        if declined {
            f.rt.answer_decision_on(&cingulate(), &answer_for(&f, Some("keep_disabled")))
                .unwrap();
            f.rt.store()
                .write(|tx| Ok(tx.execute("UPDATE flows SET disabled_by='basal'", [])?))
                .unwrap();
        } else {
            // The checks ended without an answer of a person.
            let loss = f.rt.grant_losses().unwrap().remove(0);
            assert!(
                f.rt.stop_grant_polling("flow", &loss.provider, &loss.grant)
                    .unwrap()
            );
        }
        assert_eq!(f.rt.grant_losses().unwrap()[0].state, "stopped");
        let stopped_by = || f.rt.flow("flow").unwrap().unwrap().disabled_by.unwrap();
        assert_eq!(stopped_by(), "basal");

        f.rt.keep_disabled_after_update().unwrap();
        let expected = if declined {
            "operator:operator"
        } else {
            "basal"
        };
        assert_eq!(stopped_by(), expected);
        let writes = f.rt.store().write_transactions_for_test();
        f.rt.keep_disabled_after_update().unwrap();
        assert_eq!(f.rt.store().write_transactions_for_test(), writes);
    }
}

/// The start leaves the flows of a held agent alone, so the end of the hold does
/// the same for that agent.
#[test]
fn an_older_answer_to_keep_a_flow_disabled_becomes_the_persons_stop_when_a_hold_ends() {
    let f = Fixture::new("old-agent");
    f.lose("run", absence(json!("g1.card")), json!({}));
    f.rt.answer_decision_on(&cingulate(), &answer_for(&f, Some("keep_disabled")))
        .unwrap();
    f.rt.store()
        .write(|tx| {
            tx.execute("UPDATE flows SET disabled_by='basal'", [])?;
            tx.execute(
                "INSERT INTO agent_move_holds(agent_id,kind,cut_id,at)
                 VALUES('old-agent','frozen','cut',1),('other-agent','frozen','other',1)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let stopped_by = || f.rt.flow("flow").unwrap().unwrap().disabled_by.unwrap();
    let lift = |agent: &str, cut: &str| {
        f.rt.store()
            .write(|tx| crate::agent_move::lift(tx, agent, cut, 1))
            .unwrap();
    };
    f.rt.keep_disabled_after_update().unwrap();
    lift("other-agent", "other");
    assert_eq!(stopped_by(), "basal");
    lift("old-agent", "cut");
    assert_eq!(stopped_by(), "operator:operator");
}

#[test]
fn grant_card_check_now_schedules_an_immediate_scoped_read() {
    let f = Fixture::new("old-agent");
    f.lose("run", absence(json!("g1.opaque")), json!({}));
    f.rt.poll_lost_grants().unwrap();
    assert_eq!(f.rt.grant_losses().unwrap()[0].next_poll_at_ms, 1000);
    f.rt.answer_decision_on(&cingulate(), &answer_for(&f, Some("check_now")))
        .unwrap();
    assert_eq!(f.rt.grant_losses().unwrap()[0].next_poll_at_ms, 0);
    f.host.yes.store(true, Ordering::SeqCst);
    assert_eq!(f.rt.poll_lost_grants().unwrap(), 1);
    assert_eq!(lock(&f.host.probes).len(), 2);
    assert_eq!(f.rt.grant_losses().unwrap()[0].state, "restored");
}

#[test]
fn restored_card_withdrawal_is_durable_even_after_a_late_raise_ack() {
    let f = Fixture::new("old-agent");
    f.lose("run", absence(json!("g1.opaque")), json!({}));
    let card = f.rt.decisions_due().unwrap().remove(0);
    f.rt.select_decision_path(card.seq, &cingulate(), false)
        .unwrap();
    f.host.yes.store(true, Ordering::SeqCst);
    f.rt.poll_lost_grants().unwrap();
    assert_eq!(
        f.rt.decision_cards().unwrap()[0].state,
        crate::decisions::CardState::Stale
    );
    f.rt.decision_raised(card.seq, card.revision, "late-card")
        .unwrap();
    assert_eq!(
        f.rt.decision_withdrawals_on().unwrap(),
        [(cingulate(), "late-card".to_owned())]
    );
    f.rt.decision_withdrawn_on(&cingulate(), "late-card")
        .unwrap();
    assert!(f.rt.decision_withdrawals_on().unwrap().is_empty());
}

#[test]
fn grant_card_answer_to_a_superseded_body_cannot_stop_current_polling() {
    let f = Fixture::new("old-agent");
    f.lose("run-1", absence(json!("g1.opaque")), json!({}));
    let answer = answer_for(&f, Some("keep_disabled"));
    f.rt.config.clock.set(100);
    f.lose("run-2", absence(json!("g1.opaque")), json!({}));
    assert_eq!(
        f.rt.answer_decision_on(&cingulate(), &answer).unwrap(),
        crate::decisions::Answered::Superseded
    );
    assert_eq!(f.rt.grant_losses().unwrap()[0].state, "polling");
}

#[test]
fn older_raise_ack_cannot_replace_the_current_grant_card_identity() {
    let f = Fixture::new("old-agent");
    f.lose("run-1", absence(json!("g1.opaque")), json!({}));
    let first = f.rt.decisions_due().unwrap().remove(0);
    f.rt.config.clock.set(100);
    f.lose("run-2", absence(json!("g1.opaque")), json!({}));
    let latest = f.rt.decisions_due().unwrap().remove(0);
    f.rt.decision_raised(latest.seq, latest.revision, "new-card")
        .unwrap();
    f.rt.decision_raised(first.seq, first.revision, "old-card")
        .unwrap();
    assert_eq!(
        f.rt.decision_cards().unwrap()[0].elicitation_id.as_deref(),
        Some("new-card")
    );
}

#[test]
fn retirement_after_unknown_preserves_reconcile_then_not_applied_fails_once() {
    let f = Fixture::new("old-agent");
    f.lose_after(
        "run",
        FlowRefusal::new(RefusalReason::AgentRetired, "prefrontal", "sink.status"),
        json!({"agent":"old-agent"}),
        false,
    );
    assert_eq!(
        f.rt.calls("run").unwrap()[0].dispatch,
        crate::DispatchState::Unknown
    );
    assert_eq!(
        f.rt.flow("flow")
            .unwrap()
            .unwrap()
            .disabled_reason
            .as_deref(),
        Some("agent_retired")
    );
    assert_eq!(
        f.rt.run("run").unwrap().state,
        crate::RunState::NeedsReconcile
    );
    let card = f.rt.decisions_due().unwrap().remove(0);
    assert_eq!(card.kind, basal_host::DecisionKind::Reconcile);
    f.rt.select_decision_path(card.seq, &cingulate(), false)
        .unwrap();
    f.rt.decision_raised(card.seq, card.revision, "reconcile-card")
        .unwrap();
    f.rt.answer_decision_on(
        &cingulate(),
        &basal_host::DecisionAnswer {
            grant_context: None,
            elicitation_id: "reconcile-card".into(),
            choice: Some(crate::decisions::NOT_APPLIED.into()),
            presence_verified: false,
            dedup_key: Some(card.dedup_key.clone()),
            flow_id: "flow".into(),
            version: 1,
            decision: basal_host::DecisionKind::Reconcile,
            run_id: Some("run".into()),
            call_key: card.call_key.clone(),
        },
    )
    .unwrap();
    assert_eq!(f.rt.run("run").unwrap().state, crate::RunState::Pending);
    f.rt.fixture_dispatch_pending("run").unwrap();
    assert!(f.rt.fixture_control_failure("run").unwrap());
    assert_eq!(f.rt.run("run").unwrap().state, crate::RunState::Failed);
    assert_eq!(
        f.rt.run("run").unwrap().error_kind.as_deref(),
        Some("agent_retired")
    );
    assert!(f.rt.decisions_due().unwrap().is_empty());
    assert_eq!(
        f.rt.decision_cards().unwrap().len(),
        1,
        "only the earlier reconciliation card exists"
    );
}

#[test]
fn grant_loss_after_unknown_disables_without_relabelling_the_earlier_call() {
    let f = Fixture::new("old-agent");
    f.lose_after("run", absence(json!("opaque-uncertain")), json!({}), false);
    assert_eq!(
        f.rt.calls("run").unwrap()[0].dispatch,
        crate::DispatchState::Unknown
    );
    assert_eq!(
        f.rt.unknown_reason("run", 0).unwrap(),
        Some(basal_host::UnknownReason::BasalRestarted)
    );
    assert_eq!(
        f.rt.flow("flow")
            .unwrap()
            .unwrap()
            .disabled_reason
            .as_deref(),
        Some("grant_lost")
    );
    assert_eq!(f.rt.grant_losses().unwrap().len(), 1);
}

/// Fails the test when an agent registry read happens while the store's
/// writer is held. A second SQLite connection observes the real write lock,
/// rather than a flag pretending the catalog was called outside a
/// transaction.
struct WriterProbeCatalog {
    catalog: Arc<MockCatalog>,
    store_path: std::path::PathBuf,
    lookups: AtomicU64,
}

impl basal_host::Catalog for WriterProbeCatalog {
    fn supports_flow_scopes(&self, module: &str) -> bool {
        self.catalog.supports_flow_scopes(module)
    }
    fn supports_flow_calls(&self, module: &str) -> bool {
        self.catalog.supports_flow_calls(module)
    }
    fn flow_operations(
        &self,
        module: &str,
    ) -> std::result::Result<Option<Vec<String>>, basal_host::transport::WireError> {
        self.catalog.flow_operations(module)
    }
    fn event(&self, module: &str, name: &str, version: u32) -> Option<basal_host::EventDecl> {
        self.catalog.event(module, name, version)
    }
    fn op(&self, module: &str, op: &str) -> Option<basal_host::OpDecl> {
        self.catalog.op(module, op)
    }
    fn agent_known(
        &self,
        agent: &str,
    ) -> std::result::Result<bool, basal_host::transport::WireError> {
        self.catalog.agent_known(agent)
    }
    fn agent_id(
        &self,
        agent: &str,
    ) -> std::result::Result<Option<String>, basal_host::transport::WireError> {
        let conn = crate::sqlite::open(&self.store_path).unwrap();
        conn.busy_timeout(std::time::Duration::ZERO).unwrap();
        assert!(
            conn.execute_batch("BEGIN IMMEDIATE; ROLLBACK;").is_ok(),
            "agent lookup for {agent} must not hold the SQLite writer"
        );
        self.lookups.fetch_add(1, Ordering::SeqCst);
        self.catalog.agent_id(agent)
    }
    fn resolve_agents(
        &self,
        agents: &[&str],
    ) -> std::result::Result<Vec<Option<String>>, basal_host::transport::WireError> {
        self.catalog.resolve_agents(agents)
    }
}

fn probing_fixture(owner: &str) -> (Fixture, Arc<WriterProbeCatalog>) {
    let mut probe = None;
    let f = Fixture::with_catalog(owner, |catalog, store_path| {
        let p = Arc::new(WriterProbeCatalog {
            catalog,
            store_path,
            lookups: AtomicU64::new(0),
        });
        probe = Some(p.clone());
        p as Arc<dyn basal_host::Catalog>
    });
    (f, probe.unwrap())
}

#[test]
fn retirement_label_lookup_leaves_the_sqlite_writer_available() {
    // Both refusal paths record a retirement: the one after an earlier send
    // whose outcome is unknown, and the one that fails the run directly.
    for prior_unsent in [true, false] {
        let (f, probe) = probing_fixture("operator");
        f.lose_after(
            "run",
            FlowRefusal::new(RefusalReason::AgentRetired, "prefrontal", "sink.status"),
            json!({"agent":"OLD"}),
            prior_unsent,
        );
        assert_eq!(probe.lookups.load(Ordering::SeqCst), 1, "{prior_unsent}");
        // The display name was resolved to the stable id, so the lookup's
        // answer reached the recorded label.
        assert_eq!(
            f.rt.flow_health().unwrap()[0]
                .agent_retirement
                .as_ref()
                .unwrap()["agent_id"],
            "old-agent",
            "{prior_unsent}"
        );
    }
}

#[test]
fn retirement_clear_lookup_leaves_the_sqlite_writer_available() {
    let (f, probe) = probing_fixture("operator");
    f.lose(
        "run",
        FlowRefusal::new(RefusalReason::AgentRetired, "prefrontal", "sink.status"),
        json!({"agent":"old-agent"}),
    );
    let labelled = probe.lookups.load(Ordering::SeqCst);
    f.approve("operator", json!(["new-agent"]));
    assert_eq!(probe.lookups.load(Ordering::SeqCst), labelled + 1);
    // The flow is enabled only because clearing used the lookup's answer; had
    // the target stayed unresolved, the retirement would remain and the flow
    // would stay disabled.
    assert!(f.rt.flow("flow").unwrap().unwrap().enabled);
}
