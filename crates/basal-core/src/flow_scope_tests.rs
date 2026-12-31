use super::LIVE_RUN_VERSIONS_SQL;
use crate::runtime_authorization_regressions::connection;

#[test]
fn retirement_live_run_query_searches_only_the_requested_flow() {
    let c = connection();
    let details = c
        .prepare(&format!("EXPLAIN QUERY PLAN {LIVE_RUN_VERSIONS_SQL}"))
        .unwrap()
        .query_map(["requested-flow"], |r| r.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        details
            .iter()
            .any(|line| line.starts_with("SEARCH live_runs ") && line.contains("flow_id=?")),
        "{details:?}"
    );
    assert!(
        !details
            .iter()
            .any(|line| line.starts_with("SCAN live_runs")),
        "{details:?}"
    );
}

use super::{ScopePublisher, source};
use crate::{Runtime, Store, run_driver::Gate, runtime_authorization_regressions::TestRuntime};
use basal_host::{
    flow_refusal::FlowRefusal,
    flow_scope::{RegisteredScope, ScopeSession, ScopedRoutes},
    target_scope::TargetScope,
    transport::{Transport, WireError},
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use subc_protocol::scope::{ScopeEnd, ScopeRecord, ScopeRecordResult};

#[path = "flow_scope_route_tests.rs"]
mod routes;
#[path = "standing_parity_tests.rs"]
pub(super) mod standing_parity_tests;
#[path = "flow_scope_wake_tests.rs"]
pub(super) mod wake;

struct Published {
    full: bool,
    records: Vec<ScopeRecord>,
    ends: Vec<ScopeEnd>,
}

type CatalogEdit = Box<dyn FnMut(&rusqlite::Connection) + Send>;

struct ScopeDaemon {
    database: String,
    catalog_down: AtomicBool,
    hide_plexus: AtomicBool,
    catalog_reads: AtomicU64,
    /// Whether the catalog is watched, so that the transport shares its copy.
    watching: AtomicBool,
    generation: AtomicU64,
    announce: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    catalog_edit: Mutex<Option<CatalogEdit>>,
    synced: AtomicBool,
    connection: AtomicU64,
    refused_flow: Mutex<Option<String>>,
    /// The highest epoch taken for each ref. It outlives connections, as in
    /// the real daemon.
    epochs: Mutex<BTreeMap<String, u64>>,
    sent: Mutex<Vec<Published>>,
    routes: Mutex<ScopedRoutes<u64>>,
    target_pins: Mutex<BTreeMap<(String, String), TargetScope>>,
    event_fetches: Mutex<Vec<(String, Value)>>,
}

impl ScopeDaemon {
    fn new(rt: &Runtime) -> Arc<Self> {
        Self::for_store(rt.store())
    }

    fn for_store(store: &Store) -> Arc<Self> {
        let database = store
            .read(|c| Ok(c.query_row("PRAGMA database_list", [], |r| r.get(2))?))
            .unwrap();
        Arc::new(Self {
            database,
            catalog_down: false.into(),
            hide_plexus: false.into(),
            catalog_reads: 0.into(),
            watching: false.into(),
            generation: 0.into(),
            announce: Default::default(),
            catalog_edit: Default::default(),
            synced: false.into(),
            connection: 1.into(),
            target_pins: Default::default(),
            refused_flow: Default::default(),
            epochs: Default::default(),
            sent: Default::default(),
            routes: Default::default(),
            event_fetches: Default::default(),
        })
    }

    fn writer_probe(&self) -> rusqlite::Connection {
        let conn = crate::sqlite::open(&self.database).unwrap();
        conn.busy_timeout(std::time::Duration::ZERO).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE; ROLLBACK;")
            .expect("no scope network call may run while Basal holds the store writer");
        conn
    }
}

impl Transport for ScopeDaemon {
    fn flow_scope_session(&self) -> Option<ScopeSession> {
        Some(ScopeSession {
            connection: self.connection.load(Ordering::SeqCst),
            synced: self.synced.load(Ordering::SeqCst),
        })
    }

    fn catalog(&self) -> Result<Value, WireError> {
        let conn = self.writer_probe();
        self.catalog_reads.fetch_add(1, Ordering::SeqCst);
        if let Some(edit) = self.catalog_edit.lock().unwrap().as_mut() {
            edit(&conn);
        }
        if self.catalog_down.load(Ordering::SeqCst) {
            return Err(WireError::NeverSent("catalog unavailable".into()));
        }
        let generation = self.generation.load(Ordering::SeqCst);
        let plexus = if self.hide_plexus.load(Ordering::SeqCst) {
            Vec::new()
        } else {
            vec!["flow-scopes/v1"]
        };
        Ok(json!({"generation":generation,"modules":[
            {"module_id":"prefrontal","capabilities":{"provides":["flow-scopes/v1"]}},
            {"module_id":"striatum","capabilities":{"provides":["call-modes/v1"]}},
            {"module_id":"plexus","capabilities":{"provides":plexus}},
            {"module_id":"synapse","capabilities":{"provides":["call-modes/v1"]}},
            {"module_id":"magic-context","capabilities":{"provides":["flow-scopes/v1"]},
             "roles":[{"role":"management_surface","operations":[{"name":"events_get","kind":"query"}],
                       "config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}]},
            {"module_id":"without-flow-support"}
        ]}))
    }

    fn on_catalog_change(&self, notify: Arc<dyn Fn() + Send + Sync>) {
        *self.announce.lock().unwrap() = Some(notify);
    }

    fn cached_catalog_snapshot(
        &self,
    ) -> Option<Arc<basal_host::catalog_snapshot::CatalogSnapshot>> {
        self.watching.load(Ordering::SeqCst).then(|| {
            basal_host::catalog_snapshot::CatalogSnapshot::from_value(self.catalog().unwrap())
                .unwrap()
        })
    }

    fn publish_flow_scopes(
        &self,
        session: ScopeSession,
        records: Vec<ScopeRecord>,
        ends: Vec<ScopeEnd>,
    ) -> Result<Vec<ScopeRecordResult>, WireError> {
        let conn = self.writer_probe();
        for end in &ends {
            let ended: Option<i64> = conn
                .query_row(
                    "SELECT ended_at_ms FROM flow_scope_sessions WHERE ref=?1 AND epoch=?2",
                    rusqlite::params![end.scope_ref, i64::try_from(end.scope_epoch).unwrap()],
                    |row| row.get(0),
                )
                .unwrap();
            assert!(
                ended.is_some(),
                "the end epoch must be persisted before publication"
            );
        }
        if !session.synced {
            assert!(!self.synced.swap(true, Ordering::SeqCst));
        }
        let refused = self.refused_flow.lock().unwrap();
        let replies = records.iter().map(|record| {
            let failed = refused.is_some() && refused.as_ref() == record.attributes.flow_id.as_ref();
            let mut reply = json!({"ref":record.scope_ref,"scope_epoch":record.scope_epoch,"outcome":"created","version":1});
            if failed { reply["outcome"] = json!("refused"); reply["code"] = json!("test_record_refused"); }
            else {
                let mut epochs = self.epochs.lock().unwrap();
                let highest = epochs.entry(record.scope_ref.clone()).or_default();
                if record.scope_epoch < *highest {
                    reply["outcome"] = json!("refused");
                    reply["code"] = json!("scope_epoch_regressed");
                } else {
                    *highest = record.scope_epoch;
                }
            }
            serde_json::from_value(reply).unwrap()
        }).collect();
        self.sent.lock().unwrap().push(Published {
            full: !session.synced,
            records,
            ends,
        });
        Ok(replies)
    }
    fn configure_flow(&self, key: &str, scope: Option<RegisteredScope>) {
        self.routes.lock().unwrap().configure(key, scope);
    }
    fn retained_target_pin(
        &self,
        session: ScopeSession,
        run: &str,
        agent: &str,
        now: i64,
    ) -> Option<TargetScope> {
        let current = self.flow_scope_session()?;
        if !current.synced || !session.synced || session.connection != current.connection {
            return None;
        }
        self.target_pins
            .lock()
            .unwrap()
            .get(&(run.into(), agent.into()))
            .filter(|pin| pin.expires_at_ms > now)
            .cloned()
    }
    fn provider_ready(&self, key: &str, module: &str, action: &str) -> Result<(), FlowRefusal> {
        self.routes.lock().unwrap().ready(key, module, action)
    }
    fn flow_head_configured(&self, key: &str) -> bool {
        self.routes.lock().unwrap().targets(key).is_some()
    }
    fn management_for_flow(
        &self,
        key: &str,
        module: &str,
        op: &str,
        params: Value,
    ) -> Result<Value, WireError> {
        assert_eq!((module, op), ("magic-context", "events_get"));
        let target = subc_protocol::RouteTarget::ManagementSurface {
            module_id: module.into(),
        };
        self.routes.lock().unwrap().route(key, &target, |_| Ok(1))?;
        self.event_fetches
            .lock()
            .unwrap()
            .push((key.into(), params.clone()));
        Ok(json!({"body": EVENT_BODY, "digest": event_body_digest(),
            "event_key": params["event_key"], "event_name": params["event_name"]}))
    }
    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("scope publisher made an unexpected management call")
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("scope publisher made an unexpected tool call")
    }
}

fn seed(rt: &Runtime, flow: &str, manifest: &str, approved: bool) {
    let hash = crate::ids::code_hash("return 1", manifest);
    rt.store().write(|tx| {
        tx.execute("INSERT INTO flows(flow_id,approved_version,created_at) VALUES(?1,?2,0)", rusqlite::params![flow,approved.then_some(1)])?;
        tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at,approved_at,install_id)
            VALUES(?1,1,?2,?3,'return 1','operator',?4,?5,0,?6,?7)",
            rusqlite::params![flow,hash.as_slice(),manifest,approved.then_some("approved"),if approved { "approved" } else { "validated" },approved.then_some(0),format!("install-{flow}")])?;
        Ok(())
    }).unwrap();
}

fn seed_bound_instance(rt: &Runtime) {
    let manifest = r#"{"ops":[{"module":"$params.module"}]}"#;
    let hash = crate::ids::code_hash("return 1", manifest);
    rt.store().write(|tx| {
        tx.execute("INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
            VALUES('parent',1,'return 1',?1,?2,0)", rusqlite::params![manifest,hash.as_slice()])?;
        tx.execute("INSERT INTO package_approvals(package,version,state,code_hash,install_id)
            VALUES('parent',1,'approved',?1,'parent-install')", [hash.as_slice()])?;
        tx.execute("INSERT INTO flows(flow_id,owner,approved_version,created_at,package)
            VALUES('instance','ALF',1,0,'parent')", [])?;
        tx.execute("INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES('instance',1,'id-instance')", [])?;
        tx.execute("INSERT INTO template_instances(flow_id,params,expires_at,grant_guards)
            VALUES('instance',?1,?2,'[]')",
            rusqlite::params![r#"{"module":"plexus","label":"before"}"#, i64::MAX])?;
        Ok(())
    }).unwrap();
}

fn set_bound_module(conn: &rusqlite::Connection, module: &str) {
    conn.execute(
        "UPDATE template_instances SET params=json_set(params, '$.module', ?1) WHERE flow_id='instance'",
        [module],
    )
    .unwrap();
}

const EVENT_BODY: &str = r#"{"changed":true}"#;
const EVENT_AGENT: &str = "agent_0123456789abcdef";

fn event_body_digest() -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(EVENT_BODY))
}

fn scoped_event_fixture() -> (TestRuntime, Arc<ScopeDaemon>) {
    let mut daemon = None;
    let fixture = TestRuntime::with_host_factory(|store| {
        let wire = ScopeDaemon::for_store(&store);
        daemon = Some(wire.clone());
        let catalog = Arc::new(basal_host::subc_catalog::SubcCatalog::new(wire.clone()));
        Arc::new(basal_host::routing::ModuleOpsHost::new(wire, catalog))
    });
    fixture.catalog.add_agent(EVENT_AGENT);
    fixture.catalog.set_op(
        "magic-context",
        "events_get",
        basal_host::OpDecl {
            kind: Some(basal_host::OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    fixture.catalog.set_event(
        "magic-context",
        "memory_keeper_list",
        1,
        basal_host::EventDecl {
            headers: vec!["agent".into()],
            origin: basal_host::EventOrigin::External,
            body: basal_host::EventBody::Resolved {
                resolve_op: "events_get".into(),
            },
        },
    );
    (fixture, daemon.unwrap())
}

fn event_manifest(id: &str, version: u32) -> Value {
    json!({
        "id": id, "version": version,
        "purpose": "Receive an event for an agent.",
        "explanation": "Fetches the body of a matching event before the script runs.",
        "trigger": {"events":[{"module":"magic-context","name":"memory_keeper_list",
            "version":1,"match":{"agent":EVENT_AGENT}}]},
        "ops": [{"module":"magic-context","op":"events_get"}]
    })
}

fn assert_scoped_event_fetch(rt: &Runtime, daemon: &Arc<ScopeDaemon>, flow: &str, route: &str) {
    use crate::test_support::{ScriptedWorker, logs::CapturedLogs};
    use basal_proto::{ActivationResult, JsonText, ParentMessage, WorkerMessage};

    let wire: Arc<dyn Transport> = daemon.clone();
    rt.start_flow_scope_authority(&wire);
    assert!(!ScopePublisher::default().reconcile(rt, wire.as_ref()));
    let notice = crate::events::Notice {
        published_at_ms: rt.config().clock.now_ms(),
        subject: "ck.account.event.magic-context.memory_keeper_list.v1".into(),
        event_key: "matching-event".into(),
        digest: event_body_digest(),
        headers: [("agent".into(), EVENT_AGENT.into())].into(),
    };
    assert_eq!(rt.admit_events(&[notice]).unwrap().admitted, 1);
    let (run_id, _) = rt.startable().unwrap().pop().expect("admitted run");
    assert_eq!(rt.run(&run_id).unwrap().flow_id, flow);
    let mut worker = ScriptedWorker::new(vec![WorkerMessage::Finished {
        activation_id: 0,
        result: ActivationResult::Completed {
            value: JsonText::null(),
        },
    }]);
    let logs = CapturedLogs::default();
    let end = rt.activate(&run_id, &mut worker).unwrap();
    assert_eq!(
        *daemon.event_fetches.lock().unwrap(),
        [(
            route.into(),
            json!({"event_key":"matching-event","event_name":"memory_keeper_list","version":1})
        )],
        "event body was not fetched on the registered route: {end:?}, {:?}",
        logs.0.lock().unwrap()
    );
    assert!(matches!(
        worker.sent.first(),
        Some(ParentMessage::Activate(request))
            if serde_json::from_str::<Value>(request.trigger.as_str()).unwrap()["event"]["body"]
                == json!({"changed":true})
    ));
    assert_eq!(rt.run(&run_id).unwrap().state, crate::RunState::Succeeded);
}

#[test]
fn install_approved_catalog_event_body_uses_pinned_scope_route() {
    use crate::{catalog_consumer::Root, packages::PackageReconciler};
    use basal_host::flow_scope::catalog_flow_route_key;

    let (fixture, daemon) = scoped_event_fixture();
    let rt = &fixture.rt;
    let package = "example--flow-event";
    let mut manifest = event_manifest(package, 2);
    manifest["trigger"]["events"][0]["match"]["agent"] = json!("$self");
    let root = rt
        .prepare_catalog_root(Root {
            item_id: "@example/flow-event".into(),
            incarnation: "fixture".into(),
            catalog_semver: "2.0.0".into(),
            archive_sha256: "00".repeat(32),
            package: package.into(),
            version: 2,
            script: "return trigger.event.body;".into(),
            manifest: manifest.to_string(),
        })
        .unwrap();
    rt.commit_catalog_generation(
        rt.catalog_progress().unwrap().committed,
        "event-package",
        &[root],
        &[],
    )
    .unwrap();
    let copy = rt
        .ensure_catalog_instance(
            PackageReconciler::Core,
            package,
            EVENT_AGENT,
            1,
            Default::default(),
        )
        .unwrap();
    assert_eq!(copy["approval"]["kind"], "catalog_install");
    let flow = copy["flow_id"].as_str().unwrap();
    let install: String = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT serving_install_id FROM catalog_copies WHERE flow_id=?1",
                [flow],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_scoped_event_fetch(
        rt,
        &daemon,
        flow,
        &catalog_flow_route_key(flow, 2, &install),
    );
}

#[test]
fn ordinary_event_body_uses_version_scope_route() {
    let (fixture, daemon) = scoped_event_fixture();
    let rt = &fixture.rt;
    let flow = "own-event";
    let installed = rt
        .install(&crate::InstallRequest {
            script: "return trigger.event.body;".into(),
            author: crate::decisions::LOCAL_AUTHOR.into(),
            loop_override: false,
            manifest: event_manifest(flow, 1).to_string(),
        })
        .unwrap();
    rt.approve(flow, 1, &installed.code_hash, "test-approved")
        .unwrap();
    assert_scoped_event_fetch(
        rt,
        &daemon,
        flow,
        &basal_host::flow_scope::flow_route_key(flow, 1),
    );
}

#[test]
fn scope_publisher_skips_writer_for_exactly_published_heads() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    seed(rt, "stable", "{}", true);
    let daemon = ScopeDaemon::new(rt);
    let mut publisher = ScopePublisher::default();
    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    assert_eq!(daemon.sent.lock().unwrap()[0].records.len(), 1);

    let writes = rt.store().write_transactions_for_test();
    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    assert_eq!(daemon.sent.lock().unwrap().len(), 1);
}

#[test]
fn scope_publisher_updates_published_heads_after_catalog_agent_and_connection_changes() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    seed(rt, "stable", r#"{"ops":[{"module":"plexus"}]}"#, true);
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET author='scope-owner' WHERE flow_id='stable'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    fixture.catalog.add_named_agent("ALF", "scope-owner");
    let daemon = ScopeDaemon::new(rt);
    let mut publisher = ScopePublisher::default();
    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    assert_eq!(
        daemon.sent.lock().unwrap()[0].records[0]
            .attributes
            .agent_id
            .as_deref(),
        Some("ALF")
    );

    daemon.hide_plexus.store(true, Ordering::SeqCst);
    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    assert_eq!(
        daemon.sent.lock().unwrap()[1].records[0].carriers[0]
            .targets
            .as_ref()
            .unwrap(),
        &["prefrontal", "striatum"]
    );

    fixture.catalog.add_named_agent("SYNAPSE", "scope-owner");
    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    assert_eq!(
        daemon.sent.lock().unwrap()[2].records[0]
            .attributes
            .agent_id
            .as_deref(),
        Some("SYNAPSE")
    );

    daemon.connection.fetch_add(1, Ordering::SeqCst);
    daemon.synced.store(false, Ordering::SeqCst);
    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    let sent = daemon.sent.lock().unwrap();
    assert!(sent[3].full);
    assert_eq!(sent[3].records.len(), 1);
    assert!(sent[3].records[0].scope_epoch > sent[2].records[0].scope_epoch);
}

#[test]
fn scope_publisher_rechecks_published_heads_changed_during_lookup() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    seed_bound_instance(rt);
    let daemon = ScopeDaemon::new(rt);
    let mut publisher = ScopePublisher::default();
    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    *daemon.catalog_edit.lock().unwrap() = Some(Box::new(|conn| set_bound_module(conn, "synapse")));

    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    assert_eq!(daemon.catalog_reads.load(Ordering::SeqCst), 3);
    let sent = daemon.sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(
        sent[1].records[0].carriers[0].targets.as_ref().unwrap(),
        &["prefrontal", "striatum", "synapse"]
    );
}

#[test]
fn scope_publisher_reports_target_expiry_and_unsent_ends_with_unchanged_heads() {
    let mut fixture = TestRuntime::new();
    let clock = crate::Clock::manual(0);
    Arc::make_mut(&mut fixture.rt.config).clock = clock.clone();
    let rt = &fixture.rt;
    seed(rt, "stable", "{}", true);
    let daemon = ScopeDaemon::new(rt);
    let mut publisher = ScopePublisher::default();
    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    rt.store().write(|tx| {
        tx.execute("INSERT INTO flow_scope_sessions(ref,epoch,flow_id,version,install_id,incarnation,agent_id,expires_at_ms)
              VALUES('target',100,'stable',1,'install-stable',0,'ALF',100)", [])?;
        Ok(())
    }).unwrap();
    let writes = rt.store().write_transactions_for_test();
    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    assert_eq!(rt.store().write_transactions_for_test(), writes);

    clock.set(100);
    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    assert_eq!(
        daemon.sent.lock().unwrap()[1].ends,
        [ScopeEnd::new("target", 100)]
    );
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE flow_scope_sessions SET end_sent=0 WHERE ref='target'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    assert_eq!(
        daemon.sent.lock().unwrap()[2].ends,
        [ScopeEnd::new("target", 100)]
    );
}

/// Puts the record counter back to a value from before every record, as an
/// older copy of the store does.
fn restore_epoch_counter(rt: &Runtime) {
    rt.store()
        .write(|tx| {
            tx.execute("UPDATE meta SET value=0 WHERE key='flow_scope_epoch'", [])?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn access_record_numbers_go_on_rising_after_an_older_store_was_put_back() {
    let mut fixture = TestRuntime::new();
    let clock = crate::Clock::manual(1_800_000_000_000);
    Arc::make_mut(&mut fixture.rt.config).clock = clock.clone();
    let rt = &fixture.rt;
    for flow in ["one", "two"] {
        seed(rt, flow, "{}", true);
    }
    let daemon = ScopeDaemon::new(rt);
    let mut publisher = ScopePublisher::default();
    assert!(!publisher.reconcile(rt, daemon.as_ref()));

    clock.advance(1_000);
    restore_epoch_counter(rt);
    daemon.connection.fetch_add(1, Ordering::SeqCst);
    daemon.synced.store(false, Ordering::SeqCst);
    assert!(!ScopePublisher::default().reconcile(rt, daemon.as_ref()));
    assert!(rt.flow_scope_issues().is_empty());
    let sent = daemon.sent.lock().unwrap();
    assert_eq!(sent.len(), 2, "no record was refused");
    let epochs: std::collections::BTreeSet<_> =
        sent[1].records.iter().map(|r| r.scope_epoch).collect();
    assert_eq!(epochs, [1_800_000_001_000, 1_800_000_001_001].into());
}

#[test]
fn an_access_record_refused_for_its_number_is_sent_again_once_with_a_higher_one() {
    let mut fixture = TestRuntime::new();
    let clock = crate::Clock::manual(1_800_000_000_000);
    Arc::make_mut(&mut fixture.rt.config).clock = clock.clone();
    let rt = &fixture.rt;
    seed(rt, "one", "{}", true);
    let daemon = ScopeDaemon::new(rt);
    assert!(!ScopePublisher::default().reconcile(rt, daemon.as_ref()));

    // The first record was numbered while the clock was an hour ahead.
    clock.advance(-3_600_000);
    restore_epoch_counter(rt);
    daemon.connection.fetch_add(1, Ordering::SeqCst);
    daemon.synced.store(false, Ordering::SeqCst);
    let mut publisher = ScopePublisher::default();
    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    assert!(rt.flow_scope_issues().is_empty());
    assert!(
        rt.shared
            .flow_head_slots
            .lock()
            .unwrap()
            .contains(&basal_host::flow_scope::flow_route_key("one", 1))
    );
    assert_eq!(daemon.sent.lock().unwrap().len(), 3);
    // The record in force is the accepted one, so nothing is left to do.
    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    assert_eq!(daemon.sent.lock().unwrap().len(), 3);

    // A daemon that goes on refusing is asked twice in a pass, not more.
    for highest in daemon.epochs.lock().unwrap().values_mut() {
        *highest = u64::MAX;
    }
    daemon.connection.fetch_add(1, Ordering::SeqCst);
    daemon.synced.store(false, Ordering::SeqCst);
    assert!(publisher.reconcile(rt, daemon.as_ref()));
    assert_eq!(daemon.sent.lock().unwrap().len(), 5);
}

#[test]
fn ended_access_records_are_deleted_a_day_after_the_daemon_knows() {
    const HOUR: i64 = 60 * 60 * 1000;
    let mut fixture = TestRuntime::new();
    let clock = crate::Clock::manual(0);
    Arc::make_mut(&mut fixture.rt.config).clock = clock.clone();
    let rt = &fixture.rt;
    seed(rt, "stable", "{}", true);
    let daemon = ScopeDaemon::new(rt);
    let mut publisher = ScopePublisher::default();
    let reconnect = |publisher: &mut ScopePublisher| {
        daemon.connection.fetch_add(1, Ordering::SeqCst);
        daemon.synced.store(false, Ordering::SeqCst);
        assert!(!publisher.reconcile(rt, daemon.as_ref()));
        daemon.sent.lock().unwrap().last().unwrap().records[0].clone()
    };
    let first = reconnect(&mut publisher);
    let second = reconnect(&mut publisher);
    assert_eq!(first.scope_ref, second.scope_ref);
    rt.store()
        .write(|tx| {
            tx.execute_batch(
                "WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<1500)
                 INSERT INTO flow_scope_sessions(ref,epoch,flow_id,version,install_id,incarnation,agent_id,expires_at_ms,ended_at_ms,end_sent)
                   SELECT 'target/'||n,1000+n,'stable',1,'install-stable',0,'ALF',1,1,1 FROM seq;
                 INSERT INTO flow_scope_sessions(ref,epoch,flow_id,version,install_id,incarnation,agent_id,expires_at_ms,ended_at_ms,end_sent)
                   VALUES ('target/unsent',1,'stable',1,'install-stable',0,'ALF',1,1,0),
                          ('target/later',1,'stable',1,'install-stable',0,'ALF',1,2*3600000,1);",
            )?;
            Ok(())
        })
        .unwrap();
    let left = |at: i64| -> i64 {
        clock.set(at);
        rt.enforce_deadlines().unwrap();
        rt.store()
            .read(
                |c| Ok(c.query_row("SELECT count(*) FROM flow_scope_sessions", [], |r| r.get(0))?),
            )
            .unwrap()
    };
    // The live record, its ended predecessor and the 1,502 inserted ones.
    assert_eq!(left(24 * HOUR - 1), 1504);
    assert_eq!(left(25 * HOUR), 504, "one batch");
    assert_eq!(left(25 * HOUR + 1000), 3, "the rest follows a second later");
    let kept: Vec<String> = rt
        .store()
        .read(|c| {
            Ok(
                c.prepare("SELECT ref FROM flow_scope_sessions ORDER BY ref")?
                    .query_map([], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?,
            )
        })
        .unwrap();
    assert_eq!(
        kept,
        [second.scope_ref.as_str(), "target/later", "target/unsent"]
    );
    let third = reconnect(&mut publisher);
    assert_eq!(third.scope_ref, first.scope_ref);
    assert!(third.scope_epoch > second.scope_epoch);
}

#[test]
fn scope_publisher_ignores_unused_binding_changes() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    seed_bound_instance(rt);
    let daemon = ScopeDaemon::new(rt);
    *daemon.catalog_edit.lock().unwrap() = Some(Box::new(|conn| {
        conn.execute(
            "UPDATE template_instances SET params=?1 WHERE flow_id='instance'",
            [r#"{"module":"plexus","label":"after"}"#],
        )
        .unwrap();
    }));

    assert!(
        !ScopePublisher::default().reconcile(rt, daemon.as_ref()),
        "an unused binding must not abort publication: {:?}",
        rt.flow_scope_issues()
    );
    assert_eq!(daemon.catalog_reads.load(Ordering::SeqCst), 1);
    let sent = daemon.sent.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].records.len(), 1);
    assert_eq!(
        sent[0].records[0].carriers[0].targets.as_ref().unwrap(),
        &["plexus", "prefrontal", "striatum"]
    );
}

#[test]
fn scope_publisher_retries_changed_extracted_targets() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    seed_bound_instance(rt);
    let daemon = ScopeDaemon::new(rt);
    *daemon.catalog_edit.lock().unwrap() = Some(Box::new(|conn| set_bound_module(conn, "synapse")));

    assert!(!ScopePublisher::default().reconcile(rt, daemon.as_ref()));
    assert_eq!(daemon.catalog_reads.load(Ordering::SeqCst), 2);
    assert!(rt.flow_scope_issues().is_empty());
    let sent = daemon.sent.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].records.len(), 1);
    assert_eq!(
        sent[0].records[0].carriers[0].targets.as_ref().unwrap(),
        &["prefrontal", "striatum", "synapse"]
    );
}

#[test]
fn scope_publisher_defers_when_inputs_keep_changing() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    seed_bound_instance(rt);
    let daemon = ScopeDaemon::new(rt);
    let mut next = "synapse";
    *daemon.catalog_edit.lock().unwrap() = Some(Box::new(move |conn| {
        set_bound_module(conn, next);
        next = if next == "synapse" {
            "plexus"
        } else {
            "synapse"
        };
    }));
    let mut publisher = ScopePublisher::default();
    for pass in 1..=3 {
        assert!(
            !publisher.reconcile(rt, daemon.as_ref()),
            "baseline contention must use the short interval"
        );
        assert_eq!(daemon.catalog_reads.load(Ordering::SeqCst), 3 * pass);
        assert!(daemon.sent.lock().unwrap().is_empty());
        let issues = rt.flow_scope_issues();
        if pass < 3 {
            assert!(issues.is_empty());
        } else {
            assert_eq!(issues.len(), 1);
            assert_eq!(issues[0].code, "scope_inputs_busy");
            assert!(issues[0].message.starts_with("Basal flow-scope inputs"));
        }
    }
    let edit = daemon.catalog_edit.lock().unwrap().take();
    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    assert_eq!(daemon.catalog_reads.load(Ordering::SeqCst), 10);
    assert!(rt.flow_scope_issues().is_empty());
    assert_eq!(daemon.sent.lock().unwrap().len(), 1);

    *daemon.catalog_edit.lock().unwrap() = edit;
    assert!(!publisher.reconcile(rt, daemon.as_ref()));
    assert_eq!(daemon.catalog_reads.load(Ordering::SeqCst), 13);
    assert!(rt.flow_scope_issues().is_empty());
    assert_eq!(daemon.sent.lock().unwrap().len(), 1);
}

#[test]
fn scope_publisher_reads_and_persists_outside_wire_and_only_activates_configured_head() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    for flow in ["needed", "other", "pending"] {
        seed(rt, flow, "{}", flow != "pending");
    }
    let run = rt
        .fixture_run(
            "queued",
            "needed",
            1,
            "return 1",
            "{}",
            crate::run_records::State::new(0),
        )
        .unwrap();
    assert!(matches!(
        rt.check_install_gate(&run).unwrap(),
        Gate::Deferred
    ));
    let daemon = ScopeDaemon::new(rt);
    let wire: Arc<dyn Transport> = daemon.clone();
    rt.start_flow_scope_authority(&wire);
    let mut publisher = ScopePublisher::default();
    daemon.catalog_down.store(true, Ordering::SeqCst);
    assert!(publisher.reconcile(rt, wire.as_ref()));
    assert!(daemon.sent.lock().unwrap().is_empty());
    assert_eq!(rt.flow_scope_issues()[0].code, "scope_catalog_unavailable");
    daemon.catalog_down.store(false, Ordering::SeqCst);
    *daemon.refused_flow.lock().unwrap() = Some("needed".into());
    assert!(publisher.reconcile(rt, wire.as_ref()));
    assert_eq!(rt.flow_scope_issues()[0].code, "test_record_refused");
    assert!(matches!(
        rt.check_install_gate(&run).unwrap(),
        Gate::Deferred
    ));
    assert!(
        rt.shared
            .flow_head_slots
            .lock()
            .unwrap()
            .contains(&basal_host::flow_scope::flow_route_key("other", 1))
    );
    let initial = {
        let sent = daemon.sent.lock().unwrap();
        assert!(sent[0].full);
        assert_eq!(sent[0].records.len(), 2);
        sent[0]
            .records
            .iter()
            .find(|record| record.attributes.flow_id.as_deref() == Some("needed"))
            .unwrap()
            .clone()
    };
    *daemon.refused_flow.lock().unwrap() = None;
    assert!(!publisher.reconcile(rt, wire.as_ref()));
    assert!(rt.flow_scope_issues().is_empty());
    assert!(matches!(rt.check_install_gate(&run).unwrap(), Gate::Open));
    assert!(!daemon.sent.lock().unwrap()[1].full);
    rt.store()
        .write(|tx| {
            crate::install::revoke(tx, "needed", 1, "test", 1)?;
            Ok(())
        })
        .unwrap();
    assert!(!publisher.reconcile(rt, wire.as_ref()));
    assert!(daemon.sent.lock().unwrap()[2].ends.iter().any(|end| end.scope_ref == initial.scope_ref && end.scope_epoch == initial.scope_epoch));
    daemon.connection.fetch_add(1, Ordering::SeqCst);
    daemon.synced.store(false, Ordering::SeqCst);
    let mut restarted = ScopePublisher::default();
    assert!(!restarted.reconcile(rt, wire.as_ref()));
    let sent = daemon.sent.lock().unwrap();
    assert!(sent[3].full);
    assert_eq!(sent[3].records.len(), 1);
    assert_eq!(
        sent[3].records[0].attributes.flow_id.as_deref(),
        Some("other")
    );
    assert!(
        sent[3].records[0].scope_epoch
            > sent[0]
                .records
                .iter()
                .find(|record| record.attributes.flow_id.as_deref() == Some("other"))
                .unwrap()
                .scope_epoch
    );
}

#[test]
fn scope_target_modules_match_prefrontal_manifest_cases() {
    let core = basal_host::core_identity::CORE_MODULE;
    for (manifest, bindings, expected) in [
        (
            json!({"llm":{},"browser":{"origins":["https://example.com"]},"ops":[{"module":"plexus","op":"read"},{"module":"broca","op":"send"}],"carriers":[{"principal":{"kind":"direct"}}]}),
            None,
            vec!["broca", "cerebellum", "plexus", core],
        ),
        (
            json!({"ops":[{"module":"prefrontal-core","op":"work.unsettled"}],"trigger":{"events":[{"module":"prefrontal-core","event":"route_fact"}]}}),
            None,
            vec![core],
        ),
        (
            json!({"trigger":{"events":[{"module":"plexus","name":"github_ci_job_failed","version":1},{"module":"plexus","name":"github_pr_changed","version":1},{"module":"entorhinal","name":"changed","version":1}]},"ops":[{"module":"plexus","op":"read"}]}),
            None,
            vec!["entorhinal", "plexus", core],
        ),
        (
            json!({"trigger":{"events":[{"module":"$params.provider","name":"changed","version":1}]}}),
            Some(json!({"provider":"synapse"})),
            vec![core, "synapse"],
        ),
    ] {
        assert_eq!(
            source::target_modules(&manifest, bindings.as_ref())
                .unwrap()
                .into_iter()
                .collect::<Vec<_>>(),
            expected
        );
    }
    let ops: Vec<_> = (0..16)
        .map(|i| json!({"module":format!("target-{i}"),"op":"read"}))
        .collect();
    assert_eq!(
        source::target_modules(&json!({"ops":ops}), None)
            .unwrap_err()
            .refusal_code(),
        Some("flow_scope_too_many_targets")
    );
    assert_eq!(
        source::target_modules(
            &json!({"ops":[{"module":"$params.module"}]}),
            Some(&json!({})),
        )
        .unwrap_err()
        .refusal_code(),
        Some("flow_scope_param_invalid")
    );
}

#[test]
fn scope_publisher_keeps_only_live_pending_instances_and_uses_bound_targets() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    let manifest =
        json!({"ops":[{"module":"$params.module"},{"module":"without-flow-support"}]}).to_string();
    let hash = crate::ids::code_hash("return 1", &manifest);
    rt.store().write(|tx| {
        tx.execute("INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
            VALUES('parent',1,'return 1',?1,?2,0)", rusqlite::params![manifest,hash.as_slice()])?;
        tx.execute("INSERT INTO package_approvals(package,version,state,code_hash,install_id)
            VALUES('parent',1,'pending',?1,'parent-install')", [hash.as_slice()])?;
        for (flow, module) in [("one", "plexus"), ("two", "synapse")] {
            tx.execute("INSERT INTO flows(flow_id,owner,approved_version,created_at,package) VALUES(?1,'ALF',1,0,'parent')", [flow])?;
            tx.execute("INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES(?1,1,?2)", rusqlite::params![flow,format!("id-{flow}")])?;
            tx.execute("INSERT INTO template_instances(flow_id,params,expires_at,grant_guards) VALUES(?1,?2,?3,'[]')",
                rusqlite::params![flow,json!({"module":module}).to_string(),i64::MAX])?;
        }
        Ok(())
    }).unwrap();
    let run = rt
        .fixture_run(
            "legacy",
            "one",
            1,
            "return 1",
            &manifest,
            crate::run_records::State::new(0),
        )
        .unwrap();
    let daemon = ScopeDaemon::new(rt);
    let wire: Arc<dyn Transport> = daemon.clone();
    rt.start_flow_scope_authority(&wire);
    let mut publisher = ScopePublisher::default();
    assert!(!publisher.reconcile(rt, wire.as_ref()));
    {
        let sent = daemon.sent.lock().unwrap();
        assert_eq!(sent[0].records.len(), 1);
        let record = &sent[0].records[0];
        assert_eq!(record.attributes.flow_install_id.as_deref(), Some("id-one"));
        assert_eq!(
            record.attributes.flow_code_hash,
            Some(crate::ids::hex(&hash))
        );
        assert_eq!(record.attributes.agent_id.as_deref(), Some("ALF"));
        assert!(record.attributes.delegates);
        assert_eq!(
            record.carriers[0].targets.as_ref().unwrap(),
            &["plexus", "prefrontal", "striatum"]
        );
    }
    assert!(matches!(
        rt.check_install_gate(&run).unwrap(),
        Gate::Deferred
    ));
    rt.store().write(|tx| {
        tx.execute("UPDATE package_approvals SET state='approved',catalog_held=1 WHERE package='parent'", [])?;
        Ok(())
    }).unwrap();
    assert!(!publisher.reconcile(rt, wire.as_ref()));
    {
        let sent = daemon.sent.lock().unwrap();
        assert_eq!(sent[1].records.len(), 1);
        let record = &sent[1].records[0];
        assert_eq!(record.attributes.flow_install_id.as_deref(), Some("id-two"));
        assert_eq!(
            record.carriers[0].targets.as_ref().unwrap(),
            &["prefrontal", "striatum", "synapse"]
        );
    }
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE template_instances SET expires_at=0 WHERE flow_id='one'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(!publisher.reconcile(rt, wire.as_ref()));
    let sent = daemon.sent.lock().unwrap();
    assert_eq!(sent[2].ends[0].scope_ref, sent[0].records[0].scope_ref);
}

#[test]
fn scope_target_lease_enforces_audience_and_prefrontal_window() {
    use basal_host::{CallRequest, target_scope::TargetCall};
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    let manifest = json!({"audience":{"kind":"agent","id":"ALF"},"deadline":"2m",
        "ops":[{"module":"plexus","op":"send","for_target":"delegate"}]})
    .to_string();
    seed(rt, "target-flow", &manifest, true);
    let daemon = ScopeDaemon::new(rt);
    let wire: Arc<dyn Transport> = daemon.clone();
    rt.start_flow_scope_authority(&wire);
    let mut publisher = ScopePublisher::default();
    assert!(!publisher.reconcile(rt, wire.as_ref()));
    let session = daemon.flow_scope_session().unwrap();
    let request = CallRequest {
        flow_id: "target-flow".into(),
        flow_version: Some(1),
        run_id: "run".into(),
        position: 1,
        kind: basal_proto::CallKind::OpFor {
            module: "plexus".into(),
            op: "send".into(),
        },
        args: basal_proto::JsonText::new("{}").unwrap(),
        idempotency_key: "key".into(),
        attempt: 1,
    };
    let now = rt.config.clock.now_ms();
    let mut call = TargetCall {
        agent: "SYNAPSE".into(),
        version: 1,
        expires_at_ms: now + 100_000,
        args: json!({}),
        replay: false,
    };
    let result = || rt.authorize_target(wire.as_ref(), &request, &call, session, None);
    assert!(
        matches!(result(), Err(error) if error.refusal_code() == Some("sink_target_not_in_audience"))
    );
    call.agent = "ALF".into();
    call.expires_at_ms = now + 250_000;
    assert!(
        matches!(rt.authorize_target(wire.as_ref(), &request, &call, session, None), Err(error) if error.refusal_code() == Some("scope_expiry_too_far"))
    );
    call.expires_at_ms = now + 100_000;
    let first = rt
        .authorize_target(wire.as_ref(), &request, &call, session, None)
        .unwrap();
    assert!(first.scope.delegates);
    assert_eq!(
        first.targets.into_iter().collect::<Vec<_>>(),
        ["plexus", "prefrontal"]
    );
    call.expires_at_ms = first.scope.expires_at_ms;
    let reused = rt
        .authorize_target(wire.as_ref(), &request, &call, session, None)
        .unwrap();
    assert_eq!(first.scope.scope_ref, reused.scope.scope_ref);
    assert_eq!(first.scope.epoch, reused.scope.epoch);
    rt.store()
        .write(|tx| {
            crate::install::revoke(tx, "target-flow", 1, "test", 1)?;
            Ok(())
        })
        .unwrap();
    assert!(
        matches!((first.verify_current)(), Err(error) if error.refusal_code() == Some("flow_not_approved"))
    );
    assert!(!publisher.reconcile(rt, wire.as_ref()));
}

#[test]
fn undo_denial_prevents_publishing_a_head_or_authorizing_a_target_lease() {
    use crate::restore_at_rest::undo::denial::fixture_denial;
    use basal_host::{CallRequest, flow_scope::flow_route_key, target_scope::TargetCall};

    for all_versions in [false, true] {
        let mut daemon_slot = None;
        let fixture = TestRuntime::with_host_factory(|store| {
            let daemon = ScopeDaemon::for_store(&store);
            daemon_slot = Some(daemon.clone());
            let wire: Arc<dyn Transport> = daemon;
            let catalog = Arc::new(basal_host::subc_catalog::SubcCatalog::new(wire.clone()));
            Arc::new(basal_host::routing::ModuleOpsHost::new(wire, catalog))
        });
        let rt = &fixture.rt;
        let manifest = json!({"audience":{"kind":"agent","id":"ALF"},"deadline":"2m",
            "ops":[{"module":"plexus","op":"send","for_target":"delegate"},{"module":"synapse","op":"read"}]})
        .to_string();
        seed(rt, "target-flow", &manifest, true);
        let daemon = daemon_slot.unwrap();
        let wire: Arc<dyn Transport> = daemon.clone();
        rt.start_flow_scope_authority(&wire);
        let mut publisher = ScopePublisher::default();
        let head = |version| daemon.flow_head_configured(&flow_route_key("target-flow", version));
        let authorize = |version| {
            rt.authorize_target(
                wire.as_ref(),
                &CallRequest {
                    flow_id: "target-flow".into(),
                    flow_version: Some(version),
                    run_id: "run".into(),
                    position: 1,
                    kind: basal_proto::CallKind::OpFor {
                        module: "plexus".into(),
                        op: "send".into(),
                    },
                    args: basal_proto::JsonText::new("{}").unwrap(),
                    idempotency_key: "key".into(),
                    attempt: 1,
                },
                &TargetCall {
                    agent: "ALF".into(),
                    version,
                    expires_at_ms: rt.config.clock.now_ms() + 100_000,
                    args: json!({}),
                    replay: false,
                },
                daemon.flow_scope_session().unwrap(),
                None,
            )
        };

        assert!(!publisher.reconcile(rt, wire.as_ref()));
        assert!(head(1));
        let first = authorize(1).unwrap();
        rt.store()
            .write(|tx| fixture_denial(tx, "target-flow", "install-target-flow", 1, all_versions))
            .unwrap();
        assert!(authorize(1).is_err());
        assert!((first.verify_current)().is_err());
        assert!(!publisher.reconcile(rt, wire.as_ref()));
        assert!(!head(1));

        rt.store().write(|tx| Ok(tx.execute_batch(
            "UPDATE installs SET install_id='successor',state='superseded' WHERE flow_id='target-flow' AND version=1;
             INSERT INTO installs (flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at,approved_at,install_id)
             SELECT flow_id,2,code_hash,manifest,script,author,approval_ref,'approved',installed_at,approved_at,'install-target-flow'
             FROM installs WHERE flow_id='target-flow' AND version=1;
             UPDATE flows SET approved_version=2 WHERE flow_id='target-flow';",
        )?)).unwrap();
        assert!(!publisher.reconcile(rt, wire.as_ref()));
        assert_eq!(head(2), !all_versions);
        assert_eq!(authorize(2).is_ok(), !all_versions);

        rt.store()
            .write(|tx| {
                Ok(tx.execute_batch(
                    "UPDATE installs SET state='superseded' WHERE flow_id='target-flow' AND version=2;
                     UPDATE installs SET state='approved' WHERE flow_id='target-flow' AND version=1;
                     UPDATE flows SET approved_version=1 WHERE flow_id='target-flow';",
                )?)
            })
            .unwrap();
        assert!(!publisher.reconcile(rt, wire.as_ref()));
        assert!(head(1));
        assert!(authorize(1).is_ok());
    }
}

#[test]
fn own_flow_self_scope_records_the_owner_and_leases_only_to_it() {
    use basal_host::{CallRequest, target_scope::TargetCall};
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    seed(
        rt,
        "own-target",
        &json!({"audience":{"kind":"agent","id":"$self"},
        "ops":[{"module":"plexus","op":"send","for_target":"delegate"}]})
        .to_string(),
        true,
    );
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET author='ALF' WHERE flow_id='own-target'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let daemon = ScopeDaemon::new(rt);
    let wire: Arc<dyn Transport> = daemon.clone();
    rt.start_flow_scope_authority(&wire);
    assert!(!ScopePublisher::default().reconcile(rt, wire.as_ref()));
    assert_eq!(
        daemon.sent.lock().unwrap()[0].records[0]
            .attributes
            .agent_id
            .as_deref(),
        Some("ALF")
    );
    let request = CallRequest {
        flow_id: "own-target".into(),
        flow_version: Some(1),
        run_id: "run".into(),
        position: 1,
        kind: basal_proto::CallKind::OpFor {
            module: "plexus".into(),
            op: "send".into(),
        },
        args: basal_proto::JsonText::new("{}").unwrap(),
        idempotency_key: "key".into(),
        attempt: 1,
    };
    let session = daemon.flow_scope_session().unwrap();
    let mut call = TargetCall {
        agent: "SYNAPSE".into(),
        version: 1,
        expires_at_ms: rt.config.clock.now_ms() + 1_000,
        args: json!({}),
        replay: false,
    };
    assert!(
        matches!(rt.authorize_target(wire.as_ref(), &request, &call, session, None), Err(error) if error.refusal_code() == Some("sink_target_not_in_audience"))
    );
    call.agent = "ALF".into();
    assert!(
        rt.authorize_target(wire.as_ref(), &request, &call, session, None)
            .is_ok()
    );
}
