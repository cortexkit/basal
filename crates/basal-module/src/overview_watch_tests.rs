use super::*;
use crate::module::{Hosts, ModuleConfig};
use crate::pool::{PoolConfig, ProcessSpawner};
use crate::process::WorkerLaunch;
use crate::serve::BasalHandler;
use basal_core::{Clock, Config, Durability, InstallGate, NoHooks};
use basal_host::{MockCatalog, MockConsent, mock::MockHost};
use std::sync::atomic::Ordering;
use subc_client_rs::test_support::{BindIdentity, Frame, FrameType, ModuleHarness, RouteTarget};
use subc_client_rs::{ModuleHandler, RouteBindRequest};
use subc_protocol::Principal;
use subc_protocol::peer::{OPERATOR_APP_CAPABILITY, OperatorApp, RouteBindPeer};

#[path = "overview_watch_scale.rs"]
mod scale;

#[path = "overview_watch_shared_tests.rs"]
mod shared;

#[path = "overview_watch_pool_tests.rs"]
mod pool;

#[path = "overview_watch_changes_tests.rs"]
mod changes;

#[path = "overview_watch_vector_tests.rs"]
mod vectors;

const T0: i64 = 1_777_593_600_000;
const WINDOW: Duration = Duration::from_secs(3);
const FLOW: &str = "flow-watch-synthetic";

fn legacy_watch_digest(digest: &mut Value, body: &Value) {
    let hash = |body| format!("{:x}", Sha256::digest(serde_json::to_vec(body).unwrap()));
    assert_eq!(*digest, hash(body));
    let mut legacy = body.clone();
    crate::phone_vector_rows::strip_new_phone_fields(&mut legacy);
    *digest = json!(hash(&legacy));
}

fn legacy_watch_snapshot(mut frame: Value) -> Value {
    let body = frame["body"].clone();
    legacy_watch_digest(&mut frame["digest"], &body);
    crate::phone_vector_rows::strip_new_phone_fields(&mut frame["body"]);
    frame
}

fn legacy_watch_changes(mut frame: Value, before: &Value, after: &Value) -> Value {
    legacy_watch_digest(&mut frame["base"], before);
    legacy_watch_digest(&mut frame["digest"], after);
    crate::phone_vector_rows::strip_new_phone_fields(&mut frame);
    frame
}

struct Fixture {
    module: Arc<Module>,
    registry: Arc<Registry>,
    handler: BasalHandler,
    clock: Clock,
}

impl Fixture {
    fn new() -> Self {
        Self::with_catalog(MockCatalog::standard())
    }

    fn with_catalog(catalog: MockCatalog) -> Self {
        let dir = basal_core::test_support::timestamp_scratch("overview-watch", "sdk");
        let clock = Clock::manual(T0);
        let mut pool = PoolConfig::new(dir.join("unused-worker"), WorkerLaunch::Plain);
        pool.warm_spares = 0;
        let spawner = Arc::new(ProcessSpawner::new(&pool));
        catalog.add_named_agent("agent_watch", "Synthetic agent");
        let module = Arc::new(
            Module::start(
                ModuleConfig {
                    store_path: dir.join("store.db"),
                    durability: Durability::throwaway(),
                    runtime: Config {
                        clock: clock.clone(),
                        install_gate: InstallGate::Off,
                        ..Config::default()
                    },
                    pool,
                    engine: Default::default(),
                    dry_run: crate::dryrun::DryRunConfig::new(dir.join("dry-run")),
                },
                Hosts {
                    host: Arc::new(MockHost::new()),
                    transport: Arc::new(crate::unconfigured::NoWaitingTransport),
                    catalog: Arc::new(catalog),
                    consent: Arc::new(MockConsent::new()),
                    hooks: Arc::new(NoHooks),
                },
                spawner,
            )
            .unwrap(),
        );
        let manifest = json!({"id":FLOW,"version":1,"title":"Synthetic watch flow","purpose":"A test flow.","explanation":"Exercises overview watches without external effects.","trigger":{"events":[{"module":"plexus","name":"pull_request_review","version":1}]},"audience":{"kind":"global"},"sinks":[{"agent":"$audience","digest_max":"piggyback"}],"ops":[]});
        module.rt.store().write(|tx| {
            tx.execute("INSERT INTO flows(flow_id,owner,state,approved_version,created_at) VALUES (?1,'operator','enabled',1,?2)", rusqlite::params![FLOW,T0])?;
            tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approved_at,approval_ref,approval_kind) VALUES (?1,1,zeroblob(32),?2,'return 1;','operator','approved',?3,?3,'synthetic','card')",rusqlite::params![FLOW,manifest.to_string(),T0])?;
            Ok(())
        }).unwrap();
        let registry = Arc::new(Registry::default());
        let handler = BasalHandler::overview_test(module.clone(), registry.clone());
        Self {
            module,
            registry,
            handler,
            clock,
        }
    }

    async fn harness(&self) -> ModuleHarness {
        ModuleHarness::start(|_| self.handler.clone(), []).await
    }

    fn read(&self, caller: &Caller, params: Value) -> Value {
        self.module.handle(caller, "flow.overview", params).unwrap()
    }

    async fn evaluated(&self, count: usize) {
        while self.registry.evaluations.load(Ordering::SeqCst) < count {
            self.registry.evaluated.notified().await;
        }
    }
}

async fn route(
    harness: &mut ModuleHarness,
    channel: u16,
    principal: Principal,
    harness_name: &str,
    stamped_app: bool,
) -> RouteHandle {
    let peer = RouteBindPeer::new()
        .with_operator_app(stamped_app.then(|| OperatorApp::new("alfonso-desktop", 4242)));
    harness
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(channel, 1),
                RouteTarget::ManagementSurface {
                    module_id: "basal".into(),
                },
                BindIdentity::new(harness_name, "watch-test"),
            )
            .with_principal(principal)
            .with_peer(peer),
        )
        .await
}

async fn request(
    harness: &mut ModuleHarness,
    route: RouteHandle,
    method: &str,
    params: Value,
) -> u64 {
    harness
        .send_request(
            route,
            serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
        )
        .await
}

async fn next(harness: &mut ModuleHarness) -> Frame {
    tokio::time::timeout(Duration::from_secs(60), harness.next_frame())
        .await
        .expect("watch frame deadline")
        .expect("SDK connection open")
}

async fn snapshot(harness: &mut ModuleHarness, corr: u64) -> Value {
    let frame = next(harness).await;
    assert_eq!(frame.header.corr, corr);
    assert_eq!(frame.header.ty, FrameType::StreamData, "{frame:?}");
    let value: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(value["frame"], "snapshot");
    let bytes = serde_json::to_vec(&value["body"]).unwrap();
    assert_eq!(value["digest"], format!("{:x}", Sha256::digest(bytes)));
    value
}

async fn cancel(harness: &mut ModuleHarness, route: RouteHandle, corr: u64) -> Frame {
    harness.cancel_request(route, corr).await;
    let end = next(harness).await;
    assert_eq!(end.header.corr, corr);
    assert_eq!(end.header.ty, FrameType::StreamEnd);
    assert!(end.body.is_empty());
    end
}

#[tokio::test]
async fn overview_watch_open_matches_read_and_admission() {
    let f = Fixture::new();
    let mut harness = f.harness().await;
    for (index, principal, name, stamped_app, caller) in [
        (
            1,
            Principal::Reserved {
                module_id: "callosum".into(),
            },
            "phone",
            false,
            Caller::Operator,
        ),
        (2, Principal::Direct, "ckdesk", true, Caller::OperatorApp),
    ] {
        let route = route(&mut harness, index, principal, name, stamped_app).await;
        for params in [
            Value::Null,
            json!({"include_removed":true}),
            json!({"agent_id":"agent_watch","include_removed":true}),
            json!({"workspace_id":"workspace_watch"}),
        ] {
            let expected = f.read(&caller, params.clone());
            let corr = request(&mut harness, route, "flow.overview_watch", params).await;
            let actual = snapshot(&mut harness, corr).await;
            assert_eq!(
                serde_json::to_vec(&actual["body"]).unwrap(),
                serde_json::to_vec(&expected).unwrap()
            );
            cancel(&mut harness, route, corr).await;
        }
    }
    for (index, principal, name, stamped_app, expected_code) in [
        (
            3,
            Principal::Direct,
            "fed-desktop",
            true,
            "operator_carrier_required",
        ),
        (
            4,
            Principal::Reserved {
                module_id: "prefrontal".into(),
            },
            "core",
            false,
            "not_permitted",
        ),
        (5, Principal::Unverified, "unknown", false, "not_permitted"),
        (
            6,
            Principal::Direct,
            "ckdesk",
            false,
            "operator_carrier_required",
        ),
    ] {
        let route = route(&mut harness, index, principal, name, stamped_app).await;
        let read = request(&mut harness, route, "flow.overview", json!({"extra":true})).await;
        let expected = harness.read_reply(route, read).await;
        let watch = request(
            &mut harness,
            route,
            "flow.overview_watch",
            json!({"extra":true}),
        )
        .await;
        let actual = harness.read_reply(route, watch).await;
        assert_eq!(actual.header.ty, FrameType::Error);
        assert_eq!(
            serde_json::from_slice::<Value>(&actual.body).unwrap()["code"],
            expected_code
        );
        assert_eq!(
            actual.body, expected.body,
            "admission precedes parameter validation"
        );
    }
    let route = route(&mut harness, 7, Principal::Direct, "ckdesk", true).await;
    for params in [
        json!({"extra":true}),
        json!({"agent_id":"Display name"}),
        json!({"include_removed":"true"}),
    ] {
        let read = request(&mut harness, route, "flow.overview", params.clone()).await;
        let expected = harness.read_reply(route, read).await;
        let watch = request(&mut harness, route, "flow.overview_watch", params).await;
        assert_eq!(harness.read_reply(route, watch).await.body, expected.body);
    }
    let manifest = crate::manifest::manifest();
    assert!(
        manifest
            .capabilities
            .unwrap()
            .provides
            .iter()
            .any(|cap| cap == OPERATOR_APP_CAPABILITY)
    );
    assert_eq!(
        manifest.operation_delivery.get("flow.overview_watch"),
        Some(&subc_protocol::manifest::OperationDelivery::WATCH)
    );
    harness.shutdown().await;
}

#[test]
fn overview_does_not_read_health_tables() {
    let f = Fixture::new();
    f.module
        .rt
        .store()
        .write(|tx| {
            // These diagnostics are deliberately unavailable, but aren't part of the list.
            tx.execute_batch("DROP TABLE event_flow_health")?;
            Ok(())
        })
        .unwrap();
    assert!(f.module.rt.flow_health().is_err());
    let overview = f.read(&Caller::Operator, Value::Null);
    assert_eq!(overview["flows"][0]["flow_id"], FLOW);
    assert_eq!(overview["flows"][0]["state"], "enabled");
}

#[test]
fn overview_last_run_uses_completion_order() {
    let f = Fixture::new();
    f.module.rt.store().write(|tx| {
        tx.execute_batch(
            "INSERT INTO run_snapshots(flow_id,flow_version,code_hash,script,manifest)
               SELECT flow_id,version,code_hash,script,manifest FROM installs;
             WITH terminal(run_id,admit_seq,ended_at,state) AS (
                 VALUES ('old-a',1,20,'failed'), ('old-b',1,20,'succeeded'), ('young',2,19,'cancelled')
             )
             INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq)
                SELECT run_id,flow_id,1,snapshot_id,'test','schedule','{}',admit_seq,admit_seq,ended_at,state,0,'{}',0,0,0,0,1,1,'done',0,0,admit_seq
                  FROM terminal CROSS JOIN run_snapshots;",
        )?;
        Ok(())
    }).unwrap();
    let overview = f.read(&Caller::Operator, Value::Null);
    assert_eq!(
        overview["flows"][0]["last_run"],
        json!({"at_ms":20,"outcome":"succeeded"})
    );
}

async fn one_change_emits_once(change: &str) {
    let f = Fixture::new();
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let corr = request(
        &mut harness,
        route,
        "flow.overview_watch",
        json!({"include_removed":true}),
    )
    .await;
    snapshot(&mut harness, corr).await;
    if change == "run" {
        f.module
            .rt
            .fixture_run(
                "run-watch",
                FLOW,
                1,
                "return 1;",
                "{}",
                basal_core::run_records::State::new(T0),
            )
            .unwrap();
        f.module
            .rt
            .fixture_finish("run-watch", basal_core::RunState::Succeeded, None, None)
            .unwrap();
    } else {
        f.module
            .handle(&Caller::Operator, change, json!({"flow_id":FLOW}))
            .unwrap();
    }
    tokio::time::advance(WINDOW).await;
    let changed = snapshot(&mut harness, corr).await;
    match change {
        "run" => assert_eq!(
            changed["body"]["flows"][0]["last_run"],
            json!({"at_ms":T0,"outcome":"succeeded"})
        ),
        "flow.disable" => assert_eq!(changed["body"]["flows"][0]["state"], "disabled"),
        "flow.uninstall" => assert_eq!(changed["body"]["flows"][0]["state"], "removed"),
        _ => unreachable!(),
    }
    cancel(&mut harness, route, corr).await;
    assert_eq!(
        harness
            .observed_frames()
            .iter()
            .filter(|f| f.header.ty == FrameType::StreamData)
            .count(),
        2
    );
    harness.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn overview_watch_run_disable_uninstall_each_emit_once() {
    one_change_emits_once("run").await;
    one_change_emits_once("flow.disable").await;
    one_change_emits_once("flow.uninstall").await;
}

#[tokio::test(start_paused = true)]
async fn overview_watch_follows_a_pause_and_a_resume_from_the_app() {
    let f = Fixture::new();
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let corr = request(&mut harness, route, "flow.overview_watch", Value::Null).await;
    let opened = snapshot(&mut harness, corr).await;
    assert_eq!(
        opened["body"]["flows"][0]["allowed_actions"],
        json!(["pause", "uninstall"])
    );
    for (method, state, allowed) in [
        ("flow.disable", "disabled", json!(["resume", "uninstall"])),
        ("flow.enable", "enabled", json!(["pause", "uninstall"])),
    ] {
        f.module
            .handle(&Caller::OperatorApp, method, json!({"flow_id":FLOW}))
            .unwrap();
        tokio::time::advance(WINDOW).await;
        let changed = snapshot(&mut harness, corr).await;
        let row = &changed["body"]["flows"][0];
        assert_eq!(row["state"], state, "{method}");
        assert_eq!(row["allowed_actions"], allowed, "{method}");
    }
    cancel(&mut harness, route, corr).await;
    harness.shutdown().await;
}

/// The rows differ in `allowed_actions` and in nothing else.
fn assert_only_actions_changed(before: &Value, after: &Value, from: Value, to: Value) {
    let (mut before, mut after) = (before.clone(), after.clone());
    for (row, actions) in [(&mut before, from), (&mut after, to)] {
        let row = row["body"]["flows"][0].as_object_mut().unwrap();
        assert_eq!(row.remove("allowed_actions"), Some(actions));
    }
    assert_eq!(before["body"]["flows"], after["body"]["flows"]);
}

#[tokio::test(start_paused = true)]
async fn overview_watch_sends_a_persona_switch_that_changes_only_the_actions() {
    let f = Fixture::new();
    // A paused copy that names no persona, of a version with two. The switch
    // holds it only once both are off, and its row shows neither of them.
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute_batch(&format!(
                r#"INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
                     SELECT 'watch-package',1,code_hash,manifest,script,1 FROM installs;
                   INSERT INTO package_approvals(package,version,code_hash,state,install_id)
                     SELECT 'watch-package',1,code_hash,'approved','watch-install' FROM installs;
                   INSERT INTO package_personas(package,version,persona_id,digest,source)
                     VALUES ('watch-package',1,'first','d','{{"kind":"person"}}'),
                            ('watch-package',1,'second','d','{{"kind":"person"}}');
                   INSERT INTO persona_off(package,persona_id,off_by,off_at)
                     VALUES ('watch-package','first','operator',1);
                   UPDATE flows SET owner='agent_watch',package='watch-package',state='disabled',
                     disabled_by='agent:agent_watch',disabled_reason='pause',disabled_at=1
                     WHERE flow_id='{FLOW}';"#
            ))?;
            Ok(())
        })
        .unwrap();
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let corr = request(&mut harness, route, "flow.overview_watch", Value::Null).await;
    let opened = snapshot(&mut harness, corr).await;
    f.module
        .rt
        .switch_persona("watch-package", "second", false, "operator")
        .unwrap();
    tokio::time::advance(WINDOW).await;
    let changed = snapshot(&mut harness, corr).await;
    assert_only_actions_changed(&opened, &changed, json!(["resume"]), json!([]));
    cancel(&mut harness, route, corr).await;
    harness.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn overview_watch_sends_an_archived_agent_but_not_an_aborted_move() {
    use basal_core::agent_move;
    const AGENT: &str = "agent_watch";
    let f = Fixture::new();
    let rt = &f.module.rt;
    rt.store()
        .write(|tx| Ok(tx.execute("UPDATE flows SET owner=?1", [AGENT])?))
        .unwrap();
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let corr = request(&mut harness, route, "flow.overview_watch", Value::Null).await;
    let opened = snapshot(&mut harness, corr).await;
    f.registry.parked.notified().await;

    rt.store()
        .write(|tx| agent_move::freeze(tx, AGENT, "cut-watch", T0))
        .unwrap()
        .unwrap();
    rt.store()
        .write(|tx| agent_move::lift(tx, AGENT, "cut-watch", T0))
        .unwrap();
    rt.agent_move_changed();
    f.registry.woken.notified().await;
    tokio::time::advance(WINDOW).await;
    f.evaluated(2).await;
    f.registry.parked.notified().await;

    // Had the aborted move sent a snapshot, it would arrive here instead.
    rt.archive_agent(AGENT, "cut-archive", "synthetic.alfonso", |_, _| Ok(()))
        .unwrap();
    tokio::time::advance(WINDOW).await;
    let archived = snapshot(&mut harness, corr).await;
    let actions = json!(["pause", "uninstall"]);
    assert_only_actions_changed(&opened, &archived, actions.clone(), json!([]));

    assert!(
        rt.store()
            .write(|tx| agent_move::reopen(tx, AGENT, "cut-archive", T0))
            .unwrap()
    );
    rt.agent_move_changed();
    tokio::time::advance(WINDOW).await;
    let reopened = snapshot(&mut harness, corr).await;
    assert_only_actions_changed(&archived, &reopened, json!([]), actions);
    cancel(&mut harness, route, corr).await;
    harness.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn overview_watch_coalesces_three_changes_and_suppresses_identical_content() {
    let f = Fixture::new();
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let corr = request(&mut harness, route, "flow.overview_watch", json!({})).await;
    let opened = snapshot(&mut harness, corr).await;
    f.registry.parked.notified().await;
    for title in ["First change", "Second change", "Final change"] {
        f.module
            .rt
            .store()
            .write(|tx| {
                let text: String = tx.query_row(
                    "SELECT manifest FROM installs WHERE flow_id=?1",
                    [FLOW],
                    |r| r.get(0),
                )?;
                let mut manifest: Value = serde_json::from_str(&text).unwrap();
                manifest["title"] = json!(title);
                tx.execute(
                    "UPDATE installs SET manifest=?2 WHERE flow_id=?1",
                    rusqlite::params![FLOW, manifest.to_string()],
                )?;
                Ok(())
            })
            .unwrap();
    }
    f.registry.woken.notified().await;
    let (sent_at, due) = lock(&f.registry.window).expect("first snapshot scheduled a window");
    assert_eq!(due.duration_since(sent_at), WINDOW);
    assert_eq!(
        f.registry.starts.load(Ordering::SeqCst),
        1,
        "dirty watch parks until its deadline"
    );
    tokio::time::advance(WINDOW - Duration::from_millis(1)).await;
    assert_eq!(
        f.registry.starts.load(Ordering::SeqCst),
        1,
        "no read before three seconds"
    );
    tokio::time::advance(Duration::from_millis(1)).await;
    let changed = snapshot(&mut harness, corr).await;
    assert_eq!(changed["body"]["flows"][0]["title"], "Final change");
    assert_ne!(opened["body"], changed["body"]);
    f.registry.parked.notified().await;
    f.clock.set(T0 + 99);
    // A table touch can leave the served content unchanged. The clock change
    // must not turn that false-positive invalidation into a snapshot.
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute("UPDATE flows SET state=state WHERE flow_id=?1", [FLOW])?;
            Ok(())
        })
        .unwrap();
    f.registry.woken.notified().await;
    tokio::time::advance(WINDOW).await;
    f.evaluated(3).await;
    f.registry.parked.notified().await;
    cancel(&mut harness, route, corr).await;
    assert_eq!(
        harness
            .observed_frames()
            .iter()
            .filter(|f| f.header.ty == FrameType::StreamData)
            .count(),
        2
    );
    harness.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn overview_watch_idle_does_not_recompute() {
    let f = Fixture::new();
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let corr = request(&mut harness, route, "flow.overview_watch", json!({})).await;
    snapshot(&mut harness, corr).await;
    f.registry.parked.notified().await;
    assert_eq!(f.registry.evaluations.load(Ordering::SeqCst), 1);
    assert_eq!(
        f.module
            .rt
            .store()
            .overview_changes()
            .waiting_subscriptions_for_test(),
        1,
        "an idle watch is parked on its change subscription"
    );
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO meta(key,value) VALUES ('watch-unobserved','synthetic')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    f.clock.set(T0 + 3_600_000);
    tokio::time::advance(Duration::from_secs(3600)).await;
    assert_eq!(
        f.registry.starts.load(Ordering::SeqCst),
        1,
        "idle clock advances must not start a recompute"
    );
    assert_eq!(f.registry.evaluations.load(Ordering::SeqCst), 1);
    cancel(&mut harness, route, corr).await;
    harness.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn overview_watch_picks_up_kind_changes_and_adopts_due_times_with_the_run() {
    let f = Fixture::new();
    let rt = &f.module.rt;
    let store = rt.store();
    let first = T0 + 60_000;
    let second = first + 60_000;
    store
        .write(|tx| {
            tx.execute(
                "UPDATE flows SET package='watch-old' WHERE flow_id=?1",
                [FLOW],
            )?;
            tx.execute(
                "INSERT INTO package_owners(package,owner) VALUES ('watch-old','operator')",
                [],
            )?;
            tx.execute(
                "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
            VALUES (?1,1,'{\"interval\":\"1m\"}','active',?2,?3,?2)",
                rusqlite::params![FLOW, T0, first],
            )?;
            Ok(())
        })
        .unwrap();
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let corr = request(&mut harness, route, METHOD, json!({})).await;
    let opened = snapshot(&mut harness, corr).await;
    assert_eq!(opened["body"]["flows"][0]["kind"]["id"], "watch-old");
    assert_eq!(opened["body"]["flows"][0]["next_run_at_ms"], first);
    f.registry.parked.notified().await;

    store
        .write(|tx| {
            tx.execute(
                "UPDATE package_owners SET superseded_by='watch-new' WHERE package='watch-old'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(
        tokio::time::timeout(WINDOW, f.registry.woken.notified())
            .await
            .is_ok()
    );
    tokio::time::advance(WINDOW).await;
    let renamed = snapshot(&mut harness, corr).await;
    assert_eq!(renamed["body"]["flows"][0]["kind"]["id"], "watch-new");
    f.registry.parked.notified().await;

    // The scheduler advances the due time before a separate run commit.
    store
        .write(|tx| {
            tx.execute(
                "UPDATE schedules SET next_due_ms=?2 WHERE flow_id=?1",
                rusqlite::params![FLOW, second],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        f.read(&Caller::OperatorApp, json!({}))["flows"][0]["next_run_at_ms"],
        second
    );
    assert!(
        tokio::time::timeout(WINDOW, f.registry.woken.notified())
            .await
            .is_err()
    );

    rt.fixture_run(
        "watch-scheduled",
        FLOW,
        1,
        "return 1;",
        "{}",
        basal_core::run_records::State::new(first),
    )
    .unwrap();
    rt.fixture_finish(
        "watch-scheduled",
        basal_core::RunState::Succeeded,
        None,
        None,
    )
    .unwrap();
    let ran = snapshot(&mut harness, corr).await;
    assert_eq!(ran["body"]["flows"][0]["next_run_at_ms"], second);
    assert_eq!(ran["body"]["flows"][0]["last_run"]["outcome"], "succeeded");
    cancel(&mut harness, route, corr).await;
    assert_eq!(
        harness
            .observed_frames()
            .iter()
            .filter(|f| f.header.ty == FrameType::StreamData)
            .count(),
        3
    );
    harness.shutdown().await;
}

#[tokio::test]
async fn overview_watch_past_the_limit_is_refused_and_cancel_and_route_close_free_slots() {
    let f = Fixture::new();
    let mut harness = f.harness().await;
    let first = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let second = route(&mut harness, 2, Principal::Direct, "ckdesk", true).await;
    let mut correlations = Vec::new();
    for _ in 0..MAX_WATCHES {
        let corr = request(&mut harness, first, "flow.overview_watch", json!({})).await;
        snapshot(&mut harness, corr).await;
        correlations.push(corr);
    }
    let corr = request(&mut harness, second, "flow.overview_watch", json!({})).await;
    let refused = next(&mut harness).await;
    assert_eq!(refused.header.corr, corr);
    assert_eq!(refused.header.ty, FrameType::Error);
    let error: Value = serde_json::from_slice(&refused.body).unwrap();
    assert_eq!(error["code"], "watch_limit_reached");
    assert_eq!(
        error["message"],
        "basal already serves 32 overview watches; close one first"
    );
    cancel(&mut harness, first, correlations.remove(0)).await;
    let corr = request(&mut harness, second, "flow.overview_watch", json!({})).await;
    snapshot(&mut harness, corr).await;
    cancel(&mut harness, second, corr).await;
    f.handler.on_route_gone(&first).await;
    assert!(
        lock(&f.registry.state).open.is_empty(),
        "route close releases capacity immediately"
    );
    for _ in correlations {
        let end = next(&mut harness).await;
        assert_eq!(end.header.ty, FrameType::StreamEnd);
        assert!(end.body.is_empty());
    }
    let corr = request(&mut harness, second, "flow.overview_watch", json!({})).await;
    snapshot(&mut harness, corr).await;
    f.registry.stop();
    let end = next(&mut harness).await;
    assert_eq!(end.header.ty, FrameType::StreamEnd);
    assert!(end.body.is_empty());
    harness.shutdown().await;
}

#[test]
fn overview_watch_large_answer_uses_hint_digest() {
    let answer = json!({"as_of_ms":T0,"flows":[{"title":"x".repeat(NOTICE_BOUND)}]});
    let expected = format!("{:x}", Sha256::digest(serde_json::to_vec(&answer).unwrap()));
    let encoded = State::new(answer).frame;
    assert!(encoded.len() <= NOTICE_BOUND);
    assert_eq!(
        serde_json::from_slice::<Value>(&encoded).unwrap(),
        json!({"frame":"hint","digest":expected})
    );
}

#[tokio::test]
async fn overview_watch_self_audience_snapshot_shows_owner_agent() {
    // The watch snapshot carries the same projected entries as flow.overview,
    // so a `$self`-audience instance must arrive with its agent id there too.
    // The row below mirrors an instance: the stored manifest keeps the
    // placeholder while flows.owner names the instance's agent.
    let f = Fixture::new();
    let manifest = json!({"id":"flow-watch-self","version":1,"title":"Synthetic self flow",
        "purpose":"A test flow.","explanation":"Exercises self-audience projection.",
        "trigger":{"events":[{"module":"plexus","name":"pull_request_review","version":1}]},
        "audience":{"kind":"agent","id":"$self"},
        "sinks":[{"agent":"$audience","digest_max":"piggyback"}],"ops":[]});
    f.module.rt.store().write(|tx| {
        tx.execute("INSERT INTO flows(flow_id,owner,state,approved_version,created_at) VALUES ('flow-watch-self','agent_watch','enabled',1,?1)", rusqlite::params![T0])?;
        tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approved_at,approval_ref,approval_kind) VALUES ('flow-watch-self',1,zeroblob(32),?1,'return 1;','agent_watch','approved',?2,?2,'synthetic','card')",rusqlite::params![manifest.to_string(),T0])?;
        Ok(())
    }).unwrap();
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let corr = request(&mut harness, route, "flow.overview_watch", json!({})).await;
    let frame = snapshot(&mut harness, corr).await;
    let row = frame["body"]["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["flow_id"] == "flow-watch-self")
        .expect("instance is listed");
    assert_eq!(row["owner"], "agent_watch");
    assert_eq!(row["audience"], json!({"kind":"agent","id":"agent_watch"}));
    cancel(&mut harness, route, corr).await;
    harness.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn overview_watch_emits_when_catalog_update_appears_and_ends() {
    let f = Fixture::new();
    let store = f.module.rt.store();
    store.write(|tx| {
        tx.execute("UPDATE flows SET owner='agent_watch',package='example--watch' WHERE flow_id=?1", [FLOW])?;
        tx.execute("INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed)
            SELECT 'example--watch',1,'item','fixture',code_hash,script,manifest,0,'[]',1,0 FROM installs WHERE flow_id=?1", [FLOW])?;
        tx.execute("INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed)
            SELECT package,2,item_id,incarnation,code_hash,script,json_set(manifest,'$.version',2),state_epoch,op_kinds,2,1
            FROM catalog_installs WHERE package='example--watch' AND version=1", [])?;
        tx.execute("DELETE FROM installs WHERE flow_id=?1", [FLOW])?;
        tx.execute("INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,approved_card_id)
            VALUES (?1,'example--watch','agent_watch','on',1,1,'serving-card')", [FLOW])?;
        Ok(())
    }).unwrap();
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let corr = request(&mut harness, route, "flow.overview_watch", json!({})).await;
    let opened = snapshot(&mut harness, corr).await;
    assert_eq!(opened["body"]["flows"][0]["version"], 1);
    assert!(opened["body"]["flows"][0].get("update_pending").is_none());

    store.write(|tx| {
        tx.execute("UPDATE catalog_copies SET update_version=2 WHERE flow_id=?1", [FLOW])?;
        tx.execute("INSERT INTO catalog_copy_cards(flow_id,version,attempt,card_id,origin,code_hash,install_id,intent_seq,state,author,created_at)
            VALUES (?1,2,1,'update-card','update',zeroblob(32),'update_install',1,'pending','agent_watch',?2)", rusqlite::params![FLOW,T0])?;
        Ok(())
    }).unwrap();
    tokio::time::advance(WINDOW).await;
    let pending = snapshot(&mut harness, corr).await;
    assert_eq!(pending["body"]["flows"][0]["version"], 1);
    assert_eq!(
        pending["body"]["flows"][0]["update_pending"],
        json!({"version":2,"card_id":"update-card"})
    );

    // A card can finish without touching the serving flow or the target pointer.
    store
        .write(|tx| {
            tx.execute(
                "UPDATE catalog_copy_cards SET state='expired' WHERE card_id='update-card'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    tokio::time::advance(WINDOW).await;
    let ended = snapshot(&mut harness, corr).await;
    assert_eq!(ended["body"]["flows"][0], opened["body"]["flows"][0]);

    store.write(|tx| {
        tx.execute("UPDATE catalog_copies SET update_code='secret_vault_choice_required' WHERE flow_id=?1", [FLOW])?;
        Ok(())
    }).unwrap();
    tokio::time::advance(WINDOW).await;
    let failed = snapshot(&mut harness, corr).await;
    assert_eq!(
        failed["body"]["flows"][0]["update_pending"],
        json!({"version":2,"card_id":null,"code":"secret_vault_choice_required"})
    );

    store.write(|tx| {
        tx.execute("UPDATE catalog_installs SET revoked_at=?1 WHERE package='example--watch' AND version=2", [T0])?;
        Ok(())
    }).unwrap();
    tokio::time::advance(WINDOW).await;
    let revoked = snapshot(&mut harness, corr).await;
    assert_eq!(revoked["body"]["flows"][0], opened["body"]["flows"][0]);
    cancel(&mut harness, route, corr).await;
    harness.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn overview_watch_change_reports_template_trigger_and_maker() {
    let f = Fixture::new();
    let template = "watch-first-match";
    let manifest = json!({
        "id":template,"version":1,"purpose":"A test flow.",
        "explanation":"Exercises trigger facts when a copy appears in a watch.",
        "trigger":{"events":[{"module":"$params.source","name":"pull_request_review","version":1}]},
        "params":{"source":{"type":"enum","values":["plexus"]}},
        "template":{"max_per_agent":2,"max_lifetime":"1d"},
        "ends":"first_match"
    });
    f.module
        .rt
        .register_approved_package_fixture("return 1;", &manifest.to_string())
        .unwrap();

    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let corr = request(&mut harness, route, "flow.overview_watch", json!({})).await;
    assert_eq!(
        snapshot(&mut harness, corr).await["body"]["flows"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let created = f
        .module
        .handle(
            &Caller::Agent {
                agent_id: "agent_watch".into(),
                scope_ref: "scope-of-agent_watch".into(),
                scope_kind: subc_protocol::scope::ScopeKind::Head,
            },
            "flow.instantiate",
            json!({"template":template,"params":{"source":"plexus"},"expires_in":"1h"}),
        )
        .unwrap();
    tokio::time::advance(WINDOW).await;
    let changed = snapshot(&mut harness, corr).await;
    let row = changed["body"]["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["flow_id"] == created["flow_id"])
        .expect("watch change includes the copy");
    assert_eq!(
        row["made_by"],
        json!({"kind":"agent","agent_id":"agent_watch"})
    );
    assert_eq!(row["ends"], "first_match");
    assert_eq!(
        row["when"],
        json!({"events":[{"module":"plexus","name":"pull_request_review"}],"repeats":true})
    );
    cancel(&mut harness, route, corr).await;
    harness.shutdown().await;
}

/// Nothing else happens at the end of a watch that never fired, so its end alone
/// has to reach an open list.
#[tokio::test(start_paused = true)]
async fn overview_watch_sends_a_copy_whose_time_is_up() {
    let f = Fixture::new();
    let template = "watch-never-fires";
    let manifest = json!({
        "id":template,"version":1,"purpose":"A test flow.",
        "explanation":"Waits for an event that never comes.",
        "trigger":{"events":[{"module":"plexus","name":"pull_request_review","version":1}]},
        "params":{},"template":{"max_per_agent":2,"max_lifetime":"30d"}
    });
    f.module
        .rt
        .register_approved_package_fixture("return 1;", &manifest.to_string())
        .unwrap();
    let created = f
        .module
        .handle(
            &Caller::Agent {
                agent_id: "agent_watch".into(),
                scope_ref: "scope-of-agent_watch".into(),
                scope_kind: subc_protocol::scope::ScopeKind::Head,
            },
            "flow.instantiate",
            json!({"template":template,"params":{},"expires_in":"30d"}),
        )
        .unwrap();
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let corr = request(&mut harness, route, "flow.overview_watch", json!({})).await;
    let shown = |state: &Value| {
        let rows = state["body"]["flows"].as_array().unwrap();
        let listed = rows.iter().any(|row| row["flow_id"] == created["flow_id"]);
        (listed, state["body"]["removed_count"].clone())
    };
    let open = snapshot(&mut harness, corr).await;
    assert_eq!(shown(&open), (true, json!(0)));

    f.clock.set(created["expires_at"].as_i64().unwrap());
    f.module.rt.scheduler().unwrap().tick().unwrap();
    tokio::time::advance(WINDOW).await;
    let over = snapshot(&mut harness, corr).await;
    assert_eq!(shown(&over), (false, json!(1)));
    cancel(&mut harness, route, corr).await;
    harness.shutdown().await;
}

#[test]
fn a_card_calls_a_copy_what_the_list_calls_it() {
    let f = Fixture::new();
    let rt = &f.module.rt;
    let template = "watch-synthetic-copy";
    let version = |version: u32, pattern: &str| {
        let mut manifest = json!({
            "id":template,"version":version,"title":"Synthetic copy","purpose":"A test flow.",
            "explanation":"Exercises copy names on cards.",
            "trigger":{"events":[{"module":"plexus","name":"pull_request_review","version":1}]},
            "params":{"limit":{"type":"integer","min":1,"max":5}},
            "template":{"max_per_agent":2,"max_lifetime":"1d"},
            "display":{"name":[pattern]}
        });
        if version > 1 {
            manifest["changes"] = json!("Change the copy wording.");
        }
        manifest.to_string()
    };
    rt.register_approved_package_fixture("return 1;", &version(1, "Watch {agent} ({limit})"))
        .unwrap();
    let created = f
        .module
        .handle(
            &Caller::Operator,
            "flow.instantiate",
            json!({"template":template,"agent_id":"agent_watch","params":{"limit":2},"expires_in":"1h"}),
        )
        .unwrap();
    let flow = created["flow_id"].as_str().unwrap();
    let names = || {
        let listed = f.read(&Caller::OperatorApp, json!({}));
        let row = listed["flows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["flow_id"] == flow)
            .unwrap();
        (
            row["name"]["text"].as_str().unwrap().to_owned(),
            rt.shown_flow_name(flow, &jiff::tz::TimeZone::UTC).unwrap(),
        )
    };
    let both = |name: &str| (name.to_owned(), name.to_owned());

    rt.register_package("return 1;", &version(2, "Watching {agent} ({limit})"))
        .unwrap();
    assert_eq!(names(), both("Watch Synthetic agent (2)"), "v2 is waiting");
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE package_approvals SET state='declined' WHERE package=?1 AND version=2",
                [template],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(names(), both("Watch Synthetic agent (2)"), "v2 is declined");
    rt.register_approved_package_fixture("return 1;", &version(3, "Eye on {agent} ({limit})"))
        .unwrap();
    assert_eq!(
        names(),
        both("Eye on Synthetic agent (2)"),
        "v3 is approved"
    );
}

#[tokio::test(start_paused = true)]
async fn overview_watch_vectors_match_real_handler_and_sha256sums() {
    let f = Fixture::new();
    let template = "watch-synthetic-copy";
    let mut manifest = json!({
        "id":template,"version":1,"purpose":"A test flow.",
        "explanation":"Exercises copy names in overview watches.",
        "trigger":{"events":[{"module":"plexus","name":"pull_request_review","version":1}]},
        "sinks":[{"agent":"$self","digest_max":"piggyback"}],"ops":[],
        "params":{"limit":{"type":"integer","min":1,"max":5}},
        "template":{"max_per_agent":2,"max_lifetime":"1d"},
        "display":{"icon":"bell","name":["Watch {agent} ({limit})"]}
    });
    f.module
        .rt
        .register_approved_package_fixture("return 1;", &manifest.to_string())
        .unwrap();
    let created = f
        .module
        .handle(
            &Caller::Operator,
            "flow.instantiate",
            json!({
                "template":template,"agent_id":"agent_watch","params":{"limit":2},"expires_in":"1h"
            }),
        )
        .unwrap();
    manifest["version"] = json!(2);
    manifest["purpose"] = json!("Watch for new pull request reviews.");
    manifest["changes"] = json!("Change the copy wording after approval.");
    manifest["display"] = json!({"icon":"eye","name":["Watching {agent} ({limit})"]});
    // Register the pending version before subscribing. Only its later approval
    // can wake the watch to send the new copy wording.
    f.module
        .rt
        .register_package("return 1;", &manifest.to_string())
        .unwrap();
    let copy_row = |body: &Value| {
        body["flows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["flow_id"] == created["flow_id"])
            .expect("watch body includes the copy")
            .clone()
    };
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let params = json!({"include_removed":true});
    let read = f.read(&Caller::OperatorApp, params.clone());
    let corr = request(&mut harness, route, "flow.overview_watch", params.clone()).await;
    let opened = snapshot(&mut harness, corr).await;
    assert_eq!(opened["body"], read);
    let older = copy_row(&read);
    assert_eq!(older["version"], 1);
    assert!(older["kind"].get("title").is_none());
    assert_eq!(older["kind"]["summary"], "A test flow.");
    assert_eq!(older["name"]["text"], "Watch Synthetic agent (2)");
    assert_eq!(older["icon"], "bell");
    f.clock.set(T0 + 1);
    f.module.rt.approve_package_fixture(template, 2).unwrap();
    tokio::time::advance(WINDOW).await;
    let changed = snapshot(&mut harness, corr).await;
    let changed_read = f.read(&Caller::OperatorApp, params.clone());
    assert_eq!(changed["body"], changed_read);
    let newer = copy_row(&changed_read);
    assert_eq!(newer["version"], 1);
    assert_eq!(
        newer["kind"]["summary"],
        "Watch for new pull request reviews."
    );
    assert_eq!(newer["name"]["text"], "Watching Synthetic agent (2)");
    assert_eq!(newer["icon"], "eye");
    let end = cancel(&mut harness, route, corr).await;
    let mut read = read;
    let mut changed_read = changed_read;
    crate::phone_vector_rows::strip_new_phone_fields(&mut read);
    crate::phone_vector_rows::strip_new_phone_fields(&mut changed_read);
    let value = json!({
        "request":{"method":"flow.overview_watch","params":params},
        "read":read,"snapshot":legacy_watch_snapshot(opened),
        "changedRead":changed_read,"changed":legacy_watch_snapshot(changed),
        "end":{"type":format!("{:?}",end.header.ty),"body":end.body},
    });
    harness.shutdown().await;
    let name = "overview-watch.json";
    let actual = serde_json::to_string_pretty(&value).unwrap() + "\n";
    if std::env::var_os("BASAL_PRINT_PHONE_VECTORS").is_some() {
        println!(
            "PHONE_VECTORS={}",
            serde_json::to_string(&BTreeMap::from([(name, actual)])).unwrap()
        );
        return;
    }
    let dir =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/flows-phone-v1");
    let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some();
    let sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    let mut entries: BTreeMap<String, String> = sums
        .lines()
        .map(|line| {
            let (digest, file) = line.split_once("  ").expect("checksum entry");
            (file.into(), digest.into())
        })
        .collect();
    let digest = format!("{:x}", Sha256::digest(actual.as_bytes()));
    if write {
        std::fs::write(dir.join(name), &actual).unwrap();
        entries.insert(name.into(), digest.clone());
        let sums: String = entries
            .iter()
            .map(|(file, digest)| format!("{digest}  {file}\n"))
            .collect();
        std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(dir.join(name)).unwrap_or_default(),
        actual,
        "handler vector drift: {name}"
    );
    assert_eq!(
        entries.get(name),
        Some(&digest),
        "watch vector checksum drift"
    );
}
