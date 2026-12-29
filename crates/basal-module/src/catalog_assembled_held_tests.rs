use super::super::refresh_cases::generation;
use super::*;
use basal_core::catalog_consumer::held::release::{
    Absence, PackageIdentity, Qualification, ReleaseDifference, ReleaseDifferences,
    ReleaseEvidenceError, SelectionState,
};
use basal_core::{RestoreHold, Store};
use std::sync::mpsc;
use tokio::sync::{mpsc as async_mpsc, oneshot};

const RUN: &str = "catalog-held-review";
const G: &str = "generation:install:g";
const H: &str = "generation:install:h";
const STABLE: &str = "@example/stable";
const DENIED: &str = "@example/denied";
const KEYED: &str = "@example/keyed";

struct Backup {
    catalog: Arc<CheckedCatalog>,
    transport: Arc<ReviewTransport>,
    _dir: TestDir,
}

impl Backup {
    fn held(fixture: Fixture) -> Self {
        let (catalog, transport, dir) = Held::stage(fixture);
        Self {
            catalog,
            transport,
            _dir: dir,
        }
    }

    fn db(&self) -> &Path {
        &self.transport.entorhinal.db
    }

    fn ack_ids(&self) -> Vec<String> {
        lock(&self.transport.entorhinal.requests)
            .iter()
            .filter(|request| request["method"] == ACK)
            .map(|request| request["params"]["generation"].as_str().unwrap().to_owned())
            .collect()
    }

    fn reads(&self) -> usize {
        self.requests(READ)
    }

    fn requests(&self, method: &str) -> usize {
        lock(&self.transport.entorhinal.requests)
            .iter()
            .filter(|request| request["method"] == method)
            .count()
    }
}

// Stack a real service startup over the mock Catalog but leave the event bus
// unavailable. The mock status stream still wakes the real Catalog worker.
struct OfflineBus;

impl Transport for OfflineBus {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("the event reader must not read the tool catalog")
    }

    fn management(&self, module: &str, method: &str, _: Value) -> Result<Value, WireError> {
        assert_eq!((module, method), ("ckbus", "ckbus.credential"));
        Err(WireError::NeverSent("synthetic bus outage".into()))
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("the event reader must not call a tool")
    }
}

struct Service {
    handler: BasalHandler,
    harness: ModuleHarness,
    store: Arc<Store>,
    catalog_route: RouteHandle,
    host: Arc<MockHost>,
}

impl Service {
    async fn start(backup: &Backup, clock: Clock, online: bool, ordinary: bool) -> Self {
        let host = Arc::new(MockHost::new());
        let (save_store, store) = oneshot::channel();
        let save_store = Mutex::new(Some(save_store));
        let ready = Arc::new(AtomicUsize::new(0));
        let handler = BasalHandler::new(
            Box::new(move |path| {
                service_config(
                    path,
                    Config {
                        clock: clock.clone(),
                        catalog_secrets: true,
                        ..Fixture::config()
                    },
                )
            }),
            Box::new({
                let host = host.clone();
                let catalog = backup.catalog.clone();
                let transport = backup.transport.clone();
                move || Hosts {
                    host: host.clone(),
                    catalog: catalog.clone(),
                    consent: if ordinary {
                        Arc::new(MockConsent::new())
                    } else {
                        Arc::new(UnattachedConsent(CoreConsent::new(transport.clone())))
                    },
                    transport: transport.clone(),
                    hooks: Arc::new(NoHooks),
                }
            }),
        )
        .with_ready_hosts(Box::new({
            let ready = ready.clone();
            move || {
                ready.fetch_add(1, Ordering::Relaxed);
            }
        }))
        .with_store_initializer(Box::new(move |store, recovered| {
            assert_eq!(recovered.is_some(), ordinary);
            assert!(lock(&save_store).take().unwrap().send(store).is_ok());
            Ok(())
        }));
        let handler = if online {
            handler.with_event_reader(Arc::new(OfflineBus))
        } else {
            handler
        };
        hello(&handler, backup.db(), None).await;
        let store = tokio::time::timeout(TIMEOUT, store).await.unwrap().unwrap();
        tokio::time::timeout(TIMEOUT, async {
            while handler.health().await.metrics.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the service must finish startup");
        assert_eq!(ready.load(Ordering::Relaxed), usize::from(ordinary));
        let dispatch = handler.clone();
        let mut harness = ModuleHarness::start(|_| dispatch, []).await;
        let catalog_route = bind(&mut harness, 1, catalog_target(), reserved(wire::MODULE)).await;
        Self {
            handler,
            harness,
            store,
            catalog_route,
            host,
        }
    }

    async fn request(&mut self, method: &str, params: Value) -> (FrameType, Value) {
        reply(&mut self.harness, self.catalog_route, method, params).await
    }

    async fn shutdown(self) {
        tokio::time::timeout(TIMEOUT, self.handler.shutdown())
            .await
            .unwrap();
        assert_eq!(self.host.total_sends(), 0);
    }
}

struct Permit(Option<ReadPermit>);

impl Drop for Permit {
    fn drop(&mut self) {
        self.0.take().unwrap().send(()).unwrap();
    }
}

struct Reads<'a> {
    peer: &'a ReviewTransport,
    permits: async_mpsc::UnboundedReceiver<ReadPermit>,
    status: async_mpsc::UnboundedSender<StatusNotice>,
    revision: usize,
    _opened: mpsc::Receiver<Option<String>>,
}

impl<'a> Reads<'a> {
    fn arm(backup: &'a Backup) -> Self {
        let peer = &backup.transport;
        let (gate, permits) = async_mpsc::unbounded_channel();
        *lock(&peer.generation_gate) = Some(gate);
        let (status, stream) = async_mpsc::unbounded_channel();
        let (opens, opened) = mpsc::channel();
        *lock(&peer.entorhinal.status_watch) = Some(StatusWatchPeer {
            opens,
            streams: VecDeque::from([stream]),
        });
        Self {
            peer,
            permits,
            status,
            revision: 0,
            _opened: opened,
        }
    }

    async fn next(&mut self) -> Permit {
        Permit(Some(
            tokio::time::timeout(TIMEOUT, self.permits.recv())
                .await
                .expect("the worker must issue another generation read")
                .unwrap(),
        ))
    }

    fn publish(&self, read: Value) {
        *lock(&self.peer.entorhinal.generation) = read;
    }

    fn wake(&mut self) {
        self.revision += 1;
        self.status
            .send(StatusNotice::Changes {
                token: self.revision.to_string(),
            })
            .unwrap();
    }

    // The serial worker cannot enter the next read before applying this one.
    async fn advance(&mut self, permit: Permit, read: Value) -> Permit {
        self.publish(read);
        self.wake();
        drop(permit);
        self.next().await
    }

    async fn finish(self, permit: Permit, service: Service) {
        *lock(&self.peer.generation_gate) = None;
        drop(permit);
        service.shutdown().await;
        assert!(self.status.is_closed());
    }
}

fn progress(conn: &Connection) -> (Option<String>, i64, i64) {
    conn.query_row(
        "SELECT committed_id, committed, acked FROM catalog_generation",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
    .unwrap()
}

fn differences(store: &Store, run: &str) -> ReleaseDifferences {
    store
        .read(|conn| store.held_catalog_differences(conn, run))
        .unwrap()
        .unwrap()
}

fn qualify(store: &Store, run: &str, identity: &PackageIdentity) -> Qualification {
    store
        .write(|tx| store.held_catalog_qualification(tx, run, identity))
        .unwrap()
}

fn confirmed(store: &Store, run: &str, identity: &PackageIdentity, id: &str, sequence: i64) {
    let Qualification::Qualified(found) = qualify(store, run, identity) else {
        panic!("the exact installed identity must qualify")
    };
    assert_eq!((found.id.as_str(), found.sequence), (id, sequence));
}

fn change<'a>(changes: &'a ReleaseDifferences, name: &str) -> &'a ReleaseDifference {
    let package = wire::map_name(name).unwrap();
    changes
        .entries
        .iter()
        .find(|entry| entry.package == package)
        .unwrap()
}

fn revocation(mut active: Value, package: &Value) -> Value {
    active["active"]["state"] = json!("degraded");
    active["active"]["error"] = json!({"code":"pinned_revoked"});
    active["active"]["pinned_status"] = json!([{
        "name":package["name"], "version":package["version"], "state":"revoked"
    }]);
    active
}

type Rows = Vec<Vec<rusqlite::types::Value>>;

fn work_rows(conn: &Connection) -> BTreeMap<&'static str, Rows> {
    [
        "flows",
        "installs",
        "catalog_copies",
        "catalog_copy_history",
        "catalog_copy_cards",
        "catalog_ensure_generations",
        "instance_install_ids",
        "revoked_install_ids",
        "catalog_use_calls",
        "schedules",
        "schedule_fires",
        "live_runs",
        "outbox",
        "install_cards",
        "decision_cards",
        "flow_grant_losses",
        "flow_version_event_outbox",
    ]
    .into_iter()
    .map(|table| {
        let mut stmt = conn
            .prepare(&format!("SELECT * FROM {table} ORDER BY 1, 2"))
            .unwrap();
        let columns = stmt.column_count();
        let rows = stmt
            .query_map([], |row| (0..columns).map(|pos| row.get(pos)).collect())
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        (table, rows)
    })
    .collect()
}

fn assert_no_flow_work(service: &Service, baseline: &BTreeMap<&str, Rows>) {
    service
        .store
        .read(|conn| {
            let actual = work_rows(conn);
            for (table, rows) in baseline {
                assert!(actual[table] == *rows, "held Catalog changed {table}");
            }
            let enabled: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM flows WHERE state!='disabled')",
                [],
                |row| row.get(0),
            )?;
            assert!(!enabled);
            Ok(())
        })
        .unwrap();
    assert_eq!(service.host.total_sends(), 0);
}

fn seed_copied_work(fixture: &Fixture) {
    fixture.module.rt.store().write(|tx| {
        tx.execute_batch(
            r#"UPDATE catalog_generation SET acked=0;
             INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,
                 approved_card_id,serving_install_id,serving_had_statements)
               SELECT package||'-copy',package,'fixture-owner','on',1,version,
                 package||'-card',package||'-binding',1 FROM catalog_installs;
             INSERT INTO flows(flow_id,created_at,owner,package,approved_version,first_approved_at)
               SELECT flow_id,1,agent_id,package,version,1 FROM catalog_copies;
             INSERT INTO catalog_copy_cards(flow_id,version,attempt,card_id,origin,code_hash,
                 install_id,intent_seq,state,created_at,had_statements)
               SELECT c.flow_id,c.version,1,c.approved_card_id,'ensure',p.code_hash,
                 c.serving_install_id,c.intent_seq,'approved',1,1 FROM catalog_copies c
                 JOIN catalog_installs p USING(package,version);
             INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
               SELECT flow_id,version,'{}','active',1,1,1 FROM catalog_copies;
             INSERT INTO schedule_fires(flow_id,trigger_id,version,due_ms,payload,planned_at)
               SELECT flow_id,'old-fire',version,1,'{}',1 FROM catalog_copies;
             INSERT INTO agent_move_holds(agent_id,kind,cut_id,at)
               VALUES('fixture-moving','frozen','fixture-cut',1);
             INSERT INTO outbox(at,kind,flow_id,body) VALUES
               (1,'run.removed','fixture-flow','{"run_id":"copied-run","install_generation":1}');"#,
        )?;
        tx.execute("UPDATE flows SET owner=NULL WHERE package=?1", [wire::map_name(STABLE).unwrap()])?;
        tx.execute(
            "UPDATE flows SET state='disabled',disabled_by='operator',disabled_at=1 WHERE package=?1",
            [wire::map_name(DENIED).unwrap()],
        )?;
        tx.execute(
            "UPDATE catalog_copies SET agent_id='fixture-moving',detach_deferred='moving',detach_generation=1
             WHERE package=?1", [wire::map_name(SECOND).unwrap()],
        )?;
        tx.execute(
            "UPDATE flows SET owner='fixture-moving' WHERE package=?1", [wire::map_name(SECOND).unwrap()],
        )?;
        let pending = basal_core::packages::instance_id(ID, AGENT);
        tx.execute(
            "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,first_use_code)
             VALUES(?1,?2,?3,'on',1,'waiting')", rusqlite::params![pending, ID, AGENT],
        )?;
        tx.execute(
            "INSERT INTO catalog_copy_cards(flow_id,version,attempt,card_id,origin,code_hash,
                 install_id,intent_seq,state,created_at)
             SELECT ?1,version,1,'first-use-card','ensure',code_hash,'first-use-binding',1,'pending',1
               FROM catalog_installs WHERE package=?2", rusqlite::params![pending, ID],
        )?;
        Ok(())
    }).unwrap();
    fixture
        .entorhinal
        .expected_pending_removals_at_ack
        .store(1, Ordering::Release);
}

#[tokio::test]
async fn ready_active_failed_and_restarted_service_keep_copied_work_off() {
    let fixture = Fixture::with_catalog_secrets();
    echo_kind(&fixture.catalog, OpKind::Query);
    let a1 = query_version(&fixture, 1);
    let a2 = query_version(&fixture, 2);
    let a3 = query_version(&fixture, 3);
    let check_candidate = query_version(&fixture, 4);
    let prefetch_candidate = query_version(&fixture, 5);
    let removed = fixture.version(SECOND, "1.0.0", manifest(1), SCRIPT);
    let stable = fixture.version(STABLE, "1.0.0", manifest(1), SCRIPT);
    let denied = fixture.version(DENIED, "1.0.0", manifest(1), SCRIPT);
    let keyed = fixture.version(
        KEYED,
        "1.0.0",
        secret_manifest(json!({"provider":"github"})),
        SCRIPT,
    );
    seed(
        &fixture,
        "copied",
        &[a1, removed.clone(), stable.clone(), denied.clone()],
    );
    seed_copied_work(&fixture);
    let mut locked_only = generation("copied", true, &[removed]);
    locked_only["active"] = Value::Null;
    *lock(&fixture.entorhinal.generation) = locked_only.clone();
    let db = Connection::open(&fixture.entorhinal.db).unwrap();
    assert_eq!(progress(&db), (Some("copied".into()), 1, 0));
    drop(db);

    let backup = Backup::held(fixture);
    let db = Connection::open(backup.db()).unwrap();
    assert_eq!(progress(&db), (None, 1, 1));
    let baseline = work_rows(&db);
    drop(db);
    assert_eq!(baseline["flows"].len(), 4);
    assert_eq!(baseline["catalog_copies"].len(), 5);
    assert_eq!(baseline["catalog_copy_cards"].len(), 5);
    assert_eq!(baseline["outbox"].len(), 1);
    assert!(baseline["schedule_fires"].is_empty());
    assert!(baseline["live_runs"].is_empty());
    let clock = Clock::manual(FIXTURE_START_MS);
    let offline = Service::start(&backup, clock.clone(), false, false).await;
    assert!(matches!(offline.store.restore_hold(), RestoreHold::Held(_)));
    let before = differences(&offline.store, RUN);
    assert_eq!(before.selection, SelectionState::NoSelectionYet);
    assert_eq!(before.entries.len(), 4);
    let stable_id = change(&before, STABLE)
        .original
        .as_ref()
        .unwrap()
        .identity
        .clone();
    let removed_id = change(&before, SECOND)
        .original
        .as_ref()
        .unwrap()
        .identity
        .clone();
    assert_eq!(
        qualify(&offline.store, RUN, &stable_id),
        Qualification::NoConfirmedGeneration
    );
    assert_no_flow_work(&offline, &baseline);
    offline.shutdown().await;
    assert_eq!(backup.reads(), 0);
    assert_eq!(
        backup.requests(BLOB),
        4,
        "only the fixture seeding downloaded packages"
    );
    assert!(backup.ack_ids().is_empty());

    let g = [a2.clone(), stable.clone(), denied.clone()];
    let active_g = generation(G, true, &g);
    let mut reads = Reads::arm(&backup);
    let service = Service::start(&backup, clock.clone(), true, false).await;
    let permit = reads.next().await;
    let permit = reads.advance(permit, locked_only).await;
    assert_eq!(differences(&service.store, RUN), before);
    assert!(backup.ack_ids().is_empty());
    let permit = reads.advance(permit, generation(G, false, &g)).await;
    assert_eq!(backup.ack_ids(), [G]);
    assert_eq!(
        qualify(&service.store, RUN, &stable_id),
        Qualification::NoConfirmedGeneration
    );
    let ready = differences(&service.store, RUN);
    assert_eq!(change(&ready, SECOND).absence, Some(Absence::Unconfirmed));
    let a2_id = change(&ready, NAME)
        .latest
        .as_ref()
        .unwrap()
        .identity
        .clone();
    let permit = reads.advance(permit, active_g.clone()).await;
    confirmed(&service.store, RUN, &a2_id, G, 2);
    confirmed(&service.store, RUN, &stable_id, G, 2);
    assert_eq!(
        change(&differences(&service.store, RUN), SECOND).absence,
        Some(Absence::Unconfirmed)
    );

    // Let the existing omission timer wake the real worker; only a fresh read
    // past the deadline can turn the earlier absence into a withdrawal.
    clock.set(FIXTURE_START_MS + STARTUP_OMISSION_HOLD_MS);
    drop(permit);
    let permit = reads.next().await;
    let permit = reads.advance(permit, active_g.clone()).await;
    let mut withdrawn = differences(&service.store, RUN);
    assert_eq!(change(&withdrawn, SECOND).absence, Some(Absence::Withdrawn));
    for entry in &mut withdrawn.entries {
        entry.confirmed = None;
    }
    backup
        .transport
        .entorhinal
        .generation_failures
        .store(1, Ordering::Release);
    drop(permit);
    let permit = reads.next().await;
    assert_eq!(
        qualify(&service.store, RUN, &stable_id),
        Qualification::NoConfirmedGeneration
    );
    assert_eq!(
        qualify(&service.store, RUN, &removed_id),
        Qualification::Withdrawn
    );
    assert_eq!(differences(&service.store, RUN), withdrawn);
    assert_no_flow_work(&service, &baseline);
    backup
        .transport
        .entorhinal
        .generation_failures
        .store(1, Ordering::Release);
    reads.finish(permit, service).await;

    let mut reads = Reads::arm(&backup);
    let mut service = Service::start(&backup, clock, true, false).await;
    let permit = reads.next().await;
    assert_eq!(
        qualify(&service.store, RUN, &stable_id),
        Qualification::NoConfirmedGeneration
    );
    assert_eq!(differences(&service.store, RUN), withdrawn);
    let permit = reads.advance(permit, active_g.clone()).await;
    confirmed(&service.store, RUN, &stable_id, G, 2);
    let (frame, body) = service.request(CHECK, params(&a3, false)).await;
    assert_eq!(frame, FrameType::Response);
    assert_eq!(asks(&body["result"], false), Some(&json!(false)));

    let h = [a2, stable, denied.clone(), keyed];
    let mut pending = active_g;
    pending["ready"] = generation(H, false, &h)["ready"].clone();
    pending["locked"] = generation(H, false, &h)["locked"].clone();
    reads.publish(pending);
    let (entered, downloading) = oneshot::channel();
    let (release, blocked) = mpsc::channel();
    *lock(&backup.transport.next_blob) = Some((entered, blocked));
    drop(permit);
    tokio::time::timeout(TIMEOUT, downloading)
        .await
        .unwrap()
        .unwrap();
    // H has not committed. Even the exact unchanged pin in active G is no
    // longer eligible, but both management requests can finish before the download.
    assert_eq!(
        service
            .store
            .read(|conn| Ok(progress(conn)))
            .unwrap()
            .0
            .as_deref(),
        Some(G)
    );
    assert_eq!(
        qualify(&service.store, RUN, &stable_id),
        Qualification::NoConfirmedGeneration
    );
    let downloads = backup.requests(BLOB);
    let (frame, body) = service
        .request(PREFETCH, params(&prefetch_candidate, false))
        .await;
    assert_eq!(frame, FrameType::Response);
    assert_eq!(body["result"], json!({"ready":true}));
    let (frame, body) = service
        .request(CHECK, params(&check_candidate, false))
        .await;
    assert_eq!(frame, FrameType::Response);
    assert_eq!(body["result"]["ok"], true);
    assert_eq!(asks(&body["result"], false), None);
    assert_eq!(backup.requests(BLOB), downloads + 2);
    reads.wake();
    release.send(()).unwrap();
    let permit = reads.next().await;
    assert_eq!(backup.ack_ids(), [G, H]);
    assert_eq!(
        qualify(&service.store, RUN, &stable_id),
        Qualification::NoConfirmedGeneration
    );

    let active_h = revocation(generation(H, true, &h), &denied);
    let permit = reads.advance(permit, active_h).await;
    confirmed(&service.store, RUN, &stable_id, H, 3);
    let deferred = differences(&service.store, RUN);
    assert_eq!(change(&deferred, SECOND).absence, Some(Absence::Withdrawn));
    assert_eq!(change(&deferred, NAME).confirmed.as_ref().unwrap().id, H);
    assert_eq!(change(&deferred, KEYED).confirmed.as_ref().unwrap().id, H);
    let denied = change(&deferred, DENIED);
    assert!(denied.original.as_ref().unwrap().denied && denied.latest.as_ref().unwrap().denied);
    assert_eq!(
        qualify(
            &service.store,
            RUN,
            &denied.latest.as_ref().unwrap().identity
        ),
        Qualification::Revoked
    );
    assert!(
        !deferred
            .entries
            .iter()
            .any(|entry| entry.package == stable_id.package)
    );

    let route = bind(
        &mut service.harness,
        2,
        RouteTarget::ManagementSurface {
            module_id: "basal".into(),
        },
        reserved(crate::caller::CORE_MODULE),
    )
    .await;
    let (frame, body) = reply(
        &mut service.harness,
        route,
        "flow.instance.ensure",
        ensure_params(2),
    )
    .await;
    assert_eq!(frame, FrameType::Error);
    assert_eq!(body["code"], "restore_pending");
    service
        .store
        .read(|conn| {
            let revoked_rows: i64 = conn.query_row(
                "SELECT count(*) FROM catalog_installs WHERE revoked_at IS NOT NULL",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(
                revoked_rows, 0,
                "a pin denial must not revoke the stored row"
            );
            Ok(())
        })
        .unwrap();
    assert_no_flow_work(&service, &baseline);
    reads.finish(permit, service).await;

    let restarted = Service::start(&backup, Clock::manual(FIXTURE_START_MS), false, false).await;
    assert_no_flow_work(&restarted, &baseline);
    assert_eq!(
        qualify(&restarted.store, RUN, &stable_id),
        Qualification::NoConfirmedGeneration
    );
    assert_eq!(
        change(&differences(&restarted.store, RUN), SECOND).absence,
        Some(Absence::Withdrawn)
    );
    restarted.shutdown().await;
    assert_eq!(backup.ack_ids(), [G, H]);
}

#[tokio::test]
async fn second_restore_keeps_the_original_differences_and_denials() {
    const R2: &str = "fixture-restore-two";
    let fixture = Fixture::new();
    let a1 = query_version(&fixture, 1);
    let a2 = query_version(&fixture, 2);
    let b1 = fixture.version(SECOND, "1.0.0", manifest(1), SCRIPT);
    let b2 = fixture.version(SECOND, "2.0.0", manifest(2), SCRIPT);
    let revoked = fixture.version(DENIED, "1.0.0", manifest(1), SCRIPT);
    seed(&fixture, "copied", &[a1, b1.clone(), revoked.clone()]);
    let backup = Backup::held(fixture);
    let mut reads = Reads::arm(&backup);
    let first = Service::start(&backup, Clock::manual(FIXTURE_START_MS), true, false).await;
    let permit = reads.next().await;
    let baseline = differences(&first.store, RUN);
    let a1_id = change(&baseline, NAME)
        .original
        .as_ref()
        .unwrap()
        .identity
        .clone();
    let b1_id = change(&baseline, SECOND)
        .original
        .as_ref()
        .unwrap()
        .identity
        .clone();
    let revoked_id = change(&baseline, DENIED)
        .original
        .as_ref()
        .unwrap()
        .identity
        .clone();
    let active_g = revocation(
        generation(G, true, &[a2.clone(), b1, revoked.clone()]),
        &revoked,
    );
    let permit = reads.advance(permit, active_g).await;
    let changed = differences(&first.store, RUN);
    let a = change(&changed, NAME);
    let a2_id = a.latest.as_ref().unwrap().identity.clone();
    assert_eq!(a.original.as_ref().unwrap().identity, a1_id);
    assert_eq!(a2_id.version, 2);
    confirmed(&first.store, RUN, &a2_id, G, 2);
    assert_eq!(
        qualify(&first.store, RUN, &revoked_id),
        Qualification::Revoked
    );
    reads.finish(permit, first).await;

    prepare_restore(backup.db(), R2, FIXTURE_START_MS + 10);
    let mut reads = Reads::arm(&backup);
    let second = Service::start(&backup, Clock::manual(FIXTURE_START_MS + 10), true, false).await;
    let permit = reads.next().await;
    let deferred = differences(&second.store, R2);
    assert_eq!(deferred.selection, SelectionState::NoSelectionYet);
    assert_eq!(
        change(&deferred, NAME).original.as_ref().unwrap().identity,
        a1_id
    );
    assert!(change(&deferred, DENIED).original.as_ref().unwrap().denied);

    // Re-select the first package's update and install an update to the second.
    // The mock Catalog no longer reports the revocation, so only the carried
    // denial can keep its pin from qualifying.
    let permit = reads
        .advance(permit, generation(H, true, &[a2, b2, revoked]))
        .await;
    confirmed(&second.store, R2, &a2_id, H, 3);
    assert_eq!(
        qualify(&second.store, R2, &revoked_id),
        Qualification::Revoked
    );
    assert_eq!(
        qualify(&second.store, RUN, &a2_id),
        Qualification::EvidenceUnavailable(ReleaseEvidenceError::WrongRun)
    );
    assert_eq!(
        second
            .store
            .read(|conn| second.store.held_catalog_differences(conn, RUN))
            .unwrap(),
        Err(ReleaseEvidenceError::WrongRun)
    );
    let latest = differences(&second.store, R2);
    let a = change(&latest, NAME);
    assert_eq!(a.original.as_ref().unwrap().identity, a1_id);
    assert_eq!(a.latest.as_ref().unwrap().identity, a2_id);
    assert_eq!(a.confirmed.as_ref().unwrap().id, H);
    let b = change(&latest, SECOND);
    assert_eq!(b.original.as_ref().unwrap().identity, b1_id);
    assert_eq!(b.latest.as_ref().unwrap().identity.version, 2);
    assert_eq!(b.confirmed.as_ref().unwrap().id, H);
    let d = change(&latest, DENIED);
    assert!(
        d.original.as_ref().unwrap().denied
            && d.latest.as_ref().unwrap().denied
            && d.confirmed.is_none()
    );
    reads.finish(permit, second).await;
    assert!(
        backup.ack_ids().is_empty(),
        "active-only installs need no acknowledgement"
    );
}

#[tokio::test]
async fn ordinary_startup_serves_catalog_but_incomplete_restore_cannot_start() {
    let fixture = Fixture::new();
    echo_kind(&fixture.catalog, OpKind::Query);
    let a1 = query_version(&fixture, 1);
    let a2 = query_version(&fixture, 2);
    let (catalog, transport, dir) = Held::stop_fixture(fixture);
    let backup = Backup {
        catalog,
        transport,
        _dir: dir,
    };
    let mut reads = Reads::arm(&backup);
    let mut ordinary = Service::start(&backup, Clock::manual(FIXTURE_START_MS), true, true).await;
    assert!(matches!(ordinary.store.restore_hold(), RestoreHold::Absent));
    let permit = reads.next().await;
    let permit = reads.advance(permit, generation(G, false, &[a1])).await;
    assert_eq!(
        ordinary.store.read(|conn| Ok(progress(conn))).unwrap(),
        (Some(G.into()), 1, 1)
    );
    assert_eq!(backup.ack_ids(), [G]);
    let (frame, body) = ordinary.request(CHECK, params(&a2, false)).await;
    assert_eq!(frame, FrameType::Response);
    assert_eq!(asks(&body["result"], false), Some(&json!(false)));
    reads.finish(permit, ordinary).await;

    // The real service exits when preparation fails. Exercise the same opening
    // path without terminating the test process or starting any adapters.
    let read_count = backup.reads();
    // The Catalog marker survives a completed review. Without the saved outcome
    // of that review, startup cannot treat the database as never restored.
    for key in ["restore.catalog", "restore.at_rest"] {
        let db = Connection::open(backup.db()).unwrap();
        db.execute("INSERT INTO meta(key,value) VALUES(?1,'{}')", [key])
            .unwrap();
        drop(db);
        let staged = Store::open(backup.db(), Durability::throwaway()).unwrap();
        assert!(
            matches!(staged.restore_hold(), RestoreHold::Invalid(_)),
            "{key}"
        );
        drop(staged);

        let config = service_config(backup.db().to_owned(), Fixture::config());
        assert!(Module::prepare(&config, None, Arc::new(NoHooks)).is_err());
        assert_eq!(backup.reads(), read_count);
        assert_eq!(backup.ack_ids(), [G]);
        Connection::open(backup.db())
            .unwrap()
            .execute("DELETE FROM meta WHERE key=?1", [key])
            .unwrap();
    }
}
