//! When the access publisher makes a full pass, and when it stays asleep.
use super::*;
use crate::overview_changes::APPROVAL_TABLES;
use crate::test_support::wait_until;
use std::time::Duration;

/// Far beyond any test, so that no fallback pass can hide a missed change.
const NEVER: Duration = Duration::from_secs(3600);

/// The publisher on a thread of its own, as the engine runs it.
struct Running {
    rt: Runtime,
    daemon: Arc<ScopeDaemon>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Running {
    fn start(rt: &Runtime, daemon: &Arc<ScopeDaemon>) -> Self {
        let wire: Arc<dyn Transport> = daemon.clone();
        rt.start_flow_scope_authority(&wire);
        let stop = Arc::new(AtomicBool::new(false));
        let thread = std::thread::spawn({
            let (rt, stop) = (rt.clone(), stop.clone());
            move || {
                let mut publisher = ScopePublisher::default();
                let stopped = || stop.load(Ordering::SeqCst);
                while !stopped() {
                    publisher.reconcile(&rt, wire.as_ref());
                    publisher.sleep(&rt, wire.as_ref(), NEVER, stopped);
                }
            }
        });
        let running = Self {
            rt: rt.clone(),
            daemon: daemon.clone(),
            stop,
            thread: Some(thread),
        };
        running.asleep();
        running.daemon.sent.lock().unwrap().clear();
        running
    }

    fn asleep(&self) -> crate::change_bell::Sleeps {
        let changes = self.rt.store().overview_changes();
        changes.scope_bell().wait_asleep_for_test()
    }

    /// The full passes `change` led to, and what they sent to the daemon.
    fn after(&self, change: impl FnOnce()) -> (u64, Vec<Published>) {
        self.asleep();
        let before = self.rt.flow_scope_passes_for_test();
        change();
        self.asleep();
        (
            self.rt.flow_scope_passes_for_test() - before,
            std::mem::take(&mut *self.daemon.sent.lock().unwrap()),
        )
    }

    fn sql(&self, sql: &str) -> (u64, Vec<Published>) {
        self.after(|| write(&self.rt, sql))
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.rt.store().overview_changes().scope_bell().nudge();
        let joined = self.thread.take().unwrap().join();
        if !std::thread::panicking() {
            joined.unwrap();
        }
    }
}

fn write(rt: &Runtime, sql: &str) {
    rt.store()
        .write(|tx| {
            assert_eq!(tx.execute(sql, [])?, 1, "{sql}");
            Ok(())
        })
        .unwrap();
}

/// A manifest that admission accepts.
fn runnable(id: &str) -> String {
    json!({"id":id,"version":1,"purpose":"Runs when a test asks for it.",
        "explanation":"Exercises the access record of a flow, without additional effects.",
        "trigger":{"schedule":{"interval":"1h"}}})
    .to_string()
}

/// Counts how often the engine's bell rings from here on.
fn engine_rings(rt: &Runtime) -> Arc<AtomicU64> {
    let rung = Arc::new(AtomicU64::new(0));
    rt.on_work(Arc::new({
        let rung = rung.clone();
        move || {
            rung.fetch_add(1, Ordering::SeqCst);
        }
    }));
    rung
}

fn published(sent: &[Published]) -> Vec<&str> {
    sent.iter()
        .flat_map(|batch| &batch.records)
        .filter_map(|record| record.attributes.flow_id.as_deref())
        .collect()
}

pub(crate) fn assert_home_confirmation_publishes(
    rt: &Runtime,
    flow: &str,
    unresolved: impl FnOnce(),
    confirmed: impl FnOnce(),
) {
    let daemon = ScopeDaemon::new(rt);
    let running = Running::start(rt, &daemon);
    let now = rt.config().clock.now_ms();
    assert!(rt.store().read(|c| source::all(c, now)).unwrap().is_empty());

    let (passes, sent) = running.after(unresolved);
    assert_eq!(passes, 0);
    assert!(sent.is_empty());

    let (passes, sent) = running.after(confirmed);
    assert_eq!(passes, 1, "confirmation must wake the sleeping publisher");
    assert_eq!(published(&sent), [flow]);
}

fn ended(sent: &[Published]) -> usize {
    sent.iter().map(|batch| batch.ends.len()).sum()
}

/// A flow of its own, a package instance and a catalog copy, each with a
/// record.
fn three_kinds() -> (TestRuntime, Arc<ScopeDaemon>, String) {
    use crate::{catalog_consumer::Root, packages::PackageReconciler};
    let (fixture, daemon) = scoped_event_fixture();
    let rt = &fixture.rt;
    seed(rt, "own", &runnable("own"), true);
    seed_bound_instance(rt);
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
    let copy = copy["flow_id"].as_str().unwrap().to_owned();
    (fixture, daemon, copy)
}

#[test]
fn waiting_catalog_scope_keeps_only_the_published_head_of_authorized_work() {
    let (fixture, daemon, copy) = three_kinds();
    let rt = &fixture.rt;
    let wire: Arc<dyn Transport> = daemon.clone();
    rt.start_flow_scope_authority(&wire);
    let mut publisher = ScopePublisher::default();
    assert!(!publisher.reconcile(rt, wire.as_ref()));
    let head = daemon.sent.lock().unwrap()[0]
        .records
        .iter()
        .find(|r| r.attributes.flow_id.as_deref() == Some(copy.as_str()))
        .unwrap()
        .clone();
    let crate::Admission::Admitted { run_id } = rt
        .admit_trigger(&copy, "first", basal_proto::JsonText::null())
        .unwrap()
    else {
        panic!("the checked copy must admit a run");
    };
    let held = rt
        .store()
        .write(|tx| {
            let run = crate::run_store_sql::live(tx, &run_id)?.unwrap();
            rt.retain_dispatch_scope(tx, &run, 0, None)
        })
        .unwrap()
        .unwrap();
    write(
        rt,
        "UPDATE catalog_installs SET awaiting_local_check=1 WHERE package='example--flow-event'",
    );
    let before = daemon.sent.lock().unwrap().len();
    assert!(!publisher.reconcile(rt, wire.as_ref()));
    assert_eq!(daemon.sent.lock().unwrap().len(), before);

    drop(held);
    assert!(!publisher.reconcile(rt, wire.as_ref()));
    let sent = daemon.sent.lock().unwrap();
    assert_eq!(sent.len(), before + 1);
    assert_eq!(sent[before].ends.len(), 1);
    assert_eq!(sent[before].ends[0].scope_ref, head.scope_ref);
    assert_eq!(sent[before].ends[0].scope_epoch, head.scope_epoch);
    assert!(sent[before].records.is_empty());
}

#[test]
fn waiting_catalog_scope_keeps_only_the_authorized_calls_target_pin() {
    for outcome in [PinProof::Live, PinProof::Missing, PinProof::StaleEpoch] {
        check_target_pin(outcome);
    }
}

enum PinProof {
    Live,
    Missing,
    StaleEpoch,
}

fn check_target_pin(outcome: PinProof) {
    use crate::flow_scope::publisher;

    let (fixture, daemon, copy) = three_kinds();
    let rt = &fixture.rt;
    let wire: Arc<dyn Transport> = daemon.clone();
    rt.start_flow_scope_authority(&wire);
    let mut publisher = ScopePublisher::default();
    assert!(!publisher.reconcile(rt, wire.as_ref()));
    let crate::Admission::Admitted { run_id } = rt
        .admit_trigger(&copy, "targeted", basal_proto::JsonText::null())
        .unwrap()
    else {
        panic!("the checked copy must admit a run");
    };
    let now = rt.config.clock.now_ms();
    let expiry = now + 600_000;
    let (held, pins) = rt.store().write(|tx| {
        let run = crate::run_store_sql::live(tx, &run_id)?.unwrap();
        let source = source::for_run(tx, now, &copy, run.flow_version, &run_id)?.unwrap();
        let mut pins = Vec::new();
        for (agent, run_id, reference) in [
            ("wanted", run_id.as_str(), "target-wanted"),
            ("unrelated", run_id.as_str(), "target-other-agent"),
            ("wanted", "another-run", "target-other-run"),
        ] {
            let epoch = publisher::epoch(tx, now)?;
            tx.execute("INSERT INTO flow_scope_sessions(ref,epoch,flow_id,version,install_id,incarnation,agent_id,expires_at_ms)
              VALUES(?1,?2,?3,?4,?5,?6,?7,?8)", rusqlite::params![
                reference, crate::store::sqlite_integer(epoch)?, copy, run.flow_version,
                source.install, crate::store::sqlite_integer(source.incarnation)?, agent, expiry,
            ])?;
            if reference == "target-wanted" && matches!(outcome, PinProof::Missing) {
                continue;
            }
            let epoch = if reference == "target-wanted" && matches!(outcome, PinProof::StaleEpoch) {
                epoch - 1
            } else {
                epoch
            };
            pins.push(((run_id.to_string(), agent.to_string()), TargetScope {
                scope_ref: reference.to_string(), epoch, expires_at_ms: expiry, delegates: false,
            }));
        }
        let held = rt.retain_dispatch_scope(tx, &run, 0, Some("wanted".into()))?.unwrap();
        Ok((held, pins))
    }).unwrap();
    daemon.target_pins.lock().unwrap().extend(pins);
    write(
        rt,
        "UPDATE catalog_installs SET awaiting_local_check=1 WHERE package='example--flow-event'",
    );
    assert!(!publisher.reconcile(rt, wire.as_ref()));
    let open = || {
        rt.store()
            .read(|conn| {
                Ok(conn.prepare("SELECT ref FROM flow_scope_sessions WHERE flow_id=?1 AND ended_at_ms IS NULL")?
                    .query_map([&copy], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .unwrap()
    };
    if matches!(outcome, PinProof::Live) {
        assert_eq!(open(), ["target-wanted"]);
    } else {
        assert!(open().is_empty());
    }
    drop(held);
    assert!(!publisher.reconcile(rt, wire.as_ref()));
    assert!(open().is_empty());
}

/// The tables the candidate query reads are the ones that ring, apart from
/// those left out on purpose, and SQLite's hook reports every one of them that
/// nobody marks by hand.
#[test]
fn every_table_the_candidates_read_rings_or_is_left_out_on_purpose() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use std::collections::BTreeSet;
    let mut conn = connection();
    let read = Arc::new(Mutex::new(BTreeSet::new()));
    let seen = read.clone();
    conn.authorizer(Some(move |context: AuthContext<'_>| {
        if let AuthAction::Read {
            table_name,
            column_name,
        } = context.action
        {
            // Counting up an instance's events rings nothing.
            assert_ne!((table_name, column_name), ("template_instances", "seq"));
            seen.lock().unwrap().insert(table_name.to_owned());
        }
        Authorization::Allow
    }))
    .unwrap();
    source::all(&conn, 0).unwrap();
    conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .unwrap();
    let exists = |table: &str| crate::store::has_table(&conn, table).unwrap();
    let read: BTreeSet<_> = read
        .lock()
        .unwrap()
        .iter()
        .filter(|table| exists(table))
        .cloned()
        .collect();

    let marked = ["retired_agent_confirmations", "restored_customs"];
    let delays_an_end_only = [
        "live_runs",
        "run_history",
        "obligations",
        "catalog_run_installs",
    ];
    let hooked: BTreeSet<_> = APPROVAL_TABLES
        .iter()
        .copied()
        .chain(["revoked_install_ids"])
        .collect();
    let expected: BTreeSet<_> = hooked
        .iter()
        .copied()
        .chain(marked)
        // Only clearing a home wait, not every meta write, changes scopes.
        .chain(["meta"])
        // Undo records denials with the service stopped, before the first
        // publication reads them. They never change under a running publisher.
        .chain(["undo_denials", "undo_denied_runs"])
        .chain(delays_an_end_only)
        .map(str::to_owned)
        .collect();
    assert_eq!(read, expected);

    // SQLite never calls the hook for a table without a rowid.
    let without_rowid = |table: &str| -> bool {
        conn.query_row(
            "SELECT wr FROM pragma_table_list WHERE schema='main' AND name=?1",
            [table],
            |row| row.get(0),
        )
        .unwrap()
    };
    for table in &hooked {
        assert!(!without_rowid(table), "{table} needs a mark by hand");
    }
    for table in marked.iter().chain(&["flow_scope_sessions"]) {
        assert!(without_rowid(table), "{table} would ring by itself");
    }
}

#[test]
fn a_restored_custom_wait_stops_access_retained_for_work() {
    let (fixture, daemon, _) = three_kinds();
    let rt = &fixture.rt;
    assert!(matches!(
        rt.admit_trigger("own", "manual", basal_proto::JsonText::null())
            .unwrap(),
        crate::Admission::Admitted { .. }
    ));
    let running = Running::start(rt, &daemon);
    // The run alone retains the record until the saved script is marked
    // as needing local approval.
    let (_, sent) = running.sql("UPDATE flows SET approved_version=NULL WHERE flow_id='own'");
    assert_eq!(ended(&sent), 0);
    let (passes, sent) = running.sql(
        "INSERT INTO restored_customs(flow_id,version,code_hash,origin)
         SELECT flow_id,version,code_hash,'another_computer' FROM installs WHERE flow_id='own' AND version=1",
    );
    assert_eq!((passes, ended(&sent)), (1, 1));
    let (passes, sent) = running.sql("UPDATE restored_customs SET revision=1 WHERE flow_id='own'");
    assert_eq!(passes, 0);
    assert!(sent.is_empty());
    let (passes, sent) = running.sql("DELETE FROM restored_customs WHERE flow_id='own'");
    assert_eq!(passes, 1);
    assert_eq!(published(&sent), ["own"]);
}

#[test]
fn each_changed_table_leads_to_one_pass_that_publishes_its_record() {
    let (fixture, daemon, copy) = three_kinds();
    let rt = &fixture.rt;
    let running = Running::start(rt, &daemon);
    let copy = copy.as_str();

    // Each statement takes a record away, and the next one brings it back.
    for (off, on, flow) in [
        (
            "UPDATE flows SET removed=1 WHERE flow_id='own'",
            "UPDATE flows SET removed=0 WHERE flow_id='own'",
            "own",
        ),
        (
            "UPDATE installs SET revoked_at=1 WHERE flow_id='own'",
            "UPDATE installs SET revoked_at=NULL WHERE flow_id='own'",
            "own",
        ),
        (
            "INSERT INTO revoked_install_ids(install_id) VALUES('install-own')",
            "DELETE FROM revoked_install_ids WHERE install_id='install-own'",
            "own",
        ),
        (
            "UPDATE template_instances SET expires_at=0 WHERE flow_id='instance'",
            "UPDATE template_instances SET expires_at=9223372036854775807 WHERE flow_id='instance'",
            "instance",
        ),
        (
            "UPDATE package_approvals SET state='declined' WHERE package='parent'",
            "UPDATE package_approvals SET state='approved' WHERE package='parent'",
            "instance",
        ),
        (
            "INSERT INTO instance_revocations(flow_id,version,reason,revoked_at) VALUES('instance',1,'test',0)",
            "DELETE FROM instance_revocations WHERE flow_id='instance'",
            "instance",
        ),
        (
            "UPDATE catalog_copies SET intent='off'",
            "UPDATE catalog_copies SET intent='on'",
            copy,
        ),
        (
            "UPDATE catalog_installs SET installed=0",
            "UPDATE catalog_installs SET installed=1",
            copy,
        ),
    ] {
        let (passes, sent) = running.sql(off);
        assert_eq!((passes, ended(&sent)), (1, 1), "{off}");
        assert!(published(&sent).is_empty(), "{off}");
        let (passes, sent) = running.sql(on);
        assert_eq!((passes, ended(&sent)), (1, 0), "{on}");
        assert_eq!(published(&sent), [flow], "{on}");
    }

    let (passes, sent) = running
        .sql("UPDATE instance_install_ids SET install_id='id-again' WHERE flow_id='instance'");
    assert_eq!((passes, ended(&sent)), (1, 1));
    assert_eq!(published(&sent), ["instance"]);
    assert_eq!(
        sent[0].records[0].attributes.flow_install_id.as_deref(),
        Some("id-again")
    );

    // A package version can only be added. Alone it changes no record.
    let (passes, sent) = running.sql(
        "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
         SELECT package,2,script,manifest,code_hash,0 FROM package_versions WHERE package='parent'",
    );
    assert_eq!(passes, 1);
    assert!(sent.is_empty());

    // The confirmation alone ends the record. The statement goes through no
    // table that SQLite's hook reports.
    let retired = || {
        rt.observe_agent_identity(
            EVENT_AGENT,
            basal_host::identity_watch::AgentIdentity::Retired,
        )
        .unwrap();
    };
    let (passes, sent) = running.after(retired);
    assert_eq!((passes, ended(&sent)), (1, 1));
}

#[test]
fn work_that_decides_no_record_leaves_the_publisher_asleep() {
    let (fixture, daemon, _) = three_kinds();
    let rt = &fixture.rt;
    let running = Running::start(rt, &daemon);
    let reads = rt.store().burst_reads_for_test();
    let (passes, sent) = running.after(|| {
        for _ in 0..100 {
            // The engine's bell: runs, calls, workers.
            rt.shared.signal.bump();
        }
    });
    assert_eq!(passes, 0);
    assert!(sent.is_empty());
    assert_eq!(rt.store().burst_reads_for_test(), reads);

    // A run of the approved version needs no new record, and a write that is
    // rolled back changed nothing.
    let (passes, _) = running.after(|| {
        rt.admit_trigger("own", "manual", basal_proto::JsonText::null())
            .unwrap();
        let refused: crate::Result<()> = rt.store().write(|tx| {
            tx.execute("UPDATE flows SET removed=1", [])?;
            rt.store().overview_changes().scope.mark();
            Err(crate::CoreError::Invalid("rolled back".into()))
        });
        assert!(refused.is_err());
        write(
            rt,
            "INSERT INTO meta(key,value) VALUES('unrelated','value')",
        );
    });
    assert_eq!(passes, 0);
}

#[test]
fn an_event_of_an_instance_leaves_the_publisher_asleep_unless_the_instance_changed() {
    let (fixture, daemon, _) = three_kinds();
    let rt = &fixture.rt;
    write(
        rt,
        "UPDATE template_instances SET current_version=1 WHERE flow_id='instance'",
    );
    let manifest = crate::Manifest::parse_stored(&runnable("instance")).unwrap();
    let running = Running::start(rt, &daemon);
    let notice = |change: Option<&str>| {
        rt.store()
            .write(|tx| {
                if let Some(sql) = change {
                    assert_eq!(tx.execute(sql, [])?, 1, "{sql}");
                }
                crate::template_events::enqueue_with_manifest(
                    tx,
                    "instance",
                    "flow_instance_rescheduled",
                    0,
                    Some(&manifest),
                )
            })
            .unwrap();
    };
    let (passes, sent) = running.after(|| notice(None));
    assert_eq!(passes, 0);
    assert!(sent.is_empty());
    let (passes, sent) = running.after(|| {
        notice(Some(
            "UPDATE template_instances SET expires_at=0 WHERE flow_id='instance'",
        ))
    });
    assert_eq!((passes, ended(&sent)), (1, 1));
    let counted: (i64, i64) = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT (SELECT seq FROM template_instances WHERE flow_id='instance'),
                    (SELECT COUNT(*) FROM template_event_outbox WHERE flow_id='instance')",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap();
    assert_eq!(counted, (2, 2));
}

#[test]
fn the_daemon_leads_to_a_pass_only_if_its_connection_or_targets_changed() {
    // This host passes the daemon's announcements on, as in production.
    let mut daemon = None;
    let fixture = TestRuntime::with_host_factory(|store| {
        let wire = daemon.insert(ScopeDaemon::for_store(&store)).clone();
        Arc::new(basal_host::core_host::CoreHost::new(wire))
    });
    let daemon = daemon.unwrap();
    let rt = &fixture.rt;
    seed(rt, "own", "{}", true);
    seed_bound_instance(rt);
    daemon.watching.store(true, Ordering::SeqCst);
    let running = Running::start(rt, &daemon);
    let rung = engine_rings(rt);
    let announce = || (daemon.announce.lock().unwrap().as_ref().unwrap())();

    // A new generation with the same targets.
    let reads = rt.store().burst_reads_for_test();
    let (passes, _) = running.after(|| {
        daemon.generation.fetch_add(1, Ordering::SeqCst);
        announce();
    });
    assert_eq!(passes, 0);
    assert_eq!(rt.store().burst_reads_for_test(), reads);
    assert_eq!(rung.load(Ordering::SeqCst), 0, "no run waits for a catalog");

    let (passes, sent) = running.after(|| {
        daemon.generation.fetch_add(1, Ordering::SeqCst);
        daemon.hide_plexus.store(true, Ordering::SeqCst);
        announce();
    });
    assert_eq!(passes, 1);
    assert_eq!(published(&sent), ["instance"], "its module is plexus");

    // The announcement comes before the copy that contains the change.
    let (passes, sent) = running.after(|| {
        announce();
        wait_until("a second look", || {
            running.asleep().limit.unwrap() <= Duration::from_secs(1)
        });
        daemon.generation.fetch_add(1, Ordering::SeqCst);
        daemon.hide_plexus.store(false, Ordering::SeqCst);
        wait_until("a publication", || !daemon.sent.lock().unwrap().is_empty());
    });
    assert_eq!(passes, 1);
    assert_eq!(published(&sent), ["instance"]);

    let (passes, sent) = running.after(|| {
        daemon.connection.fetch_add(1, Ordering::SeqCst);
        daemon.synced.store(false, Ordering::SeqCst);
        announce();
    });
    assert_eq!(passes, 1);
    assert!(sent[0].full);
    assert_eq!(sent[0].records.len(), 2);
}

/// `three_kinds` on a clock the test moves.
fn on_manual_clock(fixture: &mut TestRuntime, now: i64) -> crate::Clock {
    let clock = crate::Clock::manual(now);
    Arc::make_mut(&mut fixture.rt.config).clock = clock.clone();
    clock
}

#[test]
fn an_instance_loses_its_record_when_it_expires_and_nothing_else_happens() {
    let mut fixture = TestRuntime::new();
    let clock = on_manual_clock(&mut fixture, 1_000);
    let rt = &fixture.rt;
    seed_bound_instance(rt);
    write(
        rt,
        "UPDATE template_instances SET expires_at=6000 WHERE flow_id='instance'",
    );
    let daemon = ScopeDaemon::new(rt);
    let running = Running::start(rt, &daemon);
    assert_eq!(running.asleep().limit, Some(Duration::from_secs(5)));
    let (passes, sent) = running.after(|| {
        clock.set(6_000);
        // The time a test sets doesn't end a wait, so look at it again.
        rt.store().overview_changes().scope_bell().nudge();
        wait_until("a publication", || !daemon.sent.lock().unwrap().is_empty());
    });
    assert_eq!((passes, ended(&sent)), (1, 1));
}

#[test]
fn scope_expiry_ignores_ongoing_copies_but_keeps_finite_copies_and_leases() {
    let mut fixture = TestRuntime::new();
    let clock = on_manual_clock(&mut fixture, 1_000);
    let rt = &fixture.rt;
    seed_bound_instance(rt);
    write(
        rt,
        &format!(
            "UPDATE template_instances SET expires_at={} WHERE flow_id='instance'",
            crate::templates::NO_INSTANCE_END
        ),
    );
    let daemon = ScopeDaemon::new(rt);
    let mut publisher = ScopePublisher::default();
    let mut next = || {
        assert!(!publisher.reconcile(rt, daemon.as_ref()));
        publisher.next_expiry_for_test()
    };
    assert_eq!(next(), None);

    seed(rt, "finite", "{}", true);
    write(
        rt,
        "INSERT INTO template_instances(flow_id,params,expires_at,grant_guards)
         VALUES('finite','{}',9000,'[]')",
    );
    assert_eq!(next(), Some(9_000));
    write(
        rt,
        "INSERT INTO flow_scope_sessions(ref,epoch,flow_id,version,install_id,incarnation,agent_id,expires_at_ms)
         VALUES('target',100,'finite',1,'install-finite',0,'ALF',6000)",
    );
    assert_eq!(next(), Some(6_000));
    clock.set(6_000);
    assert_eq!(next(), Some(9_000));
    write(rt, "UPDATE flows SET removed=1 WHERE flow_id='finite'");
    assert_eq!(next(), None);
}

#[test]
fn a_target_lease_wakes_the_publisher_when_it_starts_ends_and_expires() {
    use basal_host::{CallRequest, target_scope::TargetCall};
    let mut fixture = TestRuntime::new();
    let clock = on_manual_clock(&mut fixture, 1_000);
    let rt = &fixture.rt;
    let manifest = json!({"audience":{"kind":"agent","id":"ALF"},"deadline":"2m",
        "ops":[{"module":"plexus","op":"send","for_target":"delegate"}]})
    .to_string();
    seed(rt, "target-flow", &manifest, true);
    let daemon = ScopeDaemon::new(rt);
    let running = Running::start(rt, &daemon);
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
    let lease = |expires_at_ms| {
        let call = TargetCall {
            agent: "ALF".into(),
            version: 1,
            expires_at_ms,
            args: json!({}),
            replay: false,
        };
        let session = daemon.flow_scope_session().unwrap();
        rt.authorize_target(daemon.as_ref(), &request, &call, session, None)
            .unwrap()
    };
    let mut first = None;
    let (passes, _) = running.after(|| first = Some(lease(100_000)));
    assert_eq!(passes, 1, "the publisher must learn when the lease expires");
    let first = first.unwrap();
    let expires = first.scope.expires_at_ms;
    assert_eq!(
        running.asleep().limit,
        Some(Duration::from_millis((expires - 1_000) as u64))
    );
    let (passes, sent) = running.after(|| (first.retire)().unwrap());
    assert_eq!((passes, ended(&sent)), (1, 1));

    let mut second = None;
    let (passes, _) = running.after(|| second = Some(lease(100_000)));
    assert_eq!(passes, 1);
    let (passes, sent) = running.after(|| {
        clock.set(expires);
        rt.store().overview_changes().scope_bell().nudge();
        wait_until("a publication", || !daemon.sent.lock().unwrap().is_empty());
    });
    assert_eq!((passes, ended(&sent)), (1, 1));
    let (passes, _) = running.after(|| (second.unwrap().retire)().unwrap());
    assert_eq!(passes, 0, "the lease has ended already");
}

#[test]
fn a_run_refused_for_its_missing_record_starts_when_the_record_is_accepted() {
    let (mut fixture, daemon) = scoped_event_fixture();
    on_manual_clock(&mut fixture, 1_000);
    let rt = &fixture.rt;
    for flow in ["waits", "other"] {
        seed(rt, flow, &runnable(flow), true);
    }
    *daemon.refused_flow.lock().unwrap() = Some("waits".into());
    let running = Running::start(rt, &daemon);
    let run = |flow: &str| {
        let admitted = rt
            .admit_trigger(flow, "manual", basal_proto::JsonText::null())
            .unwrap();
        let id = admitted.run_id().unwrap().to_owned();
        rt.store()
            .read(|c| crate::run_store_sql::live(c, &id))
            .unwrap()
            .unwrap()
    };
    let waits = run("waits");
    let other = run("other");
    let refusals = |live: &crate::run_store_sql::LiveRun| {
        matches!(rt.check_install_gate(live).unwrap(), Gate::Deferred)
    };
    // The publisher backs off after the refusal, and a waiting run doesn't
    // make it try more often.
    let (passes, _) = running.after(|| assert!(refusals(&waits) && refusals(&waits)));
    assert_eq!(passes, 0);
    // This one waits for something else: its approval.
    running.sql("UPDATE installs SET state='superseded',approved_at=NULL WHERE flow_id='other'");
    assert!(refusals(&other));
    assert!(rt.startable().unwrap().is_empty());

    let rung = engine_rings(rt);
    *daemon.refused_flow.lock().unwrap() = None;
    let (passes, sent) = running.after(|| rt.store().overview_changes().scope.ring());
    assert_eq!(passes, 1, "the acceptance must not wake the publisher");
    assert_eq!(published(&sent), ["waits"]);
    assert_eq!(rung.load(Ordering::SeqCst), 1, "the engine looks for runs");
    assert_eq!(
        rt.startable().unwrap(),
        [(waits.run_id.clone(), "waits".to_owned())]
    );
    assert!(matches!(rt.check_install_gate(&waits).unwrap(), Gate::Open));
    assert!(rt.gate_wait(&other.run_id).is_some(), "its timer stays");

    // An unchanged record frees nobody, even on the same route.
    rt.back_off(
        &waits.run_id,
        Some(basal_host::flow_scope::flow_route_key("waits", 1)),
    )
    .unwrap();
    let (passes, sent) = running.after(|| rt.store().overview_changes().scope.ring());
    assert_eq!(passes, 1);
    assert!(sent.is_empty());
    assert!(rt.gate_wait(&waits.run_id).is_some());
}

#[test]
fn a_run_without_a_record_asks_for_a_pass() {
    let (fixture, daemon) = scoped_event_fixture();
    let rt = &fixture.rt;
    seed(rt, "own", &runnable("own"), true);
    let running = Running::start(rt, &daemon);
    let id = rt
        .admit_trigger("own", "manual", basal_proto::JsonText::null())
        .unwrap()
        .run_id()
        .unwrap()
        .to_owned();
    let live = rt
        .store()
        .read(|c| crate::run_store_sql::live(c, &id))
        .unwrap()
        .unwrap();
    rt.set_test_flow_head_ready("own", 1, false);
    let (passes, _) = running.after(|| {
        assert!(matches!(
            rt.check_install_gate(&live).unwrap(),
            Gate::Deferred
        ))
    });
    assert_eq!(passes, 1);
}

/// The agent registry answers every question with its whole list. Instances
/// name their agent themselves, and a pass that only the fallback timer started
/// has no reason to expect another answer for an author.
#[test]
fn the_agent_list_is_read_for_authors_only_and_rarely_without_a_reason() {
    let mut fixture = TestRuntime::new();
    let clock = on_manual_clock(&mut fixture, 1_000);
    fixture.catalog.add_named_agent("agent_writer", "WRITER");
    let rt = &fixture.rt;
    seed_bound_instance(rt);
    let daemon = ScopeDaemon::new(rt);
    let mut publisher = ScopePublisher::default();
    let before = fixture.catalog.agent_registry_reads();
    let reads = || fixture.catalog.agent_registry_reads() - before;
    // One turn of the publisher's loop whose sleep reaches its limit.
    let mut turn = || {
        publisher.sleep(rt, daemon.as_ref(), Duration::ZERO, || false);
        publisher.reconcile(rt, daemon.as_ref())
    };
    assert!(!turn());
    assert!(!turn());
    assert_eq!(reads(), 0, "an instance has no author to look up");

    seed(rt, "own", "{}", true);
    write(
        rt,
        "UPDATE installs SET author='WRITER' WHERE flow_id='own'",
    );
    assert!(!turn());
    assert_eq!(reads(), 1);
    for _ in 0..9 {
        clock.advance(30_000);
        assert!(!turn());
    }
    assert_eq!(reads(), 1, "nothing rang");
    clock.advance(30_000);
    assert!(!turn());
    assert_eq!(reads(), 2, "the answer was five minutes old");

    seed(rt, "another", "{}", true);
    assert!(!turn());
    assert_eq!(reads(), 3, "a change always asks");
    daemon.connection.fetch_add(1, Ordering::SeqCst);
    daemon.synced.store(false, Ordering::SeqCst);
    assert!(!turn());
    assert_eq!(reads(), 4, "so does a new connection");

    fixture
        .catalog
        .fail_agent_registry(Some(WireError::NeverSent("core restarting".into())));
    write(rt, "UPDATE flows SET created_at=1 WHERE flow_id='own'");
    assert!(turn());
    assert!(turn());
    assert_eq!(reads(), 6, "a failed read is no answer");
    fixture.catalog.fail_agent_registry(None);
    assert!(!turn());
    assert_eq!(reads(), 7);
}

#[test]
fn a_change_ends_the_wait_after_a_failed_pass() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    seed(rt, "refused", "{}", true);
    let daemon = ScopeDaemon::new(rt);
    *daemon.refused_flow.lock().unwrap() = Some("refused".into());
    let running = Running::start(rt, &daemon);
    let (passes, sent) = running.after(|| seed(rt, "later", "{}", true));
    assert_eq!(passes, 1);
    assert!(published(&sent).contains(&"later"));
}
