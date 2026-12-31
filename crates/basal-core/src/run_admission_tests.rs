use super::*;
use crate::run_log::Lsn;
use crate::run_store_sql::{GcFloor, Meta};
use crate::schedule::spec::{DEFAULT_EACH_CAP, MAX_EACH_CAP};
use crate::{Clock, Config, Durability, InstallGate, NoHooks, Runtime};
use basal_host::{MockCatalog, mock::MockHost};
use serde_json::json;
use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};

#[path = "execution_home_wait_tests.rs"]
mod home_wait;

#[path = "schedule_undo_tests.rs"]
mod schedule_undo;

struct Watermark(EpochLsn);
impl AdmissionLog for Watermark {
    fn synced_lsn(&self) -> EpochLsn {
        self.0
    }
}
fn synced() -> EpochLsn {
    EpochLsn {
        log_epoch: 7,
        lsn: Lsn {
            sequence: 3,
            offset: 512,
        },
    }
}
struct CrashOn {
    boundary: Boundary,
    after: usize,
    seen: AtomicUsize,
}
impl Hooks for CrashOn {
    fn at(&self, _: &str, boundary: &Boundary) -> Step {
        if *boundary == self.boundary && self.seen.fetch_add(1, Ordering::SeqCst) + 1 == self.after
        {
            Step::Crash
        } else {
            Step::Continue
        }
    }
}
struct Fixture {
    store: Arc<Store>,
    rt: Runtime,
    dir: std::path::PathBuf,
    cleanup: bool,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.rt.quiesce();
        if self.cleanup {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}
impl Fixture {
    fn new(tag: &str) -> Self {
        Self::open(crate::test_support::timestamp_scratch("run-admission", tag))
    }
    fn open(dir: std::path::PathBuf) -> Self {
        Self::open_with_hooks(dir, Arc::new(NoHooks))
    }
    fn open_with_hooks(dir: std::path::PathBuf, hooks: Arc<dyn Hooks>) -> Self {
        let store = Arc::new(Store::open(dir.join("core.db"), Durability::throwaway()).unwrap());
        let catalog = MockCatalog::standard();
        catalog.set_event(
            "source",
            "changed",
            1,
            basal_host::EventDecl {
                headers: vec!["agent".into()],
                origin: basal_host::EventOrigin::External,
                body: basal_host::EventBody::Inline,
            },
        );
        let rt = Runtime::new(
            store.clone(),
            Arc::new(MockHost::new()),
            Arc::new(catalog),
            hooks,
            None,
            Config {
                clock: Clock::manual(1000),
                install_gate: InstallGate::Off,
                ..Config::default()
            },
        )
        .expect("runtime startup");
        Self {
            store,
            rt,
            dir,
            cleanup: true,
        }
    }
    fn schema(&self) {
        self.rt
            .store()
            .write(|tx| {
                sql::create_test_schema(
                    tx,
                    &Meta {
                        store_id: self.rt.store().store_id().into(),
                        log_epoch: 7,
                        log_hwm: synced(),
                        commit_seq: 0,
                        gc_floor: GcFloor {
                            log_epoch: 7,
                            first_retained: 3,
                            predecessor: None,
                            synced_lsn: synced().lsn,
                            live_starts: Default::default(),
                        },
                        migration_phase: "done".into(),
                    },
                )
            })
            .unwrap();
    }
    fn path(&self, hooks: Arc<dyn Hooks>) -> RunAdmission {
        let synced = self.store.read(sql::meta).unwrap().log_hwm;
        RunAdmission::new_for_test(self.store.clone(), Arc::new(Watermark(synced)), hooks)
    }
    fn approve(&self, id: &str, version: u32, epoch: u32, trigger: Value) {
        let mut manifest = json!({"id":id,"version":version,"state_epoch":epoch,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Admission test","trigger":trigger});
        crate::test_support::describe_test_upgrade(&self.rt, &mut manifest, false);
        let installed = self
            .rt
            .install(&crate::InstallRequest {
                script: "return 1;".into(),
                author: "operator".into(),
                loop_override: false,
                manifest: manifest.to_string(),
            })
            .unwrap();
        self.rt
            .approve(
                id,
                version,
                &installed.code_hash,
                &format!("approve-{id}-{version}"),
            )
            .unwrap();
    }
    fn event(&self, id: &str) {
        self.approve(
            id,
            1,
            1,
            json!({"events":[{"module":"source","name":"changed","version":1}]}),
        );
    }
    fn scheduled(&self, id: &str) {
        self.approve(id, 1, 1, json!({"schedule":{"interval":"1m"}}));
    }
    fn catalog_copy(&self, id: &str) {
        self.store.write(|tx| {
            tx.execute("INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed)
                SELECT 'catalog',version,'item','incarnation',code_hash,script,manifest,1,'[]',1,1 FROM installs WHERE flow_id=?1", [id])?;
            tx.execute("UPDATE flows SET package='catalog',owner='agent' WHERE flow_id=?1", [id])?;
            tx.execute("INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,approved_via,serving_install_id)
                VALUES(?1,'catalog','agent','on',1,1,'catalog_install','catalog-install')", [id])?;
            Ok(())
        }).unwrap();
    }
    fn catalog_wait(&self, waiting: bool) {
        self.store.write(|tx| {
            tx.execute("UPDATE catalog_installs SET awaiting_local_check=?1 WHERE package='catalog' AND version=1", [waiting])?;
            Ok(())
        }).unwrap();
    }
    fn count(&self, table: &str) -> i64 {
        self.rt
            .store()
            .read(|c| Ok(c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?))
            .unwrap()
    }
    fn planned(&self, flow: &str, trigger: &str, due: i64) {
        self.rt.store().write(|tx| {
            let seq = if tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='live_runs')", [], |r| r.get::<_,bool>(0))? { Some(next_sequence(tx)?) } else { None };
            tx.execute("INSERT INTO schedule_fires(flow_id,trigger_id,version,due_ms,payload,planned_at,seq) VALUES (?1,?2,1,?3,'{}',0,?4)", params![flow,trigger,due,seq])?;
            Ok(())
        }).unwrap();
    }
    fn ids(&self) -> Vec<String> {
        self.rt
            .store()
            .read(|c| {
                Ok(
                    c.prepare("SELECT run_id FROM live_runs ORDER BY admit_seq,run_id")?
                        .query_map([], |r| r.get(0))?
                        .collect::<rusqlite::Result<_>>()?,
                )
            })
            .unwrap()
    }
}
fn ctx(max_runs: u32) -> AdmitContext {
    AdmitContext {
        now_ms: 1000,
        rate: crate::RateLimits {
            max_runs,
            ..Default::default()
        },
        default_deadline_ms: 600_000,
    }
}
fn notice(n: u64) -> Notice {
    Notice {
        published_at_ms: 1000,
        subject: "ck.account.event.source.changed.v1".into(),
        event_key: format!("{n:064x}"),
        digest: "a".repeat(64),
        headers: Default::default(),
    }
}
fn tick(path: &RunAdmission, at: i64) -> Result<TickReport> {
    path.tick_at(
        Timestamp::from_millisecond(at).unwrap(),
        &SchedulerConfig::default(),
        &ctx(100),
    )
}

#[test]
fn waiting_catalog_fire_preserves_due_time_and_oldest_queued_payload() {
    let f = Fixture::new("catalog-waiting-fire");
    f.scheduled("waiting");
    f.event("eligible");
    f.event("bad");
    f.schema();
    f.catalog_copy("waiting");
    let path = f.path(Arc::new(NoHooks));
    for now in [61_000, 121_000] {
        assert_eq!(tick(&path, now).unwrap().new_runs().len(), 1);
    }
    f.planned("waiting", "saved", 151_000);
    f.planned("bad", "bad", i64::MAX);
    f.planned("eligible", "good", 151_000);
    let saved = || {
        f.store
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT seq,payload FROM schedule_fires WHERE flow_id='waiting'",
                    [],
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
                )?)
            })
            .unwrap()
    };
    let before = saved();
    let now = Timestamp::from_millisecond(181_000).unwrap();
    assert_eq!(
        f.store
            .read(|conn| schedule::tick::due_flows(conn, now))
            .unwrap(),
        ["waiting"]
    );
    f.catalog_wait(true);
    f.store
        .write(|tx| {
            assert!(
                schedule::tick::plan_flow_staged(tx, "waiting", now, &SchedulerConfig::default())?
                    .is_none()
            );
            Ok(())
        })
        .unwrap();
    let due = || {
        f.store
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT next_due_ms FROM schedules WHERE flow_id='waiting'",
                    [],
                    |r| r.get::<_, i64>(0),
                )?)
            })
            .unwrap()
    };
    assert_eq!(due(), 181_000);
    let report = tick(&path, 181_000).unwrap();
    assert!(report.coalesced.is_empty());
    assert_eq!(report.admitted[0].flow_id, "eligible");
    assert_eq!(f.count("schedule_dropped"), 1);
    assert_eq!(f.count("schedule_fires"), 1);
    assert_eq!(saved(), before);
    assert_eq!(due(), 181_000);

    let writes = f.store.write_transactions_for_test();
    assert!(tick(&path, 181_000).unwrap().new_runs().is_empty());
    assert_eq!(f.store.write_transactions_for_test(), writes);

    // The old schedule is still on v1, but replacing the flow with checked v2
    // must plan its missed times before the schedule itself is replaced.
    f.store.write(|tx| {
        tx.execute_batch("UPDATE catalog_installs SET installed=0 WHERE package='catalog';
            INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed)
            SELECT package,2,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,2,1 FROM catalog_installs WHERE package='catalog';
            UPDATE flows SET approved_version=2 WHERE flow_id='waiting';
            UPDATE catalog_copies SET version=2 WHERE flow_id='waiting';")?;
        let planned = schedule::tick::plan_flow(tx, "waiting", Timestamp::from_millisecond(250_000).unwrap(), &SchedulerConfig::default())?.unwrap();
        assert!(planned.fires.iter().any(|fire| fire.payload.get("catch_up").is_some()));
        Ok(())
    }).unwrap();
    assert!(due() > 250_000);
}

#[test]
fn waiting_catalog_pin_checks_use_indexed_package_and_version() {
    let f = Fixture::new("catalog-waiting-query-plan");
    let plan = f
        .store
        .read(|conn| {
            let sql = format!(
                "EXPLAIN QUERY PLAN SELECT f.flow_id FROM flows f
                 WHERE f.flow_id=?1 AND {}",
                crate::standing::not_waiting_catalog("f.flow_id")
            );
            Ok(conn
                .prepare(&sql)?
                .query_map(["flow"], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .unwrap();
    let active = "SEARCH active USING INDEX catalog_installs_active (package=?)";
    let pin = "SEARCH i USING INDEX sqlite_autoindex_catalog_installs_1 (package=? AND version=?)";
    let flow = "SEARCH catalog_flow USING INDEX sqlite_autoindex_flows_1 (flow_id=?)";
    assert!(plan.iter().any(|row| row.contains(flow)), "{plan:?}");
    assert!(plan.iter().any(|row| row.contains(active)), "{plan:?}");
    assert!(plan.iter().any(|row| row.contains(pin)), "{plan:?}");
}

#[test]
fn waiting_catalog_events_queue_until_confirmation() {
    let f = Fixture::new("catalog-waiting-event");
    f.event("waiting");
    f.event("unrelated");
    f.schema();
    f.catalog_copy("waiting");
    f.catalog_wait(true);
    let path = f.path(Arc::new(NoHooks));
    let ctx = ctx(100);
    let draining = |on| f.store.write(|tx| admission::set_draining(tx, on)).unwrap();
    draining(true);
    let report = path
        .admit_events(&[notice(1), notice(2)], &ctx, || Ok(()))
        .unwrap();
    assert_eq!(report.queued, 4);
    assert_eq!(report.admitted, 0);
    draining(false);
    let receipts = |flow| {
        f.store
            .read(|conn| {
                Ok(conn
                    .prepare("SELECT state FROM event_receipts WHERE flow_id=?1 ORDER BY rowid")?
                    .query_map([flow], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .unwrap()
    };
    assert_eq!(path.drain_event_backlog(&ctx).unwrap(), 2);
    assert_eq!(path.drain_event_backlog(&ctx).unwrap(), 0);
    assert_eq!(receipts("unrelated"), ["admitted", "admitted"]);
    assert_eq!(receipts("waiting"), ["backlog", "backlog"]);
    assert_eq!(f.count("trigger_inbox"), 2);
    f.catalog_wait(false);
    assert_eq!(path.drain_event_backlog(&ctx).unwrap(), 2);
    assert_eq!(path.drain_event_backlog(&ctx).unwrap(), 0);
    assert_eq!(receipts("waiting"), ["admitted", "admitted"]);
    assert_eq!(f.count("trigger_inbox"), 4);
}

#[test]
fn undo_events_delivered_while_deferred_settle_as_duplicates_at_drain() {
    use crate::exchanged_requests::{Identity, insert};

    for catalog_wait in [false, true] {
        let tag = if catalog_wait {
            "exchanged-catalog"
        } else {
            "exchanged-backlog"
        };
        let f = Fixture::new(tag);
        let flow = "waiting";
        f.event(flow);
        f.schema();
        let path = f.path(Arc::new(NoHooks));
        let context = ctx(100);
        let different = notice(1);
        let carried = notice(2);
        let trigger_key = admission::trigger_key(flow, &carried.trigger_id());
        let identity = Identity::Event {
            trigger_key: &trigger_key,
        };
        f.store
            .write(|tx| insert(tx, identity.kind(), identity.digest(), 999))
            .unwrap();

        if catalog_wait {
            f.catalog_copy(flow);
            f.catalog_wait(true);
        } else {
            f.store
                .write(|tx| admission::set_draining(tx, true))
                .unwrap();
            assert_eq!(
                path.admit_events(&[different], &context, || Ok(()))
                    .unwrap()
                    .queued,
                1
            );
            f.store
                .write(|tx| admission::set_draining(tx, false))
                .unwrap();
        }
        let report = path
            .admit_events(std::slice::from_ref(&carried), &context, || Ok(()))
            .unwrap();
        assert_eq!((report.queued, report.admitted), (1, 0), "{tag}");
        if catalog_wait {
            assert_eq!(path.drain_event_backlog(&context).unwrap(), 0);
            f.catalog_wait(false);
        }
        assert_eq!(
            path.drain_event_backlog(&context).unwrap(),
            usize::from(!catalog_wait),
            "{tag}"
        );
        assert_eq!(path.drain_event_backlog(&context).unwrap(), 0);
        f.store
            .read(|conn| {
                let state: String = conn.query_row(
                    "SELECT state FROM event_receipts WHERE flow_id=?1 AND event_key=?2",
                    params![flow, carried.event_key],
                    |r| r.get(0),
                )?;
                assert_eq!(state, "admitted", "{tag}");
                let ran: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM trigger_inbox WHERE flow_id=?1 AND trigger_id=?2)",
                    params![flow, carried.trigger_id()],
                    |r| r.get(0),
                )?;
                assert!(!ran, "{tag}");
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn own_flow_self_filters_events_and_binds_the_run_without_template_state() {
    let f = Fixture::new("own-event-self");
    let installed = f.rt.install(&crate::InstallRequest {
        script: "return self.agent_id;".into(),
        author: "SYNAPSE".into(),
        loop_override: false,
        manifest: json!({"id":"own-events","version":1,"purpose":"Check my event.",
            "explanation":"An event addressed to this Fonso starts the flow.",
            "trigger":{"events":[{"module":"source","name":"changed","version":1,"match":{"agent":"$self"}}]}}).to_string(),
    }).unwrap();
    f.rt.approve("own-events", 1, &installed.code_hash, "card")
        .unwrap();
    f.schema();
    let path = f.path(Arc::new(NoHooks));
    for (n, agent, expected) in [(1, "ALF", 0), (2, "SYNAPSE", 1)] {
        let mut event = notice(n);
        event.headers.insert("agent".into(), agent.into());
        path.admit_events(&[event], &ctx(100), || Ok(())).unwrap();
        assert_eq!(f.ids().len(), expected);
    }
    let run = f.ids().remove(0);
    f.rt.store()
        .read(|c| {
            let live = sql::live(c, &run)?.unwrap();
            assert_eq!(live.self_input, json!({"agent_id":"SYNAPSE"}));
            assert_eq!(live.params_input, Value::Null);
            assert!(live.template_incarnation.is_none());
            assert!(!live.end_instance);
            Ok(())
        })
        .unwrap();
}

#[test]
fn recurring_schedule_cap_does_not_count_or_coalesce_events() {
    let f = Fixture::new("schedule-with-events");
    f.approve(
        "flow",
        1,
        1,
        json!({"schedule":{"interval":"1m"},"events":[{"module":"source","name":"changed","version":1}]}),
    );
    f.schema();
    let path = f.path(Arc::new(NoHooks));
    let report = path
        .admit_events(&[notice(1), notice(2), notice(3)], &ctx(100), || Ok(()))
        .unwrap();
    assert_eq!(report.admitted, 3);
    for at in [61_000, 121_000] {
        assert_eq!(tick(&path, at).unwrap().new_runs().len(), 1);
    }
    let report = path
        .admit_events(&[notice(4), notice(5)], &ctx(100), || Ok(()))
        .unwrap();
    assert_eq!(report.admitted, 2);
    assert_eq!(f.count("live_runs"), 7);
    assert_eq!(tick(&path, 181_000).unwrap().coalesced.len(), 1);
    assert_eq!(f.count("live_runs"), 7);
}

#[test]
fn recurring_schedule_cap_uses_indexed_live_run_lookup() {
    let f = Fixture::new("schedule-cap-plan");
    f.schema();
    let plan = f
        .store
        .read(|c| {
            let sql = format!(
                "EXPLAIN QUERY PLAN {}",
                schedule::tick::RECURRING_SCHEDULE_AT_CAP
            );
            Ok(c.prepare(&sql)?
                .query_map(params!["flow", 1, DEFAULT_EACH_CAP, MAX_EACH_CAP], |r| {
                    r.get::<_, String>(3)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .unwrap();
    assert!(
        plan.iter()
            .any(|step| step
                .contains("SEARCH live_runs USING INDEX live_runs_flow_order (flow_id=?)")),
        "{plan:?}"
    );
    assert!(
        !plan.iter().any(|step| step.contains("SCAN live_runs")),
        "{plan:?}"
    );
}

#[test]
fn recurring_schedule_cap_exempts_one_shot_fires_and_runs() {
    let f = Fixture::new("schedule-at-exemption");
    f.scheduled("flow");
    f.schema();
    let path = f.path(Arc::new(NoHooks));
    for at in [61_000, 121_000] {
        assert_eq!(tick(&path, at).unwrap().new_runs().len(), 1);
    }
    // Write the schedule and live-run rows directly to test coalescing
    // without template registration or instance lifecycle handling.
    f.store
        .write(|tx| {
            tx.execute(
                "UPDATE schedules SET spec=?1 WHERE flow_id='flow'",
                [json!({"at":"1970-01-01T00:03:01Z"}).to_string()],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(tick(&path, 181_000).unwrap().new_runs().len(), 1);
    f.store
        .write(|tx| {
            tx.execute(
                "UPDATE schedules SET spec=?1, next_due_ms=241000 WHERE flow_id='flow'",
                [json!({"interval":"1m"}).to_string()],
            )?;
            tx.execute(
                "UPDATE live_runs SET end_instance=1 WHERE admitted_at>=121000",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(tick(&path, 241_000).unwrap().new_runs().len(), 1);
    assert_eq!(tick(&path, 301_000).unwrap().coalesced.len(), 1);
}

#[test]
fn recurring_schedule_cap_applies_within_one_catch_up_tick() {
    let f = Fixture::new("schedule-catch-up");
    f.approve(
        "flow",
        1,
        1,
        json!({"schedule":{"interval":"1m","missed":"each","each_cap":4}}),
    );
    f.schema();
    let path = f.path(Arc::new(NoHooks));
    for at in [61_000, 121_000] {
        assert_eq!(tick(&path, at).unwrap().new_runs().len(), 1);
    }
    // Four catch-ups plus one on-time fire are planned. Two runs are still
    // live from earlier ticks, leaving three slots under the live-run cap.
    let report = tick(&path, 481_000).unwrap();
    assert_eq!(report.planned[0].fires.len(), 5);
    assert_eq!(report.new_runs().len(), 3);
    assert_eq!(f.count("live_runs"), 5);
    assert_eq!(report.waiting, 0);
    assert_eq!(report.coalesced.len(), 2);
    assert_eq!(report.coalesced[0].due.as_millisecond(), 421_000);
    assert_eq!(report.coalesced[1].due.as_millisecond(), 481_000);
}

#[test]
fn identity_survives_restored_counter_and_uses_full_id() {
    let f = Fixture::new("identity");
    f.event("flow");
    f.schema();
    let path = f.path(Arc::new(NoHooks));
    path.admit_events(&[notice(1)], &ctx(100), || Ok(()))
        .unwrap();
    let first = f.ids()[0].clone();
    let prefix = format!("run-{}-1-", f.rt.store().store_id());
    let entropy = first
        .strip_prefix(&prefix)
        .expect("ID contains counter and entropy suffix");
    assert_eq!(entropy.len(), 16);
    assert!(u64::from_str_radix(entropy, 16).is_ok());
    f.rt.store()
        .write(|tx| {
            tx.execute("UPDATE meta SET value='1' WHERE key='next_run'", [])?;
            Ok(())
        })
        .unwrap();
    path.admit_events(&[notice(2)], &ctx(100), || Ok(()))
        .unwrap();
    let ids = f.ids();
    assert_eq!(ids.len(), 2);
    assert_ne!(
        ids[0], ids[1],
        "restored counters must not reuse run identities"
    );
    f.rt.store()
        .read(|c| {
            for id in &ids {
                assert!(id.starts_with(&prefix));
                let live = sql::live(c, id)?.unwrap();
                assert_eq!(live.admit_lsn, synced());
                assert_eq!(live.admit_seq, 1);
                assert_eq!(live.deadline_ms, 600_000);
                assert_eq!(live.self_input, Value::Null);
                assert_eq!(live.params_input, Value::Null);
                assert_eq!(live.grant_guards, Value::Null);
                assert!(!live.end_instance);
                assert_eq!(sql::identity(c, id)?.unwrap().run_id, *id);
            }
            assert!(sql::identity(c, &first[..first.len() - 17])?.is_none());
            assert!(sql::live(c, &first[..first.len() - 17])?.is_none());
            assert_eq!(sql::meta(c)?.log_hwm, synced());
            Ok(())
        })
        .unwrap();
    assert_eq!(
        f.store
            .read(|c| Ok(c.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name='runs'",
                [],
                |r| r.get::<_, i64>(0)
            )?))
            .unwrap(),
        0
    );
}

#[test]
fn fire_and_admission_sequences_survive_empty_queues_reopen_and_rollback() {
    let mut f = Fixture::new("shared-sequence");
    f.scheduled("flow");
    f.planned("flow", "old-fire", 1000);
    let old: i64 = f
        .store
        .read(|c| Ok(c.query_row("SELECT MAX(seq) FROM schedule_fires", [], |r| r.get(0))?))
        .unwrap();
    f.schema();
    let allocated = f
        .store
        .write(|tx| {
            let n = next_sequence(tx)?;
            assert!(n > old, "cutover must seed above pending legacy fires");
            tx.execute("DELETE FROM schedule_fires", [])?;
            schedule::tick::plan_flow_staged(
                tx,
                "flow",
                Timestamp::from_millisecond(61_000).unwrap(),
                &SchedulerConfig::default(),
            )?;
            let fire: i64 =
                tx.query_row("SELECT MAX(seq) FROM schedule_fires", [], |r| r.get(0))?;
            assert!(fire > n);
            tx.execute("DELETE FROM schedule_fires", [])?;
            let (_, admit) = next_run_id(tx, f.store.store_id())?;
            assert!(admit > fire);
            Ok(admit)
        })
        .unwrap();
    let dir = f.dir.clone();
    f.cleanup = false;
    drop(f);
    let f = Fixture::open(dir);
    f.store
        .write(|tx| {
            schedule::tick::plan_flow_staged(
                tx,
                "flow",
                Timestamp::from_millisecond(121_000).unwrap(),
                &SchedulerConfig::default(),
            )?;
            let fire: i64 =
                tx.query_row("SELECT MAX(seq) FROM schedule_fires", [], |r| r.get(0))?;
            assert!(fire > allocated, "empty queues must not reset the sequence");
            Ok(())
        })
        .unwrap();
    let before: i64 = f
        .store
        .read(|c| {
            Ok(c.query_row(
                "SELECT CAST(value AS INTEGER) FROM meta WHERE key='next_run'",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    let result: Result<()> = f.store.write(|tx| {
        assert_eq!(next_sequence(tx)?, before);
        Err(CoreError::Invalid("roll back allocation".into()))
    });
    assert!(result.is_err());
    assert_eq!(f.store.write(next_sequence).unwrap(), before);
}

#[test]
fn event_pull_counts_sequentially_and_acks_only_committed_receipts() {
    let f = Fixture::new("events");
    f.event("flow");
    f.schema();
    let path = f.path(Arc::new(NoHooks));
    let acked = Cell::new(false);
    let report = path
        .admit_events(&[notice(1), notice(2)], &ctx(1), || {
            assert_eq!(f.count("live_runs"), 1);
            assert_eq!(f.count("event_receipts"), 2);
            acked.set(true);
            Ok(())
        })
        .unwrap();
    assert!(acked.get());
    assert_eq!((report.admitted, report.queued), (1, 1));
    let again = path
        .admit_events(&[notice(1), notice(2)], &ctx(1), || Ok(()))
        .unwrap();
    assert_eq!(again.duplicate, 2);
    let later = AdmitContext {
        now_ms: 3_600_000,
        ..ctx(1)
    };
    assert_eq!(path.drain_event_backlog(&later).unwrap(), 1);
    assert_eq!(f.count("live_runs"), 2);
    assert_eq!(path.drain_event_backlog(&later).unwrap(), 0);
}

#[test]
fn on_create_github_activity_runs_once_with_a_null_or_dated_expiry() {
    use crate::packages::InstanceMaker;
    use crate::templates::InstanceLifetimeRequest;

    let f = Fixture::new("ongoing-github-activity");
    let manifest = include_str!("../../../templates/github-repo-events/manifest.json");
    let script = include_str!("../../../templates/github-repo-events/flow.js");
    crate::test_support::seed_stored_version(&f.rt, script, manifest, true).unwrap();
    let start = |lifetime| {
        f.rt.instantiate_selected_with_lifetime(
            "github-repo-events",
            None,
            "BASAL",
            &json!({"repo":"example/project"}),
            lifetime,
            InstanceMaker::Agent { agent_id: "BASAL" },
        )
    };
    let omitted = |without_end_capability| InstanceLifetimeRequest::Omitted {
        without_end_capability,
    };
    assert!(start(omitted(Some(false))).is_err());
    assert!(f.ids().is_empty());
    let (ongoing, _) = start(omitted(Some(true))).unwrap();
    assert_eq!(ongoing.get("expires_at"), Some(&Value::Null));
    let first = f.ids();
    assert_eq!(first.len(), 1);
    let run = f.store.read(|c| sql::live(c, &first[0])).unwrap().unwrap();
    assert_eq!(run.trigger, json!({"kind":"created","expires_at_ms":null}));
    start(omitted(Some(true))).unwrap();
    assert_eq!(f.ids(), first);

    f.rt.end_instance(ongoing["flow_id"].as_str().unwrap())
        .unwrap();
    let (dated, _) = start(InstanceLifetimeRequest::Dated("1h")).unwrap();
    assert!(dated["expires_at"].is_i64());
    assert_eq!(
        start(omitted(Some(true))).unwrap().0["expires_at"],
        dated["expires_at"]
    );
    let next = f.ids();
    assert_eq!(next.len(), 1);
    let run = f.store.read(|c| sql::live(c, &next[0])).unwrap().unwrap();
    assert_eq!(
        run.trigger,
        json!({"kind":"created","expires_at_ms":dated["expires_at"]})
    );
}

#[test]
fn on_create_is_atomic_across_crashes_and_runs_once_per_creation() {
    for boundary in [Boundary::AdmissionWritten, Boundary::AdmissionCommitted] {
        let dir = crate::test_support::timestamp_scratch("run-admission", "on-create-crash");
        let mut crashed = Fixture::open_with_hooks(
            dir.clone(),
            Arc::new(CrashOn {
                boundary: boundary.clone(),
                after: 1,
                seen: AtomicUsize::new(0),
            }),
        );
        let values = seed_on_create(&crashed.rt);
        assert!(matches!(
            crashed
                .rt
                .instantiate("on-create", 1, "BASAL", &values, "1h"),
            Err(crate::templates::TemplateError::Store(CoreError::Cut))
        ));
        crashed.cleanup = false;
        drop(crashed);

        let f = Fixture::open(dir);
        let committed = boundary == Boundary::AdmissionCommitted;
        let before = f.ids();
        for table in [
            "template_instances",
            "live_runs",
            "trigger_inbox",
            "template_event_outbox",
        ] {
            assert_eq!(
                f.count(table),
                i64::from(committed),
                "{boundary:?}: {table}"
            );
        }
        let instance =
            f.rt.instantiate("on-create", 1, "BASAL", &values, "1h")
                .unwrap();
        let id = instance["flow_id"].as_str().unwrap();
        assert_eq!(instance["new"], !committed);
        let ids = f.ids();
        assert_eq!(ids.len(), 1);
        if committed {
            assert_eq!(ids, before);
        }
        let first = f.store.read(|c| sql::live(c, &ids[0])).unwrap().unwrap();
        assert_eq!(first.flow_id, id);
        assert_eq!(first.trigger_kind, "created");
        assert_eq!(
            first.trigger,
            json!({"kind":"created","expires_at_ms":instance["expires_at"]})
        );
        assert_eq!(first.self_input, json!({"agent_id":"BASAL"}));
        assert_eq!(first.params_input, values);

        let extended =
            f.rt.instantiate("on-create", 1, "BASAL", &values, "2h")
                .unwrap();
        assert_eq!(extended["flow_id"], id);
        assert_eq!(f.ids(), ids);
        assert_eq!(f.count("trigger_inbox"), 1);

        f.rt.end_instance(id).unwrap();
        assert!(f.ids().is_empty());
        let reopened =
            f.rt.instantiate("on-create", 1, "BASAL", &values, "3h")
                .unwrap();
        assert_eq!(reopened["flow_id"], id);
        assert_eq!(reopened["new"], false);
        let after = f.ids();
        assert_eq!(after.len(), 1);
        assert_ne!(after, ids);
        assert_eq!(f.count("trigger_inbox"), 2);
        let second = f.store.read(|c| sql::live(c, &after[0])).unwrap().unwrap();
        assert_ne!(second.trigger_id, first.trigger_id);
        assert_eq!(
            second.trigger,
            json!({"kind":"created","expires_at_ms":reopened["expires_at"]})
        );
        assert_eq!(
            f.rt.retrigger(&first.run_id).unwrap(),
            Admission::Duplicate {
                run_id: first.run_id
            }
        );
        assert_eq!(f.ids(), after);
    }
}

fn seed_on_create(rt: &Runtime) -> Value {
    let manifest = json!({
        "id":"on-create","version":1,"purpose":"Exercise creation admission.",
        "trigger":{"on_create":true,"schedule":{"interval":"1h"}},
        "params":{"name":{"type":"string","max_bytes":24}},
        "template":{"max_per_agent":10,"max_lifetime":"1d"}
    });
    crate::test_support::seed_stored_version(rt, "return true;", &manifest.to_string(), true)
        .unwrap();
    json!({"name":"example"})
}

#[test]
fn restored_use_is_atomic_with_a_new_non_preview_admission() {
    use crate::agent_move::restored_use::{self, State, tests::*};
    use crate::restore_at_rest::undo::{ReplacementUse, use_mark_tests as replacement};

    let f = Fixture::new("restored-use-admission");
    f.schema();
    for flow in ["restored-admission", "restored-preview"] {
        f.scheduled(flow);
    }
    let owner = "agent_admission";
    f.store
        .write(|tx| {
            tx.execute(
                "UPDATE flows SET owner=?1 WHERE flow_id IN ('restored-admission','restored-preview')",
                [owner],
            )?;
            Ok(())
        })
        .unwrap();
    reset_marks(&f.rt, &[owner, "other-agent"]);
    replacement::seed_unused(&f.store);
    let path = f.path(Arc::new(NoHooks));
    let preview = f.store.write(|tx| {
        path.current_attempt(
            tx,
            "restored-preview",
            "preview",
            JsonText::null(),
            "manual",
            &ctx(100),
            None,
            None,
            Some(&RunInputs::preview(json!({}), json!({}), json!([]))),
        )
    });
    assert!(matches!(preview.unwrap(), Admission::Admitted { .. }));
    assert_mark(&f.rt, owner, State::Unused);
    replacement::assert_use(&f.store, ReplacementUse::Unused);

    let aborted = f.store.write(|tx| {
        let admitted = path.fixture_current(
            tx,
            "restored-admission",
            "local",
            JsonText::null(),
            &ctx(100),
        )?;
        assert!(matches!(admitted, Admission::Admitted { .. }));
        assert_eq!(restored_use::read(tx, owner)?, Some(State::Used));
        Err::<(), _>(CoreError::Invalid("abort admission".into()))
    });
    assert!(matches!(aborted, Err(CoreError::Invalid(_))));
    assert_eq!(f.ids().len(), 1);
    assert_mark(&f.rt, owner, State::Unused);
    replacement::assert_use(&f.store, ReplacementUse::Unused);

    let admit = |path: &RunAdmission| {
        path.admit_trigger("restored-admission", "local", JsonText::null(), &ctx(100))
    };
    let Admission::Admitted { run_id } = admit(&path).unwrap() else {
        panic!("expected a new live run");
    };
    assert_mark(&f.rt, owner, State::Used);
    replacement::assert_use(&f.store, ReplacementUse::Used);
    assert_mark(&f.rt, "other-agent", State::Unused);
    reset_marks(&f.rt, &[owner]);
    replacement::seed_unused(&f.store);
    assert_eq!(admit(&path).unwrap(), Admission::Duplicate { run_id });
    assert_mark(&f.rt, owner, State::Unused);
    replacement::assert_use(&f.store, ReplacementUse::Unused);
}

#[test]
fn durable_use_only_counts_admitted_event_and_manual_retry() {
    use crate::restore_at_rest::undo::{ReplacementUse, use_mark_tests as replacement};

    let f = Fixture::new("durable-use-automation");
    f.event("flow");
    f.scheduled("manual");
    let path = f.rt.staged_admission();
    assert_eq!(
        path.admit_events(&[notice(1)], &ctx(1), || Ok(()))
            .unwrap()
            .admitted,
        1
    );
    replacement::seed_unused(&f.store);
    assert!(matches!(
        f.rt.admit_trigger("unknown", "never", JsonText::null()),
        Ok(Admission::NotApproved)
    ));
    let report = path.admit_events(&[notice(2)], &ctx(1), || Ok(())).unwrap();
    assert_eq!((report.admitted, report.queued), (0, 1));
    replacement::assert_use(&f.store, ReplacementUse::Unused);
    let later = AdmitContext {
        now_ms: 3_600_000,
        ..ctx(1)
    };
    assert_eq!(path.drain_event_backlog(&later).unwrap(), 1);
    replacement::assert_use(&f.store, ReplacementUse::Used);
    let Admission::Admitted { run_id } =
        f.rt.admit_trigger("manual", "retry", JsonText::null())
            .unwrap()
    else {
        panic!("expected a manual run");
    };
    f.rt.cancel(&run_id, "operator").unwrap();
    replacement::seed_unused(&f.store);
    assert!(matches!(
        f.rt.staged_retrigger(&run_id).unwrap(),
        Admission::Admitted { .. }
    ));
    replacement::assert_use(&f.store, ReplacementUse::Used);
    assert!(
        crate::run_retention::prune(&f.store, 20_000, 0)
            .unwrap()
            .pruned
            .contains(&run_id)
    );
    replacement::assert_use(&f.store, ReplacementUse::Used);
    replacement::seed_unused(&f.store);
    assert_eq!(
        f.rt.admit_trigger("manual", "retry", JsonText::null())
            .unwrap(),
        Admission::Tombstoned { run_id }
    );
    replacement::assert_use(&f.store, ReplacementUse::Unused);
}

#[test]
fn durable_use_template_creation_counts_without_creation_run() {
    use crate::restore_at_rest::undo::{ReplacementUse, use_mark_tests as replacement};

    let f = Fixture::new("durable-use-template");
    let manifest = json!({
        "id":"interval-copy","version":1,"purpose":"Test template creation.",
        "trigger":{"schedule":{"interval":"1h"}},
        "params":{"name":{"type":"string","max_bytes":24}},
        "template":{"max_per_agent":10,"max_lifetime":"1d"}
    });
    crate::test_support::seed_stored_version(&f.rt, "return true;", &manifest.to_string(), true)
        .unwrap();
    let create = || {
        f.rt.instantiate("interval-copy", 1, "BASAL", &json!({"name":"test"}), "1h")
            .unwrap()
    };
    replacement::seed_unused(&f.store);
    assert_eq!(create()["new"], true);
    assert!(f.ids().is_empty());
    replacement::assert_use(&f.store, ReplacementUse::Used);
    replacement::seed_unused(&f.store);
    assert_eq!(create()["new"], false);
    replacement::assert_use(&f.store, ReplacementUse::Unused);
}

#[test]
fn operator_removal_approval_is_bound_to_one_still_paused_lifetime() {
    use crate::agent_move::restored_use::{State, tests::*};
    use crate::decisions::{Answered, CardState, KEEP};
    let f = Fixture::new("removed-watch-answer");
    let template = "cortexkit--flow-watch-github";
    let manifest = json!({
        "id":template,"version":1,"purpose":"Wait for one issue.",
        "trigger":{"on_create":true,"schedule":{"interval":"5m"}},
        "params":{
            "repo":{"type":"string","max_bytes":200},"kind":{"type":"enum","values":["issue","pr"]},
            "number":{"type":"integer","min":1,"max":1000},"note":{"type":"string","max_bytes":100}
        },"template":{"max_per_agent":10,"max_lifetime":"1d"}
    });
    crate::test_support::seed_stored_version(&f.rt, "return true;", &manifest.to_string(), true)
        .unwrap();
    let start = |note: &str| {
        f.rt.instantiate(
            template,
            1,
            "BASAL",
            &json!({"repo":"acme/example","kind":"issue","number":1,"note":note}),
            "1h",
        )
        .unwrap()
    };
    let path = basal_host::DecisionPath::Consent("cingulate".into());
    let raise = |note: &str| {
        let reply = start(note);
        assert_eq!(reply["paused"], true);
        let id = reply["flow_id"].as_str().unwrap();
        let mut due = f.rt.decisions_due().unwrap();
        assert_eq!(due.len(), 1);
        let card = due.pop().unwrap();
        assert_eq!(card.flow_id, id);
        let context = card.context().unwrap();
        assert!(
            matches!(&context,basal_host::DecisionContext::ResumeRemoved{params,..} if params == &reply["params"])
        );
        raise_resume_decision(&f, &path, card)
    };
    let answer = |a| f.rt.answer_decision_on(&path, a).unwrap();
    let first = start("original");
    assert!(f.rt.decision_cards().unwrap().is_empty());
    f.rt.uninstall_flow(first["flow_id"].as_str().unwrap())
        .unwrap();
    let mut declined = raise("decline");
    declined.choice = Some(KEEP.into());
    reset_marks(&f.rt, &["BASAL", "operator"]);
    assert_eq!(answer(&declined), Answered::Now(CardState::Declined));
    assert_mark(&f.rt, "BASAL", State::Used);
    assert_mark(&f.rt, "operator", State::Unused);
    assert_eq!(start("decline")["paused"], true);
    assert!(f.rt.decisions_due().unwrap().is_empty());
    let old = raise("changed");
    f.rt.end_instance(&old.flow_id).unwrap();
    let current = raise("changed");
    assert_eq!(current.flow_id, old.flow_id);
    assert_ne!(current.dedup_key, old.dedup_key);
    reset_marks(&f.rt, &["BASAL"]);
    assert_eq!(answer(&old), Answered::AlreadyAnswered(CardState::Stale));
    let mut wrong = current.clone();
    wrong.grant_context = old.grant_context.clone();
    assert_eq!(answer(&wrong), Answered::Superseded);
    let mut unverified = current.clone();
    unverified.presence_verified = false;
    assert!(f.rt.answer_decision_on(&path, &unverified).is_err());
    assert!(f.ids().is_empty());
    assert_mark(&f.rt, "BASAL", State::Unused);
    assert_eq!(answer(&current), Answered::Now(CardState::Applied));
    assert_mark(&f.rt, "BASAL", State::Used);
    reset_marks(&f.rt, &["BASAL"]);
    assert_eq!(
        answer(&current),
        Answered::AlreadyAnswered(CardState::Applied)
    );
    assert_mark(&f.rt, "BASAL", State::Unused);
    assert!(f.rt.flow(&current.flow_id).unwrap().unwrap().enabled);
    assert!(!f.rt.flow(&declined.flow_id).unwrap().unwrap().enabled);
    assert_eq!(f.ids().len(), 1);
    let revoked = raise("revoked");
    f.store
        .write(|tx| crate::install::revoke(tx, &revoked.flow_id, 1, "ended", 1000))
        .unwrap();
    assert_eq!(
        answer(&revoked),
        Answered::AlreadyAnswered(CardState::Stale)
    );
    let late = raise("late");
    let manual = raise("original");
    f.rt.enable_flow_as(
        &manual.flow_id,
        &crate::install::Actor::Operator("operator".into()),
    )
    .unwrap();
    assert_eq!(answer(&manual), Answered::AlreadyAnswered(CardState::Stale));
    assert_eq!(f.ids().len(), 2);
    // Resuming the original does not undo a decline for the other settings.
    // Even after that copy ends, its owner must not wait for a nonexistent card.
    assert_eq!(f.rt.end_instance(&declined.flow_id).unwrap()["ended"], true);
    assert_eq!(start("decline")["paused"], true);
    assert!(f.rt.decisions_due().unwrap().is_empty());
    assert!(
        f.rt.paused_words(&declined.flow_id)
            .unwrap()
            .contains("Resume for this copy in Flows")
    );
    assert_eq!(f.ids().len(), 2);
    assert!(
        f.rt.enable_flow_as(
            &declined.flow_id,
            &crate::install::Actor::Operator("operator".into())
        )
        .unwrap()
    );
    assert_eq!(f.ids().len(), 3);
    f.rt.config().clock.set(3_601_001);
    reset_marks(&f.rt, &["BASAL"]);
    assert_eq!(answer(&late), Answered::Now(CardState::Stale));
    assert_mark(&f.rt, "BASAL", State::Unused);
    assert!(!f.rt.flow(&late.flow_id).unwrap().unwrap().enabled);
}

fn raise_resume_decision(
    f: &Fixture,
    path: &basal_host::DecisionPath,
    card: crate::decisions::DecisionRecord,
) -> basal_host::DecisionAnswer {
    let context = card.context().unwrap();
    f.rt.select_decision_path(card.seq, path, true).unwrap();
    let elicitation_id = format!("decision-{}", card.seq);
    f.rt.decision_raised(card.seq, card.revision, &elicitation_id)
        .unwrap();
    basal_host::DecisionAnswer {
        grant_context: Some(context),
        elicitation_id,
        choice: Some(crate::decisions::REENABLE.into()),
        presence_verified: true,
        dedup_key: Some(card.dedup_key),
        flow_id: card.flow_id,
        version: card.version,
        decision: card.kind,
        run_id: None,
        call_key: None,
    }
}

#[test]
fn operator_removal_stays_paused_across_same_id_retry_end_and_restart() {
    let mut f = Fixture::new("operator-removal-restart");
    let manifest = json!({
        "id":"watch-github", "version":1, "purpose":"Watch a GitHub item.",
        "trigger":{"on_create":true,"schedule":{"interval":"5m"}},
        "params":{
            "repo":{"type":"string","max_bytes":200},
            "number":{"type":"integer","min":1,"max":1000},
            "kind":{"type":"enum","values":["pr","issue","release"]},
            "state":{"type":"enum","values":["closed","merged","any_change"]},
            "note":{"type":"string","max_bytes":100}
        },
        "template":{"max_per_agent":10,"max_lifetime":"1d"}
    });
    crate::test_support::seed_stored_version(&f.rt, "return true;", &manifest.to_string(), true)
        .unwrap();
    let start = |f: &Fixture, repo, state, note| {
        f.rt.instantiate(
            "watch-github",
            1,
            "BASAL",
            &json!({"repo":repo,"kind":"pr","number":7,"state":state,"note":note}),
            "1h",
        )
        .unwrap()
    };
    let removals = |f: &Fixture, id: &str| {
        f.store
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT removed_by,removed_at FROM flows WHERE flow_id=?1",
                    [id],
                    |row| {
                        Ok((
                            row.get::<_, Option<String>>(0)?,
                            row.get::<_, Option<i64>>(1)?,
                        ))
                    },
                )?)
            })
            .unwrap()
    };
    let assert_paused = |reply: &Value| {
        assert_eq!(reply["paused"], true);
        assert_eq!(reply["next_fire_at_ms"], Value::Null);
    };
    let person = crate::install::Actor::Operator("local-direct".into());
    let first = start(&f, "Acme/Repo", "closed", "first");
    let id = first["flow_id"].as_str().unwrap();
    assert_eq!(f.ids().len(), 1);
    assert!(f.rt.uninstall_flow_as(id, &person).unwrap());
    f.rt.config().clock.set(2000);
    for _ in 0..2 {
        let retry = start(&f, "Acme/Repo", "closed", "first");
        assert_eq!(retry["flow_id"], id);
        assert_paused(&retry);
    }
    assert_eq!(
        removals(&f, id),
        (Some("operator:local-direct".into()), Some(1000))
    );
    assert!(
        f.ids().is_empty(),
        "the original setup must not be repeated"
    );
    assert_eq!(f.rt.end_instance(id).unwrap()["ended"], true);
    assert_eq!(
        removals(&f, id),
        (Some("operator:local-direct".into()), Some(2000))
    );
    let dir = f.dir.clone();
    f.cleanup = false;
    drop(f);

    let f = Fixture::open(dir);
    f.rt.config().clock.set(3000);
    let changed = start(&f, "acme/REPO", "merged", "changed");
    let changed_id = changed["flow_id"].as_str().unwrap();
    assert_ne!(changed_id, id);
    assert_paused(&changed);
    let flow = f.rt.flow(changed_id).unwrap().unwrap();
    assert_eq!(flow.disabled_by.as_deref(), Some("operator:local-direct"));
    assert_eq!(
        flow.disabled_reason.as_deref(),
        Some("recreated_after_operator_removal")
    );
    assert_eq!(removals(&f, changed_id), (None, None));
    assert_paused(&start(&f, "acme/REPO", "merged", "changed"));
    assert!(
        f.ids().is_empty(),
        "no setup starts while the new id is paused"
    );
    assert!(matches!(
        f.rt.enable_flow_as(changed_id, &crate::install::Actor::Agent("BASAL".into())),
        Err(crate::InstallError::NotYourDisable { .. })
    ));
    let original = start(&f, "Acme/Repo", "closed", "first");
    assert_paused(&original);
    assert!(f.rt.enable_flow_as(changed_id, &person).unwrap());
    let ids = f.ids();
    assert_eq!(ids.len(), 1);
    let run = f
        .store
        .read(|conn| sql::live(conn, &ids[0]))
        .unwrap()
        .unwrap();
    assert_eq!(run.flow_id, changed_id);
    assert_eq!(run.trigger_kind, "created");
    assert_eq!(run.params_input, changed["params"]);
    assert!(
        start(&f, "acme/REPO", "merged", "changed")
            .get("paused")
            .is_none()
    );
    assert_eq!(f.ids(), ids, "a live retry doesn't repeat setup");
    assert_paused(&start(&f, "Acme/Repo", "closed", "first"));
    assert_paused(&start(&f, "Acme/Repo", "any_change", "third"));

    assert!(f.rt.enable_flow_as(id, &person).unwrap());
    assert_eq!(removals(&f, id), (None, None));
    assert!(
        start(&f, "Acme/Repo", "any_change", "fourth")
            .get("paused")
            .is_none()
    );
    assert_paused(&start(&f, "Acme/Repo", "any_change", "third"));
}

#[test]
fn operator_removal_matches_new_lifetimes_without_widening_the_removed_filter() {
    let f = Fixture::new("operator-removal-filter");
    for template in ["github-ci-watch", "review-findings", "custom-repo-watch"] {
        let manifest = json!({
            "id":template, "version":1, "purpose":"Watch a repository.",
            "trigger":{"schedule":{"interval":"5m"}},
            "params":{
                "repo":{"type":"string","max_bytes":200},
                "branch":{"type":"string","max_bytes":256}
            },
            "template":{"max_per_agent":20,"max_lifetime":"1d"}
        });
        crate::test_support::seed_stored_version(
            &f.rt,
            "return true;",
            &manifest.to_string(),
            true,
        )
        .unwrap();
    }
    let start = |template, agent, repo, branch, lifetime| {
        f.rt.instantiate(
            template,
            1,
            agent,
            &json!({"repo":repo,"branch":branch}),
            lifetime,
        )
        .unwrap()
    };
    let ci = |repo, branch, lifetime| start("github-ci-watch", "BASAL", repo, branch, lifetime);
    let ended = ci("acme/a", "ended", "1h");
    let expired = ci("acme/a", "expired", "1m");
    let live = ci("acme/a", "live", "1h");
    let removed = ci("Acme/A", "main", "1h");
    let ordinary_end = ci("acme/b", "ended", "1h");
    let ordinary_expiry = ci("acme/b", "expired", "1m");
    for ended in [&ended, &ordinary_end] {
        assert_eq!(
            f.rt.end_instance(ended["flow_id"].as_str().unwrap())
                .unwrap()["ended"],
            true
        );
    }
    assert!(
        f.rt.uninstall_flow(removed["flow_id"].as_str().unwrap())
            .unwrap()
    );
    f.rt.config().clock.set(70_000);

    for (branch, previous) in [("ended", ended), ("expired", expired)] {
        let reopened = ci("acme/a", branch, "1h");
        assert_eq!(reopened["flow_id"], previous["flow_id"]);
        assert_eq!(reopened["paused"], true, "{branch}");
        assert_eq!(reopened["next_fire_at_ms"], Value::Null);
    }
    let extended = ci("acme/a", "live", "2h");
    assert_eq!(extended["flow_id"], live["flow_id"]);
    assert!(extended.get("paused").is_none());
    assert_eq!(ci("ACME/*", "all branches", "1h")["paused"], true);
    for (branch, previous) in [("ended", ordinary_end), ("expired", ordinary_expiry)] {
        let reopened = ci("acme/b", branch, "1h");
        assert_eq!(reopened["flow_id"], previous["flow_id"]);
        assert!(reopened.get("paused").is_none(), "{branch}");
    }

    let manual_pause = ci("acme/c", "main", "1h");
    f.rt.disable_flow(
        manual_pause["flow_id"].as_str().unwrap(),
        &crate::install::Actor::Operator("operator".into()),
        "recreated_after_operator_removal",
    )
    .unwrap();
    assert!(ci("acme/c", "other", "1h").get("paused").is_none());
    assert!(
        start("github-ci-watch", "ALF", "acme/a", "main", "1h")
            .get("paused")
            .is_none()
    );
    assert!(
        start("review-findings", "BASAL", "acme/a", "main", "1h")
            .get("paused")
            .is_none()
    );

    let custom = |branch| start("custom-repo-watch", "BASAL", "acme/a", branch, "1h");
    let exact = custom("main");
    assert!(
        f.rt.uninstall_flow(exact["flow_id"].as_str().unwrap())
            .unwrap()
    );
    assert_eq!(custom("main")["paused"], true);
    assert!(custom("other").get("paused").is_none());

    // The column still holds valid JSON, but the removal no longer says which
    // repository it covered. Do not start a new watch on that evidence.
    f.store
        .write(|tx| {
            tx.execute(
                "UPDATE template_instances SET params='{}' WHERE flow_id=?1",
                [removed["flow_id"].as_str().unwrap()],
            )?;
            Ok(())
        })
        .unwrap();
    let request = json!({"repo":"acme/a","branch":"another"});
    let result =
        f.rt.instantiate("github-ci-watch", 1, "BASAL", &request, "1h");
    assert!(
        matches!(result, Err(crate::templates::TemplateError::Refused(r)) if r.code == "removed_target_unreadable")
    );
    let id = crate::templates::instance_id("github-ci-watch", "BASAL", &request);
    assert!(f.rt.flow(&id).unwrap().is_none());
}

#[test]
fn operator_removal_crosses_both_names_of_a_superseded_template() {
    use crate::restore_at_rest::undo::{ReplacementUse, use_mark_tests as replacement};

    let f = Fixture::new("operator-removal-superseded-template");
    seed_watch_replacement(&f);
    let original = start_watch(&f, "watch-github", "BASAL", 7, "original");
    let original_id = original["flow_id"].as_str().unwrap();
    f.rt.uninstall_flow(original_id).unwrap();
    let supersede = || {
        use crate::packages::{PackageReconciler, PackageRegistrar};
        f.rt.supersede_package(
            PackageRegistrar::Reconciler(PackageReconciler::Core),
            "watch-github",
            "cortexkit--flow-watch-github",
        )
        .unwrap()
    };
    replacement::seed_unused(&f.store);
    let result = supersede();
    replacement::assert_use(&f.store, ReplacementUse::Used);
    replacement::seed_unused(&f.store);
    assert_eq!(supersede(), result);
    replacement::assert_use(&f.store, ReplacementUse::Unused);

    for (name, note) in [
        ("watch-github", "using the old name"),
        ("cortexkit--flow-watch-github", "using the new name"),
    ] {
        let held = start_watch(&f, name, "BASAL", 7, note);
        assert_ne!(held["flow_id"], original_id);
        assert_eq!(held["template"], "cortexkit--flow-watch-github");
        assert_eq!(held["paused"], true, "request via {name}");
        assert_eq!(held["next_fire_at_ms"], Value::Null);
        if name == "watch-github" {
            assert_eq!(held["moved_from"], name);
        } else {
            assert!(held.get("moved_from").is_none());
        }
        assert!(f.ids().is_empty());
    }
    let cards = f.rt.decisions_due().unwrap();
    assert_eq!(cards.len(), 2);
    assert!(cards.iter().all(|card| matches!(
        card.context().unwrap(),
        basal_host::DecisionContext::ResumeRemoved { template, .. }
            if template == "cortexkit--flow-watch-github"
    )));
    assert!(
        start_watch(&f, "watch-github", "BASAL", 8, "other target")
            .get("paused")
            .is_none()
    );
}

#[test]
fn operator_removal_by_the_new_name_is_honored_by_the_builtin_template() {
    let f = Fixture::new("operator-removal-prefixed-template");
    seed_watch_replacement(&f);
    let unreadable = start_watch(&f, "watch-github", "BASAL", 8, "unreadable");
    let original = start_watch(&f, "cortexkit--flow-watch-github", "BASAL", 7, "original");
    let original_id = original["flow_id"].as_str().unwrap();
    let unreadable_id = unreadable["flow_id"].as_str().unwrap();
    for id in [unreadable_id, original_id] {
        f.rt.uninstall_flow(id).unwrap();
    }
    f.store
        .write(|tx| {
            tx.execute(
                "UPDATE template_instances SET params='{}' WHERE flow_id=?1",
                [unreadable_id],
            )?;
            Ok(())
        })
        .unwrap();

    let held = start_watch(&f, "watch-github", "BASAL", 7, "changed settings");
    assert_ne!(held["flow_id"], original_id);
    assert_eq!(held["template"], "watch-github");
    assert_eq!(held["paused"], true);
    assert_eq!(held["next_fire_at_ms"], Value::Null);
    assert!(f.ids().is_empty());
    assert!(
        start_watch(&f, "watch-github", "ALF", 7, "other owner")
            .get("paused")
            .is_none()
    );
}

fn watch_manifest(id: &str, version: u32) -> Value {
    json!({
        "id":id,"version":version,"purpose":"Wait for one issue.",
        "explanation":"Exercises creation and scheduled runs without external effects.",
        "trigger":{"on_create":true,"schedule":{"interval":"5m"}},
        "params":{
            "repo":{"type":"string","max_bytes":200},"kind":{"type":"enum","values":["issue","pr"]},
            "number":{"type":"integer","min":1,"max":1000},"note":{"type":"string","max_bytes":100}
        },"template":{"max_per_agent":10,"max_lifetime":"1d"}
    })
}

fn watch_params(number: u32, note: &str) -> Value {
    json!({"repo":"acme/example","kind":"issue","number":number,"note":note})
}

fn seed_watch_replacement(f: &Fixture) {
    let script = "return true;";
    f.rt.register_approved_package_fixture(script, &watch_manifest("watch-github", 1).to_string())
        .unwrap();
    let package = "cortexkit--flow-watch-github";
    let manifest = watch_manifest(package, 1).to_string();
    let hash = crate::ids::code_hash(script, &manifest);
    f.store
        .write(|tx| {
            tx.execute(
                "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed)
                 VALUES (?1,1,'@cortexkit/flow-watch-github','first',?2,?3,?4,0,'[]',1,1)",
                rusqlite::params![package, hash.as_slice(), script, manifest],
            )?;
            Ok(())
        })
        .unwrap();
}

fn start_watch(f: &Fixture, name: &str, agent: &str, number: u32, note: &str) -> Value {
    f.rt.instantiate(name, 1, agent, &watch_params(number, note), "1h")
        .unwrap()
}

#[test]
fn operator_removal_question_follows_operator_and_module_changes_to_a_live_copy() {
    use crate::decisions::{Answered, CardState};
    use crate::packages::InstanceMaker::{Module, Operator};

    let f = Fixture::new("operator-removal-question-updated");
    let template = "watch-github";
    for (version, script) in [(1, "return 1;"), (2, "return 2;")] {
        crate::test_support::seed_stored_version(
            &f.rt,
            script,
            &watch_manifest(template, version).to_string(),
            true,
        )
        .unwrap();
    }
    let original = start_watch(&f, template, "BASAL", 7, "original");
    f.rt.uninstall_flow(original["flow_id"].as_str().unwrap())
        .unwrap();
    let held = start_watch(&f, template, "BASAL", 7, "held");
    let id = held["flow_id"].as_str().unwrap();
    let values = &held["params"];
    let update = |version, lifetime, maker| {
        f.rt.instantiate_selected(template, Some(version), "BASAL", values, lifetime, maker)
            .map(|(reply, _)| reply)
    };
    let path = basal_host::DecisionPath::Consent("cingulate".into());
    let raised = |version, expires_at| {
        let cards = f.rt.decision_cards().unwrap();
        let open: Vec<_> = cards
            .into_iter()
            .filter(|card| card.state == CardState::Open)
            .collect();
        assert_eq!(open.len(), 1);
        let card = open.into_iter().next().unwrap();
        assert_eq!(card.flow_id, id);
        assert_eq!(card.version, version);
        let basal_host::DecisionContext::ResumeRemoved {
            params,
            expires_at: end,
            ..
        } = card.context().unwrap()
        else {
            panic!("expected a resume question for {id}");
        };
        assert_eq!(&params, values);
        assert_eq!(end, expires_at, "resume question expires_at");
        raise_resume_decision(&f, &path, card)
    };
    let original = raised(1, held["expires_at"].as_i64());
    assert_eq!(
        update(1, "1h", Operator).unwrap()["expires_at"],
        held["expires_at"]
    );
    assert!(matches!(
        update(2, "2d", Module { module: "core" }),
        Err(crate::templates::TemplateError::Refused(r)) if r.code == "lifetime_too_long"
    ));
    let cards = f.rt.decision_cards().unwrap();
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0].state, CardState::Open);
    assert_eq!(Some(&cards[0].dedup_key), original.dedup_key.as_ref());

    let extended = update(1, "2h", Operator).unwrap();
    assert_eq!(extended["flow_id"], id);
    assert_eq!(extended["paused"], true);
    assert_ne!(extended["expires_at"], held["expires_at"]);
    let later = raised(1, extended["expires_at"].as_i64());
    let upgraded = update(2, "2h", Module { module: "core" }).unwrap();
    assert_eq!(upgraded["flow_id"], id);
    assert_eq!(upgraded["paused"], true);
    assert_eq!(upgraded["expires_at"], extended["expires_at"]);
    let latest = raised(2, extended["expires_at"].as_i64());

    let answer = |a| f.rt.answer_decision_on(&path, a).unwrap();
    for old in [&original, &later] {
        assert_ne!(old.dedup_key, latest.dedup_key);
        assert_eq!(answer(old), Answered::AlreadyAnswered(CardState::Stale));
    }
    assert!(!f.rt.flow(id).unwrap().unwrap().enabled);
    assert!(f.ids().is_empty());
    assert_eq!(answer(&latest), Answered::Now(CardState::Applied));
    assert!(f.rt.flow(id).unwrap().unwrap().enabled);
    assert_eq!(f.ids().len(), 1);
}

#[test]
fn operator_removal_question_is_not_added_for_an_operator_request_decline_or_normal_pause() {
    use crate::decisions::{Answered, CardState, KEEP};
    use crate::install::Actor;
    use crate::packages::InstanceMaker::Operator;

    let f = Fixture::new("operator-removal-no-new-question");
    let template = "watch-github";
    crate::test_support::seed_stored_version(
        &f.rt,
        "return true;",
        &watch_manifest(template, 1).to_string(),
        true,
    )
    .unwrap();
    let update = |number, note, lifetime| {
        f.rt.instantiate_selected(
            template,
            Some(1),
            "BASAL",
            &watch_params(number, note),
            lifetime,
            Operator,
        )
        .unwrap()
        .0
    };
    let original = start_watch(&f, template, "BASAL", 7, "original");
    f.rt.uninstall_flow(original["flow_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(update(7, "operator request", "1h")["paused"], true);
    assert!(f.rt.decision_cards().unwrap().is_empty());

    let held = start_watch(&f, template, "BASAL", 7, "declined");
    let path = basal_host::DecisionPath::Consent("cingulate".into());
    let card = f.rt.decisions_due().unwrap().pop().unwrap();
    assert_eq!(held["flow_id"], card.flow_id);
    let mut answer = raise_resume_decision(&f, &path, card);
    answer.choice = Some(KEEP.into());
    assert_eq!(
        f.rt.answer_decision_on(&path, &answer).unwrap(),
        Answered::Now(CardState::Declined)
    );
    assert_eq!(update(7, "declined", "2h")["paused"], true);

    let normal = start_watch(&f, template, "BASAL", 8, "normal pause");
    f.rt.disable_flow(
        normal["flow_id"].as_str().unwrap(),
        &Actor::Operator("operator".into()),
        "normal pause",
    )
    .unwrap();
    let extended = update(8, "normal pause", "2h");
    assert_eq!(extended["flow_id"], normal["flow_id"]);
    assert_eq!(extended["paused"], true);
    let cards = f.rt.decision_cards().unwrap();
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0].state, CardState::Declined);
}

#[test]
fn on_create_refusal_rolls_back_creation_and_reopen() {
    let f = Fixture::new("on-create-gated");
    let values = seed_on_create(&f.rt);
    let drain = |on| f.store.write(|tx| admission::set_draining(tx, on)).unwrap();
    let create = || f.rt.instantiate("on-create", 1, "BASAL", &values, "1h");
    let assert_refused = || {
        let Err(crate::templates::TemplateError::Refused(refusal)) = create() else {
            panic!("expected a creation refusal");
        };
        assert_eq!(refusal.code, "on_create_not_admitted");
        assert_eq!(refusal.detail, json!({"reason":"draining"}));
        assert!(refusal.message.unwrap().contains("Try again"));
    };
    drain(true);
    assert_refused();
    assert_eq!(f.count("template_instances"), 0);
    assert_eq!(f.count("template_event_outbox"), 0);
    assert_eq!(f.count("live_runs"), 0);

    drain(false);
    let instance = create().unwrap();
    let id = instance["flow_id"].as_str().unwrap();
    f.rt.end_instance(id).unwrap();
    drain(true);
    assert_refused();
    assert!(f.store.read(|c| crate::packages::removed(c, id)).unwrap());
    assert_eq!(f.count("template_event_outbox"), 2);
    assert_eq!(f.count("trigger_inbox"), 1);
}

#[test]
fn admission_boundaries_preserve_atomicity_and_redelivery() {
    // This list is the admission stage's closed set. Later crash verification
    // combines it with the boundaries owned by the other lifecycle stages.
    for boundary in [Boundary::AdmissionWritten, Boundary::AdmissionCommitted] {
        crash_case(boundary);
    }
}

pub(crate) fn crash_case(boundary: Boundary) {
    let mut f = Fixture::new("crash");
    f.event("flow");
    f.schema();
    let dir = f.dir.clone();
    let crash = Arc::new(CrashOn {
        boundary: boundary.clone(),
        after: if boundary == Boundary::AdmissionWritten {
            2
        } else {
            1
        },
        seen: AtomicUsize::new(0),
    });
    let path = f.path(crash);
    let acked = Cell::new(false);
    assert_eq!(
        path.admit_events(&[notice(1), notice(2)], &ctx(100), || {
            acked.set(true);
            Ok(())
        }),
        Err(CoreError::Cut)
    );
    assert!(!acked.get());
    drop(path);
    f.cleanup = false;
    drop(f);
    let committed = boundary == Boundary::AdmissionCommitted;
    {
        // Look before the runtime starts: this fixture has no run log, so a
        // start takes the runs for ones whose log was lost and ends them.
        let store = Store::open(dir.join("core.db"), Durability::throwaway()).unwrap();
        let live: i64 = store
            .read(|c| Ok(c.query_row("SELECT count(*) FROM live_runs", [], |r| r.get(0))?))
            .unwrap();
        assert_eq!(live, if committed { 2 } else { 0 });
    }
    let restarted = Fixture::open(dir);
    assert_eq!(
        restarted.count("event_receipts"),
        if committed { 2 } else { 0 }
    );
    assert_eq!(
        restarted.count("run_identities"),
        if committed { 2 } else { 0 }
    );
    let before = restarted.ids();
    let path = restarted.path(Arc::new(NoHooks));
    let report = path
        .admit_events(&[notice(1), notice(2)], &ctx(100), || Ok(()))
        .unwrap();
    if committed {
        assert_eq!(report.duplicate, 2);
        assert_eq!(restarted.ids(), before);
    } else {
        assert_eq!(report.admitted, 2);
    }
    assert_eq!(restarted.count("trigger_inbox"), 2);
    restarted
        .rt
        .store()
        .read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT runs FROM rate_windows WHERE flow_id='flow'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                2
            );
            assert_eq!(
                c.query_row("SELECT value FROM meta WHERE key='next_run'", [], |r| {
                    r.get::<_, String>(0)
                })?,
                "3"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn corrupt_scheduled_fire_rolls_back_its_rate_counter_identity_and_epoch_reset() {
    let f = Fixture::new("bad-fire");
    f.approve("flow", 1, 2, json!({"schedule":{"interval":"1m"}}));
    f.schema();
    // A due time outside Timestamp's range is detected after admission writes.
    f.rt.store()
        .write(|tx| {
            tx.execute("UPDATE flows SET state_epoch=1 WHERE flow_id='flow'", [])?;
            tx.execute(
                "INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('flow','key','42',5,1)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    f.planned("flow", "bad", i64::MAX);
    f.planned("flow", "good", 1000);
    let report = tick(&f.path(Arc::new(NoHooks)), 1000).unwrap();
    assert_eq!(report.new_runs().len(), 1);
    assert_eq!(f.count("schedule_dropped"), 1);
    assert_eq!(f.count("schedule_fires"), 0);
    assert_eq!(f.count("run_identities"), 1);
    assert_eq!(f.count("state_resets"), 1);
    assert_eq!(f.count("kv"), 0);
    f.rt.store()
        .read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT runs FROM rate_windows WHERE flow_id='flow'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                1
            );
            let live = sql::live(c, report.new_runs()[0])?.unwrap();
            assert_eq!(live.trigger_id, "good");
            // The two planned fires used 1 and 2; the failed admission must
            // roll back 3 so the good fire, rather than a gap, receives it.
            assert_eq!(live.admit_seq, 3);
            assert_eq!(crate::state_epoch::recorded(c, "flow")?, 2);
            Ok(())
        })
        .unwrap();
}

#[test]
fn store_failure_aborts_entire_tick_including_schedule_advancement() {
    let f = Fixture::new("store-fatal");
    f.scheduled("a");
    f.scheduled("b");
    f.schema();
    let before =
        f.rt.store()
            .read(|c| {
                Ok(
                    c.prepare("SELECT flow_id,next_due_ms FROM schedules ORDER BY flow_id")?
                        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?
                        .collect::<rusqlite::Result<Vec<_>>>()?,
                )
            })
            .unwrap();
    f.rt.store().write(|tx| {
        tx.execute_batch("CREATE TRIGGER fail_admission BEFORE INSERT ON live_runs WHEN NEW.flow_id='b' BEGIN SELECT RAISE(ABORT,'storage failure stand-in'); END;")?;
        Ok(())
    }).unwrap();
    let error = tick(&f.path(Arc::new(NoHooks)), 61_000).unwrap_err();
    assert!(matches!(error, CoreError::Store(_)), "{error:?}");
    for table in [
        "live_runs",
        "run_identities",
        "trigger_inbox",
        "rate_windows",
        "schedule_fires",
    ] {
        assert_eq!(f.count(table), 0, "{table} leaked from failed tick");
    }
    let after =
        f.rt.store()
            .read(|c| {
                Ok(
                    c.prepare("SELECT flow_id,next_due_ms FROM schedules ORDER BY flow_id")?
                        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?
                        .collect::<rusqlite::Result<Vec<_>>>()?,
                )
            })
            .unwrap();
    assert_eq!(after, before);
}

#[test]
fn fires_planned_for_a_replaced_version_keep_their_own_numbers() {
    let f = Fixture::new("replaced-version-numbers");
    f.scheduled("kept");
    f.scheduled("replaced");
    f.schema();
    let path = f.path(Arc::new(NoHooks));
    // Fires that stay queued are what a number could be shared with.
    f.rt.store()
        .write(|tx| admission::set_draining(tx, true))
        .unwrap();
    assert_eq!(tick(&path, 61_000).unwrap().planned.len(), 2);
    // Approving a new version plans what the old one still owes this way.
    let owed =
        f.rt.store()
            .write(|tx| {
                crate::schedule::tick::plan_flow(
                    tx,
                    "replaced",
                    Timestamp::from_millisecond(121_000).unwrap(),
                    &SchedulerConfig::default(),
                )
            })
            .unwrap();
    assert_eq!(owed.unwrap().fires.len(), 1);
    assert_eq!(tick(&path, 181_000).unwrap().planned.len(), 2);
}

#[test]
fn a_start_raises_the_counter_above_every_queued_fire() {
    let mut f = Fixture::new("queue-ahead-of-counter");
    f.scheduled("flow");
    let queued = f
        .store
        .write(|tx| {
            // While admission is stopped, planned fires stay queued.
            admission::set_draining(tx, true)?;
            // As an earlier build left it: the fire has the number that the
            // counter gives out next.
            let seq = upcoming_sequence(tx)?;
            tx.execute(
                "INSERT INTO schedule_fires(flow_id,trigger_id,version,due_ms,payload,planned_at,seq)
                 VALUES ('flow','owed',1,1000,'{}',0,?1)",
                [seq],
            )?;
            Ok(seq)
        })
        .unwrap();
    let dir = f.dir.clone();
    f.cleanup = false;
    drop(f);

    let f = Fixture::open(dir);
    assert_eq!(f.store.read(upcoming_sequence).unwrap(), queued + 1);
    let report = tick(&f.path(Arc::new(NoHooks)), 61_000).unwrap();
    assert_eq!((report.planned.len(), report.waiting), (1, 2));

    // A counter that is far enough is neither lowered nor written again.
    f.store
        .write(|tx| {
            tx.execute("UPDATE meta SET value='100' WHERE key='next_run'", [])?;
            Ok(())
        })
        .unwrap();
    let writes = f.store.write_transactions_for_test();
    raise_sequence_above_queue(&f.store).unwrap();
    assert_eq!(f.store.write_transactions_for_test(), writes);
    assert_eq!(f.store.read(upcoming_sequence).unwrap(), 100);
}

#[test]
fn draining_and_busy_flows_keep_planned_fires_without_blocking_other_flows() {
    let f = Fixture::new("held-fire");
    f.scheduled("busy");
    f.scheduled("other");
    f.schema();
    f.planned("busy", "old-epoch", 1000);
    let path = f.path(Arc::new(NoHooks));
    tick(&path, 1000).unwrap();
    let old = f.ids()[0].clone();
    f.approve("busy", 2, 2, json!({"schedule":{"interval":"1m"}}));
    f.planned("busy", "new-epoch", 1001);
    f.planned("other", "unrelated", 1001);
    let report = tick(&path, 1001).unwrap();
    assert_eq!(report.new_runs().len(), 1);
    assert_eq!(report.waiting, 1);
    assert_eq!(f.count("state_resets"), 0);
    f.rt.store()
        .write(|tx| admission::set_draining(tx, true))
        .unwrap();
    let report = tick(&path, 61_000).unwrap();
    assert_eq!(report.new_runs().len(), 0);
    assert_eq!(report.planned.len(), 2);
    assert_eq!(report.waiting, 3);
    f.rt.store()
        .write(|tx| {
            admission::set_draining(tx, false)?;
            // Terminal commit belongs to RunStore; release its live slot as a stub.
            tx.execute("DELETE FROM live_runs WHERE run_id=?1", [&old])?;
            Ok(())
        })
        .unwrap();
    let report = tick(&path, 61_000).unwrap();
    assert_eq!(report.waiting, 0);
    assert_eq!(report.new_runs().len(), 3);
    assert_eq!(f.count("state_resets"), 1);
}

/// The clock of a virtual machine or a dual-boot computer can run ahead until
/// the next time sync.
#[test]
fn schedules_go_on_after_the_clock_was_put_back() {
    let f = Fixture::new("clock-put-back");
    f.approve("before", 1, 1, json!({"schedule":{"interval":"1h"}}));
    f.rt.config.clock.set(DAY);
    f.approve("during", 1, 1, json!({"schedule":{"interval":"1h"}}));
    f.schema();
    let path = f.path(Arc::new(NoHooks));
    // Live runs count towards a cap, so take them out as if they had ended.
    let end_runs = || {
        f.rt.store()
            .write(|tx| Ok(tx.execute("DELETE FROM live_runs", [])?))
            .unwrap()
    };
    tick(&path, DAY + 1_000).unwrap();
    assert_eq!(end_runs(), 2, "one catch-up and one on-time run");

    assert!(tick(&path, 2_000).unwrap().new_runs().is_empty());
    let due: Vec<(String, i64)> =
        f.rt.store()
            .read(|c| {
                Ok(
                    c.prepare("SELECT flow_id,next_due_ms FROM schedules ORDER BY flow_id")?
                        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                        .collect::<rusqlite::Result<_>>()?,
                )
            })
            .unwrap();
    assert_eq!(
        due,
        [
            ("before".to_owned(), HOUR + 1_000),
            ("during".to_owned(), HOUR + 2_000)
        ]
    );
    assert_eq!(tick(&path, HOUR + 2_000).unwrap().new_runs().len(), 2);
    end_runs();

    // The time that the wrong clock showed comes again. What fired then has
    // had its run.
    tick(&path, DAY + 1_000).unwrap();
    let runs: i64 =
        f.rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT COUNT(*) FROM trigger_inbox WHERE flow_id='before'",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
    assert_eq!(runs, 3);
}

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;

/// The next due time and the state of a flow's schedule.
fn schedule_of(f: &Fixture, flow: &str) -> (i64, String) {
    f.rt.store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT next_due_ms,state FROM schedules WHERE flow_id=?1",
                [flow],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap()
}

/// Stores what older time zone rules had made of the schedule.
fn by_older_rules(f: &Fixture, flow: &str, next: i64, fired: Option<i64>, written: i64) {
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE schedules SET next_due_ms=?2,last_fired_ms=?3,updated_at=?4 WHERE flow_id=?1",
                params![flow, next, fired, written],
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_due_time_that_new_zone_rules_do_not_know_fires_once() {
    let f = Fixture::new("older-zone-rules");
    for flow in ["alone", "followed"] {
        f.approve(flow, 1, 1, json!({"schedule":{"cron":"0 9 * * *"}}));
    }
    assert_eq!(schedule_of(&f, "alone").0, 9 * HOUR);
    f.schema();
    let path = f.path(Arc::new(NoHooks));
    by_older_rules(&f, "alone", 8 * HOUR, None, 1000);
    assert_eq!(tick(&path, 8 * HOUR + 1000).unwrap().new_runs().len(), 1);
    assert_eq!(
        schedule_of(&f, "alone"),
        (9 * HOUR, "active".to_owned()),
        "the next one comes from the present rules"
    );
    // After a sleep, the old due time and one of the present rules have passed.
    by_older_rules(&f, "alone", 2 * DAY, None, 1000);
    by_older_rules(&f, "followed", 8 * HOUR, None, 1000);
    assert_eq!(tick(&path, 9 * HOUR + 1000).unwrap().new_runs().len(), 2);
    assert_eq!(
        schedule_of(&f, "followed"),
        (DAY + 9 * HOUR, "active".to_owned())
    );
}

#[test]
fn new_zone_rules_move_due_times_without_firing_or_losing_one() {
    let f = Fixture::new("new-zone-rules");
    for flow in ["later", "passed", "fired", "owed", "replaced", "held"] {
        f.approve(flow, 1, 1, json!({"schedule":{"cron":"0 9 * * *"}}));
    }
    f.approve("interval", 1, 1, json!({"schedule":{"interval":"1h"}}));
    // The program starts at half past nine on the second day.
    let now = DAY + 9 * HOUR + HOUR / 2;
    // Written after nine, so the old rules put the next one at ten tomorrow.
    let evening = DAY + 9 * HOUR + 1000;
    let nine = Some(DAY + 9 * HOUR);
    by_older_rules(&f, "later", 2 * DAY + 10 * HOUR, nine, evening);
    by_older_rules(&f, "held", 2 * DAY + 10 * HOUR, nine, evening);
    // The old rules expect today's at ten. By the new ones it has passed.
    by_older_rules(&f, "passed", DAY + 10 * HOUR, Some(10 * HOUR), 10 * HOUR);
    // The old rules fired today's at eight.
    let eight = DAY + 8 * HOUR;
    by_older_rules(&f, "fired", 2 * DAY + 8 * HOUR, Some(eight), eight + 1000);
    // It was due while the program was stopped.
    by_older_rules(&f, "owed", eight, Some(8 * HOUR), 8 * HOUR);
    // What an earlier version of the flow fired at eight says nothing about
    // this one's pattern.
    by_older_rules(&f, "replaced", DAY + 10 * HOUR, Some(eight), eight + 1000);
    by_older_rules(&f, "interval", 2 * DAY, None, 1000);
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE schedules SET anchor_ms=?1 WHERE flow_id='replaced'",
                [eight + 1000],
            )?;
            tx.execute_batch(
                "UPDATE flows SET owner='agent_a' WHERE flow_id='held';
                 INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at)
                     VALUES('agent_a','archived','cut','file',1);",
            )?;
            Ok(())
        })
        .unwrap();

    let follow = |release: &str| {
        let now = Timestamp::from_millisecond(now).unwrap();
        schedule::table::follow_zone_data(&f.store, release, now).unwrap()
    };
    assert_eq!(follow(schedule::spec::zone_data_release()), 0);
    assert_eq!(schedule_of(&f, "later").0, 2 * DAY + 10 * HOUR);

    assert_eq!(follow("next"), 4);
    let due = |flow: &str| schedule_of(&f, flow).0;
    assert_eq!(due("later"), 2 * DAY + 9 * HOUR);
    assert_eq!(due("passed"), DAY + 9 * HOUR, "the next tick fires it");
    assert_eq!(due("fired"), 2 * DAY + 9 * HOUR, "not today again");
    assert_eq!(due("owed"), eight);
    assert_eq!(due("replaced"), DAY + 9 * HOUR);
    assert_eq!(due("interval"), 2 * DAY, "real time has no zone");
    assert_eq!(due("held"), 2 * DAY + 10 * HOUR, "a held agent's rows stay");

    by_older_rules(&f, "later", 2 * DAY + 10 * HOUR, None, evening);
    assert_eq!(follow("next"), 0, "each release is followed once");
    assert_eq!(due("later"), 2 * DAY + 10 * HOUR);
}

/// A tick reads the time before it waits for the store. A schedule written in
/// between is some milliseconds ahead of it, although nobody touched the clock.
#[test]
fn a_schedule_written_during_a_tick_stays_as_it_is() {
    let logs = basal_host::test_support::logs::CapturedLogs::new();
    let f = Fixture::new("written-during-tick");
    f.scheduled("due");
    f.rt.config.clock.set(90_003);
    f.scheduled("fresh");
    f.schema();
    let fresh = || -> (i64, i64, i64) {
        f.rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT anchor_ms,next_due_ms,updated_at FROM schedules WHERE flow_id='fresh'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )?)
            })
            .unwrap()
    };
    let written = (90_000, 150_000, 90_003);
    assert_eq!(fresh(), written);
    let path = f.path(Arc::new(NoHooks));
    // The other schedule is due, so this tick goes through all of its steps.
    assert_eq!(tick(&path, 89_998).unwrap().new_runs().len(), 1);
    assert_eq!(fresh(), written);
    // Nothing is due now, so the quick check must find nothing to do.
    let writes = f.store.write_transactions_for_test();
    tick(&path, 89_999).unwrap();
    assert_eq!(f.store.write_transactions_for_test(), writes);
    let logs = logs.0.lock().unwrap();
    assert!(
        logs.iter()
            .all(|(_, fields)| !fields.contains("clock was put back")),
        "{logs:?}"
    );
}

#[test]
fn admission_epoch_fence_failure_never_acknowledges() {
    let f = Fixture::new("fence");
    f.event("flow");
    f.schema();
    let path = RunAdmission::new_for_test(
        f.store.clone(),
        Arc::new(Watermark(EpochLsn {
            log_epoch: 6,
            ..synced()
        })),
        Arc::new(NoHooks),
    );
    let acked = Cell::new(false);
    assert!(matches!(
        path.admit_events(&[notice(1)], &ctx(100), || {
            acked.set(true);
            Ok(())
        }),
        Err(CoreError::Store(_))
    ));
    assert!(!acked.get());
    assert_eq!(f.count("live_runs"), 0);
    assert_eq!(f.count("event_receipts"), 0);
}

#[test]
fn blocked_planned_fires_do_not_open_idle_write_transactions() {
    let f = Fixture::new("idle-held-fire");
    f.scheduled("busy");
    f.scheduled("ready");
    f.schema();
    let path = f.path(Arc::new(NoHooks));
    f.planned("busy", "old-epoch", 1000);
    assert_eq!(tick(&path, 1000).unwrap().new_runs().len(), 1);
    f.approve("busy", 2, 2, json!({"schedule":{"interval":"1m"}}));
    f.planned("busy", "new-epoch", 1001);
    let measure = |waiting| {
        let writes = f.store.write_transactions_for_test();
        let report = tick(&path, 1001).unwrap();
        assert_eq!(report.waiting, waiting);
        assert!(report.new_runs().is_empty());
        f.store.write_transactions_for_test() - writes
    };
    let state_busy = measure(1);
    f.store
        .write(|tx| admission::set_draining(tx, true))
        .unwrap();
    f.planned("ready", "drained", 1001);
    let draining = measure(2);
    assert_eq!([state_busy, draining], [0, 0], "idle write transactions");
    f.store
        .write(|tx| admission::set_draining(tx, false))
        .unwrap();
    assert_eq!(tick(&path, 1001).unwrap().new_runs().len(), 1);
}

#[test]
fn template_admission_snapshots_all_inputs_and_one_shot_end_flag() {
    let f = Fixture::new("template-inputs");
    f.schema();
    let manifest = json!({"id":"package","version":1,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Admission inputs",
        "params":{"at":{"type":"timestamp","max_ahead":"1d"},"note":{"type":"string","max_bytes":4096}},
        "template":{"max_per_agent":2,"max_lifetime":"1d"},
        "trigger":{"schedule":{"at":"$params.at"}}
    }).to_string();
    let guards =
        json!([{"param":"path","root":"/allowed/child","under":["/allowed"],"existed":true}]);
    // Seed the already-approved instance state: registration and instantiate
    // validation are covered by the package/template tests, not admission.
    f.store.write(|tx| {
        tx.execute("INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at) VALUES ('package',1,'return 1;',?1,?2,1000)", params![manifest, crate::ids::code_hash("return 1;", &manifest).as_slice()])?;
        tx.execute("INSERT INTO flows(flow_id,owner,approved_version,created_at,package,first_approved_at) VALUES ('instance','agent_47120287c700722b',1,1000,'package',1000)", [])?;
        tx.execute("INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,incarnation) VALUES ('instance',?1,?2,3600000,9)", params![json!({"note":"Grüße","path":"/allowed/child"}).to_string(), guards.to_string()])?;
        Ok(())
    }).unwrap();
    let path = f.path(Arc::new(NoHooks));
    let admitted = path
        .admit_trigger(
            "instance",
            "manual",
            JsonText::new("{\"payload\":7}").unwrap(),
            &ctx(100),
        )
        .unwrap();
    let id = admitted.run_id().unwrap();
    f.store.write(|tx| {
        tx.execute("UPDATE template_instances SET params='{}',grant_guards='[]',incarnation=10 WHERE flow_id='instance'", [])?;
        Ok(())
    }).unwrap();
    f.store
        .read(|c| {
            let live = sql::live(c, id)?.unwrap();
            assert_eq!(
                live.self_input,
                json!({"agent_id":"agent_47120287c700722b"})
            );
            assert_eq!(
                live.params_input,
                json!({"note":"Grüße","path":"/allowed/child"})
            );
            assert_eq!(live.grant_guards, guards);
            assert_eq!(live.template_incarnation, Some(9));
            assert!(live.end_instance);
            assert_eq!(live.trigger, json!({"payload":7}));
            let identity = sql::identity(c, id)?.unwrap();
            assert_eq!(identity.flow_version, 1);
            assert_eq!(
                identity.code_hash,
                crate::ids::code_hash(
                    "return 1;",
                    &c.query_row("SELECT manifest FROM package_versions", [], |r| r
                        .get::<_, String>(0))?
                )
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn production_constructors_use_recovered_log_admission() {
    let f = Fixture::new("production");
    f.event("flow");
    let admitted =
        f.rt.admit_trigger("flow", "manual", JsonText::null())
            .unwrap();
    let id = admitted.run_id().unwrap();
    let prefix = format!("run-{}-1-", f.store.store_id());
    let nonce = id
        .strip_prefix(&prefix)
        .expect("full store and sequence identity");
    assert_eq!(nonce.len(), 16);
    assert!(nonce.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(f.count("live_runs"), 1);
    assert!(f.dir.join("run-log").exists());
    f.store
        .read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT count(*) FROM sqlite_schema WHERE name IN ('runs','journal')",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn history_lost_holds_the_slot_and_blocks_a_new_state_epoch() {
    let f = Fixture::new("history-lost-slot");
    f.schema();
    f.scheduled("busy");
    let path = f.path(Arc::new(NoHooks));
    let Admission::Admitted { run_id } = path
        .admit_trigger("busy", "old", JsonText::null(), &ctx(100))
        .unwrap()
    else {
        panic!("admitted")
    };
    f.store
        .write(|tx| {
            tx.execute(
                "UPDATE live_runs SET history_lost=1 WHERE run_id=?1",
                [&run_id],
            )?;
            Ok(())
        })
        .unwrap();
    f.approve("busy", 2, 2, json!({"schedule":{"interval":"1m"}}));
    assert_eq!(
        path.admit_trigger("busy", "new", JsonText::null(), &ctx(100))
            .unwrap(),
        Admission::StateBusy
    );
    assert_eq!(f.count("live_runs"), 1);
    assert!(f.store.read(|c| sql::history_lost(c, &run_id)).unwrap());
}

/// A planned run is in no cut, and the schedule has moved past its time.
#[test]
fn a_planned_run_keeps_an_agent_from_being_frozen_until_it_has_run() {
    let f = Fixture::new("agent-move-planned");
    f.scheduled("sched");
    f.schema();
    f.store
        .write(|tx| {
            tx.execute("UPDATE flows SET owner='agent_a'", [])?;
            admission::set_draining(tx, true)
        })
        .unwrap();
    let path = f.path(Arc::new(NoHooks));
    assert_eq!(tick(&path, 61_000).unwrap().waiting, 1);
    let cut = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let freeze = || {
        f.store
            .write(|tx| crate::agent_move::freeze(tx, "agent_a", cut, 61_000))
            .unwrap()
    };
    let busy = freeze().unwrap_err();
    assert_eq!(busy.code, "run_active");
    assert!(
        busy.reason.contains("sched") && busy.reason.contains("drained"),
        "{}",
        busy.reason
    );
    assert_eq!(f.count("agent_move_holds"), 0);
    assert_eq!(f.count("schedule_fires"), 1);
    f.store
        .write(|tx| admission::set_draining(tx, false))
        .unwrap();
    assert!(freeze().unwrap_err().reason.contains("about to start"));

    // The run for its original time starts here, and the move goes on after it.
    assert_eq!(tick(&path, 62_000).unwrap().new_runs().len(), 1);
    f.store
        .write(|tx| Ok(tx.execute("DELETE FROM live_runs", [])?))
        .unwrap();
    freeze().unwrap();
    // A repeat for the same cut finds the agent held, not busy.
    f.planned("sched", "left-by-an-earlier-build", 61_000);
    freeze().unwrap();
}

#[test]
fn planned_runs_that_can_no_longer_start_do_not_hold_a_move() {
    let f = Fixture::new("agent-move-leftover");
    f.scheduled("sched");
    f.schema();
    f.planned("sched", "leftover", 1000);
    f.store
        .write(|tx| {
            tx.execute("UPDATE flows SET owner='agent_a'", [])?;
            tx.execute(
                "INSERT INTO meta VALUES ('restore.home.wait:agent_a','restored')",
                [],
            )?;
            // The next pass drops none of these while it lasts.
            admission::set_draining(tx, true)
        })
        .unwrap();
    let busy = |change: &str| {
        let mut found = None;
        f.store
            .write(|tx| {
                tx.execute_batch(change)?;
                found = Some(crate::agent_move::cut_busy(tx, "agent_a", 1000)?);
                Err::<(), _>(CoreError::Invalid("undo the change".into()))
            })
            .unwrap_err();
        found.expect("the change was made")
    };
    assert_eq!(busy("").unwrap().code, "run_active");
    for change in [
        "UPDATE flows SET state='disabled',disabled_by='operator:operator',disabled_reason='paused',disabled_at=1",
        "UPDATE flows SET removed=1",
        "UPDATE flows SET approved_version=NULL",
        "UPDATE installs SET script='return 2;'",
        "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at) VALUES ('sched','{}','[]',1000)",
        "INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES ('agent_a','frozen','cut',NULL,1)",
    ] {
        assert_eq!(busy(change), None, "{change}");
    }
    f.store.write(|tx| {
        tx.execute("UPDATE flows SET state='disabled',disabled_by='operator:operator',disabled_reason='paused',disabled_at=1", [])?;
        crate::agent_move::freeze(tx, "agent_a", "restore-cut", 1000)?.unwrap();
        crate::agent_move::lift(tx, "agent_a", "restore-cut", 1001)?;
        assert!(crate::restore_at_rest::home_wait::contains(tx, "agent_a")?);
        Ok(())
    }).unwrap();
    assert_eq!(f.count("schedule_fires"), 1);
}

#[test]
fn restored_home_wait_alone_does_not_hold_a_cut() {
    let f = Fixture::new("agent-move-home-wait-only");
    f.scheduled("sched");
    f.schema();
    f.store
        .write(|tx| {
            tx.execute_batch(
                "UPDATE flows SET owner='agent_a';
             INSERT INTO meta VALUES ('restore.home.wait:agent_a','restored');",
            )?;
            assert_eq!(crate::agent_move::cut_busy(tx, "agent_a", 61_000)?, None);
            crate::agent_move::freeze(tx, "agent_a", "restore-cut", 61_000)?.unwrap();
            assert!(crate::restore_at_rest::home_wait::contains(tx, "agent_a")?);
            crate::agent_move::lift(tx, "agent_a", "restore-cut", 61_001)?;
            assert_eq!(crate::agent_move::hold(tx, "agent_a")?, None);
            assert!(crate::restore_at_rest::home_wait::contains(tx, "agent_a")?);
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_frozen_agent_defers_fires_and_events_until_the_move_is_aborted() {
    let f = Fixture::new("agent-move-freeze");
    f.scheduled("sched");
    f.event("ev");
    f.schema();
    let cut = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    f.rt.store()
        .write(|tx| {
            tx.execute("UPDATE flows SET owner='agent_a'", [])?;
            crate::agent_move::freeze(tx, "agent_a", cut, 1000)?
                .map_err(|b| CoreError::Invalid(b.reason))
        })
        .unwrap();
    let due_before: i64 = f
        .store
        .read(|c| {
            Ok(c.query_row(
                "SELECT next_due_ms FROM schedules WHERE flow_id='sched'",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    let path = f.path(Arc::new(NoHooks));
    // While frozen nothing runs: due times pass unplanned and the event
    // waits in the backlog as it would for a rate limit.
    let report = tick(&path, 181_000).unwrap();
    assert!(report.new_runs().is_empty());
    assert!(report.planned.is_empty());
    let events = path
        .admit_events(&[notice(1)], &ctx(100), || Ok(()))
        .unwrap();
    assert_eq!((events.admitted, events.queued), (0, 1));
    assert_eq!(path.drain_event_backlog(&ctx(100)).unwrap(), 0);
    assert_eq!(f.count("live_runs"), 0);
    assert_eq!(
        f.store
            .read(|c| Ok(c.query_row(
                "SELECT next_due_ms FROM schedules WHERE flow_id='sched'",
                [],
                |r| r.get::<_, i64>(0)
            )?))
            .unwrap(),
        due_before,
        "the schedule did not advance"
    );
    // Abort lifts the freeze: the missed due times are settled by the
    // schedule's `missed` policy and the queued event runs.
    f.rt.store()
        .write(|tx| crate::agent_move::lift(tx, "agent_a", cut, 0))
        .unwrap();
    let report = tick(&path, 181_000).unwrap();
    assert!(!report.new_runs().is_empty());
    let triggers: Vec<String> = f
        .store
        .read(|c| {
            Ok(
                c.prepare("SELECT trigger FROM live_runs WHERE flow_id='sched'")?
                    .query_map([], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?,
            )
        })
        .unwrap();
    assert!(
        triggers.iter().any(|t| t.contains("catch_up")),
        "{triggers:?}"
    );
    assert_eq!(path.drain_event_backlog(&ctx(100)).unwrap(), 1);
}
