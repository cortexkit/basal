mod common;

#[allow(dead_code, reason = "shared with restore-command unit fixtures")]
#[path = "../src/restore_command/test_support.rs"]
mod test_support;

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use basal_core::restore_at_rest::Counts;
use basal_core::{Clock, Config, Durability, NoHooks, RestoreHold, RunState, Store};
use basal_host::mock::MockHost;
use basal_host::{MockCatalog, MockConsent};
use basal_module::dryrun::DryRunConfig;
use basal_module::engine::{EngineConfig, PassReport};
use basal_module::module::{Hosts, Module, ModuleConfig};
use basal_module::pool::ProcessSpawner;
use basal_module::restore_command::handoff::{self, LEASE_FILE, STORE_FILE, verify_handoff};
use basal_module::restore_command::run::{LockedStep, check_step};
use basal_module::restore_command::stage::stage_restore;
use basal_module::unconfigured::NoWaitingTransport;
use cortexkit_restore::run::Phase;
use rusqlite::params;
use serde_json::json;

use common::{Options, T0, pool_config, schedule_manifest};
use test_support::{
    HandoffFixture, LEASE_SOURCE, PRIVATE_NOTE, RUN_ID, STORE_SOURCE, converted_store_pair,
};

const NOW: i64 = T0 + 61_000;
const FLOW: &str = "private-due-schedule";
const PRIOR_RUN: &str = "private-ended-run";
const EFFECT_HANDLE: &str = "private-unsettled-effect";

fn seed_due_work_and_open_effect(store: &Store) {
    let script = "await ops.call('mock', 'send', { proof: 'due schedule' }); return 1;";
    let manifest = schedule_manifest(FLOW, json!({"interval":"1m"})).to_string();
    let hash = basal_core::ids::code_hash(script, &manifest);
    store.write(|tx| {
        tx.execute(
            "INSERT INTO flows(flow_id,created_at,owner,approved_version,first_approved_at)
             VALUES(?1,?2,'SYNAPSE',1,?2)",
            params![FLOW, T0],
        )?;
        tx.execute(
            "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at,approved_at)
             VALUES(?1,1,?2,?3,?4,'SYNAPSE','private-approved-script','approved',?5,?5)",
            params![FLOW, hash.as_slice(), manifest, script, T0],
        )?;
        tx.execute(
            "INSERT INTO install_tool_policies(flow_id,version,module,op,policy)
             VALUES(?1,1,'mock','send','ordinary'),(?1,1,'mock','echo','ordinary')",
            [FLOW],
        )?;
        tx.execute(
            "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
             VALUES(?1,1,'{\"interval\":\"1m\"}','active',?2,?3,?2)",
            params![FLOW, T0, T0 + 60_000],
        )?;
        tx.execute(
            "INSERT INTO run_snapshots(snapshot_id,flow_id,flow_version,code_hash,script,manifest)
             SELECT 1,flow_id,version,code_hash,script,manifest FROM installs WHERE flow_id=?1",
            [FLOW],
        )?;
        // The earlier run ended before the host's effect was reconciled.
        tx.execute(
            "INSERT INTO run_history(run_id,flow_id,flow_version,trigger_id,trigger_kind,trigger,
                admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,
                cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,
                commit_seq,snapshot_id)
             VALUES(?1,?2,1,'private-earlier-trigger','manual','{}',?3,1,?4,'failed',0,'{}',1,0,0,0,1,1,
                'script',0,0,1,1)",
            params![PRIOR_RUN, FLOW, T0, T0 + 1],
        )?;
        tx.execute(
            "INSERT INTO obligations(run_id,position,handle,state,audit_at,detail)
             VALUES(?1,0,?2,'open',?3,?4)",
            params![PRIOR_RUN, EFFECT_HANDLE, T0, json!({"note": PRIVATE_NOTE}).to_string()],
        )?;
        Ok(())
    }).unwrap();
}

fn start(dir: &Path, mock: &MockHost, inspect: impl FnOnce(&Store, bool)) -> Module {
    let pool = pool_config(&Options::with_worker());
    let spawner = Arc::new(ProcessSpawner::new(&pool));
    let config = ModuleConfig {
        store_path: dir.join(STORE_FILE),
        durability: Durability::default(),
        runtime: Config {
            clock: Clock::manual(NOW),
            install_gate: Options::default().install_gate,
            ..Config::default()
        },
        pool,
        engine: EngineConfig::default(),
        dry_run: DryRunConfig::new(dir.join("dry-run")),
    };
    Module::start_with_store(
        config,
        Hosts {
            transport: Arc::new(NoWaitingTransport),
            host: Arc::new(mock.clone()),
            catalog: Arc::new(MockCatalog::standard()),
            consent: Arc::new(MockConsent::new()),
            hooks: Arc::new(NoHooks),
        },
        spawner,
        |store, recovered| {
            inspect(&store, recovered.is_some());
            Ok(())
        },
    )
    .expect("start from the database and lease")
}

fn assert_pair(dir: &Path) {
    let mut names: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    names.sort();
    assert_eq!(names, [LEASE_FILE, STORE_FILE]);
}

fn effect_state(store: &Store) -> (String, String, Option<i64>) {
    store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT state,handle,settled_at FROM obligations WHERE run_id=?1 AND position=0",
                [PRIOR_RUN],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?)
        })
        .unwrap()
}

#[tokio::test]
async fn restore_command_prepares_a_pair_that_starts_held_without_dispatching_due_work() {
    let (db, lease) = converted_store_pair(seed_due_work_and_open_effect);
    let fixture = HandoffFixture::across_homes(Phase::Place, &db, &lease);
    // The smoke test stages against an empty destination, not a damaged store.
    fs::remove_file(fixture.run.data.join(STORE_FILE)).unwrap();
    fs::remove_file(fixture.run.data.join(LEASE_FILE)).unwrap();
    let originals = fixture.original_trees();
    let destination_home = fixture.run.data.parent().unwrap();
    let control_dir = destination_home.join("unprepared-control");
    let staged_dir = destination_home.join("prepared-pair");
    fs::create_dir(&control_dir).unwrap();
    fs::create_dir(&staged_dir).unwrap();
    fs::copy(
        fixture.store_folder.join(STORE_SOURCE),
        control_dir.join(STORE_FILE),
    )
    .unwrap();
    fs::copy(
        fixture.lease_folder.join(LEASE_SOURCE),
        control_dir.join(LEASE_FILE),
    )
    .unwrap();

    let step = check_step(&fixture.run.call, fixture.run.reply.clone()).unwrap();
    let locked = LockedStep::acquire_fixture(&fixture.run.call, &step)
        .await
        .unwrap();
    let handoff = verify_handoff(step).unwrap();
    let staged = stage_restore(&locked, handoff, NOW, &staged_dir).unwrap();
    drop(locked);
    let expected = Counts {
        flows_held: 1,
        schedules_stopped: 1,
        obligations_unknown: 1,
        ..Counts::default()
    };
    assert_eq!(staged.counts(), &expected);
    let debug = format!("{staged:?}");
    for private in [PRIVATE_NOTE, FLOW, PRIOR_RUN, EFFECT_HANDLE] {
        assert!(!debug.contains(private));
    }
    assert_eq!(fixture.original_trees(), originals);
    assert_pair(&control_dir);
    assert_pair(&staged_dir);

    let control_host = MockHost::new();
    let control = start(&control_dir, &control_host, |store, recovered| {
        assert!(recovered);
        assert!(matches!(store.restore_hold(), RestoreHold::Absent));
        assert_eq!(
            effect_state(store),
            ("open".into(), EFFECT_HANDLE.into(), None)
        );
    });
    assert!(control_dir.join("run-log").is_dir());
    assert_eq!(control_host.total_sends(), 0);
    let mut admitted = Vec::new();
    let mut passes = 0;
    while control_host.total_sends() == 0 && passes < 8 {
        let report = control.engine.pass().unwrap();
        passes += 1;
        admitted.extend(report.admitted);
        for run in report.started {
            assert!(
                admitted.contains(&run),
                "only the newly scheduled run should start"
            );
            assert_eq!(
                control
                    .rt
                    .wait_for(&run, Duration::from_secs(30), RunState::is_terminal)
                    .unwrap(),
                RunState::Succeeded,
                "the scheduled run must succeed: {:?}",
                control.rt.run(&run).unwrap().error_detail,
            );
        }
    }
    assert_eq!(
        admitted.len(),
        1,
        "the clock crossed exactly one schedule fire"
    );
    assert_eq!(
        control_host.total_sends(),
        1,
        "the due flow reached the host"
    );
    drop(control);

    let held_host = MockHost::new();
    let held = start(&staged_dir, &held_host, |store, recovered| {
        assert!(!recovered);
        let RestoreHold::Held(summary) = store.restore_hold() else {
            panic!("startup did not report the restore hold");
        };
        assert_eq!(summary.run_id, RUN_ID);
        assert_eq!(summary.counts, expected);
        assert_eq!(
            effect_state(store),
            ("unknown".into(), EFFECT_HANDLE.into(), None)
        );
    });
    for _ in 0..passes {
        assert_eq!(held.engine.pass().unwrap(), PassReport::default());
    }
    drop(held);
    assert_eq!(held_host.total_sends(), 0);
    assert!(!staged_dir.join("run-log").exists());
    assert_eq!(fixture.original_trees(), originals);
}
