mod common;

use basal_core::{
    RunState,
    catalog_consumer::{Commit, Root},
};
use common::{Fixture, Options, T0, fixture};
use serde_json::{Value, json};

const AGENT: &str = "agent_0123456789abcdef";
const ITEM: &str = "@cortexkit/flow-remind-at";
const TEMPLATE: &str = "cortexkit--flow-remind-at";
const AT: &str = "2026-05-01T01:00:00Z";

fn install_reminder(f: &Fixture, version: u32) -> String {
    let (source, script) = match version {
        6 => (
            include_str!("fixtures/remind-at-v6/manifest.json"),
            include_str!("fixtures/remind-at-v6/flow.js"),
        ),
        8 => (
            include_str!("../../../templates/remind-at/manifest.json"),
            include_str!("../../../templates/remind-at/flow.js"),
        ),
        _ => panic!("unknown reminder fixture version {version}"),
    };
    let mut manifest: Value = serde_json::from_str(source).unwrap();
    assert_eq!(manifest["version"], version);
    manifest["id"] = json!(TEMPLATE);
    manifest.sort_all_objects();
    let manifest = format!("{}\n", serde_json::to_string_pretty(&manifest).unwrap());
    let prepared = f
        .module
        .rt
        .prepare_catalog_root(Root {
            item_id: ITEM.into(),
            incarnation: String::new(),
            catalog_semver: format!("{version}.0.0"),
            archive_sha256: String::new(),
            package: TEMPLATE.into(),
            version,
            script: script.into(),
            manifest: manifest.clone(),
        })
        .unwrap();
    let committed = f.module.rt.catalog_progress().unwrap().committed;
    assert!(matches!(
        f.module
            .rt
            .commit_catalog_generation(
                committed,
                &format!("reminder-catalog-{version}"),
                &[prepared],
                &[],
            )
            .unwrap(),
        Commit::Applied { .. }
    ));
    manifest
}

#[test]
fn catalog_template_version_change_preserves_and_runs_live_reminder() {
    let f = fixture("catalog-reminder-version-change", Options::with_worker());
    f.catalog.add_named_agent(AGENT, "Owner");
    let v6_manifest = install_reminder(&f, 6);
    let created = f
        .module
        .handle(
            &basal_module::caller::Caller::Core,
            "flow.instantiate",
            json!({"template":TEMPLATE,"agent_id":AGENT,"version":6,
                "params":{"at":AT,"note":"Review the release"},"expires_in":"1d"}),
        )
        .unwrap();
    let flow = created["flow_id"].as_str().unwrap();
    assert_eq!(created["version"], 6);
    let due = created["next_fire_at_ms"].as_i64().unwrap();
    assert_eq!(due, T0 + 3_600_000);
    let live_before = f.module.rt.live_instances().unwrap();
    let events_before = f.module.rt.pending_template_events(32).unwrap().len();

    let state = || {
        let stored = f
            .module
            .rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT json_object(
                         'approved_version',f.approved_version,
                         'current_version',t.current_version,
                         'params',json(t.params),
                         'expires_at',t.expires_at,
                         'incarnation',t.incarnation,
                         'first_approved_at',f.first_approved_at,
                         'install_version',i.version,
                         'install_id',i.install_id,
                         'schedule_version',s.version,
                         'schedule_spec',json(s.spec),
                         'schedule_state',s.state,
                         'anchor_ms',s.anchor_ms,
                         'next_due_ms',s.next_due_ms,
                         'last_fired_ms',s.last_fired_ms,
                         'schedule_updated_at',s.updated_at,
                         'kv',json(k.value),
                         'kv_revision',k.revision)
                     FROM flows f
                     JOIN template_instances t USING(flow_id)
                     JOIN schedules s USING(flow_id)
                     JOIN instance_install_ids i ON i.flow_id=f.flow_id AND i.version=f.approved_version
                     JOIN kv k ON k.flow_id=f.flow_id AND k.key='kept'
                     WHERE f.flow_id=?1",
                    [flow],
                    |r| r.get::<_, String>(0),
                )?)
            })
            .unwrap();
        serde_json::from_str::<Value>(&stored).unwrap()
    };
    let value = json!({"alreadyRecorded":true}).to_string();
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES (?1,'kept',?2,?3,4)",
                rusqlite::params![flow, value, i64::try_from(value.len()).unwrap()],
            )?;
            Ok(())
        })
        .unwrap();
    let state_before = state();
    assert_eq!(state_before["approved_version"], 6);
    assert_eq!(state_before["current_version"], 6);
    assert_eq!(state_before["schedule_version"], 6);
    assert_eq!(state_before["params"], created["params"]);
    assert_eq!(state_before["kv"], json!({"alreadyRecorded":true}));
    assert!(f.consent.cards().is_empty());

    install_reminder(&f, 8);

    let active: u32 = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT version FROM catalog_installs WHERE package=?1 AND installed=1",
                [TEMPLATE],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(active, 8);
    assert_eq!(state(), state_before);
    assert_eq!(f.module.rt.live_instances().unwrap(), live_before);
    assert_eq!(
        f.module.rt.pending_template_events(32).unwrap().len(),
        events_before
    );
    assert!(f.consent.cards().is_empty());
    let cards: (i64, i64) = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT (SELECT count(*) FROM package_cards),
                        (SELECT count(*) FROM catalog_copy_cards)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap();
    assert_eq!(cards, (0, 0));

    let scheduler = f.module.rt.scheduler().unwrap();
    f.clock.set(due - 1);
    assert!(scheduler.tick().unwrap().new_runs().is_empty());
    f.clock.set(due);
    let tick = scheduler.tick().unwrap();
    assert_eq!(tick.new_runs().len(), 1);
    let run = tick.new_runs()[0].to_owned();
    let admitted = f.module.rt.run(&run).unwrap();
    assert_eq!(admitted.flow_version, Some(6));
    assert_eq!(admitted.manifest, v6_manifest);
    assert_eq!(
        admitted.script,
        include_str!("fixtures/remind-at-v6/flow.js")
    );
    assert_eq!(
        serde_json::from_str::<Value>(admitted.params_input.as_str()).unwrap(),
        created["params"]
    );
    f.module.engine.run_until_idle(100).unwrap();
    assert_eq!(f.module.rt.run(&run).unwrap().state, RunState::Succeeded);
    f.clock.set(due + 1_000);
    assert!(scheduler.tick().unwrap().new_runs().is_empty());
    assert!(f.consent.cards().is_empty());
    assert_eq!(state()["kv"], state_before["kv"]);
}
