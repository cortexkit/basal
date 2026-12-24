use super::*;
use basal_core::schedule::table::{self, ScheduleRow, ScheduleState};

const FIRST_DUE: i64 = 80_000;
const RESUME_AT: i64 = 260_000;
const NEXT_DUE: i64 = 320_000;

fn scheduled_v5() -> (Fixture, String) {
    let f = Fixture::new();
    f.generation(
        1,
        vec![f.version(NAME, "5.0.0", super::super::manifest(5), "return 5;")],
    );
    f.apply().unwrap();
    let served = ensure(&f.module, ensure_params(1)).unwrap();
    assert_eq!(served["version"], 5);
    assert_eq!(served["approval"]["kind"], "catalog_install");
    (f, served["flow_id"].as_str().unwrap().to_owned())
}

fn schedule(f: &Fixture, flow: &str) -> ScheduleRow {
    f.module
        .rt
        .store()
        .read(|c| table::load(c, flow))
        .unwrap()
        .unwrap()
}

fn set_clock(f: &Fixture, now: i64) {
    f.module.rt.config().clock.set(now);
}

fn restart_at(f: Fixture, now: i64) -> Fixture {
    let runtime = Fixture::config();
    runtime.clock.set(now);
    drop(f.module);
    let module = Fixture::open_configured(
        &f.entorhinal.db,
        f.catalog.clone(),
        f.entorhinal.clone(),
        Arc::new(f.consent.clone()),
        Arc::new(MockHost::new()),
        false,
        (runtime, Arc::new(NoHooks)),
    );
    Fixture { module, ..f }
}

fn operator_disable(f: &Fixture, flow: &str) {
    let reply = f
        .module
        .handle(&Caller::Operator, "flow.disable", json!({"flow_id":flow}))
        .unwrap();
    assert_eq!(reply["changed"], true);
}

fn assert_operator_paused(f: &Fixture, flow: &str) {
    let row = f.module.rt.flow(flow).unwrap().unwrap();
    assert!(!row.enabled);
    assert_eq!(row.disabled_by.as_deref(), Some("operator:operator"));
    assert_eq!(schedule(f, flow).state, ScheduleState::Disabled);
}

#[test]
fn same_version_reensure_resumes_without_backfill() {
    let (f, flow) = scheduled_v5();
    let scheduler = f.module.rt.scheduler().unwrap();
    set_clock(&f, FIRST_DUE);
    assert_eq!(scheduler.tick().unwrap().new_runs().len(), 1);
    let before = schedule(&f, &flow);
    assert_eq!(before.last_fired_due.unwrap().as_millisecond(), FIRST_DUE);

    assert_eq!(turn_off(&f.module, 2).unwrap()["removed"], true);
    assert_eq!(schedule(&f, &flow).state, ScheduleState::Disabled);
    set_clock(&f, RESUME_AT);
    assert_eq!(ensure(&f.module, ensure_params(3)).unwrap()["version"], 5);

    let resumed = schedule(&f, &flow);
    assert_eq!(resumed.state, ScheduleState::Active);
    assert_eq!(resumed.anchor, before.anchor);
    assert_eq!(resumed.last_fired_due, before.last_fired_due);
    assert_eq!(resumed.next_due.unwrap().as_millisecond(), NEXT_DUE);
    let tick = scheduler.tick().unwrap();
    assert!(tick.planned.is_empty());
    assert!(tick.new_runs().is_empty());
    set_clock(&f, NEXT_DUE);
    assert_eq!(scheduler.tick().unwrap().new_runs().len(), 1);
}

#[test]
fn reensure_preserves_operator_pause() {
    let (f, flow) = scheduled_v5();
    operator_disable(&f, &flow);
    assert_eq!(turn_off(&f.module, 2).unwrap()["removed"], true);
    assert_eq!(ensure(&f.module, ensure_params(3)).unwrap()["version"], 5);
    assert_operator_paused(&f, &flow);
}

#[test]
fn a_new_catalog_version_preserves_operator_pause() {
    let (f, flow) = scheduled_v5();
    let details = || {
        f.module
            .handle(
                &Caller::OperatorApp,
                "flow.details",
                json!({"flow_id":flow}),
            )
            .unwrap()
    };
    assert_eq!(details()["allowed_actions"], json!(["pause"]));
    operator_disable(&f, &flow);
    let mut next = super::super::manifest(6);
    next["changes"] = json!("The catalog fixture has a new version.");
    f.generation(2, vec![f.version(NAME, "6.0.0", next, "return 6;")]);
    f.apply().unwrap();
    assert_operator_paused(&f, &flow);
    let row = details();
    assert_eq!(row["version"], 6);
    assert_eq!(row["disabled"]["by"], "operator");
    assert_eq!(row["allowed_actions"], json!(["resume"]));
}

#[test]
fn startup_repairs_disabled_schedule_before_first_tick() {
    let (f, flow) = scheduled_v5();
    let before = schedule(&f, &flow);
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE schedules SET state='disabled' WHERE flow_id=?1",
                [&flow],
            )?;
            Ok(())
        })
        .unwrap();

    let f = restart_at(f, RESUME_AT);
    let repaired = schedule(&f, &flow);
    assert_eq!(repaired.state, ScheduleState::Active);
    assert_eq!(repaired.anchor, before.anchor);
    assert_eq!(repaired.last_fired_due, before.last_fired_due);
    assert_eq!(repaired.next_due.unwrap().as_millisecond(), NEXT_DUE);
    let tick = f.module.rt.scheduler().unwrap().tick().unwrap();
    assert!(tick.planned.is_empty());
    assert!(tick.new_runs().is_empty());

    let f = restart_at(f, NEXT_DUE + 1);
    assert_eq!(schedule(&f, &flow).next_due, repaired.next_due);
}

#[test]
fn startup_preserves_operator_pause() {
    let (f, flow) = scheduled_v5();
    operator_disable(&f, &flow);
    let f = restart_at(f, RESUME_AT);
    assert_operator_paused(&f, &flow);
}

#[test]
fn reensure_and_startup_preserve_schedule_quarantine() {
    let (f, flow) = scheduled_v5();
    assert_eq!(turn_off(&f.module, 2).unwrap()["removed"], true);
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO audit(at,actor,action,detail)
                 SELECT updated_at,'runtime','schedule.corrupt',json_object('flow_id',flow_id)
                 FROM schedules WHERE flow_id=?1",
                [&flow],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(ensure(&f.module, ensure_params(3)).unwrap()["version"], 5);
    assert_eq!(schedule(&f, &flow).state, ScheduleState::Disabled);
    let f = restart_at(f, RESUME_AT);
    assert_eq!(schedule(&f, &flow).state, ScheduleState::Disabled);
}

#[test]
fn startup_skips_malformed_disabled_schedule() {
    let (f, flow) = scheduled_v5();
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE schedules SET state='disabled',anchor_ms='invalid' WHERE flow_id=?1",
                [&flow],
            )?;
            Ok(())
        })
        .unwrap();
    let f = restart_at(f, RESUME_AT);
    let state: String = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT state FROM schedules WHERE flow_id=?1",
                [&flow],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(state, "disabled");
}
