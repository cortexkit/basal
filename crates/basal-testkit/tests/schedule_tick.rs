//! The scheduler: due times in a named zone across daylight saving changes,
//! interval anchoring, missed fires, restarts, and the schedule lifecycle.
//!
//! Every test drives a manual clock: no test reads wall time, so machine
//! load cannot change an outcome.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use basal_core::hooks::NoHooks;
use basal_core::schedule::spec::from_value;
use basal_core::schedule::{
    Approval, CoalescedFire, ScheduleState, Scheduler, SchedulerConfig, validate,
};
use basal_core::{
    Actor, Admission, Clock, Config, Durability, InstallError, InstallRequest, ManifestError,
    RunState, Runtime, Store,
};
use basal_host::MockCatalog;
use basal_host::mock::MockHost;
use basal_testkit::harness::scratch;
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

fn ts(text: &str) -> Timestamp {
    text.parse().expect("timestamp")
}

/// A flow version with a schedule trigger, as a test describes it.
#[derive(Debug, Clone)]
struct TestFlow {
    id: String,
    version: u32,
    spec: Value,
    script: String,
}

fn flow(id: &str, version: u32, spec: Value) -> TestFlow {
    TestFlow {
        id: id.into(),
        version,
        spec,
        script: format!("return 'version {version}';"),
    }
}

impl TestFlow {
    /// The version's manifest: only its schedule trigger matters here.
    fn manifest(&self) -> String {
        let manifest = json!({
            "id": self.id,
            "version": self.version,
            "explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose": "A scheduled test flow.",
            "trigger": { "schedule": self.spec },
        });
        manifest.to_string()
    }
}

/// A store in a scratch directory, a manual clock, and a runtime and
/// scheduler over them that can be dropped and reopened like a restarted
/// process. Flows are installed and approved through the runtime, which
/// keeps their schedules in step; the scheduler only ticks.
struct Fixture {
    dir: PathBuf,
    clock: Clock,
    rt: Option<Runtime>,
    sched: Option<Scheduler>,
}

fn open(dir: &Path, clock: &Clock, schedule: SchedulerConfig) -> (Runtime, Scheduler) {
    let store = Store::open(dir.join("basal.db"), Durability::throwaway()).expect("open");
    let rt = {
        let runtime = Runtime::new(
            Arc::new(store),
            Arc::new(MockHost::new()),
            Arc::new(MockCatalog::standard()),
            Arc::new(NoHooks),
            None,
            Config {
                clock: clock.clone(),
                schedule,
                install_gate: basal_core::InstallGate::Off,
                ..Config::default()
            },
        )
        .expect("runtime startup");
        runtime.retain_detail_for_test().expect("rig inspection");
        runtime
    };
    let sched = rt.scheduler().expect("scheduler");
    (rt, sched)
}

fn manual(at: &str) -> Clock {
    Clock::manual(ts(at).as_millisecond())
}

impl Fixture {
    fn new(tag: &str, start: &str) -> Self {
        Self::with_config(tag, start, SchedulerConfig::default())
    }

    fn with_config(tag: &str, start: &str, config: SchedulerConfig) -> Self {
        let dir = scratch(tag);
        let clock = manual(start);
        let (rt, sched) = open(&dir, &clock, config);
        Self {
            dir,
            clock,
            rt: Some(rt),
            sched: Some(sched),
        }
    }

    fn s(&self) -> &Scheduler {
        self.sched.as_ref().expect("scheduler open")
    }

    fn rt(&self) -> &Runtime {
        self.rt.as_ref().expect("runtime open")
    }

    fn set(&self, now: &str) {
        self.clock.set(ts(now).as_millisecond());
    }

    /// Installs and approves a version; returns what happened to its
    /// schedule.
    fn try_approve(&self, flow: &TestFlow) -> Result<Option<Approval>, InstallError> {
        // Whether a version needs `changes` depends on the stored history, and
        // some tests install a version above one first.
        let mut manifest: serde_json::Value = serde_json::from_str(&flow.manifest()).unwrap();
        basal_core::test_support::describe_test_upgrade(self.rt(), &mut manifest, false);
        let installed = self.rt().install(&InstallRequest {
            script: flow.script.clone(),
            manifest: manifest.to_string(),
            author: "ALF".into(),
            loop_override: false,
        })?;
        self.rt().approve(
            &flow.id,
            flow.version,
            &installed.code_hash,
            "test-approval",
        )
    }

    fn approve(&self, flow: &TestFlow) -> Approval {
        self.try_approve(flow)
            .expect("approve")
            .expect("a schedule trigger")
    }

    /// Ticks at `now` and returns the trigger ids of the new runs.
    fn tick(&self, now: &str) -> Vec<String> {
        self.set(now);
        new_runs(&self.s().tick().expect("tick"))
    }

    /// The live runs for `flow_id`, in admission order: each one's trigger
    /// id, the trigger payload the script sees, and the script it runs.
    fn fires(&self, flow_id: &str) -> Vec<(String, Value, String)> {
        self.s()
            .store()
            .read(|c| {
                let mut stmt = c.prepare(
                    "SELECT i.trigger_id, r.trigger, s.script FROM trigger_inbox i \
                     JOIN live_runs r ON r.run_id = i.run_id \
                     JOIN run_snapshots s ON s.snapshot_id = r.snapshot_id \
                     WHERE i.flow_id = ?1 ORDER BY r.admit_seq",
                )?;
                let rows = stmt
                    .query_map([flow_id], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                        ))
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(rows)
            })
            .expect("fires")
            .into_iter()
            .map(|(id, trigger, script)| {
                (id, serde_json::from_str(&trigger).expect("trigger"), script)
            })
            .collect()
    }

    fn fire_ids(&self, flow_id: &str) -> Vec<String> {
        self.fires(flow_id).into_iter().map(|f| f.0).collect()
    }

    fn finish_live_runs(&self, flow_id: &str) {
        let runs = self
            .s()
            .store()
            .read(|c| {
                let mut stmt = c.prepare(
                    "SELECT run_id FROM live_runs WHERE flow_id = ?1 ORDER BY admit_seq",
                )?;
                let rows = stmt
                    .query_map([flow_id], |r| r.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(rows)
            })
            .expect("live runs");
        for run_id in runs {
            self.rt()
                .fixture_finish(&run_id, RunState::Succeeded, None, None)
                .expect("finish run");
        }
    }

    fn next_due(&self, flow_id: &str) -> Option<Timestamp> {
        self.s()
            .schedule(flow_id)
            .expect("schedule")
            .expect("exists")
            .next_due
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.sched = None;
        self.rt = None;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn new_runs(report: &basal_core::schedule::TickReport) -> Vec<String> {
    report
        .admitted
        .iter()
        .filter(|f| matches!(f.admission, Admission::Admitted { .. }))
        .map(|f| f.trigger_id.clone())
        .collect()
}

fn id(due: &str) -> String {
    basal_core::schedule::fire_trigger_id(ts(due))
}

#[test]
fn schedule_fire_ids_keep_the_literal_timestamp_contract() {
    assert_eq!(id("2026-05-01T01:00:00Z"), "schedule:2026-05-01T01:00:00Z");
    assert_eq!(id("2026-05-01T10:15:07Z"), "schedule:2026-05-01T10:15:07Z");
}

/// Ticks once a minute from `from` to `to` inclusive and returns, for
/// every new run, the tick time and its trigger id. Finishes each batch so
/// the live-run limit does not interfere with checking when the cron fires.
fn walk_minutes(fx: &Fixture, flow_id: &str, from: &str, to: &str) -> Vec<(Timestamp, String)> {
    let mut now = ts(from);
    let end = ts(to);
    let mut out = Vec::new();
    while now <= end {
        fx.clock.set(now.as_millisecond());
        let fires = new_runs(&fx.s().tick().expect("tick"));
        if !fires.is_empty() {
            for (_, trigger, _) in fx.fires(flow_id) {
                assert!(trigger.get("catch_up").is_none(), "{trigger}");
            }
            fx.finish_live_runs(flow_id);
            out.extend(fires.into_iter().map(|trigger_id| (now, trigger_id)));
        }
        now = now
            .checked_add(SignedDuration::from_secs(60))
            .expect("minute");
    }
    out
}

fn catch_up(trigger: &Value) -> &Value {
    &trigger["catch_up"]
}

// ---- Due times in a named zone ----------------------------------------------

/// Europe/Madrid springs forward on 2026-03-29 at 02:00 CET (01:00 UTC):
/// the wall clock jumps to 03:00 CEST, so 02:30 does not exist that night.
#[test]
fn spring_forward_gap_fires_once_at_the_first_valid_instant() {
    let fx = Fixture::new("sched-spring", "2026-03-27T12:00:00Z");
    fx.approve(&flow(
        "madrid",
        1,
        json!({ "cron": "30 2 * * *", "tz": "Europe/Madrid" }),
    ));
    let fired = walk_minutes(
        &fx,
        "madrid",
        "2026-03-28T00:00:00Z",
        "2026-03-30T03:00:00Z",
    );
    assert_eq!(
        fired,
        vec![
            // 02:30 CET.
            (ts("2026-03-28T01:30:00Z"), id("2026-03-28T01:30:00Z")),
            // 02:30 does not exist; the first valid instant after the gap is
            // 03:00 CEST, the transition itself.
            (ts("2026-03-29T01:00:00Z"), id("2026-03-29T01:00:00Z")),
            // 02:30 CEST.
            (ts("2026-03-30T00:30:00Z"), id("2026-03-30T00:30:00Z")),
        ]
    );
}

/// Europe/Madrid falls back on 2026-10-25 at 03:00 CEST (01:00 UTC): the
/// wall clock returns to 02:00 CET, so 02:30 happens twice that night.
#[test]
fn fall_back_overlap_fires_once_at_the_first_occurrence() {
    let fx = Fixture::new("sched-fall", "2026-10-23T12:00:00Z");
    fx.approve(&flow(
        "madrid",
        1,
        json!({ "cron": "30 2 * * *", "tz": "Europe/Madrid" }),
    ));
    let fired = walk_minutes(
        &fx,
        "madrid",
        "2026-10-24T00:00:00Z",
        "2026-10-26T03:00:00Z",
    );
    assert_eq!(
        fired,
        vec![
            // 02:30 CEST.
            (ts("2026-10-24T00:30:00Z"), id("2026-10-24T00:30:00Z")),
            // 02:30 CEST, the first of the two; 02:30 CET (01:30 UTC) that
            // night fires nothing.
            (ts("2026-10-25T00:30:00Z"), id("2026-10-25T00:30:00Z")),
            // 02:30 CET.
            (ts("2026-10-26T01:30:00Z"), id("2026-10-26T01:30:00Z")),
        ]
    );
}

/// A half-hourly pattern across both changes: the matches inside the gap
/// collapse onto its end, and the repeated hour's second pass is skipped.
#[test]
fn half_hourly_cron_collapses_the_gap_and_skips_the_repeated_pass() {
    let compiled = validate(
        &from_value(json!({ "cron": "*/30 * * * *", "tz": "Europe/Madrid" })).expect("spec"),
    )
    .expect("valid");
    let walk = |from: &str, n: usize| {
        let mut at = ts(from);
        let mut out = Vec::new();
        for _ in 0..n {
            at = compiled
                .next_due_after(ts(from), at)
                .expect("due")
                .expect("fires again");
            out.push(at.to_string());
        }
        out
    };
    assert_eq!(
        walk("2026-03-29T00:00:00Z", 4),
        [
            "2026-03-29T00:30:00Z", // 01:30 CET
            "2026-03-29T01:00:00Z", // 02:00, 02:30 and 03:00 all land on 03:00 CEST
            "2026-03-29T01:30:00Z", // 03:30 CEST
            "2026-03-29T02:00:00Z", // 04:00 CEST
        ]
    );
    assert_eq!(
        walk("2026-10-24T23:30:00Z", 4),
        [
            "2026-10-25T00:00:00Z", // 02:00 CEST
            "2026-10-25T00:30:00Z", // 02:30 CEST
            // 02:00 CET and 02:30 CET (01:00 and 01:30 UTC) already fired.
            "2026-10-25T02:00:00Z", // 03:00 CET
            "2026-10-25T02:30:00Z", // 03:30 CET
        ]
    );
}

#[test]
fn interval_due_times_are_the_anchor_plus_whole_periods() {
    // Approved at 10:00:07.25; the anchor is the whole second, 10:00:07.
    let fx = Fixture::new("sched-interval", "2026-05-01T10:00:07.250Z");
    fx.approve(&flow("every", 1, json!({ "interval": "15m" })));
    assert_eq!(fx.next_due("every"), Some(ts("2026-05-01T10:15:07Z")));
    // A tick 30 s late, within the grace period: the fire is on time and
    // the next due time stays on the anchor's grid.
    assert_eq!(
        fx.tick("2026-05-01T10:15:37Z"),
        [id("2026-05-01T10:15:07Z")]
    );
    assert_eq!(fx.next_due("every"), Some(ts("2026-05-01T10:30:07Z")));
    assert!(fx.tick("2026-05-01T10:30:06Z").is_empty());
    assert_eq!(
        fx.tick("2026-05-01T10:30:07Z"),
        [id("2026-05-01T10:30:07Z")]
    );
    assert_eq!(fx.next_due("every"), Some(ts("2026-05-01T10:45:07Z")));
}

// ---- Missed fires -----------------------------------------------------------

/// An hourly schedule fires at 01:00, then the machine sleeps until 06:20:
/// 02:00 to 06:00 pass unseen (06:00 is 20 minutes old at the wake, beyond
/// the one-minute grace period).
fn sleep_through_five(fx: &Fixture, flow_id: &str, missed: Value) -> Vec<String> {
    let mut spec = json!({ "cron": "0 * * * *" });
    if let (Some(obj), Some(extra)) = (spec.as_object_mut(), missed.as_object()) {
        obj.extend(extra.clone());
    }
    fx.approve(&flow(flow_id, 1, spec));
    assert_eq!(
        fx.tick("2026-05-01T01:00:00Z"),
        [id("2026-05-01T01:00:00Z")]
    );
    fx.tick("2026-05-01T06:20:00Z")
}

#[test]
fn a_sleep_gap_under_once_makes_one_catch_up_fire_with_count_and_window() {
    let fx = Fixture::new("sched-once", "2026-05-01T00:00:30Z");
    let woke = sleep_through_five(&fx, "hourly", json!({ "missed": "once" }));
    assert_eq!(woke, [id("2026-05-01T06:00:00Z")]);
    let fires = fx.fires("hourly");
    assert_eq!(fires.len(), 2);
    let trigger = &fires[1].1;
    assert_eq!(
        trigger,
        &json!({
            "kind": "schedule",
            "due": "2026-05-01T06:00:00Z",
            "catch_up": {
                "policy": "once",
                "missed_count": 5,
                "missed_window": { "first": "2026-05-01T02:00:00Z", "last": "2026-05-01T06:00:00Z" },
            },
        })
    );
    assert_eq!(fx.next_due("hourly"), Some(ts("2026-05-01T07:00:00Z")));
    // Back on schedule.
    fx.finish_live_runs("hourly");
    assert_eq!(
        fx.tick("2026-05-01T07:00:10Z"),
        [id("2026-05-01T07:00:00Z")]
    );
}

#[test]
fn once_coalesces_recurring_fires_during_a_long_run_stall() {
    let fx = Fixture::new("sched-once-stall", "2026-05-01T00:00:00Z");
    fx.approve(&flow(
        "quarter-hourly",
        1,
        json!({ "interval": "15m", "missed": "once" }),
    ));
    let first = "2026-05-01T00:15:00Z";
    let second = "2026-05-01T00:30:00Z";
    assert_eq!(fx.tick(first), [id(first)]);
    assert_eq!(fx.tick(second), [id(second)]);

    // Keep ticking through 06:00 while neither scheduled run can finish.
    let mut due = ts("2026-05-01T00:45:00Z");
    let resumes_at = ts("2026-05-01T06:15:00Z");
    while due < resumes_at {
        fx.clock.set(due.as_millisecond());
        let report = fx.s().tick().expect("tick during stall");
        assert!(report.admitted.is_empty(), "{report:?}");
        assert_eq!(
            report.coalesced,
            [CoalescedFire {
                flow_id: "quarter-hourly".into(),
                due,
            }]
        );
        assert_eq!(report.waiting, 0);
        due = due.checked_add(SignedDuration::from_secs(15 * 60)).unwrap();
    }
    assert_eq!(fx.fire_ids("quarter-hourly"), [id(first), id(second)]);
    assert_eq!(fx.next_due("quarter-hourly"), Some(resumes_at));

    // After recovery, only the next regular fire is admitted, not a backlog.
    fx.finish_live_runs("quarter-hourly");
    let next = "2026-05-01T06:15:00Z";
    assert_eq!(fx.tick(next), [id(next)]);
    assert_eq!(fx.fire_ids("quarter-hourly"), [id(next)]);
}

#[test]
fn a_sleep_gap_under_skip_makes_no_fire() {
    let fx = Fixture::new("sched-skip", "2026-05-01T00:00:30Z");
    let woke = sleep_through_five(&fx, "hourly", json!({ "missed": "skip" }));
    assert!(woke.is_empty(), "{woke:?}");
    assert_eq!(fx.fire_ids("hourly"), [id("2026-05-01T01:00:00Z")]);
    assert_eq!(fx.next_due("hourly"), Some(ts("2026-05-01T07:00:00Z")));
    assert_eq!(
        fx.tick("2026-05-01T07:00:10Z"),
        [id("2026-05-01T07:00:00Z")]
    );
}

#[test]
fn a_sleep_gap_under_each_fires_the_newest_up_to_the_cap_oldest_first() {
    let fx = Fixture::new("sched-each", "2026-05-01T00:00:30Z");
    let woke = sleep_through_five(&fx, "hourly", json!({ "missed": "each" }));
    // Five missed, cap 3: the newest three, oldest first.
    assert_eq!(
        woke,
        [
            id("2026-05-01T04:00:00Z"),
            id("2026-05-01T05:00:00Z"),
            id("2026-05-01T06:00:00Z"),
        ]
    );
    for (trigger_id, trigger, _) in fx.fires("hourly").into_iter().skip(1) {
        assert_eq!(trigger_id, id(trigger["due"].as_str().expect("due")));
        assert_eq!(
            catch_up(&trigger),
            &json!({
                "policy": "each",
                "missed_count": 5,
                "missed_window": { "first": "2026-05-01T02:00:00Z", "last": "2026-05-01T06:00:00Z" },
            })
        );
    }
    assert_eq!(fx.next_due("hourly"), Some(ts("2026-05-01T07:00:00Z")));
}

/// Sleep counts as missed even when only one due time passed: a daily
/// schedule seen six hours late is a catch-up under `once` and nothing
/// under `skip`.
#[test]
fn a_single_due_time_seen_after_the_grace_period_is_missed() {
    let fx = Fixture::new("sched-late", "2026-05-01T12:00:00Z");
    fx.approve(&flow(
        "skip",
        1,
        json!({ "cron": "0 3 * * *", "missed": "skip" }),
    ));
    fx.approve(&flow(
        "once",
        1,
        json!({ "cron": "0 3 * * *", "missed": "once" }),
    ));
    let woke = fx.tick("2026-05-02T09:00:00Z");
    assert_eq!(woke, [id("2026-05-02T03:00:00Z")]);
    assert!(fx.fires("skip").is_empty());
    let once = fx.fires("once");
    assert_eq!(once.len(), 1);
    assert_eq!(
        catch_up(&once[0].1),
        &json!({
            "policy": "once",
            "missed_count": 1,
            "missed_window": { "first": "2026-05-02T03:00:00Z", "last": "2026-05-02T03:00:00Z" },
        })
    );
    assert_eq!(fx.next_due("skip"), Some(ts("2026-05-03T03:00:00Z")));
}

/// Two missed due times and an on-time one: the policy handles the missed
/// ones, and the on-time one fires as usual after them.
#[test]
fn an_on_time_due_time_fires_after_the_catch_up() {
    let fx = Fixture::new("sched-ontime", "2026-05-01T00:00:00Z");
    fx.approve(&flow("five", 1, json!({ "cron": "*/5 * * * *" })));
    let woke = fx.tick("2026-05-01T00:15:20Z");
    assert_eq!(
        woke,
        [id("2026-05-01T00:10:00Z"), id("2026-05-01T00:15:00Z")]
    );
    let fires = fx.fires("five");
    assert_eq!(catch_up(&fires[0].1)["missed_count"], 2);
    assert!(fires[1].1.get("catch_up").is_none());
}

/// Counting missed due times walks each one, so it stops at the configured
/// limit and says the count is a lower bound; the fire itself is still the
/// last missed due time.
#[test]
fn a_missed_count_past_the_limit_is_reported_as_a_lower_bound() {
    let config = SchedulerConfig {
        count_limit: 3,
        ..SchedulerConfig::default()
    };
    let fx = Fixture::with_config("sched-limit", "2026-05-01T00:00:30Z", config);
    fx.approve(&flow("tens", 1, json!({ "cron": "*/10 * * * *" })));
    // Twelve due times, 00:10 to 02:00, all missed.
    fx.set("2026-05-01T02:05:00Z");
    let report = fx.s().tick().expect("tick");
    assert_eq!(new_runs(&report), [id("2026-05-01T02:00:00Z")]);
    let planned = &report.planned[0].fires[0];
    assert_eq!(
        planned.payload["catch_up"],
        json!({
            "policy": "once",
            "missed_count": 3,
            "missed_count_is_lower_bound": true,
            "missed_window": { "first": "2026-05-01T00:10:00Z", "last": "2026-05-01T02:00:00Z" },
        })
    );
}

// ---- Restarts and repeated ticks ---------------------------------------------

#[test]
fn a_repeated_tick_with_the_same_now_admits_nothing_new() {
    let fx = Fixture::new("sched-repeat", "2026-05-01T00:00:30Z");
    fx.approve(&flow(
        "hourly",
        1,
        json!({ "cron": "0 * * * *", "missed": "each" }),
    ));
    let first = fx.tick("2026-05-01T04:20:00Z");
    assert_eq!(first.len(), 3);
    let before = fx.fire_ids("hourly");
    for _ in 0..3 {
        let again = fx.s().tick().expect("tick again");
        assert!(again.admitted.is_empty(), "{again:?}");
    }
    assert_eq!(fx.fire_ids("hourly"), before);
}

// ---- Lifecycle ---------------------------------------------------------------

#[test]
fn approving_a_newer_version_does_not_fire_for_the_gap_the_swap_creates() {
    let fx = Fixture::new("sched-replace", "2026-05-01T00:00:30Z");
    fx.approve(&flow("f", 1, json!({ "cron": "0 * * * *" })));
    assert_eq!(
        fx.tick("2026-05-01T01:00:00Z"),
        [id("2026-05-01T01:00:00Z")]
    );
    // At 01:30 a quarter-hourly version is approved. Its 01:15 and 01:30
    // fell before it was approved: they are not its to fire.
    fx.set("2026-05-01T01:30:00Z");
    assert_eq!(
        fx.approve(&flow("f", 2, json!({ "cron": "*/15 * * * *" }))),
        Approval::Replaced {
            previous_version: 1
        }
    );
    assert_eq!(fx.next_due("f"), Some(ts("2026-05-01T01:45:00Z")));
    assert!(fx.tick("2026-05-01T01:30:00Z").is_empty());
    assert_eq!(
        fx.tick("2026-05-01T01:45:00Z"),
        [id("2026-05-01T01:45:00Z")]
    );
    let scripts: Vec<String> = fx.fires("f").into_iter().map(|f| f.2).collect();
    assert_eq!(scripts, ["return 'version 1';", "return 'version 2';"]);
}

/// The old version's 01:00 had passed when version 2 was approved: it is
/// owed and fires, planned by the approval. Like every trigger, it runs the
/// version approved when it is admitted, which is version 2.
#[test]
fn approving_a_newer_version_first_fires_what_the_old_version_owed() {
    let fx = Fixture::new("sched-replace-owed", "2026-05-01T00:00:30Z");
    fx.approve(&flow("f", 1, json!({ "cron": "0 * * * *" })));
    // 01:00 has passed but no tick has run yet when version 2 arrives.
    fx.set("2026-05-01T01:00:20Z");
    fx.approve(&flow("f", 2, json!({ "cron": "30 * * * *" })));
    assert!(fx.fires("f").is_empty(), "planned, not yet admitted");
    assert_eq!(
        fx.tick("2026-05-01T01:00:20Z"),
        [id("2026-05-01T01:00:00Z")]
    );
    let fires = fx.fires("f");
    assert_eq!(fires.len(), 1);
    assert_eq!(fires[0].2, "return 'version 2';");
    assert_eq!(fx.next_due("f"), Some(ts("2026-05-01T01:30:00Z")));
}

#[test]
fn approval_is_idempotent_and_refuses_older_or_conflicting_versions() {
    let fx = Fixture::new("sched-approve", "2026-05-01T00:00:30Z");
    let v2 = flow("f", 2, json!({ "cron": "0 * * * *" }));
    assert_eq!(fx.approve(&v2), Approval::Created);
    assert_eq!(fx.approve(&v2), Approval::Unchanged);
    let older = fx.try_approve(&flow("f", 1, json!({ "cron": "0 * * * *" })));
    assert!(
        matches!(older, Err(InstallError::StaleVersion { .. })),
        "{older:?}"
    );
    let mut conflicting = v2.clone();
    conflicting.script = "return 'other';".into();
    let conflict = fx.try_approve(&conflicting);
    assert!(
        matches!(conflict, Err(InstallError::VersionExists { .. })),
        "{conflict:?}"
    );
    let invalid = fx.try_approve(&flow(
        "g",
        1,
        json!({ "cron": "0 * * * *", "tz": "Nowhere/Land" }),
    ));
    assert!(
        matches!(
            invalid,
            Err(InstallError::Manifest(ManifestError::Schedule(_)))
        ),
        "{invalid:?}"
    );
    assert!(fx.s().schedule("g").expect("read").is_none());
}

#[test]
fn a_disabled_schedule_does_not_tick_and_does_not_catch_up_when_enabled() {
    let fx = Fixture::new("sched-disable", "2026-05-01T00:00:30Z");
    fx.approve(&flow("f", 1, json!({ "cron": "0 * * * *" })));
    fx.set("2026-05-01T00:30:00Z");
    assert!(
        fx.rt()
            .disable_flow("f", &Actor::Operator("operator".into()), "testing")
            .expect("disable")
    );
    for now in [
        "2026-05-01T01:00:00Z",
        "2026-05-01T02:00:00Z",
        "2026-05-01T03:30:00Z",
    ] {
        // The schedule itself plans nothing: admission refusing a disabled
        // flow's fires would hide a schedule that still ticked, so the
        // test looks at planning and at dropped fires, not only at runs.
        fx.set(now);
        let report = fx.s().tick().expect("tick");
        assert!(report.planned.is_empty(), "{now}: {report:?}");
        assert!(report.admitted.is_empty(), "{now}: {report:?}");
    }
    assert!(fx.s().dropped().expect("dropped").is_empty());
    let row = fx.s().schedule("f").expect("read").expect("row");
    assert_eq!(row.state, ScheduleState::Disabled);

    // Enabled again at 03:40: the hours it spent disabled are not missed.
    fx.set("2026-05-01T03:40:00Z");
    assert!(fx.rt().enable_flow("f").expect("enable"));
    assert_eq!(fx.next_due("f"), Some(ts("2026-05-01T04:00:00Z")));
    assert!(fx.tick("2026-05-01T03:40:00Z").is_empty());
    assert_eq!(
        fx.tick("2026-05-01T04:00:00Z"),
        [id("2026-05-01T04:00:00Z")]
    );
    assert_eq!(fx.fire_ids("f"), [id("2026-05-01T04:00:00Z")]);
}

/// Approving a newer version without a schedule trigger removes the
/// schedule, with the fires it planned.
#[test]
fn removing_a_schedule_stops_it_and_drops_its_planned_fires() {
    let fx = Fixture::new("sched-remove", "2026-05-01T00:00:30Z");
    fx.approve(&flow("f", 1, json!({ "cron": "0 * * * *" })));
    // While admission drains, the 01:00 fire is planned and waits.
    fx.s()
        .store()
        .write(|tx| basal_core::admission::set_draining(tx, true))
        .expect("drain");
    fx.set("2026-05-01T01:00:00Z");
    let report = fx.s().tick().expect("tick");
    assert_eq!(report.waiting, 1);
    let events = json!({
        "id": "f",
        "version": 2,
        "explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose": "Now triggered by events.",
        "changes": "Replaces the schedule with an event trigger so planned fires are dropped.",
        "trigger": { "events": [ { "module": "plexus", "name": "pull_request_review", "version": 1 } ] },
    })
    .to_string();
    let installed = fx
        .rt()
        .install(&InstallRequest {
            script: "return 'events';".into(),
            manifest: events,
            author: "ALF".into(),
            loop_override: false,
        })
        .expect("install");
    assert_eq!(
        fx.rt()
            .approve("f", 2, &installed.code_hash, "test-approval")
            .expect("approve"),
        None
    );
    assert!(fx.s().schedule("f").expect("read").is_none());
    fx.s()
        .store()
        .write(|tx| basal_core::admission::set_draining(tx, false))
        .expect("undrain");
    assert!(fx.tick("2026-05-01T02:00:00Z").is_empty());
    assert!(fx.fires("f").is_empty());
}

#[test]
fn fires_planned_while_admission_drains_wait_and_are_admitted_after() {
    let fx = Fixture::new("sched-drain", "2026-05-01T00:00:30Z");
    fx.approve(&flow("f", 1, json!({ "cron": "0 * * * *" })));
    fx.s()
        .store()
        .write(|tx| basal_core::admission::set_draining(tx, true))
        .expect("drain");
    fx.set("2026-05-01T01:00:00Z");
    let report = fx.s().tick().expect("tick");
    assert!(report.admitted.is_empty());
    assert_eq!(report.waiting, 1);
    fx.s()
        .store()
        .write(|tx| basal_core::admission::set_draining(tx, false))
        .expect("undrain");
    // Admitted at the next tick as planned: on time, not a catch-up.
    assert_eq!(
        fx.tick("2026-05-01T01:40:00Z"),
        [id("2026-05-01T01:00:00Z")]
    );
    let fires = fx.fires("f");
    assert!(fires[0].1.get("catch_up").is_none());
}

const REMINDER_START: &str = "2026-05-01T00:00:00Z";
const REMINDER_AT: &str = "2026-05-01T00:30:00Z";
const REMINDER_LATE: &str = "2026-05-01T00:50:00Z";

fn dated_template(fx: &Fixture, template: &str, fire_is_due: bool) -> Value {
    let mut manifest = json!({
        "id":template,"version":1,"purpose":"Test a dated template.",
        "explanation":"Tests a one-time schedule without any effects.",
        "trigger":{"schedule":{"at":"$params.at"}},
        "params":{"at":{"type":"timestamp","max_ahead":"1d"}},
        "template":{"max_per_agent":4,"max_lifetime":"1h"}
    });
    if fire_is_due {
        manifest["template"]["fire_is_due"] = json!(true);
    }
    basal_core::test_support::seed_stored_version(
        fx.rt(),
        "return 1;",
        &manifest.to_string(),
        true,
    )
    .unwrap();
    fx.rt()
        .instantiate(template, 1, "ALF", &json!({"at":REMINDER_AT}), "1h")
        .unwrap()
}

fn operator() -> Actor {
    Actor::Operator("test".into())
}

fn pause(fx: &Fixture, flow_id: &str) -> bool {
    fx.rt()
        .disable_flow(flow_id, &operator(), "paused")
        .unwrap()
}

fn resume(fx: &Fixture, flow_id: &str) -> bool {
    fx.rt().enable_flow_as(flow_id, &operator()).unwrap()
}

#[test]
fn reminder_resume_uses_the_original_due_time_only_for_reminders() {
    for (template, marker, resumed_at, is_due) in [
        ("remind-at", false, "2026-05-01T00:20:00Z", true),
        ("remind-at", true, REMINDER_LATE, true),
        ("cortexkit--flow-remind-at", true, REMINDER_AT, true),
        ("cortexkit--flow-remind-at", false, REMINDER_LATE, true),
        ("dated-action", true, REMINDER_LATE, false),
    ] {
        let fx = Fixture::new("reminder-resume-times", REMINDER_START);
        let copy = dated_template(&fx, template, marker);
        let flow_id = copy["flow_id"].as_str().unwrap();
        assert!(pause(&fx, flow_id));
        assert!(!pause(&fx, flow_id));
        assert!(fx.tick(resumed_at).is_empty());
        assert!(
            fx.rt()
                .enable_flow_as(flow_id, &Actor::Agent("ALF".into()))
                .is_err()
        );
        assert!(resume(&fx, flow_id));
        assert!(!resume(&fx, flow_id));
        assert_eq!(fx.next_due(flow_id), is_due.then(|| ts(REMINDER_AT)));
        if resumed_at < REMINDER_AT {
            assert!(fx.tick(resumed_at).is_empty());
        }
        let fired = fx.tick(resumed_at.max(REMINDER_AT));
        if is_due {
            assert_eq!(fired, [id(REMINDER_AT)]);
        } else {
            assert!(fired.is_empty());
        }
        assert_eq!(fx.next_due(flow_id), None);
    }
}

#[test]
fn reminder_resume_restores_a_cleared_plan_but_never_an_admitted_fire() {
    let mut fx = Fixture::new("reminder-resume-cleared", REMINDER_START);
    let copy = dated_template(&fx, "remind-at", false);
    let flow_id = copy["flow_id"].as_str().unwrap();
    let trigger = id(REMINDER_AT);
    let set_draining = |fx: &Fixture, on| {
        fx.rt()
            .store()
            .write(|tx| basal_core::admission::set_draining(tx, on))
            .unwrap();
    };
    set_draining(&fx, true);
    fx.set(REMINDER_AT);
    let planned = fx.s().tick().unwrap();
    assert_eq!(planned.waiting, 1);
    assert_eq!(planned.planned[0].fires[0].trigger_id, trigger);
    assert_eq!(fx.next_due(flow_id), None);

    assert!(pause(&fx, flow_id));
    fx.set(REMINDER_LATE);
    assert_eq!(fx.s().tick().unwrap().waiting, 0);
    assert!(resume(&fx, flow_id));
    assert_eq!(fx.next_due(flow_id), Some(ts(REMINDER_AT)));
    set_draining(&fx, false);
    let report = fx.s().tick().unwrap();
    let runs = report.new_runs();
    assert_eq!(runs.len(), 1);
    assert_eq!(report.admitted[0].trigger_id, trigger);
    assert!(pause(&fx, flow_id));
    assert!(resume(&fx, flow_id));
    assert_eq!(fx.next_due(flow_id), None, "the admission receipt wins");

    fx.rt()
        .fixture_finish(
            runs[0],
            RunState::Failed,
            None,
            Some(("script", "test failure")),
        )
        .unwrap();
    assert!(pause(&fx, flow_id));
    assert!(resume(&fx, flow_id));
    assert_eq!(
        fx.next_due(flow_id),
        None,
        "failure does not undo admission"
    );
    assert!(pause(&fx, flow_id));
    fx.rt()
        .store()
        .write(|tx| {
            let key = basal_core::admission::trigger_key(flow_id, &trigger);
            let tombstone: String = tx.query_row(
                "SELECT run_id FROM tombstones WHERE kind='trigger' AND key=?1",
                [&key],
                |row| row.get(0),
            )?;
            assert_eq!(tombstone, runs[0]);
            tx.execute("DELETE FROM trigger_inbox WHERE run_id=?1", [runs[0]])?;
            Ok(())
        })
        .unwrap();

    fx.rt().quiesce();
    fx.sched = None;
    fx.rt = None;
    // Even when the clock puts the due time back in the future, the original
    // trigger's tombstone means there is no next fire after a restart.
    fx.set("2026-05-01T00:20:00Z");
    let (rt, scheduler) = open(&fx.dir, &fx.clock, SchedulerConfig::default());
    fx.rt = Some(rt);
    fx.sched = Some(scheduler);
    assert!(resume(&fx, flow_id));
    assert_eq!(fx.next_due(flow_id), None, "the tombstone wins");
    assert!(
        fx.s()
            .tick_at(ts(REMINDER_LATE))
            .unwrap()
            .admitted
            .is_empty()
    );
}

#[test]
fn reminder_resume_does_not_revive_nonlive_reminders_or_change_generic_enable() {
    for stop in [
        "ended",
        "expired",
        "revoked",
        "uninstalled",
        "generic enable",
    ] {
        let fx = Fixture::new("reminder-resume-fences", REMINDER_START);
        let copy = dated_template(&fx, "remind-at", true);
        let flow_id = copy["flow_id"].as_str().unwrap();
        let expires_at = copy["expires_at"].as_i64().unwrap();
        assert!(pause(&fx, flow_id));
        fx.set(REMINDER_LATE);
        match stop {
            "ended" => assert_eq!(fx.rt().end_instance(flow_id).unwrap()["ended"], true),
            "expired" => fx.clock.set(expires_at),
            "revoked" => assert!(
                fx.rt()
                    .store()
                    .write(|tx| basal_core::install::revoke(
                        tx,
                        flow_id,
                        1,
                        "test revocation",
                        fx.clock.now_ms()
                    ))
                    .unwrap()
            ),
            "uninstalled" => assert!(fx.rt().uninstall_flow_as(flow_id, &operator()).unwrap()),
            "generic enable" => {}
            _ => unreachable!(),
        }
        match stop {
            "uninstalled" => assert!(matches!(
                fx.rt().enable_flow_as(flow_id, &operator()),
                Err(InstallError::FlowRemoved(_))
            )),
            "generic enable" => assert!(fx.rt().enable_flow(flow_id).unwrap()),
            _ => assert!(resume(&fx, flow_id)),
        }
        let report = fx.s().tick().unwrap();
        assert!(report.planned.is_empty(), "{stop}");
        assert!(report.admitted.is_empty(), "{stop}");
        let expiry: i64 = fx
            .rt()
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT expires_at FROM template_instances WHERE flow_id=?1",
                    [flow_id],
                    |row| row.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(expiry, expires_at, "{stop}");
    }
}
