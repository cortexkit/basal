mod common;

use basal_module::caller::Caller;
use common::{Fixture, Options, T0, agent, events_manifest, fixture};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const OWNER: &str = "agent_47120287c700722b";
const DIRECTORY: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/template-instance-fire-time-v1.1"
);

fn setup(tag: &str) -> Fixture {
    let f = fixture(tag, Options::default());
    f.catalog.add_named_agent(OWNER, "Owner");
    f
}

fn register(f: &Fixture, manifest: &Value, script: &str) {
    common::register_approved_package(f, script, manifest);
}

fn recurring(interval: &str, version: u32) -> Value {
    let mut m = events_manifest("watch");
    m["version"] = json!(version);
    m["sinks"][0]["agent"] = json!("$self");
    m["params"] = json!({"note":{"type":"string","max_bytes":4096}});
    m["template"] = json!({"max_per_agent":10,"max_lifetime":"1d"});
    m["trigger"] = json!({"schedule":{"interval":interval}});
    // Every test registers versions in order, so a later one has an earlier
    // version stored and intake requires it to say what changed.
    if version > 1 {
        m["changes"] = json!("Test upgrade of the recurring template.");
    }
    m
}

fn waitable(interval: &str, version: u32) -> Value {
    let mut m = recurring(interval, version);
    m["sinks"]
        .as_array_mut()
        .unwrap()
        .push(json!({"kind":"wait"}));
    m
}

fn create(f: &Fixture, template: &str, version: u32, params: Value, lifetime: &str) -> Value {
    let reply = f
        .module
        .handle(
            &agent(OWNER),
            "flow.instantiate",
            json!({"template":template,"version":version,"params":params,"expires_in":lifetime}),
        )
        .unwrap();
    assert!(reply.get("next_fire_at_ms").is_some());
    assert!(reply["fire_is_due"].is_boolean());
    reply
}

fn watch(f: &Fixture, version: u32, lifetime: &str) -> Value {
    create(f, "watch", version, json!({"note":"watch"}), lifetime)
}

fn id(reply: &Value) -> &str {
    reply["flow_id"].as_str().unwrap()
}

/// The body of an instance's nth event, counted from 1. The event's number
/// itself follows the time of day.
fn body_bytes(f: &Fixture, flow_id: &str, nth: i64, event: &str) -> String {
    let seq: i64 = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT seq FROM template_event_outbox WHERE flow_id=?1
                 ORDER BY seq LIMIT 1 OFFSET ?2",
                rusqlite::params![flow_id, nth - 1],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    let reply = f
        .module
        .handle(
            &Caller::Core,
            "events_get",
            json!({"event_key":format!("{flow_id}:{seq}"),"event_name":event,"version":1}),
        )
        .unwrap();
    let body = reply["body"].as_str().unwrap();
    assert_eq!(reply["digest"], format!("{:x}", Sha256::digest(body)));
    body.to_owned()
}

fn body(f: &Fixture, flow_id: &str, nth: i64, event: &str) -> Value {
    let body: Value = serde_json::from_str(&body_bytes(f, flow_id, nth, event)).unwrap();
    assert!(body.get("next_fire_at_ms").is_some());
    assert!(body["fire_is_due"].is_boolean());
    body
}

fn live(f: &Fixture) -> Value {
    let instance = f
        .module
        .handle(&Caller::Core, "flow.instance.live", json!({}))
        .unwrap()["instances"][0]
        .clone();
    assert!(instance.get("next_fire_at_ms").is_some());
    assert!(instance["fire_is_due"].is_boolean());
    instance
}

fn remind_at(f: &Fixture, script: &str, manifest: &str, version: u32) -> Value {
    basal_core::test_support::seed_stored_version(&f.module.rt, script, manifest, true).unwrap();
    create(
        f,
        "remind-at",
        version,
        json!({"at":"2026-05-01T01:00:00Z","note":"Review the release"}),
        "1d",
    )
}

fn remind(f: &Fixture) -> Value {
    remind_at(
        f,
        include_str!("../../../templates/remind-at/flow.js"),
        include_str!("../../../templates/remind-at/manifest.json"),
        9,
    )
}

fn remind_v6(f: &Fixture) -> Value {
    // These shared recordings pin the originally published reply and event bytes.
    // Their end is a day after the start, so the template allows no longer
    // lifetime here. Otherwise the reminder would live for a week after its time.
    let manifest = include_str!("fixtures/remind-at-v6/manifest.json");
    let mut manifest: Value = serde_json::from_str(manifest).unwrap();
    manifest["template"]["max_lifetime"] = json!("1d");
    remind_at(
        f,
        include_str!("fixtures/remind-at-v6/flow.js"),
        &manifest.to_string(),
        6,
    )
}

#[test]
fn remind_at_offset_and_utc_reuse_the_same_copy() {
    let f = setup("reminder-offset-same-copy");
    let first = remind(&f);
    let again = create(
        &f,
        "remind-at",
        9,
        json!({"at":"2026-05-01T03:00:00+02:00","note":"Review the release"}),
        "1d",
    );
    assert_eq!(id(&first), id(&again));
    assert_eq!(first["params"], again["params"]);
    assert_eq!(again["params"]["at"], "2026-05-01T01:00:00Z");
}

#[test]
fn fire_is_due_remind_at_reply_live_and_lifecycle_events() {
    let f = setup("fire-is-due-reminder");
    let first = remind(&f);
    assert_eq!(first["version"], 9);
    assert_eq!(first["fire_is_due"], true);
    assert_eq!(live(&f)["fire_is_due"], true);
    assert_eq!(
        body(&f, id(&first), 1, "flow_instance_created")["fire_is_due"],
        true
    );
    let renewed = create(&f, "remind-at", 9, first["params"].clone(), "30d");
    assert_eq!(renewed["fire_is_due"], true);
    assert_eq!(
        body(&f, id(&first), 2, "flow_instance_extended")["fire_is_due"],
        true
    );
    f.module.rt.end_instance(id(&first)).unwrap();
    assert_eq!(
        body(&f, id(&first), 3, "flow_instance_ended")["fire_is_due"],
        true
    );

    let expired = setup("fire-is-due-expired");
    let first = remind(&expired);
    expired.clock.set(first["expires_at"].as_i64().unwrap());
    expired.module.rt.scheduler().unwrap().tick().unwrap();
    assert_eq!(live(&expired)["fire_is_due"], true);
    assert_eq!(
        body(&expired, id(&first), 2, "flow_instance_expired")["fire_is_due"],
        true
    );
}

#[test]
fn fire_is_due_watch_file_and_older_template_default_false() {
    let f = setup("fire-is-due-watch-file");
    f.catalog.set_project_folders(&[&f.dir]);
    basal_core::test_support::seed_stored_version(
        &f.module.rt,
        include_str!("../../../templates/watch-file/flow.js"),
        include_str!("../../../templates/watch-file/manifest.json"),
        true,
    )
    .unwrap();
    let file_watch = create(
        &f,
        "watch-file",
        8,
        json!({
            "note":"Watch for the release", "path":f.dir.join("release.txt"),
            "condition":"exists", "text":"", "every":"5m"
        }),
        "1d",
    );
    assert_eq!(file_watch["fire_is_due"], false);
    assert_eq!(
        body(&f, id(&file_watch), 1, "flow_instance_created")["fire_is_due"],
        false
    );
    assert_eq!(live(&f)["fire_is_due"], false);

    let old = setup("fire-is-due-older");
    let manifest = waitable("1m", 1);
    let stored = basal_core::Manifest::parse_stored(&manifest.to_string()).unwrap();
    assert!(!stored.fire_is_due());
    assert!(stored.template.unwrap().get("fire_is_due").is_none());
    register(&old, &manifest, "return 1;");
    let first = watch(&old, 1, "1h");
    assert_eq!(first["fire_is_due"], false);
    old.clock.advance(60_000);
    old.module.rt.scheduler().unwrap().tick().unwrap();
    assert_eq!(
        body(&old, id(&first), 2, "flow_instance_rescheduled")["fire_is_due"],
        false
    );
}

#[test]
fn fire_is_due_ordinary_intake_refuses_template_block() {
    let f = setup("fire-is-due-ordinary");
    let mut manifest = events_manifest("ordinary");
    manifest["template"] = json!({"max_per_agent":10,"max_lifetime":"1d","fire_is_due":true});
    let error = f
        .module
        .handle(
            &Caller::Operator,
            "flow.install",
            json!({
                "manifest":manifest.to_string(),"script":"return 1;"
            }),
        )
        .unwrap_err();
    assert_eq!(error.code, "params_require_package");
    assert!(matches!(
        basal_core::Manifest::parse_ordinary(&manifest.to_string()),
        Err(basal_core::ManifestError::ParamsRequirePackage { field }) if field == "template"
    ));
    for invalid in [Value::Null, json!("true"), json!(1)] {
        let mut template = waitable("1m", 1);
        template["template"]["fire_is_due"] = invalid;
        assert!(basal_core::Manifest::parse(&template.to_string()).is_err());
    }
}

#[test]
fn fire_is_due_rescheduled_uses_approved_version_then_upgrade() {
    let f = setup("fire-is-due-approved");
    let mut manifest = waitable("1m", 1);
    manifest["template"]["fire_is_due"] = json!(true);
    register(&f, &manifest, "return 1;");
    let first = watch(&f, 1, "1h");
    assert_eq!(first["fire_is_due"], true);
    register(&f, &waitable("1m", 2), "return 2;");
    f.clock.advance(60_000);
    f.module.rt.scheduler().unwrap().tick().unwrap();
    assert_eq!(
        body(&f, id(&first), 2, "flow_instance_rescheduled")["fire_is_due"],
        true
    );
    assert_eq!(live(&f)["fire_is_due"], true);
    let upgraded = watch(&f, 2, "1h");
    assert_eq!(upgraded["fire_is_due"], false);
    assert_eq!(
        body(&f, id(&first), 3, "flow_instance_extended")["fire_is_due"],
        false
    );
    assert_eq!(live(&f)["fire_is_due"], false);
}

#[test]
fn next_fire_at_remind_at_reply_created_live_and_vectors_agree() {
    let f = setup("next-fire-reminder");
    let reply = remind_v6(&f);
    assert_eq!(reply["next_fire_at_ms"], T0 + 3_600_000);
    assert_eq!(reply["fire_is_due"], true);
    let created_bytes = body_bytes(&f, id(&reply), 1, "flow_instance_created");
    let created: Value = serde_json::from_str(&created_bytes).unwrap();
    assert_eq!(created["next_fire_at_ms"], reply["next_fire_at_ms"]);
    assert_eq!(created["fire_is_due"], true);
    let mut expected_live = created.clone();
    expected_live["params"] = reply["params"].clone();
    assert_eq!(live(&f), expected_live);
    let mut old_reply = reply.clone();
    old_reply.as_object_mut().unwrap().remove("next_fire_at_ms");
    old_reply.as_object_mut().unwrap().remove("fire_is_due");
    assert_eq!(
        old_reply,
        json!({"flow_id":id(&reply),"template":"remind-at","version":6,"agent_id":OWNER,
            "params":{"at":"2026-05-01T01:00:00Z","note":"Review the release"},
            "expires_at":T0+86_400_000,"new":true})
    );
    let mut old_created = created;
    old_created
        .as_object_mut()
        .unwrap()
        .remove("next_fire_at_ms");
    old_created.as_object_mut().unwrap().remove("fire_is_due");
    assert_eq!(
        old_created,
        json!({"flow_id":id(&reply),"template":"remind-at","version":6,"agent_id":OWNER,
            "expires_at":T0+86_400_000,"seq":T0})
    );

    // Preserve the real handlers' canonical JSON bytes, with one file newline.
    let repeating = setup("next-fire-rescheduled-vector");
    register(&repeating, &waitable("1m", 1), "return 1;");
    let instance = watch(&repeating, 1, "1h");
    repeating.clock.advance(60_000);
    repeating.module.rt.scheduler().unwrap().tick().unwrap();
    let rescheduled_bytes = body_bytes(&repeating, id(&instance), 2, "flow_instance_rescheduled");
    let samples = [
        ("instantiate-reply.json", format!("{reply}\n")),
        ("created-event-body.json", format!("{created_bytes}\n")),
        (
            "rescheduled-event-body.json",
            format!("{rescheduled_bytes}\n"),
        ),
    ];
    let sums = samples
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect::<String>();
    if std::env::var_os("BASAL_WRITE_VECTORS").is_some() {
        println!(
            "remind-at v6 code_hash: {}",
            f.module.rt.get_package("remind-at", 6).unwrap()["code_hash"]
        );
        std::fs::create_dir_all(DIRECTORY).unwrap();
        for (name, bytes) in &samples {
            std::fs::write(format!("{DIRECTORY}/{name}"), bytes).unwrap();
        }
        std::fs::write(format!("{DIRECTORY}/SHA256SUMS"), &sums).unwrap();
    }
    for (name, bytes) in &samples {
        assert_eq!(
            std::fs::read(format!("{DIRECTORY}/{name}")).unwrap(),
            bytes.as_bytes(),
            "regenerate with BASAL_WRITE_VECTORS=1"
        );
    }
    assert_eq!(
        std::fs::read_to_string(format!("{DIRECTORY}/SHA256SUMS")).unwrap(),
        sums
    );
}

#[test]
fn next_fire_at_waitable_interval_reschedules_once_per_advance() {
    let f = setup("next-fire-rescheduled-interval");
    register(&f, &waitable("1m", 1), "return 1;");
    let first = watch(&f, 1, "1h");
    // A newer unapproved package must not remove the instance's wait grant.
    let mut newer = recurring("1m", 2);
    newer["template"]["fire_is_due"] = json!(true);
    register(&f, &newer, "return 2;");
    let scheduler = f.module.rt.scheduler().unwrap();
    for advance in 1..=2 {
        f.clock.set(T0 + advance * 60_000);
        assert_eq!(scheduler.tick().unwrap().planned.len(), 1);
        assert!(scheduler.tick().unwrap().planned.is_empty());
        let events = f.module.rt.pending_template_events(32).unwrap();
        let rescheduled: Vec<_> = events
            .iter()
            .filter(|e| e.event_name == "flow_instance_rescheduled")
            .collect();
        assert_eq!(rescheduled.len(), advance as usize);
        let event = rescheduled.last().unwrap();
        assert_eq!(event.seq, T0 + advance * 60_000);
        let snapshot = body(&f, id(&first), advance + 1, "flow_instance_rescheduled");
        assert_eq!(
            snapshot,
            json!({
                "flow_id":id(&first),"template":"watch","version":1,"agent_id":OWNER,
                "expires_at":T0+3_600_000,"seq":T0+advance*60_000,
                "next_fire_at_ms":T0+(advance+1)*60_000,"fire_is_due":false
            })
        );
        let mut expected_live = snapshot;
        expected_live["params"] = first["params"].clone();
        assert_eq!(live(&f), expected_live);
    }
}

#[test]
fn next_fire_at_without_wait_grant_emits_no_rescheduled_event() {
    let f = setup("next-fire-no-wait");
    register(&f, &recurring("1m", 1), "return 1;");
    let first = watch(&f, 1, "1h");
    // A newer package's grant does not authorize notices for the approved one.
    register(&f, &waitable("1m", 2), "return 2;");
    for advance in 1..=2 {
        f.clock.set(T0 + advance * 60_000);
        f.module.rt.scheduler().unwrap().tick().unwrap();
        assert_eq!(live(&f)["next_fire_at_ms"], T0 + (advance + 1) * 60_000);
        let events = f.module.rt.pending_template_events(32).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_name, "flow_instance_created");
        assert_eq!(events[0].flow_id, id(&first));
        assert_eq!(live(&f)["seq"], T0);
    }
}

#[test]
fn next_fire_at_waitable_cron_reschedules_after_catch_up() {
    let f = setup("next-fire-rescheduled-cron");
    let mut m = waitable("1m", 1);
    m["trigger"] = json!({"schedule":{"cron":"*/5 * * * *","tz":"UTC"}});
    register(&f, &m, "return 1;");
    let first = watch(&f, 1, "1h");
    f.clock.advance(960_000);
    f.module.rt.scheduler().unwrap().tick().unwrap();
    assert_eq!(
        body(&f, id(&first), 2, "flow_instance_rescheduled")["next_fire_at_ms"],
        T0 + 1_200_000
    );
    assert_eq!(f.module.rt.pending_template_events(32).unwrap().len(), 2);
}

#[test]
fn next_fire_at_waitable_cron_template_fires_in_zone_and_reschedules() {
    let f = setup("next-fire-cron-template");
    let mut m = waitable("1m", 1);
    m["template"]["max_lifetime"] = json!("7d");
    m["params"] = json!({"at":{"type":"cron","max_per_day":1},"zone":{"type":"tz"}});
    m["trigger"] = json!({"schedule":{"cron":"$params.at","tz":"$params.zone"}});
    register(&f, &m, "return params;");
    let first = create(
        &f,
        "watch",
        1,
        json!({"at":"0 9 * * 1-5","zone":"America/New_York"}),
        "4d",
    );
    let friday: jiff::Timestamp = "2026-05-01T13:00:00Z".parse().unwrap();
    let monday: jiff::Timestamp = "2026-05-04T13:00:00Z".parse().unwrap();
    assert_eq!(first["next_fire_at_ms"], friday.as_millisecond());
    assert_eq!(
        body(&f, id(&first), 1, "flow_instance_created")["next_fire_at_ms"],
        friday.as_millisecond()
    );

    let scheduler = f.module.rt.scheduler().unwrap();
    f.clock.set(friday.as_millisecond() - 1);
    assert!(scheduler.tick().unwrap().planned.is_empty());
    f.clock.set(friday.as_millisecond());
    let fired = scheduler.tick().unwrap();
    assert_eq!(fired.new_runs().len(), 1);
    assert_eq!(fired.admitted[0].flow_id, id(&first));
    assert_eq!(fired.admitted[0].due, friday);
    assert!(scheduler.tick().unwrap().planned.is_empty());
    assert_eq!(
        body(&f, id(&first), 2, "flow_instance_rescheduled")["next_fire_at_ms"],
        monday.as_millisecond()
    );
    assert_eq!(live(&f)["next_fire_at_ms"], monday.as_millisecond());
    assert_eq!(f.module.rt.pending_template_events(32).unwrap().len(), 2);
}

#[test]
fn next_fire_at_unchanged_outbox_snapshot_is_not_rescheduled_again() {
    let f = setup("next-fire-rescheduled-unchanged");
    register(&f, &waitable("1m", 1), "return 1;");
    let first = watch(&f, 1, "1h");
    f.clock.advance(60_000);
    let scheduler = f.module.rt.scheduler().unwrap();
    scheduler.tick().unwrap();
    assert_eq!(
        body(&f, id(&first), 2, "flow_instance_rescheduled")["seq"],
        T0 + 60_000
    );
    // Replaying an old due time must not reannounce an already queued snapshot.
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE schedules SET next_due_ms=?2 WHERE flow_id=?1",
                rusqlite::params![id(&first), T0 + 60_000],
            )?;
            Ok(())
        })
        .unwrap();
    scheduler.tick().unwrap();
    assert_eq!(f.module.rt.pending_template_events(32).unwrap().len(), 2);
    assert_eq!(live(&f)["seq"], T0 + 60_000);
}

#[test]
fn next_fire_at_interval_upgrade_disable_enable_and_reopen() {
    let f = setup("next-fire-interval");
    register(&f, &recurring("1m", 1), "return 1;");
    let first = watch(&f, 1, "1h");
    assert_eq!(first["next_fire_at_ms"], T0 + 60_000);
    assert_eq!(
        body(&f, id(&first), 1, "flow_instance_created")["next_fire_at_ms"],
        T0 + 60_000
    );

    register(&f, &recurring("2m", 2), "return 2;");
    let upgraded = watch(&f, 2, "1h");
    assert_eq!(upgraded["next_fire_at_ms"], T0 + 120_000);
    assert_eq!(
        body(&f, id(&first), 2, "flow_instance_extended")["next_fire_at_ms"],
        upgraded["next_fire_at_ms"]
    );
    f.module
        .handle(&agent(OWNER), "flow.disable", json!({"flow_id":id(&first)}))
        .unwrap();
    assert_eq!(live(&f)["next_fire_at_ms"], Value::Null);
    let disabled = watch(&f, 2, "2h");
    assert_eq!(disabled["next_fire_at_ms"], Value::Null);
    assert_eq!(
        body(&f, id(&first), 3, "flow_instance_extended")["next_fire_at_ms"],
        Value::Null
    );
    f.clock.advance(180_000);
    f.module
        .handle(&agent(OWNER), "flow.enable", json!({"flow_id":id(&first)}))
        .unwrap();
    assert_eq!(live(&f)["next_fire_at_ms"], T0 + 240_000);
    assert_eq!(watch(&f, 2, "2h")["next_fire_at_ms"], T0 + 240_000);
    f.module
        .handle(
            &agent(OWNER),
            "flow.instance.end",
            json!({"flow_id":id(&first)}),
        )
        .unwrap();
    assert_eq!(
        body(&f, id(&first), 5, "flow_instance_ended")["next_fire_at_ms"],
        Value::Null
    );
    let reopened = watch(&f, 2, "2h");
    assert_eq!(reopened["next_fire_at_ms"], T0 + 240_000);
    assert_eq!(
        body(&f, id(&first), 6, "flow_instance_created")["next_fire_at_ms"],
        reopened["next_fire_at_ms"]
    );
}

#[test]
fn next_fire_at_expiry_is_null_before_tick_and_on_expire_then_renew() {
    let f = setup("next-fire-expiry");
    register(&f, &recurring("2m", 1), "return 1;");
    let first = watch(&f, 1, "1m");
    f.clock.advance(60_000);
    assert_eq!(live(&f)["next_fire_at_ms"], Value::Null);
    let renewed = watch(&f, 1, "1h");
    assert_eq!(
        body(&f, id(&first), 2, "flow_instance_expired")["next_fire_at_ms"],
        Value::Null
    );
    assert_eq!(renewed["next_fire_at_ms"], T0 + 120_000);
    assert_eq!(
        body(&f, id(&first), 3, "flow_instance_extended")["next_fire_at_ms"],
        renewed["next_fire_at_ms"]
    );
    f.clock.set(renewed["expires_at"].as_i64().unwrap());
    f.module.rt.scheduler().unwrap().tick().unwrap();
    assert_eq!(
        body(&f, id(&first), 4, "flow_instance_expired")["next_fire_at_ms"],
        Value::Null
    );
    assert_eq!(live(&f)["next_fire_at_ms"], Value::Null);
}

#[test]
fn next_fire_at_cron_and_unscheduled_templates_use_schedule_rows() {
    let f = setup("next-fire-cron");
    let mut m = recurring("1m", 1);
    m["trigger"] = json!({"schedule":{"cron":"*/5 * * * *","tz":"UTC"}});
    register(&f, &m, "return 1;");
    let first = watch(&f, 1, "1h");
    assert_eq!(first["next_fire_at_ms"], T0 + 300_000);
    assert_eq!(
        body(&f, id(&first), 1, "flow_instance_created")["next_fire_at_ms"],
        T0 + 300_000
    );
    m["version"] = json!(2);
    m["changes"] =
        json!("Changes the test behavior to exercise an upgrade while retaining its state.");
    m["trigger"] = events_manifest("watch")["trigger"].clone();
    register(&f, &m, "return 2;");
    let unscheduled = watch(&f, 2, "1h");
    assert_eq!(unscheduled["next_fire_at_ms"], Value::Null);
    assert_eq!(
        body(&f, id(&first), 2, "flow_instance_extended")["next_fire_at_ms"],
        Value::Null
    );
    assert_eq!(live(&f)["next_fire_at_ms"], Value::Null);
}

#[test]
fn live_snapshot_keeps_the_last_materialized_version_of_a_revoked_instance() {
    let f = setup("live-revoked-instance");
    register(&f, &recurring("1m", 1), "return 1;");
    register(&f, &recurring("2m", 2), "return 2;");
    let active = create(&f, "watch", 2, json!({"note":"active"}), "1h");
    let revoked = create(&f, "watch", 2, json!({"note":"revoked"}), "1h");
    // The highest materialized version is not necessarily the current one.
    let downgraded = create(&f, "watch", 1, revoked["params"].clone(), "1h");
    assert_eq!(id(&downgraded), id(&revoked));
    assert!(
        f.module
            .rt
            .store()
            .write(|tx| basal_core::install::revoke(tx, id(&revoked), 1, "operator revoked", T0))
            .unwrap()
    );
    let snapshot = f
        .module
        .handle(&Caller::Core, "flow.instance.live", json!({}))
        .unwrap();
    let rows = snapshot["instances"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    let row = |reply: &Value| rows.iter().find(|row| row["flow_id"] == id(reply)).unwrap();
    assert_eq!(row(&active)["version"], 2);
    assert_eq!(row(&active)["next_fire_at_ms"], T0 + 120_000);
    assert_eq!(row(&revoked)["version"], 1);
    assert_eq!(row(&revoked)["next_fire_at_ms"], Value::Null);

    f.module
        .rt
        .store()
        .write(|tx| {
            Ok(tx.execute(
                "UPDATE template_instances SET current_version=NULL WHERE flow_id=?1",
                [id(&revoked)],
            )?)
        })
        .unwrap();
    let after = f
        .module
        .handle(&Caller::Core, "flow.instance.live", json!({}))
        .unwrap();
    assert_eq!(after["instances"], json!([row(&active)]));
    let findings = f
        .module
        .handle(&Caller::Core, "diagnostics.findings", json!({}))
        .unwrap();
    let finding = findings["findings"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["check"] == "template_instance_version_missing")
        .unwrap();
    assert_eq!(finding["count"], 1);
    assert_eq!(finding["samples"][0]["flow_id"], id(&revoked));
}

#[test]
fn next_fire_at_one_shot_consumed_or_revoked_is_null() {
    for revoked in [false, true] {
        let f = setup(if revoked {
            "next-fire-dropped"
        } else {
            "next-fire-consumed"
        });
        let first = remind(&f);
        if revoked {
            f.module
                .rt
                .store()
                .write(|tx| {
                    basal_core::install::revoke(tx, id(&first), 9, "revoked", T0)?;
                    Ok(())
                })
                .unwrap();
            // Revocation pauses the schedule and refuses renewals of this version.
            assert_eq!(live(&f)["next_fire_at_ms"], Value::Null);
            let renewal = f.module.handle(
                &agent(OWNER), "flow.instantiate",
                json!({"template":"remind-at","version":9,"params":first["params"],"expires_in":"2d"}),
            );
            assert_eq!(renewal.unwrap_err().code, "version_revoked");
            assert_eq!(
                live(&f),
                json!({"flow_id":id(&first),"template":"remind-at","version":9,"agent_id":OWNER,
                    "expires_at":first["expires_at"],"params":first["params"],"seq":T0,
                    "next_fire_at_ms":null,"fire_is_due":true})
            );
        }
        f.clock.advance(3_600_000);
        let scheduler = f.module.rt.scheduler().unwrap();
        let tick = scheduler.tick().unwrap();
        assert_eq!(tick.new_runs().len(), usize::from(!revoked));
        assert!(scheduler.dropped().unwrap().is_empty());
        assert_eq!(live(&f)["next_fire_at_ms"], Value::Null);
        assert!(
            f.module
                .rt
                .pending_template_events(32)
                .unwrap()
                .iter()
                .all(|event| event.event_name != "flow_instance_rescheduled")
        );
        let schedule = scheduler.schedule(id(&first)).unwrap().unwrap();
        if revoked {
            assert_eq!(
                schedule.state,
                basal_core::schedule::table::ScheduleState::Disabled
            );
            assert!(
                schedule.next_due.is_some(),
                "stored due time is not an admissible fire"
            );
        } else {
            assert_eq!(schedule.next_due, None);
        }
        f.module.rt.end_instance(id(&first)).unwrap();
        assert_eq!(
            body(&f, id(&first), 2, "flow_instance_ended")["next_fire_at_ms"],
            Value::Null
        );
        // The created event is an immutable historical snapshot, not a live query.
        assert_eq!(
            body(&f, id(&first), 1, "flow_instance_created")["next_fire_at_ms"],
            T0 + 3_600_000
        );
    }
}

#[test]
fn next_fire_at_quarantined_schedule_does_not_expose_retained_due_time() {
    let f = setup("next-fire-quarantine");
    register(&f, &recurring("1m", 1), "return 1;");
    let first = watch(&f, 1, "1h");
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE schedules SET spec='invalid' WHERE flow_id=?1",
                [id(&first)],
            )?;
            Ok(())
        })
        .unwrap();
    f.clock.advance(60_000);
    assert!(
        f.module
            .rt
            .scheduler()
            .unwrap()
            .tick()
            .unwrap()
            .new_runs()
            .is_empty()
    );
    let (state, due): (String, i64) = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT state,next_due_ms FROM schedules WHERE flow_id=?1",
                [id(&first)],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap();
    assert_eq!(state, "disabled");
    assert_eq!(due, T0 + 60_000);
    assert_eq!(live(&f)["next_fire_at_ms"], Value::Null);
    let renewed = watch(&f, 1, "2h");
    assert_eq!(renewed["next_fire_at_ms"], Value::Null);
    assert_eq!(
        body(&f, id(&first), 2, "flow_instance_extended")["next_fire_at_ms"],
        Value::Null
    );
}
