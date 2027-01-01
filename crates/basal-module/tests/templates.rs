mod common;

use basal_core::{Admission, RunState};
use basal_module::caller::Caller;
use basal_proto::JsonText;
use common::{Fixture, Options, agent, events_manifest, fixture};
use serde_json::{Value, json};

const OWNER: &str = "agent_47120287c700722b";
const OTHER: &str = "agent_d1e7002e2c9b9f43";
fn setup(tag: &str, worker: bool) -> Fixture {
    let f = fixture(
        tag,
        if worker {
            Options::with_worker()
        } else {
            Options::default()
        },
    );
    f.catalog.add_named_agent(OWNER, "Owner");
    f.catalog.add_named_agent(OTHER, "Other");
    f
}
fn manifest() -> Value {
    let mut m = events_manifest("watch");
    m["sinks"][0]["agent"] = json!("$self");
    m["params"] = json!({"note":{"type":"string","max_bytes":4096}});
    m["template"] = json!({"max_per_agent":2,"max_live":3,"max_lifetime":"1d"});
    m
}
fn cron_template() -> Value {
    let mut m = manifest();
    m["params"] = json!({"at":{"type":"cron","max_per_day":2},"zone":{"type":"tz"}});
    m["trigger"] = json!({"schedule":{"cron":"$params.at","tz":"$params.zone"}});
    m
}
fn register(f: &Fixture, m: &Value, script: &str) -> Value {
    common::register_approved_package(f, script, m)
}
fn create(
    f: &Fixture,
    owner: &str,
    values: Value,
    version: u32,
    lifetime: &str,
) -> Result<Value, basal_module::ops::OpError> {
    f.module.handle(
        &agent(owner),
        "flow.instantiate",
        json!({"template":"watch","version":version,"params":values,"expires_in":lifetime}),
    )
}
fn id(reply: &Value) -> &str {
    reply["flow_id"].as_str().unwrap()
}

fn cron_template_with_defaults() -> Value {
    let mut m = cron_template();
    m["params"]["at"]["default"] = json!("0  9 * * 1-5");
    m["params"]["zone"]["default"] = json!("local");
    m
}

#[test]
fn template_defaults_use_resolved_values_for_storage_and_identity() {
    use basal_core::schedule::spec::with_system_zone_for_test;

    let f = setup("template-defaults", false);
    register(&f, &cron_template_with_defaults(), "return params;");
    let first = with_system_zone_for_test(Some("Europe/Madrid"), || {
        f.module
            .handle(
                &agent(OWNER),
                "flow.instantiate",
                json!({"template":"watch","expires_in":"1h"}),
            )
            .unwrap()
    });
    let expected = json!({"at":"0 9 * * 1-5","zone":"Europe/Madrid"});
    assert_eq!(first["params"], expected);
    assert!(first.get("warnings").is_none());
    let second =
        with_system_zone_for_test(None, || create(&f, OWNER, expected.clone(), 1, "1h")).unwrap();
    assert_eq!(second["new"], false);
    assert_eq!(id(&first), id(&second));
    let live = f
        .module
        .handle(&Caller::Core, "flow.instance.live", json!({}))
        .unwrap();
    assert_eq!(live["instances"][0]["params"], expected);
}

#[test]
fn template_defaults_fall_back_to_utc_only_when_allowed() {
    use basal_core::schedule::spec::with_system_zone_for_test;

    for allowed in [true, false] {
        let f = setup("template-local-fallback", false);
        let mut m = cron_template_with_defaults();
        m["params"]["zone"]["values"] = if allowed {
            json!(["UTC"])
        } else {
            json!(["Europe/Madrid"])
        };
        register(&f, &m, "return params;");
        for system in [None, Some("Asia/Tokyo")] {
            let result =
                with_system_zone_for_test(system, || create(&f, OWNER, json!({}), 1, "1h"));
            if allowed {
                let reply = result.unwrap();
                assert_eq!(reply["params"]["zone"], "UTC");
                assert_eq!(
                    reply["warnings"],
                    json!([{"code":"local_zone_unresolved","param":"zone","used":"UTC"}])
                );
            } else {
                let error = result.unwrap_err();
                assert_eq!(error.code, "param_missing");
                assert_eq!(error.detail.unwrap()["param"], "zone");
            }
        }
    }
}

#[test]
fn template_defaults_apply_in_a_dry_run_with_empty_params() {
    use basal_core::schedule::spec::with_system_zone_for_test;

    let f = setup("template-defaults-dry-run", true);
    register(
        &f,
        &cron_template_with_defaults(),
        "if (params.at !== '0 9 * * 1-5' || params.zone !== 'America/New_York') throw Error(JSON.stringify(params));",
    );
    let reply = with_system_zone_for_test(Some("America/New_York"), || {
        f.module
            .handle(
                &agent(OWNER),
                "flow.dry_run",
                json!({"flow_id":"watch","params":{},"trigger":{}}),
            )
            .unwrap()
    });
    assert_eq!(
        reply["summary"]["runs"][0]["state"], "succeeded",
        "{reply:#}"
    );
}

#[test]
fn template_defaults_on_builtin_ensure_are_fixed_and_previewable() {
    use basal_core::schedule::spec::with_system_zone_for_test;

    let f = setup("template-defaults-persona", true);
    let m = cron_template_with_defaults();
    register(
        &f,
        &m,
        "if (params.zone !== 'America/New_York') throw Error(JSON.stringify(params));",
    );
    let ensure = |generation| {
        f.module
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({"package":"watch","version":1,"agent_id":OWNER,"generation":generation}),
            )
            .unwrap()
    };
    let made = with_system_zone_for_test(Some("America/New_York"), || ensure(1));
    assert_eq!(id(&made), basal_core::packages::instance_id("watch", OWNER));
    let repeated = with_system_zone_for_test(Some("Asia/Tokyo"), || {
        assert_eq!(ensure(1), made);
        ensure(2)
    });
    assert_eq!(
        repeated["params"],
        json!({"at":"0 9 * * 1-5","zone":"America/New_York"})
    );
    let reply = f
        .module
        .handle(
            &agent(OWNER),
            "flow.dry_run",
            json!({"flow_id":id(&made),"trigger":{}}),
        )
        .unwrap();
    assert_eq!(
        reply["summary"]["runs"][0]["state"], "succeeded",
        "{reply:#}"
    );
}

/// Like the daily check-in: one copy per Fonso, and it chooses the time.
fn one_copy_template() -> Value {
    let mut m = cron_template_with_defaults();
    m["params"]["at"]["max_per_day"] = json!(1);
    m["template"]["max_per_agent"] = json!(1);
    m
}

fn ensure_copy(f: &Fixture, version: u32, generation: i64) -> Value {
    f.module
        .handle(
            &Caller::Core,
            "flow.instance.ensure",
            json!({"package":"watch","version":version,"agent_id":OWNER,"generation":generation}),
        )
        .unwrap()
}

fn millis(at: &str) -> i64 {
    at.parse::<jiff::Timestamp>().unwrap().as_millisecond()
}

/// The runs that become due at `at`.
fn runs_at(f: &Fixture, at: &str) -> usize {
    f.clock.set(millis(at));
    let tick = f.module.rt.scheduler().unwrap().tick().unwrap();
    tick.new_runs().len()
}

#[test]
fn an_agent_changes_the_time_of_the_copy_that_its_persona_brings() {
    use basal_core::schedule::spec::with_system_zone_for_test;

    let f = setup("template-own-copy", false);
    register(&f, &one_copy_template(), "return params;");
    with_system_zone_for_test(Some("Europe/Madrid"), || {
        let made = ensure_copy(&f, 1, 1);
        let set = create(&f, OWNER, json!({"at":" 30  7 * * 6"}), 1, "1h").unwrap();
        let values = json!({"at":"30 7 * * 6","zone":"Europe/Madrid"});
        assert_eq!(
            set,
            json!({"flow_id":made["flow_id"],"template":"watch","version":1,"agent_id":OWNER,
                "params":values,"expires_at":null,"new":false,
                "next_fire_at_ms":millis("2026-05-02T05:30:00Z"),"fire_is_due":false})
        );
        let listed = f
            .module
            .handle(&agent(OWNER), "flow.list", json!({}))
            .unwrap();
        assert_eq!(listed["flows"].as_array().unwrap().len(), 1);
        // The same request again, a restart and a new generation keep them.
        for generation in [1, 2] {
            assert_eq!(ensure_copy(&f, 1, generation)["params"], values);
        }
        assert_eq!(runs_at(&f, "2026-05-01T07:00:00Z"), 0, "the old time");
        assert_eq!(runs_at(&f, "2026-05-02T05:30:00Z"), 1);

        // A value that is left out means its default, as for a new instance.
        let reset = create(&f, OWNER, json!({}), 1, "1h").unwrap();
        assert_eq!(
            reset["params"],
            json!({"at":"0 9 * * 1-5","zone":"Europe/Madrid"})
        );
        assert_eq!(reset["next_fire_at_ms"], millis("2026-05-04T07:00:00Z"));
    });
}

#[test]
fn a_new_version_keeps_the_values_an_agent_chose_and_logs_the_ones_it_drops() {
    use basal_core::schedule::spec::with_system_zone_for_test;

    let f = setup("template-own-copy-update", false);
    let mut m = one_copy_template();
    register(&f, &m, "return params;");
    with_system_zone_for_test(Some("Europe/Madrid"), || {
        ensure_copy(&f, 1, 1);
        create(&f, OWNER, json!({"at":"30 7 * * 6"}), 1, "1h").unwrap();
        m["version"] = json!(2);
        m["changes"] = json!("Takes another zone and has one more setting.");
        m["params"]["zone"] = json!({"type":"tz","values":["Asia/Tokyo"],"default":"Asia/Tokyo"});
        m["params"]["note"] = json!({"type":"string","max_bytes":10,"default":"new"});
        register(&f, &m, "return params;");

        let logs = basal_host::test_support::logs::CapturedLogs::new();
        let ensured = ensure_copy(&f, 2, 2);
        assert_eq!(
            ensured["params"],
            json!({"at":"30 7 * * 6","note":"new","zone":"Asia/Tokyo"})
        );
        let events = logs.0.lock().unwrap();
        let dropped: Vec<_> = events
            .iter()
            .filter(|(_, fields)| fields.contains("doesn't take a setting"))
            .collect();
        assert_eq!(dropped.len(), 1, "{events:?}");
        assert!(dropped[0].1.contains("param=zone"), "{dropped:?}");
        assert!(dropped[0].1.contains(id(&ensured)), "{dropped:?}");
    });
}

#[test]
fn a_copy_takes_only_values_within_its_bounds_and_only_from_its_own_agent() {
    let f = setup("template-own-copy-bounds", false);
    let mut m = one_copy_template();
    m["params"]["zone"]["default"] = json!("Europe/Madrid");
    register(&f, &m, "return params;");
    let made = ensure_copy(&f, 1, 1);
    for (values, code) in [
        (json!({"at":"0 9,17 * * *"}), "param_out_of_bounds"),
        (json!({"zone":"Europe/Atlantis"}), "param_out_of_bounds"),
        (json!({"when":"later"}), "param_unknown"),
    ] {
        assert_eq!(create(&f, OWNER, values, 1, "1h").unwrap_err().code, code);
    }
    for caller in [Caller::Core, Caller::Operator] {
        let error = f
            .module
            .handle(
                &caller,
                "flow.instantiate",
                json!({"template":"watch","agent_id":OWNER,"params":{"at":"30 7 * * 6"},"expires_in":"1h"}),
            )
            .unwrap_err();
        assert_eq!(error.code, "instance_limit_reached");
    }
    let other = create(&f, OTHER, json!({"at":"30 7 * * 6"}), 1, "1h").unwrap();
    assert_eq!(other["new"], true, "another agent gets its own instance");
    assert_ne!(other["flow_id"], made["flow_id"]);
    assert_eq!(ensure_copy(&f, 1, 2)["params"], made["params"]);
}

#[test]
fn new_values_do_not_switch_a_paused_copy_on() {
    let f = setup("template-own-copy-paused", false);
    let mut m = one_copy_template();
    m["params"]["zone"]["default"] = json!("UTC");
    register(&f, &m, "return params;");
    let made = ensure_copy(&f, 1, 1);
    let request = json!({"flow_id":made["flow_id"]});
    f.module
        .handle(&Caller::Operator, "flow.disable", request.clone())
        .unwrap();

    let set = create(&f, OWNER, json!({"at":"30 7 * * *"}), 1, "1h").unwrap();
    assert_eq!(set["paused"], true);
    assert_eq!(set["next_fire_at_ms"], Value::Null);
    assert!(!f.module.rt.flow(id(&made)).unwrap().unwrap().enabled);
    assert_eq!(runs_at(&f, "2026-05-01T07:30:00Z"), 0);

    f.module
        .handle(&Caller::Operator, "flow.enable", request)
        .unwrap();
    assert_eq!(runs_at(&f, "2026-05-01T09:00:00Z"), 0, "the old time");
    assert_eq!(runs_at(&f, "2026-05-02T07:30:00Z"), 1);
}

#[test]
fn a_run_under_way_keeps_the_values_it_started_with() {
    let f = setup("template-own-copy-running", true);
    let mut m = one_copy_template();
    m["params"]["zone"]["default"] = json!("UTC");
    register(&f, &m, "return params.at;");
    let made = ensure_copy(&f, 1, 1);
    let started = admitted(&f, id(&made), "before");
    create(&f, OWNER, json!({"at":"30 7 * * *"}), 1, "1h").unwrap();
    f.module.engine.run_until_idle(1000).unwrap();
    let next = admitted(&f, id(&made), "after");
    f.module.engine.run_until_idle(1000).unwrap();
    for (run, at) in [(started, "0 9 * * 1-5"), (next, "30 7 * * *")] {
        let run = f.module.rt.run(&run).unwrap();
        assert_eq!(run.state, RunState::Succeeded, "{run:?}");
        assert_eq!(run.result, Some(json!(at).to_string()));
    }
}

/// An instance that the agent started before its persona brought a copy goes on
/// by itself.
#[test]
fn an_instance_beside_the_copy_is_still_extended() {
    let f = setup("template-own-copy-beside", false);
    let mut m = one_copy_template();
    m["params"]["zone"]["default"] = json!("UTC");
    register(&f, &m, "return params;");
    let own = create(&f, OWNER, json!({"at":"30 7 * * *"}), 1, "1h").unwrap();
    let made = ensure_copy(&f, 1, 1);
    let again = create(&f, OWNER, json!({"at":"30 7 * * *"}), 1, "2h").unwrap();
    assert_eq!(again["flow_id"], own["flow_id"]);
    assert!(again["expires_at"].as_i64() > own["expires_at"].as_i64());
    let set = create(&f, OWNER, json!({"at":"45 7 * * *"}), 1, "1h").unwrap();
    assert_eq!(set["flow_id"], made["flow_id"]);
}

fn admitted(f: &Fixture, id: &str, key: &str) -> String {
    f.module
        .rt
        .admit_trigger(id, key, JsonText::null())
        .unwrap()
        .run_id()
        .unwrap()
        .to_owned()
}
fn no_admission(f: &Fixture, id: &str, key: &str) {
    assert_eq!(
        f.module
            .rt
            .admit_trigger(id, key, JsonText::null())
            .unwrap(),
        Admission::NotApproved
    );
}

#[test]
fn cron_template_instantiate_checks_daily_bound_minute_and_zone() {
    let f = setup("template-cron-bounds", false);
    let mut m = cron_template();
    m["params"]["zone"]["values"] = json!(["America/New_York"]);
    register(&f, &m, "return params;");
    for (cron, zone, param) in [
        ("0 9,11,13 * * 1", "America/New_York", "at"),
        // Even a range or list whose only distinct value is 0 isn't a number.
        ("0-0 9 * * *", "America/New_York", "at"),
        ("0,0 9 * * *", "America/New_York", "at"),
        ("0 9 31 2 *", "America/New_York", "at"),
        ("60 9 * * *", "America/New_York", "at"),
        ("@daily", "America/New_York", "at"),
        ("0 9 * * 1-5", "Europe/Madrid", "zone"),
    ] {
        let error = create(&f, OWNER, json!({"at":cron,"zone":zone}), 1, "1d").unwrap_err();
        assert_eq!(error.code, "param_out_of_bounds", "{cron:?}, {zone:?}");
        assert_eq!(error.detail.unwrap()["param"], param);
    }
    let canonical = json!({"at":"0 9-12/2 * * 1-5","zone":"America/New_York"});
    let first = create(&f, OWNER, canonical.clone(), 1, "1d").unwrap();
    let second = create(
        &f,
        OWNER,
        json!({"at":" 0  9-12/2\t* * 1-5 ","zone":"America/New_York"}),
        1,
        "1d",
    )
    .unwrap();
    assert_eq!(first["new"], true);
    assert_eq!(second["new"], false);
    assert_eq!(id(&first), id(&second));
    assert_eq!(second["params"], canonical);
}

#[test]
fn live_snapshot_is_core_only_and_keeps_expired_not_ended_instances() {
    let f = setup("live-snapshot", false);
    register(&f, &manifest(), "return 1;");
    let a = create(&f, OWNER, json!({"note":"expired"}), 1, "1m").unwrap();
    let b = create(&f, OTHER, json!({"note":"ended"}), 1, "1h").unwrap();
    f.module.rt.end_instance(id(&b)).unwrap();
    f.clock.set(a["expires_at"].as_i64().unwrap());
    f.module.rt.scheduler().unwrap().tick().unwrap();
    for caller in [
        Caller::Operator,
        Caller::Local,
        agent(OWNER),
        agent(OTHER),
        Caller::Other("module".into()),
    ] {
        assert_eq!(
            f.module
                .handle(&caller, "flow.instance.live", json!({}))
                .unwrap_err()
                .code,
            "not_permitted"
        );
    }
    let reply = f
        .module
        .handle(&Caller::Core, "flow.instance.live", json!({}))
        .unwrap();
    assert_eq!(
        reply,
        json!({"instances":[{"flow_id":id(&a),"template":"watch","version":1,"agent_id":OWNER,"params":{"note":"expired"},"expires_at":a["expires_at"],"seq":a["expires_at"],"next_fire_at_ms":null,"fire_is_due":false}]})
    );
    assert_eq!(
        f.module
            .handle(
                &Caller::Core,
                "flow.instance.live",
                json!({"agent_id":OWNER})
            )
            .unwrap_err()
            .code,
        "invalid_params"
    );
}

#[test]
fn live_snapshot_returns_each_instances_canonical_bound_params() {
    let f = setup("live-snapshot-params", false);
    let mut m = manifest();
    m["params"]["module"] = json!({"type":"enum","values":["plexus","aft"]});
    m["params"]["at"] = json!({"type":"timestamp","max_ahead":"1d"});
    register(&f, &m, "return 1;");
    let first = create(
        &f,
        OWNER,
        json!({"module":"plexus","note":"watch Δ","at":"2026-05-01T01:00:00.000Z"}),
        1,
        "1h",
    )
    .unwrap();
    let second = create(
        &f,
        OTHER,
        json!({"module":"aft","note":"another watch","at":"2026-05-01T02:00:00Z"}),
        1,
        "1h",
    )
    .unwrap();
    let reply = f
        .module
        .handle(&Caller::Core, "flow.instance.live", json!({}))
        .unwrap();
    assert_eq!(reply["instances"].as_array().unwrap().len(), 2);
    for (instance, expected) in [
        (
            &first,
            json!({"module":"plexus","note":"watch Δ","at":"2026-05-01T01:00:00Z"}),
        ),
        (
            &second,
            json!({"module":"aft","note":"another watch","at":"2026-05-01T02:00:00Z"}),
        ),
    ] {
        let snapshot = reply["instances"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["flow_id"] == instance["flow_id"])
            .unwrap();
        assert_eq!(snapshot["params"], expected);
    }
}

#[test]
fn lifecycle_sequence_changes_only_for_committed_changes_across_kinds() {
    let f = setup("lifecycle-sequence", false);
    let m = manifest();
    register(&f, &m, "return 1;");
    let a = create(&f, OWNER, json!({"note":"a"}), 1, "1m").unwrap();
    create(&f, OWNER, json!({"note":"a"}), 1, "1m").unwrap();
    let mut m2 = m;
    m2["version"] = json!(2);
    m2["changes"] =
        json!("Changes the test behavior to exercise an upgrade while retaining its state.");
    register(&f, &m2, "return 2;");
    create(&f, OWNER, json!({"note":"a"}), 2, "1m").unwrap();
    let extended = create(&f, OWNER, json!({"note":"a"}), 2, "2m").unwrap();
    // Numbers start at the time of day and rise by one within a millisecond.
    let start = common::T0;
    let expiry = extended["expires_at"].as_i64().unwrap();
    f.clock.set(expiry);
    f.module.rt.scheduler().unwrap().tick().unwrap();
    f.module.rt.end_instance(id(&a)).unwrap();
    f.module.rt.end_instance(id(&a)).unwrap();
    create(&f, OWNER, json!({"note":"a"}), 2, "1m").unwrap();
    let events = f.module.rt.pending_template_events(32).unwrap();
    assert_eq!(
        events
            .iter()
            .map(|e| (e.seq, e.event_name.as_str()))
            .collect::<Vec<_>>(),
        vec![
            (start, "flow_instance_created"),
            (start + 1, "flow_instance_extended"),
            (start + 2, "flow_instance_extended"),
            (expiry, "flow_instance_expired"),
            (expiry + 1, "flow_instance_ended"),
            (expiry + 2, "flow_instance_created")
        ]
    );
    assert_eq!(
        f.module.rt.live_instances().unwrap()["instances"][0]["seq"],
        expiry + 2
    );
}

#[test]
fn expiry_wakes_without_schedule_at_deadline_and_carries_canonical_params() {
    let f = setup("expiry-notice", false);
    register(&f, &manifest(), "return 1;");
    let a = create(&f, OWNER, json!({"note":"private watch"}), 1, "1m").unwrap();
    let at = a["expires_at"].as_i64().unwrap();
    // The engine's first maintenance pass establishes its retention timer.
    f.module.engine.pass().unwrap();
    assert_eq!(f.module.rt.next_wake_at(None).unwrap(), Some(at));
    f.clock.set(at - 1);
    f.module.rt.scheduler().unwrap().tick().unwrap();
    assert_eq!(f.module.rt.pending_template_events(32).unwrap().len(), 1);
    f.clock.set(at);
    f.module.rt.scheduler().unwrap().tick().unwrap();
    let events = f.module.rt.pending_template_events(32).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].event_name, "flow_instance_expired");
    let body: Value = serde_json::from_str(&events[1].body).unwrap();
    assert_eq!(body["params"], json!({"note":"private watch"}));
    assert_eq!(body["expires_at"], at);
    f.module.rt.scheduler().unwrap().tick().unwrap();
    assert_eq!(f.module.rt.pending_template_events(32).unwrap().len(), 2);
}

#[test]
fn lifecycle_change_rolls_back_if_outbox_insert_fails() {
    let f = setup("outbox-atomic", false);
    register(&f, &manifest(), "return 1;");
    f.module.rt.store().write(|tx| {
        tx.execute_batch("CREATE TRIGGER reject_event BEFORE INSERT ON template_event_outbox BEGIN SELECT RAISE(ABORT,'forced outbox failure'); END;")?;
        Ok(())
    }).unwrap();
    assert!(
        f.module
            .rt
            .instantiate("watch", 1, OWNER, &json!({"note":"atomic"}), "1h")
            .is_err()
    );
    assert!(
        f.module.rt.live_instances().unwrap()["instances"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute_batch("DROP TRIGGER reject_event")?;
            Ok(())
        })
        .unwrap();
    let a = create(&f, OWNER, json!({"note":"atomic"}), 1, "1h").unwrap();
    f.module.rt.store().write(|tx| {
        tx.execute_batch("CREATE TRIGGER reject_event BEFORE INSERT ON template_event_outbox BEGIN SELECT RAISE(ABORT,'forced outbox failure'); END;")?; Ok(())
    }).unwrap();
    assert!(f.module.rt.end_instance(id(&a)).is_err());
    assert_eq!(
        f.module.rt.live_instances().unwrap()["instances"][0]["seq"],
        common::T0
    );
    assert!(
        f.module
            .rt
            .instantiate("watch", 1, OWNER, &json!({"note":"atomic"}), "2h")
            .is_err()
    );
    f.clock.set(a["expires_at"].as_i64().unwrap());
    assert!(f.module.rt.scheduler().unwrap().tick().is_err());
    assert_eq!(
        f.module.rt.live_instances().unwrap()["instances"][0]["seq"],
        common::T0
    );
}

#[test]
fn instantiate_caller_version_and_reply_are_stamped_without_cards() {
    let f = setup("template-caller", false);
    let m = manifest();
    let registered = register(&f, &m, "return 1;");
    let without_agent =
        json!({"template":"watch","version":1,"params":{"note":"a"},"expires_in":"1h"});
    let operator_error = f
        .module
        .handle(&Caller::Operator, "flow.instantiate", without_agent.clone())
        .unwrap_err();
    assert_eq!(operator_error.code, "invalid_params");
    assert_eq!(
        f.module
            .handle(&Caller::Core, "flow.instantiate", without_agent.clone())
            .unwrap_err(),
        operator_error
    );
    for caller in [Caller::Local, Caller::Other("unknown".into())] {
        let e = f
            .module
            .handle(&caller, "flow.instantiate", without_agent.clone())
            .unwrap_err();
        assert_eq!(
            e.code,
            if caller == Caller::Local {
                "operator_attestation_required"
            } else {
                "not_permitted"
            }
        );
    }
    assert_eq!(
        f.module
            .handle(
                &agent(OWNER),
                "flow.instantiate",
                json!({"template":"watch","version":"one","params":{"note":"a"},"expires_in":"1h"})
            )
            .unwrap_err()
            .code,
        "invalid_params"
    );
    assert_eq!(f.module.handle(&agent(OWNER),"flow.instantiate",json!({"template":"watch","version":1,"agent_id":OTHER,"params":{"note":"a"},"expires_in":"1h"})).unwrap_err().code,"not_permitted");
    assert_eq!(
        create(&f, OWNER, json!({"note":"a"}), 99, "1h")
            .unwrap_err()
            .code,
        "not_found"
    );
    let created=f.module.handle(&Caller::Operator,"flow.instantiate",json!({"template":"watch","version":1,"agent_id":OTHER,"params":{"note":"a"},"expires_in":"1h"})).unwrap();
    assert_eq!(created["agent_id"], OTHER);
    assert_eq!(created["template"], "watch");
    assert_eq!(created["version"], 1);
    assert_eq!(created["params"], json!({"note":"a"}));
    assert_eq!(created["new"], true);
    assert_eq!(created["expires_at"], f.clock.now_ms() + 3_600_000);
    assert!(f.consent.undelivered().is_empty());
    assert!(f.module.rt.cards(id(&created)).unwrap().is_empty());
    let stored = f.module.rt.get_package("watch", 1).unwrap();
    assert_eq!(stored["manifest"], m.to_string());
    assert_eq!(stored["code_hash"], registered["code_hash"]);
}

#[test]
fn core_can_create_extend_and_end_a_template_instance() {
    let f = setup("template-core-lifecycle", false);
    register(&f, &manifest(), "return 1;");
    let request = json!({"template":"watch","version":1,"agent_id":OWNER,"params":{"note":"a"},"expires_in":"1h"});
    let reserved = Caller::Module {
        module_id: "astrocyte".into(),
    };
    assert_eq!(
        f.module
            .handle(&reserved, "flow.instantiate", request.clone())
            .unwrap_err()
            .code,
        "not_permitted"
    );
    let created = f
        .module
        .handle(&Caller::Core, "flow.instantiate", request.clone())
        .expect("core can instantiate for a named agent");
    assert_eq!(created["agent_id"], OWNER);
    assert_eq!(created["new"], true);
    let now = f.clock.now_ms();
    assert_eq!(created["expires_at"], now + 3_600_000);
    f.clock.set(now + 60_000);
    let extended = f
        .module
        .handle(&Caller::Core, "flow.instantiate", request.clone())
        .unwrap();
    assert_eq!(id(&extended), id(&created));
    assert_eq!(extended["new"], false);
    assert_eq!(extended["expires_at"], now + 3_660_000);
    let mut shorter = request;
    shorter["expires_in"] = json!("1m");
    assert_eq!(
        f.module
            .handle(&Caller::Core, "flow.instantiate", shorter)
            .unwrap(),
        extended
    );

    let end = json!({"flow_id":id(&created)});
    assert_eq!(
        f.module
            .handle(&reserved, "flow.instance.end", end.clone())
            .unwrap_err()
            .code,
        "not_permitted"
    );
    assert_eq!(
        f.module
            .handle(&Caller::Core, "flow.instance.end", end.clone())
            .unwrap(),
        json!({"flow_id":id(&created),"ended":true})
    );
    assert_eq!(
        f.module
            .handle(&Caller::Core, "flow.instance.end", end)
            .unwrap(),
        json!({"flow_id":id(&created),"ended":false})
    );
    no_admission(&f, id(&created), "after-core-end");
}

#[test]
fn package_template_exclusion_and_ordinary_install_dry_run_refusals() {
    let f = setup("template-exclusion", false);
    let m = manifest();
    register(&f, &m, "return 1;");
    assert_eq!(
        f.module
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({"package":"watch","version":1,"agent_id":OWNER,"generation":1})
            )
            .unwrap_err()
            .code,
        "package_has_params"
    );
    for field in ["params", "template"] {
        let mut ordinary = events_manifest("ordinary");
        ordinary[field] = m[field].clone();
        assert_eq!(
            f.module
                .handle(
                    &Caller::Operator,
                    "flow.install",
                    json!({"script":"return 1;","manifest":ordinary.to_string()})
                )
                .unwrap_err()
                .code,
            "params_require_package"
        );
        let request = basal_core::InstallRequest {
            script: "return 1;".into(),
            manifest: ordinary.to_string(),
            author: "operator".into(),
            loop_override: false,
        };
        assert!(matches!(
            f.module.rt.install(&request),
            Err(basal_core::InstallError::Manifest(
                basal_core::ManifestError::ParamsRequirePackage { .. }
            ))
        ));
        ordinary[field] = Value::Null;
        assert_eq!(
            f.module
                .handle(
                    &Caller::Operator,
                    "flow.install",
                    json!({"script":"return 1;","manifest":ordinary.to_string()})
                )
                .unwrap_err()
                .code,
            "params_require_package"
        );
    }
    let mut persona = m.clone();
    persona.as_object_mut().unwrap().remove("params");
    persona.as_object_mut().unwrap().remove("template");
    persona["version"] = json!(2);
    persona["changes"] =
        json!("Changes the test behavior to exercise an upgrade while retaining its state.");
    register(&f, &persona, "return 1;");
    assert_eq!(
        create(&f, OWNER, json!({}), 2, "1h").unwrap_err().code,
        "package_not_template"
    );
    assert_eq!(
        f.module
            .handle(
                &Caller::Operator,
                "flow.dry_run",
                json!({"flow_id":"watch","version":1})
            )
            .unwrap_err()
            .code,
        "template_values_required"
    );
}

#[test]
fn idempotent_creation_moves_version_extends_never_shortens_and_keeps_state() {
    let f = setup("template-idempotency", false);
    let m = manifest();
    register(&f, &m, "return 1;");
    let first = create(&f, OWNER, json!({"note":"a"}), 1, "1h").unwrap();
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES (?1,'key','7',4,1)",
                [id(&first)],
            )?;
            Ok(())
        })
        .unwrap();
    f.module
        .handle(&agent(OWNER), "flow.disable", json!({"flow_id":id(&first)}))
        .unwrap();
    let short = create(&f, OWNER, json!({"note":"a"}), 1, "1m").unwrap();
    assert_eq!(short["new"], false);
    assert_eq!(short["expires_at"], first["expires_at"]);
    let mut next = m.clone();
    next["version"] = json!(2);
    next["changes"] =
        json!("Changes the test behavior to exercise an upgrade while retaining its state.");
    register(&f, &next, "return 2;");
    let moved = create(&f, OWNER, json!({"note":"a"}), 2, "2h").unwrap();
    assert_eq!(moved["flow_id"], first["flow_id"]);
    assert_eq!(moved["expires_at"], f.clock.now_ms() + 7_200_000);
    assert_eq!(moved["new"], false);
    assert_eq!(
        f.module
            .rt
            .flow(id(&moved))
            .unwrap()
            .unwrap()
            .approved_version,
        Some(2)
    );
    assert!(!f.module.rt.flow(id(&moved)).unwrap().unwrap().enabled);
    f.module
        .rt
        .store()
        .read(|conn| {
            assert_eq!(
                conn.query_row("SELECT value FROM kv WHERE flow_id=?1", [id(&moved)], |r| r
                    .get::<_, String>(0))?,
                "7"
            );
            Ok(())
        })
        .unwrap();
    let mut bounded = next;
    bounded["version"] = json!(3);
    bounded["params"]["note"] = json!({"type":"enum","values":["b"]});
    register(&f, &bounded, "return 3;");
    assert_eq!(
        create(&f, OWNER, json!({"note":"a"}), 3, "3h")
            .unwrap_err()
            .code,
        "param_out_of_bounds"
    );
    assert_eq!(
        create(&f, OWNER, json!({"note":"a"}), 2, "1m").unwrap()["expires_at"],
        moved["expires_at"]
    );
    f.module
        .handle(&agent(OWNER), "flow.enable", json!({"flow_id":id(&moved)}))
        .unwrap();
    assert!(f.module.rt.flow(id(&moved)).unwrap().unwrap().enabled);
}

#[test]
fn lifetime_limit_refuses_without_creating() {
    let f = setup("template-lifetime", false);
    register(&f, &manifest(), "return 1;");
    assert_eq!(
        create(&f, OWNER, json!({"note":"a"}), 1, "2d")
            .unwrap_err()
            .code,
        "lifetime_too_long"
    );
    assert_eq!(
        create(&f, OWNER, json!({"note":"a"}), 1, "0s")
            .unwrap_err()
            .code,
        "invalid_params"
    );
    assert_eq!(
        f.module
            .handle(&Caller::Operator, "flow.list", json!({}))
            .unwrap()["flows"],
        json!([])
    );
    assert!(create(&f, OWNER, json!({"note":"a"}), 1, "1d").is_ok());
}

fn count(f: &Fixture, table: &str) -> i64 {
    f.module
        .rt
        .store()
        .read(|c| Ok(c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))?))
        .unwrap()
}

fn registry_failures() -> [basal_host::transport::WireError; 3] {
    use basal_host::transport::WireError;
    [
        WireError::NeverSent("core restarting".into()),
        WireError::TimedOut("agent.list timed out".into()),
        WireError::Unreadable("agent.list reply undecodable".into()),
    ]
}

#[test]
fn instantiate_refuses_a_failed_agent_registry_read_as_retryable_and_writes_nothing() {
    for failure in registry_failures() {
        let f = setup("template-registry-down", false);
        register(&f, &manifest(), "return 1;");
        f.catalog.fail_agent_registry(Some(failure.clone()));
        let as_agent = create(&f, OWNER, json!({"note":"a"}), 1, "1h").unwrap_err();
        let as_operator = f
            .module
            .handle(
                &Caller::Operator,
                "flow.instantiate",
                json!({"template":"watch","version":1,"agent_id":OWNER,"params":{"note":"a"},"expires_in":"1h"}),
            )
            .unwrap_err();
        for error in [as_agent, as_operator] {
            assert_eq!(error.code, "agent_registry_unavailable", "{failure:?}");
            assert_eq!(error.detail, Some(json!({"retryable": true})));
        }
        assert_eq!(count(&f, "flows"), 0);
        assert_eq!(count(&f, "template_instances"), 0);
        assert!(f.module.rt.pending_template_events(32).unwrap().is_empty());
        // The refusal was not a verdict: the same call succeeds once the
        // registry answers again.
        f.catalog.fail_agent_registry(None);
        let created = create(&f, OWNER, json!({"note":"a"}), 1, "1h").unwrap();
        assert_eq!(created["new"], true);
    }
}

#[test]
fn instantiate_refuses_an_agent_absent_from_an_answered_registry_as_unknown() {
    let f = setup("template-registry-absent", false);
    register(&f, &manifest(), "return 1;");
    // Neither an unlisted id nor a display name standing in for a stable id
    // is a known agent.
    for missing in ["agent_0000000000000000", "Owner"] {
        let error = create(&f, missing, json!({"note":"a"}), 1, "1h").unwrap_err();
        assert_eq!(error.code, "agent_unknown", "{missing}");
        assert_eq!(error.detail, None);
    }
    assert_eq!(count(&f, "flows"), 0);
    assert_eq!(count(&f, "template_instances"), 0);
}

#[test]
fn template_dry_run_refuses_a_failed_agent_registry_read_as_retryable() {
    for failure in registry_failures() {
        let f = setup("template-dry-registry-down", false);
        register(&f, &manifest(), "return 1;");
        f.catalog.fail_agent_registry(Some(failure.clone()));
        let error = dry(
            &f,
            &agent(OWNER),
            json!({"flow_id":"watch","params":{"note":"a"},"trigger":{}}),
        )
        .unwrap_err();
        assert_eq!(error.code, "agent_registry_unavailable", "{failure:?}");
        assert_eq!(error.detail, Some(json!({"retryable": true})));
        assert_eq!(count(&f, "flows"), 0);
        assert_eq!(count(&f, "run_identities"), 0);
    }
}

#[test]
fn template_dry_run_refuses_an_agent_absent_from_an_answered_registry_as_unknown() {
    let f = setup("template-dry-registry-absent", false);
    register(&f, &manifest(), "return 1;");
    for missing in ["agent_0000000000000000", "Owner"] {
        let error = dry(
            &f,
            &agent(missing),
            json!({"flow_id":"watch","params":{"note":"a"},"trigger":{}}),
        )
        .unwrap_err();
        assert_eq!(error.code, "agent_unknown", "{missing}");
        assert_eq!(error.detail, None);
    }
    assert_eq!(count(&f, "flows"), 0);
}

#[test]
fn instance_limits_cover_agent_and_template_and_exclude_ended_expired() {
    let f = setup("template-limits", false);
    register(&f, &manifest(), "return 1;");
    let a = create(&f, OWNER, json!({"note":"a"}), 1, "1h").unwrap();
    let b = create(&f, OWNER, json!({"note":"b"}), 1, "1h").unwrap();
    let e = create(&f, OWNER, json!({"note":"c"}), 1, "1h").unwrap_err();
    assert_eq!(e.code, "instance_limit_reached");
    assert_eq!(e.detail, Some(json!({"limit":2,"scope":"agent"})));
    assert_eq!(
        create(&f, OWNER, json!({"note":"a"}), 1, "2h").unwrap()["new"],
        false
    );
    create(&f, OTHER, json!({"note":"a"}), 1, "1h").unwrap();
    let e = create(&f, OTHER, json!({"note":"b"}), 1, "1h").unwrap_err();
    assert_eq!(e.code, "instance_limit_reached");
    assert_eq!(e.detail, Some(json!({"limit":3,"scope":"template"})));
    f.module
        .handle(
            &agent(OWNER),
            "flow.instance.end",
            json!({"flow_id":id(&b)}),
        )
        .unwrap();
    create(&f, OTHER, json!({"note":"b"}), 1, "1h").unwrap();
    f.clock.advance(3_600_000);
    create(&f, OTHER, json!({"note":"c"}), 1, "1h").unwrap();
    assert!(create(&f, OWNER, json!({"note":"a"}), 1, "1h").is_ok());
    assert_eq!(
        f.module.rt.flow(id(&a)).unwrap().unwrap().approved_version,
        Some(1)
    );
}

#[test]
fn end_is_owner_scoped_repeatable_kept_and_reopened_by_same_values() {
    let f = setup("template-end", false);
    register(&f, &manifest(), "return 1;");
    let created = create(&f, OWNER, json!({"note":"a"}), 1, "1h").unwrap();
    for caller in [agent(OTHER), Caller::Local] {
        assert_eq!(
            f.module
                .handle(
                    &caller,
                    "flow.instance.end",
                    json!({"flow_id":id(&created)})
                )
                .unwrap_err()
                .code,
            "not_permitted"
        );
    }
    let request = json!({"flow_id":id(&created)});
    assert_eq!(
        f.module
            .handle(&agent(OWNER), "flow.instance.end", request.clone())
            .unwrap(),
        json!({"flow_id":id(&created),"ended":true})
    );
    assert_eq!(
        f.module
            .handle(&Caller::Operator, "flow.instance.end", request)
            .unwrap()["ended"],
        false
    );
    no_admission(&f, id(&created), "after-end");
    f.module
        .handle(
            &Caller::Operator,
            "flow.enable",
            json!({"flow_id":id(&created)}),
        )
        .unwrap();
    no_admission(&f, id(&created), "after-enable");
    assert!(f.module.rt.flow(id(&created)).unwrap().is_some());
    assert_eq!(
        create(&f, OWNER, json!({"note":"a"}), 1, "2h").unwrap()["new"],
        false
    );
    admitted(&f, id(&created), "reopened");
    assert_eq!(
        f.module
            .handle(
                &Caller::Operator,
                "flow.instance.end",
                json!({"flow_id":"absent"})
            )
            .unwrap_err()
            .code,
        "not_found"
    );
    let mut persona = manifest();
    persona["id"] = json!("persona");
    persona.as_object_mut().unwrap().remove("params");
    persona.as_object_mut().unwrap().remove("template");
    register(&f, &persona, "return 1;");
    let ensured = f
        .module
        .handle(
            &Caller::Core,
            "flow.instance.ensure",
            json!({"package":"persona","version":1,"agent_id":OWNER,"generation":1}),
        )
        .unwrap();
    for caller in [Caller::Operator, Caller::Core] {
        assert_eq!(
            f.module
                .handle(
                    &caller,
                    "flow.instance.end",
                    json!({"flow_id":ensured["flow_id"]})
                )
                .unwrap_err()
                .code,
            "package_not_template"
        );
    }
}

#[test]
fn expiry_blocks_admission_at_deadline_and_stops_kept_schedule() {
    let f = setup("template-expiry", false);
    let mut m = manifest();
    m["trigger"] = json!({"schedule":{"interval":"1m"}});
    register(&f, &m, "return 1;");
    let created = create(&f, OWNER, json!({"note":"a"}), 1, "1m").unwrap();
    let before = admitted(&f, id(&created), "before-expiry");
    f.module.rt.cancel(&before, "operator").unwrap();
    f.clock.advance(60_000);
    no_admission(&f, id(&created), "at-expiry");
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
    assert_eq!(
        f.module
            .rt
            .scheduler()
            .unwrap()
            .schedule(id(&created))
            .unwrap()
            .unwrap()
            .state,
        basal_core::schedule::ScheduleState::Disabled
    );
    assert!(f.module.rt.flow(id(&created)).unwrap().is_some());
    let reopened = create(&f, OWNER, json!({"note":"a"}), 1, "1h").unwrap();
    assert_eq!(reopened["new"], false);
    admitted(&f, id(&created), "after-extension");
}

#[test]
fn list_exposes_template_values_version_expiry_and_remains_owner_scoped() {
    let f = setup("template-list", false);
    register(&f, &manifest(), "return 1;");
    let created = create(&f, OWNER, json!({"note":"a"}), 1, "1h").unwrap();
    let list = f
        .module
        .handle(&agent(OWNER), "flow.list", json!({}))
        .unwrap();
    let row = &list["flows"][0];
    for field in ["flow_id", "template", "version", "params", "expires_at"] {
        assert_eq!(row[field], created[field], "{field}");
    }
    assert_eq!(
        f.module
            .handle(&agent(OTHER), "flow.list", json!({}))
            .unwrap()["flows"],
        json!([])
    );
}

#[test]
#[cfg(unix)]
fn path_and_repo_values_resolve_symlinks_and_future_ancestors_before_bounds() {
    use std::os::unix::fs::symlink;
    let f = setup("template-paths", false);
    let inside = f.dir.join("inside");
    let outside = f.dir.join("outside");
    std::fs::create_dir(&inside).unwrap();
    std::fs::create_dir(&outside).unwrap();
    symlink(&outside, inside.join("escape")).unwrap();
    let real = inside.join("real");
    std::fs::create_dir(&real).unwrap();
    symlink(&real, inside.join("alias")).unwrap();
    let mut m = manifest();
    m["params"] = json!({"path":{"type":"path","under":[inside]}});
    m["fs"] = json!({"read":["$params.path"]});
    register(&f, &m, "return 1;");
    for path in [
        inside.join("escape"),
        inside.join("escape/not/yet"),
        outside.clone(),
    ] {
        assert_eq!(
            create(&f, OWNER, json!({"path":path}), 1, "1h")
                .unwrap_err()
                .code,
            "param_out_of_bounds"
        );
    }
    let canonical = std::fs::canonicalize(&real).unwrap().join("not/yet");
    let alias = create(
        &f,
        OWNER,
        json!({"path":inside.join("alias/not/yet")}),
        1,
        "1h",
    )
    .unwrap();
    assert_eq!(alias["params"]["path"], canonical.to_str().unwrap());
    assert_eq!(
        create(&f, OWNER, json!({"path":canonical}), 1, "1h").unwrap()["flow_id"],
        alias["flow_id"]
    );
    let repo = inside.join("repo");
    assert!(
        std::process::Command::new("git")
            .args(["init", "-q"])
            .arg(&repo)
            .status()
            .unwrap()
            .success()
    );
    symlink(&repo, inside.join("repo-alias")).unwrap();
    let mut next = m;
    next["version"] = json!(2);
    next["changes"] =
        json!("Changes the test behavior to exercise an upgrade while retaining its state.");
    next["params"] = json!({"repo":{"type":"repo","under":[inside]}});
    next.as_object_mut().unwrap().remove("fs");
    next["git"] = json!({"read":["$params.repo"]});
    register(&f, &next, "return 1;");
    let created = create(
        &f,
        OTHER,
        json!({"repo":inside.join("repo-alias")}),
        2,
        "1h",
    )
    .unwrap();
    assert_eq!(
        created["params"]["repo"],
        std::fs::canonicalize(repo).unwrap().to_str().unwrap()
    );
    for path in [outside, real, inside.join("missing")] {
        assert_eq!(
            create(&f, OTHER, json!({"repo":path}), 2, "1h")
                .unwrap_err()
                .code,
            "param_out_of_bounds"
        );
    }
}

#[test]
fn a_parameter_root_may_appear_after_registration() {
    let f = setup("template-root-later", false);
    let root = f.dir.join("projects");
    let mut m = manifest();
    m["params"] = json!({"path":{"type":"path","under":[root]}});
    m["fs"] = json!({"read":["$params.path"]});
    register(&f, &m, "return 1;");
    let file = root.join("notes.txt");
    let refused = create(&f, OWNER, json!({"path":file}), 1, "1h").unwrap_err();
    assert_eq!(refused.code, "param_out_of_bounds");
    assert!(
        refused
            .message
            .contains(&format!("this computer has no folder {}", root.display())),
        "{}",
        refused.message
    );

    std::fs::create_dir(&root).unwrap();
    create(&f, OWNER, json!({"path":file}), 1, "1h").unwrap();
    let outside = create(&f, OWNER, json!({"path":f.dir.join("other.txt")}), 1, "1h").unwrap_err();
    assert_eq!(outside.code, "param_out_of_bounds");
    assert!(
        !outside.message.contains("no folder"),
        "{}",
        outside.message
    );
}

#[test]
#[cfg(unix)]
fn late_parameter_root_symlink_escape_is_refused_by_the_host() {
    late_symlink_case(false, false, false);
}
#[test]
#[cfg(unix)]
fn late_parameter_ancestor_symlink_escape_is_refused_by_the_host() {
    late_symlink_case(true, false, false);
}
#[test]
#[cfg(unix)]
fn future_parameter_path_cannot_escape_through_a_later_symlink() {
    late_symlink_case(true, true, false);
}
#[cfg(unix)]
fn late_symlink_case(ancestor: bool, future: bool, within: bool) {
    use basal_host::builtins::{BuiltinHost, Failure, Grant, codes, envelope};
    use std::os::unix::fs::symlink;
    let f = setup("template-late-symlink", false);
    let inside = f.dir.join("inside");
    let outside = if within {
        inside.join("other")
    } else {
        f.dir.join("outside")
    };
    std::fs::create_dir(&inside).unwrap();
    std::fs::create_dir(&outside).unwrap();
    let parent = inside.join("parent");
    std::fs::create_dir(&parent).unwrap();
    let target = parent.join("file");
    if !future {
        std::fs::write(&target, "approved").unwrap();
    }
    std::fs::write(outside.join("file"), "secret").unwrap();
    let mut m = manifest();
    m["params"] = json!({"path":{"type":"path","under":[inside]}});
    m["fs"] = json!({"read":["$params.path"]});
    register(&f, &m, "return 1;");
    let instance = create(&f, OWNER, json!({"path":target}), 1, "1h").unwrap();
    let run = admitted(&f, id(&instance), "snapshot");
    let run = f.module.rt.run(&run).unwrap();
    let grant = Grant {
        roots: vec![instance["params"]["path"].as_str().unwrap().into()],
        hosts: vec![],
        secrets: vec![],
        template_roots: serde_json::from_str(run.grant_guards.as_str()).unwrap(),
    };
    if ancestor {
        std::fs::rename(&parent, inside.join("saved-parent")).unwrap();
        symlink(&outside, &parent).unwrap();
    } else {
        std::fs::remove_file(&target).unwrap();
        symlink(outside.join("file"), &target).unwrap();
    }
    let request = envelope(&json!({"path":target}), &grant);
    match BuiltinHost::default().run(basal_proto::Primitive::FsRead, &request) {
        Err(Failure::Refused(denial)) => assert_eq!(denial.code, codes::DENIED),
        other => panic!("escaped template authority: {other:?}"),
    }
}

#[test]
fn activation_uses_effective_grants_and_journaled_self_and_params() {
    let f = setup("template-effective-run", true);
    let target = f.dir.join("target");
    std::fs::write(&target, "watched").unwrap();
    std::fs::write(f.dir.join("neighbor"), "private").unwrap();
    let root = common::canonical(&f.dir);
    let mut m = manifest();
    m["params"]["path"] = json!({"type":"path","under":[root]});
    m["fs"] = json!({"read":["$params.path"]});
    register(
        &f,
        &m,
        "const read = await fs.read(params.path); let refusal; try { await fs.read(params.path.slice(0, -6) + 'neighbor'); } catch (e) { refusal = e.data.code; } return { self, params, text: read.text, refusal };",
    );
    let created = create(&f, OWNER, json!({"note":"Grüße","path":target}), 1, "1h").unwrap();
    let run = admitted(&f, id(&created), "input");
    // Immutable inputs belong to live admission state; terminal summaries
    // intentionally omit those payloads. The script result below checks use.
    let inputs = f.module.rt.run(&run).unwrap();
    f.module.engine.run_until_idle(50).unwrap();
    let stored = f.module.rt.run(&run).unwrap();
    assert_eq!(stored.state, RunState::Succeeded, "{stored:?}");
    let result: Value = serde_json::from_str(stored.result.as_deref().unwrap()).unwrap();
    assert_eq!(result["self"], json!({"agent_id":OWNER}));
    assert_eq!(result["params"], created["params"]);
    assert_eq!(result["text"], "watched");
    assert_eq!(result["refusal"], "denied");
    let guards: Value = serde_json::from_str(inputs.grant_guards.as_str()).unwrap();
    assert_eq!(guards[0]["root"], created["params"]["path"]);
    assert_eq!(guards[0]["under"], json!([root]));
    assert_eq!(
        serde_json::from_str::<Value>(inputs.params_input.as_str()).unwrap(),
        created["params"]
    );
    assert_eq!(
        basal_core::ids::hex(&stored.code_hash),
        f.module.rt.get_package("watch", 1).unwrap()["code_hash"]
    );
}

#[test]
fn one_shot_fires_once_after_downtime_and_ends_on_success_failure_or_cancel() {
    for (tag, script, cancel) in [
        ("success", "return params.at;", false),
        ("failure", "throw new Error('failed');", false),
        ("cancel", "return 1;", true),
    ] {
        let f = setup(&format!("template-at-{tag}"), !cancel);
        let mut m = manifest();
        m["params"] = json!({"at":{"type":"timestamp","max_ahead":"1d"}});
        m["trigger"] = json!({"schedule":{"at":"$params.at"}});
        register(&f, &m, script);
        let at = jiff::Timestamp::from_millisecond(f.clock.now_ms() + 60_000)
            .unwrap()
            .to_string();
        let instance = create(&f, OWNER, json!({"at":at}), 1, "1h").unwrap();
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
        f.clock.advance(120_000);
        let tick = f.module.rt.scheduler().unwrap().tick().unwrap();
        assert_eq!(tick.new_runs().len(), 1);
        let run = tick.new_runs()[0].to_owned();
        if cancel {
            f.module.rt.cancel(&run, "operator").unwrap();
        } else {
            f.module.engine.run_until_idle(50).unwrap();
        }
        let state = f.module.rt.run(&run).unwrap().state;
        assert_eq!(
            state,
            if cancel {
                RunState::Cancelled
            } else if tag == "failure" {
                RunState::Failed
            } else {
                RunState::Succeeded
            }
        );
        // The reminder is over, so its Fonso hears of the one failure there is.
        let notices: Vec<Value> = f
            .module
            .rt
            .store()
            .read(|c| {
                let mut stmt =
                    c.prepare("SELECT body FROM outbox WHERE kind='flow.owner_notice'")?;
                Ok(stmt
                    .query_map([], |r| r.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?)
            })
            .unwrap()
            .iter()
            .map(|body| serde_json::from_str(body).unwrap())
            .collect();
        assert_eq!(notices.len(), usize::from(tag == "failure"), "{tag}");
        if let Some(notice) = notices.first() {
            assert_eq!(notice["kind"], "failing");
            assert_eq!(notice["consecutive_failures"], 1);
            assert_eq!(notice["flow_id"], instance["flow_id"]);
            assert_eq!(notice["owner"], json!({"kind":"agent","agent_id":OWNER}));
        }
        no_admission(&f, id(&instance), "after-fire");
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
        assert_eq!(
            f.module
                .rt
                .scheduler()
                .unwrap()
                .schedule(id(&instance))
                .unwrap()
                .unwrap()
                .state,
            basal_core::schedule::ScheduleState::Disabled
        );
        assert_eq!(
            create(&f, OWNER, json!({"at":at}), 1, "1h")
                .unwrap_err()
                .code,
            "param_out_of_bounds"
        );
    }
}

#[test]
fn past_or_too_distant_timestamp_is_refused_at_every_creation() {
    let f = setup("template-at-bounds", false);
    let mut m = manifest();
    m["params"] = json!({"at":{"type":"timestamp","max_ahead":"1h"}});
    m["trigger"] = json!({"schedule":{"at":"$params.at"}});
    register(&f, &m, "return 1;");
    for delta in [-1, 3_600_001] {
        let at = jiff::Timestamp::from_millisecond(f.clock.now_ms() + delta)
            .unwrap()
            .to_string();
        assert_eq!(
            create(&f, OWNER, json!({"at":at}), 1, "1h")
                .unwrap_err()
                .code,
            "param_out_of_bounds"
        );
    }
    let at = jiff::Timestamp::from_millisecond(f.clock.now_ms())
        .unwrap()
        .to_string();
    let instance = create(&f, OWNER, json!({"at":at}), 1, "1h").unwrap();
    assert_eq!(
        f.module
            .rt
            .scheduler()
            .unwrap()
            .tick()
            .unwrap()
            .new_runs()
            .len(),
        1
    );
    assert!(f.module.rt.flow(id(&instance)).unwrap().is_some());
}

#[test]
fn a_template_run_ends_only_itself_after_finishing_even_when_it_fails() {
    for fails in [false, true] {
        let f = setup("template-self-end", true);
        let script = if fails {
            "await instance.end(); throw new Error('after end');"
        } else {
            "await instance.end(); return await kv.set('finished', true);"
        };
        register(&f, &manifest(), script);
        let a = create(&f, OWNER, json!({"note":"a"}), 1, "1h").unwrap();
        let b = create(&f, OTHER, json!({"note":"b"}), 1, "1h").unwrap();
        let run = admitted(&f, id(&a), "self-end");
        f.module.engine.run_until_idle(50).unwrap();
        let stored = f.module.rt.run(&run).unwrap();
        assert_eq!(
            stored.state,
            if fails {
                RunState::Failed
            } else {
                RunState::Succeeded
            },
            "{stored:?}"
        );
        no_admission(&f, id(&a), "ended");
        admitted(&f, id(&b), "still-live");
        assert_eq!(
            f.module
                .rt
                .calls(&run)
                .unwrap()
                .iter()
                .filter(|row| row.kind
                    == basal_proto::CallKind::Primitive(basal_proto::Primitive::InstanceEnd))
                .count(),
            1
        );
    }
}

#[test]
fn self_end_outside_a_template_instance_is_a_journaled_refusal() {
    let f = setup("template-self-end-refusal", true);
    let script = "try { await instance.end(); } catch (e) { return e.data.code; } throw new Error('accepted');";
    let flow =
        common::install_approved(&f, &Caller::Operator, script, &events_manifest("ordinary"));
    let run = admitted(&f, &flow, "outside");
    f.module.engine.run_until_idle(50).unwrap();
    let stored = f.module.rt.run(&run).unwrap();
    assert_eq!(stored.state, RunState::Succeeded, "{stored:?}");
    assert_eq!(
        f.module.rt.run(&run).unwrap().result.as_deref(),
        Some("\"not_a_template_instance\"")
    );
    assert!(f.module.rt.flow(&flow).unwrap().unwrap().enabled);
}

#[test]
#[cfg(unix)]
fn existing_parameter_root_cannot_be_retargeted_within_its_bound() {
    late_symlink_case(false, false, true);
}

#[test]
#[cfg(unix)]
fn late_repo_root_symlink_escape_is_refused_and_static_grants_still_apply() {
    use basal_host::builtins::{BuiltinHost, Failure, Grant, codes, envelope};
    use std::os::unix::fs::symlink;
    let f = setup("template-late-repo", false);
    let inside = f.dir.join("inside");
    let outside = f.dir.join("outside");
    std::fs::create_dir(&inside).unwrap();
    let repo = inside.join("repo");
    for path in [&repo, &outside] {
        assert!(
            std::process::Command::new("git")
                .args(["init", "-q"])
                .arg(path)
                .status()
                .unwrap()
                .success()
        );
    }
    let mut m = manifest();
    m["params"] = json!({"repo":{"type":"repo","under":[inside]}});
    m["git"] = json!({"read":["$params.repo"]});
    register(&f, &m, "return 1;");
    let instance = create(&f, OWNER, json!({"repo":repo}), 1, "1h").unwrap();
    let run = admitted(&f, id(&instance), "guards");
    let run = f.module.rt.run(&run).unwrap();
    let grant = Grant {
        roots: vec![instance["params"]["repo"].as_str().unwrap().into()],
        hosts: vec![],
        secrets: vec![],
        template_roots: serde_json::from_str(run.grant_guards.as_str()).unwrap(),
    };
    std::fs::rename(&repo, inside.join("saved")).unwrap();
    symlink(&outside, &repo).unwrap();
    let args = json!({"repo":repo,"ref":"HEAD"});
    match BuiltinHost::default().run(
        basal_proto::Primitive::GitRevParse,
        &envelope(&args, &grant),
    ) {
        Err(Failure::Refused(denial)) => assert_eq!(denial.code, codes::DENIED),
        other => panic!("repo escaped: {other:?}"),
    }
    let mut static_grant = grant;
    static_grant.roots.push(
        std::fs::canonicalize(&outside)
            .unwrap()
            .to_str()
            .unwrap()
            .into(),
    );
    assert_eq!(
        static_grant.checked_roots().unwrap().len(),
        1,
        "a rejected parameter root does not cancel a separate static grant"
    );
    std::fs::write(outside.join("static-note"), "explicit grant").unwrap();
    assert_eq!(
        BuiltinHost::default()
            .run(
                basal_proto::Primitive::FsRead,
                &envelope(&json!({"path":outside.join("static-note")}), &static_grant)
            )
            .unwrap()["text"],
        "explicit grant"
    );
}

#[test]
fn template_stat_of_a_missing_target_reports_absence_then_appearance() {
    let f = setup("template-future-stat", true);
    let target = f.dir.join("future/nested/file");
    let mut m = manifest();
    m["params"] = json!({"path":{"type":"path","under":[f.dir]}});
    m["fs"] = json!({"read":["$params.path"]});
    register(&f, &m, "return await fs.stat(params.path);");
    let instance = create(&f, OWNER, json!({"path":target}), 1, "1h").unwrap();
    let first = admitted(&f, id(&instance), "missing");
    f.module.engine.run_until_idle(50).unwrap();
    let run = f.module.rt.run(&first).unwrap();
    assert_eq!(run.state, RunState::Succeeded, "{run:?}");
    assert_eq!(
        serde_json::from_str::<Value>(run.result.as_deref().unwrap()).unwrap(),
        json!({"exists":false})
    );
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::fs::write(&target, "appeared").unwrap();
    let second = admitted(&f, id(&instance), "appeared");
    f.module.engine.run_until_idle(50).unwrap();
    let run = f.module.rt.run(&second).unwrap();
    assert_eq!(run.state, RunState::Succeeded, "{run:?}");
    assert_eq!(
        serde_json::from_str::<Value>(run.result.as_deref().unwrap()).unwrap()["exists"],
        true
    );
}

#[test]
#[cfg(unix)]
fn missing_stat_with_an_escaped_ancestor_is_refused_not_reported_absent() {
    use basal_host::builtins::{BuiltinHost, Failure, Grant, codes, envelope};
    use std::os::unix::fs::symlink;
    let f = setup("template-missing-stat-escape", false);
    let inside = f.dir.join("inside");
    let outside = f.dir.join("outside");
    std::fs::create_dir(&inside).unwrap();
    std::fs::create_dir(&outside).unwrap();
    let target = inside.join("future/file");
    let mut m = manifest();
    m["params"] = json!({"path":{"type":"path","under":[inside]}});
    m["fs"] = json!({"read":["$params.path"]});
    register(&f, &m, "return 1;");
    let instance = create(&f, OWNER, json!({"path":target}), 1, "1h").unwrap();
    let run = admitted(&f, id(&instance), "stat");
    let run = f.module.rt.run(&run).unwrap();
    let grant = Grant {
        roots: vec![instance["params"]["path"].as_str().unwrap().into()],
        hosts: vec![],
        secrets: vec![],
        template_roots: serde_json::from_str(run.grant_guards.as_str()).unwrap(),
    };
    let host = BuiltinHost::default();
    let request = envelope(&json!({"path":target}), &grant);
    assert_eq!(
        host.run(basal_proto::Primitive::FsStat, &request).unwrap(),
        json!({"exists":false})
    );
    let mut ordinary = grant.clone();
    ordinary.template_roots.clear();
    assert!(matches!(
        host.run(
            basal_proto::Primitive::FsStat,
            &envelope(&json!({"path":target}), &ordinary)
        ),
        Err(Failure::Refused(_))
    ));
    symlink(&outside, inside.join("future")).unwrap();
    match host.run(basal_proto::Primitive::FsStat, &request) {
        Err(Failure::Refused(denial)) => assert_eq!(denial.code, codes::DENIED),
        other => panic!("escaped missing stat: {other:?}"),
    }
}

#[test]
fn repo_creation_checks_layout_and_git_reads_validate_its_contents() {
    use basal_host::builtins::{BuiltinHost, Failure, Grant, codes, envelope};
    let f = setup("template-repo-layout", false);
    let repo = f.dir.join("repo");
    std::fs::create_dir_all(repo.join(".git/objects")).unwrap();
    std::fs::create_dir_all(repo.join(".git/refs")).unwrap();
    std::fs::write(repo.join(".git/HEAD"), "not a valid git HEAD").unwrap();
    let mut m = manifest();
    m["params"] = json!({"repo":{"type":"repo","under":[f.dir]}});
    m["git"] = json!({"read":["$params.repo"]});
    register(&f, &m, "return 1;");
    let instance = create(&f, OWNER, json!({"repo":repo}), 1, "1h").unwrap();
    let run = admitted(&f, id(&instance), "layout");
    let run = f.module.rt.run(&run).unwrap();
    let grant = Grant {
        roots: vec![instance["params"]["repo"].as_str().unwrap().into()],
        hosts: vec![],
        secrets: vec![],
        template_roots: serde_json::from_str(run.grant_guards.as_str()).unwrap(),
    };
    match BuiltinHost::default().run(
        basal_proto::Primitive::GitRevParse,
        &envelope(&json!({"repo":repo,"ref":"HEAD"}), &grant),
    ) {
        Err(Failure::Refused(denial)) => assert_ne!(
            denial.code,
            codes::DENIED,
            "the repository layout was authorized; Git refused its contents"
        ),
        other => panic!("malformed repository read: {other:?}"),
    }
}

#[test]
fn repository_layout_pointer_reads_are_bounded_during_creation() {
    let f = setup("template-repo-pointer-cap", false);
    let real = f.dir.join("real");
    assert!(
        std::process::Command::new("git")
            .args(["init", "-q"])
            .arg(&real)
            .status()
            .unwrap()
            .success()
    );
    let candidate = f.dir.join("candidate");
    std::fs::create_dir(&candidate).unwrap();
    let pointer = format!("gitdir: {}\n", real.join(".git").display());
    std::fs::write(candidate.join(".git"), &pointer).unwrap();
    let mut m = manifest();
    m["params"] = json!({"repo":{"type":"repo","under":[f.dir]}});
    m["git"] = json!({"read":["$params.repo"]});
    register(&f, &m, "return 1;");
    assert!(create(&f, OWNER, json!({"repo":candidate}), 1, "1h").is_ok());
    std::fs::write(
        candidate.join(".git"),
        format!("{pointer}{}", " ".repeat(1024 * 1024)),
    )
    .unwrap();
    assert_eq!(
        create(&f, OWNER, json!({"repo":candidate}), 1, "1h")
            .unwrap_err()
            .code,
        "param_out_of_bounds"
    );
}

#[test]
fn null_optional_at_does_not_end_a_recurring_instance() {
    let f = setup("template-null-at", true);
    let mut m = manifest();
    m["trigger"] = json!({"schedule":{"interval":"1m","at":null}});
    register(&f, &m, "return true;");
    let instance = create(&f, OWNER, json!({"note":"recurring"}), 1, "1h").unwrap();
    let run = admitted(&f, id(&instance), "first");
    f.module.engine.run_until_idle(50).unwrap();
    assert_eq!(f.module.rt.run(&run).unwrap().state, RunState::Succeeded);
    assert!(matches!(
        f.module
            .rt
            .admit_trigger(id(&instance), "second", JsonText::null())
            .unwrap(),
        Admission::Admitted { .. }
    ));
}

#[test]
fn overdue_expiry_is_recorded_before_renewal_or_end_without_scheduler_tick() {
    let f = setup("expiry-before-change", false);
    register(&f, &manifest(), "return 1;");
    let a = create(&f, OWNER, json!({"note":"renew"}), 1, "1m").unwrap();
    f.clock.set(a["expires_at"].as_i64().unwrap());
    create(&f, OWNER, json!({"note":"renew"}), 1, "1m").unwrap();
    let events = f.module.rt.pending_template_events(32).unwrap();
    assert_eq!(
        events
            .iter()
            .map(|e| e.event_name.as_str())
            .collect::<Vec<_>>(),
        vec![
            "flow_instance_created",
            "flow_instance_expired",
            "flow_instance_extended"
        ]
    );
    let started_at = f.clock.now_ms();
    let b = create(&f, OTHER, json!({"note":"end"}), 1, "1m").unwrap();
    let expiry = b["expires_at"].as_i64().unwrap();
    f.clock.set(expiry);
    f.module.rt.end_instance(id(&b)).unwrap();
    let events = f.module.rt.pending_template_events(32).unwrap();
    let ended = events
        .iter()
        .filter(|e| e.flow_id == id(&b))
        .collect::<Vec<_>>();
    assert_eq!(
        ended
            .iter()
            .map(|e| e.event_name.as_str())
            .collect::<Vec<_>>(),
        vec![
            "flow_instance_created",
            "flow_instance_expired",
            "flow_instance_ended"
        ]
    );
    assert_eq!(
        ended.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![started_at, expiry, expiry + 1]
    );
    f.module.rt.end_instance(id(&a)).unwrap();
    f.clock.advance(120_000);
    f.module.rt.scheduler().unwrap().tick().unwrap();
    assert!(
        f.module
            .rt
            .pending_template_events(32)
            .unwrap()
            .iter()
            .filter(|e| e.flow_id == id(&b))
            .count()
            == 3
    );
}

fn dry(f: &Fixture, caller: &Caller, request: Value) -> Result<Value, basal_module::ops::OpError> {
    f.module.handle(caller, "flow.dry_run", request)
}

#[test]
fn cron_template_dry_run_replays_weekdays_in_the_chosen_zone() {
    let f = setup("template-dry-cron", true);
    let end: jiff::Timestamp = "2026-05-04T14:00:00Z".parse().unwrap();
    f.clock.set(end.as_millisecond());
    register(&f, &cron_template(), "return params;");
    let request =
        |zone| json!({"flow_id":"watch","params":{"at":"0  9 * * 1-5","zone":zone},"window":"4d"});
    for zone in ["Europe/Atlantis", "america/new_york"] {
        let error = dry(&f, &agent(OWNER), request(zone)).unwrap_err();
        let instantiated = create(&f, OWNER, request(zone)["params"].clone(), 1, "1d").unwrap_err();
        assert_eq!(error.code, "param_out_of_bounds");
        assert_eq!(instantiated.code, error.code);
        assert_eq!(instantiated.detail, error.detail);
        assert_eq!(error.detail.unwrap()["param"], "zone");
    }
    let reply = dry(&f, &agent(OWNER), request("America/New_York")).unwrap();
    assert_eq!(reply["summary"]["mode"], "capture");
    let runs = reply["summary"]["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 2, "{reply:#}");
    for (run, due) in runs
        .iter()
        .zip(["2026-05-01T13:00:00Z", "2026-05-04T13:00:00Z"])
    {
        assert_eq!(run["state"], "succeeded", "{run:#}");
        assert_eq!(run["trigger"]["due"], due);
        assert_eq!(
            run["result"],
            json!({"at":"0 9 * * 1-5","zone":"America/New_York"})
        );
    }
}

#[test]
fn template_dry_run_uses_canonical_values_effective_grants_and_capture() {
    let f = setup("template-dry-effective", true);
    let target = f.dir.join("target");
    std::fs::write(&target, "watched").unwrap();
    std::fs::write(f.dir.join("neighbor"), "private").unwrap();
    let root = common::canonical(&f.dir);
    let mut m = manifest();
    m["params"]["path"] = json!({"type":"path","under":[root]});
    m["fs"] = json!({"read":["$params.path"]});
    register(
        &f,
        &m,
        "const read = await fs.read(params.path).catch(e => e.data.code); let refusal; try { await fs.read(params.path.slice(0, -6) + 'neighbor'); } catch (e) { refusal = e.data.code; } const captured = await sink.digest(self.agent_id, {title: params.note}).catch(e => e.data.code); return {self, params, read, refusal, captured};",
    );
    let reply = dry(&f, &agent(OTHER), json!({"flow_id":"watch","params":{"note":"Grüße","path":f.dir.join("./target")},"trigger":{}})).unwrap();
    assert_eq!(reply["version"], 1);
    assert_eq!(reply["summary"]["mode"], "capture");
    let run = &reply["summary"]["runs"][0];
    assert_eq!(run["state"], "succeeded", "{reply:#}");
    assert_eq!(
        run["result"],
        json!({"self":{"agent_id":OTHER},"params":{"note":"Grüße","path":root.join("target")},"read":"captured","refusal":"denied","captured":"captured"})
    );
    assert_eq!(f.mock.total_sends(), 0);
    assert!(f.consent.undelivered().is_empty());
    assert_eq!(
        f.module.rt.get_package("watch", 1).unwrap()["manifest"],
        m.to_string()
    );
}

#[test]
fn template_dry_run_param_missing_matches_instantiate() {
    let f = setup("template-dry-missing", false);
    register(&f, &manifest(), "return 1;");
    let error = dry(&f, &agent(OWNER), json!({"flow_id":"watch","params":{}})).unwrap_err();
    assert_eq!(error.code, "param_missing");
    let created = create(&f, OWNER, json!({}), 1, "1h").unwrap_err();
    assert_eq!(error.detail, created.detail);
    assert_eq!(error.message, created.message);
    assert_eq!(
        created.message,
        "required parameter `note` is missing for watch. watch takes: note (text, up to 4096 bytes). All parameters are required."
    );
}

#[test]
fn template_dry_run_param_unknown_matches_instantiate() {
    let f = setup("template-dry-unknown", false);
    register(&f, &manifest(), "return 1;");
    let values = json!({"note":"a", "unknown":1});
    let error = dry(
        &f,
        &agent(OWNER),
        json!({"flow_id":"watch","params":values}),
    )
    .unwrap_err();
    assert_eq!(error.code, "param_unknown");
    assert_eq!(
        error.detail,
        create(&f, OWNER, values, 1, "1h").unwrap_err().detail
    );
}

#[test]
fn template_dry_run_bounds_preserve_integer_and_timestamp_rules() {
    let f = setup("template-dry-bounds", false);
    let mut m = manifest();
    m["params"] =
        json!({"at":{"type":"timestamp","max_ahead":"1h"}, "n":{"type":"integer","min":1,"max":2}});
    register(&f, &m, "return params;");
    for values in [
        json!({"at":"2026-05-01T00:00:00Z","n":1.0}),
        json!({"at":"2026-05-01T00:00:00Z","n":3}),
        json!({"at":"2026-04-30T23:59:59Z","n":1}),
        json!({"at":"2026-05-01T01:00:01Z","n":1}),
        json!({"at":"2026-05-01T00:00:00.000000001Z","n":1}),
    ] {
        let error = dry(
            &f,
            &agent(OWNER),
            json!({"flow_id":"watch","params":values}),
        )
        .unwrap_err();
        assert_eq!(error.code, "param_out_of_bounds", "{values}");
        let instantiated = create(&f, OWNER, values, 1, "1h").unwrap_err();
        assert_eq!(error.detail, instantiated.detail);
    }
    assert_eq!(
        dry(&f, &agent(OWNER), json!({"flow_id":"watch","params":null}))
            .unwrap_err()
            .code,
        "invalid_params"
    );
}

#[test]
fn template_dry_run_creates_no_rows_and_uses_no_quota() {
    let f = setup("template-dry-quota", true);
    let mut m = manifest();
    m["template"] = json!({"max_per_agent":1,"max_live":1,"max_lifetime":"1d"});
    register(&f, &m, "return params.note;");
    let snapshot = || {
        f.module.rt.store().read(|c| {
        Ok(c.query_row("SELECT (SELECT count(*) FROM flows),(SELECT count(*) FROM template_instances),(SELECT count(*) FROM run_identities),(SELECT count(*) FROM schedules),(SELECT count(*) FROM template_event_outbox)", [], |r| Ok((r.get::<_,i64>(0)?,r.get::<_,i64>(1)?,r.get::<_,i64>(2)?,r.get::<_,i64>(3)?,r.get::<_,i64>(4)?)))?)
    }).unwrap()
    };
    let before = snapshot();
    let request = json!({"flow_id":"watch","params":{"note":"preview"},"trigger":{}});
    let reply = dry(&f, &agent(OWNER), request.clone()).unwrap();
    assert_eq!(reply["summary"]["runs"][0]["result"], "preview");
    assert_eq!(snapshot(), before);
    create(&f, OWNER, json!({"note":"real"}), 1, "1h").unwrap();
    assert_eq!(
        create(&f, OWNER, json!({"note":"another"}), 1, "1h")
            .unwrap_err()
            .code,
        "instance_limit_reached"
    );
    let full = snapshot();
    assert_eq!(
        dry(&f, &agent(OWNER), request).unwrap()["summary"]["runs"][0]["result"],
        "preview"
    );
    assert_eq!(snapshot(), full);
    assert_eq!(
        dry(
            &f,
            &agent(OTHER),
            json!({"flow_id":"watch","params":{"note":"other"},"trigger":{}})
        )
        .unwrap()["summary"]["runs"][0]["result"],
        "other"
    );
    assert_eq!(snapshot(), full);
}

#[test]
fn template_dry_run_at_fires_once_immediately_with_canonical_timestamp() {
    let f = setup("template-dry-at", true);
    let mut m = manifest();
    m["params"] = json!({"at":{"type":"timestamp","max_ahead":"1d"}});
    m["trigger"] = json!({"schedule":{"at":"$params.at"}});
    let source = serde_json::to_string_pretty(&m).unwrap();
    f.module
        .rt
        .register_approved_package_fixture("return {params, trigger, now: Date.now()};", &source)
        .unwrap();
    let reply = dry(
        &f,
        &agent(OWNER),
        json!({"flow_id":"watch","params":{"at":"2026-05-01T03:00:00.000+02:00"},"window":"1h"}),
    )
    .unwrap();
    let runs = reply["summary"]["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 1, "{reply:#}");
    assert_eq!(runs[0]["state"], "succeeded", "{reply:#}");
    assert_eq!(runs[0]["result"]["params"]["at"], "2026-05-01T01:00:00Z");
    assert_eq!(runs[0]["trigger"]["due"], "2026-05-01T00:00:00Z");
    assert_eq!(runs[0]["trigger"]["dry_run"], true);
    assert_eq!(runs[0]["result"]["now"], f.clock.now_ms());
    assert_eq!(f.clock.now_ms(), 1_777_593_600_000);
    let instance = create(&f, OWNER, json!({"at":"2026-05-01T01:00:00Z"}), 1, "1d").unwrap();
    f.clock.advance(7_200_000);
    let replay = dry(
        &f,
        &Caller::Operator,
        json!({"flow_id":id(&instance),"window":"1h"}),
    )
    .unwrap();
    assert_eq!(replay["summary"]["runs"].as_array().unwrap().len(), 1);
    assert_eq!(
        replay["summary"]["runs"][0]["result"]["params"],
        instance["params"]
    );
    assert_eq!(
        replay["summary"]["runs"][0]["result"]["now"],
        f.clock.now_ms()
    );
    assert_eq!(replay["summary"]["runs"][0]["trigger"]["dry_run"], true);
    assert!(
        !f.module
            .rt
            .store()
            .read(|c| Ok(c.query_row(
                "SELECT removed FROM flows WHERE flow_id=?1",
                [id(&instance)],
                |r| r.get::<_, bool>(0)
            )?))
            .unwrap()
    );
}

#[test]
fn template_dry_run_captures_self_end_with_values_and_bound_instance() {
    let f = setup("template-dry-self-end", true);
    register(
        &f,
        &manifest(),
        "return await instance.end().catch(e => e.data.code);",
    );
    let before = f.module.rt.live_instances().unwrap();
    let reply = dry(
        &f,
        &agent(OWNER),
        json!({"flow_id":"watch","params":{"note":"preview"},"trigger":{}}),
    )
    .unwrap();
    assert_captured_end(&reply);
    assert_eq!(f.module.rt.live_instances().unwrap(), before);

    let instance = create(&f, OWNER, json!({"note":"real"}), 1, "1h").unwrap();
    let before = f.module.rt.live_instances().unwrap();
    let reply = dry(
        &f,
        &agent(OWNER),
        json!({"flow_id":id(&instance),"trigger":{}}),
    )
    .unwrap();
    assert_captured_end(&reply);
    assert_eq!(f.module.rt.live_instances().unwrap(), before);
    assert!(
        f.module
            .rt
            .pending_template_events(32)
            .unwrap()
            .iter()
            .all(|e| e.event_name != "flow_instance_ended")
    );
    assert_eq!(f.mock.total_sends(), 0);
}

fn assert_captured_end(reply: &Value) {
    assert_eq!(reply["summary"]["mode"], "capture");
    assert_eq!(reply["summary"]["partial"], false);
    let runs = reply["summary"]["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["state"], "succeeded", "{reply:#}");
    assert_eq!(runs[0]["result"], "captured", "{reply:#}");
    let calls = runs[0]["calls"].as_array().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["kind"], "instance.end");
    assert_eq!(calls[0]["action"], "captured");
    assert_eq!(calls[0]["outcome"]["rejected"], "captured");
}

#[test]
fn ordinary_flow_dry_run_still_refuses_self_end() {
    let f = setup("ordinary-dry-self-end", true);
    common::install_approved(
        &f,
        &Caller::Operator,
        "return await instance.end().catch(e => e.data.code);",
        &events_manifest("ordinary"),
    );
    let reply = dry(
        &f,
        &Caller::Operator,
        json!({"flow_id":"ordinary","trigger":{}}),
    )
    .unwrap();
    let run = &reply["summary"]["runs"][0];
    assert_eq!(run["state"], "succeeded", "{reply:#}");
    assert_eq!(run["result"], "not_a_template_instance");
    assert_eq!(run["calls"][0]["kind"], "instance.end");
    assert_eq!(run["calls"][0]["action"], "refused");
    assert_eq!(
        run["calls"][0]["outcome"]["rejected"],
        "not_a_template_instance"
    );
    assert_eq!(f.mock.total_sends(), 0);
}

#[test]
fn instance_dry_run_uses_bound_values_owner_grants_and_approved_version() {
    let f = setup("instance-dry-bound", true);
    let target = f.dir.join("target");
    std::fs::write(&target, "bound").unwrap();
    let root = common::canonical(&f.dir);
    let mut m = manifest();
    m["params"]["path"] = json!({"type":"path","under":[root]});
    m["fs"] = json!({"read":["$params.path"]});
    register(
        &f,
        &m,
        "return {self, params, read: await fs.read(params.path).catch(e => e.data.code)};",
    );
    let instance = create(&f, OWNER, json!({"note":"bound","path":target}), 1, "1h").unwrap();
    let real = admitted(&f, id(&instance), "real-for-preview");
    f.module.engine.run_until_idle(50).unwrap();
    let real = f.module.rt.run(&real).unwrap();
    let result: Value = serde_json::from_str(real.result.as_deref().unwrap()).unwrap();
    assert_eq!(result["self"], json!({"agent_id":OWNER}));
    assert_eq!(result["params"], instance["params"]);
    assert_eq!(result["read"]["text"], "bound");
    m["version"] = json!(2);
    m["changes"] =
        json!("Changes the test behavior to exercise an upgrade while retaining its state.");
    register(&f, &m, "return 'newest';");
    for caller in [agent(OWNER), Caller::Operator] {
        let reply = dry(&f, &caller, json!({"flow_id":id(&instance),"trigger":{}})).unwrap();
        assert_eq!(reply["version"], 1);
        assert_eq!(
            reply["summary"]["runs"][0]["result"],
            json!({"self":result["self"],"params":result["params"],"read":"captured"}),
            "{reply:#}"
        );
    }
    assert_eq!(
        dry(
            &f,
            &agent(OWNER),
            json!({"flow_id":"watch","params":instance["params"],"trigger":{}})
        )
        .unwrap()["version"],
        2
    );
    assert_eq!(
        dry(
            &f,
            &agent(OWNER),
            json!({"flow_id":id(&instance),"version":2,"trigger":{}})
        )
        .unwrap()["summary"]["runs"][0]["result"],
        "newest"
    );
    assert_eq!(
        f.module
            .rt
            .flow(id(&instance))
            .unwrap()
            .unwrap()
            .approved_version,
        Some(1)
    );
}

#[test]
fn package_dry_run_prefers_catalog_bytes_only_for_catalog_copies_and_bare_names() {
    let f = setup("dry-run-package-sources", true);
    let registered = "return {source:'registered', params};";
    register(&f, &manifest(), registered);
    let mut catalog = manifest();
    catalog["params"]["note"]["default"] = json!("catalog-default");
    f.module
        .rt
        .store()
        .write(|tx| {
            // The older Catalog version is no longer installed or serving.
            // Leave a removed copy bound to it for historical preview.
            for version in [1, 2] {
                catalog["version"] = json!(version);
                let script = format!("return {{source:'catalog-{version}', params}};");
                if version == 2 {
                    catalog["changes"] = json!("Returns catalog-2 instead of catalog-1.");
                }
                let manifest = catalog.to_string();
                tx.execute(
                    "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,
                        script,manifest,state_epoch,op_kinds,generation,installed,revoked_at)
                     VALUES ('watch',?1,'item','incarnation',?2,?3,?4,1,'{}',2,?5,?6)",
                    rusqlite::params![
                        version,
                        basal_core::ids::code_hash(&script, &manifest).as_slice(),
                        script,
                        manifest,
                        version == 2,
                        (version == 1).then_some(common::T0),
                    ],
                )?;
            }
            tx.execute(
                "INSERT INTO flows(flow_id,package,owner,approved_version,removed,created_at,params)
                 VALUES ('catalog-copy','watch',?1,1,1,?3,'{\"note\":\"flow-fallback\"}'),
                        ('ensured-copy','watch',?2,1,0,?3,'{\"note\":\"ensured\"}')",
                rusqlite::params![OWNER, OTHER, common::T0],
            )?;
            tx.execute(
                "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,params)
                 VALUES ('catalog-copy','watch',?1,'off',1,1,'{\"note\":\"copy\"}')",
                [OWNER],
            )?;
            Ok(())
        })
        .unwrap();

    let owner = agent(OWNER);
    let check = |caller: &Caller, request, version, source, note| {
        let reply = dry(&f, caller, request).unwrap();
        assert_eq!(reply["version"], version);
        let run = &reply["summary"]["runs"][0];
        assert_eq!(run["state"], "succeeded", "{reply:#}");
        assert_eq!(
            run["result"],
            json!({"source":source,"params":{"note":note}})
        );
    };
    check(
        &owner,
        json!({"flow_id":"watch","params":{},"trigger":{}}),
        2,
        "catalog-2",
        "catalog-default",
    );
    check(
        &owner,
        json!({"flow_id":"watch","version":1,"params":{},"trigger":{}}),
        1,
        "catalog-1",
        "catalog-default",
    );
    for version in [None, Some(1)] {
        let mut request = json!({"flow_id":"catalog-copy","trigger":{}});
        if let Some(version) = version {
            request["version"] = json!(version);
        }
        check(&owner, request, 1, "catalog-1", "copy");
    }
    check(
        &agent(OTHER),
        json!({"flow_id":"ensured-copy","trigger":{}}),
        1,
        "registered",
        "ensured",
    );

    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version)
                 VALUES ('catalog-copy','{\"note\":\"instance\"}','[]',?1,1)",
                [common::T0 - 1],
            )?;
            Ok(())
        })
        .unwrap();
    check(
        &owner,
        json!({"flow_id":"catalog-copy","trigger":{}}),
        1,
        "catalog-1",
        "instance",
    );
    check(
        &owner,
        json!({"flow_id":"catalog-copy","version":2,"trigger":{}}),
        2,
        "catalog-2",
        "instance",
    );
}

#[test]
fn package_dry_run_without_source_uses_the_ordinary_flow_path() {
    let f = setup("dry-run-package-miss", true);
    let owner = agent(OWNER);
    let mut m = events_manifest("own-copy");
    m["sinks"][0]["agent"] = json!(OWNER);
    let flow = common::install_approved(&f, &owner, "return {version:1, self, params};", &m);
    m["version"] = json!(2);
    m["changes"] = json!("Reports version 2 instead of version 1.");
    common::install_approved(&f, &owner, "return {version:2, self, params};", &m);
    let check = |caller: &Caller, request, version| {
        let reply = dry(&f, caller, request).unwrap();
        assert_eq!(reply["version"], version);
        assert_eq!(
            reply["summary"]["runs"][0]["result"],
            json!({"version":version,"self":{"agent_id":OWNER},"params":null}),
            "{reply:#}"
        );
    };
    check(&owner, json!({"flow_id":flow,"version":1,"trigger":{}}), 1);

    // A row with no owner must not bind to the package, even when it exists.
    register(&f, &manifest(), "return 'package';");
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE flows SET owner=NULL,package='watch' WHERE flow_id=?1",
                [&flow],
            )?;
            Ok(())
        })
        .unwrap();
    check(&owner, json!({"flow_id":flow,"trigger":{}}), 2);

    // Neither package source has this name. Test the fallback for both missing
    // settings and a stored JSON null, and with and without an authored install.
    for settings in [None, Some("null")] {
        f.module
            .rt
            .store()
            .write(|tx| {
                tx.execute(
                    "UPDATE flows SET owner=?1,package='missing',params=?2 WHERE flow_id=?3",
                    rusqlite::params![OWNER, settings, flow],
                )?;
                tx.execute(
                    "INSERT INTO flows(flow_id,package,owner,approved_version,created_at,params)
                     VALUES ('no-install','missing',?1,2,?2,?3)
                     ON CONFLICT(flow_id) DO UPDATE SET params=excluded.params",
                    rusqlite::params![OWNER, common::T0, settings],
                )?;
                Ok(())
            })
            .unwrap();
        check(&owner, json!({"flow_id":flow,"trigger":{}}), 2);
        check(
            &Caller::Operator,
            json!({"flow_id":flow,"mode":"live","trigger":{}}),
            2,
        );
        if settings.is_none() {
            check(&owner, json!({"flow_id":flow,"version":1,"trigger":{}}), 1);
        } else {
            let mismatch = dry(&f, &owner, json!({"flow_id":flow,"version":1})).unwrap_err();
            assert_eq!(mismatch.code, "not_found");
            assert_eq!(
                mismatch.message,
                "the copy has no bound settings for that version"
            );
        }
        let expected = if settings.is_some() {
            "params_not_allowed"
        } else {
            "params_require_package"
        };
        for id in [flow.as_str(), "no-install"] {
            let refused =
                dry(&f, &owner, json!({"flow_id":id,"version":1,"params":null})).unwrap_err();
            assert_eq!(refused.code, expected);
        }
        for (caller, mode, expected) in [
            (&owner, "capture", "not_found"),
            (&Caller::Operator, "live", "not_found"),
            (&owner, "live", "not_permitted"),
        ] {
            let error = dry(&f, caller, json!({"flow_id":"no-install","mode":mode})).unwrap_err();
            assert_eq!(error.code, expected);
        }
    }
    assert_eq!(
        dry(
            &f,
            &owner,
            json!({"flow_id":"unknown","mode":"live","params":null})
        )
        .unwrap_err()
        .code,
        "params_require_package"
    );
}

#[test]
fn instance_dry_run_refuses_params_including_null() {
    let f = setup("instance-dry-params", false);
    register(&f, &manifest(), "return params;");
    let instance = create(&f, OWNER, json!({"note":"fixed"}), 1, "1h").unwrap();
    for values in [
        json!({"note":"fixed"}),
        json!({"note":"replacement"}),
        Value::Null,
    ] {
        assert_eq!(
            dry(
                &f,
                &agent(OWNER),
                json!({"flow_id":id(&instance),"params":values})
            )
            .unwrap_err()
            .code,
            "params_not_allowed"
        );
    }
}

#[test]
fn template_dry_run_requires_agent_and_capture_instance_requires_owner_or_operator() {
    let f = setup("template-dry-authority", false);
    register(&f, &manifest(), "return params;");
    let instance = create(&f, OWNER, json!({"note":"fixed"}), 1, "1h").unwrap();
    assert_eq!(
        dry(
            &f,
            &Caller::Operator,
            json!({"flow_id":"watch","params":{"note":"a"}})
        )
        .unwrap_err()
        .code,
        "not_permitted"
    );
    assert_eq!(
        dry(&f, &agent(OTHER), json!({"flow_id":id(&instance)}))
            .unwrap_err()
            .code,
        "not_permitted"
    );
    for (name, caller, params) in [
        ("watch", agent(OWNER), json!({"note":"a"})),
        (id(&instance), Caller::Operator, Value::Null),
    ] {
        let mut request = json!({"flow_id":name,"mode":"live"});
        if name == "watch" {
            request["params"] = params;
        }
        assert_eq!(dry(&f, &caller, request).unwrap_err().code, "not_permitted");
    }
    let mut ordinary = events_manifest("ordinary");
    ordinary["sinks"][0]["agent"] = json!(OWNER);
    f.module
        .handle(
            &agent(OWNER),
            "flow.install",
            json!({"script":"return 1;","manifest":ordinary.to_string()}),
        )
        .unwrap();
    for values in [json!({}), Value::Null] {
        assert_eq!(
            dry(
                &f,
                &Caller::Operator,
                json!({"flow_id":"ordinary","params":values})
            )
            .unwrap_err()
            .code,
            "params_require_package"
        );
    }
}

#[test]
#[cfg(unix)]
fn template_dry_run_path_and_repo_canonicalization_and_bounds_match_instances() {
    use std::os::unix::fs::symlink;
    let f = setup("template-dry-path-repo", true);
    let inside = f.dir.join("inside");
    let outside = f.dir.join("outside");
    std::fs::create_dir(&inside).unwrap();
    std::fs::create_dir(&outside).unwrap();
    let repo = inside.join("repo");
    std::fs::create_dir_all(repo.join(".git/objects")).unwrap();
    std::fs::create_dir_all(repo.join(".git/refs")).unwrap();
    std::fs::write(repo.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
    symlink(&repo, inside.join("alias")).unwrap();
    symlink(&outside, inside.join("escape")).unwrap();
    let mut m = manifest();
    m["params"] =
        json!({"repo":{"type":"repo","under":[inside]},"path":{"type":"path","under":[inside]}});
    m["git"] = json!({"read":["$params.repo"]});
    m["fs"] = json!({"read":["$params.path"]});
    register(&f, &m, "return params;");
    let values = json!({"repo":inside.join("alias"),"path":inside.join("alias/future")});
    let reply = dry(
        &f,
        &agent(OWNER),
        json!({"flow_id":"watch","params":values,"trigger":{}}),
    )
    .unwrap();
    let canonical = std::fs::canonicalize(repo).unwrap();
    assert_eq!(
        reply["summary"]["runs"][0]["result"],
        json!({"repo":canonical,"path":canonical.join("future")})
    );
    for values in [
        json!({"repo":inside,"path":canonical}),
        json!({"repo":canonical,"path":inside.join("escape/future")}),
    ] {
        let error = dry(
            &f,
            &agent(OWNER),
            json!({"flow_id":"watch","params":values}),
        )
        .unwrap_err();
        assert_eq!(error.code, "param_out_of_bounds");
        assert_eq!(
            error.detail,
            create(&f, OWNER, values, 1, "1h").unwrap_err().detail
        );
    }
}
