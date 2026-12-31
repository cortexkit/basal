//! Runs the shipped repeated reminder through registration, scheduling and a worker.
mod common;

use std::{sync::Arc, time::Duration};

use basal_core::{NoHooks, RunState, card_render, schedule::spec::with_system_zone_for_test};
use basal_host::core_host::{FLOW_DIGEST_REPLACE_KEY_V1, FLOW_INSTANCES_WITHOUT_END_V1};
use basal_host::mock::MockHost;
use basal_host::transport::{Transport, WireError};
use basal_host::{MockCatalog, MockConsent};
use basal_module::{
    caller::Caller, module::Hosts, tool::Context, unconfigured::NoWaitingTransport,
};
use basal_proto::{CallKind, Primitive};
use common::{Fixture, HOUR, Options, T0, agent, fixture};
use cortexkit_role_tool_provider::{CallMode, call::ToolCallRequest};
use serde_json::{Value, json};
use subc_protocol::{BindIdentity, Principal};

const MANIFEST: &str = include_str!("../../../templates/remind-every/manifest.json");
const SCRIPT: &str = include_str!("../../../templates/remind-every/flow.js");
const OWNER: &str = "agent_release";
const AT: &str = "0 */4 * * *";
const SETTINGS: &str = "at (five-field cron with one minute and up to 24 runs a day), note (text, up to 4096 bytes), zone (any canonical IANA time zone, default this computer's time zone)";

struct Coordination;

impl Transport for Coordination {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(json!({"modules":[{
            "module_id":"prefrontal","capabilities":{"provides":[FLOW_INSTANCES_WITHOUT_END_V1]}
        }]}))
    }

    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        NoWaitingTransport.management(module, op, params)
    }

    fn tool(&self, module: &str, name: &str, params: Value, key: &str) -> Result<Value, WireError> {
        NoWaitingTransport.tool(module, name, params, key)
    }
}

fn setup(options: Options) -> (Fixture, MockHost) {
    let catalog = MockCatalog::standard();
    catalog.add_named_agent(OWNER, "Release");
    let mock = MockHost::new();
    mock.provide_core_capability(FLOW_DIGEST_REPLACE_KEY_V1);
    let f = fixture(
        "remind-every",
        Options {
            hosts: Some(Hosts {
                host: Arc::new(mock.clone()),
                catalog: Arc::new(catalog),
                consent: Arc::new(MockConsent::new()),
                transport: Arc::new(Coordination),
                hooks: Arc::new(NoHooks),
            }),
            ..options
        },
    );
    let package = f
        .module
        .handle(
            &Caller::Core,
            "package.register",
            json!({"manifest":MANIFEST,"script":SCRIPT}),
        )
        .unwrap();
    assert_eq!(package["package"], "remind-every");
    assert_eq!(package["version"], 2);
    f.module
        .rt
        .approve_package_fixture("remind-every", 2)
        .unwrap();
    (f, mock)
}

fn instantiate(f: &Fixture, request: Value) -> Value {
    f.module
        .handle(&agent(OWNER), "flow.instantiate", request)
        .unwrap()
}

fn effects(mock: &MockHost) -> Vec<Value> {
    mock.effects()
        .iter()
        .filter(|effect| effect.op == "sink.digest")
        .map(|effect| serde_json::from_str(&effect.args).unwrap())
        .collect()
}

fn finish(f: &Fixture, run_id: &str) {
    f.module.engine.run_until_idle(100).unwrap();
    let run = f.module.rt.run(run_id).unwrap();
    assert_eq!(run.state, RunState::Succeeded, "{run:#?}");
    let calls = f.module.rt.calls(run_id).unwrap();
    assert_eq!(calls.len(), 1, "{calls:#?}");
    assert_eq!(calls[0].kind, CallKind::Primitive(Primitive::SinkDigest));
}

fn assert_wake(write: &Value, note: &str, due: &str) {
    assert_eq!(write["agent"], OWNER);
    assert_eq!(write["action"], "wake");
    assert_eq!(write["replace_key"], "remind-every");
    assert_eq!(write["item"]["title"], "Reminder");
    assert_eq!(write["item"]["body"], note);
    assert_eq!(write["item"]["data"]["observed"]["due"], due);
}

#[test]
fn repeated_reminder_refuses_invalid_settings_with_help() {
    let (f, _) = setup(Options::default());
    for (param, at, zone) in [
        ("at", "0-4 0-4 * * *", "UTC"),
        ("at", "0,30 */4 * * *", "UTC"),
        ("zone", AT, "Mars/Olympus"),
    ] {
        let error = f
            .module
            .handle(
                &agent(OWNER),
                "flow.instantiate",
                json!({"template":"remind-every","params":{"note":"Check the rollout","at":at,"zone":zone}}),
            )
            .unwrap_err();
        assert_eq!(error.code, "param_out_of_bounds");
        assert_eq!(
            error.message,
            format!(
                "parameter `{param}` does not meet the bounds for remind-every. remind-every takes: {SETTINGS}. Parameters without a default are required."
            )
        );
        assert_eq!(error.detail.unwrap()["param"], param);
    }
    instantiate(
        &f,
        json!({"template":"remind-every","params":{"note":"Hourly","at":"0 * * * *","zone":"UTC"}}),
    );
}

#[test]
fn repeated_reminder_wakes_on_time_and_catches_up_once_after_downtime() {
    let (f, mock) = setup(Options::with_worker());
    let note = "Check the rollout";
    let copy = with_system_zone_for_test(Some("UTC"), || {
        instantiate(
            &f,
            json!({"template":"remind-every","params":{"note":note,"at":AT}}),
        )
    });
    assert_eq!(copy["params"]["zone"], "UTC");
    assert_eq!(copy.get("expires_at"), Some(&Value::Null));
    assert_eq!(copy["next_fire_at_ms"], T0 + 4 * HOUR);

    let scheduler = f.module.rt.scheduler().unwrap();
    f.clock.set(T0 + 4 * HOUR - 1);
    assert!(scheduler.tick().unwrap().new_runs().is_empty());
    assert!(effects(&mock).is_empty());

    for (index, (now, due)) in [
        (T0 + 4 * HOUR, "2026-05-01T04:00:00Z"),
        (T0 + 8 * HOUR, "2026-05-01T08:00:00Z"),
        (T0 + 20 * HOUR + 10 * 60_000, "2026-05-01T20:00:00Z"),
        (T0 + 24 * HOUR, "2026-05-02T00:00:00Z"),
    ]
    .into_iter()
    .enumerate()
    {
        f.clock.set(now);
        let tick = scheduler.tick().unwrap();
        let runs = tick.new_runs();
        assert_eq!(runs.len(), 1, "{tick:#?}");
        assert_eq!(tick.admitted[0].flow_id, copy["flow_id"]);
        finish(&f, runs[0]);
        let writes = effects(&mock);
        assert_eq!(writes.len(), index + 1);
        assert_wake(&writes[index], note, due);
        assert!(scheduler.tick().unwrap().new_runs().is_empty());
        let live = f.module.rt.live_instances().unwrap();
        assert_eq!(live["instances"][0]["flow_id"], copy["flow_id"]);
        assert_eq!(live["instances"][0].get("expires_at"), Some(&Value::Null));
    }
}

#[test]
fn repeated_reminders_with_different_notes_run_and_list_side_by_side() {
    let (f, mock) = setup(Options::with_worker());
    let first = instantiate(
        &f,
        json!({"template":"remind-every","params":{"note":"Check the rollout","at":AT,"zone":"UTC"}}),
    );
    let second = instantiate(
        &f,
        json!({"template":"remind-every","params":{"note":"Review the metrics","at":AT,"zone":"UTC"},"expires_in":"2d"}),
    );
    assert_ne!(first["flow_id"], second["flow_id"]);
    assert_eq!(second["expires_at"], T0 + 48 * HOUR);

    let context = Context {
        call_mode: CallMode::Classic,
        consumer_capabilities: None,
        bind_identity: BindIdentity::new("agent-harness", "agent-session"),
        principal: Principal::Reserved {
            module_id: "broca".into(),
        },
        scope: Some(
            serde_json::from_value(json!({
                "owner":{"kind":"reserved","module_id":"prefrontal"},
                "ref":"agent-scope","scope_epoch":7,"kind":"head",
                "attributes":{"agent_id":OWNER},"owner_authorized":true,
            }))
            .unwrap(),
        ),
    };
    let list = |arguments: Value| {
        let request = ToolCallRequest::new("flow", arguments);
        let reply = f
            .module
            .handle_tool(&context, request, Duration::ZERO)
            .unwrap();
        reply["content"][0]["text"].as_str().unwrap().to_owned()
    };
    assert_eq!(
        list(json!({"action":"list","flow_ids":["remind-every"]})),
        format!(
            "Repeated reminder (remind-every): Wakes a Fonso again and again at set times with its own note. That can be every four hours or each morning, for example. It goes on until it is stopped or reaches an end date. \
             Params: {SETTINGS}. expires_in: omit it for no end, or give a duration."
        )
    );
    let listing = list(json!({"action":"list","flow_ids":[first["flow_id"], second["flow_id"]]}));
    for (copy, note) in [
        (&first, "Check the rollout"),
        (&second, "Review the metrics"),
    ] {
        let id = copy["flow_id"].as_str().unwrap();
        let named = format!("Remind Release again and again: {note} ({id}): on, next run ");
        assert!(
            listing.lines().any(|line| line.starts_with(&named)),
            "{listing}"
        );
    }

    f.clock.set(T0 + 4 * HOUR);
    let tick = f.module.rt.scheduler().unwrap().tick().unwrap();
    let runs = tick.new_runs();
    assert_eq!(runs.len(), 2, "{tick:#?}");
    for run in runs {
        finish(&f, run);
    }
    let mut writes = effects(&mock);
    writes.sort_by_key(|write| write["item"]["body"].as_str().unwrap().to_owned());
    assert_eq!(writes.len(), 2);
    assert_wake(&writes[0], "Check the rollout", "2026-05-01T04:00:00Z");
    assert_wake(&writes[1], "Review the metrics", "2026-05-01T04:00:00Z");
}

#[test]
fn repeated_reminder_approval_card_explains_the_schedule_and_limits() {
    let card = card_render::catalog_install_section(
        card_render::Version {
            manifest_json: MANIFEST,
            script: SCRIPT,
        },
        card_render::History::default(),
        &[],
    )
    .unwrap();
    for text in [
        "Install “Repeated reminder”?",
        "Runs: on a schedule each Fonso sets",
        "Setting: at: Up to 24 runs a day",
        "Setting: note: Text up to 4096 bytes",
        "Setting: zone: Any time zone, default this computer's time zone",
        "Copies per Fonso: At most 20",
        "How long a copy lives: Until stopped",
        "Can read: Nothing",
        "Can change: Nothing",
    ] {
        assert!(
            card.lines().any(|line| line == text),
            "missing {text}:\n{card}"
        );
    }
    assert!(
        card.lines().any(|line| {
            line.starts_with("What it does: Wakes this Fonso with its own note")
                && line.contains("It reads nothing and changes nothing on any board or repository.")
        }),
        "{card}"
    );
}
