use super::{STREAM, Server, bind, common, pull, runtime_with_catalog};
use basal_core::Runtime;
use basal_module::{caller::Caller, events::publish_outbox};
use cortexkit_bus_trait::{ContentDigest, Stream};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const OWNER: &str = "agent_47120287c700722b";

fn lifecycle_schema(name: &str) -> Value {
    let event = basal_module::manifest::manifest()
        .events
        .unwrap()
        .into_iter()
        .find(|event| event.name == name && event.version == 1)
        .unwrap();
    event
        .body_schema
        .expect("published event declares a schema")
}

fn assert_declared_body_matches(name: &str, body: &str) {
    let schema = lifecycle_schema(name);
    let validator = basal_core::codemode::catalog::compile_input_schema(&schema).unwrap();
    validator
        .validate(&serde_json::from_str(body).unwrap())
        .unwrap_or_else(|error| panic!("{name} v1 body: {error}"));
}

fn register(rt: &Runtime, schedule: Option<Value>, script: &str) {
    let mut m = common::events_manifest("watch");
    m["params"] = json!({"note":{"type":"string","max_bytes":4096}});
    m["template"] = json!({"max_per_agent":4,"max_lifetime":"1d"});
    m["sinks"][0]["agent"] = json!("$self");
    if let Some(schedule) = schedule {
        m["params"]["time"] = json!({"type":"timestamp","max_ahead":"1h"});
        m["trigger"] = json!({"schedule":schedule});
    }
    rt.register_approved_package_fixture(script, &m.to_string())
        .unwrap();
}
fn create(rt: &Runtime, values: Value, lifetime: &str) -> String {
    rt.instantiate("watch", 1, OWNER, &values, lifetime)
        .unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .into()
}
fn runtime(path: &std::path::Path) -> Runtime {
    let catalog = basal_host::MockCatalog::standard();
    catalog.add_named_agent(OWNER, "Owner");
    runtime_with_catalog(path, catalog)
}

#[tokio::test]
async fn committed_outbox_survives_crash_before_publish() {
    let server = Server::start().await;
    let path = server.dir.join("outbox.db");
    let rt = runtime(&path);
    register(&rt, None, "return 1;");
    let id = create(&rt, json!({"note":"durable"}), "1h");
    assert_eq!(rt.pending_template_events(32).unwrap().len(), 1);
    drop(rt);
    let rt = runtime(&path);
    assert_eq!(rt.live_instances().unwrap()["instances"][0]["flow_id"], id);
    assert_eq!(
        publish_outbox(&rt, &server.bus, "account").await.unwrap(),
        4
    );
    assert!(rt.pending_template_events(32).unwrap().is_empty());
    let consumer = bind(&server.bus, STREAM).await.unwrap();
    let messages = pull(&consumer).await.unwrap();
    assert_eq!(messages.len(), 4);
    assert_eq!(
        messages[0]
            .headers
            .as_ref()
            .unwrap()
            .get_last("Nats-Msg-Id")
            .unwrap()
            .as_str(),
        format!("{id}:1000")
    );
}

#[tokio::test]
async fn duplicate_publish_receipt_settles_outbox_after_ack_crash() {
    let server = Server::start().await;
    let path = server.dir.join("duplicate.db");
    let rt = runtime(&path);
    register(&rt, None, "return 1;");
    create(&rt, json!({"note":"duplicate"}), "1h");
    let event = rt.pending_template_events(32).unwrap().pop().unwrap();
    let subject = format!("ck.account.event.basal.{}.v1", event.event_name);
    let receipt = server
        .bus
        .stream(STREAM)
        .publish(
            &subject,
            &event.event_key(),
            ContentDigest::of_bytes(event.body.as_bytes()),
            Default::default(),
        )
        .await
        .unwrap();
    assert!(!receipt.duplicate());
    // The server acknowledged, but a crash prevented the local published mark.
    drop(rt);
    let rt = runtime(&path);
    assert_eq!(
        publish_outbox(&rt, &server.bus, "account").await.unwrap(),
        4
    );
    assert!(rt.pending_template_events(32).unwrap().is_empty());
    let stream = async_nats::jetstream::new(server.bus.client())
        .get_stream(STREAM)
        .await
        .unwrap();
    assert_eq!(stream.cached_info().state.messages, 4);
    assert_eq!(
        rt.claim_check_event_body(&event.event_name, &event.event_key())
            .unwrap()
            .unwrap()["published_at"],
        1000
    );
}

#[tokio::test]
async fn rescheduled_outbox_survives_fire_commit_and_publish_ack_crashes() {
    for after_ack in [false, true] {
        let server = Server::start().await;
        let path = server.dir.join("rescheduled.db");
        let rt = runtime(&path);
        let mut m = common::events_manifest("watch");
        m["params"] = json!({"note":{"type":"string","max_bytes":4096}});
        m["template"] = json!({"max_per_agent":4,"max_lifetime":"1d"});
        m["sinks"] = json!([{"kind":"wait"}]);
        m["trigger"] = json!({"schedule":{"interval":"1m"}});
        rt.register_approved_package_fixture("return 1;", &m.to_string())
            .unwrap();
        let id = create(&rt, json!({"note":"rescheduled"}), "1h");
        assert_eq!(
            publish_outbox(&rt, &server.bus, "account").await.unwrap(),
            4
        );
        rt.config().clock.set(61_000);
        assert_eq!(rt.scheduler().unwrap().tick().unwrap().planned.len(), 1);
        let pending = rt.pending_template_events(32).unwrap();
        assert_eq!(pending.len(), 1);
        let event = &pending[0];
        assert_eq!(event.event_name, "flow_instance_rescheduled");
        assert_eq!(event.seq, 61_000);
        assert_eq!(
            serde_json::from_str::<Value>(&event.body).unwrap()["next_fire_at_ms"],
            121_000
        );
        if after_ack {
            let receipt = server
                .bus
                .stream(STREAM)
                .publish(
                    "ck.account.event.basal.flow_instance_rescheduled.v1",
                    &event.event_key(),
                    ContentDigest::of_bytes(event.body.as_bytes()),
                    Default::default(),
                )
                .await
                .unwrap();
            assert!(!receipt.duplicate());
        }
        // Reopen after the fire commit, optionally also after a bus receipt
        // whose local published mark was lost.
        drop(rt);
        let rt = runtime(&path);
        rt.config().clock.set(61_000);
        assert!(rt.scheduler().unwrap().tick().unwrap().planned.is_empty());
        let recovered = rt.pending_template_events(32).unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].event_key(), format!("{id}:61000"));
        assert_eq!(recovered[0].body, event.body);
        assert_eq!(
            publish_outbox(&rt, &server.bus, "account").await.unwrap(),
            1
        );
        assert_eq!(
            publish_outbox(&rt, &server.bus, "account").await.unwrap(),
            0
        );
        assert!(rt.pending_template_events(32).unwrap().is_empty());
        let stream = async_nats::jetstream::new(server.bus.client())
            .get_stream(STREAM)
            .await
            .unwrap();
        assert_eq!(stream.cached_info().state.messages, 5);
        let stored = rt
            .claim_check_event_body(&event.event_name, &event.event_key())
            .unwrap()
            .unwrap();
        assert_eq!(stored["body"], event.body);
        assert_declared_body_matches(&event.event_name, stored["body"].as_str().unwrap());
        assert_eq!(
            stored["digest"],
            format!("{:x}", Sha256::digest(&event.body))
        );
        assert_eq!(stored["published_at"], 61_000);
    }
}

#[tokio::test]
async fn unavailable_bus_retries_with_durable_backoff_and_loses_nothing() {
    let server = Server::start().await;
    let path = server.dir.join("retry.db");
    let rt = runtime(&path);
    register(&rt, None, "return 1;");
    let id = create(&rt, json!({"note":"retry"}), "1h");
    let js = async_nats::jetstream::new(server.bus.client());
    js.delete_stream(STREAM).await.unwrap();
    assert!(publish_outbox(&rt, &server.bus, "account").await.is_err());
    assert!(rt.pending_template_events(32).unwrap().is_empty());
    drop(rt);
    let rt = runtime(&path);
    rt.config().clock.set(1249);
    assert!(rt.pending_template_events(32).unwrap().is_empty());
    rt.config().clock.set(1250);
    assert_eq!(
        rt.pending_template_events(32).unwrap()[0].event_key(),
        format!("{id}:1000")
    );
    assert!(publish_outbox(&rt, &server.bus, "account").await.is_err());
    rt.config().clock.set(1749);
    assert!(rt.pending_template_events(32).unwrap().is_empty());
    rt.config().clock.set(1750);
    // A fresh name in memory: on Windows the server can't recreate a file
    // store under the name it just deleted (JetStream error 10049).
    js.create_stream(async_nats::jetstream::stream::Config {
        name: format!("{STREAM}_RESTORED"),
        subjects: vec!["ck.account.event.>".into()],
        storage: async_nats::jetstream::stream::StorageType::Memory,
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(
        publish_outbox(&rt, &server.bus, "account").await.unwrap(),
        4
    );
    assert!(rt.pending_template_events(32).unwrap().is_empty());
}

#[tokio::test]
async fn malformed_lifecycle_body_advances_its_durable_retry() {
    let server = Server::start().await;
    let rt = runtime(&server.dir.join("malformed-lifecycle.db"));
    register(&rt, None, "return 1;");
    let id = create(&rt, json!({"note":"malformed"}), "1h");
    // SQLite accepts this JSON, but serde's nesting limit rejects it. The
    // malformed fixture therefore keeps the table's JSON constraint enabled.
    let body = format!("{}{}", "[".repeat(200), "]".repeat(200));
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE template_event_outbox SET body=?1 WHERE flow_id=?2",
                rusqlite::params![body, id],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(publish_outbox(&rt, &server.bus, "account").await.is_err());
    assert!(rt.pending_template_events(32).unwrap().is_empty());
    let retry: (i64, u32) = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT retry_at,attempts FROM template_event_outbox WHERE flow_id=?1",
                [&id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap();
    assert_eq!(retry, (1250, 1));
    rt.config().clock.set(1250);
    assert!(publish_outbox(&rt, &server.bus, "account").await.is_err());
    let retry: (i64, u32) = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT retry_at,attempts FROM template_event_outbox WHERE flow_id=?1",
                [&id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap();
    assert_eq!(retry, (1750, 2));
}

#[tokio::test]
async fn self_end_and_one_shot_publish_ended() {
    let server = Server::start().await;
    let f = common::fixture("lifecycle-self-end", common::Options::with_worker());
    f.catalog.add_named_agent(OWNER, "Owner");
    register(&f.module.rt, None, "await instance.end(); return true;");
    let id = create(&f.module.rt, json!({"note":"self-end"}), "1h");
    f.module
        .rt
        .admit_trigger(&id, "fire", basal_proto::JsonText::null())
        .unwrap();
    f.module.engine.run_until_idle(100).unwrap();
    assert!(
        f.module.rt.live_instances().unwrap()["instances"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        publish_outbox(&f.module.rt, &server.bus, "account")
            .await
            .unwrap(),
        5
    );
    let g = common::fixture("lifecycle-one-shot", common::Options::with_worker());
    g.catalog.add_named_agent(OWNER, "Owner");
    register(
        &g.module.rt,
        Some(json!({"at":"$params.time"})),
        "throw new Error('one-shot failed');",
    );
    let one_shot = create(
        &g.module.rt,
        json!({"note":"one-shot","time":"2026-05-01T00:00:01Z"}),
        "1h",
    );
    g.clock.set(common::T0 + 1000);
    g.module.engine.run_until_idle(100).unwrap();
    assert!(
        g.module.rt.live_instances().unwrap()["instances"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        publish_outbox(&g.module.rt, &server.bus, "account")
            .await
            .unwrap(),
        6
    );
    let messages = pull(&bind(&server.bus, STREAM).await.unwrap())
        .await
        .unwrap();
    let failures = messages
        .iter()
        .filter(|m| m.subject.ends_with(".flow_owner_notice.v1"))
        .map(|m| serde_json::from_slice::<Value>(&m.payload).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0]["flow_id"], one_shot);
    assert_eq!(failures[0]["kind"], "failing");
    let ended = messages
        .iter()
        .filter(|m| m.subject.ends_with(".flow_instance_ended.v1"))
        .collect::<Vec<_>>();
    assert_eq!(ended.len(), 2);
    for message in ended {
        let seq = message.headers.as_ref().unwrap().get_last("seq").unwrap();
        // The instance was created at T0 and took that as its first number.
        assert!(seq.as_str().parse::<i64>().unwrap() > common::T0);
    }
}

#[tokio::test]
async fn captured_lifecycle_notices_bodies_and_snapshot_match_vectors() {
    let server = Server::start().await;
    let f = common::fixture("lifecycle-vectors", common::Options::default());
    f.catalog.add_named_agent(OWNER, "Owner");
    register(&f.module.rt, None, "return 1;");
    let id = create(&f.module.rt, json!({"note":"watch Δ"}), "1m");
    create(&f.module.rt, json!({"note":"watch Δ"}), "2m");
    f.clock.set(common::T0 + 120_000);
    f.module.rt.scheduler().unwrap().tick().unwrap();
    let live_request = json!({});
    let live_reply = f
        .module
        .handle(&Caller::Core, "flow.instance.live", live_request.clone())
        .unwrap();
    assert_eq!(
        live_reply["instances"][0]["params"],
        json!({"note":"watch Δ"})
    );
    f.module.rt.end_instance(&id).unwrap();
    assert_eq!(
        publish_outbox(&f.module.rt, &server.bus, "account")
            .await
            .unwrap(),
        7
    );
    let consumer = bind(&server.bus, STREAM).await.unwrap();
    let messages = pull(&consumer).await.unwrap();
    assert_eq!(messages.len(), 7);
    assert_eq!(
        messages
            .iter()
            .filter(|m| m.subject.ends_with(".attribution_fact.v1"))
            .count(),
        1
    );
    assert_eq!(
        messages
            .iter()
            .filter(|m| m.subject.ends_with(".flow_version_changed.v1"))
            .count(),
        2
    );
    let captures = capture_lifecycle(&f.module, messages).await;
    let capture = json!({"events":captures,"live":{"request":live_request.to_string(),"reply":live_reply.to_string()}});
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/templates/lifecycle.json");
    let bytes = format!("{}\n", serde_json::to_string_pretty(&capture).unwrap());
    if std::env::var_os("BASAL_WRITE_VECTORS").is_some() {
        std::fs::write(&path, &bytes).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), bytes);
}

async fn capture_lifecycle(
    module: &basal_module::module::Module,
    messages: Vec<async_nats::jetstream::Message>,
) -> Vec<Value> {
    let mut captures = Vec::new();
    for message in messages.into_iter().filter(|m| {
        m.subject
            .as_str()
            .starts_with("ck.account.event.basal.flow_instance_")
    }) {
        assert!(message.payload.is_empty());
        let notice = basal_module::events::decode(&message, module.rt.catalog()).unwrap();
        let event_name = message.subject.split('.').nth(4).unwrap();
        let request = json!({"event_key":notice.event_key,"event_name":event_name});
        let reply = module
            .handle(&Caller::Core, "events_get", request.clone())
            .unwrap();
        let mut versioned = request.clone();
        versioned["version"] = json!(1);
        assert_eq!(
            module
                .handle(&Caller::Core, "events_get", versioned.clone())
                .unwrap(),
            reply
        );
        versioned["version"] = json!(2);
        assert_eq!(
            module
                .handle(&Caller::Core, "events_get", versioned)
                .unwrap_err()
                .code,
            "event_not_visible"
        );
        assert_eq!(notice.digest, reply["digest"].as_str().unwrap());
        let body = reply["body"].as_str().unwrap();
        assert_declared_body_matches(event_name, body);
        assert_eq!(
            notice.digest,
            ContentDigest::of_bytes(body.as_bytes()).to_string()
        );
        let headers = message
            .headers
            .as_ref()
            .unwrap()
            .iter()
            .map(|(name, values)| (name.to_string(), values.last().unwrap().to_string()))
            .collect::<std::collections::BTreeMap<_, _>>();
        captures.push(json!({"subject":message.subject.as_str(),"headers":headers,"payload":"","events_get_request":request.to_string(),"events_get_reply":reply.to_string()}));
        message.double_ack().await.unwrap();
    }
    captures
}

#[tokio::test]
async fn ongoing_lifecycle_notices_bodies_and_snapshot_match_vectors() {
    use basal_core::{packages::InstanceMaker, templates::InstanceLifetimeRequest};
    use std::collections::{BTreeMap, BTreeSet};

    let server = Server::start().await;
    let f = common::fixture("ongoing-lifecycle-vectors", common::Options::default());
    f.catalog.add_named_agent(OWNER, "Owner");
    let mut manifest = json!({
        "id":"watch","version":1,"purpose":"Test ongoing lifecycle",
        "explanation":"An ongoing copy records its next fire but never an expiry.",
        "trigger":{"schedule":{"interval":"1m"}},
        "sinks":[{"kind":"wait"}],
        "params":{"note":{"type":"string","max_bytes":100}},
        "template":{"max_per_agent":4,"max_lifetime":"until_stopped"},
    });
    let register = |manifest: &Value| {
        f.module
            .rt
            .register_approved_package_fixture("return 1;", &manifest.to_string())
            .unwrap();
    };
    register(&manifest);
    let ongoing = |version| {
        f.module
            .rt
            .instantiate_selected_with_lifetime(
                "watch",
                Some(version),
                OWNER,
                &json!({"note":"ongoing"}),
                InstanceLifetimeRequest::Omitted {
                    without_end_capability: Some(true),
                },
                InstanceMaker::Agent { agent_id: OWNER },
            )
            .unwrap()
            .0
    };
    let created = ongoing(1);
    let ongoing_id = created["flow_id"].as_str().unwrap();
    manifest["version"] = json!(2);
    manifest["changes"] = json!("Update the running version without changing the lifetime.");
    register(&manifest);
    assert_eq!(ongoing(2)["flow_id"], ongoing_id);
    let dated_id = create(&f.module.rt, json!({"note":"dated"}), "1m");
    f.clock.advance(60_000);
    f.module.rt.scheduler().unwrap().tick().unwrap();
    let live_request = json!({});
    let live_reply = f
        .module
        .handle(&Caller::Core, "flow.instance.live", live_request.clone())
        .unwrap();
    let instances = live_reply["instances"].as_array().unwrap();
    assert_eq!(instances.len(), 2);
    for (id, end) in [
        (ongoing_id, Value::Null),
        (dated_id.as_str(), json!(common::T0 + 60_000)),
    ] {
        let row = instances.iter().find(|row| row["flow_id"] == id).unwrap();
        assert_eq!(row.get("expires_at"), Some(&end));
    }
    f.module.rt.end_instance(ongoing_id).unwrap();

    let stored: BTreeMap<_, _> = f
        .module
        .rt
        .pending_template_events(20)
        .unwrap()
        .into_iter()
        .map(|event| (event.event_key(), event.body))
        .collect();
    assert_eq!(stored.len(), 6);
    publish_outbox(&f.module.rt, &server.bus, "account")
        .await
        .unwrap();
    let messages = pull(&bind(&server.bus, STREAM).await.unwrap())
        .await
        .unwrap();
    let captures = capture_lifecycle(&f.module, messages).await;
    assert_eq!(captures.len(), stored.len());
    let mut ongoing_events = BTreeSet::new();
    let mut dated_events = BTreeSet::new();
    for capture in &captures {
        let request: Value =
            serde_json::from_str(capture["events_get_request"].as_str().unwrap()).unwrap();
        let reply: Value =
            serde_json::from_str(capture["events_get_reply"].as_str().unwrap()).unwrap();
        let name = request["event_name"].as_str().unwrap();
        let original = &stored[request["event_key"].as_str().unwrap()];
        assert_eq!(reply["body"], original.as_str());
        let mut body: Value = serde_json::from_str(original).unwrap();
        if body["flow_id"] == ongoing_id {
            assert_eq!(body.get("expires_at"), Some(&Value::Null), "{name}");
            assert!(ongoing_events.insert(name.to_owned()), "{name}");
        } else {
            assert_eq!(body["flow_id"], dated_id);
            assert_eq!(body["expires_at"], common::T0 + 60_000);
            assert!(dated_events.insert(name.to_owned()), "{name}");
        }

        let validator =
            basal_core::codemode::catalog::compile_input_schema(&lifecycle_schema(name)).unwrap();
        body["expires_at"] = json!(common::T0);
        assert!(
            validator.is_valid(&body),
            "{name} must still accept dated copies"
        );
        body["expires_at"] = Value::Null;
        assert_eq!(
            validator.is_valid(&body),
            name != "flow_instance_expired",
            "{name}"
        );
        body["expires_at"] = json!("forever");
        assert!(!validator.is_valid(&body), "{name}");
        body.as_object_mut().unwrap().remove("expires_at");
        assert!(!validator.is_valid(&body), "{name} must require expires_at");
    }
    assert_eq!(
        ongoing_events,
        [
            "flow_instance_created",
            "flow_instance_ended",
            "flow_instance_extended",
            "flow_instance_rescheduled"
        ]
        .map(str::to_owned)
        .into()
    );
    assert_eq!(
        dated_events,
        ["flow_instance_created", "flow_instance_expired"]
            .map(str::to_owned)
            .into()
    );

    let capture = json!({"events":captures,"live":{"request":live_request.to_string(),"reply":live_reply.to_string()}});
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/template-instance-ongoing-v1-pretag/lifecycle.json");
    let bytes = format!("{}\n", serde_json::to_string_pretty(&capture).unwrap());
    if std::env::var_os("BASAL_WRITE_VECTORS").is_some() {
        std::fs::write(&path, &bytes).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), bytes);
}

#[test]
fn body_lookup_hides_unknown_keys_and_non_core_callers_identically() {
    let f = common::fixture("lifecycle-body-auth", common::Options::default());
    f.catalog.add_named_agent(OWNER, "Owner");
    register(&f.module.rt, None, "return 1;");
    let id = create(&f.module.rt, json!({"note":"private"}), "1h");
    let request =
        json!({"event_key":format!("{id}:{}", common::T0),"event_name":"flow_instance_created"});
    let unknown = f
        .module
        .handle(
            &Caller::Core,
            "events_get",
            json!({"event_key":"unknown:1","event_name":"flow_instance_created"}),
        )
        .unwrap_err();
    assert_eq!(unknown.code, "event_not_visible");
    assert_eq!(unknown.message, "event not visible");
    for caller in [
        Caller::Operator,
        Caller::Local,
        common::agent(OWNER),
        Caller::Other("module".into()),
    ] {
        assert_eq!(
            f.module
                .handle(&caller, "events_get", request.clone())
                .unwrap_err(),
            unknown
        );
        assert_eq!(
            f.module
                .handle(
                    &caller,
                    "events_get",
                    json!({"event_key":format!("{id}:{}", common::T0),"event_name":"flow_instance_ended"})
                )
                .unwrap_err(),
            unknown
        );
    }
    let reply = f
        .module
        .handle(&Caller::Core, "events_get", request)
        .unwrap();
    assert_eq!(reply["published_at"], Value::Null);
    assert_eq!(
        serde_json::from_str::<Value>(reply["body"].as_str().unwrap()).unwrap()["agent_id"],
        OWNER
    );
}

#[test]
fn core_body_lookup_hides_wrong_event_name_like_unknown_key() {
    let f = common::fixture("lifecycle-event-name", common::Options::default());
    f.catalog.add_named_agent(OWNER, "Owner");
    register(&f.module.rt, None, "return 1;");
    let id = create(&f.module.rt, json!({"note":"name check"}), "1h");
    let error = f
        .module
        .handle(
            &Caller::Core,
            "events_get",
            json!({"event_key":format!("{id}:{}", common::T0),"event_name":"flow_instance_ended"}),
        )
        .unwrap_err();
    let unknown = f
        .module
        .handle(
            &Caller::Core,
            "events_get",
            json!({"event_key":"no-such-instance:1","event_name":"flow_instance_ended"}),
        )
        .unwrap_err();
    assert_eq!(unknown.code, "event_not_visible");
    assert_eq!(
        error, unknown,
        "the wrong name must not reveal that a key exists"
    );
}

#[tokio::test]
async fn body_retention_starts_at_ack_and_never_prunes_unpublished_rows() {
    let server = Server::start().await;
    let rt = runtime(&server.dir.join("retention.db"));
    register(&rt, None, "return 1;");
    let id = create(&rt, json!({"note":"retained"}), "1h");
    let event_key = format!("{id}:1000");
    let body = || {
        rt.claim_check_event_body("flow_instance_created", &event_key)
            .unwrap()
    };
    rt.config()
        .clock
        .set(1000 + basal_core::template_events::BODY_RETENTION_MS + 1);
    rt.scheduler().unwrap().tick().unwrap();
    assert!(body().is_some());
    assert_eq!(
        publish_outbox(&rt, &server.bus, "account").await.unwrap(),
        5
    );
    let published = rt.config().clock.now_ms();
    rt.config()
        .clock
        .set(published + basal_core::template_events::BODY_RETENTION_MS);
    rt.scheduler().unwrap().tick().unwrap();
    assert!(body().is_some());
    rt.config()
        .clock
        .set(published + basal_core::template_events::BODY_RETENTION_MS + 1);
    rt.scheduler().unwrap().tick().unwrap();
    assert!(body().is_none());
}

#[test]
fn manifest_declares_all_lifecycle_events_and_query_operations() {
    let m = serde_json::to_value(basal_module::manifest::manifest()).unwrap();
    let events = m["events"].as_array().unwrap();
    assert_eq!(events.len(), 7);
    for name in [
        "flow_instance_created",
        "flow_instance_extended",
        "flow_instance_ended",
        "flow_instance_expired",
        "flow_instance_rescheduled",
    ] {
        let event = events.iter().find(|e| e["name"] == name).unwrap();
        assert_eq!(event["version"], 1);
        assert_eq!(event["headers"], json!(["flow_id", "agent", "seq"]));
    }
    let version_changed = events
        .iter()
        .find(|e| e["name"] == "flow_version_changed")
        .unwrap();
    assert_eq!(version_changed["version"], 1);
    assert_eq!(version_changed["headers"], json!(["flow_id", "seq"]));
    let copy_changed = events
        .iter()
        .find(|e| e["name"] == "flow_copy_changed")
        .unwrap();
    assert_eq!(copy_changed["version"], 1);
    for name in [
        "events_get",
        "flow.instance.live",
        "flow.revoked_install_ids",
    ] {
        let op = basal_module::manifest::OPERATIONS
            .iter()
            .find(|op| op.0 == name)
            .unwrap();
        assert_eq!(
            op.1,
            subc_protocol::manifest::ManagementOperationKind::Query
        );
    }
}

mod version_events {
    use super::*;
    use basal_core::install::{self, InstallRequest};
    use rusqlite::params;

    const EVENT: &str = "flow_version_changed";
    const SUBJECT: &str = "ck.account.event.basal.flow_version_changed.v1";
    const REFILL: &str = "flow.revoked_install_ids";

    fn install_flow(rt: &Runtime, id: &str, version: u32, install_id: &str) -> [u8; 32] {
        let mut manifest = common::events_manifest(id);
        manifest["version"] = json!(version);
        if version > 1 {
            manifest["changes"] = json!("Update the flow.");
        }
        let installed = rt
            .install(&InstallRequest {
                script: "return 1;".into(),
                manifest: manifest.to_string(),
                author: "operator".into(),
                loop_override: false,
            })
            .unwrap();
        rt.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE installs SET install_id=?3 WHERE flow_id=?1 AND version=?2",
                    params![id, version, install_id],
                )?;
                Ok(())
            })
            .unwrap();
        installed.code_hash
    }

    fn revoke(rt: &Runtime, flow_id: &str, version: u32) -> bool {
        rt.store()
            .write(|tx| {
                install::revoke(tx, flow_id, version, "operator", rt.config().clock.now_ms())
            })
            .unwrap()
    }

    fn pending(rt: &Runtime) -> Vec<Value> {
        rt.pending_version_events(32)
            .unwrap()
            .into_iter()
            .map(|e| serde_json::from_str(&e.body).unwrap())
            .collect()
    }

    #[test]
    fn approval_and_first_revoke_are_atomic_and_supersession_is_silent() {
        let f = common::fixture("version-events-atomic", common::Options::default());
        let rt = &f.module.rt;
        let ready = || {
            use std::{
                future::Future,
                task::{Context, Waker},
            };
            std::pin::pin!(rt.store().overview_changes().outbox_changed())
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        };
        let sql = |text| rt.store().write(|tx| Ok(tx.execute_batch(text)?)).unwrap();
        let v1 = install_flow(rt, "daily", 1, "day-one");
        sql(
            "CREATE TRIGGER reject_version_event BEFORE INSERT ON flow_version_event_outbox
             BEGIN SELECT RAISE(ABORT, 'forced outbox failure'); END;",
        );
        assert!(!ready());
        assert!(
            rt.approve("daily", 1, &v1, "operator-card")
                .unwrap_err()
                .to_string()
                .contains("forced outbox failure")
        );
        assert!(!ready());
        assert!(
            rt.flow("daily")
                .unwrap()
                .unwrap()
                .approved_version
                .is_none()
        );
        assert!(pending(rt).is_empty());
        sql("DROP TRIGGER reject_version_event");
        rt.approve("daily", 1, &v1, "operator-card").unwrap();
        assert!(
            ready(),
            "a committed version event wakes the publisher without polling"
        );
        rt.approve("daily", 1, &v1, "operator-card").unwrap();
        let v2 = install_flow(rt, "daily", 2, "day-two");
        rt.approve("daily", 2, &v2, "operator-card").unwrap();
        assert_eq!(
            pending(rt)
                .iter()
                .map(|e| (e["version"].as_u64(), e["state"].as_str()))
                .collect::<Vec<_>>(),
            [(Some(1), Some("active")), (Some(2), Some("active"))]
        );
        sql(
            "CREATE TRIGGER reject_version_event BEFORE INSERT ON flow_version_event_outbox
             BEGIN SELECT RAISE(ABORT, 'forced outbox failure'); END;",
        );
        assert!(
            rt.store()
                .write(|tx| install::revoke(tx, "daily", 1, "operator", common::T0))
                .is_err()
        );
        assert!(
            rt.store()
                .read(|c| install::revocation(c, "daily", 1))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            rt.revoked_install_ids(None, 1).unwrap(),
            json!({"install_ids":[],"next":null})
        );
        sql("DROP TRIGGER reject_version_event");
        assert!(revoke(rt, "daily", 1));
        assert!(!revoke(rt, "daily", 1));
        let events = pending(rt);
        assert_eq!(events.len(), 3);
        assert_eq!(events[2]["seq"], 2);
        assert_eq!(events[2]["state"], "revoked");
        assert_eq!(events[2]["install_id"], "day-one");
    }

    #[test]
    fn parent_revoke_lists_held_instances_after_the_parent() {
        let f = common::fixture("version-events-template", common::Options::default());
        f.catalog.add_named_agent(OWNER, "Owner");
        let rt = &f.module.rt;
        let mut manifest = common::events_manifest("watch");
        manifest["params"] = json!({"note":{"type":"string","max_bytes":4096}});
        manifest["template"] = json!({"max_per_agent":4,"max_lifetime":"1d"});
        manifest["sinks"][0]["agent"] = json!("$self");
        rt.register_package("return 1;", &manifest.to_string())
            .unwrap();
        rt.seed_legacy_package_catalog(
            "watch",
            1,
            "watch-install",
            &json!({"name":"@example/watch","version":"1.0.0","abilities":[]}),
        )
        .unwrap();
        rt.approve_package_fixture("watch", 1).unwrap();
        let events = pending(rt);
        assert_eq!(
            events.len(),
            1,
            "approval without instances emits only the parent"
        );
        assert_eq!(events[0]["kind"], "package");
        assert_eq!(events[0]["install_id"], "watch-install");
        let a = create(rt, json!({"note":"a"}), "1h");
        let b = create(rt, json!({"note":"b"}), "1h");
        let events = pending(rt);
        assert_eq!(events.len(), 3);
        for (event, id) in events[1..].iter().zip([&a, &b]) {
            assert_eq!(event["flow_id"], *id);
            assert_eq!(event["kind"], "flow");
            assert_eq!(event["state"], "active");
            assert_eq!(event["code_hash"], events[0]["code_hash"]);
        }
        rt.report_package_catalog_status(
            "watch",
            1,
            basal_core::packages::CatalogPinState::Stale,
            common::T0,
            None,
        )
        .unwrap();
        assert_eq!(pending(rt), events, "a catalog hold has no version event");
        assert!(revoke(rt, "watch", 1));
        assert!(!revoke(rt, "watch", 1));
        let all = pending(rt);
        let mut instances = [&a, &b];
        instances.sort();
        assert_eq!(all.len(), 6);
        assert_eq!(all[3]["kind"], "package");
        // Catalog-backed parents and their instances use the same event fields
        // as ordinary flows, with no catalog or pack metadata.
        for event in &all {
            let fields: Vec<_> = event
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(
                fields,
                [
                    "at_ms",
                    "code_hash",
                    "flow_id",
                    "install_id",
                    "kind",
                    "seq",
                    "state",
                    "version"
                ]
            );
        }
        for (event, id) in all[3..].iter().zip(["watch", instances[0], instances[1]]) {
            let active = events.iter().find(|e| e["flow_id"] == id).unwrap();
            assert_eq!(event["flow_id"], id);
            assert_eq!(event["install_id"], active["install_id"]);
            assert_eq!(event["state"], "revoked");
            assert_eq!(event["seq"], 2);
        }
        let parent = &rt.pending_version_events(32).unwrap()[3];
        rt.claim_check_event_retry(parent).unwrap();
        assert_eq!(
            pending(rt),
            all[..3],
            "instance revocations cannot pass their parent"
        );
        f.clock.set(common::T0 + 250);
        assert_eq!(pending(rt), all);
        let ids = all[3..]
            .iter()
            .map(|e| e["install_id"].clone())
            .collect::<Vec<_>>();
        assert_eq!(
            f.module.handle(&Caller::Core, REFILL, json!({})).unwrap(),
            json!({"install_ids":ids,"next":null})
        );
    }

    #[test]
    fn legacy_parent_approval_only_activates_unrevoked_instance() {
        let f = common::fixture("version-events-legacy", common::Options::default());
        let rt = &f.module.rt;
        let mut manifest = common::events_manifest("pack");
        manifest["sinks"][0]["agent"] = json!("$self");
        rt.register_package("return 1;", &manifest.to_string())
            .unwrap();
        // Legacy instances already carried the parent's version before local
        // approvals existed. A pending parent now holds their work.
        rt.store()
            .write(|tx| {
                tx.execute_batch(
                    "INSERT INTO flows(flow_id,package,owner,created_at,approved_version)
                 VALUES ('old','pack','operator',1,1),('held','pack','operator',1,1);
                 INSERT INTO instance_install_ids(flow_id,version,install_id)
                 VALUES ('old',1,'old-inst'),('held',1,'held-inst');",
                )?;
                Ok(())
            })
            .unwrap();
        assert!(revoke(rt, "old", 1));
        let before = pending(rt);
        assert_eq!(before.len(), 1);
        assert_eq!(before[0]["kind"], "flow");
        assert_eq!(before[0]["install_id"], "old-inst");
        assert_eq!(before[0]["state"], "revoked");
        rt.approve_package_fixture("pack", 1).unwrap();
        let events = pending(rt);
        assert_eq!(events.len(), 3);
        assert_eq!(events[1]["kind"], "package");
        assert_eq!(events[1]["state"], "active");
        assert_eq!(events[2]["kind"], "flow");
        assert_eq!(events[2]["install_id"], "held-inst");
        assert_eq!(events[2]["state"], "active");
        assert!(revoke(rt, "pack", 1));
        let events = pending(rt);
        assert_eq!(events.len(), 5);
        assert_eq!(events[3]["kind"], "package");
        assert_eq!(events[4]["install_id"], "held-inst");
        assert_eq!(events[4]["state"], "revoked");
    }

    #[tokio::test]
    async fn expired_bus_cursor_refill_replays_revocation_missing_from_last_page() {
        use async_nats::jetstream::consumer::{DeliverPolicy, pull as consumer};

        let server = Server::start().await;
        let f = common::fixture("version-events-refill-race", common::Options::default());
        let rt = &f.module.rt;
        let refill = |params| f.module.handle(&Caller::Core, REFILL, params);
        for (id, install_id) in [("a", "id-a"), ("b", "id-b"), ("c", "id-c")] {
            install_flow(rt, id, 1, install_id);
        }
        assert!(revoke(rt, "a", 1));
        assert_eq!(publish_outbox(rt, &server.bus, "account").await.unwrap(), 1);
        let js = async_nats::jetstream::new(server.bus.client());
        let mut stream = js.get_stream(STREAM).await.unwrap();
        let old_cursor = stream.info().await.unwrap().state.last_sequence;
        stream.purge().await.unwrap();
        assert!(revoke(rt, "b", 1));
        assert_eq!(publish_outbox(rt, &server.bus, "account").await.unwrap(), 1);
        let state = &stream.info().await.unwrap().state;
        assert!(
            old_cursor < state.first_sequence,
            "the saved bus position expired"
        );
        let first_live = state.last_sequence + 1;

        for params in [
            json!({"limit":0}),
            json!({"limit":201}),
            json!({"after":"1"}),
        ] {
            assert_eq!(refill(params).unwrap_err().code, "invalid_params");
        }
        assert_eq!(
            f.module
                .handle(&Caller::Operator, REFILL, json!({}))
                .unwrap_err()
                .code,
            "not_permitted"
        );
        let first = refill(json!({"limit":1})).unwrap();
        assert_eq!(first["install_ids"], json!(["id-a"]));
        assert_eq!(refill(json!({"limit":1})).unwrap()["next"], first["next"]);
        let last = refill(json!({"limit":1, "after":first["next"]})).unwrap();
        assert_eq!(last, json!({"install_ids":["id-b"],"next":null}));

        // A revoke commits after the last snapshot, before consumption resumes.
        assert!(revoke(rt, "c", 1));
        assert_eq!(publish_outbox(rt, &server.bus, "account").await.unwrap(), 1);
        let consumer = stream
            .create_consumer(consumer::Config {
                durable_name: Some("refill-test".into()),
                filter_subject: SUBJECT.into(),
                deliver_policy: DeliverPolicy::ByStartSequence {
                    start_sequence: first_live,
                },
                ..Default::default()
            })
            .await
            .unwrap();
        let deliveries = pull(&consumer).await.unwrap();
        assert_eq!(deliveries.len(), 1);
        assert_eq!(deliveries[0].info().unwrap().stream_sequence, first_live);
        let key = deliveries[0]
            .headers
            .as_ref()
            .unwrap()
            .get_last("Nats-Msg-Id")
            .unwrap()
            .as_str();
        let reply = f
            .module
            .handle(
                &Caller::Core,
                "events_get",
                json!({"event_name":EVENT,"event_key":key}),
            )
            .unwrap();
        let replay: Value = serde_json::from_str(reply["body"].as_str().unwrap()).unwrap();
        assert_eq!(replay["state"], "revoked");
        let mut recovered = first["install_ids"].as_array().unwrap().clone();
        recovered.extend(last["install_ids"].as_array().unwrap().iter().cloned());
        recovered.push(replay["install_id"].clone());
        assert_eq!(Value::Array(recovered), json!(["id-a", "id-b", "id-c"]));
    }

    #[tokio::test]
    async fn flow_version_changed_v1_matches_tagged_vectors() {
        let server = Server::start().await;
        let f = common::fixture("version-events-vectors", common::Options::default());
        let rt = &f.module.rt;
        let hash = install_flow(rt, "daily", 1, "daily-install");
        rt.approve("daily", 1, &hash, "operator-card").unwrap();
        f.clock.set(common::T0 + 1000);
        assert!(revoke(rt, "daily", 1));
        publish_outbox(rt, &server.bus, "account").await.unwrap();
        let messages: Vec<_> = pull(&bind(&server.bus, STREAM).await.unwrap())
            .await
            .unwrap()
            .into_iter()
            .filter(|m| m.subject.as_str() == SUBJECT)
            .collect();
        assert_eq!(messages.len(), 2);
        let mut vectors = Vec::new();
        for (message, state, seq) in [(&messages[0], "active", 1), (&messages[1], "revoked", 2)] {
            assert!(message.payload.is_empty());
            let headers = message
                .headers
                .as_ref()
                .unwrap()
                .iter()
                .map(|(name, values)| (name.to_string(), values.last().unwrap().to_string()))
                .collect::<std::collections::BTreeMap<_, _>>();
            let key = format!("daily:1:{seq}");
            assert_eq!(headers["Nats-Msg-Id"], key);
            let request = json!({"event_name":EVENT,"event_key":key,"version":1});
            let reply = f
                .module
                .handle(&Caller::Core, "events_get", request.clone())
                .unwrap();
            let text = reply["body"].as_str().unwrap();
            assert_declared_body_matches(EVENT, text);
            assert_eq!(
                headers["Ck-Content-Digest"],
                ContentDigest::of_bytes(text.as_bytes()).to_string()
            );
            assert_eq!(
                serde_json::from_str::<Value>(text).unwrap(),
                json!({
                    "kind":"flow","flow_id":"daily","version":1,"code_hash":basal_core::ids::hex(&hash),
                    "install_id":"daily-install","state":state,"at_ms":common::T0 + (seq - 1) * 1000,"seq":seq,
                })
            );
            vectors.push((
                format!("{state}-event.json"),
                json!({"subject":message.subject.as_str(),"headers":headers,"payload":""}),
            ));
            vectors.push((
                format!("{state}-events-get.json"),
                json!({"request":request,"reply":reply}),
            ));
        }
        let request = json!({});
        let reply = f
            .module
            .handle(&Caller::Core, REFILL, request.clone())
            .unwrap();
        vectors.push((
            "refill.json".into(),
            json!({"request":request,"reply":reply}),
        ));
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/flow-version-changed-v1");
        let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some();
        let mut checksums = String::new();
        for (name, value) in vectors {
            let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
            use std::fmt::Write;
            writeln!(
                &mut checksums,
                "{:x}  {name}",
                Sha256::digest(bytes.as_bytes())
            )
            .unwrap();
            if write {
                std::fs::write(path.join(name), &bytes).unwrap();
            } else {
                assert_eq!(std::fs::read_to_string(path.join(name)).unwrap(), bytes);
            }
        }
        if write {
            std::fs::write(path.join("SHA256SUMS"), &checksums).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(path.join("SHA256SUMS")).unwrap(),
                checksums
            );
        }
    }
}
