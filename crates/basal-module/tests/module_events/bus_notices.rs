use super::*;
use basal_host::{
    CallClass, CallRequest, CompletionSink, Dispatched, Host, InstallStatus, TransportError,
};
use basal_module::events::{commit_batch_with_custody, publish_outbox};
use basal_proto::CallKind;
use serde_json::Value;
use std::sync::Mutex;

#[tokio::test]
async fn attribution_outbox_publishes_once_and_vectors_match_real_paths() {
    use sha2::{Digest, Sha256};
    let server = Server::start().await;
    let f = common::attribution::setup("attribution-bus");
    let mut vectors = common::attribution::vectors(&f);
    let pending = f.module.rt.pending_bus_events(500).unwrap();
    assert_eq!(pending.len(), 4);
    let approval_events = f.module.rt.pending_version_events(10).unwrap();
    assert_eq!(approval_events.len(), 3);
    assert_eq!(
        publish_outbox(&f.module.rt, &server.bus, "account")
            .await
            .unwrap(),
        8 // Four attribution facts, one lifecycle event and three approval events.
    );
    // A broker acknowledgement can survive a crash that loses basal's local
    // published mark. The immutable fact id deduplicates that retry.
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE outbox SET bus_published_at=NULL WHERE kind='attribution.fact'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        publish_outbox(&f.module.rt, &server.bus, "account")
            .await
            .unwrap(),
        4
    );
    assert_eq!(
        publish_outbox(&f.module.rt, &server.bus, "account")
            .await
            .unwrap(),
        0
    );
    let messages = pull(&bind(&server.bus, STREAM).await.unwrap())
        .await
        .unwrap();
    let facts: Vec<_> = messages
        .iter()
        .filter(|m| m.subject.as_str() == "ck.account.event.basal.attribution_fact.v1")
        .collect();
    assert_eq!(facts.len(), 4);
    for message in &facts {
        let body: Value = serde_json::from_slice(&message.payload).unwrap();
        assert_eq!(
            header(message, "Nats-Msg-Id"),
            body["fact_id"].as_str().unwrap()
        );
        assert!(
            pending
                .iter()
                .any(|e| e.message_id == body["fact_id"].as_str().unwrap()
                    && serde_json::from_str::<Value>(&e.body).unwrap() == body)
        );
    }
    let message = facts
        .iter()
        .find(|m| {
            serde_json::from_slice::<Value>(&m.payload).unwrap()["fact_id"]
                == "basal:flow:attribution-flow:v1"
        })
        .unwrap();
    vectors.insert("bus-message.json".into(),json!({"subject":message.subject.as_str(),"headers":{"Nats-Msg-Id":header(message,"Nats-Msg-Id")},"body":serde_json::from_slice::<Value>(&message.payload).unwrap()}));
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/attribution-facts-v1");
    let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some();
    if write {
        std::fs::create_dir_all(&dir).unwrap();
    }
    let mut sums = String::new();
    for (name, value) in &vectors {
        let actual = serde_json::to_string_pretty(value).unwrap() + "\n";
        if write {
            std::fs::write(dir.join(name), &actual).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(dir.join(name)).unwrap_or_default(),
            actual,
            "vector drift: {name}"
        );
        sums.push_str(&format!(
            "{:x}  {name}\n",
            Sha256::digest(actual.as_bytes())
        ));
    }
    if write {
        std::fs::write(dir.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        sums
    );
    let mut names: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n != "README.md")
        .collect();
    names.sort();
    let mut expected: Vec<_> = vectors
        .keys()
        .cloned()
        .chain(["SHA256SUMS".into()])
        .collect();
    expected.sort();
    assert_eq!(
        names, expected,
        "every vector must be generated and checked"
    );
}

#[derive(Default)]
struct NoticeHost {
    statuses: Mutex<Vec<u32>>,
}
impl Host for NoticeHost {
    fn install_status(&self, _: &str, version: u32) -> Result<InstallStatus, TransportError> {
        self.statuses.lock().unwrap().push(version);
        Err(TransportError::unsent(
            "the retired approval endpoint is offline",
        ))
    }
    fn classify(&self, _: &CallKind) -> CallClass {
        CallClass::Query
    }
    fn dispatch(&self, _: &CallRequest) -> Result<Dispatched, TransportError> {
        unreachable!()
    }
    fn attach(&self, _: Arc<dyn CompletionSink>) {}
    fn now_ms(&self) -> f64 {
        0.0
    }
    fn random(&self) -> f64 {
        0.5
    }
}

fn with_host(path: &std::path::Path, host: Arc<NoticeHost>) -> Runtime {
    Runtime::new(
        Arc::new(Store::open(path, Durability::throwaway()).unwrap()),
        host,
        Arc::new(MockCatalog::standard()),
        Arc::new(basal_core::NoHooks),
        None,
        Config {
            clock: Clock::manual(1000),
            install_gate: InstallGate::Off,
            ..Default::default()
        },
    )
    .unwrap()
}

fn owner(rt: &Runtime) -> Value {
    let body = json!({"notice_id":"f:1:failing","flow_id":"f","version":1,"kind":"failing","consecutive_failures":3,"error_kind":"event_not_visible","phase":"preamble","failing_since_ms":1000,"run_id":"run:1","at_ms":1000});
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO outbox(at,kind,flow_id,body) VALUES(1000,'flow.owner_notice','f',?1)",
                [body.to_string()],
            )?;
            Ok(())
        })
        .unwrap();
    body
}

fn header<'a>(m: &'a async_nats::jetstream::Message, key: &str) -> &'a str {
    m.headers.as_ref().unwrap().get_last(key).unwrap().as_str()
}

#[tokio::test]
async fn owner_notice_bus_publish_completes_delivery_and_dedupes_a_lost_ack_record() {
    let server = Server::start().await;
    let rt = runtime(&server.dir.join("owner.db"));
    let body = owner(&rt);
    assert_eq!(
        publish_outbox(&rt, &server.bus, "account").await.unwrap(),
        1
    );
    assert!(rt.outbox().unwrap().is_empty());
    assert_eq!(
        publish_outbox(&rt, &server.bus, "account").await.unwrap(),
        0
    );
    // The broker may have stored the notice even if basal lost its local ack mark.
    rt.store()
        .write(|tx| {
            tx.execute("UPDATE outbox SET bus_published_at=NULL", [])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        publish_outbox(&rt, &server.bus, "account").await.unwrap(),
        1
    );
    assert!(rt.outbox().unwrap().is_empty());
    let messages = pull(&bind(&server.bus, STREAM).await.unwrap())
        .await
        .unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(
        messages[0].subject.as_str(),
        "ck.account.event.basal.flow_owner_notice.v1"
    );
    assert_eq!(header(&messages[0], "Nats-Msg-Id"), "f:1:failing");
    assert_eq!(
        serde_json::from_slice::<Value>(&messages[0].payload).unwrap(),
        body
    );
}

#[tokio::test]
async fn owner_notice_bus_failure_leaves_delivery_pending_until_retry_succeeds() {
    let server = Server::start().await;
    let rt = runtime(&server.dir.join("retry-owner.db"));
    owner(&rt);
    let js = async_nats::jetstream::new(server.bus.client());
    js.delete_stream(STREAM).await.unwrap();
    assert!(publish_outbox(&rt, &server.bus, "account").await.is_err());
    assert_eq!(rt.outbox().unwrap().len(), 1);
    assert_eq!(rt.next_bus_event_at().unwrap(), Some(1250));
    let bus_state: (Option<i64>, i64, i64) = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT bus_published_at,bus_attempts,bus_retry_at FROM outbox",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?)
        })
        .unwrap();
    assert_eq!(bus_state, (None, 1, 1250));
    rt.config().clock.set(1249);
    assert_eq!(
        publish_outbox(&rt, &server.bus, "account").await.unwrap(),
        0
    );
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
    rt.config().clock.set(1250);
    assert_eq!(
        publish_outbox(&rt, &server.bus, "account").await.unwrap(),
        1
    );
    assert!(rt.outbox().unwrap().is_empty());
    assert_eq!(rt.next_bus_event_at().unwrap(), None);
}

#[tokio::test]
async fn late_result_wakes_survive_restart_before_publish_and_dedupe_ack_crash() {
    let server = Server::start().await;
    let path = server.dir.join("late.db");
    let rt = runtime(&path);
    for custodian in ["reserved:broca", "reserved:prefrontal"] {
        rt.store().write(|tx| {
            tx.execute("INSERT INTO codemode_late_results(custodian,entry,event_id,settled_at) VALUES(?1,'{}',?1,1000)",[custodian])?;
            basal_core::bus_outbox::enqueue_late_result_wake(tx,custodian,"key","ok",custodian,1000)
        }).unwrap();
    }
    drop(rt);
    let rt = runtime(&path);
    assert_eq!(
        publish_outbox(&rt, &server.bus, "account").await.unwrap(),
        2
    );
    // Simulate losing only the local acknowledgement after the server committed.
    rt.store()
        .write(|tx| {
            tx.execute("UPDATE outbox SET bus_published_at=NULL", [])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        publish_outbox(&rt, &server.bus, "account").await.unwrap(),
        2
    );
    assert_eq!(
        publish_outbox(&rt, &server.bus, "account").await.unwrap(),
        0
    );
    let messages = pull(&bind(&server.bus, STREAM).await.unwrap())
        .await
        .unwrap();
    assert_eq!(messages.len(), 2);
    for (message, module) in messages.iter().zip(["broca", "prefrontal"]) {
        assert_eq!(
            message.subject.as_str(),
            format!("ck.account.event.basal.late_result_ready.v1.{module}")
        );
        assert_eq!(
            header(message, "Nats-Msg-Id"),
            format!("reserved:{module}:{module}")
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&message.payload).unwrap(),
            json!({"call_key":"key","outcome":"ok"})
        );
    }
}

fn late_ready_vector(path: &str) -> &'static str {
    cortexkit_role_tool_provider::vectors::late_result_ready::FILES
        .iter()
        .find(|(name, _)| *name == path)
        .unwrap()
        .1
}

#[tokio::test]
async fn late_result_publisher_matches_every_packaged_sample() {
    let server = Server::start().await;
    let rt = runtime(&server.dir.join("vectors.db"));
    // The samples name provider `provider`; basal publishes the same payload
    // and settlement id under its own provider token.
    for (case, call_key, outcome, event_id) in [
        ("ok", "call:ok", "ok", "settlement:1"),
        ("error", "call:error", "tool_denied", "settlement:2"),
        ("unknown", "call:unknown", "unknown", "settlement:3"),
    ] {
        rt.store()
            .write(|tx| {
                basal_core::bus_outbox::enqueue_late_result_wake(
                    tx,
                    "reserved:reader",
                    call_key,
                    outcome,
                    event_id,
                    1000,
                )
            })
            .unwrap();
        assert_eq!(
            publish_outbox(&rt, &server.bus, "account").await.unwrap(),
            1
        );
        let messages = pull(&bind(&server.bus, STREAM).await.unwrap())
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);
        let message = &messages[0];
        assert_eq!(
            message.payload.as_ref(),
            late_ready_vector(&format!("{case}/payload.json")).as_bytes()
        );
        assert_eq!(
            header(message, "Nats-Msg-Id"),
            late_ready_vector(&format!("{case}/nats-msg-id.txt")).trim_end()
        );
        let subject = late_ready_vector(&format!("{case}/subject.txt"))
            .trim_end()
            .replace(".provider.", ".basal.");
        assert_eq!(message.subject.as_str(), format!("ck.account.{subject}"));
        commit_batch(rt.clone(), &messages, true).await.unwrap();
    }
}

#[tokio::test]
async fn legacy_sequence_wakes_are_retired_without_publish_or_backoff() {
    let server = Server::start().await;
    let path = server.dir.join("legacy.db");
    let rt = runtime(&path);
    rt.store().write(|tx| {
        tx.execute("INSERT INTO outbox(at,kind,flow_id,recipient,body,bus_retry_at) VALUES (1000,'codemode.late_result_ready','','broca','{\"seq\":1}',1000)", [])?;
        basal_core::bus_outbox::enqueue_late_result_wake(tx,"reserved:broca","call:new","ok","settlement:new",1000)
    }).unwrap();
    assert_eq!(
        publish_outbox(&rt, &server.bus, "account").await.unwrap(),
        1
    );
    let retired: (Option<i64>, u32) = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT bus_published_at,bus_attempts FROM outbox WHERE body='{\"seq\":1}'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap();
    assert!(retired.0.is_some());
    assert_eq!(retired.1, 0);
    drop(rt);
    let rt = runtime(&path);
    assert_eq!(
        publish_outbox(&rt, &server.bus, "account").await.unwrap(),
        0
    );
    assert_eq!(rt.next_bus_event_at().unwrap(), None);
    let messages = pull(&bind(&server.bus, STREAM).await.unwrap())
        .await
        .unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(
        messages[0].payload.as_ref(),
        br#"{"call_key":"call:new","outcome":"ok"}"#
    );
}

async fn publish_control(server: &Server, subject: &str, body: Value, id: &str) {
    publish_control_body(server, subject, &body.to_string(), id).await;
}

async fn publish_control_body(server: &Server, subject: &str, body: &str, id: &str) {
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Msg-Id", id);
    headers.insert(
        "Ck-Content-Digest",
        ContentDigest::of_bytes(body.as_bytes())
            .to_string()
            .as_str(),
    );
    async_nats::jetstream::new(server.bus.client())
        .publish_with_headers(subject.to_owned(), headers, body.to_owned().into())
        .await
        .unwrap()
        .await
        .unwrap();
}

fn pending_card(rt: &Runtime, version: u32) -> basal_core::cards::CardRecord {
    let mut manifest = json!({"id":"control-flow","version":version,"explanation":"Keeps an unanswered install while a retired bus notice is delivered.","purpose":"Test control notice","trigger":{"schedule":{"interval":"1h"}}});
    if version > 1 {
        manifest["changes"] = json!("Update pending version");
    }
    let installed = rt
        .install(&InstallRequest {
            script: "return 1;".into(),
            manifest: manifest.to_string(),
            author: "local:unverified".into(),
            loop_override: false,
        })
        .unwrap();
    rt.record_card(
        "control-flow",
        version,
        &installed.code_hash,
        "local:unverified",
        "test card",
    )
    .unwrap()
}

fn install_engine(rt: &Runtime) -> basal_module::engine::Engine {
    use basal_module::pool::{Pool, PoolConfig, ProcessSpawner};
    use basal_module::process::WorkerLaunch;
    let mut config = PoolConfig::new("unused", WorkerLaunch::Plain);
    config.warm_spares = 0;
    let spawner = Arc::new(ProcessSpawner::new(&config));
    basal_module::engine::Engine::new(
        rt.clone(),
        Pool::new(
            config,
            spawner,
            rt.config().clock.clone(),
            Default::default(),
        ),
        Arc::new(basal_host::MockConsent::new()),
        Default::default(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
}

async fn install_notices(server: &Server, rt: &Runtime, seqs: std::ops::RangeInclusive<u64>) {
    let len = seqs.clone().count();
    for seq in seqs {
        publish_control(
            server,
            "ck.account.event.prefrontal.flow_install_changed.v1",
            json!({"flow_id":"control-flow","seq":seq}),
            &format!("install-change:{seq}"),
        )
        .await;
    }
    let mut consumer = bind(&server.bus, STREAM).await.unwrap();
    let messages = pull(&consumer).await.unwrap();
    assert_eq!(messages.len(), len);
    commit_batch(rt.clone(), &messages, true).await.unwrap();
    assert_eq!(consumer.info().await.unwrap().num_ack_pending, 0);
}

#[tokio::test]
async fn retired_install_notices_ack_without_status_reads_or_retries() {
    use basal_core::cards::CardState;
    let server = Server::start().await;
    let host = Arc::new(NoticeHost::default());
    let path = server.dir.join("retired-install-notice.db");
    let rt = with_host(&path, host.clone());
    let first = pending_card(&rt, 1);
    let second = pending_card(&rt, 2);
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE install_cards SET retry_at=1001 WHERE card_id=?1",
                [&first.card_id],
            )?;
            Ok(())
        })
        .unwrap();
    install_notices(&server, &rt, 1..=4).await;
    assert!(host.statuses.lock().unwrap().is_empty());
    install_engine(&rt).pass().unwrap();
    drop(rt);

    let rt = with_host(&path, host.clone());
    let engine = install_engine(&rt);
    for now in [1001, 31_000, 86_401_000] {
        rt.config().clock.set(now);
        engine.pass().unwrap();
        assert!(host.statuses.lock().unwrap().is_empty());
        assert_eq!(
            rt.flow("control-flow").unwrap().unwrap().approved_version,
            None
        );
        for card in [&first, &second] {
            assert_eq!(
                rt.card(&card.card_id).unwrap().unwrap().state,
                CardState::Pending
            );
        }
    }
}

#[tokio::test]
async fn malformed_retired_install_notice_is_acked_without_status_read() {
    let server = Server::start().await;
    let host = Arc::new(NoticeHost::default());
    let rt = with_host(
        &server.dir.join("malformed-obsolete-notice.db"),
        host.clone(),
    );
    let card = pending_card(&rt, 1);
    publish_control_body(
        &server,
        "ck.account.event.prefrontal.flow_install_changed.v1",
        "not JSON",
        "obsolete",
    )
    .await;
    let mut consumer = bind(&server.bus, STREAM).await.unwrap();
    let messages = pull(&consumer).await.unwrap();
    assert_eq!(messages.len(), 1);
    let report = commit_batch(rt.clone(), &messages, true).await.unwrap();
    assert_eq!(
        report,
        Default::default(),
        "not a recognized control notice"
    );
    assert_eq!(consumer.info().await.unwrap().num_ack_pending, 0);
    install_engine(&rt).pass().unwrap();
    assert!(host.statuses.lock().unwrap().is_empty());
    assert_eq!(
        rt.card(&card.card_id).unwrap().unwrap().state,
        basal_core::cards::CardState::Pending
    );
}

struct NoWorkers;
impl basal_core::channel::WorkerSource for NoWorkers {
    fn worker(
        &self,
    ) -> Result<Box<dyn basal_core::channel::WorkerChannel>, basal_core::channel::ChannelError>
    {
        unreachable!()
    }
}

#[tokio::test]
async fn every_late_result_ready_sample_wakes_only_its_addressed_provider() {
    use basal_core::codemode::supervisor::Supervisor;
    let server = Server::start().await;
    let rt = runtime(&server.dir.join("sample-reader.db"));
    let mut consumer = bind(&server.bus, STREAM).await.unwrap();
    for case in ["ok", "error", "unknown"] {
        let subject = "ck.account.event.aft.late_result_ready.v1.basal";
        let warnings = super::reader::warning_count_for(subject);
        let supervisor = Supervisor::new(
            Arc::new(
                Store::open(
                    server.dir.join(case).join("store.db"),
                    Durability::throwaway(),
                )
                .unwrap(),
            ),
            Arc::new(basal_module::unconfigured::UnconfiguredTransport),
            Arc::new(NoWorkers),
            rt.config().clock.clone(),
            basal_proto::PreludeHash::of("test"),
            Default::default(),
        )
        .unwrap();
        assert_eq!(supervisor.test_late_stream("aft", true), Some((2, false)));
        assert_eq!(
            supervisor.test_late_stream("cerebellum", true),
            Some((2, false))
        );
        let body = late_ready_vector(&format!("{case}/payload.json"));
        publish_control_body(
            &server,
            "ck.account.event.aft.late_result_ready.v1.other",
            body,
            &format!("{case}:other"),
        )
        .await;
        let messages = pull(&consumer).await.unwrap();
        commit_batch_with_custody(rt.clone(), supervisor.clone(), &messages, true)
            .await
            .unwrap();
        assert_eq!(supervisor.test_late_stream("aft", false), Some((2, false)));
        publish_control_body(&server, subject, body, &format!("{case}:basal")).await;
        let messages = pull(&consumer).await.unwrap();
        assert_eq!(messages.len(), 1);
        commit_batch_with_custody(rt.clone(), supervisor.clone(), &messages, true)
            .await
            .unwrap();
        assert_eq!(
            super::reader::warning_count_for(subject),
            warnings,
            "sample {case}"
        );
        assert_eq!(
            supervisor.test_late_stream("aft", false),
            Some((30, true)),
            "sample {case}"
        );
        assert_eq!(
            supervisor.test_late_stream("cerebellum", false),
            Some((2, false))
        );
        assert_eq!(consumer.info().await.unwrap().num_ack_pending, 0);
    }
}

#[tokio::test]
async fn addressed_aft_wake_is_delivered_and_only_its_backoff_cap_rises() {
    use basal_core::codemode::supervisor::Supervisor;
    let server = Server::start().await;
    let rt = runtime(&server.dir.join("custody.db"));
    let supervisor = Supervisor::new(
        Arc::new(
            Store::open(
                server.dir.join("supervisor/store.db"),
                Durability::throwaway(),
            )
            .unwrap(),
        ),
        Arc::new(basal_module::unconfigured::UnconfiguredTransport),
        Arc::new(NoWorkers),
        rt.config().clock.clone(),
        basal_proto::PreludeHash::of("test"),
        Default::default(),
    )
    .unwrap();
    assert_eq!(supervisor.test_late_stream("aft", true), Some((2, false)));
    assert_eq!(
        supervisor.test_late_stream("cerebellum", true),
        Some((2, false))
    );
    publish_control(
        &server,
        "ck.account.event.aft.late_result_ready.v1.basal",
        json!({"call_key":"call:1","outcome":"ok"}),
        "settlement:1:basal",
    )
    .await;
    let mut consumer = bind(&server.bus, STREAM).await.unwrap();
    let messages = pull(&consumer).await.unwrap();
    commit_batch_with_custody(rt.clone(), supervisor.clone(), &messages, true)
        .await
        .unwrap();
    assert_eq!(supervisor.test_late_stream("aft", false), Some((30, true)));
    assert_eq!(
        supervisor.test_late_stream("cerebellum", false),
        Some((2, false))
    );
    assert_eq!(consumer.info().await.unwrap().num_ack_pending, 0);
    assert!(!supervisor.late_result_ready("absent"));
    assert_eq!(supervisor.test_late_stream("absent", false), None);
}

#[tokio::test]
async fn a_wake_with_extra_fields_still_reaches_custody() {
    use basal_core::codemode::supervisor::Supervisor;
    let server = Server::start().await;
    let rt = runtime(&server.dir.join("custody-extra.db"));
    let supervisor = Supervisor::new(
        Arc::new(
            Store::open(
                server.dir.join("supervisor/store.db"),
                Durability::throwaway(),
            )
            .unwrap(),
        ),
        Arc::new(basal_module::unconfigured::UnconfiguredTransport),
        Arc::new(NoWorkers),
        rt.config().clock.clone(),
        basal_proto::PreludeHash::of("test"),
        Default::default(),
    )
    .unwrap();
    assert_eq!(
        supervisor.test_late_stream("cerebellum", true),
        Some((2, false))
    );
    publish_control(
        &server,
        "ck.account.event.cerebellum.late_result_ready.v1.basal",
        json!({"call_key":"call:7","outcome":"future_error_code","extra":{"ignored":true}}),
        "settlement:7:basal",
    )
    .await;
    let mut consumer = bind(&server.bus, STREAM).await.unwrap();
    let messages = pull(&consumer).await.unwrap();
    commit_batch_with_custody(rt.clone(), supervisor.clone(), &messages, true)
        .await
        .unwrap();
    assert_eq!(
        supervisor.test_late_stream("cerebellum", false),
        Some((30, true))
    );
    assert_eq!(consumer.info().await.unwrap().num_ack_pending, 0);
}
