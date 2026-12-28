use super::*;
use crate::serve::BasalHandler;
use cortexkit_bus_naming::AccountNames;
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use subc_client_rs::ModuleHandler;

#[path = "catalog_assembled_held_tests.rs"]
mod assembled;

const READ: &str = "catalog.install_generation";
const BLOB: &str = "catalog.read_blob";
const ACK: &str = "catalog.ack_activation";

fn service_config(path: PathBuf, runtime: Config) -> ModuleConfig {
    let mut pool = PoolConfig::new("missing", WorkerLaunch::Plain);
    pool.warm_spares = 0;
    ModuleConfig {
        dry_run: DryRunConfig::new(path.with_extension("dry")),
        store_path: path,
        durability: Durability::throwaway(),
        runtime,
        pool,
        engine: EngineConfig::default(),
    }
}

async fn hello(handler: &BasalHandler, db: &Path, machine_id: Option<&str>) {
    let storage = StorageDescriptor {
        module_id: "basal".into(),
        storage_namespace: "core".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: db.to_str().unwrap().into(),
        },
    };
    let ack = serde_json::from_value(json!({
        "negotiated_ver": subc_protocol::PROTOCOL_VERSION,
        "subc_ops": [], "subc_capabilities": [], "storage": storage, "machine_id": machine_id
    }))
    .unwrap();
    handler.on_hello_ack(&ack).await;
    handler.start_test_registration(&ack);
}

#[tokio::test]
async fn held_service_installs_and_uses_both_watches_without_starting_automation() {
    let (_bus, connection, event_transport) = crate::events::tests::held_catalog_bus().await;
    let fixture = Fixture::new();
    fixture.generation(1, vec![query_version(&fixture, 1)]);
    let id = "generation:install:fixture-1";
    let (catalog, transport, _dir) = Held::stage(fixture);
    lock(&transport.entorhinal.ack_replies).insert(
        id.into(),
        Err(WireError::Refused {
            code: "activation_blocked".into(),
            message: "synthetic ack refusal".into(),
        }),
    );
    let (opens, opened) = std::sync::mpsc::channel();
    let (status, stream) = tokio::sync::mpsc::unbounded_channel();
    *lock(&transport.entorhinal.status_watch) = Some(StatusWatchPeer {
        opens,
        streams: VecDeque::from([stream]),
    });
    let (send, mut calls) = tokio::sync::mpsc::unbounded_channel();
    *lock(&transport.observe_request) = Some(Box::new(move |method| {
        if matches!(method, READ | BLOB | ACK) {
            send.send(method.to_owned()).unwrap();
        }
    }));

    let handler = BasalHandler::new(
        Box::new(|path| service_config(path, Fixture::config())),
        Box::new({
            let transport = transport.clone();
            move || Hosts {
                host: Arc::new(MockHost::new()),
                catalog: catalog.clone(),
                consent: Arc::new(UnattachedConsent(CoreConsent::new(transport.clone()))),
                transport: transport.clone(),
                hooks: Arc::new(NoHooks),
            }
        }),
    )
    .with_ready_hosts(Box::new(|| panic!("a held module must not call ready")))
    .with_event_reader(event_transport);
    hello(&handler, &transport.entorhinal.db, Some("local")).await;

    async fn expect_call(calls: &mut tokio::sync::mpsc::UnboundedReceiver<String>, expected: &str) {
        let next = tokio::time::timeout(TIMEOUT, calls.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for {expected}"));
        assert_eq!(next.as_deref(), Some(expected));
    }

    for method in [READ, BLOB, ACK] {
        expect_call(&mut calls, method).await;
    }
    assert_eq!(opened.recv_timeout(TIMEOUT).unwrap(), None);

    // Let the marker watch attach only after the first ack is refused, so its
    // attachment read and its update read are distinguishable from startup.
    let bucket = AccountNames::derive("account")
        .unwrap()
        .module_bucket_name("entorhinal", "changes")
        .unwrap();
    let markers = async_nats::jetstream::new(connection.client())
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket,
            ..Default::default()
        })
        .await
        .unwrap();
    expect_call(&mut calls, READ).await;
    markers
        .put(
            INSTALL_MARKER_KEY,
            serde_json::to_vec(&json!({"generation":2,"incarnation":INCARNATION}))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
    expect_call(&mut calls, READ).await;

    // The Catalog still lists the generation as ready. Only a status change
    // permits another ack.
    lock(&transport.entorhinal.ack_replies).remove(id);
    status
        .send(StatusNotice::Changes {
            token: "next".into(),
        })
        .unwrap();
    for method in [READ, ACK] {
        expect_call(&mut calls, method).await;
    }
    tokio::time::timeout(TIMEOUT, handler.shutdown())
        .await
        .expect("shutdown must not wait for another marker or status event");
    assert!(
        status.is_closed(),
        "the status watch must stop during shutdown"
    );
    assert!(
        calls.try_recv().is_err(),
        "no extra install or ack after the status read"
    );

    let db = Connection::open(&transport.entorhinal.db).unwrap();
    let progress: (String, i64, i64) = db
        .query_row(
            "SELECT committed_id, committed, acked FROM catalog_generation",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(progress, (id.into(), 1, 1));
    let installed: (String, u32) = db
        .query_row(
            "SELECT package, version FROM catalog_installs WHERE installed=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(installed, (ID.into(), 1));
}
