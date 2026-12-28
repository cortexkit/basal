use super::{CoreScopes, Daemon, MACHINE, common, frame, wait_until_ready};
use basal_core::{Clock, Config, Durability, NoHooks, Store};
use basal_module::caller::OPERATOR_MODULE;
use basal_module::dryrun::DryRunConfig;
use basal_module::module::{Hosts, ModuleConfig};
use basal_module::pool::PoolConfig;
use basal_module::process::WorkerLaunch;
use basal_module::serve::BasalHandler;
use serde_json::{Value, json};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use subc_protocol::session::ModuleControlRequest;
use subc_protocol::{BindIdentity, Flags, Frame, FrameType, Principal, Priority, RouteTarget};
use subc_transport::{read_frame, write_frame};
use tokio::net::TcpStream;

#[tokio::test]
async fn registered_replacement_pauses_once_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data/basal.db");
    let store = Store::open(&path, Durability::throwaway()).unwrap();
    store.write(|tx| {
        tx.execute(
            "INSERT INTO flows(flow_id,created_at,approved_version) VALUES ('resumed',1,1),('untouched',1,1)",
            [],
        )?;
        Ok(())
    }).unwrap();
    drop(store);

    let cases = [
        ("support disabled", None, None, false, [false, false]),
        (
            "only counts_since_ms",
            Some(MACHINE),
            None,
            false,
            [false, false],
        ),
        (
            "first decision and Resume",
            Some(MACHINE),
            Some(37),
            true,
            [false, true],
        ),
        (
            "same decision on reopen",
            Some(MACHINE),
            Some(37),
            false,
            [false, true],
        ),
        (
            "decision omitted",
            Some(MACHINE),
            None,
            false,
            [false, true],
        ),
        (
            "new decision on fresh startup",
            Some(MACHINE),
            Some(42),
            false,
            [true, true],
        ),
    ];
    for (index, (case, machine, number, resume, stopped)) in cases.into_iter().enumerate() {
        let session = u8::try_from(index + 1).unwrap();
        let mut ack = json!({"subc_ops": [], "subc_capabilities": []});
        if let Some(machine) = machine {
            ack["machine_id"] = json!(machine);
            ack["counts_since_ms"] = json!(43 + session);
        }
        if let Some(number) = number {
            ack["counts_again_ms"] = json!(number);
        }
        tokio::time::timeout(
            Duration::from_secs(30),
            restart(dir.path(), &path, session, ack, resume),
        )
        .await
        .unwrap_or_else(|_| panic!("registration stalled: {case}"));
        let store = Store::open(&path, Durability::throwaway()).unwrap();
        assert_rows(&store, case, stopped);
    }
}

async fn restart(dir: &Path, path: &Path, session: u8, ack: Value, resume: bool) {
    let handler = BasalHandler::new(
        Box::new(|store_path| ModuleConfig {
            dry_run: DryRunConfig::new(store_path.with_extension("dry")),
            store_path,
            pool: PoolConfig {
                warm_spares: 0,
                ..PoolConfig::new("unused", WorkerLaunch::Plain)
            },
            durability: Durability::throwaway(),
            runtime: Config {
                clock: Clock::manual(common::T0),
                ..Default::default()
            },
            engine: Default::default(),
        }),
        Box::new(|| Hosts {
            host: Arc::new(basal_host::mock::MockHost::new()),
            transport: Arc::new(CoreScopes(Arc::default())),
            catalog: Arc::new(basal_host::MockCatalog::standard()),
            consent: Arc::new(basal_host::MockConsent::new()),
            hooks: Arc::new(NoHooks),
        }),
    );
    let daemon = Daemon::listen(dir, session).await;
    let file = daemon.file.clone();
    let path = path.to_owned();
    let peer = tokio::spawn(async move {
        let mut stream = daemon.register(&path, ack).await;
        wait_until_ready(&mut stream).await;
        if resume {
            resume_automation(&mut stream).await;
        }
        let goodbye = Frame::build(
            FrameType::Goodbye,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            0,
            Vec::new(),
        )
        .unwrap();
        write_frame(&mut stream, &goodbye).await.unwrap();
    });
    let (handle, serving) = subc_client_rs::serve_with_handle(
        &file,
        basal_module::manifest::manifest(),
        handler.clone(),
    )
    .await
    .unwrap();
    handler.start_registered(&handle);
    serving.await.unwrap();
    peer.await.unwrap();
    handler.shutdown().await;
}

async fn resume_automation(stream: &mut TcpStream) {
    let bind = ModuleControlRequest::RouteBind {
        route_channel: 7,
        epoch: 1,
        target: RouteTarget::ManagementSurface {
            module_id: "basal".into(),
        },
        identity: BindIdentity::new("test", "resume"),
        principal: Some(Principal::Reserved {
            module_id: OPERATOR_MODULE.into(),
        }),
        call_mode: None,
        consumer_capabilities: None,
        role_versions: None,
        admission_facts: None,
        scope: None,
    };
    write_frame(stream, &frame(FrameType::Request, 0, 0, 41, json!(bind)))
        .await
        .unwrap();
    let response = read_frame(stream).await.unwrap().unwrap();
    assert_eq!(
        (response.header.ty, response.header.corr),
        (FrameType::Response, 41)
    );
    let resume = json!({"method": "flow.enable", "params": {"flow_id": "resumed"}});
    write_frame(stream, &frame(FrameType::Request, 7, 1, 42, resume))
        .await
        .unwrap();
    let response = read_frame(stream).await.unwrap().unwrap();
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(response.header.ty, FrameType::Response, "{body}");
    assert_eq!(
        body["result"],
        json!({"flow_id": "resumed", "state": "enabled", "changed": true})
    );
}

fn assert_rows(store: &Store, case: &str, stopped: [bool; 2]) {
    store
        .read(|db| {
            for (flow, paused) in ["resumed", "untouched"].into_iter().zip(stopped) {
                let (state, by, reason, at, keyed): (
                    String,
                    Option<String>,
                    Option<String>,
                    Option<i64>,
                    bool,
                ) = db.query_row(
                    "SELECT state,disabled_by,disabled_reason,disabled_at,
                        EXISTS (SELECT 1 FROM meta WHERE key='replacement_stop:' || flow_id)
                 FROM flows WHERE flow_id=?1",
                    [flow],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )?;
                let expected = if paused {
                    (
                        "disabled",
                        Some("operator:replacement"),
                        Some("computer_replaced"),
                        Some(common::T0),
                        true,
                    )
                } else {
                    ("enabled", None, None, None, false)
                };
                assert_eq!(
                    (state.as_str(), by.as_deref(), reason.as_deref(), at, keyed),
                    expected,
                    "{case}: {flow}"
                );
            }
            Ok(())
        })
        .unwrap();
}
