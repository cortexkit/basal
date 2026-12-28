use basal_module::serve::BasalHandler;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION, write_atomic};
use subc_transport::{authenticate_server, read_frame, write_frame};

#[test]
fn invalid_store_descriptor_exits_for_supervised_restart() {
    exits_with_storage(
        "invalid_store_descriptor_exits_for_supervised_restart",
        serde_json::json!(7),
    );
}

#[test]
fn missing_store_descriptor_exits_instead_of_guessing_a_place() {
    exits_with_storage(
        "missing_store_descriptor_exits_instead_of_guessing_a_place",
        serde_json::Value::Null,
    );
}

fn exits_with_storage(test: &str, storage: serde_json::Value) {
    const CHILD: &str = "BASAL_DESCRIPTOR_TEST_CHILD";
    if let Some(folder) = std::env::var_os(CHILD) {
        let handler = BasalHandler::new(
            Box::new(|_| panic!("invalid descriptor must not configure the module")),
            Box::new(|| panic!("invalid descriptor must not construct hosts")),
        );
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let file = std::path::PathBuf::from(folder).join("test-service.json");
                let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
                let info = ConnectionInfo {
                    schema: SCHEMA_VERSION, wire_version: None,
                    endpoints: vec![Endpoint { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port() }],
                    key: vec![7; 32], daemon_id: [1; 16], pid: std::process::id(), daemon_ver: "0.25.55".into(),
                };
                write_atomic(&file, &info).unwrap();
                let daemon = async {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    authenticate_server(&mut socket, &info.key, &info.daemon_id, &info.daemon_ver, Duration::from_secs(5)).await.unwrap();
                    let hello = read_frame(&mut socket).await.unwrap().unwrap();
                    let reply = serde_json::json!({
                        "negotiated_ver": subc_protocol::PROTOCOL_VERSION,
                        "subc_ops": [], "subc_capabilities": [], "storage": storage, "machine_id": null,
                    });
                    let ack = Frame::build(FrameType::HelloAck, Flags::new(false, Priority::Passive, false), 0, 0, hello.header.corr, serde_json::to_vec(&reply).unwrap()).unwrap();
                    write_frame(&mut socket,&ack).await.unwrap();
                    socket
                };
                let (_socket, registered) = tokio::join!(daemon, subc_client_rs::serve_with_handle(&file, basal_module::manifest::manifest(), handler.clone()));
                let (handle, _serving) = registered.unwrap();
                handler.start_registered(&handle);
            });
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test])
        .env(CHILD, temp.path())
        // Only the parent's test is a libtest case. The child exits inside
        // registration and cannot produce its own complete test summary.
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("invalid descriptor child did not terminate");
        }
        std::thread::yield_now();
    };
    assert_eq!(status.code(), Some(basal_module::fatal::EXIT_STORE_FAILURE));
}
