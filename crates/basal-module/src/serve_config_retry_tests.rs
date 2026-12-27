//! Settings delivery through the real SDK serve loop: the client retries
//! unanswered `config.get` calls on its own, while BasalHandler's hooks apply
//! delivered views and mark settings unavailable on refusals or failures.
//!
//! Assertions use wire frames, hook events and `DaemonInstallSettings` state in
//! protocol order rather than measured durations or timed quiet windows. Each
//! timeout is only a hang guard for a stalled test.

use super::*;
use basal_host::install_settings::{DaemonInstallSettings, InstallMode, InstallSettings};
use subc_client_rs::config::{
    CONFIG_APPLIED_OP, CONFIG_DECLARE_OP, CONFIG_GATE_CAPABILITY, CONFIG_GET_OP,
    ConfigAppliedRequest, ConfigApplyResult, ConfigChanged, ConfigError, ConfigGetReply,
    ConfigStatus, ConfigView, Layer,
};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION, write_atomic};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

/// A ceiling on any single wait so a broken run fails instead of hanging.
const HANG_GUARD: Duration = Duration::from_secs(45);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HookEvent {
    Applied,
    State(&'static str),
    TimeoutError,
    OtherError,
}

/// Delegates the settings hooks to a real BasalHandler and records when each
/// hook finished so the fake daemon can synchronize without polling. Leaving
/// `on_hello_ack` at its default avoids opening a store or starting workers.
struct SettingsOnly {
    inner: BasalHandler,
    events: UnboundedSender<HookEvent>,
}

#[async_trait]
impl ModuleHandler for SettingsOnly {
    async fn handle(&self, _: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        HandlerOutcome::Response(body)
    }

    fn config_declaration(&self) -> Option<subc_client_rs::config::ConfigDeclareRequest> {
        self.inner.config_declaration()
    }

    async fn config_review(
        &self,
        request: subc_client_rs::config::ConfigReviewRequest,
    ) -> subc_client_rs::config::ConfigReviewReply {
        self.inner.config_review(request).await
    }

    async fn config_apply(
        &self,
        view: subc_client_rs::config::ConfigView,
    ) -> Result<(), Vec<String>> {
        let result = self.inner.config_apply(view).await;
        let _ = self.events.send(HookEvent::Applied);
        result
    }

    async fn on_config_state(&self, state: subc_client_rs::config::ConfigState) {
        let name = state.as_str();
        self.inner.on_config_state(state).await;
        let _ = self.events.send(HookEvent::State(name));
    }

    async fn on_config_error(&self, error: subc_client_rs::config::ConfigError) {
        let event = if matches!(error, ConfigError::Timeout) {
            HookEvent::TimeoutError
        } else {
            HookEvent::OtherError
        };
        self.inner.on_config_error(error).await;
        let _ = self.events.send(event);
    }
}

fn frame(kind: FrameType, corr: u64, body: impl serde::Serialize) -> Frame {
    Frame::build(
        kind,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap()
}

/// Only `persona` comes from the user layer; the rest are schema defaults. The
/// attempt makes the client report `config.applied` back to the fake daemon.
fn persona_view(generation: u64, persona: &str, attempt: u64) -> ConfigView {
    let paths = [
        "/flow_install/self",
        "/flow_install/workspace",
        "/flow_install/persona",
        "/flow_install/net_hosts",
    ];
    let mut view = ConfigView::new(
        generation,
        json!({
            "flow_install": {
                "self": "allow",
                "workspace": "allow",
                "persona": persona,
                "net_hosts": [],
            }
        }),
        paths
            .into_iter()
            .map(|path| {
                let layer = if path == "/flow_install/persona" {
                    Layer::User
                } else {
                    Layer::Default
                };
                (path.to_owned(), layer)
            })
            .collect(),
        vec![],
        ConfigStatus::Active,
    );
    view.attempt = Some(attempt);
    view
}

async fn next_request(stream: &mut TcpStream, op: &str, what: &str) -> Frame {
    tokio::time::timeout(HANG_GUARD, async {
        loop {
            let frame = read_frame(stream).await.unwrap().unwrap();
            if frame.header.ty == FrameType::Request
                && serde_json::from_slice::<Value>(&frame.body).unwrap()["op"] == json!(op)
            {
                break frame;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
}

async fn next_get(stream: &mut TcpStream, what: &str) -> Frame {
    next_request(stream, CONFIG_GET_OP, what).await
}

async fn reply(stream: &mut TcpStream, corr: u64, body: impl serde::Serialize) {
    write_frame(stream, &frame(FrameType::Response, corr, body))
        .await
        .unwrap();
}

async fn hint_changed(stream: &mut TcpStream, generation: u64) {
    write_frame(
        stream,
        &frame(FrameType::Push, 0, ConfigChanged::new(generation, vec![])),
    )
    .await
    .unwrap();
}

async fn expect_event(events: &mut UnboundedReceiver<HookEvent>, want: HookEvent) {
    let got = tokio::time::timeout(HANG_GUARD, events.recv())
        .await
        .expect("hook event did not arrive")
        .expect("hook event channel closed");
    assert_eq!(got, want);
}

/// Answers one `config.get` and checks the apply, report and ACK sequence plus
/// the resulting settings. Once the post-ACK Active hook returns, the SDK's
/// single settings loop runs straight to its idle wait without calling another
/// hook, so no further event can be queued here before the test's next input.
async fn answer_and_confirm(
    stream: &mut TcpStream,
    get: &Frame,
    view: ConfigView,
    settings: &DaemonInstallSettings,
    expected: &InstallSettings,
    events: &mut UnboundedReceiver<HookEvent>,
) {
    let generation = view.generation;
    let attempt = view.attempt.expect("test view carries an attempt");
    write_frame(
        stream,
        &frame(
            FrameType::Response,
            get.header.corr,
            ConfigGetReply::new(None, Some(view)),
        ),
    )
    .await
    .unwrap();

    expect_event(events, HookEvent::Applied).await;
    assert_eq!(settings.read().as_ref(), Some(expected));
    expect_event(events, HookEvent::State("active")).await;

    let report_frame = next_request(stream, CONFIG_APPLIED_OP, "config.applied report").await;
    let report: ConfigAppliedRequest = serde_json::from_slice(&report_frame.body).unwrap();
    assert_eq!((report.generation, report.attempt), (generation, attempt));
    assert_eq!(report.result, ConfigApplyResult::Ack);
    assert_eq!(settings.read().as_ref(), Some(expected));
    reply(
        stream,
        report_frame.header.corr,
        json!({"op": CONFIG_APPLIED_OP}),
    )
    .await;

    expect_event(events, HookEvent::State("active")).await;
    assert_eq!(settings.read().as_ref(), Some(expected));
    assert!(
        events.try_recv().is_err(),
        "a settled settings delivery emitted extra hook events"
    );
}

#[tokio::test]
async fn client_retries_unanswered_settings_and_basal_applies_views_and_gates() {
    tokio::time::timeout(Duration::from_secs(180), async {
        let dir = basal_testkit::harness::scratch("config-retry");
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let info = ConnectionInfo {
            schema: SCHEMA_VERSION,
            wire_version: None,
            endpoints: vec![Endpoint {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            }],
            key: vec![0x3c; 32],
            daemon_id: [0x11; 16],
            pid: std::process::id(),
            daemon_ver: "0.52.33".into(),
        };
        let file = dir.join("connection.json");
        write_atomic(&file, &info).unwrap();

        let handler = BasalHandler::new(
            Box::new(|_| unreachable!("settings test opens no store")),
            Box::new(|| unreachable!("settings test starts no hosts")),
        )
        .with_install_settings_file("/isolated/basal.jsonc".into());
        let settings = handler.install_settings.clone();
        let (events_tx, mut events) = unbounded_channel();
        let settings_only = SettingsOnly {
            inner: handler,
            events: events_tx,
        };
        let daemon = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.set_nodelay(true).unwrap();
            authenticate_server(
                &mut stream,
                &info.key,
                &info.daemon_id,
                "0.52.33",
                Duration::from_secs(30),
            )
            .await
            .unwrap();
            let hello = read_frame(&mut stream).await.unwrap().unwrap();
            assert_eq!(hello.header.ty, FrameType::Hello);
            write_frame(
                &mut stream,
                &frame(
                    FrameType::HelloAck,
                    hello.header.corr,
                    json!({
                        "negotiated_ver": subc_protocol::PROTOCOL_VERSION,
                        "subc_ops": [],
                        "subc_capabilities": [CONFIG_GATE_CAPABILITY],
                        "storage": null,
                    }),
                ),
            )
            .await
            .unwrap();
            stream
        });
        let (_, serving) =
            subc_client_rs::serve_with_handle(&file, crate::manifest::manifest(), settings_only)
                .await
                .unwrap();
        let serving = tokio::spawn(serving);
        let mut stream = daemon.await.unwrap();

        let declare = next_request(&mut stream, CONFIG_DECLARE_OP, "config.declare").await;
        reply(
            &mut stream,
            declare.header.corr,
            json!({"op": CONFIG_DECLARE_OP}),
        )
        .await;
        assert_eq!(settings.read(), None);
        assert_eq!(settings.persona_mode(), InstallMode::Allow);

        // Leave the first settings request unanswered. A second `config.get`
        // on the wire proves the client retried, and its sequential loop has
        // already finished reporting the timeout to Basal by that point.
        let _first_get = next_get(&mut stream, "first config.get").await;
        let retry_get = next_get(&mut stream, "client-initiated config.get retry").await;
        expect_event(&mut events, HookEvent::TimeoutError).await;
        assert_eq!(settings.read(), None);
        assert_eq!(settings.persona_mode(), InstallMode::Allow);
        assert!(
            events.try_recv().is_err(),
            "more than one timeout was reported for a single unanswered read"
        );

        // Answering the retried request recovers the user's settings without
        // Basal asking for another copy itself.
        let applied = InstallSettings {
            persona: Some(InstallMode::Ask),
            ..Default::default()
        };
        answer_and_confirm(
            &mut stream,
            &retry_get,
            persona_view(1, "ask", 10),
            &settings,
            &applied,
            &mut events,
        )
        .await;

        // A gate refusal is not a timeout: settings become unavailable and the
        // last persona choice is kept. The config loop finishes the refusal's
        // state hook before parking for the next hint, so no extra error or
        // apply event follows it.
        hint_changed(&mut stream, 2).await;
        let gated_get = next_get(&mut stream, "config.get after config.changed").await;
        assert_eq!(settings.read().as_ref(), Some(&applied));
        write_frame(
            &mut stream,
            &frame(
                FrameType::Error,
                gated_get.header.corr,
                json!({"code": "config_gated", "message": "settings need approval"}),
            ),
        )
        .await
        .unwrap();
        expect_event(&mut events, HookEvent::State("config_gated")).await;
        assert_eq!(settings.read(), None);
        assert_eq!(settings.persona_mode(), InstallMode::Ask);
        assert!(
            events.try_recv().is_err(),
            "a config_gated refusal was treated as an error or retried"
        );

        // When the daemon offers settings again, Basal applies them cleanly and
        // later user changes still replace the stored and persona choices.
        hint_changed(&mut stream, 3).await;
        let after_gate_get = next_get(&mut stream, "config.get after gate hint").await;
        assert_eq!(settings.read(), None);
        assert!(events.try_recv().is_err());
        answer_and_confirm(
            &mut stream,
            &after_gate_get,
            persona_view(3, "ask", 30),
            &settings,
            &applied,
            &mut events,
        )
        .await;

        hint_changed(&mut stream, 4).await;
        let allow_get = next_get(&mut stream, "config.get before persona change").await;
        let allow = InstallSettings {
            persona: Some(InstallMode::Allow),
            ..Default::default()
        };
        answer_and_confirm(
            &mut stream,
            &allow_get,
            persona_view(4, "allow", 40),
            &settings,
            &allow,
            &mut events,
        )
        .await;
        assert_eq!(settings.persona_mode(), InstallMode::Allow);

        drop(stream);
        tokio::time::timeout(Duration::from_secs(10), serving)
            .await
            .expect("serving did not end after disconnect")
            .unwrap()
            .unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    })
    .await
    .expect("settings delivery scenario stalled");
}
