use super::*;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use rusqlite::params;
use subc_client_rs::test_support::{BindIdentity, FrameType, ModuleHarness, RouteTarget};
use subc_protocol::peer::{OperatorApp, RouteBindPeer};
use subc_protocol::scope::{ScopeAttributes, ScopeKind};

use crate::catalog_consumer::tests::RestoreEvidenceFixture;
use crate::restore_service::tests::{
    RUN, Reply, Step, exercise_at, get_active, get_run, restart, run_report,
};

const STATUS: &str = "flow.restore_status";
const RESUME: &str = "flow.restore_resume";
const FLOW: &str = "restore-review-sample";
const OWNER: &str = "agent_restore_review";
const DEADLINE: Duration = Duration::from_secs(10);

fn fixture(home: Arc<AtomicBool>, reads: Arc<AtomicUsize>) -> RestoreEvidenceFixture {
    RestoreEvidenceFixture::with_own_computer(
        RUN,
        Box::new(move |module, method, params, _| {
            assert_eq!((module, method), ("entorhinal", "agent.where_many"));
            assert_eq!(params, json!({"agentIds":[OWNER]}));
            reads.fetch_add(1, Ordering::Relaxed);
            let agents = if home.load(Ordering::Relaxed) {
                json!([{"agent_id":OWNER,"known":true,"stale":false,"status":"held_here","epoch":1}])
            } else {
                json!([])
            };
            Ok(json!({"agents":agents}))
        }),
        |module| {
            let manifest = json!({
                "id": FLOW, "version": 1, "title": "Review a synthetic automation",
                "purpose": "Check for changes",
                "explanation": "Return a summary without making any calls.",
                "trigger": {"schedule":{"interval":"1h"}},
            })
            .to_string();
            let script = "return 1;";
            let hash = basal_core::ids::code_hash(script, &manifest);
            module
                .rt
                .store()
                .write(|tx| {
                    tx.execute(
                        "INSERT INTO flows(flow_id,owner,state,approved_version,created_at)
                     VALUES(?1,?2,'enabled',1,1)",
                        params![FLOW, OWNER],
                    )?;
                    tx.execute(
                    "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,
                                          installed_at,approval_ref,install_id)
                     VALUES(?1,1,?2,?3,?4,?5,'approved',1,'approved',?1)",
                    params![FLOW, hash.as_slice(), manifest, script, OWNER],
                )?;
                    Ok(())
                })
                .unwrap();
        },
    )
}

fn script(checked: usize, release: bool) -> Vec<Step> {
    let mut steps = Vec::new();
    for _ in 0..checked {
        steps.push(get_run(run_report(RUN, "finished")));
        steps.push(get_active(Reply::Response(json!({"op":"restore.active"}))));
    }
    if release {
        steps.push(restart(Reply::Response(
            json!({"op":"module.restart_self","state":"scheduled"}),
        )));
    }
    steps
}

fn registered(fixture: &RestoreEvidenceFixture, service: &ModuleHandle) -> BasalHandler {
    let handler = BasalHandler::ready_test(fixture.module().clone());
    // The request harness drives inbound frames; the scripted registration
    // supplies the module's outbound restore-service handle.
    assert!(
        handler
            .restore_service
            .set(crate::restore_service::Connection::new(service))
            .is_ok()
    );
    handler
}

fn reserved(name: &str) -> Principal {
    Principal::Reserved {
        module_id: name.into(),
    }
}

async fn route(
    harness: &mut ModuleHarness,
    channel: u16,
    principal: Principal,
    stamp: bool,
    scope: Option<ScopeStamp>,
) -> RouteHandle {
    let mut bind = RouteBindRequest::new(
        RouteHandle::detached(channel, 1),
        RouteTarget::ManagementSurface {
            module_id: "basal".into(),
        },
        BindIdentity::new("ckdesk", "restore-review"),
    )
    .with_principal(principal)
    .with_peer(
        RouteBindPeer::new()
            .with_operator_app(stamp.then(|| OperatorApp::new("alfonso-desktop", 4242))),
    );
    bind.scope = scope;
    harness.bind_route(bind).await
}

async fn request(
    harness: &mut ModuleHarness,
    route: RouteHandle,
    method: &str,
    params: Value,
) -> u64 {
    harness
        .send_request(
            route,
            json!({"method":method,"params":params})
                .to_string()
                .into_bytes(),
        )
        .await
}

async fn reply(harness: &mut ModuleHarness, route: RouteHandle, corr: u64) -> (FrameType, Value) {
    let frame = tokio::time::timeout(DEADLINE, harness.read_reply(route, corr))
        .await
        .expect("management reply deadline");
    (
        frame.header.ty,
        serde_json::from_slice(&frame.body).unwrap(),
    )
}

async fn ok(harness: &mut ModuleHarness, route: RouteHandle, method: &str, params: Value) -> Value {
    let corr = request(harness, route, method, params).await;
    let (kind, body) = reply(harness, route, corr).await;
    assert_eq!(kind, FrameType::Response, "{method}: {body}");
    body["result"].clone()
}

async fn refused(harness: &mut ModuleHarness, route: RouteHandle, corr: u64, code: &str) {
    let (kind, body) = reply(harness, route, corr).await;
    assert_eq!(kind, FrameType::Error, "{body}");
    assert_eq!(body["code"], code, "{body}");
    match code {
        "restore_pending" => assert_eq!(body["detail"], json!({"retryable":true})),
        "restore_changed" => {
            assert_eq!(
                body["message"],
                "Something changed since you opened this review. Look at it again."
            );
            assert_eq!(
                body["detail"]["causes"],
                json!([{"code":"restore_changed","group":"settings"}])
            );
        }
        _ => {}
    }
}

async fn snapshot(harness: &mut ModuleHarness, corr: u64) -> Value {
    let frame = tokio::time::timeout(DEADLINE, harness.next_frame())
        .await
        .expect("overview watch deadline")
        .expect("open connection");
    assert_eq!(
        (frame.header.corr, frame.header.ty),
        (corr, FrameType::StreamData)
    );
    let frame: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(frame["frame"], "snapshot");
    frame["body"].clone()
}

fn review_id(status: &Value) -> &str {
    assert_eq!(status["restore"]["run"], RUN);
    status["restore"]["review_id"].as_str().unwrap()
}

fn decision(id: &str, choice: &str) -> Value {
    json!({"run":RUN,"review_id":id,"choice":choice})
}

fn receipt(id: &str, choice: &str) -> Value {
    json!({"restore":null,"released":true,"run":RUN,"review_id":id,"choice":choice})
}

fn row(overview: &Value) -> &Value {
    overview["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["flow_id"] == FLOW)
        .expect("synthetic flow in overview")
}

async fn read_rows(harness: &mut ModuleHarness, route: RouteHandle) -> (Value, Value) {
    let overview = ok(harness, route, "flow.overview", json!({})).await;
    let details = ok(harness, route, "flow.details", json!({"flow_id":FLOW})).await;
    (overview, details)
}

async fn replay(fixture: RestoreEvidenceFixture, id: &str, choice: &str) {
    let fixture = fixture.reopen();
    let expected = receipt(id, choice);
    exercise_at(
        None,
        false,
        false,
        vec![],
        |_| {},
        async |service| {
            let mut harness = ModuleHarness::start(|_| registered(&fixture, service), []).await;
            let route = route(&mut harness, 1, reserved("callosum"), false, None).await;
            assert_eq!(
                ok(&mut harness, route, STATUS, json!({})).await,
                json!({"restore":null})
            );
            assert_eq!(
                ok(&mut harness, route, STATUS, json!({"run":RUN})).await,
                expected
            );
            assert_eq!(
                ok(&mut harness, route, RESUME, decision(id, choice)).await,
                expected
            );
            let (overview, details) = read_rows(&mut harness, route).await;
            assert!(row(&overview).get("restore").is_none());
            assert!(details.get("restore").is_none());
            assert_eq!(
                details["state"],
                if choice == "switch_back_on" {
                    "enabled"
                } else {
                    "disabled"
                }
            );
            harness.shutdown().await;
        },
    )
    .await;
}

#[tokio::test]
async fn restore_review_wiring_status_page_watch_and_release() {
    let home = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicUsize::new(0));
    let fixture = fixture(home.clone(), reads.clone());
    let mut switched = String::new();
    exercise_at(
        None,
        true,
        true,
        script(4, true),
        |_| {},
        async |service| {
            let handler = registered(&fixture, service);
            let mut harness = ModuleHarness::start(|_| handler.clone(), []).await;
            let health = handler.health().await;
            assert_eq!(health.status, HealthStatus::Ok);
            assert_eq!(health.summary.as_deref(), Some("Automations wait for your review after the restore."));
            let app = route(&mut harness, 1, Principal::Direct, true, None).await;
            let changes = fixture.module().rt.store().overview_changes();
            let watch = request(&mut harness, app, "flow.overview_watch", json!({})).await;
            assert!(
                row(&snapshot(&mut harness, watch).await)
                    .get("restore")
                    .is_none()
            );
            let (overview, details) = read_rows(&mut harness, app).await;
            assert!(row(&overview).get("restore").is_none());
            assert!(details.get("restore").is_none());
            assert_eq!(reads.load(Ordering::Relaxed), 0);

            let status = ok(&mut harness, app, STATUS, json!({})).await;
            let id = review_id(&status);
            assert_eq!(
                status["restore"],
                json!({"run":RUN,"review_id":id,"count":0,"missed":0})
            );
            let opened = snapshot(&mut harness, watch).await;
            let (overview, details) = read_rows(&mut harness, app).await;
            let shown = row(&overview);
            assert_eq!(shown, row(&opened));
            let disabled = json!({
                "by":"restore",
                "reason":"This automation was brought back from a backup and stays off until it's resumed.",
                "code":"restored",
            });
            assert_eq!(shown["disabled"], disabled);
            assert_eq!(details["disabled"], disabled);
            assert_eq!(
                shown["restore"],
                json!({
                    "run":RUN,"review_id":id,"would_resume":false,
                    "causes":[{"code":"restore_not_verified","group":"other"}],
                })
            );
            assert_eq!(details["restore"], shown["restore"]);
            assert_eq!(shown["allowed_actions"], json!([]));
            assert_eq!(details["allowed_actions"], json!([]));
            samples(&overview, &details);
            let filtered = ok(
                &mut harness,
                app,
                "flow.overview",
                json!({"agent_id":OWNER}),
            )
            .await;
            assert!(row(&filtered).get("restore").is_none());
            let enable = request(&mut harness, app, "flow.enable", json!({"flow_id":FLOW})).await;
            refused(&mut harness, app, enable, "restore_pending").await;
            assert_eq!(
                reads.load(Ordering::Relaxed),
                1,
                "rows must use only stored findings"
            );

            let mut bell = changes.subscribe();
            let page = ok(
                &mut harness,
                app,
                STATUS,
                json!({"run":RUN,"review_id":id,"offset":0}),
            )
            .await;
            assert_eq!(
                page,
                json!({"restore":status["restore"],"reminders":[],"next_offset":null})
            );
            assert_eq!(ok(&mut harness, app, STATUS, json!({})).await, status);
            tokio::select! {
                biased;
                _ = bell.changed() => panic!("the same review rang the overview bell"),
                _ = std::future::ready(()) => {}
            }

            // A provider change doesn't touch SQLite. The refused choice has
            // computed a valid new review and must wake the already open watch.
            home.store(true, Ordering::Relaxed);
            let stale = request(&mut harness, app, RESUME, decision(id, "switch_back_on")).await;
            refused(&mut harness, app, stale, "restore_changed").await;
            let changed = snapshot(&mut harness, watch).await;
            let changed = &row(&changed)["restore"];
            let changed_id = changed["review_id"].as_str().unwrap();
            assert_ne!(changed_id, id);
            assert_eq!(
                *changed,
                json!({"run":RUN,"review_id":changed_id,"would_resume":true})
            );

            switched = changed_id.to_owned();
            assert_eq!(
                ok(
                    &mut harness,
                    app,
                    RESUME,
                    decision(&switched, "switch_back_on")
                )
                .await,
                receipt(&switched, "switch_back_on")
            );
            assert!(
                row(&snapshot(&mut harness, watch).await)
                    .get("restore")
                    .is_none()
            );
            let (overview, details) = read_rows(&mut harness, app).await;
            assert!(row(&overview).get("restore").is_none());
            assert!(details.get("restore").is_none());
            assert_eq!(row(&overview)["state"], "disabled");
            assert_eq!(details["state"], "disabled");
            assert_eq!(row(&overview)["disabled"]["code"], "restored");
            assert_eq!(reads.load(Ordering::Relaxed), 4);
            let health = handler.health().await;
            assert_eq!(health.status, HealthStatus::Ok);
            assert_eq!(health.summary.as_deref(), Some("Automations wait for a restart after the restore."));
            harness.shutdown().await;
        },
    )
    .await;
    replay(fixture, &switched, "switch_back_on").await;
}

#[tokio::test]
async fn restore_review_wiring_omits_stale_rows_and_keeps_all_off() {
    let reads = Arc::new(AtomicUsize::new(0));
    let fixture = fixture(Arc::new(AtomicBool::new(true)), reads.clone());
    let mut before_restart = String::new();
    exercise_at(
        None,
        true,
        true,
        script(1, false),
        |_| {},
        async |service| {
            let mut harness = ModuleHarness::start(|_| registered(&fixture, service), []).await;
            let operator = route(&mut harness, 1, reserved("callosum"), false, None).await;
            let status = ok(&mut harness, operator, STATUS, json!({"run":RUN})).await;
            before_restart = review_id(&status).to_owned();
            let (overview, details) = read_rows(&mut harness, operator).await;
            assert_eq!(row(&overview)["restore"]["review_id"], before_restart);
            assert_eq!(details["restore"]["review_id"], before_restart);
            harness.shutdown().await;
        },
    )
    .await;

    let fixture = fixture.reopen();
    let mut kept = String::new();
    exercise_at(
        None,
        true,
        true,
        script(3, true),
        |_| {},
        async |service| {
            let mut harness = ModuleHarness::start(|_| registered(&fixture, service), []).await;
            let operator = route(&mut harness, 1, reserved("callosum"), false, None).await;
            let (overview, details) = read_rows(&mut harness, operator).await;
            assert!(row(&overview).get("restore").is_none());
            assert!(details.get("restore").is_none());
            let request_page = request(
                &mut harness,
                operator,
                STATUS,
                json!({"run":RUN,"review_id":before_restart,"offset":0}),
            )
            .await;
            refused(&mut harness, operator, request_page, "restore_changed").await;
            let opened = ok(&mut harness, operator, STATUS, json!({})).await;
            let page = ok(
                &mut harness,
                operator,
                STATUS,
                json!({"run":RUN,"review_id":review_id(&opened),"offset":0}),
            )
            .await;
            let id = review_id(&page);
            assert_eq!(id, before_restart);
            let (overview, details) = read_rows(&mut harness, operator).await;
            assert_eq!(row(&overview)["restore"]["review_id"], id);
            assert_eq!(details["restore"]["review_id"], id);

            // The same flow is still held, but its installation identity changed.
            fixture
                .module()
                .rt
                .store()
                .write(|tx| {
                    assert_eq!(
                        tx.execute(
                            "UPDATE installs SET install_id='changed-install' WHERE flow_id=?1",
                            [FLOW]
                        )?,
                        1
                    );
                    Ok(())
                })
                .unwrap();
            let (overview, details) = read_rows(&mut harness, operator).await;
            assert!(row(&overview).get("restore").is_none());
            assert!(details.get("restore").is_none());
            assert_eq!(reads.load(Ordering::Relaxed), 2);
            let stale = request(&mut harness, operator, RESUME, decision(id, "keep_all_off")).await;
            refused(&mut harness, operator, stale, "restore_changed").await;
            assert_eq!(reads.load(Ordering::Relaxed), 2);

            let updated = ok(&mut harness, operator, STATUS, json!({})).await;
            kept = review_id(&updated).to_owned();
            assert_ne!(kept, id);
            assert_eq!(
                ok(
                    &mut harness,
                    operator,
                    RESUME,
                    decision(&kept, "keep_all_off")
                )
                .await,
                receipt(&kept, "keep_all_off")
            );
            harness.shutdown().await;
        },
    )
    .await;
    replay(fixture, &kept, "keep_all_off").await;
}

fn scope(kind: ScopeKind, attrs: ScopeAttributes) -> ScopeStamp {
    ScopeStamp::new(reserved(caller::CORE_MODULE), "restore-test-scope", 1, kind)
        .with_attributes(attrs)
        .with_owner_authorized(true)
}

#[tokio::test]
async fn restore_review_wiring_refuses_other_routes_duplicate_keys_and_failed_start() {
    let reads = Arc::new(AtomicUsize::new(0));
    let fixture = fixture(Arc::new(AtomicBool::new(true)), reads.clone());
    exercise_at(None, true, true, vec![], |_| {}, async |service| {
        let handler = registered(&fixture, service);
        let mut harness = ModuleHarness::start(|_| handler.clone(), []).await;
        let operator = route(&mut harness, 1, reserved("callosum"), false, None).await;
        let cases = [
            (reserved(caller::CORE_MODULE), false, None, "not_permitted"),
            (reserved("entorhinal"), false, None, "not_permitted"),
            (Principal::Unverified, true, None, "not_permitted"),
            (Principal::Direct, false, None, "operator_carrier_required"),
            (Principal::Direct, false, Some(scope(ScopeKind::Head, ScopeAttributes::new()
                .with_agent_id(Some(OWNER.into())))), "not_permitted"),
            (reserved("basal"), false, Some(scope(ScopeKind::Ephemeral, ScopeAttributes::new()
                .with_run_id(Some("program-run".into())))), "not_permitted"),
            (reserved("basal"), false, Some(scope(ScopeKind::Ephemeral, ScopeAttributes::new()
                .with_flow_id(Some(FLOW.into())))), "flow_scope_not_supported"),
            (reserved("callosum"), true, Some(scope(ScopeKind::Head, ScopeAttributes::new())),
                "not_permitted"),
        ];
        for (index, (principal, stamp, scope, code)) in cases.into_iter().enumerate() {
            let caller = route(&mut harness, index as u16 + 2, principal, stamp, scope).await;
            let status = request(&mut harness, caller, STATUS, json!({"run":RUN})).await;
            refused(&mut harness, caller, status, code).await;
            let resume = request(&mut harness, caller, RESUME, decision("review", "keep_all_off")).await;
            refused(&mut harness, caller, resume, code).await;
        }

        for (frame, code) in [
            (format!(r#"{{"method":"{STATUS}","params":{{"run":"other","run":"{RUN}"}}}}"#), "invalid_params"),
            (format!(r#"{{"method":"{STATUS}","params":{{"run":"{RUN}","review_id":"review","offset":1,"offset":0}}}}"#), "invalid_params"),
            (format!(r#"{{"method":"{RESUME}","params":{{"run":"{RUN}","review_id":"review","choice":"switch_back_on","choice":"keep_all_off"}}}}"#), "invalid_params"),
            (format!(r#"{{"method":"{STATUS}","params":{{}},"params":{{}}}}"#), "invalid_request"),
        ] {
            let corr = harness.send_request(operator, frame.into_bytes()).await;
            refused(&mut harness, operator, corr, code).await;
        }

        *lock(&handler.phase) = Phase::Failed(StartupFailure::other("synthetic open failure".into()));
        let status = request(&mut harness, operator, STATUS, json!({"run":RUN})).await;
        refused(&mut harness, operator, status, "store_unavailable").await;
        let resume = request(&mut harness, operator, RESUME, decision("review", "keep_all_off")).await;
        refused(&mut harness, operator, resume, "store_unavailable").await;
        assert_eq!(reads.load(Ordering::Relaxed), 0);
        harness.shutdown().await;
    }).await;
}

fn samples(overview: &Value, details: &Value) {
    use sha2::{Digest, Sha256};
    use std::collections::BTreeSet;

    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/restore-rows-v1-pretag");
    let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some();
    let mut sums = String::new();
    for (name, value) in [("details.json", details), ("overview.json", overview)] {
        let mut value = value.clone();
        crate::phone_vector_rows::strip_new_phone_fields_in_all(&mut value);
        let text = serde_json::to_string_pretty(&value).unwrap() + "\n";
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(text.as_bytes())));
        if write {
            std::fs::write(dir.join(name), &text).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(dir.join(name)).unwrap(),
            text,
            "{name}"
        );
    }
    if write {
        std::fs::write(dir.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        sums
    );
    let names = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        names,
        ["README.md", "SHA256SUMS", "details.json", "overview.json"]
            .map(str::to_owned)
            .into()
    );
}
