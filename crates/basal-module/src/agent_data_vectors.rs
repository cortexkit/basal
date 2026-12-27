//! Captures the real agent-data service's responses and ERROR frames.

use std::fs;
use std::path::Path;
use std::time::Duration;

use basal_core::cards::Decision;
use cortexkit_role_agent_data::Op;
use cortexkit_role_agent_data::errors::{ErrorBody, RefusalCode, allowed_refusals};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subc_client_rs::test_support::{BindIdentity, FrameType, ModuleHarness, RouteTarget};
use subc_client_rs::{RouteBindRequest, RouteHandle};
use subc_protocol::Principal;

use super::carried_tests::{WaitingPeer, params as carried_params};
use super::{AGENT, BACK, CUT, Computer, FakeDoor, REF_KIND, seal, with_stream_format};
use crate::serve::BasalHandler;

const EMPTY_CUT: &str = "dddddddddddddddddddddddddddddddd";
const REFUSAL_CUT: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
const FLOW: &str = "f-vector";

struct Service {
    harness: ModuleHarness,
    route: RouteHandle,
    exchanges: Vec<Value>,
}

impl Service {
    async fn start(computer: &Computer) -> Self {
        let handler = BasalHandler::ready_test(computer.module.clone());
        let mut harness = ModuleHarness::start(|_| handler, []).await;
        let route = Self::bind(&mut harness, 1, "entorhinal").await;
        Self {
            harness,
            route,
            exchanges: Vec::new(),
        }
    }

    async fn bind(harness: &mut ModuleHarness, channel: u16, principal: &str) -> RouteHandle {
        harness
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(channel, 1),
                    RouteTarget::InternalService {
                        module_id: "basal".into(),
                        service_id: cortexkit_role_agent_data::SERVICE_ID.into(),
                    },
                    BindIdentity::new("test", "agent-data-vectors"),
                )
                .with_principal(Principal::Reserved {
                    module_id: principal.into(),
                }),
            )
            .await
    }

    async fn exchange(
        &mut self,
        route: RouteHandle,
        name: &str,
        op: Op,
        cut: &str,
    ) -> Result<Value, ErrorBody> {
        let refs = json!([{"ref_kind": REF_KIND, "ref": AGENT}]);
        let params = match op {
            Op::Describe => json!({}),
            Op::Busy => json!({"refs": refs}),
            Op::Release => json!({"refs": refs, "cutId": cut, "holder": "holder-test-receiver"}),
            _ => json!({"refs": refs, "cutId": cut}),
        };
        self.send(route, name, op, params).await
    }

    /// Sends one request with the given params and records the exchange.
    async fn send(
        &mut self,
        route: RouteHandle,
        name: &str,
        op: Op,
        params: Value,
    ) -> Result<Value, ErrorBody> {
        let request = json!({"method": op.method(), "params": params});
        let corr = self
            .harness
            .send_request(route, serde_json::to_vec(&request).unwrap())
            .await;
        let frame = self.harness.read_reply(route, corr).await;
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        match frame.header.ty {
            FrameType::Response => {
                let result = &body["result"];
                assert!(result.is_object(), "{name}: missing result object: {body}");
                self.exchanges
                    .push(json!({"name": name, "request": request, "reply": body}));
                Ok(result.clone())
            }
            FrameType::Error => {
                let error: ErrorBody = serde_json::from_value(body.clone()).unwrap();
                assert!(
                    allowed_refusals(op).contains(&error.code),
                    "{name}: {} is not allowed for {}",
                    error.code.as_str(),
                    op.method(),
                );
                error.typed_detail().unwrap();
                self.exchanges
                    .push(json!({"name": name, "request": request, "error": body}));
                Err(error)
            }
            ty => panic!("{name}: expected RESPONSE or ERROR, got {ty:?}"),
        }
    }

    async fn ok(&mut self, name: &str, op: Op, cut: &str) -> Value {
        self.exchange(self.route, name, op, cut)
            .await
            .unwrap_or_else(|error| panic!("{name}: {error:?}"))
    }

    async fn ok_with(&mut self, name: &str, op: Op, params: Value) -> Value {
        self.send(self.route, name, op, params)
            .await
            .unwrap_or_else(|error| panic!("{name}: {error:?}"))
    }

    async fn finish(mut self) -> Vec<Value> {
        self.harness.shutdown().await;
        self.exchanges
    }
}

fn live_run(computer: &Computer) {
    computer.exec(
        "INSERT INTO run_snapshots(flow_id,flow_version,code_hash,script,manifest)
           SELECT flow_id,version,code_hash,script,manifest FROM installs WHERE flow_id='f-vector';
         INSERT INTO live_runs(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,attempt,admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,deadline_ms,self_input,params_input,grant_guards,end_instance)
           SELECT 'run-vector',flow_id,flow_version,snapshot_id,'t-vector','schedule','{}',1,20,2,0,0,0,600000,'null','null','null',0 FROM run_snapshots WHERE flow_id='f-vector';",
    );
}

fn assert_busy(error: ErrorBody, reason: &str) {
    assert_eq!(error.code, RefusalCode::Busy);
    assert_eq!(error.detail.unwrap()["refs"][0]["reason_code"], reason);
}

async fn flow_move() -> (Vec<Value>, Vec<Value>) {
    let door = FakeDoor::new();
    let source = Computer::new("vectors-flows-source", &door);
    let receiver = Computer::new("vectors-flows-receiver", &door);
    source.flow(FLOW);
    source.exec(
        "INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at)
           VALUES ('f-vector','synthetic.event','event-vector','{}','backlog',5)",
    );
    let mut sender = Service::start(&source).await;
    let mut target = Service::start(&receiver).await;

    sender.ok("describe", Op::Describe, CUT).await;
    assert_eq!(
        sender.ok("busy-with-flows", Op::Busy, CUT).await,
        json!({"refs": [{"state": "idle"}]}),
    );
    let prepared = sender.ok("prepare-with-flows", Op::Prepare, CUT).await;
    assert_eq!(prepared["items"].as_array().unwrap().len(), 1);
    sender.ok("export-with-flows", Op::Export, CUT).await;
    seal(&door, CUT, &prepared);

    assert_eq!(
        target.ok("diverged-at-cut", Op::Diverged, CUT).await,
        json!({"refs": [{"state": "at_cut"}]}),
    );
    let imported = target.ok("import-with-drops", Op::Import, CUT).await;
    assert_eq!(imported["items"][0]["dropped"], json!({"queued_event": 1}));
    target.ok("activate-with-flows", Op::Activate, CUT).await;
    assert_eq!(
        sender.ok("release-enforced", Op::Release, CUT).await,
        json!({"enforced": true}),
    );
    (sender.finish().await, target.finish().await)
}

async fn empty_move() -> (Vec<Value>, Vec<Value>) {
    let door = FakeDoor::new();
    let source = Computer::new("vectors-empty-source", &door);
    let receiver = Computer::new("vectors-empty-receiver", &door);
    let mut sender = Service::start(&source).await;
    let mut target = Service::start(&receiver).await;

    assert_eq!(
        sender.ok("busy-without-flows", Op::Busy, EMPTY_CUT).await,
        json!({"refs": [{"state": "idle"}]}),
    );
    let prepared = sender.ok("prepare-empty", Op::Prepare, EMPTY_CUT).await;
    assert_eq!(prepared, json!({"items": [], "external": []}));
    assert_eq!(
        sender.ok("export-empty", Op::Export, EMPTY_CUT).await,
        json!({"items": []}),
    );
    seal(&door, EMPTY_CUT, &prepared);

    assert_eq!(
        target.ok("import-empty", Op::Import, EMPTY_CUT).await,
        json!({"items": []}),
    );
    assert_eq!(
        target.ok("activate-empty", Op::Activate, EMPTY_CUT).await,
        json!({})
    );
    assert!(receiver.sql("SELECT flow_id FROM flows").is_empty());
    (sender.finish().await, target.finish().await)
}

async fn source_refusals() -> Vec<Value> {
    let door = FakeDoor::new();
    let source = Computer::new("vectors-source-refusals", &door);
    let mut sender = Service::start(&source).await;
    let code_hash = source.install_draft(FLOW);
    let card = source
        .module
        .rt
        .record_card(FLOW, 1, &code_hash, AGENT, "{}")
        .unwrap();
    let error = sender
        .exchange(
            sender.route,
            "prepare-approval-open",
            Op::Prepare,
            REFUSAL_CUT,
        )
        .await
        .unwrap_err();
    assert_busy(error, "approval_open");

    source
        .module
        .rt
        .decide_card(&card.card_id, Decision::Approve, "core:card")
        .unwrap();
    live_run(&source);
    let error = sender
        .exchange(sender.route, "prepare-run-active", Op::Prepare, REFUSAL_CUT)
        .await
        .unwrap_err();
    assert_busy(error, "run_active");
    source.exec("DELETE FROM live_runs WHERE run_id='run-vector'");

    sender
        .ok("prepare-before-early-release", Op::Prepare, REFUSAL_CUT)
        .await;
    let error = sender
        .exchange(
            sender.route,
            "release-before-export",
            Op::Release,
            REFUSAL_CUT,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::InvalidState);
    assert_eq!(error.detail.unwrap(), json!({"step": "prepared"}));

    let other_route = Service::bind(&mut sender.harness, 2, "broca").await;
    let error = sender
        .exchange(
            other_route,
            "describe-wrong-caller",
            Op::Describe,
            REFUSAL_CUT,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::CallerForbidden);
    sender
        .finish()
        .await
        .into_iter()
        .filter(|case| case.get("error").is_some())
        .collect()
}

async fn clean_import_and_receiver_refusals() -> (Vec<Value>, Vec<Value>) {
    let door = FakeDoor::new();
    let source = Computer::new("vectors-clean-source", &door);
    let receiver = Computer::new("vectors-clean-receiver", &door);
    let clash = Computer::new("vectors-clash-receiver", &door);
    source.flow(FLOW);
    let mut sender = Service::start(&source).await;
    let mut target = Service::start(&receiver).await;
    let mut conflicting = Service::start(&clash).await;

    let prepared = sender.ok("prepare-clean", Op::Prepare, BACK).await;
    sender.ok("export-clean", Op::Export, BACK).await;
    seal(&door, BACK, &prepared);
    sender.finish().await;

    let imported = target.ok("import-without-drops", Op::Import, BACK).await;
    let items = imported["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert!(items[0].get("dropped").is_none());
    let clean = std::mem::take(&mut target.exchanges);

    // Import stages the incoming flow; a local flow can still start a run before activation.
    receiver.flow(FLOW);
    live_run(&receiver);
    let error = target
        .exchange(target.route, "activate-run-active", Op::Activate, BACK)
        .await
        .unwrap_err();
    assert_busy(error, "run_active");

    clash.exec("INSERT INTO flows(flow_id,owner,created_at) VALUES ('f-vector','agent_other',1)");
    let error = conflicting
        .exchange(conflicting.route, "import-flow-id-clash", Op::Import, BACK)
        .await
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::LocalAdvanced);
    assert!(error.message.contains(FLOW) && error.message.contains("agent_other"));
    let mut refusals = target.finish().await;
    refusals.extend(conflicting.finish().await);
    (clean, refusals)
}

async fn collect_vectors() -> [(&'static str, Vec<Value>); 7] {
    let (source_flows, receiver_flows) = flow_move().await;
    let (source_empty, receiver_empty) = empty_move().await;
    let (receiver_clean, receiver_refusals) = clean_import_and_receiver_refusals().await;
    let source_refusals = source_refusals().await;
    [
        ("receiver-clean.json", receiver_clean),
        ("receiver-empty.json", receiver_empty),
        ("receiver-flows.json", receiver_flows),
        ("receiver-refusals.json", receiver_refusals),
        ("source-empty.json", source_empty),
        ("source-flows.json", source_flows),
        ("source-refusals.json", source_refusals),
    ]
}

/// Compares the captured exchanges with the files in `folder` byte for
/// byte, together with a `SHA256SUMS` over its README and those files. With
/// `BASAL_WRITE_VECTORS=1` the files are written first.
fn match_folder(folder: &str, vectors: Vec<(&str, Vec<Value>)>) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(folder);
    let write = std::env::var("BASAL_WRITE_VECTORS").as_deref() == Ok("1");
    let check = |name, contents: &str| {
        let path = root.join(name);
        if write {
            fs::write(&path, contents).unwrap();
        }
        assert_eq!(
            fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display())),
            contents,
            "{name} differs from the service; see the vector README for regeneration",
        );
    };

    let readme = fs::read(root.join("README.md")).unwrap();
    let mut sums = format!("{:x}  README.md\n", Sha256::digest(readme));
    for (name, exchanges) in vectors {
        let contents = format!("{}\n", serde_json::to_string_pretty(&exchanges).unwrap());
        check(name, &contents);
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(contents)));
    }
    check("SHA256SUMS", &sums);
}

#[tokio::test]
async fn basal_agent_data_vectors_match_service() {
    // Only a hang guard: capture took over 30 s on a loaded macOS runner,
    // where every store commit is a full flush to disk.
    let vectors = tokio::time::timeout(Duration::from_secs(120), collect_vectors())
        .await
        .expect("agent-data service did not finish capturing vectors");
    match_folder("basal-agent-data-v2-pretag", vectors.into());
}

// ---- archive and restore ------------------------------------------------

/// The cut the archive was sealed under.
const ARCHIVE_CUT: &str = "ffffffffffffffffffffffffffffffff";
/// The archive file's id.
const ARCHIVE_ID: &str = "fedcba9876543210fedcba9876543210";
/// The restore that reopens the archived flows on the archiving computer,
/// and the one that writes them on another computer.
const RESTORE: &str = "abababababababababababababababab";
/// A restore on the archiving computer that is aborted after its import.
const ABORTED_RESTORE: &str = "acacacacacacacacacacacacacacacac";

fn agent_refs() -> Value {
    json!([{"ref_kind": REF_KIND, "ref": AGENT}])
}

fn restore_params(cut: &str) -> Value {
    json!({"refs": agent_refs(), "cutId": cut, "sourceCutId": ARCHIVE_CUT})
}

/// `flow.install` of a new version of the archived flow, from the agent's
/// own route, recorded as the op's ERROR body (`code`, `message`, `detail`).
fn reinstall_while_archived(computer: &Computer) -> Value {
    let manifest = json!({"id": FLOW, "version": 2, "state_epoch": 1,
        "explanation": "Exercises a moved flow's schedule for a test, without other effects.",
        "purpose": "Agent move test", "trigger": {"schedule": {"interval": "1m"}}});
    let params = json!({"script": "return 'f-vector v2';", "manifest": manifest.to_string()});
    let error = computer
        .module
        .handle(&computer.agent(), "flow.install", params.clone())
        .unwrap_err();
    assert_eq!(error.code, "agent_archived");
    json!({
        "name": "reinstall-while-archived",
        "caller": {"agent_id": AGENT, "scope_kind": "head"},
        "request": {"method": "flow.install", "params": params},
        "error": {"code": error.code, "message": error.message, "detail": error.detail},
    })
}

async fn collect_archive_vectors() -> Vec<(&'static str, Vec<Value>)> {
    let door = FakeDoor::new();
    let source = Computer::new("vectors-archive-source", &door);
    let elsewhere = Computer::new("vectors-archive-elsewhere", &door);
    source.flow(FLOW);
    let mut here = Service::start(&source).await;
    let mut there = Service::start(&elsewhere).await;

    here.ok("describe", Op::Describe, ARCHIVE_CUT).await;
    let prepared = here.ok("prepare", Op::Prepare, ARCHIVE_CUT).await;
    assert_eq!(prepared["items"][0]["format"], "basal-flows/2");
    here.ok("export", Op::Export, ARCHIVE_CUT).await;
    seal(&door, ARCHIVE_CUT, &prepared);
    let archive = json!({"refs": agent_refs(), "cutId": ARCHIVE_CUT, "archive": ARCHIVE_ID});
    for name in ["release-archive", "release-archive-repeat"] {
        assert_eq!(
            here.ok_with(name, Op::Release, archive.clone()).await,
            json!({"enforced": true})
        );
    }
    let source_archive = std::mem::take(&mut here.exchanges);
    let reinstall = vec![reinstall_while_archived(&source)];

    // Entorhinal publishes the archive's items again under each restore's
    // own cut.
    for cut in [RESTORE, ABORTED_RESTORE] {
        seal(&door, cut, &prepared);
    }

    let prepare_restore =
        json!({"refs": agent_refs(), "cutId": RESTORE, "sourceCutId": ARCHIVE_CUT});
    let error = here
        .send(
            here.route,
            "prepare-with-source-cut-id",
            Op::Prepare,
            prepare_restore,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::InvalidRequest);
    let refusals = std::mem::take(&mut here.exchanges);

    here.ok_with("import", Op::Import, restore_params(ABORTED_RESTORE))
        .await;
    here.ok_with(
        "abort-after-import",
        Op::Abort,
        restore_params(ABORTED_RESTORE),
    )
    .await;
    assert_eq!(
        source.sql("SELECT kind FROM agent_move_holds"),
        ["archived"]
    );
    let restore_abort = std::mem::take(&mut here.exchanges);

    assert_eq!(
        here.ok("diverged-at-cut", Op::Diverged, RESTORE).await,
        json!({"refs": [{"state": "at_cut"}]})
    );
    here.ok_with("import", Op::Import, restore_params(RESTORE))
        .await;
    assert_eq!(
        here.ok_with("activate-reopens", Op::Activate, restore_params(RESTORE))
            .await,
        json!({})
    );
    // Approvals intact and the flow enabled as before the archive.
    assert_eq!(
        source.sql("SELECT flow_id||':'||state FROM flows"),
        ["f-vector:enabled"]
    );
    assert_eq!(source.sql("SELECT state FROM installs"), ["approved"]);
    assert!(source.sql("SELECT kind FROM agent_move_holds").is_empty());
    let restore_here = here.finish().await;

    assert_eq!(
        there.ok("diverged-at-cut", Op::Diverged, RESTORE).await,
        json!({"refs": [{"state": "at_cut"}]})
    );
    there
        .ok_with("import", Op::Import, restore_params(RESTORE))
        .await;
    there
        .ok_with(
            "activate-flows-wait-for-approval",
            Op::Activate,
            restore_params(RESTORE),
        )
        .await;
    assert_eq!(
        elsewhere.sql("SELECT flow_id||':'||state||':'||disabled_by FROM flows"),
        ["f-vector:disabled:move"]
    );
    assert_eq!(elsewhere.sql("SELECT state FROM installs"), ["validated"]);
    let restore_elsewhere = there.finish().await;

    vec![
        ("refusals.json", refusals),
        ("reinstall-while-archived.json", reinstall),
        ("restore-abort.json", restore_abort),
        ("restore-elsewhere.json", restore_elsewhere),
        ("restore-same-computer.json", restore_here),
        ("source-archive.json", source_archive),
    ]
}

#[tokio::test]
async fn basal_agent_data_archive_vectors_match_service() {
    // Only a hang guard, as for the v1 capture.
    let vectors = tokio::time::timeout(Duration::from_secs(120), collect_archive_vectors())
        .await
        .expect("agent-data service did not finish capturing archive vectors");
    match_folder("basal-agent-data-archive-v2-pretag", vectors);
}

async fn collect_carried_vectors() -> Vec<(&'static str, Vec<Value>)> {
    let door = FakeDoor::new();
    let source = Computer::new("vectors-carried-source", &door);
    source.flow(FLOW);
    let mut sender = Service::start(&source).await;
    let prepare = sender.ok("prepare", Op::Prepare, CUT).await;
    sender.ok("export", Op::Export, CUT).await;
    sender.finish().await;
    let item = &prepare["items"][0];

    // Both receivers can read the original stream, but neither cut is
    // sealed in the stand-in: a cut read cannot satisfy either import.
    let late = Computer::with_transport("vectors-late", &door, WaitingPeer::at(CUT));
    let moved = Computer::new("vectors-carried-move", &door);
    let mut late_route = Service::start(&late).await;
    let mut move_route = Service::start(&moved).await;
    late_route.ok("describe", Op::Describe, CUT).await;
    for (receiver, route, kind, cut) in [
        (&late, &mut late_route, "late", CUT),
        (&moved, &mut move_route, "move", BACK),
    ] {
        let params = carried_params(kind, cut, item);
        if kind == "move" {
            assert_eq!(
                route
                    .ok_with("diverged", Op::Diverged, params.clone())
                    .await,
                json!({"refs":[{"state":"at_cut"}]})
            );
        }
        let imported = route.ok_with("import", Op::Import, params.clone()).await;
        assert_eq!(imported["items"][0]["sessionRef"], item["sessionRef"]);
        assert!(receiver.sql("SELECT flow_id FROM flows").is_empty());
        assert_eq!(
            route.ok_with("activate", Op::Activate, params).await,
            json!({})
        );
        assert_eq!(
            receiver.sql("SELECT flow_id||':'||state||':'||disabled_by FROM flows"),
            ["f-vector:disabled:move"]
        );
    }
    let (late, moved) = (late_route.finish().await, move_route.finish().await);

    let mut trimmed = Service::start(&source).await;
    let mut params = carried_params("move", REFUSAL_CUT, item);
    params["carried"]["streams"][0]["floor"] = json!(1);
    let error = trimmed
        .send(trimmed.route, "trimmed-stream", Op::Import, params)
        .await
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::FloorUnsupported);
    vec![
        ("late.json", late),
        ("move.json", moved),
        ("refusals.json", trimmed.finish().await),
    ]
}

#[tokio::test]
async fn basal_agent_data_carried_vectors_match_service() {
    let vectors = tokio::time::timeout(Duration::from_secs(120), collect_carried_vectors())
        .await
        .expect("agent-data service did not finish capturing carried vectors");
    match_folder("basal-agent-data-carried-v2-pretag", vectors);
}

fn legacy_result(exchanges: &str, name: &str) -> Value {
    let vectors: Vec<Value> = serde_json::from_str(exchanges).unwrap();
    vectors
        .into_iter()
        .find(|exchange| exchange["name"] == name)
        .unwrap()["reply"]["result"]
        .clone()
}

fn seed_legacy_stream(source: &Computer, door: &FakeDoor, cut: &str, item: &Value) {
    // The legacy test vectors record the stream digest, not the payload. Rebuild
    // the synthetic flow with the old header and verify it against that digest.
    let bytes = source
        .module
        .rt
        .store()
        .read(|c| basal_core::agent_move::encode(c, AGENT, cut))
        .unwrap()
        .unwrap();
    let bytes = with_stream_format(&bytes, "basal-flows/1");
    assert_eq!(item["digest"], format!("{:x}", Sha256::digest(&bytes)));
    assert_eq!(item["endOffset"], bytes.len());
    door.replace(item["sessionRef"].as_str().unwrap(), bytes);
}

fn replay_legacy_receiver(receiver: &Computer, exchanges: &str) {
    for exchange in serde_json::from_str::<Vec<Value>>(exchanges).unwrap() {
        let request = &exchange["request"];
        let name = &exchange["name"];
        let reply = receiver
            .call(
                request["method"].as_str().unwrap(),
                request["params"].clone(),
            )
            .unwrap_or_else(|error| panic!("{name}: {error:?}"));
        assert_eq!(reply, exchange["reply"]["result"], "{name}");
    }
    assert_eq!(
        receiver.sql("SELECT flow_id||':'||state||':'||disabled_by FROM flows"),
        ["f-vector:disabled:move"]
    );
}

#[test]
fn tagged_legacy_vectors_still_import_move_archive_and_carried_streams() {
    let door = FakeDoor::new();
    let source = Computer::new("legacy-vector-source", &door);
    source.flow(FLOW);
    source.exec(
        "INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at)
           VALUES ('f-vector','synthetic.event','event-vector','{}','backlog',5)",
    );
    let prepared = legacy_result(
        include_str!("../../../test-vectors/basal-agent-data-v1/source-flows.json"),
        "prepare-with-flows",
    );
    seed_legacy_stream(&source, &door, CUT, &prepared["items"][0]);
    seal(&door, CUT, &prepared);
    replay_legacy_receiver(
        &Computer::new("legacy-vector-move", &door),
        include_str!("../../../test-vectors/basal-agent-data-v1/receiver-flows.json"),
    );

    source.exec("DELETE FROM event_receipts");
    let prepared = legacy_result(
        include_str!("../../../test-vectors/basal-agent-data-archive-v1/source-archive.json"),
        "prepare",
    );
    seed_legacy_stream(&source, &door, ARCHIVE_CUT, &prepared["items"][0]);
    seal(&door, RESTORE, &prepared);
    replay_legacy_receiver(
        &Computer::new("legacy-vector-archive", &door),
        include_str!("../../../test-vectors/basal-agent-data-archive-v1/restore-elsewhere.json"),
    );

    let door = FakeDoor::new(); // No sealed cut supplies this carried stream.
    let carried = include_str!("../../../test-vectors/basal-agent-data-carried-v1/move.json");
    let imported = legacy_result(carried, "import");
    seed_legacy_stream(&source, &door, CUT, &imported["items"][0]);
    replay_legacy_receiver(&Computer::new("legacy-vector-carried", &door), carried);
}
