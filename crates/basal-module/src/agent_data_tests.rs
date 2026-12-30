//! The `agent-data/v1` participant end to end, on two computers that share
//! one door. Requests are Entorhinal's own published samples
//! (`test-vectors/entorhinal-agent-data-requests-v1`), replayed with basal's
//! ref kind.

use std::sync::Arc;

use basal_core::replacement_decision::ReplacementDecision;
use basal_core::{Config, Durability, InstallRequest, NoHooks};
use basal_host::door::FakeDoor;
use basal_host::mock::MockHost;
use basal_host::{MockCatalog, MockConsent};
use cortexkit_role_agent_data::Op;
use cortexkit_role_agent_data::errors::{ErrorBody, RefusalCode, allowed_refusals};
use serde_json::{Value, json};

use super::*;
use crate::caller::Caller;
use crate::dryrun::DryRunConfig;
use crate::engine::EngineConfig;
use crate::module::{Hosts, Module, ModuleConfig};
use crate::pool::{PoolConfig, Spawn};
use crate::process::WorkerLaunch;
use crate::process::{SpawnError, WorkerProcess};

#[path = "agent_data_vectors.rs"]
mod vectors;

#[path = "agent_data_archive_tests.rs"]
mod archive;

#[path = "agent_data_carried_tests.rs"]
mod carried_tests;

#[path = "agent_data_restored_use_tests.rs"]
mod restored_use_tests;

#[path = "agent_data_version_tests.rs"]
mod version_tests;

#[path = "agent_data_waiting_tests.rs"]
mod waiting_tests;

#[path = "agent_data_replacement_tests.rs"]
mod replacement_tests;

#[path = "card_renewal_tests.rs"]
mod card_renewal_tests;

const AGENT: &str = "agent_0123456789abcdef";
const SAMPLES: &str =
    include_str!("../../../test-vectors/entorhinal-agent-data-requests-v1/new-format.json");

#[test]
fn a_residence_hold_blocks_notice_delivery_but_allows_removal() {
    use basal_core::agent_move::residence;
    use basal_host::residence::{Location, LocationFacts};

    let computer = Computer::new("residence-cut-id", &FakeDoor::new());
    computer.flow("f-alpha");
    let rt = &computer.module.rt;
    let now = rt.config().clock.now_ms();
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO outbox(at,kind,flow_id,body,bus_retry_at)
                 VALUES (?1,'flow.owner_notice','f-alpha',?2,?1), (?1,'flow.owner_cards','',?3,?1)",
                rusqlite::params![
                    now,
                    json!({"notice_id":"notice-held"}).to_string(),
                    json!({"notice_id":"card-held","agent_id":AGENT}).to_string(),
                ],
            )?;
            Ok(())
        })
        .unwrap();
    let held_notices = || {
        rt.pending_bus_events(64)
            .unwrap()
            .into_iter()
            .filter(|event| matches!(event.message_id.as_str(), "notice-held" | "card-held"))
            .count()
    };
    assert_eq!(held_notices(), 2);
    let held = rt
        .store()
        .write(|tx| {
            residence::apply(
                tx,
                AGENT,
                &residence::snapshot(tx, AGENT)?,
                &LocationFacts {
                    location: Location::Elsewhere(9),
                    holder: None,
                    cut_id: None,
                    moving: false,
                },
                false,
                rt.config().clock.now_ms(),
                &rt.config().schedule,
            )?;
            agent_move::hold(tx, AGENT)
        })
        .unwrap()
        .unwrap();
    let agent_move::Hold::Moved { cut_id, .. } = held else {
        panic!("expected a residence hold");
    };
    assert!(cut_id.ends_with(":9"));
    assert!(cortexkit_role_agent_data::refs::check_cut_id(&cut_id).is_err());
    assert_eq!(held_notices(), 0);
    assert_eq!(
        computer
            .module
            .handle(
                &Caller::Operator,
                "flow.uninstall",
                json!({"flow_id":"f-alpha"}),
            )
            .unwrap()["changed"],
        true
    );
}

#[test]
fn carried_trimmed_stream_refuses_before_reading() {
    let door = FakeDoor::new();
    let receiver = Computer::new("carried-floor", &door);
    let params = json!({
        "refs":[{"ref_kind":"agent", "ref":AGENT}],
        "cutId":"00000000000000000000000000000002",
        "carried":{
            "kind":"move", "agent_id":AGENT, "streams":[{
                "sessionRef":"00000000000000000000000000000001",
                "floor":1, "end":42, "digest":"a".repeat(64)
            }]
        }
    });
    for op in [Op::Import, Op::Diverged] {
        let error = receiver.call(op.method(), params.clone()).unwrap_err();
        assert_eq!(error.code.as_str(), "floor_unsupported");
    }
    assert!(door.calls().is_empty());
}

struct NoWorkers;
impl Spawn for NoWorkers {
    fn spawn(&self) -> Result<WorkerProcess, SpawnError> {
        Err(SpawnError::Exec("no workers in agent-data tests".into()))
    }
}

struct Computer {
    module: Arc<Module>,
    host: MockHost,
    consent: MockConsent,
    catalog: MockCatalog,
    transport: Arc<dyn Transport>,
    restored: bool,
    dir: std::path::PathBuf,
    _cleanup: TestDirectory,
}

struct TestDirectory(std::path::PathBuf);

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Computer {
    fn new(tag: &str, door: &Arc<FakeDoor>) -> Self {
        Self::with_transport(tag, door, Arc::new(crate::unconfigured::NoWaitingTransport))
    }

    fn with_transport(tag: &str, door: &Arc<FakeDoor>, transport: Arc<dyn Transport>) -> Self {
        let dir = basal_core::test_support::timestamp_scratch("agent-data", tag);
        std::fs::create_dir_all(&dir).unwrap();
        let catalog = MockCatalog::standard();
        catalog.add_named_agent(AGENT, "Moved agent");
        let consent = MockConsent::new();
        let host = MockHost::new();
        let module = Self::start_module(
            &dir,
            door,
            transport.clone(),
            &host,
            &catalog,
            Arc::new(consent.clone()),
            None,
        );
        Self {
            module,
            host,
            consent,
            catalog,
            transport,
            restored: false,
            _cleanup: TestDirectory(dir.clone()),
            dir,
        }
    }

    fn restart(self, door: &Arc<FakeDoor>) -> Self {
        let restored = self.restored;
        self.restart_with(door, restored, None, |_| {})
    }

    fn reopen(self, door: &Arc<FakeDoor>, decision: &ReplacementDecision) -> Self {
        let restored = self.restored;
        self.restart_with(door, restored, Some(decision), |_| {})
    }

    fn restart_with(
        self,
        door: &Arc<FakeDoor>,
        restored: bool,
        replacement: Option<&ReplacementDecision>,
        offline: impl FnOnce(&Path),
    ) -> Self {
        let Self {
            module,
            host,
            catalog,
            consent,
            transport,
            dir,
            _cleanup,
            ..
        } = self;
        drop(module);
        offline(&dir);
        let adapter: Arc<dyn basal_host::Consent> = if restored {
            Arc::new(basal_host::core_consent::CoreConsent::new(
                transport.clone(),
            ))
        } else {
            Arc::new(consent.clone())
        };
        let module = Self::start_module(
            &dir,
            door,
            transport.clone(),
            &host,
            &catalog,
            adapter,
            replacement,
        );
        Self {
            module,
            host,
            catalog,
            consent,
            transport,
            restored,
            dir,
            _cleanup,
        }
    }

    fn start_module(
        dir: &Path,
        door: &Arc<FakeDoor>,
        transport: Arc<dyn Transport>,
        host: &MockHost,
        catalog: &MockCatalog,
        consent: Arc<dyn basal_host::Consent>,
        replacement: Option<&ReplacementDecision>,
    ) -> Arc<Module> {
        let mut pool = PoolConfig::new("missing", WorkerLaunch::Plain);
        pool.warm_spares = 0;
        let config = ModuleConfig {
            store_path: dir.join("store.db"),
            durability: Durability::throwaway(),
            runtime: Config {
                clock: basal_core::Clock::manual(1_000_000),
                install_gate: basal_core::InstallGate::Off,
                ..Config::default()
            },
            pool,
            engine: EngineConfig::default(),
            dry_run: DryRunConfig::new(dir.join("dry")),
        };
        let hosts = Hosts {
            transport,
            host: Arc::new(host.clone()),
            catalog: Arc::new(catalog.clone()),
            consent,
            hooks: Arc::new(NoHooks),
        };
        let workers = Arc::new(NoWorkers);
        let module = if let Some(decision) = replacement {
            let prepared = Module::prepare(&config, Some(decision), hosts.hooks.clone()).unwrap();
            Module::start_prepared(config, hosts, workers, prepared, |_, _| Ok(()))
        } else {
            Module::start(config, hosts, workers)
        }
        .unwrap();
        module.agent_data.set_door(door.clone());
        Arc::new(module)
    }

    fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        self.module
            .agent_data
            .handle(&self.module.rt, method, &params)
    }

    /// Replays one of Entorhinal's sample requests with basal's agent ref,
    /// and a cut and holder of the test's choosing.
    fn sample(&self, side: &str, method: &str, cut: &str) -> Result<Value, ErrorBody> {
        let (method, params) = sample(side, method, cut);
        self.call(&method, params)
    }

    fn sql(&self, sql: &str) -> Vec<String> {
        self.module
            .rt
            .store()
            .read(|c| {
                Ok(c.prepare(sql)?
                    .query_map([], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<_>>()?)
            })
            .unwrap()
    }

    fn exec(&self, sql: &str) {
        self.module
            .rt
            .store()
            .write(|tx| {
                tx.execute_batch(sql)?;
                Ok(())
            })
            .unwrap();
    }

    /// Installs and approves a scheduled flow owned by the agent.
    fn flow(&self, id: &str) -> [u8; 32] {
        let code_hash = self.install_draft(id);
        self.module
            .rt
            .approve(id, 1, &code_hash, "core:card")
            .unwrap();
        code_hash
    }

    fn install_draft(&self, id: &str) -> [u8; 32] {
        let manifest = json!({"id":id,"version":1,"state_epoch":1,
            "explanation":"Exercises a moved flow's schedule for a test, without other effects.",
            "purpose":"Agent move test","trigger":{"schedule":{"interval":"1m"}}});
        let installed = self
            .module
            .rt
            .install(&InstallRequest {
                script: format!("return '{id}';"),
                author: AGENT.into(),
                loop_override: false,
                manifest: manifest.to_string(),
            })
            .unwrap();
        installed.code_hash
    }

    /// Two flows of the agent, one with `kv`, a finished run and a queued
    /// event, the other disabled by the operator.
    fn seed(&self) -> ([u8; 32], [u8; 32]) {
        let alpha = self.flow("f-alpha");
        let beta = self.flow("f-beta");
        self.exec(
            "INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('f-alpha','count','4',1,4);
             UPDATE flows SET state='disabled',disabled_by='operator:operator',disabled_reason='paused',disabled_at=5 WHERE flow_id='f-beta';
             INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at) VALUES ('f-alpha','s','k','{}','backlog',5);
             INSERT INTO run_snapshots(flow_id,flow_version,code_hash,script,manifest) SELECT flow_id,version,code_hash,script,manifest FROM installs WHERE flow_id='f-alpha';
             INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq)
               SELECT 'run-a-1','f-alpha',1,snapshot_id,'t1','schedule','{}',10,1,11,'succeeded',0,'{}',0,0,0,0,1,1,'done',0,0,1 FROM run_snapshots;",
        );
        (alpha, beta)
    }

    fn agent(&self) -> Caller {
        Caller::Agent {
            agent_id: AGENT.into(),
            scope_ref: "scope-1".into(),
            scope_kind: subc_protocol::scope::ScopeKind::Head,
        }
    }
}

/// The sample request for `method`, from `side` when that side sent one;
/// otherwise from any side, or (for `status`, which shares its shape) the
/// side's `prepare`.
fn sample(side: &str, method: &str, cut: &str) -> (String, Value) {
    let samples: Vec<Value> = serde_json::from_str(SAMPLES).unwrap();
    let find = |side: Option<&str>, method: &str| {
        samples
            .iter()
            .find(|r| side.is_none_or(|s| r["side"] == s) && r["request"]["method"] == method)
    };
    let record = find(Some(side), method)
        .or_else(|| find(None, method))
        .or_else(|| find(None, "agent_data.prepare"))
        .unwrap_or_else(|| panic!("no sample for {method}"));
    let mut params = record["request"]["params"].clone();
    if params.get("refs").is_some() {
        params["refs"] = json!([{"ref": AGENT, "ref_kind": REF_KIND}]);
    }
    if params.get("cutId").is_some() {
        params["cutId"] = json!(cut);
    }
    (method.to_owned(), params)
}

/// Seals a prepared cut on the door, as Entorhinal does after `export`,
/// beside another participant's item.
fn seal(door: &FakeDoor, cut: &str, prepared: &Value) {
    let mut items: Vec<Value> = prepared["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            json!({"sessionRef": item["sessionRef"], "stream": item["stream"],
            "endOffset": item["endOffset"], "digest": item["digest"]})
        })
        .collect();
    items.push(
        json!({"sessionRef": "9".repeat(32), "stream": "reserved:other",
        "endOffset": 3, "digest": hex(&Sha256::digest(b"abc"))}),
    );
    door.seal(cut, items);
}

const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const ABORTED: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const BACK: &str = "cccccccccccccccccccccccccccccccc";
const HOLDER_BOX: &str = "0123456789abcdef0123456789abcdef";

/// Moves the agent from `a` to `b` through the sample requests, up to and
/// including activation, and returns `prepare`'s reply.
fn move_agent(door: &FakeDoor, a: &Computer, b: &Computer, cut: &str) -> Value {
    assert_eq!(
        a.sample("source", "agent_data.busy", cut).unwrap(),
        json!({"refs":[{"state":"idle"}]})
    );
    let prepared = a.sample("source", "agent_data.prepare", cut).unwrap();
    a.sample("source", "agent_data.export", cut).unwrap();
    seal(door, cut, &prepared);
    assert_eq!(
        b.sample("receiver", "agent_data.diverged", cut).unwrap(),
        json!({"refs":[{"state":"at_cut"}]})
    );
    b.sample("receiver", "agent_data.import", cut).unwrap();
    assert_eq!(
        b.sample("receiver", "agent_data.activate", cut).unwrap(),
        json!({})
    );
    prepared
}

fn code(result: Result<Value, ErrorBody>) -> RefusalCode {
    result.unwrap_err().code
}

fn allowed_refusal(result: Result<Value, ErrorBody>, op: Op, expected: RefusalCode) -> ErrorBody {
    let error = result.unwrap_err();
    assert!(
        allowed_refusals(op).contains(&error.code),
        "{op:?}: {error:?}"
    );
    assert_eq!(error.code, expected, "{op:?}: {error:?}");
    error
}

const PENDING_CUT_CODES: [&str; 3] = ["cut_import_pending", "cut_not_published", "not_found"];

const FINAL_CUT_CODES: [&str; 3] = [
    "cut_takeover_closed",
    "cut_digest_mismatch",
    "cut_range_not_local",
];

#[test]
fn import_reads_the_sealed_session_without_listing_the_cut() {
    let door = FakeDoor::new();
    let a = Computer::new("session-import-source", &door);
    let b = Computer::new("session-import-receiver", &door);
    a.flow("f-alpha");
    let prepared = a.sample("source", "agent_data.prepare", CUT).unwrap();
    a.sample("source", "agent_data.export", CUT).unwrap();
    seal(&door, CUT, &prepared);
    let refused = door.call("cut.read", json!({"cutId": CUT})).unwrap_err();
    assert_eq!(refused.refusal_code(), Some("caller_forbidden"));

    let before = door.calls().len();
    let imported = b.sample("receiver", "agent_data.import", CUT).unwrap();
    let item = &prepared["items"][0];
    assert_eq!(
        imported,
        json!({"items": [{"sessionRef": item["sessionRef"],
            "endOffset": item["endOffset"], "digest": item["digest"]}]})
    );
    assert_eq!(door.calls()[before..], ["session.read"]);
}

#[test]
fn import_retries_a_pending_cut_then_accepts_a_verified_missing_item() {
    let door = FakeDoor::new();
    let b = Computer::new("session-import-pending", &door);
    allowed_refusal(
        b.sample("receiver", "agent_data.import", CUT),
        Op::Import,
        RefusalCode::CutNotReady,
    );
    for wire_code in ["cut_not_published", "not_found"] {
        door.refuse_next("session.read", wire_code);
        allowed_refusal(
            b.sample("receiver", "agent_data.import", CUT),
            Op::Import,
            RefusalCode::CutNotReady,
        );
    }
    assert_eq!(
        b.sample("receiver", "agent_data.status", CUT).unwrap(),
        json!({"step": "none"})
    );
    // An item for this session in another stream is not Basal's item.
    door.seal(
        CUT,
        vec![
            json!({"sessionRef": session_ref(AGENT, CUT), "stream": "reserved:other",
            "endOffset": 0, "digest": hex(&Sha256::digest([]))}),
        ],
    );
    assert_eq!(
        b.sample("receiver", "agent_data.import", CUT).unwrap(),
        json!({"items": []})
    );
    assert_eq!(door.calls(), ["session.read"; 4]);
    assert!(!b.dir.join("agent-move").join(CUT).join("incoming").exists());
}

#[test]
fn import_reports_final_door_errors_without_staging_anything() {
    let door = FakeDoor::new();
    let b = Computer::new("session-import-final", &door);
    for wire_code in FINAL_CUT_CODES {
        if wire_code == "cut_range_not_local" {
            // The manifest lists the item, but the door no longer has its bytes.
            door.seal(
                CUT,
                vec![
                    json!({"sessionRef": session_ref(AGENT, CUT), "stream": STREAM,
                    "endOffset": 1, "digest": hex(&Sha256::digest(b"x"))}),
                ],
            );
        } else {
            door.refuse_next("session.read", wire_code);
        }
        let error = allowed_refusal(
            b.sample("receiver", "agent_data.import", CUT),
            Op::Import,
            RefusalCode::ParticipantFailed,
        );
        assert_eq!(error.detail, Some(json!({"reason": wire_code})));
    }
    for (wire_code, expected) in [
        ("verify_failed", RefusalCode::DigestMismatch),
        ("caller_forbidden", RefusalCode::Unavailable),
    ] {
        door.refuse_next("session.read", wire_code);
        allowed_refusal(
            b.sample("receiver", "agent_data.import", CUT),
            Op::Import,
            expected,
        );
    }
    assert_eq!(
        b.sample("receiver", "agent_data.status", CUT).unwrap(),
        json!({"step": "none"})
    );
}

#[test]
fn import_does_not_treat_a_listed_empty_stream_as_absent() {
    let door = FakeDoor::new();
    let b = Computer::new("session-import-empty", &door);
    door.seal(
        CUT,
        vec![
            json!({"sessionRef": session_ref(AGENT, CUT), "stream": STREAM,
            "endOffset": 0, "digest": hex(&Sha256::digest([]))}),
        ],
    );
    // The door read succeeds and the empty digest matches, but a basal-flows/2
    // stream needs a header even if it carries no records.
    let error = allowed_refusal(
        b.sample("receiver", "agent_data.import", CUT),
        Op::Import,
        RefusalCode::DigestMismatch,
    );
    assert_eq!(error.message, "the stream has no header");
    assert_eq!(door.calls(), ["session.read"]);
}

#[test]
fn download_reads_past_the_first_page_and_checks_the_sealed_digest() {
    let door = FakeDoor::new();
    let b = Computer::new("session-import-multipage", &door);
    let session = session_ref(AGENT, CUT);
    let mut bytes = vec![b'x'; CHUNK + 1];
    let digest = hex(&Sha256::digest(&bytes));
    door.replace(&session, bytes.clone());
    door.seal(
        CUT,
        vec![json!({"sessionRef": session, "stream": STREAM,
            "endOffset": bytes.len(), "digest": digest})],
    );
    let download = b
        .module
        .agent_data
        .download(CUT, &session)
        .unwrap()
        .unwrap();
    assert_eq!(download.bytes, bytes);
    assert_eq!(download.digest, digest);
    assert_eq!(download.end, bytes.len() as u64);
    assert_eq!(door.calls(), ["session.read", "session.read"]);

    bytes[CHUNK] = b'y';
    door.replace(&session, bytes);
    let error = b.module.agent_data.download(CUT, &session).err().unwrap();
    assert_eq!(error.code, RefusalCode::DigestMismatch);
    assert_eq!(
        error.message,
        "the cut's bytes don't hash to its sealed digest"
    );
}

#[test]
fn diverged_probes_the_sealed_session_when_live_flows_match_the_last_cut() {
    let door = FakeDoor::new();
    let a = Computer::new("session-probe-source", &door);
    let b = Computer::new("session-probe-receiver", &door);
    a.flow("f-alpha");
    move_agent(&door, &a, &b, CUT);

    let diverged = |cut| b.sample("receiver", "agent_data.diverged", cut);
    let before = door.calls().len();
    assert_eq!(
        diverged(CUT).unwrap(),
        json!({"refs": [{"state": "at_cut"}]})
    );
    for wire_code in PENDING_CUT_CODES {
        door.refuse_next("session.read", wire_code);
        allowed_refusal(diverged(BACK), Op::Diverged, RefusalCode::CutNotReady);
    }
    for wire_code in FINAL_CUT_CODES.into_iter().chain(["verify_failed"]) {
        door.refuse_next("session.read", wire_code);
        assert_eq!(
            diverged(BACK).unwrap(),
            json!({"refs": [{"state": "unknown", "reason": wire_code}]}),
        );
    }
    door.refuse_next("session.read", "caller_forbidden");
    allowed_refusal(diverged(BACK), Op::Diverged, RefusalCode::Unavailable);
    door.seal(BACK, vec![]);
    assert_eq!(
        diverged(BACK).unwrap(),
        json!({"refs": [{"state": "advanced", "reason": NO_ITEM_REASON}]})
    );
    let calls = door.calls();
    assert_eq!(calls[before..], ["session.read"; 10]);
}

#[test]
fn prepare_maps_door_failures_to_its_allowed_codes() {
    let door = FakeDoor::new();
    let a = Computer::new("session-source-errors", &door);
    a.flow("f-alpha");
    door.lose_next_admit_reply();
    let prepare = || a.sample("source", "agent_data.prepare", CUT);
    allowed_refusal(prepare(), Op::Prepare, RefusalCode::Unavailable);
    // The door holds the chunk although its reply got lost. Prepare retries
    // now read it back to verify it.
    for wire_code in PENDING_CUT_CODES {
        door.refuse_next("session.read", wire_code);
        allowed_refusal(prepare(), Op::Prepare, RefusalCode::Unavailable);
    }
    for wire_code in FINAL_CUT_CODES.into_iter().chain(["verify_failed"]) {
        door.refuse_next("session.read", wire_code);
        let error = allowed_refusal(prepare(), Op::Prepare, RefusalCode::ParticipantFailed);
        assert_eq!(error.detail, Some(json!({"reason": wire_code})));
    }
    prepare().unwrap();
}

/// The stand-in door answers as a computer without cloud backup, where the
/// cloud copy never comes. A move sends the data over the message bus the
/// two computers share, so it must not wait for one.
#[test]
fn prepare_and_export_do_not_wait_for_a_cloud_copy() {
    let door = FakeDoor::new();
    let a = Computer::new("no-cloud-backup", &door);
    a.flow("f-alpha");
    let prepared = a.sample("source", "agent_data.prepare", CUT).unwrap();
    let exported = a.sample("source", "agent_data.export", CUT).unwrap();
    let item = &prepared["items"][0];
    assert_eq!(
        exported["items"],
        json!([{"sessionRef": item["sessionRef"], "endOffset": item["endOffset"]}])
    );
    assert_eq!(door.calls(), ["session.admit"]);
}

#[test]
fn door_stop_codes_end_the_step_as_participant_failed() {
    let door = FakeDoor::new();
    let a = Computer::new("session-source-stop", &door);
    a.flow("f-alpha");
    // Engram's writer-contract Stop codes fail the step with the door's
    // code as the reason, on the same path as the other final codes.
    for wire_code in [
        "record_too_large",
        "invalid_request",
        "restore_recovery_pending",
    ] {
        door.refuse_next("session.admit", wire_code);
        let error = allowed_refusal(
            a.sample("source", "agent_data.prepare", CUT),
            Op::Prepare,
            RefusalCode::ParticipantFailed,
        );
        assert_eq!(error.detail, Some(json!({"reason": wire_code})));
    }
    // Retry codes still ask the caller to retry.
    for wire_code in ["busy", "lease_acquiring"] {
        door.refuse_next("session.admit", wire_code);
        allowed_refusal(
            a.sample("source", "agent_data.prepare", CUT),
            Op::Prepare,
            RefusalCode::Unavailable,
        );
    }
    // The cut still prepares once the door answers.
    a.sample("source", "agent_data.prepare", CUT).unwrap();
    a.sample("source", "agent_data.export", CUT).unwrap();

    // The same Stop mapping covers reading on the receiving computer.
    let b = Computer::new("session-receiver-stop", &door);
    door.refuse_next("session.read", "restore_recovery_pending");
    let error = allowed_refusal(
        b.sample("receiver", "agent_data.import", CUT),
        Op::Import,
        RefusalCode::ParticipantFailed,
    );
    assert_eq!(
        error.detail,
        Some(json!({"reason": "restore_recovery_pending"}))
    );
    door.refuse_next("session.read", "busy");
    allowed_refusal(
        b.sample("receiver", "agent_data.import", CUT),
        Op::Import,
        RefusalCode::Unavailable,
    );
}

#[test]
fn a_refused_step_warns_once_naming_the_door_code_and_repeats_log_at_debug() {
    use basal_host::test_support::logs::CapturedLogs;

    let door = FakeDoor::new();
    let a = Computer::new("refusal-log", &door);
    a.flow("f-alpha");
    let logs = CapturedLogs::new();
    for _ in 0..2 {
        door.refuse_next("session.admit", "lease_acquiring");
        allowed_refusal(
            a.sample("source", "agent_data.prepare", CUT),
            Op::Prepare,
            RefusalCode::Unavailable,
        );
    }
    let refusals: Vec<_> = logs
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, fields)| fields.contains("agent-data step refused"))
        .cloned()
        .collect();
    drop(logs);
    let levels: Vec<_> = refusals.iter().map(|(level, _)| *level).collect();
    assert_eq!(
        levels,
        [tracing::Level::WARN, tracing::Level::DEBUG],
        "the first refusal warns and the identical retry logs at DEBUG: {refusals:?}"
    );
    let warned = &refusals[0].1;
    for expected in [
        "op=\"prepare\"".to_owned(),
        format!("agent={AGENT:?}"),
        format!("cut_id={CUT:?}"),
        "code=\"unavailable\"".to_owned(),
        "cause=\"lease_acquiring\"".to_owned(),
    ] {
        assert!(warned.contains(&expected), "{expected} in {warned}");
    }
    // The refusal's message and the door's own text stay out of the log.
    assert!(!warned.contains("admitting the cut"), "{warned}");
    assert!(!warned.contains(&session_ref(AGENT, CUT)), "{warned}");
}

#[test]
fn describe_names_one_agent_ref_and_one_agent_store() {
    let door = FakeDoor::new();
    let a = Computer::new("describe", &door);
    assert_eq!(
        a.sample("source", "agent_data.describe", CUT).unwrap(),
        json!({"ref_kinds":["agent"],"stores":[{"name":"basal-flows","sync_class":"agent"}],"external":false,
            "archive":true,"formats":{"writes":{"agent":"basal-flows/2"},"reads":["basal-flows/1","basal-flows/2"]},
            "features":["carried_import"]})
    );
}

/// A provider can send an event again after the move, long after its run.
#[test]
fn a_trigger_that_ran_before_the_move_does_not_run_again_after_it() {
    use basal_core::Admission;
    use basal_proto::JsonText;

    let door = FakeDoor::new();
    let a = Computer::new("trigger-a", &door);
    let b = Computer::new("trigger-b", &door);
    let (alpha, _) = a.seed();
    move_agent(&door, &a, &b, CUT);
    let rt = &b.module.rt;
    rt.approve("f-alpha", 1, &alpha, "receiver-card").unwrap();
    assert_eq!(
        rt.admit_trigger("f-alpha", "t1", JsonText::null()).unwrap(),
        Admission::Tombstoned {
            run_id: "run-a-1".into()
        }
    );
    assert!(matches!(
        rt.admit_trigger("f-alpha", "t2", JsonText::null()).unwrap(),
        Admission::Admitted { .. }
    ));
}

/// Gives the agent a copy of a Catalog flow that has stored a value.
fn catalog_copy(a: &Computer) -> String {
    let id = basal_core::packages::instance_id("counter", AGENT);
    a.exec(&format!(
        "INSERT INTO flows(flow_id,owner,package,created_at) VALUES ('{id}','{AGENT}','counter',1);
         INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,event_seq,kv_epoch)
           VALUES ('{id}','counter','{AGENT}','on',1,1,1);
         INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('{id}','count','42',2,1);"
    ));
    id
}

#[test]
fn a_catalog_copy_whose_package_is_missing_here_is_counted_as_lost() {
    use basal_host::test_support::logs::CapturedLogs;

    const LOST: &str = "a moved catalog copy was dropped";
    for (tag, installed_at_import, removed_later) in [
        ("missing", false, false),
        ("installed", true, false),
        ("removed", true, true),
    ] {
        let door = FakeDoor::new();
        let a = Computer::new(&format!("copy-{tag}-a"), &door);
        let b = Computer::new(&format!("copy-{tag}-b"), &door);
        a.flow("f-alpha");
        let id = catalog_copy(&a);
        if installed_at_import {
            b.exec(
                "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed)
                 VALUES ('counter',1,'counter','fixture',zeroblob(32),'return 1;','{}',1,'{}',1,1)",
            );
        }
        let prepared = a.sample("source", "agent_data.prepare", CUT).unwrap();
        a.sample("source", "agent_data.export", CUT).unwrap();
        seal(&door, CUT, &prepared);
        let imported = b.sample("receiver", "agent_data.import", CUT).unwrap();
        assert_eq!(
            imported["items"][0].get("dropped"),
            (!installed_at_import)
                .then(|| json!({"catalog_copy": 1}))
                .as_ref(),
            "{tag}"
        );
        if removed_later {
            b.exec("UPDATE catalog_installs SET installed=0");
        }
        let logs = CapturedLogs::new();
        assert_eq!(
            b.sample("receiver", "agent_data.activate", CUT).unwrap(),
            json!({}),
            "{tag}"
        );
        let warned: Vec<_> = logs
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, fields)| fields.contains(LOST))
            .cloned()
            .collect();
        drop(logs);
        assert_eq!(
            warned.len(),
            usize::from(removed_later),
            "{tag}: {warned:?}"
        );
        if let [(level, fields)] = warned.as_slice() {
            assert_eq!(*level, tracing::Level::WARN);
            assert!(fields.contains(&id), "{fields}");
        }
        assert_eq!(
            b.sql("SELECT value FROM kv").is_empty(),
            !installed_at_import || removed_later,
            "{tag}"
        );
    }
}

#[test]
fn a_two_flow_agent_moves_with_kv_history_and_its_queued_events_counted() {
    let door = FakeDoor::new();
    let a = Computer::new("round-trip-a", &door);
    let b = Computer::new("round-trip-b", &door);
    let (alpha, beta) = a.seed();
    let prepared = a.sample("source", "agent_data.prepare", CUT).unwrap();
    let item = &prepared["items"][0];
    assert_eq!(item["ref_kind"], "agent");
    assert_eq!(item["ref"], AGENT);
    assert_eq!(item["stream"], STREAM);
    assert_eq!(item["format"], "basal-flows/2");
    assert_eq!(item["frozen"], true);
    assert_eq!(item["sessionRef"], session_ref(AGENT, CUT));
    // The door holds exactly the bytes the item describes.
    let bytes = door.stream(&session_ref(AGENT, CUT));
    assert_eq!(stream::header(&bytes).unwrap()["format"], "basal-flows/2");
    assert_eq!(item["endOffset"], bytes.len());
    assert_eq!(item["digest"], hex(&Sha256::digest(&bytes)));
    // While frozen, the agent's flows can't change.
    let refused = a
        .module
        .handle(&a.agent(), "flow.enable", json!({"flow_id":"f-beta"}))
        .unwrap_err();
    assert_eq!(refused.code, "agent_moving");
    assert_eq!(
        refused.detail,
        Some(json!({"agent_id": AGENT, "retryable": true}))
    );

    assert_eq!(
        a.sample("source", "agent_data.export", CUT).unwrap(),
        json!({"items":[{"sessionRef": item["sessionRef"], "endOffset": item["endOffset"]}]})
    );
    seal(&door, CUT, &prepared);
    assert_eq!(
        b.sample("receiver", "agent_data.diverged", CUT).unwrap(),
        json!({"refs":[{"state":"at_cut"}]})
    );
    let imported = b.sample("receiver", "agent_data.import", CUT).unwrap();
    assert_eq!(
        imported,
        json!({"items":[{"sessionRef": item["sessionRef"], "endOffset": item["endOffset"],
            "digest": item["digest"], "dropped": {"queued_event": 1}}]})
    );
    assert!(
        b.sql("SELECT flow_id FROM flows").is_empty(),
        "import writes no live row"
    );
    assert_eq!(
        b.sample("receiver", "agent_data.activate", CUT).unwrap(),
        json!({})
    );
    assert_eq!(
        b.sample("receiver", "agent_data.status", CUT).unwrap(),
        json!({"step":"activated"})
    );
    assert_eq!(
        b.sql("SELECT flow_id||':'||state||':'||disabled_by FROM flows ORDER BY flow_id"),
        ["f-alpha:disabled:move", "f-beta:disabled:move"]
    );
    assert_eq!(b.sql("SELECT key||'='||value FROM kv"), ["count=4"]);
    assert_eq!(b.sql("SELECT run_id FROM run_history"), ["run-a-1"]);

    // Only the receiver's own approval makes either flow runnable.
    b.module
        .rt
        .approve("f-alpha", 1, &alpha, "receiver-card")
        .unwrap();
    let report = b.module.rt.check_due_moved_flows().unwrap();
    assert!(
        report.approved.is_empty(),
        "flow approval already lifted the move"
    );
    assert_eq!(report.waiting, ["f-beta"]);
    assert_eq!(
        b.sql("SELECT flow_id||':'||state||':'||COALESCE(disabled_by,'-')||':'||COALESCE(approved_version,'-') FROM flows ORDER BY flow_id"),
        ["f-alpha:enabled:-:1", "f-beta:disabled:move:-"]
    );
    assert_eq!(
        b.sql("SELECT state FROM schedules WHERE flow_id='f-alpha'"),
        ["active"]
    );
    // A definite answer waits for the next approval event, not a timer.
    assert!(
        b.module
            .rt
            .check_due_moved_flows()
            .unwrap()
            .waiting
            .is_empty()
    );
    // The local approval restores the source's own disable state.
    b.module
        .rt
        .approve("f-beta", 1, &beta, "receiver-card")
        .unwrap();
    assert_eq!(
        b.sql(
            "SELECT state||':'||disabled_by||':'||disabled_reason FROM flows WHERE flow_id='f-beta'"
        ),
        ["disabled:operator:operator:paused"]
    );
    assert!(b.sql("SELECT flow_id FROM agent_move_pending").is_empty());

    // The source releases: a tombstone, and local changes are refused.
    let (method, mut release) = sample("source", "agent_data.release", CUT);
    let without_box = release.clone();
    release["holderBox"] = json!(HOLDER_BOX);
    let released = a.call(&method, release.clone()).unwrap();
    assert_eq!(released, json!({"enforced": true}));
    assert_eq!(a.call(&method, release.clone()).unwrap(), released);
    assert_eq!(code(a.call(&method, without_box)), RefusalCode::IdReused);
    release["holderBox"] = json!("fedcba9876543210fedcba9876543210");
    assert_eq!(code(a.call(&method, release)), RefusalCode::IdReused);
    for (method, caller, params) in [
        (
            "flow.install",
            a.agent(),
            json!({"script":"return 2;","manifest":json!({"id":"f-alpha","version":2,"state_epoch":1,
            "explanation":"Exercises a moved flow's schedule for a test, without other effects.",
            "changes":"A second version installed after the agent moved.",
            "purpose":"Agent move test","trigger":{"schedule":{"interval":"1m"}}}).to_string()}),
        ),
        ("flow.enable", a.agent(), json!({"flow_id":"f-alpha"})),
        (
            "flow.instance.ensure",
            Caller::Core,
            json!({"package":"p","version":1,"agent_id":AGENT,"generation":1}),
        ),
        (
            "flow.instantiate",
            a.agent(),
            json!({"template":"t","version":1,"params":{},"expires_in":"1h"}),
        ),
    ] {
        let refused = a.module.handle(&caller, method, params).unwrap_err();
        assert_eq!(refused.code, "agent_moved", "{method}");
        assert_eq!(
            refused.detail,
            Some(json!({"agent_id": AGENT, "holder_box": HOLDER_BOX})),
            "{method}"
        );
        assert_eq!(
            refused.message,
            format!(
                "agent {AGENT} has moved to another computer ({HOLDER_BOX}); its flows run there now"
            ),
            "{method}"
        );
    }
    assert_eq!(
        a.sql("SELECT flow_id||':'||removed_by FROM flows ORDER BY flow_id"),
        [
            "f-alpha:moved:02020202020202020202020202020202",
            "f-beta:moved:02020202020202020202020202020202"
        ]
    );
    assert_eq!(a.sql("SELECT state FROM event_receipts"), ["refused"]);
}

#[test]
fn moved_instance_waits_for_its_parent_card_on_the_receiver() {
    let door = FakeDoor::new();
    let a = Computer::new("parent-a", &door);
    let b = Computer::new("parent-b", &door);
    let manifest = json!({"id":"move-parent","version":1,"purpose":"Move a package instance",
        "explanation":"Runs locally only once the receiving computer approves the parent.",
        "trigger":{"schedule":{"interval":"1m"}}})
    .to_string();
    a.module
        .rt
        .register_approved_package_fixture("return 1;", &manifest)
        .unwrap();
    let instance = a
        .module
        .rt
        .ensure_instance("move-parent", 1, AGENT, 1)
        .unwrap();
    let id = instance["flow_id"].as_str().unwrap();
    move_agent(&door, &a, &b, CUT);
    let report = b.module.rt.check_due_moved_flows().unwrap();
    assert_eq!(report.waiting, [id]);
    assert!(
        b.module
            .rt
            .check_due_moved_flows()
            .unwrap()
            .waiting
            .is_empty()
    );

    let card = b
        .module
        .handle(
            &Caller::Operator,
            "package.register",
            json!({
                "script":"return 1;", "manifest":manifest
            }),
        )
        .unwrap();
    assert_eq!(b.module.rt.check_due_moved_flows().unwrap().waiting, [id]);
    assert!(b.consent.decide(
        card["card_id"].as_str().unwrap(),
        basal_host::CardDecision::Approve,
        "operator"
    ));
    assert_eq!(b.module.rt.check_due_moved_flows().unwrap().approved, [id]);
    assert_eq!(b.sql("SELECT state FROM flows"), ["enabled"]);
    assert_eq!(b.sql("SELECT state FROM schedules"), ["active"]);
    assert_eq!(
        b.module.rt.install_status(id, None).unwrap()["state"],
        "active"
    );
}

#[test]
fn a_retried_prepare_returns_the_same_item_and_resumes_a_lost_upload() {
    let door = FakeDoor::new();
    let a = Computer::new("retry", &door);
    a.seed();
    door.lose_next_admit_reply();
    assert_eq!(
        code(a.sample("source", "agent_data.prepare", CUT)),
        RefusalCode::Unavailable
    );
    // The freeze and the staged bytes survived the refusal; a retry
    // resumes the upload instead of meeting its own step.
    assert_eq!(
        a.sample("source", "agent_data.status", CUT).unwrap(),
        json!({"step":"prepared"})
    );
    let first = a.sample("source", "agent_data.prepare", CUT).unwrap();
    let again = a.sample("source", "agent_data.prepare", CUT).unwrap();
    assert_eq!(first, again);
    assert_eq!(first["items"][0]["format"], "basal-flows/2");
    let bytes = door.stream(&session_ref(AGENT, CUT));
    assert_eq!(
        first["items"][0]["endOffset"],
        bytes.len(),
        "no byte admitted twice"
    );
    // Another request under the same cut and op is refused.
    let (method, mut params) = sample("source", "agent_data.prepare", CUT);
    params["refs"] = json!([{"ref": "agent_other", "ref_kind": "agent"}]);
    assert_eq!(code(a.call(&method, params)), RefusalCode::IdReused);
}

fn with_stream_format(bytes: &[u8], format: &str) -> Vec<u8> {
    let length = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
    let mut header = stream::header(bytes).unwrap();
    header["format"] = json!(format);
    let header = serde_json::to_vec(&header).unwrap();
    let mut result = (header.len() as u32).to_be_bytes().to_vec();
    result.extend(header);
    result.extend(&bytes[4 + length..]);
    result
}

fn stage_legacy_prepare(a: &Computer, door: &FakeDoor) -> Cut {
    a.flow("f-legacy");
    // Commit the source checkpoint but stop before the door accepts any bytes.
    door.fail_next("session.admit");
    assert_eq!(
        code(a.sample("source", "agent_data.prepare", CUT)),
        RefusalCode::Unavailable
    );
    let payload = a.module.agent_data.staging(CUT).join("payload");
    let legacy = with_stream_format(&std::fs::read(&payload).unwrap(), "basal-flows/1");
    std::fs::write(&payload, &legacy).unwrap();
    a.module
        .rt
        .store()
        .write(|tx| {
            let mut cut = agent_move::cut(tx, CUT)?.unwrap();
            cut.end_offset = Some(legacy.len() as u64);
            cut.digest = Some(hex(&Sha256::digest(&legacy)));
            agent_move::save_cut(tx, &cut, 1_000_000)?;
            Ok(cut)
        })
        .unwrap()
}

#[test]
fn interrupted_legacy_prepare_needs_abort_before_a_new_cut() {
    let door = FakeDoor::new();
    let a = Computer::new("legacy-interrupted", &door);
    let cut = stage_legacy_prepare(&a, &door);
    let payload = a.module.agent_data.staging(CUT).join("payload");
    let bytes = std::fs::read(&payload).unwrap();
    let calls = door.calls();

    let refused = a.sample("source", "agent_data.prepare", CUT).unwrap_err();
    assert_eq!(refused.code, RefusalCode::ParticipantFailed);
    assert_eq!(refused.detail, Some(json!({"reason": "basal-flows/1"})));
    assert_eq!(door.calls(), calls);
    assert_eq!(std::fs::read(&payload).unwrap(), bytes);
    a.module
        .rt
        .store()
        .read(|c| {
            assert_eq!(agent_move::cut(c, CUT)?.unwrap(), cut);
            assert!(agent_move::recorded_reply(c, CUT, "prepare")?.is_none());
            let hold = agent_move::hold(c, AGENT)?;
            assert!(matches!(hold, Some(agent_move::Hold::Frozen { cut_id }) if cut_id == CUT));
            Ok(())
        })
        .unwrap();

    a.sample("source", "agent_data.abort", CUT).unwrap();
    assert!(!payload.exists());
    assert!(a.sql("SELECT kind FROM agent_move_holds").is_empty());
    let fresh = a.sample("source", "agent_data.prepare", BACK).unwrap();
    assert_eq!(fresh["items"][0]["format"], "basal-flows/2");
    let bytes = door.stream(&session_ref(AGENT, BACK));
    assert_eq!(stream::header(&bytes).unwrap()["format"], "basal-flows/2");
}

#[test]
fn legacy_prepared_reply_is_replayed_without_an_upload() {
    let door = FakeDoor::new();
    let a = Computer::new("legacy-recorded", &door);
    let cut = stage_legacy_prepare(&a, &door);
    let (method, params) = sample("source", "agent_data.prepare", CUT);
    let payload = a.module.agent_data.staging(CUT).join("payload");
    door.replace(
        cut.session_ref.as_deref().unwrap(),
        std::fs::read(payload).unwrap(),
    );
    let reply = to_value(PrepareReply::new(
        vec![PreparedItem::new(
            REF_KIND,
            AGENT,
            cut.session_ref.unwrap(),
            STREAM,
            cut.end_offset.unwrap(),
            cut.digest.unwrap(),
            "basal-flows/1",
            true,
        )],
        vec![],
    ));
    let normalized = Request::decode(&method, &params).unwrap().params();
    a.module
        .rt
        .store()
        .write(|tx| agent_move::record_reply(tx, CUT, "prepare", &normalized, &reply))
        .unwrap();
    let calls = door.calls();
    assert_eq!(a.call(&method, params).unwrap(), reply);
    assert_eq!(door.calls(), calls);
}

#[test]
fn a_live_run_makes_the_agent_busy_and_prepare_refuses() {
    let door = FakeDoor::new();
    let a = Computer::new("busy", &door);
    a.seed();
    a.exec(
        "INSERT INTO live_runs(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,attempt,admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,deadline_ms,self_input,params_input,grant_guards,end_instance)
           SELECT 'run-live','f-alpha',1,snapshot_id,'t2','schedule','{}',1,20,2,0,0,0,600000,'null','null','null',0 FROM run_snapshots",
    );
    let busy = a.sample("source", "agent_data.busy", CUT).unwrap();
    assert_eq!(busy["refs"][0]["state"], "busy");
    assert_eq!(busy["refs"][0]["reason_code"], "run_active");
    let refused = a.sample("source", "agent_data.prepare", CUT).unwrap_err();
    assert_eq!(refused.code, RefusalCode::Busy);
    assert_eq!(
        refused.detail.unwrap()["refs"][0]["reason_code"],
        "run_active"
    );
    assert!(
        a.sql("SELECT agent_id FROM agent_move_holds").is_empty(),
        "nothing frozen"
    );
    assert_eq!(
        a.sample("source", "agent_data.status", CUT).unwrap(),
        json!({"step":"none"})
    );
}

#[test]
fn a_planned_run_makes_the_agent_busy_and_prepare_refuses() {
    let door = FakeDoor::new();
    let a = Computer::new("planned", &door);
    a.flow("f-alpha");
    a.exec(
        "INSERT INTO meta(key,value) VALUES('draining','1') ON CONFLICT(key) DO UPDATE SET value='1';
         INSERT INTO schedule_fires(flow_id,trigger_id,version,due_ms,payload,planned_at,seq)
           VALUES ('f-alpha','schedule:1970-01-01T00:16:40Z',1,1000000,'{}',1000000,1)",
    );
    let busy = a.sample("source", "agent_data.busy", CUT).unwrap();
    assert_eq!(busy["refs"][0]["state"], "busy");
    assert_eq!(busy["refs"][0]["reason_code"], "run_active");
    let refused = a.sample("source", "agent_data.prepare", CUT).unwrap_err();
    assert_eq!(refused.code, RefusalCode::Busy);
    assert!(refused.message.contains("f-alpha"), "{}", refused.message);
    assert!(a.sql("SELECT agent_id FROM agent_move_holds").is_empty());
    assert_eq!(
        a.sql("SELECT flow_id FROM schedule_fires"),
        ["f-alpha"],
        "the run is still planned"
    );
}

#[test]
fn activate_reports_run_active_and_retries_the_same_imported_cut() {
    let door = FakeDoor::new();
    let first = Computer::new("activate-busy-first", &door);
    let receiver = Computer::new("activate-busy-receiver", &door);
    let incoming = Computer::new("activate-busy-incoming", &door);
    first.seed();
    move_agent(&door, &first, &receiver, CUT);

    incoming.flow("f-alpha");
    incoming.exec(
        "INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('f-alpha','count','5',1,5)",
    );
    let prepared = incoming
        .sample("source", "agent_data.prepare", BACK)
        .unwrap();
    incoming
        .sample("source", "agent_data.export", BACK)
        .unwrap();
    seal(&door, BACK, &prepared);
    assert_eq!(
        receiver
            .sample("receiver", "agent_data.diverged", BACK)
            .unwrap(),
        json!({"refs":[{"state":"at_cut"}]})
    );
    receiver
        .sample("receiver", "agent_data.import", BACK)
        .unwrap();

    receiver.exec(
        "INSERT INTO live_runs(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,attempt,admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,deadline_ms,self_input,params_input,grant_guards,end_instance)
           SELECT 'run-live','f-alpha',1,snapshot_id,'t2','schedule','{}',1,20,2,0,0,0,600000,'null','null','null',0 FROM run_snapshots",
    );
    let refused = receiver
        .sample("receiver", "agent_data.activate", BACK)
        .unwrap_err();
    assert_eq!(refused.code, RefusalCode::Busy);
    assert_eq!(
        refused.detail,
        Some(json!({"refs":[{"ref_kind": REF_KIND, "ref": AGENT,
            "reason_code":"run_active", "reason":"flow f-alpha has a run in progress"}]}))
    );
    assert_eq!(
        receiver
            .sample("receiver", "agent_data.status", BACK)
            .unwrap(),
        json!({"step":"imported"})
    );
    assert_eq!(receiver.sql("SELECT value FROM kv"), ["4"]);

    receiver.exec("DELETE FROM live_runs WHERE run_id='run-live'");
    assert_eq!(
        receiver
            .sample("receiver", "agent_data.activate", BACK)
            .unwrap(),
        json!({})
    );
    assert_eq!(receiver.sql("SELECT value FROM kv"), ["5"]);
}

#[test]
fn abort_lifts_the_freeze_and_refuses_a_late_prepare() {
    let door = FakeDoor::new();
    let a = Computer::new("abort", &door);
    a.seed();
    a.sample("source-abort", "agent_data.prepare", ABORTED)
        .unwrap();
    a.sample("source-abort", "agent_data.export", ABORTED)
        .unwrap();
    assert_eq!(a.sql("SELECT kind FROM agent_move_holds"), ["frozen"]);
    assert_eq!(
        a.sample("source-abort", "agent_data.abort", ABORTED)
            .unwrap(),
        json!({})
    );
    assert!(a.sql("SELECT kind FROM agent_move_holds").is_empty());
    assert!(
        !a.dir.join("agent-move").join(ABORTED).exists(),
        "staging is gone"
    );
    // The agent's flows are its own again.
    a.module
        .handle(
            &Caller::Operator,
            "flow.enable",
            json!({"flow_id":"f-beta"}),
        )
        .unwrap();
    // Aborting a cut never seen succeeds and is remembered, so a delayed
    // prepare for it is refused rather than freezing the agent again.
    assert_eq!(
        a.sample("source-abort", "agent_data.abort", BACK).unwrap(),
        json!({})
    );
    assert_eq!(
        a.sample("source-abort", "agent_data.status", BACK).unwrap(),
        json!({"step":"aborted"})
    );
    let late = a
        .sample("source-abort", "agent_data.prepare", BACK)
        .unwrap_err();
    assert_eq!(late.code, RefusalCode::InvalidState);
    assert_eq!(late.detail, Some(json!({"step":"aborted"})));
    assert!(a.sql("SELECT kind FROM agent_move_holds").is_empty());
}

#[test]
fn a_move_back_replaces_the_tombstone() {
    let door = FakeDoor::new();
    let a = Computer::new("back-a", &door);
    let b = Computer::new("back-b", &door);
    a.seed();
    move_agent(&door, &a, &b, CUT);
    a.sample("source", "agent_data.release", CUT).unwrap();
    // The agent writes on B, then moves back to A.
    b.exec("UPDATE kv SET value='5',revision=5");
    let back = b.sample("source", "agent_data.prepare", BACK).unwrap();
    b.sample("source", "agent_data.export", BACK).unwrap();
    seal(&door, BACK, &back);
    assert_eq!(
        a.sample("receiver", "agent_data.diverged", BACK).unwrap(),
        json!({"refs":[{"state":"at_cut"}]})
    );
    a.sample("receiver", "agent_data.import", BACK).unwrap();
    a.sample("receiver", "agent_data.activate", BACK).unwrap();
    b.sample("source", "agent_data.release", BACK).unwrap();
    assert!(a.sql("SELECT kind FROM agent_move_holds").is_empty());
    assert_eq!(a.sql("SELECT value FROM kv"), ["5"]);
    assert_eq!(
        a.sql("SELECT flow_id||':'||COALESCE(removed_by,'-')||':'||disabled_by FROM flows ORDER BY flow_id"),
        ["f-alpha:-:move", "f-beta:-:move"]
    );
    assert_eq!(b.sql("SELECT kind FROM agent_move_holds"), ["moved"]);
}

#[test]
fn a_live_local_copy_with_newer_data_is_a_fork() {
    let door = FakeDoor::new();
    let a = Computer::new("fork-a", &door);
    let b = Computer::new("fork-b", &door);
    a.seed();
    move_agent(&door, &a, &b, CUT);
    a.sample("source", "agent_data.release", CUT).unwrap();
    // B's copy gains data no cut holds; a second cut arriving at B (here
    // an empty one from the tombstoned A) would overwrite it.
    b.exec("INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('f-alpha','new','1',1,1)");
    let other = a.sample("source", "agent_data.prepare", BACK).unwrap();
    a.sample("source", "agent_data.export", BACK).unwrap();
    seal(&door, BACK, &other);
    assert_eq!(
        b.sample("receiver", "agent_data.diverged", BACK).unwrap(),
        json!({"refs":[{"state":"advanced",
            "reason":"this Fonso's automations changed on this computer since its last move"}]})
    );
    assert_eq!(
        code(b.sample("receiver", "agent_data.import", BACK)),
        RefusalCode::LocalAdvanced
    );
    assert_eq!(b.sql("SELECT key FROM kv ORDER BY key"), ["count", "new"]);
}

#[test]
fn a_flow_id_held_by_another_owner_is_refused_naming_both() {
    let door = FakeDoor::new();
    let a = Computer::new("clash-a", &door);
    let b = Computer::new("clash-b", &door);
    a.seed();
    b.exec("INSERT INTO flows(flow_id,owner,created_at) VALUES ('f-beta','agent_other',1)");
    let prepared = a.sample("source", "agent_data.prepare", CUT).unwrap();
    a.sample("source", "agent_data.export", CUT).unwrap();
    seal(&door, CUT, &prepared);
    let refused = b.sample("receiver", "agent_data.import", CUT).unwrap_err();
    assert_eq!(refused.code, RefusalCode::LocalAdvanced);
    assert!(
        refused.message.contains("f-beta") && refused.message.contains("agent_other"),
        "{}",
        refused.message
    );
    assert_eq!(
        b.sample("receiver", "agent_data.status", CUT).unwrap(),
        json!({"step":"none"})
    );
}

#[test]
fn damaged_or_unreadable_cuts_are_refused_before_anything_is_written() {
    let door = FakeDoor::new();
    let a = Computer::new("damaged-a", &door);
    let b = Computer::new("damaged-b", &door);
    a.seed();
    let prepared = a.sample("source", "agent_data.prepare", CUT).unwrap();
    a.sample("source", "agent_data.export", CUT).unwrap();
    // Not sealed yet: retry within the step.
    assert_eq!(
        code(b.sample("receiver", "agent_data.import", CUT)),
        RefusalCode::CutNotReady
    );
    // Sealed under another digest than the bytes hash to.
    let mut wrong = prepared.clone();
    wrong["items"][0]["digest"] = json!("0".repeat(64));
    seal(&door, CUT, &wrong);
    let refused = b.sample("receiver", "agent_data.import", CUT).unwrap_err();
    assert_eq!(refused.code, RefusalCode::DigestMismatch);
    // A format this build doesn't read.
    let session = session_ref(AGENT, CUT);
    let bytes = door.stream(&session);
    let length = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
    let mut header: Value = serde_json::from_slice(&bytes[4..4 + length]).unwrap();
    header["format"] = json!("basal-flows/3");
    let header = serde_json::to_vec(&header).unwrap();
    let mut newer = (header.len() as u32).to_be_bytes().to_vec();
    newer.extend(header);
    newer.extend(&bytes[4 + length..]);
    door.replace(&session, newer.clone());
    let mut sealed = prepared.clone();
    sealed["items"][0]["endOffset"] = json!(newer.len());
    sealed["items"][0]["digest"] = json!(hex(&Sha256::digest(&newer)));
    seal(&door, CUT, &sealed);
    let refused = b.sample("receiver", "agent_data.import", CUT).unwrap_err();
    assert_eq!(refused.code, RefusalCode::IncompatibleVersion);
    assert_eq!(
        refused.detail,
        Some(json!({"found":"basal-flows/3","required":"basal-flows/2"}))
    );
    assert!(b.sql("SELECT flow_id FROM flows").is_empty());
    assert_eq!(
        b.sample("receiver", "agent_data.status", CUT).unwrap(),
        json!({"step":"none"})
    );
}

#[test]
fn ops_out_of_order_and_repeats_follow_the_contract() {
    let door = FakeDoor::new();
    let a = Computer::new("order", &door);
    a.seed();
    assert_eq!(
        code(a.sample("source", "agent_data.export", CUT)),
        RefusalCode::CutUnknown
    );
    assert_eq!(
        code(a.sample("source", "agent_data.release", CUT)),
        RefusalCode::CutUnknown
    );
    a.sample("source", "agent_data.prepare", CUT).unwrap();
    let early = a.sample("source", "agent_data.release", CUT).unwrap_err();
    assert_eq!(early.code, RefusalCode::InvalidState);
    a.sample("source", "agent_data.export", CUT).unwrap();
    let (method, params) = sample("source", "agent_data.release", CUT);
    let mut unknown_field = params.clone();
    unknown_field["extra"] = json!(1);
    let refused = a.call(&method, unknown_field).unwrap_err();
    assert_eq!(refused.code, RefusalCode::InvalidRequest);
    assert!(refused.message.contains("unknown field `extra`"));
    let released = a.sample("source", "agent_data.release", CUT).unwrap();
    assert_eq!(
        a.sample("source", "agent_data.release", CUT).unwrap(),
        released
    );
    let mut another_holder = params.clone();
    another_holder["holder"] = json!("another-holder");
    assert_eq!(code(a.call(&method, another_holder)), RefusalCode::IdReused);
    let mut added_box = params;
    added_box["holderBox"] = json!(HOLDER_BOX);
    assert_eq!(code(a.call(&method, added_box)), RefusalCode::IdReused);
    let late = a.sample("source", "agent_data.abort", CUT).unwrap_err();
    assert_eq!(late.code, RefusalCode::InvalidState);
    // A ref kind basal doesn't hold.
    let (method, mut params) = sample("source", "agent_data.busy", CUT);
    params["refs"] = json!([{"ref":"x","ref_kind":"opencode-session"}]);
    let refused = a.call(&method, params).unwrap_err();
    assert_eq!(refused.code, RefusalCode::UnknownRef);
    assert_eq!(
        refused.detail,
        Some(json!({"ref_kind":"opencode-session","ref":"x"}))
    );
}

#[test]
fn every_contract_request_vector_gets_a_reply_or_a_refusal_from_its_row() {
    let door = FakeDoor::new();
    let a = Computer::new("vectors", &door);
    let requests: Value =
        serde_json::from_str(cortexkit_role_agent_data::vectors::file("requests.json").unwrap())
            .unwrap();
    for vector in requests["requests"].as_array().unwrap() {
        let method = vector["method"].as_str().unwrap();
        let op = Op::from_method(method).unwrap();
        if let Err(refusal) = a.call(method, vector["params"].clone()) {
            assert!(
                allowed_refusals(op).contains(&refusal.code),
                "{}: {:?} is outside {method}'s row",
                vector["name"],
                refusal.code
            );
        }
    }
    assert_eq!(
        code(a.call("agent_data.describe", json!({"extra": 1}))),
        RefusalCode::InvalidRequest
    );
    assert_eq!(
        code(a.call("agent_data.resume", json!({}))),
        RefusalCode::InvalidRequest
    );
}

#[test]
fn published_release_vectors_accept_a_box_id_and_refuse_a_malformed_one() {
    let door = FakeDoor::new();
    let a = Computer::new("release-vectors", &door);
    let requests: Value =
        serde_json::from_str(cortexkit_role_agent_data::vectors::file("requests.json").unwrap())
            .unwrap();
    let method = Op::Release.method();
    a.sample("source", "agent_data.prepare", CUT).unwrap();
    a.sample("source", "agent_data.export", CUT).unwrap();
    for section in ["refused", "requests"] {
        let vector = requests[section]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["method"] == method && v["params"].get("holderBox").is_some())
            .unwrap_or_else(|| panic!("missing the holderBox release vector in {section}"));
        // The shared samples use another participant's ref kind and cut.
        let mut params = vector["params"].clone();
        params["refs"] = json!([{"ref_kind": REF_KIND, "ref": AGENT}]);
        params["cutId"] = json!(CUT);
        if section == "refused" {
            let refused = a.call(method, params).unwrap_err();
            assert_eq!(refused.code, RefusalCode::InvalidRequest);
            assert_eq!(refused.code.as_str(), vector["code"]);
            assert!(refused.message.contains("holderBox"));
        } else {
            assert_eq!(a.call(method, params).unwrap(), json!({"enforced": true}));
        }
    }
}

/// Every change to a flow that a move carries, as the op and caller that
/// make it.
fn changes(a: &Computer) -> Vec<(&'static str, Caller, Value)> {
    vec![
        ("flow.disable", a.agent(), json!({"flow_id":"f-alpha"})),
        (
            "flow.uninstall",
            Caller::Operator,
            json!({"flow_id":"f-alpha"}),
        ),
        (
            "flow.instance.end",
            Caller::Operator,
            json!({"flow_id":"f-alpha"}),
        ),
        (
            "flow.instance.remove",
            Caller::Core,
            json!({"package":"p","agent_id":AGENT,"generation":1}),
        ),
    ]
}

#[test]
fn frozen_and_moved_agents_flows_refuse_every_change() {
    let door = FakeDoor::new();
    let a = Computer::new("frozen-writes", &door);
    a.seed();
    a.sample("source", "agent_data.prepare", CUT).unwrap();
    for (method, caller, params) in changes(&a) {
        let refused = a.module.handle(&caller, method, params).unwrap_err();
        assert_eq!(refused.code, "agent_moving", "{method}");
        let mut detail = json!({"agent_id": AGENT, "retryable": true});
        if method == "flow.uninstall" {
            detail["causes"] = json!([{"code":"agent_moving","group":"wait","started":"no"}]);
        }
        assert_eq!(refused.detail, Some(detail), "{method}");
    }
    // Nothing changed the frozen rows: the cut still describes them.
    assert_eq!(
        a.sql("SELECT flow_id||':'||state||':'||removed FROM flows ORDER BY flow_id"),
        ["f-alpha:enabled:0", "f-beta:disabled:0"]
    );
    a.sample("source", "agent_data.export", CUT).unwrap();
    assert_eq!(
        a.sample("source", "agent_data.release", CUT).unwrap(),
        json!({"enforced": true})
    );
    for (method, caller, params) in changes(&a) {
        let refused = a.module.handle(&caller, method, params).unwrap_err();
        assert_eq!(refused.code, "agent_moved", "{method}");
        let mut detail = json!({"agent_id": AGENT});
        if method == "flow.uninstall" {
            detail["causes"] = json!([{"code":"agent_moved","group":"other","started":"no"}]);
        }
        assert_eq!(refused.detail, Some(detail), "{method}");
        assert_eq!(
            refused.message,
            format!("agent {AGENT} has moved to another computer; its flows run there now"),
            "{method}"
        );
    }
}

#[test]
fn an_unapproved_flow_belongs_to_its_author_for_the_freeze() {
    let door = FakeDoor::new();
    let a = Computer::new("draft-owner", &door);
    a.seed();
    // Installed by the agent but never approved: no owner yet.
    let manifest = json!({"id":"f-draft","version":1,"state_epoch":1,
        "explanation":"Exercises a moved flow's schedule for a test, without other effects.",
        "purpose":"Agent move test","trigger":{"schedule":{"interval":"1m"}}});
    a.module
        .rt
        .install(&InstallRequest {
            script: "return 'draft';".into(),
            author: AGENT.into(),
            loop_override: false,
            manifest: manifest.to_string(),
        })
        .unwrap();
    assert_eq!(
        a.sql("SELECT COALESCE(owner,'-') FROM flows WHERE flow_id='f-draft'"),
        ["-"]
    );
    // The draft's card is still open, which a move can't carry: settle it.
    a.exec(
        "UPDATE install_cards SET state='declined',decided_by='core:card' WHERE flow_id='f-draft'",
    );
    a.sample("source", "agent_data.prepare", CUT).unwrap();
    let refused = a
        .module
        .handle(
            &Caller::Operator,
            "flow.disable",
            json!({"flow_id":"f-draft"}),
        )
        .unwrap_err();
    assert_eq!(refused.code, "agent_moving");
}

#[test]
fn a_freeze_committed_without_its_checkpoint_resumes_or_aborts_cleanly() {
    let door = FakeDoor::new();
    let a = Computer::new("half-prepared", &door);
    a.seed();
    // A crash after the freeze committed and before the checkpoint did.
    a.module
        .rt
        .store()
        .write(|tx| {
            basal_core::agent_move::freeze(tx, AGENT, CUT, 1)?
                .map_err(|b| basal_core::CoreError::Invalid(b.reason))
        })
        .unwrap();
    assert_eq!(
        a.sample("source", "agent_data.status", CUT).unwrap(),
        json!({"step":"none"})
    );
    let prepared = a.sample("source", "agent_data.prepare", CUT).unwrap();
    assert_eq!(prepared["items"][0]["sessionRef"], session_ref(AGENT, CUT));
    assert_eq!(
        a.sample("source", "agent_data.status", CUT).unwrap(),
        json!({"step":"prepared"})
    );

    // The same crash, then the driver gives up: abort lifts the freeze.
    a.module
        .rt
        .store()
        .write(|tx| {
            basal_core::agent_move::freeze(tx, "agent_other", ABORTED, 1)?
                .map_err(|b| basal_core::CoreError::Invalid(b.reason))
        })
        .unwrap();
    let (method, mut params) = sample("source-abort", "agent_data.abort", ABORTED);
    params["refs"] = json!([{"ref":"agent_other","ref_kind":"agent"}]);
    a.call(&method, params).unwrap();
    assert_eq!(a.sql("SELECT agent_id FROM agent_move_holds"), [AGENT]);
}

#[test]
fn startup_sweeps_staging_only_for_finished_or_unknown_cuts() {
    let door = FakeDoor::new();
    let a = Computer::new("sweep", &door);
    a.seed();
    a.sample("source", "agent_data.prepare", CUT).unwrap();
    let staging = a.dir.join("agent-move");
    let finished = "dddddddddddddddddddddddddddddddd";
    let unknown = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    let freezing = "ffffffffffffffffffffffffffffffff";
    for cut in [finished, unknown, freezing] {
        std::fs::create_dir_all(staging.join(cut)).unwrap();
    }
    std::fs::create_dir_all(staging.join("not-a-cut")).unwrap();
    a.sample("source-abort", "agent_data.abort", finished)
        .unwrap();
    std::fs::create_dir_all(staging.join(finished)).unwrap();
    a.exec(&format!(
        "INSERT INTO agent_move_holds(agent_id,kind,cut_id,at) VALUES ('agent_other','frozen','{freezing}',1)"
    ));
    let mut swept = a.module.agent_data.sweep(&a.module.rt);
    swept.sort();
    assert_eq!(swept, [finished, unknown]);
    assert!(
        staging.join(CUT).exists(),
        "a prepared cut keeps its staging"
    );
    assert!(
        staging.join(freezing).exists(),
        "a freeze without a checkpoint is in progress"
    );
    assert!(staging.join("not-a-cut").exists());
}

#[test]
fn approval_events_open_no_write_on_a_computer_without_moved_flows() {
    let door = FakeDoor::new();
    let a = Computer::new("quiet-recheck", &door);
    let before = a.module.rt.store().write_transactions_for_test();
    a.module
        .rt
        .recheck_moved_flows(None, Some("remind-at"))
        .unwrap();
    a.module
        .rt
        .recheck_moved_flows(Some("f-alpha"), None)
        .unwrap();
    assert_eq!(a.module.rt.store().write_transactions_for_test(), before);
}

#[test]
fn release_records_every_backlogged_event_it_discards() {
    let door = FakeDoor::new();
    let a = Computer::new("discarded", &door);
    a.seed();
    a.sample("source", "agent_data.prepare", CUT).unwrap();
    // An event queued during the freeze, after the cut counted one.
    a.exec("INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at) VALUES ('f-alpha','s','k2','{}','backlog',6)");
    a.sample("source", "agent_data.export", CUT).unwrap();
    a.sample("source", "agent_data.release", CUT).unwrap();
    assert_eq!(
        a.sql(&format!(
            "SELECT dropped FROM agent_move_cuts WHERE cut_id='{CUT}'"
        )),
        [r#"{"discarded_at_release":2,"queued_event":1}"#]
    );
}

/// Installs a flow as the agent, from the agent's own route.
fn install_as_agent(a: &Computer, id: &str) -> Result<Value, crate::ops::OpError> {
    let manifest = json!({"id":id,"version":1,"state_epoch":1,
        "explanation":"Exercises a moved flow's schedule for a test, without other effects.",
        "purpose":"Agent move test","trigger":{"schedule":{"interval":"1m"}}});
    a.module.handle(
        &a.agent(),
        "flow.install",
        json!({"script": format!("return '{id}';"), "manifest": manifest.to_string()}),
    )
}

#[test]
fn an_agent_with_nothing_here_ships_no_item_and_still_freezes_and_tombstones() {
    let door = FakeDoor::new();
    let a = Computer::new("nothing-a", &door);
    let b = Computer::new("nothing-b", &door);
    let prepared = a.sample("source", "agent_data.prepare", CUT).unwrap();
    assert_eq!(prepared, json!({"items": [], "external": []}));
    assert_eq!(
        a.sample("source", "agent_data.prepare", CUT).unwrap(),
        prepared,
        "a repeat replays the empty reply"
    );
    assert!(door.stream(&session_ref(AGENT, CUT)).is_empty());
    assert!(
        !door.calls().iter().any(|c| c.starts_with("session.")),
        "no stream is admitted: {:?}",
        door.calls()
    );
    // The freeze holds all the same.
    assert_eq!(code_of(install_as_agent(&a, "f-new")), "agent_moving");
    assert_eq!(
        a.sample("source", "agent_data.export", CUT).unwrap(),
        json!({"items": []})
    );
    seal(&door, CUT, &prepared);
    assert_eq!(
        b.sample("receiver", "agent_data.diverged", CUT).unwrap(),
        json!({"refs":[{"state":"at_cut"}]})
    );
    assert_eq!(
        b.sample("receiver", "agent_data.import", CUT).unwrap(),
        json!({"items": []})
    );
    assert_eq!(
        b.sample("receiver", "agent_data.activate", CUT).unwrap(),
        json!({})
    );
    assert_eq!(
        b.sample("receiver", "agent_data.status", CUT).unwrap(),
        json!({"step":"activated"})
    );
    assert!(b.sql("SELECT flow_id FROM flows").is_empty());
    assert!(b.sql("SELECT agent_id FROM agent_move_holds").is_empty());
    assert!(!b.dir.join("agent-move").join(CUT).exists());
    // The tombstone still refuses a later local install on the source.
    assert_eq!(
        a.sample("source", "agent_data.release", CUT).unwrap(),
        json!({"enforced": true})
    );
    assert_eq!(code_of(install_as_agent(&a, "f-new")), "agent_moved");
    // ...and not where the agent now lives.
    assert_not_moved(install_as_agent(&b, "f-new"));
}

#[test]
fn an_agent_with_one_flow_still_ships_its_item() {
    let door = FakeDoor::new();
    let a = Computer::new("one-flow", &door);
    a.flow("f-alpha");
    let prepared = a.sample("source", "agent_data.prepare", CUT).unwrap();
    let items = prepared["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["stream"], STREAM);
    assert!(items[0]["endOffset"].as_u64().unwrap() > 0);
    let exported = a.sample("source", "agent_data.export", CUT).unwrap();
    assert_eq!(exported["items"].as_array().unwrap().len(), 1);
}

#[test]
fn a_cut_without_a_basal_item_is_a_fork_against_live_local_flows() {
    let door = FakeDoor::new();
    let a = Computer::new("empty-fork-a", &door);
    let b = Computer::new("empty-fork-b", &door);
    a.seed();
    move_agent(&door, &a, &b, CUT);
    a.sample("source", "agent_data.release", CUT).unwrap();
    // B's live flows match the cut it activated, but the next cut (from the
    // tombstoned A, which holds nothing live) carries no basal item.
    let other = a.sample("source", "agent_data.prepare", BACK).unwrap();
    assert_eq!(other["items"], json!([]));
    a.sample("source", "agent_data.export", BACK).unwrap();
    seal(&door, BACK, &other);
    assert_eq!(
        b.sample("receiver", "agent_data.diverged", BACK).unwrap(),
        json!({"refs":[{"state":"advanced", "reason": NO_ITEM_REASON}]})
    );
    assert_eq!(
        code(b.sample("receiver", "agent_data.import", BACK)),
        RefusalCode::LocalAdvanced
    );
    assert_eq!(
        b.sample("receiver", "agent_data.status", BACK).unwrap(),
        json!({"step":"none"})
    );
    // Not readable yet: retry within the step rather than guessing.
    let unsealed = "dddddddddddddddddddddddddddddddd";
    assert_eq!(
        code(b.sample("receiver", "agent_data.diverged", unsealed)),
        RefusalCode::CutNotReady
    );
}

#[test]
fn an_empty_cut_moving_back_replaces_the_tombstone() {
    let door = FakeDoor::new();
    let a = Computer::new("empty-back-a", &door);
    let c = Computer::new("empty-back-c", &door);
    // The agent left A earlier and has no flows anywhere now.
    a.exec(&format!(
        "INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES ('{AGENT}','moved','{ABORTED}','holder-c',1)"
    ));
    assert_eq!(code_of(install_as_agent(&a, "f-new")), "agent_moved");
    let prepared = c.sample("source", "agent_data.prepare", BACK).unwrap();
    c.sample("source", "agent_data.export", BACK).unwrap();
    seal(&door, BACK, &prepared);
    assert_eq!(
        a.sample("receiver", "agent_data.diverged", BACK).unwrap(),
        json!({"refs":[{"state":"at_cut"}]})
    );
    a.sample("receiver", "agent_data.import", BACK).unwrap();
    assert_eq!(
        a.sql("SELECT kind FROM agent_move_holds"),
        ["moved"],
        "import writes nothing"
    );
    a.sample("receiver", "agent_data.activate", BACK).unwrap();
    assert!(a.sql("SELECT kind FROM agent_move_holds").is_empty());
    assert_not_moved(install_as_agent(&a, "f-new"));
}

/// The install may still fail here for reasons of its own (this harness has
/// no workers for its dry run), but never because the agent moved.
fn assert_not_moved(result: Result<Value, crate::ops::OpError>) {
    if let Err(error) = result {
        assert!(!error.code.starts_with("agent_mov"), "{error:?}");
    }
}

fn code_of(result: Result<Value, crate::ops::OpError>) -> String {
    result.unwrap_err().code
}

/// The template the agent created an instance of on this computer before
/// it moved away.
const LEFTOVER_TEMPLATE: &str = "docs-proposals";

/// Leaves an instance of a template the agent created here before it moved
/// to another computer in a move this module took no part in: no cut of
/// the agent is recorded here, and the instance never ran or stored
/// anything. Returns the instance's flow id.
fn leftover_instance(a: &Computer) -> String {
    let id = leftover_instance_beside(a);
    assert_eq!(
        a.sql("SELECT flow_id FROM schedules"),
        [id.as_str()],
        "the leftover is live and scheduled"
    );
    id
}

/// [`leftover_instance`], next to whatever else the agent has here.
fn leftover_instance_beside(a: &Computer) -> String {
    let manifest = json!({"id":LEFTOVER_TEMPLATE,"version":1,
        "purpose":"Wake the agent for a project's docs proposals",
        "explanation":"Exercises a template instance left behind by a move, without other effects.",
        "trigger":{"schedule":{"interval":"1m"}},
        "params":{"project_id":{"type":"string","max_bytes":200,"title":"Project"}},
        "template":{"max_per_agent":100,"max_lifetime":"365d"},
        "display":{"name":["Docs proposals for {project_id}"]}})
    .to_string();
    a.module
        .rt
        .register_approved_package_fixture("return 1;", &manifest)
        .unwrap();
    let made = a
        .module
        .rt
        .instantiate(
            LEFTOVER_TEMPLATE,
            1,
            AGENT,
            &json!({"project_id":"pj-1"}),
            "30d",
        )
        .unwrap();
    let id = made["flow_id"].as_str().unwrap().to_owned();
    assert!(a.sql("SELECT cut_id FROM agent_move_cuts").is_empty());
    id
}

/// Prepares and seals a move of the agent away from `c` under `cut`.
fn seal_move_from(door: &FakeDoor, c: &Computer, cut: &str) -> Value {
    let prepared = c.sample("source", "agent_data.prepare", cut).unwrap();
    c.sample("source", "agent_data.export", cut).unwrap();
    seal(door, cut, &prepared);
    prepared
}

/// Asserts the leftover instance was retired as a flow the incoming copy
/// replaced: removed, unscheduled, its instance ended.
fn assert_leftover_retired(a: &Computer, leftover: &str) {
    assert_eq!(
        a.sql(&format!(
            "SELECT COALESCE(removed_by,'-')||':'||removed FROM flows WHERE flow_id='{leftover}'"
        )),
        [format!("{}:1", agent_move::REPLACED)]
    );
    assert!(
        a.sql(&format!(
            "SELECT flow_id FROM schedules WHERE flow_id='{leftover}'"
        ))
        .is_empty()
    );
    assert!(a.sql("SELECT flow_id FROM template_instances").is_empty());
    assert!(a.sql("SELECT kind FROM agent_move_holds").is_empty());
}

#[test]
fn a_never_used_leftover_instance_is_replaced_by_the_incoming_cut() {
    let door = FakeDoor::new();
    let a = Computer::new("leftover-a", &door);
    let c = Computer::new("leftover-c", &door);
    let leftover = leftover_instance(&a);
    c.seed();
    seal_move_from(&door, &c, BACK);
    assert_eq!(
        a.sample("receiver", "agent_data.diverged", BACK).unwrap(),
        json!({"refs":[{"state":"at_cut"}]})
    );
    a.sample("receiver", "agent_data.import", BACK).unwrap();
    assert_eq!(
        a.sample("receiver", "agent_data.activate", BACK).unwrap(),
        json!({})
    );
    assert_leftover_retired(&a, &leftover);
    assert_eq!(
        a.sql("SELECT flow_id FROM flows WHERE removed=0 ORDER BY flow_id"),
        ["f-alpha", "f-beta"],
        "only the incoming flows are live"
    );
    assert_eq!(a.sql("SELECT value FROM kv"), ["4"]);
}

#[test]
fn a_leftover_instance_that_ran_is_a_fork_naming_it() {
    let door = FakeDoor::new();
    let a = Computer::new("leftover-ran-a", &door);
    let c = Computer::new("leftover-ran-c", &door);
    let leftover = leftover_instance(&a);
    a.exec(&format!(
        "INSERT INTO run_snapshots(flow_id,flow_version,code_hash,script,manifest)
           SELECT '{leftover}',version,code_hash,script,manifest FROM package_versions WHERE package='{LEFTOVER_TEMPLATE}';
         INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq)
           SELECT 'run-left-1','{leftover}',1,snapshot_id,'t1','schedule','{{}}',10,1,11,'succeeded',0,'{{}}',0,0,0,0,1,1,'done',0,0,1 FROM run_snapshots;"
    ));
    c.seed();
    seal_move_from(&door, &c, BACK);
    let why =
        format!("Docs proposals for pj-1 ({leftover}) ran on this computer after the Fonso left");
    assert_eq!(
        a.sample("receiver", "agent_data.diverged", BACK).unwrap(),
        json!({"refs":[{"state":"advanced", "reason": why}]})
    );
    let refused = a.sample("receiver", "agent_data.import", BACK).unwrap_err();
    assert_eq!(refused.code, RefusalCode::LocalAdvanced);
    assert!(refused.message.ends_with(&why), "{}", refused.message);
    assert_eq!(
        a.sql("SELECT COALESCE(removed_by,'-') FROM flows"),
        ["-"],
        "nothing replaced"
    );
}

#[test]
fn a_leftover_instance_with_kv_is_a_fork_naming_it() {
    let door = FakeDoor::new();
    let a = Computer::new("leftover-kv-a", &door);
    let c = Computer::new("leftover-kv-c", &door);
    let leftover = leftover_instance(&a);
    a.exec(&format!(
        "INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('{leftover}','seen','1',1,1)"
    ));
    c.seed();
    seal_move_from(&door, &c, BACK);
    let why = format!(
        "Docs proposals for pj-1 ({leftover}) stored data on this computer after the Fonso left"
    );
    assert_eq!(
        a.sample("receiver", "agent_data.diverged", BACK).unwrap(),
        json!({"refs":[{"state":"advanced", "reason": why}]})
    );
    let refused = a.sample("receiver", "agent_data.import", BACK).unwrap_err();
    assert_eq!(refused.code, RefusalCode::LocalAdvanced);
    assert!(refused.message.ends_with(&why), "{}", refused.message);
    assert_eq!(a.sql("SELECT key FROM kv"), ["seen"]);
}

#[test]
fn a_never_used_leftover_instance_is_retired_by_a_cut_without_an_item() {
    let door = FakeDoor::new();
    let a = Computer::new("leftover-empty-a", &door);
    let c = Computer::new("leftover-empty-c", &door);
    let leftover = leftover_instance(&a);
    let prepared = seal_move_from(&door, &c, BACK);
    assert_eq!(prepared["items"], json!([]));
    assert_eq!(
        a.sample("receiver", "agent_data.diverged", BACK).unwrap(),
        json!({"refs":[{"state":"at_cut"}]})
    );
    assert_eq!(
        a.sample("receiver", "agent_data.import", BACK).unwrap(),
        json!({"items": []})
    );
    assert_eq!(
        a.sql("SELECT COALESCE(removed_by,'-') FROM flows"),
        ["-"],
        "import writes nothing"
    );
    assert_eq!(
        a.sample("receiver", "agent_data.activate", BACK).unwrap(),
        json!({})
    );
    assert_leftover_retired(&a, &leftover);
    assert!(
        a.sql("SELECT flow_id FROM flows WHERE removed=0")
            .is_empty()
    );
}

/// Everything stored about the agent's own flow `f-own`, down to its bytes.
fn own_flow(a: &Computer) -> Vec<String> {
    a.sql(
        "SELECT json_array(f.state,f.disabled_by,f.approved_version,f.first_approved_at,f.owner,f.removed,f.removed_by) FROM flows f WHERE flow_id='f-own'
         UNION ALL SELECT json_array(version,hex(code_hash),script,manifest,state,approval_ref,approved_at) FROM installs WHERE flow_id='f-own'
         UNION ALL SELECT json_array(version,spec,state,anchor_ms,next_due_ms,updated_at) FROM schedules WHERE flow_id='f-own'",
    )
}

/// An automation that the agent wrote here exists nowhere else, so a move back
/// that doesn't carry it leaves it alone, although it never ran.
#[test]
fn an_approved_automation_that_never_ran_stays_through_a_move_back() {
    for (tag, carries) in [("empty", false), ("carrying", true)] {
        let door = FakeDoor::new();
        let a = Computer::new(&format!("own-{tag}-a"), &door);
        let c = Computer::new(&format!("own-{tag}-c"), &door);
        a.flow("f-own");
        let leftover = leftover_instance_beside(&a);
        let before = own_flow(&a);
        assert_eq!(before.len(), 3);
        if carries {
            c.seed();
        }
        seal_move_from(&door, &c, BACK);
        assert_eq!(
            a.sample("receiver", "agent_data.diverged", BACK).unwrap(),
            json!({"refs":[{"state":"at_cut"}]}),
            "{tag}"
        );
        a.sample("receiver", "agent_data.import", BACK).unwrap();
        for _ in 0..2 {
            assert_eq!(
                a.sample("receiver", "agent_data.activate", BACK).unwrap(),
                json!({}),
                "{tag}"
            );
            assert_eq!(own_flow(&a), before, "{tag}");
        }
        assert_leftover_retired(&a, &leftover);

        // The next move that basal takes part in brings it along.
        let b = Computer::new(&format!("own-{tag}-b"), &door);
        move_agent(&door, &a, &b, CUT);
        assert_eq!(
            b.sql("SELECT flow_id FROM flows WHERE flow_id='f-own' AND disabled_by='move'"),
            ["f-own"],
            "{tag}"
        );
    }
}

/// Automations can be switched off here for one departure after another.
#[test]
fn an_unused_automation_stays_through_a_second_move_back_with_nothing() {
    let door = FakeDoor::new();
    let a = Computer::new("own-twice-a", &door);
    let c = Computer::new("own-twice-c", &door);
    a.flow("f-own");
    let before = own_flow(&a);
    for cut in [BACK, CUT] {
        seal_move_from(&door, &c, cut);
        assert_eq!(
            a.sample("receiver", "agent_data.diverged", cut).unwrap(),
            json!({"refs":[{"state":"at_cut"}]})
        );
        a.sample("receiver", "agent_data.import", cut).unwrap();
        a.sample("receiver", "agent_data.activate", cut).unwrap();
        assert_eq!(own_flow(&a), before);
        c.sample("source", "agent_data.release", cut).unwrap();
    }
}

#[test]
fn an_incoming_automation_replaces_the_unused_one_with_its_id() {
    let door = FakeDoor::new();
    let a = Computer::new("own-same-a", &door);
    let c = Computer::new("own-same-c", &door);
    a.flow("f-alpha");
    c.seed();
    seal_move_from(&door, &c, BACK);
    a.sample("receiver", "agent_data.import", BACK).unwrap();
    a.sample("receiver", "agent_data.activate", BACK).unwrap();
    assert_eq!(
        a.sql("SELECT flow_id||':'||disabled_by FROM flows ORDER BY flow_id"),
        ["f-alpha:move", "f-beta:move"]
    );
    assert_eq!(a.sql("SELECT run_id FROM run_history"), ["run-a-1"]);
}
