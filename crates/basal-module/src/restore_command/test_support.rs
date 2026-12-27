use std::ffi::OsString;
use std::path::{Path, PathBuf};

use cortexkit_restore::call::Call;
use cortexkit_restore::plan::{Plan, SCHEMA};
use cortexkit_restore::run::{Phase, RestoreRunReply, restore_document_sha256};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::{Value, json};
use tempfile::TempDir;

pub(super) const RUN_ID: &str = "Private Run: not a backup id";

pub(super) struct RunFixture {
    pub root: TempDir,
    pub data: PathBuf,
    pub handoff: PathBuf,
    pub undo: PathBuf,
    pub call: Call,
    pub reply: Value,
}

impl RunFixture {
    pub fn new(phase: Phase) -> Self {
        let root = tempfile::Builder::new()
            .prefix("private-restore-")
            .tempdir()
            .unwrap();
        let data = root.path().join("private-data");
        let handoff = root.path().join("private-backup");
        let undo = root.path().join("private-undo");
        let call = run_call(phase, &handoff, &undo);
        let mut reply = json!({
            "op": RestoreRunReply::OP,
            "run": RUN_ID,
            "state": "running",
            "plan": {
                "schema": SCHEMA,
                "this_computer": false,
                "backup": {
                    "account_id": "private-account",
                    "device": "private-device",
                    "manifest_id": "private-manifest",
                    "commit_hash": "0".repeat(64),
                    "made_at_ms": 1
                },
                "modules": [{"module": "basal", "version": "0.1.0", "how": "command"}]
            },
            "step": {"module": "basal", "phase": phase, "storage": storage_at(data.join("store.db"))}
        });
        if matches!(phase, Phase::Check | Phase::Place) {
            reply["step"]["folder"] = json!(handoff);
            reply["step"]["document_sha256"] = json!(restore_document_sha256(b"synthetic handoff"));
        }
        if phase != Phase::Here {
            reply["step"]["undo"] = json!(undo);
        }
        if matches!(phase, Phase::Place | Phase::Undo) {
            reply["confirmed_at_ms"] = json!(42);
        }
        sign_plan(&mut reply);
        Self {
            root,
            data,
            handoff,
            undo,
            call,
            reply,
        }
    }
}

pub(super) fn run_call(phase: Phase, handoff: &Path, undo: &Path) -> Call {
    let mut args = match phase {
        Phase::Here => vec![OsString::from("--here")],
        Phase::Check => vec![handoff.into(), "--check".into()],
        Phase::Place => vec![handoff.into()],
        Phase::Undo => vec!["--undo".into(), undo.into()],
        Phase::Prepare | Phase::Start => panic!("not a restore command phase"),
    };
    args.extend(["--run".into(), RUN_ID.into()]);
    Call::parse(args).unwrap()
}

pub(super) fn storage_at(path: PathBuf) -> Value {
    json!(StorageDescriptor {
        module_id: "basal".into(),
        storage_namespace: "core".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.into_os_string().into_string().unwrap()
        },
    })
}

pub(super) fn sign_plan(reply: &mut Value) {
    let plan = Plan::from_value(reply["plan"].clone()).unwrap();
    reply["plan_sha256"] = json!(plan.canonical_digest().unwrap());
}
