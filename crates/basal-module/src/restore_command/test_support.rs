use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};

use cortexkit_restore::call::Call;
use cortexkit_restore::folder::{Computer, DOCUMENT_NAME, FolderEntry, Handoff};
use cortexkit_restore::plan::{Plan, SCHEMA};
use cortexkit_restore::run::{Phase, RestoreRunReply, restore_document_sha256};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::{Value, json};
use tempfile::TempDir;

use super::handoff::{LEASE_FILE, LEASE_ID, STORE_FILE, STORE_ID};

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

pub(super) const STORE_CONTENTS: &[u8] = b"Private store fixture, not a database";
pub(super) const LEASE_CONTENTS: &[u8] = b"Private lease fixture";
pub(super) const STORE_SOURCE: &str = "private-source.sqlite";
pub(super) const LEASE_SOURCE: &str = "private-source.lease";
pub(super) const STORE_READ_AT_MS: u64 = 658;
pub(super) const LEASE_READ_AT_MS: u64 = 321;

pub(super) struct HandoffFixture {
    pub run: RunFixture,
    pub document: Value,
    pub store_folder: PathBuf,
    pub lease_folder: PathBuf,
}

impl HandoffFixture {
    pub fn new(phase: Phase) -> Self {
        Self::with_files(phase, false, None, STORE_CONTENTS, LEASE_CONTENTS)
    }

    pub fn with_files(
        phase: Phase,
        this_computer: bool,
        format: Option<u64>,
        store_contents: &[u8],
        lease_contents: &[u8],
    ) -> Self {
        let mut run = RunFixture::new(phase);
        run.reply["plan"]["this_computer"] = json!(this_computer);
        sign_plan(&mut run.reply);
        let mut store = FolderEntry::new(STORE_ID, "items/private-store");
        store.to = Some(STORE_FILE.into());
        store.to_is = Some("file".into());
        store.read_at_ms = Some(STORE_READ_AT_MS);
        store.digest = Some(single_file_digest(STORE_SOURCE, store_contents));
        if let Some(format) = format {
            store.formats.insert(STORE_FILE.into(), format);
        }
        let mut lease = FolderEntry::new(LEASE_ID, "items/private-lease");
        lease.to = Some(LEASE_FILE.into());
        lease.to_is = Some("file".into());
        lease.read_at_ms = Some(LEASE_READ_AT_MS);
        lease.digest = Some(single_file_digest(LEASE_SOURCE, lease_contents));

        let store_folder = run.handoff.join(&store.path);
        let lease_folder = run.handoff.join(&lease.path);
        fs::create_dir_all(&store_folder).unwrap();
        fs::create_dir_all(&lease_folder).unwrap();
        fs::write(store_folder.join(STORE_SOURCE), store_contents).unwrap();
        fs::write(lease_folder.join(LEASE_SOURCE), lease_contents).unwrap();
        let mut document = Handoff::new("basal", vec![store, lease])
            .with_restore_run(RUN_ID)
            .with_undo(run.undo.to_str().unwrap())
            .with_computer(Computer {
                machine_id: Some("private-source-computer".into()),
                ..Computer::default()
            });
        document.this_computer = this_computer;
        let mut fixture = Self {
            run,
            document: serde_json::to_value(document).unwrap(),
            store_folder,
            lease_folder,
        };
        fixture.write_document();
        fixture
    }

    pub fn write_document(&mut self) {
        let bytes = serde_json::to_vec(&self.document).unwrap();
        fs::write(self.run.handoff.join(DOCUMENT_NAME), &bytes).unwrap();
        self.run.reply["step"]["document_sha256"] = json!(restore_document_sha256(&bytes));
    }
}

pub(super) fn single_file_digest(name: &str, bytes: &[u8]) -> String {
    let hash = restore_document_sha256(bytes);
    restore_document_sha256(format!("{hash}  {name}\n").as_bytes())
}
