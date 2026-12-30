use std::cell::Cell;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use basal_core::{Durability, NoHooks, Store, run_cutover};
use cortexkit_restore::call::Call;
use cortexkit_restore::folder::{Computer, DOCUMENT_NAME, FolderEntry, Handoff};
use cortexkit_restore::plan::{Plan, SCHEMA};
use cortexkit_restore::run::{Phase, RestoreRunReply, restore_document_sha256};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

use super::handoff::{LEASE_FILE, LEASE_ID, STORE_FILE, STORE_ID};

pub(super) const RUN_ID: &str = "Private Run: not a backup id";
pub(super) const PRIVATE_NOTE: &str = "private note about the copied automations";
pub(super) const NO_SYNC_PRAGMAS: &str = "PRAGMA synchronous=OFF; PRAGMA fullfsync=OFF;";

thread_local! {
    static REAL_FLUSH: Cell<bool> = const { Cell::new(false) };
}

pub(super) fn real_flush() -> bool {
    REAL_FLUSH.get()
}

pub(super) fn with_real_flush<T>(check: impl FnOnce() -> T) -> T {
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            REAL_FLUSH.set(self.0);
        }
    }
    // The smoke checks are synchronous; opting in must not affect other tests.
    let _reset = Reset(REAL_FLUSH.replace(true));
    check()
}

pub(super) fn sqlite_durability() -> Durability {
    if real_flush() {
        Durability::default()
    } else {
        Durability::throwaway()
    }
}

pub(super) fn private_tempdir() -> TempDir {
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        builder.permissions(fs::Permissions::from_mode(0o700));
    }
    builder.prefix("private-restore-").tempdir().unwrap()
}

/// Older fixtures need the tables of their version, not just its number.
/// Drop the regrant guard first: its trigger reads restored_customs.
pub(super) fn set_layout(conn: &rusqlite::Connection, version: i64) {
    use basal_core::schema::NAMESPACE;

    assert!(matches!(version, 77..=79));
    let tx = conn.unchecked_transaction().unwrap();
    if version < 79 {
        tx.execute_batch(
            "DROP TABLE exchanged_requests;
             DROP TABLE undo_regrant_guards;
             DROP TABLE undo_schedule_skips;
             DROP TABLE undo_transfer_authority;
             DROP TABLE undo_denied_runs;
             DROP TABLE undo_denials;
             DROP TABLE undo_exchanges;
             DROP TABLE undo_copied_installs;
             DROP TABLE undo_ended_attempts;
             DROP TABLE undo_removals;
             DROP TABLE undo_tracking;
             DROP TABLE undo_use;
             ALTER TABLE schedules DROP COLUMN generation;
             ALTER TABLE schedule_fires DROP COLUMN generation;
             DROP TABLE restored_programs;
             DROP TABLE local_install_ids;
             DROP TABLE restored_customs;
             DROP VIEW checked_catalog_installs;
             DROP INDEX catalog_installs_waiting;
             ALTER TABLE catalog_installs DROP COLUMN awaiting_local_check;",
        )
        .unwrap();
    }
    assert_eq!(
        tx.execute(
            "DELETE FROM cortexkit_schema_version WHERE namespace=?1 AND version>?2",
            (NAMESPACE, version),
        )
        .unwrap(),
        (79 - version) as usize
    );
    if version == 77 {
        tx.execute_batch("DROP TABLE cortexkit_schema_needed")
            .unwrap();
    } else {
        assert_eq!(
            tx.execute(
                "UPDATE cortexkit_schema_needed SET version=?1 WHERE namespace=?2",
                (version, NAMESPACE),
            )
            .unwrap(),
            1
        );
    }
    tx.commit().unwrap();
}

pub(super) fn seed_pending_revocation(conn: &rusqlite::Connection) {
    conn.execute(
        "INSERT INTO outbox(at,kind,flow_id,body,retry_at)
         VALUES (1,'secret.revoke_flow_grants','private flow',?1,9223372036854775807)",
        [PRIVATE_NOTE],
    )
    .unwrap();
}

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
        Self::at(phase, false)
    }

    fn at(phase: Phase, separate_homes: bool) -> Self {
        let root = private_tempdir();
        let (source_home, destination_home) = if separate_homes {
            let source = root.path().join("private-source-home");
            let destination = root.path().join("private-destination-home");
            fs::create_dir(&source).unwrap();
            fs::create_dir(&destination).unwrap();
            (source, destination)
        } else {
            (root.path().to_owned(), root.path().to_owned())
        };
        let data = destination_home.join("private-data");
        let handoff = source_home.join("private-backup");
        let undo = destination_home.join("private-undo");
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
        Self::with_run(
            RunFixture::new(phase),
            this_computer,
            format,
            store_contents,
            lease_contents,
        )
    }

    pub fn across_homes(phase: Phase, store_contents: &[u8], lease_contents: &[u8]) -> Self {
        let run = RunFixture::at(phase, true);
        fs::create_dir(&run.data).unwrap();
        fs::write(
            run.data.join(STORE_FILE),
            b"private destination store bytes",
        )
        .unwrap();
        fs::write(
            run.data.join(LEASE_FILE),
            b"private destination lease bytes",
        )
        .unwrap();
        fs::create_dir_all(run.undo.join("private-prior-generation")).unwrap();
        fs::write(
            run.undo.join("private-prior-generation/private-note"),
            PRIVATE_NOTE,
        )
        .unwrap();
        Self::with_run(run, false, None, store_contents, lease_contents)
    }

    fn with_run(
        mut run: RunFixture,
        this_computer: bool,
        format: Option<u64>,
        store_contents: &[u8],
        lease_contents: &[u8],
    ) -> Self {
        run.reply["plan"]["this_computer"] = json!(this_computer);
        if !this_computer {
            run.reply["plan"]["lost"] = json!({"machine_id":"private-source-computer"});
        }
        sign_plan(&mut run.reply);
        let mut store = FolderEntry::new(STORE_ID, "items/private-store");
        store.extra.insert("note".into(), json!(PRIVATE_NOTE));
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

    pub fn original_trees(&self) -> [Tree; 3] {
        [&self.run.handoff, &self.run.data, &self.run.undo].map(|root| snapshot(root))
    }
}

pub(super) fn single_file_digest(name: &str, bytes: &[u8]) -> String {
    let hash = restore_document_sha256(bytes);
    restore_document_sha256(format!("{hash}  {name}\n").as_bytes())
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum TreeEntry {
    Directory,
    File([u8; 32]),
    Link(PathBuf),
}

pub(super) type Tree = BTreeMap<PathBuf, TreeEntry>;

pub(super) fn snapshot(root: &Path) -> Tree {
    fn visit(root: &Path, path: &Path, tree: &mut Tree) {
        let metadata = fs::symlink_metadata(path).unwrap();
        let entry = if metadata.is_symlink() {
            TreeEntry::Link(fs::read_link(path).unwrap())
        } else if metadata.is_dir() {
            for entry in fs::read_dir(path).unwrap() {
                visit(root, &entry.unwrap().path(), tree);
            }
            TreeEntry::Directory
        } else {
            assert!(metadata.is_file());
            // Windows denies even a read at EOF through a second handle while
            // the restore lock is held. An empty file's length already tells us
            // its exact contents. Still compare its path, type and digest.
            let digest = if metadata.len() == 0 {
                Sha256::digest([])
            } else {
                Sha256::digest(fs::read(path).unwrap_or_else(|e| panic!("read {path:?}: {e}")))
            };
            TreeEntry::File(digest.into())
        };
        tree.insert(path.strip_prefix(root).unwrap().to_owned(), entry);
    }

    let mut tree = Tree::new();
    visit(root, root, &mut tree);
    tree
}

pub(super) fn seed_store(data: &Path) -> PathBuf {
    let (main, lease) = converted_store_pair(|_| {});
    write_store_pair(data, &main, &lease)
}

pub(super) fn write_store_pair(data: &Path, main: &[u8], lease: &[u8]) -> PathBuf {
    fs::create_dir(data).unwrap();
    let path = data.join(STORE_FILE);
    fs::write(&path, main).unwrap();
    fs::write(data.join(LEASE_FILE), lease).unwrap();
    path
}

pub(super) fn converted_store_pair(seed: impl FnOnce(&Store)) -> (Vec<u8>, Vec<u8>) {
    let temporary = tempfile::tempdir().unwrap();
    let path = temporary.path().join(STORE_FILE);
    let store = Arc::new(Store::open(&path, sqlite_durability()).unwrap());
    run_cutover::Migration::new(
        store.clone(),
        temporary.path().join("run-log"),
        Arc::new(NoHooks),
    )
    .run()
    .unwrap();
    assert_eq!(
        run_cutover::phase(&store).unwrap(),
        run_cutover::Phase::Done
    );
    seed(&store);
    drop(store);

    let conn = rusqlite::Connection::open(&path).unwrap();
    if !real_flush() {
        conn.execute_batch(NO_SYNC_PRAGMAS).unwrap();
    }
    let busy: i64 = conn
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
        .unwrap();
    assert_eq!(busy, 0);
    conn.close().unwrap();
    (
        fs::read(path).unwrap(),
        fs::read(temporary.path().join(LEASE_FILE)).unwrap(),
    )
}
