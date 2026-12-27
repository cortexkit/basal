use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use basal_core::schema::{MIGRATIONS, NAMESPACE};
use basal_core::{Config, CoreError, Durability, NoHooks, Runtime, Store};
use basal_host::MockCatalog;
use basal_host::mock::MockHost;
use basal_testkit::dev_binary;
use cortexkit_doctor::runner::{self, Options};
use cortexkit_doctor::{
    CheckOutput, EvidenceValue, Finding, FindingId, FixClass, FixResult, Mode, PathCategory,
    Severity,
};
use cortexkit_doctor_conformance::{Adapter, Outcome};
use rusqlite::Connection;
use tempfile::TempDir;

struct Fixture {
    root: TempDir,
    program: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        Self {
            // Reserved URI characters must not change which database SQLite opens.
            root: tempfile::Builder::new()
                .prefix("basal#%doctor-")
                .tempdir()
                .unwrap(),
            program: dev_binary(env!("CARGO_BIN_EXE_ck-basal")),
        }
    }

    fn data(&self) -> PathBuf {
        self.root.path().join("data")
    }

    fn options(&self) -> Options {
        Options::new()
            .with_data_home(self.data())
            .with_config_home(self.root.path().join("config"))
            .with_force_setsid(true)
    }

    fn check(&self, mode: Mode) -> CheckOutput {
        runner::check(&self.program, mode, &self.options()).expect("doctor check")
    }
}

fn store(data: &Path) -> PathBuf {
    data.join("cortexkit/basal/store.db")
}

fn seed_store(data: &Path) -> Connection {
    let path = store(data);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let conn = Connection::open(path).unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE sample (n INTEGER);")
        .unwrap();
    conn
}

fn finding<'a>(output: &'a CheckOutput, id: &str, severity: Severity) -> &'a Finding {
    let found = output.findings().iter().find(|f| f.id().as_str() == id);
    let found = found.unwrap_or_else(|| panic!("missing finding {id}"));
    assert_eq!(found.severity(), severity);
    // Older versions of `ck doctor` display the summary as written.
    let expected = match id {
        "store.in_use" => "Automations' store is in use, so this check skipped it.",
        "store.newer_than_program" => {
            "Automations' store was upgraded by a newer build, so this build can't start on it. Run `ck upgrade` to install the newest release."
        }
        "worker.missing" => {
            "Automations' worker program is missing. Run `ck setup basal` to put back its current release."
        }
        "store.corrupt" => {
            "Automations' database is damaged. Run `ck module stop basal`, move its data folder somewhere else, then run `ck module start basal`. It starts empty, and your Fonsos set up their automations again."
        }
        "run_log.damaged" => {
            "Automations can't start: its record of unfinished runs is damaged. Run `ck module stop basal`, move the folder `run-log` out of its data folder, then run `ck module start basal`."
        }
        _ => panic!("unexpected finding {id}"),
    };
    assert_eq!(found.summary(), expected);
    assert!(
        (1..=200).contains(&found.summary().chars().count()),
        "{id} summary"
    );
    assert_eq!(found.fix().class(), FixClass::None);
    assert!(!found.fix().needs_stop());
    found
}

#[test]
fn doctor_worker_missing() {
    let f = Fixture::new();
    let output = f.check(Mode::Quick);
    let missing = finding(&output, "worker.missing", Severity::Error);
    let file = f.program.file_stem().unwrap().to_string_lossy();
    let expected = f
        .program
        .with_file_name(format!("{file}-worker{}", std::env::consts::EXE_SUFFIX));
    assert_eq!(missing.evidence().len(), 1);
    assert_eq!(
        missing.evidence()[0].value(),
        &EvidenceValue::Path {
            category: PathCategory::Other,
            path: expected.to_string_lossy().into_owned(),
        }
    );
    assert_eq!(
        output.findings().len(),
        1,
        "fresh install has no store findings"
    );
    assert!(!f.data().exists(), "doctor created the data home");
}

#[test]
fn doctor_store_newer_than_program() {
    let f = Fixture::new();
    let current = MIGRATIONS.last().unwrap().version;
    let conn = seed_store(&f.data());
    conn.execute_batch("CREATE TABLE cortexkit_schema_version (namespace TEXT, version INTEGER);")
        .unwrap();
    conn.execute(
        "INSERT INTO cortexkit_schema_version VALUES ('other', ?1)",
        [current + 2],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO cortexkit_schema_version VALUES (?1, ?2)",
        (NAMESPACE, current),
    )
    .unwrap();
    conn.pragma_update(None, "user_version", current + 3)
        .unwrap();
    drop(conn);
    assert!(
        f.check(Mode::Quick)
            .findings()
            .iter()
            .all(|f| !f.id().as_str().starts_with("store."))
    );

    let conn = Connection::open(store(&f.data())).unwrap();
    conn.pragma_update(None, "user_version", 0).unwrap();
    conn.execute(
        "INSERT INTO cortexkit_schema_version VALUES (?1, ?2)",
        (NAMESPACE, current + 1),
    )
    .unwrap();
    drop(conn);
    for mode in [Mode::Quick, Mode::Full] {
        let output = f.check(mode);
        let newer = finding(&output, "store.newer_than_program", Severity::Error);
        let evidence: Vec<_> = newer
            .evidence()
            .iter()
            .map(|e| (e.name(), e.value().clone()))
            .collect();
        assert_eq!(
            evidence,
            [
                (
                    "store_version",
                    EvidenceValue::Count(u64::from(current + 1))
                ),
                ("program_version", EvidenceValue::Count(u64::from(current))),
            ]
        );
    }
}

#[test]
fn doctor_store_corrupt_is_full_only() {
    let f = Fixture::new();
    let conn = seed_store(&f.data());
    // Rewrite the schema after inserting rows so quick_check reports two NULL violations.
    conn.execute_batch(
        "INSERT INTO sample VALUES (NULL), (NULL);
         PRAGMA writable_schema=ON;
         UPDATE sqlite_schema SET sql='CREATE TABLE sample (n INTEGER NOT NULL)' WHERE name='sample';
         PRAGMA writable_schema=OFF;",
    )
    .unwrap();
    drop(conn);
    assert!(
        f.check(Mode::Quick)
            .findings()
            .iter()
            .all(|f| !f.id().as_str().starts_with("store."))
    );
    let output = f.check(Mode::Full);
    let corrupt = finding(&output, "store.corrupt", Severity::Error);
    assert_eq!(corrupt.evidence().len(), 1);
    assert_eq!(corrupt.evidence()[0].value(), &EvidenceValue::Count(2));

    // A malformed database can fail the pragma itself instead of returning rows.
    fs::write(store(&f.data()), [b'x'; 1024]).unwrap();
    let output = f.check(Mode::Full);
    let corrupt = finding(&output, "store.corrupt", Severity::Error);
    assert_eq!(corrupt.evidence().len(), 1);
    assert_eq!(corrupt.evidence()[0].value(), &EvidenceValue::Count(1));
}

#[test]
fn doctor_store_in_use_for_either_sidecar_without_changing_files() {
    let f = Fixture::new();
    drop(seed_store(&f.data()));
    let path = store(&f.data());
    let files = || {
        let mut files: Vec<_> = fs::read_dir(path.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        files.sort();
        files
    };
    let clean = files();
    assert_eq!(clean, ["store.db"]);
    for mode in [Mode::Quick, Mode::Full] {
        let output = f.check(mode);
        assert!(
            output
                .findings()
                .iter()
                .all(|f| !f.id().as_str().starts_with("store."))
        );
        assert_eq!(files(), clean);
    }

    for sidecar in ["store.db-wal", "store.db-shm"] {
        let sidecar = path.with_file_name(sidecar);
        fs::write(&sidecar, b"sidecar without its counterpart").unwrap();
        let before = files();
        for mode in [Mode::Quick, Mode::Full] {
            let output = f.check(mode);
            finding(&output, "store.in_use", Severity::Info);
            let store_findings = output
                .findings()
                .iter()
                .filter(|f| f.id().as_str().starts_with("store."));
            assert_eq!(store_findings.count(), 1);
            assert_eq!(files(), before);
        }
        fs::remove_file(sidecar).unwrap();
    }
}

/// A log that basal refuses must be reported with a remedy that works, and the
/// doctor must only read it.
#[test]
fn doctor_run_log_damaged() {
    let f = Fixture::new();
    let path = store(&f.data());
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let start = || {
        let runtime = Runtime::new(
            Arc::new(Store::open(path.clone(), Durability::throwaway())?),
            Arc::new(MockHost::new()),
            Arc::new(MockCatalog::standard()),
            Arc::new(NoHooks),
            None,
            Config::default(),
        )?;
        runtime.quiesce();
        Ok::<_, CoreError>(())
    };
    let damage = |mode| {
        let output = f.check(mode);
        let found: Vec<_> = output
            .findings()
            .iter()
            .filter(|f| f.id().as_str() != "worker.missing")
            .cloned()
            .collect();
        found
    };
    start().unwrap();
    for mode in [Mode::Quick, Mode::Full] {
        assert_eq!(damage(mode), [], "a log that starts");
    }

    let root = path.with_file_name("run-log");
    let epoch = fs::read_dir(&root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap();
    let segments = || {
        let mut files: Vec<_> = fs::read_dir(&epoch)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .map(|path| (path.clone(), fs::read(path).unwrap()))
            .collect();
        files.sort();
        files
    };
    let (first, mut bytes) = segments().remove(0);
    bytes[0] ^= 1;
    fs::write(&first, bytes).unwrap();
    assert!(start().is_err(), "the damage must stop a start");

    let before = segments();
    for mode in [Mode::Quick, Mode::Full] {
        let output = f.check(mode);
        let found = finding(&output, "run_log.damaged", Severity::Error);
        let evidence: Vec<_> = found
            .evidence()
            .iter()
            .map(|e| (e.name().to_owned(), e.value().clone()))
            .collect();
        // The doctor resolves links on the way to the store.
        let shown = |path: &Path| EvidenceValue::Path {
            category: PathCategory::Data,
            path: fs::canonicalize(path)
                .unwrap()
                .to_string_lossy()
                .into_owned(),
        };
        assert_eq!(
            evidence,
            [
                ("folder".to_owned(), shown(&root)),
                ("file".to_owned(), shown(&first))
            ]
        );
        assert_eq!(segments(), before);
    }

    let sidecar = path.with_file_name("store.db-wal");
    fs::write(&sidecar, b"in use").unwrap();
    let found = damage(Mode::Full);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].id().as_str(), "store.in_use");
    fs::remove_file(sidecar).unwrap();

    fs::rename(&root, path.with_file_name("run-log-damaged")).unwrap();
    start().expect("the remedy must work");
    assert_eq!(damage(Mode::Full), []);
}

#[test]
fn doctor_refuses_fixes() {
    let f = Fixture::new();
    let digest = format!("sha256:{}", "0".repeat(64));
    for (id, code) in [
        ("worker.missing", "plan_changed"),
        ("other", "unknown_finding"),
    ] {
        let output = runner::fix(
            &f.program,
            &FindingId::new(id).unwrap(),
            &digest,
            1_000,
            Mode::Quick,
            &f.options(),
        )
        .unwrap();
        assert_eq!(output.result(), FixResult::Refused);
        assert_eq!(output.code(), Some(code));
    }
}

#[test]
fn doctor_conformance() {
    struct Basal(PathBuf);

    impl Adapter for Basal {
        fn program(&self) -> &Path {
            &self.0
        }

        fn seed(&mut self, data: &Path, _: &Path) -> std::io::Result<()> {
            drop(seed_store(data));
            Ok(())
        }
    }

    let program = dev_binary(env!("CARGO_BIN_EXE_ck-basal"));
    let results = cortexkit_doctor_conformance::run(&mut Basal(program));
    for rule in &results {
        println!("{}: {:?}", rule.name, rule.outcome);
    }
    for rule in results {
        if rule.name.starts_with("fix.") {
            assert!(matches!(rule.outcome, Outcome::Skipped { .. }), "{rule:?}");
        } else {
            assert_eq!(rule.outcome, Outcome::Passed, "{rule:?}");
        }
    }
}
