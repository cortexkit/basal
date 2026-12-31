use super::*;
use crate::restore_lock::RestoreLock;
use basal_core::{Boundary, Clock, NoHooks, Step};
use rusqlite::{Connection, OpenFlags};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

const UNFINISHED_UNDO: &str = "an unfinished Undo must complete before Automations can start";

fn private_tempdir() -> tempfile::TempDir {
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(fs::Permissions::from_mode(0o700));
    }
    builder.prefix("startup-lock-").tempdir().unwrap()
}

fn config(data: &Path) -> ModuleConfig {
    ModuleConfig {
        store_path: data.join("store.db"),
        durability: Durability::throwaway(),
        runtime: Config {
            clock: Clock::manual(20_000),
            ..Config::default()
        },
        pool: PoolConfig::new("unused", crate::process::WorkerLaunch::Plain),
        engine: EngineConfig::default(),
        dry_run: DryRunConfig::new(data.join("dry-run")),
    }
}

fn decision() -> ReplacementDecision {
    ReplacementDecision::from_registration(Some("0123456789abcdef0123456789abcdef"), Some(37))
        .unwrap()
        .unwrap()
}

#[test]
fn service_locks_before_open_and_through_the_last_store_handle() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("automation-data");
    let config = config(&data);
    let prepare = || Module::prepare(&config, None, Arc::new(NoHooks));
    let restoring = RestoreLock::acquire(&data).unwrap();
    assert!(
        prepare()
            .err()
            .unwrap()
            .detail
            .contains("locking the store")
    );
    assert!(!data.exists());
    drop(restoring);

    let prepared = prepare().unwrap();
    let request = prepared.store.clone();
    drop(prepared);
    assert_eq!(
        RestoreLock::acquire(&data).err().unwrap().kind(),
        std::io::ErrorKind::WouldBlock
    );
    drop(request);
    drop(RestoreLock::acquire(&data).unwrap());
}

#[test]
fn service_follows_link_but_restore_requires_real_folder() {
    let root = private_tempdir();
    let data = root.path().join("automation-data");
    let alias = root.path().join("linked-data");
    fs::create_dir(&data).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&data, &alias).unwrap();
    #[cfg(windows)]
    {
        let output = std::process::Command::new("cmd.exe")
            .args(["/d", "/c", "mklink", "/J"])
            .arg(&alias)
            .arg(&data)
            .output()
            .unwrap();
        assert!(output.status.success(), "mklink /J failed: {output:?}");
    }

    let config = config(&alias);
    let prepare = || Module::prepare(&config, None, Arc::new(NoHooks));
    let pending = root.path().join(".automation-data.undo.pending");
    fs::write(&pending, b"unfinished record").unwrap();
    assert_eq!(prepare().err().unwrap().detail, UNFINISHED_UNDO);
    fs::remove_file(pending).unwrap();

    let restoring = RestoreLock::acquire(&data).unwrap();
    assert!(
        prepare()
            .err()
            .unwrap()
            .detail
            .contains("locking the store")
    );
    drop(restoring);
    let serving = prepare().unwrap();
    assert!(data.join("store.db").is_file());
    assert!(!root.path().join(".linked-data.restore.lock").exists());
    assert_eq!(
        RestoreLock::acquire(&alias).err().unwrap().kind(),
        std::io::ErrorKind::InvalidInput
    );
    assert_eq!(
        RestoreLock::acquire(&data).err().unwrap().kind(),
        std::io::ErrorKind::WouldBlock
    );
    drop(serving);
    drop(RestoreLock::acquire(&data).unwrap());
    #[cfg(windows)]
    fs::remove_dir(alias).unwrap();
}

#[test]
fn service_refuses_pending_before_creating_an_absent_store() {
    let root = private_tempdir();
    let data = root.path().join("automation-data");
    let pending = root.path().join(".automation-data.undo.pending");
    fs::write(&pending, b"unfinished record").unwrap();
    let config = config(&data);
    let replacement = decision();
    let prepare_error = || {
        Module::prepare(&config, Some(&replacement), Arc::new(NoHooks))
            .err()
            .expect("an unfinished Undo must prevent startup")
            .detail
    };

    let restoring = RestoreLock::acquire(&data).unwrap();
    let would_block = std::io::Error::from(std::io::ErrorKind::WouldBlock);
    assert_eq!(
        prepare_error(),
        format!("locking the store for startup: {would_block}")
    );
    drop(restoring);
    assert_eq!(prepare_error(), UNFINISHED_UNDO);
    assert!(!data.exists());
    assert_eq!(fs::read(&pending).unwrap(), b"unfinished record");
    assert!(!root.path().join(".automation-data.undo.ready").exists());
}

#[test]
fn service_removes_copies_left_by_a_killed_restore_command() {
    use crate::restore_command::swap::scratch::prefix;

    let root = private_tempdir();
    let data = root.path().join("automation-data");
    let config = config(&data);
    let lock = RestoreLock::acquire(&data).unwrap();
    let mine = prefix("restore-inventory", lock.canonical_folder());
    let other = prefix("restore-inventory", &root.path().join("other-data"));
    drop(lock);
    let [mine, other] = [mine, other].map(|prefix| {
        let folder = root.path().join(format!("{prefix}{}", "a".repeat(32)));
        subc_os::create_private_directory_exclusive(&folder).unwrap();
        fs::write(folder.join("store.db"), b"copied database").unwrap();
        folder
    });

    // An unfinished Undo may still need its files.
    let pending = root.path().join(".automation-data.undo.pending");
    fs::write(&pending, b"unfinished record").unwrap();
    let prepare = || Module::prepare(&config, None, Arc::new(NoHooks));
    assert_eq!(prepare().err().unwrap().detail, UNFINISHED_UNDO);
    assert!(mine.exists());
    fs::remove_file(pending).unwrap();

    drop(prepare().unwrap());
    assert!(!mine.exists());
    assert!(other.join("store.db").exists());
}

#[test]
fn service_refuses_ready_before_opening_the_existing_store() {
    let root = private_tempdir();
    let data = root.path().join("automation-data");
    let config = config(&data);
    fs::create_dir(&data).unwrap();
    fs::write(&config.store_path, b"not a SQLite database").unwrap();
    let ready = root.path().join(".automation-data.undo.ready");
    fs::write(&ready, b"malformed record").unwrap();

    let error = Module::prepare(&config, Some(&decision()), Arc::new(NoHooks))
        .err()
        .unwrap()
        .detail;
    assert_eq!(error, UNFINISHED_UNDO);
    assert_eq!(fs::read(&ready).unwrap(), b"malformed record");
    assert_eq!(
        fs::read(&config.store_path).unwrap(),
        b"not a SQLite database"
    );
    assert_eq!(fs::read_dir(&data).unwrap().count(), 1);
    assert!(!root.path().join(".automation-data.undo.pending").exists());
}

#[cfg(unix)]
#[test]
fn service_refuses_unreadable_and_dangling_handoff_names() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let root = private_tempdir();
    let data = root.path().join("automation-data");
    let config = config(&data);
    let pending = root.path().join(".automation-data.undo.pending");
    let ready = root.path().join(".automation-data.undo.ready");
    let prepare_error = || {
        Module::prepare(&config, None, Arc::new(NoHooks))
            .err()
            .expect("an unfinished Undo must prevent startup")
            .detail
    };

    fs::write(&ready, b"unreadable record").unwrap();
    fs::set_permissions(&ready, fs::Permissions::from_mode(0o000)).unwrap();
    assert_eq!(prepare_error(), UNFINISHED_UNDO);
    assert_eq!(
        fs::metadata(&ready).unwrap().permissions().mode() & 0o777,
        0
    );
    fs::set_permissions(&ready, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(fs::read(&ready).unwrap(), b"unreadable record");
    fs::remove_file(&ready).unwrap();

    let missing_target = root.path().join("missing");
    symlink(&missing_target, &pending).unwrap();
    assert_eq!(prepare_error(), UNFINISHED_UNDO);
    assert_eq!(fs::read_link(&pending).unwrap(), missing_target);
    assert!(!missing_target.exists());
    assert!(!data.exists());
}

struct BeforeRecovery {
    db: PathBuf,
    seen: AtomicBool,
}

impl Hooks for BeforeRecovery {
    fn at(&self, _: &str, boundary: &Boundary) -> Step {
        if *boundary == Boundary::MigrationSweepReady {
            let db =
                Connection::open_with_flags(&self.db, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            assert_eq!(
                flow_state(&db),
                (
                    "disabled".into(),
                    Some("operator:replacement".into()),
                    Some(20_000)
                ),
                "the replacement pause must already be committed during the migration sweep"
            );
            assert_eq!(
                RestoreLock::acquire(self.db.parent().unwrap())
                    .err()
                    .unwrap()
                    .kind(),
                std::io::ErrorKind::WouldBlock
            );
            self.seen.store(true, Ordering::Relaxed);
        }
        Step::Continue
    }
}

fn flow_state(db: &Connection) -> (String, Option<String>, Option<i64>) {
    db.query_row(
        "SELECT state,disabled_by,disabled_at FROM flows WHERE flow_id='normal'",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
    .unwrap()
}

fn seed(config: &ModuleConfig, extra_sql: &str) {
    let store = config.open_store().unwrap();
    store
        .write(|tx| {
            tx.execute(
                "INSERT INTO flows(flow_id,created_at,approved_version) VALUES ('normal',1,1)",
                [],
            )?;
            tx.execute_batch(extra_sql)?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn service_commits_replacement_under_lock_before_host_recovery() {
    let root = tempfile::tempdir().unwrap();
    let config = config(&root.path().join("automation-data"));
    seed(&config, "");
    let probe = Arc::new(BeforeRecovery {
        db: config.store_path.clone(),
        seen: AtomicBool::new(false),
    });
    let prepared = Module::prepare(&config, Some(&decision()), probe.clone()).unwrap();
    assert!(probe.seen.load(Ordering::Relaxed));
    drop(prepared);
}

#[test]
fn service_refuses_invalid_restore_before_changing_rows_with_or_without_replacement() {
    let root = tempfile::tempdir().unwrap();
    let config = config(&root.path().join("automation-data"));
    seed(
        &config,
        "INSERT INTO meta VALUES ('restore.at_rest','broken');",
    );
    let decision = decision();
    for replacement in [Some(&decision), None] {
        let error = Module::prepare(&config, replacement, Arc::new(NoHooks))
            .err()
            .unwrap()
            .detail;
        assert!(
            error.contains("missing restore.local_initialization"),
            "{error}"
        );
        let store = config.open_store().unwrap();
        assert!(matches!(store.restore_hold(), RestoreHold::Invalid(_)));
        store.read(|db| {
            assert_eq!(flow_state(db), ("enabled".into(), None, None));
            assert_eq!(
                db.query_row("SELECT value FROM meta WHERE key='restore.at_rest'", [], |r| r.get::<_, String>(0))?,
                "broken"
            );
            assert_eq!(db.query_row("SELECT count(*) FROM meta WHERE key GLOB 'replacement*' OR key='migration_phase'", [], |r| r.get::<_, i64>(0))?, 0);
            Ok(())
        }).unwrap();
    }
}
