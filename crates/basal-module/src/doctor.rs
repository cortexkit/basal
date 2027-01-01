//! Offline checks. This entry point must not start a store, logger, or daemon connection.

use std::ffi::OsString;
use std::fs::{self, File, Metadata};
use std::io::{self, Read as _};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use basal_core::schema::{CHAIN, NAMESPACE};
use basal_module::manifest::MODULE_ID;
use basal_module::pool::PoolConfig;
use basal_module::restore_lock::UNDO_PENDING_SENTENCE;
use cortexkit_causes::{Cause, Group};
use cortexkit_doctor::module::{self, CheckError, FixOutcome, FixRefusal, PreflightError};
use cortexkit_doctor::store::NotRead;
use cortexkit_doctor::{
    Evidence, EvidenceValue, Finding, FindingId, Fix, Mode, PathCategory, Severity,
};
use cortexkit_store::StoreError;
use rusqlite::Connection;

#[path = "store_failure/readonly.rs"]
mod readonly;
use readonly::{
    StoreStamp, check_integrity, cleanup_leftovers, damage_marker, open_immutable, sidecar,
};

const STORE_IN_USE: &str = "Automations' store is in use, so this check skipped it.";
const STORE_NEWER: &str = "Automations' store was upgraded by a newer build, so this build can't start on it. Run `ck upgrade` to install the newest release.";
const WORKER_MISSING: &str =
    "Automations' worker program is missing. Run `ck setup basal` to put back its current release.";
const STORE_CORRUPT: &str = "Automations' database is damaged. It was not repaired or deleted. Stop Automations, keep a copy of its data folder, then restore a good database from backup before starting it again.";
const RUN_LOG_DAMAGED: &str = "Automations can't start: its record of unfinished runs is damaged. Run `ck module stop basal`, move the folder `run-log` out of its data folder, then run `ck module start basal`.";
pub(crate) fn run(args: &[OsString]) -> ExitCode {
    module::run(
        args,
        check,
        // All findings have class none. The helper refuses before either callback.
        |_| Err(PreflightError::Failed),
        |_| FixOutcome::refused(FixRefusal::PlanChanged),
        include_str!("../doctor-manifest.json"),
    )
}

fn check(mode: Mode) -> Result<Vec<Finding>, CheckError> {
    let mut findings = Vec::new();
    if undo_pending()? {
        findings.push(finding(
            "store.undo_pending",
            Severity::Error,
            UNDO_PENDING_SENTENCE,
            [],
            vec![Cause::new("restore_undo_pending", "wait")],
        )?);
    } else if let Some(path) = store_path()? {
        check_store(&path, mode, &mut findings)?;
    }
    let worker = PoolConfig::beside_current_exe()
        .map_err(|_| CheckError)?
        .worker_binary;
    if !present(fs::metadata(&worker))?.is_some_and(|meta| meta.is_file()) {
        findings.push(finding(
            "worker.missing",
            Severity::Error,
            WORKER_MISSING,
            [(
                "path",
                EvidenceValue::Path {
                    category: PathCategory::Other,
                    path: worker.to_string_lossy().into_owned(),
                },
            )],
            vec![Cause::new("worker_missing", Group::NOT_FOUND)],
        )?);
    }
    Ok(findings)
}

fn undo_pending() -> Result<bool, CheckError> {
    let Some(home) = std::env::var_os("XDG_DATA_HOME") else {
        return Ok(false);
    };
    let home = Path::new(&home);
    if !home.is_absolute() {
        return Err(CheckError);
    }
    let data = home.join("cortexkit").join(MODULE_ID);
    let data = match fs::canonicalize(&data) {
        Ok(folder) => folder,
        // An interrupted Undo can leave the destination temporarily absent.
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let parent = data.parent().ok_or(CheckError)?;
            match fs::canonicalize(parent) {
                Ok(parent) => parent.join(MODULE_ID),
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
                Err(_) => return Err(CheckError),
            }
        }
        Err(_) => return Err(CheckError),
    };
    if !data.starts_with(fs::canonicalize(home).map_err(|_| CheckError)?) {
        return Ok(false);
    }
    let parent = data.parent().ok_or(CheckError)?;
    let leaf = data.file_name().ok_or(CheckError)?;
    for suffix in [".undo.pending", ".undo.ready"] {
        let mut name = OsString::from(".");
        name.push(leaf);
        name.push(suffix);
        if present(fs::symlink_metadata(parent.join(name)))?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn finding(
    id: &str,
    severity: Severity,
    summary: &str,
    evidence: impl IntoIterator<Item = (&'static str, EvidenceValue)>,
    causes: Vec<Cause>,
) -> Result<Finding, CheckError> {
    let evidence = evidence
        .into_iter()
        .map(|(name, value)| Evidence::new(name, value))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| CheckError)?;
    Finding::new(
        FindingId::new(id).map_err(|_| CheckError)?,
        severity,
        summary,
        evidence,
        Fix::none(false),
    )
    .and_then(|finding| finding.with_causes(causes))
    .map_err(|_| CheckError)
}

fn store_in_use() -> Result<Finding, CheckError> {
    finding(
        "store.in_use",
        Severity::Info,
        STORE_IN_USE,
        [],
        NotRead::InUse.finding().causes().to_vec(),
    )
}

fn present(result: io::Result<Metadata>) -> Result<Option<Metadata>, CheckError> {
    match result {
        Ok(meta) => Ok(Some(meta)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(CheckError),
    }
}

fn store_path() -> Result<Option<PathBuf>, CheckError> {
    let Some(home) = std::env::var_os("XDG_DATA_HOME") else {
        return Ok(None);
    };
    let home = Path::new(&home);
    if !home.is_absolute() {
        return Err(CheckError);
    }
    // Keep the daemon's layout, but join native components: a Windows
    // verbatim home (\\?\...) does not accept forward-slash separators.
    let path = home.join("cortexkit").join(MODULE_ID).join("store.db");
    let root = fs::canonicalize(home);
    let path = match fs::canonicalize(path) {
        Ok(path) => path,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let directory = match fs::canonicalize(home.join("cortexkit").join(MODULE_ID)) {
                Ok(directory) => directory,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(_) => return Err(CheckError),
            };
            if !directory.starts_with(root.map_err(|_| CheckError)?) {
                return Err(CheckError);
            }
            let path = directory.join("store.db");
            let marked = present(fs::symlink_metadata(damage_marker(&path)))?.is_some();
            if marked
                || StoreStamp::read(&path)
                    .map_err(|_| CheckError)?
                    .has_wal_without_database()
            {
                return Ok(Some(path));
            }
            return Ok(None);
        }
        Err(_) => return Err(CheckError),
    };
    let root = root.map_err(|_| CheckError)?;
    if !path.starts_with(root) || !fs::metadata(&path).map_err(|_| CheckError)?.is_file() {
        return Err(CheckError);
    }
    Ok(Some(path))
}

fn check_store(path: &Path, mode: Mode, findings: &mut Vec<Finding>) -> Result<(), CheckError> {
    let marked = present(fs::symlink_metadata(damage_marker(path)))?.is_some();
    if marked && (mode == Mode::Quick || present(fs::metadata(path))?.is_none()) {
        findings.push(store_corrupt(None)?);
        return Ok(());
    }
    let before = StoreStamp::read(path).map_err(|_| CheckError)?;
    if before.has_wal_without_database() {
        before.require_unchanged(path).map_err(|_| CheckError)?;
        findings.push(store_corrupt(None)?);
        return Ok(());
    }
    let sidecars_present = in_use(path)?;
    // SQLite reserves user_version for clients, but Basal's startup reads the
    // migration ledger instead. A header value cannot tell which schema Basal uses.
    let _user_version = header_version(path).map_err(|_| CheckError)?;

    let conn = open_immutable(path).map_err(|_| CheckError)?;
    let outcome = match CHAIN.check(&conn, NAMESPACE) {
        Ok(outcome) => Some(outcome),
        Err(StoreError::Damaged(_)) => None,
        Err(_) if marked => None,
        Err(_) if sidecars_present && !marked => {
            findings.push(store_in_use()?);
            return Ok(());
        }
        Err(_) => return Err(CheckError),
    };
    if sidecars_present && !marked && outcome.is_some_and(|outcome| outcome.can_serve()) {
        findings.push(store_in_use()?);
        return Ok(());
    }
    if mode == Mode::Quick && outcome.is_none() {
        // A checkpoint can make the main file look corrupt until the WAL is read.
        if before.has_wal() || before.require_unchanged(path).is_err() {
            findings.push(store_in_use()?);
        } else {
            findings.push(store_corrupt(None)?);
        }
        return Ok(());
    }
    if let Some(outcome) = outcome
        && let Some(cause) = outcome.cause(MODULE_ID)
    {
        findings.push(finding(
            "store.newer_than_program",
            Severity::Error,
            STORE_NEWER,
            [
                (
                    "store_version",
                    EvidenceValue::Count(outcome.migrated.recorded.into()),
                ),
                (
                    "program_version",
                    EvidenceValue::Count(outcome.migrated.chain_max.into()),
                ),
            ],
            vec![cause],
        )?);
    }
    if mode == Mode::Full {
        cleanup_leftovers(path).map_err(|_| CheckError)?;
        let problems = match check_integrity(path, &before) {
            Ok(problems) => problems,
            Err(basal_core::CoreError::StoreFault {
                kind: basal_core::error::StoreFault::Damaged,
                ..
            }) => 1,
            Err(_) => return Err(CheckError),
        };
        if problems != 0 {
            findings.push(store_corrupt(Some(problems))?);
            return Ok(());
        }
    }
    // A store without a recorded Basal migration has no Basal log to check.
    if !sidecars_present
        && outcome.is_some_and(|outcome| outcome.migrated.recorded != 0 && outcome.can_serve())
    {
        check_run_log(path, &conn, findings)?;
    }
    Ok(())
}

fn store_corrupt(problems: Option<u64>) -> Result<Finding, CheckError> {
    finding(
        "store.corrupt",
        Severity::Error,
        STORE_CORRUPT,
        problems.map(|problems| ("problems", EvidenceValue::Count(problems))),
        vec![StoreError::Damaged(String::new()).cause(MODULE_ID)],
    )
}

/// SQLite keeps these files beside the store for as long as it is open. Even a
/// read-only WAL connection can write read marks to the shm file.
fn in_use(path: &Path) -> Result<bool, CheckError> {
    for suffix in ["-wal", "-shm"] {
        if present(fs::symlink_metadata(sidecar(path, suffix)))?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn check_run_log(
    store: &Path,
    conn: &Connection,
    findings: &mut Vec<Finding>,
) -> Result<(), CheckError> {
    let root = store.with_file_name("run-log");
    // A store that cannot answer is damaged itself, which a full check reports.
    let Ok(Some(damage)) = basal_core::run_log::find_damage(conn, &root) else {
        return Ok(());
    };
    // Automations opens its store before its log, and may have started since the
    // first look. A log that is being written can look damaged.
    if in_use(store)? {
        findings.push(store_in_use()?);
        return Ok(());
    }
    let path = |path: &Path| EvidenceValue::Path {
        category: PathCategory::Data,
        path: path.to_string_lossy().into_owned(),
    };
    findings.push(finding(
        "run_log.damaged",
        Severity::Error,
        RUN_LOG_DAMAGED,
        [("folder", path(&root)), ("file", path(&damage.path))],
        vec![Cause::new("run_log_damaged", Group::DISK)],
    )?);
    Ok(())
}

fn header_version(path: &Path) -> io::Result<Option<u32>> {
    let mut prefix = [0; 64];
    match File::open(path)?.read_exact(&mut prefix) {
        Ok(()) => Ok(Some(u32::from_be_bytes([
            prefix[60], prefix[61], prefix[62], prefix[63],
        ]))),
        // A truncated store has no version header. Let the full check assess it.
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(None),
        Err(error) => Err(error),
    }
}
