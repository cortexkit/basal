//! Offline checks. This entry point must not start a store, logger, or daemon connection.

use std::ffi::OsString;
use std::fmt::Write as _;
use std::fs::{self, File, Metadata};
use std::io::{self, Read as _};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use basal_core::schema::{CHAIN, NAMESPACE};
use basal_module::manifest::MODULE_ID;
use basal_module::pool::PoolConfig;
use cortexkit_causes::{Cause, Group};
use cortexkit_doctor::module::{self, CheckError, FixOutcome, FixRefusal, PreflightError};
use cortexkit_doctor::store::NotRead;
use cortexkit_doctor::{
    Evidence, EvidenceValue, Finding, FindingId, Fix, Mode, PathCategory, Severity,
};
use cortexkit_store::StoreError;
use rusqlite::{Connection, OpenFlags};

const STORE_IN_USE: &str = "Automations' store is in use, so this check skipped it.";
const STORE_NEWER: &str = "Automations' store was upgraded by a newer build, so this build can't start on it. Run `ck upgrade` to install the newest release.";
const WORKER_MISSING: &str =
    "Automations' worker program is missing. Run `ck setup basal` to put back its current release.";
const STORE_CORRUPT: &str = "Automations' database is damaged. Run `ck module stop basal`, move its data folder somewhere else, then run `ck module start basal`. It starts empty, and your Fonsos set up their automations again.";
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
    if let Some(path) = store_path()? {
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
    let path = match fs::canonicalize(path) {
        Ok(path) => path,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(CheckError),
    };
    let root = fs::canonicalize(home).map_err(|_| CheckError)?;
    if !path.starts_with(root) || !fs::metadata(&path).map_err(|_| CheckError)?.is_file() {
        return Err(CheckError);
    }
    Ok(Some(path))
}

fn check_store(path: &Path, mode: Mode, findings: &mut Vec<Finding>) -> Result<(), CheckError> {
    let header = header_version(path);
    if in_use(path)? {
        findings.push(store_in_use()?);
        return Ok(());
    }
    // SQLite reserves user_version for clients, but Basal's startup reads the
    // migration ledger instead. A header value cannot tell which schema Basal uses.
    let _user_version = header.map_err(|_| CheckError)?;

    let conn = open_immutable(path).map_err(|_| CheckError)?;
    let outcome = match CHAIN.check(&conn, NAMESPACE) {
        Ok(outcome) => Some(outcome),
        // A damaged file is assessed by the full integrity check instead.
        Err(StoreError::Damaged(_)) => None,
        Err(_) => return Err(CheckError),
    };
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
        let problems = integrity_problems(&conn);
        if problems != 0 {
            findings.push(finding(
                "store.corrupt",
                Severity::Error,
                STORE_CORRUPT,
                [("problems", EvidenceValue::Count(problems))],
                vec![StoreError::Damaged(String::new()).cause(MODULE_ID)],
            )?);
            return Ok(());
        }
    }
    // A store without a recorded Basal migration has no Basal log to check.
    if outcome.is_some_and(|outcome| outcome.migrated.recorded != 0 && outcome.can_serve()) {
        check_run_log(path, &conn, findings)?;
    }
    Ok(())
}

/// SQLite keeps these files beside the store for as long as it is open. Even a
/// read-only WAL connection can write read marks to the shm file.
fn in_use(path: &Path) -> Result<bool, CheckError> {
    for suffix in ["-wal", "-shm"] {
        let mut sidecar = path.as_os_str().to_os_string();
        sidecar.push(suffix);
        if present(fs::symlink_metadata(sidecar))?.is_some() {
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

fn open_immutable(path: &Path) -> rusqlite::Result<Connection> {
    let mut uri = String::from("file:");
    let path = path
        .to_str()
        .ok_or(rusqlite::Error::InvalidPath(path.to_owned()))?;
    for byte in path.bytes() {
        if byte.is_ascii_alphanumeric() || b"/:-_.".contains(&byte) {
            uri.push(char::from(byte));
        } else {
            // Paths can contain SQLite URI delimiters, including '%' itself.
            write!(uri, "%{byte:02X}").expect("writing to a String");
        }
    }
    uri.push_str("?mode=ro&immutable=1");
    let conn = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    Ok(conn)
}

fn integrity_problems(conn: &Connection) -> u64 {
    let count = || -> rusqlite::Result<u64> {
        let mut stmt = conn.prepare("PRAGMA quick_check")?;
        let mut rows = stmt.query([])?;
        let mut problems = 0;
        let mut saw_ok = false;
        while let Some(row) = rows.next()? {
            if row.get::<_, String>(0)? == "ok" {
                saw_ok = true;
            } else {
                problems += 1;
            }
        }
        Ok(if saw_ok { problems } else { problems.max(1) })
    };
    // SQLite can fail the pragma instead of returning a row (e.g. not a database).
    count().unwrap_or(1)
}
