//! Checks the restore service's current step against the command invocation.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs::{self, Metadata};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::Duration;

use cortexkit_restore::answer::HereNow;
use cortexkit_restore::call::{Call, CallKind};
use cortexkit_restore::manifest::How;
use cortexkit_restore::plan::Plan;
use cortexkit_restore::run::{Phase, RestoreRunReply};
use cortexkit_store_types::{StorageBackend, StorageDescriptor};
use serde_json::Value;
use subc_client_rs::consumer::{ConsumerOptions, SubcConsumer};

use super::{RestoreError, RestoreErrorKind};
use crate::restore_lock::RestoreLock;

const MODULE: &str = "basal";
const STORE_FILE: &str = "store.db";

/// A checked snapshot of the service step. It does not authorize replacing any data.
#[derive(Clone)]
pub struct CheckedStep {
    run_id: String,
    plan_sha256: String,
    phase: Phase,
    data_folder: PathBuf,
    handoff_folder: Option<PathBuf>,
    undo_folder: Option<PathBuf>,
    document_sha256: Option<String>,
    confirmed_at_ms: Option<u64>,
    plan: Plan,
}

impl CheckedStep {
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    pub fn phase(&self) -> Phase {
        self.phase
    }

    pub(super) fn plan_sha256(&self) -> &str {
        &self.plan_sha256
    }

    pub fn data_folder(&self) -> &Path {
        &self.data_folder
    }

    pub fn handoff_folder(&self) -> Option<&Path> {
        self.handoff_folder.as_deref()
    }

    pub fn undo_folder(&self) -> Option<&Path> {
        self.undo_folder.as_deref()
    }

    pub fn document_sha256(&self) -> Option<&str> {
        self.document_sha256.as_deref()
    }

    pub fn confirmed_at_ms(&self) -> Option<u64> {
        self.confirmed_at_ms
    }

    pub fn this_computer(&self) -> bool {
        self.plan.this_computer
    }

    pub(super) fn plan(&self) -> &Plan {
        &self.plan
    }

    pub(super) fn check_loss(&self, inventory: &[HereNow]) -> Result<(), RestoreError> {
        self.plan
            .may_delete(MODULE, inventory)
            .map_err(RestoreError::plan_changed)
    }
}

impl PartialEq for CheckedStep {
    fn eq(&self, other: &Self) -> bool {
        // The digest already binds the full plan, including unknown fields.
        self.run_id == other.run_id
            && self.plan_sha256 == other.plan_sha256
            && self.phase == other.phase
            // Path equality normalizes some spellings; the transaction binds
            // the exact strings supplied by the service.
            && self.data_folder.as_os_str() == other.data_folder.as_os_str()
            && self.handoff_folder().map(Path::as_os_str)
                == other.handoff_folder().map(Path::as_os_str)
            && self.undo_folder().map(Path::as_os_str) == other.undo_folder().map(Path::as_os_str)
            && self.document_sha256 == other.document_sha256
            && self.confirmed_at_ms == other.confirmed_at_ms
            && self.this_computer() == other.this_computer()
    }
}

impl Eq for CheckedStep {}

impl fmt::Debug for CheckedStep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CheckedStep").finish_non_exhaustive()
    }
}

/// Read from the same user's local service even when Automations is stopped.
/// A lost connection, an older service and a missing run all refuse the step.
pub(super) async fn current_step(call: &Call) -> Result<CheckedStep, RestoreError> {
    let run = requested_run(call)?;
    let timeout = Duration::from_secs(5);
    let reply = tokio::time::timeout(timeout, async {
        let client = SubcConsumer::connect_default_local(ConsumerOptions::default())
            .await
            .map_err(|_| run_unknown())?;
        client
            .restore_run(run, timeout)
            .await
            .map_err(|_| run_unknown())
    })
    .await
    .map_err(|_| run_unknown())??;
    check_step(call, reply)
}

/// A stopped command must keep this guard through its last filesystem change.
#[must_use]
pub struct LockedStep {
    step: CheckedStep,
    lock: RestoreLock,
}

impl LockedStep {
    pub async fn acquire(call: &Call) -> Result<Self, RestoreError> {
        Self::acquire_with(call, current_step).await
    }

    #[cfg(feature = "test-support")]
    pub async fn acquire_fixture(call: &Call, step: &CheckedStep) -> Result<Self, RestoreError> {
        Self::acquire_with(call, async |_| Ok(step.clone())).await
    }

    pub(super) async fn acquire_with(
        call: &Call,
        read: impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
    ) -> Result<Self, RestoreError> {
        // The first reply tells us where to lock. It may no longer be the
        // current step by the time we own that folder.
        let step = read(call).await?;
        let lock = RestoreLock::acquire(step.data_folder()).map_err(|error| {
            RestoreError::new(if error.kind() == ErrorKind::WouldBlock {
                RestoreErrorKind::InUse
            } else {
                RestoreErrorKind::LockUnavailable
            })
        })?;
        if step.phase() != Phase::Undo {
            super::require_no_undo_handoff(&lock)?;
        }
        step.require_same(&read(call).await?)?;
        Ok(Self { step, lock })
    }

    pub fn checked_step(&self) -> &CheckedStep {
        &self.step
    }

    pub(super) fn restore_lock(&self) -> &RestoreLock {
        &self.lock
    }

    /// Ask again immediately before placement. Preparing a large store can
    /// take long enough for the restore service to have stopped the run.
    pub async fn recheck(&self, call: &Call) -> Result<(), RestoreError> {
        self.recheck_with(call, &current_step).await
    }

    pub(super) async fn recheck_with(
        &self,
        call: &Call,
        read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
    ) -> Result<(), RestoreError> {
        self.step.require_same(&read(call).await?)
    }
}

impl CheckedStep {
    fn require_same(&self, fresh: &Self) -> Result<(), RestoreError> {
        if self != fresh {
            return Err(run_unknown());
        }
        Ok(())
    }
}

fn requested_run(call: &Call) -> Result<&str, RestoreError> {
    let run_id = call.run.as_deref().ok_or_else(run_unknown)?;
    // Call's fields are public; use the shared parser even for hand-built calls.
    Call::parse(["--here", "--run", run_id]).map_err(|_| run_unknown())?;
    Ok(run_id)
}

/// Checks a fresh reply from the trusted service. The adapter obtains the reply
/// for the call's run; the reply has no issue time that can be checked here.
/// Ancestor resolution must stay stable until staging returns. These checks are
/// a filesystem snapshot, not a lock or a substitute for rechecking before placement.
pub fn check_step(call: &Call, response: Value) -> Result<CheckedStep, RestoreError> {
    let run_id = requested_run(call)?;
    let phase = match call.kind {
        CallKind::Here => Phase::Here,
        CallKind::Check { .. } => Phase::Check,
        CallKind::TakeOver { replace: false, .. } => Phase::Place,
        CallKind::Undo { .. } => Phase::Undo,
        CallKind::TakeOver { replace: true, .. } => return Err(run_unknown()),
    };

    let reply = RestoreRunReply::from_value(response).map_err(|_| run_unknown())?;
    let (plan, step) = reply
        .verify_step_for(run_id, MODULE)
        .map_err(|_| run_unknown())?;
    if step.phase != phase {
        return Err(run_unknown());
    }
    let mut rows = plan.modules.iter().filter(|row| row.module == MODULE);
    if rows.next().is_none_or(|row| row.how != How::Command) || rows.next().is_some() {
        return Err(run_unknown());
    }

    let data_folder = destination(step.storage.as_ref())?;
    let handoff = step.folder.as_deref();
    let undo = step.undo.as_deref();
    let uses_handoff = matches!(phase, Phase::Check | Phase::Place);
    if (uses_handoff && (handoff.is_none() || step.document_sha256.is_none()))
        || (phase != Phase::Here && undo.is_none())
        || (matches!(phase, Phase::Place | Phase::Undo) && reply.confirmed_at_ms.is_none())
        || !same_argument(call.folder(), handoff)
        || !same_argument(call.undo_folder(), undo)
        || handoff.is_some_and(|path| !is_absolute_clean(path))
        || undo.is_some_and(|path| !is_absolute_clean(path))
    {
        return Err(run_unknown());
    }

    let data_key = folder_key(&data_folder, true)?;
    let undo_key = undo.map(|path| folder_key(path, true)).transpose()?;
    if undo_key
        .as_ref()
        .is_some_and(|key| overlaps(&data_key, key))
    {
        return Err(run_unknown());
    }
    // Here and Undo do not inspect the handoff, even if a folder is named.
    if uses_handoff {
        let handoff_key = folder_key(handoff.ok_or_else(run_unknown)?, false)?;
        if overlaps(&data_key, &handoff_key)
            || undo_key
                .as_ref()
                .is_some_and(|key| overlaps(key, &handoff_key))
        {
            return Err(run_unknown());
        }
    }

    Ok(CheckedStep {
        run_id: reply.run.clone(),
        plan_sha256: reply.plan_sha256.clone().ok_or_else(run_unknown)?,
        phase: step.phase,
        data_folder,
        handoff_folder: step.folder.clone(),
        undo_folder: step.undo.clone(),
        document_sha256: step.document_sha256.clone(),
        confirmed_at_ms: reply.confirmed_at_ms,
        plan: plan.clone(),
    })
}

fn run_unknown() -> RestoreError {
    RestoreError::new(RestoreErrorKind::RunUnknown)
}

fn destination(storage: Option<&Value>) -> Result<PathBuf, RestoreError> {
    let missing = || RestoreError::new(RestoreErrorKind::NoDestination);
    let descriptor: StorageDescriptor =
        serde_json::from_value(storage.ok_or_else(missing)?.clone()).map_err(|_| missing())?;
    let StorageBackend::Sqlite { path } = descriptor.backend else {
        return Err(missing());
    };
    let path = Path::new(&path);
    // Startup uses `core` as the store's lease and owner namespace, regardless
    // of the descriptor's storage_namespace.
    if descriptor.module_id != MODULE
        || !is_absolute_clean(path)
        || path.file_name() != Some(OsStr::new(STORE_FILE))
    {
        return Err(missing());
    }
    path.parent().map(Path::to_path_buf).ok_or_else(missing)
}

fn same_argument(arg: Option<&Path>, named: Option<&Path>) -> bool {
    // Path equality normalizes some spelling differences, but the command must
    // name the step's path exactly, not a path that happens to resolve to it.
    arg.is_none_or(|arg| named.map(Path::as_os_str) == Some(arg.as_os_str()))
}

pub(super) fn is_absolute_clean(path: &Path) -> bool {
    // Path::components skips interior dots. Check the original spelling, using
    // both supported separators on Windows but leaving Unix backslashes alone.
    path.is_absolute()
        && !path
            .as_os_str()
            .as_encoded_bytes()
            .split(|&byte| byte == b'/' || (cfg!(windows) && byte == b'\\'))
            .any(|part| matches!(part, b"." | b".."))
}

pub(super) fn is_link_or_reparse(metadata: &Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;

        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    }
    #[cfg(not(windows))]
    metadata.is_symlink()
}

pub(super) fn folder_key(
    path: &Path,
    require_directory: bool,
) -> Result<Vec<OsString>, RestoreError> {
    // Drop trailing separators before inspecting the final component; on Unix a
    // trailing slash would make symlink_metadata follow a directory link.
    let path: PathBuf = path.components().collect();
    for ancestor in path.ancestors() {
        let metadata = match fs::symlink_metadata(ancestor) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(_) => return Err(run_unknown()),
        };
        // The parent (or nearest existing ancestor if the parent is missing) is
        // trusted. Do not follow a link at the data or undo folder itself.
        if require_directory
            && ancestor == path
            && (is_link_or_reparse(&metadata) || !metadata.is_dir())
        {
            return Err(run_unknown());
        }
        let resolved = match fs::canonicalize(ancestor) {
            Ok(resolved) => resolved,
            // A dangling handoff link still has a spelling to compare. The
            // shared handoff reader will refuse the link when it opens the root.
            Err(error) if !require_directory && error.kind() == ErrorKind::NotFound => continue,
            Err(_) => return Err(run_unknown()),
        };
        if require_directory && ancestor != path {
            let metadata = fs::metadata(&resolved).map_err(|_| run_unknown())?;
            if !metadata.is_dir() {
                return Err(run_unknown());
            }
        }
        let tail = path.strip_prefix(ancestor).map_err(|_| run_unknown())?;
        return Ok(resolved
            .components()
            .chain(tail.components())
            .map(|part| part.as_os_str().to_owned())
            .collect());
    }
    Err(run_unknown())
}

pub(super) fn overlaps(a: &[OsString], b: &[OsString]) -> bool {
    // Compare the entire shorter component sequence, not a string prefix. Fold
    // ASCII even on a case-sensitive disk so missing names cannot alias later.
    a.iter().zip(b).all(|(a, b)| {
        a.as_encoded_bytes()
            .eq_ignore_ascii_case(b.as_encoded_bytes())
    })
}

#[cfg(test)]
#[path = "run_tests.rs"]
mod tests;
