//! Places or takes back a staged copy under the locked service step. An
//! interrupted placement is never resumed: the service retains the undo
//! directory and handles retry after Undo.

use std::fs::{self, File};
use std::io::{self, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use basal_core::restore_at_rest::Counts;
use cortexkit_restore::call::{Call, CallKind};
use cortexkit_restore::run::Phase;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::handoff::{LEASE_FILE, STORE_FILE};
use super::inventory::file_location;
use super::run::{CheckedStep, LockedStep, current_step, is_link_or_reparse};
use super::stage::{
    StagedRestore, check_disjoint, check_empty_scratch, check_staged_pair, hash_file,
};
use super::{RestoreError, RestoreErrorKind};

#[path = "swap_disk.rs"]
mod disk;
#[cfg(test)]
#[path = "undo_consume.rs"]
mod undo_consume;
#[path = "swap_undo.rs"]
mod undo_impl;
#[cfg(test)]
#[path = "undo_pending.rs"]
mod undo_pending;

pub use undo_impl::{UndoOutcome, undo};

const INTENT: &str = "intent.json";
const INSTALLED: &str = "installed";
const READY: &str = "ready";
pub(super) const ORIGINAL: &str = "original";
const RECORD_VERSION: u8 = 1;
const RECORD_LIMIT: usize = 16 * 1024;

/// Reserves an empty, owner-only stage directory next to the checked data
/// folder. With an empty undo directory, old staging debris can be discarded.
/// The caller must keep the same lock through staging and placement.
pub fn reserve_stage(locked: &LockedStep, call: &Call) -> Result<PathBuf, RestoreError> {
    let paths = PlacePaths::checked(locked.checked_step(), call)?;
    match subc_os::create_private_directory_exclusive(&paths.stage) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => return Err(before_disk(error)),
    }
    disk::check_private_directory(&paths.stage).map_err(before_disk)?;

    // Validate the entire directory before discarding anything. In particular,
    // an unexpected entry never becomes permission to clean other entries.
    let mut leftovers = Vec::new();
    for entry in fs::read_dir(&paths.stage).map_err(before_disk)? {
        let entry = entry.map_err(before_disk)?;
        let name = entry.file_name();
        if !matches!(
            name.to_str(),
            Some(STORE_FILE | LEASE_FILE | "store.db-wal" | "store.db-shm" | "store.db-journal")
        ) {
            return Err(stage_failed());
        }
        let metadata = fs::symlink_metadata(entry.path()).map_err(before_disk)?;
        if !metadata.is_file() || is_link_or_reparse(&metadata) {
            return Err(stage_failed());
        }
        leftovers.push(entry.path());
    }
    for file in leftovers {
        fs::remove_file(file).map_err(before_disk)?;
    }
    Ok(paths.stage)
}

/// Places a staged pair from [`reserve_stage`] and returns its recorded counts.
/// The caller supplies an empty private scratch for the local inventory. It must
/// not discard the staged folder on error: the intent may already be visible.
pub async fn place(
    locked: &LockedStep,
    call: &Call,
    staged: &StagedRestore,
    inventory_scratch: &Path,
) -> Result<Counts, RestoreError> {
    place_with(locked, call, staged, inventory_scratch, &current_step).await
}

async fn place_with(
    locked: &LockedStep,
    call: &Call,
    staged: &StagedRestore,
    inventory_scratch: &Path,
    read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
) -> Result<Counts, RestoreError> {
    place_observed(
        locked,
        call,
        staged,
        inventory_scratch,
        read,
        &mut disk::unobserved,
    )
    .await
}

async fn place_observed(
    locked: &LockedStep,
    call: &Call,
    staged: &StagedRestore,
    inventory_scratch: &Path,
    read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
    observer: &mut impl disk::Observe,
) -> Result<Counts, RestoreError> {
    let step = locked.checked_step();
    let paths = PlacePaths::checked(step, call)?;
    if staged.verified_handoff().checked_step() != step
        || staged.scratch_folder().as_os_str() != paths.stage.as_os_str()
    {
        return Err(stage_failed());
    }
    disk::check_private_directory(&paths.stage).map_err(before_disk)?;
    let original_present = disk::directory_present(paths.data).map_err(before_disk)?;
    let intent = Intent {
        version: RECORD_VERSION,
        run: run_identity(step),
        plan_sha256: step.plan_sha256().into(),
        confirmed_at_ms: step.confirmed_at_ms().ok_or_else(run_unknown)?,
        this_computer: step.this_computer(),
        destination: path_identity(paths.data),
        undo: path_identity(paths.undo),
        handoff: path_identity(paths.handoff),
        document_sha256: step.document_sha256().ok_or_else(run_unknown)?.into(),
        original_present,
        store_sha256: staged.store_sha256().into(),
        writer_lease_sha256: staged.writer_lease_sha256().into(),
        counts: staged.counts().clone(),
    };
    intent.check_pair(&paths.stage).map_err(before_disk)?;

    check_empty_scratch(inventory_scratch).map_err(|_| here_unreadable())?;
    disk::check_private_directory(inventory_scratch).map_err(|_| here_unreadable())?;
    check_disjoint(
        inventory_scratch,
        [paths.data, paths.undo, paths.handoff, &paths.stage],
    )
    .map_err(|_| here_unreadable())?;
    // Staging synced the pair and its folder, not the folder's own entry.
    disk::sync_parent(&paths.stage, observer).map_err(before_disk)?;
    let bytes = record_bytes(&intent).map_err(before_disk)?;
    locked
        .recheck_with(call, read)
        .await
        .map_err(|_| run_unknown())?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_millis()).ok())
        .ok_or_else(here_unreadable)?;
    let (here, local) =
        locked.read_place_snapshot(now, staged.summary().restored_at_ms, inventory_scratch)?;
    if local.requests != staged.local().requests {
        return Err(RestoreError::requests_changed());
    }
    if local.settings != staged.local().settings {
        return Err(here_unreadable());
    }
    step.check_loss(&here)?;
    let temporary =
        write_record_temporary(paths.undo, INTENT, &bytes, observer).map_err(before_disk)?;
    // From the first publication attempt on, even a disk failure can mean
    // that a new name is visible. Never report that the old data is unchanged.
    disk::publish(&temporary, &paths.undo.join(INTENT), observer).map_err(|_| swap_failed())?;

    let ready = paths.undo.join(READY);
    disk::move_directory(&paths.stage, &ready, observer).map_err(|_| swap_failed())?;
    intent.check_pair(&ready).map_err(|_| swap_failed())?;
    locked
        .recheck_with(call, read)
        .await
        .map_err(|_| swap_unknown())?;
    if disk::directory_present(paths.data).map_err(|_| swap_failed())? != intent.original_present {
        return Err(swap_unknown());
    }
    if intent.original_present {
        disk::move_directory(paths.data, &paths.undo.join(ORIGINAL), observer)
            .map_err(|_| swap_failed())?;
    }
    disk::move_directory(&ready, paths.data, observer).map_err(|_| swap_failed())?;
    intent.check_pair(paths.data).map_err(|_| swap_failed())?;

    let receipt = record_bytes(&Installed {
        version: RECORD_VERSION,
        intent_sha256: format!("{:x}", Sha256::digest(&bytes)),
    })
    .map_err(|_| swap_failed())?;
    locked
        .recheck_with(call, read)
        .await
        .map_err(|_| swap_unknown())?;
    let temporary = write_record_temporary(paths.undo, INSTALLED, &receipt, observer)
        .map_err(|_| swap_failed())?;
    disk::publish(&temporary, &paths.undo.join(INSTALLED), observer).map_err(|_| swap_failed())?;
    Ok(intent.counts)
}

struct PlacePaths<'a> {
    data: &'a Path,
    undo: &'a Path,
    handoff: &'a Path,
    stage: PathBuf,
}

impl<'a> PlacePaths<'a> {
    fn checked(step: &'a CheckedStep, call: &Call) -> Result<Self, RestoreError> {
        let handoff = step.handoff_folder().ok_or_else(run_unknown)?;
        let undo = step.undo_folder().ok_or_else(run_unknown)?;
        if step.phase() != Phase::Place
            || call.run.as_deref() != Some(step.run_id())
            || !matches!(&call.kind, CallKind::TakeOver { folder, replace: false }
                if folder.as_os_str() == handoff.as_os_str())
        {
            return Err(run_unknown());
        }
        require_empty_undo(undo)?;

        let data = step.data_folder();
        let parent = data.parent().ok_or_else(stage_failed)?;
        let key = identity(
            b"stage",
            &[
                run_identity(step).as_bytes(),
                path_identity(data).as_bytes(),
            ],
        );
        let stage = parent.join(format!(".basal-restore-stage-{key}"));
        check_disjoint(&stage, [data, undo, handoff])?;
        Ok(Self {
            data,
            undo,
            handoff,
            stage,
        })
    }
}

fn require_empty_undo(undo: &Path) -> Result<(), RestoreError> {
    if !disk::directory_present(undo).map_err(|_| swap_failed())? {
        return Err(swap_failed());
    }
    match fs::read_dir(undo).map_err(|_| swap_failed())?.next() {
        None => Ok(()),
        Some(Ok(_)) => Err(swap_unknown()),
        Some(Err(_)) => Err(swap_failed()),
    }
}

// Hash checked spellings, not canonical names: the destination's identity
// must survive its directory being moved out of the way.
fn path_identity(path: &Path) -> String {
    identity(b"path", &[path.as_os_str().as_encoded_bytes()])
}

fn run_identity(step: &CheckedStep) -> String {
    identity(b"run", &[step.run_id().as_bytes()])
}

fn identity(domain: &[u8], fields: &[&[u8]]) -> String {
    let mut hash = Sha256::new();
    hash.update(b"basal.restore.swap.v1\0");
    hash.update(domain);
    hash.update(b"\0");
    for field in fields {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field);
    }
    format!("{:x}", hash.finalize())
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    version: u8,
    run: String,
    plan_sha256: String,
    confirmed_at_ms: u64,
    this_computer: bool,
    destination: String,
    undo: String,
    handoff: String,
    document_sha256: String,
    original_present: bool,
    store_sha256: String,
    writer_lease_sha256: String,
    counts: Counts,
}

impl Intent {
    fn check_pair(&self, folder: &Path) -> io::Result<()> {
        check_staged_pair(folder)?;
        if hash_file(&folder.join(STORE_FILE))? != self.store_sha256
            || hash_file(&folder.join(LEASE_FILE))? != self.writer_lease_sha256
        {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(())
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Installed {
    version: u8,
    intent_sha256: String,
}

fn record_bytes(record: &impl Serialize) -> io::Result<Vec<u8>> {
    let bytes = serde_json::to_vec(record).map_err(|_| ErrorKind::InvalidData)?;
    if bytes.len() > RECORD_LIMIT {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(bytes)
}

fn write_record_temporary(
    dir: &Path,
    name: &str,
    bytes: &[u8],
    observer: &mut impl disk::Observe,
) -> io::Result<PathBuf> {
    let (temporary, file) = create_record_temporary(dir, name, 0)?;
    sync_record_temporary(file, &temporary, bytes, observer)?;
    Ok(temporary)
}

fn create_record_temporary(dir: &Path, name: &str, attempt: u64) -> io::Result<(PathBuf, File)> {
    let temporary = if attempt == 0 {
        dir.join(format!(".{name}.tmp"))
    } else {
        dir.join(format!(".{name}.{attempt}.tmp"))
    };
    let file = disk::create_record(&temporary)?;
    Ok((temporary, file))
}

fn sync_record_temporary(
    mut file: File,
    temporary: &Path,
    bytes: &[u8],
    observer: &mut impl disk::Observe,
) -> io::Result<()> {
    let (_, links, _) = file_location(&file)?;
    if links != 1 {
        return Err(ErrorKind::InvalidData.into());
    }
    file.write_all(bytes)?;
    disk::observe(observer, disk::Operation::SyncFile, temporary, || {
        file.sync_all()
    })
}

fn before_disk(error: io::Error) -> RestoreError {
    if error.kind() == ErrorKind::StorageFull {
        RestoreError::no_room(None)
    } else {
        stage_failed()
    }
}

fn stage_failed() -> RestoreError {
    RestoreError::new(RestoreErrorKind::StageFailed)
}

fn run_unknown() -> RestoreError {
    RestoreError::new(RestoreErrorKind::RunUnknown)
}

fn swap_unknown() -> RestoreError {
    RestoreError::new(RestoreErrorKind::SwapRunUnknown)
}

fn swap_failed() -> RestoreError {
    RestoreError::new(RestoreErrorKind::SwapFailed)
}

fn here_unreadable() -> RestoreError {
    RestoreError::new(RestoreErrorKind::HereUnreadable)
}

#[cfg(test)]
#[path = "swap_tests.rs"]
mod tests;
