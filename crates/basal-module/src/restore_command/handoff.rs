//! Verifies the two portable files named by a checked restore step.

use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use basal_core::schema::program_version;
use cortexkit_restore::answer::codes;
use cortexkit_restore::folder::{Destination, FolderEntry, FolderError, Handoff};
use cortexkit_restore::run::Phase;

use super::run::{CheckedStep, is_link_or_reparse};
use super::{RestoreError, RestoreErrorKind};

const MODULE: &str = "basal";
pub const STORE_ID: &str = "basal/store";
pub const LEASE_ID: &str = "basal/writer-lease";
pub const STORE_FILE: &str = "store.db";
pub const LEASE_FILE: &str = "a820ffc03d506451.lease";

/// A verified entry and the exact file name used by its digest.
pub struct VerifiedEntry {
    folder: PathBuf,
    file_name: String,
    digest: String,
}

impl VerifiedEntry {
    pub fn folder(&self) -> &Path {
        &self.folder
    }

    pub fn file_name(&self) -> &str {
        &self.file_name
    }

    pub fn digest(&self) -> &str {
        &self.digest
    }
}

impl fmt::Debug for VerifiedEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VerifiedEntry").finish_non_exhaustive()
    }
}

/// A handoff whose document and files matched the checked service step.
/// This snapshot does not authorize replacing any data.
pub struct VerifiedHandoff {
    checked_step: CheckedStep,
    store: VerifiedEntry,
    writer_lease: VerifiedEntry,
    store_read_at_ms: i64,
    declared_store_format: Option<u64>,
    required_scratch_bytes: u64,
}

impl VerifiedHandoff {
    pub fn checked_step(&self) -> &CheckedStep {
        &self.checked_step
    }

    pub fn store(&self) -> &VerifiedEntry {
        &self.store
    }

    pub fn writer_lease(&self) -> &VerifiedEntry {
        &self.writer_lease
    }

    pub fn store_read_at_ms(&self) -> i64 {
        self.store_read_at_ms
    }

    /// The declared store format, or `None` when the schema version is unproven.
    pub fn declared_store_format(&self) -> Option<u64> {
        self.declared_store_format
    }

    /// A lower bound: the two source file lengths, excluding migration and write-ahead log overhead.
    pub fn required_scratch_bytes(&self) -> u64 {
        self.required_scratch_bytes
    }
}

impl fmt::Debug for VerifiedHandoff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VerifiedHandoff").finish_non_exhaustive()
    }
}

/// Verify the handoff named by a checked Check or Place step without writing to disk.
/// The caller must keep the handoff tree private and unchanged while this runs.
pub fn verify_handoff(step: CheckedStep) -> Result<VerifiedHandoff, RestoreError> {
    let run_unknown = || RestoreError::new(RestoreErrorKind::RunUnknown);
    if !matches!(step.phase(), Phase::Check | Phase::Place) {
        return Err(run_unknown());
    }
    let folder = step.handoff_folder().ok_or_else(run_unknown)?;
    let undo = step.undo_folder().ok_or_else(run_unknown)?;
    let expected = step.document_sha256().ok_or_else(run_unknown)?;

    let handoff = Handoff::open(folder, MODULE).map_err(shared_folder_error)?;
    if handoff.document_sha256().map_err(shared_folder_error)? != expected
        || handoff.restore_run.as_deref() != Some(step.run_id())
        || handoff
            .undo
            .as_deref()
            .map(|path| Path::new(path).as_os_str())
            != Some(undo.as_os_str())
    {
        return Err(folder_unreadable());
    }
    // The document digest binds the files to the step, not the source to
    // the confirmed plan. Keep source identifiers out of the refusal.
    handoff
        .check_source(step.plan())
        .map_err(|_| folder_unreadable())?;

    // The service plan lists release metadata. Only the authenticated handoff
    // document says which files arrived.
    let [first, second] = handoff.entries.as_slice() else {
        return Err(folder_unreadable());
    };
    let (store, lease) = match (first.id.as_str(), second.id.as_str()) {
        (STORE_ID, LEASE_ID) => (first, second),
        (LEASE_ID, STORE_ID) => (second, first),
        _ => return Err(folder_unreadable()),
    };
    let store_digest = required_entry_digest(store, STORE_FILE)?;
    let lease_digest = required_entry_digest(lease, LEASE_FILE)?;
    handoff.verify().map_err(shared_folder_error)?;

    let (store_file, store_bytes) = verified_entry(&handoff, STORE_ID, store_digest)?;
    let (writer_lease, lease_bytes) = verified_entry(&handoff, LEASE_ID, lease_digest)?;
    let required_scratch_bytes = required_scratch_bytes(store_bytes, lease_bytes)?;
    let store_read_at_ms = store
        .read_at_ms
        .and_then(|ms| i64::try_from(ms).ok())
        .ok_or_else(folder_unreadable)?;
    let declared_store_format = store.formats.get(STORE_FILE).copied();
    if declared_store_format.is_some_and(|format| format > u64::from(program_version())) {
        return Err(RestoreError::new(RestoreErrorKind::UpdateRequired));
    }

    Ok(VerifiedHandoff {
        checked_step: step,
        store: store_file,
        writer_lease,
        store_read_at_ms,
        declared_store_format,
        required_scratch_bytes,
    })
}

fn required_entry_digest<'a>(
    entry: &'a FolderEntry,
    target: &str,
) -> Result<&'a str, RestoreError> {
    if entry.destination() != Some(Destination::File(target)) {
        return Err(folder_unreadable());
    }
    entry.digest.as_deref().ok_or_else(folder_unreadable)
}

fn verified_entry(
    handoff: &Handoff,
    id: &str,
    digest: &str,
) -> Result<(VerifiedEntry, u64), RestoreError> {
    let folder = handoff.entry(id).map_err(shared_folder_error)?;
    let mut items = fs::read_dir(&folder).map_err(|_| folder_unreadable())?;
    let item = items
        .next()
        .ok_or_else(folder_unreadable)?
        .map_err(|_| folder_unreadable())?;
    if items.next().is_some() {
        return Err(folder_unreadable());
    }
    let metadata = fs::symlink_metadata(item.path()).map_err(|_| folder_unreadable())?;
    if !metadata.is_file() || is_link_or_reparse(&metadata) {
        return Err(folder_unreadable());
    }
    let file_name = item
        .file_name()
        .into_string()
        .map_err(|_| folder_unreadable())?;
    Ok((
        VerifiedEntry {
            folder,
            file_name,
            digest: digest.to_owned(),
        },
        metadata.len(),
    ))
}

fn required_scratch_bytes(store: u64, lease: u64) -> Result<u64, RestoreError> {
    store.checked_add(lease).ok_or_else(folder_unreadable)
}

fn folder_unreadable() -> RestoreError {
    RestoreError::new(RestoreErrorKind::FolderUnreadable)
}

fn shared_folder_error(error: FolderError) -> RestoreError {
    // The shared reader returns only these two codes. Discard its private details.
    if error.code() == codes::OTHER_MODULE {
        RestoreError::new(RestoreErrorKind::OtherModule)
    } else {
        folder_unreadable()
    }
}

#[cfg(test)]
#[path = "handoff_tests.rs"]
mod tests;
