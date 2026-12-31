//! Prepares an isolated copy without placing it or opening the destination.

use std::ffi::OsStr;
use std::fmt::{self, Write as _};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};

use basal_core::install_policy::IMPORTED_INSTALL_SETTINGS_KEY;
use basal_core::restore_at_rest::{self, Counts, Inputs, PlacementIdentity, Summary};
use basal_core::{CoreError, Store, exchanged_requests, run_cutover, schema};
use cortexkit_restore::run::Phase;
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction};
use sha2::{Digest, Sha256};

use super::handoff::{LEASE_FILE, STORE_FILE, VerifiedEntry, VerifiedHandoff};
use super::inventory::{InventoryScratch, LocalInstallSettings, PlaceSnapshot, file_location};
use super::run::{LockedStep, folder_key, is_absolute_clean, is_link_or_reparse, overlaps};
use super::swap::disk;
use super::{RestoreError, RestoreErrorKind};

/// A prepared pair of files, bound to the exact handoff used to build it.
/// This value does not authorize placement; the caller owns the scratch folder.
pub struct StagedRestore {
    verified_handoff: VerifiedHandoff,
    scratch_folder: PathBuf,
    store_path: PathBuf,
    writer_lease_path: PathBuf,
    store_sha256: String,
    writer_lease_sha256: String,
    summary: Summary,
    placement_identity: PlacementIdentity,
    local: PlaceSnapshot,
}

impl StagedRestore {
    pub fn verified_handoff(&self) -> &VerifiedHandoff {
        &self.verified_handoff
    }

    pub fn scratch_folder(&self) -> &Path {
        &self.scratch_folder
    }

    pub fn store_path(&self) -> &Path {
        &self.store_path
    }

    pub fn writer_lease_path(&self) -> &Path {
        &self.writer_lease_path
    }

    pub fn store_sha256(&self) -> &str {
        &self.store_sha256
    }

    pub fn writer_lease_sha256(&self) -> &str {
        &self.writer_lease_sha256
    }

    pub fn counts(&self) -> &Counts {
        &self.summary.counts
    }

    /// Proof read from the prepared copy, not a check of the pair at its paths now.
    pub fn placement_identity(&self) -> &PlacementIdentity {
        &self.placement_identity
    }

    pub(super) fn summary(&self) -> &Summary {
        &self.summary
    }

    pub(super) fn local(&self) -> &PlaceSnapshot {
        &self.local
    }
}

impl fmt::Debug for StagedRestore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StagedRestore").finish_non_exhaustive()
    }
}

/// Prepares a verified Place handoff with the stopped destination's evidence.
/// The caller keeps both trees private and unchanged by others during this call,
/// keeps ancestor resolution stable, supplies empty scratch on the destination
/// disk, and holds the same lock through placement.
/// On error the caller discards the attempt, including any files left in scratch.
pub fn stage_restore(
    locked: &LockedStep,
    handoff: VerifiedHandoff,
    restored_at_ms: i64,
    scratch: &Path,
) -> Result<StagedRestore, RestoreError> {
    stage_restore_with_progress(locked, handoff, restored_at_ms, scratch, || {})
}

pub(super) fn stage_restore_with_progress(
    locked: &LockedStep,
    handoff: VerifiedHandoff,
    restored_at_ms: i64,
    scratch: &Path,
    mut worked: impl FnMut(),
) -> Result<StagedRestore, RestoreError> {
    let step = locked.checked_step();
    if handoff.checked_step() != step {
        return Err(stage_failed());
    }
    let inventory = InventoryScratch::create(
        locked.restore_lock().canonical_folder(),
        [step.handoff_folder(), step.undo_folder(), Some(scratch)]
            .into_iter()
            .flatten(),
    )?;
    let (_, _, local) =
        locked.read_place_snapshot(restored_at_ms, restored_at_ms, inventory.path())?;
    drop(inventory);
    worked();
    let staged = prepare_stage(handoff, restored_at_ms, scratch, local, |_| {
        worked();
        Ok(())
    })?;
    worked();
    Ok(staged)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StageStep {
    Copied,
    Prepared,
    StoreDropped,
    Checkpointed,
    BeforeFinalRead,
}

fn prepare_stage(
    handoff: VerifiedHandoff,
    restored_at_ms: i64,
    scratch: &Path,
    local: PlaceSnapshot,
    mut observe: impl FnMut(StageStep) -> Result<(), RestoreError>,
) -> Result<StagedRestore, RestoreError> {
    let step = handoff.checked_step();
    let unknown = || RestoreError::new(RestoreErrorKind::RunUnknown);
    if step.phase() != Phase::Place {
        return Err(unknown());
    }
    let source_root = step.handoff_folder().ok_or_else(unknown)?;
    let undo = step.undo_folder().ok_or_else(unknown)?;
    if restored_at_ms < 0 {
        return Err(stage_failed());
    }
    check_empty_scratch(scratch)?;
    check_directory(source_root).map_err(|_| unreadable())?;
    check_disjoint(scratch, [source_root, step.data_folder(), undo])?;

    // Validate and open both sources before creating the first target.
    let source_store = open_source(source_root, handoff.store())?;
    let source_lease = open_source(source_root, handoff.writer_lease())?;
    let store_path = scratch.join(STORE_FILE);
    let writer_lease_path = scratch.join(LEASE_FILE);
    let needs_bytes = handoff.required_scratch_bytes();
    copy_entry(source_store, &store_path, needs_bytes)?;
    copy_entry(source_lease, &writer_lease_path, needs_bytes)?;
    observe(StageStep::Copied)?;

    verify_bytes(&store_path, handoff.store())?;
    verify_bytes(&writer_lease_path, handoff.writer_lease())?;
    preflight(&store_path)?;

    let store = Store::open(&store_path, disk::sqlite_durability()).map_err(core_write_error)?;
    match run_cutover::phase(&store) {
        Ok(run_cutover::Phase::Done) => {}
        Err(CoreError::StoreFault {
            kind: basal_core::error::StoreFault::Full,
            ..
        }) => {
            return Err(RestoreError::no_room(None));
        }
        _ => return Err(unreadable()),
    }
    let summary = restore_at_rest::prepare(
        &store,
        Inputs {
            run_id: step.run_id(),
            this_computer: step.this_computer(),
            restored_at_ms,
            read_at_ms: handoff.store_read_at_ms(),
        },
    )
    .map_err(core_write_error)?;
    store
        .write(|tx| {
            exchanged_requests::stage_place(tx, &local.requests, restored_at_ms)?;
            stage_install_settings(tx, &local.settings, step.this_computer())
        })
        .map_err(core_write_error)?;
    let placement_identity = store
        .read(|conn| {
            let tx = conn.unchecked_transaction()?;
            let identity =
                restore_at_rest::staged_placement_identity(&tx, step.run_id(), restored_at_ms)?;
            tx.commit()?;
            Ok(identity)
        })
        .map_err(core_write_error)?
        .ok_or_else(stage_failed)?;
    observe(StageStep::Prepared)?;
    drop(store);
    observe(StageStep::StoreDropped)?;

    checkpoint(&store_path)?;
    observe(StageStep::Checkpointed)?;
    check_staged_pair(scratch).map_err(|error| write_error(error, None))?;
    sync_staged_pair(scratch, [&store_path, &writer_lease_path])?;
    observe(StageStep::BeforeFinalRead)?;
    check_prepared(&store_path, &summary, &placement_identity)?;
    let store_sha256 = hash_file(&store_path).map_err(|_| stage_failed())?;
    let writer_lease_sha256 = hash_file(&writer_lease_path).map_err(|_| stage_failed())?;
    Ok(StagedRestore {
        verified_handoff: handoff,
        scratch_folder: scratch.to_owned(),
        store_path,
        writer_lease_path,
        store_sha256,
        writer_lease_sha256,
        summary,
        placement_identity,
        local,
    })
}

fn stage_install_settings(
    tx: &Transaction<'_>,
    settings: &LocalInstallSettings,
    this_computer: bool,
) -> basal_core::Result<()> {
    let value = match settings {
        // Without newer settings from a local store, keep a same-computer
        // backup's record untouched, even if it is damaged.
        LocalInstallSettings::NoStore if this_computer => return Ok(()),
        LocalInstallSettings::NoStore | LocalInstallSettings::Absent => {
            tx.execute(
                "DELETE FROM meta WHERE key = ?1",
                [IMPORTED_INSTALL_SETTINGS_KEY],
            )?;
            return Ok(());
        }
        LocalInstallSettings::Valid(settings) => serde_json::to_string(settings)
            .map_err(|_| CoreError::Store("could not encode approval settings".into()))?,
        // Store non-JSON text so the install reader asks instead of falling
        // back to defaults. Never copy the damaged record itself.
        LocalInstallSettings::Invalid => "invalid imported approval settings".into(),
    };
    tx.execute(
        "INSERT INTO meta(key, value) VALUES (?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (IMPORTED_INSTALL_SETTINGS_KEY, value),
    )?;
    Ok(())
}

#[cfg(test)]
pub(super) fn stage_test_copy(
    handoff: VerifiedHandoff,
    restored_at_ms: i64,
    scratch: &Path,
) -> Result<StagedRestore, RestoreError> {
    prepare_stage(
        handoff,
        restored_at_ms,
        scratch,
        PlaceSnapshot::default(),
        |_| Ok(()),
    )
}

fn check_directory(path: &Path) -> io::Result<()> {
    // A trailing separator can hide a directory link from symlink_metadata.
    let path: PathBuf = path.components().collect();
    let meta = fs::symlink_metadata(path)?;
    if meta.is_dir() && !is_link_or_reparse(&meta) {
        Ok(())
    } else {
        Err(io::ErrorKind::InvalidInput.into())
    }
}

pub(super) fn check_empty_scratch(scratch: &Path) -> Result<(), RestoreError> {
    if !is_absolute_clean(scratch) || scratch.to_str().is_none() {
        return Err(stage_failed());
    }
    check_directory(scratch).map_err(|_| stage_failed())?;
    if fs::read_dir(scratch)
        .map_err(|_| stage_failed())?
        .next()
        .is_some()
    {
        return Err(stage_failed());
    }
    Ok(())
}

pub(super) fn check_disjoint<'a>(
    scratch: &Path,
    protected: impl IntoIterator<Item = &'a Path>,
) -> Result<(), RestoreError> {
    let key = |folder: &Path| folder_key(folder, true).map_err(|_| stage_failed());
    let scratch_key = key(scratch)?;
    for folder in protected {
        if overlaps(&scratch_key, &key(folder)?) {
            return Err(stage_failed());
        }
    }
    Ok(())
}

fn open_source(root: &Path, entry: &VerifiedEntry) -> Result<File, RestoreError> {
    let tail = entry
        .folder()
        .strip_prefix(root)
        .map_err(|_| unreadable())?;
    let mut folder = root.to_owned();
    // The verified entry can be nested. Checking just its final component
    // would miss a link substituted for one of the intervening directories.
    for component in tail.components() {
        let Component::Normal(name) = component else {
            return Err(unreadable());
        };
        folder.push(name);
        check_directory(&folder).map_err(|_| unreadable())?;
    }
    let mut items = fs::read_dir(folder).map_err(|_| unreadable())?;
    let item = items
        .next()
        .ok_or_else(unreadable)?
        .map_err(|_| unreadable())?;
    if item.file_name() != OsStr::new(entry.file_name()) || items.next().is_some() {
        return Err(unreadable());
    }
    open_regular(&item.path(), false).map_err(|_| unreadable())
}

pub(super) fn open_regular(path: &Path, write: bool) -> io::Result<File> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_file() || is_link_or_reparse(&meta) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let mut options = OpenOptions::new();
    options.read(true).write(write);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options.open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() || is_link_or_reparse(&meta) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(file)
}

pub(super) fn copy_entry(
    source: impl Read,
    path: &Path,
    needs_bytes: u64,
) -> Result<(), RestoreError> {
    let target = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|error| write_error(error, Some(needs_bytes)))?;
    copy_contents(source, target, needs_bytes)
}

fn copy_contents(
    mut source: impl Read,
    mut target: impl Write,
    needs_bytes: u64,
) -> Result<(), RestoreError> {
    // A read error belongs to the handoff, not to the scratch disk.
    let mut buffer = [0; 64 * 1024];
    loop {
        match source.read(&mut buffer) {
            Ok(0) => return Ok(()),
            Ok(n) => target
                .write_all(&buffer[..n])
                .map_err(|error| write_error(error, Some(needs_bytes)))?,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(unreadable()),
        }
    }
}

fn verify_bytes(path: &Path, entry: &VerifiedEntry) -> Result<(), RestoreError> {
    let file_hash = hash_file(path).map_err(|_| unreadable())?;
    // The handoff hashes the line with the original name, not the staged name.
    let digest = Sha256::digest(format!("{file_hash}  {}\n", entry.file_name()));
    if format!("{digest:x}") != entry.digest() {
        return Err(unreadable());
    }
    Ok(())
}

pub(super) fn hash_file(path: &Path) -> io::Result<String> {
    let mut file = open_regular(path, false)?;
    let mut hash = Sha256::new();
    io::copy(&mut file, &mut hash)?;
    Ok(format!("{:x}", hash.finalize()))
}

pub(super) fn open_immutable(path: &Path) -> rusqlite::Result<Connection> {
    let path_text = path
        .to_str()
        .ok_or_else(|| rusqlite::Error::InvalidPath(path.to_owned()))?;
    let mut uri = String::from("file:");
    #[cfg(windows)]
    let drive_path;
    #[cfg(windows)]
    let path_text = {
        use std::path::Prefix;

        if matches!(path.components().next(), Some(Component::Prefix(prefix)) if matches!(prefix.kind(), Prefix::Disk(_)))
        {
            // SQLite expects a drive URI such as file:/C:/folder/store.db.
            uri.push('/');
            drive_path = path_text.replace('\\', "/");
            drive_path.as_str()
        } else {
            // Keep verbatim paths literal once decoded. Escape UNC separators
            // rather than asking SQLite to interpret the server as an authority.
            drive_path = path_text.replace('/', "\\");
            drive_path.as_str()
        }
    };
    for byte in path_text.bytes() {
        if byte.is_ascii_alphanumeric() || b"/:-_.".contains(&byte) {
            uri.push(char::from(byte));
        } else {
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

pub(super) fn preflight(path: &Path) -> Result<(), RestoreError> {
    let unreadable_sqlite = |_| unreadable();
    let conn = open_immutable(path).map_err(unreadable_sqlite)?;
    let has_owner: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema \
             WHERE type = 'table' AND name = 'cortexkit_owner')",
            [],
            |row| row.get(0),
        )
        .map_err(unreadable_sqlite)?;
    if has_owner {
        let owner: Option<(String, String)> = conn
            .query_row(
                "SELECT module_id, storage_namespace FROM cortexkit_owner WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(unreadable_sqlite)?;
        if let Some((module, namespace)) = owner
            && (module != "basal" || namespace != "core")
        {
            return Err(unreadable());
        }
    }
    let version: i64 = conn
        .query_row(
            "SELECT MAX(version) FROM cortexkit_schema_version WHERE namespace = ?1",
            [schema::NAMESPACE],
            |row| row.get(0),
        )
        .map_err(unreadable_sqlite)?;
    if version <= 0 {
        return Err(unreadable());
    }
    if version > i64::from(schema::program_version()) {
        return Err(RestoreError::new(RestoreErrorKind::UpdateRequired));
    }
    Ok(())
}

pub(super) fn checkpoint(path: &Path) -> Result<(), RestoreError> {
    // Store's drop closes its readers before the writer but its checkpoint is
    // best effort. Checkpoint again on a literal path and check close ourselves.
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)
        .map_err(checkpoint_error)?;
    conn.execute_batch(disk::checkpoint_pragmas())
        .map_err(checkpoint_error)?;
    let busy: i64 = conn
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
        .map_err(checkpoint_error)?;
    if busy != 0 {
        return Err(stage_failed());
    }
    close_checked(conn)
}

fn close_checked(conn: Connection) -> Result<(), RestoreError> {
    conn.close().map_err(|(_, error)| checkpoint_error(error))
}

pub(super) fn check_staged_pair(scratch: &Path) -> io::Result<()> {
    check_directory(scratch)?;
    let mut store = false;
    let mut lease = false;
    for item in fs::read_dir(scratch)? {
        let item = item?;
        let name = item.file_name();
        match name.to_str() {
            Some(STORE_FILE) => store = true,
            Some(LEASE_FILE) => lease = true,
            _ => return Err(io::ErrorKind::InvalidData.into()),
        }
        let file = open_regular(&item.path(), false)?;
        // A write to the installed pair must not reach an alias of the old data.
        let (_, links, _) = file_location(&file)?;
        if links != 1 {
            return Err(io::ErrorKind::InvalidData.into());
        }
    }
    if store && lease {
        Ok(())
    } else {
        Err(io::ErrorKind::InvalidData.into())
    }
}

fn sync_staged_pair(scratch: &Path, paths: [&Path; 2]) -> Result<(), RestoreError> {
    for path in paths {
        // FlushFileBuffers on Windows requires a handle opened for writing.
        let file = open_regular(path, true).map_err(|_| stage_failed())?;
        disk::sync_file(&file).map_err(|error| write_error(error, None))?;
    }
    #[cfg(unix)]
    {
        let directory = File::open(scratch).map_err(|_| stage_failed())?;
        disk::sync_file(&directory).map_err(|error| write_error(error, None))?;
    }
    #[cfg(not(unix))]
    let _ = scratch;
    Ok(())
}

fn check_prepared(
    path: &Path,
    summary: &Summary,
    placement_identity: &PlacementIdentity,
) -> Result<(), RestoreError> {
    let conn = open_immutable(path).map_err(|_| stage_failed())?;
    let tx = conn.unchecked_transaction().map_err(|_| stage_failed())?;
    let saved: String = tx
        .query_row(
            "SELECT value FROM meta WHERE key='restore.at_rest'",
            [],
            |row| row.get(0),
        )
        .map_err(|_| stage_failed())?;
    let saved: Summary = serde_json::from_str(&saved).map_err(|_| stage_failed())?;
    if &saved != summary {
        return Err(stage_failed());
    }
    let identity =
        restore_at_rest::staged_placement_identity(&tx, &summary.run_id, summary.restored_at_ms)
            .map_err(|_| stage_failed())?;
    if identity.as_ref() != Some(placement_identity) {
        return Err(stage_failed());
    }
    tx.commit().map_err(|_| stage_failed())?;
    close_checked(conn)
}

fn checkpoint_error(error: rusqlite::Error) -> RestoreError {
    if cortexkit_store::sqlite_error_is_storage_full(&error) {
        RestoreError::no_room(None)
    } else {
        stage_failed()
    }
}

fn core_write_error(error: CoreError) -> RestoreError {
    if matches!(
        error,
        CoreError::StoreFault {
            kind: basal_core::error::StoreFault::Full,
            ..
        }
    ) {
        RestoreError::no_room(None)
    } else {
        stage_failed()
    }
}

fn write_error(error: io::Error, needs_bytes: Option<u64>) -> RestoreError {
    if super::error::is_full(error.kind()) {
        RestoreError::no_room(needs_bytes)
    } else {
        stage_failed()
    }
}

fn stage_failed() -> RestoreError {
    RestoreError::new(RestoreErrorKind::StageFailed)
}

fn unreadable() -> RestoreError {
    RestoreError::new(RestoreErrorKind::FolderUnreadable)
}

#[cfg(test)]
#[path = "stage_tests.rs"]
mod tests;
