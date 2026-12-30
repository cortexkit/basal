//! Filesystem bindings for the private Undo handoff, under the restore lock.

use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use basal_core::restore_at_rest::undo::CapturedUndoEffects;
use basal_core::restore_at_rest::undo::{self, ApplyInputs, UndoEffects};
use basal_core::{CoreError, schema};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, Error};

use crate::restore_command::swap::ORIGINAL;
use crate::restore_command::undo_handoff::{
    CaptureWindow, DestinationDigest, FileIdentity, Fingerprint, HandoffRecord, Original,
    OutgoingFingerprint, StepBinding, StoreId, WalFingerprint,
};
use crate::restore_lock::RestoreLock;

use super::{
    AtPlace, FileFingerprint, InventoryScratch, STORE_FILE, SnapshotError, StoreFiles,
    check_connection, check_copy, check_empty_scratch, check_schema, configure_snapshot,
    copy_entry, directory_volume, file_location, fingerprint, open_immutable, require_meta_table,
};
use crate::restore_command::error::ConsumeError;
use crate::restore_command::{RestoreError, RestoreErrorKind};

pub(crate) enum OriginalLocation<'a> {
    Destination,
    /// The run's Undo directory, after matching it to the service step and `intent.json`.
    Saved(&'a Path),
}

pub(in crate::restore_command) fn bind_original(
    lock: &RestoreLock,
    location: OriginalLocation<'_>,
    at_place: AtPlace,
) -> io::Result<Original> {
    match at_place {
        AtPlace::Absent => {
            check_absent(&location.folder(lock))?;
            Ok(Original::Absent {})
        }
        AtPlace::Empty => {
            let directory = empty_identity(lock, &location.folder(lock))?;
            Ok(Original::Empty { directory })
        }
        AtPlace::Database => {
            let (store_id, main) = database_identity(lock, &location, None)?;
            Ok(Original::Database { store_id, main })
        }
    }
}

pub(crate) fn check_original(
    lock: &RestoreLock,
    location: OriginalLocation<'_>,
    expected: &Original,
) -> io::Result<()> {
    match expected {
        Original::Absent {} => check_absent(&location.folder(lock)),
        Original::Empty { directory } => {
            require(&empty_identity(lock, &location.folder(lock))? == directory)
        }
        Original::Database { store_id, main } => {
            let (actual, _) = database_identity(lock, &location, Some(main))?;
            require(&actual == store_id)
        }
    }
}

pub(in crate::restore_command) fn check_consume_original<'record>(
    lock: &RestoreLock,
    expected: &'record Original,
) -> Result<&'record StoreId, ConsumeError> {
    let Original::Database { store_id, main } = expected else {
        return Err(invalid().into());
    };
    let mut files = StoreFiles::open_main(lock.canonical_folder())
        .map_err(|_| invalid())?
        .ok_or_else(invalid)?;
    require(&main_identity(lock, &files)? == main)?;
    let sidecars = files.open_sidecars().map_err(|_| invalid())?;
    if let Some(shm) = sidecars.unpaired_shm() {
        // An interrupted inspection can leave an empty WAL beside its index.
        // Only consume can ignore that index, after matching the bound main file.
        let wal = sidecars.wal.as_ref().ok_or_else(invalid)?;
        check_sidecar_volume(wal, main.volume)?;
        check_sidecar_volume(shm, main.volume)?;
    }
    files.wal = sidecars.into_nonempty_wal();
    if let Some(wal) = &files.wal {
        check_sidecar_volume(wal, main.volume)?;
    }
    let scratch =
        InventoryScratch::reserve(lock.canonical_folder(), None).map_err(ConsumeError::store_io)?;
    let (conn, _) = files
        .open_snapshot(None, None, scratch.path(), |_| Ok(()))
        .map_err(|error| match error {
            SnapshotError::Preparation(error) => ConsumeError::store_io(snapshot_error(error)),
            SnapshotError::Immutable(error) | SnapshotError::Sqlite(error) => {
                CoreError::from(error).into()
            }
        })?;
    configure_snapshot(&conn).map_err(CoreError::from)?;
    require(&read_store_id(&conn).map_err(CoreError::from)? == store_id)?;
    // The inventory has a fixed schema allowlist. Check compatibility on the
    // bound snapshot first so a newer schema can be explained without opening it for writes.
    let compatibility = schema::CHAIN
        .check(&conn, schema::NAMESPACE)
        .map_err(CoreError::from)?;
    if !compatibility.can_serve() {
        return Err(CoreError::newer_store(compatibility).into());
    }
    check_schema(&conn).map_err(CoreError::from)?;
    Ok(store_id)
}

pub(crate) fn check_consume_stage_volume(lock: &RestoreLock, stage: &Path) -> io::Result<()> {
    require(directory_volume(stage)? == destination_volume(lock)?)
}

pub(crate) fn check_consume_applied(
    lock: &RestoreLock,
    folder: &Path,
    inputs: ApplyInputs<'_>,
    effects: &UndoEffects,
) -> io::Result<()> {
    let mut files = open_store(folder)?;
    main_identity(lock, &files)?;
    let scratch;
    let conn = if files.wal.is_some() {
        scratch =
            InventoryScratch::create(lock.canonical_folder(), [folder]).map_err(|_| invalid())?;
        files
            .snapshot(None, None, scratch.path(), |_| Ok(()))
            .map_err(|_| invalid())?
            .0
    } else {
        let conn = open_immutable(&folder.join(STORE_FILE)).map_err(|_| invalid())?;
        check_connection(&conn).map_err(|_| invalid())?;
        conn
    };
    read_store_id(&conn).map_err(|_| invalid())?;
    require(undo::exchange_applied(&conn, inputs, effects).map_err(|_| invalid())?)
}

impl<'a> OriginalLocation<'a> {
    fn folder(&self, lock: &RestoreLock) -> PathBuf {
        match self {
            Self::Destination => lock.canonical_folder().to_owned(),
            Self::Saved(undo) => undo.join(ORIGINAL),
        }
    }

    fn undo(&self) -> Option<&'a Path> {
        match self {
            Self::Destination => None,
            Self::Saved(undo) => Some(undo),
        }
    }
}

fn database_identity(
    lock: &RestoreLock,
    location: &OriginalLocation<'_>,
    expected: Option<&FileIdentity>,
) -> io::Result<(StoreId, FileIdentity)> {
    let mut files = open_store(&location.folder(lock))?;
    let main = main_identity(lock, &files)?;
    require(expected.is_none_or(|expected| expected == &main))?;
    let store_id = snapshot_store_id(lock, &mut files, location.undo())?;
    Ok((store_id, main))
}

fn snapshot_store_id(
    lock: &RestoreLock,
    files: &mut StoreFiles,
    undo: Option<&Path>,
) -> io::Result<StoreId> {
    let scratch = InventoryScratch::reserve(lock.canonical_folder(), undo)?;
    let (conn, _) = files
        .snapshot(None, undo, scratch.path(), |_| Ok(()))
        .map_err(snapshot_error)?;
    read_store_id(&conn).map_err(|_| invalid())
}

fn read_store_id(conn: &Connection) -> rusqlite::Result<StoreId> {
    require_meta_table(conn)?;
    let mut statement =
        conn.prepare("SELECT value FROM main.meta WHERE key COLLATE BINARY = ?1")?;
    let mut rows = statement.query(["store_id"])?;
    let row = rows.next()?.ok_or(Error::InvalidQuery)?;
    let ValueRef::Text(bytes) = row.get_ref(0)? else {
        return Err(Error::InvalidQuery);
    };
    if bytes.len() != 16 {
        return Err(Error::InvalidQuery);
    }
    let text = std::str::from_utf8(bytes).map_err(|_| Error::InvalidQuery)?;
    let id = StoreId::try_from(text.to_owned()).map_err(|_| Error::InvalidQuery)?;
    if rows.next()?.is_some() {
        return Err(Error::InvalidQuery);
    }
    Ok(id)
}

fn check_absent(folder: &Path) -> io::Result<()> {
    require(
        matches!(fs::symlink_metadata(folder), Err(error) if error.kind() == ErrorKind::NotFound),
    )
}

fn empty_identity(lock: &RestoreLock, folder: &Path) -> io::Result<FileIdentity> {
    let directory = super::open_directory(folder).map_err(|error| error.kind())?;
    let (volume, _, index) = file_location(&directory).map_err(|error| error.kind())?;
    require(volume == destination_volume(lock)?)?;
    require(
        fs::read_dir(folder)
            .map_err(|error| error.kind())?
            .next()
            .is_none(),
    )?;
    Ok(FileIdentity { volume, index })
}

fn main_identity(lock: &RestoreLock, files: &StoreFiles) -> io::Result<FileIdentity> {
    let (volume, links, index) = file_location(&files.main).map_err(|error| error.kind())?;
    require(links == 1 && volume == destination_volume(lock)?)?;
    if let Some(wal) = &files.wal {
        check_sidecar_volume(wal, volume)?;
    }
    Ok(FileIdentity { volume, index })
}

fn check_sidecar_volume(file: &fs::File, volume: u64) -> io::Result<()> {
    let (sidecar_volume, links, _) = file_location(file).map_err(|error| error.kind())?;
    require(links == 1 && sidecar_volume == volume)
}

fn destination_volume(lock: &RestoreLock) -> io::Result<u64> {
    directory_volume(lock.canonical_folder().parent().ok_or_else(invalid)?)
        .map_err(|error| error.kind().into())
}

fn open_store(folder: &Path) -> io::Result<StoreFiles> {
    StoreFiles::open(folder)
        .map_err(|_| invalid())?
        .ok_or_else(invalid)
}

/// Effects paired with the checked snapshot the callback read, under the same lock.
pub(crate) struct CapturedOutgoing<'lock> {
    lock: &'lock RestoreLock,
    fingerprint: OutgoingFingerprint,
    effects: CapturedUndoEffects,
}

impl<'lock> CapturedOutgoing<'lock> {
    pub(crate) fn lock(&self) -> &'lock RestoreLock {
        self.lock
    }

    /// After confirming the service still authorizes the same Undo step, verify the
    /// live files before creating the record that will be published as pending.
    pub(crate) fn into_handoff_record(
        self,
        step: StepBinding<'_>,
        window: CaptureWindow,
        original: Original,
    ) -> io::Result<HandoffRecord> {
        require(
            step.destination == DestinationDigest::of_canonical_path(self.lock.canonical_folder()),
        )?;
        require(self.fingerprint == live_outgoing(self.lock)?)?;
        HandoffRecord::from_capture(step, window, original, self.fingerprint, self.effects)
    }
}

pub(crate) fn capture_outgoing<'lock>(
    lock: &'lock RestoreLock,
    undo: &Path,
    capture: impl FnOnce(&Connection) -> io::Result<CapturedUndoEffects>,
) -> io::Result<CapturedOutgoing<'lock>> {
    let destination = lock.canonical_folder();
    let mut files = open_store(destination)?;
    main_identity(lock, &files)?;
    let scratch = InventoryScratch::reserve(destination, [undo])?;
    let (conn, fingerprint) = if files.wal.is_some() {
        let (conn, copied) = files
            .snapshot(None, Some(undo), scratch.path(), |_| Ok(()))
            .map_err(snapshot_error)?;
        // These are the hashes compared with the private pair before SQLite opened it.
        let (main, wal) = copied.ok_or_else(invalid)?;
        (conn, outgoing(main, Some(wal))?)
    } else {
        // Immutable SQLite opens a path, not the handle we hash. Even without a
        // WAL, capture reads a checked private copy, not the live path.
        let path = scratch.path().join(STORE_FILE);
        let main = fingerprint(&mut files.main).map_err(|error| error.kind())?;
        check_empty_scratch(scratch.path()).map_err(|_| invalid())?;
        copy_entry(files.main, &path, main.0).map_err(snapshot_error)?;
        check_copy(&path, main).map_err(|_| invalid())?;
        let conn = open_immutable(&path).map_err(|_| invalid())?;
        check_connection(&conn).map_err(|_| invalid())?;
        (conn, outgoing(main, None)?)
    };
    check_outgoing_connection(&conn).map_err(|_| invalid())?;
    let effects = capture(&conn).map_err(|error| error.kind())?;
    Ok(CapturedOutgoing {
        lock,
        fingerprint,
        effects,
    })
}

fn check_outgoing_connection(conn: &Connection) -> rusqlite::Result<()> {
    let intact: String = conn.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
    // A structurally intact database may still be missing a table that
    // records an accepted request or a pending removal.
    let tables: i64 = conn.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE type='table' AND rootpage>0
         AND name IN ('flow_tool_calls','codemode_runs','codemode_tool_calls','outbox')",
        [],
        |row| row.get(0),
    )?;
    if intact == "ok" && tables == 4 {
        Ok(())
    } else {
        Err(Error::InvalidQuery)
    }
}

fn snapshot_error(error: RestoreError) -> io::Error {
    if error.kind() == RestoreErrorKind::NoRoom {
        ErrorKind::StorageFull.into()
    } else {
        invalid()
    }
}

/// Read under the same lock, before first publication or before moving the outgoing store.
pub(crate) fn live_outgoing(lock: &RestoreLock) -> io::Result<OutgoingFingerprint> {
    let mut files = open_store(lock.canonical_folder())?;
    main_identity(lock, &files)?;
    let main = fingerprint(&mut files.main).map_err(|error| error.kind())?;
    let wal = files
        .wal
        .as_mut()
        .map(fingerprint)
        .transpose()
        .map_err(|error| error.kind())?;
    outgoing(main, wal)
}

fn outgoing(
    main: FileFingerprint,
    wal: Option<FileFingerprint>,
) -> io::Result<OutgoingFingerprint> {
    let wal = match wal {
        None => WalFingerprint::AbsentOrEmpty {},
        Some((len, sha256)) => {
            require(len != 0)?;
            WalFingerprint::Nonempty {
                file: Fingerprint { len, sha256 },
            }
        }
    };
    Ok(OutgoingFingerprint {
        main: Fingerprint {
            len: main.0,
            sha256: main.1,
        },
        wal,
    })
}

fn invalid() -> io::Error {
    ErrorKind::InvalidData.into()
}

fn require(valid: bool) -> io::Result<()> {
    if valid { Ok(()) } else { Err(invalid()) }
}

#[cfg(test)]
#[path = "undo_bindings_tests.rs"]
mod tests;
