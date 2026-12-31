//! Filesystem bindings for the private Undo handoff, under the restore lock.

use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use basal_core::restore_at_rest::undo::CapturedUndoEffects;
use basal_core::restore_at_rest::undo::{self, ApplyInputs, UndoEffects};
use basal_core::{CoreError, error::StoreFault, schema};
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
    check_connection, check_schema, configure_snapshot, directory_volume, file_location,
    fingerprint, inventory_io, open_immutable, require_meta_table, snapshot_sqlite_error,
    unreadable, with_copy_bytes,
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
) -> Result<Original, ConsumeError> {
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
            let mut files = open_store(&location.folder(lock))?;
            let main = main_identity(lock, &files)?;
            let store_id = snapshot_store_id(lock, &mut files, location.undo(), true)?;
            Ok(Original::Database { store_id, main })
        }
    }
}

pub(crate) fn check_original(
    lock: &RestoreLock,
    location: OriginalLocation<'_>,
    expected: &Original,
) -> io::Result<()> {
    check_original_snapshot(lock, location, expected, false).map_err(binding_io)
}

pub(in crate::restore_command) fn check_original_snapshot(
    lock: &RestoreLock,
    location: OriginalLocation<'_>,
    expected: &Original,
    check_integrity: bool,
) -> Result<(), ConsumeError> {
    match expected {
        Original::Absent {} => check_absent(&location.folder(lock))?,
        Original::Empty { directory } => {
            require(empty_identity(lock, &location.folder(lock))?.index == directory.index)?;
        }
        Original::Database { store_id, main } => {
            let mut files = open_store(&location.folder(lock))?;
            // The volume that mounted this filesystem can have a different number
            // after a restart. Compare its disk location now, and the saved file number.
            require(main_identity(lock, &files)?.index == main.index)?;
            let actual = snapshot_store_id(lock, &mut files, location.undo(), check_integrity)?;
            require(&actual == store_id)?;
        }
    }
    Ok(())
}

pub(in crate::restore_command) fn check_consume_original<'record>(
    lock: &RestoreLock,
    expected: &'record Original,
) -> Result<&'record StoreId, ConsumeError> {
    let Original::Database { store_id, main } = expected else {
        return Err(invalid().into());
    };
    let mut files = StoreFiles::open_main(lock.canonical_folder())
        .map_err(snapshot_error)?
        .ok_or_else(invalid)?;
    let actual = main_identity(lock, &files)?;
    require(actual.index == main.index)?;
    let sidecars = files.open_sidecars().map_err(snapshot_error)?;
    sidecars
        .check_volume(actual.volume)
        .map_err(snapshot_error)?;
    files.wal = sidecars.into_nonempty_wal();
    let (_scratch, conn) = open_original_snapshot(lock, &mut files, None)?;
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
            InventoryScratch::create(lock.canonical_folder(), [folder]).map_err(snapshot_error)?;
        files
            .snapshot(None, None, scratch.path(), |_| Ok(()))
            .map_err(snapshot_error)?
            .0
    } else {
        let conn = open_immutable(&folder.join(STORE_FILE)).map_err(sqlite_io)?;
        check_connection(&conn).map_err(snapshot_error)?;
        conn
    };
    read_store_id(&conn).map_err(sqlite_io)?;
    require(
        undo::exchange_applied(&conn, inputs, effects).map_err(|error| binding_io(error.into()))?,
    )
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

fn snapshot_store_id(
    lock: &RestoreLock,
    files: &mut StoreFiles,
    undo: Option<&Path>,
    check_integrity: bool,
) -> Result<StoreId, ConsumeError> {
    let (_scratch, conn) = open_original_snapshot(lock, files, undo)?;
    if check_integrity {
        configure_snapshot(&conn).map_err(CoreError::from)?;
        if !quick_check(&conn).map_err(CoreError::from)? {
            return Err(ConsumeError::Store(StoreFault::Damaged));
        }
    }
    check_connection(&conn).map_err(snapshot_error)?;
    read_store_id(&conn).map_err(|error| sqlite_io(error).into())
}

fn open_original_snapshot(
    lock: &RestoreLock,
    files: &mut StoreFiles,
    undo: Option<&Path>,
) -> Result<(Option<InventoryScratch>, Connection), ConsumeError> {
    let scratch = files
        .wal
        .is_some()
        .then(|| InventoryScratch::reserve(lock.canonical_folder(), undo))
        .transpose()?;
    let path = scratch
        .as_ref()
        .map_or(Path::new(""), InventoryScratch::path);
    let (conn, _) =
        files
            .open_snapshot(None, undo, path, |_| Ok(()))
            .map_err(|error| match error {
                SnapshotError::Preparation(error) => ConsumeError::from(snapshot_error(error)),
                SnapshotError::Immutable(error) | SnapshotError::WalSqlite(error, _) => {
                    CoreError::from(error).into()
                }
            })?;
    Ok((scratch, conn))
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
        .map_err(snapshot_error)?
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
) -> Result<CapturedOutgoing<'lock>, RestoreError> {
    let destination = lock.canonical_folder();
    let mut files = StoreFiles::open(destination)?.ok_or_else(unreadable)?;
    let identity = main_identity(lock, &files).map_err(inventory_io)?;
    let scratch;
    let (conn, proof) = if let Some(wal) = &files.wal {
        let bytes = files
            .main
            .metadata()
            .map_err(inventory_io)?
            .len()
            .saturating_add(wal.metadata().map_err(inventory_io)?.len());
        scratch = InventoryScratch::create(destination, [undo])
            .map_err(|error| with_copy_bytes(error, bytes))?;
        let (conn, copied) = files.snapshot(None, Some(undo), scratch.path(), |_| Ok(()))?;
        // These are the hashes compared with the private pair before SQLite opened it.
        let (main, wal) = copied.ok_or_else(unreadable)?;
        (conn, outgoing(main, Some(wal)).map_err(inventory_io)?)
    } else {
        let main = fingerprint(&mut files.main).map_err(inventory_io)?;
        let conn = open_immutable(&destination.join(STORE_FILE)).map_err(snapshot_sqlite_error)?;
        check_connection(&conn)?;
        (conn, outgoing(main, None).map_err(inventory_io)?)
    };
    check_outgoing_connection(&conn).map_err(snapshot_sqlite_error)?;
    let effects = capture(&conn).map_err(inventory_io)?;
    drop(conn);
    if files.wal.is_none() {
        // SQLite opens the live path separately from the handle we hashed. Check
        // that the path still names that file and that neither it nor its WAL changed.
        let mut current = StoreFiles::open(destination)?.ok_or_else(unreadable)?;
        if current.wal.is_some()
            || main_identity(lock, &current).map_err(inventory_io)? != identity
            || outgoing(fingerprint(&mut current.main).map_err(inventory_io)?, None)
                .map_err(inventory_io)?
                != proof
        {
            return Err(unreadable());
        }
    }
    Ok(CapturedOutgoing {
        lock,
        fingerprint: proof,
        effects,
    })
}

fn check_outgoing_connection(conn: &Connection) -> rusqlite::Result<()> {
    let intact = quick_check(conn)?;
    // A structurally intact database may still be missing a table that
    // records an accepted request or a pending removal.
    let tables: i64 = conn.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE type='table' AND rootpage>0
         AND name IN ('flow_tool_calls','codemode_runs','codemode_tool_calls','outbox')",
        [],
        |row| row.get(0),
    )?;
    if intact && tables == 4 {
        Ok(())
    } else {
        Err(Error::InvalidQuery)
    }
}

fn quick_check(conn: &Connection) -> rusqlite::Result<bool> {
    let intact: String = conn.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
    Ok(intact == "ok")
}

fn sqlite_io(error: Error) -> io::Error {
    snapshot_error(snapshot_sqlite_error(error))
}

fn binding_io(error: ConsumeError) -> io::Error {
    match error {
        ConsumeError::Io(kind) => kind.into(),
        ConsumeError::Store(StoreFault::Full) => ErrorKind::StorageFull.into(),
        ConsumeError::Store(_) => invalid(),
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
