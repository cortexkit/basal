//! Reads the stopped destination without changing it or preparing a replacement.

use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{self, ErrorKind, Read, Seek};
use std::path::{Path, PathBuf};

use basal_core::exchanged_requests::{self, RequestSet};
use basal_core::install_policy::IMPORTED_INSTALL_SETTINGS_KEY;
use basal_core::restore_inventory::{
    RestoreInventoryError, check_pending_revocations, read_restore_loss_inventory,
};
use basal_core::schema;
use basal_host::install_settings::InstallSettings;
use cortexkit_restore::answer::HereNow;
use cortexkit_restore::call::{Call, CallKind};
use cortexkit_restore::run::Phase;
use cortexkit_store_types::module_store_path;
use rusqlite::types::ValueRef;
use rusqlite::{Connection, Error, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::error::is_full;
use super::handoff::STORE_FILE;
use super::run::{CheckedStep, LockedStep, is_absolute_clean, is_link_or_reparse};
use super::stage::{check_disjoint, check_empty_scratch, copy_entry, open_immutable, open_regular};
use super::{RestoreError, RestoreErrorKind};
use crate::restore_lock::RestoreLock;

const WAL_FILE: &str = "store.db-wal";
const SHM_FILE: &str = "store.db-shm";
const JOURNAL_FILE: &str = "store.db-journal";

/// The stopped destination's imported approval settings.
#[derive(Clone, Default, PartialEq, Eq)]
pub enum LocalInstallSettings {
    #[default]
    NoStore,
    Absent,
    Valid(InstallSettings),
    /// The stored value did not decode; store and query failures are errors instead.
    Invalid,
}

/// Local evidence that must still match when the prepared pair is placed.
#[derive(Default, PartialEq, Eq)]
pub(super) struct PlaceSnapshot {
    pub(super) requests: RequestSet,
    pub(super) settings: LocalInstallSettings,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum AtPlace {
    Absent,
    Empty,
    Database,
}

impl AtPlace {
    pub(super) fn present(self) -> bool {
        self != Self::Absent
    }
}

/// A private, uniquely named sibling reserved only for inventory, never for a swap.
pub(super) struct InventoryScratch(PathBuf);

impl InventoryScratch {
    pub(super) fn create<'a>(
        data: &'a Path,
        other_protected: impl IntoIterator<Item = &'a Path>,
    ) -> Result<Self, RestoreError> {
        Self::reserve(data, other_protected).map_err(inventory_io)
    }

    fn reserve<'a>(
        data: &'a Path,
        other_protected: impl IntoIterator<Item = &'a Path>,
    ) -> io::Result<Self> {
        let invalid = || io::Error::from(ErrorKind::InvalidData);
        if !is_absolute_clean(data) || data.file_name().is_none() {
            return Err(invalid());
        }
        let parent = data.parent().ok_or_else(invalid)?;
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|_| invalid())?;
        let prefix = super::swap::scratch::prefix("restore-inventory", data);
        let scratch = parent.join(format!("{prefix}{:032x}", u128::from_be_bytes(nonce)));
        check_disjoint(&scratch, std::iter::once(data).chain(other_protected))
            .map_err(|_| invalid())?;

        // A data folder can be a mount point even though it has a sibling.
        // An absent folder would be created on the parent's volume.
        let data: PathBuf = data.components().collect();
        match directory_volume(&data) {
            Ok(data_volume) => {
                let resolved_parent = fs::canonicalize(parent)?;
                if directory_volume(&resolved_parent)? != data_volume {
                    return Err(invalid());
                }
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }

        subc_os::create_private_directory_exclusive(&scratch)?;
        Ok(Self(scratch))
    }

    pub(super) fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for InventoryScratch {
    fn drop(&mut self) {
        // The parent is trusted and stable while the restore runs. Never follow
        // a link or recursively clean a directory, even at our reserved name.
        if !fs::symlink_metadata(&self.0)
            .is_ok_and(|meta| meta.is_dir() && !is_link_or_reparse(&meta))
        {
            return;
        }
        for name in [STORE_FILE, WAL_FILE, SHM_FILE, JOURNAL_FILE] {
            let file = self.0.join(name);
            if fs::symlink_metadata(&file)
                .is_ok_and(|meta| meta.is_file() && !is_link_or_reparse(&meta))
            {
                let _ = fs::remove_file(file);
            }
        }
        let _ = fs::remove_dir(&self.0);
    }
}

/// Reads local automation inventory for a runless `--here` before a plan exists.
/// Holds the sibling restore lock without creating a data folder or changing the store.
///
/// If the SQLite store has a write-ahead log, `scratch` must be an existing
/// empty, private directory that nobody else can change. Ancestor resolution
/// must stay stable during the read. The caller owns scratch cleanup, including
/// on refusal.
pub fn here_before_plan(
    call: &Call,
    now_ms: i64,
    scratch: &Path,
) -> Result<Vec<HereNow>, RestoreError> {
    here_before_plan_with(
        call,
        now_ms,
        scratch,
        || PathBuf::from(module_store_path("basal")),
        |_| Ok(()),
    )
}

pub(super) fn here_before_plan_with(
    call: &Call,
    now_ms: i64,
    scratch: &Path,
    store_path: impl FnOnce() -> PathBuf,
    after_copy: impl FnOnce(&Path) -> io::Result<()>,
) -> Result<Vec<HereNow>, RestoreError> {
    if call.run.is_some() || !matches!(call.kind, CallKind::Here) {
        return Err(RestoreError::new(RestoreErrorKind::RunUnknown));
    }
    let path = store_path();
    let lock = lock_here(&path)?;
    read_local_inventory(
        lock.canonical_folder(),
        None,
        None,
        now_ms,
        scratch,
        after_copy,
    )
}

pub(super) fn lock_here(path: &Path) -> Result<RestoreLock, RestoreError> {
    if !is_absolute_clean(path) || path.file_name() != Some(OsStr::new(STORE_FILE)) {
        return Err(unreadable());
    }
    let data = path.parent().ok_or_else(unreadable)?;
    // An absent data folder can still be locked, but a missing parent cannot.
    let lock = RestoreLock::acquire(data).map_err(|error| {
        if is_full(error.kind()) {
            return RestoreError::no_room(None);
        }
        RestoreError::new(match error.kind() {
            ErrorKind::WouldBlock => RestoreErrorKind::InUse,
            ErrorKind::NotFound => RestoreErrorKind::HereUnreadable,
            _ => RestoreErrorKind::LockUnavailable,
        })
    })?;
    super::require_no_undo_handoff(&lock)?;
    Ok(lock)
}

impl LockedStep {
    /// Counts all current local automations for Here, Check or Place without
    /// writing to the destination. Only opaque IDs, not names, are returned.
    ///
    /// If there is a WAL, the caller provides an existing empty, private scratch
    /// directory that nobody else can change. Ancestor resolution must stay stable
    /// during the read. The caller owns cleanup, including on refusal.
    pub fn local_inventory(
        &self,
        now_ms: i64,
        scratch: &Path,
    ) -> Result<Vec<HereNow>, RestoreError> {
        local_inventory(self.checked_step(), now_ms, scratch, |_| Ok(()))
    }

    /// Reads the stopped destination's imported approval settings during Place.
    /// Requires the same scratch and path conditions as [`Self::local_inventory`].
    pub fn local_install_settings(
        &self,
        scratch: &Path,
    ) -> Result<LocalInstallSettings, RestoreError> {
        Ok(self
            .read_place_local_store(scratch, |conn| {
                read_install_settings(conn).map_err(Into::into)
            })?
            .1
            .unwrap_or_default())
    }

    /// Checks the confirmed loss plan and the staged approval settings against
    /// one fresh read of the stopped destination. Requires the same scratch and
    /// path conditions as [`Self::local_inventory`].
    pub fn check_local_loss_and_settings(
        &self,
        now_ms: i64,
        scratch: &Path,
        expected: &LocalInstallSettings,
    ) -> Result<(), RestoreError> {
        let (here, settings) = self
            .read_place_local_store(scratch, |conn| {
                Ok((read_rows(conn, now_ms)?, read_install_settings(conn)?))
            })?
            .1
            .unwrap_or_default();
        if &settings != expected {
            return Err(unreadable());
        }
        self.checked_step().check_loss(&here)
    }

    pub(super) fn read_place_snapshot(
        &self,
        now_ms: i64,
        reference_ms: i64,
        scratch: &Path,
    ) -> Result<(AtPlace, Vec<HereNow>, PlaceSnapshot), RestoreError> {
        let (original, snapshot) = self.read_place_local_store(scratch, |conn| {
            let tx = conn.unchecked_transaction()?;
            let version = check_schema(&tx)?;
            let here = read_rows(&tx, now_ms)?;
            let requests = exchanged_requests::capture(&tx, version, reference_ms, None)
                .map_err(|_| Error::InvalidQuery)?;
            let settings = read_install_settings(&tx)?;
            tx.commit()?;
            Ok((here, PlaceSnapshot { requests, settings }))
        })?;
        let (here, snapshot) = snapshot.unwrap_or_default();
        Ok((original, here, snapshot))
    }

    fn read_place_local_store<T>(
        &self,
        scratch: &Path,
        read: impl FnOnce(&Connection) -> Result<T, RestoreInventoryError>,
    ) -> Result<(AtPlace, Option<T>), RestoreError> {
        let step = self.checked_step();
        if step.phase() != Phase::Place {
            return Err(RestoreError::new(RestoreErrorKind::RunUnknown));
        }
        read_checked_local_store(
            step.data_folder(),
            step.handoff_folder(),
            step.undo_folder(),
            scratch,
            |_| Ok(()),
            read,
        )
    }

    /// Takes a fresh local inventory and checks it against the service-confirmed
    /// Place plan. Requires the same scratch and path conditions as
    /// [`Self::local_inventory`]. Does not recheck the service step or release the lock.
    pub fn check_local_loss(&self, now_ms: i64, scratch: &Path) -> Result<(), RestoreError> {
        let step = self.checked_step();
        if step.phase() != Phase::Place {
            return Err(RestoreError::new(RestoreErrorKind::RunUnknown));
        }
        step.check_loss(&self.local_inventory(now_ms, scratch)?)
    }
}

fn local_inventory(
    step: &CheckedStep,
    now_ms: i64,
    scratch: &Path,
    after_copy: impl FnOnce(&Path) -> io::Result<()>,
) -> Result<Vec<HereNow>, RestoreError> {
    if !matches!(step.phase(), Phase::Here | Phase::Check | Phase::Place) {
        return Err(RestoreError::new(RestoreErrorKind::RunUnknown));
    }
    read_local_inventory(
        step.data_folder(),
        step.handoff_folder(),
        step.undo_folder(),
        now_ms,
        scratch,
        after_copy,
    )
}

pub(super) fn read_local_inventory(
    data: &Path,
    handoff: Option<&Path>,
    undo: Option<&Path>,
    now_ms: i64,
    scratch: &Path,
    after_copy: impl FnOnce(&Path) -> io::Result<()>,
) -> Result<Vec<HereNow>, RestoreError> {
    Ok(
        read_checked_local_store(data, handoff, undo, scratch, after_copy, |conn| {
            read_rows(conn, now_ms)
        })?
        .1
        .unwrap_or_default(),
    )
}

fn read_checked_local_store<T>(
    data: &Path,
    handoff: Option<&Path>,
    undo: Option<&Path>,
    scratch: &Path,
    after_copy: impl FnOnce(&Path) -> io::Result<()>,
    read: impl FnOnce(&Connection) -> Result<T, RestoreInventoryError>,
) -> Result<(AtPlace, Option<T>), RestoreError> {
    let (original, files) = StoreFiles::open_classified(data)?;
    let Some(mut files) = files else {
        return Ok((original, None));
    };
    let (conn, _) = files.snapshot(handoff, undo, scratch, after_copy)?;
    Ok((original, Some(read(&conn).map_err(inventory_refusal)?)))
}

struct StoreFiles {
    folder: PathBuf,
    main: File,
    wal: Option<File>,
}

struct StoreSidecars {
    wal: Option<File>,
    wal_nonempty: bool,
    shm: Option<File>,
}

enum SnapshotError {
    Preparation(RestoreError),
    Immutable(Error),
    WalSqlite(Error, u64),
}

impl From<RestoreError> for SnapshotError {
    fn from(error: RestoreError) -> Self {
        Self::Preparation(error)
    }
}

impl StoreSidecars {
    fn check_volume(&self, volume: u64) -> Result<(), RestoreError> {
        if self.shm.is_some() && self.wal.is_none() {
            return Err(unreadable());
        }
        for file in self.wal.iter().chain(&self.shm) {
            if file_location(file).map_err(inventory_io)?.0 != volume {
                return Err(unreadable());
            }
        }
        Ok(())
    }

    fn into_nonempty_wal(self) -> Option<File> {
        self.wal.filter(|_| self.wal_nonempty)
    }
}

impl StoreFiles {
    fn open(data: &Path) -> Result<Option<Self>, RestoreError> {
        Self::open_classified(data).map(|(_, files)| files)
    }

    fn open_classified(data: &Path) -> Result<(AtPlace, Option<Self>), RestoreError> {
        let (original, files) = Self::locate_main(data)?;
        let Some(mut files) = files else {
            return Ok((original, None));
        };
        let sidecars = files.open_sidecars()?;
        // An empty WAL has no frames. A nonempty index with no WAL at all does
        // not tell us whether any committed frames are missing.
        sidecars.check_volume(file_location(&files.main).map_err(inventory_io)?.0)?;
        files.wal = sidecars.into_nonempty_wal();
        Ok((original, Some(files)))
    }

    fn open_main(data: &Path) -> Result<Option<Self>, RestoreError> {
        Self::locate_main(data).map(|(_, files)| files)
    }

    fn locate_main(data: &Path) -> Result<(AtPlace, Option<Self>), RestoreError> {
        let folder: PathBuf = data.components().collect();
        match fs::symlink_metadata(&folder) {
            Ok(meta) if meta.is_dir() && !is_link_or_reparse(&meta) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Ok((AtPlace::Absent, None));
            }
            _ => return Err(unreadable()),
        }

        let Some(main) = local_file(&folder.join(STORE_FILE))? else {
            return if fs::read_dir(&folder)
                .map_err(|_| unreadable())?
                .next()
                .is_none()
            {
                Ok((AtPlace::Empty, None))
            } else {
                Err(unreadable())
            };
        };
        Ok((
            AtPlace::Database,
            Some(Self {
                folder,
                main,
                wal: None,
            }),
        ))
    }

    fn open_sidecars(&self) -> Result<StoreSidecars, RestoreError> {
        if nonempty_file(&self.folder.join(JOURNAL_FILE))?.is_some() {
            return Err(unreadable());
        }
        let wal = local_file(&self.folder.join(WAL_FILE))?;
        let wal_nonempty = match &wal {
            Some(file) => has_bytes(file)?,
            None => false,
        };
        // Validate the sidecar even though private SQLite must rebuild its own SHM.
        let shm = nonempty_file(&self.folder.join(SHM_FILE))?;
        Ok(StoreSidecars {
            wal,
            wal_nonempty,
            shm,
        })
    }

    fn snapshot(
        &mut self,
        handoff: Option<&Path>,
        undo: Option<&Path>,
        scratch: &Path,
        after_copy: impl FnOnce(&Path) -> io::Result<()>,
    ) -> Result<(Connection, Option<WalCopyFingerprint>), RestoreError> {
        let (conn, copied) = self
            .open_snapshot(handoff, undo, scratch, after_copy)
            .map_err(|error| match error {
                SnapshotError::Preparation(error) => error,
                SnapshotError::Immutable(error) => snapshot_sqlite_error(error),
                SnapshotError::WalSqlite(error, bytes) => {
                    with_copy_bytes(snapshot_sqlite_error(error), bytes)
                }
            })?;
        check_connection(&conn).map_err(|error| match copied {
            Some((main, wal)) => with_copy_bytes(error, main.0.saturating_add(wal.0)),
            None => error,
        })?;
        Ok((conn, copied))
    }

    fn open_snapshot(
        &mut self,
        handoff: Option<&Path>,
        undo: Option<&Path>,
        scratch: &Path,
        after_copy: impl FnOnce(&Path) -> io::Result<()>,
    ) -> Result<(Connection, Option<WalCopyFingerprint>), SnapshotError> {
        let (conn, copied) = if let Some(wal) = &mut self.wal {
            let protected = [Some(self.folder.as_path()), undo, handoff]
                .into_iter()
                .flatten();
            let (staged, copied) =
                copy_with_wal(scratch, protected, &mut self.main, wal, after_copy)?;
            let (main_proof, wal_proof) = copied;
            let bytes = main_proof.0.saturating_add(wal_proof.0);
            let wal_error = |error| SnapshotError::WalSqlite(error, bytes);
            let conn = Connection::open_with_flags(staged, OpenFlags::SQLITE_OPEN_READ_WRITE)
                .map_err(wal_error)?;
            conn.pragma_update(None, "temp_store", "MEMORY")
                .map_err(wal_error)?;
            // SQLite can ignore even an intact WAL if the main file is in rollback
            // mode. Refuse rather than treating the main file alone as current.
            let journal_mode: String = conn
                .pragma_query_value(None, "journal_mode", |row| row.get(0))
                .map_err(wal_error)?;
            if journal_mode != "wal" {
                return Err(unreadable().into());
            }
            (conn, Some(copied))
        } else {
            (
                open_immutable(&self.folder.join(STORE_FILE)).map_err(SnapshotError::Immutable)?,
                None,
            )
        };
        Ok((conn, copied))
    }
}

fn check_connection(conn: &Connection) -> Result<(), RestoreError> {
    configure_snapshot(conn)
        .and_then(|()| check_schema(conn).map(|_| ()))
        .map_err(snapshot_sqlite_error)
}

fn configure_snapshot(conn: &Connection) -> rusqlite::Result<()> {
    conn.pragma_update(None, "query_only", true)?;
    conn.pragma_update(None, "trusted_schema", false)
}

fn snapshot_sqlite_error(error: Error) -> RestoreError {
    if cortexkit_store::sqlite_error_is_storage_full(&error) {
        RestoreError::no_room(None)
    } else {
        unreadable()
    }
}

fn with_copy_bytes(error: RestoreError, bytes: u64) -> RestoreError {
    if error.kind() == RestoreErrorKind::NoRoom {
        RestoreError::no_room(Some(bytes))
    } else {
        error
    }
}

fn inventory_refusal(error: RestoreInventoryError) -> RestoreError {
    match error {
        RestoreInventoryError::PendingRevocation => RestoreError::pending_revocation(),
        RestoreInventoryError::Sqlite(error) => snapshot_sqlite_error(error),
        // An unreadable outgoing store can't be replaced: it may have already
        // sent a request that could run a command or spend money.
        _ => unreadable(),
    }
}

fn read_rows(conn: &Connection, now_ms: i64) -> Result<Vec<HereNow>, RestoreInventoryError> {
    check_pending_revocations(conn)?;
    // Undo must be able to block old runs before the service starts. A first
    // start can stop after schema migration but before creating the run tables.
    require_meta_table(conn)?;
    conn.query_row(
        "SELECT 1 FROM meta WHERE key='migration_phase' AND value=?1
         AND (SELECT count(*) FROM sqlite_schema WHERE type='table' AND rootpage>0
              AND name IN ('live_runs','run_history'))=2",
        [basal_core::run_cutover::Phase::Done.as_str()],
        |_| Ok(()),
    )?;
    let inventory = read_restore_loss_inventory(conn, now_ms)?;
    if inventory.ids.is_empty() {
        return Ok(Vec::new());
    }
    HereNow::from_all("automations", inventory.ids, None)
        .map(|row| vec![row])
        .map_err(|_| Error::InvalidQuery.into())
}

fn read_install_settings(conn: &Connection) -> rusqlite::Result<LocalInstallSettings> {
    require_meta_table(conn)?;
    let mut statement = conn.prepare("SELECT value FROM main.meta WHERE key = ?1")?;
    let mut rows = statement.query([IMPORTED_INSTALL_SETTINGS_KEY])?;
    let Some(row) = rows.next()? else {
        return Ok(LocalInstallSettings::Absent);
    };
    let settings = match row.get_ref(0)? {
        ValueRef::Text(bytes) => std::str::from_utf8(bytes)
            .ok()
            .filter(|text| text.trim_start().starts_with('{'))
            .and_then(|text| serde_json::from_str(text).ok()),
        _ => None,
    };
    if rows.next()?.is_some() {
        return Err(Error::InvalidQuery);
    }
    Ok(settings.map_or(LocalInstallSettings::Invalid, LocalInstallSettings::Valid))
}

fn require_meta_table(conn: &Connection) -> rusqlite::Result<()> {
    // Virtual tables also have type 'table'. Require a CREATE TABLE declaration
    // and a root page so the settings query only reads an ordinary table.
    let is_table: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema
                       WHERE name = 'meta' AND type = 'table' AND rootpage > 0
                         AND substr(sql, 1, 13) = 'CREATE TABLE ')",
        [],
        |row| row.get(0),
    )?;
    is_table.then_some(()).ok_or(Error::InvalidQuery)
}

fn check_schema(conn: &Connection) -> rusqlite::Result<i64> {
    let objects_ok: bool = conn.query_row(
        "SELECT COUNT(*) = 10 FROM sqlite_schema
         WHERE (type = 'table' AND name IN (
           'cortexkit_owner', 'cortexkit_schema_version', 'flows', 'installs',
           'install_cards', 'template_instances', 'instance_revocations',
           'agent_move_holds', 'retired_agent_confirmations'))
           OR (type = 'view' AND name = 'agent_move_flow_agents')",
        [],
        |row| row.get(0),
    )?;
    if !objects_ok {
        return Err(Error::InvalidQuery);
    }
    conn.query_row(
        "SELECT 1 FROM cortexkit_owner
         WHERE id = 1 AND module_id = 'basal' AND storage_namespace = 'core'
           AND (SELECT COUNT(*) FROM cortexkit_owner) = 1",
        [],
        |_| Ok(()),
    )?;
    let (version, valid): (i64, bool) = conn.query_row(
        "SELECT MAX(version), MIN(version) > 0 AND COUNT(*) = COUNT(DISTINCT version)
           AND COUNT(*) = COUNT(CASE WHEN typeof(version) = 'integer' THEN 1 END)
         FROM cortexkit_schema_version WHERE namespace = ?1",
        [schema::NAMESPACE],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    // These versions have the same tables and view for the loss query. Version
    // 78 marked support for ongoing watches; 79 added restored-program evidence.
    if !valid || !matches!(version, 77..=79) {
        return Err(Error::InvalidQuery);
    }
    let needed_object: Option<String> = conn
        .query_row(
            "SELECT type FROM sqlite_schema WHERE name = 'cortexkit_schema_needed'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    match (version, needed_object.as_deref()) {
        (77, None) => Ok(()),
        (_, Some("table")) => conn.query_row(
            "SELECT version FROM cortexkit_schema_needed WHERE namespace = ?1
             GROUP BY namespace HAVING COUNT(*) = 1",
            [schema::NAMESPACE],
            |row| {
                if row.get::<_, i64>(0)? == version {
                    Ok(())
                } else {
                    Err(Error::InvalidQuery)
                }
            },
        ),
        _ => Err(Error::InvalidQuery),
    }?;
    Ok(version)
}

fn local_file(path: &Path) -> Result<Option<File>, RestoreError> {
    match fs::symlink_metadata(path) {
        Ok(_) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(inventory_io(error)),
    }
    let file = open_regular(path, false).map_err(inventory_io)?;
    // A hard-linked database can have a different set of sidecars at its other
    // name, so its committed contents cannot be inferred from this folder.
    let (_, links, _) = file_location(&file).map_err(|_| unreadable())?;
    if links != 1 {
        return Err(unreadable());
    }
    Ok(Some(file))
}

fn nonempty_file(path: &Path) -> Result<Option<File>, RestoreError> {
    let Some(file) = local_file(path)? else {
        return Ok(None);
    };
    Ok(has_bytes(&file)?.then_some(file))
}

fn has_bytes(file: &File) -> Result<bool, RestoreError> {
    Ok(file.metadata().map_err(|_| unreadable())?.len() > 0)
}

type FileFingerprint = (u64, [u8; 32]);
type WalCopyFingerprint = (FileFingerprint, FileFingerprint);

fn copy_with_wal<'a>(
    scratch: &Path,
    protected: impl IntoIterator<Item = &'a Path>,
    main: &mut File,
    wal: &mut File,
    after_copy: impl FnOnce(&Path) -> io::Result<()>,
) -> Result<(PathBuf, WalCopyFingerprint), RestoreError> {
    check_wal_main_header(main).map_err(|_| unreadable())?;
    check_empty_scratch(scratch).map_err(|_| unreadable())?;
    check_disjoint(scratch, protected).map_err(|_| unreadable())?;
    let folder: PathBuf = scratch.components().collect();
    let (main_volume, _, _) = file_location(main).map_err(|_| unreadable())?;
    let (wal_volume, _, _) = file_location(wal).map_err(|_| unreadable())?;
    if main_volume != wal_volume
        || main_volume != directory_volume(&folder).map_err(|_| unreadable())?
    {
        return Err(unreadable());
    }

    let main_path = folder.join(STORE_FILE);
    let wal_path = folder.join(WAL_FILE);
    let main_expected = fingerprint(main).map_err(|_| unreadable())?;
    let wal_expected = fingerprint(wal).map_err(|_| unreadable())?;
    let bytes = main_expected.0.saturating_add(wal_expected.0);
    for (source, path) in [(main, &main_path), (wal, &wal_path)] {
        copy_entry(source, path, bytes).map_err(|error| {
            if error.kind() == RestoreErrorKind::NoRoom {
                error
            } else {
                unreadable()
            }
        })?;
    }
    after_copy(&folder).map_err(|error| {
        if is_full(error.kind()) {
            RestoreError::no_room(Some(bytes))
        } else {
            unreadable()
        }
    })?;

    // SQLite can open a truncated WAL and skip its missing committed frames.
    // Verify both copies before letting SQLite read or recover the private pair.
    for (path, expected) in [(&main_path, main_expected), (&wal_path, wal_expected)] {
        check_copy(path, expected)?;
    }
    Ok((main_path, (main_expected, wal_expected)))
}

fn check_copy(path: &Path, expected: FileFingerprint) -> Result<(), RestoreError> {
    let mut file = local_file(path)?.ok_or_else(unreadable)?;
    if fingerprint(&mut file).map_err(|_| unreadable())? != expected {
        return Err(unreadable());
    }
    Ok(())
}

fn check_wal_main_header(main: &mut File) -> io::Result<()> {
    let mut header = [0; 20];
    main.read_exact(&mut header)?;
    // SQLite can report WAL mode once it attaches a sidecar, even if the main
    // header was in rollback mode. Bytes 18 and 19 must both name the WAL format.
    if &header[..16] != b"SQLite format 3\0" || header[18..] != [2, 2] {
        return Err(ErrorKind::InvalidData.into());
    }
    main.rewind()
}

fn fingerprint(file: &mut File) -> io::Result<FileFingerprint> {
    let expected_len = file.metadata()?.len();
    let mut hash = Sha256::new();
    let len = io::copy(file, &mut hash)?;
    if len != expected_len {
        return Err(ErrorKind::InvalidData.into());
    }
    file.rewind()?;
    Ok((len, hash.finalize().into()))
}

/// Returns the volume, hard-link count, and file index of the open handle.
#[cfg(unix)]
pub(super) fn file_location(file: &File) -> io::Result<(u64, u64, u64)> {
    use std::os::unix::fs::MetadataExt;

    let metadata = file.metadata()?;
    Ok((metadata.dev(), metadata.nlink(), metadata.ino()))
}

#[cfg(unix)]
pub(super) fn directory_volume(path: &Path) -> io::Result<u64> {
    use std::os::unix::fs::MetadataExt;

    Ok(fs::metadata(path)?.dev())
}

#[cfg(unix)]
fn open_directory(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;

    fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
}

/// Returns the volume, hard-link count, and file index of the open handle.
#[cfg(windows)]
pub(super) fn file_location(file: &File) -> io::Result<(u64, u64, u64)> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
    };

    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: the File keeps the handle live and info is writable for the call.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let index = (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow);
    Ok((
        info.dwVolumeSerialNumber.into(),
        info.nNumberOfLinks.into(),
        index,
    ))
}

#[cfg(windows)]
pub(super) fn directory_volume(path: &Path) -> io::Result<u64> {
    file_location(&open_directory(path)?).map(|(volume, _, _)| volume)
}

#[cfg(windows)]
fn open_directory(path: &Path) -> io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    };

    let dir = fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let metadata = dir.metadata()?;
    if !metadata.is_dir() || is_link_or_reparse(&metadata) {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(dir)
}

fn unreadable() -> RestoreError {
    RestoreError::new(RestoreErrorKind::HereUnreadable)
}

fn inventory_io(error: io::Error) -> RestoreError {
    if is_full(error.kind()) {
        RestoreError::no_room(None)
    } else {
        unreadable()
    }
}

#[cfg(test)]
#[path = "inventory_tests.rs"]
pub(super) mod tests;

#[path = "undo_bindings.rs"]
pub(crate) mod undo_bindings;
