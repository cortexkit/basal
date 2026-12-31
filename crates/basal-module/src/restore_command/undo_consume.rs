use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use basal_core::error::StoreFault;
use basal_core::restore_at_rest::undo::{ApplyInputs, ApplyOutcome, UndoEffects};
use basal_core::store::{Durability, RestoreHold, Store};
use basal_core::{NoHooks, run_cutover};

use crate::restore_lock::RestoreLock;

use super::super::error::ConsumeError;
use super::super::inventory::undo_bindings::{
    OriginalLocation, check_consume_applied, check_consume_original, check_original,
};
use super::super::stage::checkpoint;
use super::super::undo_handoff::{ExchangeId, HandoffRecord, Original};
use super::undo_impl::HandoffBinding;
use super::{STORE_FILE, disk, undo_pending};

#[path = "undo_stage.rs"]
pub(super) mod undo_stage;
use undo_stage::{RUN_LOG, Stage};

/// Apply with the independently supplied exchange binding and keep the lock
/// through the inspection close and durable retirement of the ready record.
pub(super) fn consume_ready(
    lock: &RestoreLock,
    expected: Option<&HandoffBinding>,
    durability: Durability,
    apply: impl FnOnce(&Store, &UndoEffects, ApplyInputs<'_>) -> Result<ApplyOutcome, ConsumeError>,
    observer: &mut impl disk::Observe,
) -> Result<(), ConsumeError> {
    let expected = expected.ok_or(ErrorKind::InvalidData)?;
    let ready = undo_pending::reopen_ready(lock)?;
    let record = ready.record();
    if record.exchange_id() != &expected.exchange_id || ready.digest() != expected.handoff_digest {
        return Err(ErrorKind::InvalidData.into());
    }
    match record.original() {
        Original::Database { .. } => consume_database(lock, record, durability, apply, observer)?,
        Original::Absent {} | Original::Empty { .. } => {
            // A fault in a new staging store does not describe the earlier data.
            consume_fresh(lock, record, durability, apply, observer).map_err(
                |error| match error {
                    ConsumeError::Store(StoreFault::Damaged | StoreFault::Newer(_)) => {
                        ErrorKind::InvalidData.into()
                    }
                    other => other,
                },
            )?;
        }
    }
    ready.retire_ready(observer)?;
    observer.worked();
    Ok(())
}

fn consume_database(
    lock: &RestoreLock,
    record: &HandoffRecord,
    durability: Durability,
    apply: impl FnOnce(&Store, &UndoEffects, ApplyInputs<'_>) -> Result<ApplyOutcome, ConsumeError>,
    observer: &mut impl disk::Observe,
) -> Result<(), ConsumeError> {
    let store_id = check_consume_original(lock, record.original())?;
    observer.worked();
    let path = lock.canonical_folder().join(STORE_FILE);
    let store = open_store(&path, durability, observer)?;
    if matches!(store.restore_hold(), RestoreHold::Invalid(_))
        || store.store_id() != store_id.as_str()
    {
        return Err(ErrorKind::InvalidData.into());
    }
    let applied = disk::observe_with(
        observer,
        disk::Operation::ApplyUndoEffects,
        &path,
        || apply(&store, record.effects(), record.apply_inputs()),
        ConsumeError::store_io,
    );
    close_store(store, &path, observer)?;
    match applied? {
        ApplyOutcome::Applied | ApplyOutcome::AlreadyApplied => {
            observer.worked();
            Ok(())
        }
    }
}

fn consume_fresh(
    lock: &RestoreLock,
    record: &HandoffRecord,
    durability: Durability,
    apply: impl FnOnce(&Store, &UndoEffects, ApplyInputs<'_>) -> Result<ApplyOutcome, ConsumeError>,
    observer: &mut impl disk::Observe,
) -> Result<(), ConsumeError> {
    let check_original = || check_original(lock, OriginalLocation::Destination, record.original());
    if !record.effects().needs_store() {
        return Ok(check_original()?);
    }

    let destination = lock.canonical_folder();
    let stage = fresh_stage_path(lock, record.exchange_id())?;
    let present = disk::directory_present(destination)?;
    let empty = matches!(record.original(), Original::Empty { .. });
    if present && check_original().is_err() {
        // A successful publish moves the only stage into place. A second
        // candidate is not evidence that the earlier move succeeded.
        if disk::directory_present(&stage)? {
            return Err(ErrorKind::InvalidData.into());
        }
        inspect_applied(lock, destination, record, observer)?;
        return Ok(disk::sync_parent(destination, observer)?);
    }

    if empty && !present {
        // Removing the bound empty folder and publishing are separate disk
        // operations. Preserve the completed stage that bridges that gap.
        let stage_contents = Stage::complete(lock, &stage)?;
        inspect_applied(lock, &stage, record, observer)?;
        stage_contents.sync(observer)?;
    } else {
        if disk::directory_present(&stage)? {
            Stage::partial(lock, &stage)?.discard(observer)?;
        }
        build_stage(lock, &stage, record, durability, apply, observer)?;
        if empty {
            disk::observe(
                observer,
                disk::Operation::RemoveEmptyOriginal,
                destination,
                || {
                    check_original()?;
                    fs::remove_dir(destination)
                },
            )?;
        } else {
            check_original()?;
        }
    }
    Ok(disk::move_directory(&stage, destination, observer)?)
}

pub(super) fn fresh_stage_path(lock: &RestoreLock, exchange: &ExchangeId) -> io::Result<PathBuf> {
    let parent = lock
        .canonical_folder()
        .parent()
        .ok_or(ErrorKind::InvalidInput)?;
    let prefix = super::scratch::prefix("undo-stage", lock.canonical_folder());
    Ok(parent.join(format!("{prefix}{}", exchange.as_str())))
}

fn build_stage(
    lock: &RestoreLock,
    stage: &Path,
    record: &HandoffRecord,
    durability: Durability,
    apply: impl FnOnce(&Store, &UndoEffects, ApplyInputs<'_>) -> Result<ApplyOutcome, ConsumeError>,
    observer: &mut impl disk::Observe,
) -> Result<(), ConsumeError> {
    disk::observe(observer, disk::Operation::CreateUndoStage, stage, || {
        subc_os::create_private_directory_exclusive(stage)
    })?;
    Stage::partial(lock, stage)?;
    let path = stage.join(STORE_FILE);
    let store = Arc::new(open_store(&path, durability, observer)?);
    disk::observe_with(
        observer,
        disk::Operation::MigrateUndoStage,
        &path,
        // Even an empty store needs the run tables to check which runs
        // could still depend on a removed grant.
        || {
            run_cutover::Migration::new(store.clone(), stage.join(RUN_LOG), Arc::new(NoHooks))
                .run()
                .map_err(ConsumeError::from)
        },
        ConsumeError::store_io,
    )?;
    observer.worked();
    let outcome = disk::observe_with(
        observer,
        disk::Operation::ApplyUndoEffects,
        &path,
        || apply(&store, record.effects(), record.apply_inputs()),
        ConsumeError::store_io,
    )?;
    let store = Arc::try_unwrap(store).map_err(|_| ErrorKind::InvalidData)?;
    close_store(store, &path, observer)?;
    if outcome != ApplyOutcome::Applied {
        return Err(ErrorKind::InvalidData.into());
    }
    observer.worked();
    disk::observe_with(
        observer,
        disk::Operation::CheckpointUndoStage,
        &path,
        || {
            checkpoint(&path).map_err(|error| {
                if error.kind() == super::RestoreErrorKind::NoRoom {
                    ConsumeError::Store(StoreFault::Full)
                } else {
                    ErrorKind::InvalidData.into()
                }
            })
        },
        ConsumeError::store_io,
    )?;
    observer.worked();
    Ok(Stage::complete(lock, stage)?.sync(observer)?)
}

fn open_store(
    path: &Path,
    durability: Durability,
    observer: &mut impl disk::Observe,
) -> Result<Store, ConsumeError> {
    disk::observe_with(
        observer,
        disk::Operation::OpenInspection,
        path,
        || Store::open(path, durability).map_err(ConsumeError::from),
        ConsumeError::store_io,
    )
}

fn close_store(store: Store, path: &Path, observer: &mut impl disk::Observe) -> io::Result<()> {
    disk::observe(observer, disk::Operation::CloseInspection, path, || {
        drop(store);
        Ok(())
    })
}

fn inspect_applied(
    lock: &RestoreLock,
    folder: &Path,
    record: &HandoffRecord,
    observer: &mut impl disk::Observe,
) -> io::Result<()> {
    disk::observe(
        observer,
        disk::Operation::OpenInspection,
        &folder.join(STORE_FILE),
        || check_consume_applied(lock, folder, record.apply_inputs(), record.effects()),
    )
}
