use std::io::{self, ErrorKind};

use basal_core::restore_at_rest::undo::{ApplyInputs, ApplyOutcome, UndoEffects};
use basal_core::store::{Durability, RestoreHold, Store};

use crate::restore_lock::RestoreLock;

use super::super::inventory::undo_bindings::check_consume_original;
use super::undo_impl::HandoffBinding;
use super::{STORE_FILE, disk, undo_pending};

/// Apply with the independently supplied exchange binding and keep the lock
/// through the inspection close and durable retirement of the ready record.
pub(crate) fn consume_ready(
    lock: RestoreLock,
    expected: Option<&HandoffBinding>,
    durability: Durability,
    apply: impl FnOnce(&Store, &UndoEffects, ApplyInputs<'_>) -> io::Result<ApplyOutcome>,
    observer: &mut impl disk::Observe,
) -> io::Result<RestoreLock> {
    (|| {
        let expected = expected.ok_or(ErrorKind::InvalidData)?;
        let ready = undo_pending::reopen_ready(&lock)?;
        let record = ready.record();
        if record.exchange_id() != &expected.exchange_id
            || ready.digest() != expected.handoff_digest
        {
            return Err(ErrorKind::InvalidData.into());
        }
        let store_id = check_consume_original(&lock, record.original())?;
        let path = lock.canonical_folder().join(STORE_FILE);
        let store = disk::observe(observer, disk::Operation::OpenInspection, &path, || {
            Store::open(&path, durability).map_err(|_| ErrorKind::InvalidData.into())
        })?;
        if matches!(store.restore_hold(), RestoreHold::Invalid(_))
            || store.store_id() != store_id.as_str()
        {
            return Err(ErrorKind::InvalidData.into());
        }

        let applied = apply(&store, record.effects(), record.apply_inputs());
        disk::observe(observer, disk::Operation::CloseInspection, &path, || {
            drop(store);
            Ok(())
        })?;
        match applied? {
            ApplyOutcome::Applied | ApplyOutcome::AlreadyApplied => ready.retire_ready(observer),
        }
    })()
    .map_err(|error: io::Error| io::Error::from(error.kind()))?;
    Ok(lock)
}
