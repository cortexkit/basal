use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::path::Path;

use basal_proto::util::hex;

use super::super::inventory::undo_bindings::CapturedOutgoing;
use super::super::stage::open_regular;
use super::super::undo_handoff::{
    CaptureWindow, DestinationDigest, FileIdentity, HandoffDigest, HandoffRecord, IntentDigest,
    Original, StepBinding,
};
use super::{disk, file_location, sync_record_temporary};
use crate::restore_lock::RestoreLock;

/// A checked pending record and the handle that pins its file identity until the retry is done.
pub(super) struct PendingHandoff<'lock> {
    lock: &'lock RestoreLock,
    file: File,
    record: HandoffRecord,
    digest: HandoffDigest,
}

impl PendingHandoff<'_> {
    pub(super) fn record(&self) -> &HandoffRecord {
        &self.record
    }

    pub(super) fn digest(&self) -> HandoffDigest {
        self.digest
    }

    /// Once the caller has checked the retry's layout and bindings, sync the existing name.
    pub(super) fn resync(&self, observer: &mut impl disk::Observe) -> io::Result<()> {
        (|| {
            let current = read_pending(self.lock)?;
            require(
                file_identity(&current.file)? == file_identity(&self.file)?
                    && current.digest == self.digest,
            )?;
            disk::sync_parent(&self.lock.pending_path()?, observer)
        })()
        .map_err(redact)
    }
}

/// Publish only after the caller rechecks the service step. An existing name is never replaced.
pub(super) fn publish_pending<'lock>(
    captured: CapturedOutgoing<'lock>,
    step: StepBinding<'_>,
    window: CaptureWindow,
    original: Original,
    observer: &mut impl disk::Observe,
) -> io::Result<PendingHandoff<'lock>> {
    (|| {
        let lock = captured.lock();
        lock.check_publication_leaf()?;
        require(!lock.handoff_present()?)?;
        let pending = lock.pending_path()?;
        let (run_id, intent) = (step.run_id, step.intent);
        let record = captured.into_handoff_record(step, window, original)?;
        let encoded = record.encode()?;
        write_new_pending(&pending, encoded.as_bytes(), observer)?;
        let published = reopen_pending(lock, run_id, intent)?;
        require(published.digest == encoded.digest())?;
        Ok(published)
    })()
    .map_err(redact)
}

/// Verify the file and step binding, even if the outgoing directory has already moved.
pub(super) fn reopen_pending<'lock>(
    lock: &'lock RestoreLock,
    run_id: &str,
    intent: IntentDigest,
) -> io::Result<PendingHandoff<'lock>> {
    (|| {
        let pending = read_pending(lock)?;
        pending.record.check_step(StepBinding {
            run_id,
            intent,
            destination: DestinationDigest::of_canonical_path(lock.canonical_folder()),
        })?;
        Ok(pending)
    })()
    .map_err(redact)
}

fn read_pending(lock: &RestoreLock) -> io::Result<PendingHandoff<'_>> {
    match fs::symlink_metadata(lock.ready_path()?) {
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error),
        Ok(_) => return Err(ErrorKind::InvalidData.into()),
    }
    let file = open_regular(&lock.pending_path()?, false)?;
    file_identity(&file)?;
    disk::check_private_record(&file)?;
    let (record, digest) = HandoffRecord::read(&file)?;
    Ok(PendingHandoff {
        lock,
        file,
        record,
        digest,
    })
}

fn file_identity(file: &File) -> io::Result<FileIdentity> {
    let (volume, links, index) = file_location(file)?;
    require(links == 1)?;
    Ok(FileIdentity { volume, index })
}

fn write_new_pending(
    pending: &Path,
    bytes: &[u8],
    observer: &mut impl disk::Observe,
) -> io::Result<()> {
    let parent = pending.parent().ok_or(ErrorKind::InvalidInput)?;
    for _ in 0..16 {
        // The fixed 15-byte name fits even at the lock's maximum leaf length.
        // Neither the .undo.pending nor the .undo.ready name uses this format.
        let mut nonce = [0; 6];
        getrandom::fill(&mut nonce).map_err(|_| ErrorKind::Other)?;
        let temporary = parent.join(format!(".u-{}", hex(&nonce)));
        let file = match disk::create_record(&temporary) {
            Ok(file) => file,
            Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        };
        sync_record_temporary(file, &temporary, bytes, observer)?;
        // On interruption, leave any temporary in place. A later publication
        // reserves a fresh file; only the exclusive rename can create pending.
        return disk::publish(&temporary, pending, observer);
    }
    Err(ErrorKind::AlreadyExists.into())
}

fn require(valid: bool) -> io::Result<()> {
    if valid {
        Ok(())
    } else {
        Err(ErrorKind::InvalidData.into())
    }
}

fn redact(error: io::Error) -> io::Error {
    error.kind().into()
}

#[path = "undo_pending_tests.rs"]
mod tests;
