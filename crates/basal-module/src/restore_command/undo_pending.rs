use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use basal_proto::util::hex;

use super::super::inventory::undo_bindings::CapturedOutgoing;
use super::super::stage::open_regular;
use super::super::undo_handoff::{
    CaptureWindow, DestinationDigest, FileIdentity, HandoffDigest, HandoffRecord, IntentDigest,
    Original, StepBinding,
};
use super::{disk, file_location, sync_record_temporary};
use crate::restore_lock::RestoreLock;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Sibling {
    Pending,
    Ready,
}

impl Sibling {
    fn path(self, lock: &RestoreLock) -> io::Result<PathBuf> {
        match self {
            Self::Pending => lock.pending_path(),
            Self::Ready => lock.ready_path(),
        }
    }

    fn other(self) -> Self {
        match self {
            Self::Pending => Self::Ready,
            Self::Ready => Self::Pending,
        }
    }
}

/// A checked sibling record and the handle that pins its file identity until the retry is done.
pub(super) struct OpenedHandoff<'lock> {
    lock: &'lock RestoreLock,
    sibling: Sibling,
    file: File,
    record: HandoffRecord,
    digest: HandoffDigest,
}

impl OpenedHandoff<'_> {
    pub(super) fn record(&self) -> &HandoffRecord {
        &self.record
    }

    pub(super) fn digest(&self) -> HandoffDigest {
        self.digest
    }

    /// Once the caller has checked the retry's layout and bindings, sync the existing name.
    pub(super) fn resync(&self, observer: &mut impl disk::Observe) -> io::Result<()> {
        (|| {
            self.check_current()?;
            disk::sync_parent(&self.sibling.path(self.lock)?, observer)
        })()
        .map_err(redact)
    }

    pub(super) fn check_current(&self) -> io::Result<()> {
        (|| {
            let current = read_sibling(self.lock, self.sibling)?;
            require(
                file_identity(&current.file)? == file_identity(&self.file)?
                    && current.digest == self.digest,
            )
        })()
        .map_err(redact)
    }

    pub(super) fn retire_ready(&self, observer: &mut impl disk::Observe) -> io::Result<()> {
        (|| {
            require(self.sibling == Sibling::Ready)?;
            let ready = self.lock.ready_path()?;
            let parent = ready.parent().ok_or(ErrorKind::InvalidInput)?;
            let mut nonce = [0; 6];
            getrandom::fill(&mut nonce).map_err(|_| ErrorKind::Other)?;
            // The fixed 15-byte name fits even beside the shortest possible lock name.
            let retired = parent.join(format!(".r-{}", hex(&nonce)));

            self.check_current()?;
            disk::publish(&ready, &retired, observer)?;
            // The exclusive move and its parent sync retire the record. A leftover
            // at the retired name is neither proof of application nor a startup block.
            let _ = disk::observe(observer, disk::Operation::RemoveRetired, &retired, || {
                fs::remove_file(&retired)
            });
            Ok(())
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
) -> io::Result<OpenedHandoff<'lock>> {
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
) -> io::Result<OpenedHandoff<'lock>> {
    reopen(lock, Sibling::Pending, run_id, intent)
}

pub(super) fn reopen<'lock>(
    lock: &'lock RestoreLock,
    sibling: Sibling,
    run_id: &str,
    intent: IntentDigest,
) -> io::Result<OpenedHandoff<'lock>> {
    (|| {
        let opened = read_sibling(lock, sibling)?;
        opened.record.check_step(StepBinding {
            run_id,
            intent,
            destination: DestinationDigest::of_canonical_path(lock.canonical_folder()),
        })?;
        Ok(opened)
    })()
    .map_err(redact)
}

pub(super) fn reopen_ready(lock: &RestoreLock) -> io::Result<OpenedHandoff<'_>> {
    (|| {
        let opened = read_sibling(lock, Sibling::Ready)?;
        opened
            .record
            .check_destination(DestinationDigest::of_canonical_path(
                lock.canonical_folder(),
            ))?;
        Ok(opened)
    })()
    .map_err(redact)
}

pub(super) fn sibling(lock: &RestoreLock) -> io::Result<Option<Sibling>> {
    match (
        present(lock, Sibling::Pending),
        present(lock, Sibling::Ready),
    ) {
        (Ok(false), Ok(false)) => Ok(None),
        (Ok(true), Ok(false)) => Ok(Some(Sibling::Pending)),
        (Ok(false), Ok(true)) => Ok(Some(Sibling::Ready)),
        _ => Err(ErrorKind::InvalidData.into()),
    }
}

fn present(lock: &RestoreLock, sibling: Sibling) -> io::Result<bool> {
    match fs::symlink_metadata(sibling.path(lock)?) {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
        Ok(_) => Ok(true),
    }
}

fn read_sibling(lock: &RestoreLock, sibling: Sibling) -> io::Result<OpenedHandoff<'_>> {
    require(!present(lock, sibling.other())?)?;
    let file = open_regular(&sibling.path(lock)?, false)?;
    file_identity(&file)?;
    disk::check_private_record(&file)?;
    let (record, digest) = HandoffRecord::read(&file)?;
    Ok(OpenedHandoff {
        lock,
        sibling,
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
        let result = sync_record_temporary(file, &temporary, bytes, observer)
            .and_then(|()| disk::publish(&temporary, pending, observer));
        if result
            .as_ref()
            .is_err_and(|error| error.kind() == ErrorKind::StorageFull)
        {
            // A full disk is a refusal, not an interruption. Drop the temporary
            // if it still has that name; never clear a published pending record.
            let _ = fs::remove_file(&temporary);
        }
        return result;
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

#[cfg(test)]
#[path = "undo_pending_tests.rs"]
mod tests;
