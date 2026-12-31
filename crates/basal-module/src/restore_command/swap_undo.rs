use std::io::Read;

use super::super::error::{ConsumeError, is_full};
use super::super::inventory::undo_bindings::{
    OriginalLocation, bind_original, capture_outgoing, check_original, check_original_snapshot,
    live_outgoing,
};
use super::super::stage::open_regular;
use super::super::undo_handoff::{
    CaptureWindow, DestinationDigest, ExchangeId, HandoffDigest, HandoffRecord, IntentDigest,
    Original, StepBinding,
};
use super::undo_pending::Sibling;
use super::*;
use basal_core::error::StoreFault;
use basal_core::restore_at_rest::undo::{self, CapturedUndoEffects};
use rusqlite::Connection;

const TAKEN_BACK: &str = "taken-back";
const UNDOING: &str = "undoing";
const UNDONE: &str = "undone";
const HANDOFF_PROOF_VERSION: u8 = 2;

/// The result of taking back a placement, including an exact repeat.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UndoOutcome {
    /// There was no directory move to undo.
    Nothing,
    /// The required moves were completed, preserving the replacement if moved.
    Undone,
}

pub(in super::super) async fn undo_observed(
    locked: &LockedStep,
    call: &Call,
    read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
    now: impl FnOnce() -> Result<i64, RestoreError>,
    observer: &mut impl disk::Observe,
) -> Result<UndoOutcome, RestoreError> {
    let run = locked.checked_step().run_id();
    match undo_private(
        locked,
        call,
        now,
        |conn, window| {
            undo::capture(conn, run, window.restored_at_ms, window.undone_at_ms).map_err(|error| {
                match ConsumeError::from(error) {
                    ConsumeError::Store(StoreFault::Full) => ErrorKind::StorageFull.into(),
                    _ => ErrorKind::InvalidData.into(),
                }
            })
        },
        read,
        observer,
    )
    .await?
    {
        PrivateUndoOutcome::NoHandoff(outcome) => Ok(outcome),
        PrivateUndoOutcome::AlreadyConsumed => Ok(UndoOutcome::Undone),
        PrivateUndoOutcome::Ready(binding) => {
            undo_consume::consume_ready(
                locked.restore_lock(),
                Some(&binding),
                disk::sqlite_durability(),
                |store, effects, inputs| {
                    #[cfg(test)]
                    apply_page_limit(store)?;
                    undo::apply(store, inputs, effects).map_err(ConsumeError::from)
                },
                observer,
            )
            .map_err(consume_error)?;
            Ok(UndoOutcome::Undone)
        }
    }
}

fn require_no_sibling(locked: &LockedStep) -> Result<(), RestoreError> {
    if matches!(locked.restore_lock().handoff_present(), Ok(false)) {
        Ok(())
    } else {
        Err(swap_unknown())
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum PrivateUndoOutcome {
    NoHandoff(UndoOutcome),
    Ready(HandoffBinding),
    AlreadyConsumed,
}

#[derive(Eq, PartialEq)]
pub(crate) struct HandoffBinding {
    pub(crate) exchange_id: ExchangeId,
    pub(crate) handoff_digest: HandoffDigest,
}

impl std::fmt::Debug for HandoffBinding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HandoffBinding")
            .finish_non_exhaustive()
    }
}

pub(super) async fn undo_private(
    locked: &LockedStep,
    call: &Call,
    now: impl FnOnce() -> Result<i64, RestoreError>,
    capture: impl FnOnce(&Connection, CaptureWindow) -> io::Result<CapturedUndoEffects>,
    read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
    observer: &mut impl disk::Observe,
) -> Result<PrivateUndoOutcome, RestoreError> {
    if let Some(sibling) = undo_pending::sibling(locked.restore_lock()).map_err(layout_error)? {
        locked
            .recheck_with(call, read)
            .await
            .map_err(|_| swap_unknown())?;
        return match sibling {
            Sibling::Pending => {
                let exchange = UndoExchange::read(locked, call)?.ok_or_else(swap_unknown)?;
                observer.worked();
                if !exchange.entries.undone {
                    exchange.retry_handoff(observer)?;
                }
                promote_handoff(locked, call, observer).map(PrivateUndoOutcome::Ready)
            }
            Sibling::Ready => completed_handoff(locked, call, Sibling::Ready, observer)
                .map(PrivateUndoOutcome::Ready),
        };
    }
    let Some(exchange) = UndoExchange::read(locked, call)? else {
        return Ok(PrivateUndoOutcome::NoHandoff(UndoOutcome::Nothing));
    };
    let (receipt, bytes) = exchange.read_or_start()?;
    observer.worked();
    if exchange.entries.undone {
        exchange.check_completed(receipt.handoff_sha256)?;
        if receipt.handoff_sha256.is_some() {
            // A completed command receipt is not authorization to open the store.
            exchange.recheck(call, read).await?;
            require_no_sibling(locked)?;
            disk::sync_parent(locked.restore_lock().canonical_folder(), observer)
                .map_err(undo_disk)?;
            return Ok(PrivateUndoOutcome::AlreadyConsumed);
        }
        disk::sync_parent(&exchange.undo.join(UNDONE), observer).map_err(undo_disk)?;
        return Ok(PrivateUndoOutcome::NoHandoff(receipt.origin.outcome()));
    }
    if receipt.origin.takes_replacement() {
        if exchange.entries.undoing {
            return Err(swap_unknown());
        }
        exchange
            .finish_first_handoff(receipt.origin, now()?, capture, call, read, observer)
            .await?;
        return promote_handoff(locked, call, observer).map(PrivateUndoOutcome::Ready);
    }
    let progress = exchange.check_layout(receipt.origin)?;
    if progress.return_original {
        exchange.bind_saved_original()?;
    }
    exchange.recheck(call, read).await?;
    exchange.finish(progress, &receipt, &bytes, None, observer)?;
    Ok(PrivateUndoOutcome::NoHandoff(receipt.origin.outcome()))
}

/// Verify the completed exchange from disk and promote it while still holding the restore lock.
pub(crate) fn promote_handoff(
    locked: &LockedStep,
    call: &Call,
    observer: &mut impl disk::Observe,
) -> Result<HandoffBinding, RestoreError> {
    completed_handoff(locked, call, Sibling::Pending, observer)
}

fn completed_handoff(
    locked: &LockedStep,
    call: &Call,
    sibling: Sibling,
    observer: &mut impl disk::Observe,
) -> Result<HandoffBinding, RestoreError> {
    let lock = locked.restore_lock();
    let exchange = UndoExchange::read(locked, call)?.ok_or_else(swap_unknown)?;
    let opened = undo_pending::reopen(
        lock,
        sibling,
        locked.checked_step().run_id(),
        IntentDigest::of_bytes(&exchange.intent_bytes),
    )
    .map_err(layout_error)?;
    let progress = exchange.check_completed(Some(opened.digest()))?;
    observer.worked();
    match sibling {
        Sibling::Pending => {
            exchange.check_bound_original(&progress, opened.record())?;
            // The Undone rename may be visible even when its parent sync did not run.
            disk::sync_parent(&exchange.undo.join(UNDONE), observer).map_err(undo_disk)?;
            opened.check_current().map_err(layout_error)?;
            let pending = lock.pending_path().map_err(layout_error)?;
            let ready = lock.ready_path().map_err(layout_error)?;
            disk::publish(&pending, &ready, observer).map_err(undo_disk)?;
            observer.worked();
        }
        Sibling::Ready => opened.resync(observer).map_err(layout_error)?,
    }
    Ok(HandoffBinding {
        exchange_id: opened.record().exchange_id().clone(),
        handoff_digest: opened.digest(),
    })
}

struct UndoExchange<'a> {
    locked: &'a LockedStep,
    undo: &'a Path,
    data: &'a Path,
    entries: Entries,
    intent: Intent,
    intent_bytes: Vec<u8>,
}

impl<'a> UndoExchange<'a> {
    fn read(locked: &'a LockedStep, call: &Call) -> Result<Option<Self>, RestoreError> {
        let step = locked.checked_step();
        let undo = step.undo_folder().ok_or_else(swap_unknown)?;
        if step.phase() != Phase::Undo
            || call.run.as_deref() != Some(step.run_id())
            || call.undo_folder().map(Path::as_os_str) != Some(undo.as_os_str())
        {
            return Err(swap_unknown());
        }

        let entries = Entries::read(undo)?;
        if !entries.intent {
            return if entries == Entries::default() {
                Ok(None)
            } else {
                Err(swap_unknown())
            };
        }

        let data = step.data_folder();
        let bytes = read_proof(&undo.join(INTENT))?;
        let intent: Intent = decode(&bytes)?;
        intent.check_binding(step, &bytes)?;
        if entries.installed {
            let intent_sha256 = format!("{:x}", Sha256::digest(&bytes));
            let installed: Installed = decode(&read_proof(&undo.join(INSTALLED))?)?;
            if installed.version != RECORD_VERSION || installed.intent_sha256 != intent_sha256 {
                return Err(swap_unknown());
            }
        }

        Ok(Some(Self {
            locked,
            undo,
            data,
            entries,
            intent,
            intent_bytes: bytes,
        }))
    }

    fn check_layout(&self, origin: Origin) -> Result<Progress, RestoreError> {
        let progress = origin.progress(&self.intent, self.entries, self.data)?;
        if self.entries.ready {
            self.intent
                .check_pair(&self.undo.join(READY))
                .map_err(layout_error)?;
        }
        if progress.take && origin == Origin::Moved {
            // Without installed, only the exact staged pair may be taken back.
            // A completed install may have gained new data.
            self.intent.check_pair(self.data).map_err(layout_error)?;
        }
        Ok(progress)
    }

    fn read_or_start(&self) -> Result<(BoundUndoing, Vec<u8>), RestoreError> {
        let intent = IntentDigest::of_bytes(&self.intent_bytes);
        if self.entries.undoing {
            return BoundUndoing::read(self.undo, intent);
        }
        let origin = self.entries.starting_at(&self.intent, self.data)?;
        let receipt = BoundUndoing::new(origin, intent, None);
        let bytes = record_bytes(&receipt).map_err(|_| swap_failed())?;
        Ok((receipt, bytes))
    }

    async fn recheck(
        &self,
        call: &Call,
        read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
    ) -> Result<(), RestoreError> {
        self.locked
            .recheck_with(call, read)
            .await
            .map_err(|_| swap_unknown())
    }

    fn sync_move_parents(&self, observer: &mut impl disk::Observe) -> io::Result<()> {
        // An observed rename does not prove its parent syncs ran. Stabilize the
        // layout before using it, including an undoing receipt visible on retry.
        disk::sync_parent(&self.undo.join(INTENT), observer)?;
        disk::sync_parent(self.data, observer)
    }

    fn move_directories(
        &self,
        progress: Progress,
        observer: &mut impl disk::Observe,
    ) -> Result<(), RestoreError> {
        if progress.take {
            let taken_back = self.undo.join(TAKEN_BACK);
            disk::move_directory(self.data, &taken_back, observer).map_err(undo_disk)?;
            observer.worked();
        }
        if progress.return_original {
            disk::move_directory(&self.undo.join(ORIGINAL), self.data, observer)
                .map_err(undo_disk)?;
            observer.worked();
        }
        Ok(())
    }
}

impl UndoExchange<'_> {
    fn bind_saved_original(&self) -> Result<Original, RestoreError> {
        bind_original(
            self.locked.restore_lock(),
            OriginalLocation::Saved(self.undo),
            self.intent.original,
        )
        .map_err(saved_original_error)
    }

    async fn finish_first_handoff(
        self,
        origin: Origin,
        undone_at_ms: i64,
        capture: impl FnOnce(&Connection, CaptureWindow) -> io::Result<CapturedUndoEffects>,
        call: &Call,
        read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
        observer: &mut impl disk::Observe,
    ) -> Result<(), RestoreError> {
        let progress = self.check_layout(origin)?;
        let lock = self.locked.restore_lock();
        let original = self.bind_saved_original()?;
        observer.worked();
        let restored_at_ms = self.intent.restored_at_ms;
        let window = CaptureWindow {
            restored_at_ms,
            undone_at_ms,
        };
        let captured = capture_outgoing(lock, self.undo, |conn| {
            capture(
                conn,
                CaptureWindow {
                    restored_at_ms,
                    undone_at_ms,
                },
            )
        })?;
        observer.worked();
        self.recheck(call, read).await?;

        let intent_sha256 = IntentDigest::of_bytes(&self.intent_bytes);
        let pending = undo_pending::publish_pending(
            captured,
            StepBinding {
                run_id: self.locked.checked_step().run_id(),
                intent: intent_sha256,
                destination: DestinationDigest::of_canonical_path(lock.canonical_folder()),
            },
            window,
            original,
            observer,
        )
        .map_err(layout_error)?;
        observer.worked();

        let receipt = BoundUndoing::new(origin, intent_sha256, Some(pending.digest()));
        let receipt_bytes = record_bytes(&receipt).map_err(|_| swap_failed())?;
        self.finish(progress, &receipt, &receipt_bytes, Some(&pending), observer)
    }

    fn retry_handoff(&self, observer: &mut impl disk::Observe) -> Result<(), RestoreError> {
        let lock = self.locked.restore_lock();
        let intent = IntentDigest::of_bytes(&self.intent_bytes);
        let pending =
            undo_pending::reopen_pending(lock, self.locked.checked_step().run_id(), intent)
                .map_err(layout_error)?;
        let digest = pending.digest();
        let (receipt, receipt_bytes) = if self.entries.undoing {
            let (receipt, bytes) = BoundUndoing::read(self.undo, intent)?;
            if receipt.handoff_sha256 != Some(digest) {
                return Err(swap_unknown());
            }
            (receipt, bytes)
        } else {
            let origin = self.entries.starting_at(&self.intent, self.data)?;
            if !origin.takes_replacement() {
                return Err(swap_unknown());
            }
            let receipt = BoundUndoing::new(origin, intent, Some(digest));
            let bytes = record_bytes(&receipt).map_err(|_| swap_failed())?;
            (receipt, bytes)
        };
        let progress = self.check_layout(receipt.origin)?;
        let record = pending.record();
        self.check_bound_original(&progress, record)?;
        observer.worked();
        if progress.take {
            self.check_outgoing(record)?;
            observer.worked();
        }
        pending.resync(observer).map_err(layout_error)?;
        self.finish(progress, &receipt, &receipt_bytes, Some(&pending), observer)
    }

    fn check_completed(&self, digest: Option<HandoffDigest>) -> Result<Progress, RestoreError> {
        if !self.entries.undoing || !self.entries.undone {
            return Err(swap_unknown());
        }
        let intent = IntentDigest::of_bytes(&self.intent_bytes);
        let (receipt, bytes) = BoundUndoing::read(self.undo, intent)?;
        if receipt.handoff_sha256 != digest {
            return Err(swap_unknown());
        }
        receipt.completion(&bytes).verify(self.undo)?;
        // With Undone present, progress checks the Undo tree but not the destination.
        // An already-consumed repeat must not inspect whatever is now at the destination.
        receipt
            .origin
            .progress(&self.intent, self.entries, self.data)
    }

    fn check_bound_original(
        &self,
        progress: &Progress,
        record: &HandoffRecord,
    ) -> Result<(), RestoreError> {
        let expected = record.original();
        let at_place = match expected {
            Original::Absent {} => AtPlace::Absent,
            Original::Empty { .. } => AtPlace::Empty,
            Original::Database { .. } => AtPlace::Database,
        };
        if at_place != self.intent.original {
            return Err(swap_unknown());
        }
        let location = if progress.take || progress.return_original {
            OriginalLocation::Saved(self.undo)
        } else {
            OriginalLocation::Destination
        };
        let lock = self.locked.restore_lock();
        if progress.take && progress.return_original {
            // The first check may predate the interruption. Do not remove the
            // present database until the saved one passes again.
            check_original_snapshot(lock, location, expected, true).map_err(saved_original_error)
        } else {
            check_original(lock, location, expected).map_err(layout_error)
        }
    }

    fn check_outgoing(&self, record: &HandoffRecord) -> Result<(), RestoreError> {
        let lock = self.locked.restore_lock();
        record
            .check_outgoing(&live_outgoing(lock).map_err(layout_error)?)
            .map_err(layout_error)
    }

    fn finish(
        &self,
        progress: Progress,
        receipt: &BoundUndoing,
        receipt_bytes: &[u8],
        pending: Option<&undo_pending::OpenedHandoff<'_>>,
        observer: &mut impl disk::Observe,
    ) -> Result<(), RestoreError> {
        let done = receipt.completion(receipt_bytes);
        let done_bytes = record_bytes(&done).map_err(|_| swap_failed())?;
        if !self.entries.undoing {
            publish_proof(self.undo, UNDOING, receipt_bytes, observer).map_err(undo_disk)?;
            observer.worked();
        }
        self.sync_move_parents(observer).map_err(undo_disk)?;
        if let Some(pending) = pending.filter(|_| progress.take) {
            // The fingerprint treats an empty write-ahead log like no log. A Moved
            // replacement must still match the exact staged pair, with no sidecars.
            if receipt.origin == Origin::Moved {
                self.intent.check_pair(self.data).map_err(layout_error)?;
            }
            self.check_outgoing(pending.record())?;
            observer.worked();
        }
        self.move_directories(progress, observer)?;
        if let Some(pending) = pending {
            check_original(
                self.locked.restore_lock(),
                OriginalLocation::Destination,
                pending.record().original(),
            )
            .map_err(layout_error)?;
        }
        publish_proof(self.undo, UNDONE, &done_bytes, observer).map_err(undo_disk)?;
        observer.worked();
        Ok(())
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct Entries {
    intent: bool,
    ready: bool,
    original: bool,
    installed: bool,
    undoing: bool,
    undone: bool,
    taken_back: bool,
}

impl Entries {
    fn read(undo: &Path) -> Result<Self, RestoreError> {
        if !disk::directory_present(undo).map_err(undo_disk)? {
            return Err(swap_failed());
        }
        let mut entries = Self::default();
        for entry in fs::read_dir(undo).map_err(undo_disk)? {
            let entry = entry.map_err(undo_disk)?;
            let name = entry.file_name();
            let name = name.to_str().unwrap_or_default();
            let flag = match name {
                INTENT => &mut entries.intent,
                READY => &mut entries.ready,
                ORIGINAL => &mut entries.original,
                INSTALLED => &mut entries.installed,
                UNDOING => &mut entries.undoing,
                UNDONE => &mut entries.undone,
                TAKEN_BACK => &mut entries.taken_back,
                _ if is_marker_temporary(name) => {
                    let file = open_proof(&entry.path())?;
                    disk::check_private_record(&file).map_err(layout_error)?;
                    continue;
                }
                _ => {
                    let meta = fs::symlink_metadata(entry.path()).map_err(layout_error)?;
                    let kind = if is_link_or_reparse(&meta) {
                        RestoreErrorKind::UnknownUndoLink
                    } else if meta.is_dir() {
                        RestoreErrorKind::UnknownUndoDirectory
                    } else if meta.is_file() {
                        continue;
                    } else {
                        RestoreErrorKind::UnknownUndoSpecialFile
                    };
                    return Err(RestoreError::new(kind));
                }
            };
            if matches!(name, READY | ORIGINAL | TAKEN_BACK)
                && !disk::directory_present(&entry.path()).map_err(layout_error)?
            {
                return Err(swap_unknown());
            }
            *flag = true;
        }
        Ok(entries)
    }

    fn starting_at(self, intent: &Intent, data: &Path) -> Result<Origin, RestoreError> {
        if self.taken_back || self.undone {
            return Err(swap_unknown());
        }
        let present = disk::directory_present(data).map_err(layout_error)?;
        let before = intent.original.present();
        match (self.ready, self.original, self.installed, present) {
            (false, false, false, present) if present == before => Ok(Origin::Intent),
            (true, false, false, present) if present == before => Ok(Origin::Ready),
            (true, true, false, false) if before => Ok(Origin::Saved),
            (false, original, false, true) if original == before => Ok(Origin::Moved),
            (false, original, true, true) if original == before => Ok(Origin::Installed),
            _ => Err(swap_unknown()),
        }
    }
}

// The starting layout determines which transitions may be inferred later.
// For example, a missing original means progress only for a receipt that
// started with an original to return.
#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Origin {
    Intent,
    Ready,
    Saved,
    Moved,
    Installed,
}

struct Progress {
    take: bool,
    return_original: bool,
}

impl Origin {
    fn takes_replacement(self) -> bool {
        matches!(self, Self::Moved | Self::Installed)
    }

    fn outcome(self) -> UndoOutcome {
        match self {
            Self::Intent | Self::Ready => UndoOutcome::Nothing,
            Self::Saved | Self::Moved | Self::Installed => UndoOutcome::Undone,
        }
    }

    fn progress(
        self,
        intent: &Intent,
        entries: Entries,
        data: &Path,
    ) -> Result<Progress, RestoreError> {
        let before = intent.original.present();
        let must_take = self.takes_replacement();
        let must_return = before && self.outcome() == UndoOutcome::Undone;
        if (self == Self::Saved && !before)
            || entries.ready != matches!(self, Self::Ready | Self::Saved)
            || entries.installed != (self == Self::Installed)
            || (entries.taken_back && !must_take)
            || (entries.original && !must_return)
        {
            return Err(swap_unknown());
        }

        let take = must_take && !entries.taken_back;
        let return_original = must_return && entries.original;
        // A two-move undo cannot return the original before taking back the
        // destination directory.
        if take && must_return && !return_original {
            return Err(swap_unknown());
        }
        if entries.undone {
            if take || return_original {
                return Err(swap_unknown());
            }
            // After completion, the destination belongs to ordinary startup again.
        } else {
            let expected_data = take || (!return_original && before);
            if disk::directory_present(data).map_err(layout_error)? != expected_data {
                return Err(swap_unknown());
            }
        }
        Ok(Progress {
            take,
            return_original,
        })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct BoundUndoing {
    version: u8,
    origin: Origin,
    intent_sha256: IntentDigest,
    #[serde(skip_serializing_if = "Option::is_none")]
    handoff_sha256: Option<HandoffDigest>,
}

impl BoundUndoing {
    fn new(
        origin: Origin,
        intent_sha256: IntentDigest,
        handoff_sha256: Option<HandoffDigest>,
    ) -> Self {
        Self {
            version: HANDOFF_PROOF_VERSION,
            origin,
            intent_sha256,
            handoff_sha256,
        }
    }

    fn read(undo: &Path, intent: IntentDigest) -> Result<(Self, Vec<u8>), RestoreError> {
        let bytes = read_bound_proof(&undo.join(UNDOING))?;
        let proof: Self = decode(&bytes)?;
        if proof.version != HANDOFF_PROOF_VERSION
            || proof.origin.takes_replacement() != proof.handoff_sha256.is_some()
            || proof.intent_sha256 != intent
        {
            return Err(swap_unknown());
        }
        Ok((proof, bytes))
    }

    fn completion(&self, bytes: &[u8]) -> BoundUndone {
        BoundUndone {
            version: HANDOFF_PROOF_VERSION,
            intent_sha256: self.intent_sha256,
            undoing_sha256: format!("{:x}", Sha256::digest(bytes)),
            handoff_sha256: self.handoff_sha256,
        }
    }
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct BoundUndone {
    version: u8,
    intent_sha256: IntentDigest,
    undoing_sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    handoff_sha256: Option<HandoffDigest>,
}

impl BoundUndone {
    fn verify(&self, undo: &Path) -> Result<(), RestoreError> {
        let recorded: Self = decode(&read_bound_proof(&undo.join(UNDONE))?)?;
        if &recorded != self {
            return Err(swap_unknown());
        }
        Ok(())
    }
}

impl Intent {
    fn check_binding(&self, step: &CheckedStep, bytes: &[u8]) -> Result<(), RestoreError> {
        if self.version != RECORD_VERSION
            || self.restored_at_ms < 0
            || self.run != run_identity(step)
            || self.plan_sha256 != step.plan_sha256()
            || Some(self.confirmed_at_ms) != step.confirmed_at_ms()
            || self.this_computer != step.this_computer()
            || self.destination != path_identity(step.data_folder())
            || step
                .undo_folder()
                .is_none_or(|undo| self.undo != path_identity(undo))
            || step
                .handoff_folder()
                .is_some_and(|handoff| self.handoff != path_identity(handoff))
            || step
                .document_sha256()
                .is_some_and(|sha256| self.document_sha256 != sha256)
            || [
                &self.handoff,
                &self.document_sha256,
                &self.store_sha256,
                &self.writer_lease_sha256,
            ]
            .into_iter()
            .any(|hash| !is_digest(hash))
        {
            return Err(swap_unknown());
        }
        // Counts is shared with the public answer, whose parser accepts extra
        // fields. On disk, accept exactly the fields of the typed counts.
        let wire: serde_json::Value = decode(bytes)?;
        let counts = serde_json::to_value(&self.counts).map_err(|_| swap_unknown())?;
        if wire.get("counts") != Some(&counts) {
            return Err(swap_unknown());
        }
        Ok(())
    }
}

fn is_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn is_marker_temporary(name: &str) -> bool {
    let Some(stem) = name
        .strip_prefix('.')
        .and_then(|name| name.strip_suffix(".tmp"))
    else {
        return false;
    };
    [INTENT, INSTALLED, UNDOING, UNDONE]
        .into_iter()
        .any(|marker| {
            stem == marker
                || stem
                    .strip_prefix(marker)
                    .and_then(|suffix| suffix.strip_prefix('.'))
                    .is_some_and(|suffix| {
                        suffix
                            .as_bytes()
                            .first()
                            .is_some_and(|byte| matches!(byte, b'1'..=b'9'))
                            && suffix.bytes().all(|byte| byte.is_ascii_digit())
                            && suffix.parse::<u64>().is_ok()
                    })
        })
}

fn open_proof(path: &Path) -> Result<File, RestoreError> {
    let file = open_regular(path, false).map_err(layout_error)?;
    let (_, links, _) = file_location(&file).map_err(undo_disk)?;
    if links != 1 {
        return Err(swap_unknown());
    }
    Ok(file)
}

fn read_proof(path: &Path) -> Result<Vec<u8>, RestoreError> {
    read_proof_bytes(open_proof(path)?)
}

fn read_bound_proof(path: &Path) -> Result<Vec<u8>, RestoreError> {
    let file = open_proof(path)?;
    disk::check_private_record(&file).map_err(layout_error)?;
    read_proof_bytes(file)
}

fn read_proof_bytes(file: File) -> Result<Vec<u8>, RestoreError> {
    let mut bytes = Vec::new();
    file.take((RECORD_LIMIT + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(undo_disk)?;
    if bytes.len() > RECORD_LIMIT {
        return Err(swap_unknown());
    }
    Ok(bytes)
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, RestoreError> {
    // Serde structs also accept positional arrays. Proofs require named fields.
    if bytes.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
        return Err(swap_unknown());
    }
    serde_json::from_slice(bytes).map_err(|_| swap_unknown())
}

fn publish_proof(
    undo: &Path,
    name: &str,
    bytes: &[u8],
    observer: &mut impl disk::Observe,
) -> io::Result<()> {
    for attempt in 0..=u64::MAX {
        let (temporary, file) = match create_record_temporary(undo, name, attempt) {
            Ok(pair) => pair,
            // A failed prior publication can leave an exclusive temporary.
            // It is not a receipt and must not be rewritten or removed.
            Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        };
        sync_record_temporary(file, &temporary, bytes, observer)?;
        return disk::publish(&temporary, &undo.join(name), observer);
    }
    Err(ErrorKind::AlreadyExists.into())
}

fn layout_error(error: io::Error) -> RestoreError {
    match error.kind() {
        ErrorKind::InvalidInput | ErrorKind::InvalidData | ErrorKind::NotFound => swap_unknown(),
        _ => undo_disk(error),
    }
}

fn saved_original_error(error: ConsumeError) -> RestoreError {
    match error {
        ConsumeError::Store(StoreFault::Damaged) => {
            RestoreError::new(RestoreErrorKind::EarlierDataDamaged)
        }
        ConsumeError::Store(StoreFault::Full) => RestoreError::no_room(None),
        ConsumeError::Io(kind) => layout_error(kind.into()),
        ConsumeError::Store(_) => swap_unknown(),
    }
}

fn undo_disk(error: io::Error) -> RestoreError {
    if is_full(error.kind()) {
        RestoreError::no_room(None)
    } else {
        swap_failed()
    }
}

fn consume_error(error: ConsumeError) -> RestoreError {
    match error {
        ConsumeError::Store(kind) => RestoreError::new(RestoreErrorKind::UndoStore(kind)),
        ConsumeError::Io(kind) => undo_disk(kind.into()),
    }
}

#[cfg(test)]
thread_local! {
    static LIMIT_UNDO_PAGES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(super) fn limit_next_undo_write() {
    LIMIT_UNDO_PAGES.set(true);
}

#[cfg(test)]
fn apply_page_limit(store: &basal_core::Store) -> basal_core::Result<()> {
    if LIMIT_UNDO_PAGES.replace(false) {
        // SQLite's page limit is per connection, so set it on the Undo writer.
        store.read(|conn| {
            let pages = conn.pragma_query_value(None, "page_count", |row| row.get::<_, i64>(0))?;
            conn.pragma_update(None, "max_page_count", pages)?;
            Ok(())
        })?;
    }
    Ok(())
}
