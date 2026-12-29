use std::io::Read;

use super::super::stage::open_regular;
use super::*;

#[cfg(test)]
use super::super::inventory::undo_bindings::{
    AtPlace, OriginalLocation, bind_original, capture_outgoing, check_original, live_outgoing,
};
#[cfg(test)]
use super::super::undo_handoff::{
    CaptureWindow, DestinationDigest, ExchangeId, HandoffDigest, HandoffRecord, IntentDigest,
    Original, StepBinding,
};
#[cfg(test)]
use super::undo_pending::Sibling;
#[cfg(test)]
use basal_core::restore_at_rest::undo::CapturedUndoEffects;
#[cfg(test)]
use rusqlite::Connection;

const TAKEN_BACK: &str = "taken-back";
const UNDOING: &str = "undoing";
const UNDONE: &str = "undone";
#[cfg(test)]
const HANDOFF_PROOF_VERSION: u8 = 2;

/// The result of taking back a placement, including an exact repeat.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UndoOutcome {
    /// There was no directory move to undo.
    Nothing,
    /// The required moves were completed, preserving the replacement if moved.
    Undone,
}

/// Takes back a placement using only the locked Undo step and version 1 proofs.
pub async fn undo(locked: &LockedStep, call: &Call) -> Result<UndoOutcome, RestoreError> {
    undo_with(locked, call, &current_step).await
}

pub(super) async fn undo_with(
    locked: &LockedStep,
    call: &Call,
    read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
) -> Result<UndoOutcome, RestoreError> {
    undo_observed(locked, call, read, &mut disk::unobserved).await
}

pub(super) async fn undo_observed(
    locked: &LockedStep,
    call: &Call,
    read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
    observer: &mut impl disk::Observe,
) -> Result<UndoOutcome, RestoreError> {
    require_no_sibling(locked)?;
    match UndoExchange::read(locked, call)?
        .map(V1Undo::read)
        .transpose()?
    {
        Some(undo) => undo.finish(call, read, observer).await,
        None => Ok(UndoOutcome::Nothing),
    }
}

fn require_no_sibling(locked: &LockedStep) -> Result<(), RestoreError> {
    if matches!(locked.restore_lock().handoff_present(), Ok(false)) {
        Ok(())
    } else {
        Err(swap_unknown())
    }
}

#[cfg(test)]
#[derive(Clone, Copy)]
pub(super) enum ReplacementStart {
    ProvenNeverStarted,
    Started,
}

#[cfg(test)]
#[derive(Debug, Eq, PartialEq)]
pub(super) enum PrivateUndoOutcome {
    NoHandoff(UndoOutcome),
    Ready(HandoffBinding),
    AlreadyConsumed,
}

#[cfg(test)]
#[derive(Eq, PartialEq)]
pub(crate) struct HandoffBinding {
    pub(crate) exchange_id: ExchangeId,
    pub(crate) handoff_digest: HandoffDigest,
}

#[cfg(test)]
impl std::fmt::Debug for HandoffBinding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HandoffBinding")
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
pub(super) struct HandoffCapture<F> {
    pub(super) at_place: AtPlace,
    pub(super) window: CaptureWindow,
    pub(super) capture: F,
}

#[cfg(test)]
pub(super) async fn undo_private(
    locked: &LockedStep,
    call: &Call,
    start: ReplacementStart,
    handoff: HandoffCapture<impl FnOnce(&Connection) -> io::Result<CapturedUndoEffects>>,
    read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
    observer: &mut impl disk::Observe,
) -> Result<PrivateUndoOutcome, RestoreError> {
    let started = matches!(start, ReplacementStart::Started);
    if let Some(sibling) =
        undo_pending::sibling(locked.restore_lock()).map_err(|_| swap_unknown())?
    {
        if !started {
            return Err(swap_unknown());
        }
        locked
            .recheck_with(call, read)
            .await
            .map_err(|_| swap_unknown())?;
        return match sibling {
            Sibling::Pending => {
                let exchange = UndoExchange::read(locked, call)?.ok_or_else(swap_unknown)?;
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
    if started {
        if exchange.entries.undone
            && let Ok(done) = decode::<BoundUndone>(&read_proof(&exchange.undo.join(UNDONE))?)
        {
            // A completed command receipt is not authorization to open the store.
            exchange.check_completed(done.handoff_sha256)?;
            exchange.recheck(call, read).await?;
            require_no_sibling(locked)?;
            disk::sync_parent(&exchange.undo.join(UNDONE), observer).map_err(|_| swap_failed())?;
            return Ok(PrivateUndoOutcome::AlreadyConsumed);
        }
        if !exchange.entries.undoing {
            let origin = exchange
                .entries
                .starting_at(&exchange.intent, exchange.data)?;
            if origin.takes_replacement() {
                exchange
                    .finish_first_handoff(origin, handoff, call, read, observer)
                    .await?;
                return promote_handoff(locked, call, observer).map(PrivateUndoOutcome::Ready);
            }
        }
    }
    let undo = V1Undo::read(exchange)?;
    // A version 1 receipt cannot authorize switching to a handoff, even
    // if no directory has moved since that receipt was published.
    if undo.receipt.origin.takes_replacement() && started {
        return Err(swap_unknown());
    }
    undo.finish(call, read, observer)
        .await
        .map(PrivateUndoOutcome::NoHandoff)
}

/// Verify the completed exchange from disk and promote it while still holding the restore lock.
#[cfg(test)]
pub(crate) fn promote_handoff(
    locked: &LockedStep,
    call: &Call,
    observer: &mut impl disk::Observe,
) -> Result<HandoffBinding, RestoreError> {
    completed_handoff(locked, call, Sibling::Pending, observer)
}

#[cfg(test)]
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
    let progress = exchange.check_completed(opened.digest())?;
    exchange.check_bound_original(&progress, opened.record())?;
    match sibling {
        Sibling::Pending => {
            // The Undone rename may be visible even when its parent sync did not run.
            disk::sync_parent(&exchange.undo.join(UNDONE), observer).map_err(|_| swap_failed())?;
            opened.check_current().map_err(layout_error)?;
            let pending = lock.pending_path().map_err(layout_error)?;
            let ready = lock.ready_path().map_err(layout_error)?;
            disk::publish(&pending, &ready, observer).map_err(|_| swap_failed())?;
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
        if progress.take && origin == Origin::Installed {
            self.locked.check_undo_store()?;
        }
        Ok(progress)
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

    fn sync_move_parents(&self, observer: &mut impl disk::Observe) -> Result<(), RestoreError> {
        // An observed rename does not prove its parent syncs ran. Stabilize the
        // layout before using it, including an undoing receipt visible on retry.
        disk::sync_parent(&self.undo.join(INTENT), observer).map_err(|_| swap_failed())?;
        disk::sync_parent(self.data, observer).map_err(|_| swap_failed())
    }

    fn move_directories(
        &self,
        progress: Progress,
        observer: &mut impl disk::Observe,
    ) -> Result<(), RestoreError> {
        if progress.take {
            disk::move_directory(self.data, &self.undo.join(TAKEN_BACK), observer)
                .map_err(|_| swap_failed())?;
        }
        if progress.return_original {
            disk::move_directory(&self.undo.join(ORIGINAL), self.data, observer)
                .map_err(|_| swap_failed())?;
        }
        Ok(())
    }
}

#[cfg(test)]
impl UndoExchange<'_> {
    async fn finish_first_handoff(
        self,
        origin: Origin,
        handoff: HandoffCapture<impl FnOnce(&Connection) -> io::Result<CapturedUndoEffects>>,
        call: &Call,
        read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
        observer: &mut impl disk::Observe,
    ) -> Result<(), RestoreError> {
        let progress = self.check_layout(origin)?;
        let lock = self.locked.restore_lock();
        let original = bind_original(
            lock,
            OriginalLocation::Saved(self.undo),
            self.intent.original_present,
            handoff.at_place,
        )
        .map_err(layout_error)?;
        let captured = capture_outgoing(lock, self.undo, handoff.capture).map_err(layout_error)?;
        self.recheck(call, read).await?;

        let intent_sha256 = IntentDigest::of_bytes(&self.intent_bytes);
        let pending = undo_pending::publish_pending(
            captured,
            StepBinding {
                run_id: self.locked.checked_step().run_id(),
                intent: intent_sha256,
                destination: DestinationDigest::of_canonical_path(lock.canonical_folder()),
            },
            handoff.window,
            original,
            observer,
        )
        .map_err(layout_error)?;

        let receipt = BoundUndoing::new(origin, intent_sha256, pending.digest());
        let receipt_bytes = record_bytes(&receipt).map_err(|_| swap_failed())?;
        self.finish_handoff(progress, &receipt, &receipt_bytes, &pending, observer)
    }

    fn retry_handoff(&self, observer: &mut impl disk::Observe) -> Result<(), RestoreError> {
        let lock = self.locked.restore_lock();
        let intent = IntentDigest::of_bytes(&self.intent_bytes);
        let pending =
            undo_pending::reopen_pending(lock, self.locked.checked_step().run_id(), intent)
                .map_err(layout_error)?;
        let digest = pending.digest();
        let (receipt, receipt_bytes) = if self.entries.undoing {
            BoundUndoing::read(self.undo, intent, digest)?
        } else {
            let origin = self.entries.starting_at(&self.intent, self.data)?;
            if !origin.takes_replacement() {
                return Err(swap_unknown());
            }
            let receipt = BoundUndoing::new(origin, intent, digest);
            let bytes = record_bytes(&receipt).map_err(|_| swap_failed())?;
            (receipt, bytes)
        };
        let progress = self.check_layout(receipt.origin)?;
        let record = pending.record();
        self.check_bound_original(&progress, record)?;
        if progress.take {
            self.check_outgoing(record)?;
        }
        pending.resync(observer).map_err(layout_error)?;
        self.finish_handoff(progress, &receipt, &receipt_bytes, &pending, observer)
    }

    fn check_completed(&self, digest: HandoffDigest) -> Result<Progress, RestoreError> {
        if !self.entries.undoing || !self.entries.undone {
            return Err(swap_unknown());
        }
        let intent = IntentDigest::of_bytes(&self.intent_bytes);
        let (receipt, bytes) = BoundUndoing::read(self.undo, intent, digest)?;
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
        let original_present = !matches!(expected, Original::Absent {});
        if original_present != self.intent.original_present {
            return Err(swap_unknown());
        }
        let location = if progress.take || progress.return_original {
            OriginalLocation::Saved(self.undo)
        } else {
            OriginalLocation::Destination
        };
        check_original(self.locked.restore_lock(), location, expected).map_err(layout_error)
    }

    fn check_outgoing(&self, record: &HandoffRecord) -> Result<(), RestoreError> {
        let lock = self.locked.restore_lock();
        record
            .check_outgoing(&live_outgoing(lock).map_err(layout_error)?)
            .map_err(layout_error)
    }

    fn finish_handoff(
        &self,
        progress: Progress,
        receipt: &BoundUndoing,
        receipt_bytes: &[u8],
        pending: &undo_pending::OpenedHandoff<'_>,
        observer: &mut impl disk::Observe,
    ) -> Result<(), RestoreError> {
        let done = receipt.completion(receipt_bytes);
        let done_bytes = record_bytes(&done).map_err(|_| swap_failed())?;
        if !self.entries.undoing {
            publish_proof(self.undo, UNDOING, receipt_bytes, observer)?;
        }
        self.sync_move_parents(observer)?;
        if progress.take {
            // The fingerprint treats an empty write-ahead log like no log. A Moved
            // replacement must still match the exact staged pair, with no sidecars.
            if receipt.origin == Origin::Moved {
                self.intent.check_pair(self.data).map_err(layout_error)?;
            }
            self.check_outgoing(pending.record())?;
        }
        self.move_directories(progress, observer)?;
        check_original(
            self.locked.restore_lock(),
            OriginalLocation::Destination,
            pending.record().original(),
        )
        .map_err(layout_error)?;
        publish_proof(self.undo, UNDONE, &done_bytes, observer)
    }
}

struct V1Undo<'a> {
    exchange: UndoExchange<'a>,
    receipt: Undoing,
    receipt_bytes: Vec<u8>,
}

impl<'a> V1Undo<'a> {
    fn read(exchange: UndoExchange<'a>) -> Result<Self, RestoreError> {
        let intent_sha256 = format!("{:x}", Sha256::digest(&exchange.intent_bytes));
        let (receipt, receipt_bytes) = if exchange.entries.undoing {
            let bytes = read_proof(&exchange.undo.join(UNDOING))?;
            let receipt: Undoing = decode(&bytes)?;
            if receipt.version != RECORD_VERSION || receipt.intent_sha256 != intent_sha256 {
                return Err(swap_unknown());
            }
            (receipt, bytes)
        } else {
            let receipt = Undoing {
                version: RECORD_VERSION,
                origin: exchange
                    .entries
                    .starting_at(&exchange.intent, exchange.data)?,
                intent_sha256,
            };
            let bytes = record_bytes(&receipt).map_err(|_| swap_failed())?;
            (receipt, bytes)
        };
        Ok(Self {
            exchange,
            receipt,
            receipt_bytes,
        })
    }

    async fn finish(
        self,
        call: &Call,
        read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
        observer: &mut impl disk::Observe,
    ) -> Result<UndoOutcome, RestoreError> {
        let Self {
            exchange,
            receipt,
            receipt_bytes,
        } = self;
        let progress = exchange.check_layout(receipt.origin)?;
        let undo = exchange.undo;
        let done = Undone {
            version: RECORD_VERSION,
            intent_sha256: receipt.intent_sha256,
            undoing_sha256: format!("{:x}", Sha256::digest(&receipt_bytes)),
        };
        let outcome = receipt.origin.outcome();
        if exchange.entries.undone {
            let recorded: Undone = decode(&read_proof(&undo.join(UNDONE))?)?;
            if recorded != done {
                return Err(swap_unknown());
            }
            // The last publication may have stopped after rename but before sync.
            disk::sync_parent(&undo.join(UNDONE), observer).map_err(|_| swap_failed())?;
            return Ok(outcome);
        }

        let done_bytes = record_bytes(&done).map_err(|_| swap_failed())?;
        exchange.recheck(call, read).await?;
        if !exchange.entries.undoing {
            publish_proof(undo, UNDOING, &receipt_bytes, observer)?;
        }
        exchange.sync_move_parents(observer)?;
        exchange.move_directories(progress, observer)?;
        publish_proof(undo, UNDONE, &done_bytes, observer)?;
        Ok(outcome)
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
        if !disk::directory_present(undo).map_err(|_| swap_failed())? {
            return Err(swap_failed());
        }
        let mut entries = Self::default();
        for entry in fs::read_dir(undo).map_err(|_| swap_failed())? {
            let entry = entry.map_err(|_| swap_failed())?;
            let name = entry.file_name();
            let name = name.to_str().ok_or_else(swap_unknown)?;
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
                _ => return Err(swap_unknown()),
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
        let before = intent.original_present;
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
        let before = intent.original_present;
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
struct Undoing {
    version: u8,
    origin: Origin,
    intent_sha256: String,
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Undone {
    version: u8,
    intent_sha256: String,
    undoing_sha256: String,
}

#[cfg(test)]
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct BoundUndoing {
    version: u8,
    origin: Origin,
    intent_sha256: IntentDigest,
    handoff_sha256: HandoffDigest,
}

#[cfg(test)]
impl BoundUndoing {
    fn new(origin: Origin, intent_sha256: IntentDigest, handoff_sha256: HandoffDigest) -> Self {
        Self {
            version: HANDOFF_PROOF_VERSION,
            origin,
            intent_sha256,
            handoff_sha256,
        }
    }

    fn read(
        undo: &Path,
        intent: IntentDigest,
        handoff: HandoffDigest,
    ) -> Result<(Self, Vec<u8>), RestoreError> {
        let bytes = read_bound_proof(&undo.join(UNDOING))?;
        let proof: Self = decode(&bytes)?;
        if proof.version != HANDOFF_PROOF_VERSION
            || !proof.origin.takes_replacement()
            || proof.intent_sha256 != intent
            || proof.handoff_sha256 != handoff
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

#[cfg(test)]
#[derive(Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct BoundUndone {
    version: u8,
    intent_sha256: IntentDigest,
    undoing_sha256: String,
    handoff_sha256: HandoffDigest,
}

#[cfg(test)]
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
    let (_, links, _) = file_location(&file).map_err(|_| swap_failed())?;
    if links != 1 {
        return Err(swap_unknown());
    }
    Ok(file)
}

fn read_proof(path: &Path) -> Result<Vec<u8>, RestoreError> {
    read_proof_bytes(open_proof(path)?)
}

#[cfg(test)]
fn read_bound_proof(path: &Path) -> Result<Vec<u8>, RestoreError> {
    let file = open_proof(path)?;
    disk::check_private_record(&file).map_err(layout_error)?;
    read_proof_bytes(file)
}

fn read_proof_bytes(file: File) -> Result<Vec<u8>, RestoreError> {
    let mut bytes = Vec::new();
    file.take((RECORD_LIMIT + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| swap_failed())?;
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
) -> Result<(), RestoreError> {
    for attempt in 0..=u64::MAX {
        let (temporary, file) = match create_record_temporary(undo, name, attempt) {
            Ok(pair) => pair,
            // A failed prior publication can leave an exclusive temporary.
            // It is not a receipt and must not be rewritten or removed.
            Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
            Err(_) => return Err(swap_failed()),
        };
        sync_record_temporary(file, &temporary, bytes, observer).map_err(|_| swap_failed())?;
        return disk::publish(&temporary, &undo.join(name), observer).map_err(|_| swap_failed());
    }
    Err(swap_failed())
}

fn layout_error(error: io::Error) -> RestoreError {
    match error.kind() {
        ErrorKind::InvalidInput | ErrorKind::InvalidData | ErrorKind::NotFound => swap_unknown(),
        _ => swap_failed(),
    }
}
