use std::io::Read;

use super::super::stage::open_regular;
use super::*;

const TAKEN_BACK: &str = "taken-back";
const UNDOING: &str = "undoing";
const UNDONE: &str = "undone";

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
    match V1Undo::read(locked, call)? {
        Some(undo) => undo.finish(call, read, observer).await,
        None => Ok(UndoOutcome::Nothing),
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
    HandoffRequired,
}

#[cfg(test)]
pub(super) async fn undo_private(
    locked: &LockedStep,
    call: &Call,
    start: ReplacementStart,
    read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
    observer: &mut impl disk::Observe,
) -> Result<PrivateUndoOutcome, RestoreError> {
    let Some(undo) = V1Undo::read(locked, call)? else {
        return Ok(PrivateUndoOutcome::NoHandoff(UndoOutcome::Nothing));
    };
    if undo.receipt.origin.takes_replacement() && matches!(start, ReplacementStart::Started) {
        // A version 1 receipt cannot authorize switching to a handoff, even
        // if no directory has moved since that receipt was published.
        if undo.entries.undoing || undo.entries.undone {
            return Err(swap_unknown());
        }
        undo.check_layout()?;
        return Ok(PrivateUndoOutcome::HandoffRequired);
    }
    undo.finish(call, read, observer)
        .await
        .map(PrivateUndoOutcome::NoHandoff)
}

struct V1Undo<'a> {
    locked: &'a LockedStep,
    undo: &'a Path,
    data: &'a Path,
    entries: Entries,
    intent: Intent,
    receipt: Undoing,
    receipt_bytes: Vec<u8>,
}

impl<'a> V1Undo<'a> {
    fn read(locked: &'a LockedStep, call: &Call) -> Result<Option<Self>, RestoreError> {
        if !matches!(locked.restore_lock().handoff_present(), Ok(false)) {
            return Err(swap_unknown());
        }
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
        let intent_sha256 = format!("{:x}", Sha256::digest(&bytes));

        if entries.installed {
            let installed: Installed = decode(&read_proof(&undo.join(INSTALLED))?)?;
            if installed.version != RECORD_VERSION || installed.intent_sha256 != intent_sha256 {
                return Err(swap_unknown());
            }
        }

        let (receipt, receipt_bytes) = if entries.undoing {
            let bytes = read_proof(&undo.join(UNDOING))?;
            let receipt: Undoing = decode(&bytes)?;
            if receipt.version != RECORD_VERSION || receipt.intent_sha256 != intent_sha256 {
                return Err(swap_unknown());
            }
            (receipt, bytes)
        } else {
            let receipt = Undoing {
                version: RECORD_VERSION,
                origin: entries.starting_at(&intent, data)?,
                intent_sha256,
            };
            let bytes = record_bytes(&receipt).map_err(|_| swap_failed())?;
            (receipt, bytes)
        };
        Ok(Some(Self {
            locked,
            undo,
            data,
            entries,
            intent,
            receipt,
            receipt_bytes,
        }))
    }

    fn check_layout(&self) -> Result<Progress, RestoreError> {
        let origin = self.receipt.origin;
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

    async fn finish(
        self,
        call: &Call,
        read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
        observer: &mut impl disk::Observe,
    ) -> Result<UndoOutcome, RestoreError> {
        let progress = self.check_layout()?;
        let Self {
            locked,
            undo,
            data,
            entries,
            receipt,
            receipt_bytes,
            ..
        } = self;
        let done = Undone {
            version: RECORD_VERSION,
            intent_sha256: receipt.intent_sha256,
            undoing_sha256: format!("{:x}", Sha256::digest(&receipt_bytes)),
        };
        let outcome = receipt.origin.outcome();
        if entries.undone {
            let recorded: Undone = decode(&read_proof(&undo.join(UNDONE))?)?;
            if recorded != done {
                return Err(swap_unknown());
            }
            // The last publication may have stopped after rename but before sync.
            disk::sync_parent(&undo.join(UNDONE), observer).map_err(|_| swap_failed())?;
            return Ok(outcome);
        }

        let done_bytes = record_bytes(&done).map_err(|_| swap_failed())?;
        locked
            .recheck_with(call, read)
            .await
            .map_err(|_| swap_unknown())?;
        if !entries.undoing {
            publish_proof(undo, UNDOING, &receipt_bytes, observer)?;
        }
        // An observed rename does not prove its parent syncs ran. Stabilize the
        // layout before using it, including an undoing receipt visible on retry.
        // Each subsequent directory move also syncs both parents.
        disk::sync_parent(&undo.join(INTENT), observer).map_err(|_| swap_failed())?;
        disk::sync_parent(data, observer).map_err(|_| swap_failed())?;
        if progress.take {
            disk::move_directory(data, &undo.join(TAKEN_BACK), observer)
                .map_err(|_| swap_failed())?;
        }
        if progress.return_original {
            disk::move_directory(&undo.join(ORIGINAL), data, observer)
                .map_err(|_| swap_failed())?;
        }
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
    let mut bytes = Vec::new();
    open_proof(path)?
        .take((RECORD_LIMIT + 1) as u64)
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
