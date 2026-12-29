//! Catalog evidence under a durable restore hold. Recording evidence changes
//! only the marker, never the state of a package or its automation copies.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;

use basal_host::catalog_consumer::map_name;
use rusqlite::{Connection, Transaction, params};
use serde::Deserialize;
use serde_json::Value;

use super::{Progress, RevokedPin, progress, settle_catalog_ack};
use crate::restore_at_rest::binding::{Evidence, load_binding};
use crate::restore_at_rest::catalog::{
    Confirmation, DeniedPin, Marker, PackageIdentity, Selection,
};
use crate::{CoreError, Result, Store};

mod commit;
pub mod release;
#[cfg(test)]
mod tests;
pub use commit::HeldCommit;

/// Durable position captured before asking Catalog for a generation.
#[derive(Debug)]
pub struct HeldProgress {
    pub(super) run_id: String,
    pub(super) progress: Progress,
}

impl HeldProgress {
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    pub fn progress(&self) -> &Progress {
        &self.progress
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldWriteRefusal {
    /// There is no longer a valid durable hold and marker.
    Unavailable,
    /// The durable run or committed position changed; a new read is needed.
    Superseded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvidenceWrite {
    Saved { omissions_held: usize },
    Refused(HeldWriteRefusal),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldAckAction {
    None,
    Send,
    Settle,
    Refused(HeldWriteRefusal),
}

pub(crate) struct HeldState {
    pub(crate) position: HeldProgress,
    pub(crate) marker: Marker,
}

fn load_state(conn: &Connection) -> Result<Option<HeldState>> {
    let load = || {
        let Evidence::Held(binding) = load_binding(conn)? else {
            return Ok(None);
        };
        let marker = Marker::load_held(conn, &binding)?;
        let position = HeldProgress {
            run_id: marker.run_id.clone(),
            progress: progress(conn)?,
        };
        Ok(Some(HeldState { position, marker }))
    };
    match load() {
        Err(CoreError::Corrupt(_)) => Ok(None),
        result => result,
    }
}

/// Load durable evidence again in the very transaction that would modify it.
pub(super) fn guard_held_catalog_write(
    tx: &Transaction<'_>,
    expected: &HeldProgress,
) -> Result<std::result::Result<HeldState, HeldWriteRefusal>> {
    guard_held_catalog_position(tx, expected)
}

fn guard_held_catalog_position(
    conn: &Connection,
    expected: &HeldProgress,
) -> Result<std::result::Result<HeldState, HeldWriteRefusal>> {
    let Some(state) = load_state(conn)? else {
        return Ok(Err(HeldWriteRefusal::Unavailable));
    };
    if state.position.run_id != expected.run_id
        || state.position.progress.committed != expected.progress.committed
        || state.position.progress.committed_id != expected.progress.committed_id
    {
        return Ok(Err(HeldWriteRefusal::Superseded));
    }
    Ok(Ok(state))
}

impl Store {
    /// Capture the durable position, or report that Catalog cannot act under a
    /// valid hold. This does not start a write or consult the cached hold.
    pub fn held_catalog_progress(&self) -> Result<Option<HeldProgress>> {
        self.read(|conn| {
            let tx = conn.unchecked_transaction()?;
            let position = self
                .read_held_catalog_state(&tx)?
                .map(|state| state.position);
            tx.commit()?;
            Ok(position)
        })
    }

    /// Use the caller's SQLite snapshot, including an open release transaction.
    /// Omit confirmation if a Catalog read is unsaved or its evidence changes
    /// while the marker is being loaded.
    pub(crate) fn read_held_catalog_state(&self, conn: &Connection) -> Result<Option<HeldState>> {
        let before = self.held_catalog_evidence_epoch.load(Ordering::Acquire);
        let mut state = load_state(conn)?;
        let after = self.held_catalog_evidence_epoch.load(Ordering::Acquire);
        if (before & 1 != 0 || before != after)
            && let Some(state) = &mut state
        {
            state.marker.confirmation = None;
        }
        Ok(state)
    }

    /// Call as soon as the Catalog generation read ends, even on failure,
    /// before decoding or trying to take SQLite's writer. One worker must
    /// serialize these reads and their evidence writes.
    pub fn mark_held_catalog_evidence_unsaved(&self) {
        // Odd epochs suppress confirmation. Advancing on both transitions lets
        // readers detect an entire save that raced their evidence read.
        self.held_catalog_evidence_epoch
            .fetch_or(1, Ordering::AcqRel);
    }

    /// Save this read's evidence before preparing a target or acknowledging it.
    /// On local failure the caller must retry the same evidence; on refusal it
    /// must re-read. Neither case lifts in-memory suppression.
    pub fn record_held_catalog_evidence(
        &self,
        expected: &HeldProgress,
        read: &GenerationEvidence<'_>,
        omissions_held: bool,
    ) -> Result<EvidenceWrite> {
        let epoch = self.held_catalog_evidence_epoch.load(Ordering::Acquire);
        self.write_after_commit(
            |tx| {
                let HeldState { mut marker, .. } = match guard_held_catalog_write(tx, expected)? {
                    Ok(state) => state,
                    Err(refusal) => return Ok(EvidenceWrite::Refused(refusal)),
                };
                let (changed, omissions_held) =
                    apply_evidence(tx, &mut marker, read, omissions_held)?;
                if changed {
                    marker.save(tx)?;
                }
                Ok(EvidenceWrite::Saved { omissions_held })
            },
            |outcome| {
                if matches!(outcome, EvidenceWrite::Saved { .. }) && epoch & 1 != 0 {
                    let _ = self.held_catalog_evidence_epoch.compare_exchange(
                        epoch,
                        epoch.wrapping_add(1),
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    );
                }
            },
        )
    }

    /// Just before sending an acknowledgement, recheck the read's durable
    /// position and every selected row in one snapshot, without a writer.
    pub fn held_catalog_ack_action(
        &self,
        expected: &HeldProgress,
        read: &GenerationEvidence<'_>,
    ) -> Result<HeldAckAction> {
        self.read(|conn| {
            let tx = conn.unchecked_transaction()?;
            let action = match guard_held_catalog_position(&tx, expected)? {
                Err(refusal) => HeldAckAction::Refused(refusal),
                Ok(state) => pending_ack_action(&tx, &state, read)?,
            };
            tx.commit()?;
            Ok(action)
        })
    }

    /// Mark a pending acknowledgement settled after a send or a read showing
    /// it already active. A release or later commitment makes this a no-op.
    pub fn settle_held_catalog_ack(
        &self,
        expected: &HeldProgress,
    ) -> Result<std::result::Result<bool, HeldWriteRefusal>> {
        self.write(|tx| {
            let state = match guard_held_catalog_write(tx, expected)? {
                Ok(state) => state,
                Err(refusal) => return Ok(Err(refusal)),
            };
            let Some(selection) = state.marker.selection else {
                return Ok(Ok(false));
            };
            Ok(Ok(settle_catalog_ack(
                tx,
                selection.sequence,
                &selection.id,
            )?))
        })
    }
}

fn pending_ack_action(
    conn: &Connection,
    state: &HeldState,
    read: &GenerationEvidence<'_>,
) -> Result<HeldAckAction> {
    let Some(selection) = &state.marker.selection else {
        return Ok(HeldAckAction::None);
    };
    if state.position.progress.acked >= selection.sequence || !read.has_readable_journal_position()
    {
        return Ok(HeldAckAction::None);
    }
    let action = if read
        .active
        .as_ref()
        .is_some_and(|active| active.in_force() && active.target.id == Some(&selection.id))
    {
        HeldAckAction::Settle
    } else if read.ready_matches_selection(selection) {
        HeldAckAction::Send
    } else {
        HeldAckAction::None
    };
    if action != HeldAckAction::None && selected_rows_match(conn, selection)? {
        Ok(action)
    } else {
        Ok(HeldAckAction::None)
    }
}

/// An independent projection of the wire reply. `Default` represents a failed
/// or unreadable read. An unreadable ready entry still occupies its list slot.
#[derive(Default)]
pub struct GenerationEvidence<'a> {
    journal_position: Option<i64>,
    active: Option<Active<'a>>,
    ready: Option<Vec<Target<'a>>>,
    locked: Option<BTreeMap<&'a str, Vec<&'a str>>>,
}

struct Active<'a> {
    target: Target<'a>,
    state: Option<&'a str>,
    error_code: Option<&'a str>,
    consumers: Option<Vec<&'a str>>,
    pins: Option<Vec<PinStatus<'a>>>,
}

struct PinStatus<'a> {
    name: Option<&'a str>,
    version: Option<&'a str>,
    state: Option<&'a str>,
}

struct Target<'a> {
    id: Option<&'a str>,
    closure: Option<&'a [Value]>,
}

impl<'a> Target<'a> {
    fn decode(value: &'a Value) -> Self {
        Self {
            id: value["generation_id"].as_str().filter(|id| !id.is_empty()),
            closure: value["closure"].as_array().map(Vec::as_slice),
        }
    }
}

impl<'a> GenerationEvidence<'a> {
    pub fn decode(reply: &'a Value) -> Self {
        let active = &reply["active"];
        Self {
            journal_position: reply["generation"].as_i64(),
            active: active.is_object().then(|| Active {
                target: Target::decode(active),
                state: active["state"].as_str(),
                error_code: active["error"]["code"].as_str(),
                consumers: active["consumers"]
                    .as_array()
                    .and_then(|list| list.iter().map(Value::as_str).collect()),
                pins: match active.get("pinned_status") {
                    None => Some(Vec::new()),
                    Some(value) => value.as_array().map(|list| {
                        list.iter()
                            .map(|pin| PinStatus {
                                name: pin["name"].as_str(),
                                version: pin["version"].as_str(),
                                state: pin["state"].as_str(),
                            })
                            .collect()
                    }),
                },
            }),
            ready: reply["ready"]
                .as_array()
                .map(|list| list.iter().map(Target::decode).collect()),
            locked: reply["locked"].as_array().and_then(|list| {
                let mut names = BTreeMap::<_, Vec<_>>::new();
                for lock in list {
                    let name = lock["name"].as_str().filter(|name| !name.is_empty())?;
                    let incarnations = names.entry(name).or_default();
                    if let Some(value) = lock.get("incarnation").filter(|value| !value.is_null()) {
                        let value = value.as_str()?;
                        if !value.is_empty() {
                            incarnations.push(value);
                        }
                    }
                }
                Some(names)
            }),
        }
    }

    /// Keep pin revocations after a local evidence-write failure, without the
    /// journal position, ready targets or locks needed for generation decisions.
    pub fn denials_only(self) -> Self {
        Self {
            active: self.active,
            ..Self::default()
        }
    }

    /// The Catalog journal position is required for generation decisions. It
    /// is not the generation ID or the local commit sequence. Revocations that
    /// match pins in the active closure can still be recorded without it.
    pub fn has_readable_journal_position(&self) -> bool {
        self.journal_position.is_some()
    }

    pub(super) fn raw_denials(&self) -> (Option<&'a str>, BTreeSet<DeniedPin>) {
        let mut denials = BTreeSet::new();
        let active_id = self.active.as_ref().and_then(|active| {
            active.record_denials(&mut denials);
            active.target.id
        });
        (active_id, denials)
    }

    /// Validate the complete envelope before yielding independent active flow
    /// pins. A ready target can veto a different pin but cannot confirm one.
    pub(super) fn confirmation_flows(&self) -> Option<BTreeMap<String, ResolvedFlow<'a>>> {
        self.has_readable_journal_position().then_some(())?;
        let active = self.active.as_ref().filter(|active| active.in_force())?;
        let locks = self.locked.as_ref()?;
        if locks
            .values()
            .any(|incarnations| incarnations.windows(2).any(|pair| pair[0] != pair[1]))
        {
            return None;
        }
        if active
            .pins
            .as_ref()?
            .iter()
            .any(|pin| pin.state.is_none_or(str::is_empty))
        {
            return None;
        }
        let withheld = active.confirmation_pins()?;
        let ready = match self.ready.as_deref()? {
            [] => BTreeMap::new(),
            [target] => target
                .confirmation_entries()?
                .into_iter()
                .map(|(name, flow)| {
                    let incarnation = flow.resolve_incarnation(locks)?;
                    Some((name, ResolvedFlow { flow, incarnation }))
                })
                .collect::<Option<_>>()?,
            _ => return None,
        };
        let mut flows = BTreeMap::new();
        for (name, flow) in active.target.confirmation_entries()? {
            // A ready replacement's lock can name its new incarnation. It is
            // not evidence for the old active pin, but other pins can still
            // agree with their own locks.
            if ready.get(&name).is_some_and(|target| {
                flow.name != target.flow.name
                    || flow.version != target.flow.version
                    || flow.archive_sha256 != target.flow.archive_sha256
                    || flow
                        .incarnation
                        .is_some_and(|incarnation| incarnation != target.incarnation)
            }) {
                continue;
            }
            let incarnation = flow.resolve_incarnation(locks)?;
            if !withheld.contains(&(flow.name, flow.version)) {
                flows.insert(name, ResolvedFlow { flow, incarnation });
            }
        }
        Some(flows)
    }

    /// Validate the active reply, ready targets and locks as for confirmation.
    /// A withheld pin, non-flow entry or lock still protects its package.
    pub(super) fn retained_for_waiting_omissions(&self) -> Option<BTreeSet<String>> {
        self.confirmation_flows()?;
        Some(
            std::iter::once(&self.active.as_ref()?.target)
                .chain(self.ready.as_ref()?)
                .flat_map(|target| target.closure.into_iter().flatten())
                .filter_map(|entry| entry["name"].as_str())
                .chain(self.locked.as_ref()?.keys().copied())
                .filter_map(map_name)
                .collect(),
        )
    }

    pub(super) fn ready_matches_selection(&self, selection: &Selection) -> bool {
        if !self.has_readable_journal_position() {
            return false;
        }
        let (Some([target]), Some(locked)) = (self.ready.as_deref(), &self.locked) else {
            return false;
        };
        target.matches_selection(locked, selection)
    }

    fn active_only_matches_selection(&self, selection: &Selection) -> bool {
        self.has_readable_journal_position()
            && matches!(self.ready.as_deref(), Some([]))
            && self
                .active
                .as_ref()
                .zip(self.locked.as_ref())
                .is_some_and(|(active, locked)| {
                    active.in_force() && active.target.matches_selection(locked, selection)
                })
    }
}

/// Match a revoked/tombstoned status to the pin using the ordinary Catalog
/// predicate. This is intentionally independent of confirmation and omission.
pub fn reported_revoked_pin<'a>(
    active_state: Option<&str>,
    error_code: Option<&str>,
    closure: &'a [Value],
    name: &'a str,
    version: &'a str,
    pin_state: Option<&str>,
) -> Option<RevokedPin<'a>> {
    if active_state != Some("degraded")
        || error_code != Some("pinned_revoked")
        || !revoked_state(pin_state)
    {
        return None;
    }
    let entry = closure.iter().find(|entry| {
        entry["kind"] == "flow" && entry["name"] == name && entry["version"] == version
    })?;
    Some(RevokedPin {
        item_id: name,
        catalog_semver: version,
        archive_sha256: entry["archive_sha256"].as_str()?,
    })
}

fn revoked_state(state: Option<&str>) -> bool {
    matches!(state, Some("revoked" | "tombstoned"))
}

#[derive(Deserialize)]
pub(super) struct Flow<'a> {
    pub(super) name: &'a str,
    pub(super) version: &'a str,
    pub(super) archive_sha256: &'a str,
    pub(super) manifest_sha256: &'a str,
    pub(super) connect_ref: Option<&'a str>,
    incarnation: Option<&'a str>,
    root: bool,
}

pub(super) struct ResolvedFlow<'a> {
    pub(super) flow: Flow<'a>,
    pub(super) incarnation: &'a str,
}

impl<'a> Target<'a> {
    fn matches_selection(&self, locked: &Locks<'_>, selection: &Selection) -> bool {
        self.id == Some(&selection.id)
            && self.flows().is_some_and(|flows| {
                flows_match_selection(&flows, selection)
                    && flows.iter().all(|(name, flow)| {
                        flow.matches_incarnation(locked, &selection.packages[name])
                    })
            })
    }

    fn flows(&self) -> Option<BTreeMap<String, Flow<'a>>> {
        self.id?;
        let mut flows = BTreeMap::new();
        for entry in self.closure? {
            let kind = entry["kind"].as_str().filter(|kind| !kind.is_empty())?;
            if kind != "flow" {
                continue;
            }
            let flow = Flow::deserialize(entry).ok()?;
            let package = map_name(flow.name)?;
            if flows.insert(package, flow).is_some() {
                return None;
            }
        }
        Some(flows)
    }

    fn confirmation_entries(&self) -> Option<BTreeMap<String, Flow<'a>>> {
        let flows = self.flows()?;
        flows
            .values()
            .all(|flow| {
                !flow.version.is_empty()
                    && !flow.archive_sha256.is_empty()
                    && !flow.manifest_sha256.is_empty()
                    && flow.incarnation.is_none_or(|value| !value.is_empty())
                    && (!flow.root || flow.incarnation.is_some())
            })
            .then_some(flows)
    }
}

/// A root must name the same incarnation in both places. A dependency can
/// name it in either, but multiple distinct values are never evidence.
pub fn flow_incarnation<'a>(
    root: bool,
    closure_incarnation: Option<&'a str>,
    lock_incarnations: impl IntoIterator<Item = &'a str>,
) -> Option<&'a str> {
    let closure = closure_incarnation.filter(|value| !value.is_empty());
    let mut locks = lock_incarnations
        .into_iter()
        .filter(|value| !value.is_empty());
    let first = locks.next();
    if locks.any(|value| Some(value) != first) {
        return None;
    }
    match (closure, first) {
        (Some(inc), Some(locked)) if inc == locked => Some(inc),
        (Some(inc), None) | (None, Some(inc)) if !root => Some(inc),
        _ => None,
    }
}

type Locks<'a> = BTreeMap<&'a str, Vec<&'a str>>;

impl<'a> Flow<'a> {
    fn resolve_incarnation(&self, locked: &Locks<'a>) -> Option<&'a str> {
        let locks = locked.get(self.name).into_iter().flatten().copied();
        flow_incarnation(self.root, self.incarnation, locks)
    }

    fn matches_incarnation(&self, locked: &Locks<'a>, identity: &PackageIdentity) -> bool {
        self.resolve_incarnation(locked) == Some(identity.incarnation.as_str())
    }
}

fn flows_match_selection(flows: &BTreeMap<String, Flow<'_>>, selection: &Selection) -> bool {
    flows.len() == selection.packages.len()
        && flows.iter().all(|(package, flow)| {
            selection.packages.get(package).is_some_and(|identity| {
                identity.item_id == flow.name
                    && identity.catalog_semver.as_deref() == Some(flow.version)
                    && identity.archive_sha256.as_deref() == Some(flow.archive_sha256)
            })
        })
}

#[cfg(test)]
thread_local! {
    pub(crate) static SELECTED_ROWS_PASSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(crate) fn selected_rows_match(conn: &Connection, selection: &Selection) -> Result<bool> {
    #[cfg(test)]
    SELECTED_ROWS_PASSES.set(SELECTED_ROWS_PASSES.get() + 1);
    let count: i64 = conn.query_row(
        "SELECT count(*) FROM catalog_installs WHERE installed=1 AND generation=?1",
        [selection.sequence],
        |row| row.get(0),
    )?;
    if usize::try_from(count).ok() != Some(selection.packages.len()) {
        return Ok(false);
    }
    let mut matches = conn.prepare(
        "SELECT EXISTS(SELECT 1 FROM catalog_installs
         WHERE package=?1 AND version=?2 AND installed=1 AND generation=?3
           AND item_id=?4 AND catalog_semver=?5 AND archive_sha256=?6
           AND incarnation=?7 AND code_hash=?8)",
    )?;
    for identity in selection.packages.values() {
        if !matches.query_row(
            params![
                identity.package,
                identity.version,
                selection.sequence,
                identity.item_id,
                identity.catalog_semver,
                identity.archive_sha256,
                identity.incarnation,
                identity.code_hash
            ],
            |row| row.get::<_, bool>(0),
        )? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn pin_subject<'a>(pin: &PinStatus<'a>) -> Option<(&'a str, &'a str)> {
    Some((
        pin.name.filter(|name| !name.is_empty())?,
        pin.version.filter(|v| !v.is_empty())?,
    ))
}

impl Active<'_> {
    fn record_denials(&self, denials: &mut BTreeSet<DeniedPin>) -> bool {
        let (Some(entries), Some(pins)) = (self.target.closure, &self.pins) else {
            return false;
        };
        let before = denials.len();
        for pin in pins {
            if let Some((name, version)) = pin_subject(pin)
                && let Some(revoked) = reported_revoked_pin(
                    self.state,
                    self.error_code,
                    entries,
                    name,
                    version,
                    pin.state,
                )
                && !revoked.archive_sha256.is_empty()
            {
                denials.insert(DeniedPin {
                    item_id: name.to_owned(),
                    catalog_semver: version.to_owned(),
                    archive_sha256: revoked.archive_sha256.to_owned(),
                });
            }
        }
        denials.len() != before
    }

    fn in_force(&self) -> bool {
        matches!(self.state, Some("active" | "degraded"))
            && self
                .consumers
                .as_ref()
                .is_some_and(|names| names.contains(&"basal"))
    }

    fn confirmation_pins(&self) -> Option<BTreeSet<(&str, &str)>> {
        let entries = self.target.closure?;
        let subjects: BTreeSet<_> = entries
            .iter()
            .filter_map(|entry| Some((entry["name"].as_str()?, entry["version"].as_str()?)))
            .collect();
        let mut withheld = BTreeSet::new();
        let mut revoked = false;
        for pin in self.pins.as_ref()? {
            let subject = pin_subject(pin)?;
            if !subjects.contains(&subject) {
                return None;
            }
            if pin.state != Some("withdrawn") {
                withheld.insert(subject);
            }
            revoked |= revoked_state(pin.state);
        }
        (self.state == Some("active") || (self.error_code == Some("pinned_revoked") && revoked))
            .then_some(withheld)
    }
}

fn confirmation(
    conn: &Connection,
    active: &Active<'_>,
    locked: &Locks<'_>,
    flows: &BTreeMap<String, Flow<'_>>,
    marker: &Marker,
    selection: &Selection,
) -> Result<Option<Confirmation>> {
    let Some(withheld) = active.confirmation_pins() else {
        return Ok(None);
    };
    let mut packages = BTreeMap::new();
    for (name, identity) in &selection.packages {
        let flow = &flows[name];
        if !withheld.contains(&(flow.name, flow.version))
            && flow.matches_incarnation(locked, identity)
            && !marker.identity_denied(conn, identity)?
        {
            packages.insert(name.clone(), identity.clone());
        }
    }
    Ok((!packages.is_empty()).then(|| Confirmation {
        id: selection.id.clone(),
        sequence: selection.sequence,
        packages,
    }))
}

fn omissions(
    conn: &Connection,
    active: &Target<'_>,
    ready: &[Target<'_>],
    locked: &Locks<'_>,
    marker: &Marker,
    selection: &Selection,
) -> Result<BTreeSet<String>> {
    if ready.iter().any(|target| target.flows().is_none()) {
        return Ok(BTreeSet::new());
    }
    let retained: BTreeSet<_> = std::iter::once(active)
        .chain(ready)
        .flat_map(|target| target.closure.into_iter().flatten())
        .filter_map(|entry| entry["name"].as_str())
        .chain(locked.keys().copied())
        .filter_map(map_name)
        .collect();
    // Omitted installed rows are kept under the hold, even when they were
    // first installed in this restore and so are not part of its baseline.
    let mut statement = conn.prepare("SELECT package FROM catalog_installs WHERE installed=1")?;
    let mut absent = BTreeSet::new();
    let mut consider = |name: &String| {
        if !retained.contains(name) && !selection.pending_withdrawals.contains(name) {
            absent.insert(name.clone());
        }
    };
    for name in marker.baseline.keys() {
        consider(name);
    }
    for row in statement.query_map([], |row| row.get(0))? {
        consider(&row?);
    }
    Ok(absent)
}

fn evaluate(
    conn: &Connection,
    marker: &Marker,
    read: &GenerationEvidence<'_>,
) -> Result<(Option<Confirmation>, BTreeSet<String>)> {
    if !read.has_readable_journal_position() {
        return Ok((None, BTreeSet::new()));
    }
    if let (Some(selection), Some(active), Some(ready), Some(locked)) =
        (&marker.selection, &read.active, &read.ready, &read.locked)
        && active.in_force()
        && active.target.id == Some(&selection.id)
        && let Some(flows) = active.target.flows()
        && flows_match_selection(&flows, selection)
        && selected_rows_match(conn, selection)?
    {
        let confirmation = if ready.is_empty() || read.ready_matches_selection(selection) {
            confirmation(conn, active, locked, &flows, marker, selection)?
        } else {
            None
        };
        return Ok((
            confirmation,
            omissions(conn, &active.target, ready, locked, marker, selection)?,
        ));
    }
    Ok((None, BTreeSet::new()))
}

/// Evaluate in the writer, including after an active-only commit has updated
/// the in-transaction selection and install rows. The caller saves the marker.
pub(super) fn apply_evidence(
    conn: &Connection,
    marker: &mut Marker,
    read: &GenerationEvidence<'_>,
    omissions_held: bool,
) -> Result<(bool, usize)> {
    let mut changed = read
        .active
        .as_ref()
        .is_some_and(|active| active.record_denials(&mut marker.denials));
    let (confirmation, absent) = evaluate(conn, marker, read)?;
    if confirmation != marker.confirmation {
        marker.confirmation = confirmation;
        changed = true;
    }
    if omissions_held {
        return Ok((changed, absent.len()));
    }
    if !absent.is_empty()
        && let Some(selection) = &mut marker.selection
    {
        selection.pending_withdrawals.extend(absent);
        changed = true;
    }
    Ok((changed, 0))
}
