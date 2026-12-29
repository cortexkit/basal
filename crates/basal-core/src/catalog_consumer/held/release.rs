//! Catalog evidence for restore review and release.

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;

use rusqlite::Connection;

use super::{load_state, selected_rows_match};
use crate::restore_at_rest::catalog::{Confirmation, Marker};
use crate::{Result, Store};

pub use crate::restore_at_rest::catalog::PackageIdentity;

pub(crate) mod set;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseGeneration {
    pub id: String,
    pub sequence: i64,
}

impl From<&Confirmation> for ReleaseGeneration {
    fn from(confirmation: &Confirmation) -> Self {
        Self {
            id: confirmation.id.clone(),
            sequence: confirmation.sequence,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseEvidenceError {
    MissingOrInvalid,
    WrongRun,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Qualification {
    Qualified(ReleaseGeneration),
    EvidenceUnavailable(ReleaseEvidenceError),
    NoConfirmedGeneration,
    PackageNotConfirmed,
    UnknownPackage,
    IdentityMismatch,
    Revoked,
    Withdrawn,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectionState {
    NoSelectionYet,
    Selected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Absence {
    Unconfirmed,
    Withdrawn,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleasePackage {
    pub identity: PackageIdentity,
    pub denied: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseDifference {
    pub package: String,
    pub original: Option<ReleasePackage>,
    pub latest: Option<ReleasePackage>,
    /// A package first installed during the hold can be withdrawn with neither
    /// an original nor a latest identity.
    pub absence: Option<Absence>,
    /// Confirms only the latest identity, never the original on its own.
    pub confirmed: Option<ReleaseGeneration>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseDifferences {
    pub selection: SelectionState,
    pub entries: Vec<ReleaseDifference>,
}

fn release_marker(
    conn: &Connection,
    expected_run: &str,
) -> Result<std::result::Result<Marker, ReleaseEvidenceError>> {
    let Some(state) = load_state(conn)? else {
        return Ok(Err(ReleaseEvidenceError::MissingOrInvalid));
    };
    if state.marker.run_id != expected_run {
        return Ok(Err(ReleaseEvidenceError::WrongRun));
    }
    Ok(Ok(state.marker))
}

fn usable_confirmation<'a>(
    conn: &Connection,
    marker: &'a Marker,
) -> Result<Option<&'a Confirmation>> {
    // A once-confirmed generation is no longer usable if its stored rows do
    // not match its selection. The release read must not repair or clear it.
    if let (Some(selection), Some(confirmation)) = (&marker.selection, &marker.confirmation)
        && selected_rows_match(conn, selection)?
    {
        return Ok(Some(confirmation));
    }
    Ok(None)
}

/// A marker and its usable confirmation from the same SQLite snapshot.
#[derive(Clone, Copy)]
pub(crate) struct ReleaseEvidence<'a> {
    marker: &'a Marker,
    confirmation: Option<&'a Confirmation>,
}

impl<'a> ReleaseEvidence<'a> {
    pub(crate) fn read(conn: &Connection, marker: &'a Marker) -> Result<Self> {
        Ok(Self {
            marker,
            confirmation: usable_confirmation(conn, marker)?,
        })
    }

    pub(crate) fn confirmed_installs(
        self,
        conn: &Connection,
    ) -> Result<Vec<(&'a PackageIdentity, i64)>> {
        let mut installs = Vec::new();
        if let Some(confirmation) = self.confirmation {
            for identity in confirmation.packages.values() {
                if matches!(
                    qualify(
                        self.marker,
                        identity,
                        self.marker.identity_denied(conn, identity)?,
                        || { Ok(self.confirmation) }
                    )?,
                    Qualification::Qualified(_)
                ) {
                    installs.push((identity, confirmation.sequence));
                }
            }
        }
        Ok(installs)
    }
}

pub(crate) fn is_withdrawn(marker: &Marker, package: &str) -> bool {
    marker
        .selection
        .as_ref()
        .is_some_and(|selection| selection.pending_withdrawals.contains(package))
}

fn qualify<'a>(
    marker: &'a Marker,
    identity: &PackageIdentity,
    denied: bool,
    confirmation: impl FnOnce() -> Result<Option<&'a Confirmation>>,
) -> Result<Qualification> {
    if denied {
        return Ok(Qualification::Revoked);
    }
    if is_withdrawn(marker, &identity.package) {
        return Ok(Qualification::Withdrawn);
    }
    let Some(confirmation) = confirmation()? else {
        return Ok(Qualification::NoConfirmedGeneration);
    };
    let Some(selected) = marker
        .selection
        .as_ref()
        .and_then(|selection| selection.packages.get(&identity.package))
    else {
        return Ok(Qualification::UnknownPackage);
    };
    if selected != identity {
        return Ok(Qualification::IdentityMismatch);
    }
    if confirmation.packages.get(&identity.package) != Some(identity) {
        return Ok(Qualification::PackageNotConfirmed);
    }
    Ok(Qualification::Qualified(confirmation.into()))
}

impl Store {
    /// Qualify one exact identity for the expected restore run. This does not
    /// open a transaction or use the cached hold. For release, pass the open
    /// write transaction so the result shares the release's snapshot.
    pub fn held_catalog_qualification(
        &self,
        conn: &Connection,
        expected_run: &str,
        identity: &PackageIdentity,
    ) -> Result<Qualification> {
        let epoch = self.held_catalog_evidence_epoch.load(Ordering::Acquire);
        let marker = match release_marker(conn, expected_run)? {
            Ok(marker) => marker,
            Err(error) => return Ok(Qualification::EvidenceUnavailable(error)),
        };
        if !self.release_evidence_is_current(epoch) {
            return Ok(Qualification::NoConfirmedGeneration);
        }
        let result = qualify(
            &marker,
            identity,
            marker.identity_denied(conn, identity)?,
            || usable_confirmation(conn, &marker),
        )?;
        if self.release_evidence_is_current(epoch) {
            Ok(result)
        } else {
            Ok(Qualification::NoConfirmedGeneration)
        }
    }

    /// Read changes relative to the original restore baseline using only the
    /// caller's connection. Pass an open transaction for a shared snapshot.
    /// A valid marker with no selection still reports the entire baseline.
    pub fn held_catalog_differences(
        &self,
        conn: &Connection,
        expected_run: &str,
    ) -> Result<std::result::Result<ReleaseDifferences, ReleaseEvidenceError>> {
        let epoch = self.held_catalog_evidence_epoch.load(Ordering::Acquire);
        let marker = match release_marker(conn, expected_run)? {
            Ok(marker) => marker,
            Err(error) => return Ok(Err(error)),
        };
        let mut result = differences(conn, &marker)?;
        if self.release_evidence_is_current(epoch)
            && let Some(confirmation) = usable_confirmation(conn, &marker)?
        {
            for entry in &mut result.entries {
                if let Some(latest) = &entry.latest
                    && !latest.denied
                    && confirmation.packages.get(&entry.package) == Some(&latest.identity)
                {
                    entry.confirmed = Some(confirmation.into());
                }
            }
            if !self.release_evidence_is_current(epoch) {
                for entry in &mut result.entries {
                    entry.confirmed = None;
                }
            }
        }
        Ok(Ok(result))
    }

    fn release_evidence_is_current(&self, epoch: u64) -> bool {
        // A complete evidence write may race a read of an older snapshot, so
        // check that the epoch did not advance as well as being saved.
        epoch & 1 == 0 && self.held_catalog_evidence_epoch.load(Ordering::Acquire) == epoch
    }
}

fn differences(conn: &Connection, marker: &Marker) -> Result<ReleaseDifferences> {
    let selection = marker.selection.as_ref();
    let names: BTreeSet<_> = marker
        .baseline
        .keys()
        .chain(
            selection
                .into_iter()
                .flat_map(|s| s.packages.keys().chain(&s.pending_withdrawals)),
        )
        .collect();
    let describe = |identity: &PackageIdentity| -> Result<_> {
        Ok(ReleasePackage {
            identity: identity.clone(),
            denied: marker.identity_denied(conn, identity)?,
        })
    };
    let mut entries = Vec::new();
    for package in names {
        let original = marker.baseline.get(package).map(describe).transpose()?;
        let latest = selection
            .and_then(|s| s.packages.get(package))
            .map(describe)
            .transpose()?;
        let absence = latest.is_none().then(|| {
            if selection.is_some_and(|s| s.pending_withdrawals.contains(package)) {
                Absence::Withdrawn
            } else {
                Absence::Unconfirmed
            }
        });
        if original == latest
            && !original.as_ref().is_some_and(|p| p.denied)
            && absence != Some(Absence::Withdrawn)
        {
            continue;
        }
        entries.push(ReleaseDifference {
            package: package.clone(),
            original,
            latest,
            absence,
            confirmed: None,
        });
    }
    Ok(ReleaseDifferences {
        selection: if selection.is_some() {
            SelectionState::Selected
        } else {
            SelectionState::NoSelectionYet
        },
        entries,
    })
}
