//! Catalog facts for the pins in one restore review snapshot.

use std::collections::{BTreeMap, btree_map::Entry};
use std::sync::atomic::Ordering;

use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::{Marker, PackageIdentity, Qualification, ReleaseEvidence, is_withdrawn, qualify};
use crate::restore_at_rest::binding::Binding;
use crate::{CoreError, Result, Store};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct CatalogEvidenceEpoch(u64);

impl CatalogEvidenceEpoch {
    pub(crate) fn allows_confirmation(self, store: &Store) -> bool {
        store.release_evidence_is_current(self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CatalogPackageEvidence {
    pub(crate) baseline: Option<PackageIdentity>,
    pub(crate) pinned: Option<PackageIdentity>,
    pub(crate) selected: Option<PackageIdentity>,
    pub(crate) denied: bool,
    pub(crate) withdrawn: bool,
    pub(crate) qualified: bool,
}

type Packages = BTreeMap<(String, Option<u32>), CatalogPackageEvidence>;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CatalogSet {
    Available(Packages),
    /// The stored pins are still readable, but no marker facts are available.
    Unavailable(Packages),
}

impl Store {
    /// Capture before the first read establishes SQLite's snapshot. For a
    /// transaction that already holds SQLite's writer, capture on entry.
    pub(crate) fn capture_held_catalog_epoch(&self) -> CatalogEvidenceEpoch {
        CatalogEvidenceEpoch(self.held_catalog_evidence_epoch.load(Ordering::Acquire))
    }

    /// Read all requested Catalog pins using a held binding already validated
    /// in this same transaction. An absent approved version still gets the
    /// package's marker facts, but cannot select a newer installed version.
    /// If supplied, the evidence must have been loaded in this same transaction.
    pub(crate) fn held_catalog_set<'a>(
        &self,
        tx: &Transaction<'_>,
        binding: &Binding,
        epoch: CatalogEvidenceEpoch,
        evidence: Option<ReleaseEvidence<'_>>,
        pins: impl IntoIterator<Item = (&'a str, Option<u32>)>,
    ) -> Result<CatalogSet> {
        let loaded;
        let evidence = match evidence {
            Some(evidence) => Some(evidence),
            None => {
                loaded = match Marker::load_held(tx, binding) {
                    Ok(marker) => Some(marker),
                    Err(CoreError::Corrupt(_)) => None,
                    Err(error) => return Err(error),
                };
                loaded
                    .as_ref()
                    .map(|marker| ReleaseEvidence::read(tx, marker))
                    .transpose()?
            }
        };
        let marker = evidence.map(|evidence| evidence.marker);
        let confirmation = evidence.and_then(|evidence| evidence.confirmation);
        let mut packages = BTreeMap::new();
        for (package, version) in pins {
            let Entry::Vacant(entry) = packages.entry((package.to_owned(), version)) else {
                continue;
            };
            let (pinned, directly_revoked) = match version {
                Some(version) => read_pin(tx, package, version)?
                    .map_or((None, false), |(identity, revoked)| {
                        (Some(identity), revoked)
                    }),
                None => (None, false),
            };
            let baseline = marker.and_then(|m| m.baseline.get(package));
            let selected = marker
                .and_then(|m| m.selection.as_ref())
                .and_then(|s| s.packages.get(package));
            let withdrawn = marker.is_some_and(|m| is_withdrawn(m, package));
            let mut denied = directly_revoked;
            let mut qualified = false;
            if let (Some(marker), Some(identity)) = (marker, &pinned) {
                denied |= marker.pin_denied(identity);
                qualified = baseline == Some(identity)
                    && matches!(
                        qualify(marker, identity, denied, || Ok(confirmation))?,
                        Qualification::Qualified(_)
                    );
            }
            entry.insert(CatalogPackageEvidence {
                baseline: baseline.cloned(),
                pinned,
                selected: selected.cloned(),
                denied,
                withdrawn,
                qualified,
            });
        }
        // A complete confirmation write can race an older read snapshot.
        // If the epoch changed or was unsaved, no pin may qualify from it.
        if !epoch.allows_confirmation(self) {
            for package in packages.values_mut() {
                package.qualified = false;
            }
        }
        Ok(if marker.is_some() {
            CatalogSet::Available(packages)
        } else {
            CatalogSet::Unavailable(packages)
        })
    }
}

fn read_pin(
    conn: &Connection,
    package: &str,
    version: u32,
) -> Result<Option<(PackageIdentity, bool)>> {
    let mut statement = conn.prepare_cached(
        "SELECT item_id, catalog_semver, incarnation, code_hash, archive_sha256,
                revoked_at IS NOT NULL
         FROM catalog_installs WHERE package=?1 AND version=?2",
    )?;
    statement
        .query_row(params![package, version], |row| {
            Ok((
                PackageIdentity {
                    package: package.to_owned(),
                    version,
                    item_id: row.get(0)?,
                    catalog_semver: row.get(1)?,
                    incarnation: row.get(2)?,
                    code_hash: row.get(3)?,
                    archive_sha256: row.get(4)?,
                },
                row.get(5)?,
            ))
        })
        .optional()
        .map_err(|error| match error {
            rusqlite::Error::FromSqlConversionFailure(..)
            | rusqlite::Error::InvalidColumnType(..) => {
                CoreError::Corrupt("invalid stored Catalog pin".into())
            }
            other => other.into(),
        })
}
