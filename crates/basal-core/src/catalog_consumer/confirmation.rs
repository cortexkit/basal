//! Rebuild installed Catalog rows from active evidence after a restore release.

use rusqlite::{OptionalExtension, Row, Transaction, params};

use super::held::{GenerationEvidence, ResolvedFlow};
use super::{
    Error, InstallWrite, PreparedRoot, Progress, RevokedPin, Root, legacy_revocation_generation,
    progress, write_catalog_install,
};
use crate::restore_at_rest::catalog::{Marker, PackageIdentity};
use crate::{Result, Runtime};

/// Capture before requesting a generation. Acknowledgements do not move this
/// position: only a local generation commit or a new restore supersedes it.
#[derive(Debug)]
pub struct ReleasedCatalogPosition {
    run_id: String,
    progress: Progress,
    awaiting_local_check: bool,
}

impl ReleasedCatalogPosition {
    pub fn progress(&self) -> &Progress {
        &self.progress
    }

    pub fn awaiting_local_check(&self) -> bool {
        self.awaiting_local_check
    }

    fn matches(&self, progress: &Progress) -> bool {
        self.progress.committed == progress.committed
            && self.progress.committed_id == progress.committed_id
    }

    pub(super) fn matches_released(&self, progress: &Progress, marker: Option<&Marker>) -> bool {
        self.matches(progress) && marker.is_some_and(|marker| marker.run_id == self.run_id)
    }
}

/// One active flow matched to the exact waiting install before fetching bytes.
pub struct ConfirmationCandidate<'a> {
    position: &'a ReleasedCatalogPosition,
    row: WaitingInstall,
    active: ResolvedFlow<'a>,
}

impl ConfirmationCandidate<'_> {
    pub fn identity(&self) -> &PackageIdentity {
        &self.row.identity
    }

    pub fn manifest_sha256(&self) -> &str {
        self.active.flow.manifest_sha256
    }
}

/// The caller has fetched and verified an archive and core has observed its
/// contents. Neither step holds the SQLite writer.
pub struct PreparedConfirmation<'a> {
    position: &'a ReleasedCatalogPosition,
    row: WaitingInstall,
    entry: PreparedRoot,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ConfirmationWrite {
    Confirmed { reserved_cards: bool },
    Stale,
}

#[derive(PartialEq, Eq)]
struct WaitingInstall {
    identity: PackageIdentity,
    generation: i64,
}

impl WaitingInstall {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            identity: PackageIdentity {
                package: row.get(0)?,
                item_id: row.get(1)?,
                version: row.get(2)?,
                catalog_semver: row.get(3)?,
                incarnation: row.get(4)?,
                code_hash: row.get(5)?,
                archive_sha256: row.get(6)?,
            },
            generation: row.get(7)?,
        })
    }
}

impl Runtime {
    /// A waiting install must match the installed row, not just some version
    /// kept in history. This does not make a reply with a ready target adoptable.
    pub fn waiting_catalog_lacks_active(&self, read: &GenerationEvidence<'_>) -> Result<bool> {
        let Some(flows) = read.confirmation_flows() else {
            return Ok(false);
        };
        self.store().read(|conn| {
            let mut mismatch = conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM catalog_installs
                 WHERE package=?1 AND installed=1 AND awaiting_local_check=1 AND revoked_at IS NULL
                   AND NOT (item_id=?2 AND catalog_semver IS ?3 AND archive_sha256 IS ?4 AND incarnation=?5))",
            )?;
            for (package, active) in flows {
                if mismatch.query_row(
                    params![package, active.flow.name, active.flow.version, active.flow.archive_sha256, active.incarnation],
                    |row| row.get::<_, bool>(0),
                )? {
                    return Ok(true);
                }
            }
            Ok(false)
        })
    }

    /// An installed pin's revision for expiring in-memory content findings.
    pub fn catalog_install_revision(&self, package: &str) -> Result<Option<(i64, bool)>> {
        self.store().read(|conn| {
            conn.query_row(
                "SELECT generation, awaiting_local_check FROM catalog_installs
                 WHERE package=?1 AND installed=1",
                [package],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(Into::into)
        })
    }

    pub fn released_catalog_position(&self) -> Result<Option<ReleasedCatalogPosition>> {
        self.store().read(|conn| {
            let tx = conn.unchecked_transaction()?;
            let Some(marker) = Marker::released_for_denials(&tx)? else {
                return Ok(None);
            };
            let position = ReleasedCatalogPosition {
                run_id: marker.run_id,
                progress: progress(&tx)?,
                awaiting_local_check: tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM catalog_installs INDEXED BY catalog_installs_waiting
                      WHERE installed=1 AND awaiting_local_check=1 AND revoked_at IS NULL)",
                    [],
                    |row| row.get(0),
                )?,
            };
            tx.commit()?;
            Ok(Some(position))
        })
    }

    /// Save denials from the raw reply before doing any positive work. An exact
    /// denial survives a local generation commit; a legacy match by name does
    /// not. `false` means this restore run is no longer released here.
    pub fn record_released_catalog_denials(
        &self,
        expected: &ReleasedCatalogPosition,
        read: &GenerationEvidence<'_>,
    ) -> Result<bool> {
        let (active_id, denials) = read.raw_denials();
        if denials.is_empty() {
            return self.store().read(|conn| {
                let tx = conn.unchecked_transaction()?;
                Ok(Marker::released_for_denials(&tx)?.is_some_and(|m| m.run_id == expected.run_id))
            });
        }
        let pins: Vec<_> = denials
            .iter()
            .map(|pin| RevokedPin {
                item_id: &pin.item_id,
                catalog_semver: &pin.catalog_semver,
                archive_sha256: &pin.archive_sha256,
            })
            .collect();
        self.revoke_catalog_pins_with(active_id.unwrap_or_default(), &pins, |tx| {
            let Some(mut marker) =
                Marker::released_for_denials(tx)?.filter(|m| m.run_id == expected.run_id)
            else {
                return Ok(None);
            };
            let before = marker.denials.len();
            marker.denials.extend(denials.iter().cloned());
            if before != marker.denials.len() {
                marker.save(tx)?;
            }
            let current = progress(tx)?;
            let legacy_generation = active_id
                .filter(|_| expected.matches(&current))
                .and_then(|id| legacy_revocation_generation(&current, id));
            Ok(Some(legacy_generation))
        })
    }

    /// `None` calls for a fresh read. An invalid envelope, a mismatched pin or
    /// a package withheld in the active reply supplies no candidate.
    pub fn catalog_confirmation_candidates<'a>(
        &self,
        expected: &'a ReleasedCatalogPosition,
        read: &GenerationEvidence<'a>,
    ) -> Result<Option<Vec<ConfirmationCandidate<'a>>>> {
        let flows = read.confirmation_flows().unwrap_or_default();
        self.store().read(|conn| {
            let tx = conn.unchecked_transaction()?;
            let Some(marker) = released_marker(&tx, expected)? else {
                return Ok(None);
            };
            if !expected.matches(&progress(&tx)?) {
                return Ok(None);
            }
            let mut candidates = Vec::new();
            if !flows.is_empty() {
                let mut flows = flows;
                let mut installed = tx.prepare_cached(
                    "SELECT package,item_id,version,catalog_semver,incarnation,code_hash,archive_sha256,generation
                     FROM catalog_installs INDEXED BY catalog_installs_waiting
                     WHERE installed=1 AND awaiting_local_check=1 AND revoked_at IS NULL
                     ORDER BY package",
                )?;
                for row in installed.query_map([], WaitingInstall::read)? {
                    let row = row?;
                    let pin = &row.identity;
                    if let Some(active) = flows.remove(&pin.package)
                        && pin.item_id == active.flow.name
                        && pin.catalog_semver.as_deref() == Some(active.flow.version)
                        && pin.archive_sha256.as_deref() == Some(active.flow.archive_sha256)
                        && pin.incarnation == active.incarnation
                        && !marker.pin_denied(pin)
                    {
                        candidates.push(ConfirmationCandidate { position: expected, row, active });
                    }
                }
            }
            tx.commit()?;
            Ok(Some(candidates))
        })
    }

    /// `root` must come from the verified archive of this candidate, never
    /// from the installed row. A waiting row cannot supply an observation.
    pub fn prepare_catalog_confirmation<'a>(
        &self,
        candidate: ConfirmationCandidate<'a>,
        root: Root,
    ) -> std::result::Result<PreparedConfirmation<'a>, Error> {
        let expected = &candidate.row.identity;
        if expected.package != root.package
            || expected.item_id != root.item_id
            || expected.catalog_semver.as_deref() != Some(&root.catalog_semver)
            || expected.archive_sha256.as_deref() != Some(&root.archive_sha256)
            || expected.incarnation != root.incarnation
        {
            return Err(Error::content(
                "closure",
                "archive is not for the active pin",
            ));
        }
        if expected.version != root.version {
            return Err(Error::content(
                "version",
                "archive has a different Basal version",
            ));
        }
        let intake = self.catalog_intake(&root)?;
        if expected.code_hash != intake.hash {
            return Err(Error::content(
                "version",
                "this version already has different bytes",
            ));
        }
        let entry = self
            .finish_catalog_preparation(root, intake, false)?
            .with_generation_connect_ref(candidate.active.flow.connect_ref.map(str::to_owned));
        Ok(PreparedConfirmation {
            position: candidate.position,
            row: candidate.row,
            entry,
        })
    }

    pub fn commit_catalog_confirmation(
        &self,
        prepared: PreparedConfirmation<'_>,
    ) -> Result<ConfirmationWrite> {
        let outcome = self.store().write(|tx| {
            let Some(mut marker) = released_marker(tx, prepared.position)? else {
                return Ok(ConfirmationWrite::Stale);
            };
            let current = progress(tx)?;
            if !prepared.position.matches(&current) {
                return Ok(ConfirmationWrite::Stale);
            }
            let expected = &prepared.row.identity;
            let still_waiting = tx.query_row(
                "SELECT package,item_id,version,catalog_semver,incarnation,code_hash,archive_sha256,generation
                 FROM catalog_installs
                 WHERE package=?1 AND version=?2 AND installed=1
                   AND awaiting_local_check=1 AND revoked_at IS NULL",
                params![expected.package, expected.version],
                WaitingInstall::read,
            ).optional()?;
            if still_waiting.as_ref() != Some(&prepared.row) || marker.pin_denied(expected) {
                return Ok(ConfirmationWrite::Stale);
            }
            write_catalog_install(tx, &prepared.entry, prepared.row.generation, InstallWrite::RepairCopy)?;
            tx.execute(
                "UPDATE catalog_installs SET awaiting_local_check=0 WHERE package=?1 AND version=?2",
                params![expected.package, expected.version],
            )?;
            let replacement = marker.replacement_since_settlement(
                &expected.package, expected.version, prepared.row.generation,
            );
            let reserved_cards = crate::packages::catalog_copies::catch_up_after_catalog_check(
                tx, &expected.package, replacement, self.config().clock.now_ms(), &self.config().schedule,
            )?;
            if marker.settle_version(&expected.package, expected.version) {
                marker.save(tx)?;
            }
            Ok(ConfirmationWrite::Confirmed { reserved_cards })
        })?;
        if matches!(outcome, ConfirmationWrite::Confirmed { .. }) {
            self.shared.signal.bump();
        }
        Ok(outcome)
    }
}

pub(super) fn released_marker(
    tx: &Transaction<'_>,
    expected: &ReleasedCatalogPosition,
) -> Result<Option<Marker>> {
    Ok(Marker::load_released(tx)?.filter(|marker| marker.run_id == expected.run_id))
}
