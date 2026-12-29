use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{Connection, OptionalExtension, Transaction, params, types::ValueRef};
use serde::{Deserialize, Serialize};

use super::binding::{self, Binding};
use crate::{CoreError, Result};

#[cfg(test)]
mod tests;

pub(super) const KEY: &str = "restore.catalog";
const VERSION: u32 = 1;

#[cfg(test)]
thread_local! {
    pub(crate) static HELD_MARKER_LOADS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackageIdentity {
    pub package: String,
    pub item_id: String,
    pub version: u32,
    // Older Catalog rows can lack the Catalog version or archive digest.
    // Only the baseline permits missing fields, so they cannot match a selection.
    pub catalog_semver: Option<String>,
    pub incarnation: String,
    pub code_hash: [u8; 32],
    pub archive_sha256: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct DeniedPin {
    pub(crate) item_id: String,
    pub(crate) catalog_semver: String,
    pub(crate) archive_sha256: String,
}

impl PackageIdentity {
    pub(crate) fn pin(&self) -> Option<DeniedPin> {
        let semver = self.catalog_semver.as_ref()?;
        let archive = self.archive_sha256.as_ref()?;
        if self.item_id.is_empty() || semver.is_empty() || archive.is_empty() {
            return None;
        }
        Some(DeniedPin {
            item_id: self.item_id.clone(),
            catalog_semver: semver.clone(),
            archive_sha256: archive.clone(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Selection {
    pub(crate) id: String,
    pub(crate) sequence: i64,
    pub(crate) packages: BTreeMap<String, PackageIdentity>,
    pub(crate) pending_withdrawals: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Confirmation {
    pub(crate) id: String,
    pub(crate) sequence: i64,
    pub(crate) packages: BTreeMap<String, PackageIdentity>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Marker {
    version: u32,
    pub(crate) run_id: String,
    pub(crate) baseline: BTreeMap<String, PackageIdentity>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) settled_versions: BTreeMap<String, u32>,
    pub(crate) preparation_sequence: i64,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub(crate) selection: Option<Selection>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub(crate) confirmation: Option<Confirmation>,
    pub(crate) denials: BTreeSet<DeniedPin>,
}

fn corrupt(reason: &str) -> CoreError {
    CoreError::Corrupt(format!("{KEY}: {reason}"))
}

impl Marker {
    /// Reads evidence against a durable binding loaded in the same snapshot.
    pub(crate) fn load_held(conn: &Connection, binding: &Binding) -> Result<Self> {
        #[cfg(test)]
        HELD_MARKER_LOADS.set(HELD_MARKER_LOADS.get() + 1);
        let marker = Self::decode(conn)?.ok_or_else(|| corrupt("missing marker"))?;
        marker.validate(conn, binding, &committed(conn)?)?;
        Ok(marker)
    }

    /// Binding alone suffices to retain new denials. A damaged selection must
    /// not prevent revocations, but cannot authorize a confirmation either.
    pub(crate) fn released_for_denials(tx: &Transaction<'_>) -> Result<Option<Self>> {
        let binding::Evidence::Released(release) = binding::load_binding(tx)? else {
            return Ok(None);
        };
        let marker = Self::decode(tx)?.ok_or_else(|| corrupt("missing marker"))?;
        if marker.run_id != release.run_id() {
            return Err(corrupt("marker belongs to a different restore run"));
        }
        marker.validate_negative_sets()?;
        Ok(Some(marker))
    }

    /// Catalog selection at release, not the current active generation.
    pub(crate) fn load_released(tx: &Transaction<'_>) -> Result<Option<Self>> {
        let Some(marker) = Self::released_for_denials(tx)? else {
            return Ok(None);
        };
        let (sequence, id) = committed(tx)?;
        let release_sequence = marker.release_sequence();
        let release_id = marker.selection.as_ref().map(|selection| &selection.id);
        if sequence < release_sequence
            || (sequence == release_sequence && id.as_ref() != release_id)
        {
            return Err(corrupt("marker does not match the released Catalog"));
        }
        if marker
            .settled_versions
            .iter()
            .any(|(name, version)| name.is_empty() || *version == 0)
        {
            return Err(corrupt("invalid settled version"));
        }
        // A later denial prevents use now, but does not invalidate the
        // historical record of which version was installed at release.
        marker.validate_selection()?;
        Ok(Some(marker))
    }

    fn release_sequence(&self) -> i64 {
        self.selection
            .as_ref()
            .map_or(self.preparation_sequence, |selection| selection.sequence)
    }

    /// Recommitting the same version does not make an old copy update new.
    pub(crate) fn replacement_since_release(
        &self,
        package: &str,
        version: u32,
        generation: i64,
    ) -> bool {
        generation > self.release_sequence()
            && self
                .selection
                .as_ref()
                .and_then(|selection| selection.packages.get(package))
                .or_else(|| self.baseline.get(package))
                .is_some_and(|at_release| at_release.version != version)
    }

    /// A package can change twice while its owner's location is unresolved.
    /// Check the last settled version here, not the owner's release baseline.
    pub(crate) fn replacement_since_settlement(
        &self,
        package: &str,
        version: u32,
        generation: i64,
    ) -> bool {
        generation > self.release_sequence()
            && self
                .settled_versions
                .get(package)
                .is_some_and(|settled| *settled != version)
    }

    pub(crate) fn settle_version(&mut self, package: &str, version: u32) -> bool {
        if self.settled_versions.get(package) == Some(&version) {
            return false;
        }
        self.settled_versions.insert(package.into(), version);
        true
    }

    fn decode(conn: &Connection) -> Result<Option<Self>> {
        // SQLite's TEXT affinity does not exclude blobs. A wrong value type
        // is invalid evidence, not an operational error opening the store.
        let value = conn
            .query_row("SELECT value FROM meta WHERE key=?1", [KEY], |row| {
                Ok(match row.get_ref(0)? {
                    ValueRef::Text(text) => String::from_utf8(text.to_owned()).ok(),
                    _ => None,
                })
            })
            .optional()?;
        let Some(value) = value else { return Ok(None) };
        let value = value.ok_or_else(|| corrupt("expected JSON text"))?;
        let marker: Self = binding::decode(KEY, &value)?;
        if marker.version != VERSION {
            return Err(corrupt("unknown version"));
        }
        Ok(Some(marker))
    }

    fn validate(
        &self,
        conn: &Connection,
        binding: &Binding,
        (sequence, id): &(i64, Option<String>),
    ) -> Result<()> {
        if self.run_id != binding.summary.run_id {
            return Err(corrupt("marker belongs to a different restore run"));
        }
        let selection_id = self.selection.as_ref().map(|selection| &selection.id);
        if id.as_ref() != selection_id || *sequence != self.release_sequence() {
            return Err(corrupt(if self.selection.is_some() {
                "selection does not match catalog progress"
            } else {
                "missing selection for catalog progress"
            }));
        }
        self.validate_selection()?;
        if let Some(confirmation) = &self.confirmation {
            for identity in confirmation.packages.values() {
                if self.identity_denied(conn, identity)? {
                    return Err(corrupt("confirmation includes a denied identity"));
                }
            }
        }
        Ok(())
    }

    fn validate_selection(&self) -> Result<()> {
        if self.preparation_sequence < 0 {
            return Err(corrupt("invalid preparation sequence"));
        }
        if self.baseline.iter().any(|(name, identity)| {
            name != &identity.package || name.is_empty() || identity.version == 0
        }) {
            return Err(corrupt("invalid baseline identity"));
        }
        let Some(selection) = &self.selection else {
            return if self.confirmation.is_none() {
                Ok(())
            } else {
                Err(corrupt("confirmation without selection"))
            };
        };
        if selection.id.is_empty() || selection.sequence <= self.preparation_sequence {
            return Err(corrupt("invalid selection"));
        }
        if selection.packages.iter().any(|(name, identity)| {
            name != &identity.package
                || name.is_empty()
                || identity.version == 0
                || identity.incarnation.is_empty()
                || identity.pin().is_none()
        }) {
            return Err(corrupt("invalid selection identity"));
        }
        if let Some(confirmation) = &self.confirmation {
            if confirmation.id != selection.id || confirmation.sequence != selection.sequence {
                return Err(corrupt("confirmation does not match the selection"));
            }
            for (name, identity) in &confirmation.packages {
                if selection.packages.get(name) != Some(identity) {
                    return Err(corrupt("confirmed identity is outside the selection"));
                }
            }
        }
        Ok(())
    }

    pub(super) fn validate_negative_sets(&self) -> Result<()> {
        if self.denials.iter().any(|pin| {
            pin.item_id.is_empty() || pin.catalog_semver.is_empty() || pin.archive_sha256.is_empty()
        }) {
            return Err(corrupt("incomplete denied pin"));
        }
        if let Some(selection) = &self.selection
            && selection
                .pending_withdrawals
                .iter()
                .any(|name| name.is_empty() || selection.packages.contains_key(name))
        {
            return Err(corrupt("invalid pending withdrawal"));
        }
        Ok(())
    }

    pub(crate) fn pin_denied(&self, identity: &PackageIdentity) -> bool {
        identity
            .pin()
            .is_some_and(|pin| self.denials.contains(&pin))
    }

    pub(crate) fn identity_denied(
        &self,
        conn: &Connection,
        identity: &PackageIdentity,
    ) -> Result<bool> {
        if self.pin_denied(identity) {
            return Ok(true);
        }
        Ok(conn
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM catalog_installs
                WHERE package=?1 AND version=?2 AND revoked_at IS NOT NULL)",
            )?
            .query_row(params![identity.package, identity.version], |row| {
                row.get(0)
            })?)
    }

    pub(crate) fn save(&self, tx: &Transaction<'_>) -> Result<()> {
        binding::save_meta(tx, KEY, &binding::encode(KEY, self)?)
    }

    pub(super) fn save_released(mut self, tx: &Transaction<'_>) -> Result<()> {
        // The last held target can omit packages that are still installed.
        self.baseline = installed(tx)?;
        self.settled_versions = self
            .baseline
            .iter()
            .map(|(name, identity)| (name.clone(), identity.version))
            .collect();
        self.save(tx)
    }
}

fn committed(conn: &Connection) -> Result<(i64, Option<String>)> {
    let progress = conn
        .query_row(
            "SELECT committed, committed_id FROM catalog_generation",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(|error| match error {
            rusqlite::Error::FromSqlConversionFailure(..)
            | rusqlite::Error::InvalidColumnType(..) => corrupt("invalid catalog progress"),
            other => other.into(),
        })?;
    progress
        .filter(|(sequence, _)| *sequence >= 0)
        .ok_or_else(|| corrupt("missing or invalid catalog progress"))
}

pub(crate) fn clear_confirmation_on_open(tx: &Transaction<'_>, binding: &Binding) -> Result<()> {
    let mut marker = match Marker::load_held(tx, binding) {
        Ok(marker) => marker,
        // Catalog evidence does not control whether a held store serves chat.
        Err(CoreError::Corrupt(_)) => return Ok(()),
        Err(error) => return Err(error),
    };
    if marker.confirmation.take().is_some() {
        marker.save(tx)?;
    }
    Ok(())
}

pub(super) struct Preparation {
    sequence: i64,
    prior: Option<Marker>,
    was_held: bool,
}

impl Preparation {
    pub(super) fn read(conn: &Connection, evidence: &binding::Evidence) -> Result<Self> {
        let progress = committed(conn)?;
        let prior = Marker::decode(conn)?;
        if let binding::Evidence::Held(binding) = evidence {
            prior
                .as_ref()
                .ok_or_else(|| corrupt("missing marker"))?
                .validate(conn, binding, &progress)?;
        }
        let sequence = progress.0;
        // A copied row must never look like it was committed after preparation,
        // even if it is historical now and a later target would reuse it.
        if conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM catalog_installs WHERE generation>?1)",
            [sequence],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(corrupt("catalog row generation exceeds committed sequence"));
        }
        Ok(Self {
            sequence,
            prior,
            was_held: matches!(evidence, binding::Evidence::Held(_)),
        })
    }

    pub(super) fn save(self, tx: &Transaction<'_>, run_id: &str) -> Result<()> {
        let (baseline, mut denials) = match self.prior {
            Some(prior) if self.was_held => (prior.baseline, prior.denials),
            prior => (
                installed(tx)?,
                prior.map_or_else(BTreeSet::new, |prior| prior.denials),
            ),
        };
        let mut revoked = tx.prepare(
            "SELECT item_id, catalog_semver, archive_sha256 FROM catalog_installs
             WHERE revoked_at IS NOT NULL AND item_id <> ''
               AND catalog_semver <> '' AND archive_sha256 <> ''",
        )?;
        for pin in revoked.query_map([], |row| {
            Ok(DeniedPin {
                item_id: row.get(0)?,
                catalog_semver: row.get(1)?,
                archive_sha256: row.get(2)?,
            })
        })? {
            denials.insert(pin?);
        }
        tx.execute(
            "UPDATE catalog_generation SET committed_id=NULL, acked=committed",
            [],
        )?;
        Marker {
            version: VERSION,
            run_id: run_id.to_owned(),
            baseline,
            settled_versions: BTreeMap::new(),
            preparation_sequence: self.sequence,
            selection: None,
            confirmation: None,
            denials,
        }
        .save(tx)
    }
}

fn installed(conn: &Connection) -> Result<BTreeMap<String, PackageIdentity>> {
    let mut statement = conn.prepare(
        "SELECT package, item_id, version, catalog_semver, incarnation, code_hash, archive_sha256
         FROM catalog_installs WHERE installed=1",
    )?;
    let rows = statement.query_map([], |row| {
        let package: String = row.get(0)?;
        Ok((
            package.clone(),
            PackageIdentity {
                package,
                item_id: row.get(1)?,
                version: row.get(2)?,
                catalog_semver: row.get(3)?,
                incarnation: row.get(4)?,
                code_hash: row.get(5)?,
                archive_sha256: row.get(6)?,
            },
        ))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}
