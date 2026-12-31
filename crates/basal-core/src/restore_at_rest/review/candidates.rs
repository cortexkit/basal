//! Local evidence for the flows listed in the stored restore summary.

use std::fmt;

use rusqlite::{
    Row, Transaction,
    types::{FromSql, ValueRef},
};

use crate::catalog_consumer::held::release::{
    ReleaseEvidence,
    set::{CatalogEvidenceEpoch, CatalogPackageEvidence},
};
use crate::{CoreError, Result, Store};

#[cfg(test)]
use super::super::binding::{self, Evidence};
use super::super::{binding::Binding, serving::validate_serving};
use super::digest;

mod catalog;
pub(super) mod standing;
#[cfg(test)]
pub(super) mod tests;
pub(super) mod time;

pub use standing::Owner;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Ordinary,
    Packaged,
    CatalogCopy,
    CatalogTemplate,
}

pub(crate) struct Candidate {
    pub(crate) flow_id: String,
    pub(super) manifest: Option<String>,
    pub(super) instance_settings: Option<time::InstanceSettings>,
    pub(super) custom: Option<CustomInstall>,
    pub(crate) kind: Kind,
    pub(crate) package: Option<String>,
    pub(super) registered_package: bool,
    pub(crate) approved_version: Option<u32>,
    pub(crate) standing: standing::Facts,
    pub(crate) time: time::Facts,
    pub(crate) catalog: Option<CatalogPackageEvidence>,
    pub(crate) locally_eligible: bool,
    pub(crate) digest: [u8; 32],
}

impl fmt::Debug for Candidate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Candidate").finish_non_exhaustive()
    }
}

pub(crate) struct Candidates {
    pub(crate) binding: Box<Binding>,
    pub(super) cutoff: i64,
    pub(crate) rows: Vec<Candidate>,
    pub(super) replacement_veto: bool,
}

impl fmt::Debug for Candidates {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Candidates").finish_non_exhaustive()
    }
}

pub(super) struct LocalCandidate {
    pub(super) flow_id: String,
    pub(super) manifest: Option<String>,
    pub(super) custom: Option<CustomInstall>,
    pub(super) kind: Kind,
    pub(super) package: Option<String>,
    pub(super) approved_version: Option<u32>,
    pub(super) standing: standing::Facts,
    pub(super) time: time::Facts,
    pub(super) registered_package: bool,
    pub(super) flow_params: Option<String>,
    pub(super) instance_settings: Option<time::InstanceSettings>,
    pub(super) copy: Option<CopySettings>,
}

// Neither the author of the installed version nor its exception to the event
// loop check is part of the script and manifest hash. An operator can also
// install a version on behalf of the owner, so the two identities can differ.
pub(super) struct CustomInstall {
    pub(super) author: String,
    pub(super) loop_override: bool,
}

impl fmt::Debug for LocalCandidate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalCandidate").finish_non_exhaustive()
    }
}

pub(super) struct CopySettings {
    pub(super) version: Option<u32>,
    pub(super) install_id: Option<String>,
    pub(super) params: Option<String>,
}

impl LocalCandidate {
    fn finish(self, binding: &Binding, catalog: Option<CatalogPackageEvidence>) -> Candidate {
        let locally_eligible = self
            .standing
            .allows(self.approved_version, self.registered_package)
            && self.time.allows()
            && (!catalog::is_catalog(self.kind) || catalog.as_ref().is_some_and(|c| c.qualified));
        let digest = digest::candidate(binding, &self, catalog.as_ref(), locally_eligible);
        Candidate {
            flow_id: self.flow_id,
            manifest: self.manifest,
            instance_settings: self.instance_settings,
            custom: self.custom,
            kind: self.kind,
            package: self.package,
            registered_package: self.registered_package,
            approved_version: self.approved_version,
            standing: self.standing,
            time: self.time,
            catalog,
            locally_eligible,
            digest,
        }
    }
}

/// Read the held set in the caller's transaction. No held binding is distinct
/// from a valid held binding with zero rows.
/// Capture the Catalog epoch before establishing a read snapshot, or on entry
/// to a transaction that already holds SQLite's writer.
#[cfg(test)]
pub(crate) fn read(
    store: &Store,
    tx: &Transaction<'_>,
    epoch: CatalogEvidenceEpoch,
) -> Result<Option<Candidates>> {
    let Evidence::Held(binding) = binding::load_binding(tx)? else {
        return Ok(None);
    };
    let cutoff = binding.watermark.effective_cutoff(&binding.summary);
    read_bound(store, tx, epoch, binding, cutoff, None).map(Some)
}

/// Read candidates using the binding already validated in this transaction.
pub(super) fn read_bound(
    store: &Store,
    tx: &Transaction<'_>,
    epoch: CatalogEvidenceEpoch,
    binding: Box<Binding>,
    cutoff: i64,
    evidence: Option<ReleaseEvidence<'_>>,
) -> Result<Candidates> {
    validate_serving(tx, &binding)?;
    let replacement_veto = crate::replacement::veto_for_run(tx, &binding.summary.run_id)?;

    let mut statement = tx.prepare_cached(
        "SELECT f.package, f.approved_version,
                c.flow_id IS NOT NULL,
                EXISTS (SELECT 1 FROM package_versions p
                        WHERE p.package=f.package AND p.version=f.approved_version),
                EXISTS (SELECT 1 FROM template_instances t WHERE t.flow_id=f.flow_id)
                 AND EXISTS (SELECT 1 FROM catalog_installs i WHERE i.package=f.package),
                f.params, c.version, c.serving_install_id, c.params, i.author, i.loop_override,
                 i.manifest,
                 (SELECT manifest FROM package_versions p
                  WHERE p.package=f.package AND p.version=f.approved_version),
                 (SELECT manifest FROM catalog_installs c
                  WHERE c.package=f.package AND c.version=f.approved_version)
         FROM flows f LEFT JOIN catalog_copies c USING (flow_id)
         LEFT JOIN installs i ON f.package IS NULL AND i.flow_id=f.flow_id AND i.version=f.approved_version
         WHERE f.flow_id=?1",
    )?;
    let times = time::ReviewTimes::new(&binding, cutoff);
    let mut rows = Vec::with_capacity(binding.summary.held_flow_ids.len());
    for flow_id in &binding.summary.held_flow_ids {
        let mut query = statement.query([flow_id])?;
        let row = query
            .next()?
            .ok_or_else(|| CoreError::Corrupt("missing restore candidate flow".into()))?;
        rows.push(candidate(
            tx,
            flow_id,
            row,
            &times,
            !binding.summary.replacement_checks_pending,
        )?);
    }
    let evidence = catalog::read(store, tx, &binding, epoch, evidence, &rows)?;
    let rows = rows
        .into_iter()
        .map(|row| {
            let catalog = row
                .package
                .as_ref()
                .filter(|_| catalog::is_catalog(row.kind))
                .and_then(|package| evidence.get(&(package.clone(), row.approved_version)))
                .cloned();
            row.finish(&binding, catalog)
        })
        .collect();
    Ok(Candidates {
        binding,
        cutoff,
        rows,
        replacement_veto,
    })
}

fn candidate(
    tx: &Transaction<'_>,
    flow_id: &str,
    row: &Row<'_>,
    times: &time::ReviewTimes<'_>,
    own_computer: bool,
) -> Result<LocalCandidate> {
    const INVALID_VERSION: &str = "invalid restore candidate approved version";
    let package: Option<String> = decode_field(row, 0, "invalid restore candidate package")?;
    let approved_version = decode_field(row, 1, INVALID_VERSION)?;
    if approved_version == Some(0) {
        return Err(CoreError::Corrupt(INVALID_VERSION.into()));
    }

    let catalog_copy = decode_field(row, 2, "invalid restore candidate copy presence")?;
    let registered_package = decode_field(row, 3, "invalid restore candidate package presence")?;
    let catalog_template = decode_field(row, 4, "invalid restore candidate template presence")?;
    let kind = match (catalog_copy, registered_package, catalog_template) {
        (true, _, _) => Kind::CatalogCopy,
        (_, true, _) => Kind::Packaged,
        (_, _, true) => Kind::CatalogTemplate,
        _ if package.is_some() => Kind::Packaged,
        _ => Kind::Ordinary,
    };

    let flow_params = decode_field(row, 5, "invalid restore candidate flow params")?;
    let copy = if catalog_copy {
        const INVALID_COPY: &str = "invalid restore candidate copy settings";
        let version = decode_field(row, 6, INVALID_COPY)?;
        if version == Some(0) {
            return Err(CoreError::Corrupt(INVALID_COPY.into()));
        }
        Some(CopySettings {
            version,
            install_id: decode_field(row, 7, INVALID_COPY)?,
            params: decode_field(row, 8, INVALID_COPY)?,
        })
    } else {
        None
    };
    let manifest_field = match kind {
        Kind::Ordinary => 11,
        Kind::Packaged => 12,
        Kind::CatalogCopy | Kind::CatalogTemplate => 13,
    };
    let unreadable_manifest = match row.get_ref(manifest_field)? {
        ValueRef::Null => false,
        value => value.as_str().ok().is_none_or(|text| {
            serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(text).is_err()
        }),
    };
    // Standing's Catalog query uses manifest JSON to recognize a template.
    // Do not hand unreadable payloads to it, but still read the other facts.
    let (standing, manifest) = standing::read(
        tx,
        flow_id,
        package.as_deref(),
        approved_version,
        unreadable_manifest,
    )?;
    let (mut time, instance_settings) = times.read(tx, flow_id, manifest.as_deref())?;
    time.unreadable |= unreadable_manifest;
    let manifest = if own_computer
        && kind == Kind::Ordinary
        && !unreadable_manifest
        && manifest.is_none()
        && standing.current.as_ref().is_some_and(|pin| pin.denied)
    {
        // A denied identity cannot serve, but it still names an approved
        // saved version whose key status is independent of that denial.
        decode_field(row, 11, "invalid restore install manifest")?
    } else {
        manifest
    };
    let custom = match decode_field(row, 9, "invalid restore install author")? {
        Some(author) => Some(CustomInstall {
            author,
            loop_override: decode_field(row, 10, "invalid restore loop override")?,
        }),
        None => None,
    };
    Ok(LocalCandidate {
        flow_id: flow_id.into(),
        manifest,
        custom,
        kind,
        package,
        approved_version,
        standing,
        time,
        registered_package,
        flow_params,
        instance_settings,
        copy,
    })
}

fn decode_field<T: FromSql>(row: &Row<'_>, index: usize, message: &'static str) -> Result<T> {
    row.get(index)
        .map_err(|_| CoreError::Corrupt(message.into()))
}
