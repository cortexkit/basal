use std::collections::BTreeMap;

use super::{
    GenerationEvidence, HeldProgress, HeldState, HeldWriteRefusal, apply_evidence,
    guard_held_catalog_position, guard_held_catalog_write,
};
use crate::Runtime;
use crate::catalog_consumer::{
    Error, InstallWrite, PreparedRoot, Root, catalog_install_changes, check_identity,
    next_sequence, observation_disagrees, progress, write_catalog_install, write_catalog_progress,
};
use crate::restore_at_rest::catalog::{PackageIdentity, Selection};

#[cfg(test)]
mod tests;

#[derive(Debug)]
pub enum HeldCommit {
    Ignored,
    Refused(HeldWriteRefusal),
    Applied {
        position: HeldProgress,
        observation_changed: bool,
        omissions_held: usize,
    },
}

enum Source {
    Ready,
    Active { omissions_held: bool },
}

impl Runtime {
    /// Validate downloaded bytes against the durable hold. A copied row's hash
    /// still binds its version, but only a row committed in this run can supply
    /// an observation. `None` means the caller must abandon the captured read.
    pub fn prepare_held_catalog_root(
        &self,
        expected: &HeldProgress,
        root: Root,
    ) -> Result<Option<PreparedRoot>, Error> {
        let intake = self.catalog_intake(&root)?;
        let reuse = self.store().read(|conn| {
            let tx = conn.unchecked_transaction()?;
            let result =
                match guard_held_catalog_position(&tx, expected)? {
                    Ok(state) => check_identity(&tx, &root, &intake.hash).map(|stored| {
                        Some(stored.is_some_and(|generation| {
                            generation > state.marker.preparation_sequence
                        }))
                    }),
                    Err(_) => Ok(None),
                };
            tx.commit()?;
            Ok(result)
        })??;
        reuse
            .map(|reuse| self.finish_catalog_preparation(root, intake, reuse))
            .transpose()
    }

    /// Commit the one ready target from this read, without touching copies.
    /// The caller must have saved the read's evidence and verified its archives
    /// before preparing these roots.
    pub fn commit_held_catalog_generation(
        &self,
        expected: &HeldProgress,
        id: &str,
        roots: &[PreparedRoot],
        read: &GenerationEvidence<'_>,
    ) -> Result<HeldCommit, Error> {
        self.commit_held_generation(expected, id, roots, read, Source::Ready)
    }

    /// Commit a different in-force generation when no ready target is listed.
    /// The same read can confirm the new selection without another Catalog read.
    pub fn commit_held_active_catalog_generation(
        &self,
        expected: &HeldProgress,
        id: &str,
        roots: &[PreparedRoot],
        read: &GenerationEvidence<'_>,
        omissions_held: bool,
    ) -> Result<HeldCommit, Error> {
        self.commit_held_generation(expected, id, roots, read, Source::Active { omissions_held })
    }

    fn commit_held_generation(
        &self,
        expected: &HeldProgress,
        id: &str,
        roots: &[PreparedRoot],
        read: &GenerationEvidence<'_>,
        source: Source,
    ) -> Result<HeldCommit, Error> {
        self.store().write(|tx| {
            let HeldState {
                position,
                mut marker,
            } = match guard_held_catalog_write(tx, expected)? {
                Ok(state) => state,
                Err(refusal) => return Ok(Ok(HeldCommit::Refused(refusal))),
            };
            if position.progress.committed_id.as_deref() == Some(id) {
                return Ok(Ok(HeldCommit::Ignored));
            }
            let sequence = next_sequence(&position.progress)?;
            let previous = marker.selection.take();
            let selection = match new_selection(id, sequence, roots, previous.as_ref()) {
                Ok(selection) => selection,
                Err(error) => return Ok(Err(error)),
            };
            let matches = match source {
                Source::Ready => read.ready_matches_selection(&selection),
                Source::Active { .. } => read.active_only_matches_selection(&selection),
            };
            if !matches {
                return Ok(Err(Error::content(
                    "closure",
                    "read does not match the prepared generation",
                )));
            }
            let tracking = crate::restore_at_rest::undo::tracking_first_use(tx)?;
            let mut changed = tracking
                && previous.as_ref().is_some_and(|previous| {
                    previous.packages != selection.packages
                        || previous.pending_withdrawals != selection.pending_withdrawals
                });

            let copied_through = marker.preparation_sequence;
            let mut writes = Vec::with_capacity(roots.len());
            let mut observation_changed = false;
            for entry in roots {
                let write = match check_identity(tx, &entry.root, &entry.hash) {
                    Ok(Some(generation)) if generation <= copied_through => {
                        InstallWrite::RepairCopy
                    }
                    Ok(Some(_)) => InstallWrite::Reuse,
                    Ok(None) => InstallWrite::Insert,
                    Err(Error::Store(error)) => return Err(error),
                    Err(error) => return Ok(Err(error)),
                };
                writes.push(write);
                if !observation_changed && let Some(observed) = &entry.observed {
                    observation_changed =
                        observation_disagrees(tx, observed, Some(copied_through))?;
                }
            }
            // Copied installed rows count for the empty-ready acknowledgement
            // rule, but none of their metadata is read for package verification.
            let had_installs = roots.is_empty()
                && tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM catalog_installs WHERE installed=1)",
                    [],
                    |row| row.get::<_, bool>(0),
                )?;
            for (entry, write) in roots.iter().zip(writes) {
                if tracking && !changed {
                    changed = catalog_install_changes(tx, entry, write)?;
                }
                write_catalog_install(tx, entry, sequence, write)?;
            }
            let no_ack_needed =
                matches!(source, Source::Active { .. }) || (roots.is_empty() && !had_installs);
            write_catalog_progress(tx, sequence, id, no_ack_needed)?;
            marker.selection = Some(selection);
            marker.confirmation = None;
            let omissions_held = match source {
                Source::Ready => 0,
                Source::Active { omissions_held } => {
                    apply_evidence(tx, &mut marker, read, omissions_held)?.1
                }
            };
            marker.save(tx)?;
            if changed {
                crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
            }
            Ok(Ok(HeldCommit::Applied {
                position: HeldProgress {
                    run_id: position.run_id,
                    progress: progress(tx)?,
                },
                observation_changed,
                omissions_held,
            }))
        })?
    }
}

fn new_selection(
    id: &str,
    sequence: i64,
    roots: &[PreparedRoot],
    previous: Option<&Selection>,
) -> Result<Selection, Error> {
    let mut packages = BTreeMap::new();
    for entry in roots {
        let root = &entry.root;
        let identity = PackageIdentity {
            package: root.package.clone(),
            version: root.version,
            item_id: root.item_id.clone(),
            catalog_semver: Some(root.catalog_semver.clone()),
            incarnation: root.incarnation.clone(),
            code_hash: entry.hash,
            archive_sha256: Some(root.archive_sha256.clone()),
        };
        if identity.pin().is_none() {
            return Err(Error::content(
                "closure",
                "generation has an incomplete pin",
            ));
        }
        if packages.insert(root.package.clone(), identity).is_some() {
            return Err(Error::content("id", "generation repeats a package"));
        }
    }
    let mut pending_withdrawals = previous
        .map(|selection| selection.pending_withdrawals.clone())
        .unwrap_or_default();
    pending_withdrawals.retain(|name| !packages.contains_key(name));
    Ok(Selection {
        id: id.into(),
        sequence,
        packages,
        pending_withdrawals,
    })
}
