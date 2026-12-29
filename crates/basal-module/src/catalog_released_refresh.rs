//! Check restored packages against the active Catalog once the user has
//! chosen which automations to keep off, or when none needed a decision.

use super::*;
use basal_core::catalog_consumer::confirmation::{ConfirmationWrite, ReleasedCatalogPosition};
use basal_core::catalog_consumer::held::GenerationEvidence;

#[derive(Default)]
pub(super) struct Refresh {
    unsaved: Option<(ReleasedCatalogPosition, Value)>,
}

impl Refresh {
    pub(super) fn save_retained_denials(&mut self, rt: &Runtime) -> Result<(), Retry> {
        if let Some((position, raw)) = &self.unsaved {
            rt.record_released_catalog_denials(
                position,
                &GenerationEvidence::decode(raw).denials_only(),
            )
            .map_err(|error| Retry::new(None, error))?;
            self.unsaved = None;
        }
        Ok(())
    }

    pub(super) fn save_raw_denials(
        &mut self,
        rt: &Runtime,
        position: ReleasedCatalogPosition,
        raw: &Value,
        evidence: &GenerationEvidence<'_>,
    ) -> Result<Option<ReleasedCatalogPosition>, Retry> {
        match rt.record_released_catalog_denials(&position, evidence) {
            Ok(true) => Ok(Some(position)),
            Ok(false) => Ok(None),
            Err(error) => {
                self.unsaved = Some((position, json!({"active": raw["active"]})));
                Err(Retry::new(None, error))
            }
        }
    }
}

pub(super) struct Read<'a> {
    pub(super) position: &'a ReleasedCatalogPosition,
    pub(super) evidence: GenerationEvidence<'a>,
}

impl Read<'_> {
    /// False means the position was superseded. A package failure cannot
    /// prevent a sibling's confirmation or the ready target's own commit.
    pub(super) fn confirm(
        &self,
        rt: &Runtime,
        transport: &dyn Transport,
        findings: &Mutex<Findings>,
        reply: &GenerationRead,
        wake_filer: &impl Fn(),
        retry: &mut Option<Retry>,
    ) -> Result<bool, Retry> {
        let id = reply
            .active
            .as_ref()
            .map(|active| active.target.generation_id.as_str());
        let Some(candidates) = rt
            .catalog_confirmation_candidates(self.position, &self.evidence)
            .map_err(|error| Retry::new(id, error))?
        else {
            return Ok(false);
        };
        let mut current = true;
        for candidate in candidates {
            let identity = candidate.identity();
            let package = Package {
                name: identity.item_id.clone(),
                version: identity
                    .catalog_semver
                    .clone()
                    .expect("candidate has a catalog version"),
                archive_sha256: identity
                    .archive_sha256
                    .clone()
                    .expect("candidate has an archive digest"),
                manifest_sha256: candidate.manifest_sha256().into(),
                incarnation: None,
                connect_ref: None,
            };
            let result = package
                .fetch(
                    |sha256| wire::read_blob(transport, sha256, MAX_ARCHIVE_BYTES).map(Arc::new),
                    identity.incarnation.clone(),
                )
                .and_then(|(root, _)| {
                    rt.prepare_catalog_confirmation(candidate, root)
                        .map_err(|error| core_failure(&package.name, error))
                })
                .and_then(|prepared| {
                    rt.commit_catalog_confirmation(prepared)
                        .map_err(Failure::from)
                });
            match result {
                Ok(ConfirmationWrite::Confirmed { reserved_cards }) => {
                    if let Some(name) = wire::map_name(&package.name) {
                        lock(findings).package_content.remove(&name);
                    }
                    if reserved_cards {
                        wake_filer();
                    }
                }
                Ok(ConfirmationWrite::Stale) => current = false,
                Err(Failure::Content(refusal)) => {
                    record_package_content(rt, findings, reply, refusal)
                }
                Err(error) => {
                    retry.get_or_insert_with(|| Retry::new(id, error));
                }
            }
        }
        Ok(current)
    }
}

pub(super) struct PackageFinding {
    pub(super) finding: Finding,
    revision: Option<(i64, bool)>,
}

pub(super) fn record_package_content(
    rt: &Runtime,
    findings: &Mutex<Findings>,
    reply: &GenerationRead,
    refusal: Refusal,
) {
    let Some(package) = wire::map_name(&refusal.package) else {
        return;
    };
    let Ok(revision) = rt.catalog_install_revision(&package) else {
        return;
    };
    lock(findings).package_content.insert(
        package,
        PackageFinding {
            finding: Finding {
                generation: reply.generation,
                at_ms: rt.config().clock.now_ms(),
                kind: FindingKind::BadGeneration {
                    field: refusal.field,
                    package: Some(refusal.package),
                },
            },
            revision,
        },
    );
}

pub(super) fn prune_package_content(
    rt: &Runtime,
    findings: &Mutex<Findings>,
    reply: &GenerationRead,
) {
    let revisions: Vec<_> = lock(findings)
        .package_content
        .iter()
        .map(|(name, finding)| (name.clone(), finding.revision))
        .collect();
    if revisions.is_empty() {
        return;
    }
    let listed = reply
        .active
        .iter()
        .map(|active| &active.target)
        .chain(&reply.ready)
        .map(Target::flow_ids)
        .collect::<Result<Vec<_>, _>>()
        .ok();
    let expired: Vec<_> = revisions
        .into_iter()
        .filter_map(|(name, revision)| {
            let not_listed = listed
                .as_ref()
                .is_some_and(|targets| !targets.iter().any(|ids| ids.contains(&name)));
            let changed = rt
                .catalog_install_revision(&name)
                .is_ok_and(|current| current != revision);
            (not_listed || changed).then_some(name)
        })
        .collect();
    let mut health = lock(findings);
    for package in expired {
        health.package_content.remove(&package);
    }
}
