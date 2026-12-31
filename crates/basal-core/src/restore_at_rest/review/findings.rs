//! Join independent findings to the exact held candidates they were gathered for.

use std::{collections::BTreeMap, fmt};

use super::{
    Evidence, Reason, Review,
    candidates::{Candidate, Candidates, Kind},
    digest::Framed,
};
use crate::Result;

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Permission {
    Cleared = 1,
    Refused = 2,
    Unavailable = 3,
    Unreadable = 4,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Replacement {
    Cleared = 1,
    Refused = 2,
    Unavailable = 3,
    NotRequired = 4,
    /// The replacement check explicitly requires choosing the folder again.
    FolderNeeded = 5,
}

#[derive(Clone)]
pub struct Finding {
    pub(super) flow_id: String,
    pub(super) candidate_digest: [u8; 32],
    pub(super) facts_digest: [u8; 32],
    pub(super) permission: Permission,
    pub(super) replacement: Replacement,
    pub(super) key_confirmed: bool,
}

impl fmt::Debug for Finding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Finding").finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Rejection {
    InvalidSet,
    DigestMismatch,
    ReplacementRequired,
}

impl fmt::Debug for Rejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidSet => "InvalidSet",
            Self::DigestMismatch => "DigestMismatch",
            Self::ReplacementRequired => "ReplacementRequired",
        })
    }
}

pub enum Join {
    Review(Review),
    Rejected(Rejection),
}

impl fmt::Debug for Join {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Review(_) => f.debug_struct("Join::Review").finish_non_exhaustive(),
            Self::Rejected(rejection) => f.debug_tuple("Join::Rejected").field(rejection).finish(),
        }
    }
}

impl Finding {
    fn identity_digest(&self) -> [u8; 32] {
        let mut hash = Framed::new(b"basal-restore-joined-evidence-v1\0");
        hash.field(Some(&self.candidate_digest));
        hash.field(Some(&self.facts_digest));
        hash.field(Some(&[self.permission as u8]));
        hash.field(Some(&[self.replacement as u8]));
        if self.key_confirmed {
            hash.field(Some(b"keys-confirmed"));
        }
        hash.finish()
    }
}

/// A mismatch describes the supplied findings, not a store failure. Return it
/// as a value so the caller can still commit a watermark update recording that
/// a reminder became due or a held instance reached its end.
pub(crate) fn join(candidates: &Candidates, findings: &[Finding]) -> Result<Join> {
    match validate(candidates, findings) {
        Ok(validated) => validated.review().map(Join::Review),
        Err(rejection) => Ok(Join::Rejected(rejection)),
    }
}

pub(super) struct Validated<'a> {
    candidates: &'a Candidates,
    ordered: Vec<&'a Finding>,
}

impl fmt::Debug for Validated<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Validated").finish_non_exhaustive()
    }
}

pub(super) fn validate<'a>(
    candidates: &'a Candidates,
    findings: &'a [Finding],
) -> std::result::Result<Validated<'a>, Rejection> {
    if findings.len() != candidates.rows.len() {
        return Err(Rejection::InvalidSet);
    }
    let mut by_id = BTreeMap::new();
    for finding in findings {
        if by_id.insert(finding.flow_id.as_str(), finding).is_some() {
            return Err(Rejection::InvalidSet);
        }
    }

    let checks_pending = candidates.binding.summary.replacement_checks_pending;
    let mut ordered = Vec::with_capacity(findings.len());
    for row in &candidates.rows {
        let Some(finding) = by_id.remove(row.flow_id.as_str()) else {
            return Err(Rejection::InvalidSet);
        };
        if finding.candidate_digest != row.digest {
            return Err(Rejection::DigestMismatch);
        }
        if finding.replacement == Replacement::NotRequired && checks_pending {
            return Err(Rejection::ReplacementRequired);
        }
        ordered.push(finding);
    }
    Ok(Validated {
        candidates,
        ordered,
    })
}

impl Validated<'_> {
    pub(super) fn review(self) -> Result<Review> {
        let binding = &self.candidates.binding;
        let evidence = self
            .candidates
            .rows
            .iter()
            .zip(&self.ordered)
            .map(|(row, finding)| {
                (
                    row.flow_id.clone(),
                    Evidence {
                        identity_digest: finding.identity_digest(),
                        eligible: row.locally_eligible
                            && finding.permission == Permission::Cleared
                            && matches!(
                                finding.replacement,
                                Replacement::Cleared | Replacement::NotRequired
                            ),
                    },
                )
            })
            .collect();
        let mut review = Review::new_with_veto(
            &binding.summary,
            self.candidates.cutoff,
            &evidence,
            self.candidates.replacement_veto,
        )?;
        for (row, finding) in self.candidates.rows.iter().zip(self.ordered) {
            let timing_unknown =
                row.time.unreadable || finding.permission == Permission::Unreadable;
            if timing_unknown {
                review
                    .extra_facts
                    .get_or_insert_default()
                    .unknown_times
                    .insert(row.flow_id.clone());
                review
                    .reasons
                    .insert(row.flow_id.clone(), Reason::NotVerified);
            }
            if finding.key_confirmed {
                review
                    .extra_facts
                    .get_or_insert_default()
                    .confirmed_keys
                    .insert(row.flow_id.clone());
            }
            // A missed reminder takes precedence for rows whose timing is readable.
            if !timing_unknown
                && let Some(reason @ Reason::NotVerified) = review.reasons.get_mut(&row.flow_id)
            {
                *reason = refusal_reason(row, finding, binding.summary.replacement_checks_pending);
            }
            if review.would_resume.contains(&row.flow_id)
                && let Some(pin) = row.catalog.as_ref().and_then(|facts| facts.pinned.as_ref())
            {
                review
                    .catalog_pins
                    .insert(row.flow_id.clone(), (row.kind, pin.clone()));
            }
        }
        Ok(review)
    }
}

fn refusal_reason(row: &Candidate, finding: &Finding, replacement_checks_pending: bool) -> Reason {
    if row.time.expired {
        Reason::TimeEnded
    } else if row.standing.owner_retired || row.standing.flow_retired {
        Reason::AgentRetired
    } else if row.standing.persona_off {
        Reason::PersonaOff
    } else if replacement_checks_pending && matches!(row.kind, Kind::CatalogCopy | Kind::Packaged) {
        if row.kind == Kind::Packaged && row.registered_package {
            Reason::PackageApprovalRequired
        } else {
            Reason::KindStaysOff
        }
    } else if matches!(row.kind, Kind::CatalogCopy | Kind::CatalogTemplate)
        && row
            .catalog
            .as_ref()
            .is_none_or(|catalog| !catalog.qualified)
    {
        Reason::PackageUnconfirmed
    } else if row.standing.unresolved_grant_loss {
        Reason::PermissionLost
    } else if !row.locally_eligible {
        Reason::NotVerified
    } else if finding.permission == Permission::Refused {
        Reason::PermissionNeeded
    } else if finding.replacement == Replacement::FolderNeeded {
        Reason::FolderNeeded
    } else {
        Reason::NotVerified
    }
}
