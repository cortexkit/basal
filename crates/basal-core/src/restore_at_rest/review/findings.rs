//! Join independent findings to the exact held candidates they were gathered for.

use std::{collections::BTreeMap, fmt};

use super::{Evidence, Review, candidates::Candidates, digest::Framed};
use crate::Result;

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Permission {
    Cleared = 1,
    Refused = 2,
    Unavailable = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Replacement {
    Cleared = 1,
    Refused = 2,
    Unavailable = 3,
    NotRequired = 4,
}

#[derive(Clone)]
pub struct Finding {
    pub flow_id: String,
    pub candidate_digest: [u8; 32],
    pub facts_digest: [u8; 32],
    pub permission: Permission,
    pub replacement: Replacement,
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
            .zip(self.ordered)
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
        let cutoff = binding.watermark.effective_cutoff(&binding.summary);
        Review::new(&binding.summary, cutoff, &evidence)
    }
}
