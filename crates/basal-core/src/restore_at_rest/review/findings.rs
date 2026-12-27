//! Join independent findings to the exact held candidates they were gathered for.

use std::{collections::BTreeMap, fmt};

use super::{Evidence, Review, candidates::Candidates, digest::Framed};
use crate::Result;

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Permission {
    Cleared = 1,
    Refused = 2,
    Unavailable = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Replacement {
    Cleared = 1,
    Refused = 2,
    Unavailable = 3,
    NotRequired = 4,
}

#[derive(Clone)]
pub(crate) struct Finding {
    pub(crate) flow_id: String,
    pub(crate) candidate_digest: [u8; 32],
    pub(crate) facts_digest: [u8; 32],
    pub(crate) permission: Permission,
    pub(crate) replacement: Replacement,
}

impl fmt::Debug for Finding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Finding").finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rejection {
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

pub(crate) enum Join {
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
    if findings.len() != candidates.rows.len() {
        return Ok(Join::Rejected(Rejection::InvalidSet));
    }
    let mut by_id = BTreeMap::new();
    for finding in findings {
        if by_id.insert(finding.flow_id.as_str(), finding).is_some() {
            return Ok(Join::Rejected(Rejection::InvalidSet));
        }
    }

    let summary = &candidates.binding.summary;
    let mut evidence = BTreeMap::new();
    for row in &candidates.rows {
        let Some(finding) = by_id.remove(row.flow_id.as_str()) else {
            return Ok(Join::Rejected(Rejection::InvalidSet));
        };
        if finding.candidate_digest != row.digest {
            return Ok(Join::Rejected(Rejection::DigestMismatch));
        }
        if finding.replacement == Replacement::NotRequired && summary.replacement_checks_pending {
            return Ok(Join::Rejected(Rejection::ReplacementRequired));
        }
        evidence.insert(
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
        );
    }

    let cutoff = candidates.binding.watermark.effective_cutoff(summary);
    Review::new(summary, cutoff, &evidence).map(Join::Review)
}
