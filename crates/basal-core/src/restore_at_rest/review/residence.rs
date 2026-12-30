//! A restored ownership row is not evidence that the Fonso still lives here.

use super::{
    CandidateDescriptor, Finding, Owner, Permission, Replacement, Snapshot, digest::Framed,
};
use basal_host::{residence, transport::Transport};
use std::time::Instant;

/// Independent permission and replacement evidence, before checking residence.
pub struct Checks {
    pub facts_digest: [u8; 32],
    pub permission: Permission,
    pub replacement: Replacement,
    /// The vault confirmed every required key on this copied installation.
    pub key_confirmed: bool,
}

fn fonso(owner: &Owner) -> Option<&str> {
    match owner {
        Owner::Agent(id) if crate::agent_retirement::is_agent(id) => Some(id),
        _ => None,
    }
}

impl Snapshot {
    /// Gather outside the store lock, once for display and again before committing
    /// a choice. A new claim for the same Fonso also invalidates the old review.
    pub fn gather(
        &self,
        transport: &dyn Transport,
        deadline: Instant,
        mut check: impl FnMut(&CandidateDescriptor<'_>) -> Checks,
    ) -> Vec<Finding> {
        let rows: Vec<_> = self
            .candidates()
            .map(|row| {
                let checks = check(&row);
                (row, checks)
            })
            .collect();
        let homes = residence::confirmed_here(
            transport,
            rows.iter().filter_map(|(row, _)| fonso(row.owner)),
            deadline,
        );
        rows.into_iter()
            .map(|(row, checks)| {
                let mut finding = Finding {
                    flow_id: row.flow_id.into(),
                    candidate_digest: row.digest,
                    facts_digest: checks.facts_digest,
                    permission: checks.permission,
                    replacement: checks.replacement,
                    key_confirmed: checks.key_confirmed,
                };
                if let Some(id) = fonso(row.owner) {
                    let epoch = homes.get(id).map(|epoch| epoch.to_le_bytes());
                    let mut hash = Framed::new(b"basal-restore-home-v1\0");
                    hash.field(Some(&checks.facts_digest));
                    hash.field(epoch.as_ref().map(|bytes| bytes.as_slice()));
                    finding.facts_digest = hash.finish();
                    if epoch.is_none() && finding.permission == Permission::Cleared {
                        finding.permission = Permission::Unavailable;
                    }
                }
                finding
            })
            .collect()
    }
}
