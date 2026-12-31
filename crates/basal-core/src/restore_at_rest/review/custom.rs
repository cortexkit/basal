//! On another computer only an independently valid local install rule can
//! stand in for a new card. The backup proves what was installed, not consent.

use std::{sync::Arc, time::Instant};

use basal_host::{
    Catalog,
    builtins::review_catalog_until,
    install_settings::{InstallSettings, WorkspaceAuthority},
};

use super::{
    Checks, Kind, Owner, Permission, Replacement, Snapshot, candidates::Candidate, digest::Framed,
};
use crate::{
    Manifest, Result, Runtime, Store, authorize::ShellDenylist, install,
    install_policy::PolicyIntake,
};

#[cfg(test)]
mod tests;

struct Destination<'a> {
    store: &'a Store,
    catalog: &'a Arc<dyn Catalog>,
    denylist: &'a ShellDenylist,
    settings: Option<&'a InstallSettings>,
    workspaces: &'a dyn WorkspaceAuthority,
    deadline: Instant,
}

impl Snapshot {
    /// Gather only the ordinary rows that require a destination check. The
    /// handler joins these with package checks and verifies residence separately.
    pub fn replacement_custom_checks(
        &self,
        runtime: &Runtime,
        settings: Option<&InstallSettings>,
        workspaces: &dyn WorkspaceAuthority,
        deadline: Instant,
    ) -> Result<Vec<([u8; 32], Checks)>> {
        if !self.replacement_checks_pending() {
            return Ok(Vec::new());
        }
        let destination = Destination {
            store: runtime.store(),
            catalog: &runtime.shared.catalog,
            denylist: &runtime.config().shell_denylist,
            settings,
            workspaces,
            deadline,
        };
        self.candidates
            .rows
            .iter()
            .filter(|row| row.kind == Kind::Ordinary)
            .map(|row| Ok((row.digest, destination.check(row)?)))
            .collect()
    }
}

impl Destination<'_> {
    fn check(&self, row: &Candidate) -> Result<Checks> {
        let mut facts = Framed::new(b"basal-restore-custom-permission-v1\0");
        let permission = self.permission(row, &mut facts)?;
        Ok(Checks {
            facts_digest: facts.finish(),
            permission,
            key_confirmed: false,
            replacement: match permission {
                Permission::Cleared => Replacement::Cleared,
                Permission::Refused => Replacement::Refused,
                Permission::Unavailable | Permission::Unreadable => Replacement::Unavailable,
            },
        })
    }

    fn permission(&self, row: &Candidate, facts: &mut Framed) -> Result<Permission> {
        if !row.locally_eligible || Instant::now() >= self.deadline {
            return Ok(Permission::Unavailable);
        }
        let (Some(saved), Owner::Agent(owner)) = (&row.custom, &row.standing.owner) else {
            return Ok(Permission::Refused);
        };
        if !crate::agent_retirement::is_agent(owner)
            || owner != &saved.author
            || saved.loop_override
        {
            return Ok(Permission::Refused);
        }
        let Some(text) = &row.manifest else {
            return Ok(Permission::Unavailable);
        };
        let Ok(manifest) = Manifest::parse_stored(text) else {
            return Ok(Permission::Refused);
        };
        if manifest.id != row.flow_id
            || Some(manifest.version) != row.approved_version
            || manifest
                .secrets
                .as_ref()
                .is_some_and(|keys| !keys.is_empty())
        {
            return Ok(Permission::Refused);
        }
        let Some(settings) = self.settings else {
            return Ok(Permission::Unavailable);
        };
        let validation = {
            let (manifest, owner) = (manifest.clone(), owner.clone());
            let (catalog, denylist) = (Arc::clone(self.catalog), self.denylist.clone());
            review_catalog_until(self.deadline, move || {
                install::validate_with_policies(
                    &manifest,
                    &owner,
                    catalog.as_ref(),
                    &denylist,
                    false,
                )
            })
        };
        let validation = match validation {
            Some(Ok(validation)) => validation,
            Some(Err(error)) if install::catalog_validation_unavailable(&error) => {
                return Ok(Permission::Unavailable);
            }
            Some(Err(_)) => return Ok(Permission::Refused),
            None => return Ok(Permission::Unavailable),
        };
        let policy = PolicyIntake::read(&manifest, owner, Some(settings.clone()), self.workspaces);
        if policy.workspace_unread() || Instant::now() >= self.deadline {
            return Ok(Permission::Unavailable);
        }
        // All provider reads precede this short local lookup. A different
        // project in the same workspace must invalidate the review too.
        let decision = self
            .store
            .read(|conn| policy.decide(conn, &manifest, owner, validation.changes_elsewhere))?;
        facts.field(policy.verified_project().map(str::as_bytes));
        facts.field(decision.rule.map(|rule| rule.as_str().as_bytes()));
        Ok(if decision.rule.is_some() {
            Permission::Cleared
        } else {
            Permission::Refused
        })
    }
}
