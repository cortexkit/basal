use std::{collections::BTreeSet, time::Instant};

use basal_host::{
    install_settings::{InstallSettings, WorkspaceAuthority},
    transport::Transport,
};

use super::{Checks, Kind, OwnKeyCache, Permission, Replacement, Snapshot};
use crate::{Manifest, Result, Runtime};

impl Snapshot {
    /// Gather a permission and replacement check for every held candidate.
    /// Residence is gathered separately using the same deadline.
    pub fn restoration_checks(
        &self,
        runtime: &Runtime,
        transport: &dyn Transport,
        settings: Option<&InstallSettings>,
        workspaces: &dyn WorkspaceAuthority,
        deadline: Instant,
        key_cache: &OwnKeyCache,
    ) -> Result<Vec<([u8; 32], Checks)>> {
        if !self.replacement_checks_pending() {
            return self.own_computer_checks(runtime.store(), transport, deadline, key_cache);
        }

        let mut checks = self.replacement_custom_checks(runtime, settings, workspaces, deadline)?;
        checks.extend(self.catalog_watch_checks(runtime, deadline));
        checks.extend(self.candidates().filter_map(|row| match row.kind {
            Kind::Ordinary | Kind::CatalogTemplate => None,
            Kind::Packaged | Kind::CatalogCopy => Some((
                row.digest,
                Checks {
                    facts_digest: [0; 32],
                    permission: Permission::Unavailable,
                    replacement: Replacement::Unavailable,
                    key_confirmed: false,
                },
            )),
        }));
        let unreadable: BTreeSet<_> = self
            .candidates
            .rows
            .iter()
            .filter(|row| {
                row.manifest
                    .as_deref()
                    .is_some_and(|text| Manifest::parse_stored(text).is_err())
            })
            .map(|row| row.digest)
            .collect();
        for (digest, check) in &mut checks {
            if unreadable.contains(digest) {
                check.permission = Permission::Unreadable;
            }
        }
        Ok(checks)
    }
}
