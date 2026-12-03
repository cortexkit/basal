use super::*;
use basal_core::display::{Name, render_name};
use basal_host::catalog::AgentProfile;

/// Cache the display source for each package within one store snapshot.
#[derive(Default)]
pub(super) struct ApprovedDisplays(BTreeMap<String, Option<Arc<Manifest>>>);

impl ApprovedDisplays {
    pub(super) fn get(
        &mut self,
        conn: &rusqlite::Connection,
        package: &str,
    ) -> basal_core::Result<Option<Arc<Manifest>>> {
        if let Some(manifest) = self.0.get(package) {
            return Ok(manifest.clone());
        }
        // Stale catalog status pauses execution without undoing approval.
        // Keep showing the wording from that approved version.
        let text: Option<String> = conn
            .query_row(
                "SELECT v.manifest FROM package_versions v JOIN package_approvals a USING(package,version)
                 WHERE a.package=?1 AND a.state='approved' AND a.code_hash=v.code_hash
                 ORDER BY a.version DESC LIMIT 1",
                [package],
                |r| r.get(0),
            )
            .optional()?;
        let manifest = text
            .as_deref()
            .map(Manifest::parse_stored)
            .transpose()
            .map_err(|e| CoreError::Corrupt(e.to_string()))?
            .filter(|m| m.display.is_some())
            .map(Arc::new);
        self.0.insert(package.to_owned(), manifest.clone());
        Ok(manifest)
    }
}

impl Module {
    pub(super) fn agent_display_profile(&self, id: &str) -> Option<AgentProfile> {
        self.catalog.agent_profile(id).ok().flatten()
    }

    pub(super) fn copy_name(
        &self,
        manifest: &Manifest,
        params: &Value,
        owner: Option<&str>,
        names: &mut BTreeMap<String, Option<String>>,
    ) -> Option<Name> {
        let patterns = manifest.display.as_ref()?.name.as_ref()?;
        let agent_name = owner
            .filter(|_| patterns.iter().any(|pattern| pattern.contains("{agent}")))
            .and_then(|id| {
                names
                    .entry(id.to_owned())
                    .or_insert_with(|| {
                        // A known agent always has an id worth showing. An unknown
                        // agent or failed lookup should not put a guessed name in the copy.
                        self.agent_display_profile(id).map(|profile| {
                            profile
                                .name
                                .filter(|name| !name.is_empty())
                                .unwrap_or_else(|| id.to_owned())
                        })
                    })
                    .as_deref()
            });
        render_name(manifest, params, agent_name)
    }
}
