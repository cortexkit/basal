use super::*;
use basal_core::display::{Name, approved_source, render_name};
use basal_host::catalog::AgentProfile;

/// Cache the display source for each package, and version approved for a copy
/// of it, within one store snapshot.
#[derive(Default)]
pub(super) struct ApprovedDisplays(BTreeMap<(String, Option<u32>), Option<Arc<Manifest>>>);

impl ApprovedDisplays {
    pub(super) fn get(
        &mut self,
        conn: &rusqlite::Connection,
        package: &str,
        version: Option<u32>,
    ) -> basal_core::Result<Option<Arc<Manifest>>> {
        let key = (package.to_owned(), version);
        if let Some(manifest) = self.0.get(&key) {
            return Ok(manifest.clone());
        }
        let manifest = approved_source(conn, package, version)?
            .as_deref()
            .map(Manifest::parse_stored)
            .transpose()
            .map_err(|e| CoreError::Corrupt(e.to_string()))?
            .filter(|m| m.display.is_some())
            .map(Arc::new);
        self.0.insert(key, manifest.clone());
        Ok(manifest)
    }
}

impl Module {
    pub(super) fn agent_display_profile(&self, id: &str) -> Option<AgentProfile> {
        self.catalog.agent_profile(id).ok().flatten()
    }
}

pub(super) fn copy_name(
    manifest: &Manifest,
    params: &Value,
    owner: Option<&str>,
    names: &mut BTreeMap<String, Option<String>>,
    profile: impl FnOnce(&str) -> Option<AgentProfile>,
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
                    profile(id).map(|profile| {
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
