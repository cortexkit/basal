//! Recheck a Catalog watch against its saved bindings, not the current defaults.

use std::{
    sync::{Arc, OnceLock},
    time::Instant,
};

use basal_host::{
    Catalog,
    builtins::{TemplateRoot, review_folders_until},
    project_folders::ProjectFolders,
};
use serde_json::Value;

use super::{
    Checks, Kind, Owner, Permission, Replacement, Snapshot, candidates::Candidate, digest::Framed,
};
use crate::{
    Manifest, Runtime, project_folders,
    templates::{self, Parameter},
};

#[cfg(test)]
mod tests;

struct Folders {
    catalog: Arc<dyn Catalog>,
    projects: OnceLock<Option<ProjectFolders>>,
}

impl Snapshot {
    /// Only Catalog templates have both a per-instance binding and a fresh
    /// package confirmation. Registered packages need their own local approval.
    pub fn catalog_watch_checks(
        &self,
        runtime: &Runtime,
        deadline: Instant,
    ) -> Vec<([u8; 32], Checks)> {
        let folders = Arc::new(Folders {
            catalog: runtime.shared.catalog.clone(),
            projects: OnceLock::new(),
        });
        self.candidates
            .rows
            .iter()
            .filter(|row| row.kind == Kind::CatalogTemplate)
            .map(|row| {
                let result = check(row, &folders, self.effective_cutoff(), deadline);
                (row.digest, result)
            })
            .collect()
    }
}

fn check(row: &Candidate, folders: &Arc<Folders>, now: i64, deadline: Instant) -> Checks {
    let mut facts = Framed::new(b"basal-restore-watch-v1\0");
    let result = if !row.locally_eligible || Instant::now() >= deadline {
        Err(Replacement::Unavailable)
    } else {
        validate(row, folders, now, deadline)
    };
    let replacement = match result {
        Ok(bounds) => {
            for root in bounds {
                facts.field(Some(root.param.as_bytes()));
                for folder in root.under {
                    facts.field(Some(folder.as_bytes()));
                }
                facts.field(None);
            }
            Replacement::Cleared
        }
        Err(reason) => reason,
    };
    Checks {
        facts_digest: facts.finish(),
        permission: match replacement {
            Replacement::Unavailable => Permission::Unavailable,
            Replacement::Refused => Permission::Refused,
            _ => Permission::Cleared,
        },
        key_confirmed: false,
        replacement,
    }
}

fn validate(
    row: &Candidate,
    folders: &Arc<Folders>,
    now: i64,
    deadline: Instant,
) -> Result<Vec<TemplateRoot>, Replacement> {
    let (Some(package), Some(text), Some(saved), Owner::Agent(owner), Some(end)) = (
        &row.package,
        &row.manifest,
        &row.instance_settings,
        &row.standing.owner,
        row.time.bound_end,
    ) else {
        return Err(Replacement::Refused);
    };
    let manifest = Manifest::parse_stored(text).map_err(|_| Replacement::Refused)?;
    if manifest.id != *package
        || Some(manifest.version) != row.approved_version
        || !templates::agent_instantiable(&manifest)
        || !crate::agent_retirement::is_agent(owner)
    {
        return Err(Replacement::Refused);
    }
    let lifetime = templates::policy(&manifest)
        .and_then(|policy| policy.lifetime())
        .map_err(|_| Replacement::Refused)?;
    templates::check_moved_lifetime(
        end.end_ms.unwrap_or(templates::NO_INSTANCE_END),
        lifetime,
        now,
        true,
    )
    .map_err(|_| Replacement::Refused)?;
    let params: Value = serde_json::from_str(&saved.params).map_err(|_| Replacement::Refused)?;
    if !params.is_object()
        || templates::canonical_params(&params) != saved.params
        || templates::instance_id(package, owner, &params) != row.flow_id
    {
        return Err(Replacement::Refused);
    }
    let guards: Vec<TemplateRoot> =
        serde_json::from_str(&saved.grant_guards).map_err(|_| Replacement::Refused)?;
    let declarations = templates::declarations(&manifest).map_err(|_| Replacement::Refused)?;
    let paths = declarations
        .values()
        .any(|d| matches!(d, Parameter::Path { .. } | Parameter::Repo { .. }));
    if manifest
        .roots()
        .iter()
        .any(|(_, path)| !templates::is_placeholder(path))
    {
        return Err(Replacement::Refused);
    }
    if !paths {
        if !guards.is_empty() || !manifest.roots().is_empty() {
            return Err(Replacement::Refused);
        }
        return check_bindings(&manifest, params, guards, now, &ProjectFolders::default());
    }
    // Neither a registry call nor an unresponsive drive may hold up a review.
    // A project list is shared only within this single request.
    let folders = Arc::clone(folders);
    review_folders_until(deadline, move || {
        let empty = ProjectFolders::default();
        let projects = if project_folders::needed(&manifest) {
            folders
                .projects
                .get_or_init(|| {
                    let registered = folders.catalog.project_folders().ok()?;
                    ProjectFolders::from_registered(&registered).ok()
                })
                .as_ref()
                .ok_or(Replacement::Unavailable)?
        } else {
            &empty
        };
        check_bindings(&manifest, params, guards, now, projects)
    })
    .ok_or(Replacement::Unavailable)?
}

fn check_bindings(
    manifest: &Manifest,
    params: Value,
    mut guards: Vec<TemplateRoot>,
    now: i64,
    projects: &ProjectFolders,
) -> Result<Vec<TemplateRoot>, Replacement> {
    // The usual per-access filter can remove former projects. A newly registered
    // parent is not a substitute for one of the recorded folders.
    if !project_folders::narrow(manifest, &mut guards, projects).is_empty() {
        return Err(Replacement::FolderNeeded);
    }
    let values = templates::check_saved_values(manifest, &params, now, projects)
        .map_err(|_| Replacement::Refused)?;
    if values != params {
        return Err(Replacement::Refused);
    }
    let current = templates::grant_guards(manifest, &values, projects);
    if guards.len() != current.len()
        || !guards.iter().zip(&current).all(|(old, new)| {
            old.param == new.param
                && old.root == new.root
                && !old.under.is_empty()
                && old.under.iter().all(|folder| new.under.contains(folder))
        })
    {
        return Err(Replacement::Refused);
    }
    // A watched file can appear or disappear during a restore. Keep the saved
    // existence flag, which controls how the host handles symlinks at run time.
    Ok(guards)
}
