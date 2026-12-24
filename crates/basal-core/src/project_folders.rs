//! `"$projects"` in a path or repo parameter's `under`: every folder of a
//! project registered on this computer.
//!
//! The bound is checked twice. Creating an instance reads the folders and
//! records the ones its path is in. Each run then keeps only the recorded
//! folders that still belong to a project, so removing a project, or moving or
//! replacing its folder, takes the instance's access away.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use basal_host::{
    builtins::{TemplateRoot, expand_home, resolved_path_soon},
    project_folders::ProjectFolders,
    transport::WireError,
};
use basal_proto::{CallKind, util::lock};

use crate::{
    Runtime,
    manifest::Manifest,
    templates::{Parameter, declarations},
};

/// The member of `under` that stands for the registered project folders.
pub const PROJECTS: &str = "$projects";

/// How old the folder list may be when a run uses it.
const MAX_AGE_MS: i64 = 60_000;

/// The runtime's one copy of the folder list.
#[derive(Default)]
pub(crate) enum Cache {
    #[default]
    Empty,
    Read {
        at: i64,
        folders: Arc<ProjectFolders>,
    },
    /// A disposable dry-run runtime uses the list its request was checked with.
    Pinned(Arc<ProjectFolders>),
}

impl Runtime {
    /// Reads the registered project folders and keeps them for the runs of the
    /// next minute. This is a request to another module, so the caller must
    /// not hold the store's write lock.
    pub fn read_project_folders(&self) -> Result<Arc<ProjectFolders>, WireError> {
        // The age counts from before the request: the list may already be out
        // of date when a slow reply arrives.
        let at = self.config().clock.now_ms();
        let folders = self.catalog().project_folders().and_then(|registered| {
            ProjectFolders::from_registered(&registered).map_err(WireError::Unreadable)
        });
        let folders = Arc::new(folders.inspect_err(|error| {
            tracing::warn!(?error, "the registered project folders can't be read");
        })?);
        let mut cache = lock(&self.shared.project_folders);
        if match &*cache {
            Cache::Empty => true,
            // A slower, older read must not replace a newer list.
            Cache::Read { at: known, .. } => *known <= at,
            Cache::Pinned(_) => false,
        } {
            *cache = Cache::Read {
                at,
                folders: folders.clone(),
            };
        }
        Ok(folders)
    }

    /// The registered project folders, at most a minute old.
    pub(crate) fn recent_project_folders(&self) -> Result<Arc<ProjectFolders>, WireError> {
        match &*lock(&self.shared.project_folders) {
            Cache::Pinned(folders) => return Ok(folders.clone()),
            // A clock that was set back says nothing about the list's age.
            Cache::Read { at, folders }
                if (0..MAX_AGE_MS).contains(&(self.config().clock.now_ms() - at)) =>
            {
                return Ok(folders.clone());
            }
            Cache::Read { .. } | Cache::Empty => {}
        }
        self.read_project_folders()
    }

    /// Makes every run of this runtime use `folders`. Only for a runtime that
    /// exists for one dry run, whose request already read them.
    pub fn pin_project_folders(&self, folders: Arc<ProjectFolders>) {
        *lock(&self.shared.project_folders) = Cache::Pinned(folders);
    }
}

pub(crate) fn uses_projects(parameter: &Parameter) -> bool {
    matches!(parameter, Parameter::Path { under } | Parameter::Repo { under }
        if under.iter().any(|root| root == PROJECTS))
}

/// Whether checking values for `manifest` needs the registered folders.
pub fn needed(manifest: &Manifest) -> bool {
    declarations(manifest).is_ok_and(|declared| declared.values().any(uses_projects))
}

/// Whether `call`'s grant in the stored `manifest`, whose placeholders are not
/// replaced yet, comes from a parameter bound to the registered projects.
pub(crate) fn bounds_call(manifest: &Manifest, call: &CallKind) -> bool {
    let CallKind::Primitive(primitive) = call else {
        return false;
    };
    let Some(grant) = manifest.builtin_grant(*primitive) else {
        return false;
    };
    declarations(manifest).is_ok_and(|declared| {
        grant.roots.iter().any(|root| {
            root.strip_prefix("$params.")
                .and_then(|name| declared.get(name))
                .is_some_and(uses_projects)
        })
    })
}

/// Takes out of each project-bound guard the recorded folders that no longer
/// belong to a project. Returns the guards left without a folder around their
/// path: the host refuses every access under those.
pub(crate) fn narrow(
    manifest: &Manifest,
    guards: &mut [TemplateRoot],
    folders: &ProjectFolders,
) -> Vec<TemplateRoot> {
    let declared = declarations(manifest).unwrap_or_default();
    let mut lost = Vec::new();
    for guard in guards {
        let Some(parameter) = declared.get(&guard.param).filter(|p| uses_projects(p)) else {
            continue;
        };
        let (Parameter::Path { under } | Parameter::Repo { under }) = parameter else {
            continue;
        };
        // The guard doesn't say which root a folder was recorded for. A
        // literal root next to `$projects` keeps the folders it gave.
        let literal: Vec<PathBuf> = under
            .iter()
            .filter(|root| *root != PROJECTS)
            // The spelling has to do if the drive doesn't answer. The access
            // that follows resolves the root again.
            .filter_map(|root| resolved_path_soon(root).unwrap_or_else(|| expand_home(root)))
            .collect();
        guard.under.retain(|folder| {
            literal.iter().any(|root| root == Path::new(folder)) || folders.still_has(folder)
        });
        if !guard
            .under
            .iter()
            .any(|folder| Path::new(&guard.root).starts_with(folder))
        {
            lost.push(guard.clone());
        }
    }
    lost
}

/// The refusal for a call on `args`' path when it is covered by one of the
/// `lost` guards.
pub(crate) fn lost_access(
    lost: &[TemplateRoot],
    args: &serde_json::Value,
) -> Option<crate::authorize::Refusal> {
    let asked = args["path"].as_str().or_else(|| args["repo"].as_str())?;
    let resolved = resolved_path_soon(asked).flatten();
    lost.iter()
        .find(|guard| {
            // The spelling decides when the path no longer resolves at all.
            Path::new(asked).starts_with(&guard.root)
                || resolved
                    .as_ref()
                    .zip(resolved_path_soon(&guard.root).flatten())
                    .is_some_and(|(asked, root)| asked.starts_with(root))
        })
        .map(|guard| {
            crate::authorize::Refusal::denied(format!(
                "the folder of the setting `{}` no longer belongs to a project on this computer",
                guard.param
            ))
        })
}
