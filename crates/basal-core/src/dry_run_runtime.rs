//! Ephemeral inspection for dry runs; ordinary runtimes keep summaries only.
use basal_host::{builtins::TemplateRoot, project_folders::ProjectFolders};
use basal_proto::JsonText;
use serde_json::{Value, json};

use crate::install::{
    self, ApprovalProvenance, InstallError, InstallRequest, Installed, Validation,
};
use crate::run_admission::{RunAdmission, RunInputs};
use crate::{
    Admission, Config, CoreError, Hooks, Manifest, Result, Runtime, Store, channel::WorkerSource,
};
use std::{
    ops::Deref,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
};

/// Owns both a scratch runtime and the fresh directory it exclusively created.
/// Dropping it joins dispatch threads, closes the store/log, then removes detail.
pub struct ScratchRuntime {
    runtime: Option<Runtime>,
    directory: PathBuf,
    prepared: OnceLock<()>,
}

/// A template or package copy's inputs as resolved by the preview caller.
pub struct PreviewBinding<'a> {
    pub agent_id: &'a str,
    pub params: &'a Value,
    pub guards: &'a [TemplateRoot],
    pub projects: Option<Arc<ProjectFolders>>,
}

#[derive(Debug)]
pub enum PreviewPrepareError {
    Install(InstallError),
    Approve(CoreError),
    Setup(CoreError),
}

/// A local approval and its inputs, usable only in the scratch store that prepared it.
pub struct PreparedPreview<'a> {
    scratch: &'a ScratchRuntime,
    installed: Installed,
    inputs: RunInputs,
}

impl PreparedPreview<'_> {
    pub fn flow_id(&self) -> &str {
        &self.installed.flow_id
    }

    /// Admits a fire using the prepared flow, not a caller-supplied flow id.
    pub fn admit_trigger(&self, trigger_id: &str, trigger: JsonText) -> Result<Admission> {
        let rt = self.scratch;
        if rt.is_stopping() {
            return Err(CoreError::Unavailable(
                "runtime stopped for recovery".into(),
            ));
        }
        rt.publish_admission(RunAdmission::admit_preview(self, trigger_id, trigger)?)
    }

    pub(crate) fn scratch(&self) -> &ScratchRuntime {
        self.scratch
    }

    pub(crate) fn matches_approval(&self, approval: &install::Approved) -> bool {
        (self.installed.version, self.installed.code_hash) == (approval.version, approval.code_hash)
    }

    pub(crate) fn inputs(&self) -> &RunInputs {
        &self.inputs
    }
}

impl Deref for ScratchRuntime {
    type Target = Runtime;
    fn deref(&self) -> &Runtime {
        self.runtime.as_ref().expect("initialized scratch runtime")
    }
}
impl ScratchRuntime {
    /// Records the original bytes and approves them only in this scratch store.
    /// The replay supplies the fires itself, so no schedule or card is created.
    pub fn prepare_preview(
        &self,
        request: &InstallRequest,
        manifest: &Manifest,
        validation: Validation,
        binding: Option<PreviewBinding<'_>>,
    ) -> std::result::Result<PreparedPreview<'_>, PreviewPrepareError> {
        // The list of project folders is pinned for the whole replay, not
        // for an individual fire. A scratch runtime prepares only one replay.
        self.prepared.set(()).map_err(|()| {
            PreviewPrepareError::Setup(CoreError::Invalid(
                "scratch preview already prepared".into(),
            ))
        })?;
        let inputs = match &binding {
            Some(binding) => RunInputs::preview(
                json!({"agent_id": binding.agent_id}),
                binding.params.clone(),
                serde_json::to_value(binding.guards)
                    .map_err(|e| PreviewPrepareError::Setup(CoreError::Corrupt(e.to_string())))?,
            ),
            None => RunInputs::preview(
                RunInputs::owner_input(Some(&request.author)),
                Value::Null,
                Value::Null,
            ),
        };
        let now_ms = self.config().clock.now_ms();
        let mut approving = false;
        let installed = self
            .store()
            .write(|tx| {
                let installed = install::record(tx, manifest, request, validation, now_ms)
                    .map_err(|e| CoreError::Invalid(e.to_string()))?;
                approving = true;
                let (flow_id, version) = (&installed.flow_id, installed.version);
                install::write_install_approval(
                    tx,
                    flow_id,
                    version,
                    now_ms,
                    ("dry-run", ApprovalProvenance::Card),
                )?;
                install::write_flow_approval(tx, flow_id, version, &request.author, now_ms)?;
                // Bound instances may have an `at` that has passed. Their fires
                // are supplied by the replay, without the approval schedule check.
                if binding.is_none() {
                    install::check_preview_schedule(tx, flow_id, version, now_ms)?;
                }
                Ok(installed)
            })
            .map_err(|e| {
                if approving && binding.is_none() {
                    PreviewPrepareError::Approve(e)
                } else {
                    PreviewPrepareError::Install(e.into())
                }
            })?;
        if let Some(projects) = binding.and_then(|b| b.projects) {
            self.pin_project_folders(projects);
        }
        Ok(PreparedPreview {
            scratch: self,
            installed,
            inputs,
        })
    }
}
impl Drop for ScratchRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.quiesce();
            drop(runtime);
        }
        if let Err(error) = std::fs::remove_dir_all(&self.directory) {
            tracing::warn!(path=%self.directory.display(),%error,"removing dry-run scratch directory");
        }
    }
}

#[cfg(test)]
#[path = "dry_run_runtime_tests.rs"]
mod tests;
/// Deletes what a killed process left of its dry runs: the folders directly in
/// `root` whose name `is_scratch` accepts. Call it at startup, while the lease
/// on the live store beside `root` proves that no other Basal works there.
/// Links are never followed: a linked root is left alone, and so is a link in
/// it, whatever its name.
pub fn remove_abandoned_scratch(root: &Path, is_scratch: impl Fn(&str) -> bool) {
    let real = std::fs::symlink_metadata(root).is_ok_and(|root| root.is_dir());
    let Some(entries) = real.then(|| std::fs::read_dir(root).ok()).flatten() else {
        return;
    };
    for entry in entries.flatten() {
        // The type of the entry itself, not of what a link points to.
        if !entry.file_type().is_ok_and(|kind| kind.is_dir())
            || !entry.file_name().to_str().is_some_and(&is_scratch)
        {
            continue;
        }
        let path = entry.path();
        if let Err(error) = std::fs::remove_dir_all(&path) {
            tracing::warn!(path=%path.display(),%error,"removing an abandoned dry-run scratch directory");
        }
    }
}

impl Runtime {
    /// Creates its own child directory and store. An existing Store is never
    /// accepted, so scratch detail retention cannot be enabled on production.
    pub fn scratch_for_dry_run(
        root: &Path,
        host: Arc<dyn basal_host::Host>,
        catalog: Arc<dyn basal_host::Catalog>,
        hooks: Arc<dyn Hooks>,
        source: Option<Arc<dyn WorkerSource>>,
        config: Config,
    ) -> Result<ScratchRuntime> {
        std::fs::create_dir_all(root).map_err(|e| CoreError::Store(e.to_string()))?;
        let mut owned = None;
        for _ in 0..16 {
            let mut entropy = [0u8; 8];
            getrandom::fill(&mut entropy).map_err(|e| CoreError::Store(e.to_string()))?;
            let directory = root.join(format!("inspection-{}", crate::ids::hex(&entropy)));
            match std::fs::create_dir(&directory) {
                Ok(()) => {
                    owned = Some(directory);
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(CoreError::Store(e.to_string())),
            }
        }
        let directory = owned
            .ok_or_else(|| CoreError::Store("cannot allocate fresh dry-run directory".into()))?;
        let mut scratch = ScratchRuntime {
            runtime: None,
            directory,
            prepared: OnceLock::new(),
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&scratch.directory, std::fs::Permissions::from_mode(0o700))
                .map_err(|e| CoreError::Store(e.to_string()))?;
        }
        let store = Arc::new(Store::open_dry_run(&scratch.directory)?);
        let runtime = Self::new(store, host, catalog, hooks, source, config)?;
        runtime
            .shared
            .staged_hosts
            .as_ref()
            .expect("recovered scratch registry")
            .registry()
            .retain_for_scratch();
        scratch.runtime = Some(runtime);
        Ok(scratch)
    }
}
