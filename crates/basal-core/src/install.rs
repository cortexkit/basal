//! Installing, approving and disabling flows.
//!
//! Install validates a flow's manifest on its own and against the catalog,
//! then records the version with the BLAKE3 hash of its exact script and
//! manifest bytes. Approval binds to that hash: the approved version is
//! what new triggers are admitted under, and a run keeps the version it was
//! admitted with even after another is approved. The consent card and the
//! capture-only dry run that come before approval are not here.
//!
//! A disabled flow admits nothing, and every run of it, resumed ones
//! included, is refused any new call outside its VM. Calls it already
//! dispatched keep their obligations: their outcomes are still recorded and
//! their dollar reservations still settled. The operator can disable any
//! flow, and an agent can disable a flow it owns; each disable tells the
//! owner through the outbox.

use basal_host::{Catalog, EventBody, OpKind};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::{Value, json};

use crate::authorize::ShellDenylist;
use crate::error::{CoreError, Result};
use crate::flow_actions::FlowFacts;
use crate::ids::code_hash;
use crate::manifest::{Audience, Manifest, ManifestError, OpRef, TargetAuthority};
use crate::restore_at_rest::RestoredCustomOrigin;
use crate::restore_at_rest::undo::mark_used_in_tx as mark_replacement_used;
use crate::runtime::Runtime;
use crate::schedule::{self, Approval, ScheduledFlow, SchedulerConfig};

/// A version offered for install.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallRequest {
    pub script: String,
    pub manifest: String,
    /// The agent (or the operator) that wrote the flow; it owns the flow
    /// once this version is approved.
    pub author: String,
    /// The operator accepts a flow bound to a module's events that holds a
    /// mutation on the same module without cause echo; loop protection for
    /// it is then rate limiting only.
    pub loop_override: bool,
}

/// Why an install was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstallError {
    ModelCostCapRequired {
        module: String,
        op: String,
    },
    ModelToolUntagged {
        module: String,
        op: String,
    },
    ToolContractUnreadable {
        module: String,
        op: String,
        reason: String,
    },
    /// There is no owning agent to bind `$self` to.
    SelfRequiresPackage,
    UnknownWorkspace(String),
    WorkspaceRegistryUnavailable(String),
    /// Core's agent registry could not be read, so no agent field could be
    /// checked. Retryable: it says nothing about whether the agent exists.
    AgentRegistryUnavailable(String),
    FlowScopeUnsupported {
        module: String,
        op: String,
    },
    FlowOpNotServed {
        module: String,
        op: String,
        surface: basal_host::subc_catalog::Surface,
        allowed: Option<Vec<String>>,
        reason: String,
    },
    Manifest(ManifestError),
    ScriptTooLarge {
        bytes: usize,
        cap: usize,
    },
    UnknownEvent {
        module: String,
        name: String,
        version: u32,
    },
    UnknownEventHeader {
        module: String,
        name: String,
        version: u32,
        key: String,
    },
    /// An event's `resolve_op` is not a query, so reading a body through it
    /// could change something.
    ResolveOpNotQuery {
        module: String,
        op: String,
    },
    EventBodyOpNotGranted {
        module: String,
        op: String,
    },
    UnknownOp {
        module: String,
        op: String,
    },
    /// The flow calls a plugin tool but belongs to no single Fonso: plugin
    /// permission is given per Fonso, so there is none to call it with.
    PluginNeedsFonso {
        module: String,
        op: String,
    },
    /// An install can't check an op or an event while its provider or the catalog
    /// is unavailable.
    OpCatalogUnavailable {
        module: String,
        /// The op or the event.
        op: String,
        reason: String,
        /// Whether the catalog could be read and the module isn't there: it isn't
        /// installed, or it is still starting.
        module_missing: bool,
    },
    /// The module did not say whether the op only reads.
    UnmarkedOp {
        module: String,
        op: String,
    },
    ShellCapable {
        module: String,
        op: String,
    },
    UnknownAgent {
        field: &'static str,
        agent: String,
    },
    AudienceIdNotStable {
        written: String,
        stable: String,
    },
    /// An agent-owned flow may act only for its owner, not another agent.
    ForeignAgentTarget {
        field: &'static str,
        agent: String,
        author: String,
    },
    /// An `fs` or `git` root that does not exist (after `~` expansion) when
    /// the flow is installed.
    MissingRoot {
        field: &'static str,
        root: String,
    },
    /// The flow is bound to `module`'s events and holds a mutation on
    /// `module` that does not echo causes, without the operator's override.
    LoopRule {
        module: String,
        op: String,
    },
    /// As [`InstallError::LoopRule`], but the module's own declaration of
    /// whether the tool emits events could not be read or decoded, so the
    /// op is refused without knowing what the module declares. A retry may
    /// succeed where the read failed.
    LoopRuleDeclarationUnreadable {
        module: String,
        op: String,
        reason: String,
    },
    FlowIdTaken(String),
    /// This version exists with different code. Any edit is a new version.
    VersionExists {
        flow_id: String,
        version: u32,
    },
    /// A version at or below the approved one.
    StaleVersion {
        flow_id: String,
        version: u32,
        approved: u32,
    },
    NoSuchVersion {
        flow_id: String,
        version: u32,
    },
    /// The approval names a different code hash than the installed version.
    HashMismatch {
        flow_id: String,
        version: u32,
    },
    /// Basal revoked this version (see [`revoke`]); it can
    /// never be approved again. Any edit is a new version.
    Revoked {
        flow_id: String,
        version: u32,
    },
    CatalogCheckPending,
    CatalogPinNotInstalled,
    RestoredApprovalRequired(RestoredCustomOrigin),
    RestoreScheduleUnreadable,
    PackageApprovalRequired,
    RestoredVersionRemoved,
    /// An agent tried to enable a flow whose current disable it did not
    /// make itself (the operator's, or the runtime's auto-disable).
    NotYourDisable {
        flow_id: String,
        disabled_by: String,
        pause: Option<crate::flow_actions::OwnerPause>,
    },
    /// An agent tried to enable a flow that came with a move and can't run here
    /// yet. `reason` says why and what to do, in whole sentences.
    WaitsAfterMove {
        flow_id: String,
        reason: String,
    },
    AgentRetired {
        flow_id: String,
        retirement: String,
    },
    IdentityUnavailable,
    /// A caller tried to change a flow it does not own.
    NotOwner {
        flow_id: String,
        agent: String,
    },
    NoSuchFlow(String),
    FlowRemoved(String),
    PersonaOff(String),
    ManagedByCore(String),
    /// A decision named a consent card basal never raised.
    NoSuchCard(String),
    Store(CoreError),
}

impl std::fmt::Display for InstallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Authors read this text in the `flow` tool's reply.
        match self {
            Self::Manifest(e) => return write!(f, "{e}"),
            Self::Store(e) => return write!(f, "{e}"),
            Self::ModelCostCapRequired { module, op } => {
                write!(f, "{module}.{op} needs model_cost_usd caps in the manifest")?;
            }
            Self::ModelToolUntagged { module, op } => write!(
                f,
                "{module}.{op} takes max_cost_usd but has no model tool tag that Basal knows"
            )?,
            Self::ToolContractUnreadable { module, op, reason } => {
                write!(
                    f,
                    "The declaration of {module}.{op} could not be read: {reason}"
                )?;
            }
            Self::SelfRequiresPackage => f.write_str(
                "$self needs an owning Fonso; this automation was not installed for one.",
            )?,
            Self::UnknownWorkspace(id) => write!(f, "There is no workspace {id}")?,
            Self::WorkspaceRegistryUnavailable(reason) => {
                write!(f, "The workspaces could not be read: {reason}")?;
            }
            Self::AgentRegistryUnavailable(reason) => {
                write!(f, "The agents could not be read: {reason}")?;
            }
            Self::FlowScopeUnsupported { module, op } => {
                write!(
                    f,
                    "{module} takes no calls from flows, so a flow can't use {op}"
                )?;
            }
            Self::FlowOpNotServed {
                module, op, reason, ..
            } => write!(f, "{module}.{op} is not served to flows: {reason}")?,
            Self::ScriptTooLarge { bytes, cap } => {
                write!(f, "The script has {bytes} bytes; the limit is {cap}")?;
            }
            Self::UnknownEvent {
                module,
                name,
                version,
            } => write!(f, "{module} declares no event {name} v{version}")?,
            Self::UnknownEventHeader {
                module,
                name,
                version,
                key,
            } => write!(
                f,
                "The event {module}.{name} v{version} declares no header {key}"
            )?,
            Self::ResolveOpNotQuery { module, op } => write!(
                f,
                "{module}.{op} would read the event's body, but it is not a query"
            )?,
            Self::EventBodyOpNotGranted { module, op } => write!(
                f,
                "The manifest's ops must list {module}.{op}, which reads the event's body"
            )?,
            Self::UnknownOp { module, op } => {
                write!(f, "{module} does not offer {op} to automations")?;
                // The automation list omits plugin tools that need approval,
                // so their absence does not mean the name is wrong.
                if module == "plexus" {
                    write!(
                        f,
                        ". Automations cannot ask for approval during a run, so they can use only plugin tools marked read-only"
                    )?;
                }
            }
            Self::PluginNeedsFonso { module, op } => write!(
                f,
                "{module}.{op} is a plugin tool, which only a flow of one Fonso can use"
            )?,
            Self::OpCatalogUnavailable {
                module, op, reason, ..
            } => {
                write!(f, "{module}.{op} could not be looked up: {reason}")?;
            }
            Self::UnmarkedOp { module, op } => write!(
                f,
                "{module} doesn't say whether {op} only reads, so a flow can't use it"
            )?,
            Self::ShellCapable { module, op } => {
                write!(f, "{module}.{op} can run a shell, which a flow must not")?;
            }
            Self::UnknownAgent { field, agent } => {
                write!(f, "{field} names {agent}, but there is no such agent")?;
            }
            Self::AudienceIdNotStable { written, stable } => write!(
                f,
                "audience.id {written} is a name; use the agent's stable id {stable}"
            )?,
            Self::ForeignAgentTarget {
                field,
                agent,
                author,
            } => write!(
                f,
                "{field} names agent {agent}; an agent's flow may name only its author {author}"
            )?,
            Self::MissingRoot { field, root } => {
                write!(f, "{field} names the folder {root}, which does not exist")?;
            }
            Self::LoopRule { module, op } => write!(
                f,
                "{module}.{op} may cause events of {module}, and those start this flow, so it could run in a loop. The tool has to declare emits_events: false, or the operator has to allow it"
            )?,
            Self::LoopRuleDeclarationUnreadable { module, op, reason } => write!(
                f,
                "{module}'s events start this flow, and whether {module}.{op} causes such events could not be read: {reason}. Try again"
            )?,
            Self::FlowIdTaken(id) => write!(f, "{id} is registered as a package or template")?,
            Self::VersionExists { flow_id, version } => write!(
                f,
                "{flow_id} v{version} already exists with other code; raise the version"
            )?,
            Self::StaleVersion {
                flow_id,
                version,
                approved,
            } => write!(
                f,
                "{flow_id} v{version} is not newer than the approved v{approved}; raise the version"
            )?,
            Self::NoSuchVersion { flow_id, version } => {
                write!(f, "{flow_id} has no version {version}")?;
            }
            Self::HashMismatch { flow_id, version } => write!(
                f,
                "The approval is for other code than {flow_id} v{version} has"
            )?,
            Self::Revoked { flow_id, version } => write!(
                f,
                "{flow_id} v{version} was revoked and can't be approved again; install a new version"
            )?,
            Self::PackageApprovalRequired => write!(
                f,
                "This version of the package has not been approved on this computer. Approve the package version here before resuming the automation."
            )?,
            Self::RestoredApprovalRequired(origin) => {
                return f.write_str(&crate::flow_actions::OwnerPause::Backup(*origin).message());
            }
            Self::RestoreScheduleUnreadable => {
                return f.write_str(crate::flow_actions::RESTORE_SCHEDULE_UNREADABLE);
            }
            Self::RestoredVersionRemoved => {
                f.write_str("the operator removed this saved version")?
            }
            Self::NotYourDisable {
                pause: Some(pause), ..
            } => return f.write_str(&pause.message()),
            Self::NotYourDisable {
                flow_id,
                disabled_by,
                pause: None,
            } => write!(
                f,
                "{flow_id} was disabled by {disabled_by}, so its agent can't enable it"
            )?,
            Self::WaitsAfterMove { flow_id, reason } => write!(
                f,
                "{flow_id} can't be switched on yet. {}",
                reason.trim_end_matches('.')
            )?,
            Self::AgentRetired { flow_id, .. } => {
                write!(f, "The flow {flow_id} involves a retired agent")?;
            }
            Self::IdentityUnavailable => {
                f.write_str("The agent's identity could not be confirmed; try again")?;
            }
            Self::NotOwner { flow_id, agent } => {
                write!(f, "The flow {flow_id} does not belong to {agent}")?;
            }
            Self::NoSuchFlow(id) => write!(f, "There is no flow {id}")?,
            Self::FlowRemoved(id) => write!(f, "The flow {id} is removed")?,
            Self::CatalogCheckPending => {
                return f.write_str(
                    "The Catalog has not confirmed this automation on this computer yet.",
                );
            }
            Self::CatalogPinNotInstalled => {
                return f.write_str(
                    "This automation uses a different version that is not installed here. Set it up again with the installed version.",
                );
            }
            Self::PersonaOff(id) => write!(f, "The persona for flow {id} is off")?,
            Self::ManagedByCore(id) => write!(f, "The flow {id} is managed by core")?,
            Self::NoSuchCard(id) => write!(f, "There is no consent card {id}")?,
        }
        // The rule's name, which docs/ops.md tells callers to look for.
        let variant = format!("{self:?}");
        let name = variant.split(|c: char| !c.is_alphanumeric()).next();
        write!(f, " ({}).", name.unwrap_or_default())
    }
}

impl std::error::Error for InstallError {}

impl From<CoreError> for InstallError {
    fn from(e: CoreError) -> Self {
        Self::Store(e)
    }
}

impl From<rusqlite::Error> for InstallError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Store(e.into())
    }
}

/// Something the card must show, which does not refuse the install.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Warning {
    /// A manifest root falls within a folder that at least one operating
    /// system protects; each entry of `protections` names one such OS, the
    /// protected folder and what that protection does. Never empty.
    ProtectedRoot {
        field: String,
        path: String,
        protections: Vec<Protection>,
    },
    /// The flow's audience-wide scope has no agent identity for an op that is
    /// not a query; writes through an agent's bot account will be refused.
    AgentlessAudienceOp {
        module: String,
        op: String,
        audience: String,
    },
    /// The flow reads private text and holds an op that sends data out.
    PrivateTextWithOutboundOp { module: String, op: String },
    /// The operator overrode the loop install rule for this op; loop
    /// protection for the flow is rate limiting only.
    LoopOverride { module: String, op: String },
    /// The loop install rule did not apply to this op: its module declares
    /// (`emits_events: false` in its tool catalog) that no call to the tool
    /// makes it emit an event, so calling it cannot trigger the flow again.
    /// Loop protection for the op rests on that declaration.
    LoopExemptNoEvents { module: String, op: String },
    /// The flow reads private text and may fetch from this host, which can
    /// carry that text out in a URL, a header or a body.
    PrivateTextWithNetFetch { host: String },
}

/// An operating system whose own folder protection can affect a flow root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtectingOs {
    Macos,
    Windows,
}

impl ProtectingOs {
    /// The wire value of the warning entry's `os` field.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Macos => "macos",
            Self::Windows => "windows",
        }
    }

    /// The OS name as the operator reads it.
    pub fn label(self) -> &'static str {
        match self {
            Self::Macos => "macOS",
            Self::Windows => "Windows",
        }
    }
}

/// One operating system's protection over a manifest root: the protected
/// folder that contains the root, in the spelling the warning shows (`~` for
/// the home folder, the folder name's usual letter case).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Protection {
    pub os: ProtectingOs,
    pub folder: String,
}

impl Protection {
    /// What the protection does to a flow touching the folder.
    pub fn effect(&self) -> &'static str {
        match self.os {
            ProtectingOs::Macos => "the first access asks the operator for permission",
            ProtectingOs::Windows => "writes are blocked while Controlled Folder Access is on",
        }
    }

    /// One plain sentence naming the OS, the folder and the effect.
    pub fn text(&self) -> String {
        let folder = &self.folder;
        match self.os {
            ProtectingOs::Macos => {
                format!("On macOS, the first access to {folder} asks the operator for permission.")
            }
            ProtectingOs::Windows => format!(
                "On Windows, writes under {folder} are blocked while Controlled Folder Access is on."
            ),
        }
    }
}

fn agentless_audience_label(manifest: &Manifest) -> Option<&'static str> {
    match manifest.audience.as_ref() {
        Some(Audience::Global {}) => Some("global"),
        Some(Audience::Workspace { .. }) => Some("workspace"),
        Some(Audience::Agent { .. }) | None => None,
    }
}

fn agentless_audience_op_warning(
    audience: Option<&'static str>,
    op_ref: &OpRef,
    kind: Option<OpKind>,
) -> Option<Warning> {
    // Sink and status delivery permissions come from the manifest's `sinks` and
    // `status` fields, not from `ops`. The core carrier ops
    // (`prefrontal.board.read` and `prefrontal.work.unsettled`) are
    // sent through basal's management route instead of an agent's provider
    // route, so exclude them from this provider-write warning.
    if let Some(audience) = audience
        && op_ref.for_target != Some(TargetAuthority::Delegate)
        && !basal_host::core_host::is_core_carrier_op(&op_ref.module, &op_ref.op)
        && kind != Some(OpKind::Query)
    {
        return Some(Warning::AgentlessAudienceOp {
            module: op_ref.module.clone(),
            op: op_ref.op.clone(),
            audience: audience.to_owned(),
        });
    }
    None
}

/// Warnings for audience-scoped op grants, including a bound template
/// manifest that a dry run records without calling the ordinary installer.
pub fn agentless_audience_warnings(manifest: &Manifest, catalog: &dyn Catalog) -> Vec<Warning> {
    let audience = agentless_audience_label(manifest);
    manifest
        .ops
        .iter()
        .filter_map(|op_ref| {
            let kind = catalog
                .op(&op_ref.module, &op_ref.op)
                .and_then(|decl| decl.kind);
            agentless_audience_op_warning(audience, op_ref, kind)
        })
        .collect()
}

/// Warns about manifest roots under folders an operating system protects,
/// without resolving symlinks or checking whether the paths exist. A manifest
/// can run on any OS, so the macOS and Windows rules are both checked on every
/// host and each warning entry names its OS. Only an absolute root depends on
/// the host: it matches when it lies in this host's home folder.
pub fn protected_root_warnings(manifest: &Manifest) -> Vec<Warning> {
    let mut warnings = manifest
        .roots()
        .into_iter()
        .filter_map(|(field, path)| protected_root_warning(field, path))
        .collect::<Vec<_>>();

    if manifest.params.is_some()
        && let Ok(parameters) = crate::templates::declarations(manifest)
    {
        for (name, parameter) in parameters {
            if let crate::templates::Parameter::Path { under }
            | crate::templates::Parameter::Repo { under } = parameter
            {
                let field = format!("params.{name}.under");
                warnings.extend(
                    under
                        .into_iter()
                        // Not a folder: which ones it stands for differs by computer.
                        .filter(|path| path != crate::project_folders::PROJECTS)
                        .filter_map(|path| protected_root_warning(&field, &path)),
                );
            }
        }
    }

    warnings
}

fn protected_root_warning(field: &str, path: &str) -> Option<Warning> {
    let protections = protections(path);
    (!protections.is_empty()).then(|| Warning::ProtectedRoot {
        field: field.to_owned(),
        path: path.to_owned(),
        protections,
    })
}

/// Folders in the home directory that macOS guards with a privacy prompt on
/// first access. Matched with exact case, as written here.
const MACOS_HOME_FOLDERS: [&str; 3] = ["Desktop", "Documents", "Downloads"];

/// Folders in the user's profile that Windows Controlled Folder Access
/// protects by default, as listed under "Default folders protected by CFA" in
/// https://learn.microsoft.com/en-us/defender-endpoint/controlled-folder-access-overview
/// (checked 2026-10). The Public folders on that list are outside the
/// profile, so no `~` root can name them. Desktop is not on the default list.
/// Windows paths ignore case, so these match any case and are reported in the
/// spelling written here.
const WINDOWS_HOME_FOLDERS: [&str; 5] = ["Documents", "Favorites", "Music", "Pictures", "Videos"];

/// Every OS protection that covers `path`, macOS first.
fn protections(path: &str) -> Vec<Protection> {
    let mut found = Vec::new();
    let normalized = normalize_path(std::path::Path::new(path));
    if let Some(volume) = macos_volume(&normalized) {
        found.push(Protection {
            os: ProtectingOs::Macos,
            folder: volume,
        });
    }
    if let Some(first) = home_relative_first(path, &normalized) {
        if let Some(folder) = MACOS_HOME_FOLDERS.iter().find(|f| **f == first) {
            found.push(Protection {
                os: ProtectingOs::Macos,
                folder: format!("~/{folder}"),
            });
        }
        if let Some(folder) = WINDOWS_HOME_FOLDERS
            .iter()
            .find(|f| f.eq_ignore_ascii_case(&first))
        {
            found.push(Protection {
                os: ProtectingOs::Windows,
                folder: format!("~/{folder}"),
            });
        }
    }
    found
}

/// The macOS volume a path is on, judged by its `/Volumes/<name>` prefix,
/// where macOS mounts removable and network volumes; `/Volumes/*` for a root
/// that is `/Volumes` itself and so covers every volume. Whether the volume
/// is mounted is not checked.
fn macos_volume(path: &std::path::Path) -> Option<String> {
    use std::path::Component;

    let mut components = path.components();
    if components.next() != Some(Component::RootDir)
        || components.next() != Some(Component::Normal("Volumes".as_ref()))
    {
        return None;
    }
    Some(match components.next() {
        Some(volume) => format!("/Volumes/{}", volume.as_os_str().to_string_lossy()),
        None => "/Volumes/*".to_owned(),
    })
}

/// The first folder below the home directory that `path` lies in: the
/// component after a leading `~`, or, for an absolute path, the component
/// after this host's home as the `fs` built-in expands `~`. `None` for a path
/// outside the home directory or naming the home directory itself.
fn home_relative_first(path: &str, normalized: &std::path::Path) -> Option<String> {
    let mut components = normalized.components();
    if components.next().map(|c| c.as_os_str()) == Some("~".as_ref()) {
        return components
            .next()
            .map(|c| c.as_os_str().to_string_lossy().into_owned());
    }
    if !normalized.is_absolute() {
        return None;
    }
    let expanded = normalize_path(&basal_host::builtins::expand_home(path)?);
    let home = normalize_path(&basal_host::builtins::expand_home("~")?);
    let mut expanded = expanded.components();
    for home_component in home.components() {
        let component = expanded.next()?;
        let (home_text, text) = (
            home_component.as_os_str().to_string_lossy(),
            component.as_os_str().to_string_lossy(),
        );
        // Windows paths ignore case, as the Windows `fs` built-in does when
        // it opens a root; elsewhere a differently cased path is another path.
        let same = if cfg!(windows) {
            home_text.eq_ignore_ascii_case(&text)
        } else {
            home_text == text
        };
        if !same {
            return None;
        }
    }
    expanded
        .next()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
}

fn normalize_path(path: &std::path::Path) -> std::path::PathBuf {
    use std::path::Component;

    let mut normalized = std::path::PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

#[cfg(test)]
#[path = "attribution_install_tests.rs"]
mod attribution_tests;

#[cfg(test)]
#[path = "core_identity_tests.rs"]
mod core_identity_tests;

#[cfg(test)]
#[path = "plugin_flow_reads_tests.rs"]
mod plugin_flow_reads_tests;

/// A recorded version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Installed {
    pub flow_id: String,
    pub version: u32,
    pub code_hash: [u8; 32],
    pub warnings: Vec<Warning>,
    /// False when the identical version was already installed.
    pub new: bool,
}

/// Provider decisions captured before the version is written or approved.
#[derive(Debug)]
pub struct Validation {
    pub warnings: Vec<Warning>,
    pub tool_policies: crate::classify_cost::ToolPolicies,
    /// Whether one of its operations changes something in another module.
    pub changes_elsewhere: bool,
}

/// Validates a parsed manifest against its author, the catalog and the shell denylist.
pub fn validate(
    manifest: &Manifest,
    author: &str,
    catalog: &dyn Catalog,
    denylist: &ShellDenylist,
    loop_override: bool,
) -> std::result::Result<Vec<Warning>, InstallError> {
    validate_with_policies(manifest, author, catalog, denylist, loop_override)
        .map(|validated| validated.warnings)
}

pub fn validate_with_policies(
    manifest: &Manifest,
    author: &str,
    catalog: &dyn Catalog,
    denylist: &ShellDenylist,
    loop_override: bool,
) -> std::result::Result<Validation, InstallError> {
    manifest.check_ordinary().map_err(InstallError::Manifest)?;
    if manifest.uses_self() {
        let owner = owner_agent(author).ok_or(InstallError::SelfRequiresPackage)?;
        let mut effective = manifest.clone();
        crate::authorize::resolve_self(&mut effective, owner);
        return validate_inner(&effective, author, catalog, denylist, loop_override, false);
    }
    validate_inner(manifest, author, catalog, denylist, loop_override, false)
}

/// A recorded author or owner may be a non-agent installer.
pub(crate) fn owner_agent(owner: &str) -> Option<&str> {
    (!matches!(
        owner,
        crate::decisions::OPERATOR_ACTOR | crate::decisions::LOCAL_AUTHOR
    ))
    .then_some(owner)
}

fn op_for_install(
    catalog: &dyn Catalog,
    module: &str,
    op: &str,
) -> std::result::Result<Option<basal_host::catalog::OpDecl>, InstallError> {
    catalog
        .lookup_op(module, op)
        .map_err(|error| op_catalog_unavailable(catalog, module, op, &error))
}

/// Why the op or event `op` of `module` can't be looked up now.
fn op_catalog_unavailable(
    catalog: &dyn Catalog,
    module: &str,
    op: &str,
    error: &basal_host::transport::WireError,
) -> InstallError {
    let module_missing = matches!(error, basal_host::transport::WireError::Typed(refusal)
        if refusal.reason == basal_host::flow_refusal::RefusalReason::ProviderNotCatalogued);
    let reason = if module_missing {
        // Its id is in the message already. The person knows the module by the
        // name that the apps show.
        let name = catalog.module_display_name(module);
        let name = name.as_deref().unwrap_or(module);
        format!("provider {name} is not currently catalogued; retry after it registers")
    } else {
        format!("catalog unavailable: {error}")
    };
    InstallError::OpCatalogUnavailable {
        module: module.into(),
        op: op.into(),
        reason,
        module_missing,
    }
}

/// The row for an op its provider's daemon manifest doesn't declare: a
/// plugin tool the provider serves dynamically and lists in its `flow`-preset
/// `tool.catalog` answer. Install admits only a read (`read_only` true,
/// `modes` including `flow`) that declares the plugin reply format. An op
/// no row lists stays unknown.
fn dynamic_op_for_install(
    catalog: &dyn Catalog,
    module: &str,
    op: &str,
) -> std::result::Result<Value, InstallError> {
    let row = catalog
        .dynamic_flow_tool(module, op)
        .map_err(|error| op_catalog_unavailable(catalog, module, op, &error))?;
    let Some(row) = row else {
        return Err(InstallError::UnknownOp {
            module: module.into(),
            op: op.into(),
        });
    };
    if !basal_host::catalog::flow_preset_row_is_read(&row) {
        return Err(InstallError::FlowOpNotServed {
            module: module.into(),
            op: op.into(),
            surface: basal_host::subc_catalog::Surface::Tool,
            allowed: None,
            reason: "the provider does not offer this plugin tool to flows as read-only".into(),
        });
    }
    if row["result_format"] != "tool-result/v1" {
        return Err(InstallError::FlowOpNotServed {
            module: module.into(),
            op: op.into(),
            surface: basal_host::subc_catalog::Surface::Tool,
            allowed: None,
            reason: "the plugin tool does not declare tool-result/v1 replies".into(),
        });
    }
    Ok(row)
}

/// Whether the flow belongs to a single Fonso, whose plugin permissions its
/// plugin calls are checked against. Each copy of a package (a template or
/// persona flow, owned through `$self`) belongs to the Fonso it was made
/// for, and an ordinary flow to the agent that installed it. A flow
/// installed by the operator or an unverified local caller, or one whose
/// audience is global or a workspace, acts for no single Fonso.
fn plugin_owner_is_fonso(manifest: &Manifest, author: &str, package: bool) -> bool {
    if matches!(
        manifest.audience,
        Some(Audience::Global {} | Audience::Workspace { .. })
    ) {
        return false;
    }
    package || owner_agent(author).is_some()
}

fn module_choice_error(
    written: &str,
    field: &str,
    value: &str,
    error: InstallError,
) -> InstallError {
    if crate::templates::is_placeholder(written) {
        InstallError::Manifest(crate::templates::module_choice_error(field, value))
    } else {
        error
    }
}

pub(crate) fn validate_inner(
    manifest: &Manifest,
    author: &str,
    catalog: &dyn Catalog,
    denylist: &ShellDenylist,
    loop_override: bool,
    package: bool,
) -> std::result::Result<Validation, InstallError> {
    validate_observed(
        manifest,
        author,
        catalog,
        denylist,
        loop_override,
        package,
        None,
    )
}

pub(crate) fn validate_observed(
    manifest: &Manifest,
    author: &str,
    catalog: &dyn Catalog,
    denylist: &ShellDenylist,
    loop_override: bool,
    package: bool,
    mut observations: Option<&mut crate::persona::OpKinds>,
) -> std::result::Result<Validation, InstallError> {
    let snapshot = catalog.request_snapshot();
    let catalog = snapshot.as_deref().unwrap_or(catalog);
    let retry_transient = observations.is_some();
    validate_audience(manifest, catalog)?;
    if manifest.notice_sink().is_some()
        && !matches!(&manifest.audience, Some(crate::manifest::Audience::Agent { id }) if id == author)
    {
        return Err(InstallError::Manifest(ManifestError::Notice {
            code: "notice_requires_agent_flow",
            reason: "its audience must be its author agent".into(),
        }));
    }
    let mut warnings = Vec::new();
    let mut tool_policies = crate::classify_cost::ToolPolicies::new();
    let mut changes_elsewhere = false;
    let audience = agentless_audience_label(manifest);
    let mut trigger_modules = Vec::new();
    if let Some(events) = &manifest.trigger.events {
        for (index, event) in events.iter().enumerate() {
            for module in crate::templates::module_choices(manifest, &event.module)
                .map_err(InstallError::Manifest)?
            {
                let mut e = event.clone();
                e.module = module;
                let checked = (|| {
                    let decl = catalog
                        .lookup_event(&e.module, &e.name, e.version)
                        .map_err(|error| {
                            op_catalog_unavailable(catalog, &e.module, &e.name, &error)
                        })?;
                    let Some(decl) = decl else {
                        return Err(InstallError::UnknownEvent {
                            module: e.module.clone(),
                            name: e.name.clone(),
                            version: e.version,
                        });
                    };
                    for key in e.header_match.keys() {
                        if !decl.headers.contains(key) {
                            return Err(InstallError::UnknownEventHeader {
                                module: e.module.clone(),
                                name: e.name.clone(),
                                version: e.version,
                                key: key.clone(),
                            });
                        }
                    }
                    if let EventBody::Resolved { resolve_op } = &decl.body {
                        let kind =
                            op_for_install(catalog, &e.module, resolve_op)?.and_then(|d| d.kind);
                        if kind != Some(OpKind::Query) {
                            return Err(InstallError::ResolveOpNotQuery {
                                module: e.module.clone(),
                                op: resolve_op.clone(),
                            });
                        }
                        // A different enum parameter may choose another module at
                        // instantiation, even when its alternatives are identical.
                        let granted = manifest.ops.iter().any(|grant| {
                            grant.op == *resolve_op
                                && (grant.module == event.module || grant.module == e.module)
                        });
                        if !granted {
                            return Err(InstallError::EventBodyOpNotGranted {
                                module: e.module.clone(),
                                op: resolve_op.clone(),
                            });
                        }
                    }
                    Ok(())
                })();
                checked.map_err(|error| {
                    if retry_transient && catalog_validation_unavailable(&error) {
                        return error;
                    }
                    module_choice_error(
                        &event.module,
                        &format!("trigger.events[{index}].module"),
                        &e.module,
                        error,
                    )
                })?;
                trigger_modules.push(e.module);
            }
        }
    }
    let reads_text = manifest.facts.as_ref().is_some_and(|f| f.text);
    for (index, grant) in manifest.ops.iter().enumerate() {
        for choice in crate::templates::module_choices(manifest, &grant.module)
            .map_err(InstallError::Manifest)?
        {
            let mut op_ref = grant.clone();
            op_ref.module = choice;
            let checked = (|| {
                let OpRef { module, op, .. } = &op_ref;
                let pair = || (module.clone(), op.clone());
                if denylist.contains(module, op) {
                    let (module, op) = pair();
                    return Err(InstallError::ShellCapable { module, op });
                }
                let (decl, tool) = match op_for_install(catalog, module, op)? {
                    Some(decl) => {
                        let tool = catalog.tool_contract(module, op).map_err(|error| {
                            InstallError::ToolContractUnreadable {
                                module: module.clone(),
                                op: op.clone(),
                                reason: error.to_string(),
                            }
                        })?;
                        (decl, tool)
                    }
                    None => {
                        let row = dynamic_op_for_install(catalog, module, op)?;
                        if !plugin_owner_is_fonso(manifest, author, package) {
                            let (module, op) = pair();
                            return Err(InstallError::PluginNeedsFonso { module, op });
                        }
                        (basal_host::catalog::dynamic_read_decl(), Some(row))
                    }
                };
                crate::flow_ops::validate_with_catalog_errors(
                    catalog,
                    module,
                    op,
                    tool.as_ref(),
                    retry_transient,
                )?;
                let policy =
                    crate::classify_cost::policy_for_entry(manifest, module, op, tool.as_ref())?;
                tool_policies.insert(pair(), policy);
                if decl.shell_capable {
                    let (module, op) = pair();
                    return Err(InstallError::ShellCapable { module, op });
                }
                if let Some(warning) = agentless_audience_op_warning(audience, &op_ref, decl.kind) {
                    warnings.push(warning);
                }
                let Some(kind) = decl.kind else {
                    let (module, op) = pair();
                    return Err(InstallError::UnmarkedOp { module, op });
                };
                if let Some(observations) = observations.as_deref_mut() {
                    observations.insert(
                        pair(),
                        crate::persona::OpObservation::Resolved {
                            kind,
                            model_tool: policy == crate::classify_cost::ToolPolicy::Classify,
                        },
                    );
                }
                if kind == OpKind::Mutate {
                    changes_elsewhere = true;
                    if trigger_modules.iter().any(|trigger| trigger == module) && !decl.cause_echo {
                        // Only an explicit `false` exempts: the module's promise that
                        // no call to this tool makes it emit an event, so the call
                        // cannot loop back into a trigger. Absent or `true` may emit.
                        // Reuse the provider metadata already read for admission.
                        let declared = match &tool {
                            Some(tool) => Ok(tool
                                .get("emits_events")
                                .and_then(serde_json::Value::as_bool)),
                            None => catalog.emits_events(module, op),
                        };
                        if declared == Ok(Some(false)) {
                            let (module, op) = pair();
                            warnings.push(Warning::LoopExemptNoEvents { module, op });
                        } else if loop_override {
                            let (module, op) = pair();
                            warnings.push(Warning::LoopOverride { module, op });
                        } else {
                            let (module, op) = pair();
                            return Err(match declared {
                                Err(e) => InstallError::LoopRuleDeclarationUnreadable {
                                    module,
                                    op,
                                    reason: e.to_string(),
                                },
                                Ok(_) => InstallError::LoopRule { module, op },
                            });
                        }
                    }
                    if reads_text {
                        let (module, op) = pair();
                        warnings.push(Warning::PrivateTextWithOutboundOp { module, op });
                    }
                }
                Ok(())
            })();
            checked.map_err(|error| {
                if retry_transient && catalog_validation_unavailable(&error) {
                    return error;
                }
                module_choice_error(
                    &grant.module,
                    &format!("ops[{index}].module"),
                    &op_ref.module,
                    error,
                )
            })?;
        }
    }
    if reads_text && let Some(net) = &manifest.net {
        for f in &net.fetch {
            warnings.push(Warning::PrivateTextWithNetFetch {
                host: f.host.clone(),
            });
        }
    }
    warnings.extend(protected_root_warnings(manifest));
    if !package {
        let agent_owned = owner_agent(author).is_some();
        for (field, agent) in manifest.agents() {
            // A flow installed by an agent is agent-owned: every agent field
            // in its manifest must name that same agent, so it can act only
            // for its owner. A flow installed by the operator or by an
            // unverified local caller is global and belongs to no agent; it
            // may name any agent the catalog knows.
            if agent_owned || field == "audience.id" {
                let target_id = match catalog.agent_id(agent) {
                    Ok(Some(id)) => id,
                    Ok(None) => {
                        return Err(InstallError::UnknownAgent {
                            field,
                            agent: agent.to_owned(),
                        });
                    }
                    Err(e) => return Err(InstallError::AgentRegistryUnavailable(e.to_string())),
                };
                // Refuse a foreign target before checking audience spelling, so a
                // name cannot hide the violation of the author's self-only rule.
                if agent_owned && target_id != author {
                    return Err(InstallError::ForeignAgentTarget {
                        field,
                        agent: agent.to_owned(),
                        author: author.to_owned(),
                    });
                }
                if field == "audience.id" && agent != target_id {
                    return Err(InstallError::AudienceIdNotStable {
                        written: agent.to_owned(),
                        stable: target_id,
                    });
                }
            } else {
                match catalog.agent_known(agent) {
                    Ok(true) => {}
                    Ok(false) => {
                        return Err(InstallError::UnknownAgent {
                            field,
                            agent: agent.to_owned(),
                        });
                    }
                    Err(e) => {
                        return Err(InstallError::AgentRegistryUnavailable(e.to_string()));
                    }
                }
            }
        }
    }
    for (field, root) in manifest.roots() {
        if crate::templates::is_placeholder(root) {
            continue;
        }
        let exists = basal_host::builtins::expand_home(root).is_some_and(|p| p.exists());
        if !exists {
            return Err(InstallError::MissingRoot {
                field,
                root: root.to_owned(),
            });
        }
    }
    Ok(Validation {
        warnings,
        tool_policies,
        changes_elsewhere,
    })
}

pub(crate) fn catalog_validation_unavailable(error: &InstallError) -> bool {
    matches!(
        error,
        InstallError::OpCatalogUnavailable { .. }
            | InstallError::ToolContractUnreadable { .. }
            | InstallError::LoopRuleDeclarationUnreadable { .. }
            | InstallError::AgentRegistryUnavailable(_)
            | InstallError::WorkspaceRegistryUnavailable(_)
    )
}

/// Validate audience references; core decides whether the requested reach is approved.
fn validate_audience(
    manifest: &Manifest,
    catalog: &dyn Catalog,
) -> std::result::Result<(), InstallError> {
    let Some(audience) = &manifest.audience else {
        return Ok(());
    };
    if let Audience::Workspace { id } = audience {
        match catalog.workspace_known(id) {
            Ok(true) => {}
            Ok(false) => return Err(InstallError::UnknownWorkspace(id.clone())),
            Err(e) => return Err(InstallError::WorkspaceRegistryUnavailable(e.to_string())),
        }
    }
    Ok(())
}

fn version_i64(v: u32) -> i64 {
    i64::from(v)
}

/// Checks new intake against all earlier versions, including unapproved and
/// revoked ones. Scratch replay must use the real store, not its empty copy.
pub fn check_version_text(
    conn: &Connection,
    manifest: &Manifest,
) -> std::result::Result<(), InstallError> {
    let has_earlier_version =
        crate::card_render::earlier_flow_version(conn, &manifest.id, manifest.version)?;
    manifest
        .check_version_text(has_earlier_version)
        .map_err(InstallError::Manifest)
}

fn check_install_owner(
    conn: &Connection,
    flow_id: &str,
    author: &str,
) -> std::result::Result<(), InstallError> {
    let foreign: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM installs WHERE flow_id=?1 AND author<>?2)
             OR EXISTS(SELECT 1 FROM flows WHERE flow_id=?1 AND owner<>?2)",
        params![flow_id, author],
        |r| r.get(0),
    )?;
    if foreign {
        return Err(InstallError::NotOwner {
            flow_id: flow_id.to_owned(),
            agent: author.to_owned(),
        });
    }
    Ok(())
}

fn check_install(
    conn: &Connection,
    manifest: &Manifest,
    request: &InstallRequest,
) -> std::result::Result<(), InstallError> {
    check_flow_id(conn, &manifest.id)?;
    check_version_text(conn, manifest)?;
    let existing: Option<Vec<u8>> = conn
        .query_row(
            "SELECT code_hash FROM installs WHERE flow_id=?1 AND version=?2",
            params![manifest.id, manifest.version],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(existing) = existing {
        if existing.as_slice() != code_hash(&request.script, &request.manifest).as_slice() {
            return Err(InstallError::VersionExists {
                flow_id: manifest.id.clone(),
                version: manifest.version,
            });
        }
        return refuse_restored_install(conn, &manifest.id, manifest.version);
    }
    if let Some(approved) = version_floor(conn, &manifest.id)?.filter(|v| *v >= manifest.version) {
        return Err(InstallError::StaleVersion {
            flow_id: manifest.id.clone(),
            version: manifest.version,
            approved,
        });
    }
    Ok(())
}

pub(crate) fn version_floor(conn: &Connection, flow_id: &str) -> Result<Option<u32>> {
    Ok(conn
        .prepare_cached(
            "SELECT COALESCE(w.version, NULLIF(MAX(COALESCE(f.approved_version,0),COALESCE(g.version,0)),0))
             FROM flows f LEFT JOIN restored_customs w USING(flow_id)
             LEFT JOIN undo_regrant_guards g USING(flow_id) WHERE f.flow_id=?1",
        )?
        .query_row([flow_id], |r| r.get(0))
        .optional()?
        .flatten())
}

/// A stored version normally has an idempotent install path. A copied
/// approval is different: only a local Resume can ask for the pinned bytes.
pub(crate) fn refuse_restored_install(
    conn: &Connection,
    flow_id: &str,
    version: u32,
) -> std::result::Result<(), InstallError> {
    let restored = conn
        .query_row(
            "SELECT w.version,i.state='approved' OR i.approved_at IS NOT NULL,i.revoked_at IS NOT NULL,w.origin
             FROM restored_customs w JOIN installs i USING(flow_id)
             WHERE w.flow_id=?1 AND i.version=?2 AND i.version<=w.version",
            params![flow_id, version],
            |r| Ok((r.get::<_, u32>(0)?, r.get::<_, bool>(1)?, r.get::<_, bool>(2)?, r.get(3)?)),
        )
        .optional()?;
    let Some((pin, previously_approved, revoked, origin)) = restored else {
        return Ok(());
    };
    Err(if revoked {
        InstallError::Revoked {
            flow_id: flow_id.to_owned(),
            version,
        }
    } else if version == pin || previously_approved {
        if uninstalled(conn, flow_id)? {
            InstallError::RestoredVersionRemoved
        } else {
            InstallError::RestoredApprovalRequired(origin)
        }
    } else {
        InstallError::StaleVersion {
            flow_id: flow_id.to_owned(),
            version,
            approved: pin,
        }
    })
}

fn check_flow_id(conn: &Connection, flow_id: &str) -> std::result::Result<(), InstallError> {
    if crate::packages::is_registered(conn, flow_id)? {
        return Err(InstallError::FlowIdTaken(flow_id.to_owned()));
    }
    Ok(())
}

/// Records a validated version. Installing the identical version again is
/// a no-op; the same version with other code, or a version not above the
/// approved one, is refused.
pub fn record(
    tx: &Transaction,
    manifest: &Manifest,
    request: &InstallRequest,
    validation: Validation,
    now_ms: i64,
) -> std::result::Result<Installed, InstallError> {
    let Validation {
        warnings,
        tool_policies,
        changes_elsewhere: _,
    } = validation;
    let hash = code_hash(&request.script, &request.manifest);
    let flow_id = manifest.id.clone();
    let version = manifest.version;
    check_flow_id(tx, &flow_id)?;
    tx.execute(
        "INSERT OR IGNORE INTO flows (flow_id, created_at) VALUES (?1, ?2)",
        params![flow_id, now_ms],
    )?;
    let existing: Option<Vec<u8>> = tx
        .query_row(
            "SELECT code_hash FROM installs WHERE flow_id = ?1 AND version = ?2",
            params![flow_id, version_i64(version)],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(existing) = existing {
        if existing.as_slice() == hash.as_slice() {
            refuse_restored_install(tx, &flow_id, version)?;
            return Ok(Installed {
                flow_id,
                version,
                code_hash: hash,
                warnings,
                new: false,
            });
        }
        return Err(InstallError::VersionExists { flow_id, version });
    }
    if let Some(approved) = version_floor(tx, &flow_id)?.filter(|v| *v >= version) {
        return Err(InstallError::StaleVersion {
            flow_id,
            version,
            approved,
        });
    }
    crate::agent_move::residence::changes::before(tx, &request.author, now_ms)?;
    tx.execute(
        "INSERT INTO installs (flow_id, version, code_hash, manifest, script, author, \
         loop_override, state, installed_at, install_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'validated', ?8, ?9)",
        params![
            flow_id,
            version_i64(version),
            hash.as_slice(),
            request.manifest,
            request.script,
            request.author,
            i64::from(request.loop_override),
            now_ms,
            crate::cards::mint_proven_install_id(tx)?,
        ],
    )?;
    crate::classify_cost::record_install(tx, &flow_id, version, &tool_policies)?;
    Ok(Installed {
        flow_id,
        version,
        code_hash: hash,
        warnings,
        new: true,
    })
}

/// Close older unanswered cards when a newer version makes their approval
/// impossible. Recovery uses the same update for versions already approved
/// before this process started.
pub(crate) fn supersede_older_pending_cards(
    tx: &Transaction,
    flow_id: &str,
    approved_version: u32,
    now_ms: i64,
) -> Result<()> {
    let approved_version = version_i64(approved_version);
    let versions = tx.prepare("SELECT version FROM install_cards WHERE flow_id=?1 AND version < ?2 AND state='pending'")?
        .query_map(params![flow_id, approved_version], |row| row.get::<_, u32>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
    for version in versions {
        crate::restore_at_rest::undo::ended_attempts::retain_flow(tx, flow_id, Some(version))?;
        crate::secret_revocation::enqueue(tx, flow_id, Some(version), false, now_ms)?;
    }
    tx.execute(
        "UPDATE installs SET state='superseded', approval_ref='basal:superseded', \
             approval_kind='unknown', install_check_error=NULL \
         WHERE flow_id=?1 AND version < ?2 AND state='validated' \
           AND EXISTS (SELECT 1 FROM install_cards c \
                       WHERE c.flow_id=installs.flow_id AND c.version=installs.version \
                         AND c.state='pending')",
        params![flow_id, approved_version],
    )?;
    crate::cards::enqueue_withdrawals(
        tx,
        basal_host::consent::InstallKind::Flow,
        "flow_id=?1 AND version < ?2 AND state='pending'",
        params![flow_id, approved_version],
    )?;
    tx.execute(
        "UPDATE install_cards SET state='stale', decided_by='basal', decided_at=?3 \
         WHERE flow_id=?1 AND version < ?2 AND state='pending'",
        params![flow_id, approved_version, now_ms],
    )?;
    Ok(())
}

/// Mark a pending card stale when its installed version has already been superseded.
pub(crate) fn supersede_pending_card(
    tx: &Transaction,
    flow_id: &str,
    version: u32,
    now_ms: i64,
) -> Result<()> {
    let pending: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM install_cards WHERE flow_id=?1 AND version=?2 AND state='pending')", params![flow_id, version], |row| row.get(0))?;
    if pending {
        crate::restore_at_rest::undo::ended_attempts::retain_flow(tx, flow_id, Some(version))?;
        crate::secret_revocation::enqueue(tx, flow_id, Some(version), false, now_ms)?;
    }
    tx.execute(
        "UPDATE installs SET state='superseded', approval_ref='basal:superseded', \
             approval_kind='unknown', install_check_error=NULL \
         WHERE flow_id=?1 AND version=?2 AND state='validated'",
        params![flow_id, version_i64(version)],
    )?;
    crate::cards::enqueue_withdrawals(
        tx,
        basal_host::consent::InstallKind::Flow,
        "flow_id=?1 AND version=?2 AND state='pending'",
        params![flow_id, version_i64(version)],
    )?;
    tx.execute(
        "UPDATE install_cards SET state='stale', decided_by='basal', decided_at=?3 \
         WHERE flow_id=?1 AND version=?2 AND state='pending'",
        params![flow_id, version_i64(version), now_ms],
    )?;
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApprovalProvenance<'a> {
    Card,
    /// The vault confirmed the keys after the person's answer was recorded.
    CardAfterKeys,
    Policy(&'a str),
    Import,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApprovalProof {
    /// An exact version binding in a card answer or an exported card approval.
    Card,
    /// A permitted policy decision or a historical approval with no explicit card proof.
    Other,
}

/// Approves an installed version whose code hash is `code_hash`. The
/// previously approved version is superseded; runs already admitted under
/// it keep running it.
#[allow(clippy::too_many_arguments)]
pub fn approve(
    tx: &Transaction,
    flow_id: &str,
    version: u32,
    code_hash: &[u8; 32],
    provenance: (&str, ApprovalProvenance<'_>),
    proof: ApprovalProof,
    now_ms: i64,
    schedule: &SchedulerConfig,
) -> std::result::Result<Option<Approval>, InstallError> {
    approve_with_resolved_agents(
        tx,
        flow_id,
        version,
        code_hash,
        provenance,
        proof,
        now_ms,
        schedule,
        &crate::grant_loss::ResolvedAgents::new(),
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn approve_with_resolved_agents(
    tx: &Transaction,
    flow_id: &str,
    version: u32,
    code_hash: &[u8; 32],
    provenance: (&str, ApprovalProvenance<'_>),
    proof: ApprovalProof,
    now_ms: i64,
    schedule: &SchedulerConfig,
    resolved_agents: &crate::grant_loss::ResolvedAgents,
) -> std::result::Result<Option<Approval>, InstallError> {
    approve_version(
        tx,
        (flow_id, version, code_hash),
        provenance,
        proof,
        (now_ms, ApprovalPath::Ordinary),
        schedule,
        resolved_agents,
    )
}

/// Writes an exact card approval after settlement has checked and retired
/// its wait in this transaction. The new schedule must not inherit old work.
pub(crate) fn approve_resuming(
    tx: &Transaction,
    version: (&str, u32, &[u8; 32]),
    provenance: (&str, ApprovalProvenance<'_>),
    now_ms: i64,
    start_ms: i64,
    schedule: &SchedulerConfig,
) -> std::result::Result<Option<Approval>, InstallError> {
    approve_version(
        tx,
        version,
        provenance,
        ApprovalProof::Card,
        (now_ms, ApprovalPath::Restored(start_ms)),
        schedule,
        &crate::grant_loss::ResolvedAgents::new(),
    )
}

enum ApprovalPath<'a> {
    Ordinary,
    Restored(i64),
    BoundAnswer(&'a str),
}

/// Only the provider answer path may settle the exact card pinned by a regrant.
pub(crate) fn approve_bound_answer(
    tx: &Transaction<'_>,
    card: &crate::cards::CardRecord,
    provenance: (&str, ApprovalProvenance<'_>),
    now_ms: i64,
    schedule: &SchedulerConfig,
    resolved_agents: &crate::grant_loss::ResolvedAgents,
) -> std::result::Result<Option<Approval>, InstallError> {
    let install_id = card
        .install_id
        .as_deref()
        .ok_or_else(|| CoreError::Corrupt("bound install answer has no install id".into()))?;
    approve_version(
        tx,
        (&card.flow_id, card.version, &card.code_hash),
        provenance,
        ApprovalProof::Card,
        (now_ms, ApprovalPath::BoundAnswer(install_id)),
        schedule,
        resolved_agents,
    )
}

fn approve_version(
    tx: &Transaction,
    (flow_id, version, code_hash): (&str, u32, &[u8; 32]),
    provenance: (&str, ApprovalProvenance<'_>),
    proof: ApprovalProof,
    (now_ms, path): (i64, ApprovalPath<'_>),
    schedule: &SchedulerConfig,
    resolved_agents: &crate::grant_loss::ResolvedAgents,
) -> std::result::Result<Option<Approval>, InstallError> {
    type VersionRow = (Vec<u8>, String, String, Option<i64>, String);
    let row: Option<VersionRow> = tx
        .query_row(
            "SELECT code_hash, state, author, revoked_at, manifest FROM installs \
             WHERE flow_id = ?1 AND version = ?2",
            params![flow_id, version_i64(version)],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()?;
    let Some((hash, state, author, revoked_at, manifest)) = row else {
        return Err(InstallError::NoSuchVersion {
            flow_id: flow_id.to_owned(),
            version,
        });
    };
    if hash.as_slice() != code_hash.as_slice() {
        return Err(InstallError::HashMismatch {
            flow_id: flow_id.to_owned(),
            version,
        });
    }
    crate::agent_retirement::check_author(tx, flow_id, &author)?;
    use crate::restore_at_rest::undo::regrant;
    if revoked_at.is_some() || regrant::install_is_denied(tx, flow_id, version)? {
        return Err(InstallError::Revoked {
            flow_id: flow_id.to_owned(),
            version,
        });
    }
    use crate::restore_at_rest::customs;
    refuse_restored_install(tx, flow_id, version)?;
    if state == "approved" {
        // A retried approval changes nothing, its schedule included.
        let has_schedule = schedule::table::load(tx, flow_id)?.is_some();
        return Ok(has_schedule.then_some(Approval::Unchanged));
    }
    let approved = version_floor(tx, flow_id)?;
    let exact_regrant = match path {
        ApprovalPath::BoundAnswer(id) if approved == Some(version) => {
            regrant::permits_filing(tx, flow_id, version, code_hash, Some(id))?
        }
        _ => false,
    };
    if state == "superseded" || (approved.is_some_and(|a| a >= version) && !exact_regrant) {
        return Err(InstallError::StaleVersion {
            flow_id: flow_id.to_owned(),
            version,
            approved: approved.unwrap_or(version),
        });
    }
    // An approval both replaces attribution and makes a version serve. Check
    // the effective old owner and the new, explicit owner before either change.
    crate::restore_at_rest::home_wait::refuse_flow_install(tx, flow_id, &author)?;
    if proof != ApprovalProof::Card {
        let parsed = Manifest::parse_stored(&manifest).map_err(InstallError::Manifest)?;
        let reason = if parsed
            .secrets
            .as_ref()
            .is_some_and(|secrets| !secrets.is_empty())
        {
            Some("secrets require explicit card approval provenance")
        } else if matches!(parsed.audience, Some(crate::manifest::Audience::Global {})) {
            Some("global audience requires a card approval")
        } else if fixed_recipients(&parsed) {
            Some("fixed recipients require a card approval")
        } else if uninstalled(tx, flow_id)? {
            Some("a flow that the operator removed requires a card approval")
        } else if matches!(
            provenance.1,
            ApprovalProvenance::Card | ApprovalProvenance::CardAfterKeys
        ) {
            Some("card provenance requires card proof")
        } else {
            None
        };
        if let Some(reason) = reason {
            return Err(CoreError::Invalid(reason.into()).into());
        }
    }
    let restored_owner = if provenance.1 == ApprovalProvenance::Card {
        crate::agent_move::restored_use::flow_owner(tx, flow_id)?
    } else {
        None
    };
    if customs::pin(tx, flow_id)?.is_some() {
        customs::displace_attempt(tx, flow_id, now_ms)?;
        tx.execute("DELETE FROM restored_customs WHERE flow_id=?1", [flow_id])?;
    }
    supersede_older_pending_cards(tx, flow_id, version, now_ms)?;
    crate::secret_revocation::retire_approved(tx, flow_id, now_ms)?;
    regrant::finish(tx, flow_id, version)?;
    tx.execute(
        "UPDATE installs SET state = 'superseded' WHERE flow_id = ?1 AND state = 'approved'",
        [flow_id],
    )?;
    let (reference, provenance) = provenance;
    write_install_approval(tx, flow_id, version, now_ms, (reference, provenance))?;
    if crate::grant_loss::retirement_cleared_by(tx, flow_id, &author, &manifest, resolved_agents)? {
        tx.execute("UPDATE flows SET agent_retirement=NULL, disabled_reason=CASE WHEN disabled_by IN ('basal','core') AND disabled_reason='agent_retired' THEN 'retirement_cleared' ELSE disabled_reason END WHERE flow_id=?1", [flow_id])?;
    }
    crate::grant_loss::clear(tx, flow_id, now_ms)?;
    let was_removed = crate::packages::removed(tx, flow_id)?;
    let old_owner: Option<String> =
        tx.query_row("SELECT owner FROM flows WHERE flow_id=?1", [flow_id], |r| {
            r.get(0)
        })?;
    write_flow_approval(tx, flow_id, version, &author, now_ms)?;
    crate::attribution::flow_approved(tx, flow_id, old_owner.as_deref() != Some(&author), now_ms)?;
    let approval = if let ApprovalPath::Restored(start_ms) = path {
        schedule::table::remove(tx, flow_id)?;
        if !enable(tx, flow_id, now_ms)? {
            return Err(CoreError::Corrupt(
                "restored approval could not lift its reserved pause".into(),
            )
            .into());
        }
        installed_schedule(tx, flow_id, version)?
            .map(|flow| {
                schedule::table::approve_restored(tx, &flow, timestamp(start_ms)?, schedule)
            })
            .transpose()?
    } else {
        schedule_approved(tx, flow_id, version, now_ms, schedule)?
    };
    // Revocation stops the approved version, not its successor. Keep stops
    // the operator or owner made, or that Basal made after repeated rate limits.
    // A retirement stop Basal recorded lasts until the new owner and manifest
    // no longer involve the agent.
    // An operator uninstall is also version-specific: a fresh approval brings
    // the flow back. An independent operator pause retains its original reason
    // and is not undone by approving code.
    if flow(tx, flow_id)?.is_some_and(|f| {
        f.disabled_by.as_deref().is_some_and(basal_disable)
            && f.disabled_reason.as_deref() != Some("agent_retired")
    }) {
        enable(tx, flow_id, now_ms)?;
    }
    if was_removed
        && flow(tx, flow_id)?.is_some_and(|f| {
            f.disabled_by.as_deref().is_some_and(is_operator)
                && f.disabled_reason.as_deref() == Some("uninstalled")
        })
    {
        enable(tx, flow_id, now_ms)?;
    }
    // A flow that moved in from another computer waits disabled until code
    // is approved here; approval puts it back in its source's enable state.
    crate::agent_move::lift_move(tx, flow_id, now_ms)?;
    if provenance != ApprovalProvenance::Import {
        record_version_change(
            tx,
            VersionSource::Install,
            (flow_id, version),
            VersionChange::Active,
            now_ms,
        )?;
        mark_replacement_used(tx)?;
    }
    if provenance == ApprovalProvenance::Card {
        crate::agent_move::restored_use::mark_owners_in_tx(
            tx,
            restored_owner.as_deref(),
            Some(&author),
        )?;
    }
    Ok(approval)
}

pub(crate) fn write_install_approval(
    tx: &Transaction,
    flow_id: &str,
    version: u32,
    now_ms: i64,
    (reference, provenance): (&str, ApprovalProvenance<'_>),
) -> Result<()> {
    let (kind, rule) = match provenance {
        ApprovalProvenance::Card | ApprovalProvenance::CardAfterKeys => ("card", None),
        ApprovalProvenance::Policy(rule) => ("policy", Some(rule)),
        ApprovalProvenance::Import => ("import", None),
        ApprovalProvenance::Unknown => ("unknown", None),
    };
    tx.execute(
        "UPDATE installs SET state = 'approved', approval_ref = ?3, approved_at = ?4, approval_kind=?5, approval_rule=?6, install_check_error=NULL \
         WHERE flow_id = ?1 AND version = ?2",
        params![flow_id, version_i64(version), reference, now_ms, kind, rule],
    )?;
    Ok(())
}

pub(crate) fn write_flow_approval(
    tx: &Transaction,
    flow_id: &str,
    version: u32,
    author: &str,
    now_ms: i64,
) -> Result<()> {
    crate::agent_move::residence::changes::before(tx, author, now_ms)?;
    tx.execute(
        "UPDATE flows SET approved_version = ?2, owner = ?3, first_approved_at = COALESCE(first_approved_at, ?4), removed=0, removed_by=NULL, removed_at=NULL WHERE flow_id = ?1",
        params![flow_id, version_i64(version), author, now_ms],
    )?;
    Ok(())
}

pub fn fixed_recipients(manifest: &Manifest) -> bool {
    use crate::manifest::{AUDIENCE_TARGET, SinkGrant};
    let fixed = |agent: &str| agent != AUDIENCE_TARGET;
    manifest.sinks.iter().any(|sink| match sink {
        SinkGrant::Digest(grant) => fixed(&grant.agent),
        SinkGrant::Room(_) | SinkGrant::Notice(_) => true,
        SinkGrant::Wait(_) => false,
    }) || manifest
        .status
        .iter()
        .chain(&manifest.board_read)
        .any(|agent| fixed(agent))
        || manifest.board.iter().any(|grant| fixed(&grant.agent))
        || !manifest.claims.is_empty()
        || manifest
            .facts
            .as_ref()
            .is_some_and(|facts| facts.targets.iter().any(|agent| fixed(agent)))
}

/// Brings the flow's schedule in line with the version just approved, in
/// the approval's transaction: a version with a schedule trigger creates or
/// replaces the schedule (planning what the old one owed first); a version
/// without one removes any schedule an earlier version had, with its
/// planned fires.
fn schedule_approved(
    tx: &Transaction,
    flow_id: &str,
    version: u32,
    now_ms: i64,
    config: &SchedulerConfig,
) -> std::result::Result<Option<Approval>, InstallError> {
    match installed_schedule(tx, flow_id, version)? {
        Some(flow) => {
            let approval = schedule::table::approve(tx, &flow, timestamp(now_ms)?, config)?;
            if crate::replacement_stop::read(tx, flow_id)?.is_some() {
                schedule::table::disable_at_ms(tx, flow_id, now_ms)?;
            }
            Ok(Some(approval))
        }
        None => {
            schedule::table::remove(tx, flow_id)?;
            Ok(None)
        }
    }
}

pub(crate) fn check_preview_schedule(
    tx: &Transaction,
    flow_id: &str,
    version: u32,
    now_ms: i64,
) -> Result<()> {
    if let Some(flow) = installed_schedule(tx, flow_id, version)? {
        schedule::table::check_new_approval(&flow, timestamp(now_ms)?)?;
    }
    Ok(())
}

fn installed_schedule(
    tx: &Transaction,
    flow_id: &str,
    version: u32,
) -> Result<Option<ScheduledFlow>> {
    let manifest_text: String = tx.query_row(
        "SELECT manifest FROM installs WHERE flow_id = ?1 AND version = ?2",
        params![flow_id, version_i64(version)],
        |r| r.get(0),
    )?;
    let manifest = Manifest::parse_stored(&manifest_text)
        .map_err(|e| CoreError::Corrupt(format!("installed manifest of {flow_id}: {e}")))?;
    Ok(manifest.trigger.schedule.map(|spec| ScheduledFlow {
        flow_id: flow_id.to_owned(),
        version: u64::from(version),
        spec,
    }))
}

fn timestamp(ms: i64) -> Result<jiff::Timestamp> {
    jiff::Timestamp::from_millisecond(ms).map_err(|e| CoreError::Invalid(format!("time {ms}: {e}")))
}

/// The approved version of a flow: what admission copies into each new run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Approved {
    pub version: u32,
    pub code_hash: [u8; 32],
    pub script: String,
    pub manifest: String,
}

#[cfg(test)]
thread_local! {
    /// How often a flow's approval was read, with its script and manifest.
    pub(crate) static APPROVAL_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub fn approved(conn: &Connection, flow_id: &str) -> Result<Option<Approved>> {
    #[cfg(test)]
    APPROVAL_READS.with(|reads| reads.set(reads.get() + 1));
    Ok(crate::standing::serving_approval(conn, flow_id)?.map(|(_, approved)| approved))
}

/// Why core no longer stands behind `version` of `flow_id`, if basal has
/// recorded that it does not (see [`revoke`]).
pub fn revocation(conn: &Connection, flow_id: &str, version: u32) -> Result<Option<String>> {
    let instance: Option<String> = conn
        .query_row(
            "SELECT reason FROM instance_revocations WHERE flow_id=?1 AND version=?2",
            params![flow_id, version],
            |r| r.get(0),
        )
        .optional()?;
    if instance.is_some() {
        return Ok(instance);
    }
    if conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM flows f JOIN catalog_installs i ON i.package=f.package
          WHERE f.flow_id=?1 AND i.version=?2 AND i.revoked_at IS NOT NULL)",
        params![flow_id, version],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(Some("catalog pin revoked".into()));
    }
    let reason: Option<Option<String>> = conn
        .query_row(
            "SELECT revoked_reason FROM installs WHERE flow_id = ?1 AND version = ?2 \
             AND revoked_at IS NOT NULL",
            params![flow_id, version_i64(version)],
            |r| r.get(0),
        )
        .optional()?;
    Ok(reason.map(Option::unwrap_or_default))
}

#[derive(Clone, Copy)]
pub(crate) enum VersionSource {
    Install,
    Package,
    Instance,
}

#[derive(Clone, Copy)]
pub(crate) enum VersionChange {
    Active,
    Revoked,
}

/// Use the identity of the changed version, not the flow's current pointer.
pub(crate) fn record_version_change(
    tx: &Transaction<'_>,
    source: VersionSource,
    id: (&str, u32),
    change: VersionChange,
    now: i64,
) -> Result<()> {
    let (flow, version) = id;
    let (kind, select, assign) = match source {
        VersionSource::Install => (
            "flow",
            "SELECT install_id,code_hash FROM installs WHERE flow_id=?1 AND version=?2",
            "UPDATE installs SET install_id=?3 WHERE flow_id=?1 AND version=?2",
        ),
        VersionSource::Package => (
            "package",
            "SELECT install_id,code_hash FROM package_approvals WHERE package=?1 AND version=?2",
            "UPDATE package_approvals SET install_id=?3 WHERE package=?1 AND version=?2",
        ),
        VersionSource::Instance => (
            "flow",
            "SELECT i.install_id,p.code_hash FROM instance_install_ids i JOIN flows f USING(flow_id) \
             JOIN package_versions p ON p.package=f.package AND p.version=i.version \
             WHERE i.flow_id=?1 AND i.version=?2
             UNION ALL
             SELECT i.install_id,p.code_hash FROM instance_install_ids i JOIN flows f USING(flow_id)
             JOIN catalog_installs p ON p.package=f.package AND p.version=i.version
             WHERE i.flow_id=?1 AND i.version=?2 AND json_type(p.manifest,'$.params')='object'",
            "UPDATE instance_install_ids SET install_id=?3 WHERE flow_id=?1 AND version=?2",
        ),
    };
    let (install_id, hash): (Option<String>, Vec<u8>) =
        tx.query_row(select, params![flow, version], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    let install_id = match install_id {
        Some(id) => id,
        None => {
            // A legacy flow or parent may not have been assigned an identity yet.
            let id = match source {
                VersionSource::Install => crate::cards::mint_proven_install_id(tx)?,
                _ => crate::cards::mint_install_id(tx)?,
            };
            tx.execute(assign, params![flow, version, id])?;
            id
        }
    };
    let state = match change {
        VersionChange::Active => "active",
        VersionChange::Revoked => {
            tx.execute(
                "INSERT INTO revoked_install_ids(install_id) VALUES (?1) ON CONFLICT(install_id) DO NOTHING",
                [&install_id],
            )?;
            "revoked"
        }
    };
    crate::template_events::enqueue_version(tx, id, (kind, &install_id, &hash), state, now)
}

/// Revokes `version` of `flow_id`. The version is never activated or approved
/// again. If it is the flow's approved version, the flow is left
/// with no approved version (so `flow.health` lists it as `unapproved`),
/// and is disabled by basal with `reason`, which stops its schedule and
/// tells its owner as every disable does. Returns false when the version
/// was already recorded as revoked (nothing is written then).
/// Revoking a package cascades to every instance that materialized the version.
/// An instance loses its current approval and schedule only if they point to
/// the revoked version. Its enable state is independent of approval, so
/// materializing a different approved version can admit work again.
pub fn revoke(
    tx: &Transaction,
    flow_id: &str,
    version: u32,
    reason: &str,
    now_ms: i64,
) -> Result<bool> {
    let package: Option<String> = tx
        .query_row(
            "SELECT package FROM flows WHERE flow_id=?1",
            [flow_id],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    if package.is_some() {
        let changed = revoke_instance(tx, flow_id, version, reason, now_ms)?;
        if changed {
            mark_replacement_used(tx)?;
        }
        return Ok(changed);
    }
    if crate::packages::is_registered(tx, flow_id)? {
        let changed = revoke_package(tx, flow_id, version, reason, now_ms)?;
        if changed {
            mark_replacement_used(tx)?;
        }
        return Ok(changed);
    }
    let row: Option<(String, Option<i64>)> = tx
        .query_row(
            "SELECT state, revoked_at FROM installs WHERE flow_id = ?1 AND version = ?2",
            params![flow_id, version_i64(version)],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((state, revoked_at)) = row else {
        return Err(CoreError::Corrupt(format!(
            "no install of {flow_id} v{version} to revoke"
        )));
    };
    if revoked_at.is_some() {
        return Ok(false);
    }
    crate::secret_revocation::revoke_version(tx, flow_id, version, now_ms)?;
    // A revoked approved version is no longer the approved one; `revoked_at`
    // is what tells it apart from a version a newer approval replaced.
    tx.execute(
        "UPDATE installs SET revoked_at = ?3, revoked_reason = ?4, \
         state = CASE state WHEN 'approved' THEN 'superseded' ELSE state END \
         WHERE flow_id = ?1 AND version = ?2",
        params![flow_id, version_i64(version), now_ms, reason],
    )?;
    if crate::restore_at_rest::customs::pin(tx, flow_id)? == Some(version) {
        crate::restore_at_rest::customs::displace_attempt(tx, flow_id, now_ms)?;
    }
    if state == "approved" {
        tx.execute(
            "UPDATE flows SET approved_version = NULL WHERE flow_id = ?1",
            [flow_id],
        )?;
        match disable(tx, flow_id, &Actor::Core, reason, now_ms) {
            Ok(_) => {}
            Err(InstallError::Store(e)) => return Err(e),
            Err(e) => return Err(CoreError::Invalid(e.to_string())),
        }
    }
    record_version_change(
        tx,
        VersionSource::Install,
        (flow_id, version),
        VersionChange::Revoked,
        now_ms,
    )?;
    mark_replacement_used(tx)?;
    Ok(true)
}

fn revoke_instance(
    tx: &Transaction,
    flow_id: &str,
    version: u32,
    reason: &str,
    now_ms: i64,
) -> Result<bool> {
    let changed = tx.execute(
        "INSERT OR IGNORE INTO instance_revocations (flow_id,version,reason,revoked_at) \
         SELECT flow_id,version,?3,?4 FROM instance_install_ids WHERE flow_id=?1 AND version=?2",
        params![flow_id, version, reason, now_ms],
    )? != 0;
    if tx.execute(
        "UPDATE flows SET approved_version=NULL WHERE flow_id=?1 AND approved_version=?2",
        params![flow_id, version],
    )? != 0
    {
        let now = jiff::Timestamp::from_millisecond(now_ms)
            .map_err(|e| CoreError::Invalid(e.to_string()))?;
        crate::schedule::table::disable(tx, flow_id, now)?;
        crate::decisions::close_stale_reenable(tx, flow_id, now_ms)?;
    }
    if changed {
        record_version_change(
            tx,
            VersionSource::Instance,
            (flow_id, version),
            VersionChange::Revoked,
            now_ms,
        )?;
        crate::secret_revocation::revoke_instance(tx, flow_id, version, now_ms)?;
    }
    Ok(changed)
}

fn revoke_package(
    tx: &Transaction,
    package: &str,
    version: u32,
    reason: &str,
    now_ms: i64,
) -> Result<bool> {
    let changed = tx.execute(
        "UPDATE package_approvals SET state='revoked' WHERE package=?1 AND version=?2 AND state<>'revoked'",
        params![package, version],
    )? != 0;
    if !changed {
        return Ok(false);
    }
    record_version_change(
        tx,
        VersionSource::Package,
        (package, version),
        VersionChange::Revoked,
        now_ms,
    )?;
    let instances = tx
        .prepare(
            "SELECT i.flow_id FROM instance_install_ids i JOIN flows f USING(flow_id) \
         WHERE f.package=?1 AND i.version=?2 ORDER BY i.flow_id",
        )?
        .query_map(params![package, version], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in instances {
        revoke_instance(tx, &id, version, reason, now_ms)?;
    }
    Ok(true)
}

impl Runtime {
    pub fn revoked_install_ids(&self, after: Option<&str>, limit: u16) -> Result<Value> {
        if !(1..=200).contains(&limit) {
            return Err(CoreError::Invalid("limit must be between 1 and 200".into()));
        }
        self.store().write(|tx| {
            let after = match after {
                None => 0,
                Some(token) => tx.query_row("SELECT seq FROM revoked_install_id_cursors WHERE token=?1", [token], |r| r.get(0))
                    .optional()?.ok_or_else(|| CoreError::Invalid("after was not issued by basal".into()))?,
            };
            let mut stmt = tx.prepare_cached(
                "SELECT seq,install_id FROM revoked_install_ids WHERE seq>?1 ORDER BY seq LIMIT ?2",
            )?;
            let mut page = stmt.query_map(params![after, i64::from(limit) + 1], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
            })?.collect::<rusqlite::Result<Vec<_>>>()?;
            let next = if page.len() > usize::from(limit) {
                page.pop();
                let (seq, _) = page.last().expect("positive limit");
                // Reuse the token for the same boundary across retries and restarts.
                tx.execute("INSERT INTO revoked_install_id_cursors(seq) VALUES(?1) ON CONFLICT(seq) DO NOTHING", [seq])?;
                Some(tx.query_row("SELECT token FROM revoked_install_id_cursors WHERE seq=?1", [seq], |r| r.get::<_, String>(0))?)
            } else {
                None
            };
            let ids: Vec<_> = page.into_iter().map(|(_, id)| id).collect();
            Ok(json!({"install_ids":ids,"next":next}))
        })
    }
}

/// A flow's enablement and ownership.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowRecord {
    pub flow_id: String,
    pub owner: Option<String>,
    pub enabled: bool,
    pub approved_version: Option<u32>,
    pub disabled_by: Option<String>,
    pub disabled_reason: Option<String>,
}

/// The approved version as a column of a query on `flows`: `NULL` for a package
/// instance whose approval of that version was revoked.
pub(crate) const STANDING_VERSION: &str = "CASE WHEN package IS NOT NULL AND EXISTS \
     (SELECT 1 FROM instance_revocations r WHERE r.flow_id=flows.flow_id AND r.version=flows.approved_version) \
     THEN NULL ELSE approved_version END";

pub fn flow(conn: &Connection, flow_id: &str) -> Result<Option<FlowRecord>> {
    type Row = (
        Option<String>,
        String,
        Option<i64>,
        Option<String>,
        Option<String>,
    );
    let row: Option<Row> = conn
        .query_row(
            &format!(
                "SELECT owner, state, {STANDING_VERSION}, disabled_by, disabled_reason FROM flows \
                 WHERE flow_id = ?1"
            ),
            [flow_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()?;
    row.map(|(owner, state, approved, by, reason)| {
        Ok(FlowRecord {
            flow_id: flow_id.to_owned(),
            owner,
            enabled: match state.as_str() {
                "enabled" => true,
                "disabled" => false,
                other => return Err(CoreError::Corrupt(format!("flow state {other:?}"))),
            },
            approved_version: approved
                .map(|v| u32::try_from(v).map_err(|_| CoreError::Corrupt(format!("version {v}"))))
                .transpose()?,
            disabled_by: by,
            disabled_reason: reason,
        })
    })
    .transpose()
}

/// Whether the flow is disabled. A flow with no record is treated as
/// disabled: nothing about it was ever approved.
pub fn is_disabled(conn: &Connection, flow_id: &str) -> Result<bool> {
    let state: Option<String> = conn
        .prepare_cached("SELECT state FROM flows WHERE flow_id = ?1")?
        .query_row([flow_id], |r| r.get(0))
        .optional()?;
    Ok(state.as_deref() != Some("enabled"))
}

/// How a disable by the runtime itself (auto-disable for sustained
/// saturation) is recorded in `flows.disabled_by`.
pub const RUNTIME_ACTOR: &str = "runtime";

/// How older stores recorded an approval-related disable.
pub const CORE_ACTOR: &str = "core";
/// How basal records an approval-related disable.
pub const BASAL_ACTOR: &str = "basal";

pub fn basal_disable(by: &str) -> bool {
    matches!(by, BASAL_ACTOR | CORE_ACTOR)
}

/// How every operator disable begins in `flows.disabled_by`
/// (`operator:<who>`).
pub const OPERATOR_ACTOR_PREFIX: &str = "operator:";

/// Whether a stored actor label names the operator. A disable always carries
/// the prefix (`operator:operator`, or `operator:local-direct` for the desktop
/// app); a removal by the operator itself is stored as plain `operator`.
pub(crate) fn is_operator(label: &str) -> bool {
    label == "operator" || label.starts_with(OPERATOR_ACTOR_PREFIX)
}

/// Who disables a flow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Actor {
    /// The operator may disable any flow.
    Operator(String),
    /// An agent may disable only a flow it owns.
    Agent(String),
    /// The runtime itself, for sustained saturation.
    Runtime,
    /// Basal, which no longer authorizes the flow's approved version.
    Core,
}

impl Actor {
    fn label(&self) -> String {
        match self {
            Self::Operator(who) => format!("{OPERATOR_ACTOR_PREFIX}{who}"),
            Self::Agent(who) => format!("agent:{who}"),
            Self::Runtime => RUNTIME_ACTOR.to_owned(),
            Self::Core => BASAL_ACTOR.to_owned(),
        }
    }
}

/// A notification for a flow's owner, waiting in the outbox.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notification {
    /// `flow.owner_notice` for runtime failure and rate-disable notices.
    pub kind: String,
    pub flow_id: String,
    /// JSON with the details.
    pub body: String,
}

/// Disables a flow. Returns false when it was already disabled, unless the
/// caller can take over the disable.
pub fn disable(
    tx: &Transaction,
    flow_id: &str,
    actor: &Actor,
    reason: &str,
    now_ms: i64,
) -> std::result::Result<bool, InstallError> {
    disable_with_intent(
        tx,
        flow_id,
        actor,
        reason,
        now_ms,
        matches!(actor, Actor::Operator(_)),
    )
}

fn disable_with_intent(
    tx: &Transaction,
    flow_id: &str,
    actor: &Actor,
    reason: &str,
    now_ms: i64,
    displace_if_unchanged: bool,
) -> std::result::Result<bool, InstallError> {
    let Some(record) = flow(tx, flow_id)? else {
        return Err(InstallError::NoSuchFlow(flow_id.to_owned()));
    };
    if let Actor::Agent(agent) = actor
        && record.owner.as_deref() != Some(agent.as_str())
    {
        return Err(InstallError::NotOwner {
            flow_id: flow_id.to_owned(),
            agent: agent.clone(),
        });
    }
    let label = actor.label();
    if !disable_enabled(tx, flow_id, &label, reason, now_ms)? {
        // The flow is already disabled. Who disabled it decides who may
        // enable it again, and an owner may undo its own disable; so the
        // operator must be able to take over a disable the owner (or the
        // runtime) made, or the operator could not stop a flow its owner
        // had paused and would re-enable. The record moves to the
        // operator; the schedule is already stopped. An owner may also take
        // over a persona pause so switching on cannot undo the owner's stop.
        // When the persona is not off, owners can also take over a pause
        // caused by a provider withdrawing a grant, so its return cannot
        // undo the owner's stop.
        let by = record.disabled_by.as_deref();
        let owner_takes_over = matches!(actor, Actor::Agent(_))
            && (by == Some(crate::persona_off::DISABLED_BY)
                || (by.is_some_and(basal_disable)
                    && record.disabled_reason.as_deref() == Some("grant_lost")
                    && !crate::persona_off::instance_is_off(tx, flow_id)?));
        let takes_over = (matches!(actor, Actor::Operator(_)) || owner_takes_over)
            && !record.enabled
            && !by.is_some_and(|by| by.starts_with(OPERATOR_ACTOR_PREFIX));
        if !takes_over {
            // An operator can stop a pending Resume without changing an
            // existing pause or its attribution.
            if displace_if_unchanged {
                crate::restore_at_rest::customs::displace_attempt(tx, flow_id, now_ms)?;
            }
            return Ok(false);
        }
        let taken = tx.execute(
            "UPDATE flows SET disabled_by = ?2, disabled_reason = ?3, disabled_at = ?4 \
             WHERE flow_id = ?1 AND state = 'disabled'",
            params![flow_id, label, reason, now_ms],
        )?;
        if taken == 0 {
            return Ok(false);
        }
    }
    crate::restore_at_rest::customs::displace_attempt(tx, flow_id, now_ms)?;
    if matches!(actor, Actor::Operator(_)) {
        crate::decisions::close_stale_reenable(tx, flow_id, now_ms)?;
    }
    Ok(true)
}

pub(crate) fn disable_enabled(
    tx: &Transaction,
    flow_id: &str,
    by: &str,
    reason: &str,
    now_ms: i64,
) -> Result<bool> {
    let changed = tx.execute(
        "UPDATE flows SET state = 'disabled', disabled_by = ?2, disabled_reason = ?3, \
         disabled_at = ?4 WHERE flow_id = ?1 AND state = 'enabled'",
        params![flow_id, by, reason, now_ms],
    )? != 0;
    if changed {
        // Drop planned but unadmitted fires in the same commit as the pause.
        schedule::table::disable(tx, flow_id, timestamp(now_ms)?)?;
    }
    Ok(changed)
}

/// Runs `f` in a write transaction, committing what it wrote unless the
/// store itself failed. An install refusal is a decision, not a failure:
/// whatever was written before it (nothing that grants anything) stays.
fn decide<T>(
    rt: &Runtime,
    f: impl FnOnce(&Transaction) -> std::result::Result<T, InstallError>,
) -> std::result::Result<T, InstallError> {
    let result = rt
        .store()
        .write(|tx| match f(tx) {
            Err(InstallError::Store(e)) => Err(e),
            other => Ok(other),
        })
        .map_err(InstallError::Store)?;
    rt.shared.signal.bump();
    result
}

impl Runtime {
    /// Re-sending an exact historical version does not submit new bytes for
    /// approval. Retired module names, grants and older byte limits can differ.
    pub fn parse_install_manifest(
        &self,
        script: &str,
        text: &str,
    ) -> std::result::Result<Manifest, InstallError> {
        self.parse_install_version(script, text)
            .map(|(manifest, _)| manifest)
    }

    fn parse_install_version(
        &self,
        script: &str,
        text: &str,
    ) -> std::result::Result<(Manifest, Option<[u8; 32]>), InstallError> {
        let (manifest, intake_error) = match Manifest::parse_ordinary(text) {
            Ok(manifest) => (manifest, None),
            Err(error)
                if crate::manifest::is_prefrontal_name_error(&error)
                    || matches!(
                        error,
                        crate::manifest::ManifestError::LlmGrantRemoved
                            | crate::manifest::ManifestError::ApprovalTextTooLong { .. }
                    ) =>
            {
                let manifest = Manifest::parse_stored(text).map_err(|stored_error| {
                    InstallError::Manifest(
                        if error == crate::manifest::ManifestError::LlmGrantRemoved {
                            error.clone()
                        } else {
                            stored_error
                        },
                    )
                })?;
                (manifest, Some(error))
            }
            Err(error) => return Err(InstallError::Manifest(error)),
        };
        let hash = code_hash(script, text);
        let exists = self.store().read(|conn| {
            Ok(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM installs WHERE flow_id=?1 AND version=?2 AND code_hash=?3)",
                params![manifest.id, manifest.version, hash.as_slice()],
                |row| row.get(0),
            )?)
        })?;
        if exists {
            Ok((manifest, Some(hash)))
        } else if let Some(error) = intake_error {
            Err(InstallError::Manifest(error))
        } else {
            Ok((manifest, None))
        }
    }

    /// Validates and records a flow version. The steps that come between
    /// this and approval (the dry run and the operator's consent card) are
    /// not part of it.
    pub fn install(
        &self,
        request: &InstallRequest,
    ) -> std::result::Result<Installed, InstallError> {
        self.install_with_owner_check(request, false, None, true)
            .map(|(installed, _)| installed)
    }

    /// Installs on behalf of a non-operator who may only change their own flows.
    pub fn install_for_owner(
        &self,
        request: &InstallRequest,
    ) -> std::result::Result<Installed, InstallError> {
        self.install_with_owner_check(request, true, None, true)
            .map(|(installed, _)| installed)
    }

    /// Record new bytes and apply any local policy approval in the same
    /// transaction. Reinstalling stored bytes follows the existing approval
    /// and card state instead of applying the policy again. Bytes that came with
    /// a move count as new until a person is asked about them here: another
    /// computer checked and approved them, not this one.
    pub fn install_with_policy(
        &self,
        request: &InstallRequest,
        policy: &crate::install_policy::PolicyIntake,
    ) -> std::result::Result<(Installed, Vec<serde_json::Value>), InstallError> {
        self.install_with_owner_check(request, true, Some(policy), true)
    }

    /// Validate a version that arrived in a move without recording local use.
    pub fn recheck_moved_install(
        &self,
        request: &InstallRequest,
        policy: &crate::install_policy::PolicyIntake,
    ) -> std::result::Result<(Installed, Vec<serde_json::Value>), InstallError> {
        self.install_with_owner_check(request, true, Some(policy), false)
    }

    fn install_with_owner_check(
        &self,
        request: &InstallRequest,
        require_owner: bool,
        policy: Option<&crate::install_policy::PolicyIntake>,
        local_request: bool,
    ) -> std::result::Result<(Installed, Vec<serde_json::Value>), InstallError> {
        let cap = basal_proto::MAX_SCRIPT_BYTES;
        if request.script.len() > cap {
            return Err(InstallError::ScriptTooLarge {
                bytes: request.script.len(),
                cap,
            });
        }
        let (manifest, stored_hash) =
            self.parse_install_version(&request.script, &request.manifest)?;
        // The operator's choice to allow a loop is part of the moved version.
        let moved_override = match (policy, &stored_hash) {
            (Some(_), Some(hash)) => self.store().read(|conn| {
                crate::agent_move::waiting::unasked(conn, &manifest.id, manifest.version, hash)
            })?,
            _ => None,
        };
        let came_along = moved_override.is_some();
        let loop_override = request.loop_override || moved_override == Some(true);
        let stored_hash = stored_hash.filter(|_| !came_along);
        if require_owner {
            self.store()
                .read(|conn| Ok(check_install_owner(conn, &manifest.id, &request.author)))??;
        }
        if stored_hash.is_some() {
            self.store().read(|conn| {
                Ok(refuse_restored_install(
                    conn,
                    &manifest.id,
                    manifest.version,
                ))
            })??;
        }
        // Parse/intake errors precede version text, immutable-byte conflicts
        // and stale versions; all precede catalog/provider validation. These
        // state-dependent refusals are rechecked under the writer before use.
        use crate::agent_retirement as identity;
        let seen = identity::before_read(self, &request.author)?;
        let validation = if stored_hash.is_none() {
            // The version was numbered and described against its flow's others
            // when the agent installed it.
            if !came_along {
                self.store()
                    .read(|conn| Ok(check_install(conn, &manifest, request)))??;
            }
            Some(validate_with_policies(
                &manifest,
                &request.author,
                self.catalog(),
                &self.config().shell_denylist,
                loop_override,
            ))
        } else {
            None
        };
        let now = self.config().clock.now_ms();
        let mut approved = false;
        let record = |tx: &Transaction<'_>| {
            // The operator can install a version of a flow that belongs to an agent.
            crate::agent_move::refuse_held(tx, &request.author)?;
            crate::agent_move::refuse_held_flow(tx, &manifest.id)?;
            if require_owner {
                check_install_owner(tx, &manifest.id, &request.author)?;
            }
            if stored_hash.is_some() {
                refuse_restored_install(tx, &manifest.id, manifest.version)?;
            }
            if local_request {
                if stored_hash.is_none() {
                    crate::restore_at_rest::home_wait::refuse_flow_install(
                        tx,
                        &manifest.id,
                        &request.author,
                    )?;
                } else {
                    use basal_host::consent::InstallKind;
                    // A stored result is readable, but repeating the bytes
                    // can also file or renew the card for this version.
                    match crate::cards::filing(
                        tx,
                        InstallKind::Flow,
                        &manifest.id,
                        manifest.version,
                    ) {
                        Ok(filing) => crate::cards::refuse_waiting_flow_filing(
                            tx,
                            &manifest.id,
                            manifest.version,
                            &request.author,
                            &filing,
                        )?,
                        Err(InstallError::Store(error)) => return Err(error.into()),
                        Err(_) => {} // A revoked or superseded version cannot file.
                    }
                }
            }
            if let Some(code_hash) = stored_hash {
                let facts = match policy {
                    Some(policy) => policy.decide(tx, &manifest, &request.author, false)?.facts,
                    None => Vec::new(),
                };
                if local_request {
                    if crate::restore_at_rest::undo::regrant::open(
                        tx,
                        &manifest.id,
                        manifest.version,
                        &code_hash,
                        &request.author,
                        now,
                    )? {
                        mark_replacement_used(tx)?;
                        let owner = crate::agent_move::restored_use::flow_owner(tx, &manifest.id)?;
                        crate::agent_move::restored_use::mark_owners_in_tx(
                            tx,
                            owner.as_deref(),
                            Some(&request.author),
                        )?;
                    } else {
                        crate::cards::retire_denied_flow_card(
                            tx,
                            &manifest.id,
                            manifest.version,
                            now,
                        )?;
                    }
                }
                return Ok((
                    Installed {
                        flow_id: manifest.id.clone(),
                        version: manifest.version,
                        code_hash,
                        warnings: Vec::new(),
                        new: false,
                    },
                    facts,
                ));
            }
            if !came_along {
                check_install(tx, &manifest, request)?;
            }
            let validation = validation.expect("new bytes need validation")?;
            let decision = match policy {
                Some(policy) => {
                    policy.decide(tx, &manifest, &request.author, validation.changes_elsewhere)?
                }
                None => Default::default(),
            };
            let owner = if local_request {
                crate::agent_move::restored_use::flow_owner(tx, &manifest.id)?
            } else {
                None
            };
            let installed = record(tx, &manifest, request, validation, now)?;
            if installed.new {
                mark_replacement_used(tx)?;
            }
            // The settings don't stand for the operator where a loop is allowed,
            // and a card may have been filed since the bytes were read.
            let undecided = installed.new
                || (came_along
                    && !loop_override
                    && crate::agent_move::waiting::unasked(
                        tx,
                        &installed.flow_id,
                        installed.version,
                        &installed.code_hash,
                    )?
                    .is_some());
            if let Some(rule) = decision.rule.filter(|_| undecided) {
                approve(
                    tx,
                    &installed.flow_id,
                    installed.version,
                    &installed.code_hash,
                    ("policy", ApprovalProvenance::Policy(rule.as_str())),
                    ApprovalProof::Other,
                    now,
                    &self.config().schedule,
                )?;
                approved = true;
            }
            if local_request && (installed.new || approved) {
                crate::agent_move::restored_use::mark_owners_in_tx(
                    tx,
                    owner.as_deref(),
                    Some(&request.author),
                )?;
            }
            Ok((installed, decision.facts))
        };
        let outcome = identity::write(
            self,
            &request.author,
            seen,
            |refusal| refusal.install(&manifest.id, &request.author),
            |tx, _| match record(tx) {
                Err(InstallError::Store(e)) => Err(e),
                outcome => Ok(outcome),
            },
        )??;
        self.shared.signal.bump();
        if approved {
            self.recheck_moved_flows_after(Some(&manifest.id), None);
            self.release_unused_flow_routes_for(&manifest.id)?;
        }
        Ok(outcome)
    }

    /// Approves an installed version, bound to its code hash. New triggers
    /// are admitted under it; runs already admitted keep their version. The
    /// flow's schedule follows in the same commit: what happened to it is
    /// returned, `None` when the approved version has no schedule trigger
    /// (any schedule an earlier version had is removed).
    #[cfg(any(test, feature = "test-support"))]
    pub fn approve(
        &self,
        flow_id: &str,
        version: u32,
        code_hash: &[u8; 32],
        approval_ref: &str,
    ) -> std::result::Result<Option<Approval>, InstallError> {
        let now = self.config().clock.now_ms();
        let schedule = self.config().schedule.clone();
        // Whether a recorded agent retirement clears depends on registry
        // reads over the network. Resolve them before the store's writer is
        // held; the approval transaction re-checks everything against the
        // rows as they are then (see `grant_loss::retirement_cleared_by`).
        let targets = self
            .store()
            .read(|c| crate::grant_loss::retirement_lookups(c, flow_id, version))
            .map_err(InstallError::Store)?;
        let resolved = crate::grant_loss::resolve_agents(self.catalog(), &targets);
        decide(self, |tx| {
            approve_with_resolved_agents(
                tx,
                flow_id,
                version,
                code_hash,
                (approval_ref, ApprovalProvenance::Card),
                ApprovalProof::Card,
                now,
                &schedule,
                &resolved,
            )
        })
        .and_then(|outcome| {
            self.recheck_moved_flows_after(Some(flow_id), None);
            self.release_unused_flow_routes_for(flow_id)
                .map_err(InstallError::Store)?;
            Ok(outcome)
        })
    }

    /// Disables a flow at once. The operator may disable any flow; an agent
    /// only a flow it owns.
    pub fn disable_flow(
        &self,
        flow_id: &str,
        actor: &Actor,
        reason: &str,
    ) -> std::result::Result<bool, InstallError> {
        let now = self.config().clock.now_ms();
        let changed = decide(self, |tx| {
            crate::agent_move::refuse_held_flow(tx, flow_id)?;
            let owner = crate::agent_move::restored_use::flow_owner(tx, flow_id)?;
            let changed = disable(tx, flow_id, actor, reason, now)?;
            if changed {
                mark_replacement_used(tx)?;
            }
            if changed && matches!(actor, Actor::Agent(_) | Actor::Operator(_)) {
                crate::agent_move::restored_use::mark_owners_in_tx(tx, owner.as_deref(), None)?;
            }
            Ok(changed)
        })?;
        // Wake activations waiting for outcomes, so their next call is
        // checked against the flow's new state without delay.
        self.shared.signal.bump();
        Ok(changed)
    }

    /// Removes an operator-managed flow without deleting its history. The normal
    /// pause mechanism stops subsequent calls from runs already in flight.
    /// Queued events are refused so approving a later version cannot replay
    /// notices queued before removal.
    pub fn uninstall_flow(&self, flow_id: &str) -> std::result::Result<bool, InstallError> {
        self.uninstall_flow_as(flow_id, &Actor::Operator("operator".into()))
    }

    /// Removes a flow as `actor`: the operator as `operator`, or the admitted
    /// desktop app as `operator:local-direct`. The disable and the removal
    /// audit both record that actor, so a desktop uninstall is audited as
    /// `operator:local-direct` rather than `operator`.
    pub fn uninstall_flow_as(
        &self,
        flow_id: &str,
        actor: &Actor,
    ) -> std::result::Result<bool, InstallError> {
        let now = self.config().clock.now_ms();
        let mut removal_targets = Vec::new();
        decide(self, |tx| {
            crate::agent_move::refuse_removal_while_held(tx, flow_id)?;
            let Some(facts) = FlowFacts::load(tx, flow_id)? else {
                return Err(InstallError::NoSuchFlow(flow_id.to_owned()));
            };
            if facts.managed_by_core() {
                return Err(InstallError::ManagedByCore(flow_id.to_owned()));
            }
            if facts.removed {
                return Ok(false);
            }
            let owner = crate::agent_move::restored_use::flow_owner(tx, flow_id)?;
            disable_with_intent(tx, flow_id, actor, "uninstalled", now, true)?;
            if facts.is_instance() {
                crate::templates::end(tx, flow_id, now)?;
            }
            // The operator's own removal is audited as `operator`; any other
            // operator actor (today only the desktop app's `local-direct`)
            // is audited by its full `operator:<who>` label.
            let removed_by = match actor {
                Actor::Operator(who) if who == "operator" => "operator".to_owned(),
                _ => actor.label(),
            };
            tx.execute(
                "UPDATE flows SET removed=1, removed_by=?2, removed_at=?3 WHERE flow_id=?1",
                params![flow_id, removed_by, now],
            )?;
            removal_targets = crate::run_removal::capture(tx, flow_id, now)?;
            crate::secret_revocation::uninstall(tx, flow_id, now)?;
            tx.execute(
                "UPDATE event_receipts SET state='refused' WHERE flow_id=?1 AND state='backlog'",
                [flow_id],
            )?;
            mark_replacement_used(tx)?;
            if matches!(actor, Actor::Agent(_) | Actor::Operator(_)) {
                crate::agent_move::restored_use::mark_owners_in_tx(tx, owner.as_deref(), None)?;
            }
            Ok(true)
        })
        .and_then(|removed| {
            self.removal_captured(&removal_targets)
                .map_err(InstallError::Store)?;
            self.settle_run_removals().map_err(InstallError::Store)?;
            self.flush_refusals().map_err(InstallError::Store)?;
            if removed {
                self.release_unused_flow_routes_for(flow_id)
                    .map_err(InstallError::Store)?;
            }
            Ok(removed)
        })
    }

    /// Enables a disabled flow again. Operator only.
    #[cfg(any(test, feature = "test-support"))]
    pub fn enable_flow(&self, flow_id: &str) -> std::result::Result<bool, InstallError> {
        let now = self.config().clock.now_ms();
        decide(self, |tx| {
            let changed = enable(tx, flow_id, now)?;
            if changed {
                mark_replacement_used(tx)?;
            }
            Ok(changed)
        })
    }

    /// Enables a disabled flow on behalf of `actor`, deciding whether the
    /// actor may undo the flow's current disable in the same transaction
    /// that enables it (see [`enable_as`]). An instance that came back while a
    /// person had it stopped gets its creation run in that transaction too.
    pub fn enable_flow_as(
        &self,
        flow_id: &str,
        actor: &Actor,
    ) -> std::result::Result<bool, InstallError> {
        let now = self.config().clock.now_ms();
        let mut creation = None;
        let changed = decide(self, |tx| {
            crate::agent_move::refuse_held_flow(tx, flow_id)?;
            let owner = crate::agent_move::restored_use::flow_owner(tx, flow_id)?;
            let changed = enable_for(tx, flow_id, actor, now, true)?;
            creation = self.start_owed_creation(tx, flow_id, now)?;
            if changed {
                mark_replacement_used(tx)?;
                crate::agent_move::restored_use::mark_owners_in_tx(tx, owner.as_deref(), None)?;
            }
            Ok(changed)
        })?;
        self.creation_committed(creation.as_ref())
            .map_err(InstallError::Store)?;
        Ok(changed)
    }

    pub fn flow(&self, flow_id: &str) -> Result<Option<FlowRecord>> {
        self.store().read(|c| flow(c, flow_id))
    }

    /// Undelivered owner notices for tests, oldest first; internal refusal hints are excluded.
    #[cfg(any(test, feature = "test-support"))]
    pub fn outbox(&self) -> Result<Vec<Notification>> {
        self.store().read(|c| {
            let mut stmt = c.prepare(
                "SELECT kind, flow_id, body FROM outbox \
                 WHERE (kind='flow.owner_notice' AND bus_published_at IS NULL) \
                     OR (delivered_at IS NULL AND kind NOT IN ('flow.owner_notice','refusal_committed','codemode.late_result_ready','attribution.fact','flow_copy_changed.v1')) \
                 ORDER BY seq",
            )?;
            let rows = stmt
                .query_map([], |r| {
                    Ok(Notification {
                        kind: r.get(0)?,
                        flow_id: r.get(1)?,
                        body: r.get(2)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
    }
}

/// Whether the operator removed this flow and no approval has brought it back.
/// Only an approval on a card does that: neither an enable nor an install
/// policy may.
pub fn uninstalled(conn: &Connection, flow_id: &str) -> Result<bool> {
    Ok(FlowFacts::load(conn, flow_id)?.is_some_and(|facts| facts.removed_by_operator()))
}

fn facts(conn: &Connection, flow_id: &str) -> std::result::Result<FlowFacts, InstallError> {
    FlowFacts::load(conn, flow_id)?.ok_or_else(|| InstallError::NoSuchFlow(flow_id.to_owned()))
}

/// Enables a disabled flow for `actor`, unless retirement still stands. An agent
/// may undo its own disable, or a stopped grant-loss pause: a disable by
/// the operator is the operator's stop, and an auto-disable is the loop
/// protection for a flow whose limits saturated, so letting the owner undo
/// either would let a flow's own author override its brakes. The runtime
/// never enables a flow. Enabling a flow that is not disabled changes
/// nothing and is allowed for its owner. An authorized Resume makes a live,
/// unfired one-shot reminder due again at its original time.
pub fn enable_as(
    tx: &Transaction,
    flow_id: &str,
    actor: &Actor,
    now_ms: i64,
) -> std::result::Result<bool, InstallError> {
    enable_for(tx, flow_id, actor, now_ms, false)
}

fn enable_for(
    tx: &Transaction,
    flow_id: &str,
    actor: &Actor,
    now_ms: i64,
    explicit_request: bool,
) -> std::result::Result<bool, InstallError> {
    let Some(record) = flow(tx, flow_id)? else {
        return Err(InstallError::NoSuchFlow(flow_id.to_owned()));
    };
    let facts = facts(tx, flow_id)?;
    if !facts.removed
        && (matches!(actor, Actor::Operator(_))
            || matches!(actor, Actor::Agent(agent) if record.owner.as_ref() == Some(agent)))
    {
        if explicit_request && facts.restore_schedule_unreadable(tx, flow_id)? {
            return Err(InstallError::RestoreScheduleUnreadable);
        }
        crate::catalog_templates::refuse_flow_version(tx, flow_id)?;
    }
    if let Some(refusal) = facts.enable_refusal() {
        return Err(refusal.install(flow_id));
    }
    match actor {
        Actor::Operator(_) => refuse_unapproved_package(tx, flow_id)?,
        Actor::Runtime | Actor::Core => {
            return Err(InstallError::NotYourDisable {
                flow_id: flow_id.to_owned(),
                disabled_by: record.disabled_by.unwrap_or_default(),
                pause: None,
            });
        }
        Actor::Agent(agent) => {
            if record.owner.as_deref() != Some(agent.as_str()) {
                return Err(InstallError::NotOwner {
                    flow_id: flow_id.to_owned(),
                    agent: agent.clone(),
                });
            }
            refuse_unapproved_package(tx, flow_id)?;
            refuse_restored_enable(tx, flow_id)?;
            if record.enabled {
                return Ok(false);
            }
            let own = Actor::Agent(agent.clone()).label();
            let by = record.disabled_by.as_deref().unwrap_or_default();
            let replacement = crate::flow_actions::replacement_pause(
                tx,
                flow_id,
                by,
                record.disabled_reason.as_deref(),
            )?;
            let pause = crate::flow_actions::owner_pause(tx, flow_id, by, replacement)?;
            let refused = || InstallError::NotYourDisable {
                flow_id: flow_id.to_owned(),
                disabled_by: record.disabled_by.clone().unwrap_or_default(),
                pause,
            };
            match record.disabled_by.as_deref() {
                Some(by) if by == own => {}
                Some(crate::agent_move::MOVE_ACTOR) => {
                    return Err(match crate::agent_move::waiting::reason(tx, flow_id)? {
                        Some(reason) => InstallError::WaitsAfterMove {
                            flow_id: flow_id.to_owned(),
                            reason: reason.sentence(),
                        },
                        None => refused(),
                    });
                }
                Some(by)
                    if basal_disable(by)
                        && record.disabled_reason.as_deref() == Some("grant_lost")
                        && !crate::grant_loss::has_polling(tx, flow_id)? => {}
                _ => return Err(refused()),
            }
            if let Some(stop) = crate::replacement_stop::read(tx, flow_id)? {
                return Err(InstallError::NotYourDisable {
                    flow_id: flow_id.to_owned(),
                    disabled_by: stop.labels().0.into(),
                    pause: stop
                        .replacement
                        .then_some(crate::flow_actions::OwnerPause::ComputerReplaced),
                });
            }
        }
    }
    if explicit_request
        && !record.enabled
        && crate::restore_at_rest::home_wait::blocks_execution(tx, flow_id)?
    {
        return Err(CoreError::RestoreHomePending.into());
    }
    let operator_resume = explicit_request && matches!(actor, Actor::Operator(_));
    if let Some(floor) = crate::restore_at_rest::event_floor::correct_flow(tx, flow_id, now_ms)?
        && !facts.removed
        && !record.enabled
        && crate::restore_at_rest::end_reminder_before_floor(tx, flow_id, floor, now_ms)?
    {
        return Err(InstallError::FlowRemoved(flow_id.into()));
    }
    let result = enable_disabled(tx, flow_id, now_ms, operator_resume)?;
    let changed = result == EnableChange::Enabled;
    if changed {
        schedule::table::resume_reminder(tx, flow_id, timestamp(now_ms)?)?;
    }
    if result != EnableChange::Unchanged && matches!(actor, Actor::Operator(_)) {
        // A recreated instance keeps the uninstall as evidence until the
        // person lifts that stop, even if a separate pause still stands.
        tx.execute(
            "UPDATE flows SET removed_by=NULL, removed_at=NULL
             WHERE flow_id=?1 AND removed=0
               AND (removed_by='operator' OR removed_by GLOB 'operator:*')
               AND EXISTS(SELECT 1 FROM template_instances WHERE flow_id=?1)",
            [flow_id],
        )?;
    }
    Ok(changed)
}

/// Ends a disable without clearing any separate replacement stop. If the flow
/// switches on, its saturation history
/// is cleared, so windows from before the disable cannot count towards
/// disabling it again. Its schedule, if it has one, starts again in the same
/// commit, first due after `now_ms`: time spent disabled is not missed.
/// While the flow's persona is switched off, the flow stays stopped by that
/// switch and this returns false.
pub fn enable(
    tx: &Transaction,
    flow_id: &str,
    now_ms: i64,
) -> std::result::Result<bool, InstallError> {
    crate::catalog_templates::refuse_flow_version(tx, flow_id)?;
    Ok(enable_disabled(tx, flow_id, now_ms, false)? == EnableChange::Enabled)
}

fn enable_disabled(
    tx: &Transaction,
    flow_id: &str,
    now_ms: i64,
    operator_resume: bool,
) -> std::result::Result<EnableChange, InstallError> {
    if let Some(refusal) = facts(tx, flow_id)?.standing_refusal() {
        return Err(refusal.install(flow_id));
    }
    refuse_restored_enable(tx, flow_id)?;
    if let Some(row) = crate::standing::serving_current(tx, flow_id)?.filter(|row| row.denied) {
        return Err(InstallError::Revoked {
            flow_id: flow_id.to_owned(),
            version: row.version,
        });
    }
    if crate::persona_off::keeps_stopped(tx, flow_id, now_ms)? {
        return Ok(EnableChange::Unchanged);
    }
    // A card can speak for the operator about one specific stop. Only an
    // explicit Resume can clear the other stop as part of enabling this row.
    if operator_resume && is_disabled(tx, flow_id)? {
        crate::replacement_stop::clear(tx, flow_id)?;
    }
    Ok(resume_disabled(tx, flow_id, now_ms)?)
}

fn package_version_unapproved(conn: &Connection, flow_id: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached(&format!(
            "SELECT EXISTS(SELECT 1 FROM flows f WHERE f.flow_id=?1 AND {})",
            crate::packages::FLOW_VERSION_UNAPPROVED,
        ))?
        .query_row([flow_id], |r| r.get(0))?)
}

fn refuse_unapproved_package(
    conn: &Connection,
    flow_id: &str,
) -> std::result::Result<(), InstallError> {
    if package_version_unapproved(conn, flow_id)? {
        return Err(InstallError::PackageApprovalRequired);
    }
    Ok(())
}

fn refuse_restored_enable(
    conn: &Connection,
    flow_id: &str,
) -> std::result::Result<(), InstallError> {
    let wait = conn
        .query_row(
            "SELECT version,origin FROM restored_customs WHERE flow_id=?1",
            [flow_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((version, origin)) = wait {
        return Err(if revocation(conn, flow_id, version)?.is_some() {
            InstallError::Revoked {
                flow_id: flow_id.to_owned(),
                version,
            }
        } else {
            InstallError::RestoredApprovalRequired(origin)
        });
    }
    Ok(())
}

/// Standing refusals for the Resume action on Flows. `f`, `w` and `pin`
/// are the flow, its restore wait and its nonrevoked saved install. With no
/// explicit owner, any sole author of the flow has to be the pin's author.
/// The request still checks the exact target in the writer before reserving.
pub fn restored_resume_blocked_sql() -> String {
    let owner_waits = crate::restore_at_rest::home_wait::contains_sql("f.owner");
    let author_waits = restored_resume_author_waits_sql();
    let move_actor = crate::agent_move::MOVE_ACTOR;
    format!(
        "CASE WHEN pin.version IS NULL THEN 0 ELSE (
            f.approved_version IS NOT NULL OR f.state<>'disabled' OR f.removed=1 OR f.package IS NOT NULL
            OR f.disabled_by IS '{move_actor}' OR f.agent_retirement IS NOT NULL OR f.disabled_reason IS 'agent_retired'
            OR pin.state NOT IN ('approved','validated') OR pin.code_hash<>w.code_hash
            OR (w.install_id IS NOT NULL AND w.install_id IS NOT pin.install_id)
            OR EXISTS (SELECT 1 FROM template_instances t WHERE t.flow_id=f.flow_id)
            OR EXISTS (SELECT 1 FROM catalog_copies c WHERE c.flow_id=f.flow_id)
            OR EXISTS (SELECT 1 FROM agent_move_pending m WHERE m.flow_id=f.flow_id AND m.version=pin.version)
            OR EXISTS (SELECT 1 FROM agent_move_holds h WHERE h.agent_id IN (f.owner,pin.author))
            OR EXISTS (SELECT 1 FROM retired_agent_confirmations r WHERE r.agent_id IN (f.owner,pin.author))
            OR {owner_waits} OR {author_waits}
        ) END"
    )
}

/// A saved install's author can differ from the current flow owner.
pub fn restored_resume_author_waits_sql() -> String {
    crate::restore_at_rest::home_wait::contains_sql("pin.author")
}

#[derive(PartialEq, Eq)]
pub(crate) enum EnableChange {
    Unchanged,
    /// The visible stop ended, but a separate pause still holds the flow off.
    StillPaused,
    Enabled,
}

pub(crate) fn restore_enable_flag(
    tx: &Transaction,
    flow_id: &str,
    now_ms: i64,
) -> Result<EnableChange> {
    // Permission recovery can call this without passing through explicit enable.
    if crate::restore_at_rest::customs::pin(tx, flow_id)?.is_some()
        || package_version_unapproved(tx, flow_id)?
        || crate::standing::serving_current(tx, flow_id)?.is_some_and(|row| row.denied)
    {
        return Ok(EnableChange::Unchanged);
    }
    if let Some(stop) = crate::replacement_stop::read(tx, flow_id)? {
        let prior: Option<(Option<String>, Option<String>)> = tx
            .query_row(
                "SELECT disabled_by, disabled_reason FROM flows WHERE flow_id=?1 AND state='disabled'",
                [flow_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((prior_by, prior_reason)) = prior else {
            return Ok(EnableChange::Unchanged);
        };
        let (by, reason) = stop.labels();
        tx.execute(
            "UPDATE flows SET disabled_by=?2, disabled_reason=?3, disabled_at=?4 WHERE flow_id=?1",
            params![flow_id, by, reason, now_ms],
        )?;
        if !stop.replacement && !stop.returned_without_data {
            crate::replacement_stop::clear(tx, flow_id)?;
        }
        if prior_by.as_deref().is_some_and(basal_disable)
            && prior_reason.as_deref() == Some("grant_lost")
        {
            crate::grant_loss::clear(tx, flow_id, now_ms)?;
        }
        if prior_by.as_deref() == Some(RUNTIME_ACTOR) {
            reset_saturation(tx, flow_id)?;
        }
        crate::decisions::close_stale_reenable(tx, flow_id, now_ms)?;
        schedule::table::disable_at_ms(tx, flow_id, now_ms)?;
        return Ok(EnableChange::StillPaused);
    }
    if tx.execute(
        "UPDATE flows SET state = 'enabled', disabled_by = NULL, disabled_reason = NULL, \
         disabled_at = NULL WHERE flow_id = ?1 AND state = 'disabled'",
        [flow_id],
    )? != 0
    {
        Ok(EnableChange::Enabled)
    } else {
        Ok(EnableChange::Unchanged)
    }
}

pub(crate) fn resume_disabled(
    tx: &Transaction,
    flow_id: &str,
    now_ms: i64,
) -> Result<EnableChange> {
    let result = restore_enable_flag(tx, flow_id, now_ms)?;
    if result == EnableChange::Enabled {
        crate::grant_loss::clear(tx, flow_id, now_ms)?;
        crate::decisions::close_stale_reenable(tx, flow_id, now_ms)?;
        reset_saturation(tx, flow_id)?;
        if !crate::packages::removed(tx, flow_id)? {
            schedule::table::enable(tx, flow_id, timestamp(now_ms)?)?;
        }
    }
    Ok(result)
}

fn reset_saturation(tx: &Transaction, flow_id: &str) -> Result<()> {
    tx.execute(
        "UPDATE rate_windows SET saturated = 0 WHERE flow_id = ?1",
        [flow_id],
    )?;
    Ok(())
}

#[cfg(test)]
mod agentless_audience_warning_tests {
    use super::*;

    fn op_ref(module: &str, op: &str, for_target: Option<TargetAuthority>) -> OpRef {
        OpRef {
            module: module.to_owned(),
            op: op.to_owned(),
            for_target,
        }
    }

    #[test]
    fn unmarked_ops_count_but_queries_delegates_and_core_carriers_do_not_warn() {
        assert_eq!(
            agentless_audience_op_warning(Some("global"), &op_ref("plexus", "write", None), None,),
            Some(Warning::AgentlessAudienceOp {
                module: "plexus".into(),
                op: "write".into(),
                audience: "global".into(),
            }),
        );
        assert_eq!(
            agentless_audience_op_warning(
                Some("workspace"),
                &op_ref("plexus", "read", None),
                Some(OpKind::Query),
            ),
            None,
        );
        assert_eq!(
            agentless_audience_op_warning(
                Some("global"),
                &op_ref("plexus", "write", Some(TargetAuthority::Delegate)),
                Some(OpKind::Mutate),
            ),
            None,
        );
        assert_eq!(
            agentless_audience_op_warning(
                Some("global"),
                &op_ref("prefrontal", "board.read", None),
                Some(OpKind::Mutate),
            ),
            None,
        );
    }
}

#[cfg(test)]
mod protected_root_warning_tests {
    use super::*;
    use serde_json::{Value, json};

    fn manifest(
        fs_read: &[&str],
        fs_write: &[&str],
        git_read: &[&str],
        params: Option<Value>,
    ) -> Manifest {
        let mut value = json!({
            "id": "protected-root-test",
            "version": 1,
            "explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose": "Check protected-root warnings",
            "trigger": {"events": []},
            "fs": {"read": fs_read, "write": fs_write},
            "git": {"read": git_read},
        });
        if let Some(params) = params {
            value["params"] = params;
        }
        serde_json::from_value(value).expect("manifest decodes")
    }

    fn macos(folder: &str) -> Protection {
        Protection {
            os: ProtectingOs::Macos,
            folder: folder.into(),
        }
    }

    fn windows(folder: &str) -> Protection {
        Protection {
            os: ProtectingOs::Windows,
            folder: folder.into(),
        }
    }

    fn warning(field: &str, path: &str, protections: Vec<Protection>) -> Warning {
        Warning::ProtectedRoot {
            field: field.into(),
            path: path.into(),
            protections,
        }
    }

    #[test]
    fn macos_protected_folders_warn_with_their_manifest_field() {
        let manifest = manifest(
            &["~/Desktop/project", "~/Downloads/archive"],
            &["/Volumes/backup/repo", "/Volumes"],
            &["~/Documents/notes"],
            None,
        );

        assert_eq!(
            protected_root_warnings(&manifest),
            vec![
                warning("fs.read", "~/Desktop/project", vec![macos("~/Desktop")]),
                warning("fs.read", "~/Downloads/archive", vec![macos("~/Downloads")]),
                warning(
                    "fs.write",
                    "/Volumes/backup/repo",
                    vec![macos("/Volumes/backup")]
                ),
                warning("fs.write", "/Volumes", vec![macos("/Volumes/*")]),
                // Documents is protected on both systems: one entry per OS.
                warning(
                    "git.read",
                    "~/Documents/notes",
                    vec![macos("~/Documents"), windows("~/Documents")]
                ),
            ],
        );
    }

    #[test]
    fn windows_controlled_folders_warn_in_any_case() {
        let manifest = manifest(
            &[],
            &[
                "~/Pictures/export",
                "~/music/library",
                "~/FAVORITES",
                "~/Videos/clips",
                "~/documents/notes",
            ],
            &[],
            None,
        );

        assert_eq!(
            protected_root_warnings(&manifest),
            vec![
                warning("fs.write", "~/Pictures/export", vec![windows("~/Pictures")]),
                warning("fs.write", "~/music/library", vec![windows("~/Music")]),
                warning("fs.write", "~/FAVORITES", vec![windows("~/Favorites")]),
                warning("fs.write", "~/Videos/clips", vec![windows("~/Videos")]),
                // macOS folder names match with exact case, so only Windows
                // claims a lower-case documents folder.
                warning(
                    "fs.write",
                    "~/documents/notes",
                    vec![windows("~/Documents")]
                ),
            ],
        );
    }

    #[test]
    fn work_temp_and_desktop_sibling_roots_do_not_warn() {
        let manifest = manifest(
            &[
                "~/Work/project",
                "/tmp/work",
                "~/DesktopX/project",
                "~/PicturesX",
                "~",
                "/VolumesX/backup",
            ],
            &[],
            &[],
            None,
        );

        assert!(protected_root_warnings(&manifest).is_empty());
    }

    #[test]
    fn absolute_home_paths_match_without_checking_for_existence() {
        let home = basal_host::builtins::expand_home("~").expect("home is available");
        let downloads = home
            .join("Downloads")
            .join("not-created-yet")
            .to_string_lossy()
            .into_owned();
        let pictures = home
            .join("Pictures")
            .join("not-created-yet")
            .to_string_lossy()
            .into_owned();
        let manifest = manifest(&[&downloads], &[&pictures], &[], None);

        assert_eq!(
            protected_root_warnings(&manifest),
            vec![
                warning("fs.read", &downloads, vec![macos("~/Downloads")]),
                warning("fs.write", &pictures, vec![windows("~/Pictures")]),
            ],
        );
    }

    #[test]
    fn template_under_roots_warn_with_their_parameter_field() {
        let manifest = manifest(
            &[],
            &[],
            &[],
            Some(json!({
                "repository": {"type": "repo", "under": ["~/Desktop/template-repo"]}
            })),
        );

        assert_eq!(
            protected_root_warnings(&manifest),
            vec![warning(
                "params.repository.under",
                "~/Desktop/template-repo",
                vec![macos("~/Desktop")]
            )],
        );
    }

    #[test]
    fn each_protection_reads_as_one_sentence_naming_its_os() {
        assert_eq!(
            macos("~/Desktop").text(),
            "On macOS, the first access to ~/Desktop asks the operator for permission."
        );
        assert_eq!(
            windows("~/Documents").text(),
            "On Windows, writes under ~/Documents are blocked while Controlled Folder Access is on."
        );
    }
}
