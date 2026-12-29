//! Daemon-managed defaults and operator overrides for flow installs.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;
use subc_client_rs::config::*;

use crate::transport::Transport;

const SETTINGS: [&str; 4] = [
    "/flow_install/self",
    "/flow_install/workspace",
    "/flow_install/persona",
    "/flow_install/net_hosts",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstallMode {
    Allow,
    Ask,
}

/// Used by both the settings page and the install decision, after overrides.
pub const WORKSPACE_DEFAULT: InstallMode = InstallMode::Allow;

/// One layer of settings. An empty host list is an override, not absence.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct InstallSettings {
    #[serde(rename = "self", skip_serializing_if = "Option::is_none")]
    pub self_install: Option<InstallMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace: Option<InstallMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub persona: Option<InstallMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub net_hosts: Option<Vec<String>>,
}

/// A successful read with no overrides differs from an unavailable read.
#[derive(Default)]
pub struct DaemonInstallSettings(Mutex<DaemonSettingsState>);

#[derive(Default)]
struct DaemonSettingsState {
    current: Option<InstallSettings>,
    last_persona_mode: Option<InstallMode>,
}

impl DaemonInstallSettings {
    pub fn read(&self) -> Option<InstallSettings> {
        basal_proto::util::lock(&self.0).current.clone()
    }

    pub fn persona_mode(&self) -> InstallMode {
        // Keep the last known choice when a refresh fails so `ask` cannot turn
        // into automatic approval. Before the first successful read, keep
        // approving versions within the existing limit on persona grants so
        // built-in automations don't flood the person with cards.
        basal_proto::util::lock(&self.0)
            .last_persona_mode
            .unwrap_or(InstallMode::Allow)
    }

    pub fn unavailable(&self) {
        basal_proto::util::lock(&self.0).current = None;
    }

    pub fn apply(&self, settings: InstallSettings) {
        let mut state = basal_proto::util::lock(&self.0);
        state.last_persona_mode = Some(settings.persona.unwrap_or(InstallMode::Allow));
        state.current = Some(settings);
    }

    /// The daemon view includes schema defaults. Only user-sourced values
    /// override an imported choice.
    pub fn apply_view(&self, view: &ConfigView) -> Result<(), String> {
        if view.project_id.is_some() {
            return Ok(());
        }
        let result = (|| {
            let mut overrides = serde_json::Map::new();
            for path in SETTINGS {
                match view.sources.get(path) {
                    Some(Layer::Default) => {}
                    Some(Layer::User) => {
                        let value = view
                            .effective
                            .pointer(path)
                            .filter(|value| !value.is_null())
                            .ok_or_else(|| format!("managed setting {path} is missing"))?;
                        overrides.insert(
                            path.trim_start_matches("/flow_install/").into(),
                            value.clone(),
                        );
                    }
                    _ => {
                        return Err(format!(
                            "managed setting {path} has no user or default source"
                        ));
                    }
                }
            }
            serde_json::from_value(Value::Object(overrides)).map_err(|e| e.to_string())
        })();
        match result {
            Ok(settings) => {
                self.apply(settings);
                Ok(())
            }
            Err(error) => {
                self.unavailable();
                Err(error)
            }
        }
    }
}

fn settings_schema() -> Value {
    json!({
        "$schema":"https://json-schema.org/draft/2020-12/schema",
        "title":"Basal", "type":"object", "unevaluatedProperties":false,
        "properties":{"flow_install":{
            "title":"Automation approvals",
            "type":"object", "unevaluatedProperties":false,
            "properties":{
                "self":{"title":"Own automations",
                    "type":"string", "oneOf":[{"const":"allow","title":"Don't ask"},{"const":"ask","title":"Ask me first"}], "default":"allow",
                    "description":"Whether a Fonso asks you before it starts an automation that reports only to itself.",
                    "x-ck-bound":"raise_only", "x-ck-ordering":["allow","ask"],
                    "x-ck-safety":{
                        "open":{"value":"allow","line":"Automations that report only to their creator can start without asking you."},
                        "balanced":{"value":"allow","line":"Automations that report only to their creator can start without asking you."},
                        "careful":{"value":"allow","line":"Automations that report only to their creator can start without asking you."},
                        "locked":{"value":"ask","line":"Automations that report only to their creator need your approval to start."}
                    },
                    "x-ck-apply":"live", "x-ck-layers":["user"]},
                "workspace":{"title":"Workspace automations",
                    "type":"string", "oneOf":[{"const":"allow","title":"Don't ask"},{"const":"ask","title":"Ask me first"}], "default":WORKSPACE_DEFAULT,
                    "description":"Whether a Fonso asks you before it starts an automation that reports to the Fonsos of its workspace.",
                    "x-ck-bound":"raise_only", "x-ck-ordering":["allow","ask"],
                    "x-ck-safety":{
                        "open":{"value":"allow","line":"A Fonso can start workspace automations without asking you."},
                        "balanced":{"value":"allow","line":"A Fonso can start workspace automations without asking you."},
                        "careful":{"value":"ask","line":"A Fonso asks before starting a workspace automation."},
                        "locked":{"value":"ask","line":"A Fonso asks before starting a workspace automation."}
                    },
                    "x-ck-apply":"live", "x-ck-layers":["user"]},
                "persona":{"title":"Persona automations",
                    "type":"string", "oneOf":[{"const":"allow","title":"Don't ask"},{"const":"ask","title":"Ask me first"}], "default":"allow",
                    "description":"Whether you're asked before the automations a Fonso's persona names start, within a fixed limit. An automation that a persona from the Catalog brings is approved with the persona's installation, unless it changes something outside Agent Coordination or needs more than the limit.",
                    "x-ck-bound":"raise_only", "x-ck-ordering":["allow","ask"],
                    "x-ck-safety":{
                        "open":{"value":"allow","line":"Persona automations can start without asking you, up to a limit."},
                        "balanced":{"value":"allow","line":"Persona automations can start without asking you, up to a limit."},
                        "careful":{"value":"allow","line":"Persona automations can start without asking you, up to a limit."},
                        "locked":{"value":"ask","line":"Persona automations need your approval to start."}
                    },
                    "x-ck-apply":"live", "x-ck-layers":["user"]},
                "net_hosts":{"title":"Websites reachable without approval",
                    "type":"array", "items":{"type":"string", "description":"A website's exact name, such as api.github.com.", "x-ck-required":true}, "default":[],
                    "description":"Websites an automation may reach without asking you first. Any other website needs your approval.",
                    "x-ck-bound":"subset_only",
                    "x-ck-safety":{
                        "careful":{"value":[],"line":"Automations need your approval to reach any website."},
                        "locked":{"value":[],"line":"Automations need your approval to reach any website."}
                    },
                    "x-ck-apply":"live", "x-ck-layers":["user"]}
            }
        }}
    })
}

pub fn declaration(user_file: &str) -> ConfigDeclareRequest {
    ConfigDeclareRequest::new(settings_schema(), user_file, vec![])
}

pub fn review(request: ConfigReviewRequest) -> ConfigReviewReply {
    match review_settings(request) {
        Ok(fields) => ConfigReviewReply::new(fields, vec![]),
        Err(refusal) => ConfigReviewReply::new(vec![], vec![refusal]),
    }
}

fn review_settings(request: ConfigReviewRequest) -> Result<Vec<FieldChange>, ConfigReviewRefusal> {
    static SCHEMA: OnceLock<Schema> = OnceLock::new();
    let schema =
        SCHEMA.get_or_init(|| Schema::new(settings_schema()).expect("valid Basal settings schema"));
    let layers = request
        .layers
        .iter()
        .filter_map(|layer| {
            layer.bytes.as_deref().map(|bytes| {
                let kind = layer.layer.known_layer().ok_or_else(|| {
                    ConfigReviewRefusal::new(
                        "layer_forbidden",
                        vec![String::new()],
                        vec!["unknown settings layer".into()],
                    )
                })?;
                let value = std::str::from_utf8(bytes)
                    .ok()
                    .and_then(|text| subc_jsonc::jsonc_to_json(text).ok())
                    .and_then(|text| serde_json::from_str(&text).ok())
                    .ok_or_else(|| {
                        ConfigReviewRefusal::new(
                            "value_invalid",
                            vec![String::new()],
                            vec!["settings must be valid JSONC".into()],
                        )
                    })?;
                Ok(LayerValue::new(kind, value))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let tuple = schema
        .review_tuple(&layers, &ValidationContext::new("basal", None))
        .map_err(|refusal| {
            let code = serde_json::to_value(refusal.code).expect("refusal code serializes");
            ConfigReviewRefusal::new(
                code.as_str().expect("refusal code is a string"),
                vec![refusal.path],
                vec!["value does not meet the install settings schema".into()],
            )
        })?;
    Ok(SETTINGS
        .into_iter()
        .filter_map(|path| {
            let old = request
                .base
                .as_ref()
                .and_then(|view| view.effective.pointer(path))
                .unwrap_or(&Value::Null);
            let new = tuple.effective.pointer(path).unwrap_or(&Value::Null);
            let old_source = request
                .base
                .as_ref()
                .and_then(|view| view.sources.get(path))
                .copied()
                .unwrap_or(Layer::Default);
            let new_source = tuple.sources.get(path).copied().unwrap_or(Layer::Default);
            if old == new && old_source == new_source {
                return None;
            }
            let mut change = FieldChange::new(
                "basal",
                path,
                RecordedValue::new(old.clone()),
                RecordedValue::new(new.clone()),
                ApplyKind::Live,
            );
            change.old_source = old_source;
            change.new_source = new_source;
            Some(change)
        })
        .collect())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkspaceCheck {
    Verified {
        project: String,
    },
    Refused(String),
    /// The workspaces could not be read, so this says nothing about membership.
    Unavailable(String),
}

pub trait WorkspaceAuthority: Send + Sync {
    fn verify(&self, installer: &str, workspace: &str) -> WorkspaceCheck;
}

pub struct EntorhinalWorkspaceAuthority(pub Arc<dyn Transport>);

impl WorkspaceAuthority for EntorhinalWorkspaceAuthority {
    fn verify(&self, installer: &str, workspace: &str) -> WorkspaceCheck {
        match read_fleet_identity(self.0.as_ref(), None) {
            Ok(reply) => match decode_fleet(reply) {
                Ok(fleet) => check_workspace(&fleet, installer, workspace),
                Err(_) => WorkspaceCheck::Refused(
                    "workspace membership unavailable: invalid fleet identity reply".into(),
                ),
            },
            Err(_) => WorkspaceCheck::Unavailable(
                "workspace membership unavailable: fleet identity read failed".into(),
            ),
        }
    }
}

/// A review can contain many automations in one workspace. Read the placements
/// once for this review, never reuse them when the person submits a decision.
pub struct ReviewWorkspaces<'a> {
    transport: &'a dyn Transport,
    deadline: Instant,
    fleet: OnceLock<Option<Fleet>>,
}

impl<'a> ReviewWorkspaces<'a> {
    pub fn new(transport: &'a dyn Transport, deadline: Instant) -> Self {
        Self {
            transport,
            deadline,
            fleet: OnceLock::new(),
        }
    }
}

impl WorkspaceAuthority for ReviewWorkspaces<'_> {
    fn verify(&self, installer: &str, workspace: &str) -> WorkspaceCheck {
        let fleet = self.fleet.get_or_init(|| {
            let left = self.deadline.checked_duration_since(Instant::now())?;
            if left.is_zero() {
                return None;
            }
            let reply = read_fleet_identity(self.transport, Some(left)).ok()?;
            decode_fleet(reply).ok()
        });
        match fleet {
            Some(fleet) if Instant::now() < self.deadline => {
                check_workspace(fleet, installer, workspace)
            }
            _ => WorkspaceCheck::Unavailable("workspace membership unavailable".into()),
        }
    }
}

#[derive(Deserialize)]
struct Placement {
    id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FleetAgent {
    agent_id: String,
    workspace: Option<Placement>,
    role: Option<String>,
    project: Option<Placement>,
}

#[derive(Deserialize)]
struct Fleet {
    agents: Vec<FleetAgent>,
}

fn read_fleet_identity(
    transport: &dyn Transport,
    timeout: Option<std::time::Duration>,
) -> Result<Value, crate::transport::WireError> {
    match timeout {
        Some(timeout) => transport.management_with_timeout(
            "entorhinal",
            "agent.fleet_identity",
            json!({}),
            timeout,
        ),
        None => transport.management("entorhinal", "agent.fleet_identity", json!({})),
    }
}

fn decode_fleet(reply: Value) -> Result<Fleet, crate::transport::WireError> {
    serde_json::from_value(reply).map_err(|_| {
        crate::transport::WireError::Unreadable(
            "invalid Entorhinal agent.fleet_identity reply".into(),
        )
    })
}

pub(crate) fn workspace_agents(
    transport: &dyn Transport,
    workspace: &str,
    timeout: std::time::Duration,
) -> Result<Vec<String>, crate::transport::WireError> {
    decode_fleet(read_fleet_identity(transport, Some(timeout))?)?
        .agents
        .into_iter()
        .filter(|agent| agent.workspace.as_ref().is_some_and(|w| w.id == workspace))
        .map(|agent| {
            if agent.agent_id.trim().is_empty() {
                Err(crate::transport::WireError::Unreadable(
                    "agent.fleet_identity agentId missing".into(),
                ))
            } else {
                Ok(agent.agent_id)
            }
        })
        .collect()
}

fn check_workspace(fleet: &Fleet, installer: &str, workspace: &str) -> WorkspaceCheck {
    let refused = |reason: &str| WorkspaceCheck::Refused(reason.into());
    let mut rows = fleet
        .agents
        .iter()
        .filter(|agent| agent.agent_id == installer);
    let Some(agent) = rows.next() else {
        return refused("installer is absent from the live agent list");
    };
    if rows.next().is_some() {
        return refused("workspace membership unavailable: duplicate installer rows");
    }
    let Some(project) = agent
        .project
        .as_ref()
        .filter(|project| !project.id.is_empty())
    else {
        return refused("installer has no live project head placement");
    };
    if agent.role.as_deref() != Some("head")
        || !agent
            .workspace
            .as_ref()
            .is_some_and(|entry| entry.id == workspace)
    {
        return refused("installer is not a live head of a project in this workspace");
    }
    WorkspaceCheck::Verified {
        project: project.id.clone(),
    }
}

#[cfg(test)]
#[path = "install_settings_review_tests.rs"]
mod review_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn install_settings_schema_declares_safety_bounds() {
        let schema = settings_schema();
        let fields = &schema["properties"]["flow_install"]["properties"];
        for field in ["self", "workspace", "persona"] {
            assert_eq!(fields[field]["x-ck-bound"], "raise_only", "{field}");
            assert_eq!(fields[field]["x-ck-ordering"], json!(["allow", "ask"]));
        }
        assert_eq!(fields["net_hosts"]["x-ck-bound"], "subset_only");
        assert_eq!(fields["persona"]["default"], "allow");
        // The setting has no say over what comes with a persona from the Catalog.
        assert!(
            fields["persona"]["description"]
                .as_str()
                .unwrap()
                .ends_with(
                    "is approved with the persona's installation, unless it changes something \
                     outside Agent Coordination or needs more than the limit."
                )
        );
        Schema::new(schema).expect("the pinned config schema accepts the safety bounds");
    }

    #[test]
    fn unset_safety_settings_match_balanced() {
        let schema = settings_schema();
        let fields = schema["properties"]["flow_install"]["properties"]
            .as_object()
            .unwrap();
        for (field, spec) in fields {
            if let Some(balanced) = spec["x-ck-safety"].get("balanced") {
                assert_eq!(spec["default"], balanced["value"], "{field}");
            }
        }
    }

    #[test]
    fn install_settings_schema_declares_safety_marks() {
        let schema = settings_schema();
        let fields = &schema["properties"]["flow_install"]["properties"];
        let levels = ["open", "balanced", "careful", "locked"];
        for (field, default, values) in [
            ("self", "allow", ["allow", "allow", "allow", "ask"]),
            ("workspace", "allow", ["allow", "allow", "ask", "ask"]),
            ("persona", "allow", ["allow", "allow", "allow", "ask"]),
        ] {
            assert_eq!(fields[field]["default"], default, "{field}");
            for (level, value) in levels.into_iter().zip(values) {
                assert_eq!(
                    fields[field]["x-ck-safety"][level]["value"], value,
                    "{field}/{level}"
                );
            }
        }
        let net_hosts = &fields["net_hosts"];
        assert_eq!(net_hosts["default"], json!([]));
        let marks = &net_hosts["x-ck-safety"];
        assert!(marks.get("open").is_none());
        assert!(marks.get("balanced").is_none());
        assert_eq!(marks["careful"]["value"], json!([]));
        assert_eq!(marks["locked"]["value"], json!([]));
        subc_config::Schema::new(schema).expect("valid Basal settings schema with safety marks");
    }

    #[test]
    fn install_settings_review_tracks_sources_even_when_values_equal_defaults() {
        let layer = ConfigLayerSnapshot::file(
            "basal",
            ConfigLayer::User,
            "/isolated/basal.jsonc",
            Some(
                br#"{ // Explicit default and an empty list are both overrides.
                "flow_install": {"self":"allow", "net_hosts":[],},
            }"#
                .to_vec(),
            ),
        );
        let baseline = ConfigView::new(
            1,
            json!({"flow_install":{"self":"allow","workspace":"allow","persona":"allow","net_hosts":[]}}),
            SETTINGS
                .into_iter()
                .map(|path| (path.into(), Layer::Default))
                .collect(),
            vec![],
            ConfigStatus::Active,
        );
        let result =
            review_settings(ConfigReviewRequest::new(1, vec![layer], Some(baseline))).unwrap();
        assert_eq!(result.len(), 2);
        assert!(
            result
                .iter()
                .all(|field| field.old_source == Layer::Default && field.new_source == Layer::User)
        );
    }

    #[test]
    fn install_settings_applies_only_user_values_and_clears_on_invalid_view() {
        let mut view = ConfigView::new(
            1,
            json!({"flow_install":{"self":"allow","workspace":"allow","persona":"ask","net_hosts":[]}}),
            [Layer::Default, Layer::User, Layer::User, Layer::User]
                .into_iter()
                .zip(SETTINGS)
                .map(|(source, path)| (path.into(), source))
                .collect(),
            vec![],
            ConfigStatus::Active,
        );
        let settings = DaemonInstallSettings::default();
        assert!(settings.read().is_none());
        settings.apply_view(&view).unwrap();
        assert_eq!(
            settings.read(),
            Some(InstallSettings {
                self_install: None,
                workspace: Some(InstallMode::Allow),
                persona: Some(InstallMode::Ask),
                net_hosts: Some(vec![]),
            })
        );
        view.effective["flow_install"]["workspace"] = json!("not-a-mode");
        assert!(settings.apply_view(&view).is_err());
        assert!(settings.read().is_none());
    }

    #[test]
    fn install_settings_keeps_last_persona_mode_when_unavailable() {
        let settings = DaemonInstallSettings::default();
        assert_eq!(settings.persona_mode(), InstallMode::Allow);

        settings.apply(InstallSettings {
            persona: Some(InstallMode::Ask),
            ..Default::default()
        });
        settings.unavailable();
        assert!(settings.read().is_none());
        assert_eq!(settings.persona_mode(), InstallMode::Ask);

        settings.apply(InstallSettings::default());
        settings.unavailable();
        assert_eq!(settings.persona_mode(), InstallMode::Allow);
    }

    #[test]
    fn module_page_settings_headings_match_schema() {
        use subc_config::settings_coverage;

        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/module/basal.md");
        let page = std::fs::read_to_string(path).expect("the module page is readable");
        let schema = settings_schema();
        let coverage = settings_coverage(&schema, &page).expect("valid settings schema");
        assert!(coverage.section_found, "{path} lacks a Settings section");
        assert!(
            coverage.missing.is_empty(),
            "{path} lacks headings for {:?}",
            coverage.missing
        );
        assert!(
            coverage.unknown.is_empty(),
            "{path} has unknown settings headings: {:?}",
            coverage.unknown
        );
        assert!(
            coverage.duplicate.is_empty(),
            "{path} has duplicate settings keys: {:?}",
            coverage.duplicate
        );

        // With no headings, the missing keys are all the settings the schema declares.
        let keys = settings_coverage(&schema, "## Settings\n").unwrap().missing;
        let mut managed = SETTINGS;
        managed.sort_unstable();
        assert_eq!(keys, managed);
    }
}
